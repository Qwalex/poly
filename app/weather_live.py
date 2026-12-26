"""Реальная торговля погодным ансамблем (Open-Meteo 122 + METAR) на Polymarket CLOB V2.

Кошелёк Счёта 3 (env_suffix='_3'). Изолированная книга data/weather_live.sqlite:
новая статистика с нуля, старые книги live_copy_2/momoney_live не смешиваются и не
переписываются. Сигналы, вероятности и правила входа читаются из weather.sqlite,
который каждые 5 минут обновляет бумажный weather_engine (та же модель и кэши).

Исполнение:
- только GTC post_only BUY лимитки (ALLOW_TAKER=False), сторона только No,
  коридор 0,30–0,80, запас 8¢, потолок p − лимитка <= 24¢, фильтр 0,03 <= ask_edge <= 0,32;
- отмена лимитки, если модель ушла от неё ближе 4¢, рынок закрывается (<3ч) или на паузе;
- стоп-продажа FAK SELL при развороте ансамбля >= 15 п.п. и p_now <= bid − 4¢;
- один филл CLOB (size_matched и лента) учитывается один раз; позиция и закрытые
  строки не переписываются; пустой стакан после рестарта не снимает LIVE-заявку.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    from app import weather_engine as we
    from app.live_clob import (
        CLOBLiveExecutor,
        MIN_SHARES,
        MIN_STAKE,
        ORDER_SLIPPAGE,
        _normalize_tick,
        _safe_text,
        keep_open_despite_missing,
    )
    from app.perf_metrics import compute_perf
    from app.poly_fees import FEE_RATE_WEATHER, calc_taker_fee, taker_sell_net_proceeds
except ImportError:  # pragma: no cover
    import weather_engine as we
    from live_clob import (
        CLOBLiveExecutor,
        MIN_SHARES,
        MIN_STAKE,
        ORDER_SLIPPAGE,
        _normalize_tick,
        _safe_text,
        keep_open_despite_missing,
    )
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_WEATHER, calc_taker_fee, taker_sell_net_proceeds

log = logging.getLogger("app.weather_live")

ENV_SUFFIX = "_3"
DEFAULT_BUDGET = 40.0
BUDGET_CAP = 50.0
SYNC_INTERVAL_SEC = 5.0
WALLET_SYNC_SEC = 60.0
EQUITY_INTERVAL_SEC = 30.0
SETTLE_INTERVAL_SEC = 30.0
BOOK_REFRESH_SEC = 15.0
SNAPSHOT_POLL_SEC = 2.0
SNAPSHOT_STALE_SEC = 600.0        # 2 × POLL_INTERVAL бумаги: старый снимок -> risk-only
ORDER_MATCH_AFTER_CANCEL_SEC = 1800.0
MATCH_RECHECK_SEC = 20.0
REDEEM_INTERVAL_SEC = 120.0
REDEEM_SETTLE_GRACE_SEC = 48 * 3600.0  # после резолва даём платформенному Auto-Redeem время на выкуп
CANCEL_ALERT_EVERY = 3             # после стольких неподтверждённых отмен подряд — Telegram-алерт
STOP_MAX_FAILURES = 5              # после N подряд неудач FAK-стопа по токену — алерт и пауза стопа
STOP_PAUSE_SEC = 600.0             # автовыход из паузы стопа через 10 мин (не блокировать навсегда)
STOP_PRICE_REVIEW_GAP = 0.20       # просадка живого bid от p_ens_entry между снимками — событие price_review
PRICE_REVIEW_LOG_SEC = 1800.0      # price_review в events_log не чаще раза в 30 мин на токен (без спама)
PRICE_REVIEW_BID_STEP = 0.03       # или при сдвиге bid >= 3¢ от прошлого записанного
WALLET_IDLE_TOLERANCE = 0.50      # свободный USDC сверх суммы открытых лимиток считается неиспользованным
MIN_STAKE_REAL = max(float(MIN_STAKE), float(we.MIN_STAKE))
# Недельный эксперимент ограничения риска только для реала (с 2026-12-24 на 7 дней, проверка 2026-12-31):
# входы < 0.30 в журнале реала (0/3, -$3.25), бумаги (0/5, -$7.80) и на тесте 1/3 (-54.3% ROI)
# системно проигрывают. Бумага остаётся на we.PX_MIN=0.15 как контроль для парного сравнения.
LIVE_PX_MIN = 0.30
# С 2026-12-26 реал входит только в No: закрытые Yes 0/7. Открытые Yes не переписываются.
LIVE_ALLOWED_SIDES = ("No",)

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_OP_LOCKS: dict[str, threading.RLock] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: CLOBLiveExecutor | None = None
_BOOK_LOCK = threading.Lock()
_BOOK: WeatherLiveBook | None = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _data_dir() -> Path:
    raw = os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    raw = (os.environ.get("WEATHER_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "weather_live.sqlite"


def source_db_path() -> Path:
    """Сигнальная база бумажного weather_engine (markets/snapshots/кэши)."""
    return we.db_path()


def _read_env_budget() -> str:
    """Читает WEATHER_LIVE_BUDGET из os.environ или файла .env (если есть на диске)."""
    raw = (os.environ.get("WEATHER_LIVE_BUDGET") or "").strip()
    if raw:
        return raw
    env_file = Path(__file__).resolve().parent.parent / ".env"
    if env_file.is_file():
        try:
            for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = line.strip()
                if not s or s.startswith("#") or "=" not in s:
                    continue
                k, v = s.split("=", 1)
                if k.strip() == "WEATHER_LIVE_BUDGET":
                    val = v.strip().strip('"').strip("'")
                    if val:
                        return val
        except Exception:
            pass
    return ""


def configured_budget() -> float:
    raw = _read_env_budget()
    try:
        value = float(raw) if raw else DEFAULT_BUDGET
    except ValueError:
        value = DEFAULT_BUDGET
    if not math.isfinite(value):
        value = DEFAULT_BUDGET
    return max(MIN_STAKE * 5.0, min(BUDGET_CAP, value))


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


def _op_lock_for(path: Path) -> threading.RLock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _OP_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _OP_LOCKS[key] = lock
        return lock


def get_book() -> WeatherLiveBook:
    """Единый экземпляр WeatherLiveBook для run_loop и HTTP-эндпоинтов."""
    global _BOOK
    want = db_path().resolve()
    with _BOOK_LOCK:
        if _BOOK is None or _BOOK.path.resolve() != want:
            _BOOK = WeatherLiveBook(path=want)
        return _BOOK


def get_executor() -> CLOBLiveExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = CLOBLiveExecutor(env_suffix=ENV_SUFFIX)
        return _EXECUTOR


def _deliver_tg(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("weather_live: телеграм не отправлен")


def _ping(text: str) -> None:
    threading.Thread(target=_deliver_tg, args=(text,), daemon=True, name="weather-live-tg").start()


def _row_hours_left(row: dict, now: float) -> float:
    tz = we._city_tz(str(row.get("city_key") or ""))
    local_now = datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone(tz)
    target_end = datetime.strptime(str(row.get("target_date") or ""), "%Y-%m-%d").replace(
        hour=23, minute=59, tzinfo=tz
    )
    return (target_end - local_now).total_seconds() / 3600.0


def row_hours_left(row: dict, now: float) -> float:
    """Публичный доступ к расчёту часов до конца локального дня."""
    return _row_hours_left(row, now)


def load_latest_snapshot_rows(source_path: Path | None = None) -> tuple[float | None, list[dict]]:
    """Последний снимок бумажного погодного движка: строки по вёдрам с ценами и P_ens."""
    path = Path(source_path) if source_path is not None else source_db_path()
    if not path.exists():
        return None, []
    conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=5000")
    try:
        ts_row = conn.execute("select max(ts) as ts from snapshots").fetchone()
        ts = float(ts_row["ts"]) if ts_row and ts_row["ts"] is not None else None
        if ts is None:
            return None, []
        rows = [
            dict(r)
            for r in conn.execute(
                """select s.condition_id, m.event_key, m.city, m.city_key, m.target_date,
                          m.unit, m.bucket_label, m.title, m.yes_token, m.no_token, m.liq,
                          m.outcome, s.ts, s.p_ens_yes, s.ens_mean, s.ens_std, s.ens_n,
                          s.metar_max, s.yes_bid, s.yes_ask, s.no_bid, s.no_ask,
                          s.edge_yes, s.edge_no
                   from snapshots s
                   join markets m on m.condition_id = s.condition_id
                   where s.ts = ?""",
                (ts,),
            ).fetchall()
        ]
        return ts, rows
    finally:
        conn.close()


def _source_outcomes(source_path: Path, condition_ids: list[str]) -> dict[str, str]:
    if not condition_ids:
        return {}
    conn = sqlite3.connect(f"file:{source_path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    conn.execute("pragma busy_timeout=5000")
    try:
        out: dict[str, str] = {}
        for i in range(0, len(condition_ids), 100):
            chunk = condition_ids[i : i + 100]
            ph = ",".join("?" for _ in chunk)
            for row in conn.execute(
                f"select condition_id, outcome from markets where outcome is not null and condition_id in ({ph})",
                chunk,
            ):
                out[str(row[0])] = str(row[1])
        return out
    finally:
        conn.close()


def _market_redeemable(condition_id: str) -> bool | None:
    """Доступен ли выкуп по resolved-рынку Polymarket (CLOB). None — ответ не получен.

    Проверено на живом CLOB 2026-12-21: поля `redeemable` в ответе нет, но есть
    `closed` и `tokens[].winner`. Если поле появится — используем его, иначе
    считаем рынок готовым к выкупу при closed + наличии победителя.
    """
    if not condition_id:
        return None
    try:
        r = httpx.get(
            f"https://clob.polymarket.com/markets/{condition_id}",
            headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
            timeout=8.0,
            trust_env=False,
        )
        if r.status_code != 200:
            return None
        data = r.json()
        if not isinstance(data, dict):
            return None
        if "redeemable" in data:
            return bool(data.get("redeemable"))
        if not data.get("closed"):
            return False
        return any(bool(t.get("winner")) for t in (data.get("tokens") or []) if isinstance(t, dict))
    except Exception:
        return None


def _redeem_funder() -> str:
    """Адрес кошелька Счёта 3 для проверки фактического REDEEM в Data API v2.

    Без fallback на основной POLYMARKET_FUNDER, чтобы не опрашивать чужой кошелёк.
    """
    suffix = str(ENV_SUFFIX or "")
    return (os.environ.get(f"POLYMARKET_FUNDER{suffix}") or "").strip()


def _positive_float(val: Any) -> bool:
    try:
        num = float(val)
        return math.isfinite(num) and num > 0.0
    except (TypeError, ValueError):
        return False


def _condition_redeemed(condition_id: str, funder: str | None = None) -> bool | None:
    """Фактически ли выкуплен resolved-рынок на кошельке (Data API v2 activity REDEEM).

    True — в истории кошелька есть REDEEM с положительным объёмом/выплатой по этому condition_id.
    False — API ответил, REDEEM по рынку ещё нет.
    None — адрес не задан или API недоступен: статус не меняем.
    """
    cid = str(condition_id or "").strip()
    user = str(funder if funder is not None else _redeem_funder() or "").strip()
    if not cid or not user:
        return None
    try:
        r = httpx.get(
            "https://data-api.polymarket.com/v2/activity",
            params={"user": user, "type": "REDEEM", "condition_id": cid},
            headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
            timeout=8.0,
            trust_env=False,
        )
        if r.status_code != 200:
            return None
        data = r.json()
        rows = data.get("data") if isinstance(data, dict) else None
        if not isinstance(rows, list):
            return None
        cid_lc = cid.lower()
        return any(
            str(row.get("type") or "").upper() == "REDEEM"
            and str(row.get("condition_id") or "").strip().lower() == cid_lc
            and (_positive_float(row.get("size")) or _positive_float(row.get("usdc_size")))
            for row in rows
            if isinstance(row, dict)
        )
    except Exception:
        return None


def _fetch_resolution(condition_id: str) -> dict[str, float] | None:
    """Запасной резолв по CLOB (если бумажный сборщик ещё не записал outcome)."""
    if not condition_id:
        return None
    try:
        r = httpx.get(
            f"https://clob.polymarket.com/markets/{condition_id}",
            headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
            timeout=8.0,
            trust_env=False,
        )
        if r.status_code != 200:
            return None
        data = r.json()
        if not isinstance(data, dict) or not data.get("closed"):
            return None
        out: dict[str, float] = {}
        has_winner = False
        for tok in data.get("tokens") or []:
            tid = str(tok.get("token_id") or tok.get("tokenId") or "").strip()
            if not tid:
                continue
            win = bool(tok.get("winner"))
            if win:
                has_winner = True
            out[tid] = 1.0 if win else 0.0
        return out if (out and has_winner) else None
    except Exception:
        return None


class WeatherLiveBook:
    """Изолированная книга реального погодного ансамбля на кошельке Счёта 3 (_3)."""

    def __init__(
        self,
        path: Path | None = None,
        executor: Any | None = None,
        source_path: Path | None = None,
    ) -> None:
        self.path = Path(path) if path is not None else db_path()
        self.source_path = Path(source_path) if source_path is not None else source_db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        self._op_lock = _op_lock_for(self.path)
        self._executor = executor
        self._use_wallet_budget = executor is None
        self.sync_healthy = True
        self.risk_mode = False
        self.risk_since: str | None = None
        self._latest_rows: dict[str, dict] = {}
        self._latest_snapshot_ts: float | None = None
        self._match_checked: dict[str, float] = {}
        self._redeem_checked: dict[str, float] = {}
        self._redeem_state: dict[str, bool] = {}
        self._risk_at = 0.0
        self._risk_armed_at = 0.0
        self._stop_attempt_at: dict[str, float] = {}
        self._stop_cooldown_sec = 10.0
        self._stop_failures: dict[str, int] = {}
        self._stop_paused_until: dict[str, float] = {}
        self._stop_alerted: set[str] = set()
        self._price_review_at: dict[str, float] = {}
        self._price_review_bid: dict[str, float] = {}
        self._last_budget_alert: float | None = None
        self._budget_alert_active: bool = False
        self._budget_guard_streak: int = 0
        self._price_review_since: dict[str, float] = {}
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)
        try:
            self.risk_mode = self._read_risk_mode()
            with self._lock, self._connect(readonly=True) as conn:
                row = conn.execute("select risk_since from config where id = 1").fetchone()
                self.risk_since = str(row["risk_since"]) if row and row["risk_since"] else None
        except Exception:
            self.risk_mode = False
            self.risk_since = None

    @staticmethod
    def _connect_file(path: Path, readonly: bool = False) -> sqlite3.Connection:
        if readonly and path.exists():
            conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
        else:
            conn = sqlite3.connect(path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout=10000")
        return conn

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        return self._connect_file(self.path, readonly)

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("pragma journal_mode=wal")
            conn.execute("pragma synchronous=normal")
            conn.executescript(
                """
                create table if not exists config (
                  id integer primary key check (id = 1),
                  enabled integer not null default 0,
                  budget real not null default 40.0,
                  started_at text not null,
                  wallet_balance real,
                  wallet_allowance real,
                  wallet_checked_at text,
                  last_error text not null default '',
                  risk_mode integer not null default 0,
                  risk_since text,
                  cancel_errors integer not null default 0,
                  redeemable text not null default '',
                  redeem_checked_at text,
                  redeemed text not null default ''
                );
                create table if not exists positions (
                  token_id text primary key,
                  condition_id text not null,
                  event_key text not null,
                  city text not null,
                  city_key text not null,
                  target_date text not null,
                  bucket_label text not null,
                  title text not null,
                  side text not null,
                  p_ens_entry real not null,
                  p_ens_now real,
                  price real not null,
                  shares real not null,
                  stake real not null,
                  fee real not null default 0,
                  mark real,
                  opened_at text not null,
                  status text not null default 'open',
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text not null default '',
                  order_id text not null default ''
                );
                create index if not exists wl_pos_status_idx on positions(status, condition_id);
                create index if not exists wl_pos_cond_idx on positions(condition_id);
                create table if not exists live_orders (
                  id integer primary key autoincrement,
                  order_id text not null default '',
                  condition_id text not null,
                  event_key text not null,
                  city text not null,
                  city_key text not null,
                  target_date text not null,
                  bucket_label text not null,
                  title text not null default '',
                  side text not null,
                  token_id text not null,
                  limit_px real not null,
                  p_ens_placed real not null,
                  stake real not null,
                  shares real not null,
                  filled_shares real not null default 0,
                  placed_at real not null,
                  status text not null default 'open',
                  filled_at real,
                  fill_px real,
                  reason text not null default '',
                  updated_at text not null
                );
                create index if not exists wl_orders_open_idx on live_orders(status, condition_id);
                create index if not exists wl_orders_oid_idx on live_orders(order_id);
                create table if not exists clob_fills (
                  fill_key text primary key,
                  order_id text not null,
                  condition_id text not null default '',
                  token_id text not null,
                  shares real not null,
                  price real not null,
                  stake real not null,
                  fee real not null default 0,
                  created_at text not null
                );
                create index if not exists wl_fills_oid_idx on clob_fills(order_id);
                create table if not exists equity (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null,
                  wallet_balance real
                );
                create table if not exists events_log (
                  id integer primary key autoincrement,
                  created_at text not null,
                  kind text not null,
                  condition_id text not null default '',
                  detail text not null default ''
                );
                create index if not exists wl_events_idx on events_log(id desc);
                """
            )
            # Мягкая миграция старых баз: новые поля не переписывают закрытые позиции.
            cols = {str(r["name"]) for r in conn.execute("pragma table_info(config)")}
            for name, ddl in (
                ("risk_mode", "alter table config add column risk_mode integer not null default 0"),
                ("risk_since", "alter table config add column risk_since text"),
                ("cancel_errors", "alter table config add column cancel_errors integer not null default 0"),
                ("redeemable", "alter table config add column redeemable text not null default ''"),
                ("redeem_checked_at", "alter table config add column redeem_checked_at text"),
                ("redeemed", "alter table config add column redeemed text not null default ''"),
            ):
                if name not in cols:
                    conn.execute(ddl)
            now = _now_iso()
            conn.execute(
                "insert or ignore into config (id, enabled, budget, started_at) values (1, 0, ?, ?)",
                (configured_budget(), now),
            )
            if not conn.execute("select 1 from equity limit 1").fetchone():
                cfg = conn.execute("select budget, started_at from config where id = 1").fetchone()
                b = float(cfg["budget"])
                conn.execute(
                    "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, null)",
                    (cfg["started_at"], b, b),
                )

    def _exec(self) -> CLOBLiveExecutor:
        if self._executor is not None:
            return self._executor
        return get_executor()

    def _cfg(self, conn: sqlite3.Connection) -> dict:
        return dict(conn.execute("select * from config where id = 1").fetchone())

    def sync_budget(self) -> dict:
        """Подтягивает config.budget из WEATHER_LIVE_BUDGET, не трогая позиции и статистику.

        При изменении лимита кривая equity НЕ должна рваться скачком: накопленная
        история до изменения (equity относительно старого лимита) сдвигается на
        `want - old`, чтобы график остался непрерывным, а PnL считался от нового
        `start = budget`. Балансы cash/equity в позициях и closed PnL не меняются.
        """
        want = configured_budget()
        changed = False
        old = None
        shift = 0.0
        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            old = float(cfg["budget"])
            if abs(want - old) > 1e-9:
                shift = want - old
                conn.execute("update config set budget = ? where id = 1", (want,))
                # Кривая equity хранит абсолютный капитал; при смене лимита
                # сдвигаем старые точки (включая одиночную стартовую) на разницу,
                # чтобы график шёл без разрыва.
                if abs(shift) > 1e-9 and conn.execute("select 1 from equity limit 1").fetchone() is not None:
                    conn.execute("update equity set equity = equity + ?, cash = cash + ?", (shift, shift))
                self._log_event_conn(
                    conn, "budget",
                    f"лимит стратегии изменён {old:.2f} -> {want:.2f} $ (WEATHER_LIVE_BUDGET); "
                    f"кривая equity сдвинута на {shift:+.2f} $",
                )
                changed = True
            open_cost = float(
                conn.execute(
                    "select coalesce(sum(stake + coalesce(fee, 0)), 0) from positions where status = 'open'"
                ).fetchone()[0]
                or 0.0
            )
            closed_pnl = float(
                conn.execute(
                    "select coalesce(sum(pnl), 0) from positions where status = 'closed'"
                ).fetchone()[0]
                or 0.0
            )
        return {
            "old": round(old, 2),
            "budget": round(want, 2),
            "changed": changed,
            "configured": round(want, 2),
            "equityShift": round(shift, 2),
            "openCost": round(open_cost, 2),
            "closedPnl": round(closed_pnl, 2),
        }

    def _log_event_conn(
        self, conn: sqlite3.Connection, kind: str, detail: str, condition_id: str = ""
    ) -> None:
        conn.execute(
            "insert into events_log (created_at, kind, condition_id, detail) values (?, ?, ?, ?)",
            (_now_iso(), str(kind), str(condition_id), _safe_text(detail)),
        )
        conn.execute(
            "delete from events_log where id not in (select id from events_log order by id desc limit 2000)"
        )

    def _account(self, conn: sqlite3.Connection) -> tuple[float, float, float, float]:
        """(cash, equity, open_cost, open_val) внутри выделенного бюджета стратегии."""
        cfg = self._cfg(conn)
        budget = float(cfg["budget"])
        closed_pnl = float(
            conn.execute(
                "select coalesce(sum(pnl), 0) as p from positions where status = 'closed'"
            ).fetchone()["p"]
            or 0.0
        )
        open_cost = 0.0
        open_val = 0.0
        for row in conn.execute(
            "select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"
        ):
            open_cost += float(row["stake"]) + float(row["fee"])
            mk = float(row["mark"]) if row["mark"] is not None else float(row["price"])
            open_val += float(row["shares"]) * mk
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        return cash, equity, open_cost, open_val

    def _effective_budget_conn(self, conn: sqlite3.Connection) -> float:
        """Фактический капитал счёта для сайзинга и лимитов: весь баланс кошелька + открытые позиции.

        Потолок `config.budget` не режет рост счёта (прибыль и пополнения сразу работают
        через сложный процент); при неизвестном балансе кошелька используется `equity` книги.
        """
        cfg = self._cfg(conn)
        _cash, equity, open_cost, _open_val = self._account(conn)
        if not self._use_wallet_budget:
            return equity
        wb = cfg.get("wallet_balance")
        if wb is None or not math.isfinite(float(wb)):
            return equity
        allocated = max(0.0, float(wb)) + max(0.0, open_cost)
        return max(0.0, allocated)

    def _risk_equity_conn(self, conn: sqlite3.Connection) -> float:
        """Equity для сайзинга (2%) и лимитов экспозиции (20%/60%): весь капитал счёта.

        Когда известен баланс кошелька, считаем по живым средствам (`wallet_balance + mark открытых`),
        чтобы при росте счёта (прибыль или пополнение) в работу шли все средства без обрезки по `budget`.
        """
        cfg = self._cfg(conn)
        _cash, equity, _oc, open_val = self._account(conn)
        if not self._use_wallet_budget:
            return equity
        wb = cfg.get("wallet_balance")
        if wb is None or not math.isfinite(float(wb)):
            return equity
        return max(0.0, max(0.0, float(wb)) + max(0.0, open_val))

    def _available_cash_conn(self, conn: sqlite3.Connection) -> float:
        """Свободный USDC под новые заявки за вычетом открытых лимиток.

        Задействует весь свободный баланс кошелька (включая прибыль и пополнения сверх стартового бюджета).
        """
        budget_cash, _equity, _oc, _ov = self._account(conn)
        cfg = self._cfg(conn)
        ord_locked = float(
            conn.execute(
                """select coalesce(sum(max(0.0, shares - filled_shares) * limit_px), 0)
                   from live_orders where status = 'open'"""
            ).fetchone()[0]
            or 0.0
        )
        wb = cfg.get("wallet_balance")
        if self._use_wallet_budget and wb is not None and math.isfinite(float(wb)):
            return max(0.0, float(wb) - ord_locked)
        return max(0.0, budget_cash - ord_locked)

    def _other_account_books_active(self) -> list[str]:
        """Другие живые книги на том же кошельке _3, которые сейчас включены.

        Архивный live_copy_2 (justdance) намеренно не проверяется: цикл для него
        убран из main.py, а его флаг enabled=1 остался в архивной базе — он не торговый.
        """
        # momoney_live не запускается из main.py (кошелёк _3 закреплён за погодой);
        # проверка оставлена на случай, если книгу включат вручную через API/скрипт.
        active: list[str] = []
        own = self.path.resolve()
        folder = self.path.parent
        path = folder / "momoney_live.sqlite"
        if not path.exists():
            return active
        try:
            if path.resolve() == own:
                return active
            conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=3)
            try:
                row = conn.execute("select enabled from config where id = 1").fetchone()
            finally:
                conn.close()
            if row is not None and int(row[0] or 0) == 1:
                active.append("momoney_live")
        except Exception:
            pass
        return active

    def _pending_redeem_payout_conn(self, conn: sqlite3.Connection) -> float:
        """Сумма выплат ($1/шар) по недавним resolved_win в пределах grace Auto-Redeem.

        Уже подтверждённые REDEEM-активностью рынки не считаем: выплата уже в кошельке,
        иначе она маскировала бы реальную нехватку бюджета.
        """
        cfg = self._cfg(conn)
        redeemed = {c.strip().lower() for c in str(cfg.get("redeemed") or "").split(",") if c.strip()}
        now = time.time()
        total = 0.0
        for row in conn.execute(
            """select condition_id, shares, closed_at from positions
               where status = 'closed' and close_reason = 'resolved_win' and shares > 0.05"""
        ):
            if str(row["condition_id"] or "").strip().lower() in redeemed:
                continue
            raw = str(row["closed_at"] or "")
            if not raw:
                continue
            try:
                ts = datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
            except ValueError:
                continue
            if (now - ts) < REDEEM_SETTLE_GRACE_SEC:
                total += float(row["shares"] or 0.0)
        return total

    def _wallet_shortfall_details_conn(self, conn: sqlite3.Connection) -> dict[str, float]:
        cfg = self._cfg(conn)
        budget = float(cfg["budget"])
        wb = cfg.get("wallet_balance")
        closed_pnl = float(
            conn.execute(
                "select coalesce(sum(pnl), 0) from positions where status = 'closed'"
            ).fetchone()[0]
            or 0.0
        )
        _cash, _equity, open_cost, _open_val = self._account(conn)
        expected_total = min(budget, max(0.0, budget + closed_pnl))
        pending_redeem = self._pending_redeem_payout_conn(conn)
        if wb is None or not math.isfinite(float(wb)):
            return {
                "budget": budget,
                "closed_pnl": closed_pnl,
                "expected_total": expected_total,
                "open_cost": open_cost,
                "pending_redeem": pending_redeem,
                "actual": 0.0,
                "shortfall": 0.0,
            }
        actual = max(0.0, float(wb)) + max(0.0, open_cost) + pending_redeem
        shortfall = round(max(0.0, expected_total - actual), 2)
        return {
            "budget": budget,
            "closed_pnl": closed_pnl,
            "expected_total": expected_total,
            "open_cost": open_cost,
            "pending_redeem": pending_redeem,
            "actual": actual,
            "shortfall": shortfall,
        }

    def _wallet_guard_reason_conn(self, conn: sqlite3.Connection) -> str:
        """Причина, по которой новые входы запрещены (другой счёт, нет баланса или блокировка по плану)."""
        cfg = self._cfg(conn)
        wb = cfg.get("wallet_balance")
        others = self._other_account_books_active()
        if others:
            return "на кошельке _3 включена другая книга: " + ", ".join(others)
        if wb is None or not math.isfinite(float(wb)):
            return ""
        d = self._wallet_shortfall_details_conn(conn)
        shortfall = d["shortfall"]
        if shortfall > WALLET_IDLE_TOLERANCE:
            parts = f"свободно ${float(wb):.2f} + в позициях ${d['open_cost']:.2f}"
            if d["pending_redeem"] > 0.005:
                parts += f" + к выкупу ${d['pending_redeem']:.2f}"
            if d["expected_total"] < d["budget"] - 0.005:
                pnl_str = f"{'-' if d['closed_pnl'] < 0 else '+'}${abs(d['closed_pnl']):.2f}"
                return (
                    f"кошелёк: {parts} < ожидаемых ${d['expected_total']:.2f} "
                    f"(бюджет ${d['budget']:.2f}, closed PnL {pnl_str}; нехватка ${shortfall:.2f})"
                )
            return f"кошелёк: {parts} < бюджета ${d['budget']:.2f} (нехватка ${shortfall:.2f})"
        return ""

    def _set_risk_mode_conn(self, conn: sqlite3.Connection, active: bool) -> None:
        conn.execute("update config set risk_mode = ? where id = 1", (1 if active else 0,))
        self.risk_mode = bool(active)

    def _wallet_shortfall_conn(self, conn: sqlite3.Connection) -> float:
        return self._wallet_shortfall_details_conn(conn)["shortfall"]

    def _exposure_snapshot_conn(
        self,
        conn: sqlite3.Connection,
        open_positions: list[dict] | None = None,
        open_orders: list[dict] | None = None,
    ) -> tuple[dict[str, int], dict[str, float], dict[str, int], float]:
        """Текущая экспозиция без двойного учёта частично исполненных open-лимиток."""
        if open_positions is None:
            open_positions = [
                dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()
            ]
        if open_orders is None:
            open_orders = [
                dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by id").fetchall()
            ]
        active_event_cnt: dict[str, int] = {}
        active_day_stake: dict[str, float] = {}
        active_city_no_cnt: dict[str, int] = {}
        total_open_stake = 0.0
        open_pos_cids: set[str] = set()
        for pos in open_positions:
            cid = str(pos["condition_id"])
            open_pos_cids.add(cid)
            ek = str(pos["event_key"])
            active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
            td = str(pos["target_date"])
            active_day_stake[td] = active_day_stake.get(td, 0.0) + float(pos["stake"])
            if str(pos["side"]) == "No":
                ck = str(pos["city_key"])
                active_city_no_cnt[ck] = active_city_no_cnt.get(ck, 0) + 1
            total_open_stake += float(pos["stake"])
        for order in open_orders:
            cid = str(order["condition_id"])
            rem_shares = max(0.0, float(order["shares"] or 0.0) - float(order["filled_shares"] or 0.0))
            rem_stake = rem_shares * float(order["limit_px"] or 0.0)
            td = str(order["target_date"])
            active_day_stake[td] = active_day_stake.get(td, 0.0) + rem_stake
            total_open_stake += rem_stake
            if cid not in open_pos_cids:
                ek = str(order["event_key"])
                active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
                if str(order["side"]) == "No":
                    ck = str(order["city_key"])
                    active_city_no_cnt[ck] = active_city_no_cnt.get(ck, 0) + 1
        return active_event_cnt, active_day_stake, active_city_no_cnt, total_open_stake

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        cfg = self._cfg(conn)
        cash, equity, _oc, _ov = self._account(conn)
        conn.execute(
            "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, ?)",
            (_now_iso(), round(cash, 4), round(equity, 4), cfg.get("wallet_balance")),
        )
        conn.execute(
            """delete from equity
               where id != (select min(id) from equity)
                 and id not in (select id from (select id from equity order by id desc limit 50000))"""
        )

    def record_equity(self) -> None:
        with self._lock, self._connect() as conn:
            self._snapshot_equity_conn(conn)

    def is_enabled(self) -> bool:
        with self._lock, self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn)["enabled"]))

    def _read_risk_mode(self) -> bool:
        with self._lock, self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn).get("risk_mode") or 0))

    def set_enabled(self, enabled: bool) -> dict:
        cancelled = 0
        with self._op_lock:
            if enabled:
                # Лимит из .env применяется до включения, иначе старый config.budget может сразу
                # заблокировать входы расхождением с кошельком.
                self.sync_budget()
            # Сначала атомарно фиксируем новый статус в БД: при паузе параллельный цикл
            # немедленно перестанет ставить новые ордера, даже если сетевая отмена займёт время.
            with self._lock, self._connect() as conn:
                conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
                # risk_mode снимается только следующим свежим снимком в apply_snapshot_cycle:
                # ручное включение при устаревшем weather.sqlite не должно на секунды открывать входы.
                if enabled and conn.execute("select 1 from equity limit 1 offset 1").fetchone() is None:
                    # «Сброс статистики»: первая запись новой сессии начинается с текущего момента,
                    # стартовая кривая остаётся одна точка равенства бюджета.
                    now_iso = _now_iso()
                    conn.execute("update config set started_at = ? where id = 1", (now_iso,))
                    conn.execute("update equity set observed_at = ? where id = (select min(id) from equity)", (now_iso,))
                self._log_event_conn(conn, "toggle", "включена" if enabled else "поставлена на паузу")
            if not enabled:
                cancelled = self.cancel_all_open_orders("пауза реальной торговли")
        _ping(f"[Реал погода] {'включена' if enabled else 'на паузе'}")
        out = self.summary()
        if cancelled:
            out["cancelled"] = cancelled
        return out

    def _has_tracked_orders_conn(self, conn: sqlite3.Connection, now: float) -> tuple[bool, bool]:
        """Возвращает (has_open, has_tracked) — есть ли открытые или недавно снятые ордера с недофиллом."""
        has_open = (
            conn.execute("select 1 from live_orders where order_id <> '' and status = 'open' limit 1").fetchone()
            is not None
        )
        if has_open:
            return True, True
        cancel_cutoff_iso = datetime.fromtimestamp(
            now - ORDER_MATCH_AFTER_CANCEL_SEC, tz=timezone.utc
        ).isoformat(timespec="seconds")
        has_recent_cancelled = (
            conn.execute(
                """select 1 from live_orders
                   where order_id <> '' and status = 'cancelled'
                     and filled_shares + 0.05 < shares and updated_at >= ?
                   limit 1""",
                (cancel_cutoff_iso,),
            ).fetchone()
            is not None
        )
        return False, has_recent_cancelled

    def refresh_wallet(self) -> dict:
        with self._op_lock:
            info = self._exec().balance_now()
            now_ts = time.time()
            now = _now_iso()
            if not info.get("ok"):
                with self._lock, self._connect() as conn:
                    conn.execute(
                        "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                        (now, _safe_text(info.get("message") or "wallet check failed")),
                    )
                return info

            need_resync = False
            with self._lock, self._connect() as conn:
                conn.execute(
                    """update config set wallet_balance = ?, wallet_allowance = ?,
                       wallet_checked_at = ? where id = 1""",
                    (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                )
                prev_err = str(self._cfg(conn).get("last_error") or "")
                if prev_err.startswith("Баланс не прочитан"):
                    conn.execute("update config set last_error = '' where id = 1")
                shortfall = self._wallet_shortfall_conn(conn)
                if shortfall > WALLET_IDLE_TOLERANCE:
                    _has_open, has_tracked = self._has_tracked_orders_conn(conn, now_ts)
                    need_resync = has_tracked

            if need_resync:
                try:
                    sync_res = self._sync_orders_and_fills_locked(force_match=True)
                except Exception:
                    log.warning("weather_live: пересинхронизация ордеров в refresh_wallet не удалась", exc_info=True)
                    sync_res = {"fills": 0}
                if sync_res.get("fills"):
                    re_info = self._exec().balance_now()
                    if re_info.get("ok"):
                        info = re_info
                        now = _now_iso()
                        with self._lock, self._connect() as conn:
                            conn.execute(
                                """update config set wallet_balance = ?, wallet_allowance = ?,
                                   wallet_checked_at = ? where id = 1""",
                                (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                            )

            guard = ""
            ping_msg = ""
            with self._lock, self._connect() as conn:
                guard = self._wallet_guard_reason_conn(conn)
                has_open, _has_tracked = self._has_tracked_orders_conn(conn, time.time())
                if guard:
                    conn.execute("update config set last_error = ? where id = 1", (_safe_text(guard),))
                    self._budget_guard_streak += 1
                    is_other_book = guard.startswith("на кошельке _3 включена")
                    ready_to_alert = is_other_book or (not has_open) or (self._budget_guard_streak >= 2)
                    if ready_to_alert and (
                        self._last_budget_alert is None
                        or time.time() - self._last_budget_alert >= 3600.0
                    ):
                        self._last_budget_alert = time.time()
                        self._budget_alert_active = True
                        ping_msg = f"[Реал погода] входы заблокированы: {guard}"
                else:
                    self._budget_guard_streak = 0
                    # Причина блокировки ушла (пополнили кошелёк/выкупили шары) — старый
                    # guard-текст в last_error не должен висеть.
                    prev_err = str(self._cfg(conn).get("last_error") or "")
                    if prev_err.startswith(("кошелёк:", "на кошельке _3 включена")):
                        conn.execute("update config set last_error = '' where id = 1")
                    if self._budget_alert_active:
                        self._budget_alert_active = False
                        self._last_budget_alert = None
                        _cash, _eq, open_cost, _ov = self._account(conn)
                        wb = float(self._cfg(conn).get("wallet_balance") or 0.0)
                        ping_msg = (
                            f"[Реал погода] входы разблокированы: "
                            f"кошелёк ${wb:.2f} + в позициях ${open_cost:.2f}"
                        )

        if ping_msg:
            _ping(ping_msg)
        if guard:
            return {**info, "guard": guard, "walletBalance": info.get("balance"), "message": guard}
        return info

    def _redeem_grace_expired(self, cid: str) -> bool:
        """Прошло ли REDEEM_SETTLE_GRACE_SEC с закрытия winning-позиции этого рынка."""
        with self._lock, self._connect(readonly=True) as conn:
            row = conn.execute(
                """select max(closed_at) as closed_at from positions
                   where condition_id = ? and status = 'closed' and close_reason = 'resolved_win'""",
                (str(cid),),
            ).fetchone()
        raw = str(row["closed_at"] or "") if row else ""
        if not raw:
            return False
        try:
            ts = datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return False
        return (time.time() - ts) >= REDEEM_SETTLE_GRACE_SEC

    def prune_redeemable(self) -> list[str]:
        """Убирает из диагностического списка рынки с подтверждённым REDEEM или истёкшим grace.

        Баланс CONDITIONAL через CLOB у _3 ненадёжен (0 и при открытых позициях),
        поэтому факт выкупа берём из Data API v2 (REDEEM в истории кошелька),
        а запасной критерий — истекший grace-период после резолва.
        Устаревшие записи из config.redeemed (старше grace) тоже чистятся, чтобы
        поле не росло бесконечно.
        """
        with self._lock, self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            stored = [c.strip() for c in str(cfg.get("redeemable") or "").split(",") if c.strip()]
            redeemed_list = [c.strip() for c in str(cfg.get("redeemed") or "").split(",") if c.strip()]
        if not stored and not redeemed_list:
            return []
        redeemed_lc = {c.lower() for c in redeemed_list}
        keep: list[str] = []
        for cid in stored:
            if cid.lower() in redeemed_lc or self._redeem_grace_expired(cid):
                continue
            keep.append(cid)
        keep_redeemed: list[str] = [
            cid for cid in redeemed_list if not self._redeem_grace_expired(cid)
        ]
        dropped = [cid for cid in stored if cid not in keep]
        for cid in dropped:
            self._redeem_state.pop(cid, None)
        if keep != stored or keep_redeemed != redeemed_list:
            with self._lock, self._connect() as conn:
                conn.execute(
                    "update config set redeemable = ?, redeemed = ?, redeem_checked_at = ? where id = 1",
                    (",".join(keep), ",".join(keep_redeemed), _now_iso()),
                )
        return keep

    def _mark_redeemed_conn(self, conn: sqlite3.Connection, cid: str) -> None:
        cid_clean = str(cid or "").strip()
        if not cid_clean:
            return
        cfg = self._cfg(conn)
        redeemed = [c.strip() for c in str(cfg.get("redeemed") or "").split(",") if c.strip()]
        if cid_clean.lower() in {c.lower() for c in redeemed}:
            return
        redeemed.append(cid_clean)
        conn.execute(
            "update config set redeemed = ?, redeem_checked_at = ? where id = 1",
            (",".join(sorted(redeemed)), _now_iso()),
        )
        self._log_event_conn(
            conn,
            "redeem",
            "выкуп подтверждён Data API v2 (REDEEM в истории кошелька)",
            cid_clean,
        )

    def cancel_all_open_orders(self, reason: str = "отмена всех ордеров") -> int:
        """Снять открытые лимитки и отметить снятыми только подтверждённые биржей."""
        with self._op_lock:
            return self._cancel_all_open_orders_locked(reason)

    def _cancel_all_open_orders_locked(self, reason: str = "отмена всех ордеров") -> int:
        with self._lock, self._connect(readonly=True) as conn:
            rows = [dict(r) for r in conn.execute("select * from live_orders where status = 'open'").fetchall()]
        if not rows:
            return 0
        ex = self._exec()
        cancel_ids = [str(r.get("order_id") or "") for r in rows if r.get("order_id")]
        still_open: set[str] | None = None
        if cancel_ids:
            if hasattr(ex, "confirm_cancelled"):
                still_open = ex.confirm_cancelled(cancel_ids)
                if still_open is None:
                    still_open = {oid.lower() for oid in cancel_ids}
            else:
                for oid in cancel_ids:
                    ex.cancel_order(oid)
                still_open = {oid.lower() for oid in cancel_ids}
        # Неподтверждённые заявки всё ещё могут стоять на бирже: строку не закрываем.
        confirmed = {oid.lower() for oid in cancel_ids}
        if still_open is not None:
            confirmed -= {str(oid).lower() for oid in still_open}
        cancelled = 0
        failed: list[str] = []
        with self._lock, self._connect() as conn:
            for row in rows:
                oid = str(row.get("order_id") or "")
                if not oid or oid.lower() not in confirmed:
                    failed.append(oid[:12] or f"#{row['id']}")
                    continue
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                    (reason, _now_iso(), row["id"]),
                )
                cancelled += 1
            if failed:
                prev = int(self._cfg(conn).get("cancel_errors") or 0)
                total = prev + len(failed)
                conn.execute(
                    "update config set last_error = ?, cancel_errors = cancel_errors + ? where id = 1",
                    (_safe_text(f"отмена не подтверждена: {', '.join(failed)}"), len(failed)),
                )
                if prev // CANCEL_ALERT_EVERY != total // CANCEL_ALERT_EVERY:
                    _ping(
                        f"[Реал погода] отмена не подтверждена биржей: {len(failed)} заявок "
                        f"(всего {total}); повторных заявок нет, проверьте стакан"
                    )
            else:
                conn.execute("update config set cancel_errors = 0 where id = 1")
                prev_err = str(self._cfg(conn).get("last_error") or "")
                if prev_err.startswith("отмена не подтверждена"):
                    conn.execute("update config set last_error = '' where id = 1")
            self._log_event_conn(
                conn, "cancel_all",
                f"{reason} (снято {cancelled}, не подтверждено {len(failed)})",
            )
        if cancel_ids:
            for oid in cancel_ids:
                self._match_checked.pop(oid.strip().lower(), None)
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("weather_live: sync после cancel_all не удался", exc_info=True)
        return cancelled

    # ---------- Учёт филлов: один филл CLOB не пишется дважды ----------

    def _open_orders_for_token(self, token_id: str) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            return [
                dict(r)
                for r in conn.execute(
                    "select * from live_orders where status = 'open' and token_id = ?",
                    (str(token_id),),
                ).fetchall()
            ]

    def _quote_one(self, token: str) -> dict:
        """Живые bid/ask одного токена: через исполнитель, иначе общий CLOB-клиент."""
        ex = self._exec()
        try:
            if hasattr(ex, "fetch_quotes"):
                return ex.fetch_quotes([token]).get(token) or {}
        except Exception:
            return {}
        try:
            from app.copytrade import fetch_clob_quotes
            return fetch_clob_quotes([token]).get(token) or {}
        except Exception:
            return {}

    def reset_stop_pauses(self) -> None:
        """Сбрасывает паузу стопов (например, при ручном refresh из дашборда)."""
        self._stop_failures.clear()
        self._stop_paused_until.clear()
        self._stop_alerted.clear()

    def _cancel_token_open_orders_before_stop(self, token: str) -> None:
        """Снимает остаточную открытую лимитку по токену перед стоп-продажей."""
        open_tok_orders = self._open_orders_for_token(token)
        if not open_tok_orders:
            return
        ex = self._exec()
        cancel_ids = [str(r.get("order_id") or "") for r in open_tok_orders if r.get("order_id")]
        still_open: set[str] = set()
        if cancel_ids:
            if hasattr(ex, "confirm_cancelled"):
                res_open = ex.confirm_cancelled(cancel_ids)
                still_open = {oid.lower() for oid in cancel_ids} if res_open is None else {str(x).lower() for x in res_open}
            else:
                for oid in cancel_ids:
                    ex.cancel_order(oid)
                still_open = {oid.lower() for oid in cancel_ids}
        with self._lock, self._connect() as conn:
            for row in open_tok_orders:
                oid = str(row.get("order_id") or "")
                if oid and oid.lower() in still_open:
                    continue
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                    ("отмена перед стопом", _now_iso(), row["id"]),
                )
        if cancel_ids:
            for oid in cancel_ids:
                self._match_checked.pop(oid.strip().lower(), None)
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("weather_live: sync после отмены лимитки перед стопом не удался", exc_info=True)

    def _execute_stop(self, pos: dict, now: float, fresh: dict | None = None) -> dict:
        """Стоп-продажа FAK SELL по живому bid, с комиссией тейкера SELL в PnL."""
        ex = self._exec()
        token = str(pos["token_id"])
        now_ts = time.time()
        if self._stop_failures.get(token, 0) >= STOP_MAX_FAILURES:
            paused_until = self._stop_paused_until.get(token, 0.0)
            if paused_until > 0.0 and now_ts >= paused_until:
                self._stop_paused_until.pop(token, None)
                self._stop_failures.pop(token, None)
                self._stop_alerted.discard(token)
            else:
                return {"stopped": False, "paused": True}
        if now_ts - self._stop_attempt_at.get(token, 0.0) < self._stop_cooldown_sec:
            return {"stopped": False}
        self._stop_attempt_at[token] = now_ts
        with self._lock, self._connect(readonly=True) as conn:
            cur = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token,)
            ).fetchone()
        if cur is None:
            return {"stopped": False}
        q = fresh if fresh is not None else self._quote_one(token)
        fresh_bid = q.get("bid")
        ask_now = q.get("ask")
        if fresh_bid is not None and not (0 < float(fresh_bid) < 1):
            fresh_bid = None
        if ask_now is not None and not (0 < float(ask_now) < 1):
            ask_now = None
        p_now = float(
            pos.get("p_now")
            if pos.get("p_now") is not None
            else (cur["p_ens_now"] if cur["p_ens_now"] is not None else cur["p_ens_entry"])
        )
        # Стоп решается строго по живому bid из CLOB (без слепого FAK по устаревшему снимку).
        bid_for_rule = fresh_bid
        if (
            bid_for_rule is None
            or float(bid_for_rule) < 0.05
            or (float(cur["p_ens_entry"]) - p_now) < we.STOP_PROB_DROP - 1e-9
            or p_now > float(bid_for_rule) - we.STOP_BID_MARGIN + 1e-9
        ):
            return {"stopped": False}
        min_px = float(bid_for_rule)
        if min_px < 0.01:
            return {"stopped": False}
        # Если по этому токену ещё висит недозаполненная лимитка, снимаем её до стоп-продажи,
        # иначе поздний филл придёт на уже закрытую позицию.
        self._cancel_token_open_orders_before_stop(token)
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token,)
            ).fetchone()
            if cur is None:
                return {"stopped": False}
            if fresh_bid is not None:
                mk_now = (float(fresh_bid) + float(ask_now)) / 2.0 if ask_now is not None else float(fresh_bid)
                conn.execute(
                    "update positions set mark = ?, p_ens_now = ? where token_id = ? and status = 'open'",
                    (float(mk_now), round(p_now, 4), token),
                )
        pos_sh = float(cur["shares"])
        book_sh = pos_sh
        fail_key = token
        # Перед FAK SELL продаём min(книга, баланс токена на кошельке), но только если баланс
        # правдоподобен: CLOB get_balance_allowance(CONDITIONAL) у кошельков _3 отдаёт 0 даже
        # при открытых позициях. Ноль считаем «не прочитано» и продаём по книге — реальный
        # остаток токена ограничит market_sell_fak на стороне биржи.
        if hasattr(ex, "conditional_balance"):
            bal = ex.conditional_balance(token)
            if bal is not None and float(bal) > 0.05:
                book_sh = round(min(book_sh, float(bal)), 4)
                if book_sh <= 0.01:
                    return {"stopped": False}
        res_s = ex.market_sell_fak(token, book_sh, min_px)
        if not res_s.get("ok"):
            sold_part = float(res_s.get("shares") or 0.0)
            if sold_part <= 0.05:
                err = _safe_text(res_s.get("reason") or res_s.get("status") or "stop sell failed")
                failures = self._stop_failures.get(fail_key, 0) + 1
                self._stop_failures[fail_key] = failures
                if failures >= STOP_MAX_FAILURES:
                    self._stop_paused_until[fail_key] = now_ts + STOP_PAUSE_SEC
                    if fail_key not in self._stop_alerted:
                        self._stop_alerted.add(fail_key)
                        _ping(
                            f"[Реал погода] стоп {token[:12]}… не исполняется {failures} раз подряд "
                            f"(пауза {int(STOP_PAUSE_SEC // 60)} мин): {err}"
                        )
                return {"stopped": False, "err": err}
            # FAK мог продать часть и ответить без ok: закрываем только фактически проданные шары.
            res_s = {**res_s, "ok": True}
        self._stop_failures.pop(fail_key, None)
        self._stop_paused_until.pop(fail_key, None)
        self._stop_alerted.discard(fail_key)
        cpx = float(res_s.get("fill_price") or min_px)
        sold_exec = min(book_sh, float(res_s.get("shares") or book_sh))
        if sold_exec <= 0.05:
            return {"stopped": False}
        with self._lock, self._connect() as conn:
            # Перечитываем позицию внутри финальной транзакции, чтобы не затереть
            # параллельный филл и не переписать уже закрытую строку.
            cur_live = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token,)
            ).fetchone()
            if cur_live is None:
                return {"stopped": False}
            cur = cur_live
            pos_sh = float(cur["shares"])
            sold = min(pos_sh, sold_exec)
            if sold <= 0.05:
                return {"stopped": False}
            # Комиссия тейкера SELL: единая формула с бумагой (taker_sell_net_proceeds).
            proceeds, sell_fee = taker_sell_net_proceeds(sold, cpx, FEE_RATE_WEATHER)
            stake0 = float(cur["stake"])
            fee0 = float(cur["fee"] or 0.0)
            partial = sold + 0.05 < pos_sh
            if partial:
                part = (sold / pos_sh) if pos_sh > 1e-9 else 1.0
                cost = stake0 * part
                fee_part = fee0 * part
                pnl = proceeds - cost - fee_part
                remain_sh = pos_sh - sold
                remain_px = (stake0 - cost) / remain_sh if remain_sh > 1e-9 else cpx
                slice_id = f"{token}:stop:{res_s.get('order_id') or time.time_ns()}"
                conn.execute(
                    """insert or ignore into positions (
                         token_id, condition_id, event_key, city, city_key, target_date,
                         bucket_label, title, side, p_ens_entry, p_ens_now, price,
                         shares, stake, fee, mark, opened_at, status, closed_at,
                         close_price, pnl, close_reason, order_id
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'closed', ?, ?, ?, ?, ?)""",
                    (
                        slice_id,
                        cur["condition_id"],
                        cur["event_key"],
                        cur["city"],
                        cur["city_key"],
                        cur["target_date"],
                        cur["bucket_label"],
                        cur["title"],
                        cur["side"],
                        cur["p_ens_entry"],
                        cur["p_ens_now"],
                        float(cur["price"]),
                        sold,
                        cost,
                        fee_part + sell_fee,
                        cpx,
                        cur["opened_at"],
                        _now_iso(),
                        cpx,
                        pnl,
                        "model_stop",
                        str(res_s.get("order_id") or ""),
                    ),
                )
                conn.execute(
                    """update positions set shares = ?, stake = ?, fee = ?, price = ?, mark = ?
                       where token_id = ? and status = 'open'""",
                    (
                        remain_sh,
                        max(0.0, stake0 - cost),
                        max(0.0, fee0 - fee_part),
                        remain_px,
                        cpx,
                        token,
                    ),
                )
            else:
                # Закрываем всю позицию целиком: списываем полную стоимость stake0 и fee0,
                # чтобы микро-остаток <= 0.05 шара не искажал PnL и cash.
                cost = stake0
                fee_part = fee0
                pnl = proceeds - cost - fee_part
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, fee = ?, close_reason = ?, mark = ?
                       where token_id = ? and status = 'open'""",
                    (_now_iso(), cpx, pnl, fee_part + sell_fee, "model_stop", cpx, token),
                )
            self._log_event_conn(
                conn,
                "stop_sell",
                f"{cur['side']} {cur['bucket_label']} @{cpx:.2f} ({pnl:+.2f}$)" + (" частично" if partial else ""),
                str(cur["condition_id"]),
            )
            self._snapshot_equity_conn(conn)
        _ping(
            f"[Реал погода] {cur['city']} · {cur['bucket_label']}: СТОП-продажа "
            f"{str(cur['side']).upper()} @{cpx:.2f} ({pnl:+.2f} $)"
        )
        return {
            "stopped": True,
            "event": f"stop-sell {cur['side']} @{cpx:.2f} ({pnl:+.2f}$)" + (" частично" if partial else ""),
            "pnl": pnl,
        }

    def _p_side(self, condition_id: str, side: str, fallback: float) -> float:
        row = self._latest_rows.get(condition_id)
        if row is not None and row.get("p_ens_yes") is not None:
            p_yes = float(row["p_ens_yes"])
            return round(p_yes if side == "Yes" else (1.0 - p_yes), 4)
        return round(float(fallback), 4)

    def _record_position_fill_conn(
        self,
        conn: sqlite3.Connection,
        order: dict,
        *,
        price: float,
        shares: float,
        stake: float,
        fee: float = 0.0,
        order_id: str = "",
    ) -> bool:
        """Пишет реальный филл в позицию. Закрытую строку не переписывает."""
        token = str(order["token_id"])
        existing = conn.execute("select * from positions where token_id = ?", (token,)).fetchone()
        if existing is not None:
            if str(existing["status"]) != "open":
                self._log_event_conn(
                    conn,
                    "late_fill",
                    f"{order['side']} {shares:.2f} @{price:.2f} не добавлен: позиция уже закрыта",
                    str(order.get("condition_id") or ""),
                )
                return False
            new_stake = float(existing["stake"]) + stake
            new_shares = float(existing["shares"]) + shares
            new_fee = float(existing["fee"] or 0.0) + fee
            new_price = new_stake / max(new_shares, 1e-9)
            conn.execute(
                """update positions
                   set price = ?, shares = ?, stake = ?, fee = ?, mark = ?, order_id = ?
                   where token_id = ?""",
                (new_price, new_shares, new_stake, new_fee, price, order_id or existing["order_id"], token),
            )
            return True
        p_entry = self._p_side(str(order["condition_id"]), str(order["side"]), float(order["p_ens_placed"]))
        conn.execute(
            """insert into positions (
                 token_id, condition_id, event_key, city, city_key, target_date,
                 bucket_label, title, side, p_ens_entry, p_ens_now, price, shares,
                 stake, fee, mark, opened_at, status, closed_at, close_price,
                 pnl, close_reason, order_id
               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, '', ?)""",
            (
                token,
                str(order["condition_id"]),
                str(order["event_key"]),
                str(order["city"]),
                str(order["city_key"]),
                str(order["target_date"]),
                str(order["bucket_label"]),
                str(order.get("title") or ""),
                str(order["side"]),
                p_entry,
                p_entry,
                price,
                shares,
                stake,
                fee,
                price,
                _now_iso(),
                order_id,
            ),
        )
        return True

    def _book_order_match_conn(self, conn: sqlite3.Connection, order: dict, snap: dict) -> bool:
        oid = str(order.get("order_id") or "").strip().lower()
        if not oid:
            return False
        try:
            matched = float(snap.get("shares") or 0.0)
        except (TypeError, ValueError):
            return False
        cap = float(order.get("shares") or 0.0)
        if cap > 0:
            matched = min(matched, cap)
        if matched <= 0.01:
            return False
        known = float(
            conn.execute(
                "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
                (oid,),
            ).fetchone()[0]
            or 0.0
        )
        delta = matched - known
        try:
            px = float(snap.get("price") or 0.0)
        except (TypeError, ValueError):
            px = 0.0
        if not (0.0 < px < 1.0):
            px = float(order["limit_px"])
        fully = cap > 0 and matched >= cap - 0.05
        conn.execute(
            """update live_orders
               set filled_shares = case when filled_shares < ? then ? else filled_shares end,
                   fill_px = case when fill_px is null then ? else fill_px end,
                   filled_at = case when filled_at is null then ? else filled_at end,
                   status = case when status in ('open', 'cancelled') and ? then 'filled' else status end,
                   reason = case when status in ('open', 'cancelled') and ? then ? else reason end,
                   updated_at = ?
               where id = ?""",
            (
                matched,
                matched,
                px,
                time.time(),
                1 if fully else 0,
                1 if fully else 0,
                f"исполнено {matched:.2f} шар. @{px:.2f}",
                _now_iso(),
                order["id"],
            ),
        )
        if delta <= 0.01:
            return False
        stake = delta * px
        fill_key = f"order-matched:{oid}:{matched:.4f}"
        if conn.execute("select 1 from clob_fills where fill_key = ?", (fill_key,)).fetchone():
            return False
        token = str(snap.get("token_id") or order.get("token_id") or "")
        conn.execute(
            "insert into clob_fills (fill_key, order_id, condition_id, token_id, shares, price, stake, fee, created_at) "
            "values (?, ?, ?, ?, ?, ?, ?, 0, ?)",
            (fill_key, oid, str(order.get("condition_id") or ""), token, delta, px, stake, _now_iso()),
        )
        ok = self._record_position_fill_conn(
            conn, order, price=px, shares=delta, stake=stake, fee=0.0, order_id=oid
        )
        if ok:
            self._log_event_conn(
                conn,
                "fill",
                f"entry {order['side']} {delta:.2f} @{px:.2f} ({stake:.2f}$) по size_matched",
                str(order.get("condition_id") or ""),
            )
        return ok

    def sync_orders_and_fills(self, *, force_match: bool = False) -> dict:
        """Сверяет открытые и недавно снятые лимитки с биржей и фиксирует реальные филлы."""
        with self._op_lock:
            return self._sync_orders_and_fills_locked(force_match=force_match)

    def _sync_orders_and_fills_locked(self, *, force_match: bool = False) -> dict:
        now = time.time()
        cancel_cutoff_iso = datetime.fromtimestamp(
            now - ORDER_MATCH_AFTER_CANCEL_SEC, tz=timezone.utc
        ).isoformat(timespec="seconds")
        with self._lock, self._connect(readonly=True) as conn:
            tracked = [
                dict(r)
                for r in conn.execute(
                    """select * from live_orders where order_id <> '' and status = 'open'
                       union all
                       select * from live_orders where id in (
                         select id from live_orders
                         where order_id <> '' and status = 'cancelled'
                           and filled_shares + 0.05 < shares and updated_at >= ?
                         order by updated_at desc limit 60
                       )""",
                    (cancel_cutoff_iso,),
                ).fetchall()
            ]
        if not tracked:
            return {"fills": 0, "closed_missing": 0}
        order_by_oid = {str(r["order_id"]).strip().lower(): r for r in tracked if r.get("order_id")}
        ex = self._exec()
        open_on_exchange = ex.fetch_open_order_ids()
        recent_fills = ex.fetch_recent_fills_for_orders(set(order_by_oid.keys()))
        trades_failed = getattr(ex, "last_trades_ok", True) is False
        matches: dict[str, dict | None] = {}
        if hasattr(ex, "fetch_order_matched"):
            for order in tracked:
                oid = str(order.get("order_id") or "").strip().lower()
                if not oid:
                    continue
                if not force_match:
                    last_chk = self._match_checked.get(oid)
                    if order["status"] != "open":
                        if last_chk is not None and now - last_chk < MATCH_RECHECK_SEC:
                            continue
                    elif not trades_failed and open_on_exchange is not None and oid in open_on_exchange:
                        # Ордер подтверждённо стоит в стакане: опрашиваем get_order реже,
                        # чтобы не расходовать rate limit (лента get_trades идёт на каждом синке).
                        if last_chk is not None and now - last_chk < MATCH_RECHECK_SEC:
                            continue
                matches[oid] = ex.fetch_order_matched(str(order.get("order_id") or ""))
                self._match_checked[oid] = now

        new_fills = 0
        closed_missing = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            # 1. Подтверждённые трейды CLOB.
            for f in recent_fills:
                fk = str(f.get("fill_key") or "")
                if not fk or conn.execute("select 1 from clob_fills where fill_key = ?", (fk,)).fetchone():
                    continue
                oid = str(f.get("order_id") or "").strip().lower()
                ord_row = order_by_oid.get(oid)
                if ord_row is None:
                    continue
                sh = float(f.get("shares") or 0.0)
                px = float(f.get("price") or 0.0)
                if sh <= 0 or not (0.0 < px < 1.0):
                    continue
                cap = float(ord_row["shares"] or 0.0)
                trade_known = float(
                    conn.execute(
                        """select coalesce(sum(shares), 0) from clob_fills
                           where lower(order_id) = ? and fill_key not like 'order-matched:%'""",
                        (oid,),
                    ).fetchone()[0]
                    or 0.0
                )
                total_known = float(
                    conn.execute(
                        "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
                        (oid,),
                    ).fetchone()[0]
                    or 0.0
                )
                # size_matched и лента трейдов описывают одни и те же шары (включая частичные филлы).
                # В positions дописываем только то, чего журнал по этой заявке ещё не видел,
                # а покрытую часть синтетики order-matched:% замещаем реальным трейдом.
                trade_after = min(cap, trade_known + sh) if cap > 0 else 0.0
                trade_add = max(0.0, trade_after - trade_known)
                new_to_book = max(0.0, trade_after - total_known)
                covered = max(0.0, trade_add - new_to_book)
                if covered > 1e-9:
                    rem_cov = covered
                    for srow in conn.execute(
                        """select fill_key, shares, stake from clob_fills
                           where lower(order_id) = ? and fill_key like 'order-matched:%' and shares > 0
                           order by created_at asc""",
                        (oid,),
                    ).fetchall():
                        if rem_cov <= 1e-9:
                            break
                        s_sh = float(srow["shares"] or 0.0)
                        take = min(s_sh, rem_cov)
                        new_s_sh = max(0.0, s_sh - take)
                        new_s_st = float(srow["stake"] or 0.0) * (new_s_sh / s_sh) if s_sh > 1e-9 else 0.0
                        conn.execute(
                            "update clob_fills set shares = ?, stake = ? where fill_key = ?",
                            (new_s_sh, new_s_st, srow["fill_key"]),
                        )
                        rem_cov -= take
                if trade_add <= 1e-4:
                    # Сохраняем fill_key с нулевыми шарами, чтобы не перечитывать дубль
                    # и не искажать sum(shares) в clob_fills.
                    conn.execute(
                        "insert into clob_fills (fill_key, order_id, condition_id, token_id, shares, price, stake, fee, created_at) "
                        "values (?, ?, ?, ?, 0, ?, 0, 0, ?)",
                        (
                            fk,
                            oid,
                            str(ord_row.get("condition_id") or ""),
                            str(f.get("token_id") or ord_row["token_id"]),
                            px,
                            _now_iso(),
                        ),
                    )
                    continue
                trade_stake = trade_add * px
                taker = bool(f.get("taker"))
                book_stake = new_to_book * px
                fee = calc_taker_fee(book_stake, px, FEE_RATE_WEATHER) if taker and new_to_book > 1e-4 else 0.0
                conn.execute(
                    "insert into clob_fills (fill_key, order_id, condition_id, token_id, shares, price, stake, fee, created_at) "
                    "values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        fk,
                        oid,
                        str(ord_row.get("condition_id") or ""),
                        str(f.get("token_id") or ord_row["token_id"]),
                        trade_add,
                        px,
                        trade_stake,
                        fee,
                        _now_iso(),
                    ),
                )
                ok = False
                if new_to_book > 1e-4:
                    ok = self._record_position_fill_conn(
                        conn, ord_row, price=px, shares=new_to_book, stake=book_stake, fee=fee, order_id=oid
                    )
                new_filled = min(cap, max(total_known, trade_after))
                fully = new_filled >= cap - 0.05
                conn.execute(
                    """update live_orders
                       set filled_shares = ?, fill_px = ?, filled_at = ?,
                           status = case when ? then 'filled' else status end,
                           reason = case when ? then ? else reason end,
                           updated_at = ? where id = ?""",
                    (
                        new_filled,
                        px,
                        now,
                        1 if fully else 0,
                        1 if fully else 0,
                        f"исполнено {new_filled:.2f} шар. @{px:.2f}",
                        _now_iso(),
                        ord_row["id"],
                    ),
                )
                if ok:
                    new_fills += 1
                    self._log_event_conn(
                        conn,
                        "fill",
                        f"{ord_row['side']} {new_to_book:.2f} @{px:.2f} ({book_stake:.2f}$) по ленте",
                        str(ord_row.get("condition_id") or ""),
                    )
                    notices.append(
                        f"[Реал погода] филл {ord_row['city']} · {ord_row['bucket_label']} "
                        f"{ord_row['side'].upper()} {new_to_book:.2f} шар. @{px:.2f} ({book_stake:.2f} $)"
                    )

            # 1b. size_matched заявки (часто раньше ленты).
            for order in tracked:
                oid = str(order.get("order_id") or "").strip().lower()
                snap = matches.get(oid)
                if not snap:
                    continue
                if self._book_order_match_conn(conn, order, snap):
                    new_fills += 1
                    notices.append(
                        f"[Реал погода] филл {order['city']} · {order['bucket_label']} "
                        f"{order['side'].upper()} {float(snap.get('shares') or 0):.2f} шар. по заявке"
                    )

            # 2. Заявка числится open в БД, но её нет в стакане. Пустой стакан после
            # рестарта и LIVE/молчание get_order оставляют заявку открытой.
            if open_on_exchange is not None:
                for r in tracked:
                    if r["status"] != "open":
                        continue
                    oid = str(r["order_id"]).strip().lower()
                    if oid in open_on_exchange:
                        continue
                    if now - float(r["placed_at"] or 0.0) < 4.0:
                        continue
                    cur = conn.execute(
                        "select filled_shares, shares, status from live_orders where id = ?", (r["id"],)
                    ).fetchone()
                    if cur is None or cur["status"] != "open":
                        continue
                    fs = float(cur["filled_shares"] or 0.0)
                    if keep_open_despite_missing(matches.get(oid), fs, float(cur["shares"] or 0.0)):
                        continue
                    new_st = "filled" if fs > 0.01 else "cancelled"
                    why = f"исполнено ({fs:.2f} шар.)" if fs > 0.01 else "снят биржей / истёк"
                    conn.execute(
                        "update live_orders set status = ?, reason = ?, updated_at = ? where id = ?",
                        (new_st, why, _now_iso(), r["id"]),
                    )
                    closed_missing += 1

            if new_fills:
                self._snapshot_equity_conn(conn)

        for msg in notices:
            _ping(msg)
        return {"fills": new_fills, "closed_missing": closed_missing}

    # ---------- Торговый цикл по последнему снимку модели ----------

    def note_snapshot(self, ts: float | None) -> None:
        if ts is not None:
            self._latest_snapshot_ts = float(ts)

    def enter_risk_mode(self, age: float | None) -> bool:
        """Переход в risk-only: фиксируем причину, снимаем лимитки, оповещаем один раз.

        Возвращает True при первом переходе (нужно провести risk-only цикл).
        """
        reason = (
            "снимок weather.sqlite не найден"
            if age is None
            else f"снимок weather.sqlite устарел на {age:.0f} с (> {SNAPSHOT_STALE_SEC:.0f} с)"
        )
        with self._op_lock:
            has_activity = False
            with self._lock, self._connect() as conn:
                cfg = self._cfg(conn)
                first = not bool(int(cfg.get("risk_mode") or 0))
                has_activity = bool(int(cfg.get("enabled") or 0)) or bool(
                    conn.execute("select 1 from positions where status = 'open' limit 1").fetchone()
                    or conn.execute("select 1 from live_orders where status = 'open' limit 1").fetchone()
                )
                if first:
                    self._set_risk_mode_conn(conn, True)
                    self.risk_since = _now_iso()
                    conn.execute(
                        "update config set last_error = ?, risk_since = ? where id = 1",
                        (_safe_text(reason), self.risk_since),
                    )
                    self._log_event_conn(conn, "risk_mode", reason)
                else:
                    raw_since = conn.execute("select risk_since from config where id = 1").fetchone()
                    self.risk_since = str(raw_since["risk_since"]) if raw_since and raw_since["risk_since"] else self.risk_since
            if first:
                self._risk_armed_at = time.time()
                if has_activity:
                    _ping(f"[Реал погода] риск-режим: {reason}; новые входы запрещены, открытые лимитки снимаются")
                try:
                    self.cancel_all_open_orders("risk-only: снимок устарел")
                except Exception:
                    log.warning("weather_live: отмена лимиток в risk-only не удалась", exc_info=True)
            return first

    def _cancel_selected_orders(self, cancel_list: list[tuple[dict, str]]) -> int:
        """Снимает выбранные открытые лимитки с подтверждением биржи и синком филлов."""
        if not cancel_list:
            return 0
        ex = self._exec()
        now_iso = _now_iso()
        cancel_ids = [str(o.get("order_id") or "") for o, _ in cancel_list if o.get("order_id")]
        if hasattr(ex, "confirm_cancelled"):
            still_open = ex.confirm_cancelled(cancel_ids)
            if still_open is None:
                still_open = {oid.lower() for oid in cancel_ids}
        else:
            for oid in cancel_ids:
                ex.cancel_order(oid)
            still_open = {oid.lower() for oid in cancel_ids}
        cancelled = 0
        cancel_errors = 0
        with self._lock, self._connect() as conn:
            for order, reason in cancel_list:
                oid = str(order.get("order_id") or "")
                if oid and oid.lower() in still_open:
                    cancel_errors += 1
                    continue
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                    (reason, now_iso, order["id"]),
                )
                self._log_event_conn(conn, "cancel", reason, str(order["condition_id"]))
                cancelled += 1
            if cancel_errors:
                prev = int(self._cfg(conn).get("cancel_errors") or 0)
                total = prev + cancel_errors
                conn.execute(
                    "update config set cancel_errors = cancel_errors + ? where id = 1",
                    (cancel_errors,),
                )
                if prev // CANCEL_ALERT_EVERY != total // CANCEL_ALERT_EVERY:
                    _ping(
                        f"[Реал погода] отмена не подтверждена биржей: {cancel_errors} заявок "
                        f"(всего {total}); повторных заявок нет, проверьте стакан"
                    )
            else:
                conn.execute("update config set cancel_errors = 0 where id = 1")
                prev_err = str(self._cfg(conn).get("last_error") or "")
                if prev_err.startswith("отмена не подтверждена"):
                    conn.execute("update config set last_error = '' where id = 1")
        if cancel_ids:
            for oid in cancel_ids:
                self._match_checked.pop(oid.strip().lower(), None)
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("weather_live: sync после ретрая отмены не удался", exc_info=True)
        return cancelled

    def refresh_marks_and_risk(self, now: float) -> dict:
        """Между снимками модели: ретрай отмен, живой mark, свежий bid для стопа и сверка токенов."""
        with self._op_lock:
            return self._refresh_marks_and_risk_locked(now)

    def _refresh_marks_and_risk_locked(self, now: float) -> dict:
        with self._lock, self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            opens = [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]
            open_orders = [dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by id").fetchall()]
            enabled = bool(int(cfg["enabled"]))
            risk_mode = bool(int(cfg.get("risk_mode") or 0))
            cancel_errors = int(cfg.get("cancel_errors") or 0)

        retried_cancels = 0
        if open_orders:
            if not enabled:
                retried_cancels = self.cancel_all_open_orders("пауза реальной торговли")
            elif risk_mode:
                retried_cancels = self.cancel_all_open_orders("risk-only: снимок устарел")
            else:
                urgent_cancels: list[tuple[dict, str]] = []
                for order in open_orders:
                    reason = ""
                    try:
                        hl = _row_hours_left(order, now)
                    except Exception:
                        hl = 0.0
                    if hl < we.CANCEL_HOURS_LEFT:
                        reason = f"окно закрывается (<{we.CANCEL_HOURS_LEFT:.0f} ч)"
                    elif str(order.get("side") or "") not in LIVE_ALLOWED_SIDES:
                        reason = "сторона больше не торгуется"
                    elif cancel_errors > 0 and self._latest_rows:
                        row = self._latest_rows.get(str(order["condition_id"]))
                        if row is None:
                            reason = "нет котировки в последнем снимке"
                        elif row.get("outcome") in ("Yes", "No", "void"):
                            reason = "рынок решён"
                        else:
                            side = str(order["side"])
                            p_side = float(row["p_ens_yes"]) if side == "Yes" else (1.0 - float(row["p_ens_yes"]))
                            bid_side = row.get("yes_bid" if side == "Yes" else "no_bid")
                            if p_side < float(order["limit_px"]) + we.MAKER_CANCEL_MARGIN - 1e-9:
                                reason = "ансамбль ушёл от лимитки"
                            elif we.maker_order_far_above(bid_side, float(order["limit_px"])):
                                reason = "стакан ушёл далеко вверх от лимитки"
                    if reason:
                        urgent_cancels.append((order, reason))
                if urgent_cancels:
                    retried_cancels = self._cancel_selected_orders(urgent_cancels)

        if not opens or not enabled:
            return {"updated": 0, "stops": 0, "reconciled": 0, "retriedCancels": retried_cancels}
        ex = self._exec()
        tokens = list(dict.fromkeys(str(p["token_id"]) for p in opens if p.get("token_id")))
        try:
            quotes = ex.fetch_quotes(tokens) if hasattr(ex, "fetch_quotes") else {}
        except Exception:
            quotes = {}
        if not quotes:
            return {"updated": 0, "stops": 0, "reconciled": 0, "retriedCancels": retried_cancels}
        stops: list[dict] = []
        updated = 0
        mismatches: list[str] = []
        price_reviews: list[dict] = []
        with self._lock, self._connect() as conn:
            for pos in opens:
                token = str(pos["token_id"])
                q = quotes.get(token) or {}
                bid = q.get("bid")
                ask = q.get("ask")
                bid_ok = bid is not None and 0 < float(bid) < 1
                ask_ok = ask is not None and 0 < float(ask) < 1
                if not bid_ok:
                    continue
                p_now = float(pos["p_ens_now"]) if pos.get("p_ens_now") is not None else float(pos["p_ens_entry"])
                mk = (float(bid) + float(ask)) / 2.0 if ask_ok else float(bid)
                conn.execute(
                    "update positions set mark = ? where token_id = ? and status = 'open'",
                    (float(mk), token),
                )
                updated += 1
                if (
                    float(bid) >= 0.05
                    and (float(pos["p_ens_entry"]) - p_now) >= we.STOP_PROB_DROP - 1e-9
                    and p_now <= float(bid) - we.STOP_BID_MARGIN + 1e-9
                ):
                    stops.append({**pos, "bid": float(bid), "p_now": round(p_now, 4)})
                elif (
                    float(bid) >= 0.05
                    and (float(pos["p_ens_entry"]) - float(bid)) >= STOP_PRICE_REVIEW_GAP - 1e-9
                    and (float(pos["p_ens_entry"]) - p_now) < we.STOP_PROB_DROP - 1e-9
                ):
                    # Модель ещё не пересчиталась (снимок раз в 5 мин), а рынок уже резко
                    # против нас: фиксируем событие для замера задержки, правила входа не меняем.
                    self._price_review_since.setdefault(token, now)
                    price_reviews.append({
                        **pos, "bid": float(bid), "p_now": round(p_now, 4),
                        "since": round(self._price_review_since[token], 1),
                    })
            # Сверка позиций книги с балансом токенов на кошельке. Нулевой ответ
            # get_balance_allowance(CONDITIONAL) у кошельков _3 ненадёжен — не шумим по нему.
            if hasattr(ex, "conditional_balance"):
                for pos in opens:
                    token = str(pos["token_id"])
                    bal = ex.conditional_balance(token)
                    if bal is None or float(bal) <= 0.05:
                        continue
                    diff = float(bal) - float(pos["shares"])
                    if abs(diff) > 0.05:
                        mismatches.append(f"{pos['city']} {pos['bucket_label']}: книга {float(pos['shares']):.2f}, кошелёк {float(bal):.2f}")
            if mismatches:
                note = _safe_text("расхождение токенов: " + "; ".join(mismatches))
                conn.execute("update config set last_error = ? where id = 1", (note,))
                self._log_event_conn(conn, "reconcile", note)
            else:
                cur_err = str(self._cfg(conn).get("last_error") or "")
                if cur_err.startswith("расхождение токенов"):
                    conn.execute("update config set last_error = '' where id = 1")
            # Успешный филл/стоп снимает отметку ожидания разворота.
            open_tokens = {str(p["token_id"]) for p in opens}
            for token in list(self._price_review_since):
                if token not in open_tokens:
                    self._price_review_since.pop(token, None)
                    self._price_review_at.pop(token, None)
                    self._price_review_bid.pop(token, None)
        stops_done = 0
        risk = bool(int(self._cfg_now_safe("risk_mode") or 0))
        for pos in stops:
            q = quotes.get(str(pos["token_id"])) or {}
            res = self._execute_stop({**pos, "risk_only": risk}, now, fresh=q)
            if res.get("stopped"):
                stops_done += 1
                self._price_review_since.pop(str(pos["token_id"]), None)
        logged_reviews = 0
        for pos in price_reviews:
            token = str(pos["token_id"])
            last_at = self._price_review_at.get(token, 0.0)
            last_bid = self._price_review_bid.get(token)
            cur_bid = float(pos["bid"])
            if now - last_at < PRICE_REVIEW_LOG_SEC and (
                last_bid is None or abs(cur_bid - last_bid) < PRICE_REVIEW_BID_STEP - 1e-9
            ):
                continue
            self._price_review_at[token] = now
            self._price_review_bid[token] = cur_bid
            logged_reviews += 1
            with self._lock, self._connect() as conn:
                self._log_event_conn(
                    conn, "price_review",
                    f"{pos['side']} {pos['city']} {pos['bucket_label']}: bid {float(pos['bid']):.2f} "
                    f"при P_ens {float(pos['p_now']):.3f} (вход {float(pos['p_ens_entry']):.3f}), "
                    f"модель ещё не развернулась, ждёт {max(0.0, now - float(pos.get('since') or now)):.0f} с",
                    str(pos.get("condition_id") or ""),
                )
        return {
            "updated": updated,
            "stops": stops_done,
            "reconciled": len(opens) if mismatches else 0,
            "priceReviews": logged_reviews,
            "retriedCancels": retried_cancels,
        }

    def _cfg_now_safe(self, key: str) -> Any:
        try:
            with self._lock, self._connect(readonly=True) as conn:
                return self._cfg(conn).get(key)
        except Exception:
            return None

    def apply_snapshot_cycle(
        self, rows: list[dict], now: float, risk_only: bool = False
    ) -> dict:
        """Переоценка, стопы, отмена ушедших лимиток и новые мейкер-входы по снимку.

        risk_only=True (устаревший/пропавший снимок): открытые лимитки снимаются,
        новые входы запрещены, открытые позиции проверяются стопом по последнему
        известному P_ens и живому bid. Остальные решения не меняются.
        """
        with self._op_lock:
            return self._apply_snapshot_cycle_locked(rows, now, risk_only=risk_only)

    def _apply_snapshot_cycle_locked(
        self, rows: list[dict], now: float, risk_only: bool = False
    ) -> dict:
        now_iso = _now_iso()
        rows_by_cid = {str(r["condition_id"]): r for r in rows}
        if rows_by_cid:
            self._latest_rows = rows_by_cid
        elif not risk_only and self._latest_rows:
            rows_by_cid = dict(self._latest_rows)
        events: list[str] = []
        cancelled = stops = placed = 0

        # Сверка филлов перед решениями: новая заявка не ставится, пока синк не прошёл.
        try:
            self.sync_orders_and_fills()
            self.sync_healthy = True
        except Exception:
            self.sync_healthy = False
            log.warning("weather_live: sync перед шагом не удался", exc_info=True)

        plan_cancels: list[tuple[dict, str]] = []
        plan_stops: list[dict] = []
        plan_places: list[dict] = []

        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            enabled = bool(int(cfg["enabled"]))
            if not risk_only and bool(int(cfg.get("risk_mode") or 0)):
                # Свежий снимок вернулся — риск-режим снимается, новые входы снова разрешены.
                self._set_risk_mode_conn(conn, False)
                self.risk_since = None
                conn.execute("update config set risk_since = null where id = 1")
                if str(cfg.get("last_error") or "").startswith("снимок weather.sqlite"):
                    conn.execute("update config set last_error = '' where id = 1")
                self._log_event_conn(conn, "risk_mode", "свежий снимок вернулся, risk-only снят")
            open_positions = [
                dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()
            ]
            open_orders = [
                dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by id").fetchall()
            ]

            # 1. Переоценка открытых позиций + стоп по развороту ансамбля.
            for pos in open_positions:
                row = rows_by_cid.get(str(pos["condition_id"]))
                if row is None:
                    # В risk-only (или при пропаже снимка) проверяем стоп по сохранённому
                    # p_ens_now и живому bid из CLOB в сетевой фазе.
                    if risk_only and enabled and pos.get("p_ens_now") is not None:
                        p_saved = float(pos["p_ens_now"])
                        if (float(pos["p_ens_entry"]) - p_saved) >= we.STOP_PROB_DROP - 1e-9:
                            plan_stops.append({
                                **pos, "bid": None, "p_now": round(p_saved, 4), "risk_only": True,
                            })
                    continue
                side = str(pos["side"])
                p_now = float(row["p_ens_yes"]) if side == "Yes" else (1.0 - float(row["p_ens_yes"]))
                bid = row.get("yes_bid" if side == "Yes" else "no_bid")
                ask = row.get("yes_ask" if side == "Yes" else "no_ask")
                mk = (float(bid) + float(ask)) / 2.0 if bid is not None and ask is not None else (bid if bid is not None else ask)
                if not risk_only:
                    # p_ens_now обновляется всегда, даже если на снимке нет валидных bid/ask.
                    valid_mk = float(mk) if (mk is not None and 0 < float(mk) < 1) else None
                    if valid_mk is not None:
                        conn.execute(
                            "update positions set mark = ?, p_ens_now = ? where token_id = ? and status = 'open'",
                            (valid_mk, round(p_now, 4), pos["token_id"]),
                        )
                        pos["mark"] = valid_mk
                    else:
                        conn.execute(
                            "update positions set p_ens_now = ? where token_id = ? and status = 'open'",
                            (round(p_now, 4), pos["token_id"]),
                        )
                if not enabled:
                    continue
                if risk_only:
                    # Снимок устарел: mark не перезаписываем старым снимком, стоп решается
                    # в сетевой фазе по живому bid и последнему P_ens.
                    if (float(pos["p_ens_entry"]) - p_now) >= we.STOP_PROB_DROP - 1e-9:
                        plan_stops.append({**pos, "bid": float(bid) if bid is not None else None,
                                           "p_now": round(p_now, 4), "risk_only": True})
                    continue
                if (
                    bid is not None
                    and float(bid) >= 0.05
                    and (float(pos["p_ens_entry"]) - p_now) >= we.STOP_PROB_DROP - 1e-9
                    and p_now <= float(bid) - we.STOP_BID_MARGIN + 1e-9
                ):
                    plan_stops.append({**pos, "bid": float(bid), "p_now": round(p_now, 4)})

            # 2. Отмена лимиток, которые модель уже не поддерживает.
            cancel_errors = 0
            for order in open_orders:
                cid = str(order["condition_id"])
                row = rows_by_cid.get(cid)
                reason = ""
                if not enabled:
                    reason = "пауза реальной торговли"
                elif risk_only:
                    reason = "снимок устарел (risk-only)"
                elif row is None:
                    reason = "нет котировки в последнем снимке"
                elif row.get("outcome") in ("Yes", "No", "void"):
                    reason = "рынок решён"
                else:
                    try:
                        hl = _row_hours_left(row, now)
                    except Exception:
                        hl = 0.0
                    if hl < we.CANCEL_HOURS_LEFT:
                        reason = f"окно закрывается (<{we.CANCEL_HOURS_LEFT:.0f} ч)"
                    elif str(order.get("side") or "") not in LIVE_ALLOWED_SIDES:
                        reason = "сторона больше не торгуется"
                    else:
                        side = str(order["side"])
                        p_side = float(row["p_ens_yes"]) if side == "Yes" else (1.0 - float(row["p_ens_yes"]))
                        bid_side = row.get("yes_bid" if side == "Yes" else "no_bid")
                        if p_side < float(order["limit_px"]) + we.MAKER_CANCEL_MARGIN - 1e-9:
                            reason = "ансамбль ушёл от лимитки"
                        elif we.maker_order_far_above(bid_side, float(order["limit_px"])):
                            reason = "стакан ушёл далеко вверх от лимитки"
                if reason:
                    plan_cancels.append((order, reason))

            # 3. Новые входы (только после успешного синка, без паузы, не risk-only и без guard кошелька).
            place_guard = ""
            if enabled and self.sync_healthy and not risk_only:
                place_guard = self._wallet_guard_reason_conn(conn)
                if place_guard:
                    cur_cfg = self._cfg(conn)
                    if str(cur_cfg.get("last_error") or "") != place_guard:
                        self._log_event_conn(conn, "guard", place_guard)
                    conn.execute("update config set last_error = ? where id = 1", (place_guard,))
                    events.append(f"place-skip: {place_guard}")
                else:
                    cur_cfg = self._cfg(conn)
                    prev_err = str(cur_cfg.get("last_error") or "")
                    if prev_err.startswith("кошелёк:") or prev_err.startswith("на кошельке _3 включена"):
                        conn.execute("update config set last_error = '' where id = 1")
            if enabled and self.sync_healthy and not risk_only and not place_guard:
                existing_cids = {
                    str(r[0])
                    for r in conn.execute(
                        "select condition_id from positions union select condition_id from live_orders where status = 'open'"
                    )
                }
                active_event_cnt, active_day_stake, active_city_no_cnt, total_open_stake = (
                    self._exposure_snapshot_conn(conn, open_positions, open_orders)
                )

                # Лимиты риска — от фактически доступного капитала, а не от номинального бюджета.
                equity = self._risk_equity_conn(conn)
                avail_left = self._available_cash_conn(conn)

                candidates = sorted(
                    rows,
                    key=lambda x: max(
                        x["edge_yes"] if x.get("edge_yes") is not None else -9.0,
                        x["edge_no"] if x.get("edge_no") is not None else -9.0,
                    ),
                    reverse=True,
                )
                for snap in candidates:
                    cid = str(snap["condition_id"])
                    if cid in existing_cids:
                        continue
                    if snap.get("outcome") in ("Yes", "No", "void"):
                        continue
                    if float(snap.get("liq") or 0.0) < we.MIN_LIQ:
                        continue
                    try:
                        hl = _row_hours_left(snap, now)
                    except Exception:
                        continue
                    if hl < we.MIN_HOURS_LEFT or hl > 54.0:
                        continue
                    ek = str(snap["event_key"])
                    td = str(snap["target_date"])
                    if active_event_cnt.get(ek, 0) >= we.MAX_POS_PER_CITY_DAY:
                        continue
                    if avail_left + 1e-9 < MIN_STAKE_REAL:
                        break
                    if total_open_stake >= equity * we.MAX_TOTAL_EXPOSURE_PCT:
                        break
                    if active_day_stake.get(td, 0.0) >= equity * we.MAX_DAY_EXPOSURE_PCT:
                        continue

                    ck_cur = str(snap["city_key"])
                    best = None
                    for side, p_side, bid, ask in (
                        ("Yes", float(snap["p_ens_yes"]), snap.get("yes_bid"), snap.get("yes_ask")),
                        ("No", 1.0 - float(snap["p_ens_yes"]), snap.get("no_bid"), snap.get("no_ask")),
                    ):
                        if side not in LIVE_ALLOWED_SIDES:
                            continue
                        if side == "No" and active_city_no_cnt.get(ck_cur, 0) >= we.MAX_OPEN_NO_PER_CITY:
                            continue
                        if ask is None or bid is None:
                            continue
                        if not (LIVE_PX_MIN <= float(ask) <= we.PX_MAX):
                            continue
                        ask_edge = p_side - float(ask)
                        if ask_edge > we.MAX_EDGE_SANITY:
                            continue
                        lim = we._cents(min(float(bid), p_side - we.MAKER_MARGIN))
                        gap = p_side - lim
                        if (
                            LIVE_PX_MIN <= lim <= we.PX_MAX
                            and gap >= we.MAKER_MARGIN - 1e-9
                            and gap <= we.MAKER_MAX_GAP + 1e-9
                            and 0.03 <= ask_edge <= we.MAX_EDGE_SANITY
                        ):
                            cand = (p_side - lim, "maker", side, p_side, lim)
                            if best is None or cand[0] > best[0]:
                                best = cand
                    if best is None:
                        continue
                    _score, _kind, side, p_side, px_val = best
                    stake = we._maker_stake(
                        equity, avail_left, px_val, min_stake=MIN_STAKE_REAL, min_shares=MIN_SHARES
                    )
                    if stake is None:
                        continue
                    shares = math.ceil(max(MIN_SHARES, stake / px_val) * 100.0 - 1e-9) / 100.0
                    order_stake = round(shares * px_val, 2)
                    if order_stake + 1e-9 < MIN_STAKE_REAL or order_stake > avail_left + 1e-9:
                        continue
                    if (
                        total_open_stake + order_stake > equity * we.MAX_TOTAL_EXPOSURE_PCT + 1e-9
                        or active_day_stake.get(td, 0.0) + order_stake > equity * we.MAX_DAY_EXPOSURE_PCT + 1e-9
                    ):
                        continue
                    token_id = str(snap["yes_token"] if side == "Yes" else snap["no_token"])
                    plan_places.append(
                        {
                            "condition_id": cid,
                            "event_key": ek,
                            "city": str(snap["city"]),
                            "city_key": ck_cur,
                            "target_date": td,
                            "bucket_label": str(snap["bucket_label"]),
                            "title": str(snap.get("title") or ""),
                            "side": side,
                            "token_id": token_id,
                            "limit_px": px_val,
                            "p_ens_placed": round(p_side, 4),
                            "stake": order_stake,
                            "shares": shares,
                            "liq": float(snap.get("liq") or 0.0),
                        }
                    )
                    existing_cids.add(cid)
                    active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
                    active_day_stake[td] = active_day_stake.get(td, 0.0) + order_stake
                    if side == "No":
                        active_city_no_cnt[ck_cur] = active_city_no_cnt.get(ck_cur, 0) + 1
                    total_open_stake += order_stake
                    avail_left -= order_stake

        # ---- Сетевые действия вне блокировки SQLite ----
        ex = self._exec()

        # 2a. Отмены: снять на бирже, отметить в БД и синхронизировать гонку филла.
        if plan_cancels:
            cancel_ids = [str(o.get("order_id") or "") for o, _ in plan_cancels if o.get("order_id")]
            if hasattr(ex, "confirm_cancelled"):
                still_open = ex.confirm_cancelled(cancel_ids)
                if still_open is None:
                    still_open = {oid.lower() for oid in cancel_ids}
            else:
                for oid in cancel_ids:
                    ex.cancel_order(oid)
                still_open = {oid.lower() for oid in cancel_ids}
            with self._lock, self._connect() as conn:
                for order, reason in plan_cancels:
                    oid = str(order.get("order_id") or "")
                    if oid and oid.lower() in still_open:
                        cancel_errors += 1
                        continue
                    conn.execute(
                        "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                        (reason, now_iso, order["id"]),
                    )
                    self._log_event_conn(conn, "cancel", reason, str(order["condition_id"]))
                    cancelled += 1
                    events.append(f"cancel {order['side']} {order['bucket_label']} ({reason})")
                if cancel_errors:
                    prev = int(self._cfg(conn).get("cancel_errors") or 0)
                    total = prev + cancel_errors
                    conn.execute(
                        "update config set cancel_errors = cancel_errors + ? where id = 1",
                        (cancel_errors,),
                    )
                    if prev // CANCEL_ALERT_EVERY != total // CANCEL_ALERT_EVERY:
                        _ping(
                            f"[Реал погода] отмена не подтверждена биржей: {cancel_errors} заявок "
                            f"(всего {total}); повторных заявок нет, проверьте стакан"
                        )
                else:
                    conn.execute("update config set cancel_errors = 0 where id = 1")
                    prev_err = str(self._cfg(conn).get("last_error") or "")
                    if prev_err.startswith("отмена не подтверждена"):
                        conn.execute("update config set last_error = '' where id = 1")
            if cancel_ids:
                for oid in cancel_ids:
                    self._match_checked.pop(oid.strip().lower(), None)
                try:
                    self.sync_orders_and_fills()
                except Exception:
                    log.warning("weather_live: sync после отмены не удался", exc_info=True)

        # 2b. Стоп-продажа односторонней позиции (FAK SELL в свежий bid).
        if plan_stops:
            for pos in plan_stops:
                outcome = self._execute_stop(pos, now)
                if outcome.get("err"):
                    err = _safe_text(outcome["err"])
                    with self._lock, self._connect() as conn:
                        conn.execute("update config set last_error = ? where id = 1", (err,))
                        self._log_event_conn(conn, "stop_err", err, str(pos.get("condition_id") or ""))
                    events.append(f"stop-sell err: {err}")
                elif outcome.get("stopped"):
                    stops += 1
                    events.append(outcome.get("event") or "stop-sell")

        # 2c. Новые GTC post_only BUY лимитки. Перед каждой — повторная проверка книги,
        # синк с биржей и свежий стакан CLOB: живые bid/ask могут отличаться от снимка.
        if plan_places:
            for p in plan_places:
                try:
                    self.sync_orders_and_fills()
                except Exception:
                    self.sync_healthy = False
                    events.append(f"place-skip {p['side']}: sync не удался")
                    continue
                with self._lock, self._connect() as conn:
                    if not bool(int(self._cfg(conn)["enabled"])):
                        events.append(f"place-skip {p['side']}: пауза")
                        continue
                    guard = self._wallet_guard_reason_conn(conn)
                    if guard:
                        events.append(f"place-skip {p['side']}: {guard}")
                        continue
                    busy = conn.execute(
                        """select 1 from positions where condition_id = ? or token_id = ?
                           union all
                           select 1 from live_orders where status = 'open' and (condition_id = ? or token_id = ?)
                           limit 1""",
                        (p["condition_id"], p["token_id"], p["condition_id"], p["token_id"]),
                    ).fetchone()
                    if busy is not None:
                        events.append(f"place-skip {p['side']}: позиция или заявка уже есть")
                        continue
                # На бирже: нет ли уже открытой заявки на этот токен (может быть не в книге).
                live_token_open = False
                live_known = True
                if hasattr(ex, "fetch_open_orders"):
                    try:
                        live_orders = ex.fetch_open_orders()
                    except Exception:
                        live_orders = None
                    if live_orders is None:
                        live_known = False
                    else:
                        live_token_open = any(
                            str(o.get("token_id") or o.get("asset_id") or "").strip() == str(p["token_id"])
                            for o in live_orders if isinstance(o, dict)
                        )
                else:
                    try:
                        live_ids = ex.fetch_open_order_ids()
                    except Exception:
                        live_ids = None
                    if live_ids is None:
                        live_known = False
                    else:
                        live_token_open = any(
                            str(o.get("order_id") or "").strip().lower() in {str(x).lower() for x in live_ids}
                            for o in self._open_orders_for_token(str(p["token_id"]))
                        )
                if not live_known:
                    events.append(f"place-skip {p['side']}: открытые ордера не прочитаны")
                    continue
                if live_token_open:
                    events.append(f"place-skip {p['side']}: ордер уже LIVE на бирже")
                    continue
                # Баланс токена: остатки от прошлых филлов не покупаем второй раз.
                try:
                    token_bal = ex.conditional_balance(str(p["token_id"])) if hasattr(ex, "conditional_balance") else 0.0
                except Exception:
                    token_bal = None
                if token_bal is None:
                    events.append(f"place-skip {p['side']}: баланс токена не прочитан")
                    continue
                if float(token_bal) > 0.05:
                    events.append(f"place-skip {p['side']}: на кошельке уже {float(token_bal):.2f} шар. токена")
                    continue
                # Свежий стакан: пересчитываем лимитку и условия входа.
                try:
                    q = ex.fetch_quotes([p["token_id"]]).get(p["token_id"]) or {}
                except Exception:
                    q = {}
                bid_live = q.get("bid")
                ask_live = q.get("ask")
                if (
                    bid_live is None or ask_live is None
                    or not (0 < float(bid_live) < 1) or not (0 < float(ask_live) < 1)
                ):
                    events.append(f"place-skip {p['side']}: нет живого стакана")
                    continue
                if str(p.get("side") or "") not in LIVE_ALLOWED_SIDES:
                    events.append(f"place-skip {p['side']}: сторона больше не торгуется")
                    continue
                p_side = float(p["p_ens_placed"])
                lim = we._cents(min(float(bid_live), p_side - we.MAKER_MARGIN))
                gap = p_side - lim
                ask_edge = p_side - float(ask_live)
                if not (
                    LIVE_PX_MIN <= float(ask_live) <= we.PX_MAX
                    and LIVE_PX_MIN <= lim <= we.PX_MAX
                    and gap >= we.MAKER_MARGIN - 1e-9
                    and gap <= we.MAKER_MAX_GAP + 1e-9
                    and 0.03 <= ask_edge <= we.MAX_EDGE_SANITY
                ):
                    events.append(f"place-skip {p['side']}: стакан изменился (bid {bid_live}, ask {ask_live})")
                    continue
                if lim >= float(ask_live) - 1e-9:
                    # post_only: лимитка не должна пересекать встречный ask.
                    events.append(f"place-skip {p['side']}: post_only пересечёт ask")
                    continue
                with self._lock, self._connect() as conn:
                    equity_now = self._risk_equity_conn(conn)
                    avail = self._available_cash_conn(conn)
                    ev_cnt, day_stake, city_no_cnt, tot_stake = self._exposure_snapshot_conn(conn)
                if ev_cnt.get(p["event_key"], 0) >= we.MAX_POS_PER_CITY_DAY:
                    events.append(f"place-skip {p['side']}: лимит позиций на событие")
                    continue
                if p["side"] == "No" and city_no_cnt.get(p["city_key"], 0) >= we.MAX_OPEN_NO_PER_CITY:
                    events.append(f"place-skip {p['side']}: лимит No на город")
                    continue
                if tot_stake >= equity_now * we.MAX_TOTAL_EXPOSURE_PCT:
                    events.append(f"place-skip {p['side']}: лимит общей экспозиции")
                    continue
                if day_stake.get(p["target_date"], 0.0) >= equity_now * we.MAX_DAY_EXPOSURE_PCT:
                    events.append(f"place-skip {p['side']}: лимит экспозиции на день")
                    continue
                stake_live = we._maker_stake(
                    equity_now, avail, lim, min_stake=MIN_STAKE_REAL, min_shares=MIN_SHARES
                )
                if stake_live is None:
                    events.append(f"place-skip {p['side']}: свободно {avail:.2f} $ недостаточно для @{lim:.2f}")
                    continue
                shares_live = math.ceil(max(MIN_SHARES, stake_live / lim) * 100.0 - 1e-9) / 100.0
                order_stake_live = round(shares_live * lim, 2)
                if order_stake_live + 1e-9 < MIN_STAKE_REAL or order_stake_live > avail + 1e-9:
                    events.append(
                        f"place-skip {p['side']}: ставка {order_stake_live:.2f} $ вне лимита (свободно {avail:.2f} $)"
                    )
                    continue
                if (
                    tot_stake + order_stake_live > equity_now * we.MAX_TOTAL_EXPOSURE_PCT + 1e-9
                    or day_stake.get(p["target_date"], 0.0) + order_stake_live > equity_now * we.MAX_DAY_EXPOSURE_PCT + 1e-9
                ):
                    events.append(
                        f"place-skip {p['side']}: ставка {order_stake_live:.2f} $ превышает лимит экспозиции"
                    )
                    continue
                p["limit_px"] = lim
                p["shares"] = shares_live
                p["stake"] = order_stake_live
                res_p = ex.place_limit_buy(p["token_id"], float(lim), float(shares_live))
                with self._lock, self._connect() as conn:
                    if res_p.get("ok") and res_p.get("order_id"):
                        conn.execute(
                            """insert into live_orders (
                                 order_id, condition_id, event_key, city, city_key, target_date,
                                 bucket_label, title, side, token_id, limit_px, p_ens_placed,
                                 stake, shares, filled_shares, placed_at, status, filled_at,
                                 fill_px, reason, updated_at
                               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'open', null, null, '', ?)""",
                            (
                                res_p["order_id"],
                                p["condition_id"],
                                p["event_key"],
                                p["city"],
                                p["city_key"],
                                p["target_date"],
                                p["bucket_label"],
                                p["title"],
                                p["side"],
                                p["token_id"],
                                float(p.get("limit_px")),
                                float(p["p_ens_placed"]),
                                float(p["stake"]),
                                float(p["shares"]),
                                time.time(),
                                _now_iso(),
                            ),
                        )
                        conn.execute("update config set last_error = '' where id = 1")
                        self._log_event_conn(
                            conn,
                            "place_entry",
                            f"{p['side']} {p['city']} {p['bucket_label']} @{float(p.get('limit_px')):.2f} "
                            f"({float(p['shares']):.2f} шар., {float(p['stake']):.2f} $, P={float(p['p_ens_placed']):.3f}, "
                            f"liq=${float(p.get('liq') or 0):.0f})",
                            str(p["condition_id"]),
                        )
                        placed += 1
                        events.append(
                            f"place {p['side']} {p['city']} {p['bucket_label']} @{float(p.get('limit_px')):.2f} "
                            f"({float(p['shares']):.2f}sh)"
                        )
                    else:
                        st = str(res_p.get("status") or "error")
                        why = _safe_text(res_p.get("reason") or st)
                        if st != "post_only_rejected":
                            conn.execute("update config set last_error = ? where id = 1", (why,))
                            self._log_event_conn(conn, "order_err", f"{p['side']} @{float(p.get('limit_px')):.2f}: {why}", str(p["condition_id"]))
                        events.append(f"place-skip {p['side']}: {why}")

        return {"events": events, "cancelled": cancelled, "stops": stops, "placed": placed}

    # ---------- Резолв и сводка ----------

    def settle_open_positions(self, now: float | None = None) -> int:
        """Закрывает позиции по исходу рынка из weather.sqlite (с резервом CLOB)."""
        with self._op_lock:
            return self._settle_open_positions_locked(now)

    def _settle_open_positions_locked(self, now: float | None = None) -> int:
        now = time.time() if now is None else float(now)
        with self._lock, self._connect(readonly=True) as conn:
            opens = [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]
        if not opens:
            return 0
        cids = list({str(p["condition_id"]) for p in opens})
        try:
            outcomes = _source_outcomes(self.source_path, cids)
        except Exception:
            outcomes = {}
        resolutions: dict[str, dict[str, float] | None] = {}
        settled: list[tuple[dict, str]] = []
        for pos in opens:
            cid = str(pos["condition_id"])
            outcome = outcomes.get(cid)
            if outcome in ("Yes", "No"):
                settled.append((pos, outcome))
                continue
            if outcome == "void":
                settled.append((pos, "void"))
                continue
            if cid not in resolutions:
                resolutions[cid] = _fetch_resolution(cid)
            res = resolutions.get(cid)
            if res and pos["token_id"] in res:
                side_pos = str(pos.get("side") or "Yes")
                token_won = float(res[pos["token_id"]]) >= 0.5
                if token_won:
                    resolved_outcome = side_pos
                else:
                    resolved_outcome = "No" if side_pos == "Yes" else "Yes"
                settled.append((pos, resolved_outcome))
        if not settled:
            return 0
        count = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for pos, outcome in settled:
                cur = conn.execute(
                    "select * from positions where token_id = ? and status = 'open'", (pos["token_id"],)
                ).fetchone()
                if cur is None:
                    continue
                if outcome == "void":
                    proceeds = float(cur["stake"])
                    pnl = -float(cur["fee"] or 0.0)
                    close_px = float(cur["price"])
                    reason = "void"
                else:
                    won = outcome == str(cur["side"])
                    close_px = 1.0 if won else 0.0
                    proceeds = float(cur["shares"]) * close_px
                    pnl = proceeds - float(cur["stake"]) - float(cur["fee"] or 0.0)
                    reason = "resolved_win" if won else "resolved_loss"
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?,
                           close_reason = ?, mark = ?
                       where token_id = ? and status = 'open'""",
                    (_now_iso(), close_px, pnl, reason, close_px, cur["token_id"]),
                )
                self._log_event_conn(
                    conn,
                    "settle",
                    f"{cur['side']} {cur['bucket_label']} {'WIN' if reason == 'resolved_win' else ('VOID' if reason == 'void' else 'LOSS')} {pnl:+.2f}$",
                    str(cur["condition_id"]),
                )
                count += 1
                notices.append(
                    f"[Реал погода] {cur['city']} · {cur['bucket_label']}: "
                    f"{'ВЫИГРЫШ' if reason == 'resolved_win' else ('ВОЗВРАТ' if reason == 'void' else 'ПРОИГРЫШ')} {pnl:+.2f} $"
                )
            if count:
                self._snapshot_equity_conn(conn)
        for msg in notices:
            _ping(msg)
        return count

    def check_redeemable(self, condition_ids: list[str] | None = None) -> list[str]:
        """Контроль выкупа выигрышей: Auto-Redeem включён на платформе (Settings → Trading).

        Включённый на Polymarket Auto-Redeem автоматически выкупает выигравшие шары
        после резолва и зачисляет pUSD/USDC на баланс. Движок не блокирует новые входы
        по этому списку (входы ограничены фактическим кошельком/эффективным бюджетом):
        запись в `redeemable` — только диагностика, если платформа не выкупила шары
        (или Auto-Redeem выключили). Программа сама on-chain redeem не вызывает:
        для этого нужны релеер/CTF-адаптер, в CLOB-клиенте проекта их нет.

        Факт выкупа проверяется по Data API v2 (REDEEM в истории кошелька): CLOB-рынок
        остаётся closed+winner и после выкупа, поэтому только CLOB-статус не снимает
        плашку до grace-периода. Запасной критерий — REDEEM_SETTLE_GRACE_SEC.
        """
        now = time.time()
        try:
            self.prune_redeemable()
        except Exception:
            log.info("weather_live: prune_redeemable пропущен")
        with self._lock, self._connect(readonly=True) as conn:
            already_redeemed = {
                c.strip().lower()
                for c in str(self._cfg(conn).get("redeemed") or "").split(",")
                if c.strip()
            }
            if condition_ids is None:
                wins = [
                    dict(r)
                    for r in conn.execute(
                        """select condition_id, token_id, shares from positions
                           where status = 'closed' and close_reason = 'resolved_win' and shares > 0.05"""
                    ).fetchall()
                ]
            else:
                wins = []
                for cid in {str(x) for x in condition_ids if str(x or "").strip()}:
                    for r in conn.execute(
                        """select condition_id, token_id, shares from positions
                           where status = 'closed' and close_reason = 'resolved_win'
                             and shares > 0.05 and condition_id = ?""",
                        (cid,),
                    ).fetchall():
                        wins.append(dict(r))
        # Баланс шаров по токенам: уже выкупленный (Auto-Redeem платформы или вручную)
        # рынок не возвращаем в список только потому, что resolved_win-позиция остаётся в книге.
        cids: list[str] = []
        checked_any = False
        seen_cids: set[str] = set()
        for row in wins:
            cid = str(row["condition_id"]).strip()
            cid_lc = cid.lower()
            if not cid or cid_lc in seen_cids:
                continue
            seen_cids.add(cid_lc)
            if cid_lc in already_redeemed:
                # Выкуп уже подтверждён ранее — не дёргаем Data API v2 / CLOB повторно.
                self._redeem_state[cid] = False
                checked_any = True
                continue
            if cid in self._redeem_checked and now - self._redeem_checked[cid] < REDEEM_INTERVAL_SEC:
                continue
            self._redeem_checked[cid] = now
            if self._redeem_grace_expired(cid):
                # Grace-период после резолва уже истёк — не опрашиваем CLOB по старым рынкам.
                self._redeem_state[cid] = False
                checked_any = True
                continue
            checked_any = True
            # Сначала — фактический REDEEM в истории кошелька (Data API v2).
            # Рынок ещё виден в CLOB как closed+winner и после выкупа, поэтому без
            # этой проверки плашка висела бы до grace-периода 48 ч.
            redeemed = _condition_redeemed(cid)
            if redeemed is True:
                with self._lock, self._connect() as conn:
                    self._mark_redeemed_conn(conn, cid)
                already_redeemed.add(cid_lc)
                self._redeem_state[cid] = False
                continue
            state = _market_redeemable(cid)
            if state is None:
                # Ответа биржи нет — статус рынка не меняем.
                continue
            self._redeem_state[cid] = state is not False
            if state is True:
                cids.append(cid)
        if not checked_any:
            return [c for c in str(self._cfg_now_safe("redeemable") or "").split(",") if c]
        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            stored = [c for c in str(cfg.get("redeemable") or "").split(",") if c]
            # После рестарта in-memory состояние пустое: уже записанные рынки не теряем,
            # пока их не перепроверили заново (снимает только prune_redeemable или явный False).
            cur_set = set(stored) | set(cids)
            for cid, ok in self._redeem_state.items():
                if ok:
                    cur_set.add(cid)
                else:
                    cur_set.discard(cid)
            cur = sorted(cur_set)
            if cur != stored:
                conn.execute(
                    "update config set redeemable = ?, redeem_checked_at = ? where id = 1",
                    (",".join(cur), _now_iso()),
                )
                if len(cur) > len(stored):
                    _ping(
                        f"[Реал погода] решён выигрышный рынок (ждёт Auto-Redeem, всего {len(cur)}). "
                        f"Если баланс не пополнится — проверьте Settings → Trading → Auto redeem your wins"
                    )
            elif now - self._redeem_checked.get("__last_write__", 0.0) >= REDEEM_INTERVAL_SEC:
                self._redeem_checked["__last_write__"] = now
                conn.execute("update config set redeem_checked_at = ? where id = 1", (_now_iso(),))
        return cur

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            enabled = bool(int(cfg["enabled"]))
            cash, equity, open_cost, _open_val = self._account(conn)
            avail_cash = self._available_cash_conn(conn)
            shortfall_details = self._wallet_shortfall_details_conn(conn)
            wallet_shortfall = shortfall_details["shortfall"]
            wallet_guard = self._wallet_guard_reason_conn(conn)
            effective_budget = self._effective_budget_conn(conn)
            fees_paid = float(
                conn.execute("select coalesce(sum(fee), 0) from positions").fetchone()[0] or 0.0
            )
            opened = [
                dict(r)
                for r in conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()
            ]
            closed = [
                dict(r)
                for r in conn.execute(
                    "select * from positions where status = 'closed' order by closed_at desc limit 100"
                ).fetchall()
            ]
            closed_count = int(
                conn.execute("select count(*) from positions where status = 'closed'").fetchone()[0] or 0
            )
            wins = int(
                conn.execute(
                    "select count(*) from positions where status = 'closed' and coalesce(pnl, 0) > 0"
                ).fetchone()[0]
                or 0
            )
            closed_pnl = float(
                conn.execute(
                    "select coalesce(sum(pnl), 0) from positions where status = 'closed'"
                ).fetchone()[0]
                or 0.0
            )
            open_orders = [
                dict(r)
                for r in conn.execute("select * from live_orders where status = 'open' order by placed_at desc").fetchall()
            ]
            recent_orders = [
                dict(r) for r in conn.execute("select * from live_orders order by id desc limit 60").fetchall()
            ]
            # Служебный шум price_review не должен вытеснять сделки/филлы/отмены из ленты summary:
            # 50 последних рабочих событий + до 10 последних price_review для диагностики.
            main_events = [
                dict(r) for r in conn.execute(
                    "select * from events_log where kind != 'price_review' order by id desc limit 50"
                ).fetchall()
            ]
            review_events = [
                dict(r) for r in conn.execute(
                    "select * from events_log where kind = 'price_review' order by id desc limit 10"
                ).fetchall()
            ]
            recent_events = sorted(main_events + review_events, key=lambda e: int(e.get("id") or 0), reverse=True)
            eq_rows = conn.execute("select observed_at, equity from equity order by id asc").fetchall()
        source_ts = self._latest_snapshot_ts
        if source_ts is None and self.source_path.exists():
            try:
                sconn = sqlite3.connect(
                    f"file:{self.source_path.resolve().as_posix()}?mode=ro", uri=True, timeout=5
                )
                row = sconn.execute("select max(ts) from snapshots").fetchone()
                sconn.close()
                if row and row[0] is not None:
                    source_ts = float(row[0])
            except Exception:
                source_ts = None

        open_rows = []
        open_pnl = 0.0
        for item in opened:
            mk = float(item["mark"]) if item["mark"] is not None else float(item["price"])
            val = float(item["shares"]) * mk
            fee = float(item.get("fee") or 0.0)
            unr = val - float(item["stake"]) - fee
            item["value"] = round(val, 4)
            item["pnl"] = round(unr, 4)
            open_rows.append(item)
            open_pnl += unr

        total_pnl = equity - budget
        if eq_rows:
            if len(eq_rows) > 1500:
                head, tail = eq_rows[:-750], eq_rows[-750:]
                step = max(1, len(head) // 750)
                sampled = [head[0]] + head[1::step] + tail
            else:
                sampled = eq_rows
            curve = [
                {"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)}
                for r in sampled
            ]
        else:
            curve = [{"observed_at": started, "equity": round(budget, 2)}]
        curve.append({"observed_at": _now_iso(), "equity": round(equity, 2)})

        # source_ts берём с fallback из weather.sqlite: summary создаётся новым экземпляром
        # книги, у которого _latest_snapshot_ts ещё None до цикла run_loop.
        source_age = None
        if source_ts is not None:
            source_age = round(max(0.0, time.time() - float(source_ts)), 1)

        return {
            "strategy": "weather_live",
            "label": "Счёт 3 · погодный ансамбль (реал)",
            "enabled": enabled,
            "budget": round(budget, 2),
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "availCash": round(avail_cash, 2),
            "equity": round(equity, 2),
            "openStake": round(open_cost, 2),
            "closedPnl": round(closed_pnl, 2),
            "openPnl": round(open_pnl, 2),
            "totalPnl": round(total_pnl, 2),
            "totalPnlBasis": "budget",
            "feesPaid": round(fees_paid, 4),
            "closedCount": closed_count,
            "wins": wins,
            "losses": max(0, closed_count - wins),
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "walletShortfall": wallet_shortfall,
            "walletGuard": wallet_guard,
            "expectedBudget": round(shortfall_details["expected_total"], 2),
            "effectiveBudget": round(effective_budget, 2),
            "configuredBudget": round(configured_budget(), 2),
            "budgetSynced": abs(configured_budget() - budget) < 1e-9,
            "lastError": cfg.get("last_error") or "",
            "startedAt": started,
            "sourceTs": source_ts,
            "sourceAgeSec": source_age,
            "stale": bool(source_age is None or source_age > SNAPSHOT_STALE_SEC),
            "riskMode": bool(int(cfg.get("risk_mode") or 0)) or bool(self.risk_mode),
            "riskSince": self.risk_since,
            "cancelErrors": int(cfg.get("cancel_errors") or 0),
            "redeemable": [c for c in str(cfg.get("redeemable") or "").split(",") if c],
            "redeemed": [c for c in str(cfg.get("redeemed") or "").split(",") if c],
            "redeemCheckedAt": cfg.get("redeem_checked_at"),
            "open": open_rows,
            "closed": closed,
            "openOrders": open_orders,
            "orders": recent_orders,
            "events": recent_events,
            "curve": curve,
            "perf": compute_perf(budget, total_pnl, started),
            "meta": {
                "envSuffix": ENV_SUFFIX,
                "sourceDb": str(self.source_path.name),
                "syncHealthy": bool(self.sync_healthy),
                "pxMin": LIVE_PX_MIN,
                "pxMax": we.PX_MAX,
                "allowedSides": list(LIVE_ALLOWED_SIDES),
            },
        }


async def run_loop(resolve) -> None:
    """Фоновый цикл реального погодного ансамбля на кошельке Счёта 3 (_3)."""
    del resolve
    book = get_book()
    try:
        await asyncio.to_thread(book.sync_budget)
    except Exception:
        log.warning("weather_live: sync_budget на старте не удался", exc_info=True)
    book.sync_healthy = False
    try:
        await asyncio.to_thread(book.sync_orders_and_fills)
        book.sync_healthy = True
    except Exception:
        log.warning("weather_live: стартовый sync не удался, новые заявки не ставятся", exc_info=True)
        book.sync_healthy = False
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "weather_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, база %s, источник %s)",
            book.is_enabled(), configured_budget(), info.get("balance"), book.path, book.source_path,
        )
    except Exception:
        log.warning("weather_live: не удалось прочитать баланс на старте", exc_info=True)
    # Выигрыши на кошельке, ждущие ручного redeem (клиент CLOB не умеет on-chain redeem).
    try:
        await asyncio.to_thread(book.check_redeemable)
    except Exception:
        log.info("weather_live: redeem-проверка на старте пропущена")

    sync_at = time.time()
    wallet_at = time.time()
    book_at = 0.0
    budget_at = time.time()
    settle_at = 0.0
    equity_at = 0.0
    redeem_at = 0.0
    snap_at = 0.0
    last_snap_ts: float | None = None
    last_snap_age: float | None = None
    last_applied_enabled = False
    last_stale_log = 0.0
    risk_notified = False

    while True:
        await asyncio.sleep(0.5)
        now = time.time()

        if now - sync_at >= SYNC_INTERVAL_SEC:
            sync_at = now
            try:
                sync_res = await asyncio.to_thread(book.sync_orders_and_fills)
                book.sync_healthy = True
                if sync_res.get("fills"):
                    await asyncio.to_thread(book.refresh_wallet)
                    wallet_at = now
            except Exception:
                book.sync_healthy = False
                log.warning("weather_live: ошибка sync_orders_and_fills", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("weather_live: refresh_wallet skipped")

        # Правка WEATHER_LIVE_BUDGET в .env подхватывается и без рестарта процесса.
        if now - budget_at >= WALLET_SYNC_SEC:
            budget_at = now
            try:
                await asyncio.to_thread(book.sync_budget)
            except Exception:
                log.info("weather_live: sync_budget пропущен")

        if now - settle_at >= SETTLE_INTERVAL_SEC:
            settle_at = now
            try:
                settled = await asyncio.to_thread(book.settle_open_positions, now)
                if settled:
                    log.info("weather_live: закрыто по резолву позиций: %d", settled)
                    await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.warning("weather_live: ошибка settle", exc_info=True)

        if now - redeem_at >= REDEEM_INTERVAL_SEC:
            redeem_at = now
            try:
                await asyncio.to_thread(book.check_redeemable)
            except Exception:
                log.info("weather_live: redeem-проверка пропущена")

        if now - equity_at >= EQUITY_INTERVAL_SEC:
            equity_at = now
            try:
                await asyncio.to_thread(book.record_equity)
            except Exception:
                log.info("weather_live: запись equity не удалась")

        # Между снимками модели (раз в ~5 мин): живой mark/стоп по котировкам CLOB
        # и ретрай неподтверждённых отмен. Работает и в risk-only, чтобы mark и стопы
        # всегда опирались на живой стакан CLOB.
        if now - book_at >= BOOK_REFRESH_SEC:
            book_at = now
            try:
                await asyncio.to_thread(book.refresh_marks_and_risk, now)
            except Exception:
                log.info("weather_live: обновление стакана пропущено")

        if now - snap_at >= SNAPSHOT_POLL_SEC:
            snap_at = now
            try:
                ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
                book.note_snapshot(ts)
                enabled_now = await asyncio.to_thread(book.is_enabled)
                age = None if ts is None else max(0.0, now - ts)
                stale = age is None or age > SNAPSHOT_STALE_SEC
                # Risk-only: снимок устарел/пропал, а у нас есть открытые ордера или позиции.
                if stale:
                    if not risk_notified:
                        risk_notified = True
                        log.warning("weather_live: снимок weather.sqlite устарел/пропал, переход в risk-only")
                        try:
                            await asyncio.to_thread(book.enter_risk_mode, age)
                        except Exception:
                            log.warning("weather_live: не удалось зафиксировать risk-only", exc_info=True)
                    if now - last_stale_log >= 300.0:
                        last_stale_log = now
                        log.warning(
                            "weather_live: снимок устарел на %s с, risk-only",
                            "∞" if age is None else f"{age:.0f}",
                        )
                else:
                    risk_notified = False
                due = ts is not None and (
                    ts != last_snap_ts or (enabled_now and not last_applied_enabled)
                )
                if stale:
                    # Открытые лимитки снимаем, стопы проверяем и без свежего снимка.
                    # Пока снимок устарел, риск-цикл идёт на каждом опросе: открытая позиция
                    # и смена котировки не должны ждать следующего 5-минутного снимка.
                    risk_due = (
                        ts != last_snap_ts
                        or now - book._risk_at >= BOOK_REFRESH_SEC
                        or now - book._risk_armed_at < 5.0
                        or (age is not None and abs((last_snap_age or -1.0) - age) >= 60.0)
                    )
                    if risk_due:
                        res = await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, True)
                        book._risk_at = now
                        if res.get("events"):
                            log.info("weather_live: risk-only ts=%s: %s", ts, "; ".join(res["events"]))
                    last_snap_ts = ts
                    last_snap_age = age
                    last_applied_enabled = enabled_now
                elif due:
                    last_snap_ts = ts
                    last_snap_age = age
                    last_applied_enabled = enabled_now
                    res = await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, False)
                    if res.get("events"):
                        log.info(
                            "weather_live: шаг снимка ts=%.0f placed=%d cancelled=%d stops=%d: %s",
                            ts, res.get("placed", 0), res.get("cancelled", 0), res.get("stops", 0),
                            "; ".join(res["events"]),
                        )
                elif not enabled_now:
                    # Запоминаем паузу, чтобы повторное включение в рамках того же
                    # 5-минутного снимка сразу запустило apply_snapshot_cycle.
                    last_applied_enabled = False
            except Exception:
                log.warning("weather_live: ошибка шага по снимку", exc_info=True)
