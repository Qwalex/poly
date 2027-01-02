"""Реальная торговля крипто-барьерными опционами Deribit IV на кошельке Счёта 2 (_2).

Изолированная книга `data/barrier_live.sqlite`: статистика с нуля, бумажная база
`barrier.sqlite` только источник сигналов (последние снимки `markets` + `snapshots`).
Тумблер по умолчанию выключен. Кошелёк _2 раньше вёл live copy fountaim
(`live_copy_3.sqlite`); книга проверяет, что на нём не включена живая `pfair_live`.
Архивный `live_copy_3` кошелёк не делит. Свободный кэш — баланс CLOB минус остаток
открытых лимиток: collateral не уменьшается, пока заявка висит.

Правила берутся из `app/barrier_engine.py` без ослабления:
- горизонты 7d и 1m (1d только собирается), коридор 0,12–0,82, ликвидность >= 2000 $;
- мейкер GTC post_only с запасом 5 ¢, отмена при уходе модели на < 2 ¢;
- тейкер FAK при ask-edge >= 8 ¢ (потолок edge 30 ¢), допуск 1 ¢, комиссия крипто 0,01;
- ставка max(1,05 $, 2 % капитала, 5 шаров), дельта <= 12 % капитала на актив,
  всего <= 50 %;
- один вход на рынок (condition_id), позиции держатся до резолва.

Исполнение и учёт:
- один филл CLOB (size_matched и лента) пишется один раз: clob_fills + cumulative-учёт;
- пустой стакан после рестарта не снимает LIVE-заявку, пока get_order говорит LIVE;
- перед каждой заявкой живой стакан перечитывается из CLOB;
- закрытые позиции не переписываются.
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

try:
    from app import barrier_engine as be
    from app.live_clob import (
        CLOBLiveExecutor,
        MIN_SHARES,
        ORDER_SLIPPAGE,
        _safe_text,
        keep_open_despite_missing,
    )
    from app.perf_metrics import compute_perf
    from app.poly_fees import FEE_RATE_CRYPTO, calc_taker_fee
except ImportError:  # pragma: no cover
    import barrier_engine as be
    from live_clob import (
        CLOBLiveExecutor,
        MIN_SHARES,
        ORDER_SLIPPAGE,
        _safe_text,
        keep_open_despite_missing,
    )
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_CRYPTO, calc_taker_fee

log = logging.getLogger("app.barrier_live")

CURVE_LIMIT = 1500
CURVE_TAIL = 750


def sample_equity_rows(conn: sqlite3.Connection, limit: int = CURVE_LIMIT, tail: int = CURVE_TAIL) -> list:
    """Кривая для графика: вся история, но не больше ~limit точек.

    Свежий хвост оставляем целиком, старую часть прореживаем. Иначе /api/barrier-live
    отдаёт сотни тысяч точек и страница перестаёт открываться.
    """
    n = int(conn.execute("select count(*) from equity").fetchone()[0] or 0)
    if n <= limit:
        return conn.execute("select observed_at, equity from equity order by id asc").fetchall()
    tail_rows = list(conn.execute(
        "select id, observed_at, equity from equity order by id desc limit ?",
        (tail,),
    ).fetchall())
    tail_rows.reverse()
    cutoff = int(tail_rows[0]["id"])
    head_n = int(conn.execute("select count(*) from equity where id < ?", (cutoff,)).fetchone()[0] or 0)
    head_budget = max(1, limit - tail)
    step = max(1, (head_n + head_budget - 1) // head_budget)
    head = conn.execute(
        """
        select observed_at, equity from (
            select observed_at, equity, row_number() over (order by id) as rn
            from equity
            where id < ?
        )
        where rn = 1 or (rn % ?) = 0
        order by rn
        """,
        (cutoff, step),
    ).fetchall()
    return list(head) + tail_rows

ENV_SUFFIX = "_2"
DEFAULT_BUDGET = 42.0
BUDGET_CAP = 50.0
MIN_STAKE = max(float(getattr(be, "MIN_STAKE", 1.0)), 1.05)
STAKE_PCT = float(getattr(be, "STAKE_PCT", 0.02))
PX_MIN = float(getattr(be, "PX_MIN", 0.12))
PX_MAX = float(getattr(be, "PX_MAX", 0.82))
MAKER_MARGIN = float(getattr(be, "MAKER_MARGIN", 0.05))
MAKER_CANCEL_MARGIN = float(getattr(be, "MAKER_CANCEL_MARGIN", 0.02))
TAKER_EDGE = float(getattr(be, "TAKER_EDGE", 0.08))
MAX_EDGE_SANITY = float(getattr(be, "MAX_EDGE_SANITY", 0.30))
MAX_DIR_EXPOSURE_PCT = float(getattr(be, "MAX_DIR_EXPOSURE_PCT", 0.12))
MAX_TOTAL_EXPOSURE_PCT = float(getattr(be, "MAX_TOTAL_EXPOSURE_PCT", 0.50))
TRADE_HORIZONS = tuple(getattr(be, "TRADE_HORIZONS", ("7d", "1m")))
MIN_LIQ = float(getattr(be, "MIN_LIQ", 2000.0))
MIN_HOURS_LEFT = 2.0

POLL_INTERVAL = 180.0
SNAPSHOT_STALE_SEC = 2.0 * POLL_INTERVAL
SYNC_INTERVAL_SEC = 5.0
WALLET_SYNC_SEC = 60.0
EQUITY_INTERVAL_SEC = 30.0
SETTLE_INTERVAL_SEC = 30.0
ORDER_MATCH_RECHECK_SEC = 20.0
ORDER_MATCH_AFTER_CANCEL_SEC = 1800.0
WALLET_IDLE_TOLERANCE = 0.50

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_OP_LOCKS: dict[str, threading.RLock] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: CLOBLiveExecutor | None = None
_BOOK_LOCK = threading.Lock()
_BOOK: "BarrierLiveBook | None" = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _data_dir() -> Path:
    raw = os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    raw = (os.environ.get("BARRIER_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "barrier_live.sqlite"


def source_db_path() -> Path:
    """Сигнальная база бумажного barrier_engine (markets + snapshots)."""
    return be.db_path()


def _read_env_budget() -> str:
    raw = (os.environ.get("BARRIER_LIVE_BUDGET") or "").strip()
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
                if k.strip() == "BARRIER_LIVE_BUDGET":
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


def get_book() -> "BarrierLiveBook":
    global _BOOK
    with _BOOK_LOCK:
        if _BOOK is None:
            _BOOK = BarrierLiveBook()
        return _BOOK


def get_executor() -> CLOBLiveExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = CLOBLiveExecutor(env_suffix=ENV_SUFFIX)
        return _EXECUTOR


def _ping(text: str) -> None:
    def _deliver(msg: str) -> None:
        try:
            from app.telegram_bot import notify_text
            notify_text(msg)
        except Exception:
            log.info("barrier_live: телеграм не отправлен")
    threading.Thread(target=_deliver, args=(text,), daemon=True, name="barrier-live-tg").start()


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _hours_left(row: dict, now: float) -> float:
    exp = _finite(row.get("expiry_ts"))
    if exp is None:
        return 0.0
    return max(0.0, (exp - now) / 3600.0)


def _p_side(row: dict, side: str) -> float:
    p_yes = float(row.get("p_fair_yes") or 0.0)
    return p_yes if side == "Yes" else (1.0 - p_yes)


def _side_quotes(row: dict, side: str) -> tuple[float | None, float | None]:
    if side == "Yes":
        return _finite(row.get("yes_bid")), _finite(row.get("yes_ask"))
    return _finite(row.get("no_bid")), _finite(row.get("no_ask"))


def load_latest_snapshot_rows(source_path: Path | None = None) -> tuple[float | None, list[dict]]:
    """Последний снимок каждого нерешённого рынка из barrier.sqlite."""
    path = Path(source_path) if source_path else source_db_path()
    if not path.exists():
        return None, []
    conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("pragma query_only=ON")
        raw = conn.execute(
            """select m.condition_id, m.asset, m.direction, m.strike, m.horizon,
                      m.expiry_ts, m.expiry_date, m.title, m.yes_token, m.no_token, m.liq,
                      s.ts, s.spot, s.iv, s.p_fair_yes,
                      s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
               from markets m
               join snapshots s on s.id = (
                   select s2.id from snapshots s2
                   where s2.condition_id = m.condition_id
                   order by s2.id desc limit 1
               )
               where (m.outcome is null or m.outcome = '')"""
        ).fetchall()
    except Exception:
        log.warning("barrier_live: не удалось прочитать %s", path, exc_info=True)
        return None, []
    finally:
        conn.close()
    rows = [dict(r) for r in raw]
    ts = max((_finite(r.get("ts")) or 0.0) for r in rows) if rows else None
    return (ts if ts and ts > 0 else None), rows


def _other_account_books_active(folder: Path | None = None, own: Path | None = None) -> list[str]:
    """Живые книги на кошельке _2, которые сейчас включены и не должны делить кошелёк."""
    base = folder or db_path().parent
    own_path = (own or db_path()).resolve()
    active: list[str] = []
    # live_copy_3 — архив: даже leftover enabled=1 не торгует и не делит кошелёк.
    for name in ("pfair_live",):
        path = base / f"{name}.sqlite"
        if not path.exists():
            continue
        try:
            if path.resolve() == own_path:
                continue
            conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=3)
            try:
                row = conn.execute("select enabled from config where id = 1").fetchone()
            finally:
                conn.close()
            if row is not None and int(row[0] or 0) == 1:
                active.append(name)
        except Exception:
            continue
    return active


class BarrierLiveBook:
    def __init__(self, path: Path | None = None, executor: CLOBLiveExecutor | None = None) -> None:
        self.path = Path(path) if path else db_path()
        self.source_path = source_db_path()
        self._executor = executor
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        self._op_lock = _op_lock_for(self.path)
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)
        self.sync_healthy = False
        self._latest_rows: dict[str, dict] = {}
        self._latest_ts: float | None = None
        self._risk_armed_at: float = 0.0
        self._match_checked: dict[str, float] = {}

    # ---------- SQLite ----------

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
                  budget real not null default 42.0,
                  started_at text not null,
                  wallet_balance real,
                  wallet_allowance real,
                  wallet_checked_at text,
                  last_error text not null default '',
                  risk_mode integer not null default 0,
                  risk_since text,
                  cancel_errors integer not null default 0
                );
                create table if not exists positions (
                  token_id text primary key,
                  condition_id text not null,
                  asset text not null,
                  horizon text not null,
                  expiry_date text not null default '',
                  dir_view text not null,
                  title text not null default '',
                  side text not null,
                  trigger text not null default '',
                  p_fair_entry real not null default 0,
                  iv_entry real not null default 0,
                  spot_entry real not null default 0,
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
                create index if not exists bl_pos_status_idx on positions(status, condition_id);
                create table if not exists live_orders (
                  id integer primary key autoincrement,
                  order_id text not null default '',
                  condition_id text not null,
                  asset text not null,
                  horizon text not null,
                  expiry_date text not null default '',
                  dir_view text not null,
                  title text not null default '',
                  side text not null,
                  token_id text not null,
                  limit_px real not null,
                  p_fair_placed real not null,
                  iv_entry real not null default 0,
                  spot_entry real not null default 0,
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
                create index if not exists bl_orders_open_idx on live_orders(status, condition_id);
                create index if not exists bl_orders_oid_idx on live_orders(order_id);
                create table if not exists clob_fills (
                  fill_key text primary key,
                  order_id text not null,
                  condition_id text not null default '',
                  token_id text not null,
                  shares real not null,
                  reported_shares real not null default 0,
                  price real not null,
                  stake real not null,
                  fee real not null default 0,
                  created_at text not null
                );
                create index if not exists bl_fills_oid_idx on clob_fills(order_id);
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
                create index if not exists bl_events_idx on events_log(id desc);
                """
            )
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

    def _log_event_conn(self, conn: sqlite3.Connection, kind: str, detail: str, condition_id: str = "") -> None:
        conn.execute(
            "insert into events_log (created_at, kind, condition_id, detail) values (?, ?, ?, ?)",
            (_now_iso(), kind, condition_id, _safe_text(detail)),
        )

    def _account(self, conn: sqlite3.Connection) -> tuple[float, float, float, float]:
        cfg = self._cfg(conn)
        budget = float(cfg["budget"])
        closed_pnl = float(
            conn.execute("select coalesce(sum(pnl), 0) from positions where status = 'closed'").fetchone()[0] or 0.0
        )
        open_cost = 0.0
        open_val = 0.0
        for r in conn.execute("select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"):
            open_cost += float(r["stake"]) + float(r["fee"])
            mk = float(r["mark"]) if r["mark"] is not None else float(r["price"])
            open_val += float(r["shares"]) * mk
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        return cash, equity, open_cost, open_val

    def _locked_orders_conn(self, conn: sqlite3.Connection) -> float:
        """Остаток открытых лимиток в долларах. CLOB collateral не уменьшается, пока заявка висит."""
        return float(
            conn.execute(
                """select coalesce(sum(max(0.0, shares - filled_shares) * limit_px), 0)
                   from live_orders where status = 'open'"""
            ).fetchone()[0]
            or 0.0
        )

    def _risk_capital_conn(self, conn: sqlite3.Connection) -> tuple[float, float]:
        """(свободный кэш, капитал) для размера и лимитов от фактического кошелька _2."""
        cash, equity, _cost, open_val = self._account(conn)
        locked = self._locked_orders_conn(conn)
        wb = self._cfg(conn).get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            live_cash = max(0.0, float(wb) - locked)
            return live_cash, max(0.0, float(wb) + open_val)
        return max(0.0, cash - locked), equity

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        cash, equity, _c, _v = self._account(conn)
        wb = self._cfg(conn).get("wallet_balance")
        conn.execute(
            "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, ?)",
            (_now_iso(), round(cash, 4), round(equity, 4), wb),
        )

    def record_equity(self) -> None:
        with self._lock, self._connect() as conn:
            self._snapshot_equity_conn(conn)

    def sync_budget(self) -> dict:
        want = configured_budget()
        changed = False
        with self._lock, self._connect() as conn:
            old = float(self._cfg(conn)["budget"])
            if abs(want - old) > 1e-9:
                shift = want - old
                conn.execute("update config set budget = ? where id = 1", (want,))
                if abs(shift) > 1e-9 and conn.execute("select 1 from equity limit 1").fetchone() is not None:
                    conn.execute("update equity set equity = equity + ?, cash = cash + ?", (shift, shift))
                self._log_event_conn(conn, "budget", f"лимит стратегии изменён {old:.2f} -> {want:.2f} $ (BARRIER_LIVE_BUDGET)")
                changed = True
        return {"changed": changed, "budget": want}

    # ---------- Состояние и рубильник ----------

    def is_enabled(self) -> bool:
        with self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn)["enabled"]))

    def _read_risk_mode(self) -> bool:
        with self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn).get("risk_mode") or 0))

    def _set_risk_mode_conn(self, conn: sqlite3.Connection, active: bool) -> None:
        conn.execute("update config set risk_mode = ? where id = 1", (1 if active else 0,))

    def guard_reason(self) -> str:
        active = _other_account_books_active(self.path.parent, self.path)
        if active:
            return "на кошельке _2 включена другая книга: " + ", ".join(active)
        return ""

    def set_enabled(self, enabled: bool) -> dict:
        cancelled = 0
        guard = ""
        with self._op_lock:
            if enabled:
                guard = self.guard_reason()
                if guard:
                    with self._lock, self._connect() as conn:
                        conn.execute("update config set last_error = ? where id = 1", (guard,))
                        self._log_event_conn(conn, "guard", guard)
                    return self.summary()
                self.sync_budget()
            with self._lock, self._connect() as conn:
                conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
                self._log_event_conn(conn, "toggle", "включена" if enabled else "поставлена на паузу")
            if not enabled:
                # Отмена идёт вне _lock (там свой _lock), но под _op_lock.
                cancelled = self._cancel_all_locked("пауза реальной торговли")
        _ping(f"[Реал барьеры] {'включена' if enabled else 'на паузе'}")
        out = self.summary()
        if cancelled:
            out["cancelled"] = cancelled
        if guard:
            out["guard"] = guard
        return out

    def refresh_wallet(self) -> dict:
        ex = self._exec()
        info = ex.balance_now() if not isinstance(ex, dict) else dict(ex)
        now = _now_iso()
        with self._lock, self._connect() as conn:
            if info.get("ok"):
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ?, last_error = '' where id = 1",
                    (float(info.get("balance") or 0.0), float(info.get("allowance") or 0.0), now),
                )
            else:
                conn.execute(
                    "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                    (now, _safe_text(info.get("message") or "wallet check failed")),
                )
        return info

    # ---------- Заявки и филлы ----------

    def _open_orders_conn(self, conn: sqlite3.Connection) -> list[dict]:
        return [dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by id").fetchall()]

    def _has_activity_conn(self, conn: sqlite3.Connection) -> bool:
        cfg = self._cfg(conn)
        if int(cfg.get("enabled") or 0):
            return True
        return bool(
            conn.execute("select 1 from positions where status = 'open' limit 1").fetchone()
            or conn.execute("select 1 from live_orders where status = 'open' limit 1").fetchone()
        )

    def cancel_all_open_orders(self, reason: str = "отмена всех ордеров") -> int:
        with self._op_lock:
            return self._cancel_all_locked(reason)

    def _cancel_all_locked(self, reason: str) -> int:
        with self._lock, self._connect(readonly=True) as conn:
            orders = self._open_orders_conn(conn)
        if not orders:
            return 0
        return self._cancel_selected_orders_locked([(o, reason) for o in orders])

    def _cancel_selected_orders_locked(self, cancel_list: list[tuple[dict, str]]) -> int:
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
                conn.execute("update config set cancel_errors = cancel_errors + ? where id = 1", (cancel_errors,))
            else:
                conn.execute("update config set cancel_errors = 0 where id = 1")
        if cancel_ids:
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("barrier_live: sync после отмены не удался", exc_info=True)
        return cancelled

    def _book_fill_conn(
        self,
        conn: sqlite3.Connection,
        order_id: int,
        *,
        cumulative: float,
        fill_key: str,
        price: float,
        taker: bool = False,
        reported: float = 0.0,
    ) -> float:
        """Филл по заявке: в позицию добавляются только ещё не учтённые шары.

        `cumulative` — сколько шаров заявки исполнено суммарно по данным источника
        (size_matched или сумма трейдов). Потолок — размер заявки. Повторный ключ
        не добавляет позицию второй раз.
        """
        order_row = conn.execute("select * from live_orders where id = ?", (order_id,)).fetchone()
        if order_row is None:
            return 0.0
        oid = str(order_row["order_id"] or "").strip().lower()
        cap = float(order_row["shares"] or 0.0)
        cum = float(cumulative or 0.0)
        if cap > 0:
            cum = min(cum, cap)
        booked = float(order_row["filled_shares"] or 0.0)
        delta = cum - booked
        px = float(price or 0.0)
        if not (0.0 < px < 1.0):
            px = float(order_row["limit_px"] or 0.0)
        if delta <= 1e-6:
            if fill_key and reported > 0:
                conn.execute(
                    """insert or ignore into clob_fills (
                         fill_key, order_id, condition_id, token_id, shares, reported_shares,
                         price, stake, fee, created_at
                       ) values (?, ?, ?, ?, 0, ?, ?, 0, 0, ?)""",
                    (
                        fill_key, oid, str(order_row["condition_id"]), str(order_row["token_id"]),
                        float(reported), px, _now_iso(),
                    ),
                )
            return 0.0
        if not (0.0 < px < 1.0):
            return 0.0
        stake = delta * px
        fee = calc_taker_fee(stake, px, FEE_RATE_CRYPTO) if taker else 0.0
        inserted = conn.execute(
            """insert or ignore into clob_fills (
                 fill_key, order_id, condition_id, token_id, shares, reported_shares,
                 price, stake, fee, created_at
               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                fill_key, oid, str(order_row["condition_id"]), str(order_row["token_id"]),
                round(delta, 8), float(reported or delta), px, round(stake, 6), round(fee, 6), _now_iso(),
            ),
        )
        if not inserted.rowcount:
            return 0.0
        new_filled = booked + delta
        prev_px = float(order_row["fill_px"] or 0.0)
        avg_px = ((booked * prev_px) + stake) / new_filled if new_filled > 0 else px
        status = "filled" if cap > 0 and new_filled + 1e-6 >= cap else str(order_row["status"] or "open")
        conn.execute(
            """update live_orders
               set filled_shares = ?, filled_at = ?, fill_px = ?, status = ?, updated_at = ?
               where id = ?""",
            (round(new_filled, 8), _now_iso(), round(avg_px, 6), status, _now_iso(), order_row["id"]),
        )
        token = str(order_row["token_id"])
        existing = conn.execute("select * from positions where token_id = ?", (token,)).fetchone()
        if existing is not None and str(existing["status"]) != "open":
            # Поздний филл по уже закрытой позиции: закрытую строку не переписываем.
            self._log_event_conn(
                conn, "late_fill",
                f"{order_row['side']} {delta:.2f} @{px:.2f} не добавлен: позиция уже закрыта",
                str(order_row["condition_id"]),
            )
            return 0.0
        if existing is None:
            conn.execute(
                """insert into positions (
                     token_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, trigger,
                     p_fair_entry, iv_entry, spot_entry, price, shares, stake, fee, mark, opened_at,
                     status, closed_at, close_price, pnl, close_reason, order_id
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, '', ?)""",
                (
                    token, order_row["condition_id"], order_row["asset"], order_row["horizon"],
                    str(order_row["expiry_date"] or ""), order_row["dir_view"], str(order_row["title"] or ""),
                    order_row["side"], "taker_8c" if taker else "maker_5c",
                    round(float(order_row["p_fair_placed"] or 0.0), 4),
                    round(float(order_row["iv_entry"] or 0.0), 4),
                    round(float(order_row["spot_entry"] or 0.0), 4),
                    px, delta, stake, fee, px, _now_iso(), str(order_row["order_id"] or "") or oid,
                ),
            )
        else:
            tot_sh = float(existing["shares"]) + delta
            tot_st = float(existing["stake"]) + stake
            tot_fee = float(existing["fee"] or 0.0) + fee
            conn.execute(
                """update positions
                   set shares = ?, stake = ?, fee = ?, price = ?, mark = ?
                   where token_id = ? and status = 'open'""",
                (tot_sh, tot_st, tot_fee, tot_st / tot_sh, px, token),
            )
        self._log_event_conn(
            conn, "fill",
            f"{order_row['side']} {delta:.2f} @{px:.2f} ({stake:.2f}$)" + (" тейкер" if taker else " мейкер"),
            str(order_row["condition_id"]),
        )
        return delta

    def _book_order_match_conn(self, conn: sqlite3.Connection, order: dict, snap: dict) -> bool:
        oid = str(order.get("order_id") or "").strip().lower()
        if not oid:
            return False
        try:
            matched = float(snap.get("shares") or 0.0)
        except (TypeError, ValueError):
            return False
        if matched <= 0.01:
            return False
        cap = float(order.get("shares") or 0.0)
        cumulative = min(matched, cap) if cap > 0 else matched
        px = float(snap.get("price") or 0.0)
        if not (0.0 < px < 1.0):
            px = float(order.get("limit_px") or 0.0)
        added = self._book_fill_conn(
            conn, int(order["id"]), cumulative=cumulative,
            fill_key=f"sm:{oid}:{cumulative:.6f}", price=px, taker=False,
        )
        return added > 0

    def sync_orders_and_fills(self, *, force_match: bool = False) -> dict:
        """Сверяет лимитки с биржей: лента трейдов + size_matched, один филл — один раз."""
        with self._op_lock:
            now = time.time()
            cutoff_iso = datetime.fromtimestamp(now - ORDER_MATCH_AFTER_CANCEL_SEC, tz=timezone.utc).isoformat(timespec="seconds")
            with self._lock, self._connect(readonly=True) as conn:
                tracked = [dict(r) for r in conn.execute(
                    """select * from live_orders
                       where order_id <> '' and status in ('open', 'sending')
                       union all
                       select * from live_orders
                       where id in (
                         select id from live_orders
                         where order_id <> '' and status = 'cancelled'
                           and filled_shares + 0.05 < shares and updated_at >= ?
                         order by updated_at desc limit 60
                       )""",
                    (cutoff_iso,),
                ).fetchall()]
            if not tracked:
                return {"fills": 0, "closed_missing": 0}
            order_by_oid = {str(r["order_id"]).strip().lower(): r for r in tracked if r.get("order_id")}
            ex = self._exec()
            open_on_exchange: set[str] | None = None
            if hasattr(ex, "fetch_open_orders"):
                rows_open = ex.fetch_open_orders()
                if rows_open is not None:
                    open_on_exchange = {str(r.get("order_id") or "").strip().lower() for r in rows_open if r.get("order_id")}
            if hasattr(ex, "fetch_open_order_ids") and open_on_exchange is None:
                open_on_exchange = ex.fetch_open_order_ids()
            recent_fills: list[dict] = []
            if hasattr(ex, "fetch_recent_fills_for_orders"):
                recent_fills = ex.fetch_recent_fills_for_orders(set(order_by_oid.keys()))
            trades_failed = getattr(ex, "last_trades_ok", True) is False
            matches: dict[str, dict | None] = {}
            if hasattr(ex, "fetch_order_matched"):
                for order in tracked:
                    oid = str(order.get("order_id") or "").strip().lower()
                    if not oid:
                        continue
                    if not force_match:
                        last = self._match_checked.get(oid)
                        if order["status"] != "open":
                            if last is not None and now - last < ORDER_MATCH_RECHECK_SEC:
                                continue
                        elif not trades_failed and open_on_exchange is not None and oid in open_on_exchange:
                            if last is not None and now - last < ORDER_MATCH_RECHECK_SEC:
                                continue
                    matches[oid] = ex.fetch_order_matched(str(order.get("order_id") or ""))
                    self._match_checked[oid] = now
            new_fills = 0
            closed_missing = 0
            notices: list[str] = []
            with self._lock, self._connect() as conn:
                # 1. Трейды ленты: каждый fill_key отдельно, цена этого трейда, cumulative по заявке.
                for f in recent_fills:
                    fk = str(f.get("fill_key") or "")
                    oid = str(f.get("order_id") or "").strip().lower()
                    if not fk or not oid or oid not in order_by_oid:
                        continue
                    if conn.execute("select 1 from clob_fills where fill_key = ?", (fk,)).fetchone():
                        continue
                    if str(f.get("side") or "BUY").upper() != "BUY":
                        continue
                    sh = float(f.get("shares") or 0.0)
                    px = float(f.get("price") or 0.0)
                    if sh <= 0 or not (0.0 < px < 1.0):
                        continue
                    order = order_by_oid[oid]
                    already_traded = float(
                        conn.execute(
                            "select coalesce(sum(reported_shares), 0) from clob_fills where lower(order_id) = ? and fill_key not like 'sm:%'",
                            (oid,),
                        ).fetchone()[0] or 0.0
                    )
                    cumulative = already_traded + sh
                    added = self._book_fill_conn(
                        conn, int(order["id"]), cumulative=cumulative,
                        fill_key=fk, price=px, taker=False, reported=sh,
                    )
                    if added > 0:
                        new_fills += 1
                        self._log_event_conn(
                            conn, "fill",
                            f"{order['side']} {added:.2f} @{px:.2f} ({added * px:.2f}$) по ленте",
                            str(order.get("condition_id") or ""),
                        )
                        notices.append(
                            f"[Реал барьеры] филл {order['asset']} {order['horizon']} {order['side'].upper()} "
                            f"{added:.2f} шар. @{px:.2f} ({added * px:.2f} $)"
                        )
                # 2. size_matched (часто раньше ленты): только то, что лента ещё не покрыла.
                for order in tracked:
                    oid = str(order.get("order_id") or "").strip().lower()
                    snap = matches.get(oid)
                    if not snap:
                        continue
                    try:
                        matched = float(snap.get("shares") or 0.0)
                    except (TypeError, ValueError):
                        continue
                    if matched <= 0.01:
                        continue
                    cur = conn.execute("select * from live_orders where id = ?", (order["id"],)).fetchone()
                    if cur is None:
                        continue
                    traded = float(
                        conn.execute(
                            "select coalesce(sum(reported_shares), 0) from clob_fills where lower(order_id) = ? and fill_key not like 'sm:%'",
                            (oid,),
                        ).fetchone()[0] or 0.0
                    )
                    if matched <= traded + 0.01:
                        continue
                    if self._book_order_match_conn(conn, dict(cur), snap):
                        new_fills += 1
                        notices.append(
                            f"[Реал барьеры] филл {order['asset']} {order['horizon']} {order['side'].upper()} "
                            f"{float(snap.get('shares') or 0):.2f} шар. по заявке"
                        )
                # 3. Заявка числится open в БД, но её нет в стакане. Пустой стакан после
                # рестарта и LIVE/молчание get_order оставляют заявку открытой.
                if open_on_exchange is not None:
                    for r in tracked:
                        if r["status"] != "open":
                            continue
                        oid = str(r["order_id"]).strip().lower()
                        if oid in open_on_exchange:
                            continue
                        if now - float(r.get("placed_at") or 0.0) < 4.0:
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

    # ---------- Резолв ----------

    @staticmethod
    def _fetch_resolution(condition_id: str) -> dict[str, float] | None:
        if not condition_id:
            return None
        try:
            import httpx
            r = httpx.get(f"https://clob.polymarket.com/markets/{condition_id}", timeout=10.0, trust_env=False)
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

    def settle_open_positions(self, now: float | None = None) -> int:
        del now
        with self._lock, self._connect(readonly=True) as conn:
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]
        if not opened:
            return 0
        resolutions: dict[str, dict[str, float] | None] = {}
        for r in opened:
            cid = str(r.get("condition_id") or "")
            if cid and cid not in resolutions:
                resolutions[cid] = self._fetch_resolution(cid)
        settled = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for r in opened:
                res = resolutions.get(str(r.get("condition_id") or ""))
                if not res or r["token_id"] not in res:
                    continue
                payout = float(res[r["token_id"]])
                proceeds = float(r["shares"]) * payout
                pnl = proceeds - float(r["stake"]) - float(r.get("fee") or 0.0)
                cur = conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                       where token_id = ? and status = 'open'""",
                    (_now_iso(), payout, pnl, "resolved_win" if payout >= 0.5 else "resolved_loss", payout, r["token_id"]),
                )
                if not cur.rowcount:
                    continue
                self._log_event_conn(
                    conn, "settle",
                    f"{r['side']} {'выигрыш' if payout >= 0.5 else 'проигрыш'} {pnl:+.2f}$",
                    str(r.get("condition_id") or ""),
                )
                notices.append(
                    f"[Реал барьеры] {r['asset']} {r['horizon']} {'выигрыш' if payout >= 0.5 else 'проигрыш'} {pnl:+.2f} $"
                )
                settled += 1
            if settled:
                self._snapshot_equity_conn(conn)
        for msg in notices:
            _ping(msg)
        return settled

    # ---------- risk-only ----------

    def note_snapshot(self, ts: float | None) -> None:
        if ts is not None:
            self._latest_ts = float(ts)

    def enter_risk_mode(self, age: float | None) -> bool:
        reason = (
            "снимок barrier.sqlite не найден"
            if age is None
            else f"снимок barrier.sqlite устарел на {age:.0f} с (> {SNAPSHOT_STALE_SEC:.0f} с)"
        )
        with self._op_lock:
            first = False
            has_activity = False
            with self._lock, self._connect() as conn:
                cfg = self._cfg(conn)
                first = not bool(int(cfg.get("risk_mode") or 0))
                has_activity = self._has_activity_conn(conn)
                if first:
                    self._set_risk_mode_conn(conn, True)
                    conn.execute("update config set last_error = ?, risk_since = ? where id = 1", (_safe_text(reason), _now_iso()))
                    self._log_event_conn(conn, "risk_mode", reason)
            if first:
                self._risk_armed_at = time.time()
                if has_activity:
                    _ping(f"[Реал барьеры] риск-режим: {reason}; новые входы запрещены, открытые лимитки снимаются")
                try:
                    self._cancel_all_locked("risk-only: снимок устарел")
                except Exception:
                    log.warning("barrier_live: отмена лимиток в risk-only не удалась", exc_info=True)
            return first

    def _leave_risk_mode_conn(self, conn: sqlite3.Connection) -> None:
        cfg = self._cfg(conn)
        if int(cfg.get("risk_mode") or 0):
            self._set_risk_mode_conn(conn, False)
            conn.execute("update config set risk_since = null where id = 1")
            self._log_event_conn(conn, "risk_mode_off", "снимок снова свежий")

    # ---------- Торговый цикл ----------

    @staticmethod
    def _maker_stake(equity: float, cash: float, px: float) -> float | None:
        """Размер мейкер-лимитки: max(1,05 $, 2 % капитала, 5 шаров по цене), круг до цента вверх."""
        min_for_shares = math.ceil(MIN_SHARES * px * 100.0 - 1e-9) / 100.0
        need = max(MIN_STAKE, be._cents(equity * STAKE_PCT), min_for_shares)
        if cash + 1e-9 < need:
            return None
        return need

    def plan_entries_conn(self, conn: sqlite3.Connection, rows: dict[str, dict]) -> list[dict]:
        """План входов по тем же правилам, что бумажный process_cycle."""
        cfg = self._cfg(conn)
        if not int(cfg["enabled"]) or int(cfg.get("risk_mode") or 0):
            return []
        cash, equity = self._risk_capital_conn(conn)
        live_orders = self._open_orders_conn(conn)
        existing_cids = {r[0] for r in conn.execute("select condition_id from positions").fetchall()}
        open_order_cids = {r["condition_id"] for r in live_orders}
        dir_stake: dict[tuple[str, str], float] = {}
        total_open = 0.0
        for r in conn.execute("select asset, dir_view, stake from positions where status = 'open'"):
            k = (r["asset"], r["dir_view"])
            dir_stake[k] = dir_stake.get(k, 0.0) + float(r["stake"])
            total_open += float(r["stake"])
        for r in live_orders:
            k = (r["asset"], r["dir_view"])
            dir_stake[k] = dir_stake.get(k, 0.0) + float(r["stake"])
            total_open += float(r["stake"])

        now = time.time()
        candidates = sorted(
            rows.values(),
            key=lambda x: max(
                _finite(x.get("edge_yes")) if x.get("edge_yes") is not None else -9.0,
                _finite(x.get("edge_no")) if x.get("edge_no") is not None else -9.0,
            ),
            reverse=True,
        )
        plans: list[dict] = []
        cash_now = cash
        total_now = total_open
        dir_now = dict(dir_stake)
        for snap in candidates:
            cid = str(snap.get("condition_id") or "")
            if not cid or cid in existing_cids or cid in open_order_cids:
                continue
            if str(snap.get("horizon")) not in TRADE_HORIZONS:
                continue
            if float(snap.get("liq") or 0.0) < MIN_LIQ or _hours_left(snap, now) < MIN_HOURS_LEFT:
                continue
            if cash_now + 1e-9 < MIN_STAKE or total_now >= equity * MAX_TOTAL_EXPOSURE_PCT:
                break
            best = None
            for side in ("Yes", "No"):
                bid, ask = _side_quotes(snap, side)
                if ask is None or bid is None or not (PX_MIN <= ask <= PX_MAX):
                    continue
                p_side = _p_side(snap, side)
                dv = be.directional_view(str(snap.get("direction") or ""), side)
                if dir_now.get((snap["asset"], dv), 0.0) >= equity * MAX_DIR_EXPOSURE_PCT:
                    continue
                ask_edge = p_side - ask
                if ask_edge > MAX_EDGE_SANITY:
                    continue
                if ask_edge >= TAKER_EDGE:
                    cand = (ask_edge, "taker", side, dv, p_side, ask, ask)
                else:
                    lim = be._cents(min(bid, p_side - MAKER_MARGIN))
                    if PX_MIN <= lim <= PX_MAX and (p_side - lim) >= MAKER_MARGIN - 1e-9 and 0.02 <= ask_edge <= MAX_EDGE_SANITY:
                        cand = (p_side - lim, "maker", side, dv, p_side, lim, ask)
                    else:
                        continue
                if best is None or cand[0] > best[0]:
                    best = cand
            if best is None:
                continue
            _sc, kind, side, dv, p_side, px_val, ask_val = best
            if kind == "taker":
                stake = be._cents(min(max(MIN_STAKE, equity * STAKE_PCT), cash_now))
                fee = calc_taker_fee(stake, px_val, FEE_RATE_CRYPTO)
                if stake + fee > cash_now + 1e-9:
                    denom = 1.0 + FEE_RATE_CRYPTO * (1.0 - px_val)
                    stake = be._cents(cash_now / denom) if denom > 0 else be._cents(cash_now)
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                    fee = calc_taker_fee(stake, px_val, FEE_RATE_CRYPTO)
                shares = max(MIN_SHARES, round(stake / px_val, 2))
                spend = stake + fee
            else:
                stake = self._maker_stake(equity, cash_now, px_val)
                if stake is None:
                    continue
                shares = max(MIN_SHARES, round(stake / px_val, 2))
                fee = 0.0
                spend = stake
            plans.append({
                "condition_id": cid,
                "asset": snap["asset"],
                "horizon": snap["horizon"],
                "expiry_date": str(snap.get("expiry_date") or ""),
                "dir_view": dv,
                "title": str(snap.get("title") or ""),
                "side": side,
                "kind": kind,
                "token_id": str(snap["yes_token"] if side == "Yes" else snap["no_token"]),
                "other_token_id": str(snap["no_token"] if side == "Yes" else snap["yes_token"]),
                "px": float(px_val),
                "ask": float(ask_val),
                "p_fair": float(p_side),
                "iv": float(snap.get("iv") or 0.0),
                "spot": float(snap.get("spot") or 0.0),
                "stake": float(stake),
                "shares": float(shares),
                "fee": float(fee),
            })
            cash_now -= spend
            total_now += stake
            dir_now[(snap["asset"], dv)] = dir_now.get((snap["asset"], dv), 0.0) + stake
        return plans

    def apply_snapshot_cycle(self, rows: list[dict], now: float, ts: float | None) -> dict:
        """Один цикл по последнему снимку: метки, отмены, входы (мейкер GTC / тейкер FAK)."""
        with self._op_lock:
            return self._apply_snapshot_cycle_locked(rows, now, ts)

    def _apply_snapshot_cycle_locked(self, rows: list[dict], now: float, ts: float | None) -> dict:
        by_cid = {str(r.get("condition_id") or ""): r for r in rows if r.get("condition_id")}
        self._latest_rows = by_cid
        self.note_snapshot(ts)
        age = None if ts is None else max(0.0, now - float(ts))
        if age is None or age > SNAPSHOT_STALE_SEC:
            self.enter_risk_mode(age)
            return {"riskMode": True, "cancelled": 0, "placed": 0, "taker": 0}
        with self._lock, self._connect() as conn:
            self._leave_risk_mode_conn(conn)
        try:
            self.sync_orders_and_fills()
            self.sync_healthy = True
        except Exception:
            self.sync_healthy = False
            log.warning("barrier_live: sync перед циклом не удался", exc_info=True)
        # 1. Метки и отмены по правилам бумаги.
        cancels: list[tuple[dict, str]] = []
        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            enabled = bool(int(cfg["enabled"]))
            open_orders = self._open_orders_conn(conn)
            open_order_cids_after: set[str] = set()
            for order in open_orders:
                cid = str(order["condition_id"])
                side = str(order["side"])
                row = by_cid.get(cid)
                reason = ""
                if not enabled:
                    reason = "пауза реальной торговли"
                elif row is None:
                    reason = "нет котировки в последнем снимке"
                else:
                    horizon = str(row.get("horizon") or "")
                    hl = (float(row["expiry_ts"]) - now) / 3600.0 if _finite(row.get("expiry_ts")) is not None else 0.0
                    if horizon not in TRADE_HORIZONS or hl < MIN_HOURS_LEFT:
                        reason = "окно закрывается (<2 ч)"
                    else:
                        p_side = _p_side(row, side)
                        if p_side < float(order["limit_px"]) + MAKER_CANCEL_MARGIN - 1e-9:
                            reason = "модель ушла от лимитки"
                if reason:
                    cancels.append((order, reason))
                else:
                    open_order_cids_after.add(cid)
            for pos in conn.execute("select token_id, condition_id, side from positions where status = 'open'").fetchall():
                row = by_cid.get(str(pos["condition_id"]))
                if row is None:
                    continue
                bid, ask = _side_quotes(row, str(pos["side"]))
                mk = ((bid + ask) / 2.0) if (bid is not None and ask is not None) else (bid or ask)
                if mk is not None and 0 < mk < 1:
                    conn.execute(
                        "update positions set mark = ? where token_id = ? and status = 'open'",
                        (float(mk), pos["token_id"]),
                    )
            plans = self.plan_entries_conn(conn, by_cid)
            if open_order_cids_after:
                plans = [p for p in plans if p["condition_id"] not in open_order_cids_after]
            if not self.sync_healthy:
                plans = []
        cancelled = self._cancel_selected_orders_locked(cancels) if cancels else 0
        if not plans:
            self.record_equity()
            return {"riskMode": False, "cancelled": cancelled, "placed": 0, "taker": 0}

        ex = self._exec()
        placed = taker_n = 0
        for plan in plans:
            try:
                self.sync_orders_and_fills()
                self.sync_healthy = True
            except Exception:
                self.sync_healthy = False
                log.warning("barrier_live: sync перед заявкой не удался", exc_info=True)
                break
            with self._lock, self._connect() as conn:
                cfg = self._cfg(conn)
                if not int(cfg["enabled"]) or int(cfg.get("risk_mode") or 0):
                    break
                if conn.execute("select 1 from positions where condition_id = ?", (plan["condition_id"],)).fetchone():
                    continue
                if conn.execute("select 1 from live_orders where status = 'open' and condition_id = ?", (plan["condition_id"],)).fetchone():
                    continue
                cash, equity = self._risk_capital_conn(conn)
            if cash + 1e-9 < MIN_STAKE:
                break
            if hasattr(ex, "fetch_open_orders"):
                remote = ex.fetch_open_orders()
                if remote is None:
                    with self._lock, self._connect() as conn:
                        self._log_event_conn(conn, "skip", "нет сверки открытых заявок биржи", plan["condition_id"])
                    continue
                if any(str(o.get("token_id") or "") == plan["token_id"] for o in remote):
                    continue
            fresh = {}
            if hasattr(ex, "fetch_quotes"):
                fresh = ex.fetch_quotes([plan["token_id"], plan["other_token_id"]]) or {}
                if not fresh:
                    continue
            fq = fresh.get(plan["token_id"]) or {}
            f_bid, f_ask = _finite(fq.get("bid")), _finite(fq.get("ask"))
            if f_bid is None or f_ask is None or f_bid > f_ask:
                continue
            if not (PX_MIN <= f_ask <= PX_MAX):
                continue
            if hasattr(ex, "conditional_balance"):
                try:
                    bal = ex.conditional_balance(plan["token_id"])
                except Exception:
                    bal = None
                if bal is not None and bal > 0.05:
                    continue
            p_side = float(plan["p_fair"])
            ask_edge = p_side - f_ask
            if ask_edge > MAX_EDGE_SANITY:
                continue
            if plan["kind"] == "taker":
                if ask_edge < TAKER_EDGE:
                    continue
                stake = be._cents(min(max(MIN_STAKE, equity * STAKE_PCT), cash))
                fee = calc_taker_fee(stake, f_ask, FEE_RATE_CRYPTO)
                if stake + fee > cash + 1e-9:
                    denom = 1.0 + FEE_RATE_CRYPTO * (1.0 - f_ask)
                    stake = be._cents(cash / denom) if denom > 0 else be._cents(cash)
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                if stake + 1e-9 < MIN_STAKE:
                    continue
                if self._place_taker(ex, plan, stake, f_ask):
                    taker_n += 1
                    placed += 1
                time.sleep(0.4)
            else:
                lim = be._cents(min(f_bid, p_side - MAKER_MARGIN))
                if not (PX_MIN <= lim <= PX_MAX) or (p_side - lim) < MAKER_MARGIN - 1e-9:
                    continue
                if ask_edge < 0.02 or ask_edge > MAX_EDGE_SANITY:
                    continue
                if f_ask <= lim:
                    # post_only пересёк бы стакан: в реальный вход не идём.
                    continue
                stake = self._maker_stake(equity, cash, lim)
                if stake is None:
                    continue
                shares = max(MIN_SHARES, round(stake / lim, 2))
                if self._place_maker(ex, plan, lim, stake, shares):
                    placed += 1
                time.sleep(0.4)
        self.record_equity()
        return {"riskMode": False, "cancelled": cancelled, "placed": placed, "taker": taker_n}

    def _reserve_order_conn(self, plan: dict, limit_px: float, stake: float, shares: float, status: str) -> int:
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """insert into live_orders (
                     order_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, token_id,
                     limit_px, p_fair_placed, iv_entry, spot_entry, stake, shares, filled_shares,
                     placed_at, status, reason, updated_at
                   ) values ('', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, '', ?)""",
                (
                    plan["condition_id"], plan["asset"], plan["horizon"], plan.get("expiry_date") or "",
                    plan["dir_view"], plan["title"], plan["side"], plan["token_id"],
                    float(limit_px), round(float(plan["p_fair"]), 4), round(float(plan["iv"]), 4),
                    round(float(plan["spot"]), 4), float(stake), float(shares), time.time(), status, _now_iso(),
                ),
            )
            return int(cur.lastrowid)

    def _place_maker(self, ex: Any, plan: dict, limit_px: float, stake: float, shares: float) -> bool:
        row_id = self._reserve_order_conn(plan, limit_px, stake, shares, "sending")
        res = ex.place_limit_buy(plan["token_id"], limit_px, shares)
        oid = str(res.get("order_id") or "")
        with self._lock, self._connect() as conn:
            if res.get("ok") and oid:
                conn.execute(
                    "update live_orders set order_id = ?, status = 'open', updated_at = ?, reason = '' where id = ?",
                    (oid, _now_iso(), row_id),
                )
                self._log_event_conn(
                    conn, "place",
                    f"лимитка {plan['asset']} {plan['horizon']} {plan['side']} {shares:.2f} @{limit_px:.2f} ({stake:.2f}$)",
                    plan["condition_id"],
                )
                return True
            status = str(res.get("status") or "rejected")
            conn.execute(
                "update live_orders set order_id = ?, status = ?, reason = ?, updated_at = ? where id = ?",
                (oid, "cancelled" if status == "post_only_rejected" else "rejected",
                 _safe_text(res.get("reason") or status), _now_iso(), row_id),
            )
            self._log_event_conn(conn, "order_fail", f"лимитка не поставлена: {res.get('reason') or status}", plan["condition_id"])
        return False

    def _place_taker(self, ex: Any, plan: dict, stake: float, ask_px: float) -> bool:
        limit_px = round(min(0.99, float(ask_px) + ORDER_SLIPPAGE), 2)
        shares_cap = max(MIN_SHARES, round(stake / max(ask_px, 1e-6), 2))
        row_id = self._reserve_order_conn(plan, limit_px, stake, shares_cap, "sending")
        temp_oid = f"sending:{row_id}"
        with self._lock, self._connect() as conn:
            conn.execute("update live_orders set order_id = ? where id = ?", (temp_oid, row_id))
        res = ex.market_buy_fak(plan["token_id"], stake, limit_px, slippage=0.0)
        oid = str(res.get("order_id") or "")
        filled_usd = float(res.get("filled_usd") or 0.0)
        filled_sh = float(res.get("shares") or 0.0)
        fill_px = _finite(res.get("fill_price"))
        if res.get("ok") and filled_usd > 0 and filled_sh > 0 and fill_px:
            with self._lock, self._connect() as conn:
                conn.execute(
                    "update live_orders set order_id = ? where id = ?",
                    (oid or temp_oid, row_id),
                )
                added = self._book_fill_conn(
                    conn, row_id, cumulative=min(filled_sh, shares_cap),
                    fill_key=f"taker:{oid or temp_oid}:{filled_sh:.6f}", price=float(fill_px),
                    taker=True, reported=filled_sh,
                )
                if added <= 0:
                    conn.execute(
                        "update live_orders set status = 'filled', reason = ?, updated_at = ? where id = ?",
                        (f"биржа вернула филл {filled_sh:.2f}, позиция уже учтена", _now_iso(), row_id),
                    )
                else:
                    # FAK исполнен (возможно частично): заявка больше не открыта.
                    conn.execute(
                        "update live_orders set status = 'filled', reason = ?, updated_at = ? where id = ?",
                        (f"исполнено {added:.2f} шар. @{float(fill_px):.2f}", _now_iso(), row_id),
                    )
                if res.get("balance") is not None:
                    conn.execute(
                        "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ? where id = 1",
                        (float(res["balance"]), float(res.get("allowance") or 0.0), _now_iso()),
                    )
                self._snapshot_equity_conn(conn)
            return added > 0
        with self._lock, self._connect() as conn:
            conn.execute(
                "update live_orders set order_id = ?, status = 'rejected', reason = ?, updated_at = ? where id = ?",
                (oid or temp_oid, _safe_text(res.get("reason") or res.get("status") or "тейкер не исполнен"), _now_iso(), row_id),
            )
            self._log_event_conn(conn, "order_fail", f"тейкер не исполнен: {res.get('reason') or res.get('status')}", plan["condition_id"])
        return False

    # ---------- Сводка ----------

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()]
            closed_all = [dict(r) for r in conn.execute("select * from positions where status = 'closed' order by closed_at desc").fetchall()]
            live_orders = [dict(r) for r in conn.execute(
                "select * from live_orders where status in ('open', 'sending') order by id desc"
            ).fetchall()]
            recent = [dict(r) for r in conn.execute("select * from live_orders order by id desc limit 50").fetchall()]
            events = [dict(r) for r in conn.execute("select * from events_log order by id desc limit 40").fetchall()]
            snaps = sample_equity_rows(conn)
            locked = self._locked_orders_conn(conn)

        open_cost = open_val = open_pnl = 0.0
        for item in opened:
            mk = float(item["mark"]) if item["mark"] is not None else float(item["price"])
            val = float(item["shares"]) * mk
            fee = float(item.get("fee") or 0.0)
            unr = val - float(item["stake"]) - fee
            item["value"] = round(val, 4)
            item["pnl"] = round(unr, 4)
            open_cost += float(item["stake"]) + fee
            open_val += val
            open_pnl += unr
        closed_pnl = sum(float(r.get("pnl") or 0.0) for r in closed_all)
        wins = sum(1 for r in closed_all if float(r.get("pnl") or 0.0) > 0)
        losses = len(closed_all) - wins
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        wb = cfg.get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            avail_cash = max(0.0, float(wb) - locked)
            sizing_equity = max(0.0, float(wb) + open_val)
        else:
            avail_cash = max(0.0, cash - locked)
            sizing_equity = equity
        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": started, "equity": round(budget, 2)}]
        curve.append({"observed_at": _now_iso(), "equity": round(equity, 2)})
        guard = self.guard_reason()
        stale_age = None if self._latest_ts is None else max(0.0, time.time() - self._latest_ts)
        return {
            "enabled": bool(int(cfg["enabled"])),
            "budget": round(budget, 2),
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "availCash": round(avail_cash, 2),
            "equity": round(equity, 2),
            "sizingEquity": round(sizing_equity, 2),
            "openStake": round(open_cost, 2),
            "openPnl": round(open_pnl, 2),
            "closedPnl": round(closed_pnl, 2),
            "totalPnl": round(equity - budget, 2),
            "wins": wins,
            "losses": losses,
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "riskMode": bool(int(cfg.get("risk_mode") or 0)),
            "riskSince": cfg.get("risk_since"),
            "cancelErrors": int(cfg.get("cancel_errors") or 0),
            "guard": guard,
            "snapshotAgeSec": None if stale_age is None else round(stale_age, 1),
            "sourceTs": self._latest_ts,
            "limits": {
                "minStake": MIN_STAKE,
                "pxMin": PX_MIN,
                "pxMax": PX_MAX,
                "makerMargin": MAKER_MARGIN,
                "makerCancelMargin": MAKER_CANCEL_MARGIN,
                "takerEdge": TAKER_EDGE,
                "maxEdgeSanity": MAX_EDGE_SANITY,
                "maxDirExposurePct": MAX_DIR_EXPOSURE_PCT,
                "maxTotalExposurePct": MAX_TOTAL_EXPOSURE_PCT,
                "horizons": list(TRADE_HORIZONS),
                "minLiq": MIN_LIQ,
            },
            "perf": compute_perf(budget, equity - budget, started),
            "open": opened,
            "openOrders": live_orders,
            "closed": closed_all[:30],
            "orders": recent,
            "events": events,
            "curve": curve,
            "meta": {
                "envSuffix": ENV_SUFFIX,
                "sourceDb": str(self.source_path.name),
                "bookDb": str(self.path.name),
                "syncHealthy": bool(self.sync_healthy),
            },
        }


async def run_loop(resolve) -> None:
    """Фоновый цикл реального Deribit IV на кошельке Счёта 2 (_2)."""
    del resolve
    book = get_book()
    try:
        await asyncio.to_thread(book.sync_budget)
    except Exception:
        log.warning("barrier_live: sync_budget на старте не удался", exc_info=True)
    book.sync_healthy = False
    try:
        await asyncio.to_thread(book.sync_orders_and_fills)
        book.sync_healthy = True
    except Exception:
        log.warning("barrier_live: стартовый sync не удался, новые заявки не ставятся", exc_info=True)
        book.sync_healthy = False
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "barrier_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, база %s, источник %s)",
            book.is_enabled(), configured_budget(), info.get("balance"), book.path, book.source_path,
        )
    except Exception:
        log.warning("barrier_live: не удалось прочитать баланс на старте", exc_info=True)

    sync_at = time.time()
    wallet_at = time.time()
    settle_at = 0.0
    equity_at = 0.0
    snap_at = 0.0
    budget_at = time.time()
    last_stale_log = 0.0

    while True:
        await asyncio.sleep(0.5)
        now = time.time()

        if now - sync_at >= SYNC_INTERVAL_SEC:
            sync_at = now
            try:
                res = await asyncio.to_thread(book.sync_orders_and_fills)
                book.sync_healthy = True
                if res.get("fills"):
                    await asyncio.to_thread(book.refresh_wallet)
                    wallet_at = now
            except Exception:
                book.sync_healthy = False
                log.warning("barrier_live: ошибка sync_orders_and_fills", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("barrier_live: refresh_wallet skipped")

        if now - budget_at >= WALLET_SYNC_SEC:
            budget_at = now
            try:
                await asyncio.to_thread(book.sync_budget)
            except Exception:
                pass

        if now - settle_at >= SETTLE_INTERVAL_SEC:
            settle_at = now
            try:
                await asyncio.to_thread(book.settle_open_positions, now)
            except Exception:
                log.warning("barrier_live: settle_open_positions failed", exc_info=True)

        if now - equity_at >= EQUITY_INTERVAL_SEC:
            equity_at = now
            try:
                await asyncio.to_thread(book.record_equity)
            except Exception:
                pass

        if now - snap_at >= 2.0:
            snap_at = now
            try:
                ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
                await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, ts)
            except Exception:
                if now - last_stale_log > 300:
                    last_stale_log = now
                    log.warning("barrier_live: цикл по снимку не удался", exc_info=True)


def _self_check() -> None:
    """Правила входа реала совпадают с бумажным barrier_engine на одном и том же снимке."""
    import tempfile

    folder = Path(tempfile.mkdtemp())
    now = time.time()
    row = {
        "condition_id": "b1", "asset": "BTC", "direction": "reach", "strike": 60000.0, "horizon": "7d",
        "expiry_ts": int(now + 5 * 86400), "expiry_date": "2027-01-01", "hours_left": 120.0,
        "title": "Will Bitcoin reach $60,000?", "yes_token": "ty", "no_token": "tn", "liq": 20000.0,
        "spot": 48000.0, "iv": 0.55, "p_fair_yes": 0.60,
        "yes_bid": 0.55, "yes_ask": 0.58, "no_bid": 0.41, "no_ask": 0.42,
        "edge_yes": 0.02, "edge_no": -0.02,
    }
    paper = be.BarrierStore(folder / "barrier1.sqlite")
    res_paper = paper.process_cycle([{**row, "ts": now}], now)
    assert res_paper["placed"] == 1, res_paper
    with paper._connect(readonly=True) as conn:
        p_order = dict(conn.execute("select * from paper_orders").fetchone())
    book = BarrierLiveBook(folder / "barrier_live.sqlite")
    book.sync_budget()
    with book._lock, book._connect() as conn:
        conn.execute("update config set enabled = 1, wallet_balance = 42.0 where id = 1")
        plans = book.plan_entries_conn(conn, {"b1": {**row, "ts": now}})
    assert len(plans) == 1, plans
    plan = plans[0]
    assert plan["kind"] == "maker" and plan["side"] == p_order["side"]
    assert abs(plan["px"] - float(p_order["limit_px"])) < 1e-9, (plan["px"], p_order["limit_px"])
    # Тейкер: ask-edge >= 8 ¢ — обе книги выбирают тейкера по одному снимку.
    row_t = {**row, "condition_id": "b2", "yes_token": "ty2", "no_token": "tn2",
             "p_fair_yes": 0.72, "yes_bid": 0.55, "yes_ask": 0.58, "no_bid": 0.41, "no_ask": 0.44,
             "edge_yes": 0.14, "edge_no": -0.04}
    paper2 = be.BarrierStore(folder / "barrier2.sqlite")
    res2 = paper2.process_cycle([{**row_t, "ts": now}], now)
    assert res2["placed"] == 0 and res2["filled"] == 1, res2
    with paper2._connect(readonly=True) as conn:
        p_bet = dict(conn.execute("select * from paper_bets").fetchone())
    with book._lock, book._connect() as conn:
        plans2 = book.plan_entries_conn(conn, {"b2": {**row_t, "ts": now}})
    assert len(plans2) == 1 and plans2[0]["kind"] == "taker" and plans2[0]["side"] == p_bet["side"]
    assert abs(plans2[0]["px"] - float(p_bet["entry_px"])) < 1e-9
    print("barrier_live logic ok")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    _self_check()
