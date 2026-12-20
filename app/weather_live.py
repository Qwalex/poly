"""Реальная торговля погодным ансамблем (Open-Meteo 122 + METAR) на Polymarket CLOB V2.

Кошелёк Счёта 3 (env_suffix='_3'). Изолированная книга data/weather_live.sqlite:
новая статистика с нуля, старые книги live_copy_2/momoney_live не смешиваются и не
переписываются. Сигналы, вероятности и правила входа читаются из weather.sqlite,
который каждые 5 минут обновляет бумажный weather_engine (та же модель и кэши).

Исполнение:
- только GTC post_only BUY лимитки (ALLOW_TAKER=False), коридор 0,15–0,80,
  запас 8¢, потолок p − лимитка <= 24¢, фильтр 0,03 <= ask_edge <= 0,32;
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
    from app.poly_fees import FEE_RATE_WEATHER, calc_taker_fee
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
    from poly_fees import FEE_RATE_WEATHER, calc_taker_fee

log = logging.getLogger("app.weather_live")

ENV_SUFFIX = "_3"
DEFAULT_BUDGET = 40.0
BUDGET_CAP = 50.0
SYNC_INTERVAL_SEC = 1.0
WALLET_SYNC_SEC = 60.0
EQUITY_INTERVAL_SEC = 30.0
SETTLE_INTERVAL_SEC = 30.0
SNAPSHOT_POLL_SEC = 2.0
SNAPSHOT_STALE_SEC = 900.0
ORDER_MATCH_AFTER_CANCEL_SEC = 1800.0
MATCH_RECHECK_SEC = 20.0

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: CLOBLiveExecutor | None = None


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


def configured_budget() -> float:
    raw = (os.environ.get("WEATHER_LIVE_BUDGET") or "").strip()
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
        self._executor = executor
        self.sync_healthy = True
        self._latest_rows: dict[str, dict] = {}
        self._latest_snapshot_ts: float | None = None
        self._match_checked: dict[str, float] = {}
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)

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
                  last_error text not null default ''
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

    def _available_cash_conn(self, conn: sqlite3.Connection) -> float:
        budget_cash, _equity, _oc, _ov = self._account(conn)
        cfg = self._cfg(conn)
        ord_locked = float(
            conn.execute(
                """select coalesce(sum(max(0.0, shares - filled_shares) * limit_px), 0)
                   from live_orders where status = 'open'"""
            ).fetchone()[0]
            or 0.0
        )
        eff_budget = max(0.0, budget_cash - ord_locked)
        wb = cfg.get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            return max(0.0, min(eff_budget, max(0.0, float(wb) - ord_locked)))
        return eff_budget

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

    def set_enabled(self, enabled: bool) -> dict:
        cancelled = 0
        if not enabled:
            cancelled = self.cancel_all_open_orders("пауза реальной торговли")
        with self._lock, self._connect() as conn:
            conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
            if enabled and conn.execute("select 1 from equity limit 1 offset 1").fetchone() is None:
                # «Сброс статистики»: первая запись новой сессии начинается с текущего момента,
                # стартовая кривая остаётся одна точка равенства бюджета.
                now_iso = _now_iso()
                conn.execute("update config set started_at = ? where id = 1", (now_iso,))
                conn.execute("update equity set observed_at = ? where id = (select min(id) from equity)", (now_iso,))
            self._log_event_conn(conn, "toggle", "включена" if enabled else "поставлена на паузу")
        _ping(f"[Реал погода] {'включена' if enabled else 'на паузе'}")
        out = self.summary()
        if cancelled:
            out["cancelled"] = cancelled
        return out

    def refresh_wallet(self) -> dict:
        info = self._exec().balance_now()
        now = _now_iso()
        with self._lock, self._connect() as conn:
            if info.get("ok"):
                conn.execute(
                    """update config set wallet_balance = ?, wallet_allowance = ?,
                       wallet_checked_at = ?, last_error = '' where id = 1""",
                    (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                )
            else:
                conn.execute(
                    "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                    (now, _safe_text(info.get("message") or "wallet check failed")),
                )
        return info

    def cancel_all_open_orders(self, reason: str = "отмена всех ордеров") -> int:
        with self._lock, self._connect(readonly=True) as conn:
            rows = [dict(r) for r in conn.execute("select * from live_orders where status = 'open'").fetchall()]
        if not rows:
            return 0
        res = self._exec().cancel_all()
        cancelled = 0
        with self._lock, self._connect() as conn:
            for row in rows:
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                    (reason, _now_iso(), row["id"]),
                )
                cancelled += 1
            if not res.get("ok"):
                conn.execute("update config set last_error = ? where id = 1", (_safe_text(res.get("reason")),))
            self._log_event_conn(conn, "cancel_all", f"{reason} (снято {cancelled})")
        return cancelled

    # ---------- Учёт филлов: один филл CLOB не пишется дважды ----------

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
        cfg = self._cfg(conn)
        _cash, equity, _oc, _ov = self._account(conn)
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
        conn.execute(
            "update live_orders set filled_shares = ?, updated_at = ? where id = ? and filled_shares < ?",
            (matched, _now_iso(), order["id"], matched),
        )
        if delta <= 0.05:
            return False
        try:
            px = float(snap.get("price") or 0.0)
        except (TypeError, ValueError):
            px = 0.0
        if not (0.0 < px < 1.0):
            px = float(order["limit_px"])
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
                f"{order['role'] if 'role' in order.keys() else 'entry'} {order['side']} {delta:.2f} @{px:.2f} ({stake:.2f}$) по size_matched",
                str(order.get("condition_id") or ""),
            )
        return ok

    def sync_orders_and_fills(self) -> dict:
        """Сверяет открытые и недавно снятые лимитки с биржей и фиксирует реальные филлы."""
        now = time.time()
        with self._lock, self._connect(readonly=True) as conn:
            tracked = [
                dict(r)
                for r in conn.execute(
                    """select * from live_orders where order_id <> '' and status = 'open'
                       union all
                       select * from live_orders where id in (
                         select id from live_orders
                         where order_id <> '' and status = 'cancelled'
                           and filled_shares + 0.05 < shares and placed_at >= ?
                         order by placed_at desc limit 12
                       )""",
                    (now - ORDER_MATCH_AFTER_CANCEL_SEC,),
                ).fetchall()
            ]
        if not tracked:
            return {"fills": 0, "closed_missing": 0}
        order_by_oid = {str(r["order_id"]).strip().lower(): r for r in tracked if r.get("order_id")}
        ex = self._exec()
        open_on_exchange = ex.fetch_open_order_ids()
        recent_fills = ex.fetch_recent_fills_for_orders(set(order_by_oid.keys()))
        matches: dict[str, dict | None] = {}
        if hasattr(ex, "fetch_order_matched"):
            for order in tracked:
                oid = str(order.get("order_id") or "").strip().lower()
                if not oid:
                    continue
                if order["status"] != "open" and now - self._match_checked.get(oid, 0.0) < MATCH_RECHECK_SEC:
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
                known = float(
                    conn.execute(
                        "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
                        (oid,),
                    ).fetchone()[0]
                    or 0.0
                )
                book_sh = max(0.0, min(sh, cap - known)) if cap > 0 else 0.0
                stake = book_sh * px
                taker = bool(f.get("taker"))
                fee = calc_taker_fee(stake, px, FEE_RATE_WEATHER) if taker and book_sh > 0 else 0.0
                conn.execute(
                    "insert into clob_fills (fill_key, order_id, condition_id, token_id, shares, price, stake, fee, created_at) "
                    "values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        fk,
                        oid,
                        str(ord_row.get("condition_id") or ""),
                        str(f.get("token_id") or ord_row["token_id"]),
                        book_sh,
                        px,
                        stake,
                        fee,
                        _now_iso(),
                    ),
                )
                if book_sh <= 0.05:
                    continue
                ok = self._record_position_fill_conn(
                    conn, ord_row, price=px, shares=book_sh, stake=stake, fee=fee, order_id=oid
                )
                new_filled = min(cap, known + book_sh)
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
                        f"{ord_row['side']} {book_sh:.2f} @{px:.2f} ({stake:.2f}$) по ленте",
                        str(ord_row.get("condition_id") or ""),
                    )
                    notices.append(
                        f"[Реал погода] филл {ord_row['city']} · {ord_row['bucket_label']} "
                        f"{ord_row['side'].upper()} {book_sh:.2f} шар. @{px:.2f} ({stake:.2f} $)"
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

    def apply_snapshot_cycle(self, rows: list[dict], now: float) -> dict:
        """Переоценка, стопы, отмена ушедших лимиток и новые мейкер-входы по снимку."""
        now_iso = _now_iso()
        rows_by_cid = {str(r["condition_id"]): r for r in rows}
        self._latest_rows = rows_by_cid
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
                    continue
                side = str(pos["side"])
                p_now = float(row["p_ens_yes"]) if side == "Yes" else (1.0 - float(row["p_ens_yes"]))
                bid = row.get("yes_bid" if side == "Yes" else "no_bid")
                ask = row.get("yes_ask" if side == "Yes" else "no_ask")
                mk = (float(bid) + float(ask)) / 2.0 if bid is not None and ask is not None else (bid if bid is not None else ask)
                if mk is not None and 0 < float(mk) < 1:
                    conn.execute(
                        "update positions set mark = ?, p_ens_now = ? where token_id = ?",
                        (float(mk), round(p_now, 4), pos["token_id"]),
                    )
                    pos["mark"] = float(mk)
                if not enabled:
                    continue
                if (
                    bid is not None
                    and float(bid) >= 0.05
                    and (float(pos["p_ens_entry"]) - p_now) >= we.STOP_PROB_DROP
                    and p_now <= float(bid) - we.STOP_BID_MARGIN
                ):
                    plan_stops.append({**pos, "bid": float(bid), "p_now": round(p_now, 4)})

            # 2. Отмена лимиток, которые модель уже не поддерживает.
            for order in open_orders:
                cid = str(order["condition_id"])
                row = rows_by_cid.get(cid)
                reason = ""
                if not enabled:
                    reason = "пауза реальной торговли"
                elif row is None:
                    reason = "нет котировки в последнем снимке"
                elif row.get("outcome") in ("Yes", "No", "void"):
                    reason = "рынок решён"
                else:
                    try:
                        hl = _row_hours_left(row, now)
                    except Exception:
                        hl = 0.0
                    if hl < 3.0:
                        reason = "окно закрывается (<3 ч)"
                    else:
                        side = str(order["side"])
                        p_side = float(row["p_ens_yes"]) if side == "Yes" else (1.0 - float(row["p_ens_yes"]))
                        if p_side < float(order["limit_px"]) + we.MAKER_CANCEL_MARGIN - 1e-9:
                            reason = "ансамбль ушёл от лимитки"
                if reason:
                    plan_cancels.append((order, reason))

            # 3. Новые входы (только после успешного синка и при включённом рубильнике).
            if enabled and self.sync_healthy:
                existing_cids = {
                    str(r[0])
                    for r in conn.execute(
                        "select condition_id from positions union select condition_id from live_orders where status = 'open'"
                    )
                }
                active_event_cnt: dict[str, int] = {}
                active_day_stake: dict[str, float] = {}
                active_city_no_cnt: dict[str, int] = {}
                total_open_stake = 0.0
                for pos in open_positions:
                    ek = str(pos["event_key"])
                    active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
                    td = str(pos["target_date"])
                    active_day_stake[td] = active_day_stake.get(td, 0.0) + float(pos["stake"])
                    if str(pos["side"]) == "No":
                        ck = str(pos["city_key"])
                        active_city_no_cnt[ck] = active_city_no_cnt.get(ck, 0) + 1
                    total_open_stake += float(pos["stake"])
                for order in open_orders:
                    ek = str(order["event_key"])
                    active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
                    td = str(order["target_date"])
                    active_day_stake[td] = active_day_stake.get(td, 0.0) + float(order["stake"])
                    if str(order["side"]) == "No":
                        ck = str(order["city_key"])
                        active_city_no_cnt[ck] = active_city_no_cnt.get(ck, 0) + 1
                    total_open_stake += float(order["stake"])

                _cash, equity, _oc, _ov = self._account(conn)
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
                    if avail_left + 1e-9 < MIN_STAKE:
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
                        if side == "No" and active_city_no_cnt.get(ck_cur, 0) >= we.MAX_OPEN_NO_PER_CITY:
                            continue
                        if ask is None or bid is None:
                            continue
                        if not (we.PX_MIN <= float(ask) <= we.PX_MAX):
                            continue
                        ask_edge = p_side - float(ask)
                        if ask_edge > we.MAX_EDGE_SANITY:
                            continue
                        if we.ALLOW_TAKER and ask_edge >= we.TAKER_EDGE:
                            cand = (ask_edge, "taker", side, p_side, float(ask))
                            if best is None or cand[0] > best[0]:
                                best = cand
                        else:
                            lim = we._cents(min(float(bid), p_side - we.MAKER_MARGIN))
                            gap = p_side - lim
                            if (
                                we.PX_MIN <= lim <= we.PX_MAX
                                and gap >= we.MAKER_MARGIN - 1e-9
                                and gap <= we.MAKER_MAX_GAP + 1e-9
                                and 0.03 <= ask_edge <= we.MAX_EDGE_SANITY
                            ):
                                cand = (p_side - lim, "maker", side, p_side, lim)
                                if best is None or cand[0] > best[0]:
                                    best = cand
                    if best is None:
                        continue
                    _score, kind, side, p_side, px_val = best
                    if kind != "maker":
                        continue
                    stake = we._maker_stake(equity, avail_left, px_val)
                    if stake is None:
                        continue
                    shares = round(max(MIN_SHARES, stake / px_val), 2)
                    order_stake = round(shares * px_val, 2)
                    if order_stake + 1e-9 < MIN_STAKE or order_stake > avail_left + 1e-9:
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
            else:
                for oid in cancel_ids:
                    ex.cancel_order(oid)
                still_open = set()
            with self._lock, self._connect() as conn:
                for order, reason in plan_cancels:
                    oid = str(order.get("order_id") or "")
                    if oid and oid.lower() in still_open:
                        continue
                    conn.execute(
                        "update live_orders set status = 'cancelled', reason = ?, updated_at = ? where id = ? and status = 'open'",
                        (reason, now_iso, order["id"]),
                    )
                    self._log_event_conn(conn, "cancel", reason, str(order["condition_id"]))
                    cancelled += 1
                    events.append(f"cancel {order['side']} {order['bucket_label']} ({reason})")
            if cancel_ids:
                try:
                    self.sync_orders_and_fills()
                except Exception:
                    log.warning("weather_live: sync после отмены не удался", exc_info=True)

        # 2b. Стоп-продажа односторонней позиции (FAK SELL в свежий bid).
        if plan_stops:
            for pos in plan_stops:
                token = str(pos["token_id"])
                with self._lock, self._connect(readonly=True) as conn:
                    cur = conn.execute(
                        "select * from positions where token_id = ? and status = 'open'", (token,)
                    ).fetchone()
                if cur is None:
                    continue
                book_sh = float(cur["shares"])
                fresh_bid = None
                try:
                    from app.copytrade import fetch_clob_quotes
                    q = fetch_clob_quotes([token]).get(token) or {}
                    if q.get("bid") is not None and 0 < float(q["bid"]) < 1:
                        fresh_bid = float(q["bid"])
                except Exception:
                    fresh_bid = None
                min_px = fresh_bid if fresh_bid is not None else float(pos["bid"])
                if min_px < 0.01:
                    continue
                res_s = ex.market_sell_fak(token, book_sh, min_px)
                with self._lock, self._connect() as conn:
                    if res_s.get("ok"):
                        proceeds = float(res_s["proceeds_usd"])
                        cpx = float(res_s["fill_price"] or min_px)
                        sold = min(book_sh, float(res_s.get("shares") or book_sh))
                        stake0 = float(cur["stake"])
                        fee0 = float(cur["fee"] or 0.0)
                        part = (sold / book_sh) if book_sh > 1e-9 else 1.0
                        cost = stake0 * part
                        fee_part = fee0 * part
                        pnl = proceeds - cost - fee_part
                        partial = sold + 0.05 < book_sh
                        if partial:
                            remain_sh = book_sh - sold
                            remain_px = (stake0 - cost) / remain_sh if remain_sh > 1e-9 else cpx
                            slice_id = f"{token}:stop:{res_s.get('order_id') or int(now * 1000)}"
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
                                    cpx,
                                    sold,
                                    cost,
                                    fee_part,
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
                            conn.execute(
                                """update positions
                                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                                   where token_id = ? and status = 'open'""",
                                (_now_iso(), cpx, pnl, "model_stop", cpx, token),
                            )
                        self._log_event_conn(
                            conn,
                            "stop_sell",
                            f"{cur['side']} {cur['bucket_label']} @{cpx:.2f} ({pnl:+.2f}$)" + (" частично" if partial else ""),
                            str(cur["condition_id"]),
                        )
                        self._snapshot_equity_conn(conn)
                        stops += 1
                        events.append(f"stop-sell {cur['side']} @{cpx:.2f} ({pnl:+.2f}$)")
                        _ping(
                            f"[Реал погода] {cur['city']} · {cur['bucket_label']}: СТОП-продажа "
                            f"{str(cur['side']).upper()} @{cpx:.2f} ({pnl:+.2f} $)"
                        )
                    else:
                        err = _safe_text(res_s.get("reason") or "stop sell failed")
                        conn.execute("update config set last_error = ? where id = 1", (err,))
                        self._log_event_conn(conn, "stop_err", err, str(cur["condition_id"]))
                        events.append(f"stop-sell err: {err}")

        # 2c. Новые GTC post_only BUY лимитки. Перед каждой — повторная проверка книги.
        if plan_places:
            for p in plan_places:
                with self._lock, self._connect() as conn:
                    if not bool(int(self._cfg(conn)["enabled"])):
                        events.append(f"place-skip {p['side']}: пауза")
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
                    avail = self._available_cash_conn(conn)
                    if avail + 1e-9 < float(p["stake"]):
                        events.append(f"place-skip {p['side']}: свободно {avail:.2f} $ < {float(p['stake']):.2f} $")
                        continue
                res_p = ex.place_limit_buy(p["token_id"], float(p["limit_px"]), float(p["shares"]))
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
                                float(p["limit_px"]),
                                float(p["p_ens_placed"]),
                                float(p["stake"]),
                                float(p["shares"]),
                                now,
                                now_iso,
                            ),
                        )
                        conn.execute("update config set last_error = '' where id = 1")
                        self._log_event_conn(
                            conn,
                            "place_entry",
                            f"{p['side']} {p['city']} {p['bucket_label']} @{float(p['limit_px']):.2f} "
                            f"({float(p['shares']):.2f} шар., {float(p['stake']):.2f} $, P={float(p['p_ens_placed']):.3f})",
                            str(p["condition_id"]),
                        )
                        placed += 1
                        events.append(
                            f"place {p['side']} {p['city']} {p['bucket_label']} @{float(p['limit_px']):.2f} "
                            f"({float(p['shares']):.2f}sh)"
                        )
                    else:
                        st = str(res_p.get("status") or "error")
                        why = _safe_text(res_p.get("reason") or st)
                        if st != "post_only_rejected":
                            conn.execute("update config set last_error = ? where id = 1", (why,))
                            self._log_event_conn(conn, "order_err", f"{p['side']} @{float(p['limit_px']):.2f}: {why}", str(p["condition_id"]))
                        events.append(f"place-skip {p['side']}: {why}")

        return {"events": events, "cancelled": cancelled, "stops": stops, "placed": placed}

    # ---------- Резолв и сводка ----------

    def settle_open_positions(self, now: float | None = None) -> int:
        """Закрывает позиции по исходу рынка из weather.sqlite (с резервом CLOB)."""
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
                settled.append((pos, "Yes" if float(res[pos["token_id"]]) >= 0.5 else "No"))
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

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            enabled = bool(int(cfg["enabled"]))
            cash, equity, open_cost, _open_val = self._account(conn)
            avail_cash = self._available_cash_conn(conn)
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
            recent_events = [
                dict(r) for r in conn.execute("select * from events_log order by id desc limit 50").fetchall()
            ]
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

        source_age = None
        if self._latest_snapshot_ts is not None:
            source_age = round(max(0.0, time.time() - self._latest_snapshot_ts), 1)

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
            "feesPaid": round(fees_paid, 4),
            "closedCount": closed_count,
            "wins": wins,
            "losses": max(0, closed_count - wins),
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "startedAt": started,
            "sourceTs": self._latest_snapshot_ts,
            "sourceAgeSec": source_age,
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
            },
        }


async def run_loop(resolve) -> None:
    """Фоновый цикл реального погодного ансамбля на кошельке Счёта 3 (_3)."""
    del resolve
    book = WeatherLiveBook()
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "weather_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, база %s, источник %s)",
            book.is_enabled(), configured_budget(), info.get("balance"), book.path, book.source_path,
        )
    except Exception:
        log.warning("weather_live: не удалось прочитать баланс на старте", exc_info=True)

    book.sync_healthy = False
    try:
        await asyncio.to_thread(book.sync_orders_and_fills)
        book.sync_healthy = True
    except Exception:
        log.warning("weather_live: стартовый sync не удался, новые заявки не ставятся", exc_info=True)
        book.sync_healthy = False

    sync_at = time.time()
    wallet_at = time.time()
    settle_at = 0.0
    equity_at = 0.0
    snap_at = 0.0
    last_snap_ts: float | None = None
    last_applied_enabled = False
    last_stale_log = 0.0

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

        if now - settle_at >= SETTLE_INTERVAL_SEC:
            settle_at = now
            try:
                settled = await asyncio.to_thread(book.settle_open_positions, now)
                if settled:
                    log.info("weather_live: закрыто по резолву позиций: %d", settled)
                    await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.warning("weather_live: ошибка settle", exc_info=True)

        if now - equity_at >= EQUITY_INTERVAL_SEC:
            equity_at = now
            try:
                await asyncio.to_thread(book.record_equity)
            except Exception:
                log.info("weather_live: запись equity не удалась")

        if now - snap_at >= SNAPSHOT_POLL_SEC:
            snap_at = now
            try:
                ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
                book.note_snapshot(ts)
                enabled_now = await asyncio.to_thread(book.is_enabled)
                due = ts is not None and (
                    ts != last_snap_ts or (enabled_now and not last_applied_enabled)
                )
                if due:
                    last_snap_ts = ts
                    last_applied_enabled = enabled_now
                    age = max(0.0, now - ts)
                    if age > SNAPSHOT_STALE_SEC:
                        if now - last_stale_log >= 300.0:
                            last_stale_log = now
                            log.warning("weather_live: снимок weather.sqlite устарел на %.0f с, торговые шаги пропущены", age)
                    else:
                        res = await asyncio.to_thread(book.apply_snapshot_cycle, rows, now)
                        if res.get("events"):
                            log.info(
                                "weather_live: шаг снимка ts=%.0f placed=%d cancelled=%d stops=%d: %s",
                                ts, res.get("placed", 0), res.get("cancelled", 0), res.get("stops", 0),
                                "; ".join(res["events"]),
                            )
            except Exception:
                log.warning("weather_live: ошибка шага по снимку", exc_info=True)
