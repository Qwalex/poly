"""Реальная (живая) торговля стратегией p_fair+ на Polymarket CLOB V2 (кошелёк Счёта 2, env_suffix='_2').

Полностью изолирована от бумажных баз (собственная БД data/pfair_live.sqlite) и от live_copy_2.sqlite.
Использует ту же математику и сигналы, что и app/pfair_v2.py:
- 4 рынка 1h: BTC / ETH / SOL / XRP (TRADE_FRAMES)
- Student-t (df=5, T+30с), каузальный CausalIVTrackerV2, только официальный Gamma price_to_beat
- Кросс-импульс BTC -> альты (ToxicFlowGuard)
- Анти-корреляция <= 2 одновременных нехеджированных окон + резерв кэша под хедж
- Реальные GTC post_only BUY лимитки в стакане CLOB, реальный FAK BUY для тейкер-хеджа и снайпа,
  реальный FAK SELL для стоп-продажи односторонней ноги (подтверждение 30 с)
- Без on-chain MERGE (виртуальная фиксация замка: ордера снимаются, слот освобождается,
  средства возвращаются в кошелёк на резолве в конце часа)
- Жёсткий потолок бюджета (по умолчанию 35 $, макс. 50 $), рубильник ВКЛ/ПАУЗА,
  аварийная отмена всех ордеров при постановке на паузу.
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

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app import pfair_v2 as pv2
from app.live_clob import (
    CLOBLiveExecutor,
    LIVE_ORDER_STATUSES,
    MIN_SHARES,
    MIN_STAKE,
    ORDER_SLIPPAGE,
    _normalize_tick,
    _safe_text,
    keep_open_despite_missing,
    maker_size,
)
from app.perf_metrics import compute_perf
from app.poly_fees import calc_taker_fee, fee_rate_for_frame

log = logging.getLogger("app.pfair_live")

ENV_SUFFIX = "_2"
WALLET_SUFFIX = "_2"
DEFAULT_BUDGET = 35.0
BUDGET_CAP = 50.0
MAX_UNHEDGED_WINDOWS = pv2.MAX_UNHEDGED_WINDOWS
STOP_CONFIRM_SEC = pv2.STOP_CONFIRM_SEC
REQUOTE_COOLDOWN_SEC = 3.0  # анти-спам для неэкстренной перестановки лимитки
SYNC_INTERVAL_SEC = 0.5     # частота сверки открытых ордеров и трейдов на бирже
LIVE_FAIR_MARGIN = 0.04     # запас под p_fair на adverse selection реального CLOB (бумага 0.03)
LIVE_CANCEL_PAD = 0.02      # порог досрочного снятия лимитки при просадке p_fair (бумага 0.01)
LIVE_FOK_EDGE = 0.05        # минимальный край для FOK-снайпа в реале (бумага 0.03)
ORDER_MATCH_AFTER_END_SEC = 300.0  # сверять снятую лимитку до конца окна и ещё 5 минут
MATCH_RECHECK_SEC = 20.0    # как часто перечитывать size_matched у уже снятых заявок
WALLET_SYNC_SEC = 60.0      # частота обновления баланса USDC кошелька
EQUITY_INTERVAL_SEC = 30.0
REST_FALLBACK_INTERVAL = 4.0

TRADE_FRAMES = pv2.TRADE_FRAMES
MARKETS = pv2.MARKETS

_URGENT_CANCEL_WORDS = (
    "токсич",
    "импульс",
    "adverse",
    "просела",
    "высокий пинг",
    "первая нога уже",
    "стоп-продажа",
    "замок",
    "немедленный хедж",
    "окно завершено",
    "окно закрылось",
    "окно сменилось",
    "вышло время",
    "анти-корреляция",
    "нехеджируем",
    "резерв кэша",
    "перекос сменил",
    "выше порога пары",
    "пауза",
    "пропуск часа",
)

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_EXECUTION_LOCKS: dict[str, threading.RLock] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: "CLOBLiveExecutor | None" = None

_LIVE_FAIR: dict[str, dict] = {}
_LIVE_META: dict[str, object] = {
    "btcToxic": None,
    "unhedgedCount": 0,
    "maxUnhedged": MAX_UNHEDGED_WINDOWS,
    "loopAlive": False,
    "lastTickAt": None,
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _data_dir() -> Path:
    raw = os.getenv("POLY_DATA_DIR") or os.getenv("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    raw = (os.environ.get("PFAIR_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "pfair_live.sqlite"


def configured_budget() -> float:
    raw = (os.environ.get("LIVE_PFAIR_BUDGET") or "").strip()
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


def _is_urgent_cancel(reason: str) -> bool:
    low = (reason or "").lower()
    return any(w in low for w in _URGENT_CANCEL_WORDS)



def _deliver_tg(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("pfair_live: телеграм не отправлен")


def _ping(text: str) -> None:
    threading.Thread(target=_deliver_tg, args=(text,), daemon=True, name="pfair-live-tg").start()



def get_executor() -> CLOBLiveExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = CLOBLiveExecutor(env_suffix=ENV_SUFFIX)
        return _EXECUTOR


# ---------- Изолированная книга реальной торговли PFairLiveBook ----------

class PFairLiveBook:
    """Книга реальной торговли p_fair+ (отдельная БД data/pfair_live.sqlite)."""

    enabled_default = 0
    wallet_suffix = WALLET_SUFFIX
    notice_prefix = "[Реал p_fair+]"
    strategy_key = "pfair_live"
    strategy_label = "Реальный счёт 2 · p_fair+ (4×1h)"
    fair_margin = LIVE_FAIR_MARGIN
    fair_cancel_pad = LIVE_CANCEL_PAD
    fok_edge = LIVE_FOK_EDGE

    def __init__(self, path: Path | None = None, executor: Any | None = None, *, archive: bool = False) -> None:
        self.path = Path(path) if path is not None else db_path()
        self.archive = archive
        self._lock = _lock_for(self.path)
        self._executor = executor
        self.sync_healthy = executor is not None and not archive
        if not hasattr(self, "fair_state"):
            self.fair_state = _LIVE_FAIR
        if not hasattr(self, "live_meta"):
            self.live_meta = _LIVE_META
        if not hasattr(self, "markets"):
            self.markets = MARKETS
        self._pending_fok: dict[tuple[str, int], dict] = {}
        self._stop_since: dict[tuple[str, int], float] = {}
        self._match_checked: dict[str, float] = {}
        key = str(self.path.resolve())
        with _INIT_LOCK:
            self._execution_lock = _EXECUTION_LOCKS.setdefault(key, threading.RLock())
            need_init = key not in _INITIALIZED
        if archive:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)

    def _exec(self):
        if self.archive:
            raise RuntimeError("Архив мейкера доступен только для чтения")
        return self._executor if self._executor is not None else self.fallback_executor()

    def fallback_executor(self):
        return get_executor()

    def notify(self, text: str) -> None:
        _ping(text)

    def starting_budget(self) -> float:
        return configured_budget()

    def entry_is_hedgeable(self, stake: float, shares: float, price: float) -> bool:
        return pv2.is_entry_hedgeable(stake, shares, price)

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if self.archive and not readonly:
            raise RuntimeError("Архив мейкера доступен только для чтения")
        if readonly:
            conn = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=15)
        else:
            conn = sqlite3.connect(str(self.path), timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout = 30000")
        if not readonly:
            conn.execute("pragma journal_mode = wal")
            conn.execute("pragma synchronous = normal")
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                create table if not exists config (
                  id integer primary key check (id = 1),
                  enabled integer not null default 0,
                  budget real not null default 35.0,
                  started_at text not null,
                  wallet_balance real,
                  wallet_allowance real,
                  wallet_checked_at text,
                  last_error text not null default ''
                );
                create table if not exists positions (
                  token_id text primary key,
                  start_ts integer not null,
                  frame text not null,
                  condition_id text not null,
                  slug text not null,
                  side text not null,
                  role text not null,
                  price real not null,
                  shares real not null,
                  stake real not null,
                  fee real not null default 0,
                  mark real,
                  opened_at text not null,
                  status text not null,
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text,
                  order_id text not null default ''
                );
                create table if not exists entries (
                  start_ts integer not null,
                  frame text not null,
                  kind text not null,
                  reason text not null,
                  created_at text not null,
                  primary key (start_ts, frame)
                );
                create table if not exists live_orders (
                  id integer primary key autoincrement,
                  order_id text not null default '',
                  start_ts integer not null,
                  frame text not null,
                  condition_id text not null default '',
                  slug text not null default '',
                  token_id text not null default '',
                  side text not null,
                  limit_px real not null,
                  shares real not null,
                  filled_shares real not null default 0,
                  role text not null,
                  placed_at real not null,
                  status text not null,
                  filled_at real,
                  fill_px real,
                  reason text not null default ''
                );
                create index if not exists idx_pfl_orders_open on live_orders (status, frame, start_ts);
                create index if not exists idx_pfl_orders_oid on live_orders (order_id);
                create table if not exists clob_fills (
                  fill_key text primary key,
                  order_id text not null,
                  token_id text not null,
                  shares real not null,
                  price real not null,
                  stake real not null,
                  fee real not null default 0,
                  created_at text not null
                );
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
                  frame text not null,
                  start_ts integer not null,
                  kind text not null,
                  detail text not null default ''
                );
                create index if not exists idx_pfl_events on events_log (id desc);
                """
            )
            for table, column, spec in (
                ("config", "risk_only", "integer not null default 0"),
                ("live_orders", "cancel_pending", "integer not null default 0"),
                ("clob_fills", "trade_shares", "real"),
            ):
                if column not in {r[1] for r in conn.execute(f"pragma table_info({table})")}:
                    conn.execute(f"alter table {table} add column {column} {spec}")
            now = _now()
            b = self.starting_budget()
            conn.execute(
                """insert or ignore into config (id, enabled, budget, started_at)
                   values (1, ?, ?, ?)""",
                (int(type(self).enabled_default), b, now),
            )
            if not conn.execute("select 1 from equity limit 1").fetchone():
                cfg = conn.execute("select budget, started_at from config where id = 1").fetchone()
                cb = float(cfg["budget"])
                conn.execute(
                    "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, null)",
                    (cfg["started_at"], cb, cb),
                )
            self._repair_double_booked_conn(conn)
            for row in conn.execute("select distinct start_ts, frame from positions where status='open'").fetchall():
                self._check_and_mark_lock_conn(conn, int(row["start_ts"]), row["frame"])

    def _cfg(self, conn: sqlite3.Connection) -> dict:
        return dict(conn.execute("select * from config where id = 1").fetchone())

    def _log_event_conn(self, conn: sqlite3.Connection, frame: str, start_ts: int, kind: str, detail: str) -> None:
        conn.execute(
            "insert into events_log (created_at, frame, start_ts, kind, detail) values (?, ?, ?, ?, ?)",
            (_now(), frame, int(start_ts), kind, _safe_text(detail)),
        )
        conn.execute("delete from events_log where id < (select coalesce(max(id), 0) - 2000 from events_log)")

    def _balances_conn(self, conn: sqlite3.Connection) -> tuple[float, float, float, float]:
        """Возвращает (cash, equity, open_cost, open_val) внутри выделенного бюджета и реального кошелька."""
        cfg = self._cfg(conn)
        budget = float(cfg["budget"])
        cl = conn.execute(
            "select coalesce(sum(pnl), 0) as p from positions where status = 'closed'"
        ).fetchone()
        closed_pnl = float(cl["p"] or 0.0)
        open_cost = 0.0
        open_val = 0.0
        for row in conn.execute("select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"):
            open_cost += float(row["stake"]) + float(row["fee"])
            mk = float(row["mark"]) if row["mark"] is not None else float(row["price"])
            open_val += float(row["shares"]) * mk
        # Деньги в открытых лимитных ордерах тоже резервируются биржей из wallet_balance,
        # но в виртуальном cash стратегии учитываем бюджет - open_cost (плюс отдельно ограничиваем по wallet_balance).
        budget_cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, budget_cash + open_val)
        return budget_cash, equity, open_cost, open_val

    def _available_cash_conn(self, conn: sqlite3.Connection) -> float:
        """Свободный кэш для новых ордеров: минимум из лимита бюджета и реального баланса кошелька."""
        budget_cash, _eq, _oc, _ov = self._balances_conn(conn)
        cfg = self._cfg(conn)
        # Учитываем открытые лимитки, уже выставленные этой стратегией
        ord_locked = float(
            conn.execute(
                "select coalesce(sum(max(0.0, shares - filled_shares) * limit_px), 0) from live_orders where status = 'open'"
            ).fetchone()[0]
            or 0.0
        )
        eff_budget_cash = max(0.0, budget_cash - ord_locked)
        wb = cfg.get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            # wallet_balance от Polymarket уже без открытых позиций, но включает средства под ордера
            return max(0.0, min(eff_budget_cash, max(0.0, float(wb) - ord_locked)))
        return eff_budget_cash

    def _unhedged_windows_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> list[dict]:
        out: list[dict] = []
        for row in conn.execute("select distinct frame, start_ts from positions where status='open'"):
            fr = row["frame"] or "1h"
            st_ts = int(row["start_ts"] or 0)
            if exclude_frame is not None and fr == exclude_frame and st_ts == int(exclude_start_ts or 0):
                continue
            state = self._window_state_conn(conn, st_ts, fr)
            heavy, _, diff = base_mm._imbalance(state)
            if not heavy or base_mm.window_lock(state) > 1e-9:
                continue
            avg_h = state["stake_by_side"][heavy] / base_mm._shares(state, heavy)
            out.append({
                "frame": fr,
                "start_ts": st_ts,
                "heavy": heavy,
                "need": diff,
                "reserve": base_mm.own_hedge_need(diff, avg_h),
            })
        return out

    def _window_state_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> dict:
        state = base_mm._empty_state()
        entry = conn.execute(
            "select kind from entries where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchone()
        if entry is not None:
            if entry["kind"] == "skip":
                state["skipped"] = True
            elif entry["kind"] == "merged":
                state["merged"] = True
            elif entry["kind"] == "stopped":
                state["stopped"] = True
        rows = conn.execute(
            "select side, role, price, shares, stake, fee, opened_at from positions where start_ts = ? and frame = ? and status = 'open'",
            (int(start_ts), frame),
        ).fetchall()
        if rows:
            # При частичном стопе будущая пара должна окупить и уже реализованную потерю.
            state["window_stake"] -= conn.execute(
                """select coalesce(sum(pnl),0) from positions where start_ts=? and frame=?
                   and role='stop' and status='closed'""", (int(start_ts), frame),
            ).fetchone()[0]
        for row in rows:
            side = row["side"]
            st_val = float(row["stake"] or 0)
            sh_val = float(row["shares"] or 0)
            px_val = float(row["price"] or 0)
            # Лимит цены задаётся по средней покупке, гарантия — по полной себестоимости.
            state["window_stake"] += st_val + float(row["fee"] or 0)
            state["stake_by_side"][side] = state["stake_by_side"].get(side, 0.0) + st_val
            state["shares_by_side"][side] = state["shares_by_side"].get(side, 0.0) + sh_val
            state["last_by_side"][side] = px_val
            if row["role"] == "main":
                state["main_stake"] += st_val
                state["main_side"] = state["main_side"] or side
            elif row["role"] == "hedge":
                state["hedge"] = True
            try:
                ot = datetime.fromisoformat(row["opened_at"]).timestamp()
                if state["first_add_ts"] is None or ot < state["first_add_ts"]:
                    state["first_add_ts"] = ot
            except Exception:
                pass
        return state

    def _open_orders_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> list[dict]:
        rows = conn.execute(
            "select * from live_orders where status = 'open' and start_ts = ? and frame = ? order by id",
            (int(start_ts), frame),
        ).fetchall()
        return [dict(r) for r in rows]

    def _record_position_fill_conn(
        self,
        conn: sqlite3.Connection,
        *,
        start_ts: int,
        frame: str,
        condition_id: str,
        slug: str,
        token_id: str,
        side: str,
        price: float,
        shares: float,
        stake: float,
        role: str,
        taker: bool,
        order_id: str,
    ) -> None:
        fee = calc_taker_fee(stake, price, fee_rate_for_frame(frame)) if taker else 0.0
        held = conn.execute(
            "select status from positions where token_id = ?", (token_id,)
        ).fetchone()
        if held is not None and str(held["status"]) != "open":
            self._log_event_conn(
                conn, frame, int(start_ts), "late_fill",
                f"{side} {shares:.2f} @{price:.2f} не добавлен: позиция уже закрыта",
            )
            return
        existing = conn.execute(
            "select * from positions where token_id = ? and status = 'open'", (token_id,)
        ).fetchone()
        if existing is not None:
            new_stake = float(existing["stake"]) + stake
            new_shares = float(existing["shares"]) + shares
            new_fee = float(existing["fee"] or 0.0) + fee
            new_price = new_stake / max(new_shares, 1e-9)
            conn.execute(
                "update positions set price = ?, shares = ?, stake = ?, fee = ?, mark = ?, order_id = ? where token_id = ?",
                (new_price, new_shares, new_stake, new_fee, price, order_id or existing["order_id"], token_id),
            )
        else:
            conn.execute(
                """insert or replace into positions (
                     token_id, start_ts, frame, condition_id, slug, side, role,
                     price, shares, stake, fee, mark, opened_at, status,
                     closed_at, close_price, pnl, close_reason, order_id
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, null, ?)""",
                (
                    token_id, int(start_ts), frame, condition_id, slug, side, role,
                    price, shares, stake, fee, price, _now(), order_id,
                ),
            )
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'add', ?, ?)
               on conflict(start_ts, frame) do update set reason = excluded.reason""",
            (int(start_ts), frame, f"{role} {side} @{price:.2f} ({stake:.2f}$)", _now()),
        )

    def _check_and_mark_lock_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> float | None:
        """Если собран положительный замок Up+Down, фиксирует виртуальный MERGE (ордера снимаются снаружи)."""
        state = self._window_state_conn(conn, start_ts, frame)
        lock = base_mm.window_lock(state)
        if state.get("merged") and lock <= 1e-9 and base_mm._invested(state) > 0:
            conn.execute(
                "update entries set kind='add', reason=? where start_ts=? and frame=?",
                ("замок потерян после сверки", start_ts, frame),
            )
            self._log_event_conn(conn, frame, start_ts, "lock_lost", f"остаток {lock:+.4f} $")
            return None
        if lock <= 1e-9 or state.get("merged"):
            return None
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'merged', ?, ?)
               on conflict(start_ts, frame) do update set kind = 'merged', reason = excluded.reason""",
            (int(start_ts), frame, f"реальный замок (+{lock:.2f}$, ждёт резолва)", _now()),
        )
        self._log_event_conn(conn, frame, start_ts, "lock", f"замок собран +{lock:.2f}$ (ждёт резолва)")
        return lock

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        cfg = self._cfg(conn)
        cash, equity, _oc, _ov = self._balances_conn(conn)
        conn.execute(
            "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, ?)",
            (_now(), round(cash, 4), round(equity, 4), cfg.get("wallet_balance")),
        )
        conn.execute(
            """delete from equity
               where id != (select min(id) from equity)
                 and id not in (select id from (select id from equity order by id desc limit 50000))"""
        )

    # ---------- Управление рубильником, балансом и синхронизацией ----------

    def is_enabled(self) -> bool:
        if self.archive:
            return False
        with self._lock, self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn)["enabled"]))

    def set_enabled(self, enabled: bool) -> dict:
        """Совместимость: выключение — жёсткая остановка, без продажи позиций."""
        return self.set_mode("running" if enabled else "stopped")

    def set_mode(self, mode: str) -> dict:
        with self._execution_lock:
            return self._set_mode(mode)

    def _set_mode(self, mode: str) -> dict:
        if mode not in ("running", "risk_only", "stopped"):
            raise ValueError(mode)
        enabled = mode != "stopped"
        risk_only = mode == "risk_only"
        if risk_only and not self.is_enabled():
            raise ValueError("Сопровождение доступно только из работающего режима")
        if enabled:
            guard = self._other_book_guard_reason()
            if guard:
                with self._lock, self._connect() as conn:
                    conn.execute("update config set last_error = ? where id = 1", (guard,))
                _ping(f"{self.notice_prefix} не включена: {guard}")
                return self.summary()
        with self._lock, self._connect() as conn:
            conn.execute("update config set enabled = ?, risk_only = ? where id = 1", (int(enabled), int(risk_only)))
            if enabled:
                conn.execute("update config set last_error = '' where id = 1")
            self._log_event_conn(conn, "sys", 0, "toggle", mode)
            self._pending_fok.clear()
            if not enabled:
                self._stop_since.clear()
        if mode != "running":
            self.cancel_all_open_orders("запрет входов" if risk_only else "остановка", entries_only=risk_only)
        summary = self.summary()
        self.notify(f"{self.notice_prefix} {mode}: открытый риск {summary['unhedgedCount']}, "
                    f"неподтверждённых отмен {summary['cancelPending']}")
        return summary

    def _wallet_env_suffix(self) -> str:
        return str(getattr(self, "wallet_suffix", "") or getattr(self, "env_suffix", "") or "")

    def _other_book_guard_reason(self) -> str:
        """Guard общего кошелька: другие живые книги на том же env-суффиксе."""
        suffix = self._wallet_env_suffix()
        if not suffix:
            return ""
        import os
        raw_dir = os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR")
        folder = Path(raw_dir) if raw_dir else self.path.parent
        own = self.path.resolve()
        active: list[str] = []
        for name in ("weather_live", "momoney_live", "live_copy", "live_copy_2", "live_copy_3", "pfair_live", "barrier_live"):
            path = folder / f"{name}.sqlite"
            if not path.exists():
                continue
            try:
                if path.resolve() == own:
                    continue
                conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=3)
                try:
                    cols = {str(r[1]) for r in conn.execute("pragma table_info(config)")}
                    if "enabled" not in cols:
                        continue
                    row = conn.execute("select enabled from config where id = 1").fetchone()
                    if row is None or int(row[0] or 0) != 1:
                        continue
                finally:
                    conn.close()
            except Exception:
                continue
            active.append(name)
        active = [n for n in active if self._book_uses_wallet(n, suffix)]
        if active:
            return f"на кошельке {suffix} активна другая книга: " + ", ".join(active)
        return ""

    @staticmethod
    def _book_uses_wallet(name: str, suffix: str) -> bool:
        """Какой env-суффикс у книги по умолчанию."""
        defaults = {
            "weather_live": "_3",
            "momoney_live": "_3",
            "live_copy": "_1",
            "live_copy_2": "_3",
            "live_copy_3": "_2",
            "pfair_live": "_2",
            "barrier_live": "_2",
        }
        return defaults.get(name) == suffix

    def refresh_wallet(self) -> dict:
        info = self._exec().balance_now()
        now = _now()
        with self._lock, self._connect() as conn:
            if info.get("ok"):
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ?, last_error = '' where id = 1",
                    (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                )
            else:
                conn.execute(
                    "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                    (now, _safe_text(info.get("message") or "wallet check failed")),
                )
        return info

    def _request_cancels(self, ids: list[int], reason: str) -> set[str]:
        """Только локальные строки книги. Окончательный статус выставляет синк."""
        if not ids:
            return set()
        with self._lock, self._connect() as conn:
            selected = set(ids)
            rows = [r for r in conn.execute("select id, order_id from live_orders where status='open'")
                    if r["id"] in selected]
            conn.executemany("update live_orders set cancel_pending=1, reason=? where id=?",
                             [(reason, r["id"]) for r in rows])
        oids = [r["order_id"] for r in rows if r["order_id"]]
        return self._exec().confirm_cancelled(oids) if oids else set()

    def cancel_all_open_orders(self, reason: str = "отмена всех ордеров", *, entries_only: bool = False) -> int:
        with self._execution_lock:
            with self._connect(readonly=True) as conn:
                ids = [r[0] for r in conn.execute(
                    "select id from live_orders where status='open' and (?=0 or role='entry')",
                    (int(entries_only),))]
            if not ids:
                return 0
            try:
                self._request_cancels(ids, reason)
                self.sync_orders_and_fills()
            except Exception as exc:
                self.sync_healthy = False
                with self._lock, self._connect() as conn:
                    conn.execute("update config set last_error=? where id=1", (_safe_text(exc),))
            with self._lock, self._connect() as conn:
                cancelled = sum(conn.execute("select status from live_orders where id=?", (i,)).fetchone()[0]
                                == "cancelled" for i in ids)
                self._log_event_conn(conn, "sys", 0, "cancel_all", f"{reason} (снято {cancelled})")
            return cancelled

    def _repair_double_booked_conn(self, conn: sqlite3.Connection) -> int:
        """Убирает шары, которые один и тот же филл записал и из size_matched, и из ленты трейдов.

        Повторный запуск ничего не меняет: лишние строки журнала обнуляются в том же проходе.
        """
        orders = conn.execute("select * from live_orders where order_id <> ''").fetchall()
        fixed = 0
        windows: set[tuple[int, str]] = set()
        for order in orders:
            oid = str(order["order_id"] or "").strip().lower()
            if not oid:
                continue
            fills = list(conn.execute(
                "select fill_key, shares, stake, trade_shares from clob_fills where lower(order_id) = ? order by created_at",
                (oid,),
            ))
            # Новые сделки уже записаны дельтами двух накопительных источников.
            if not fills or any(f["trade_shares"] is not None for f in fills):
                continue
            synthetic: list[sqlite3.Row] = []
            trades: list[sqlite3.Row] = []
            synthetic_sh = 0.0
            trade_sh = 0.0
            for fill in fills:
                sh = float(fill["shares"] or 0.0)
                if str(fill["fill_key"] or "").startswith("order-matched:"):
                    synthetic.append(fill)
                    synthetic_sh += sh
                else:
                    trades.append(fill)
                    trade_sh += sh
            cap = float(order["shares"] or 0.0)
            if cap <= 0:
                continue
            true = min(cap, max(synthetic_sh, trade_sh))
            extra = synthetic_sh + trade_sh - true
            if extra <= 0.05:
                if float(order["filled_shares"] or 0.0) > true + 0.05:
                    conn.execute(
                        "update live_orders set filled_shares = ? where id = ?",
                        (true, order["id"]),
                    )
                continue
            remaining = extra
            stake_cut = 0.0
            share_cut = 0.0
            for fill in list(reversed(trades)) + list(reversed(synthetic)):
                if remaining <= 0.05:
                    break
                sh = float(fill["shares"] or 0.0)
                if sh <= 1e-9:
                    continue
                cut = min(sh, remaining)
                st = float(fill["stake"] or 0.0)
                st_cut = st * (cut / sh)
                conn.execute(
                    "update clob_fills set shares = ?, stake = ? where fill_key = ?",
                    (sh - cut, max(0.0, st - st_cut), fill["fill_key"]),
                )
                remaining -= cut
                stake_cut += st_cut
                share_cut += cut
            if share_cut <= 0.05:
                continue
            true_now = min(cap, synthetic_sh + trade_sh - share_cut)
            conn.execute(
                "update live_orders set filled_shares = ? where id = ? and filled_shares > ?",
                (true_now, order["id"], true_now),
            )
            pos = conn.execute(
                "select * from positions where token_id = ?",
                (order["token_id"],),
            ).fetchone()
            # Закрытый результат не переписываем. Открытую ногу уменьшаем, иначе
            # хедж и стоп уходят на шары, которых на кошельке нет.
            if pos is not None and str(pos["status"]) == "open":
                new_sh = max(0.0, float(pos["shares"]) - share_cut)
                new_st = max(0.0, float(pos["stake"]) - stake_cut)
                new_px = (new_st / new_sh) if new_sh > 1e-9 else float(pos["price"])
                conn.execute(
                    """update positions
                       set shares = ?, stake = ?, price = ?, mark = ?
                       where token_id = ?""",
                    (new_sh, new_st, new_px, new_px, order["token_id"]),
                )
            windows.add((int(order["start_ts"]), str(order["frame"])))
            fixed += 1
            self._log_event_conn(
                conn, str(order["frame"]), int(order["start_ts"]), "repair",
                f"снят двойной филл {order['side']} {share_cut:.2f} шар.",
            )
        for st_ts, fr in windows:
            entry = conn.execute(
                "select kind from entries where start_ts = ? and frame = ?",
                (st_ts, fr),
            ).fetchone()
            if entry is None or entry["kind"] != "merged":
                continue
            state = self._window_state_conn(conn, st_ts, fr)
            if base_mm._invested(state) > 1e-9 and base_mm.window_lock(state) <= 1e-9:
                conn.execute(
                    "update entries set kind = 'add', reason = ? where start_ts = ? and frame = ?",
                    ("замок снят: лишние шары были двойной записью филла", st_ts, fr),
                )
        if fixed:
            log.info("pfair_live: снят двойной учёт филлов, ордеров %d", fixed)
        return fixed

    def _book_order_match_conn(self, conn: sqlite3.Connection, order: dict, snap: dict) -> bool:
        """Дописывает шары, которые биржа уже набрала по лимитке, но журнал ещё не видел.

        Закрытую позицию не переписывает: поздний филл только отмечается в clob_fills.
        """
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
        if matched <= 1e-9:
            return False
        known = float(conn.execute(
            "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
            (oid,),
        ).fetchone()[0] or 0.0)
        delta = matched - known
        conn.execute(
            "update live_orders set filled_shares = ? where id = ? and filled_shares < ?",
            (matched, order["id"], matched),
        )
        if delta <= 1e-9:
            return False
        try:
            px = float(snap.get("price") or 0.0)
        except (TypeError, ValueError):
            px = 0.0
        if not (0.0 < px < 1.0):
            px = float(order["limit_px"])
        stake = delta * px
        fill_key = f"order-matched:{oid}:{matched:.8f}"
        if conn.execute("select 1 from clob_fills where fill_key = ?", (fill_key,)).fetchone():
            return False
        token = str(snap.get("token_id") or order.get("token_id") or "")
        held = conn.execute(
            "select status from positions where token_id = ?", (token,)
        ).fetchone() if token else None
        conn.execute(
            """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at)
               values (?, ?, ?, ?, ?, ?, 0, ?)""",
            (fill_key, oid, token, delta, px, stake, _now()),
        )
        if held is not None and str(held["status"]) != "open":
            self._log_event_conn(
                conn, order["frame"], int(order["start_ts"]), "late_fill",
                f"{order['side']} +{delta:.2f} @{px:.2f} после закрытия, в позицию не добавлен",
            )
            return False
        state_before = self._window_state_conn(conn, int(order["start_ts"]), order["frame"])
        is_first = base_mm._invested(state_before) <= 1e-9
        pos_role = "main" if (order["role"] == "entry" and is_first) else "hedge"
        self._record_position_fill_conn(
            conn,
            start_ts=int(order["start_ts"]),
            frame=order["frame"],
            condition_id=order.get("condition_id") or "",
            slug=order.get("slug") or "",
            token_id=token,
            side=order["side"],
            price=px,
            shares=delta,
            stake=stake,
            role=pos_role,
            taker=False,
            order_id=oid,
        )
        self._log_event_conn(
            conn, order["frame"], int(order["start_ts"]), "fill",
            f"{pos_role} {order['side']} {delta:.2f} @{px:.2f} ({stake:.2f}$) по size_matched",
        )
        return True

    def _match_targets(self, orders: list[dict], now: float) -> list[dict]:
        """Открытые заявки всегда. Снятые с нулевым филлом — пачкой, пока окно не закрылось."""
        chosen: list[dict] = []
        cancelled: list[dict] = []
        horizon = now - ORDER_MATCH_AFTER_END_SEC
        for order in orders:
            oid = str(order.get("order_id") or "").strip().lower()
            if not oid:
                continue
            if order["status"] == "open":
                chosen.append(order)
                continue
            if order["status"] != "cancelled":
                continue
            if float(order.get("filled_shares") or 0.0) + 0.05 >= float(order.get("shares") or 0.0):
                continue
            if float(order.get("start_ts") or 0.0) + 3600.0 < horizon:
                continue
            if now - self._match_checked.get(oid, 0.0) < MATCH_RECHECK_SEC:
                continue
            cancelled.append(order)
        cancelled.sort(key=lambda row: float(row.get("placed_at") or 0.0), reverse=True)
        return chosen + cancelled[:8]

    def _read_matches(self, orders: list[dict], now: float) -> dict[str, dict | None]:
        ex = self._exec()
        if not hasattr(ex, "fetch_order_matched"):
            return {}
        found: dict[str, dict | None] = {}
        for order in orders:
            oid = str(order.get("order_id") or "").strip()
            key = oid.lower()
            if not key:
                continue
            found[key] = ex.fetch_order_matched(oid)
            self._match_checked[key] = now
        return found

    def sync_orders_and_fills(self) -> dict:
        with self._execution_lock:
            self.sync_healthy = False
            result = self._sync_orders_and_fills()
            self.sync_healthy = True
            return result

    def _sync_orders_and_fills(self) -> dict:
        """Сверяет открытые и недавно снятые лимитки с биржей и фиксирует реальные филлы."""
        now = time.time()
        with self._lock, self._connect(readonly=True) as conn:
            # Снятые заявки текущего окна тоже читаем: size_matched часто появляется
            # уже после того, как стакан перестал показывать ордер.
            tracked = [
                dict(r)
                for r in conn.execute(
                    """select * from live_orders
                       where order_id <> '' and status = 'open'
                       union all
                       select * from live_orders
                       where id in (
                         select id from live_orders
                         where order_id <> ''
                           and status = 'cancelled'
                           and filled_shares + 0.05 < shares
                           and start_ts + 3600 >= ?
                         order by placed_at desc
                         limit 8
                       )""",
                    (now - ORDER_MATCH_AFTER_END_SEC,),
                ).fetchall()
            ]
        if not tracked:
            return {"fills": 0, "closed_missing": 0}

        order_by_oid = {str(r["order_id"]).strip().lower(): r for r in tracked if r.get("order_id")}
        open_on_exchange = self._exec().fetch_open_order_ids()
        if open_on_exchange is None:
            raise RuntimeError("Не удалось сверить открытые ордера")
        ex = self._exec()
        if isinstance(ex, CLOBLiveExecutor):
            recent_fills = ex.fetch_recent_fills_for_orders(set(order_by_oid), strict=True)
        else:
            recent_fills = ex.fetch_recent_fills_for_orders(set(order_by_oid))
        if recent_fills is None:
            raise RuntimeError("Не удалось сверить ленту сделок")
        matches = self._read_matches(self._match_targets(tracked, now), now)
        if open_on_exchange is not None:
            retry: list[dict] = []
            for order in tracked:
                if order["status"] != "open":
                    continue
                oid = str(order.get("order_id") or "").strip().lower()
                if not oid or oid in open_on_exchange:
                    continue
                if now - float(order.get("placed_at") or 0.0) < 4.0:
                    continue
                snap = matches.get(oid)
                if snap is not None and float(snap.get("shares") or 0.0) <= 0.01:
                    retry.append(order)
            if retry:
                # Филл в гонке с отменой часто виден со второй попытки, уже после ухода из стакана.
                time.sleep(0.25)
                for key, snap in self._read_matches(retry, time.time()).items():
                    if snap is not None:
                        matches[key] = snap

        new_fills = 0
        closed_missing = 0
        notices: list[str] = []
        orders_to_cancel_after_fill: list[tuple[int, str]] = []

        with self._lock, self._connect() as conn:
            # 1. Применяем новые подтверждённые филлы (идемпотентно по clob_fills.fill_key)
            for f in recent_fills:
                fk = f["fill_key"]
                if conn.execute("select 1 from clob_fills where fill_key = ?", (fk,)).fetchone():
                    continue
                oid = str(f["order_id"]).strip().lower()
                ord_row = order_by_oid.get(oid)
                if ord_row is None:
                    continue
                sh = float(f["shares"])
                px = float(f["price"])
                if sh <= 0 or not (0.0 < px < 1.0):
                    continue
                cap = float(ord_row["shares"] or 0.0)
                known, traded = conn.execute(
                    """select coalesce(sum(shares),0),
                              coalesce(sum(case when fill_key not like 'order-matched:%'
                                           then coalesce(trade_shares, shares) end),0)
                       from clob_fills where lower(order_id)=?""", (oid,),
                ).fetchone()
                # При частичном матче лимит размера НЕ защищает от повторной записи:
                # 2 из 5 в size_matched и 2 из 5 в ленте означают 2, не 4.
                book_sh = max(0.0, min(cap, traded + sh) - known)
                stake = book_sh * px
                taker = bool(f.get("taker"))
                fr = ord_row["frame"]
                st_ts = int(ord_row["start_ts"])
                fee = calc_taker_fee(stake, px, fee_rate_for_frame(fr)) if taker and book_sh > 0 else 0.0
                conn.execute(
                    """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at, trade_shares)
                       values (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (fk, oid, ord_row["token_id"], book_sh, px, stake, fee, _now(), sh),
                )
                if book_sh <= 1e-9:
                    continue
                state_before = self._window_state_conn(conn, st_ts, fr)
                is_first = base_mm._invested(state_before) <= 1e-9
                pos_role = "main" if (ord_row["role"] == "entry" and is_first) else "hedge"
                self._record_position_fill_conn(
                    conn,
                    start_ts=st_ts,
                    frame=fr,
                    condition_id=ord_row["condition_id"],
                    slug=ord_row["slug"],
                    token_id=ord_row["token_id"],
                    side=ord_row["side"],
                    price=px,
                    shares=book_sh,
                    stake=stake,
                    role=pos_role,
                    taker=taker,
                    order_id=oid,
                )
                new_filled = min(cap, known + book_sh)
                fully = new_filled >= cap - 1e-9
                conn.execute(
                    """update live_orders
                       set filled_shares = ?, fill_px = ?, filled_at = ?,
                           status = case when ? then 'filled' else status end,
                           reason = case when ? then ? else reason end
                       where id = ?""",
                    (
                        new_filled, px, now,
                        1 if fully else 0,
                        1 if fully else 0,
                        f"исполнено {new_filled:.2f} шар. @{px:.2f}",
                        ord_row["id"],
                    ),
                )
                new_fills += 1
                self._log_event_conn(conn, fr, st_ts, "fill", f"{pos_role} {ord_row['side']} {book_sh:.2f} @{px:.2f} ({stake:.2f}$)")
                notices.append(f"{self.notice_prefix} {fr}: филл {pos_role} {ord_row['side'].upper()} {book_sh:.2f} шар. @{px:.2f} ({stake:.2f} $)")

                # Если сработал entry, нужно немедленно снять встречную входную лимитку в этом окне
                if ord_row["role"] == "entry":
                    siblings = conn.execute(
                        "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ? and id <> ? and role = 'entry'",
                        (fr, st_ts, ord_row["id"]),
                    ).fetchall()
                    for sib in siblings:
                        if sib["order_id"]:
                            orders_to_cancel_after_fill.append((int(sib["id"]), str(sib["order_id"])))

                # Проверяем замок
                lock_pnl = self._check_and_mark_lock_conn(conn, st_ts, fr)
                if lock_pnl is not None:
                    notices.append(f"{self.notice_prefix} {fr}: ЗАМОК собран (+{lock_pnl:.2f} $, ждёт резолва)")
                    rest = conn.execute(
                        "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ?",
                        (fr, st_ts),
                    ).fetchall()
                    for ro in rest:
                        if ro["order_id"]:
                            orders_to_cancel_after_fill.append((int(ro["id"]), str(ro["order_id"])))

            # 1b. size_matched самой заявки. Лента трейдов его иногда ещё не содержит.
            for order in tracked:
                oid = str(order.get("order_id") or "").strip().lower()
                snap = matches.get(oid)
                if not snap:
                    continue
                if self._book_order_match_conn(conn, order, snap):
                    new_fills += 1
                    fr = order["frame"]
                    notices.append(
                        f"{self.notice_prefix} {fr}: филл {order['side'].upper()} "
                        f"{float(snap.get('shares') or 0):.2f} шар. по заявке"
                    )
                    if order["role"] == "entry":
                        siblings = conn.execute(
                            "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ? and id <> ? and role = 'entry'",
                            (fr, int(order["start_ts"]), order["id"]),
                        ).fetchall()
                        for sib in siblings:
                            if sib["order_id"]:
                                orders_to_cancel_after_fill.append((int(sib["id"]), str(sib["order_id"])))
                    lock_pnl = self._check_and_mark_lock_conn(conn, int(order["start_ts"]), order["frame"])
                    if lock_pnl is not None:
                        notices.append(f"{self.notice_prefix} {fr}: ЗАМОК собран (+{lock_pnl:.2f} $, ждёт резолва)")
                        rest = conn.execute(
                            "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ?",
                            (fr, int(order["start_ts"])),
                        ).fetchall()
                        for ro in rest:
                            if ro["order_id"]:
                                orders_to_cancel_after_fill.append((int(ro["id"]), str(ro["order_id"])))

            # 2. Если ордер числится open в БД, но его уже нет в стакане (и он старше 4 с).
            # Неизвестный size_matched не превращаем в «снят с нулём»: тейкер тогда купит вторую ногу.
            if open_on_exchange is not None:
                for r in tracked:
                    if r["status"] != "open":
                        continue
                    oid = str(r["order_id"]).strip().lower()
                    if oid in open_on_exchange:
                        continue
                    if not r["cancel_pending"] and now - float(r["placed_at"] or 0.0) < 4.0:
                        continue
                    if oid in matches and matches[oid] is None:
                        continue
                    cur = conn.execute("select filled_shares, shares, status from live_orders where id = ?", (r["id"],)).fetchone()
                    if cur and cur["status"] == "open":
                        fs = float(cur["filled_shares"] or 0.0)
                        # Пустой стакан после рестарта часто временный. LIVE и молчание биржи
                        # оставляют заявку открытой, иначе следом ставится вторая лимитка.
                        snap = matches.get(oid)
                        if (not snap or not snap.get("status")
                                or str(snap["status"]).upper() in LIVE_ORDER_STATUSES
                                or keep_open_despite_missing(snap, fs, float(cur["shares"] or 0.0))):
                            continue
                        new_st = "filled" if fs >= float(cur["shares"]) - 1e-9 else "cancelled"
                        why = f"исполнено ({fs:.2f} шар.)" if new_st == "filled" else (r["reason"] or "снят биржей / истёк")
                        conn.execute(
                            "update live_orders set status = ?, reason = ?, cancel_pending=0 where id = ?",
                            (new_st, why, r["id"]),
                        )
                        closed_missing += 1

            if new_fills:
                self._snapshot_equity_conn(conn)

        # Снимаем лишние ордера на бирже (вне SQLite lock)
        self._request_cancels([i for i, _ in orders_to_cancel_after_fill], "снятие после филла / замка")

        for msg in notices:
            self.notify(msg)

        return {"fills": new_fills, "closed_missing": closed_missing}

    @staticmethod
    def _lock_after_buy(state: dict, side: str, add_shares: float, add_stake: float) -> float:
        """Замок после дополнительной покупки. Положительный — пара уже в плюсе."""
        shares = {
            "up": base_mm._shares(state, "up"),
            "down": base_mm._shares(state, "down"),
        }
        shares[side] = shares.get(side, 0.0) + float(add_shares)
        cost = base_mm._invested(state) + float(add_stake)
        return min(shares["up"], shares["down"]) - cost

    def _hedge_buy(
        self,
        ex: Any,
        state: dict,
        side: str,
        token_id: str,
        need_shares: float,
        cap_px: float,
        ask: float | None,
        frame: str = "1h",
    ) -> tuple[float, float] | None:
        """Ставка тейкер-хеджа: не дороже потолка замка и не больше доступного ask.

        Возвращает (stake, limit_px) либо None, если объёма не хватает на положительный замок.
        """
        cap = round(float(cap_px), 2)
        if cap < 0.01 or need_shares <= 1e-6:
            return None
        if ask is None or ask > cap + 1e-9:
            return None
        unit = min(float(ask), cap)
        full = max(MIN_STAKE, round(need_shares * unit + 1e-9, 2))
        if full / unit + 1e-9 < need_shares:
            full = round(full + 0.01, 2)
        depth = ex.ask_depth_usd(token_id, unit)
        if depth is None or not math.isfinite(depth):
            return None
        stake = min(full, math.floor(float(depth) * 100.0) / 100.0)
        if stake + 1e-9 < MIN_STAKE:
            return None
        shares = stake / unit
        fee = calc_taker_fee(stake, unit, fee_rate_for_frame(frame))
        if self._lock_after_buy(state, side, shares, stake + fee) <= 1e-9:
            return None
        # Лимит равен текущему ask, не потолку. Если книга уйдёт выше, этот тик
        # пропускается и следующий повторит попытку, пока ask ещё внутри замка.
        return stake, round(unit, 2)

    # ---------- Один тик стратегии (реальные ордера) ----------

    def apply_tick(
        self,
        start_ts: int,
        end_ts: int,
        frame: str,
        span: float,
        now: float,
        window: dict | None,
        book_quotes: dict | None,
        toxic: str | None,
        toxic_source: str | None = None,
        bad_ping: str | None = None,
        p_fair_up: float | None = None,
        strike_source: str = "gamma_ptb",
        allow_fok: bool = True,
        write_equity: bool = False,
    ) -> dict:
        events: list[str] = []
        mins_left = (end_ts - now) / 60.0
        slug = (window or {}).get("slug") or ""
        cond = (window or {}).get("condition_id") or ""
        tokens = (
            {"up": window["up_token"], "down": window["down_token"]}
            if window and window.get("up_token") and window.get("down_token")
            else None
        )
        win_key = (frame, int(start_ts))

        # Фаза 1: читаем состояние и планируем действия под блокировкой SQLite (без сетевых вызовов!)
        stale_orders_to_cancel: list[dict] = []
        plan_cancels: list[tuple[dict, str]] = []
        plan_places: list[dict] = []
        plan_take: dict | None = None
        plan_snipe: dict | None = None
        plan_stop_sell: dict | None = None
        enabled = False

        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            enabled = bool(int(cfg["enabled"]))

            # Старые ордера из предыдущих окон — снять
            stale = conn.execute(
                "select * from live_orders where status = 'open' and frame = ? and start_ts < ?",
                (frame, int(start_ts)),
            ).fetchall()
            for r in stale:
                stale_orders_to_cancel.append(dict(r))

            for old_key in [k for k in self._pending_fok if k[0] == frame and k[1] < int(start_ts)]:
                self._pending_fok.pop(old_key, None)

            state = self._window_state_conn(conn, start_ts, frame)
            open_orders = self._open_orders_conn(conn, start_ts, frame)

            # Переоценка открытых позиций по середине стакана
            if tokens and book_quotes and base_mm._invested(state) > 1e-9 and write_equity:
                for side in ("up", "down"):
                    b = base_mm._price(book_quotes.get(f"{side}_bid"))
                    a = base_mm._price(book_quotes.get(f"{side}_ask"))
                    if b is not None and a is not None:
                        conn.execute(
                            "update positions set mark = ? where token_id = ? and status = 'open'",
                            ((b + a) / 2.0, tokens[side]),
                        )

            risk_only = bool(cfg["risk_only"])
            if risk_only or not enabled:
                self._pending_fok.pop(win_key, None)
            if not enabled or (risk_only and base_mm._invested(state) <= 1e-9):
                for o in open_orders:
                    plan_cancels.append((o, "пауза реальной торговли"))
            elif state.get("merged"):
                for o in open_orders:
                    plan_cancels.append((o, "окно уже закрыто замком"))
            elif tokens and book_quotes:
                _bcash, equity, _oc, _ov = self._balances_conn(conn)
                avail_cash = self._available_cash_conn(conn)
                inv_now = base_mm._invested(state)
                other_unh = self._unhedged_windows_conn(conn, frame, start_ts) if inv_now <= 1e-9 else []
                other_res = base_mm._cents(sum(u["reserve"] for u in other_unh)) if inv_now <= 1e-9 else 0.0
                avail_decision = max(0.0, avail_cash - other_res) if inv_now <= 1e-9 else avail_cash
                anti_corr_full = inv_now <= 1e-9 and len(other_unh) >= MAX_UNHEDGED_WINDOWS

                # 0. Проверка долетевшего FOK-снайпа (60 мс подтверждение)
                if base_mm.skip_entry_hour_msk(start_ts) and inv_now <= 1e-9:
                    self._pending_fok.pop(win_key, None)
                pending_req = self._pending_fok.get(win_key)
                if pending_req is not None and now >= float(pending_req["arrive_at"]) - 1e-9:
                    self._pending_fok.pop(win_key, None)
                    if (
                        pending_req.get("strike_source") == "gamma_ptb"
                        and inv_now <= 1e-9
                        and not state.get("skipped")
                        and not state.get("stopped")
                        and not anti_corr_full
                        and frame in TRADE_FRAMES
                        and not base_mm.skip_entry_hour_msk(start_ts)
                    ):
                        f_side = pending_req["side"]
                        live_ask = base_mm._price(book_quotes.get(f"{f_side}_ask"))
                        if live_ask is not None and live_ask <= float(pending_req["limit_px"]) + 1e-9:
                            f_stake = base_mm.entry_stake(equity, avail_decision, live_ask)
                            if f_stake is not None:
                                f_stake = max(MIN_STAKE, f_stake)
                                own_res = base_mm.own_hedge_need(f_stake / live_ask, live_ask)
                                if (
                                    avail_decision + 1e-9 >= f_stake + own_res
                                    and self.entry_is_hedgeable(f_stake, f_stake / live_ask, live_ask)
                                ):
                                    plan_snipe = {
                                        "side": f_side,
                                        "token_id": tokens[f_side],
                                        "limit_px": float(pending_req["limit_px"]),
                                        "ask": live_ask,
                                        "stake": f_stake,
                                    }

                if plan_snipe is None:
                    # Только официальный Gamma price_to_beat (как в pfair_v2)
                    effective_allow_fok = bool(allow_fok and strike_source == "gamma_ptb")
                    spot_start_blocked = strike_source != "gamma_ptb"

                    # Для next_actions_fair даём доступный кэш С УЧЁТОМ уже выставленных наших лимиток в этом окне,
                    # чтобы он не снимал собственные лимитки из-за того, что их сумма уже вычтена из avail_cash.
                    own_ord_locked = sum(
                        max(0.0, float(o["shares"]) - float(o.get("filled_shares") or 0.0)) * float(o["limit_px"])
                        for o in open_orders
                    )
                    actions = base_mm.next_actions_fair(
                        mins_left,
                        book_quotes,
                        avail_decision + own_ord_locked,
                        equity,
                        state,
                        open_orders,
                        p_fair_up,
                        toxic,
                        span,
                        frame,
                        now,
                        bad_ping,
                        fair_margin=float(self.fair_margin),
                        fair_cancel_pad=float(self.fair_cancel_pad),
                        fok_edge=float(self.fok_edge),
                        allow_fok=effective_allow_fok,
                        start_ts=start_ts,
                    )

                    if inv_now <= 1e-9 and spot_start_blocked:
                        actions["snipe"] = None
                        actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                        for order in open_orders:
                            if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                                actions["cancel"].append((order["id"], "ждём официальный Gamma price_to_beat"))

                    if frame not in TRADE_FRAMES or anti_corr_full:
                        actions["snipe"] = None
                        actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                        if anti_corr_full:
                            for order in open_orders:
                                if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                                    actions["cancel"].append((order["id"], "анти-корреляция 1h (≥2 открытых ног)"))

                    # Резерв кэша под собственный хедж + защита от нехеджируемых входов
                    if inv_now <= 1e-9:
                        if actions["snipe"] is not None:
                            sn_c = actions["snipe"]
                            sn_need = float(sn_c["stake"]) + base_mm.own_hedge_need(float(sn_c["shares"]), float(sn_c["limit_px"]))
                            if (
                                avail_decision + own_ord_locked + 1e-9 < sn_need
                                or not self.entry_is_hedgeable(float(sn_c["stake"]), float(sn_c["shares"]), float(sn_c["limit_px"]))
                            ):
                                actions["snipe"] = None
                        kept_places = []
                        rem_cash = avail_decision
                        for p in actions.get("places") or []:
                            if p.get("role") == "entry":
                                p_sh = maker_size(float(p["shares"]), float(p["limit_px"]))
                                p_st = max(MIN_STAKE, round(p_sh * float(p["limit_px"]), 2))
                                p_need = p_st + base_mm.own_hedge_need(p_sh, float(p["limit_px"]))
                                if (
                                    rem_cash + 1e-9 < p_need
                                    or not self.entry_is_hedgeable(p_st, p_sh, float(p["limit_px"]))
                                ):
                                    continue
                                p = {**p, "shares": p_sh, "stake": p_st}
                                rem_cash -= p_st
                            kept_places.append(p)
                        actions["places"] = kept_places

                        for order in open_orders:
                            if order.get("role") != "entry":
                                continue
                            if any(oid == order["id"] for oid, _ in actions["cancel"]):
                                continue
                            o_stake = max(MIN_STAKE, round(float(order["shares"]) * float(order["limit_px"]), 2))
                            o_sh = o_stake / float(order["limit_px"])
                            o_need = o_stake + base_mm.own_hedge_need(o_sh, float(order["limit_px"]))
                            if not self.entry_is_hedgeable(o_stake, o_sh, float(order["limit_px"])):
                                actions["cancel"].append((order["id"], "вход нехеджируем (мин. хедж 1$)"))
                            elif avail_decision + own_ord_locked + 1e-9 < o_need:
                                actions["cancel"].append((order["id"], "резерв кэша под хедж"))

                    # Подтверждение стопа 30 с
                    if actions["stop_sell"] is not None:
                        since = self._stop_since.setdefault(win_key, now)
                        if (now - since) < STOP_CONFIRM_SEC - 1e-9:
                            actions["stop_sell"] = None
                            actions["cancel"] = [
                                (oid, r) for oid, r in actions["cancel"]
                                if r != "стоп-продажа односторонней ноги"
                            ]
                        else:
                            self._stop_since.pop(win_key, None)
                    else:
                        self._stop_since.pop(win_key, None)

                    ord_by_id = {int(o["id"]): o for o in open_orders}
                    cancelled_ids: set[int] = set()
                    for oid, reason in actions["cancel"]:
                        o = ord_by_id.get(int(oid))
                        if o is None:
                            continue
                        # Анти-спам: неэкстренную перестановку делаем не чаще REQUOTE_COOLDOWN_SEC
                        age_ord = now - float(o.get("placed_at") or 0.0)
                        if not _is_urgent_cancel(reason) and age_ord < REQUOTE_COOLDOWN_SEC:
                            continue
                        plan_cancels.append((o, reason))
                        cancelled_ids.add(int(oid))

                    if actions["stop_sell"] is not None:
                        ss = actions["stop_sell"]
                        pos_row = conn.execute(
                            "select * from positions where start_ts = ? and frame = ? and side = ? and status = 'open'",
                            (int(start_ts), frame, ss["side"]),
                        ).fetchone()
                        if pos_row is not None:
                            plan_stop_sell = {
                                "side": ss["side"],
                                "price": float(ss["price"]),
                                "token_id": pos_row["token_id"],
                                "shares": float(pos_row["shares"]),
                                "stake": float(pos_row["stake"]),
                                "fee": float(pos_row["fee"] or 0.0),
                            }
                    elif actions["skip"]:
                        conn.execute(
                            "insert or ignore into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'skip', ?, ?)",
                            (int(start_ts), frame, actions["skip"], _now()),
                        )
                        events.append("skip")
                    elif actions["snipe"] is not None and win_key not in self._pending_fok:
                        sn = actions["snipe"]
                        self._pending_fok[win_key] = {
                            "side": sn["side"],
                            "limit_px": sn["limit_px"],
                            "p_fair": sn["p_fair"],
                            "strike_source": strike_source,
                            "arrive_at": now + pv2.FOK_CONFIRM_SEC,
                        }
                        events.append(f"queue fok {sn['side']} <={sn['limit_px']:.2f}")
                    elif actions["take"] is not None:
                        leg = actions["take"]
                        heavy, _light, need = base_mm._imbalance(state)
                        avg_heavy = 0.0
                        if heavy and base_mm._shares(state, heavy) > 1e-9:
                            avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0.0) / base_mm._shares(state, heavy)
                        age = 0.0
                        if state.get("first_add_ts") is not None:
                            age = max(0.0, float(now) - float(state["first_add_ts"]))
                        cap_px = base_mm._cents(base_mm.effective_pair_max(frame, age) - avg_heavy)
                        plan_take = {
                            "side": leg["side"],
                            "token_id": tokens[leg["side"]],
                            "price": float(leg["price"]),
                            "stake": max(MIN_STAKE, float(leg["stake"])),
                            "cap_px": cap_px,
                            "need_shares": float(need),
                        }
                    elif actions["merge"] and not state.get("merged"):
                        lock_pnl = self._check_and_mark_lock_conn(conn, start_ts, frame)
                        if lock_pnl is not None:
                            events.append(f"lock +{lock_pnl:.2f}$")
                    else:
                        # Новые лимитки ставим только если нет активного (не отменяемого) ордера на этой стороне
                        active_sides = {
                            o["side"] for o in open_orders if int(o["id"]) not in cancelled_ids
                        }
                        for p in actions.get("places") or []:
                            if p["side"] in active_sides:
                                continue
                            p_px = round(float(p["limit_px"]), 2)
                            p_sh = maker_size(float(p["shares"]), p_px)
                            plan_places.append({
                                "side": p["side"],
                                "token_id": tokens[p["side"]],
                                "limit_px": p_px,
                                "shares": p_sh,
                                "role": p["role"],
                            })

            if write_equity:
                self._snapshot_equity_conn(conn)
            self.live_meta["unhedgedCount"] = len(self._unhedged_windows_conn(conn))

        from app.live_clob import execute_phase2
        with self._execution_lock:
            return execute_phase2(
                self,
                events=events,
                start_ts=int(start_ts),
                frame=frame,
                now=now,
                cond=cond,
                slug=slug,
                book_quotes=book_quotes,
                stale_orders_to_cancel=stale_orders_to_cancel,
                plan_cancels=plan_cancels,
                plan_places=plan_places,
                plan_take=plan_take,
                plan_snipe=plan_snipe,
                plan_stop_sell=plan_stop_sell,
            )

    # ---------- Резолв и переоценка ----------

    def open_positions(self) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            return [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]

    def mark(self, prices: dict[str, float]) -> None:
        if not prices:
            return
        with self._lock, self._connect() as conn:
            for token, px in prices.items():
                if px is not None and 0 < float(px) < 1:
                    conn.execute(
                        "update positions set mark = ? where token_id = ? and status = 'open'",
                        (float(px), token),
                    )

    def settle_batch(self, items: list[tuple[str, str]]) -> int:
        if not items:
            return 0
        count = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for token_id, winning_token in items:
                row = conn.execute(
                    "select * from positions where token_id = ? and status = 'open'", (token_id,)
                ).fetchone()
                if row is None or not winning_token:
                    continue
                won = winning_token == token_id
                close_price = 1.0 if won else 0.0
                proceeds = float(row["shares"]) * close_price
                entry_fee = float(row["fee"] or 0.0)
                pnl = proceeds - float(row["stake"]) - entry_fee
                reason = "окно закрылось в нашу сторону" if won else "окно закрылось против нас"
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                       where token_id = ?""",
                    (_now(), close_price, pnl, reason, close_price, token_id),
                )
                self._log_event_conn(
                    conn, row["frame"], int(row["start_ts"]), "settle",
                    f"{row['side']} {row['role']} {'WIN' if won else 'LOSS'} {pnl:+.2f}$",
                )
                count += 1
            if count:
                self._snapshot_equity_conn(conn)
                notices.append(f"{self.notice_prefix} закрыто по резолву позиций: {count}")
        for msg in notices:
            _ping(msg)
        return count

    # ---------- Сводка для API и дашборда /pfair-live ----------

    def summary(self) -> dict:
        if self.archive and not self.path.is_file():
            return {"strategy": self.strategy_key, "archive": True, "enabled": False,
                    "mode": "archive", "lastError": "Архив ещё не создан"}
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            enabled = bool(int(cfg["enabled"]))
            cash, equity, open_cost, _open_val = self._balances_conn(conn)
            avail_cash = self._available_cash_conn(conn)
            unhedged = self._unhedged_windows_conn(conn)
            hedge_reserve = base_mm._cents(sum(u["reserve"] for u in unhedged))
            fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from positions").fetchone()[0] or 0.0)
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()]
            closed = [dict(r) for r in conn.execute("select * from positions where status = 'closed' order by closed_at desc limit 50").fetchall()]
            open_orders = [dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by placed_at desc").fetchall()]
            recent_orders = [dict(r) for r in conn.execute("select * from live_orders order by id desc limit 40").fetchall()]
            recent_events = [dict(r) for r in conn.execute("select * from events_log order by id desc limit 30").fetchall()]
            eq_rows = conn.execute("select observed_at, equity from equity order by id asc").fetchall()
            history = conn.execute(
                """select start_ts, frame, max(closed_at) as closed_at,
                          sum(pnl) as pnl, count(distinct side) as sides
                   from positions
                   where status = 'closed' and closed_at is not null
                   group by start_ts, frame
                   order by max(closed_at)"""
            ).fetchall()
            closed_pnl_by_frame = {
                row["frame"] or "1h": float(row["pnl"] or 0.0)
                for row in conn.execute("select frame, sum(pnl) as pnl from positions where status = 'closed' group by frame")
            }

        open_rows = []
        floating: dict[str, float] = {}
        for item in opened:
            mk = float(item["mark"]) if item["mark"] is not None else float(item["price"])
            val = float(item["shares"]) * mk
            fee = float(item.get("fee") or 0.0)
            unr = val - float(item["stake"]) - fee
            item["value"] = round(val, 4)
            item["pnl"] = round(unr, 4)
            open_rows.append(item)
            fr = item.get("frame") or "1h"
            floating[fr] = floating.get(fr, 0.0) + unr

        markets_view = []
        for fr, label in self.markets:
            cp = closed_pnl_by_frame.get(fr, 0.0)
            op = floating.get(fr, 0.0)
            markets_view.append({
                "frame": fr,
                "label": label,
                "closedPnl": round(cp, 2),
                "openPnl": round(op, 2),
                "pnl": round(cp + op, 2),
                "fair": self.fair_state.get(fr),
                "orders": [o for o in open_orders if o.get("frame") == fr],
            })

        wins = sum(1 for r in history if float(r["pnl"] or 0.0) > 1e-9)
        losses = sum(1 for r in history if float(r["pnl"] or 0.0) < -1e-9)
        closed_pnl_total = sum(float(r["pnl"] or 0.0) for r in history)
        total_pnl = equity - budget

        if eq_rows:
            if len(eq_rows) > 1500:
                head, tail = eq_rows[:-750], eq_rows[-750:]
                step = max(1, (len(head) + 749) // 750)
                sampled = [head[0]] + head[1::step] + tail
            else:
                sampled = eq_rows
            curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in sampled]
        else:
            curve = [{"observed_at": started, "equity": round(budget, 2)}]
        curve.append({"observed_at": _now(), "equity": round(equity, 2)})

        return {
            "strategy": self.strategy_key,
            "label": self.strategy_label,
            "archive": self.archive,
            "enabled": enabled and not self.archive,
            "mode": "archive" if self.archive else (
                "stopped" if not enabled else "risk_only" if cfg.get("risk_only") else "running"),
            "cancelPending": sum(bool(o.get("cancel_pending")) for o in open_orders),
            "budget": round(budget, 2),
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "availCash": round(avail_cash, 2),
            "equity": round(equity, 2),
            "openStake": round(open_cost, 2),
            "closedPnl": round(closed_pnl_total, 2),
            "totalPnl": round(total_pnl, 2),
            "feesPaid": round(fees_paid, 4),
            "hedgeReserve": round(hedge_reserve, 2),
            "unhedgedCount": len(unhedged),
            "maxUnhedged": MAX_UNHEDGED_WINDOWS,
            "windowsClosed": len(history),
            "wins": wins,
            "losses": losses,
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "startedAt": started,
            "perf": compute_perf(budget, total_pnl, started),
            "markets": markets_view,
            "open": open_rows,
            "closed": closed,
            "openOrders": open_orders,
            "orders": recent_orders,
            "events": recent_events,
            "curve": curve,
            "meta": dict(self.live_meta),
            "feeds": feeds.hub.status(),
        }


# ---------- Фоновый цикл реального p_fair+ ----------

async def _settle_expired(client, book: PFairLiveBook, runtime: pv2._LoopState, now: float) -> None:
    opens = await asyncio.to_thread(book.open_positions)
    if not opens:
        return
    if now - runtime.mid_at >= 10.0:
        runtime.mid_at = now
        missing = [r["token_id"] for r in opens if feeds.hub.clob_quote(r["token_id"], now) is None]
        if missing:
            try:
                mids = await client.midpoints(missing)
                if mids:
                    await asyncio.to_thread(book.mark, mids)
            except Exception:
                pass
    expired_by_cond: dict[str, list[dict]] = {}
    for r in opens:
        cond = r.get("condition_id") or ""
        if cond and now >= int(r.get("start_ts") or 0) + 3600 + 5:
            expired_by_cond.setdefault(cond, []).append(r)
    if not expired_by_cond:
        return
    settled_items: list[tuple[str, str]] = []
    for cond, rows in expired_by_cond.items():
        try:
            winner = await client.resolved_token(cond)
        except Exception:
            log.warning("pfair_live: ошибка resolved_token(%s)", cond[:16], exc_info=True)
            continue
        if winner:
            for r in rows:
                settled_items.append((r["token_id"], winner))
    if settled_items:
        n = await asyncio.to_thread(book.settle_batch, settled_items)
        if n:
            log.info("pfair_live: закрыто %d позиций после end_ts", n)
            await asyncio.to_thread(book.refresh_wallet)


async def run_loop(resolve) -> None:
    """Фоновый цикл реальной торговли p_fair+ на кошельке Счёта 2 (_2)."""
    del resolve
    from app.assets import ASSETS, frame_for
    from app.polymarket import PolymarketClient
    from app.timeframes import TF_1H

    book = PFairLiveBook()
    client = PolymarketClient()
    runtime = pv2._LoopState()
    feeds.hub.start()

    frames = [TF_1H]
    for ak in ("eth", "sol", "xrp"):
        asset = next((a for a in ASSETS if a.key == ak), None)
        if asset is not None and "1h" in asset.frames:
            frames.append(frame_for(asset, "1h"))

    # На старте обновляем баланс кошелька
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "pfair_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, рынки=%s)",
            book.is_enabled(), configured_budget(), info.get("balance"), ", ".join(f.key for f in frames),
        )
    except Exception:
        log.warning("pfair_live: не удалось прочитать баланс на старте", exc_info=True)

    _LIVE_META["loopAlive"] = True
    book.sync_healthy = False
    try:
        await asyncio.to_thread(book.sync_orders_and_fills)
        book.sync_healthy = True
    except Exception:
        log.warning("pfair_live: стартовый sync не удался, новые заявки не ставятся", exc_info=True)
        book.sync_healthy = False
    sync_at = time.time()
    wallet_at = time.time()
    wake_mirror = feeds.hub.wake.mirror

    while True:
        pending = any(k[0] in TRADE_FRAMES for k in book._pending_fok)
        try:
            await asyncio.wait_for(wake_mirror.wait(), timeout=0.05 if pending else 0.25)
        except asyncio.TimeoutError:
            pass
        wake_mirror.clear()
        await asyncio.sleep(0.02)
        now = time.time()
        _LIVE_META["lastTickAt"] = round(now, 1)

        # Периодический синк ордеров и филлов с биржей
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
                log.warning("pfair_live: ошибка sync_orders_and_fills", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("pfair_live: refresh_wallet skipped")

        if now - runtime.settle_at >= 10.0:
            runtime.settle_at = now
            try:
                await _settle_expired(client, book, runtime, now)
            except Exception:
                log.warning("pfair_live: ошибка settle", exc_info=True)

        write_equity = (now - runtime.equity_at) >= EQUITY_INTERVAL_SEC
        if write_equity:
            runtime.equity_at = now

        btc_toxic = feeds.hub.toxic("btc")
        _LIVE_META["btcToxic"] = btc_toxic
        bad_ping = feeds.hub.ping_alert_reason() if pv2.PFAIR_PING_GUARD_ENABLED else feeds.hub.bad_ping_reason()

        for tf in frames:
            try:
                start = tf.window_start(now)
                end = start + tf.window
                coin = pv2.coin_for_frame(tf.key)
                spot_mid = feeds.hub.spot_mid(coin)
                win = await pv2._load_window(client, runtime, tf, start, now)
                quotes = await pv2._quotes_for(client, runtime, tf.key, win, now)
                if quotes is None:
                    continue

                strike, strike_src = runtime.strikes.resolve(
                    tf.key, start, now, (win or {}).get("price_to_beat"), spot_mid
                )
                tox, tox_src = pv2.cross_coin_toxic(coin, feeds.hub.toxic(coin), btc_toxic)

                sig_tuple = (
                    start,
                    quotes["up_bid"], quotes["up_ask"], quotes["down_bid"], quotes["down_ask"],
                    round(spot_mid, 4) if spot_mid is not None else None,
                    tox,
                    strike_src,
                )
                has_pending_fok = (tf.key, start) in book._pending_fok
                if (
                    not write_equity
                    and not has_pending_fok
                    and runtime.last_sig.get(tf.key) == sig_tuple
                    and (now - runtime.last_tick_at.get(tf.key, 0.0)) < 1.0
                ):
                    continue
                runtime.last_sig[tf.key] = sig_tuple
                runtime.last_tick_at[tf.key] = now

                p_fair_up = None
                iv_warm = runtime.iv.is_warm(coin)
                sec_left = end - now
                if strike is not None and strike > 0 and spot_mid is not None and spot_mid > 0 and sec_left > 0:
                    up_mid = 0.5 * (quotes["up_bid"] + quotes["up_ask"])
                    raw_sig = feeds.hub.sigma_1s(coin)
                    can_price = iv_warm or (raw_sig is not None and abs(up_mid - 0.5) < 0.07)
                    if can_price:
                        sig = runtime.iv.sigma_for(coin, raw_sig, spot_mid)
                        p_fair_up = pv2.fair_prob_up_v2(
                            spot_mid, strike, sig, sec_left,
                            min_sigma=max(1e-6, spot_mid * 5e-6),
                            use_student_t=pv2.USE_STUDENT_T,
                            df=pv2.STUDENT_T_DF,
                            twap_pad=pv2.TWAP_PAD_SEC,
                        )
                        _LIVE_FAIR[tf.key] = {
                            "p_up": round(p_fair_up, 4),
                            "strike": round(strike, 4),
                            "strikeSource": strike_src,
                            "spot": round(float(spot_mid), 4),
                            "sigma": round(sig, 5),
                            "ivWarm": iv_warm,
                            "toxic": tox,
                            "toxicSource": tox_src,
                            "at": round(now, 1),
                        }
                    if strike_src == "gamma_ptb":
                        runtime.iv.observe(coin, now, spot_mid, strike, up_mid, sec_left)

                res = await asyncio.to_thread(
                    book.apply_tick,
                    start, end, tf.key, tf.window / 60.0, now, win, quotes,
                    tox, tox_src, bad_ping, p_fair_up, strike_src, iv_warm, write_equity,
                )
                write_equity = False
                if res.get("events"):
                    log.info("pfair_live %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("pfair_live: ошибка шага %s", tf.key, exc_info=True)
