"""Реальная торговля стратегией Pinnacle ↔ Polymarket CLV на кошельке Счёта 4 (_4).

Изолированная книга `data/pinnacle_live.sqlite`: статистика с нуля, бумажная база
`pinnacle_clv.sqlite` и чужие книги не смешиваются. Сигналы — последний снимок
бумажного коллектора `pinnacle_clv` (та же формула: steam ≥ 2,5 ¢ за 10 мин и
чистый edge ≥ 2 ¢ после комиссии, ask 0,08–0,92, ликвидность ≥ 2 000 $).

Исполнение:
- реальный FAK BUY (тейкер) через `Exchange(env_suffix='_4')` с допуском 1 ¢;
- перед покупкой живой ask перечитывается из CLOB, край и коридор цены проверяются заново;
- ставка ~2 % equity, не меньше 1,05 $; одна ставка на матч Pinnacle (`pin_matchup_id`),
  одна попытка на condition_id; резерв `sending` в SQLite до отправки ордера;
- комиссия тейкера `FEE_RATE_SPORTS` списывается в позицию и PnL;
- рубильник ВКЛ/ПАУЗА; на паузе новые ордера не отправляются, открытые позиции держатся до резолва;
- одна попытка и один филл не учитываются дважды, закрытые позиции не переписываются.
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
    from app.live_clob import ORDER_SLIPPAGE, _safe_text
    from app.perf_metrics import compute_perf
    from app.poly_fees import FEE_RATE_SPORTS, calc_taker_fee, fee_per_share
    from app import pinnacle_clv as pc
except ImportError:  # pragma: no cover
    from live_clob import ORDER_SLIPPAGE, _safe_text
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_SPORTS, calc_taker_fee, fee_per_share
    import pinnacle_clv as pc

log = logging.getLogger("app.pinnacle_live")

ENV_SUFFIX = "_4"
DEFAULT_BUDGET = 40.0
BUDGET_CAP = 50.0
MIN_STAKE = 1.05
PAPER_STAKE_PCT = float(getattr(pc, "PAPER_STAKE_PCT", 0.02))
STEAM_MIN = float(getattr(pc, "PAPER_STEAM_MIN", 0.025))
EDGE_MIN = float(getattr(pc, "PAPER_STEAM_EDGE", 0.02))
MIN_LIQ = float(getattr(pc, "PAPER_MIN_LIQ", 2000.0))
ASK_MIN = 0.08
ASK_MAX = 0.92
MIN_SEC_TO_START = 30.0
SNAPSHOT_STALE_SEC = 180.0
RETRY_COOLDOWN_SEC = 120.0
SYNC_INTERVAL_SEC = 5.0
WALLET_SYNC_SEC = 60.0
EQUITY_INTERVAL_SEC = 30.0
SETTLE_INTERVAL_SEC = 30.0
SNAPSHOT_POLL_SEC = 3.0

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_EXCHANGE_LOCK = threading.Lock()
_EXCHANGE: Any | None = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _cents(value: float) -> float:
    return int(float(value) * 100 + 1e-6) / 100.0


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _data_dir() -> Path:
    raw = os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    raw = (os.environ.get("PINNACLE_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "pinnacle_live.sqlite"


def source_db_path() -> Path:
    """Сигнальная база бумажного pinnacle_clv (matches/snapshots)."""
    return pc.db_path()


def configured_budget() -> float:
    raw = (os.environ.get("PINNACLE_LIVE_BUDGET") or "").strip()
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


def get_exchange() -> Any:
    """Отдельный клиент CLOB на кошелёк Счёта 4, ключи первого счёта не подменяются."""
    global _EXCHANGE
    with _EXCHANGE_LOCK:
        if _EXCHANGE is None:
            from app.trading import Exchange
            _EXCHANGE = Exchange(env_suffix=ENV_SUFFIX)
        return _EXCHANGE


def _deliver_tg(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("pinnacle_live: телеграм не отправлен")


def _ping(text: str) -> None:
    threading.Thread(target=_deliver_tg, args=(text,), daemon=True, name="pinnacle-live-tg").start()


def load_latest_snapshot_rows(source_path: Path | None = None) -> tuple[float | None, list[dict]]:
    """Последний снимок бумажного коллектора: pre-game матчи с котировками и краем."""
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
                """select s.condition_id, s.ts, s.pin_p0, s.pin_p1, s.pin_vig,
                          s.bid0, s.ask0, s.bid1, s.ask1,
                          s.edge0_ask, s.edge1_ask, s.steam0_10m, s.steam1_10m,
                          m.sport, m.market_type, m.title, m.o0, m.o1, m.t0, m.t1,
                          m.pin_matchup_id, m.start_ts, m.liq, m.outcome
                   from snapshots s
                   join matches m on m.condition_id = s.condition_id
                   where s.ts = ? and m.outcome is null""",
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
                f"select condition_id, outcome from matches where outcome is not null and condition_id in ({ph})",
                chunk,
            ):
                out[str(row[0])] = str(row[1])
        return out
    finally:
        conn.close()


def _fetch_resolution(condition_id: str) -> dict[str, float] | None:
    """Запасной резолв по CLOB (если сборщик ещё не записал outcome)."""
    if not condition_id:
        return None
    try:
        r = httpx.get(
            f"{pc.CLOB_BASE}/markets/{condition_id}",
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


def _fresh_ask(token_id: str) -> float | None:
    try:
        from app.copytrade import fetch_clob_quotes
        q = fetch_clob_quotes([token_id]).get(token_id) or {}
        ask = q.get("ask")
        if ask is not None and 0.0 < float(ask) < 1.0:
            return float(ask)
    except Exception:
        return None
    return None


class PinnacleLiveBook:
    """Изолированная книга реального Pinnacle CLV на кошельке Счёта 4 (_4)."""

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
                  pin_matchup_id integer not null default 0,
                  sport text not null default '',
                  market_type text not null default '',
                  title text not null default '',
                  pick text not null default '',
                  side_idx integer not null default 0,
                  trigger text not null default 'steam_2c',
                  pin_fair_entry real not null default 0,
                  edge_entry real not null default 0,
                  steam_entry real not null default 0,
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
                create index if not exists pl_pos_status_idx on positions(status);
                create index if not exists pl_pos_cond_idx on positions(condition_id);
                create index if not exists pl_pos_matchup_idx on positions(pin_matchup_id);
                create table if not exists orders (
                  id integer primary key autoincrement,
                  dedupe_key text not null unique,
                  created_at text not null,
                  created_ts real not null default 0,
                  condition_id text not null default '',
                  pin_matchup_id integer not null default 0,
                  sport text not null default '',
                  market_type text not null default '',
                  title text not null default '',
                  pick text not null default '',
                  side_idx integer not null default 0,
                  token_id text not null default '',
                  trigger text not null default 'steam_2c',
                  pin_fair real not null default 0,
                  ask_signal real not null default 0,
                  ask_price real,
                  steam real not null default 0,
                  stake real not null default 0,
                  fill_price real,
                  shares real,
                  order_id text not null default '',
                  decision text not null default 'sending',
                  reason text not null default ''
                );
                create index if not exists pl_orders_dec_idx on orders(decision);
                create index if not exists pl_orders_cond_idx on orders(condition_id);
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
                create index if not exists pl_events_idx on events_log(id desc);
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

    def _exec(self) -> Any:
        if self._executor is not None:
            return self._executor
        return get_exchange()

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
        wb = cfg.get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            return max(0.0, min(budget_cash, max(0.0, float(wb))))
        return max(0.0, budget_cash)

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
        with self._lock, self._connect() as conn:
            conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
            if enabled and conn.execute("select 1 from equity limit 1 offset 1").fetchone() is None:
                now_iso = _now_iso()
                conn.execute("update config set started_at = ? where id = 1", (now_iso,))
                conn.execute(
                    "update equity set observed_at = ? where id = (select min(id) from equity)", (now_iso,)
                )
            self._log_event_conn(conn, "toggle", "включена" if enabled else "поставлена на паузу")
        _ping(f"[Реал Pinnacle] {'включена' if enabled else 'на паузе'}")
        return self.summary()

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

    # ---------- Учёт филлов: одна попытка и один филл не пишутся дважды ----------

    def _record_position_fill_conn(
        self,
        conn: sqlite3.Connection,
        order: dict,
        *,
        price: float,
        shares: float,
        stake: float,
        fee: float,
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
                    f"{order['pick']} {shares:.2f} @{price:.2f} не добавлен: позиция уже закрыта",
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
        pin_fair = float(order.get("pin_fair") or 0.0)
        conn.execute(
            """insert into positions (
                 token_id, condition_id, pin_matchup_id, sport, market_type, title, pick,
                 side_idx, trigger, pin_fair_entry, edge_entry, steam_entry, price, shares,
                 stake, fee, mark, opened_at, status, closed_at, close_price, pnl,
                 close_reason, order_id
               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, '', ?)""",
            (
                token,
                str(order["condition_id"]),
                int(order.get("pin_matchup_id") or 0),
                str(order.get("sport") or ""),
                str(order.get("market_type") or ""),
                str(order.get("title") or ""),
                str(order.get("pick") or ""),
                int(order.get("side_idx") or 0),
                str(order.get("trigger") or "steam_2c"),
                pin_fair,
                round(pin_fair - float(price), 4),
                float(order.get("steam") or 0.0),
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

    def _confirm_order_fill(
        self,
        ex: Any,
        order_id: str,
        attempts: int = 2,
        pause_s: float = 2.0,
    ) -> tuple[float, float, float] | None:
        """Ищет исполненный FAK-трейд по taker_order_id через CLOB get_trades()."""
        if not order_id or not hasattr(ex, "_ensure"):
            return None
        oid = order_id.strip().lower()
        for i in range(max(1, attempts)):
            if pause_s > 0 and i > 0:
                time.sleep(pause_s)
            elif pause_s > 0 and i == 0:
                time.sleep(min(pause_s, 3.0))
            try:
                cl = ex._ensure()
                trades = cl.get_trades() if hasattr(cl, "get_trades") else []
            except Exception:
                continue
            if not isinstance(trades, list):
                continue
            tot_sh = 0.0
            tot_usd = 0.0
            for t in trades[:100]:
                if not isinstance(t, dict):
                    continue
                if str(t.get("taker_order_id") or "").strip().lower() != oid:
                    continue
                st = str(t.get("status") or "").upper()
                if st in ("FAILED", "CANCELLED"):
                    continue
                try:
                    sh = float(t.get("size") or 0.0)
                    px = float(t.get("price") or 0.0)
                except (TypeError, ValueError):
                    continue
                if sh > 0 and 0 < px < 1:
                    tot_sh += sh
                    tot_usd += sh * px
            if tot_sh > 0 and tot_usd > 0:
                return tot_sh, tot_usd / tot_sh, tot_usd
        return None

    def reconcile_orders(self, exchange: Any | None = None) -> int:
        """Подтягивает филлы по order_id у заявок, оставшихся в sending/rejected/unconfirmed."""
        with self._lock, self._connect(readonly=True) as conn:
            suspect = [
                dict(r)
                for r in conn.execute(
                    """select * from orders
                       where order_id <> '' and decision in ('rejected', 'unconfirmed', 'sending')
                       order by id desc limit 20"""
                ).fetchall()
            ]
        if not suspect:
            return 0
        ex = exchange or self._exec()
        recovered = 0
        notices: list[str] = []
        for row in suspect:
            oid = str(row.get("order_id") or "")
            if not oid:
                continue
            found = self._confirm_order_fill(ex, oid, attempts=1, pause_s=0.0)
            if not found:
                continue
            sh, px, usd = found
            fee = calc_taker_fee(usd, px, FEE_RATE_SPORTS)
            with self._lock, self._connect() as conn:
                conn.execute(
                    """update orders
                       set fill_price = ?, shares = ?, stake = ?, decision = 'filled', reason = ?
                       where id = ?""",
                    (px, round(sh, 6), round(usd, 4), f"подтверждено по CLOB trades: {usd:.2f} $ @ {px:.3f}", row["id"]),
                )
                if not conn.execute(
                    "select 1 from positions where condition_id = ?", (row["condition_id"],)
                ).fetchone():
                    ok = self._record_position_fill_conn(
                        conn, row, price=px, shares=sh, stake=usd, fee=fee, order_id=oid
                    )
                    if ok:
                        self._log_event_conn(
                            conn,
                            "fill",
                            f"{row['pick']} {sh:.2f} @{px:.2f} ({usd:.2f} $) по трейдам CLOB",
                            str(row["condition_id"]),
                        )
                        self._snapshot_equity_conn(conn)
                        recovered += 1
                        notices.append(
                            f"[Реал Pinnacle] отложенный ордер: {row['sport']} · {row['title']} · "
                            f"{row['pick']} {sh:.2f} шар. @{px:.2f} ({usd:.2f} $)"
                        )
        for msg in notices:
            _ping(msg)
        return recovered

    # ---------- Торговый цикл по последнему снимку Pinnacle ----------

    def note_snapshot(self, ts: float | None) -> None:
        if ts is not None:
            self._latest_snapshot_ts = float(ts)

    def apply_snapshot_cycle(self, rows: list[dict], now: float, snapshot_ts: float | None = None) -> dict:
        """Переоценка открытых позиций и новые реальные FAK-входы по последнему снимку."""
        self._latest_rows = {str(r["condition_id"]): r for r in rows}
        events: list[str] = []
        placed = 0
        skipped = 0
        try:
            self.reconcile_orders()
            self.sync_healthy = True
        except Exception:
            self.sync_healthy = False
            log.warning("pinnacle_live: reconcile перед шагом не удался", exc_info=True)

        plan: list[dict] = []
        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            enabled = bool(int(cfg["enabled"]))
            opens = [
                dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()
            ]

            # 1. Переоценка открытых позиций по bid/ask последнего снимка.
            for pos in opens:
                row = self._latest_rows.get(str(pos["condition_id"]))
                if row is None:
                    continue
                idx = int(pos["side_idx"])
                bid = _finite(row.get(f"bid{idx}"))
                ask = _finite(row.get(f"ask{idx}"))
                if bid is not None and ask is not None:
                    mk = (bid + ask) / 2.0
                elif bid is not None:
                    mk = bid
                elif ask is not None:
                    mk = ask
                else:
                    mk = None
                if mk is not None and 0.0 < mk < 1.0:
                    conn.execute(
                        "update positions set mark = ? where token_id = ? and status = 'open'",
                        (float(mk), pos["token_id"]),
                    )
                    pos["mark"] = float(mk)

            # 2. Новые входы (только при включённом рубильнике).
            if enabled:
                busy_cids = {str(r["condition_id"]) for r in conn.execute("select condition_id from positions")}
                busy_cids |= {
                    str(r["condition_id"])
                    for r in conn.execute(
                        "select distinct condition_id from orders where decision in ('sending', 'filled', 'unconfirmed')"
                    )
                }
                busy_matchups = {
                    int(r["pin_matchup_id"])
                    for r in conn.execute("select pin_matchup_id from positions")
                }
                busy_matchups |= {
                    int(r["pin_matchup_id"])
                    for r in conn.execute(
                        "select distinct pin_matchup_id from orders where decision in ('sending', 'filled', 'unconfirmed')"
                    )
                }
                _cash, equity, _oc, _ov = self._account(conn)
                avail_left = self._available_cash_conn(conn)

                candidates = sorted(
                    rows,
                    key=lambda x: max(
                        _finite(x.get("edge0_ask")) if _finite(x.get("edge0_ask")) is not None else -9.0,
                        _finite(x.get("edge1_ask")) if _finite(x.get("edge1_ask")) is not None else -9.0,
                    ),
                    reverse=True,
                )
                for snap in candidates:
                    cid = str(snap.get("condition_id") or "")
                    if not cid or cid in busy_cids:
                        continue
                    if snap.get("outcome") is not None:
                        continue
                    liq = _finite(snap.get("liq")) or 0.0
                    if liq < MIN_LIQ:
                        continue
                    start_ts = _finite(snap.get("start_ts"))
                    if start_ts is None or start_ts <= float(now) + MIN_SEC_TO_START:
                        continue
                    mid = int(snap.get("pin_matchup_id") or 0)
                    if mid in busy_matchups:
                        continue
                    if avail_left + 1e-9 < MIN_STAKE:
                        break
                    recent_row = conn.execute(
                        "select max(created_ts) as ts from orders where condition_id = ?", (cid,)
                    ).fetchone()
                    if (
                        recent_row is not None
                        and recent_row["ts"] is not None
                        and (float(now) - float(recent_row["ts"])) < RETRY_COOLDOWN_SEC
                    ):
                        continue

                    best = None
                    for side_idx in (0, 1):
                        ask = _finite(snap.get(f"ask{side_idx}"))
                        edge = _finite(snap.get(f"edge{side_idx}_ask"))
                        pin_p = _finite(snap.get(f"pin_p{side_idx}"))
                        steam = _finite(snap.get(f"steam{side_idx}_10m")) or 0.0
                        if ask is None or edge is None or pin_p is None:
                            continue
                        if ask < ASK_MIN or ask > ASK_MAX:
                            continue
                        edge_net = float(edge) - fee_per_share(float(ask), FEE_RATE_SPORTS)
                        if steam >= STEAM_MIN and edge_net >= EDGE_MIN:
                            cand = (edge_net, side_idx, float(ask), float(pin_p), float(steam))
                            if best is None or cand[0] > best[0]:
                                best = cand
                    if best is None:
                        continue
                    _edge_net, side_idx, ask_sig, pin_p, steam = best
                    token = str(snap.get(f"t{side_idx}") or "").strip()
                    if not token:
                        continue
                    clip = _cents(max(MIN_STAKE, equity * PAPER_STAKE_PCT))
                    stake = min(clip, _cents(avail_left))
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                    plan.append(
                        {
                            "condition_id": cid,
                            "pin_matchup_id": mid,
                            "sport": str(snap.get("sport") or ""),
                            "market_type": str(snap.get("market_type") or ""),
                            "title": str(snap.get("title") or ""),
                            "pick": str(snap.get(f"o{side_idx}") or ""),
                            "side_idx": side_idx,
                            "token_id": token,
                            "trigger": "steam_2c",
                            "pin_fair": pin_p,
                            "ask_signal": ask_sig,
                            "steam": steam,
                            "stake": stake,
                            "snap_ts": float(snapshot_ts) if snapshot_ts is not None else float(now),
                        }
                    )
                    busy_cids.add(cid)
                    busy_matchups.add(mid)
                    avail_left -= stake

        # ---- Сетевые действия вне блокировки SQLite ----
        res_place = self._execute_places(plan, now)
        placed = res_place.get("placed", 0)
        skipped = res_place.get("skipped", 0)
        events.extend(res_place.get("events", []))
        return {"events": events, "placed": placed, "skipped": skipped}

    def _execute_places(self, plan: list[dict], now: float) -> dict:
        events: list[str] = []
        placed = 0
        skipped = 0
        notices: list[str] = []
        ex = self._exec()
        for p in plan:
            token = str(p["token_id"])
            cid = str(p["condition_id"])
            mid = int(p["pin_matchup_id"])
            dedupe_key = f"{cid}:{int(p['side_idx'])}:{int(float(p.get('snap_ts') or now))}"
            with self._lock, self._connect() as conn:
                if not bool(int(self._cfg(conn)["enabled"])):
                    events.append(f"place-skip {p['pick']}: пауза")
                    continue
                busy = conn.execute(
                    """select 1 from positions where condition_id = ? or token_id = ?
                       union all
                       select 1 from orders where condition_id = ? and decision in ('sending', 'filled', 'unconfirmed')
                       union all
                       select 1 from positions where pin_matchup_id = ?
                       union all
                       select 1 from orders where pin_matchup_id = ? and decision in ('sending', 'filled', 'unconfirmed')
                       limit 1""",
                    (cid, token, cid, mid, mid),
                ).fetchone()
                if busy is not None:
                    events.append(f"place-skip {p['pick']}: позиция или попытка уже есть")
                    continue
                if conn.execute("select 1 from orders where dedupe_key = ?", (dedupe_key,)).fetchone():
                    events.append(f"place-skip {p['pick']}: попытка по снимку уже была")
                    continue
                avail = self._available_cash_conn(conn)
                stake = _cents(min(float(p["stake"]), avail))
                if stake + 1e-9 < MIN_STAKE:
                    events.append(f"place-skip {p['pick']}: свободно {avail:.2f} $ < {MIN_STAKE:.2f} $")
                    continue
            ask_now = _fresh_ask(token)
            skip_reason = ""
            if ask_now is None:
                skip_reason = "нет живого ask в стакане CLOB"
            elif ask_now < ASK_MIN or ask_now > ASK_MAX:
                skip_reason = f"живой ask {ask_now:.3f} вне {ASK_MIN:.2f}–{ASK_MAX:.2f}"
            else:
                edge_net_now = float(p["pin_fair"]) - ask_now - fee_per_share(ask_now, FEE_RATE_SPORTS)
                if edge_net_now < EDGE_MIN:
                    skip_reason = (
                        f"край после ask {edge_net_now * 100:.2f}¢ < {EDGE_MIN * 100:.1f}¢ "
                        f"(сигнал {float(p['ask_signal']):.3f}, живой {ask_now:.3f})"
                    )

            if skip_reason:
                with self._lock, self._connect() as conn:
                    cur = conn.execute(
                        """insert or ignore into orders (
                             dedupe_key, created_at, created_ts, condition_id, pin_matchup_id, sport,
                             market_type, title, pick, side_idx, token_id, trigger, pin_fair,
                             ask_signal, ask_price, steam, stake, decision, reason
                           ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'skipped', ?)""",
                        (
                            dedupe_key, _now_iso(), float(now), cid, mid, str(p["sport"]),
                            str(p["market_type"]), str(p["title"]), str(p["pick"]), int(p["side_idx"]),
                            token, str(p["trigger"]), float(p["pin_fair"]), float(p["ask_signal"]),
                            float(ask_now) if ask_now is not None else None, float(p["steam"]),
                            round(stake, 4), _safe_text(skip_reason),
                        ),
                    )
                    if cur.rowcount:
                        self._log_event_conn(
                            conn,
                            "skip",
                            f"{p['pick']} {p['title']}: {skip_reason}",
                            cid,
                        )
                skipped += 1
                events.append(f"skip {p['pick']}: {skip_reason}")
                continue

            # Резервируем строку попытки ДО сетевого вызова биржи.
            with self._lock, self._connect() as conn:
                cur = conn.execute(
                    """insert or ignore into orders (
                         dedupe_key, created_at, created_ts, condition_id, pin_matchup_id, sport,
                         market_type, title, pick, side_idx, token_id, trigger, pin_fair,
                         ask_signal, ask_price, steam, stake, decision, reason
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'sending', ?)""",
                    (
                        dedupe_key, _now_iso(), float(now), cid, mid, str(p["sport"]),
                        str(p["market_type"]), str(p["title"]), str(p["pick"]), int(p["side_idx"]),
                        token, str(p["trigger"]), float(p["pin_fair"]), float(p["ask_signal"]),
                        float(ask_now), float(p["steam"]), round(stake, 4),
                        "отправка FAK BUY на Polymarket CLOB",
                    ),
                )
                if cur.rowcount == 0:
                    events.append(f"place-skip {p['pick']}: попытка по снимку уже была")
                    continue
                order_row_id = int(cur.lastrowid)

            order_id = ""
            fill_price = None
            filled_usd = 0.0
            filled_shares = 0.0
            decision = "rejected"
            reason = ""
            wallet_bal = None
            wallet_allow = None
            try:
                prev = ex.preview(token, float(ask_now), ORDER_SLIPPAGE, stake)
                wallet_bal = prev.get("balance")
                wallet_allow = prev.get("allowance")
                if prev.get("skip"):
                    decision = "skipped"
                    reason = str(prev["skip"])
                else:
                    res = ex.post(prev)
                    order_id = str(res.get("order_id") or "")
                    filled_usd = float(res.get("filled_usd") or 0.0)
                    filled_shares = float(res.get("shares") or 0.0)
                    fill_price = float(res["fill_price"]) if res.get("fill_price") is not None else None
                    if filled_usd <= 0 and order_id:
                        found = self._confirm_order_fill(ex, order_id, attempts=2, pause_s=2.5)
                        if found:
                            filled_shares, fill_price, filled_usd = found
                    if filled_usd > 0 and (fill_price is None or fill_price <= 0):
                        fill_price = float(ask_now)
                    if filled_usd > 0 and filled_shares <= 0 and fill_price:
                        filled_shares = filled_usd / fill_price
                    if filled_usd > 0:
                        decision = "filled"
                        reason = f"исполнено {filled_usd:.2f} $ @ {float(fill_price):.3f}"
                    else:
                        decision = str(res.get("status") or "rejected")
                        reason = str(res.get("reason") or "ордер не исполнен")
            except Exception as exc:
                decision = "error"
                reason = _safe_text(exc)

            fee = 0.0
            if decision == "filled" and filled_usd > 0 and fill_price and filled_shares > 0:
                fee = calc_taker_fee(filled_usd, float(fill_price), FEE_RATE_SPORTS)
            elif decision == "filled":
                decision = "unconfirmed"
                reason = reason or "биржа сообщила филл без суммы"

            with self._lock, self._connect() as conn:
                if wallet_bal is not None:
                    conn.execute(
                        """update config set wallet_balance = ?, wallet_allowance = ?,
                           wallet_checked_at = ?, last_error = ? where id = 1""",
                        (
                            float(wallet_bal),
                            float(wallet_allow or 0.0),
                            _now_iso(),
                            "" if decision == "filled" else _safe_text(reason or decision),
                        ),
                    )
                elif decision in ("error", "rejected", "unconfirmed"):
                    conn.execute("update config set last_error = ? where id = 1", (_safe_text(reason or decision),))
                conn.execute(
                    """update orders
                       set order_id = ?, fill_price = ?, shares = ?, stake = ?, decision = ?, reason = ?
                       where id = ?""",
                    (
                        order_id,
                        float(fill_price) if (decision == "filled" and fill_price) else None,
                        round(filled_shares, 6) if decision == "filled" else None,
                        round(filled_usd, 4) if decision == "filled" else round(stake, 4),
                        decision,
                        _safe_text(reason),
                        order_row_id,
                    ),
                )
                if decision == "filled" and filled_usd > 0 and fill_price and filled_shares > 0:
                    order_row = dict(conn.execute("select * from orders where id = ?", (order_row_id,)).fetchone())
                    ok = self._record_position_fill_conn(
                        conn,
                        order_row,
                        price=float(fill_price),
                        shares=float(filled_shares),
                        stake=float(filled_usd),
                        fee=fee,
                        order_id=order_id,
                    )
                    if ok:
                        self._log_event_conn(
                            conn,
                            "fill",
                            f"{p['pick']} {filled_shares:.2f} @{float(fill_price):.2f} "
                            f"({filled_usd:.2f} $, комиссия {fee:.3f} $) · {p['sport']} {p['title']}",
                            cid,
                        )
                        self._snapshot_equity_conn(conn)
                        placed += 1
                        events.append(f"fill {p['pick']} @{float(fill_price):.2f} ({filled_usd:.2f}$)")
                        notices.append(
                            f"[Реал Pinnacle] филл {p['sport']} · {p['title']}: "
                            f"{p['pick']} {filled_shares:.2f} шар. @{float(fill_price):.2f} "
                            f"({filled_usd:.2f} $, ком. {fee:.3f} $)"
                        )
                    else:
                        events.append(f"late-fill {p['pick']}: позиция уже закрыта")
                else:
                    self._log_event_conn(
                        conn,
                        f"order_{decision}",
                        f"{p['pick']} {p['title']}: {reason or decision}",
                        cid,
                    )
                    skipped += 1
                    events.append(f"{decision} {p['pick']}: {reason or decision}")

        for msg in notices:
            _ping(msg)
        return {"events": events, "placed": placed, "skipped": skipped}

    # ---------- Резолв и сводка ----------

    def settle_open_positions(self, now: float | None = None) -> int:
        """Закрывает позиции по исходу матча из pinnacle_clv.sqlite (с резервом CLOB)."""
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
        settled: list[tuple[dict, float | None]] = []
        for pos in opens:
            cid = str(pos["condition_id"])
            outcome = outcomes.get(cid)
            if outcome in ("0", "1"):
                settled.append((pos, 1.0 if str(outcome) == str(pos["side_idx"]) else 0.0))
                continue
            if outcome == "void":
                settled.append((pos, None))
                continue
            if cid not in resolutions:
                resolutions[cid] = _fetch_resolution(cid)
            res = resolutions.get(cid)
            if res and str(pos["token_id"]) in res:
                settled.append((pos, float(res[str(pos["token_id"])])))
        if not settled:
            return 0
        count = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for pos, payout in settled:
                cur = conn.execute(
                    "select * from positions where token_id = ? and status = 'open'", (pos["token_id"],)
                ).fetchone()
                if cur is None:
                    continue
                if payout is None:
                    proceeds = float(cur["stake"])
                    pnl = -float(cur["fee"] or 0.0)
                    close_px = float(cur["price"])
                    reason = "void"
                else:
                    won = payout >= 0.5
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
                    f"{cur['pick']} {cur['title']} "
                    f"{'WIN' if reason == 'resolved_win' else ('VOID' if reason == 'void' else 'LOSS')} "
                    f"{pnl:+.2f}$",
                    str(cur["condition_id"]),
                )
                count += 1
                notices.append(
                    f"[Реал Pinnacle] {cur['sport']} · {cur['title']} · {cur['pick']}: "
                    f"{'ВЫИГРЫШ' if reason == 'resolved_win' else ('ВОЗВРАТ' if reason == 'void' else 'ПРОИГРЫШ')} "
                    f"{pnl:+.2f} $"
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
                conn.execute("select coalesce(sum(pnl), 0) from positions where status = 'closed'").fetchone()[0]
                or 0.0
            )
            pending_orders = int(
                conn.execute("select count(*) from orders where decision = 'sending'").fetchone()[0] or 0
            )
            recent_orders = [
                dict(r) for r in conn.execute("select * from orders order by id desc limit 80").fetchall()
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
            "strategy": "pinnacle_live",
            "label": "Счёт 4 · Pinnacle CLV (реал)",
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
            "pendingOrders": pending_orders,
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "startedAt": started,
            "sourceTs": source_ts,
            "sourceAgeSec": source_age,
            "open": open_rows,
            "closed": closed,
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
    """Фоновый цикл реального Pinnacle CLV на кошельке Счёта 4 (_4)."""
    del resolve
    book = PinnacleLiveBook()
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "pinnacle_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, база %s, источник %s)",
            book.is_enabled(), configured_budget(), info.get("balance"), book.path, book.source_path,
        )
    except Exception:
        log.warning("pinnacle_live: не удалось прочитать баланс на старте", exc_info=True)

    try:
        await asyncio.to_thread(book.reconcile_orders)
        book.sync_healthy = True
    except Exception:
        log.warning("pinnacle_live: стартовый reconcile не удался", exc_info=True)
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
                changed = await asyncio.to_thread(book.reconcile_orders)
                book.sync_healthy = True
                if changed:
                    await asyncio.to_thread(book.refresh_wallet)
                    wallet_at = now
            except Exception:
                book.sync_healthy = False
                log.warning("pinnacle_live: ошибка reconcile_orders", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("pinnacle_live: refresh_wallet skipped")

        if now - settle_at >= SETTLE_INTERVAL_SEC:
            settle_at = now
            try:
                settled = await asyncio.to_thread(book.settle_open_positions, now)
                if settled:
                    log.info("pinnacle_live: закрыто по резолву позиций: %d", settled)
                    await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.warning("pinnacle_live: ошибка settle", exc_info=True)

        if now - equity_at >= EQUITY_INTERVAL_SEC:
            equity_at = now
            try:
                await asyncio.to_thread(book.record_equity)
            except Exception:
                log.info("pinnacle_live: запись equity не удалась")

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
                            log.warning(
                                "pinnacle_live: снимок pinnacle_clv.sqlite устарел на %.0f с, торговые шаги пропущены",
                                age,
                            )
                    else:
                        res = await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, ts)
                        if res.get("events"):
                            log.info(
                                "pinnacle_live: шаг снимка ts=%.0f placed=%d skipped=%d: %s",
                                ts, res.get("placed", 0), res.get("skipped", 0),
                                "; ".join(res["events"]),
                            )
            except Exception:
                log.warning("pinnacle_live: ошибка шага по снимку", exc_info=True)
