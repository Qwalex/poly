"""Реалистичный бумажный стол копирования корзины лидеров. Живые ордера не ставит.

Уроки momoney и пинга (~20 с поллинг + ~45 мс VPS):
- Вход BUY исполняется строго по живому CLOB ask в момент получения команды, а НЕ по старой цене лидера.
- Продажа SELL исполняется по живому CLOB bid.
- Защита от проскальзывания: если живой ask > цены лидера + 0,03 — команда пропускается (slippage_skip).
- Защита от бонд-фарма: покупки вне коридора 0,03–0,90 пропускаются (edge_price).
- Единый баланс 100 $ на корзину из нескольких OOS-лидеров с разбивкой PnL по каждому лидеру:
  мин. ставка 1 $, макс. 10 % оценки на один токен, макс. 20 % оценки на одного лидера, макс. 2 позиции / 15 % на одно событие.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

import httpx

try:
    from app.perf_metrics import compute_perf
    from app.poly_fees import calc_taker_fee, estimate_taker_fee_rate
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import calc_taker_fee, estimate_taker_fee_rate

DEFAULT_LEADER_BUDGET = 50.0
# Индивидуальные стартовые бюджеты по широте стратегии (30-дневный анализ Postgres):
# $100 — широкие/высокочастотные (>= 3 рынков/день или частые доборы); $50 — точечные (1–3 рынка/день).
LEADER_BUDGETS: dict[str, float] = {
    "0x65f7226a82e093e5115e47ec2f4f7e733cd28b98": 100.0,  # paper-2: City Weather (52.6 мкт/д)
    "0x0787a58e205a70320db638113fe8da18c8800ca3": 100.0,  # paper-5: melonmanm (15.4 мкт/д)
    "0x1ee9a5fc09665909c0cce297c581703bfbb9197f": 100.0,  # paper-12: vinii (13.5 мкт/д)
    "0x6e1cff963c1947552e597a52beb572d543eb4707": 100.0,  # paper-6: ChileCongo (7.0 мкт/д)
    "0x0cb10c40b0776e9ee8cef970af85724654dda76c": 100.0,  # paper-7: Quarrelsome-Branch (4.5 мкт/д)
    "0x853c37a959a5791b849e3f3225c7f5963746bd03": 100.0,  # paper-9: WarriorPooh (3.4 мкт/д)
    "0x66c1a6fe836ff555ca32848646acedbbe93bfa3f": 100.0,  # paper-3: QuantDeLaFugazi (3.2 мкт/д)
    "0x12d6cccfc7470a3f4bafc53599a4779cbf2cf2a8": 100.0,  # paper-13: classified (2663 доборов/30д)
    "0x5415c298dde8c84f4ba726d36b411df6e9a72a6e": 50.0,   # paper-10: -Dominus- (2.7 мкт/д)
    "0xa2770432a5e6bd24c347c976b0d815db1f2c1182": 50.0,   # paper-1: AI Arena (2.0 мкт/д)
    "0xcb59c3db857bae4b9dd41385b152c5d607aee21d": 50.0,   # paper-11: lakemichigan (1.8 мкт/д)
    "0x92839e2d4f467ae41dc141913585afad1d474277": 50.0,   # paper-4: wangyou1288 (1.6 мкт/д)
    "0x40cfb29411d29f4fa0908f2a121297042cccd21d": 50.0,   # paper-8: whig (1.5 мкт/д)
}


def leader_default_budget(wallet: str) -> float:
    return float(LEADER_BUDGETS.get((wallet or "").strip().lower(), DEFAULT_LEADER_BUDGET))


START_CASH = 100.0
MIN_STAKE = 1.0
MIN_LIMIT_SHARES = 5.0
MAX_POS_SHARE = 0.35
MAX_LEADER_SHARE = 1.00
MAX_EVENT_POSITIONS = 2
MAX_EVENT_SHARE = 0.50
DECIDED_LOW = 0.03
DECIDED_HIGH = 0.97
BUY_MIN_PX = 0.03
BUY_MAX_PX = 0.90
MAX_SLIPPAGE = 0.03
CLOB_BASE = "https://clob.polymarket.com"

DEFAULT_BASKET = [
    {"slot": "paper-1", "wallet": "0xa2770432a5e6bd24c347c976b0d815db1f2c1182", "userName": "0xA2770432 (AI Arena)", "score": 84.8},
    {"slot": "paper-2", "wallet": "0x65f7226a82e093e5115e47ec2f4f7e733cd28b98", "userName": "0x65f7226a (City Weather)", "score": 67.4},
    {"slot": "paper-3", "wallet": "0x66c1a6fe836ff555ca32848646acedbbe93bfa3f", "userName": "QuantDeLaFugazi", "score": 72.4},
    {"slot": "paper-4", "wallet": "0x92839e2d4f467ae41dc141913585afad1d474277", "userName": "wangyou1288", "score": 70.8},
]

REASONS = {
    "opened": "открыта доля по CLOB ask",
    "added": "добор доли по CLOB ask",
    "accum": "доля лидера ещё меньше 1 $",
    "pos_cap": "лимит 35 % на позицию",
    "leader_cap": "лимит на лидера",
    "event_cap": "лимит позиций на одно событие",
    "no_cash": "нет свободного доллара",
    "no_size": "нет размера ставки лидера",
    "closed": "закрыта по продаже лидера",
    "partial_closed": "частично закрыта по продаже",
    "min_sell_skip": "продажа меньше 1 $ и 5 акций (CLOB минимум)",
    "no_position": "своей позиции нет",
    "combo": "комбо пропущено",
    "hft_skip": "5m/15m HFT пропущено",
    "edge_price": "цена вне коридора 0,03–0,90",
    "slippage_skip": "слиппедж > 3 ¢ относительно лидера",
    "no_quote": "нет живой котировки в стакане CLOB",
    "bad_price": "цена вне (0, 1)",
    "no_token": "нет токена",
    "bad_side": "сторона не BUY/SELL",
    "resolved_win": "рынок решён в нашу сторону",
    "resolved_loss": "рынок решён против нас",
    "meta": "обновлён профиль лидера",
}

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


def _cents(value: float) -> float:
    return int(value * 100 + 1e-6) / 100


def _positive(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number <= 0:
        return None
    return number


def db_path() -> Path:
    raw = (os.environ.get("COPY_DB") or "").strip()
    if raw:
        return Path(raw)
    volume = Path("/app/data")
    if volume.is_dir():
        return volume / "copytrade.sqlite"
    return Path("data") / "copytrade.sqlite"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _price(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number <= 0 or number >= 1:
        return None
    return number


def _is_hft_market(event_slug: str, title: str) -> bool:
    s = f"{event_slug} {title}".lower()
    return "-updown-5m-" in s or "-updown-15m-" in s


def fetch_clob_quotes(tokens: list[str], timeout: float = 5.0) -> dict[str, dict]:
    """Читает лучшие живые bid/ask из CLOB /prices (BUY -> bid, SELL -> ask)."""
    uniq = list(dict.fromkeys(str(t).strip() for t in tokens if t))
    if not uniq:
        return {}
    quotes: dict[str, dict] = {}
    with httpx.Client(timeout=timeout, trust_env=False) as http:
        for i in range(0, len(uniq), 80):
            body = []
            for tok in uniq[i : i + 80]:
                body.append({"token_id": tok, "side": "BUY"})
                body.append({"token_id": tok, "side": "SELL"})
            try:
                r = http.post(f"{CLOB_BASE}/prices", json=body)
                if r.status_code != 200:
                    continue
                for tok, sides in r.json().items():
                    if not isinstance(sides, dict):
                        continue
                    quotes[tok] = {
                        "bid": _price(sides.get("BUY")),
                        "ask": _price(sides.get("SELL")),
                    }
            except Exception:
                continue
    return quotes


class CopyBook:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly and self.path.exists():
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=15)
        else:
            conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout=10000")
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("pragma journal_mode=wal")
            conn.execute("pragma synchronous=normal")
            conn.executescript(
                """
                create table if not exists account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
                );
                create table if not exists meta (
                  key text primary key,
                  value text not null default '',
                  updated_at text not null
                );
                create table if not exists leaders (
                  wallet text primary key,
                  slot text not null default '',
                  user_name text not null default '',
                  score real,
                  updated_at text not null
                );
                create table if not exists signals (
                  dedupe_key text primary key,
                  wallet text not null default '',
                  leader_name text not null default '',
                  leader_slot text not null default '',
                  token_id text not null default '',
                  condition_id text not null default '',
                  side text not null default '',
                  price real,
                  leader_price real,
                  fill_price real,
                  slippage real,
                  title text not null default '',
                  outcome text not null default '',
                  event_slug text not null default '',
                  traded_at text not null default '',
                  decision text not null,
                  reason text not null default '',
                  stake real,
                  shares real,
                  created_at text not null
                );
                create table if not exists positions (
                  token_id text not null,
                  leader_wallet text not null default '',
                  leader_name text not null default '',
                  condition_id text not null default '',
                  title text not null default '',
                  outcome text not null default '',
                  event_slug text not null default '',
                  shares real not null,
                  price real not null,
                  stake real not null,
                  opened_at text not null,
                  status text not null,
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text not null default '',
                  mark real,
                  primary key (token_id, leader_wallet)
                );
                create table if not exists ledger (
                  id integer primary key autoincrement,
                  ts text not null,
                  kind text not null,
                  amount real not null,
                  token_id text not null default '',
                  note text not null default ''
                );
                create table if not exists follows (
                  token_id text not null,
                  leader_wallet text not null default '',
                  leader_usdc real not null default 0,
                  copied_usdc real not null default 0,
                  leader_shares real not null default 0,
                  primary key (token_id, leader_wallet)
                );
                create table if not exists equity_snapshots (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null
                );
                """
            )
            # Безопасные миграции старой схемы copytrade.sqlite
            sig_cols = {r[1] for r in conn.execute("pragma table_info(signals)")}
            for col, ddl in (
                ("leader_name", "text not null default ''"),
                ("leader_slot", "text not null default ''"),
                ("leader_price", "real"),
                ("fill_price", "real"),
                ("slippage", "real"),
                ("fee", "real not null default 0"),
            ):
                if col not in sig_cols:
                    conn.execute(f"alter table signals add column {col} {ddl}")

            pos_cols = {r[1] for r in conn.execute("pragma table_info(positions)")}
            for col, ddl in (
                ("leader_wallet", "text not null default ''"),
                ("leader_name", "text not null default ''"),
                ("fee", "real not null default 0"),
                ("condition_id", "text not null default ''"),
                ("title", "text not null default ''"),
                ("outcome", "text not null default ''"),
                ("event_slug", "text not null default ''"),
                ("close_reason", "text not null default ''"),
                ("closed_at", "text"),
                ("close_price", "real"),
                ("pnl", "real"),
            ):
                if col not in pos_cols:
                    conn.execute(f"alter table positions add column {col} {ddl}")
            # Ключ позиции — пара (лидер, токен): чужой лидер не должен доливать или закрывать нашу позицию.
            pos_pk = [
                r[1]
                for r in sorted(conn.execute("pragma table_info(positions)").fetchall(), key=lambda r: r[5])
                if int(r[5] or 0) > 0
            ]
            if pos_pk != ["token_id", "leader_wallet"]:
                conn.executescript(
                    """
                    create table positions_v2 (
                      token_id text not null,
                      leader_wallet text not null default '',
                      leader_name text not null default '',
                      condition_id text not null default '',
                      title text not null default '',
                      outcome text not null default '',
                      event_slug text not null default '',
                      shares real not null,
                      price real not null,
                      stake real not null,
                      opened_at text not null,
                      status text not null,
                      closed_at text,
                      close_price real,
                      pnl real,
                      close_reason text not null default '',
                      mark real,
                      fee real not null default 0,
                      primary key (token_id, leader_wallet)
                    );
                    insert into positions_v2 (
                      token_id, leader_wallet, leader_name, condition_id, title, outcome, event_slug,
                      shares, price, stake, opened_at, status, closed_at, close_price, pnl, close_reason, mark, fee
                    )
                    select token_id, lower(leader_wallet), leader_name, condition_id, title, outcome, event_slug,
                           shares, price, stake, opened_at, status, closed_at, close_price, pnl, close_reason, mark, fee
                    from positions;
                    drop table positions;
                    alter table positions_v2 rename to positions;
                    """
                )

            fol_cols = {r[1] for r in conn.execute("pragma table_info(follows)")}
            if "leader_shares" not in fol_cols:
                conn.execute("alter table follows add column leader_shares real not null default 0")
            if "leader_wallet" not in fol_cols:
                conn.execute("alter table follows add column leader_wallet text not null default ''")
            fol_pk = [
                r[1]
                for r in sorted(conn.execute("pragma table_info(follows)").fetchall(), key=lambda r: r[5])
                if int(r[5] or 0) > 0
            ]
            if fol_pk != ["token_id", "leader_wallet"]:
                conn.executescript(
                    """
                    create table follows_v2 (
                      token_id text not null,
                      leader_wallet text not null default '',
                      leader_usdc real not null default 0,
                      copied_usdc real not null default 0,
                      leader_shares real not null default 0,
                      primary key (token_id, leader_wallet)
                    );
                    insert or ignore into follows_v2 (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
                    select token_id, lower(leader_wallet), leader_usdc, copied_usdc, leader_shares from follows;
                    drop table follows;
                    alter table follows_v2 rename to follows;
                    """
                )

            ldr_cols = {r[1] for r in conn.execute("pragma table_info(leaders)")}
            if "budget" not in ldr_cols:
                conn.execute("alter table leaders add column budget real not null default 50.0")
            for w_addr, b_val in LEADER_BUDGETS.items():
                conn.execute("update leaders set budget = ? where lower(wallet) = ?", (b_val, w_addr))

            now = _now()
            has_leaders = conn.execute("select count(*) from leaders").fetchone()[0]
            if has_leaders == 0:
                for item in DEFAULT_BASKET:
                    conn.execute(
                        "insert or ignore into leaders (wallet, slot, user_name, score, budget, updated_at) values (?, ?, ?, ?, ?, ?)",
                        (item["wallet"], item["slot"], item["userName"], item["score"], leader_default_budget(item["wallet"]), now),
                    )
            total_budget = float(conn.execute("select coalesce(sum(budget), ?) from leaders", (START_CASH,)).fetchone()[0] or START_CASH)
            conn.execute(
                "insert or ignore into account (id, cash, started_at) values (1, ?, ?)",
                (total_budget, now),
            )
            has_snaps = conn.execute("select count(*) from equity_snapshots").fetchone()[0]
            if has_snaps == 0:
                acc = conn.execute("select cash, started_at from account where id = 1").fetchone()
                conn.execute(
                    "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
                    (acc["started_at"], total_budget, total_budget),
                )

    def _record_snapshot(self, conn: sqlite3.Connection) -> None:
        cash, equity = self._equity(conn)
        conn.execute(
            "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
            (_now(), round(cash, 4), round(equity, 4)),
        )

    def _update_leader(self, conn: sqlite3.Connection, command: dict) -> tuple[str, str]:
        wallet = str(command.get("wallet") or "").strip().lower()
        name = str(command.get("leaderName") or command.get("leader_name") or "").strip()
        slot = str(command.get("leaderSlot") or command.get("leader_slot") or "").strip()
        score_raw = command.get("leaderScore") if command.get("leaderScore") is not None else command.get("leader_score")
        score = None
        if score_raw is not None:
            try:
                score = round(float(score_raw), 1)
            except (TypeError, ValueError):
                score = None
        if wallet:
            conn.execute(
                """insert into leaders (wallet, slot, user_name, score, budget, updated_at)
                   values (?, ?, ?, ?, ?, ?)
                   on conflict(wallet) do update set
                     slot = case when excluded.slot <> '' then excluded.slot else leaders.slot end,
                     user_name = case when excluded.user_name <> '' then excluded.user_name else leaders.user_name end,
                     score = coalesce(excluded.score, leaders.score),
                     updated_at = excluded.updated_at""",
                (wallet, slot, name or wallet[:10], score, leader_default_budget(wallet), _now()),
            )
        return wallet, name or wallet[:10]

    def apply(self, commands: list[dict], quotes: dict[str, dict] | None = None, require_live_quote: bool = False) -> list[dict]:
        results = []
        changed = False
        with self._lock, self._connect() as conn:
            for command in commands:
                res = self._one(conn, command, quotes=quotes, require_live_quote=require_live_quote)
                if res.get("decision") in ("opened", "added", "closed", "partial_closed") and not res.get("duplicate"):
                    changed = True
                results.append(res)
            if changed:
                self._record_snapshot(conn)
        return results

    def _leader_account(self, conn: sqlite3.Connection, leader_wallet: str) -> tuple[float, float, float, float]:
        """Независимый баланс одного лидера: (budget, leader_cash, leader_equity, open_cost)."""
        lw = (leader_wallet or "").strip().lower()
        row = conn.execute("select budget from leaders where lower(wallet) = ?", (lw,)).fetchone()
        budget = float(row["budget"]) if row and row["budget"] is not None else leader_default_budget(lw)
        cl = conn.execute(
            "select coalesce(sum(pnl), 0) as p from positions where status = 'closed' and lower(leader_wallet) = ?",
            (lw,),
        ).fetchone()
        closed_pnl = float(cl["p"] or 0.0)
        open_cost = 0.0
        open_val = 0.0
        for r in conn.execute(
            "select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open' and lower(leader_wallet) = ?",
            (lw,),
        ):
            open_cost += float(r["stake"]) + float(r["fee"])
            mk = r["mark"] if r["mark"] is not None else r["price"]
            open_val += float(r["shares"]) * float(mk)
        # Кэш лидера может уйти в минус (убыток больше бюджета при открытых позициях):
        # equity тогда равна только оценочной стоимости открытых позиций, без «фантомного» кэша.
        leader_cash = budget + closed_pnl - open_cost
        leader_equity = max(0.0, leader_cash + open_val)
        return budget, leader_cash, leader_equity, open_cost

    def _equity(self, conn: sqlite3.Connection) -> tuple[float, float]:
        total_budget = float(conn.execute("select coalesce(sum(budget), ?) from leaders", (START_CASH,)).fetchone()[0] or START_CASH)
        closed_pnl = float(conn.execute("select coalesce(sum(pnl), 0) from positions where status = 'closed'").fetchone()[0] or 0.0)
        open_cost = 0.0
        marked = 0.0
        for row in conn.execute("select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"):
            open_cost += float(row["stake"]) + float(row["fee"])
            mark = row["mark"] if row["mark"] is not None else row["price"]
            marked += float(row["shares"]) * float(mark)
        cash = total_budget + closed_pnl - open_cost
        return max(0.0, cash), max(0.0, cash + marked)

    def _leader_open_stake(self, conn: sqlite3.Connection, leader_wallet: str) -> float:
        if not leader_wallet:
            return 0.0
        row = conn.execute(
            "select coalesce(sum(stake), 0) as s from positions where status = 'open' and leader_wallet = ?",
            (leader_wallet,),
        ).fetchone()
        return float(row["s"] or 0.0)

    def _event_open_stats(self, conn: sqlite3.Connection, leader_wallet: str, event_slug: str, exclude_token: str = "") -> tuple[int, float]:
        if not event_slug:
            return 0, 0.0
        rows = conn.execute(
            """select stake, shares, price, mark
               from positions
               where status = 'open' and leader_wallet = ? and event_slug = ? and token_id <> ?""",
            (leader_wallet, event_slug, exclude_token),
        ).fetchall()
        cnt = 0
        active_stake = 0.0
        for row in rows:
            mk = row["mark"]
            if mk is not None and (float(mk) <= DECIDED_LOW or float(mk) >= DECIDED_HIGH):
                continue
            cnt += 1
            cur_px = float(mk) if mk is not None else float(row["price"])
            active_stake += min(float(row["stake"]), float(row["shares"]) * cur_px)
        return cnt, active_stake

    def _remember(
        self,
        conn: sqlite3.Connection,
        token: str,
        leader_wallet: str,
        leader_usdc: float,
        copied_usdc: float,
        leader_shares: float,
    ) -> None:
        lw = (leader_wallet or "").strip().lower()
        conn.execute(
            """insert into follows (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
               values (?, ?, ?, ?, ?)
               on conflict(token_id, leader_wallet) do update set
                 leader_usdc = excluded.leader_usdc,
                 copied_usdc = excluded.copied_usdc,
                 leader_shares = excluded.leader_shares""",
            (token, lw, leader_usdc, copied_usdc, leader_shares),
        )

    def _forget(self, conn: sqlite3.Connection, token: str, leader_wallet: str = "") -> None:
        lw = (leader_wallet or "").strip().lower()
        if lw:
            conn.execute("delete from follows where token_id = ? and lower(leader_wallet) = ?", (token, lw))
        else:
            conn.execute("delete from follows where token_id = ?", (token,))

    def _buy_share(
        self,
        conn: sqlite3.Connection,
        leader_wallet: str,
        leader_name: str,
        token: str,
        condition: str,
        title: str,
        outcome: str,
        event_slug: str,
        fill_price: float,
        portfolio: float,
        his: float,
        his_shares: float,
        fee_rate: float = 0.0,
    ) -> tuple[str, float | None, float | None, float]:
        lw = (leader_wallet or "").strip().lower()
        row = conn.execute(
            "select leader_usdc, copied_usdc, leader_shares from follows where token_id = ? and lower(leader_wallet) = ?",
            (token, lw),
        ).fetchone()
        leader_usdc = float(row["leader_usdc"]) if row else 0.0
        copied = float(row["copied_usdc"]) if row else 0.0
        leader_shares = float(row["leader_shares"]) if row else 0.0
        leader_usdc += his
        leader_shares += his_shares

        budget, leader_cash, leader_equity, _leader_open_cost = self._leader_account(conn, lw)
        open_row = conn.execute(
            "select status, shares, stake, coalesce(fee, 0) as fee from positions where token_id = ? and lower(leader_wallet) = ?",
            (token, lw),
        ).fetchone()
        is_open = open_row is not None and open_row["status"] == "open"
        already_stake = float(open_row["stake"]) if is_open else 0.0

        # Лимит 15 % собственного бюджета лидера на один токен
        max_pos = _cents(max(MIN_STAKE, leader_equity * MAX_POS_SHARE))
        room_pos = max(0.0, max_pos - already_stake)
        if room_pos + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "pos_cap", None, None, 0.0

        # Свободный кэш этого лидера (не пересекается с бюджетами других лидеров)
        cash = leader_cash
        room_leader = leader_cash

        # Лимит концентрации на одно событие (event_slug), чтобы не скупать 8 страйков одного события
        room_event = room_pos
        if event_slug:
            ev_other_cnt, ev_other_stake = self._event_open_stats(conn, leader_wallet, event_slug, exclude_token=token)
            if not is_open and ev_other_cnt >= MAX_EVENT_POSITIONS:
                self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
                return "event_cap", None, None, 0.0
            max_event = _cents(max(MIN_STAKE, leader_equity * MAX_EVENT_SHARE))
            room_event = max(0.0, max_event - (ev_other_stake + already_stake))
            if room_event + 1e-9 < MIN_STAKE:
                self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
                return "event_cap", None, None, 0.0

        # Пропорциональная доля масштабируется от собственного баланса лидера ($50 или $100)
        leader_budget = leader_equity
        pending = leader_usdc - copied
        desired = pending / portfolio * leader_budget if leader_budget > 0 else 0.0
        if desired + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "accum", None, None, 0.0
        if cash + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "no_cash", None, None, 0.0

        stake = _cents(min(desired, cash, room_pos, room_leader, room_event))
        if stake + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "accum", None, None, 0.0

        fee = calc_taker_fee(stake, fill_price, fee_rate)
        if stake + fee > cash + 1e-9:
            denom = 1.0 + fee_rate * (1.0 - fill_price)
            stake = _cents(cash / denom) if denom > 0 else _cents(cash)
            if stake + 1e-9 < MIN_STAKE:
                self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
                return "no_cash", None, None, 0.0
            fee = calc_taker_fee(stake, fill_price, fee_rate)

        covered = min(pending, stake / leader_budget * portfolio) if leader_budget > 0 else pending
        self._remember(conn, token, leader_wallet, leader_usdc, copied + covered, leader_shares)
        shares = stake / fill_price
        total_outlay = stake + fee
        conn.execute("update account set cash = cash - ? where id = 1", (total_outlay,))
        if open_row is None:
            conn.execute(
                """insert into positions (
                     token_id, leader_wallet, leader_name, condition_id, title, outcome, event_slug,
                     shares, price, stake, fee, opened_at, status, mark
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)""",
                (token, lw, leader_name, condition, title, outcome, event_slug, shares, fill_price, stake, fee, _now(), fill_price),
            )
            kind, decision = "open", "opened"
        elif open_row["status"] != "open":
            conn.execute(
                """update positions
                   set leader_name = ?, condition_id = ?, title = ?, outcome = ?, event_slug = ?,
                       shares = ?, price = ?, stake = ?, fee = ?, opened_at = ?, status = 'open',
                       closed_at = null, close_price = null, pnl = null, close_reason = '', mark = ?
                   where token_id = ? and lower(leader_wallet) = ?""",
                (leader_name, condition, title, outcome, event_slug, shares, fill_price, stake, fee, _now(), fill_price, token, lw),
            )
            kind, decision = "open", "opened"
        else:
            total_shares = float(open_row["shares"]) + shares
            total_stake = float(open_row["stake"]) + stake
            total_fee = float(open_row["fee"] or 0.0) + fee
            conn.execute(
                """update positions
                   set shares = ?, stake = ?, fee = ?, price = ?, condition_id = ?, title = ?, outcome = ?, event_slug = ?, mark = ?
                   where token_id = ? and lower(leader_wallet) = ? and status = 'open'""",
                (total_shares, total_stake, total_fee, total_stake / total_shares, condition, title, outcome, event_slug, fill_price, token, lw),
            )
            kind, decision = "add", "added"
        conn.execute(
            "insert into ledger (ts, kind, amount, token_id, note) values (?, ?, ?, ?, ?)",
            (_now(), kind, -total_outlay, token, f"[{leader_name}] {title}" + (f" (fee {fee:.3f}$)" if fee > 0 else "")),
        )
        return decision, stake, shares, fee

    def _sell_share(
        self,
        conn: sqlite3.Connection,
        token: str,
        leader_wallet: str,
        title: str,
        fill_price: float,
        his_shares: float | None,
        fee_rate: float = 0.0,
    ) -> tuple[str, float | None, float | None, float]:
        lw = (leader_wallet or "").strip().lower()
        row = conn.execute(
            "select * from positions where token_id = ? and lower(leader_wallet) = ? and status = 'open'",
            (token, lw),
        ).fetchone()
        if row is None:
            self._forget(conn, token, lw)
            return "no_position", None, None, 0.0

        follow = conn.execute(
            "select leader_usdc, copied_usdc, leader_shares from follows where token_id = ? and lower(leader_wallet) = ?",
            (token, lw),
        ).fetchone()
        leader_shares = float(follow["leader_shares"]) if follow else 0.0
        if his_shares is not None and his_shares > 0 and leader_shares > 1e-9:
            frac = min(1.0, his_shares / leader_shares)
        else:
            frac = 1.0

        shares = float(row["shares"])
        stake = float(row["stake"])
        entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
        rem_shares = shares * (1.0 - frac)
        is_full = frac >= 0.95 or rem_shares * fill_price < 0.50
        sell_shares = shares if is_full else shares * frac
        gross_proceeds = sell_shares * fill_price

        # Реальный минимум Polymarket CLOB на продажу: либо >= 5 акций, либо >= $1 рыночный notional
        if sell_shares + 1e-9 < MIN_LIMIT_SHARES and gross_proceeds + 1e-9 < MIN_STAKE:
            return "min_sell_skip", None, None, 0.0

        sell_fee = calc_taker_fee(gross_proceeds, fill_price, fee_rate)
        net_proceeds = max(0.0, gross_proceeds - sell_fee)

        if is_full:
            self._forget(conn, token, lw)
            pnl = net_proceeds - stake - entry_fee
            conn.execute("update account set cash = cash + ? where id = 1", (net_proceeds,))
            conn.execute(
                """update positions
                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, fee = ?, close_reason = 'sell', mark = ?
                   where token_id = ? and lower(leader_wallet) = ?""",
                (_now(), fill_price, pnl, entry_fee + sell_fee, fill_price, token, lw),
            )
            conn.execute(
                "insert into ledger (ts, kind, amount, token_id, note) values (?, 'sell', ?, ?, ?)",
                (_now(), net_proceeds, token, title),
            )
            return "closed", stake, shares, sell_fee

        sell_stake = stake * frac
        rem_stake = max(0.0, stake - sell_stake)
        rem_fee = max(0.0, entry_fee * (1.0 - frac))
        conn.execute("update account set cash = cash + ? where id = 1", (net_proceeds,))
        conn.execute(
            """update positions
               set shares = ?, stake = ?, fee = ?, price = ?, mark = ?
               where token_id = ? and lower(leader_wallet) = ? and status = 'open'""",
            (rem_shares, rem_stake, rem_fee, rem_stake / rem_shares if rem_shares > 0 else fill_price, fill_price, token, lw),
        )
        conn.execute(
            "insert into ledger (ts, kind, amount, token_id, note) values (?, 'partial_sell', ?, ?, ?)",
            (_now(), net_proceeds, token, f"часть {frac * 100:.0f}% · {title}"),
        )
        if follow is not None:
            keep = max(0.0, 1.0 - frac)
            self._remember(
                conn,
                token,
                lw,
                float(follow["leader_usdc"]) * keep,
                float(follow["copied_usdc"]) * keep,
                max(0.0, leader_shares - (his_shares or 0.0)),
            )
        return "partial_closed", sell_stake, sell_shares, sell_fee

    def _one(
        self,
        conn: sqlite3.Connection,
        command: dict,
        quotes: dict[str, dict] | None = None,
        require_live_quote: bool = False,
    ) -> dict:
        side = str(command.get("side") or "").upper()
        leader_wallet, leader_name = self._update_leader(conn, command)
        leader_slot = str(command.get("leaderSlot") or command.get("leader_slot") or "").strip()
        if side == "META":
            return {"dedupeKey": str(command.get("dedupeKey") or ""), "decision": "meta", "reason": REASONS["meta"]}

        key = str(command.get("dedupeKey") or command.get("dedupe_key") or "").strip()
        if not key:
            return {"dedupeKey": "", "decision": "no_token", "reason": REASONS["no_token"]}
        existing = conn.execute("select decision, reason from signals where dedupe_key = ?", (key,)).fetchone()
        if existing:
            return {"dedupeKey": key, "decision": existing["decision"], "reason": existing["reason"], "duplicate": True}

        token = str(command.get("tokenId") or command.get("token_id") or "").strip()
        condition = str(command.get("conditionId") or command.get("condition_id") or "").strip()
        leader_price = _price(command.get("price"))
        title = str(command.get("title") or "")[:240]
        outcome = str(command.get("outcome") or "")[:80]
        event_slug = str(command.get("eventSlug") or command.get("event_slug") or "")[:180]
        traded_at = str(command.get("tradedAt") or command.get("traded_at") or "")
        combo = bool(command.get("isCombo") or command.get("is_combo"))

        # Реальная цена исполнения из живого стакана CLOB (с учётом задержки 20с + пинга VPS)
        q = (quotes or {}).get(token) if quotes is not None else None
        fill_price: float | None = None
        slippage: float | None = None
        if side == "BUY":
            if q and q.get("ask") is not None:
                fill_price = _price(q.get("ask"))
            elif not require_live_quote:
                fill_price = leader_price
        elif side == "SELL":
            if q and q.get("bid") is not None:
                fill_price = _price(q.get("bid"))
            else:
                fill_price = leader_price
        if fill_price is not None and leader_price is not None:
            slippage = round(fill_price - leader_price, 4)

        decision = "opened"
        reason = REASONS["opened"]
        stake = None
        shares = None
        fee = 0.0
        fee_rate = estimate_taker_fee_rate(event_slug, title, q)

        if combo:
            decision, reason = "combo", REASONS["combo"]
        elif _is_hft_market(event_slug, title):
            decision, reason = "hft_skip", REASONS["hft_skip"]
        elif not token:
            decision, reason = "no_token", REASONS["no_token"]
        elif leader_price is None:
            decision, reason = "bad_price", REASONS["bad_price"]
        elif side not in ("BUY", "SELL"):
            decision, reason = "bad_side", REASONS["bad_side"]
        elif side == "BUY":
            if fill_price is None:
                decision, reason = "no_quote", REASONS["no_quote"]
            elif fill_price < BUY_MIN_PX - 1e-9 or fill_price > BUY_MAX_PX + 1e-9:
                decision, reason = "edge_price", REASONS["edge_price"]
            elif slippage is not None and slippage > MAX_SLIPPAGE + 1e-9:
                decision, reason = "slippage_skip", f"слиппедж +{slippage * 100:.1f}¢ > {MAX_SLIPPAGE * 100:.0f}¢"
            else:
                portfolio = _positive(
                    command.get("portfolioUsdc") if command.get("portfolioUsdc") is not None else command.get("portfolio_usdc")
                )
                his = _positive(
                    command.get("usdcSize") if command.get("usdcSize") is not None else command.get("usdc_size")
                )
                his_shares = _positive(command.get("size"))
                if portfolio is None or his is None:
                    decision, reason = "no_size", REASONS["no_size"]
                else:
                    decision, stake, shares, fee = self._buy_share(
                        conn,
                        leader_wallet,
                        leader_name,
                        token,
                        condition,
                        title,
                        outcome,
                        event_slug,
                        fill_price,
                        portfolio,
                        his,
                        his_shares if his_shares is not None else (his / leader_price),
                        fee_rate=fee_rate,
                    )
                    reason = REASONS[decision]
        else:
            exec_px = fill_price if fill_price is not None else leader_price
            his_shares = _positive(command.get("size"))
            if his_shares is None:
                his_usd = _positive(
                    command.get("usdcSize") if command.get("usdcSize") is not None else command.get("usdc_size")
                )
                if his_usd is not None:
                    his_shares = his_usd / leader_price
            decision, stake, shares, fee = self._sell_share(
                conn, token, leader_wallet, title, exec_px, his_shares, fee_rate=fee_rate
            )
            reason = REASONS[decision]

        conn.execute(
            """insert into signals (
                 dedupe_key, wallet, leader_name, leader_slot, token_id, condition_id, side,
                 price, leader_price, fill_price, slippage, fee, title, outcome,
                 event_slug, traded_at, decision, reason, stake, shares, created_at
               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                key, leader_wallet, leader_name, leader_slot, token, condition, side,
                fill_price if fill_price is not None else leader_price,
                leader_price, fill_price, slippage, fee, title, outcome,
                event_slug, traded_at, decision, reason, stake, shares, _now(),
            ),
        )
        return {
            "dedupeKey": key,
            "decision": decision,
            "reason": reason,
            "stake": stake,
            "shares": shares,
            "fee": fee,
            "fillPrice": fill_price,
            "slippage": slippage,
        }

    def mark(self, mids: dict[str, float]) -> None:
        if not mids:
            return
        with self._lock, self._connect() as conn:
            updated = 0
            for token, mid in mids.items():
                try:
                    value = float(mid)
                except (TypeError, ValueError):
                    continue
                if not (0 < value < 1):
                    continue
                cur = conn.execute(
                    "update positions set mark = ? where token_id = ? and status = 'open'",
                    (value, token),
                )
                updated += cur.rowcount
            if updated > 0:
                self._record_snapshot(conn)

    def settle(self, token_id: str, winning_token: str) -> bool:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token_id,)
            ).fetchall()
            if not rows or not winning_token:
                return False
            won = winning_token == token_id
            close_price = 1.0 if won else 0.0
            reason = "resolved_win" if won else "resolved_loss"
            now = _now()
            settled = False
            for row in rows:
                proceeds = float(row["shares"]) * close_price
                entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
                pnl = proceeds - float(row["stake"]) - entry_fee
                lw = (row["leader_wallet"] or "").strip().lower()
                conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                       where token_id = ? and leader_wallet = ?""",
                    (now, close_price, pnl, reason, close_price, token_id, lw),
                )
                conn.execute(
                    "insert into ledger (ts, kind, amount, token_id, note) values (?, 'resolve', ?, ?, ?)",
                    (now, proceeds, token_id, REASONS[reason]),
                )
                self._forget(conn, token_id, lw)
                settled = True
            if settled:
                self._record_snapshot(conn)
            return settled

    def open_positions(self) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            rows = conn.execute(
                "select * from positions where status = 'open' order by opened_at"
            ).fetchall()
        return [dict(row) for row in rows]

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            acc = conn.execute("select cash, started_at from account where id = 1").fetchone()
            cash = float(acc["cash"])
            started = acc["started_at"]
            leaders_rows = conn.execute(
                "select wallet, slot, user_name, score, budget, updated_at from leaders order by slot, wallet"
            ).fetchall()
            opened = conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()
            closed_all = conn.execute(
                "select * from positions where status = 'closed' order by closed_at desc"
            ).fetchall()
            recent = conn.execute(
                "select * from signals order by created_at desc limit 50"
            ).fetchall()
            counts = {
                row["decision"]: row["n"]
                for row in conn.execute("select decision, count(*) as n from signals group by decision")
            }
            slip_rows = conn.execute(
                "select wallet, avg(slippage) as avg_slip, count(*) as n from signals where side = 'BUY' and slippage is not null group by wallet"
            ).fetchall()
            sig_counts_by_w = {
                r["wallet"]: int(r["n"])
                for r in conn.execute("select wallet, count(*) as n from signals group by wallet")
            }
            first_sig_by_w = {
                r["wallet"].lower(): r["first_at"]
                for r in conn.execute("select wallet, min(created_at) as first_at from signals group by wallet")
                if r["wallet"] and r["first_at"]
            }
            first_pos_by_w = {
                r["leader_wallet"].lower(): r["first_at"]
                for r in conn.execute("select leader_wallet, min(opened_at) as first_at from positions group by leader_wallet")
                if r["leader_wallet"] and r["first_at"]
            }
            snaps = conn.execute(
                "select observed_at, equity from equity_snapshots order by id asc"
            ).fetchall()

        equity = cash
        open_rows = []
        open_by_leader: dict[str, dict] = {}
        for row in opened:
            item = dict(row)
            mark = item["mark"] if item["mark"] is not None else item["price"]
            value = float(item["shares"]) * float(mark)
            pos_fee = float(item.get("fee") or 0.0)
            unr = value - float(item["stake"]) - pos_fee
            item["value"] = round(value, 4)
            item["pnl"] = round(unr, 4)
            equity += value
            open_rows.append(item)
            lw = (item.get("leader_wallet") or "").lower()
            st = open_by_leader.setdefault(lw, {"cnt": 0, "stake": 0.0, "cost": 0.0, "val": 0.0, "pnl": 0.0})
            st["cnt"] += 1
            st["stake"] += float(item["stake"])
            st["cost"] += float(item["stake"]) + pos_fee
            st["val"] += value
            st["pnl"] += unr

        closed_by_leader: dict[str, dict] = {}
        closed_pnl_total = 0.0
        for row in closed_all:
            p = float(row["pnl"] or 0.0)
            closed_pnl_total += p
            lw = (row["leader_wallet"] or "").lower()
            st = closed_by_leader.setdefault(lw, {"cnt": 0, "wins": 0, "pnl": 0.0})
            st["cnt"] += 1
            if p > 0:
                st["wins"] += 1
            st["pnl"] += p

        slip_by_w = {r["wallet"].lower(): (float(r["avg_slip"]), int(r["n"])) for r in slip_rows}
        all_slips = [float(r["avg_slip"]) * int(r["n"]) for r in slip_rows]
        all_slip_n = sum(int(r["n"]) for r in slip_rows)
        avg_slip_cents = round((sum(all_slips) / all_slip_n) * 100, 2) if all_slip_n > 0 else None

        by_leader = []
        total_start = 0.0
        total_cash = 0.0
        total_equity = 0.0
        for lrow in leaders_rows:
            lw = lrow["wallet"].lower()
            budget = float(lrow["budget"] if lrow["budget"] is not None else leader_default_budget(lw))
            op = open_by_leader.get(lw, {"cnt": 0, "stake": 0.0, "cost": 0.0, "val": 0.0, "pnl": 0.0})
            cl = closed_by_leader.get(lw, {"cnt": 0, "wins": 0, "pnl": 0.0})
            sl = slip_by_w.get(lw)
            tot_pnl = op["pnl"] + cl["pnl"]
            # Кэш без обрезки снизу: отрицательный кэш — долг лидера, он не должен превращаться в плюс.
            l_cash = budget + cl["pnl"] - op["cost"]
            l_equity = max(0.0, l_cash + op["val"])
            total_start += budget
            total_cash += l_cash
            total_equity += l_equity
            cands = [ts for ts in (first_pos_by_w.get(lw), first_sig_by_w.get(lw)) if ts]
            leader_started = min(cands) if cands else started
            by_leader.append({
                "wallet": lw,
                "slot": lrow["slot"],
                "userName": lrow["user_name"] or lw[:10],
                "score": lrow["score"],
                "budget": round(budget, 2),
                "alloc": round(budget, 2),
                "cash": round(l_cash, 2),
                "equity": round(l_equity, 2),
                "openCount": op["cnt"],
                "openStake": round(op["stake"], 2),
                "openPnl": round(op["pnl"], 2),
                "closedCount": cl["cnt"],
                "wins": cl["wins"],
                "closedPnl": round(cl["pnl"], 2),
                "totalPnl": round(tot_pnl, 2),
                "signals": sig_counts_by_w.get(lw, 0),
                "avgSlipCents": round(sl[0] * 100, 2) if sl else None,
                "perf": compute_perf(budget, tot_pnl, leader_started),
            })

        if total_start <= 0.0:
            total_start = START_CASH
            total_cash = cash
            total_equity = equity

        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": started, "equity": round(total_start, 2)}]
        curve.append({"observed_at": _now(), "equity": round(total_equity, 2)})

        primary = by_leader[0] if by_leader else DEFAULT_BASKET[0]
        return {
            "cash": round(total_cash, 4),
            "equity": round(total_equity, 4),
            "feesPaid": round(sum(float(r["fee"] or 0.0) for r in list(opened) + list(closed_all)), 4),
            "stake": MIN_STAKE,
            "maxPosShare": MAX_POS_SHARE,
            "maxLeaderShare": MAX_LEADER_SHARE,
            "maxSlippage": MAX_SLIPPAGE,
            "buyMaxPx": BUY_MAX_PX,
            "start": round(total_start, 2),
            "perf": compute_perf(total_start, total_equity - total_start, started),
            "leader": {
                "wallet": primary["wallet"],
                "userName": primary["userName"],
                "score": primary["score"],
            },
            "leaders": by_leader,
            "avgSlippageCents": avg_slip_cents,
            "open": open_rows,
            "closed": [dict(row) for row in closed_all[:30]],
            "recent": [dict(row) for row in recent],
            "counts": counts,
            "closedPnlShown": round(closed_pnl_total, 4),
            "signals": sum(counts.values()),
            "openedCount": counts.get("opened", 0) + counts.get("added", 0),
            "curve": curve,
        }


def _self_check() -> None:
    import tempfile

    folder = Path(tempfile.mkdtemp())
    book = CopyBook(folder / "copy.sqlite")
    state = book.summary()
    expected_start = sum(leader_default_budget(item["wallet"]) for item in DEFAULT_BASKET)
    assert state["cash"] == expected_start and state["start"] == expected_start
    assert len(state["leaders"]) == 4

    w1 = DEFAULT_BASKET[0]["wallet"]
    w2 = DEFAULT_BASKET[1]["wallet"]

    def cmd(**extra):
        base = {
            "wallet": w1, "leaderSlot": "paper-1", "leaderName": "AI Arena", "leaderScore": 84.8,
            "tokenId": "tok1", "conditionId": "c1", "side": "BUY", "price": 0.50,
            "title": "Will Google be #1 AI?", "outcome": "Yes", "eventSlug": "ai-arena-1",
            "portfolioUsdc": 3000, "usdcSize": 200, "size": 400,
        }
        base.update(extra)
        return base

    # 1. Исполнение строго по живому CLOB ask (+1¢ слиппедж, допустим <= 3¢) + учёт taker fee
    r1 = book.apply([cmd(dedupeKey="k1")], quotes={"tok1": {"bid": 0.49, "ask": 0.51}}, require_live_quote=True)[0]
    assert r1["decision"] == "opened" and abs(r1["fillPrice"] - 0.51) < 1e-9
    assert abs(r1["slippage"] - 0.01) < 1e-6
    assert r1["fee"] > 0

    # 2. Защита от проскальзывания > 3¢
    r_slip = book.apply([cmd(dedupeKey="k_slip", tokenId="tok2")], quotes={"tok2": {"bid": 0.53, "ask": 0.55}}, require_live_quote=True)[0]
    assert r_slip["decision"] == "slippage_skip"

    # 3. Защита от бонд-фарма (> 0.90)
    r_bond = book.apply([cmd(dedupeKey="k_bond", tokenId="tok3", price=0.92)], quotes={"tok3": {"bid": 0.91, "ask": 0.93}}, require_live_quote=True)[0]
    assert r_bond["decision"] == "edge_price"

    # 4. Отсутствие котировки при require_live_quote=True
    r_nq = book.apply([cmd(dedupeKey="k_nq", tokenId="tok4")], quotes={}, require_live_quote=True)[0]
    assert r_nq["decision"] == "no_quote"

    # 5. Продажа по живому bid: слишком мелкая (< 5 акций и < $1) -> min_sell_skip; нормальная -> partial_closed
    r_small_sell = book.apply(
        [cmd(dedupeKey="s1_small", side="SELL", price=0.70, size=50, usdcSize=35)],
        quotes={"tok1": {"bid": 0.68, "ask": 0.70}},
        require_live_quote=True,
    )[0]
    assert r_small_sell["decision"] == "min_sell_skip"
    book.apply(
        [cmd(dedupeKey="k1_add", usdcSize=600, size=1200)],
        quotes={"tok1": {"bid": 0.49, "ask": 0.51}},
        require_live_quote=True,
    )
    r_sell = book.apply(
        [cmd(dedupeKey="s1", side="SELL", price=0.70, size=800, usdcSize=560)],
        quotes={"tok1": {"bid": 0.68, "ask": 0.70}},
        require_live_quote=True,
    )[0]
    assert r_sell["decision"] == "partial_closed" and abs(r_sell["fillPrice"] - 0.68) < 1e-9

    # 6. Второй лидер имеет собственный независимый бюджет ($100) + лимит MAX_POS_SHARE на токен
    w2_budget = leader_default_budget(w2)
    r_w2 = book.apply(
        [cmd(dedupeKey="w2_big", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_w2", eventSlug="ornn-h200-dec", title="Ornn H200 rental price", usdcSize=2500, size=5000)],
        quotes={"tok_w2": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    assert r_w2["decision"] == "opened" and abs(r_w2["stake"] - _cents(w2_budget * MAX_POS_SHARE)) < 0.02
    assert r_w2["fee"] == 0.0  # Ornn GPU -> zero_fees

    # 7. Лимит концентрации по event_slug (не более MAX_EVENT_POSITIONS открытых токенов на одно событие)
    r_ev1 = book.apply(
        [cmd(dedupeKey="ev1", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_ev1", eventSlug="ev-same", usdcSize=300, size=600)],
        quotes={"tok_ev1": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    r_ev2 = book.apply(
        [cmd(dedupeKey="ev2", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_ev2", eventSlug="ev-same", usdcSize=300, size=600)],
        quotes={"tok_ev2": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    r_ev3 = book.apply(
        [cmd(dedupeKey="ev3", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_ev3", eventSlug="ev-same", usdcSize=300, size=600)],
        quotes={"tok_ev3": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    assert r_ev1["decision"] == "opened" and r_ev2["decision"] == "opened" and r_ev3["decision"] == "event_cap"

    # 8. Завершённая, но ещё не зарезолвленная карта (mark <= 0.03) не режет event_cap следующей карты
    with book._lock, book._connect() as conn:
        conn.execute("update positions set mark = 0.01 where token_id = 'tok_ev1'")
    r_ev4 = book.apply(
        [cmd(dedupeKey="ev4", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_ev4", eventSlug="ev-same", usdcSize=600, size=1200)],
        quotes={"tok_ev4": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    assert r_ev4["decision"] == "opened"

    # 9. Разные лидеры на одном токене: позиции независимы, чужой SELL не трогает нашу позицию
    book.apply(
        [cmd(dedupeKey="w2_same_tok", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok1", price=0.50, usdcSize=300, size=600)],
        quotes={"tok1": {"bid": 0.49, "ask": 0.51}},
        require_live_quote=True,
    )
    with book._lock, book._connect() as conn:
        p1 = conn.execute("select shares, stake from positions where token_id = 'tok1' and lower(leader_wallet) = ? and status = 'open'", (w1.lower(),)).fetchone()
        p2 = conn.execute("select shares, stake from positions where token_id = 'tok1' and lower(leader_wallet) = ? and status = 'open'", (w2.lower(),)).fetchone()
    assert p1 is not None and p2 is not None and p1["shares"] != p2["shares"]
    r_w2_sell = book.apply(
        [cmd(dedupeKey="w2_sell_tok1", wallet=w2, leaderSlot="paper-2", leaderName="Weather", side="SELL", price=0.68, size=1000, usdcSize=680)],
        quotes={"tok1": {"bid": 0.68, "ask": 0.70}},
        require_live_quote=True,
    )[0]
    assert r_w2_sell["decision"] == "closed"
    with book._lock, book._connect() as conn:
        p1_after = conn.execute("select shares, status from positions where token_id = 'tok1' and lower(leader_wallet) = ? and status = 'open'", (w1.lower(),)).fetchone()
        p2_after = conn.execute("select status from positions where token_id = 'tok1' and lower(leader_wallet) = ?", (w2.lower(),)).fetchone()
    assert p1_after is not None and p1_after["shares"] == p1["shares"]
    assert p2_after is not None and p2_after["status"] == "closed"

    s = book.summary()
    assert s["avgSlippageCents"] is not None
    assert any(l["wallet"] == w1 and l["openCount"] == 1 for l in s["leaders"])
    assert any(l["wallet"] == w2 and l["openCount"] == 4 for l in s["leaders"])

    # 10. Отрицательный кэш лидера не превращается в «фантомный» плюс equity.
    folder_neg = Path(tempfile.mkdtemp())
    book_neg = CopyBook(folder_neg / "copy.sqlite")
    with book_neg._lock, book_neg._connect() as conn:
        conn.execute(
            """insert into positions (
                 token_id, leader_wallet, leader_name, condition_id, title, outcome, event_slug,
                 shares, price, stake, fee, opened_at, status, closed_at, close_price, pnl, close_reason, mark
               ) values ('tok_loss', ?, 'AI Arena', 'c-loss', 'Loss market', 'Yes', 'ev-loss',
                         10.0, 0.5, 5.0, 0.0, '2026-12-12T00:00:00+00:00', 'closed',
                         '2026-12-12T01:00:00+00:00', 0.0, -70.0, 'resolved_loss', 0.0)""",
            (w1.lower(),),
        )
        conn.execute(
            """insert into positions (
                 token_id, leader_wallet, leader_name, condition_id, title, outcome, event_slug,
                 shares, price, stake, fee, opened_at, status, mark
               ) values ('tok_open_neg', ?, 'AI Arena', 'c-open-neg', 'Open market', 'No', 'ev-open-neg',
                         20.0, 0.5, 10.0, 0.0, '2026-12-12T02:00:00+00:00', 'open', 0.5)""",
            (w1.lower(),),
        )
    neg = book_neg.summary()
    w1_neg = next(l for l in neg["leaders"] if l["wallet"] == w1.lower())
    assert abs(w1_neg["cash"] - (-30.0)) < 1e-9, w1_neg
    assert abs(w1_neg["equity"] - 0.0) < 1e-9, w1_neg
    # Суммарная equity: бюджеты прочих лидеров (250) + 0 у w1; PnL = -50, а не -40.
    assert abs(neg["equity"] - 250.0) < 1e-6, neg
    assert abs(neg["perf"]["pnl"] - (-50.0)) < 1e-6, neg
    assert abs(neg["closedPnlShown"] - (-70.0)) < 1e-6
    # Вход при отрицательном кэше лидера запрещён (equity 0 → доля 0 → accum, либо no_cash).
    r_neg_buy = book_neg.apply(
        [cmd(dedupeKey="neg-buy", wallet=w1, leaderSlot="paper-1", leaderName="AI Arena",
             tokenId="tok_neg_new", eventSlug="ev-neg-new", usdcSize=100.0, size=200.0)],
        quotes={"tok_neg_new": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    assert r_neg_buy["decision"] in ("accum", "no_cash"), r_neg_buy
    with book_neg._connect(readonly=True) as conn:
        assert conn.execute("select count(*) from positions where token_id = 'tok_neg_new'").fetchone()[0] == 0


if __name__ == "__main__":
    _self_check()
    print("copytrade ok")
