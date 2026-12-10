"""Реалистичный бумажный стол копирования корзины лидеров. Живые ордера не ставит.

Уроки momoney и пинга (~20 с поллинг + ~45 мс VPS):
- Вход BUY исполняется строго по живому CLOB ask в момент получения команды, а НЕ по старой цене лидера.
- Продажа SELL исполняется по живому CLOB bid.
- Защита от проскальзывания: если живой ask > цены лидера + 0,03 — команда пропускается (slippage_skip).
- Защита от бонд-фарма: покупки вне коридора 0,03–0,90 пропускаются (edge_price).
- Единый баланс 100 $ на корзину из нескольких OOS-лидеров с разбивкой PnL по каждому лидеру:
  мин. ставка 1 $, макс. 10 % оценки на один токен, макс. 30 % оценки на одного лидера.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

import httpx

START_CASH = 100.0
MIN_STAKE = 1.0
MAX_POS_SHARE = 0.10
MAX_LEADER_SHARE = 0.30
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
    "pos_cap": "лимит 10 % на позицию",
    "leader_cap": "лимит 30 % на лидера",
    "no_cash": "нет свободного доллара",
    "no_size": "нет размера ставки лидера",
    "closed": "закрыта по продаже лидера",
    "partial_closed": "частично закрыта по продаже",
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
                  token_id text primary key,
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
                  mark real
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
                  token_id text primary key,
                  leader_wallet text not null default '',
                  leader_usdc real not null default 0,
                  copied_usdc real not null default 0,
                  leader_shares real not null default 0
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
            ):
                if col not in sig_cols:
                    conn.execute(f"alter table signals add column {col} {ddl}")

            pos_cols = {r[1] for r in conn.execute("pragma table_info(positions)")}
            for col, ddl in (
                ("leader_wallet", "text not null default ''"),
                ("leader_name", "text not null default ''"),
            ):
                if col not in pos_cols:
                    conn.execute(f"alter table positions add column {col} {ddl}")

            fol_cols = {r[1] for r in conn.execute("pragma table_info(follows)")}
            if "leader_shares" not in fol_cols:
                conn.execute("alter table follows add column leader_shares real not null default 0")
            if "leader_wallet" not in fol_cols:
                conn.execute("alter table follows add column leader_wallet text not null default ''")

            now = _now()
            conn.execute(
                "insert or ignore into account (id, cash, started_at) values (1, ?, ?)",
                (START_CASH, now),
            )
            has_leaders = conn.execute("select count(*) from leaders").fetchone()[0]
            if has_leaders == 0:
                for item in DEFAULT_BASKET:
                    conn.execute(
                        "insert or ignore into leaders (wallet, slot, user_name, score, updated_at) values (?, ?, ?, ?, ?)",
                        (item["wallet"], item["slot"], item["userName"], item["score"], now),
                    )
            has_snaps = conn.execute("select count(*) from equity_snapshots").fetchone()[0]
            if has_snaps == 0:
                acc = conn.execute("select cash, started_at from account where id = 1").fetchone()
                conn.execute(
                    "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
                    (acc["started_at"], float(acc["cash"]), float(acc["cash"])),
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
                """insert into leaders (wallet, slot, user_name, score, updated_at)
                   values (?, ?, ?, ?, ?)
                   on conflict(wallet) do update set
                     slot = case when excluded.slot <> '' then excluded.slot else leaders.slot end,
                     user_name = case when excluded.user_name <> '' then excluded.user_name else leaders.user_name end,
                     score = coalesce(excluded.score, leaders.score),
                     updated_at = excluded.updated_at""",
                (wallet, slot, name or wallet[:10], score, _now()),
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

    def _equity(self, conn: sqlite3.Connection) -> tuple[float, float]:
        cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
        marked = 0.0
        for row in conn.execute("select shares, price, mark from positions where status = 'open'"):
            mark = row["mark"] if row["mark"] is not None else row["price"]
            marked += float(row["shares"]) * float(mark)
        return cash, cash + marked

    def _leader_open_stake(self, conn: sqlite3.Connection, leader_wallet: str) -> float:
        if not leader_wallet:
            return 0.0
        row = conn.execute(
            "select coalesce(sum(stake), 0) as s from positions where status = 'open' and leader_wallet = ?",
            (leader_wallet,),
        ).fetchone()
        return float(row["s"] or 0.0)

    def _remember(
        self,
        conn: sqlite3.Connection,
        token: str,
        leader_wallet: str,
        leader_usdc: float,
        copied_usdc: float,
        leader_shares: float,
    ) -> None:
        conn.execute(
            """insert into follows (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
               values (?, ?, ?, ?, ?)
               on conflict(token_id) do update set
                 leader_wallet = excluded.leader_wallet,
                 leader_usdc = excluded.leader_usdc,
                 copied_usdc = excluded.copied_usdc,
                 leader_shares = excluded.leader_shares""",
            (token, leader_wallet, leader_usdc, copied_usdc, leader_shares),
        )

    def _forget(self, conn: sqlite3.Connection, token: str) -> None:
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
    ) -> tuple[str, float | None, float | None]:
        row = conn.execute(
            "select leader_usdc, copied_usdc, leader_shares from follows where token_id = ?", (token,)
        ).fetchone()
        leader_usdc = float(row["leader_usdc"]) if row else 0.0
        copied = float(row["copied_usdc"]) if row else 0.0
        leader_shares = float(row["leader_shares"]) if row else 0.0
        leader_usdc += his
        leader_shares += his_shares

        cash, equity = self._equity(conn)
        open_row = conn.execute(
            "select status, shares, stake from positions where token_id = ?", (token,)
        ).fetchone()
        already_stake = float(open_row["stake"]) if (open_row is not None and open_row["status"] == "open") else 0.0

        # Лимит 10 % на один токен
        max_pos = _cents(max(MIN_STAKE, equity * MAX_POS_SHARE))
        room_pos = max(0.0, max_pos - already_stake)
        if room_pos + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "pos_cap", None, None

        # Лимит 30 % открытых ставок на одного лидера в корзине
        leader_used = self._leader_open_stake(conn, leader_wallet)
        max_leader = _cents(max(MIN_STAKE, equity * MAX_LEADER_SHARE))
        room_leader = max(0.0, max_leader - leader_used)
        if room_leader + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "leader_cap", None, None

        # В корзине из 4 лидеров пропорциональная доля масштабируется от выделенного веса лидера (MAX_LEADER_SHARE)
        leader_budget = equity * MAX_LEADER_SHARE
        pending = leader_usdc - copied
        desired = pending / portfolio * leader_budget if leader_budget > 0 else 0.0
        if desired + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "accum", None, None
        if cash + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "no_cash", None, None

        stake = _cents(min(desired, cash, room_pos, room_leader))
        if stake + 1e-9 < MIN_STAKE:
            self._remember(conn, token, leader_wallet, leader_usdc, copied, leader_shares)
            return "accum", None, None

        covered = min(pending, stake / leader_budget * portfolio) if leader_budget > 0 else pending
        self._remember(conn, token, leader_wallet, leader_usdc, copied + covered, leader_shares)
        shares = stake / fill_price
        conn.execute("update account set cash = cash - ? where id = 1", (stake,))
        if open_row is None:
            conn.execute(
                """insert into positions (
                     token_id, leader_wallet, leader_name, condition_id, title, outcome, event_slug,
                     shares, price, stake, opened_at, status, mark
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)""",
                (token, leader_wallet, leader_name, condition, title, outcome, event_slug, shares, fill_price, stake, _now(), fill_price),
            )
            kind, decision = "open", "opened"
        elif open_row["status"] != "open":
            conn.execute(
                """update positions
                   set leader_wallet = ?, leader_name = ?, condition_id = ?, title = ?, outcome = ?, event_slug = ?,
                       shares = ?, price = ?, stake = ?, opened_at = ?, status = 'open',
                       closed_at = null, close_price = null, pnl = null, close_reason = '', mark = ?
                   where token_id = ?""",
                (leader_wallet, leader_name, condition, title, outcome, event_slug, shares, fill_price, stake, _now(), fill_price, token),
            )
            kind, decision = "open", "opened"
        else:
            total_shares = float(open_row["shares"]) + shares
            total_stake = float(open_row["stake"]) + stake
            conn.execute(
                """update positions
                   set shares = ?, stake = ?, price = ?, condition_id = ?, title = ?, outcome = ?, event_slug = ?, mark = ?
                   where token_id = ? and status = 'open'""",
                (total_shares, total_stake, total_stake / total_shares, condition, title, outcome, event_slug, fill_price, token),
            )
            kind, decision = "add", "added"
        conn.execute(
            "insert into ledger (ts, kind, amount, token_id, note) values (?, ?, ?, ?, ?)",
            (_now(), kind, -stake, token, f"[{leader_name}] {title}"),
        )
        return decision, stake, shares

    def _sell_share(
        self,
        conn: sqlite3.Connection,
        token: str,
        leader_wallet: str,
        title: str,
        fill_price: float,
        his_shares: float | None,
    ) -> tuple[str, float | None, float | None]:
        row = conn.execute(
            "select * from positions where token_id = ? and status = 'open'", (token,)
        ).fetchone()
        if row is None:
            self._forget(conn, token)
            return "no_position", None, None

        follow = conn.execute(
            "select leader_usdc, copied_usdc, leader_shares from follows where token_id = ?", (token,)
        ).fetchone()
        leader_shares = float(follow["leader_shares"]) if follow else 0.0
        if his_shares is not None and his_shares > 0 and leader_shares > 1e-9:
            frac = min(1.0, his_shares / leader_shares)
        else:
            frac = 1.0

        shares = float(row["shares"])
        stake = float(row["stake"])
        rem_shares = shares * (1.0 - frac)
        if frac >= 0.95 or rem_shares * fill_price < 0.50:
            self._forget(conn, token)
            proceeds = shares * fill_price
            pnl = proceeds - stake
            conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update positions
                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = 'sell', mark = ?
                   where token_id = ?""",
                (_now(), fill_price, pnl, fill_price, token),
            )
            conn.execute(
                "insert into ledger (ts, kind, amount, token_id, note) values (?, 'sell', ?, ?, ?)",
                (_now(), proceeds, token, title),
            )
            return "closed", stake, shares

        sell_shares = shares * frac
        sell_stake = stake * frac
        proceeds = sell_shares * fill_price
        rem_stake = max(0.0, stake - sell_stake)
        conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
        conn.execute(
            """update positions
               set shares = ?, stake = ?, price = ?, mark = ?
               where token_id = ? and status = 'open'""",
            (rem_shares, rem_stake, rem_stake / rem_shares if rem_shares > 0 else fill_price, fill_price, token),
        )
        conn.execute(
            "insert into ledger (ts, kind, amount, token_id, note) values (?, 'partial_sell', ?, ?, ?)",
            (_now(), proceeds, token, f"часть {frac * 100:.0f}% · {title}"),
        )
        if follow is not None:
            keep = max(0.0, 1.0 - frac)
            self._remember(
                conn,
                token,
                leader_wallet,
                float(follow["leader_usdc"]) * keep,
                float(follow["copied_usdc"]) * keep,
                max(0.0, leader_shares - (his_shares or 0.0)),
            )
        return "partial_closed", sell_stake, sell_shares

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
                    decision, stake, shares = self._buy_share(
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
            decision, stake, shares = self._sell_share(conn, token, leader_wallet, title, exec_px, his_shares)
            reason = REASONS[decision]

        conn.execute(
            """insert into signals (
                 dedupe_key, wallet, leader_name, leader_slot, token_id, condition_id, side,
                 price, leader_price, fill_price, slippage, title, outcome,
                 event_slug, traded_at, decision, reason, stake, shares, created_at
               ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                key, leader_wallet, leader_name, leader_slot, token, condition, side,
                fill_price if fill_price is not None else leader_price,
                leader_price, fill_price, slippage, title, outcome,
                event_slug, traded_at, decision, reason, stake, shares, _now(),
            ),
        )
        return {
            "dedupeKey": key,
            "decision": decision,
            "reason": reason,
            "stake": stake,
            "shares": shares,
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
            row = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token_id,)
            ).fetchone()
            if row is None or not winning_token:
                return False
            won = winning_token == token_id
            close_price = 1.0 if won else 0.0
            proceeds = float(row["shares"]) * close_price
            pnl = proceeds - float(row["stake"])
            reason = "resolved_win" if won else "resolved_loss"
            conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update positions
                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                   where token_id = ?""",
                (_now(), close_price, pnl, reason, close_price, token_id),
            )
            conn.execute(
                "insert into ledger (ts, kind, amount, token_id, note) values (?, 'resolve', ?, ?, ?)",
                (_now(), proceeds, token_id, REASONS[reason]),
            )
            self._forget(conn, token_id)
            self._record_snapshot(conn)
            return True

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
                "select wallet, slot, user_name, score, updated_at from leaders order by slot, wallet"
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
            unr = value - float(item["stake"])
            item["value"] = round(value, 4)
            item["pnl"] = round(unr, 4)
            equity += value
            open_rows.append(item)
            lw = (item.get("leader_wallet") or "").lower()
            st = open_by_leader.setdefault(lw, {"cnt": 0, "stake": 0.0, "pnl": 0.0})
            st["cnt"] += 1
            st["stake"] += float(item["stake"])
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
        for lrow in leaders_rows:
            lw = lrow["wallet"].lower()
            op = open_by_leader.get(lw, {"cnt": 0, "stake": 0.0, "pnl": 0.0})
            cl = closed_by_leader.get(lw, {"cnt": 0, "wins": 0, "pnl": 0.0})
            sl = slip_by_w.get(lw)
            by_leader.append({
                "wallet": lw,
                "slot": lrow["slot"],
                "userName": lrow["user_name"] or lw[:10],
                "score": lrow["score"],
                "openCount": op["cnt"],
                "openStake": round(op["stake"], 2),
                "openPnl": round(op["pnl"], 2),
                "closedCount": cl["cnt"],
                "wins": cl["wins"],
                "closedPnl": round(cl["pnl"], 2),
                "totalPnl": round(op["pnl"] + cl["pnl"], 2),
                "signals": sig_counts_by_w.get(lw, 0),
                "avgSlipCents": round(sl[0] * 100, 2) if sl else None,
            })

        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": started, "equity": START_CASH}]
        curve.append({"observed_at": _now(), "equity": round(equity, 2)})

        primary = by_leader[0] if by_leader else DEFAULT_BASKET[0]
        return {
            "cash": round(cash, 4),
            "equity": round(equity, 4),
            "stake": MIN_STAKE,
            "maxPosShare": MAX_POS_SHARE,
            "maxLeaderShare": MAX_LEADER_SHARE,
            "maxSlippage": MAX_SLIPPAGE,
            "buyMaxPx": BUY_MAX_PX,
            "start": START_CASH,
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
    assert state["cash"] == 100 and state["start"] == 100
    assert len(state["leaders"]) == 4

    w1 = DEFAULT_BASKET[0]["wallet"]
    w2 = DEFAULT_BASKET[1]["wallet"]

    def cmd(**extra):
        base = {
            "wallet": w1, "leaderSlot": "paper-1", "leaderName": "AI Arena", "leaderScore": 84.8,
            "tokenId": "tok1", "conditionId": "c1", "side": "BUY", "price": 0.50,
            "title": "Will Google be #1 AI?", "outcome": "Yes",
            "portfolioUsdc": 3000, "usdcSize": 200, "size": 400,
        }
        base.update(extra)
        return base

    # 1. Исполнение строго по живому CLOB ask (+1¢ слиппедж, допустим <= 3¢)
    r1 = book.apply([cmd(dedupeKey="k1")], quotes={"tok1": {"bid": 0.49, "ask": 0.51}}, require_live_quote=True)[0]
    assert r1["decision"] == "opened" and abs(r1["fillPrice"] - 0.51) < 1e-9
    assert abs(r1["slippage"] - 0.01) < 1e-6

    # 2. Защита от проскальзывания > 3¢
    r_slip = book.apply([cmd(dedupeKey="k_slip", tokenId="tok2")], quotes={"tok2": {"bid": 0.53, "ask": 0.55}}, require_live_quote=True)[0]
    assert r_slip["decision"] == "slippage_skip"

    # 3. Защита от бонд-фарма (> 0.90)
    r_bond = book.apply([cmd(dedupeKey="k_bond", tokenId="tok3", price=0.92)], quotes={"tok3": {"bid": 0.91, "ask": 0.93}}, require_live_quote=True)[0]
    assert r_bond["decision"] == "edge_price"

    # 4. Отсутствие котировки при require_live_quote=True
    r_nq = book.apply([cmd(dedupeKey="k_nq", tokenId="tok4")], quotes={}, require_live_quote=True)[0]
    assert r_nq["decision"] == "no_quote"

    # 5. Продажа по живому bid (частичная и полная)
    r_sell = book.apply(
        [cmd(dedupeKey="s1", side="SELL", price=0.70, size=200, usdcSize=140)],
        quotes={"tok1": {"bid": 0.68, "ask": 0.70}},
        require_live_quote=True,
    )[0]
    assert r_sell["decision"] == "partial_closed" and abs(r_sell["fillPrice"] - 0.68) < 1e-9

    # 6. Второй лидер в той же корзине + лимит 10% на токен
    eq_before = book.summary()["equity"]
    r_w2 = book.apply(
        [cmd(dedupeKey="w2_big", wallet=w2, leaderSlot="paper-2", leaderName="Weather", tokenId="tok_w2", usdcSize=2500, size=5000)],
        quotes={"tok_w2": {"bid": 0.49, "ask": 0.50}},
        require_live_quote=True,
    )[0]
    assert r_w2["decision"] == "opened" and abs(r_w2["stake"] - _cents(eq_before * MAX_POS_SHARE)) < 0.02

    s = book.summary()
    assert s["avgSlippageCents"] is not None
    assert any(l["wallet"] == w1 and l["openCount"] == 1 for l in s["leaders"])
    assert any(l["wallet"] == w2 and l["openCount"] == 1 for l in s["leaders"])


if __name__ == "__main__":
    _self_check()
    print("copytrade ok")
