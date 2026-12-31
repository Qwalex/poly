"""Бумажная стратегия по матчевым футбольным рынкам Polymarket «Will X win on <дата>?».

Отдельная база data/match_paper.sqlite, старт $100. Живые ордера НЕ ставит, чужие книги не трогает.
Правило: матч из события soccer-ключа (2 рынка «win on» + ничья). Когда до старта матча осталось
≤ 24 ч, покупаем «фаворита» в коридоре цены (по ask) [0.55, 0.65): сторону Yes/No с большей ценой.
Одна ставка на матч, тейкер с комиссией из feeSchedule (обычно 0.03–0.05), стейк ~2% equity
(не меньше $1 и 5 шаров).

ВАЖНО (проверка 2/3 → 1/3 на 784 матчах 2025-09..2026-12, data/match_history.sqlite):
коридор 0.55–0.65 за 24 ч даёт win 59.2%, train ROI −3.8%, test ROI −3.7% (t=−0.49) —
на полной выборке эджа нет. Положительный результат ЧМ-2026 (fifwc: n=41, ROI +19.4%) —
один турнир, не переносится. Книга ведётся как ЭКСПЕРИМЕНТАЛЬНАЯ, для сбора live-данных.

Команды:
  python -m app.match_paper once
  python -m app.match_paper status
  python -m app.match_paper --self-check
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import sqlite3
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    from app.perf_metrics import compute_perf
    from app.poly_fees import calc_taker_fee
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import calc_taker_fee

log = logging.getLogger("match_paper")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"

START_CASH = 100.0
BAND_LO = 0.55
BAND_HI = 0.65
ENTRY_WINDOW_SEC = 24 * 3600      # вход возможен только в последние 24 ч до старта матча
PREFILTER_SEC = 48 * 3600         # события дальше 48 ч не держим в скане
MIN_SHARES = 5.0
MIN_STAKE = 1.0
STAKE_PCT = 0.02
DEFAULT_FEE = 0.05
POLL_INTERVAL = 120.0
RESOLVE_EVERY = 300.0
MIN_CONFIRM = 30
HTTP_TIMEOUT = 15.0
CLOB_HALF_SPREAD = 0.005

SCHEMA_SQL = """
create table if not exists paper_account (
  id integer primary key check (id = 1),
  cash real not null,
  started_at text not null
);
create table if not exists matches (
  event_slug text primary key,
  title text not null,
  end_ts integer not null,
  status text not null default 'active',
  updated_at text not null
);
create table if not exists market_pairs (
  event_slug text not null,
  team text not null,
  question text not null,
  condition_id text not null,
  yes_token text not null,
  no_token text not null,
  fee_rate real not null default 0.05,
  primary key (event_slug, condition_id)
);
create table if not exists paper_bets (
  condition_id text primary key,
  event_slug text not null,
  title text not null,
  team text not null,
  side text not null,
  entry_ask real not null,
  entry_bid real,
  mark real,
  min_bid real,
  stake real not null,
  shares real not null,
  fee real not null default 0,
  fee_rate real not null default 0.05,
  opened_at text not null,
  status text not null default 'open',
  closed_at text,
  payout real,
  pnl real,
  close_reason text not null default ''
);
create index if not exists mp_bets_status_idx on paper_bets(status, closed_at);
create table if not exists scans (
  id integer primary key autoincrement,
  ts integer not null,
  events integer not null default 0,
  in_window integer not null default 0,
  entered integer not null default 0
);
create table if not exists equity_snapshots (
  id integer primary key autoincrement,
  observed_at text not null,
  cash real not null,
  equity real not null
);
create table if not exists meta (
  key text primary key,
  value text not null,
  updated_at text not null
);
"""


def db_path() -> Path:
    raw = (os.environ.get("MATCH_PAPER_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "match_paper.sqlite"
    return ROOT / "data" / "match_paper.sqlite"


def _now_iso(now: float | None = None) -> str:
    return datetime.fromtimestamp(now if now is not None else time.time(), timezone.utc).isoformat(timespec="seconds")


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


def _as_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            out = json.loads(value)
        except ValueError:
            return []
        return out if isinstance(out, list) else []
    return []


def _iso_ts(value: str | None) -> int | None:
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def connect(path: Path | None = None, readonly: bool = False) -> sqlite3.Connection:
    p = Path(path) if path is not None else db_path()
    if readonly:
        conn = sqlite3.connect(f"file:{p.resolve().as_posix()}?mode=ro", uri=True, timeout=15)
    else:
        p.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(p, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=10000")
    if not readonly:
        conn.execute("pragma journal_mode=wal")
        conn.execute("pragma synchronous=normal")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)
    now = _now_iso()
    conn.execute("insert or ignore into paper_account (id, cash, started_at) values (1, ?, ?)", (START_CASH, now))
    if conn.execute("select count(*) from equity_snapshots").fetchone()[0] == 0:
        conn.execute(
            "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
            (now, START_CASH, START_CASH),
        )


def set_meta(conn: sqlite3.Connection, key: str, value: str, now_iso: str) -> None:
    conn.execute(
        "insert into meta(key, value, updated_at) values (?, ?, ?) "
        "on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at",
        (key, value, now_iso),
    )


def get_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("select value from meta where key = ?", (key,)).fetchone()
    return None if row is None else str(row["value"])


def parse_match_event(ev: dict[str, Any], now: float) -> dict[str, Any] | None:
    """Событие-матч: 3 рынка (2 «win on» + ничья). Исход вычисляется из outcomePrices."""
    if not isinstance(ev, dict):
        return None
    markets = ev.get("markets") or []
    if len(markets) != 3:
        return None
    win = [m for m in markets if " win on " in str(m.get("question") or "").lower()]
    draw = [m for m in markets if " end in a draw" in str(m.get("question") or "").lower()]
    if len(win) != 2 or len(draw) != 1:
        return None
    end_ts = _iso_ts(ev.get("endDate"))
    if end_ts is None or end_ts < now:
        return None
    if end_ts - now > PREFILTER_SEC:
        return None
    teams = []
    for m in win:
        prices = _as_list(m.get("outcomePrices"))
        if len(prices) != 2:
            return None
        yes_p = _finite(prices[0])
        if yes_p is None:
            return None
        tokens = _as_list(m.get("clobTokenIds"))
        if len(tokens) != 2:
            return None
        q = str(m.get("question") or "")
        team = q[len("Will "):].split(" win on ")[0].strip() if q.startswith("Will ") else q
        fee = _finite((m.get("feeSchedule") or {}).get("rate"))
        closed = bool(m.get("closed"))
        outcome_yes = None
        if closed:
            outcome_yes = yes_p >= 0.99
        teams.append({
            "team": team,
            "question": q,
            "condition_id": str(m.get("conditionId") or ""),
            "yes_token": str(tokens[0]),
            "no_token": str(tokens[1]),
            "fee_rate": fee if fee is not None else DEFAULT_FEE,
            "closed": closed,
            "outcome_yes": outcome_yes,
        })
    if not all(t["condition_id"] for t in teams):
        return None
    return {
        "event_slug": str(ev.get("slug") or ""),
        "title": str(ev.get("title") or ev.get("slug") or ""),
        "end_ts": end_ts,
        "closed": bool(ev.get("closed")),
        "markets": teams,
    }


def fetch_active_match_events(http: httpx.Client, now: float, max_pages: int = 12) -> list[dict[str, Any]]:
    """Активные матчевые события: keyset по soccer (startDate desc) -> фильтр окна ≤ 48 ч."""
    out: dict[str, dict[str, Any]] = {}
    cursor: str | None = None
    for _page in range(max_pages):
        params: dict[str, Any] = {
            "tag_slug": "soccer", "closed": "false", "limit": 100,
            "order": "startDate", "ascending": "false",
        }
        if cursor:
            params["after_cursor"] = cursor
        try:
            r = http.get(f"{GAMMA_BASE}/events/keyset", params=params, timeout=HTTP_TIMEOUT)
        except Exception as exc:
            log.warning("gamma keyset: %s", exc)
            break
        if r.status_code != 200:
            log.warning("gamma keyset -> %s", r.status_code)
            break
        data = r.json()
        events = data.get("events") or []
        stop = False
        for ev in events:
            parsed = parse_match_event(ev, now)
            if parsed is not None:
                out[parsed["event_slug"]] = parsed
            elif _iso_ts(ev.get("endDate")) is not None and _iso_ts(ev.get("endDate")) < now:
                continue
        cursor = data.get("next_cursor")
        if stop or not events or not cursor:
            break
    return list(out.values())


def fetch_event(http: httpx.Client, slug: str) -> dict[str, Any] | None:
    try:
        r = http.get(f"{GAMMA_BASE}/events", params={"slug": slug}, timeout=HTTP_TIMEOUT)
    except Exception as exc:
        log.warning("gamma event %s: %s", slug, exc)
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
    except Exception:
        return None
    return data[0] if isinstance(data, list) and data and isinstance(data[0], dict) else None


def fetch_quotes(http: httpx.Client, tokens: list[str]) -> dict[str, dict[str, float | None]]:
    quotes: dict[str, dict[str, float | None]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 80):
        chunk = uniq[i:i + 80]
        body = []
        for tok in chunk:
            body.append({"token_id": tok, "side": "BUY"})
            body.append({"token_id": tok, "side": "SELL"})
        try:
            r = http.post(f"{CLOB_BASE}/prices", json=body, timeout=HTTP_TIMEOUT)
        except Exception as exc:
            log.warning("clob prices: %s", exc)
            continue
        if r.status_code != 200:
            log.warning("clob prices -> %s", r.status_code)
            continue
        try:
            data = r.json()
        except Exception:
            continue
        if isinstance(data, dict):
            for tok, sides in data.items():
                if isinstance(sides, dict):
                    quotes[str(tok)] = {"bid": _finite(sides.get("BUY")), "ask": _finite(sides.get("SELL"))}
    return quotes


def clob_winner(http: httpx.Client, condition_id: str) -> bool | None:
    """Исход рынка Yes/No: True — Yes выиграл, False — No, None — ещё не решён."""
    try:
        r = http.get(f"{CLOB_BASE}/markets/{condition_id}", timeout=HTTP_TIMEOUT)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
    except Exception:
        return None
    for tok in data.get("tokens") or []:
        if tok.get("winner"):
            outcome = str(tok.get("outcome") or "").lower()
            if outcome == "yes":
                return True
            if outcome == "no":
                return False
    return None


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


def _stake_for(equity: float, cash: float, ask: float) -> float | None:
    min_for_shares = _cents(MIN_SHARES * ask + 1e-9)
    need = max(MIN_STAKE, _cents(equity * STAKE_PCT), min_for_shares)
    if cash + 1e-9 < need:
        return None
    return need


def _balances(conn: sqlite3.Connection) -> tuple[float, float]:
    row = conn.execute("select cash from paper_account where id = 1").fetchone()
    cash = float(row["cash"]) if row is not None else START_CASH
    marked = 0.0
    for r in conn.execute("select shares, entry_ask, mark from paper_bets where status = 'open'"):
        mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_ask"])
        marked += float(r["shares"]) * mk
    return cash, cash + marked


def _record_equity(conn: sqlite3.Connection, now: float) -> None:
    cash, eq = _balances(conn)
    conn.execute(
        "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
        (_now_iso(now), round(cash, 4), round(eq, 4)),
    )


def evaluate(conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        """select pnl, stake, fee from paper_bets
           where status = 'closed' and pnl is not null and stake > 0
           order by coalesce(closed_at, '') asc"""
    ).fetchall()
    rets = [float(r["pnl"]) / max(float(r["stake"]) + float(r["fee"]), 1e-9) for r in rows]
    n = len(rets)
    cut = (2 * n) // 3

    def _stats(part: list[float]) -> dict[str, Any]:
        m = len(part)
        if m == 0:
            return {"n": 0, "wins": 0, "roi": None, "roi_lo": None}
        mean = sum(part) / m
        half = 1.96 * math.sqrt(sum((x - mean) ** 2 for x in part) / (m - 1) / m) if m > 1 else float("inf")
        return {
            "n": m,
            "wins": sum(1 for x in part if x > 0),
            "roi": round(mean, 4),
            "roi_lo": round(mean - half, 4) if m > 1 else None,
        }

    train = _stats(rets[:cut])
    test = _stats(rets[cut:])
    confirmed = bool(
        train["n"] >= 1 and (train["roi"] or 0) > 0
        and test["n"] >= MIN_CONFIRM and test["roi_lo"] is not None and test["roi_lo"] > 0
    )
    return {
        "total_bets": n,
        "all": _stats(rets),
        "train": train,
        "test": test,
        "min_confirm": MIN_CONFIRM,
        "confirmed": confirmed,
        "status": "ПОДТВЕРЖДЕНА" if confirmed else "ЭКСПЕРИМЕНТАЛЬНАЯ",
    }


def _close_bet(conn: sqlite3.Connection, bet: sqlite3.Row, won: bool, now_iso: str) -> None:
    payout = float(bet["shares"]) if won else 0.0
    pnl = payout - float(bet["stake"]) - float(bet["fee"])
    conn.execute("update paper_account set cash = cash + ? where id = 1", (payout,))
    conn.execute(
        """update paper_bets
           set status = 'closed', closed_at = ?, payout = ?, pnl = ?,
               mark = ?, close_reason = ?
           where condition_id = ?""",
        (now_iso, round(payout, 4), round(pnl, 4), 1.0 if won else 0.0,
         "resolved_win" if won else "resolved_loss", bet["condition_id"]),
    )


def _resolve_bet(conn: sqlite3.Connection, http: httpx.Client, bet: sqlite3.Row, now_f: float, now_iso: str) -> bool:
    """Резолв одной ставки: победа = исход Yes (если купили Yes) / No (если NO)."""
    if now_f < int(bet["start_ts"]) if "start_ts" in bet.keys() else False:
        return False
    winner_yes = clob_winner(http, bet["condition_id"])
    if winner_yes is None:
        events = fetch_event(http, bet["event_slug"])
        if events is None:
            return False
        for m in events.get("markets") or []:
            if str(m.get("conditionId") or "") == bet["condition_id"] and m.get("closed"):
                prices = _as_list(m.get("outcomePrices"))
                if len(prices) == 2:
                    p0 = _finite(prices[0])
                    if p0 is not None and p0 >= 0.99:
                        winner_yes = True
                    elif p0 is not None and p0 <= 0.01:
                        winner_yes = False
                break
    if winner_yes is None:
        return False
    side = str(bet["side"])
    won = (winner_yes and side == "Yes") or ((not winner_yes) and side == "No")
    _close_bet(conn, bet, won, now_iso)
    return True


def run_once(conn: sqlite3.Connection, http: httpx.Client, now: float | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    now_iso = _now_iso(now_f)
    entered = 0
    resolved = 0
    events_total = 0
    in_window = 0
    with conn:
        events = fetch_active_match_events(http, now_f)
        events_total = len(events)
        # 1. Резолв закрытых ставок (к CLOB — для open; пройдёмся по всем открытым, проверив срок).
        for bet in conn.execute("select * from paper_bets where status = 'open'").fetchall():
            end_ts = conn.execute("select end_ts from matches where event_slug = ?", (bet["event_slug"],)).fetchone()
            if end_ts is None:
                continue
            if now_f < int(end_ts["end_ts"]):
                continue
            if _resolve_bet(conn, http, bet, now_f, now_iso):
                resolved += 1
        # 2. Скан активных матчей и вход в окне 24 ч.
        events_by_slug = {ev["event_slug"]: ev for ev in events}
        for ev in events:
            conn.execute(
                """insert into matches(event_slug, title, end_ts, status, updated_at)
                   values (?, ?, ?, 'active', ?)
                   on conflict(event_slug) do update set
                     title = excluded.title, end_ts = excluded.end_ts, updated_at = excluded.updated_at""",
                (ev["event_slug"], ev["title"], ev["end_ts"], now_iso),
            )
            for m in ev["markets"]:
                conn.execute(
                    """insert or ignore into market_pairs(event_slug, team, question, condition_id,
                           yes_token, no_token, fee_rate)
                       values (?, ?, ?, ?, ?, ?, ?)""",
                    (ev["event_slug"], m["team"], m["question"], m["condition_id"],
                     m["yes_token"], m["no_token"], m["fee_rate"]),
                )
        tokens = [t for ev in events for m in ev["markets"] for t in (m["yes_token"], m["no_token"])]
        quotes = fetch_quotes(http, tokens)
        # Резолв по закрытым событиям, которые выпали из активного списка (матч прошёл, пока мы спали).
        for bet in conn.execute("select * from paper_bets where status = 'open'").fetchall():
            if bet["event_slug"] in events_by_slug:
                continue
            ev = fetch_event(http, bet["event_slug"])
            if ev is None or not ev.get("closed"):
                continue
            for m in ev.get("markets") or []:
                if str(m.get("conditionId") or "") == bet["condition_id"]:
                    prices = _as_list(m.get("outcomePrices"))
                    if len(prices) == 2:
                        p0 = _finite(prices[0])
                        if p0 is not None and p0 >= 0.99:
                            _close_bet(conn, bet, str(bet["side"]) == "Yes", now_iso)
                            resolved += 1
                        elif p0 is not None and p0 <= 0.01:
                            _close_bet(conn, bet, str(bet["side"]) == "No", now_iso)
                            resolved += 1
                    break
        for ev in events:
            secs_left = ev["end_ts"] - now_f
            if 0 < secs_left <= ENTRY_WINDOW_SEC:
                in_window += 1
            existing = conn.execute(
                "select 1 from paper_bets where event_slug = ?", (ev["event_slug"],)
            ).fetchone()
            if existing is not None or not (0 < secs_left <= ENTRY_WINDOW_SEC):
                continue
            # Одна ставка на матч. Для каждого рынка команды берём сторону-фаворита по mid:
            # сторона Yes, если mid >= 0.5, иначе No; её ask должен лежать в [BAND_LO, BAND_HI).
            best = None
            for m in ev["markets"]:
                qy = quotes.get(m["yes_token"]) or {}
                qn = quotes.get(m["no_token"]) or {}
                yb, ya = qy.get("bid"), qy.get("ask")
                if ya is None or yb is None or not (0.0 < ya < 1.0 and 0.0 < yb < 1.0):
                    continue
                mid_yes = (ya + yb) / 2.0
                if mid_yes >= 0.5:
                    side, q = "Yes", qy
                else:
                    side, q = "No", qn
                ask = q.get("ask")
                if ask is None or not (BAND_LO <= ask < BAND_HI):
                    continue
                if best is None or ask > best[0]:
                    best = (ask, side, m, q.get("bid"))
            if best is None:
                continue
            ask, side, m, bid = best
            _cash, equity = _balances(conn)
            stake = _stake_for(equity, _cash, ask)
            if stake is None:
                continue
            shares = stake / ask
            fee = calc_taker_fee(stake, ask, float(m["fee_rate"]))
            mid = (bid + ask) / 2.0 if bid is not None else ask
            conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
            conn.execute(
                """insert or ignore into paper_bets(
                     condition_id, event_slug, title, team, side, entry_ask, entry_bid,
                     mark, min_bid, stake, shares, fee, fee_rate, opened_at, status)
                   values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                (m["condition_id"], ev["event_slug"], ev["title"], m["team"], side,
                 ask, bid, round(mid, 4), bid, stake, round(shares, 6), round(fee, 6),
                 float(m["fee_rate"]), now_iso),
            )
            entered += 1
        # 3. Маркировка и min_bid для открытых ставок, у которых есть котировки в этом скане.
        for bet in conn.execute("select condition_id, event_slug, team, side from paper_bets where status = 'open'").fetchall():
            pair = conn.execute(
                "select yes_token, no_token from market_pairs where condition_id = ?", (bet["condition_id"],)
            ).fetchone()
            if pair is None:
                continue
            tok = pair["yes_token"] if bet["side"] == "Yes" else pair["no_token"]
            q = quotes.get(tok) or {}
            bid, ask = q.get("bid"), q.get("ask")
            if bid is None and ask is None:
                continue
            mk = (bid + ask) / 2.0 if (bid is not None and ask is not None) else (ask if ask is not None else bid)
            cur = conn.execute("select min_bid from paper_bets where condition_id = ?", (bet["condition_id"],)).fetchone()
            prev_min = cur["min_bid"] if cur is not None and cur["min_bid"] is not None else bid
            new_min = min(prev_min, bid) if (prev_min is not None and bid is not None) else (bid if bid is not None else prev_min)
            conn.execute(
                "update paper_bets set mark = ?, min_bid = ? where condition_id = ?",
                (round(mk, 4) if mk is not None and 0 < mk < 1 else None, new_min, bet["condition_id"]),
            )
        conn.execute(
            "insert into scans(ts, events, in_window, entered) values (?, ?, ?, ?)",
            (int(now_f), events_total, in_window, entered),
        )
        conn.execute("delete from scans where ts < ?", (int(now_f) - 3 * 86400,))
        set_meta(conn, "last_cycle_at", now_iso, now_iso)
        _record_equity(conn, now_f)
    return {"events": events_total, "inWindow": in_window, "entered": entered, "resolved": resolved}


def summary(conn: sqlite3.Connection, now: float | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
    cash, equity = _balances(conn)
    open_rows = [dict(r) for r in conn.execute(
        "select * from paper_bets where status = 'open' order by opened_at desc"
    )]
    closed_rows = [dict(r) for r in conn.execute(
        "select * from paper_bets where status = 'closed' order by closed_at desc limit 60"
    )]
    for row in open_rows:
        mk = float(row["mark"]) if row["mark"] is not None else float(row["entry_ask"])
        row["value"] = round(float(row["shares"]) * mk, 4)
        row["pnl"] = round(row["value"] - float(row["stake"]) - float(row["fee"]), 4)
    curve = [dict(r) for r in conn.execute(
        "select observed_at, cash, equity from equity_snapshots order by id desc limit 2000"
    )]
    curve.reverse()
    closed_pnl = float(conn.execute(
        "select coalesce(sum(pnl), 0) from paper_bets where status = 'closed'"
    ).fetchone()[0])
    fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from paper_bets").fetchone()[0])
    wins = int(conn.execute(
        "select count(*) from paper_bets where status = 'closed' and coalesce(pnl, 0) > 0"
    ).fetchone()[0])
    losses = int(conn.execute(
        "select count(*) from paper_bets where status = 'closed' and coalesce(pnl, 0) <= 0"
    ).fetchone()[0])
    last_ts = get_meta(conn, "last_cycle_at")
    last_unix = None
    if last_ts:
        try:
            last_unix = datetime.fromisoformat(last_ts).timestamp()
        except ValueError:
            last_unix = None
    last_scan = conn.execute("select * from scans order by id desc limit 1").fetchone()
    return {
        "online": last_unix is not None and (now_f - last_unix) < POLL_INTERVAL * 4,
        "lastTs": last_unix,
        "ageSec": None if last_unix is None else int(now_f - last_unix),
        "scan": {
            "events": last_scan["events"] if last_scan else 0,
            "inWindow": last_scan["in_window"] if last_scan else 0,
            "entered": last_scan["entered"] if last_scan else 0,
        },
        "rules": {"bandLo": BAND_LO, "bandHi": BAND_HI, "entryWindowSec": ENTRY_WINDOW_SEC},
        "paper": {
            "start": START_CASH,
            "cash": round(cash, 4),
            "equity": round(equity, 4),
            "locked": round(equity - cash, 4),
            "closedPnl": round(closed_pnl, 4),
            "feesPaid": round(fees_paid, 4),
            "wins": wins,
            "losses": losses,
            "open": open_rows,
            "closed": closed_rows,
            "curve": curve,
            "perf": compute_perf(START_CASH, equity - START_CASH, acc["started_at"] if acc else None, now_ts=now_f),
        },
        "evaluation": evaluate(conn),
    }


def dashboard_summary(path: Path | None = None) -> dict[str, Any]:
    target = Path(path) if path is not None else db_path()
    empty_eval = {
        "total_bets": 0, "all": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "train": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "min_confirm": MIN_CONFIRM, "confirmed": False, "status": "ЭКСПЕРИМЕНТАЛЬНАЯ",
    }
    empty = {
        "online": False, "lastTs": None, "ageSec": None,
        "scan": {"events": 0, "inWindow": 0, "entered": 0},
        "rules": {"bandLo": BAND_LO, "bandHi": BAND_HI, "entryWindowSec": ENTRY_WINDOW_SEC},
        "paper": {
            "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "locked": 0.0,
            "closedPnl": 0.0, "feesPaid": 0.0, "wins": 0, "losses": 0,
            "open": [], "closed": [], "curve": [],
            "perf": compute_perf(START_CASH, 0.0, _now_iso()),
        },
        "evaluation": empty_eval,
    }
    if not target.exists():
        return empty
    conn = connect(target, readonly=True)
    try:
        if conn.execute("select count(*) from sqlite_master where type='table' and name='paper_bets'").fetchone()[0] == 0:
            return empty
        return summary(conn, time.time())
    finally:
        conn.close()


def _cycle(path: Path, now: float) -> dict[str, Any]:
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, trust_env=False) as http:
            return run_once(conn, http, now=now)
    finally:
        conn.close()


async def run_loop(resolve_client: Any = None) -> None:
    log.info("match-paper: старт (старт %.0f $, база %s, коридор %.2f-%.2f, окно входа ≤ %d ч)",
             START_CASH, db_path(), BAND_LO, BAND_HI, ENTRY_WINDOW_SEC // 3600)
    while True:
        try:
            now = time.time()
            res = await asyncio.to_thread(_cycle, db_path(), now)
            log.info(
                "match-paper цикл: events=%d in_window=%d entered=%d resolved=%d",
                res["events"], res["inWindow"], res["entered"], res["resolved"],
            )
        except Exception:
            log.warning("ошибка цикла match-paper", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


def _self_check() -> None:
    folder = Path(tempfile.mkdtemp())
    conn = connect(folder / "match_paper.sqlite")
    init_db(conn)
    start = 1_790_000_000  # матч через 10 ч

    class FakeHttp:
        def __init__(self, start_ts: int):
            self.closed = False
            self.win_yes = True
            self.quotes = {
                "ty1": {"BUY": "0.59", "SELL": "0.60"}, "tn1": {"BUY": "0.40", "SELL": "0.41"},
                "ty2": {"BUY": "0.30", "SELL": "0.31"}, "tn2": {"BUY": "0.69", "SELL": "0.70"},
            }
            self.event = {
                "slug": "epl-aaa-bbb-2026-12-31",
                "title": "AAA vs. BBB",
                "endDate": datetime.fromtimestamp(start_ts, timezone.utc).isoformat(),
                "closed": False,
                "markets": [
                    {"question": "Will AAA win on 2026-12-31?", "outcomes": ["Yes", "No"],
                     "outcomePrices": ["0.60", "0.40"], "clobTokenIds": ["ty1", "tn1"],
                     "conditionId": "c1", "feeSchedule": {"rate": 0.05}, "closed": False},
                    {"question": "Will AAA vs. BBB end in a draw?", "outcomes": ["Yes", "No"],
                     "outcomePrices": ["0.25", "0.75"], "clobTokenIds": ["dy1", "dn1"],
                     "conditionId": "c2", "feeSchedule": {"rate": 0.05}, "closed": False},
                    {"question": "Will BBB win on 2026-12-31?", "outcomes": ["Yes", "No"],
                     "outcomePrices": ["0.40", "0.60"], "clobTokenIds": ["ty2", "tn2"],
                     "conditionId": "c3", "feeSchedule": {"rate": 0.05}, "closed": False},
                ],
            }

        def get(self, url, params=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            if "/events/keyset" in url:
                return R({"events": [self.event], "next_cursor": None})
            if "/events" in url:
                return R([self.event])
            if "clob.polymarket.com/markets/" in url:
                cid = url.rsplit("/", 1)[-1]
                w = self.win_yes if cid == "c1" else (not self.win_yes)
                return R({"tokens": [{"outcome": "Yes", "winner": w}, {"outcome": "No", "winner": not w}]})
            return R({})

        def post(self, url, json=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            return R(self.quotes)

    http = FakeHttp(start)
    # до окна входа: 30 ч до матча — не входим
    r0 = run_once(conn, http, now=start - 30 * 3600)
    assert r0["entered"] == 0, r0
    # в окне ≤24 ч: входим в фаворита AAA Yes по ask 0.60
    r1 = run_once(conn, http, now=start - 10 * 3600)
    assert r1["entered"] == 1, r1
    bet = conn.execute("select * from paper_bets").fetchone()
    assert bet["side"] == "Yes" and bet["entry_ask"] == 0.60 and bet["team"] == "AAA"
    assert abs(bet["shares"] * bet["entry_ask"] - bet["stake"]) < 1e-6
    assert bet["fee_rate"] == 0.05
    # повторно не входим
    assert run_once(conn, http, now=start - 9 * 3600)["entered"] == 0
    # резолв: выиграл Yes
    r2 = run_once(conn, http, now=start + 60)
    assert r2["resolved"] == 1, r2
    s = summary(conn, start + 120)
    assert s["paper"]["wins"] == 1 and s["paper"]["equity"] > START_CASH
    json.dumps(s, allow_nan=False)

    # проигрыш: исход No
    conn2 = connect(folder / "b.sqlite")
    init_db(conn2)
    http2 = FakeHttp(start)
    http2.win_yes = False
    run_once(conn2, http2, now=start - 10 * 3600)
    assert run_once(conn2, http2, now=start + 60)["resolved"] == 1
    assert conn2.execute("select close_reason from paper_bets").fetchone()[0] == "resolved_loss"

    # вне коридора: 0.72 — не входим
    conn3 = connect(folder / "c.sqlite")
    init_db(conn3)
    http3 = FakeHttp(start)
    http3.quotes = {"ty1": {"BUY": "0.71", "SELL": "0.72"}, "tn1": {"BUY": "0.27", "SELL": "0.28"},
                    "ty2": {"BUY": "0.20", "SELL": "0.21"}, "tn2": {"BUY": "0.79", "SELL": "0.80"}}
    assert run_once(conn3, http3, now=start - 10 * 3600)["entered"] == 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Бумажная стратегия по матчевым рынкам")
    parser.add_argument("cmd", nargs="?", default="status", choices=("once", "status"))
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        _self_check()
        print("match_paper ok")
        return 0
    if args.cmd == "once":
        print(json.dumps(_cycle(db_path(), time.time()), ensure_ascii=False))
        return 0
    print(json.dumps(dashboard_summary(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
