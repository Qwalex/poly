"""Бумажная стратегия «дорогой фаворит 0.90–0.98 на событийных рынках политики».

Отдельная база data/event_paper.sqlite, старт $100. Живые ордера НЕ ставит, чужие книги не трогает.
Отбор: активные рынки политики (Gamma events tag_slug=politics, binary Yes/No, volume ≥ $5000),
у которых до конца ≤ 72 ч. Покупаем «фаворита» (сторону с большей ценой по середине стакана),
если его цена в [0.90, 0.98): именно этот коридор дал +4–5% ROI на истории ai_scan (n=36, ЧМ-подобный
кластер ноябрь–декабрь 2026; 36/36 побед — возможно везение, книга ЭКСПЕРИМЕНТАЛЬНАЯ).
Одна ставка на событие, тейкер с комиссией из feeSchedule (0–1%), стейк ~2% equity (≥ 5 шаров, ≥ $1).

Команды:
  python -m app.event_paper once
  python -m app.event_paper status
  python -m app.event_paper --self-check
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

log = logging.getLogger("event_paper")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"

START_CASH = 100.0
BAND_LO = 0.90
BAND_HI = 0.98
MIN_VOLUME = 5000.0
MAX_HOURS_LEFT = 72.0
MIN_SHARES = 5.0
MIN_STAKE = 1.0
STAKE_PCT = 0.02
DEFAULT_FEE = 0.01
POLL_INTERVAL = 120.0
MIN_CONFIRM = 30
HTTP_TIMEOUT = 15.0
MAX_EVENTS = 4000  # предел страниц скана активных событий
QUOTE_CHUNK = 80

SCHEMA_SQL = """
create table if not exists paper_account (
  id integer primary key check (id = 1),
  cash real not null,
  started_at text not null
);
create table if not exists events_seen (
  event_id text primary key,
  slug text not null,
  title text not null,
  end_ts integer not null,
  updated_at text not null
);
create table if not exists markets_seen (
  condition_id text primary key,
  event_id text not null,
  question text not null,
  yes_token text not null,
  no_token text not null,
  fee_rate real not null default 0.01,
  volume real not null default 0,
  end_ts integer,
  updated_at text not null
);
create table if not exists paper_bets (
  condition_id text primary key,
  event_id text not null,
  question text not null,
  side text not null,
  entry_ask real not null,
  entry_bid real,
  mark real,
  min_bid real,
  stake real not null,
  shares real not null,
  fee real not null default 0,
  fee_rate real not null default 0.01,
  end_ts integer,
  opened_at text not null,
  status text not null default 'open',
  closed_at text,
  payout real,
  pnl real,
  close_reason text not null default ''
);
create index if not exists ep_bets_status_idx on paper_bets(status, closed_at);
create index if not exists ep_bets_event_idx on paper_bets(event_id);
create table if not exists scans (
  id integer primary key autoincrement,
  ts integer not null,
  events integer not null default 0,
  candidates integer not null default 0,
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
    raw = (os.environ.get("EVENT_PAPER_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "event_paper.sqlite"
    return ROOT / "data" / "event_paper.sqlite"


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


def parse_binary_market(event_id: str, m: dict[str, Any]) -> dict[str, Any] | None:
    """Бинарный Yes/No рынок политики, активный, с объёмом ≥ MIN_VOLUME."""
    if not isinstance(m, dict) or m.get("closed") or not m.get("active", True):
        return None
    outcomes = [str(x).strip().lower() for x in _as_list(m.get("outcomes"))]
    if outcomes != ["yes", "no"]:
        return None
    tokens = [str(x) for x in _as_list(m.get("clobTokenIds"))]
    if len(tokens) != 2:
        return None
    volume = _finite(m.get("volumeNum"))
    if volume is None:
        volume = _finite(m.get("volume")) or 0.0
    if volume < MIN_VOLUME:
        return None
    end_ts = _iso_ts(m.get("endDate"))
    if end_ts is None:
        return None
    fee = _finite((m.get("feeSchedule") or {}).get("rate"))
    cid = str(m.get("conditionId") or "").strip()
    if not cid:
        return None
    return {
        "event_id": event_id,
        "condition_id": cid,
        "question": str(m.get("question") or ""),
        "yes_token": tokens[0],
        "no_token": tokens[1],
        "fee_rate": fee if fee is not None else DEFAULT_FEE,
        "volume": volume,
        "end_ts": end_ts,
    }


def fetch_active_politics(http: httpx.Client, now: float, max_pages: int = 20) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Активные события политики с концом в пределах MAX_HOURS_LEFT (Gamma events, order=endDate asc)."""
    out: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    seen: set[str] = set()
    horizon = now + MAX_HOURS_LEFT * 3600
    for page in range(max_pages):
        params = {
            "closed": "false", "active": "true", "limit": 100, "offset": page * 100,
            "tag_slug": "politics", "order": "endDate", "ascending": "true",
        }
        try:
            r = http.get(f"{GAMMA_BASE}/events", params=params, timeout=HTTP_TIMEOUT)
        except Exception as exc:
            log.warning("gamma events: %s", exc)
            break
        if r.status_code != 200:
            log.warning("gamma events -> %s", r.status_code)
            break
        try:
            evs = r.json()
        except Exception:
            break
        if not isinstance(evs, list) or not evs:
            break
        past_all = True
        for ev in evs:
            if not isinstance(ev, dict):
                continue
            eid = str(ev.get("id") or "")
            slug = str(ev.get("slug") or "")
            end_ts = _iso_ts(ev.get("endDate"))
            if eid in seen or not eid:
                continue
            seen.add(eid)
            if end_ts is None or end_ts > horizon:
                if end_ts is not None and end_ts > horizon:
                    past_all = False
                continue
            if end_ts <= now:
                continue
            past_all = False
            markets = []
            for m in ev.get("markets") or []:
                pm = parse_binary_market(eid, m)
                if pm is not None:
                    markets.append(pm)
            if markets:
                out.append(({"event_id": eid, "slug": slug, "title": str(ev.get("title") or slug),
                             "end_ts": end_ts}, markets))
        if past_all and len(evs) >= 100:
            break
    return out


def fetch_quotes(http: httpx.Client, tokens: list[str]) -> dict[str, dict[str, float | None]]:
    quotes: dict[str, dict[str, float | None]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), QUOTE_CHUNK):
        chunk = uniq[i:i + QUOTE_CHUNK]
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


def clob_winner(http: httpx.Client, condition_id: str) -> str | None:
    """Победитель Yes/No: 'Yes', 'No' или None (не решён)."""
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
            if outcome in ("yes", "no"):
                return "Yes" if outcome == "yes" else "No"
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


def _resolve_bet(conn: sqlite3.Connection, http: httpx.Client, bet: sqlite3.Row, now_iso: str) -> bool:
    winner = clob_winner(http, bet["condition_id"])
    if winner is None:
        # фолбэк: закрытый рынок в событии Gamma (по event_id из markets_seen)
        ev_id = conn.execute("select event_id from markets_seen where condition_id = ?",
                             (bet["condition_id"],)).fetchone()
        if ev_id is not None:
            ev = None
            try:
                r = http.get(f"{GAMMA_BASE}/events", params={"id": ev_id["event_id"]}, timeout=HTTP_TIMEOUT)
                if r.status_code == 200:
                    data = r.json()
                    if isinstance(data, list) and data:
                        ev = data[0]
            except Exception:
                ev = None
            if ev:
                for m in ev.get("markets") or []:
                    if str(m.get("conditionId") or "") == bet["condition_id"] and m.get("closed"):
                        prices = _as_list(m.get("outcomePrices"))
                        if len(prices) == 2:
                            p0 = _finite(prices[0])
                            if p0 is not None and p0 >= 0.99:
                                winner = "Yes"
                            elif p0 is not None and p0 <= 0.01:
                                winner = "No"
                        break
    if winner is None:
        return False
    won = (winner == bet["side"])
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
    return True


def run_once(conn: sqlite3.Connection, http: httpx.Client, now: float | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    now_iso = _now_iso(now_f)
    entered = resolved = 0
    events_total = 0
    candidates = 0
    with conn:
        # 1. Резолв открытых ставок (по CLOB-победителю).
        for bet in conn.execute("select * from paper_bets where status = 'open'").fetchall():
            if bet["end_ts"] is not None and now_f < int(bet["end_ts"]):
                continue
            if _resolve_bet(conn, http, bet, now_iso):
                resolved += 1
        # 2. Скан активных рынков политики в окне ≤ 72 ч.
        events = fetch_active_politics(http, now_f)
        events_total = len(events)
        for ev, markets in events:
            conn.execute(
                """insert into events_seen(event_id, slug, title, end_ts, updated_at)
                   values (?, ?, ?, ?, ?)
                   on conflict(event_id) do update set title = excluded.title, end_ts = excluded.end_ts,
                     updated_at = excluded.updated_at""",
                (ev["event_id"], ev["slug"], ev["title"], ev["end_ts"], now_iso),
            )
            for m in markets:
                conn.execute(
                    """insert or ignore into markets_seen(condition_id, event_id, question, yes_token, no_token,
                           fee_rate, volume, end_ts, updated_at)
                       values (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (m["condition_id"], ev["event_id"], m["question"], m["yes_token"], m["no_token"],
                     m["fee_rate"], m["volume"], m["end_ts"], now_iso),
                )
        tokens = [t for _, ms in events for m in ms for t in (m["yes_token"], m["no_token"])]
        quotes = fetch_quotes(http, tokens)
        # какие события уже имеют ставку
        taken = {r["event_id"] for r in conn.execute("select distinct event_id from paper_bets")}
        for ev, markets in events:
            if ev["event_id"] in taken:
                continue
            best = None
            for m in markets:
                qy = quotes.get(m["yes_token"]) or {}
                qn = quotes.get(m["no_token"]) or {}
                for side, q in (("Yes", qy), ("No", qn)):
                    ask, bid = q.get("ask"), q.get("bid")
                    if ask is None or bid is None or not (0.0 < ask < 1.0 and 0.0 < bid < 1.0):
                        continue
                    mid = (ask + bid) / 2.0
                    if mid < 0.5:
                        continue
                    # Коридор — по цене покупки (ask): именно её платим, именно она была в бэктесте.
                    if not (BAND_LO <= ask < BAND_HI):
                        continue
                    if best is None or ask > best[0]:
                        best = (ask, side, ask, bid, m)
            if best is None:
                continue
            candidates += 1
            _mid, side, ask, bid, m = best
            _cash, equity = _balances(conn)
            stake = _stake_for(equity, _cash, ask)
            if stake is None:
                continue
            shares = stake / ask
            fee = calc_taker_fee(stake, ask, float(m["fee_rate"]))
            conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
            conn.execute(
                """insert or ignore into paper_bets(
                     condition_id, event_id, question, side, entry_ask, entry_bid, mark, min_bid,
                     stake, shares, fee, fee_rate, end_ts, opened_at, status)
                   values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                (m["condition_id"], ev["event_id"], m["question"], side, ask, bid,
                 round((ask + bid) / 2.0, 4), bid, stake, round(shares, 6), round(fee, 6),
                 float(m["fee_rate"]), m["end_ts"], now_iso),
            )
            taken.add(ev["event_id"])
            entered += 1
        # 3. Маркировка открытых позиций текущего скана.
        for bet in conn.execute("select condition_id, side from paper_bets where status = 'open'").fetchall():
            row = conn.execute("select yes_token, no_token from markets_seen where condition_id = ?",
                               (bet["condition_id"],)).fetchone()
            if row is None:
                continue
            tok = row["yes_token"] if bet["side"] == "Yes" else row["no_token"]
            q = quotes.get(tok) or {}
            bid, ask = q.get("bid"), q.get("ask")
            if bid is None and ask is None:
                continue
            mk = (bid + ask) / 2.0 if (bid is not None and ask is not None) else (ask if ask is not None else bid)
            cur = conn.execute("select min_bid from paper_bets where condition_id = ?",
                               (bet["condition_id"],)).fetchone()
            prev = cur["min_bid"] if cur is not None and cur["min_bid"] is not None else bid
            new_min = min(prev, bid) if (prev is not None and bid is not None) else (bid if bid is not None else prev)
            conn.execute("update paper_bets set mark = ?, min_bid = ? where condition_id = ?",
                         (round(mk, 4) if mk is not None and 0 < mk < 1 else None, new_min, bet["condition_id"]))
        conn.execute("insert into scans(ts, events, candidates, entered) values (?, ?, ?, ?)",
                     (int(now_f), events_total, candidates, entered))
        conn.execute("delete from scans where ts < ?", (int(now_f) - 3 * 86400,))
        set_meta(conn, "last_cycle_at", now_iso, now_iso)
        _record_equity(conn, now_f)
    return {"events": events_total, "candidates": candidates, "entered": entered, "resolved": resolved}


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
            "candidates": last_scan["candidates"] if last_scan else 0,
            "entered": last_scan["entered"] if last_scan else 0,
        },
        "rules": {"bandLo": BAND_LO, "bandHi": BAND_HI, "maxHoursLeft": MAX_HOURS_LEFT, "minVolume": MIN_VOLUME},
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
        "scan": {"events": 0, "candidates": 0, "entered": 0},
        "rules": {"bandLo": BAND_LO, "bandHi": BAND_HI, "maxHoursLeft": MAX_HOURS_LEFT, "minVolume": MIN_VOLUME},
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
    log.info("event-paper: старт (старт %.0f $, база %s, коридор %.2f-%.2f, ≤ %.0f ч)",
             START_CASH, db_path(), BAND_LO, BAND_HI, MAX_HOURS_LEFT)
    while True:
        try:
            now = time.time()
            res = await asyncio.to_thread(_cycle, db_path(), now)
            log.info("event-paper цикл: events=%d candidates=%d entered=%d resolved=%d",
                     res["events"], res["candidates"], res["entered"], res["resolved"])
        except Exception:
            log.warning("ошибка цикла event-paper", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


def _self_check() -> None:
    folder = Path(tempfile.mkdtemp())
    conn = connect(folder / "event_paper.sqlite")
    init_db(conn)
    end_ts = 1_790_000_000

    class FakeHttp:
        def __init__(self, win: str | None = None):
            self.win = win
            self.quotes = {
                "y1": {"BUY": "0.94", "SELL": "0.95"}, "n1": {"BUY": "0.05", "SELL": "0.06"},
                "y2": {"BUY": "0.40", "SELL": "0.45"}, "n2": {"BUY": "0.55", "SELL": "0.60"},
            }
            self.event = {
                "id": "e1", "slug": "s1", "title": "Test politics", "endDate": "2026-12-31T00:00:00Z",
                "markets": [
                    {"conditionId": "c1", "question": "Q1?", "outcomes": ["Yes", "No"],
                     "clobTokenIds": ["y1", "n1"], "volumeNum": 20000, "active": True, "closed": False,
                     "endDate": "2026-12-31T00:00:00Z", "feeSchedule": {"rate": 0.01}},
                    {"conditionId": "c2", "question": "Q2?", "outcomes": ["Yes", "No"],
                     "clobTokenIds": ["y2", "n2"], "volumeNum": 20000, "active": True, "closed": False,
                     "endDate": "2026-12-31T00:00:00Z", "feeSchedule": {"rate": 0.01}},
                ],
            }

        def get(self, url, params=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            if "/events" in url and "clob" not in url:
                return R([self.event])
            if "clob.polymarket.com/markets/" in url:
                w = self.win or ""
                return R({"tokens": [{"outcome": "Yes", "winner": w == "Yes"}, {"outcome": "No", "winner": w == "No"}]})
            return R({})

        def post(self, url, json=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            return R(self.quotes)

    http = FakeHttp()
    # here d=2027-01-15; подставим now так, чтобы end был в пределах 72 ч
    h_events = http.event
    r0 = run_once(conn, http, now=1_793_000_000)  # далеко — событие не в окне
    # подстроим даты события под now (вход в окне ≤ 72 ч)
    now = 1_790_000_000
    import datetime as _dt
    end_ts = _dt.datetime.fromtimestamp(now + 24 * 3600, _dt.timezone.utc).isoformat()
    for m in http.event["markets"]:
        m["endDate"] = end_ts
    http.event["endDate"] = end_ts
    r1 = run_once(conn, http, now=now)
    assert r1["entered"] == 1, r1
    bet = conn.execute("select * from paper_bets").fetchone()
    assert bet["side"] == "Yes" and bet["entry_ask"] == 0.95 and bet["fee_rate"] == 0.01
    assert abs(bet["shares"] * bet["entry_ask"] - bet["stake"]) < 1e-5
    # одна ставка на событие
    assert run_once(conn, http, now=now + 60)["entered"] == 0
    # резолв win
    http.win = "Yes"
    assert run_once(conn, http, now=now + 25 * 3600)["resolved"] == 1
    s = summary(conn, now + 26 * 3600)
    assert s["paper"]["wins"] == 1 and s["paper"]["equity"] > START_CASH
    json.dumps(s, allow_nan=False)
    # проигрыш
    conn2 = connect(folder / "b.sqlite")
    init_db(conn2)
    http2 = FakeHttp(win="No")
    for m in http2.event["markets"]:
        m["endDate"] = end_ts
    http2.event["endDate"] = end_ts
    r = run_once(conn2, http2, now=now)
    assert r["entered"] == 1
    assert run_once(conn2, http2, now=now + 25 * 3600)["resolved"] == 1
    assert conn2.execute("select close_reason from paper_bets").fetchone()[0] == "resolved_loss"


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Бумага по событийным рынкам политики (дорогой фаворит)")
    parser.add_argument("cmd", nargs="?", default="status", choices=("once", "status"))
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        _self_check()
        print("event_paper ok")
        return 0
    if args.cmd == "once":
        print(json.dumps(_cycle(db_path(), time.time()), ensure_ascii=False))
        return 0
    print(json.dumps(dashboard_summary(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
