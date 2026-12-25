"""Бумажный арбитраж пакетов исходов Polymarket.

Правило: купить каждый взаимоисключающий исход события так, чтобы сумма затрат
после комиссии тейкера была меньше 1 $ за набор. На бинарном рынке это Yes+No
(или Up+Down). На negRisk-событии — Yes на каждом исходе.

Живые ордера не ставятся. Книга изолирована в data/bundle_arb.sqlite, старт 100 $.
Лестницы «above X», неполные augmented-события и пакеты без стакана не входят.

Подтверждение: единица наблюдения — событие, подбор 2/3 → проверка 1/3,
n ≥ 30 и roi_lo > 0 на проверке. До этого статус ЭКСПЕРИМЕНТАЛЬНАЯ.

Команды:
  python -m app.bundle_arb once
  python -m app.bundle_arb status
  python -m app.bundle_arb --self-check
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    from app.perf_metrics import compute_perf
    from app.poly_fees import calc_taker_fee, estimate_taker_fee_rate, fee_per_share
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import calc_taker_fee, estimate_taker_fee_rate, fee_per_share

log = logging.getLogger("bundle_arb")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"

START_CASH = 100.0
MIN_SHARES = 5.0
MIN_LEG_NOTIONAL = 1.0
MAX_OPEN = 8
MAX_EXPOSURE_PCT = 0.60
POLL_INTERVAL = 120.0
RESOLVE_EVERY = 180.0
MIN_CONFIRM = 30
HTTP_TIMEOUT = 20.0
SCAN_TAGS = ("weather", "politics", "crypto", "sports", "elections", "world")
SCAN_PAGES = 2
SCAN_PAGE_SIZE = 100
COVER_MARKERS = (
    "other", "another", "or below", "or higher", "or more", "or above",
    "or lower", "none of", "someone else", "any other",
)

SCHEMA_SQL = """
create table if not exists paper_account (
  id integer primary key,
  cash real not null,
  started_at text not null
);
create table if not exists packages (
  id integer primary key autoincrement,
  event_id text not null,
  event_slug text not null,
  title text not null,
  kind text not null,
  shares real not null,
  stake real not null,
  cost real not null,
  fee real not null,
  raw_sum real not null,
  net_sum real not null,
  legs_json text not null,
  opened_at text not null,
  status text not null,
  closed_at text,
  payout real,
  pnl real,
  close_reason text,
  winners integer
);
create index if not exists pkg_status_idx on packages(status, event_id);
create table if not exists scans (
  id integer primary key autoincrement,
  ts integer not null,
  kind text not null,
  event_id text not null,
  event_slug text not null,
  title text not null,
  n_legs integer not null,
  raw_sum real,
  net_sum real,
  complete integer not null,
  decision text not null,
  reason text not null default '',
  depth_shares real
);
create index if not exists scans_ts_idx on scans(ts);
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
    raw = (os.environ.get("BUNDLE_ARB_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "bundle_arb.sqlite"
    return ROOT / "data" / "bundle_arb.sqlite"


def _now_iso(now: float | None = None) -> str:
    return datetime.fromtimestamp(now if now is not None else time.time(), timezone.utc).isoformat(timespec="seconds")


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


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


def market_fee_rate(market: dict[str, Any], event: dict[str, Any]) -> float:
    schedule = market.get("feeSchedule")
    if isinstance(schedule, str):
        try:
            schedule = json.loads(schedule)
        except ValueError:
            schedule = None
    if isinstance(schedule, dict):
        rate = _finite(schedule.get("rate"))
        if rate is not None and 0.0 <= rate <= 1.0:
            return rate
    slug = str(market.get("slug") or event.get("slug") or "")
    question = str(market.get("question") or event.get("title") or "")
    return float(estimate_taker_fee_rate(slug, question))


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes"}


def _placeholder(market: dict[str, Any]) -> bool:
    title = f"{market.get('groupItemTitle') or ''} {market.get('question') or ''}".strip().lower()
    if not title:
        return True
    return any(k in title for k in ("placeholder", "unnamed", "to be determined"))


def _covers_other(labels: list[str]) -> bool:
    blob = " ".join(labels).lower()
    return any(m in blob for m in COVER_MARKERS)


def parse_binary(event: dict[str, Any], market: dict[str, Any]) -> dict[str, Any] | None:
    if _truthy(market.get("closed")) or not _truthy(market.get("active", True)):
        return None
    if _truthy(market.get("archived")):
        return None
    outcomes = [str(x).strip() for x in _as_list(market.get("outcomes"))]
    tokens = [str(x).strip() for x in _as_list(market.get("clobTokenIds"))]
    if len(outcomes) != 2 or len(tokens) != 2 or not all(tokens):
        return None
    cid = str(market.get("conditionId") or "").strip()
    if not cid:
        return None
    fee = market_fee_rate(market, event)
    legs = [
        {
            "label": outcomes[i],
            "token": tokens[i],
            "condition_id": cid,
            "fee_rate": fee,
        }
        for i in range(2)
    ]
    return {
        "kind": "binary",
        "event_id": str(event.get("id") or event.get("slug") or cid),
        "event_slug": str(event.get("slug") or market.get("slug") or ""),
        "title": str(market.get("question") or event.get("title") or ""),
        "complete": True,
        "reason": "",
        "legs": legs,
        "payout_per_share": 1.0,
    }


def parse_yes_set(event: dict[str, Any]) -> dict[str, Any] | None:
    if not (_truthy(event.get("negRisk")) or _truthy(event.get("enableNegRisk"))):
        return None
    markets = [m for m in (event.get("markets") or []) if isinstance(m, dict)]
    if len(markets) < 2:
        return None
    legs: list[dict[str, Any]] = []
    labels: list[str] = []
    closed_n = inactive_n = placeholder_n = bad_n = 0
    for market in markets:
        if _truthy(market.get("closed")):
            closed_n += 1
            continue
        if not _truthy(market.get("active", True)):
            inactive_n += 1
            continue
        if _placeholder(market):
            placeholder_n += 1
            continue
        outcomes = [str(x).strip() for x in _as_list(market.get("outcomes"))]
        tokens = [str(x).strip() for x in _as_list(market.get("clobTokenIds"))]
        if len(outcomes) != 2 or len(tokens) != 2:
            bad_n += 1
            continue
        lowered = [o.lower() for o in outcomes]
        if "yes" not in lowered:
            bad_n += 1
            continue
        yi = lowered.index("yes")
        cid = str(market.get("conditionId") or "").strip()
        if not cid or not tokens[yi]:
            bad_n += 1
            continue
        label = str(market.get("groupItemTitle") or market.get("question") or "").strip()
        labels.append(label)
        legs.append({
            "label": label or str(market.get("question") or ""),
            "token": tokens[yi],
            "condition_id": cid,
            "fee_rate": market_fee_rate(market, event),
        })
    if len(legs) < 2:
        return None
    augmented = _truthy(event.get("negRiskAugmented"))
    complete = closed_n == 0 and inactive_n == 0 and placeholder_n == 0 and bad_n == 0
    reason = ""
    if not complete:
        reason = "incomplete_markets"
    elif augmented and not _covers_other(labels):
        complete = False
        reason = "augmented_without_other"
    return {
        "kind": "yes_set",
        "event_id": str(event.get("id") or event.get("slug") or ""),
        "event_slug": str(event.get("slug") or ""),
        "title": str(event.get("title") or ""),
        "complete": complete,
        "reason": reason,
        "legs": legs,
        "payout_per_share": 1.0,
        "augmented": augmented,
        "closed_n": closed_n,
    }


def package_cost(asks: list[float], fee_rates: list[float]) -> tuple[float, float]:
    raw = sum(asks)
    fees = sum(fee_per_share(px, rate) for px, rate in zip(asks, fee_rates))
    return raw, raw + fees


def target_shares(asks: list[float], min_order: float = MIN_SHARES) -> float:
    cheapest = min(asks)
    need_notional = math.ceil((MIN_LEG_NOTIONAL / cheapest) - 1e-12) if cheapest > 0 else MIN_SHARES
    return float(max(MIN_SHARES, min_order, need_notional))


def walk_asks(levels: list[tuple[float, float]], shares: float) -> tuple[float, float] | None:
    """Средняя цена и доступный объём. None, если глубины не хватает."""
    left = float(shares)
    cost = 0.0
    taken = 0.0
    for price, size in sorted(levels, key=lambda x: x[0]):
        if not (0.0 < price < 1.0) or size <= 0:
            continue
        qty = min(left, size)
        cost += qty * price
        taken += qty
        left -= qty
        if left <= 1e-12:
            return cost / taken, taken
    return None


def book_levels(book: dict[str, Any] | None) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    if not isinstance(book, dict):
        return out
    for row in book.get("asks") or []:
        if not isinstance(row, dict):
            continue
        px = _finite(row.get("price"))
        sz = _finite(row.get("size"))
        if px is None or sz is None:
            continue
        out.append((px, sz))
    return out


def fetch_events(http: Any) -> list[dict[str, Any]]:
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    queries = [{"tag_slug": tag} for tag in SCAN_TAGS] + [{}]
    for extra in queries:
        for page in range(SCAN_PAGES):
            params = {
                "active": "true",
                "closed": "false",
                "limit": SCAN_PAGE_SIZE,
                "offset": page * SCAN_PAGE_SIZE,
                "order": "volume24hr",
                "ascending": "false",
                **extra,
            }
            try:
                r = http.get(f"{GAMMA_BASE}/events", params=params, timeout=HTTP_TIMEOUT)
            except Exception as exc:
                log.warning("bundle gamma: %s", exc)
                break
            if getattr(r, "status_code", 0) != 200:
                break
            try:
                batch = r.json()
            except Exception:
                break
            if not isinstance(batch, list) or not batch:
                break
            for event in batch:
                if not isinstance(event, dict) or _truthy(event.get("closed")):
                    continue
                eid = str(event.get("id") or event.get("slug") or "")
                if not eid or eid in seen:
                    continue
                seen.add(eid)
                out.append(event)
            if len(batch) < SCAN_PAGE_SIZE:
                break
    return out


def fetch_quotes(http: Any, tokens: list[str]) -> dict[str, dict[str, float | None]]:
    quotes: dict[str, dict[str, float | None]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 80):
        body = []
        for tok in uniq[i : i + 80]:
            body.append({"token_id": tok, "side": "BUY"})
            body.append({"token_id": tok, "side": "SELL"})
        try:
            r = http.post(f"{CLOB_BASE}/prices", json=body, timeout=HTTP_TIMEOUT)
        except Exception as exc:
            log.warning("bundle prices: %s", exc)
            continue
        if getattr(r, "status_code", 0) != 200:
            continue
        try:
            data = r.json()
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        for tok, sides in data.items():
            if not isinstance(sides, dict):
                continue
            quotes[str(tok)] = {"bid": _finite(sides.get("BUY")), "ask": _finite(sides.get("SELL"))}
    return quotes


def fetch_books(http: Any, tokens: list[str]) -> dict[str, dict[str, Any]]:
    books: dict[str, dict[str, Any]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 20):
        chunk = uniq[i : i + 20]
        data = None
        try:
            r = http.post(f"{CLOB_BASE}/books", json=[{"token_id": t} for t in chunk], timeout=HTTP_TIMEOUT)
            if getattr(r, "status_code", 0) == 200:
                data = r.json()
        except Exception as exc:
            log.info("bundle books batch: %s", exc)
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    tok = str(item.get("asset_id") or item.get("token_id") or "")
                    if tok:
                        books[tok] = item
        elif isinstance(data, dict):
            for tok, item in data.items():
                if isinstance(item, dict):
                    books[str(tok)] = item
        missing = [t for t in chunk if t not in books]
        for tok in missing:
            try:
                r = http.get(f"{CLOB_BASE}/book", params={"token_id": tok}, timeout=HTTP_TIMEOUT)
            except Exception:
                continue
            if getattr(r, "status_code", 0) != 200:
                continue
            try:
                item = r.json()
            except Exception:
                continue
            if isinstance(item, dict):
                books[tok] = item
    return books


def clob_winner_token(http: Any, condition_id: str) -> str | None:
    try:
        r = http.get(f"{CLOB_BASE}/markets/{condition_id}", timeout=15.0)
    except Exception:
        return None
    if getattr(r, "status_code", 0) != 200:
        return None
    try:
        data = r.json()
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    for tok in data.get("tokens") or []:
        if isinstance(tok, dict) and tok.get("winner"):
            tid = str(tok.get("token_id") or tok.get("tokenId") or "").strip()
            if tid:
                return tid
            outcome = str(tok.get("outcome") or "").strip()
            if outcome:
                return outcome
    if _truthy(data.get("closed")):
        return ""
    return None


def _schema_ready(conn: sqlite3.Connection) -> bool:
    row = conn.execute(
        "select 1 from sqlite_master where type = 'table' and name = 'paper_account'"
    ).fetchone()
    if row is None:
        return False
    acc = conn.execute("select cash from paper_account where id = 1").fetchone()
    return acc is not None


def _cash_equity(conn: sqlite3.Connection) -> tuple[float, float]:
    row = conn.execute("select cash from paper_account where id = 1").fetchone()
    cash = float(row[0]) if row is not None else START_CASH
    locked = 0.0
    try:
        open_rows = conn.execute("select shares from packages where status = 'open'")
    except sqlite3.OperationalError:
        return cash, cash
    for item in open_rows:
        locked += float(item["shares"]) * 1.0
    return cash, cash + locked


def _record_equity(conn: sqlite3.Connection, now: float) -> None:
    cash, equity = _cash_equity(conn)
    conn.execute(
        "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
        (_now_iso(now), round(cash, 4), round(equity, 4)),
    )


def _open_event_ids(conn: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute("select event_id from packages where status = 'open'")}


def evaluate_package(
    pkg: dict[str, Any],
    quotes: dict[str, dict[str, float | None]],
    books: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    legs = pkg["legs"]
    asks: list[float] = []
    rates: list[float] = []
    for leg in legs:
        ask = (quotes.get(leg["token"]) or {}).get("ask")
        if ask is None or not (0.0 < float(ask) < 1.0):
            return {**pkg, "decision": "skip", "reason": "missing_ask", "raw_sum": None, "net_sum": None, "shares": None}
        asks.append(float(ask))
        rates.append(float(leg["fee_rate"]))
    raw, net = package_cost(asks, rates)
    out = {**pkg, "asks": asks, "raw_sum": raw, "net_sum": net, "shares": None, "vwap": asks}
    if not pkg.get("complete"):
        out.update(decision="skip", reason=pkg.get("reason") or "incomplete")
        return out
    if raw >= 1.0 - 1e-12:
        out.update(decision="skip", reason="raw_sum_ge_1")
        return out
    if books is None:
        out.update(decision="need_books", reason="raw_below_1")
        return out
    min_order = MIN_SHARES
    depth_caps: list[float] = []
    vwaps: list[float] = []
    want = target_shares(asks, min_order)
    for i, leg in enumerate(legs):
        book = books.get(leg["token"])
        levels = book_levels(book)
        mo = _finite((book or {}).get("min_order_size")) if isinstance(book, dict) else None
        if mo is not None:
            min_order = max(min_order, mo)
        filled = walk_asks(levels, want)
        if filled is None:
            # глубина на лучшем уровне может быть меньше целевого лота
            best_sz = 0.0
            if levels:
                best_px = min(p for p, s in levels if 0 < p < 1)
                best_sz = sum(s for p, s in levels if abs(p - best_px) < 1e-12)
            depth_caps.append(best_sz)
            out.update(decision="skip", reason="thin_book", depth_shares=min(depth_caps) if depth_caps else 0.0)
            return out
        vwaps.append(filled[0])
        depth_caps.append(filled[1])
    want = target_shares(vwaps, min_order)
    vwaps = []
    for leg in legs:
        filled = walk_asks(book_levels(books.get(leg["token"])), want)
        if filled is None:
            out.update(decision="skip", reason="thin_book")
            return out
        vwaps.append(filled[0])
    raw_v, net_v = package_cost(vwaps, rates)
    out.update(raw_sum=raw_v, net_sum=net_v, vwap=vwaps, shares=want, depth_shares=want)
    if net_v >= 1.0 - 1e-12:
        out.update(decision="skip", reason="fees_eat_edge")
        return out
    out.update(decision="enter", reason="net_below_1")
    return out


def try_enter(conn: sqlite3.Connection, judged: dict[str, Any], now_iso: str) -> bool:
    if judged.get("decision") != "enter":
        return False
    shares = float(judged["shares"])
    vwaps = [float(x) for x in judged["vwap"]]
    rates = [float(leg["fee_rate"]) for leg in judged["legs"]]
    notionals = [shares * px for px in vwaps]
    fees = [calc_taker_fee(n, px, rate) for n, px, rate in zip(notionals, vwaps, rates)]
    cost = sum(notionals)
    fee = sum(fees)
    cash, equity = _cash_equity(conn)
    open_n = int(conn.execute("select count(*) from packages where status = 'open'").fetchone()[0])
    locked = equity - cash
    if open_n >= MAX_OPEN:
        judged["decision"] = "skip"
        judged["reason"] = "max_open"
        return False
    if judged["event_id"] in _open_event_ids(conn):
        judged["decision"] = "skip"
        judged["reason"] = "already_open"
        return False
    if locked + cost + fee > equity * MAX_EXPOSURE_PCT + 1e-9:
        judged["decision"] = "skip"
        judged["reason"] = "exposure"
        return False
    if cost + fee > cash + 1e-9:
        judged["decision"] = "skip"
        judged["reason"] = "cash"
        return False
    legs_out = []
    for leg, px, notional, leg_fee in zip(judged["legs"], vwaps, notionals, fees):
        legs_out.append({
            **leg,
            "ask": px,
            "notional": round(notional, 6),
            "fee": round(leg_fee, 6),
        })
    conn.execute("update paper_account set cash = cash - ? where id = 1", (cost + fee,))
    conn.execute(
        """insert into packages(event_id, event_slug, title, kind, shares, stake, cost, fee, raw_sum, net_sum,
                                legs_json, opened_at, status)
           values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
        (
            judged["event_id"], judged["event_slug"], judged["title"], judged["kind"],
            shares, round(cost + fee, 6), round(cost, 6), round(fee, 6),
            round(judged["raw_sum"], 6), round(judged["net_sum"], 6),
            json.dumps(legs_out, ensure_ascii=False), now_iso,
        ),
    )
    return True


def resolve_open(conn: sqlite3.Connection, http: Any, now_iso: str) -> int:
    closed = 0
    rows = conn.execute("select * from packages where status = 'open'").fetchall()
    for row in rows:
        legs = json.loads(row["legs_json"])
        winners = 0
        pending = False
        for leg in legs:
            win_tok = clob_winner_token(http, leg["condition_id"])
            if win_tok is None:
                pending = True
                break
            if win_tok == "":
                pending = True
                break
            won = win_tok == leg["token"] or win_tok.lower() == str(leg["label"]).lower()
            if row["kind"] == "yes_set" and win_tok.lower() == "yes":
                won = True
            if won:
                winners += 1
        if pending:
            continue
        shares = float(row["shares"])
        payout = shares * float(winners) if row["kind"] == "yes_set" else (shares if winners == 1 else 0.0)
        if row["kind"] == "binary":
            payout = shares if winners == 1 else 0.0
        pnl = payout - float(row["cost"]) - float(row["fee"])
        reason = "resolved_lock" if abs(payout - shares) < 1e-9 or (row["kind"] == "yes_set" and winners == 1) else "broken_set"
        if row["kind"] == "binary" and winners == 1:
            reason = "resolved_lock"
        conn.execute("update paper_account set cash = cash + ? where id = 1", (payout,))
        conn.execute(
            """update packages set status = 'closed', closed_at = ?, payout = ?, pnl = ?,
                   close_reason = ?, winners = ? where id = ?""",
            (now_iso, round(payout, 6), round(pnl, 6), reason, winners, row["id"]),
        )
        closed += 1
    return closed


def _bucket_ci_stats(returns: list[float]) -> dict[str, Any]:
    n = len(returns)
    if n == 0:
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None}
    mean = sum(returns) / n
    if n > 1:
        var = sum((x - mean) ** 2 for x in returns) / (n - 1)
        half = 1.96 * math.sqrt(var / n)
    else:
        half = float("inf")
    return {
        "n": n,
        "wins": sum(1 for r in returns if r > 0),
        "roi": round(mean, 4),
        "roi_lo": round(mean - half, 4) if n > 1 else None,
    }


def evaluate(conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        """select event_id, cost, fee, pnl, closed_at from packages
           where status = 'closed' and pnl is not null and cost > 0
           order by coalesce(closed_at, '') asc"""
    ).fetchall()
    by_event: dict[str, list[sqlite3.Row]] = {}
    for r in rows:
        by_event.setdefault(str(r["event_id"]), []).append(r)
    events: list[tuple[str, float]] = []
    for eid, items in by_event.items():
        rets = [float(i["pnl"]) / max(float(i["cost"]) + float(i["fee"]), 1e-9) for i in items]
        events.append((max(str(i["closed_at"] or "") for i in items), sum(rets) / len(rets)))
    events.sort(key=lambda x: x[0])
    cut = (2 * len(events)) // 3
    train = _bucket_ci_stats([e[1] for e in events[:cut]])
    test = _bucket_ci_stats([e[1] for e in events[cut:]])
    confirmed = bool(
        train["n"] >= 1 and (train["roi"] or 0) > 0
        and test["n"] >= MIN_CONFIRM and test["roi_lo"] is not None and test["roi_lo"] > 0
    )
    return {
        "total_packages": len(rows),
        "total_events": len(events),
        "all": _bucket_ci_stats([e[1] for e in events]),
        "train": train,
        "test": test,
        "min_confirm": MIN_CONFIRM,
        "confirmed": confirmed,
        "status": "ПОДТВЕРЖДЕНА" if confirmed else "ЭКСПЕРИМЕНТАЛЬНАЯ",
    }


def _scan_row(conn: sqlite3.Connection, ts: int, judged: dict[str, Any]) -> None:
    conn.execute(
        """insert into scans(ts, kind, event_id, event_slug, title, n_legs, raw_sum, net_sum,
                             complete, decision, reason, depth_shares)
           values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            ts, judged["kind"], judged["event_id"], judged["event_slug"], judged["title"],
            len(judged["legs"]),
            None if judged.get("raw_sum") is None else round(float(judged["raw_sum"]), 6),
            None if judged.get("net_sum") is None else round(float(judged["net_sum"]), 6),
            1 if judged.get("complete") else 0,
            judged.get("decision") or "skip",
            judged.get("reason") or "",
            judged.get("depth_shares"),
        ),
    )


def collect_packages(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    seen_binary: set[str] = set()
    for event in events:
        yes_set = parse_yes_set(event)
        if yes_set is not None:
            out.append(yes_set)
        for market in event.get("markets") or []:
            if not isinstance(market, dict):
                continue
            binary = parse_binary(event, market)
            if binary is None:
                continue
            key = binary["legs"][0]["condition_id"]
            if key in seen_binary:
                continue
            seen_binary.add(key)
            out.append(binary)
    return out


def run_once(conn: sqlite3.Connection, http: Any, now: float | None = None, do_resolve: bool = True) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    now_i = int(now_f)
    now_iso = _now_iso(now_f)
    events = fetch_events(http)
    packages = collect_packages(events)
    tokens = [leg["token"] for pkg in packages for leg in pkg["legs"]]
    quotes = fetch_quotes(http, tokens)
    judged_list: list[dict[str, Any]] = []
    need_books: list[dict[str, Any]] = []
    for pkg in packages:
        judged = evaluate_package(pkg, quotes, books=None)
        if judged.get("decision") == "need_books":
            need_books.append(pkg)
        else:
            judged_list.append(judged)
    books = fetch_books(http, [leg["token"] for pkg in need_books for leg in pkg["legs"]]) if need_books else {}
    entered = 0
    with conn:
        for pkg in need_books:
            judged_list.append(evaluate_package(pkg, quotes, books=books))
        judged_list.sort(key=lambda r: (r.get("net_sum") is None, r.get("net_sum") or 9.0))
        for judged in judged_list:
            if judged.get("decision") == "enter":
                if try_enter(conn, judged, now_iso):
                    entered += 1
                    judged["decision"] = "entered"
            raw = judged.get("raw_sum")
            if raw is not None and (
                judged.get("decision") in {"enter", "entered"}
                or float(raw) < 1.005
                or (not judged.get("complete") and float(raw) < 1.02)
            ):
                _scan_row(conn, now_i, judged)
        resolved = resolve_open(conn, http, now_iso) if do_resolve else 0
        set_meta(conn, "last_cycle_at", now_iso, now_iso)
        set_meta(conn, "last_events", str(len(events)), now_iso)
        set_meta(conn, "last_packages", str(len(packages)), now_iso)
        set_meta(conn, "last_entered", str(entered), now_iso)
        _record_equity(conn, now_f)
        conn.execute("delete from scans where ts < ?", (now_i - 3 * 86400,))
    complete_n = sum(1 for p in packages if p.get("complete"))
    raw_below = sum(1 for j in judged_list if j.get("complete") and j.get("raw_sum") is not None and j["raw_sum"] < 1)
    net_below = sum(1 for j in judged_list if j.get("decision") in {"enter", "entered"} or (
        j.get("complete") and j.get("net_sum") is not None and j["net_sum"] < 1
    ))
    return {
        "events": len(events),
        "packages": len(packages),
        "complete": complete_n,
        "raw_below_1": raw_below,
        "net_below_1": net_below,
        "entered": entered,
        "resolved": resolved,
        "quotes": len(quotes),
    }


def summary(conn: sqlite3.Connection, now: float | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
    cash, equity = _cash_equity(conn)
    open_rows = [dict(r) for r in conn.execute(
        "select * from packages where status = 'open' order by id desc"
    )]
    closed_rows = [dict(r) for r in conn.execute(
        "select * from packages where status = 'closed' order by id desc limit 40"
    )]
    for row in open_rows + closed_rows:
        row["legs"] = json.loads(row.pop("legs_json"))
    last_ts = get_meta(conn, "last_cycle_at")
    last_unix = None
    if last_ts:
        try:
            last_unix = datetime.fromisoformat(last_ts).timestamp()
        except ValueError:
            last_unix = None
    last_scan_ts = conn.execute("select max(ts) from scans").fetchone()[0]
    recent = []
    if last_scan_ts is not None:
        recent = [dict(r) for r in conn.execute(
            """select ts, kind, event_slug, title, n_legs, raw_sum, net_sum, complete, decision, reason
               from scans where ts = ? order by raw_sum is null, raw_sum asc, id desc limit 40""",
            (last_scan_ts,),
        )]
    curve = [dict(r) for r in conn.execute(
        "select observed_at, cash, equity from equity_snapshots order by id desc limit 400"
    )]
    curve.reverse()
    closed_pnl = float(conn.execute(
        "select coalesce(sum(pnl), 0) from packages where status = 'closed'"
    ).fetchone()[0])
    fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from packages").fetchone()[0])
    wins = int(conn.execute(
        "select count(*) from packages where status = 'closed' and coalesce(pnl, 0) > 0"
    ).fetchone()[0])
    losses = int(conn.execute(
        "select count(*) from packages where status = 'closed' and coalesce(pnl, 0) <= 0"
    ).fetchone()[0])
    start = START_CASH
    return {
        "online": last_unix is not None and (now_f - last_unix) < POLL_INTERVAL * 4,
        "lastTs": last_unix,
        "ageSec": None if last_unix is None else int(now_f - last_unix),
        "events": int(get_meta(conn, "last_events") or 0),
        "packages": int(get_meta(conn, "last_packages") or 0),
        "enteredLast": int(get_meta(conn, "last_entered") or 0),
        "paper": {
            "start": start,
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
            "perf": compute_perf(start, equity - start, acc["started_at"] if acc else None, now_ts=now_f),
        },
        "evaluation": evaluate(conn),
        "recentScans": recent,
    }


def dashboard_summary(path: Path | None = None) -> dict[str, Any]:
    target = Path(path) if path is not None else db_path()
    empty_eval = {
        "total_packages": 0, "total_events": 0,
        "all": _bucket_ci_stats([]), "train": _bucket_ci_stats([]), "test": _bucket_ci_stats([]),
        "min_confirm": MIN_CONFIRM, "confirmed": False, "status": "ЭКСПЕРИМЕНТАЛЬНАЯ",
    }
    empty = {
        "online": False, "lastTs": None, "ageSec": None, "events": 0, "packages": 0, "enteredLast": 0,
        "paper": {
            "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "locked": 0.0,
            "closedPnl": 0.0, "feesPaid": 0.0, "wins": 0, "losses": 0,
            "open": [], "closed": [], "curve": [],
            "perf": compute_perf(START_CASH, 0.0, _now_iso()),
        },
        "evaluation": empty_eval,
        "recentScans": [],
    }
    if not target.exists():
        return empty
    conn = connect(target, readonly=True)
    try:
        if not _schema_ready(conn):
            return empty
        return summary(conn, time.time())
    finally:
        conn.close()


def _cycle(path: Path, now: float, do_resolve: bool) -> dict[str, Any]:
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=True) as http:
            return run_once(conn, http, now=now, do_resolve=do_resolve)
    finally:
        conn.close()


async def run_loop(resolve_client: Any = None) -> None:
    log.info("bundle-arb: старт бумажного арбитража пакетов (старт %.0f $, база %s)", START_CASH, db_path())
    last_resolve = 0.0
    while True:
        try:
            now = time.time()
            do_res = (now - last_resolve) >= RESOLVE_EVERY
            res = await asyncio.to_thread(_cycle, db_path(), now, do_res)
            if do_res:
                last_resolve = now
            log.info(
                "bundle-arb цикл: events=%d packages=%d complete=%d raw<1=%d net<1=%d entered=%d resolved=%d",
                res["events"], res["packages"], res["complete"], res["raw_below_1"],
                res["net_below_1"], res["entered"], res["resolved"],
            )
        except Exception:
            log.warning("bundle-arb цикл: ошибка", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


def _self_check() -> None:
    raw, net = package_cost([0.48, 0.49], [0.0, 0.0])
    assert abs(raw - 0.97) < 1e-12 and abs(net - 0.97) < 1e-12
    raw, net = package_cost([0.08, 0.77, 0.07, 0.069], [0.05, 0.05, 0.05, 0.05])
    assert raw < 1.0 and net > 1.0
    event = {
        "id": "e1", "slug": "fdv-above", "title": "FDV above",
        "negRisk": False, "markets": [
            {"closed": False, "active": True, "conditionId": "c1",
             "question": "above 100", "outcomes": '["Yes","No"]', "clobTokenIds": '["y1","n1"]'},
            {"closed": False, "active": True, "conditionId": "c2",
             "question": "above 200", "outcomes": '["Yes","No"]', "clobTokenIds": '["y2","n2"]'},
        ],
    }
    assert parse_yes_set(event) is None
    nested_ok = parse_binary(event, event["markets"][0])
    assert nested_ok is not None and nested_ok["kind"] == "binary"
    aug = {
        "id": "e2", "slug": "next-minister", "title": "Next minister",
        "negRisk": True, "negRiskAugmented": True,
        "markets": [
            {"closed": False, "active": True, "conditionId": "a", "groupItemTitle": "Ann",
             "question": "Ann", "outcomes": ["Yes", "No"], "clobTokenIds": ["ya", "na"],
             "feeSchedule": {"rate": 0.05}},
            {"closed": False, "active": True, "conditionId": "b", "groupItemTitle": "Bob",
             "question": "Bob", "outcomes": ["Yes", "No"], "clobTokenIds": ["yb", "nb"],
             "feeSchedule": {"rate": 0.05}},
        ],
    }
    parsed = parse_yes_set(aug)
    assert parsed is not None and parsed["complete"] is False
    weather = {
        "id": "e3", "slug": "highest-temperature-in-london", "title": "Highest temperature in London",
        "negRisk": True, "negRiskAugmented": True,
        "markets": [
            {"closed": False, "active": True, "conditionId": "t1", "groupItemTitle": "8°C or below",
             "question": "8 or below", "outcomes": ["Yes", "No"], "clobTokenIds": ["y1", "n1"],
             "feeSchedule": {"rate": 0.01}},
            {"closed": False, "active": True, "conditionId": "t2", "groupItemTitle": "9°C",
             "question": "9", "outcomes": ["Yes", "No"], "clobTokenIds": ["y2", "n2"],
             "feeSchedule": {"rate": 0.01}},
            {"closed": False, "active": True, "conditionId": "t3", "groupItemTitle": "10°C or higher",
             "question": "10 or higher", "outcomes": ["Yes", "No"], "clobTokenIds": ["y3", "n3"],
             "feeSchedule": {"rate": 0.01}},
        ],
    }
    w = parse_yes_set(weather)
    assert w is not None and w["complete"] is True
    walked = walk_asks([(0.40, 3.0), (0.41, 10.0)], 5.0)
    assert walked is not None and abs(walked[0] - (3 * 0.40 + 2 * 0.41) / 5) < 1e-12
    assert walk_asks([(0.40, 2.0)], 5.0) is None

    with tempfile.TemporaryDirectory() as tmp:
        conn = connect(Path(tmp) / "bundle.sqlite")
        try:
            init_db(conn)
            quotes = {
                "y": {"ask": 0.48, "bid": 0.47},
                "n": {"ask": 0.49, "bid": 0.48},
            }
            pkg = {
                "kind": "binary", "event_id": "btc", "event_slug": "btc", "title": "Up or Down",
                "complete": True, "reason": "", "payout_per_share": 1.0,
                "legs": [
                    {"label": "Up", "token": "y", "condition_id": "c", "fee_rate": 0.0},
                    {"label": "Down", "token": "n", "condition_id": "c", "fee_rate": 0.0},
                ],
            }
            books = {
                "y": {"asks": [{"price": "0.48", "size": "20"}], "min_order_size": 5},
                "n": {"asks": [{"price": "0.49", "size": "20"}], "min_order_size": 5},
            }
            judged = evaluate_package(pkg, quotes, books)
            assert judged["decision"] == "enter", judged
            now_iso = _now_iso()
            assert try_enter(conn, judged, now_iso)
            cash = float(conn.execute("select cash from paper_account where id=1").fetchone()[0])
            assert cash < START_CASH
            conn.execute(
                "update packages set status='closed', closed_at=?, payout=shares, pnl=shares-cost-fee, "
                "close_reason='resolved_lock', winners=1 where status='open'",
                (now_iso,),
            )
            # simulate payout credit as resolve would
            row = conn.execute("select shares, cost, fee from packages").fetchone()
            conn.execute("update paper_account set cash = cash + ?", (float(row["shares"]),))
            ev = evaluate(conn)
            assert ev["total_events"] == 1
            assert ev["status"] == "ЭКСПЕРИМЕНТАЛЬНАЯ"
        finally:
            conn.close()
    print("bundle_arb self-check OK")


def main(argv: list[str] | None = None) -> int:
    args_list = list(argv if argv is not None else sys.argv[1:])
    if args_list == ["--self-check"]:
        _self_check()
        return 0
    parser = argparse.ArgumentParser(description="Бумажный арбитраж пакетов исходов")
    parser.add_argument("cmd", nargs="?", default="status", choices=("once", "status"))
    args = parser.parse_args(args_list)
    path = db_path()
    if args.cmd == "status":
        print(json.dumps(dashboard_summary(path), ensure_ascii=False, indent=2))
        return 0
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=True) as http:
            res = run_once(conn, http)
        print(json.dumps({"result": res, "summary": summary(conn)["paper"]}, ensure_ascii=False, indent=2, default=str))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    raise SystemExit(main())
