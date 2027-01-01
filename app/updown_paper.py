"""Бумажная стратегия «фаворит 4h ≥ 0.90» на BTC Up/Down.

Отдельная база data/updown_paper.sqlite, старт $100. Живые ордера НЕ ставит и другие
книги не трогает. Стратегия найдена в анализе 4h-окон (`polyhistory-4h.sqlite`):
покупать сторону с ценой ≥ 0.90, тейкер по ask, комиссия крипто-фьючерса 1%.
С 30.12.2026 добавлены фильтры из проверки 2/3→1/3: вход не раньше чем через 1 ч окна
(поздний вход) и только при размахе BTC в окне ≤ $300 (спокойные окна; test ROI +4.3%
на n=154 против +1.0% у базы).

Подтверждение: 2/3 подбор → 1/3 проверка по закрытым ставкам, n ≥ 30 и roi_lo > 0
на проверке, при положительном подборе. До этого статус — ЭКСПЕРИМЕНТАЛЬНАЯ.

Команды:
  python -m app.updown_paper once
  python -m app.updown_paper status
  python -m app.updown_paper --self-check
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
    from app.poly_fees import FEE_RATE_LOW, calc_taker_fee
    from app.timeframes import TF_4H
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_LOW, calc_taker_fee
    from timeframes import TF_4H

log = logging.getLogger("updown_paper")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
BINANCE_KLINES = "https://api.binance.com/api/v3/klines"

START_CASH = 100.0
MIN_ASK = 0.90
# Поздний вход (после 1 ч окна) + отсечка разболтанных окон: размах BTC в окне ≤ $300.
# Проверка 2/3→1/3 на 4h-данных: test ROI +4.31% (n=154, t=2.53) против +1.04% у базы.
MIN_ENTRY_OFFSET = 3600.0
MAX_WINDOW_RANGE = 300.0
# Стоп по рынку: продаём сторону, если её bid упал до 0.40 или ниже (резкое падение котировки,
# рынок уже «сдал» сторону). Проверка 2/3→1/3: test ROI +4.72% (t=3.58) против +4.31% (t=2.53) без стопа.
STOP_BID = 0.40
# Пауза перед стопом: сразу после входа две-три минуты могут быть пилой, которой ещё нет
# в 1-минутной истории тиков. По 4h-данным задержка 15–30 мин улучшает и основной (тест ROI
# +4.72%→+5.72%/t 5.0), и широкий (тест +2.97%→+3.79%/t 3.5) сценарии. В бумаге цикл 60 с —
# ставим 120 с (2 цикла), чтобы не ловить мгновенный прокол.
STOP_DELAY_SEC = 120.0
MIN_SHARES = 5.0
MIN_STAKE = 1.0
STAKE_PCT = 0.02
FEE_RATE = FEE_RATE_LOW
POLL_INTERVAL = 60.0
RESOLVE_EVERY = 120.0
MIN_CONFIRM = 30
HTTP_TIMEOUT = 15.0

SCHEMA_SQL = """
create table if not exists paper_account (
  id integer primary key check (id = 1),
  cash real not null,
  started_at text not null
);
create table if not exists windows (
  start_ts integer primary key,
  end_ts integer not null,
  slug text not null,
  condition_id text,
  up_token text,
  down_token text,
  price_to_beat real,
  outcome text,
  resolved_at text,
  updated_at text not null
);
create table if not exists paper_bets (
  condition_id text primary key,
  start_ts integer not null,
  end_ts integer not null,
  title text not null,
  side text not null,
  entry_ask real not null,
  entry_mid real,
  price_to_beat real,
  window_range real,
  stake real not null,
  shares real not null,
  fee real not null default 0,
  mark real,
  opened_at text not null,
  status text not null default 'open',
  closed_at text,
  payout real,
  pnl real,
  close_reason text not null default ''
);
create index if not exists ud_bets_status_idx on paper_bets(status, closed_at);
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
    raw = (os.environ.get("UPDOWN_PAPER_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "updown_paper.sqlite"
    return ROOT / "data" / "updown_paper.sqlite"


def db_path_wide() -> Path:
    """Контрольная книга «частые ставки»: размах окна ≤ $500 (вместо $300)."""
    raw = (os.environ.get("UPDOWN_WIDE_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "updown_wide.sqlite"


# Настройки контрольной книги «частые ставки» (тест 2/3→1/3: n=347, ROI +2.97%, t=2.67).
WIDE_MAX_RANGE = 500.0
WIDE_STOP_BID = 0.40
WIDE_MIN_ASK = 0.90
WIDE_MIN_ENTRY_OFFSET = 3600.0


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
    cols = {r[1] for r in conn.execute("pragma table_info(paper_bets)")}
    if "window_range" not in cols:
        conn.execute("alter table paper_bets add column window_range real")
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


def parse_window(event: dict[str, Any], start: int) -> dict[str, Any] | None:
    """Событие Gamma 4h -> токены Up/Down, condition_id, price_to_beat, исход."""
    market = (event.get("markets") or [None])[0]
    if not isinstance(market, dict):
        return None
    outcomes = [str(x).strip() for x in _as_list(market.get("outcomes"))]
    tokens = [str(x) for x in _as_list(market.get("clobTokenIds"))]
    if len(outcomes) != 2 or len(tokens) != 2:
        return None
    up_idx = next((i for i, o in enumerate(outcomes) if o.lower() == "up"), None)
    down_idx = next((i for i, o in enumerate(outcomes) if o.lower() == "down"), None)
    if up_idx is None or down_idx is None:
        return None
    meta = event.get("eventMetadata") or {}
    outcome = None
    if market.get("closed"):
        prices = _as_list(market.get("outcomePrices"))
        if len(prices) == 2:
            up_p = _finite(prices[up_idx])
            if up_p is not None and up_p >= 0.99:
                outcome = "Up"
            elif up_p is not None and up_p <= 0.01:
                outcome = "Down"
    return {
        "start_ts": int(start),
        "end_ts": int(TF_4H.next_start(start)),
        "slug": str(event.get("slug") or TF_4H.slug_for(start)),
        "condition_id": str(market.get("conditionId") or "").strip() or None,
        "up_token": tokens[up_idx],
        "down_token": tokens[down_idx],
        "price_to_beat": _finite(meta.get("priceToBeat")),
        "outcome": outcome,
        "title": str(market.get("question") or event.get("title") or "Bitcoin Up or Down 4h"),
    }


def fetch_event(http: httpx.Client, start: int, tf=TF_4H) -> dict[str, Any] | None:
    try:
        r = http.get(f"{GAMMA_BASE}/events", params={"slug": tf.slug_for(start)}, timeout=HTTP_TIMEOUT)
    except Exception as exc:
        log.warning("gamma %s: %s", start, exc)
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
    except Exception:
        return None
    if not isinstance(data, list) or not data:
        return None
    return data[0] if isinstance(data[0], dict) else None


def fetch_quotes(http: httpx.Client, tokens: list[str]) -> dict[str, dict[str, float | None]]:
    quotes: dict[str, dict[str, float | None]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    if not uniq:
        return quotes
    body = []
    for tok in uniq:
        body.append({"token_id": tok, "side": "BUY"})
        body.append({"token_id": tok, "side": "SELL"})
    try:
        r = http.post(f"{CLOB_BASE}/prices", json=body, timeout=HTTP_TIMEOUT)
    except Exception as exc:
        log.warning("clob prices: %s", exc)
        return quotes
    if r.status_code != 200:
        return quotes
    try:
        data = r.json()
    except Exception:
        return quotes
    if isinstance(data, dict):
        for tok, sides in data.items():
            if isinstance(sides, dict):
                quotes[str(tok)] = {"bid": _finite(sides.get("BUY")), "ask": _finite(sides.get("SELL"))}
    return quotes


def window_stats(http: httpx.Client, start: int, now: float) -> tuple[float, float] | None:
    """Размах и последняя закрытая цена BTC от старта окна до сейчас (без текущей минуты)."""
    end = min(int(now) - 60, start + 14400)
    if end <= start:
        return None
    params = {"symbol": "BTCUSDT", "interval": "1m", "startTime": start * 1000, "endTime": end * 1000, "limit": 300}
    try:
        r = http.get(BINANCE_KLINES, params=params, timeout=HTTP_TIMEOUT)
        if r.status_code != 200:
            return None
        rows = r.json()
    except Exception as exc:
        log.warning("binance klines %s: %s", start, exc)
        return None
    if not isinstance(rows, list) or not rows:
        return None
    closes = [_finite(k[4]) for k in rows if isinstance(k, list) and len(k) > 4]
    closes = [c for c in closes if c is not None]
    if len(closes) < 2:
        return None
    return max(closes) - min(closes), closes[-1]


def clob_winner(http: httpx.Client, condition_id: str) -> str | None:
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
            outcome = str(tok.get("outcome") or "")
            if outcome.lower() in ("up", "down"):
                return "Up" if outcome.lower() == "up" else "Down"
    return None


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


def _stake_for(equity: float, cash: float, ask: float) -> float | None:
    """~2% equity, не меньше $1 и 5 шаров (минимум ордера Polymarket CLOB)."""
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


def _stop_bet(conn: sqlite3.Connection, bet: sqlite3.Row, bid: float, now_iso: str) -> None:
    """Стоп по рынку: продаём шары по bid (тейкер, комиссия на продажу)."""
    shares = float(bet["shares"])
    gross = shares * bid
    fee = calc_taker_fee(gross, bid, FEE_RATE)
    proceeds = max(0.0, gross - fee)
    pnl = proceeds - float(bet["stake"]) - float(bet["fee"])
    conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
    conn.execute(
        """update paper_bets
           set status = 'closed', closed_at = ?, payout = ?, pnl = ?,
               mark = ?, close_reason = 'stop_loss'
           where condition_id = ?""",
        (now_iso, round(proceeds, 4), round(pnl, 4), round(bid, 4), bet["condition_id"]),
    )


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


def run_once(conn: sqlite3.Connection, http: httpx.Client, now: float | None = None,
             *, max_range: float | None = None, stop_bid: float | None = None,
             min_ask: float | None = None, min_offset: float | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    now_iso = _now_iso(now_f)
    cur_start = TF_4H.window_start(now_f)
    prev_start = TF_4H.prev_start(cur_start)
    max_range_val = MAX_WINDOW_RANGE if max_range is None else float(max_range)
    stop_bid_val = STOP_BID if stop_bid is None else float(stop_bid)
    min_ask_val = MIN_ASK if min_ask is None else float(min_ask)
    min_offset_val = MIN_ENTRY_OFFSET if min_offset is None else float(min_offset)
    entered = 0
    resolved = 0
    stopped = 0
    skipped_range = 0

    with conn:
        # 1. Текущее окно: запись метаданных, котировки, вход/маркировка
        ev = fetch_event(http, cur_start)
        window = parse_window(ev, cur_start) if ev else None
        if window is not None:
            conn.execute(
                """insert into windows(start_ts, end_ts, slug, condition_id, up_token, down_token,
                                       price_to_beat, outcome, updated_at)
                   values (?, ?, ?, ?, ?, ?, ?, ?, ?)
                   on conflict(start_ts) do update set
                     end_ts = excluded.end_ts, slug = excluded.slug,
                     condition_id = excluded.condition_id,
                     up_token = excluded.up_token, down_token = excluded.down_token,
                     price_to_beat = coalesce(excluded.price_to_beat, windows.price_to_beat),
                     outcome = coalesce(excluded.outcome, windows.outcome),
                     updated_at = excluded.updated_at""",
                (window["start_ts"], window["end_ts"], window["slug"], window["condition_id"],
                 window["up_token"], window["down_token"], window["price_to_beat"],
                 window["outcome"], now_iso),
            )
            quotes = fetch_quotes(http, [window["up_token"], window["down_token"]])
            up = quotes.get(window["up_token"]) or {}
            dn = quotes.get(window["down_token"]) or {}
            best = None
            for side, tok_key in (("Up", "up"), ("Down", "down")):
                q = up if side == "Up" else dn
                ask = q.get("ask")
                if ask is None or not (0.0 < ask < 1.0):
                    continue
                if best is None or ask > best[0]:
                    best = (ask, side, q.get("bid"))
            open_bet = conn.execute(
                "select condition_id from paper_bets where start_ts = ?", (cur_start,)
            ).fetchone()
            offset = now_f - cur_start
            if open_bet is None and best is not None and offset >= min_offset_val:
                ask, side, bid = best
                stats = window_stats(http, cur_start, now_f)
                rng = None if stats is None else stats[0]
                # Отсечка разболтанных окон: путь BTC от старта шире max_range — не входим
                calm = rng is not None and rng <= max_range_val
                if rng is not None and not calm:
                    skipped_range += 1
                if calm and ask >= min_ask_val and ask < 1.0:
                    _cash, equity = _balances(conn)
                    stake = _stake_for(equity, _cash, ask)
                    if stake is not None and window["condition_id"]:
                        shares = stake / ask
                        fee = calc_taker_fee(stake, ask, FEE_RATE)
                        mid = (bid + ask) / 2.0 if bid is not None else ask
                        conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
                        conn.execute(
                            """insert or ignore into paper_bets(
                                 condition_id, start_ts, end_ts, title, side, entry_ask, entry_mid,
                                 price_to_beat, window_range, stake, shares, fee, mark, opened_at, status)
                               values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                            (window["condition_id"], cur_start, window["end_ts"], window["title"], side,
                             ask, round(mid, 4), window["price_to_beat"], round(rng, 2), stake,
                             round(shares, 6), round(fee, 6), round(mid, 4), now_iso),
                        )
                        entered += 1
            # маркировка открытой ставки текущего окна + стоп по рынку
            bet = conn.execute(
                "select * from paper_bets where status = 'open' and start_ts = ?", (cur_start,)
            ).fetchone()
            if bet is not None:
                q = up if bet["side"] == "Up" else dn
                bid, ask = q.get("bid"), q.get("ask")
                mk = (bid + ask) / 2.0 if (bid is not None and ask is not None) else (ask if ask is not None else bid)
                if mk is not None and 0.0 < mk < 1.0:
                    conn.execute(
                        "update paper_bets set mark = ? where condition_id = ?",
                        (round(mk, 4), bet["condition_id"]),
                    )
                # Стоп только после "карантина" STOP_DELAY_SEC от входа: две минуты после покупки
                # (15–30 мин по истории) — пила цены; ждём, пока рынок действительно "сдаст" сторону.
                opened_at = bet["opened_at"]
                elapsed = None
                try:
                    elapsed = now_f - datetime.fromisoformat(str(opened_at)).timestamp()
                except ValueError:
                    elapsed = None
                if (bid is not None and 0.0 < bid <= stop_bid_val
                        and (elapsed is None or elapsed >= STOP_DELAY_SEC)):
                    _stop_bet(conn, bet, float(bid), now_iso)
                    stopped += 1

        # 2. Резолв закрытых окон (текущее, если закрылось, и предыдущее)
        for start in (cur_start, prev_start):
            w = conn.execute("select * from windows where start_ts = ?", (start,)).fetchone()
            bet = conn.execute(
                "select * from paper_bets where start_ts = ? and status = 'open'", (start,)
            ).fetchone()
            if bet is None:
                continue
            if now_f < int(bet["end_ts"]):
                continue
            winner = None
            if bet["condition_id"]:
                winner = clob_winner(http, bet["condition_id"])
            if winner is None:
                ev2 = fetch_event(http, start)
                w2 = parse_window(ev2, start) if ev2 else None
                if w2 is not None and w2["outcome"] in ("Up", "Down"):
                    winner = w2["outcome"]
                    conn.execute(
                        "update windows set outcome = ?, resolved_at = ?, updated_at = ? where start_ts = ?",
                        (winner, now_iso, now_iso, start),
                    )
            if winner is None:
                continue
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
            resolved += 1

        set_meta(conn, "last_cycle_at", now_iso, now_iso)
        _record_equity(conn, now_f)

    return {"start": cur_start, "entered": entered, "resolved": resolved,
            "stopped": stopped, "skippedRange": skipped_range}


def summary(conn: sqlite3.Connection, now: float | None = None,
            *, min_offset: float | None = None, max_range: float | None = None,
            stop_bid: float | None = None, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    now_f = time.time() if now is None else float(now)
    acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
    cash, equity = _balances(conn)
    open_rows = [dict(r) for r in conn.execute(
        "select * from paper_bets where status = 'open' order by start_ts desc"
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
    cur_start = TF_4H.window_start(now_f)
    cur = conn.execute("select * from windows where start_ts = ?", (cur_start,)).fetchone()
    return {
        "online": last_unix is not None and (now_f - last_unix) < POLL_INTERVAL * 4,
        "lastTs": last_unix,
        "ageSec": None if last_unix is None else int(now_f - last_unix),
        "window": {
            "start": cur_start,
            "end": int(TF_4H.next_start(cur_start)),
            "offset": int(now_f - cur_start),
            "priceToBeat": cur["price_to_beat"] if cur is not None else None,
            "entryOffset": int(min_offset if min_offset is not None else MIN_ENTRY_OFFSET),
            "maxRange": float(max_range if max_range is not None else MAX_WINDOW_RANGE),
            "stopBid": float(stop_bid if stop_bid is not None else STOP_BID),
            "stopDelaySec": int(STOP_DELAY_SEC),
        },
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


def dashboard_summary(path: Path | None = None, *,
                      wide: bool = False) -> dict[str, Any]:
    target = Path(path) if path is not None else (db_path_wide() if wide else db_path())
    max_range = WIDE_MAX_RANGE if wide else MAX_WINDOW_RANGE
    stop_bid = WIDE_STOP_BID if wide else STOP_BID
    min_ask = WIDE_MIN_ASK if wide else MIN_ASK
    min_offset = WIDE_MIN_ENTRY_OFFSET if wide else MIN_ENTRY_OFFSET
    empty_eval = {
        "total_bets": 0, "all": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "train": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None},
        "min_confirm": MIN_CONFIRM, "confirmed": False, "status": "ЭКСПЕРИМЕНТАЛЬНАЯ",
    }
    empty = {
        "online": False, "lastTs": None, "ageSec": None,
        "window": {"start": 0, "end": 0, "offset": 0, "priceToBeat": None,
                   "entryOffset": int(min_offset), "maxRange": float(max_range),
                   "stopBid": float(stop_bid), "stopDelaySec": int(STOP_DELAY_SEC)},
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
        return summary(conn, time.time(), min_offset=min_offset, max_range=max_range, stop_bid=stop_bid)
    finally:
        conn.close()


def dashboard_summary_wide(path: Path | None = None) -> dict[str, Any]:
    """Контрольная книга «частые ставки»: размах окна ≤ $500."""
    return dashboard_summary(path, wide=True)


def _cycle(path: Path, now: float, *, max_range: float | None = None,
           stop_bid: float | None = None, min_ask: float | None = None,
           min_offset: float | None = None) -> dict[str, Any]:
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, trust_env=False) as http:
            return run_once(conn, http, now=now, max_range=max_range, stop_bid=stop_bid,
                            min_ask=min_ask, min_offset=min_offset)
    finally:
        conn.close()


async def run_loop(resolve_client: Any = None) -> None:
    log.info("updown-paper: старт (старт %.0f $, база %s)", START_CASH, db_path())
    last_resolve = 0.0
    while True:
        try:
            now = time.time()
            res = await asyncio.to_thread(_cycle, db_path(), now)
            last_resolve = now
            log.info(
                "updown-paper цикл: start=%s entered=%d resolved=%d stopped=%d skipped_range=%d",
                res["start"], res["entered"], res["resolved"], res.get("stopped", 0),
                res.get("skippedRange", 0),
            )
        except Exception:
            log.warning("ошибка цикла updown-paper", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


async def run_loop_wide(resolve_client: Any = None) -> None:
    """Контрольная книга «частые ставки»: размах окна ≤ $500 (тест ROI +2.97%, n=347)."""
    log.info("updown-wide: старт (старт %.0f $, база %s, размах ≤ %.0f $)",
             START_CASH, db_path_wide(), WIDE_MAX_RANGE)
    while True:
        try:
            now = time.time()
            res = await asyncio.to_thread(
                _cycle, db_path_wide(), now,
                max_range=WIDE_MAX_RANGE, stop_bid=WIDE_STOP_BID,
                min_ask=WIDE_MIN_ASK, min_offset=WIDE_MIN_ENTRY_OFFSET,
            )
            log.info(
                "updown-wide цикл: start=%s entered=%d resolved=%d stopped=%d skipped_range=%d",
                res["start"], res["entered"], res["resolved"], res.get("stopped", 0),
                res.get("skippedRange", 0),
            )
        except Exception:
            log.warning("ошибка цикла updown-wide", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


def _self_check() -> None:
    folder = Path(tempfile.mkdtemp())
    conn = connect(folder / "updown_paper.sqlite")
    init_db(conn)
    t0 = 1_790_000_000.0  # внутри 4h-окна
    start = TF_4H.window_start(t0)
    end = TF_4H.next_start(start)

    class FakeHttp:
        def __init__(self) -> None:
            self.event = {
                "slug": TF_4H.slug_for(start),
                "eventMetadata": {"priceToBeat": 49050.0},
                "markets": [{
                    "question": "Bitcoin Up or Down 4h",
                    "conditionId": "c1",
                    "outcomes": ["Up", "Down"],
                    "clobTokenIds": ["tu", "td"],
                    "closed": False,
                    "outcomePrices": ["0.5", "0.5"],
                }],
            }
            self.quotes = {"tu": {"BUY": "0.91", "SELL": "0.92"}, "td": {"BUY": "0.08", "SELL": "0.09"}}
            self.winner = None

        def get(self, url, params=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            if "/events" in url:
                return R([self.event])
            if "/markets/" in url:
                return R({"tokens": [{"outcome": "Up", "winner": self.winner == "Up"},
                                     {"outcome": "Down", "winner": self.winner == "Down"}]})
            if "binance" in url:
                return R([[0, 0, 0, 0, 49000.0, 0], [0, 0, 0, 0, 49250.0, 0], [0, 0, 0, 0, 49200.0, 0]])
            return R({})

        def post(self, url, json=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            return R(self.quotes)

    http = FakeHttp()
    r1 = run_once(conn, http, now=start + 60)
    assert r1["entered"] == 0  # вход только после 1 ч окна
    r1b = run_once(conn, http, now=start + 3700)
    assert r1b["entered"] == 1, r1b
    bet = conn.execute("select * from paper_bets").fetchone()
    assert bet["side"] == "Up" and bet["entry_ask"] == 0.92
    assert abs(bet["shares"] * bet["entry_ask"] - bet["stake"]) < 1e-6
    assert bet["window_range"] == 250.0
    # второй вход в том же окне запрещён
    r2 = run_once(conn, http, now=start + 3800)
    assert r2["entered"] == 0
    # резолв
    http.winner = "Up"
    r3 = run_once(conn, http, now=end + 10)
    assert r3["resolved"] == 1
    s = summary(conn, end + 20)
    assert s["paper"]["wins"] == 1 and s["paper"]["equity"] > START_CASH
    json.dumps(s, allow_nan=False)

    # стоп: bid стороны упал до 0.40 — продаём и закрываем ставку
    http2 = FakeHttp()
    conn_stop = connect(folder / "stop.sqlite")
    init_db(conn_stop)
    assert run_once(conn_stop, http2, now=start + 3700)["entered"] == 1
    http2.quotes = {"tu": {"BUY": "0.25", "SELL": "0.26"}, "td": {"BUY": "0.74", "SELL": "0.75"}}
    rs = run_once(conn_stop, http2, now=start + 4000)
    assert rs["stopped"] == 1 and rs["entered"] == 0
    row = conn_stop.execute("select * from paper_bets").fetchone()
    assert row["status"] == "closed" and row["close_reason"] == "stop_loss" and row["pnl"] < 0

    # короткий/высокий порог: ниже 0.90 не входим
    conn2 = connect(folder / "b.sqlite")
    init_db(conn2)
    http.quotes = {"tu": {"BUY": "0.85", "SELL": "0.86"}, "td": {"BUY": "0.14", "SELL": "0.15"}}
    r4 = run_once(conn2, http, now=start + 3700)
    assert r4["entered"] == 0

    # разболтанное окно: размах BTC больше $300 — пропускаем
    conn3 = connect(folder / "c.sqlite")
    init_db(conn3)
    http.quotes = {"tu": {"BUY": "0.91", "SELL": "0.92"}, "td": {"BUY": "0.08", "SELL": "0.09"}}

    class WideHttp(FakeHttp):
        def get(self, url, params=None, timeout=None):
            class R:
                status_code = 200
                def __init__(self, data): self._data = data
                def json(self): return self._data
            if "binance" in url:
                return R([[0, 0, 0, 0, 48600.0, 0], [0, 0, 0, 0, 49250.0, 0]])
            return super().get(url, params=params, timeout=timeout)

    r5 = run_once(conn3, WideHttp(), now=start + 3700)
    assert r5["entered"] == 0 and r5["skippedRange"] == 1

    # контрольная книга «частые ставки»: размах ≤ $500, окно $400 — входим
    conn4 = connect(folder / "wide.sqlite")
    init_db(conn4)
    http_mid = FakeHttp()
    orig_get = http_mid.get
    def mid_get(url, params=None, timeout=None):
        class R:
            status_code = 200
            def __init__(self, data): self._data = data
            def json(self): return self._data
        if "binance" in url:
            return R([[0, 0, 0, 0, 48600.0, 0], [0, 0, 0, 0, 49000.0, 0]])
        return orig_get(url, params=params, timeout=timeout)
    http_mid.get = mid_get
    r7 = run_once(conn4, http_mid, now=start + 3700,
                  max_range=WIDE_MAX_RANGE, stop_bid=WIDE_STOP_BID,
                  min_ask=WIDE_MIN_ASK, min_offset=WIDE_MIN_ENTRY_OFFSET)
    assert r7["entered"] == 1, r7
    assert db_path_wide().name == "updown_wide.sqlite"


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Бумажная стратегия фаворита 4h ≥ 0.90")
    parser.add_argument("cmd", nargs="?", default="status", choices=("once", "wide", "status"))
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        _self_check()
        print("updown_paper ok")
        return 0
    if args.cmd == "once":
        print(json.dumps(_cycle(db_path(), time.time()), ensure_ascii=False))
        return 0
    if args.cmd == "wide":
        print(json.dumps(_cycle(db_path_wide(), time.time(), max_range=WIDE_MAX_RANGE,
                                stop_bid=WIDE_STOP_BID, min_ask=WIDE_MIN_ASK,
                                min_offset=WIDE_MIN_ENTRY_OFFSET), ensure_ascii=False))
        return 0
    print(json.dumps(dashboard_summary(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
