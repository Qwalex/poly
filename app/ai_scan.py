"""Каркас ИИ-сканера политических рынков Polymarket (пилот: дешёвая комиссия 0,00-0,01).

Отдельная база data/ai_scan.sqlite. Модуль только читает Gamma/CLOB data-api и пишет архив
закрытых рынков, историю цен, снапшоты, источники и вердикты. Ордеров не ставит, другие книги
не трогает.

Единица наблюдения для base rate — рынок (condition_id), а не строка цены.

Команды:
  python -m app.ai_scan init
  python -m app.ai_scan archive --tag politics --max-pages 5
  python -m app.ai_scan prices --limit 10
  python -m app.ai_scan status
  python -m app.ai_scan --self-check
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from app.poly_fees import estimate_taker_fee_rate
except ImportError:
    from poly_fees import estimate_taker_fee_rate

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
GAMMA_KEYSET_URL = f"{GAMMA_BASE}/events/keyset"
DATA_API_BASE = "https://data-api.polymarket.com"
PRICE_HISTORY_URL = f"{DATA_API_BASE}/v2/prices-history"

DEFAULT_TAGS = ("politics",)
PAGE_SIZE = 100
ARCHIVE_OVERLAP_SEC = 86400
MAX_CHUNK_SEC = 14 * 86400          # data-api: start..end не больше 15 дней
DEFAULT_PRICE_DAYS = 21
DEFAULT_BUCKET_SEC = 600
WINNER_PRICE_MIN = 0.95


def db_path() -> Path:
    raw = (os.environ.get("AI_SCAN_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "ai_scan.sqlite"
    return ROOT / "data" / "ai_scan.sqlite"


def _now_ts(now: float | None = None) -> int:
    return int(now if now is not None else time.time())


def _now_iso(now: float | None = None) -> str:
    return datetime.fromtimestamp(_now_ts(now), timezone.utc).isoformat(timespec="seconds")


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _parse_ts(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if not math.isfinite(v) or v <= 0:
            return None
        return int(v / 1000) if v > 1e11 else int(v)
    text = str(value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return list(value) if isinstance(value, (list, tuple)) else []


SCHEMA_SQL = """
create table if not exists meta (
  key text primary key,
  value text not null,
  updated_at text not null
);

create table if not exists events (
  event_id text primary key,
  slug text not null,
  title text not null,
  description text,
  resolution_source text,
  category text not null default '',
  tags_json text not null default '[]',
  start_ts integer,
  end_ts integer,
  closed_ts integer,
  volume real not null default 0,
  neg_risk integer not null default 0,
  archived_at text not null
);
create index if not exists ai_events_closed_idx on events(closed_ts);
create index if not exists ai_events_category_idx on events(category);

create table if not exists markets (
  condition_id text primary key,
  event_id text not null,
  slug text not null,
  question text not null,
  description text,
  resolution_source text,
  group_title text,
  outcomes_json text not null,
  tokens_json text not null,
  outcome_count integer not null default 0,
  is_binary integer not null default 0,
  yes_token text,
  no_token text,
  start_ts integer,
  end_ts integer,
  closed_ts integer,
  volume real not null default 0,
  liquidity real not null default 0,
  spread real,
  taker_fee_rate real not null default 0.05,
  fee_source text not null default '',
  uma_status text,
  outcome text,
  winner_token text,
  resolved_ts integer,
  price_fetched_at integer,
  price_points integer not null default 0,
  archived_at text not null
);
create index if not exists ai_markets_event_idx on markets(event_id);
create index if not exists ai_markets_outcome_idx on markets(outcome, taker_fee_rate);
create index if not exists ai_markets_closed_idx on markets(closed_ts);

create table if not exists price_history (
  condition_id text not null,
  ts integer not null,
  price real not null,
  bucket_seconds integer not null default 600,
  fetched_at text not null,
  primary key (condition_id, ts, bucket_seconds)
);
create index if not exists ai_price_cond_ts_idx on price_history(condition_id, ts);

create table if not exists snapshots (
  id integer primary key autoincrement,
  condition_id text not null,
  ts integer not null,
  yes_bid real,
  yes_ask real,
  no_bid real,
  no_ask real,
  last real,
  source text not null default 'clob',
  created_at text not null
);
create index if not exists ai_snapshots_cond_ts_idx on snapshots(condition_id, ts);

create table if not exists sources (
  id integer primary key autoincrement,
  condition_id text not null,
  url text not null,
  title text,
  publisher text,
  published_ts integer,
  fetched_ts integer not null,
  kind text not null default 'news',
  snippet text,
  unique(condition_id, url)
);
create index if not exists ai_sources_cond_idx on sources(condition_id);

create table if not exists assessments (
  id integer primary key autoincrement,
  condition_id text not null,
  ts integer not null,
  stage text not null,
  model text not null,
  prompt_version text not null default '',
  p_yes real not null,
  confidence real,
  rationale text,
  sources_json text not null default '[]',
  snapshot_id integer,
  created_at text not null
);
create index if not exists ai_assessments_cond_ts_idx on assessments(condition_id, ts);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)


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


def init_db(path: Path | None = None) -> Path:
    p = Path(path) if path is not None else db_path()
    conn = connect(p)
    try:
        ensure_schema(conn)
    finally:
        conn.close()
    return p


def _meta_get(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("select value from meta where key = ?", (key,)).fetchone()
    return str(row["value"]) if row is not None else None


def _meta_set(conn: sqlite3.Connection, key: str, value: str, now_iso: str) -> None:
    conn.execute(
        """insert into meta(key, value, updated_at) values (?, ?, ?)
           on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at""",
        (key, value, now_iso),
    )


def resolve_outcome(outcomes: list[str], prices: list[Any]) -> tuple[str | None, int | None]:
    """Победитель по outcomePrices: ровно одна цена >= 0.95. Иначе исход не определён."""
    if not outcomes or len(outcomes) != len(prices):
        return None, None
    vals: list[float] = []
    for p in prices:
        v = _finite(p)
        if v is None or v < 0.0 or v > 1.0:
            return None, None
        vals.append(v)
    winners = [i for i, v in enumerate(vals) if v >= WINNER_PRICE_MIN]
    if len(winners) != 1:
        return None, None
    idx = winners[0]
    label = str(outcomes[idx]).strip()
    if not label:
        return None, None
    return label, idx


def market_fee_rate(market: dict[str, Any], slug: str, question: str) -> tuple[float, str]:
    """Ставка taker fee: из feeSchedule рынка, иначе оценка по метаданным (poly_fees)."""
    schedule = market.get("feeSchedule")
    if isinstance(schedule, str):
        try:
            schedule = json.loads(schedule)
        except ValueError:
            schedule = None
    if isinstance(schedule, dict):
        rate = _finite(schedule.get("rate"))
        if rate is not None and 0.0 <= rate <= 1.0:
            return rate, "feeSchedule"
    return float(estimate_taker_fee_rate(slug, question)), "estimated"


def parse_market(
    event_id: str,
    market: dict[str, Any],
    now_iso: str,
    fallback_closed_ts: int | None = None,
    event_slug: str = "",
) -> dict[str, Any] | None:
    condition_id = str(market.get("conditionId") or "").strip()
    if not condition_id:
        return None
    question = str(market.get("question") or "").strip()
    outcomes = [str(o).strip() for o in _as_list(market.get("outcomes"))]
    tokens = [str(t).strip() for t in _as_list(market.get("clobTokenIds"))]
    if len(outcomes) < 2 or len(tokens) != len(outcomes):
        return None
    slug = str(market.get("slug") or event_slug or "").strip()
    prices = _as_list(market.get("outcomePrices"))
    outcome, win_idx = resolve_outcome(outcomes, prices)

    lowered = [o.lower() for o in outcomes]
    yes_token = tokens[lowered.index("yes")] if "yes" in lowered else None
    no_token = tokens[lowered.index("no")] if "no" in lowered else None
    winner_token = tokens[win_idx] if win_idx is not None and outcome is not None else None

    closed_ts = _parse_ts(market.get("closedTime")) or fallback_closed_ts or _parse_ts(market.get("endDate"))
    resolved_ts = closed_ts if outcome is not None else None
    fee_rate, fee_source = market_fee_rate(market, slug, question)

    liquidity = _finite(market.get("liquidityNum"))
    if liquidity is None:
        liquidity = _finite(market.get("liquidity")) or 0.0
    volume = _finite(market.get("volumeNum"))
    if volume is None:
        volume = _finite(market.get("volume")) or 0.0

    return {
        "condition_id": condition_id,
        "event_id": event_id,
        "slug": slug,
        "question": question,
        "description": market.get("description") or "",
        "resolution_source": market.get("resolutionSource") or "",
        "group_title": market.get("groupItemTitle") or "",
        "outcomes_json": json.dumps(outcomes, ensure_ascii=False),
        "tokens_json": json.dumps(tokens, ensure_ascii=False),
        "outcome_count": len(outcomes),
        "is_binary": 1 if len(outcomes) == 2 else 0,
        "yes_token": yes_token,
        "no_token": no_token,
        "start_ts": _parse_ts(market.get("startDate")),
        "end_ts": _parse_ts(market.get("endDate")),
        "closed_ts": closed_ts,
        "volume": volume,
        "liquidity": liquidity,
        "spread": _finite(market.get("spread")),
        "taker_fee_rate": fee_rate,
        "fee_source": fee_source,
        "uma_status": str(market.get("umaResolutionStatus") or "") or None,
        "outcome": outcome,
        "winner_token": winner_token,
        "resolved_ts": resolved_ts,
        "archived_at": now_iso,
    }


def parse_event(
    event: dict[str, Any],
    tag: str,
    now_iso: str,
    fallback_closed_ts: int | None = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    event_id = str(event.get("id") or "").strip()
    if not event_id:
        return None, []
    closed_ts = _parse_ts(event.get("closedTime")) or fallback_closed_ts or _parse_ts(event.get("endDate"))
    tags: list[str] = []
    for t in event.get("tags") or []:
        if isinstance(t, dict):
            s = str(t.get("slug") or t.get("label") or "").strip()
        else:
            s = str(t).strip()
        if s:
            tags.append(s)
    slug = str(event.get("slug") or event_id).strip()
    row = {
        "event_id": event_id,
        "slug": slug,
        "title": str(event.get("title") or "").strip(),
        "description": event.get("description") or "",
        "resolution_source": event.get("resolutionSource") or "",
        "category": tag or "",
        "tags_json": json.dumps(tags, ensure_ascii=False),
        "start_ts": _parse_ts(event.get("startDate")),
        "end_ts": _parse_ts(event.get("endDate")),
        "closed_ts": closed_ts,
        "volume": _finite(event.get("volume")) or 0.0,
        "neg_risk": 1 if (event.get("negRisk") or event.get("enableNegRisk")) else 0,
        "archived_at": now_iso,
    }
    markets: list[dict[str, Any]] = []
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        parsed = parse_market(event_id, market, now_iso, fallback_closed_ts=closed_ts, event_slug=slug)
        if parsed is not None:
            markets.append(parsed)
    return row, markets


def _upsert_event(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    conn.execute(
        """insert into events(event_id, slug, title, description, resolution_source, category, tags_json,
                              start_ts, end_ts, closed_ts, volume, neg_risk, archived_at)
           values (:event_id, :slug, :title, :description, :resolution_source, :category, :tags_json,
                   :start_ts, :end_ts, :closed_ts, :volume, :neg_risk, :archived_at)
           on conflict(event_id) do update set
             slug = excluded.slug,
             title = excluded.title,
             description = excluded.description,
             resolution_source = excluded.resolution_source,
             category = excluded.category,
             tags_json = excluded.tags_json,
             start_ts = excluded.start_ts,
             end_ts = excluded.end_ts,
             closed_ts = excluded.closed_ts,
             volume = excluded.volume,
             neg_risk = excluded.neg_risk""",
        row,
    )


def _upsert_market(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    # Исход закрытого рынка не переписываем: заполняем только если его ещё не было.
    conn.execute(
        """insert into markets(condition_id, event_id, slug, question, description, resolution_source,
                               group_title, outcomes_json, tokens_json, outcome_count, is_binary,
                               yes_token, no_token, start_ts, end_ts, closed_ts, volume, liquidity, spread,
                               taker_fee_rate, fee_source, uma_status, outcome, winner_token, resolved_ts,
                               archived_at)
           values (:condition_id, :event_id, :slug, :question, :description, :resolution_source,
                   :group_title, :outcomes_json, :tokens_json, :outcome_count, :is_binary,
                   :yes_token, :no_token, :start_ts, :end_ts, :closed_ts, :volume, :liquidity, :spread,
                   :taker_fee_rate, :fee_source, :uma_status, :outcome, :winner_token, :resolved_ts,
                   :archived_at)
           on conflict(condition_id) do update set
             event_id = excluded.event_id,
             slug = excluded.slug,
             question = excluded.question,
             description = excluded.description,
             resolution_source = excluded.resolution_source,
             group_title = excluded.group_title,
             outcomes_json = excluded.outcomes_json,
             tokens_json = excluded.tokens_json,
             outcome_count = excluded.outcome_count,
             is_binary = excluded.is_binary,
             yes_token = excluded.yes_token,
             no_token = excluded.no_token,
             start_ts = excluded.start_ts,
             end_ts = excluded.end_ts,
             closed_ts = excluded.closed_ts,
             volume = excluded.volume,
             liquidity = excluded.liquidity,
             spread = excluded.spread,
             taker_fee_rate = excluded.taker_fee_rate,
             fee_source = excluded.fee_source,
             uma_status = coalesce(excluded.uma_status, markets.uma_status),
             outcome = coalesce(markets.outcome, excluded.outcome),
             winner_token = coalesce(markets.winner_token, excluded.winner_token),
             resolved_ts = coalesce(markets.resolved_ts, excluded.resolved_ts)""",
        row,
    )


def _get_json(http: Any, url: str, params: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    resp = http.get(url, params=params, timeout=timeout)
    if getattr(resp, "status_code", 0) != 200:
        raise RuntimeError(f"GET {url} -> {resp.status_code}")
    data = resp.json()
    if not isinstance(data, dict):
        raise RuntimeError(f"GET {url} -> non-object response")
    return data


def archive_events(
    conn: sqlite3.Connection,
    http: Any,
    tag: str = "politics",
    max_pages: int = 5,
    page_size: int = PAGE_SIZE,
    full: bool = False,
    overlap_sec: int = ARCHIVE_OVERLAP_SEC,
    sleep_s: float = 0.2,
    now: float | None = None,
) -> dict[str, Any]:
    """Архив закрытых событий тега через Gamma /events/keyset (order=closedTime, desc).

    Повторный запуск продолжает с перекрытием в overlap_sec от последнего закрытого события;
    full=True читает с начала. Закрытые исходы не переписываются.
    """
    max_key = f"archive_max_closed_ts:{tag}"
    prev_max = _meta_get(conn, max_key)
    stop_before = int(prev_max) - int(overlap_sec) if (not full and prev_max) else None
    now_iso = _now_iso(now)
    max_closed = int(prev_max) if prev_max else None
    stats: dict[str, Any] = {
        "tag": tag,
        "pages": 0,
        "events": 0,
        "markets": 0,
        "new_events": 0,
        "new_markets": 0,
        "stopped_early": False,
        "error": None,
    }
    cursor: str | None = None
    for page in range(int(max_pages)):
        params: dict[str, Any] = {
            "closed": "true",
            "limit": int(page_size),
            "tag_slug": tag,
            "order": "closedTime",
            "ascending": "false",
        }
        if cursor:
            params["after_cursor"] = cursor
        try:
            data = _get_json(http, GAMMA_KEYSET_URL, params, timeout=30.0)
        except Exception as exc:
            stats["error"] = str(exc)[:300]
            break
        batch = data.get("events")
        if not isinstance(batch, list) or not batch:
            break
        stats["pages"] += 1
        to_store: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
        hit_stop = False
        for event in batch:
            if not isinstance(event, dict):
                continue
            closed_ts = _parse_ts(event.get("closedTime"))
            if closed_ts is None:
                closed_ts = _parse_ts(event.get("endDate"))
            if stop_before is not None and closed_ts is not None and closed_ts < stop_before:
                hit_stop = True
                continue
            ev_row, m_rows = parse_event(event, tag, now_iso, fallback_closed_ts=closed_ts)
            if ev_row is None:
                continue
            to_store.append((ev_row, m_rows))
            if closed_ts is not None and (max_closed is None or closed_ts > max_closed):
                max_closed = closed_ts

        with conn:
            for ev_row, m_rows in to_store:
                exists = conn.execute(
                    "select 1 from events where event_id = ?", (ev_row["event_id"],)
                ).fetchone()
                if exists is None:
                    stats["new_events"] += 1
                _upsert_event(conn, ev_row)
                for m_row in m_rows:
                    m_exists = conn.execute(
                        "select 1 from markets where condition_id = ?", (m_row["condition_id"],)
                    ).fetchone()
                    if m_exists is None:
                        stats["new_markets"] += 1
                    _upsert_market(conn, m_row)
            if max_closed is not None:
                _meta_set(conn, max_key, str(max_closed), now_iso)

        stats["events"] += len(to_store)
        stats["markets"] += sum(len(m_rows) for _, m_rows in to_store)
        if hit_stop:
            stats["stopped_early"] = True
            break
        cursor = data.get("next_cursor")
        if not cursor:
            break
        if page + 1 < int(max_pages) and sleep_s > 0:
            time.sleep(sleep_s)
    return stats


def fetch_price_history(
    http: Any,
    token: str,
    start_ts: int,
    end_ts: int,
    bucket_seconds: int = DEFAULT_BUCKET_SEC,
    page_size: int = 1000,
    max_pages: int = 100,
    sleep_s: float = 0.0,
) -> dict[int, float]:
    """История цены Yes-токена через data-api v2 (окно не больше 15 дней), с курсором."""
    points: dict[int, float] = {}
    cursor: str | None = None
    for page in range(int(max_pages)):
        params: dict[str, Any] = {
            "tokenId": token,
            "start": int(start_ts),
            "end": int(end_ts),
            "bucketSeconds": int(bucket_seconds),
            "limit": int(page_size),
        }
        if cursor:
            params["cursor"] = cursor
        data = _get_json(http, PRICE_HISTORY_URL, params, timeout=30.0)
        rows = data.get("data")
        if not isinstance(rows, list) or not rows:
            break
        for item in rows:
            if not isinstance(item, dict):
                continue
            ts = _parse_ts(item.get("timestamp"))
            px = _finite(item.get("price"))
            if ts is None or px is None or not (0.0 < px < 1.0):
                continue
            points[ts] = px
        pagination = data.get("pagination") or {}
        cursor = pagination.get("next_cursor") if isinstance(pagination, dict) else None
        if not (isinstance(pagination, dict) and pagination.get("has_more")) or not cursor:
            break
        if sleep_s > 0 and page + 1 < int(max_pages):
            time.sleep(sleep_s)
    return points


def price_window(market: sqlite3.Row | dict[str, Any], days: int = DEFAULT_PRICE_DAYS) -> tuple[int, int] | None:
    """Окно истории вокруг фактического закрытия (closed/resolved), а не end_ts.

    end_ts у закрытого рынка может быть перенесён в будущее; цена до резолва лежит у closed_ts.
    """
    end_anchor = market["resolved_ts"] or market["closed_ts"] or market["end_ts"]
    if end_anchor is None:
        return None
    start = int(end_anchor) - int(days) * 86400
    start_ts = market["start_ts"]
    if start_ts is not None and int(start_ts) > start:
        start = int(start_ts)
    end = int(end_anchor) + 3600
    if start >= end:
        return None
    return start, end


def chunk_windows(start: int, end: int, max_chunk: int = MAX_CHUNK_SEC) -> list[tuple[int, int]]:
    windows: list[tuple[int, int]] = []
    cur = int(start)
    while cur < int(end):
        nxt = min(cur + int(max_chunk), int(end))
        windows.append((cur, nxt))
        cur = nxt
    return windows


def backfill_prices(
    conn: sqlite3.Connection,
    http: Any,
    limit: int = 10,
    days: int = DEFAULT_PRICE_DAYS,
    bucket_seconds: int = DEFAULT_BUCKET_SEC,
    sleep_s: float = 0.25,
    now: float | None = None,
) -> dict[str, Any]:
    """Догружает историю цен Yes-токена для разрешённых рынков (сначала дешёвая комиссия)."""
    now_iso = _now_iso(now)
    rows = conn.execute(
        """select condition_id, yes_token, start_ts, end_ts, closed_ts, resolved_ts
           from markets
           where outcome is not null
             and yes_token is not null and yes_token <> ''
             and price_fetched_at is null
           order by taker_fee_rate asc, coalesce(closed_ts, end_ts, 0) desc
           limit ?""",
        (int(limit),),
    ).fetchall()
    stats: dict[str, Any] = {"markets": 0, "points": 0, "skipped": 0, "errors": []}
    for idx, row in enumerate(rows):
        window = price_window(row, days)
        if window is None:
            stats["skipped"] += 1
            continue
        fetched: dict[int, float] = {}
        failed = False
        for c_idx, (start, end) in enumerate(chunk_windows(*window)):
            try:
                part = fetch_price_history(http, row["yes_token"], start, end, bucket_seconds=bucket_seconds)
            except Exception as exc:
                stats["errors"].append({"condition_id": row["condition_id"], "error": str(exc)[:200]})
                failed = True
                break
            fetched.update(part)
            if sleep_s > 0 and c_idx + 1 < len(chunk_windows(*window)):
                time.sleep(sleep_s)
        if failed:
            continue
        with conn:
            if fetched:
                conn.executemany(
                    """insert or ignore into price_history(condition_id, ts, price, bucket_seconds, fetched_at)
                       values (?, ?, ?, ?, ?)""",
                    [
                        (row["condition_id"], int(ts), float(px), int(bucket_seconds), now_iso)
                        for ts, px in sorted(fetched.items())
                    ],
                )
            count_row = conn.execute(
                "select count(*) as n from price_history where condition_id = ? and bucket_seconds = ?",
                (row["condition_id"], int(bucket_seconds)),
            ).fetchone()
            conn.execute(
                "update markets set price_fetched_at = ?, price_points = ? where condition_id = ?",
                (_now_ts(now), int(count_row["n"]) if count_row else 0, row["condition_id"]),
            )
        stats["markets"] += 1
        stats["points"] += len(fetched)
        if sleep_s > 0 and idx + 1 < len(rows):
            time.sleep(sleep_s)
    return stats


def status(conn: sqlite3.Connection) -> dict[str, Any]:
    def scalar(sql: str, params: tuple[Any, ...] = ()) -> int:
        row = conn.execute(sql, params).fetchone()
        return int(row[0]) if row is not None and row[0] is not None else 0

    out: dict[str, Any] = {
        "events": scalar("select count(*) from events"),
        "markets": scalar("select count(*) from markets"),
        "binary_markets": scalar("select count(*) from markets where is_binary = 1"),
        "resolved_markets": scalar("select count(*) from markets where outcome is not null"),
        "markets_with_prices": scalar("select count(distinct condition_id) from price_history"),
        "price_points": scalar("select count(*) from price_history"),
        "sources": scalar("select count(*) from sources"),
        "snapshots": scalar("select count(*) from snapshots"),
        "assessments": scalar("select count(*) from assessments"),
    }
    out["by_fee"] = {
        str(r["taker_fee_rate"]): int(r["n"])
        for r in conn.execute(
            "select taker_fee_rate, count(*) as n from markets group by taker_fee_rate order by taker_fee_rate"
        )
    }
    out["by_category"] = {
        str(r["category"]): int(r["n"])
        for r in conn.execute("select category, count(*) as n from events group by category order by category")
    }
    out["max_closed_ts"] = {
        str(r["key"]).split(":", 1)[1]: int(r["value"])
        for r in conn.execute("select key, value from meta where key like 'archive_max_closed_ts:%'")
    }
    return out


def _self_check() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        conn = connect(Path(tmp) / "ai_scan.sqlite")
        try:
            ensure_schema(conn)
            event = {
                "id": "1",
                "slug": "test-event",
                "title": "Test event",
                "closedTime": "2026-12-20T10:00:00Z",
                "endDate": "2026-12-19T00:00:00Z",
                "volume": 100,
                "markets": [{
                    "conditionId": "0xabc",
                    "question": "Will Trump say X?",
                    "slug": "will-trump-say-x",
                    "outcomes": json.dumps(["Yes", "No"]),
                    "clobTokenIds": json.dumps(["tok-y", "tok-n"]),
                    "outcomePrices": json.dumps(["1", "0"]),
                    "startDate": "2026-12-01T00:00:00Z",
                    "endDate": "2026-12-19T00:00:00Z",
                    "feeSchedule": {"rate": 0.01},
                }],
            }
            now_iso = _now_iso(0)
            ev_row, m_rows = parse_event(event, "politics", now_iso)
            assert ev_row is not None and len(m_rows) == 1
            with conn:
                _upsert_event(conn, ev_row)
                _upsert_market(conn, m_rows[0])
            row = conn.execute("select * from markets where condition_id='0xabc'").fetchone()
            assert row["outcome"] == "Yes" and row["winner_token"] == "tok-y"
            assert row["taker_fee_rate"] == 0.01 and row["fee_source"] == "feeSchedule"
            assert row["yes_token"] == "tok-y" and row["no_token"] == "tok-n"
            # повторный upsert без исхода не переписывает закрытый исход
            m2 = dict(m_rows[0])
            m2["outcome"] = None
            m2["winner_token"] = None
            m2["resolved_ts"] = None
            with conn:
                _upsert_market(conn, m2)
            row2 = conn.execute("select outcome, winner_token from markets where condition_id='0xabc'").fetchone()
            assert row2["outcome"] == "Yes" and row2["winner_token"] == "tok-y"
            assert status(conn)["markets"] == 1
        finally:
            conn.close()
    print("ai_scan self-check OK")


def main(argv: list[str] | None = None) -> int:
    args_list = list(argv if argv is not None else sys.argv[1:])
    if args_list == ["--self-check"]:
        _self_check()
        return 0

    parser = argparse.ArgumentParser(description="Архив закрытых политических рынков Polymarket (ai_scan.sqlite)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="создать базу и схему")
    p_arch = sub.add_parser("archive", help="архив закрытых событий и рынков Gamma")
    p_arch.add_argument("--tag", action="append", default=None, help="тег Gamma (можно повторять); по умолчанию politics")
    p_arch.add_argument("--max-pages", type=int, default=5)
    p_arch.add_argument("--page-size", type=int, default=PAGE_SIZE)
    p_arch.add_argument("--full", action="store_true", help="читать с начала, не продолжая с последнего закрытого")
    p_arch.add_argument("--sleep", type=float, default=0.2)
    p_prices = sub.add_parser("prices", help="история цен Yes-токена через data-api v2")
    p_prices.add_argument("--limit", type=int, default=10)
    p_prices.add_argument("--days", type=int, default=DEFAULT_PRICE_DAYS)
    p_prices.add_argument("--bucket", type=int, default=DEFAULT_BUCKET_SEC)
    p_prices.add_argument("--sleep", type=float, default=0.25)
    sub.add_parser("status", help="сводка по базе")

    args = parser.parse_args(args_list)
    path = init_db() if args.cmd == "init" else db_path()

    if args.cmd == "init":
        print(json.dumps({"ok": True, "db": str(path), "schema": "ai_scan"}, ensure_ascii=False))
        return 0

    conn = connect(path, readonly=(args.cmd == "status"))
    try:
        if args.cmd == "status":
            print(json.dumps(status(conn), ensure_ascii=False, indent=2))
            return 0

        ensure_schema(conn)
        if args.cmd == "archive":
            import httpx

            tags = args.tag or list(DEFAULT_TAGS)
            results = []
            with httpx.Client(timeout=30.0) as http:
                for tag in tags:
                    results.append(archive_events(
                        conn, http, tag=tag, max_pages=args.max_pages, page_size=args.page_size,
                        full=args.full, sleep_s=args.sleep,
                    ))
            print(json.dumps({"results": results, "status": status(conn)}, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "prices":
            import httpx

            with httpx.Client(timeout=30.0) as http:
                result = backfill_prices(
                    conn, http, limit=args.limit, days=args.days,
                    bucket_seconds=args.bucket, sleep_s=args.sleep,
                )
            print(json.dumps({"result": result, "status": status(conn)}, ensure_ascii=False, indent=2))
            return 0
    finally:
        conn.close()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
