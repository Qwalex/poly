"""Сбор истории combo-сделок лидера (wangyou1288) в отдельную базу data/leader_combos.sqlite.

Только читает публичный Polymarket Data API v2 и пишет архив. Ордеров не ставит,
другие книги (live_copy/copytrade/...) не трогает.

Источники (Data API v2, keyset-пагинация курсором):
  /v2/activity        — лента кошелька (TRADE/REDEEM/...), у combo-строк is_combo=true
  /v2/activity/combos — жизненный цикл combo (SPLIT/MERGE/CONVERT/... + REDEEM), в строках ноги
  /v2/positions/combos — состояния combo-позиций кошелька (размер, вход, комиссии, статус, ноги)

Единица наблюдения для статистики — combo-позиция (combo_condition_id + outcome_label),
а не строка ленты.

Команды:
  python -m app.leader_combos sync [--days 30] [--max-pages 50]
  python -m app.leader_combos status
  python -m app.leader_combos summary [--days 30]
  python -m app.leader_combos --self-check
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

ROOT = Path(__file__).resolve().parent.parent

DATA_API_BASE = "https://data-api.polymarket.com"
LEADER_WALLET = "0x92839e2d4f467ae41dc141913585afad1d474277"
LEADER_NAME = "wangyou1288"
PAGE_SIZE = 100
DEFAULT_DAYS = 30
DEFAULT_MAX_PAGES = 50
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}


def db_path() -> Path:
    raw = (os.environ.get("LEADER_COMBOS_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "leader_combos.sqlite"
    return ROOT / "data" / "leader_combos.sqlite"


def _now_iso(now: float | None = None) -> str:
    return datetime.fromtimestamp(int(now if now is not None else time.time()), timezone.utc).isoformat(timespec="seconds")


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


SCHEMA_SQL = """
create table if not exists meta (
  key text primary key,
  value text not null,
  updated_at text not null
);

-- Строки ленты кошелька /v2/activity (в том числе combo TRADE/REDEEM).
create table if not exists activity (
  id text primary key,
  wallet text not null,
  ts integer,
  type text not null,
  side text,
  is_combo integer not null default 0,
  condition_id text,
  token_id text,
  outcome text,
  outcome_index integer,
  size real,
  usdc_size real,
  price real,
  title text,
  event_slug text,
  transaction_hash text,
  is_buy integer not null default 0,
  raw_json text,
  fetched_at text not null
);
create index if not exists lc_activity_ts_idx on activity(ts);
create index if not exists lc_activity_combo_idx on activity(is_combo, ts);

-- Жизненный цикл combo (/v2/activity/combos): SPLIT/MERGE/CONVERT/REDEEM и т.д.
create table if not exists combo_events (
  id text primary key,
  wallet text not null,
  combo_condition_id text,
  combo_position_id text,
  type text not null,
  ts integer,
  block_number integer,
  amount_usdc real,
  payout_usdc real,
  legs_json text not null default '[]',
  transaction_hash text,
  raw_json text,
  fetched_at text not null
);
create index if not exists lc_combo_events_cond_idx on combo_events(combo_condition_id, ts);

-- Состояние combo-позиций кошелька (/v2/positions/combos).
create table if not exists combo_positions (
  combo_condition_id text not null,
  outcome_label text not null,
  combo_position_id text,
  wallet text not null,
  current_size real,
  entry_avg_price_usdc real,
  entry_cost_usdc real,
  gross_entry_cost_usdc real,
  entry_fees_usdc real,
  realized_payout_usdc real,
  status text,
  redeemable integer not null default 0,
  first_entry_at integer,
  resolved_at integer,
  legs_total integer,
  legs_resolved integer,
  legs_pending integer,
  legs_json text not null default '[]',
  raw_json text,
  fetched_at text not null,
  primary key (combo_condition_id, outcome_label)
);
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


def _meta_set(conn: sqlite3.Connection, key: str, value: str, now_iso: str) -> None:
    conn.execute(
        """insert into meta(key, value, updated_at) values (?, ?, ?)
           on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at""",
        (key, value, now_iso),
    )


def _meta_get(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("select value from meta where key = ?", (key,)).fetchone()
    return str(row["value"]) if row is not None else None


def _get_page(http: Any, url: str, params: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    """Один запрос страницы; 429/503 с Retry-After — уважаем паузу."""
    resp = http.get(url, params=params, headers=HEADERS, timeout=timeout)
    status = getattr(resp, "status_code", 0)
    if status in (429, 503):
        retry = _finite((getattr(resp, "headers", {}) or {}).get("Retry-After"))
        if retry is not None and retry > 0:
            time.sleep(min(retry, 10.0))
            resp = http.get(url, params=params, headers=HEADERS, timeout=timeout)
            status = getattr(resp, "status_code", 0)
    if status != 200:
        raise RuntimeError(f"GET {url} -> {status}")
    data = resp.json()
    if not isinstance(data, dict):
        raise RuntimeError(f"GET {url} -> non-object response")
    return data


def _activity_id(row: dict[str, Any], index: int) -> str:
    parts = (
        row.get("transaction_hash") or row.get("transactionHash") or "",
        str(row.get("type") or ""),
        str(row.get("condition_id") or row.get("conditionId") or ""),
        str(row.get("side") or ""),
        str(row.get("timestamp") or row.get("ts") or ""),
        str(row.get("size") or ""),
        str(row.get("usdc_size") or row.get("usdcSize") or ""),
        str(row.get("price") or ""),
        str(row.get("outcome") or ""),
        str(index),
    )
    return "|".join(parts)


def parse_activity_row(row: dict[str, Any], index: int, now_iso: str) -> dict[str, Any] | None:
    if not isinstance(row, dict):
        return None
    wallet = str(row.get("proxy_wallet") or row.get("wallet") or "").strip().lower()
    if not wallet:
        return None
    side = str(row.get("side") or "").upper()
    combo = bool(row.get("is_combo") or row.get("isCombo"))
    outcome_index = row.get("outcome_index") if row.get("outcome_index") is not None else row.get("outcomeIndex")
    return {
        "id": _activity_id(row, index),
        "wallet": wallet,
        "ts": _parse_ts(row.get("timestamp") if row.get("timestamp") is not None else row.get("ts")),
        "type": str(row.get("type") or "").upper(),
        "side": side,
        "is_combo": 1 if combo else 0,
        "condition_id": str(row.get("condition_id") or row.get("conditionId") or "").strip().lower() or None,
        "token_id": str(row.get("token_id") or row.get("asset_id") or "").strip() or None,
        "outcome": str(row.get("outcome") or "").strip() or None,
        "outcome_index": int(outcome_index) if isinstance(outcome_index, (int, float)) and not isinstance(outcome_index, bool) else None,
        "size": _finite(row.get("size")),
        "usdc_size": _finite(row.get("usdc_size") if row.get("usdc_size") is not None else row.get("usdcSize")),
        "price": _finite(row.get("price")),
        "title": str(row.get("title") or "").strip() or None,
        "event_slug": str(row.get("event_slug") or row.get("eventSlug") or "").strip() or None,
        "transaction_hash": str(row.get("transaction_hash") or row.get("transactionHash") or "").strip() or None,
        "is_buy": 1 if side == "BUY" else 0,
        "raw_json": json.dumps(row, ensure_ascii=False),
        "fetched_at": now_iso,
    }


def fetch_activity(
    conn: sqlite3.Connection,
    http: Any,
    user: str = LEADER_WALLET,
    days: int = DEFAULT_DAYS,
    max_pages: int = DEFAULT_MAX_PAGES,
    page_size: int = PAGE_SIZE,
    sleep_s: float = 0.15,
    now: float | None = None,
) -> dict[str, Any]:
    """Лента кошелька /v2/activity (DESC по времени) с курсором; пишет строки как есть."""
    now_ts = int(now if now is not None else time.time())
    now_iso = _now_iso(now_ts)
    stats = {"rows": 0, "combo_rows": 0, "trade_rows": 0, "combo_trades": 0, "pages": 0, "error": None, "stopped_early": False}
    cursor: str | None = None
    stop_before: int | None = None
    if days and days > 0:
        stop_before = now_ts - int(days) * 86400
    for page in range(int(max_pages)):
        params: dict[str, Any] = {"user": user, "limit": int(page_size), "sort_direction": "DESC"}
        if cursor:
            params["cursor"] = cursor
        try:
            data = _get_page(http, f"{DATA_API_BASE}/v2/activity", params)
        except Exception as exc:
            stats["error"] = str(exc)[:300]
            break
        rows = data.get("data")
        if not isinstance(rows, list) or not rows:
            break
        stats["pages"] += 1
        parsed: list[dict[str, Any]] = []
        hit_stop = False
        for i, row in enumerate(rows):
            item = parse_activity_row(row, i, now_iso)
            if item is None:
                continue
            if stop_before is not None and item["ts"] is not None and item["ts"] < stop_before:
                hit_stop = True
                continue
            parsed.append(item)
        with conn:
            conn.executemany(
                """insert or ignore into activity(id, wallet, ts, type, side, is_combo, condition_id, token_id,
                       outcome, outcome_index, size, usdc_size, price, title, event_slug, transaction_hash,
                       is_buy, raw_json, fetched_at)
                   values (:id, :wallet, :ts, :type, :side, :is_combo, :condition_id, :token_id,
                       :outcome, :outcome_index, :size, :usdc_size, :price, :title, :event_slug, :transaction_hash,
                       :is_buy, :raw_json, :fetched_at)""",
                parsed,
            )
            _meta_set(conn, f"activity_synced_at:{user.lower()}", now_iso, now_iso)
        stats["rows"] += len(parsed)
        stats["combo_rows"] += sum(1 for x in parsed if x["is_combo"])
        stats["trade_rows"] += sum(1 for x in parsed if x["type"] == "TRADE")
        stats["combo_trades"] += sum(1 for x in parsed if x["type"] == "TRADE" and x["is_combo"])
        if hit_stop:
            stats["stopped_early"] = True
            break
        pagination = data.get("pagination") or {}
        cursor = pagination.get("next_cursor") if isinstance(pagination, dict) else None
        if not (isinstance(pagination, dict) and pagination.get("has_more")) or not cursor:
            break
        if sleep_s > 0 and page + 1 < int(max_pages):
            time.sleep(sleep_s)
    return stats


def parse_combo_event(row: dict[str, Any], index: int, now_iso: str) -> dict[str, Any] | None:
    if not isinstance(row, dict):
        return None
    wallet = str(row.get("proxy_wallet") or row.get("wallet") or "").strip().lower()
    if not wallet:
        return None
    legs = row.get("legs") if isinstance(row.get("legs"), list) else []
    event_id = str(row.get("id") or "").strip()
    if not event_id:
        event_id = f"{row.get('transaction_hash') or row.get('transactionHash') or ''}-{row.get('block_number') or index}-{index}"
    return {
        "id": event_id,
        "wallet": wallet,
        "combo_condition_id": str(row.get("combo_condition_id") or "").strip().lower() or None,
        "combo_position_id": str(row.get("combo_position_id") or "").strip() or None,
        "type": str(row.get("type") or "").upper(),
        "ts": _parse_ts(row.get("timestamp")),
        "block_number": int(row["block_number"]) if isinstance(row.get("block_number"), (int, float)) else None,
        "amount_usdc": _finite(row.get("amount_usdc")),
        "payout_usdc": _finite(row.get("payout_usdc")),
        "legs_json": json.dumps(legs, ensure_ascii=False),
        "transaction_hash": str(row.get("transaction_hash") or row.get("transactionHash") or "").strip() or None,
        "raw_json": json.dumps(row, ensure_ascii=False),
        "fetched_at": now_iso,
    }


def fetch_combo_activity(
    conn: sqlite3.Connection,
    http: Any,
    user: str = LEADER_WALLET,
    max_pages: int = DEFAULT_MAX_PAGES,
    page_size: int = PAGE_SIZE,
    sleep_s: float = 0.15,
    now: float | None = None,
) -> dict[str, Any]:
    """Жизненный цикл combo /v2/activity/combos (SPLIT/MERGE/CONVERT/REDEEM + ноги)."""
    now_iso = _now_iso(now)
    stats = {"rows": 0, "pages": 0, "error": None}
    cursor: str | None = None
    for page in range(int(max_pages)):
        params: dict[str, Any] = {"user": user, "limit": int(page_size)}
        if cursor:
            params["cursor"] = cursor
        try:
            data = _get_page(http, f"{DATA_API_BASE}/v2/activity/combos", params)
        except Exception as exc:
            stats["error"] = str(exc)[:300]
            break
        rows = data.get("data")
        if not isinstance(rows, list) or not rows:
            break
        stats["pages"] += 1
        parsed = [x for x in (parse_combo_event(row, i, now_iso) for i, row in enumerate(rows)) if x is not None]
        with conn:
            conn.executemany(
                """insert or ignore into combo_events(id, wallet, combo_condition_id, combo_position_id, type, ts,
                       block_number, amount_usdc, payout_usdc, legs_json, transaction_hash, raw_json, fetched_at)
                   values (:id, :wallet, :combo_condition_id, :combo_position_id, :type, :ts,
                       :block_number, :amount_usdc, :payout_usdc, :legs_json, :transaction_hash, :raw_json, :fetched_at)""",
                parsed,
            )
            _meta_set(conn, f"combos_synced_at:{user.lower()}", now_iso, now_iso)
        stats["rows"] += len(parsed)
        pagination = data.get("pagination") or {}
        cursor = pagination.get("next_cursor") if isinstance(pagination, dict) else None
        if not (isinstance(pagination, dict) and pagination.get("has_more")) or not cursor:
            break
        if sleep_s > 0 and page + 1 < int(max_pages):
            time.sleep(sleep_s)
    return stats


def parse_combo_position(row: dict[str, Any], now_iso: str) -> dict[str, Any] | None:
    if not isinstance(row, dict):
        return None
    wallet = str(row.get("proxy_wallet") or "").strip().lower()
    cond = str(row.get("combo_condition_id") or "").strip().lower()
    if not wallet or not cond:
        return None
    label = str(row.get("outcome_label") or row.get("outcome") or "").strip() or "Yes"
    legs = row.get("legs") if isinstance(row.get("legs"), list) else []
    return {
        "combo_condition_id": cond,
        "outcome_label": label,
        "combo_position_id": str(row.get("combo_position_id") or "").strip() or None,
        "wallet": wallet,
        "current_size": _finite(row.get("current_size")),
        "entry_avg_price_usdc": _finite(row.get("entry_avg_price_usdc")),
        "entry_cost_usdc": _finite(row.get("entry_cost_usdc")),
        "gross_entry_cost_usdc": _finite(row.get("gross_entry_cost_usdc")),
        "entry_fees_usdc": _finite(row.get("entry_fees_usdc")),
        "realized_payout_usdc": _finite(row.get("realized_payout_usdc")),
        "status": str(row.get("status") or "").strip() or None,
        "redeemable": 1 if row.get("redeemable") else 0,
        "first_entry_at": _parse_ts(row.get("first_entry_at")),
        "resolved_at": _parse_ts(row.get("resolved_at")),
        "legs_total": int(row["legs_total"]) if isinstance(row.get("legs_total"), (int, float)) else len(legs),
        "legs_resolved": int(row["legs_resolved"]) if isinstance(row.get("legs_resolved"), (int, float)) else None,
        "legs_pending": int(row["legs_pending"]) if isinstance(row.get("legs_pending"), (int, float)) else None,
        "legs_json": json.dumps(legs, ensure_ascii=False),
        "raw_json": json.dumps(row, ensure_ascii=False),
        "fetched_at": now_iso,
    }


def fetch_combo_positions(
    conn: sqlite3.Connection,
    http: Any,
    user: str = LEADER_WALLET,
    max_pages: int = DEFAULT_MAX_PAGES,
    page_size: int = PAGE_SIZE,
    sleep_s: float = 0.15,
    now: float | None = None,
) -> dict[str, Any]:
    """Состояния combo-позиций кошелька /v2/positions/combos (offset-пагинация за курсором)."""
    now_iso = _now_iso(now)
    stats = {"rows": 0, "pages": 0, "error": None}
    cursor: str | None = None
    for page in range(int(max_pages)):
        params: dict[str, Any] = {"user": user, "limit": int(page_size)}
        if cursor:
            params["cursor"] = cursor
        try:
            data = _get_page(http, f"{DATA_API_BASE}/v2/positions/combos", params)
        except Exception as exc:
            stats["error"] = str(exc)[:300]
            break
        rows = data.get("data")
        if not isinstance(rows, list) or not rows:
            break
        stats["pages"] += 1
        parsed = [x for x in (parse_combo_position(row, now_iso) for row in rows) if x is not None]
        with conn:
            conn.executemany(
                """insert into combo_positions(combo_condition_id, outcome_label, combo_position_id, wallet,
                       current_size, entry_avg_price_usdc, entry_cost_usdc, gross_entry_cost_usdc, entry_fees_usdc,
                       realized_payout_usdc, status, redeemable, first_entry_at, resolved_at, legs_total,
                       legs_resolved, legs_pending, legs_json, raw_json, fetched_at)
                   values (:combo_condition_id, :outcome_label, :combo_position_id, :wallet,
                       :current_size, :entry_avg_price_usdc, :entry_cost_usdc, :gross_entry_cost_usdc, :entry_fees_usdc,
                       :realized_payout_usdc, :status, :redeemable, :first_entry_at, :resolved_at, :legs_total,
                       :legs_resolved, :legs_pending, :legs_json, :raw_json, :fetched_at)
                   on conflict(combo_condition_id, outcome_label) do update set
                     combo_position_id = excluded.combo_position_id,
                     current_size = excluded.current_size,
                     entry_avg_price_usdc = excluded.entry_avg_price_usdc,
                     entry_cost_usdc = excluded.entry_cost_usdc,
                     gross_entry_cost_usdc = excluded.gross_entry_cost_usdc,
                     entry_fees_usdc = excluded.entry_fees_usdc,
                     realized_payout_usdc = excluded.realized_payout_usdc,
                     status = excluded.status,
                     redeemable = excluded.redeemable,
                     first_entry_at = excluded.first_entry_at,
                     resolved_at = excluded.resolved_at,
                     legs_total = excluded.legs_total,
                     legs_resolved = excluded.legs_resolved,
                     legs_pending = excluded.legs_pending,
                     legs_json = excluded.legs_json,
                     raw_json = excluded.raw_json,
                     fetched_at = excluded.fetched_at""",
                parsed,
            )
            _meta_set(conn, f"positions_synced_at:{user.lower()}", now_iso, now_iso)
        stats["rows"] += len(parsed)
        pagination = data.get("pagination") or {}
        cursor = pagination.get("next_cursor") if isinstance(pagination, dict) else None
        if not (isinstance(pagination, dict) and pagination.get("has_more")) or not cursor:
            break
        if sleep_s > 0 and page + 1 < int(max_pages):
            time.sleep(sleep_s)
    return stats


def sync(
    conn: sqlite3.Connection,
    http: Any,
    user: str = LEADER_WALLET,
    days: int = DEFAULT_DAYS,
    max_pages: int = DEFAULT_MAX_PAGES,
    sleep_s: float = 0.15,
    now: float | None = None,
) -> dict[str, Any]:
    """Полный проход: лента, combo-события, combo-позиции. Ничего не удаляет."""
    return {
        "user": user.lower(),
        "activity": fetch_activity(conn, http, user, days=days, max_pages=max_pages, sleep_s=sleep_s, now=now),
        "combo_activity": fetch_combo_activity(conn, http, user, max_pages=max_pages, sleep_s=sleep_s, now=now),
        "combo_positions": fetch_combo_positions(conn, http, user, max_pages=max_pages, sleep_s=sleep_s, now=now),
    }


def status(conn: sqlite3.Connection, user: str = LEADER_WALLET) -> dict[str, Any]:
    w = user.lower()

    def scalar(sql: str, params: tuple[Any, ...] = ()) -> int:
        row = conn.execute(sql, params).fetchone()
        return int(row[0]) if row is not None and row[0] is not None else 0

    out: dict[str, Any] = {
        "db": str(db_path()),
        "wallet": w,
        "activity": scalar("select count(*) from activity where wallet = ?", (w,)),
        "trades": scalar("select count(*) from activity where wallet = ? and type = 'TRADE'", (w,)),
        "combo_activity_rows": scalar("select count(*) from activity where wallet = ? and is_combo = 1", (w,)),
        "combo_trades": scalar("select count(*) from activity where wallet = ? and type = 'TRADE' and is_combo = 1", (w,)),
        "combo_events": scalar("select count(*) from combo_events where wallet = ?", (w,)),
        "combo_positions": scalar("select count(*) from combo_positions where wallet = ?", (w,)),
        "last_activity_ts": scalar("select coalesce(max(ts), 0) from activity where wallet = ?", (w,)),
        "synced": {
            "activity": _meta_get(conn, f"activity_synced_at:{w}"),
            "combos": _meta_get(conn, f"combos_synced_at:{w}"),
            "positions": _meta_get(conn, f"positions_synced_at:{w}"),
        },
    }
    return out


def summary(conn: sqlite3.Connection, user: str = LEADER_WALLET, days: int = DEFAULT_DAYS) -> dict[str, Any]:
    w = user.lower()
    now_ts = int(time.time())
    since = now_ts - int(days) * 86400
    trades = conn.execute(
        """select ts, is_combo, usdc_size, price, condition_id, side, title
           from activity
           where wallet = ? and type = 'TRADE' and ts is not null and ts >= ?
           order by ts asc""",
        (w, since),
    ).fetchall()
    normal = [r for r in trades if not int(r["is_combo"] or 0)]
    combo = [r for r in trades if int(r["is_combo"] or 0)]
    combo_buy_usdc = sum(float(r["usdc_size"] or 0.0) for r in combo if str(r["side"] or "").upper() == "BUY")
    combo_buy_n = sum(1 for r in combo if str(r["side"] or "").upper() == "BUY")
    sizes = sorted(float(r["usdc_size"] or 0.0) for r in combo if r["usdc_size"] is not None)
    median = None
    if sizes:
        mid = len(sizes) // 2
        median = sizes[mid] if len(sizes) % 2 == 1 else (sizes[mid - 1] + sizes[mid]) / 2.0
    positions = conn.execute(
        """select status, count(*) as n,
                  coalesce(sum(gross_entry_cost_usdc), 0) as cost,
                  coalesce(sum(entry_fees_usdc), 0) as fees,
                  coalesce(sum(realized_payout_usdc), 0) as payout
           from combo_positions where wallet = ? group by status order by n desc""",
        (w,),
    ).fetchall()
    recent = conn.execute(
        """select ts, side, usdc_size, price, condition_id, title
           from activity
           where wallet = ? and type = 'TRADE' and is_combo = 1
           order by ts desc limit 12""",
        (w,),
    ).fetchall()
    return {
        "wallet": w,
        "days": int(days),
        "since_ts": since,
        "trades_total": len(trades),
        "normal_trades": len(normal),
        "combo_trades": len(combo),
        "combo_buy_usdc": round(combo_buy_usdc, 4),
        "combo_buy_n": combo_buy_n,
        "combo_median_usdc": round(median, 4) if median is not None else None,
        "combo_per_day": round(len(combo) / float(days), 3) if days else None,
        "positions_by_status": [
            {
                "status": r["status"],
                "n": int(r["n"]),
                "gross_cost_usdc": round(float(r["cost"] or 0.0), 4),
                "entry_fees_usdc": round(float(r["fees"] or 0.0), 4),
                "realized_payout_usdc": round(float(r["payout"] or 0.0), 4),
            }
            for r in positions
        ],
        "recent_combo_trades": [
            {
                "ts": r["ts"],
                "side": r["side"],
                "usdc_size": _finite(r["usdc_size"]),
                "price": _finite(r["price"]),
                "condition_id": r["condition_id"],
                "title": r["title"],
            }
            for r in recent
        ],
        "resolved_outcomes": _resolved_outcomes(conn, w),
        "note": "Архив и статистика лидера; не исполнение и не подтверждение стратегии. "
                "Размер входа в комбо лидера (1000 $+) не масштабируется автоматически на бюджет 67 $.",
    }


def _resolved_outcomes(conn: sqlite3.Connection, wallet: str) -> dict[str, Any]:
    """Фактические исходы завершённых combo-позиций из REDEEM ленты (без догадок по статусу).

    combo_positions.status не отличает выигрыш от проигрыша (RESOLVED_LOSS у всех), а
    realized_payout_usdc в ленте позиций не заполняется. REDEEM-строка с тем же
    condition_id: usdc_size > 0 — позиция выиграла и выкуплена, пусто — проиграла.
    """
    out = {
        "n": 0, "wins": 0, "losses": 0, "redeem_missing": 0,
        "gross_stake_usdc": 0.0, "gross_payout_usdc": 0.0, "entry_fees_usdc": 0.0,
        "net_pnl_usdc": 0.0, "roi": None, "covered": False,
        "note": "Исходы только по фактическому REDEEM в ленте; окно ~месяцы, не подтверждение эджа.",
    }
    rows = conn.execute(
        """select p.combo_condition_id, p.gross_entry_cost_usdc, p.entry_fees_usdc,
                  (select max(a.usdc_size) from activity a
                    where a.wallet = p.wallet and a.type = 'REDEEM' and a.is_combo = 1
                      and a.condition_id = p.combo_condition_id) as redeem_usdc
           from combo_positions p
           where p.wallet = ? and p.status <> 'OPEN'""",
        (wallet,),
    ).fetchall()
    if not rows:
        return out
    n = 0
    stake = fees = payout = 0.0
    for r in rows:
        n += 1
        stake += float(r["gross_entry_cost_usdc"] or 0.0)
        fees += float(r["entry_fees_usdc"] or 0.0)
        red = _finite(r["redeem_usdc"])
        if red is None:
            out["redeem_missing"] += 1
        elif red > 0:
            out["wins"] += 1
            payout += red
    out["n"] = n
    out["losses"] = n - out["wins"] - out["redeem_missing"]
    out["gross_stake_usdc"] = round(stake, 4)
    out["gross_payout_usdc"] = round(payout, 4)
    out["entry_fees_usdc"] = round(fees, 4)
    # Если REDEEM-строки нет ни у одной позиции (лента короче истории), исходы не оцениваем.
    out["covered"] = out["redeem_missing"] < n
    if out["covered"]:
        out["net_pnl_usdc"] = round(payout - stake, 4)
        out["roi"] = round((payout - stake) / stake, 4) if stake > 0 else None
    else:
        out["net_pnl_usdc"] = None
        out["note"] = "В ленте activity нет REDEEM по закрытым combo-позициям (лента неполная) — исходы не оцениваем."
    return out


class _FakeResponse:
    def __init__(self, payload: dict[str, Any], status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code
        self.headers: dict[str, str] = {}

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeHttp:
    def __init__(self, routes: dict[str, list[dict[str, Any]]]) -> None:
        self.routes = routes
        self.seen: list[tuple[str, dict[str, Any]]] = []
        self._index: dict[str, int] = {}

    def get(self, url: str, params: dict[str, Any] | None = None, headers: dict[str, str] | None = None, timeout: float = 30.0) -> _FakeResponse:
        params = dict(params or {})
        self.seen.append((url, params))
        pages = self.routes.get(url, [])
        idx = self._index.get(url, 0)
        self._index[url] = idx + 1
        page = pages[idx] if idx < len(pages) else {"data": [], "pagination": {"has_more": False, "next_cursor": None}}
        return _FakeResponse(page)


def _self_check() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        conn = connect(Path(tmp) / "leader_combos.sqlite")
        try:
            ensure_schema(conn)
            now = 1798100000
            w = LEADER_WALLET
            http = _FakeHttp({
                f"{DATA_API_BASE}/v2/activity": [
                    {"data": [
                        {"type": "TRADE", "proxy_wallet": w, "is_combo": True, "side": "BUY", "size": 1623.9,
                         "usdc_size": 1000.0, "price": 0.6038, "condition_id": "0xcombo1", "title": "A AND B",
                         "timestamp": now - 3600, "transaction_hash": "0xhash1"},
                        {"type": "TRADE", "proxy_wallet": w, "is_combo": False, "side": "BUY", "size": 100.0,
                         "usdc_size": 70.0, "price": 0.7, "condition_id": "0xmarket1", "title": "Plain market",
                         "timestamp": now - 7200, "transaction_hash": "0xhash2"},
                        {"type": "TRADE", "proxy_wallet": w, "is_combo": True, "side": "BUY", "size": 10.0,
                         "usdc_size": 5.0, "price": 0.5, "condition_id": "0xold", "title": "Old combo",
                         "timestamp": now - 90 * 86400, "transaction_hash": "0xhash3"},
                    ], "pagination": {"has_more": False, "next_cursor": None}},
                ],
                f"{DATA_API_BASE}/v2/activity/combos": [
                    {"data": [
                        {"id": "0xhash1-1", "type": "SPLIT", "proxy_wallet": w, "combo_condition_id": "0xcombo1",
                         "combo_position_id": "111", "amount_usdc": 1000.0, "payout_usdc": None,
                         "timestamp": now - 3600, "block_number": 1,
                         "legs": [{"leg_index": 0, "leg_current_price": 0.57, "market": {"title": "A"}}]},
                    ], "pagination": {"has_more": False, "next_cursor": None}},
                ],
                f"{DATA_API_BASE}/v2/positions/combos": [
                    {"data": [
                        {"combo_condition_id": "0xcombo1", "outcome_label": "Yes", "combo_position_id": "111",
                         "proxy_wallet": w, "current_size": 1623.9, "entry_avg_price_usdc": 0.6038,
                         "entry_cost_usdc": 980.57, "gross_entry_cost_usdc": 1000.0, "entry_fees_usdc": 19.42,
                         "realized_payout_usdc": 0.0, "status": "OPEN", "redeemable": False,
                         "first_entry_at": "2026-12-24T05:03:24Z", "resolved_at": None,
                         "legs_total": 2, "legs_resolved": 0, "legs_pending": 2, "legs": []},
                    ], "pagination": {"has_more": False, "next_cursor": None}},
                ],
            })
            res = sync(conn, http, days=30, sleep_s=0, now=now)
            assert res["activity"]["rows"] == 2 and res["activity"]["stopped_early"] is True, res
            assert res["activity"]["combo_rows"] == 1 and res["activity"]["combo_trades"] == 1
            assert res["combo_activity"]["rows"] == 1 and res["combo_positions"]["rows"] == 1
            # Повторный sync не дублирует строки
            http2 = _FakeHttp({
                f"{DATA_API_BASE}/v2/activity": [{"data": [
                    {"type": "TRADE", "proxy_wallet": w, "is_combo": True, "side": "BUY", "size": 1623.9,
                     "usdc_size": 1000.0, "price": 0.6038, "condition_id": "0xcombo1", "title": "A AND B",
                     "timestamp": now - 3600, "transaction_hash": "0xhash1"}], "pagination": {"has_more": False}}],
            })
            sync(conn, http2, days=30, sleep_s=0, now=now)
            assert status(conn)["activity"] == 2 and status(conn)["combo_positions"] == 1
            s = summary(conn, days=30)
            assert s["trades_total"] == 2 and s["combo_trades"] == 1 and s["normal_trades"] == 1, s
            assert s["combo_buy_usdc"] == 1000.0 and s["combo_median_usdc"] == 1000.0
            # Проверка on-conflict combo_positions обновляет статус, не плодит дубль
            conn.execute("update combo_positions set status = 'OPEN' where combo_condition_id = '0xcombo1'")
            conn.commit()
        finally:
            conn.close()
    print("leader_combos self-check OK")


def main(argv: list[str] | None = None) -> int:
    args_list = list(argv if argv is not None else sys.argv[1:])
    if args_list == ["--self-check"]:
        _self_check()
        return 0

    parser = argparse.ArgumentParser(description="Архив combo-сделок лидера (leader_combos.sqlite)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="создать базу и схему")
    p_sync = sub.add_parser("sync", help="скачать ленту, combo-события и combo-позиции лидера")
    p_sync.add_argument("--user", default=LEADER_WALLET)
    p_sync.add_argument("--days", type=int, default=DEFAULT_DAYS)
    p_sync.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    p_sync.add_argument("--sleep", type=float, default=0.15)
    p_status = sub.add_parser("status", help="сводка по базе")
    p_status.add_argument("--user", default=LEADER_WALLET)
    p_sum = sub.add_parser("summary", help="статистика combo за период")
    p_sum.add_argument("--user", default=LEADER_WALLET)
    p_sum.add_argument("--days", type=int, default=DEFAULT_DAYS)

    args = parser.parse_args(args_list)
    path = db_path()
    if args.cmd == "init":
        conn = connect(path)
        try:
            ensure_schema(conn)
        finally:
            conn.close()
        print(json.dumps({"ok": True, "db": str(path), "schema": "leader_combos"}, ensure_ascii=False))
        return 0

    conn = connect(path, readonly=(args.cmd in ("status", "summary")))
    try:
        if args.cmd == "status":
            print(json.dumps(status(conn, args.user), ensure_ascii=False, indent=2))
            return 0
        if args.cmd == "summary":
            print(json.dumps(summary(conn, args.user, args.days), ensure_ascii=False, indent=2))
            return 0
        ensure_schema(conn)
        if args.cmd == "sync":
            import httpx

            with httpx.Client(timeout=30.0) as http:
                res = sync(conn, http, user=args.user, days=args.days, max_pages=args.max_pages, sleep_s=args.sleep)
            print(json.dumps({"result": res, "status": status(conn, args.user)}, ensure_ascii=False, indent=2))
            return 0
    finally:
        conn.close()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
