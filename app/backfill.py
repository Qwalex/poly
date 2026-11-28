"""История серий: исходы, свечи BTC, цены BTC по окнам, цены ставок.

Запуск: python -m app.backfill [--tf 5m|15m|1h|4h|1d|all] [--history-days 30] [--history-all]
Каждый шаг продолжает с места остановки, повторный запуск безопасен.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sqlite3
import time

import httpx

from app import db
from app.binance import MAX_LIMIT, fetch_klines
from app.polymarket import CRYPTO_PRICE_MAX_AGE, PolymarketClient
from app.timeframes import TF_5M, TIMEFRAMES, Timeframe
from app.writer import run_write

log = logging.getLogger("backfill")

BATCH = 100
VOID_AFTER = 86400
# Для признаков модели нужна история свечей до первого окна: у дневного режима — около 10 суток.
KLINES_START_TS = min(tf.series_start for tf in TIMEFRAMES.values()) - 10 * 86400


async def backfill_outcomes(conn: sqlite3.Connection, client: PolymarketClient, parallel: int = 6,
                            tf: Timeframe = TF_5M, commit=None) -> int:
    """Проходит все окна от начала серии до последнего завершённого пакетами по 100 slug.
    Окна старого формата (текстовые slug) — выгрузкой по серии."""
    total = await _backfill_legacy(conn, client, tf, commit) if tf.series_start < tf.new_format_from else 0
    last_ended = tf.prev_start(tf.window_start(time.time()))
    cursor = max(db.get_meta(conn, "outcomes_cursor", tf.new_format_from), tf.new_format_from)
    while cursor <= last_ended:
        batches = []
        for _ in range(parallel):
            if cursor > last_ended:
                break
            batch = tf.starts(cursor, tf.next_start(last_ended))[:BATCH]
            if not batch:
                break
            batches.append(batch)
            cursor = tf.next_start(batch[-1])
        if not batches:
            break
        results = await asyncio.gather(*(client.events_by_starts(b, tf) for b in batches))
        rows = [r for res in results for r in res]
        await run_write(commit, conn, lambda c, rows=rows: db.upsert_windows(c, rows))
        await run_write(commit, conn, lambda c, cursor=cursor: db.set_meta(c, "outcomes_cursor", cursor))
        total += len(rows)
        log.info("исходы %s: до %s, окон в пакете %d, всего %d", tf.key,
                 time.strftime("%Y-%m-%d %H:%M", time.gmtime(cursor)), len(rows), total)

    # Окна, которые при прошлом проходе ещё не были разрешены.
    # Старый формат ищется по серии: slug с unix-временем у этих окон нет, и запрос по нему их не находит.
    pending = db.pending_windows(conn, tf.next_start(last_ended))
    fresh = [s for s in pending if s >= tf.new_format_from]
    legacy = [s for s in pending if s < tf.new_format_from]
    for i in range(0, len(fresh), BATCH):
        fresh_rows = await client.events_by_starts(fresh[i:i + BATCH], tf)
        await run_write(commit, conn, lambda c, fresh_rows=fresh_rows: db.upsert_windows(c, fresh_rows))
    if legacy:
        rows = await client.series_events(tf, min(legacy), tf.next_start(tf.next_start(max(legacy))))
        wanted = set(legacy)
        legacy_rows = [r for r in rows if r["start_ts"] in wanted]
        await run_write(commit, conn, lambda c, legacy_rows=legacy_rows: db.upsert_windows(c, legacy_rows))
    if pending:
        log.info("перепроверено незакрытых окон %s: %d", tf.key, len(pending))
    voided = await run_write(commit, conn, lambda c, before=last_ended - VOID_AFTER: db.mark_void(c, before))
    if voided:
        log.info("окон %s, которые Polymarket так и не закрыл (void): %d", tf.key, voided)
    return total


async def _backfill_legacy(conn: sqlite3.Connection, client: PolymarketClient, tf: Timeframe,
                           commit=None) -> int:
    """Окна до перехода серии на slug с unix-временем: выгрузка по серии кусками по 100 окон."""
    cursor = db.get_meta(conn, "legacy_cursor", tf.series_start)
    total = 0
    while cursor < tf.new_format_from:
        chunk_end = min(cursor + BATCH * tf.window, tf.new_format_from)
        rows = await client.series_events(tf, cursor, chunk_end)
        rows = [r for r in rows if tf.series_start <= r["start_ts"] < tf.new_format_from]
        await run_write(commit, conn, lambda c, rows=rows: db.upsert_windows(c, rows))
        cursor = chunk_end
        await run_write(commit, conn, lambda c, cursor=cursor: db.set_meta(c, "legacy_cursor", cursor))
        total += len(rows)
        log.info("старые окна %s: до %s, всего %d", tf.key, time.strftime("%Y-%m-%d", time.gmtime(cursor)), total)
    return total


async def backfill_klines(conn: sqlite3.Connection, http: httpx.AsyncClient,
                          symbol: str = "BTCUSDT", start_ts: int | None = None, commit=None) -> int:
    floor = KLINES_START_TS if start_ts is None else start_ts
    total = await _backfill_klines_head(conn, http, symbol, floor, commit)
    last = conn.execute("SELECT MAX(ts) FROM klines").fetchone()[0]
    start = (last + 60) if last else floor
    now = int(time.time())
    while start < now - 60:
        rows = await fetch_klines(http, start, MAX_LIMIT, symbol=symbol)
        # Незакрытая текущая минута не сохраняется.
        rows = [r for r in rows if r[0] + 60 <= now]
        if not rows:
            break
        await run_write(commit, conn, lambda c, rows=rows: db.upsert_klines(c, rows))
        total += len(rows)
        start = rows[-1][0] + 60
        if total % 50000 < MAX_LIMIT:
            log.info("свечи %s: до %s, всего %d", symbol,
                     time.strftime("%Y-%m-%d %H:%M", time.gmtime(start)), total)
    return total


async def _backfill_klines_head(conn: sqlite3.Connection, http: httpx.AsyncClient,
                                symbol: str = "BTCUSDT", floor: int = KLINES_START_TS, commit=None) -> int:
    """Свечи раньше уже сохранённых — до начала серии (у BTC старые 1h/1d раньше 5m)."""
    cursor = db.get_meta(conn, "klines_head_cursor", floor)
    total = 0
    while True:
        stop = conn.execute("SELECT MIN(ts) FROM klines WHERE ts >= ?", (cursor,)).fetchone()[0]
        if stop is None or stop <= cursor:
            break
        rows = [r for r in await fetch_klines(http, cursor, MAX_LIMIT, symbol=symbol) if r[0] < stop]
        if not rows:
            break
        await run_write(commit, conn, lambda c, rows=rows: db.upsert_klines(c, rows))
        total += len(rows)
        cursor = rows[-1][0] + 60
        await run_write(commit, conn, lambda c, cursor=cursor: db.set_meta(c, "klines_head_cursor", cursor))
        if total % 50000 < MAX_LIMIT:
            log.info("ранние свечи %s: до %s, всего %d", symbol,
                     time.strftime("%Y-%m-%d", time.gmtime(cursor)), total)
    return total


def fill_btc_from_klines(conn: sqlite3.Connection, max_end: int, shared: sqlite3.Connection | None = None) -> int:
    """Окна без цен Chainlink получают open/close минутных свечей Binance (приближение).
    shared — основная база со свечами, если окна лежат в базе другого режима."""
    if shared is None or shared is conn:
        cur = conn.execute(
            """UPDATE windows SET
                   price_to_beat = COALESCE(price_to_beat, (SELECT open FROM klines k WHERE k.ts = windows.start_ts)),
                   final_price = COALESCE(final_price, (SELECT close FROM klines k WHERE k.ts = windows.end_ts - 60)),
                   btc_price_source = CASE
                       WHEN btc_price_source IS NOT NULL THEN btc_price_source
                       WHEN COALESCE(price_to_beat, (SELECT open FROM klines k WHERE k.ts = windows.start_ts)) IS NOT NULL
                        AND COALESCE(final_price, (SELECT close FROM klines k WHERE k.ts = windows.end_ts - 60)) IS NOT NULL
                       THEN 'binance' ELSE btc_price_source END
               WHERE (price_to_beat IS NULL OR final_price IS NULL) AND end_ts <= ?
                 AND EXISTS (SELECT 1 FROM klines k WHERE k.ts = windows.end_ts - 60)""",
            (max_end,),
        )
        return cur.rowcount
    rows = conn.execute(
        "SELECT start_ts, end_ts FROM windows WHERE (price_to_beat IS NULL OR final_price IS NULL) AND end_ts <= ?",
        (max_end,)).fetchall()
    updates = []
    for start, end in rows:
        close = shared.execute("SELECT close FROM klines WHERE ts = ?", (end - 60,)).fetchone()
        if close:
            updates.append((db.kline_open(shared, start), close[0], start))
    with db.write(conn):
        conn.executemany(
            """UPDATE windows SET price_to_beat = COALESCE(price_to_beat, ?), final_price = COALESCE(final_price, ?),
                   btc_price_source = CASE
                       WHEN btc_price_source IS NOT NULL THEN btc_price_source
                       WHEN COALESCE(price_to_beat, ?) IS NOT NULL AND COALESCE(final_price, ?) IS NOT NULL
                       THEN 'binance' ELSE btc_price_source END
               WHERE start_ts = ?""",
            [(open_px, close_px, open_px, close_px, start) for open_px, close_px, start in updates])
    return len(updates)


async def backfill_btc_prices(conn: sqlite3.Connection, client: PolymarketClient, tf: Timeframe = TF_5M,
                              shared: sqlite3.Connection | None = None, commit=None,
                              shared_path: str | None = None) -> int:
    now = int(time.time())
    # Gamma дописывает finalPrice через несколько минут после закрытия; свежие окна оставляем сборщику.
    max_end = now - 15 * 60
    # Рынки резолвятся по TWAP, а crypto-price отдаёт спотовую цену Chainlink, поэтому
    # недостающие цены берём повторным запросом Gamma (eventMetadata появляется с задержкой).
    recent = db.windows_missing_btc(conn, now - CRYPTO_PRICE_MAX_AGE, max_end)
    recent += [r[0] for r in conn.execute(
        "SELECT start_ts FROM windows WHERE btc_price_source IN ('chainlink', 'rtds') AND end_ts <= ?", (max_end,)
    ).fetchall()]
    done = 0
    for i in range(0, len(recent), BATCH):
        rows = await client.events_by_starts(recent[i:i + BATCH], tf)
        await run_write(commit, conn, lambda c, rows=rows: db.upsert_windows(c, rows))
        done += sum(1 for r in rows if r["price_to_beat"] is not None)
    if recent:
        log.info("цены BTC %s из Gamma: обновлено %d из %d окон", tf.key, done, len(recent))

    def _fill(target):
        if shared_path:
            from app.writer import read_connection
            klines = read_connection(shared_path)
        elif shared is None or shared is conn:
            klines = target
        else:
            klines = shared
        return fill_btc_from_klines(target, now - 3600, klines)

    filled = await run_write(commit, conn, _fill)
    if filled:
        log.info("цены BTC %s из свечей Binance: %d окон", tf.key, filled)
    return done + filled


async def backfill_price_history(conn: sqlite3.Connection, client: PolymarketClient,
                                 min_start: int, max_windows: int | None = None, parallel: int = 4,
                                 commit=None) -> int:
    """Цены ставки Up внутри закрытых окон из CLOB prices-history, от новых к старым."""
    max_end = int(time.time()) - 10 * 60
    processed = 0

    async def one(row: sqlite3.Row) -> None:
        points = await client.prices_history(row["up_token"], row["start_ts"], row["end_ts"])
        ticks = [(t, p, round(1 - p, 4), "history") for t, p in points]
        start = row["start_ts"]

        def save(target, start=start, ticks=ticks):
            db.insert_ticks(target, start, ticks)
            db.refresh_tick_summary(target, start, history_checked=True)

        await run_write(commit, conn, save)

    while max_windows is None or processed < max_windows:
        chunk = 200 if max_windows is None else min(200, max_windows - processed)
        rows = db.windows_need_history(conn, min_start, max_end, chunk)
        if not rows:
            break
        # Пачка целиком занимает цикл и запись в базу; живой тик в это время не отвечает.
        step = max(1, parallel)
        for i in range(0, len(rows), step):
            await asyncio.gather(*(one(r) for r in rows[i:i + step]))
        processed += len(rows)
        log.info("цены ставок: обработано %d окон, дошли до %s", processed,
                 time.strftime("%Y-%m-%d %H:%M", time.gmtime(rows[-1]["start_ts"])))
    return processed


async def run(tfs: list[Timeframe], history_days: int, history_all: bool, skip_outcomes: bool,
              skip_klines: bool) -> None:
    shared = db.connect()
    conns = {tf.key: shared if tf is TF_5M else db.connect(tf.db_path) for tf in tfs}
    client = PolymarketClient(concurrency=6)
    http = httpx.AsyncClient(timeout=30)
    try:
        if not skip_outcomes:
            for tf in tfs:
                await backfill_outcomes(conns[tf.key], client, tf=tf)
        if not skip_klines:
            await backfill_klines(shared, http)
        for tf in tfs:
            conn = conns[tf.key]
            await backfill_btc_prices(conn, client, tf, shared)
            min_start = tf.series_start if history_all else int(time.time()) - history_days * 86400
            await backfill_price_history(conn, client, min_start)
            log.info("готово %s: %s", tf.key, db.summary(conn, shared))
    finally:
        await client.close()
        await http.aclose()
        for conn in conns.values():
            if conn is not shared:
                conn.close()
        shared.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Бэкафилл истории BTC Up/Down")
    parser.add_argument("--tf", default="all", choices=[*TIMEFRAMES, "all"], help="режим (по умолчанию все)")
    parser.add_argument("--history-days", type=int, default=30, help="за сколько дней тянуть цены ставок")
    parser.add_argument("--history-all", action="store_true", help="цены ставок за всю историю серии")
    parser.add_argument("--skip-outcomes", action="store_true")
    parser.add_argument("--skip-klines", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    tfs = list(TIMEFRAMES.values()) if args.tf == "all" else [TIMEFRAMES[args.tf]]
    asyncio.run(run(tfs, args.history_days, args.history_all, args.skip_outcomes, args.skip_klines))


if __name__ == "__main__":
    main()
