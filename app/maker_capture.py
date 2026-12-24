"""Публичный сбор 4×1h без запуска приложения. python -m app.maker_capture [--status|--stop]."""

from __future__ import annotations

import argparse
import asyncio
import logging
import math
import os
import shutil
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone

from app import momoney_feeds as feeds
from app.assets import ASSETS, frame_for
from app.polymarket import PolymarketClient
from app.timeframes import DATA_DIR, TF_1H

DB = DATA_DIR / "maker_capture" / "momoney.sqlite"
FRAMES = {tf.key: tf for tf in (
    TF_1H, *(frame_for(a, "1h") for a in ASSETS if a.key in ("eth", "sol", "xrp"))
)}
LEASE = 60
log = logging.getLogger("maker_capture")


def claim(db: sqlite3.Connection, now: float) -> None:
    db.execute("pragma journal_mode=wal")
    db.execute("pragma synchronous=normal")
    db.executescript(feeds.tick_sql() + """
        create table if not exists ws_windows (
            frame text not null, start_ts integer not null, price_to_beat real,
            final_price real, outcome text, updated_at text not null,
            primary key(frame, start_ts)
        );
        create table if not exists capture_control (
            id integer primary key check(id=1), pid integer, heartbeat real, stop integer
        );
    """)
    with db:
        changed = db.execute(
            """insert into capture_control values (1,?,?,0)
               on conflict(id) do update set pid=excluded.pid, heartbeat=excluded.heartbeat, stop=0
               where pid is null or heartbeat < ?""", (os.getpid(), now, now - LEASE))
        if not changed.rowcount:
            raise SystemExit("Сбор уже запущен. Проверка: python -m app.maker_capture --status")


def save_window(db, frame, event):
    outcome = event["outcome"] if event["outcome"] in ("up", "down") else None
    db.execute(
        """insert into ws_windows values (?,?,?,?,?,?)
           on conflict(frame,start_ts) do update set
             price_to_beat=coalesce(excluded.price_to_beat,ws_windows.price_to_beat),
             final_price=coalesce(excluded.final_price,ws_windows.final_price),
             outcome=excluded.outcome, updated_at=excluded.updated_at
           where ws_windows.outcome is null""",
        (frame, event["start_ts"], event.get("price_to_beat"), event.get("final_price"),
         outcome, datetime.now(timezone.utc).isoformat()))


async def metadata(db, client, windows):
    """Переход часа и дозагрузка исходов после перезапуска без паузы в записи WS."""
    retry = {}
    while True:
        now = time.time()
        start = TF_1H.window_start(now)
        keys = [(fr, start) for fr in FRAMES
                if windows.get(fr, {}).get("start_ts") != start or not windows[fr].get("price_to_beat")]
        pending = db.execute(
            """select frame,start_ts from ws_windows where outcome is null and start_ts+3615<=?
               and start_ts>=? order by start_ts desc""", (now, now - feeds.TICK_KEEP_1H))
        keys += [key for key in pending if key[0] in FRAMES and retry.get(key, 0) <= now][:8]
        if keys:
            replies = await asyncio.gather(*(client.event(st, FRAMES[fr]) for fr, st in keys),
                                           return_exceptions=True)
            with db:
                for (fr, st), event in zip(keys, replies):
                    if st < start:
                        retry[fr, st] = now + 60
                    if not isinstance(event, dict) or event.get("start_ts") != st:
                        continue
                    save_window(db, fr, event)
                    if st == start and event.get("up_token") and event.get("down_token"):
                        windows[fr] = event
                    if event["outcome"] in ("up", "down"):
                        retry.pop((fr, st), None)
            tokens = [w[k] for w in windows.values() if w["start_ts"] == start
                      for k in ("up_token", "down_token")]
            if tokens:
                feeds.hub.clob.want(tokens)
        await asyncio.sleep(5)


def snapshot(hub, frame, event, now):
    if not hub.clob.connected or not event["start_ts"] <= now < event["start_ts"] + 3600:
        return None
    coin = frame.split("-")[0] if "-" in frame else "btc"
    spot = next((feed.mid_for(coin) for feed in (hub.kraken, hub.bitstamp, hub.binance)
                 if feed.is_fresh(coin, max_age=5)), None)
    if not spot or not math.isfinite(spot) or spot <= 0:
        return None
    q = {}
    for side in ("up", "down"):
        book = hub.clob.quote(event[side + "_token"], now)
        if not book or not 0 < book["bid"] <= book["ask"] < 1:
            return None
        at = book.get("quote_at")
        if not at or not 0 <= now - at <= feeds.WS_STALE:
            return None
        q[side + "_at"] = at
        for key in ("bid", "ask", "bid_size", "ask_size"):
            q[side + "_" + key] = book.get(key)
    return q, spot


async def collect(db):
    feeds.RECORD_MAKER_DEPTH = True  # только этот процесс
    hub = feeds.hub
    for feed in (hub.kraken, hub.bitstamp, hub.binance, hub.clob):
        feed.start()
    client = PolymarketClient(attempts=2, timeout=8)
    windows, memory, last = {}, {}, {}
    updates = asyncio.create_task(metadata(db, client, windows))
    batch = []
    flush_at = prune_at = 0.
    check_at = time.time() + 30
    try:
        while True:
            if updates.done():
                updates.result()
            now = time.time()
            for fr, event in windows.items():
                sample = snapshot(hub, fr, event, now)
                if sample is None:
                    continue
                q, spot = sample
                st, strike = event["start_ts"], event.get("price_to_beat")
                signature = (st, strike, spot, *(v for k, v in q.items() if not k.endswith("_at")))
                prev, then = last.get(fr, (None, 0))
                if signature == prev and now - then < 1:
                    continue
                last[fr] = (signature, now)
                batch.append((fr, st, now, q, spot, strike))
            if now >= flush_at:
                with db:
                    if not db.execute("update capture_control set heartbeat=? where pid=?", (now, os.getpid())).rowcount:
                        return
                    for fr, st, ts, q, spot, strike in batch:
                        feeds.insert_maker_depth(db, fr, st, ts, q, spot, strike)
                        tick = feeds.consider_tick(memory, fr, ts, q["up_bid"], q["up_ask"],
                                                   q["down_bid"], q["down_ask"], spot)
                        if tick:
                            feeds.insert_tick(db, st, tick)
                    batch.clear()
                    if db.execute("select stop from capture_control").fetchone()[0]:
                        return
                    if now >= prune_at:
                        feeds.prune_ticks(db, now)
                        db.execute("delete from ws_windows where start_ts<?", (now - feeds.TICK_KEEP_1H,))
                        prune_at = now + 600
                        if shutil.disk_usage(DB.parent).free < 2 * 1024**3:
                            raise SystemExit("Сбор остановлен: на диске меньше 2 ГиБ")
                flush_at = now + 1
            if now >= check_at:
                stale = [fr for fr in FRAMES if now - last.get(fr, (None, 0))[1] > 30]
                if stale:
                    log.warning("Нет свежих снимков: %s · окон Gamma %d · CLOB WS %s",
                                ", ".join(stale), len(windows), hub.clob.connected)
                check_at = now + 300
            await asyncio.sleep(.1)
    finally:
        updates.cancel()
        await asyncio.gather(updates, return_exceptions=True)
        await client.close()


def status(db):
    now = time.time()
    pid, heartbeat, stop = db.execute("select pid,heartbeat,stop from capture_control").fetchone()
    active = pid and now - heartbeat < LEASE
    state = "останавливается" if active and stop else "работает" if active else "нет активного сбора"
    print(f"{state} · PID {pid} · heartbeat {now - heartbeat:.1f} с · {DB}")
    for fr in FRAMES:
        row = db.execute(
            """select start_ts,ts from ws_maker_depth where frame=?
               order by start_ts desc,ts desc limit 1""", (fr,)).fetchone()
        if not row:
            print(fr, "ожидание данных")
            continue
        st, ts = row
        total, full = db.execute(
            """select count(*),sum(case when strike>0 and up_bid_size>0 and up_ask_size>0
               and down_bid_size>0 and down_ask_size>0 then 1 else 0 end)
               from ws_maker_depth where frame=? and start_ts=?""", (fr, st)).fetchone()
        closed = db.execute("select count(*) from ws_windows where frame=? and outcome in ('up','down')",
                            (fr,)).fetchone()[0]
        print(f"{fr}: окно {st}, снимков {total}, с объёмами и страйком {full}, "
              f"последний {now-ts:.1f} с назад, исходов {closed}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--status", action="store_true")
    commands.add_argument("--stop", action="store_true")
    args = parser.parse_args()
    if args.status or args.stop:
        if not DB.is_file():
            raise SystemExit("Локальный сбор ещё не запускался")
        with closing(sqlite3.connect(DB.as_uri() + ("?mode=rw" if args.stop else "?mode=ro"), uri=True)) as db:
            if args.stop:
                with db:
                    db.execute("update capture_control set stop=1 where pid is not null")
            status(db)
        return
    DB.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(DB)) as db:
        claim(db, time.time())
        print(f"Публичный сбор 4×1h · PID {os.getpid()} · {DB}", flush=True)
        try:
            asyncio.run(collect(db))
        except KeyboardInterrupt:
            pass
        finally:
            with db:
                db.execute("update capture_control set pid=null where pid=?", (os.getpid(),))


if __name__ == "__main__":
    main()
