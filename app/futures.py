"""Фьючерсы BTCUSDT на Binance: открытый интерес, перевес покупок тейкеров, доля счетов в лонге.

Binance отдаёт эти 5-минутные ряды только за последние 30 дней, поэтому догружаем их регулярно.
Ставки финансирования и премию (базис) можно скачать за любой период — их не храним.
"""

from __future__ import annotations

import logging
import sqlite3
import time

import httpx

from app import db
from app.writer import run_write

log = logging.getLogger("futures")

FAPI = "https://fapi.binance.com/futures/data"
PERIOD = 300
PAGE = 499
KEEP_DAYS = 30

# эндпоинт → (колонка, по которой ищем последнюю сохранённую точку; разбор строки ответа)
SERIES = {
    "openInterestHist": ("open_interest", lambda r: {"open_interest": float(r["sumOpenInterest"]),
                                                     "oi_value": float(r["sumOpenInterestValue"])}),
    "takerlongshortRatio": ("taker_ratio", lambda r: {"taker_ratio": float(r["buySellRatio"]),
                                                      "taker_buy": float(r["buyVol"]),
                                                      "taker_sell": float(r["sellVol"])}),
    "globalLongShortAccountRatio": ("long_share", lambda r: {"long_share": float(r["longAccount"])}),
}


async def _page(http: httpx.AsyncClient, endpoint: str, start: int, end: int,
                symbol: str = "BTCUSDT") -> list[dict]:
    r = await http.get(f"{FAPI}/{endpoint}", params={"symbol": symbol, "period": "5m", "limit": 500,
                                                     "startTime": start * 1000, "endTime": end * 1000})
    r.raise_for_status()
    data = r.json()
    return data if isinstance(data, list) else []


async def backfill_futures(conn: sqlite3.Connection, http: httpx.AsyncClient,
                           symbol: str = "BTCUSDT", commit=None) -> int:
    """Догружает каждый ряд от последней сохранённой точки (не раньше 30 дней назад) до текущего момента."""
    now = int(time.time())
    floor = now - KEEP_DAYS * 86400 + PERIOD
    total = 0
    for endpoint, (column, parse) in SERIES.items():
        start = max(floor, (db.futures_last(conn, column) or 0) + PERIOD)
        while start < now:
            end = min(now, start + PAGE * PERIOD)
            rows = [(int(r["timestamp"]) // 1000, parse(r)) for r in await _page(http, endpoint, start, end, symbol)]
            if not rows:
                # Пустая страница не перепрыгивается: иначе дыра остаётся, как только дальше что-то запишется.
                break
            def save(target, rows=rows):
                with db.write(target):
                    db.upsert_futures(target, rows)

            await run_write(commit, conn, save)
            total += len(rows)
            # Следующая страница с последней полученной точки. end + 1 пропускает свечу на границе,
            # если endTime у Binance не включает её.
            nxt = max(ts for ts, _ in rows) + PERIOD
            if nxt <= start:
                break
            start = nxt
    if total:
        log.info("фьючерсы %s: записано %d точек", symbol, total)
    return total
