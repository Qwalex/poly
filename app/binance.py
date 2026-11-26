"""Минутные свечи с Binance: признаки для модели и цены окна старше 30 дней.

По умолчанию BTCUSDT. Другой символ передаётся аргументом и пишется только в базу того актива."""

from __future__ import annotations

import asyncio
import logging

import httpx

log = logging.getLogger(__name__)

KLINES_URL = "https://api.binance.com/api/v3/klines"
SYMBOL = "BTCUSDT"
MAX_LIMIT = 1000


async def fetch_klines(http: httpx.AsyncClient, start_ts: int | None = None, limit: int = MAX_LIMIT,
                       *, attempts: int = 5, timeout: float | None = None, symbol: str = SYMBOL) -> list[tuple]:
    """Возвращает [(ts, open, high, low, close, volume)] с ts в секундах (начало минуты).

    Живой тик зовёт с attempts=1: повторы со сном задерживали снимок окна на десятки секунд.
    symbol по умолчанию BTCUSDT, текущие вызовы его не передают."""
    params: dict = {"symbol": symbol, "interval": "1m", "limit": limit}
    if start_ts is not None:
        params["startTime"] = start_ts * 1000
    delay = 1.0
    for n in range(max(1, attempts)):
        try:
            resp = await http.get(KLINES_URL, params=params, timeout=timeout)
            if resp.status_code == 200:
                return [
                    (int(k[0]) // 1000, float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]))
                    for k in resp.json()
                ]
            log.warning("Binance klines -> %s %s", resp.status_code, resp.text[:200])
        except httpx.HTTPError as exc:
            log.warning("Binance klines: %s", exc)
        if n + 1 >= attempts:
            break
        await asyncio.sleep(delay)
        delay = min(delay * 2, 20)
    return []
