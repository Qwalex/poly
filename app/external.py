"""Чужие ряды рядом со свечами: финансирование и базис Binance, CoinGecko, Kalshi, CoinMarketCap.

Точка пишется только из ответа. Дыры не заполняем. В правило ордера эти ряды не входят.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime

import httpx

from app import db
from app.writer import run_write

log = logging.getLogger("external")

FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
BASIS_URL = "https://fapi.binance.com/futures/data/basis"
COINGECKO = "https://api.coingecko.com/api/v3"
KALSHI = "https://api.elections.kalshi.com/trade-api/v2/markets"
CMC = "https://pro-api.coinmarketcap.com"
# 5 минут базиса за этот срок добираются по частям, чтобы один проход не держал обслуживание.
HISTORY_DAYS = 400
BASIS_PAGES = 8
FUNDING_PAGES = 3
BASIS_LIMIT = 500
BASIS_STEP = 300

COIN_IDS = {
    "BTCUSDT": "bitcoin",
    "ETHUSDT": "ethereum",
    "SOLUSDT": "solana",
    "XRPUSDT": "ripple",
}
CMC_SYMBOLS = {"BTCUSDT": "BTC", "ETHUSDT": "ETH", "SOLUSDT": "SOL", "XRPUSDT": "XRP"}
KALSHI_SERIES = {"BTCUSDT": ("KXBTC", "KXBTCD"), "ETHUSDT": ("KXETH", "KXETHD")}


def _num(value) -> float | None:
    if isinstance(value, bool) or value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number in (float("inf"), float("-inf")):
        return None
    return number


def _price(value) -> float | None:
    """Котировка 0..1. Старый ответ Kalshi иногда отдаёт центы."""
    number = _num(value)
    if number is None:
        return None
    if 1 < number <= 100:
        number /= 100
    if not 0 < number < 1:
        return None
    return number


def _floor(start: int | None, now: int) -> int:
    past = now - HISTORY_DAYS * 86400
    if start is None:
        return past
    return max(int(start), past)


async def _save(commit, conn, rows: list[tuple]) -> int:
    if not rows:
        return 0

    def write(target, rows=rows):
        return db.upsert_external(target, rows)

    return await run_write(commit, conn, write) or 0


async def _funding_page(http: httpx.AsyncClient, symbol: str, start: int, end: int) -> list[tuple]:
    response = await http.get(FUNDING_URL, params={
        "symbol": symbol, "startTime": start * 1000, "endTime": end * 1000, "limit": 1000,
    })
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        return []
    rows = []
    for item in data:
        rate = _num(item.get("fundingRate"))
        stamp = item.get("fundingTime")
        if rate is None or stamp is None:
            continue
        rows.append(("binance", "funding_rate", int(stamp) // 1000, rate))
    return rows


async def _basis_page(http: httpx.AsyncClient, symbol: str, start: int, end: int) -> list[tuple]:
    response = await http.get(BASIS_URL, params={
        "pair": symbol, "contractType": "PERPETUAL", "period": "5m", "limit": BASIS_LIMIT,
        "startTime": start * 1000, "endTime": end * 1000,
    })
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        return []
    rows = []
    for item in data:
        rate = _num(item.get("basisRate"))
        if rate is None:
            futures, index = _num(item.get("futuresPrice")), _num(item.get("indexPrice"))
            if futures is not None and index not in (None, 0):
                rate = (futures - index) / index
        stamp = item.get("timestamp")
        if rate is None or stamp is None:
            continue
        rows.append(("binance", "basis", int(stamp) // 1000, rate))
    return rows


async def _remember(commit, conn, key: str, value: int) -> None:
    def write(target, key=key, value=value):
        with db.write(target):
            db.set_meta(target, key, value)

    await run_write(commit, conn, write)


async def _paged(http, conn, commit, symbol: str, name: str, floor: int, now: int, pages: int, step, fetch) -> int:
    """Сначала свежая страница, чтобы текущие окна не ждали старую историю. История идёт своим курсором."""
    width = BASIS_LIMIT * (step or 3600)
    total = 0
    recent_start = max(floor, now - width)
    try:
        total += await _save(commit, conn, await fetch(http, symbol, recent_start, now))
    except Exception as exc:
        log.info("ряд %s %s не догружен: %s", symbol, name, exc)
    key = f"external:{symbol}:{name}"
    saved = db.get_meta(conn, key)
    start = int(saved) if saved else floor
    if start >= recent_start:
        return total
    for _ in range(pages):
        if start >= recent_start:
            break
        end = min(recent_start, start + width)
        try:
            rows = await fetch(http, symbol, start, end)
        except Exception as exc:
            log.info("ряд %s %s не догружен: %s", symbol, name, exc)
            break
        if not rows:
            break
        total += await _save(commit, conn, rows)
        nxt = max(ts for _, _, ts, _ in rows) + (step or 1)
        if nxt <= start:
            break
        start = nxt
        await _remember(commit, conn, key, start)
    return total


async def backfill_binance_context(conn, http: httpx.AsyncClient, symbol: str,
                                   kline_start: int | None, commit=None) -> int:
    """Ставка финансирования и премия (futures − index) / index. История добирается по страницам."""
    now = int(time.time())
    floor = _floor(kline_start, now)
    total = await _paged(http, conn, commit, symbol, "funding_rate", floor, now, FUNDING_PAGES, None, _funding_page)
    total += await _paged(http, conn, commit, symbol, "basis", floor, now, BASIS_PAGES, BASIS_STEP, _basis_page)
    if total:
        log.info("контекст %s: записано %d точек", symbol, total)
    return total


async def backfill_coingecko_chart(conn, http: httpx.AsyncClient, symbol: str, commit=None) -> int:
    """Часовые цена и капитализация, только то, что отдал market_chart. Объём за сутки отсюда не берём."""
    coin = COIN_IDS.get(symbol)
    if not coin:
        return 0
    now = int(time.time())
    last = db.external_last(conn, "coingecko", "price")
    start = (last + 3600) if last else now - 90 * 86400
    if start >= now - 3600:
        return 0
    try:
        response = await http.get(
            f"{COINGECKO}/coins/{coin}/market_chart/range",
            params={"vs_currency": "usd", "from": start, "to": now},
        )
        response.raise_for_status()
        data = response.json()
    except Exception as exc:
        log.info("история CoinGecko %s не записана: %s", symbol, exc)
        return 0
    rows = []
    for name, key in (("price", "prices"), ("market_cap", "market_caps")):
        for point in data.get(key) or []:
            if not isinstance(point, (list, tuple)) or len(point) < 2:
                continue
            value = _num(point[1])
            if value is None:
                continue
            rows.append(("coingecko", name, int(point[0]) // 1000, value))
    saved = await _save(commit, conn, rows)
    if saved:
        log.info("CoinGecko %s: записано %d часовых точек", symbol, saved)
    return saved


def _close_ts(market: dict) -> int | None:
    raw = market.get("close_time") or market.get("expiration_time")
    if not raw or not isinstance(raw, str):
        return None
    try:
        return int(datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def _kalshi_mid(market: dict) -> float | None:
    def field(dollar_key: str, raw_key: str):
        dollar = market.get(dollar_key)
        return dollar if dollar not in (None, "") else market.get(raw_key)

    bid = _price(field("yes_bid_dollars", "yes_bid"))
    ask = _price(field("yes_ask_dollars", "yes_ask"))
    if bid is not None and ask is not None:
        return (bid + ask) / 2
    if bid is not None or ask is not None:
        return bid if bid is not None else ask
    return _price(field("last_price_dollars", "last_price"))


async def _kalshi_nearest(http: httpx.AsyncClient, series: tuple[str, ...]) -> float | None:
    """Ближайший срок. Среди его страйков — цена ближе всего к 50¢, а не крайний контракт за цент."""
    found: list[tuple[int, float]] = []
    now = int(time.time())
    for ticker in series:
        cursor = None
        for _ in range(5):
            params = {"status": "open", "limit": 200, "series_ticker": ticker}
            if cursor:
                params["cursor"] = cursor
            try:
                response = await http.get(KALSHI, params=params)
                if response.status_code == 404:
                    break
                response.raise_for_status()
                data = response.json()
            except Exception as exc:
                log.info("Kalshi %s не ответил: %s", ticker, exc)
                break
            markets = data.get("markets") if isinstance(data, dict) else data
            if not isinstance(markets, list):
                break
            for market in markets:
                mid = _kalshi_mid(market)
                close = _close_ts(market)
                if mid is None or close is None or close < now:
                    continue
                found.append((close, mid))
            cursor = data.get("cursor") if isinstance(data, dict) else None
            if not cursor or len(markets) < 200:
                break
    if not found:
        return None
    soonest = min(close for close, _ in found)
    near = [mid for close, mid in found if close == soonest]
    return min(near, key=lambda mid: abs(mid - 0.5))


async def poll_market_quotes(http: httpx.AsyncClient, books: list[tuple]) -> None:
    """books: (conn, commit, symbol, path). Глобальные ряды пишутся только в базу BTC."""
    now = int(time.time())
    by_symbol = {symbol: (conn, commit, path) for conn, commit, symbol, path in books}
    ids = [COIN_IDS[symbol] for symbol in by_symbol if symbol in COIN_IDS]
    if ids:
        try:
            response = await http.get(f"{COINGECKO}/coins/markets", params={
                "vs_currency": "usd", "ids": ",".join(ids),
                "price_change_percentage": "24h",
            })
            response.raise_for_status()
            payload = response.json()
        except Exception as exc:
            log.info("CoinGecko не записан: %s", exc)
            payload = []
        id_symbol = {coin: symbol for symbol, coin in COIN_IDS.items()}
        if isinstance(payload, list):
            for item in payload:
                symbol = id_symbol.get(item.get("id"))
                book = by_symbol.get(symbol or "")
                if not book:
                    continue
                conn, commit, _path = book
                fields = (
                    ("price", item.get("current_price")),
                    ("volume_24h", item.get("total_volume")),
                    ("market_cap", item.get("market_cap")),
                    ("change_24h", item.get("price_change_percentage_24h")),
                )
                rows = [("coingecko", name, now, value) for name, value in fields if _num(value) is not None]
                await _save(commit, conn, [(source, name, ts, _num(value)) for source, name, ts, value in rows])
        btc = by_symbol.get("BTCUSDT")
        if btc:
            try:
                response = await http.get(f"{COINGECKO}/global")
                response.raise_for_status()
                data = (response.json() or {}).get("data") or {}
                dominance = _num((data.get("market_cap_percentage") or {}).get("btc"))
                total = _num((data.get("total_market_cap") or {}).get("usd"))
                rows = []
                if dominance is not None:
                    rows.append(("coingecko", "btc_dominance", now, dominance))
                if total is not None:
                    rows.append(("coingecko", "total_market_cap", now, total))
                await _save(btc[1], btc[0], rows)
            except Exception as exc:
                log.info("доля BTC не записана: %s", exc)

    for symbol, series in KALSHI_SERIES.items():
        book = by_symbol.get(symbol)
        if not book:
            continue
        mid = await _kalshi_nearest(http, series)
        if mid is None:
            continue
        name = "btc_mid" if symbol == "BTCUSDT" else "eth_mid"
        await _save(book[1], book[0], [("kalshi", name, now, mid)])

    key = os.environ.get("CMC_API_KEY", "").strip()
    if not key:
        return
    symbols = [CMC_SYMBOLS[symbol] for symbol in by_symbol if symbol in CMC_SYMBOLS]
    if not symbols:
        return
    headers = {"X-CMC_PRO_API_KEY": key, "Accept": "application/json"}
    try:
        response = await http.get(f"{CMC}/v1/cryptocurrency/quotes/latest", params={
            "symbol": ",".join(symbols), "convert": "USD",
        }, headers=headers)
        response.raise_for_status()
        data = (response.json() or {}).get("data") or {}
    except Exception as exc:
        log.info("CoinMarketCap не записан: %s", exc)
        data = {}
    symbol_by_code = {code: symbol for symbol, code in CMC_SYMBOLS.items()}
    if isinstance(data, dict):
        for code, item in data.items():
            book = by_symbol.get(symbol_by_code.get(code, ""))
            quote = ((item or {}).get("quote") or {}).get("USD") or {}
            if not book or not quote:
                continue
            fields = (
                ("price", quote.get("price")),
                ("volume_24h", quote.get("volume_24h")),
                ("market_cap", quote.get("market_cap")),
                ("change_24h", quote.get("percent_change_24h")),
            )
            rows = [("cmc", name, now, _num(value)) for name, value in fields if _num(value) is not None]
            await _save(book[1], book[0], rows)
    btc = by_symbol.get("BTCUSDT")
    if not btc:
        return
    try:
        response = await http.get(f"{CMC}/v1/global-metrics/quotes/latest", params={"convert": "USD"}, headers=headers)
        response.raise_for_status()
        data = (response.json() or {}).get("data") or {}
        dominance = _num(data.get("btc_dominance"))
        total = _num(((data.get("quote") or {}).get("USD") or {}).get("total_market_cap"))
        rows = []
        if dominance is not None:
            rows.append(("cmc", "btc_dominance", now, dominance))
        if total is not None:
            rows.append(("cmc", "total_market_cap", now, total))
        await _save(btc[1], btc[0], rows)
    except Exception as exc:
        log.info("глобальный CoinMarketCap не записан: %s", exc)
