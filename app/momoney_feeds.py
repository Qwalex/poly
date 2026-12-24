"""Живые потоки Deribit WS, Bitstamp WS, Binance WS (BTC + ETH) и Polymarket CLOB.

Ордера на биржу не отправляет. Европейские потоки Deribit (~28 мс) и Bitstamp
(~20 мс, спот USD без USDT-базиса) дают сверхбыстрый фильтр токсичного потока;
Binance остаётся резервом и третьим подтверждением.
"""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing
import os
import threading
import time
from collections import deque
from queue import Empty, Full

log = logging.getLogger("momoney.feeds")

MAX_CLOB_PING_MS = float(os.environ.get("MOMONEY_MAX_CLOB_PING_MS", "250"))
MAX_SPOT_PING_MS = float(os.environ.get("MOMONEY_MAX_SPOT_PING_MS", "250"))
PING_GUARD_ENABLED = os.environ.get("MOMONEY_PING_GUARD", "0").strip() == "1"
PING_INTERVAL_SEC = 10.0
PING_TIMEOUT_SEC = 5.0

DERIBIT_URL = "wss://www.deribit.com/ws/api/v2"
BITSTAMP_URL = "wss://ws.bitstamp.net"
KRAKEN_URL = "wss://ws.kraken.com/v2"
BINANCE_URLS = (
    "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker/solusdt@bookTicker/xrpusdt@bookTicker",
    "wss://data-stream.binance.vision/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker/solusdt@bookTicker/xrpusdt@bookTicker",
)
MIN_SIGMA_BY_COIN = {"btc": 1.0, "eth": 0.05, "sol": 0.01, "xrp": 0.0005}
SPOT_STEP_BY_COIN = {"btc": 5.0, "eth": 0.30, "sol": 0.05, "xrp": 0.002}
CLOB_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
WS_STALE = 3.0
TICK_KEEP = 48 * 3600
TICK_KEEP_1H = 14 * 86400  # торгуемые 1h: ≥ 100 окон для проверки 2/3 → 1/3 (rules.md)
TICK_KEEP_1H_FRAMES = ("1h", "eth-1h", "sol-1h", "xrp-1h")
RECORD_MAKER_DEPTH = os.environ.get("RECORD_MAKER_DEPTH", "0") == "1"


def _num(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return number


def _top(levels, want_max: bool) -> float | None:
    prices = []
    for level in levels or []:
        size = None
        if isinstance(level, dict):
            raw = level.get("price")
            size = _num(level.get("size"))
        elif isinstance(level, (list, tuple)) and level:
            raw = level[0]
            if len(level) > 1:
                size = _num(level[1])
        else:
            continue
        if size is not None and size <= 0:
            continue
        price = _num(raw)
        if price is None or price <= 0 or price >= 1:
            continue
        prices.append(price)
    if not prices:
        return None
    return max(prices) if want_max else min(prices)


def _coin_from_text(text: str) -> str | None:
    low = str(text or "").lower()
    for coin in ("btc", "eth", "sol", "xrp"):
        if coin in low:
            return coin
    return None


def parse_binance_tick(raw: str) -> tuple[str, float] | None:
    """(coin, mid) из Binance bookTicker (одиночный или combined stream)."""
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return None
    stream = ""
    if isinstance(payload, dict) and "data" in payload and isinstance(payload["data"], dict):
        stream = str(payload.get("stream") or "").lower()
        payload = payload["data"]
    if not isinstance(payload, dict):
        return None
    bid = _num(payload.get("b"))
    ask = _num(payload.get("a"))
    if bid is None or ask is None or bid <= 0 or ask <= 0:
        return None
    coin = _coin_from_text(str(payload.get("s") or "") or stream) or "btc"
    return coin, (bid + ask) / 2.0


def parse_binance(raw: str) -> float | None:
    """Середина bookTicker. None, если это не котировка."""
    tick = parse_binance_tick(raw)
    return None if tick is None else tick[1]


def parse_deribit_tick(raw: str) -> tuple[str, float] | None:
    """(coin, mid) из Deribit public/subscribe quote.{BTC,ETH}-PERPETUAL."""
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get("method") != "subscription":
        return None
    params = payload.get("params") or {}
    channel = str(params.get("channel") or "").lower()
    data = params.get("data") or {}
    if not isinstance(data, dict):
        return None
    bid = _num(data.get("best_bid_price"))
    ask = _num(data.get("best_ask_price"))
    if bid is None or ask is None or bid <= 0 or ask <= 0:
        return None
    if "eth" in channel:
        coin = "eth"
    elif "btc" in channel:
        coin = "btc"
    else:
        return None
    return coin, (bid + ask) / 2.0


def parse_kraken_tick(raw: str) -> list[tuple[str, float]]:
    """Список (coin, mid) из Kraken WS v2 channel=ticker (event_trigger=bbo)."""
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return []
    if not isinstance(payload, dict) or payload.get("channel") != "ticker":
        return []
    rows = payload.get("data")
    if not isinstance(rows, list):
        return []
    out: list[tuple[str, float]] = []
    for item in rows:
        if not isinstance(item, dict):
            continue
        sym = str(item.get("symbol") or "").upper()
        if sym.startswith("BTC/"):
            coin = "btc"
        elif sym.startswith("ETH/"):
            coin = "eth"
        elif sym.startswith("SOL/"):
            coin = "sol"
        elif sym.startswith("XRP/"):
            coin = "xrp"
        else:
            continue
        bid = _num(item.get("bid"))
        ask = _num(item.get("ask"))
        if bid is not None and ask is not None and bid > 0 and ask > 0:
            out.append((coin, (bid + ask) / 2.0))
    return out


def parse_bitstamp_tick(raw: str) -> tuple[str, float] | None:
    """(coin, price/mid) из Bitstamp live_trades_{btc,eth,sol,xrp}usd (или order_book)."""
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    event = str(payload.get("event") or "")
    channel = str(payload.get("channel") or "").lower()
    data = payload.get("data") or {}
    if not isinstance(data, dict):
        return None
    coin = _coin_from_text(channel)
    if coin is None:
        return None
    if event == "trade":
        px = _num(data.get("price"))
        return (coin, px) if (px is not None and px > 0) else None
    if event == "data":
        bids = data.get("bids") or []
        asks = data.get("asks") or []
        if not bids or not asks:
            return None
        bid = _num(bids[0][0])
        ask = _num(asks[0][0])
        if bid is None or ask is None or bid <= 0 or ask <= 0:
            return None
        return coin, (bid + ask) / 2.0
    return None


def _top_size(levels, price):
    if price is None:
        return None
    for level in levels or ():
        if isinstance(level, dict):
            px, size = _num(level.get("price")), _num(level.get("size"))
        elif isinstance(level, (list, tuple)) and len(level) >= 2:
            px, size = _num(level[0]), _num(level[1])
        else:
            continue
        if px == price and size and size > 0:
            return size
    return None


def parse_clob(raw: str) -> list[dict]:
    """Снимки книги и price_change в общий вид {asset_id, bid, ask, last}."""
    if not raw or raw[0] not in "{[":
        return []
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return []
    items = payload if isinstance(payload, list) else [payload]
    found = []
    for item in items:
        if not isinstance(item, dict):
            continue
        kind = str(item.get("event_type") or item.get("type") or "")
        if kind == "book" or (item.get("asset_id") and ("bids" in item or "asks" in item)):
            asset = str(item.get("asset_id") or "")
            if not asset:
                continue
            found.append({
                "asset_id": asset,
                "bid": _top(item.get("bids"), True),
                "ask": _top(item.get("asks"), False),
                "last": _num(item.get("last_trade_price")),
            })
            if RECORD_MAKER_DEPTH:
                found[-1].update(snapshot=True, bid_size=_top_size(item.get("bids"), found[-1]["bid"]),
                                 ask_size=_top_size(item.get("asks"), found[-1]["ask"]))
            continue
        if kind == "price_change":
            changes = item.get("price_changes") or item.get("changes") or []
            for change in changes:
                if not isinstance(change, dict):
                    continue
                asset = str(change.get("asset_id") or "")
                if not asset:
                    continue
                found.append({
                    "asset_id": asset,
                    "bid": _num(change.get("best_bid")),
                    "ask": _num(change.get("best_ask")),
                    "last": _num(change.get("price")),
                })
                if RECORD_MAKER_DEPTH:
                    side = {"BUY": "bid", "SELL": "ask"}.get(str(change.get("side")).upper())
                    if side and found[-1][side] == found[-1]["last"]:
                        found[-1][side + "_size"] = _num(change.get("size"))
            continue
        if kind in ("best_bid_ask", "last_trade_price"):
            asset = str(item.get("asset_id") or "")
            if not asset:
                continue
            found.append({
                "asset_id": asset,
                "bid": _num(item.get("best_bid")),
                "ask": _num(item.get("best_ask")),
                "last": _num(item.get("price") or item.get("last_trade_price")),
            })
    return found


class _Book:
    __slots__ = ("bid", "ask", "last", "at", "bid_size", "ask_size", "quote_at")

    def __init__(self, bid, ask, last, at: float) -> None:
        self.bid = bid
        self.ask = ask
        self.last = last
        self.at = at
        self.bid_size = self.ask_size = self.quote_at = None


class PingStats:
    """Кольцевой буфер RTT-замеров WebSocket (последний час + min/max за всё время)."""

    def __init__(self, maxlen: int = 360) -> None:
        self._samples: deque[float] = deque(maxlen=maxlen)
        self.last_ms: float | None = None
        self.last_at: float = 0.0
        self.all_min_ms: float | None = None
        self.all_max_ms: float | None = None
        self.timeouts: int = 0

    def record(self, rtt_ms: float, now: float | None = None) -> None:
        val = max(0.1, float(rtt_ms))
        self._samples.append(val)
        self.last_ms = val
        self.last_at = time.time() if now is None else now
        if self.all_min_ms is None or val < self.all_min_ms:
            self.all_min_ms = val
        if self.all_max_ms is None or val > self.all_max_ms:
            self.all_max_ms = val

    def record_timeout(self, now: float | None = None) -> None:
        self.timeouts += 1
        self.last_ms = PING_TIMEOUT_SEC * 1000.0
        self.last_at = time.time() if now is None else now
        if self.all_max_ms is None or self.last_ms > self.all_max_ms:
            self.all_max_ms = self.last_ms

    def summary(self, limit_ms: float | None = None) -> dict:
        if not self._samples:
            return {
                "last": None if self.last_ms is None else round(self.last_ms, 1),
                "min": None,
                "max": None,
                "p50": None,
                "p95": None,
                "allMin": None if self.all_min_ms is None else round(self.all_min_ms, 1),
                "allMax": None if self.all_max_ms is None else round(self.all_max_ms, 1),
                "n": 0,
                "timeouts": self.timeouts,
                "bad": bool(limit_ms is not None and self.last_ms is not None and self.last_ms > limit_ms),
            }
        arr = sorted(self._samples)
        n = len(arr)
        p50 = arr[n // 2]
        p95 = arr[min(n - 1, int(n * 0.95))]
        return {
            "last": None if self.last_ms is None else round(self.last_ms, 1),
            "min": round(arr[0], 1),
            "max": round(arr[-1], 1),
            "p50": round(p50, 1),
            "p95": round(p95, 1),
            "allMin": None if self.all_min_ms is None else round(self.all_min_ms, 1),
            "allMax": None if self.all_max_ms is None else round(self.all_max_ms, 1),
            "n": n,
            "timeouts": self.timeouts,
            "bad": bool(limit_ms is not None and self.last_ms is not None and self.last_ms > limit_ms),
        }


async def _ws_ping_loop(ws, stats: PingStats, interval: float = PING_INTERVAL_SEC) -> None:
    """Измеряет RTT через стандартный WebSocket ping/pong фрейм без торможения основного цикла."""
    try:
        while True:
            t0 = time.monotonic()
            try:
                waiter = await ws.ping()
                await asyncio.wait_for(waiter, timeout=PING_TIMEOUT_SEC)
                stats.record((time.monotonic() - t0) * 1000.0)
            except asyncio.TimeoutError:
                stats.record_timeout()
            except asyncio.CancelledError:
                raise
            except Exception:
                return
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        return


class _SpotFeedBase:
    """Общий секундный буфер середин BTC/ETH, d_3s и sigma_1s для любой спот/перп биржи."""

    def __init__(self, wake: asyncio.Event, name: str) -> None:
        self._wake = wake
        self.name = name
        self.connected = False
        self.ping = PingStats()
        self._mids: dict[str, float] = {}
        self._ats: dict[str, float] = {}
        self._seconds: dict[str, deque[tuple[int, float]]] = {
            coin: deque(maxlen=180) for coin in ("btc", "eth", "sol", "xrp")
        }
        self._last_wake: float = 0.0
        self._task: asyncio.Task | None = None

    @property
    def mid(self) -> float | None:
        return self._mids.get("btc")

    @property
    def at(self) -> float:
        return self._ats.get("btc", 0.0)

    def mid_for(self, coin: str = "btc") -> float | None:
        return self._mids.get(coin)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    def age(self, coin: str = "btc") -> float | None:
        at = self._ats.get(coin, 0.0)
        if at <= 0:
            return None
        return max(0.0, time.time() - at)

    def is_fresh(self, coin: str = "btc", max_age: float = 5.0) -> bool:
        age = self.age(coin)
        return bool(self.connected and age is not None and age <= max_age)

    def _remember(self, coin: str, mid: float, now: float) -> None:
        prev = self._mids.get(coin)
        self._mids[coin] = mid
        self._ats[coin] = now
        buf = self._seconds.setdefault(coin, deque(maxlen=180))
        second = int(now)
        if buf and buf[-1][0] == second:
            buf[-1] = (second, mid)
        else:
            buf.append((second, mid))
        jump = SPOT_STEP_BY_COIN.get(coin, 2.0) * 0.4
        if (now - self._last_wake >= 0.2) or (prev is not None and abs(mid - prev) >= jump):
            self._last_wake = now
            self._wake.set()

    def d_3s(self, coin: str = "btc") -> float | None:
        mid = self._mids.get(coin)
        buf = self._seconds.get(coin)
        if mid is None or not buf or len(buf) < 2:
            return None
        now = buf[-1][0]
        prior = None
        for second, price in reversed(buf):
            if now - second >= 3:
                prior = price
                break
        if prior is None:
            return None
        return mid - prior

    def d_btc_3s(self) -> float | None:
        return self.d_3s("btc")

    def sigma_1s(self, coin: str = "btc") -> float | None:
        buf = self._seconds.get(coin)
        if not buf or len(buf) < 8:
            return None
        ordered = list(buf)
        diffs = []
        for (left_s, left_p), (right_s, right_p) in zip(ordered, ordered[1:]):
            gap = right_s - left_s
            if gap <= 0 or gap > 3:
                continue
            diffs.append((right_p - left_p) / gap)
        if len(diffs) < 5:
            return None
        mean = sum(diffs) / len(diffs)
        var = sum((item - mean) ** 2 for item in diffs) / (len(diffs) - 1)
        if var <= 0:
            return None
        return var ** 0.5

    async def _run(self) -> None:
        raise NotImplementedError


class DeribitTickerFeed(_SpotFeedBase):
    """Публичный WS Deribit (Equinix LD4 Лондон, ~28 мс до VPS): BTC-PERPETUAL и ETH-PERPETUAL."""

    def __init__(self, wake: asyncio.Event) -> None:
        super().__init__(wake, "deribit")

    async def _run(self) -> None:
        import websockets

        sub = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "public/subscribe",
            "params": {"channels": ["quote.BTC-PERPETUAL", "quote.ETH-PERPETUAL"]},
        })
        while True:
            try:
                async with websockets.connect(DERIBIT_URL, ping_interval=20, ping_timeout=20, open_timeout=10) as ws:
                    await ws.send(sub)
                    self.connected = True
                    log.info("deribit ws подключен (BTC-PERPETUAL + ETH-PERPETUAL)")
                    ping_task = asyncio.create_task(_ws_ping_loop(ws, self.ping))
                    try:
                        async for raw in ws:
                            tick = parse_deribit_tick(raw if isinstance(raw, str) else raw.decode())
                            if tick is None:
                                continue
                            coin, mid = tick
                            self._remember(coin, mid, time.time())
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("deribit ws прервался: %s", type(exc).__name__)
                await asyncio.sleep(2)


class BitstampTickerFeed(_SpotFeedBase):
    """Лёгкий публичный WS Bitstamp (AWS Франкфурт, ~20 мс): сделки live_trades BTC/USD и ETH/USD (~290 Б/тик)."""

    def __init__(self, wake: asyncio.Event) -> None:
        super().__init__(wake, "bitstamp")

    async def _run(self) -> None:
        import websockets

        subs = (
            json.dumps({"event": "bts:subscribe", "data": {"channel": "live_trades_btcusd"}}),
            json.dumps({"event": "bts:subscribe", "data": {"channel": "live_trades_ethusd"}}),
            json.dumps({"event": "bts:subscribe", "data": {"channel": "live_trades_solusd"}}),
            json.dumps({"event": "bts:subscribe", "data": {"channel": "live_trades_xrpusd"}}),
        )
        while True:
            try:
                async with websockets.connect(BITSTAMP_URL, ping_interval=20, ping_timeout=20, open_timeout=10) as ws:
                    for msg in subs:
                        await ws.send(msg)
                    self.connected = True
                    log.info("bitstamp ws подключен (live_trades BTC/ETH/SOL/XRP USD)")
                    ping_task = asyncio.create_task(_ws_ping_loop(ws, self.ping))
                    try:
                        async for raw in ws:
                            tick = parse_bitstamp_tick(raw if isinstance(raw, str) else raw.decode())
                            if tick is None:
                                continue
                            coin, mid = tick
                            self._remember(coin, mid, time.time())
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("bitstamp ws прервался: %s", type(exc).__name__)
                await asyncio.sleep(2)


class KrakenTickerFeed(_SpotFeedBase):
    """Быстрый европейский WS Kraken v2 (~40 мс): BBO по BTC/ETH/SOL/XRP USD."""

    def __init__(self, wake: asyncio.Event) -> None:
        super().__init__(wake, "kraken")

    async def _run(self) -> None:
        import websockets

        sub = json.dumps({
            "method": "subscribe",
            "params": {
                "channel": "ticker",
                "event_trigger": "bbo",
                "symbol": ["BTC/USD", "ETH/USD", "SOL/USD", "XRP/USD"],
            },
        })
        while True:
            try:
                async with websockets.connect(KRAKEN_URL, ping_interval=20, ping_timeout=20, open_timeout=10) as ws:
                    await ws.send(sub)
                    self.connected = True
                    log.info("kraken ws подключен (BBO BTC/ETH/SOL/XRP USD)")
                    ping_task = asyncio.create_task(_ws_ping_loop(ws, self.ping))
                    try:
                        async for raw in ws:
                            ticks = parse_kraken_tick(raw if isinstance(raw, str) else raw.decode())
                            if not ticks:
                                continue
                            now = time.time()
                            for coin, mid in ticks:
                                self._remember(coin, mid, now)
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("kraken ws прервался: %s", type(exc).__name__)
                await asyncio.sleep(2)


class BinanceTickerFeed(_SpotFeedBase):
    """Резервный и подтверждающий WS Binance (Токио): BTCUSDT и ETHUSDT."""

    def __init__(self, wake: asyncio.Event) -> None:
        super().__init__(wake, "binance")

    async def _run(self) -> None:
        import websockets

        index = 0
        while True:
            url = BINANCE_URLS[index % len(BINANCE_URLS)]
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, open_timeout=10) as ws:
                    self.connected = True
                    index = 0
                    log.info("binance ws подключен (BTC/ETH/SOL/XRP USDT)")
                    ping_task = asyncio.create_task(_ws_ping_loop(ws, self.ping))
                    try:
                        async for raw in ws:
                            tick = parse_binance_tick(raw if isinstance(raw, str) else raw.decode())
                            if tick is None:
                                continue
                            coin, mid = tick
                            self._remember(coin, mid, time.time())
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("binance ws прервался: %s", type(exc).__name__)
                index += 1
                await asyncio.sleep(2)


def toxic_side(d_3s: float | None, sigma_1s: float | None, mult: float = 1.5, min_sigma: float = 1.0) -> str | None:
    """Падающая сторона токена при резком импульсе базовой монеты (не ловить падающий нож).

    Спот резко вверх -> падает Down; спот резко вниз -> падает Up.
    """
    if d_3s is None or sigma_1s is None:
        return None
    sigma = max(float(sigma_1s), float(min_sigma))
    thresh = mult * sigma * (3.0 ** 0.5)
    if d_3s > thresh:
        return "down"
    if d_3s < -thresh:
        return "up"
    return None


class ClobMarketFeed:
    """Стакан текущих токенов активных окон. При смене окна подписка обновляется."""

    def __init__(self, wake: asyncio.Event | None = None, name: str = "clob") -> None:
        self._wake = wake
        self.name = name
        self.connected = False
        self.ping = PingStats()
        self._books: dict[str, _Book] = {}
        self._want: tuple[str, ...] = ()
        self._resub = False
        self._last_rx: float = 0.0
        self._thread: threading.Thread | None = None
        self._main_loop: asyncio.AbstractEventLoop | None = None
        self._isolated = False
        self._cmd_q = None
        self._snap_q = None
        self._ctx = None
        self._proc = None
        self._rx_thread: threading.Thread | None = None

    def isolate(self) -> None:
        """Фоновый поток в своём процессе: общий GIL не успевает вычитывать 26 токенов."""
        if self._cmd_q is not None:
            return
        self._isolated = True
        self._ctx = multiprocessing.get_context("spawn")
        self._cmd_q = self._ctx.Queue()
        self._snap_q = self._ctx.Queue(maxsize=1)

    def start(self) -> None:
        if self._isolated:
            if self._proc is not None and self._proc.is_alive():
                return
            self._proc = self._ctx.Process(
                target=_clob_bg_entry, args=(self._cmd_q, self._snap_q), daemon=True, name="clob-bg",
            )
            self._proc.start()
            if self._rx_thread is None or not self._rx_thread.is_alive():
                self._rx_thread = threading.Thread(target=self._apply_snaps, name="ws-clob_bg-snap", daemon=True)
                self._rx_thread.start()
            if self._want:
                self._cmd_q.put(self._want)
            return
        if self._thread is not None and self._thread.is_alive():
            return
        try:
            self._main_loop = asyncio.get_running_loop()
        except RuntimeError:
            self._main_loop = None
        self._thread = threading.Thread(target=self._thread_main, name=f"ws-{self.name}", daemon=True)
        self._thread.start()

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run())
        except Exception:
            log.exception("%s ws поток остановился", self.name)

    def _wake_main(self) -> None:
        wake = self._wake
        loop = self._main_loop
        if wake is None or loop is None or not loop.is_running():
            return
        loop.call_soon_threadsafe(wake.set)

    def want(self, asset_ids: list[str]) -> None:
        fresh = tuple(dict.fromkeys(item for item in asset_ids if item))
        if fresh != self._want:
            self._want = fresh
            self._resub = True
            if self._cmd_q is not None:
                self._cmd_q.put(fresh)
            if self._wake is not None:
                self._wake.set()

    def _apply_snaps(self) -> None:
        while True:
            try:
                snap = self._snap_q.get(timeout=5)
            except Empty:
                if self._proc is not None and not self._proc.is_alive():
                    self.connected = False
                continue
            self.connected = bool(snap.get("connected"))
            self._last_rx = float(snap.get("last_rx") or 0)
            books = {}
            for asset, rec in (snap.get("books") or {}).items():
                bid, ask, last, at = rec
                books[asset] = _Book(bid, ask, last, at)
            self._books = books
            self.ping.last_ms = snap.get("ping_last")
            self.ping.timeouts = int(snap.get("timeouts") or 0)

    def quote(self, asset_id: str, now: float | None = None) -> dict | None:
        book = self._books.get(asset_id)
        if book is None or book.bid is None or book.ask is None:
            return None
        moment = time.time() if now is None else now
        if moment - book.at > WS_STALE:
            return None
        quote = {"bid": book.bid, "ask": book.ask, "last": book.last, "at": book.at}
        if RECORD_MAKER_DEPTH:
            quote.update(bid_size=book.bid_size, ask_size=book.ask_size, quote_at=book.quote_at)
        return quote

    def age(self) -> float | None:
        if not self._books:
            return None
        latest = max(book.at for book in self._books.values())
        return max(0.0, time.time() - latest)

    def _apply(self, updates: list[dict], now: float) -> None:
        bbo_changed = False
        for item in updates:
            asset = item["asset_id"]
            prev = self._books.get(asset)
            bid = item["bid"] if item["bid"] is not None else (prev.bid if prev else None)
            ask = item["ask"] if item["ask"] is not None else (prev.ask if prev else None)
            last = item["last"] if item["last"] is not None else (prev.last if prev else None)
            if bid is None and ask is None:
                continue
            if bid is not None and (bid <= 0 or bid >= 1):
                bid = prev.bid if prev else None
            if ask is not None and (ask <= 0 or ask >= 1):
                ask = prev.ask if prev else None
            if prev is None or prev.bid != bid or prev.ask != ask:
                bbo_changed = True
            book = _Book(bid, ask, last, now)
            if RECORD_MAKER_DEPTH:
                # Нельзя переносить размер со старого уровня на новую лучшую цену.
                for side in ("bid", "ask"):
                    key = side + "_size"
                    size = item.get(key)
                    if key not in item and prev and getattr(prev, side) == getattr(book, side):
                        size = getattr(prev, key)
                    setattr(book, key, size if size and size > 0 else None)
                if item["bid"] == bid and item["ask"] == ask:
                    book.quote_at = now
                elif prev and prev.bid == bid and prev.ask == ask:
                    book.quote_at = prev.quote_at
            self._books[asset] = book
        if bbo_changed:
            self._wake_main()

    async def _run(self) -> None:
        import websockets

        while True:
            if not self._want:
                await asyncio.sleep(0.5)
                continue
            subscribed = self._want
            reopen_fast = False
            reason: str | None = None
            try:
                # Очередь по умолчанию — 16 кадров: на фоне ~1000 сообщений/с чтение
                # встаёт и сервер рвёт TCP. recv нельзя отменять wait_for: оборванный
                # кадр оставляет сокет без данных и без close-frame.
                async with websockets.connect(
                    CLOB_URL, ping_interval=None, open_timeout=10, max_queue=None,
                ) as ws:
                    self.connected = True
                    self._resub = False
                    self._books.clear()
                    self._last_rx = 0.0
                    await ws.send(json.dumps({"assets_ids": list(subscribed), "type": "market"}))
                    log.info("%s ws подключен (%d токенов)", self.name, len(subscribed))
                    ping_sent_mono: float | None = None
                    opened = time.time()

                    async def steer() -> None:
                        nonlocal reason, ping_sent_mono
                        next_ping = time.monotonic() + PING_INTERVAL_SEC
                        while True:
                            await asyncio.sleep(1.0)
                            if self._resub and self._want != subscribed:
                                reason = "resub"
                                await ws.close()
                                return
                            last = self._last_rx or opened
                            if time.time() - last > 20.0:
                                reason = "silence"
                                await ws.close()
                                return
                            mono_now = time.monotonic()
                            if ping_sent_mono is not None and mono_now - ping_sent_mono > PING_TIMEOUT_SEC:
                                self.ping.record_timeout()
                                ping_sent_mono = None
                            if ping_sent_mono is None and mono_now >= next_ping:
                                await ws.send("PING")
                                sent = time.monotonic()
                                ping_sent_mono = sent
                                next_ping = sent + PING_INTERVAL_SEC

                    steer_task = asyncio.create_task(steer())
                    try:
                        while True:
                            raw = await ws.recv()
                            if isinstance(raw, bytes):
                                raw = raw.decode()
                            now_rx = time.time()
                            self._last_rx = now_rx
                            if raw in ("PONG", "pong"):
                                if ping_sent_mono is not None:
                                    self.ping.record((time.monotonic() - ping_sent_mono) * 1000.0, now_rx)
                                    ping_sent_mono = None
                                continue
                            self._apply(parse_clob(raw), now_rx)
                    finally:
                        steer_task.cancel()
                        try:
                            await steer_task
                        except asyncio.CancelledError:
                            pass
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                if reason == "resub":
                    reopen_fast = True
                else:
                    if reason == "silence":
                        log.info("%s ws тишина 20 с, переподключение", self.name)
                    else:
                        log.info("%s ws прервался: %s", self.name, exc)
                    await asyncio.sleep(2)
                continue
            if not reopen_fast:
                self.connected = False
                await asyncio.sleep(1)


def _clob_bg_entry(cmd_q, snap_q) -> None:
    """Отдельный процесс: только чтение фонового CLOB, без GIL основного сервера."""
    feed = ClobMarketFeed(None, name="clob_bg")

    async def pump() -> None:
        asyncio.create_task(feed._run())
        while True:
            while True:
                try:
                    fresh = cmd_q.get_nowait()
                except Empty:
                    break
                feed.want(list(fresh))
            books = {
                asset: (book.bid, book.ask, book.last, book.at)
                for asset, book in list(feed._books.items())
            }
            snap = {
                "connected": feed.connected,
                "last_rx": feed._last_rx,
                "books": books,
                "ping_last": feed.ping.last_ms,
                "timeouts": feed.ping.timeouts,
            }
            try:
                snap_q.put_nowait(snap)
            except Full:
                try:
                    snap_q.get_nowait()
                except Empty:
                    pass
                try:
                    snap_q.put_nowait(snap)
                except Full:
                    pass
            await asyncio.sleep(0.05)

    try:
        asyncio.run(pump())
    except Exception:
        log.exception("clob_bg процесс остановился")


class _FanoutEvent(asyncio.Event):
    """wake для momoney + зеркальное событие mirror для независимых потребителей (p_fair+)."""

    def __init__(self) -> None:
        super().__init__()
        self.mirror = asyncio.Event()

    def set(self) -> None:
        super().set()
        self.mirror.set()


class FeedHub:
    def __init__(self) -> None:
        self.wake = _FanoutEvent()
        self.bitstamp = BitstampTickerFeed(self.wake)
        self.deribit = DeribitTickerFeed(self.wake)
        self.kraken = KrakenTickerFeed(self.wake)
        self.binance = BinanceTickerFeed(self.wake)
        # Приоритетный торговый сокет (только торгуемые 1h/4h/1d токены) и изолированный фоновый (ws_ticks 5m/15m).
        self.clob = ClobMarketFeed(self.wake, name="clob")
        self.clob_bg = ClobMarketFeed(None, name="clob_bg")
        self.clob_bg.isolate()
        self.started = False

    def start(self) -> None:
        if self.started:
            return
        self.started = True
        self.bitstamp.start()
        self.deribit.start()
        self.kraken.start()
        self.binance.start()
        self.clob.start()
        self.clob_bg.start()

    def clob_quote(self, asset_id: str, now: float | None = None) -> dict | None:
        q = self.clob.quote(asset_id, now)
        if q is not None:
            return q
        return self.clob_bg.quote(asset_id, now)

    def sigma_1s(self, coin: str = "btc") -> float | None:
        """Реально измеренная σ₁с по самому свежему спот-фиду (или None на холодном старте)."""
        for feed in self._ordered_spots():
            if self._is_spot_fresh(feed, coin):
                sig = feed.sigma_1s(coin)
                if sig is not None and sig > 0:
                    return float(sig)
        sig = self.binance.sigma_1s(coin)
        if sig is not None and sig > 0:
            return float(sig)
        return None

    def _ordered_spots(self) -> tuple[_SpotFeedBase, ...]:
        # Приоритет: Deribit LD4 (~35 мс) -> Kraken BBO (~40 мс, есть SOL/XRP) -> Bitstamp (~28 мс) -> Binance (~330 мс).
        return (self.deribit, self.kraken, self.bitstamp, self.binance)

    def _is_spot_fresh(self, feed: _SpotFeedBase, coin: str) -> bool:
        max_age = 30.0 if feed is self.bitstamp else 5.0
        return feed.is_fresh(coin, max_age=max_age)

    def spot_mid(self, coin: str = "btc") -> float | None:
        for feed in (self.kraken, self.bitstamp, self.deribit, self.binance):
            if self._is_spot_fresh(feed, coin):
                return feed.mid_for(coin)
        for feed in (self.kraken, self.bitstamp, self.deribit, self.binance):
            val = feed.mid_for(coin)
            if val is not None:
                return val
        return None

    def impulse(self, coin: str = "btc") -> tuple[float | None, float | None]:
        for feed in self._ordered_spots():
            if self._is_spot_fresh(feed, coin):
                d3, sig = feed.d_3s(coin), feed.sigma_1s(coin)
                if d3 is not None and sig is not None:
                    return d3, sig
        return self.binance.d_3s(coin), self.binance.sigma_1s(coin)

    def toxic(self, coin: str = "btc") -> str | None:
        """Срабатывает, как только ЛЮБОЙ живой быстрый фид (Deribit / Bitstamp / Binance) фиксирует резкий импульс."""
        min_sig = MIN_SIGMA_BY_COIN.get(coin, 1.0)
        for feed in self._ordered_spots():
            if not self._is_spot_fresh(feed, coin):
                continue
            side = toxic_side(feed.d_3s(coin), feed.sigma_1s(coin), min_sigma=min_sig)
            if side is not None:
                return side
        return None

    def current_pings(self) -> dict[str, float | None]:
        """Текущие RTT (мс) по всем WS-фидам и лучший быстрый европейский спот."""
        fast = [
            f.ping.last_ms
            for f in (self.bitstamp, self.deribit, self.kraken)
            if f.connected and f.ping.last_ms is not None
        ]
        return {
            "clob_ms": None if self.clob.ping.last_ms is None else round(self.clob.ping.last_ms, 1),
            "bitstamp_ms": None if self.bitstamp.ping.last_ms is None else round(self.bitstamp.ping.last_ms, 1),
            "deribit_ms": None if self.deribit.ping.last_ms is None else round(self.deribit.ping.last_ms, 1),
            "kraken_ms": None if self.kraken.ping.last_ms is None else round(self.kraken.ping.last_ms, 1),
            "binance_ms": None if self.binance.ping.last_ms is None else round(self.binance.ping.last_ms, 1),
            "spot_ms": round(min(fast), 1) if fast else None,
        }

    def ping_alert_reason(self) -> str | None:
        """Возвращает описание скачка пинга выше порога (независимо от того, включена ли блокировка)."""
        clob_ms = self.clob.ping.last_ms
        if clob_ms is not None and clob_ms > MAX_CLOB_PING_MS:
            return f"CLOB {clob_ms:.0f} мс > {MAX_CLOB_PING_MS:.0f} мс"
        fast_pings = [
            f.ping.last_ms
            for f in (self.bitstamp, self.deribit, self.kraken)
            if f.connected and f.ping.last_ms is not None
        ]
        if fast_pings and min(fast_pings) > MAX_SPOT_PING_MS:
            return f"спот {min(fast_pings):.0f} мс > {MAX_SPOT_PING_MS:.0f} мс"
        return None

    def bad_ping_reason(self) -> str | None:
        """Возвращает причину блокировки новых входов при высоком пинге (только если включён PING_GUARD_ENABLED)."""
        if not PING_GUARD_ENABLED:
            return None
        return self.ping_alert_reason()

    def status(self) -> dict:
        clob_age = self.clob.age()
        clob_rx_age = None if self.clob._last_rx <= 0 else max(0.0, time.time() - self.clob._last_rx)
        clob_bg_rx_age = None if self.clob_bg._last_rx <= 0 else max(0.0, time.time() - self.clob_bg._last_rx)
        d3, sig = self.impulse("btc")
        btc = self.spot_mid("btc")
        eth = self.spot_mid("eth")
        source = next((f.name for f in (self.kraken, self.bitstamp, self.deribit, self.binance) if self._is_spot_fresh(f, "btc")), None)
        return {
            "bitstamp": self._is_spot_fresh(self.bitstamp, "btc"),
            "deribit": self._is_spot_fresh(self.deribit, "btc"),
            "kraken": self._is_spot_fresh(self.kraken, "btc"),
            "binance": self._is_spot_fresh(self.binance, "btc"),
            "clob": bool(self.clob.connected and clob_rx_age is not None and clob_rx_age <= 15.0),
            "clob_bg": bool(self.clob_bg.connected and clob_bg_rx_age is not None and clob_bg_rx_age <= 15.0),
            "source": source,
            "btc": None if btc is None else round(btc, 2),
            "eth": None if eth is None else round(eth, 2),
            "d_btc_3s": None if d3 is None else round(d3, 2),
            "sigma_1s": None if sig is None else round(sig, 2),
            "toxic": self.toxic("btc"),
            "eth_toxic": self.toxic("eth"),
            "clob_age": None if clob_age is None else round(clob_age, 1),
            "pings": {
                "clob": self.clob.ping.summary(MAX_CLOB_PING_MS),
                "clob_bg": self.clob_bg.ping.summary(None),
                "bitstamp": self.bitstamp.ping.summary(MAX_SPOT_PING_MS),
                "deribit": self.deribit.ping.summary(MAX_SPOT_PING_MS),
                "kraken": self.kraken.ping.summary(MAX_SPOT_PING_MS),
                "binance": self.binance.ping.summary(None),
            },
            "ping_bad": self.bad_ping_reason(),
            "ping_alert": self.ping_alert_reason(),
            "ping_guard_enabled": PING_GUARD_ENABLED,
            "ping_limit_ms": {"clob": MAX_CLOB_PING_MS, "spot": MAX_SPOT_PING_MS},
        }


hub = FeedHub()


def consider_tick(memory: dict, frame: str, now: float, up_bid, up_ask, down_bid, down_ask, spot) -> dict | None:
    """Строка ws_ticks, если стакан сдвинулся на 1 цент, спот на порог или прошло время шага."""
    key = frame
    prev = memory.get(key)
    moved = prev is None
    text = str(frame)
    coin = text.split("-", 1)[0] if "-" in text else "btc"
    spot_step = SPOT_STEP_BY_COIN.get(coin, 5.0)
    time_step = 5.0 if text.endswith(("4h", "1d")) else (2.0 if text.endswith("1h") else 1.0)
    if prev is not None:
        then, pub, pua, pdb, pda, pspot = prev
        if now - then >= time_step:
            moved = True
        for old, new in ((pub, up_bid), (pua, up_ask), (pdb, down_bid), (pda, down_ask)):
            if old is None or new is None:
                continue
            if abs(float(new) - float(old)) >= 0.01 - 1e-9:
                moved = True
        if pspot is not None and spot is not None and abs(float(spot) - float(pspot)) >= spot_step:
            moved = True
    if not moved:
        return None
    memory[key] = (now, up_bid, up_ask, down_bid, down_ask, spot)
    return {
        "ts": now,
        "frame": frame,
        "up_bid": up_bid,
        "up_ask": up_ask,
        "down_bid": down_bid,
        "down_ask": down_ask,
        "btc_mid": spot,
    }


def tick_sql() -> str:
    return """
        create table if not exists ws_ticks (
          id integer primary key autoincrement,
          ts real not null,
          frame text not null,
          start_ts integer not null,
          up_bid real,
          up_ask real,
          down_bid real,
          down_ask real,
          btc_mid real
        );
        create index if not exists ws_ticks_lookup on ws_ticks(frame, start_ts, ts);
        create table if not exists ws_maker_depth (
          frame text not null, start_ts integer not null, ts real not null,
          up_at real, down_at real, spot real, strike real,
          up_bid real, up_ask real, down_bid real, down_ask real,
          up_bid_size real, up_ask_size real, down_bid_size real, down_ask_size real,
          primary key(frame, start_ts, ts)
        ) without rowid;
    """


_live_tick_ts: dict[str, float] = {}


def note_live_tick(frame: str, ts: float) -> None:
    """Свежий ts тика в памяти процесса: счётчики ws_ticks кэшируются, индикатор — нет."""
    prev = _live_tick_ts.get(frame, 0.0)
    if ts > prev:
        _live_tick_ts[frame] = float(ts)


def live_tick_ts() -> dict[str, float]:
    return _live_tick_ts


def insert_tick(conn, start_ts: int, row: dict) -> None:
    conn.execute(
        """insert into ws_ticks (ts, frame, start_ts, up_bid, up_ask, down_bid, down_ask, btc_mid)
           values (?, ?, ?, ?, ?, ?, ?, ?)""",
        (row["ts"], row["frame"], int(start_ts), row["up_bid"], row["up_ask"],
         row["down_bid"], row["down_ask"], row["btc_mid"]),
    )
    note_live_tick(str(row["frame"]), float(row["ts"]))


def insert_maker_depth(conn, frame, start_ts, ts, quotes, spot, strike) -> None:
    """Отдельная лента решений: размер лучшего уровня в долях, неизвестный = NULL."""
    conn.execute(
        """insert or ignore into ws_maker_depth
           (frame,start_ts,ts,up_at,down_at,spot,strike,up_bid,up_ask,down_bid,down_ask,
            up_bid_size,up_ask_size,down_bid_size,down_ask_size)
           values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (frame, start_ts, ts, quotes.get("up_at"), quotes.get("down_at"), spot, strike,
         *(quotes.get(side + suffix) for suffix in ("", "_size")
           for side in ("up_bid", "up_ask", "down_bid", "down_ask"))),
    )


def prune_ticks(conn, now: float) -> None:
    """Короткие/фоновые фреймы храним TICK_KEEP, торгуемые 1h — TICK_KEEP_1H (набор выборки для 2/3 → 1/3)."""
    placeholders = ",".join("?" for _ in TICK_KEEP_1H_FRAMES)
    conn.execute(f"delete from ws_maker_depth where frame in ({placeholders}) and start_ts < ?",
                 (*TICK_KEEP_1H_FRAMES, now - TICK_KEEP_1H))
    conn.execute(
        f"delete from ws_ticks where frame not in ({placeholders}) and ts < ?",
        (*TICK_KEEP_1H_FRAMES, now - TICK_KEEP),
    )
    conn.execute(
        f"delete from ws_ticks where frame in ({placeholders}) and ts < ?",
        (*TICK_KEEP_1H_FRAMES, now - TICK_KEEP_1H),
    )
