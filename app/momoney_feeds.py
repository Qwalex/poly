"""Живые потоки Deribit WS, Bitstamp WS, Binance WS (BTC + ETH) и Polymarket CLOB.

Ордера на биржу не отправляет. Европейские потоки Deribit (~28 мс) и Bitstamp
(~20 мс, спот USD без USDT-базиса) дают сверхбыстрый фильтр токсичного потока;
Binance остаётся резервом и третьим подтверждением.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque

log = logging.getLogger("momoney.feeds")

DERIBIT_URL = "wss://www.deribit.com/ws/api/v2"
BITSTAMP_URL = "wss://ws.bitstamp.net"
BINANCE_URLS = (
    "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker",
    "wss://data-stream.binance.vision/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker",
)
CLOB_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
WS_STALE = 3.0
TICK_KEEP = 48 * 3600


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
    sym = str(payload.get("s") or "").lower()
    coin = "eth" if (sym.startswith("eth") or stream.startswith("eth")) else "btc"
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


def parse_bitstamp_tick(raw: str) -> tuple[str, float] | None:
    """(coin, price/mid) из Bitstamp live_trades_{btc,eth}usd (или order_book)."""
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
    if "eth" in channel:
        coin = "eth"
    elif "btc" in channel:
        coin = "btc"
    else:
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


def parse_clob(raw: str) -> list[dict]:
    """Снимки книги и price_change в общий вид {asset_id, bid, ask, last}."""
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
    __slots__ = ("bid", "ask", "last", "at")

    def __init__(self, bid, ask, last, at: float) -> None:
        self.bid = bid
        self.ask = ask
        self.last = last
        self.at = at


class _SpotFeedBase:
    """Общий секундный буфер середин BTC/ETH, d_3s и sigma_1s для любой спот/перп биржи."""

    def __init__(self, wake: asyncio.Event, name: str) -> None:
        self._wake = wake
        self.name = name
        self.connected = False
        self._mids: dict[str, float] = {}
        self._ats: dict[str, float] = {}
        self._seconds: dict[str, deque[tuple[int, float]]] = {
            "btc": deque(maxlen=180),
            "eth": deque(maxlen=180),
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
        jump = 0.2 if coin == "eth" else 2.0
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
                    async for raw in ws:
                        tick = parse_deribit_tick(raw if isinstance(raw, str) else raw.decode())
                        if tick is None:
                            continue
                        coin, mid = tick
                        self._remember(coin, mid, time.time())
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
        )
        while True:
            try:
                async with websockets.connect(BITSTAMP_URL, ping_interval=20, ping_timeout=20, open_timeout=10) as ws:
                    for msg in subs:
                        await ws.send(msg)
                    self.connected = True
                    log.info("bitstamp ws подключен (live_trades BTC/USD + ETH/USD)")
                    async for raw in ws:
                        tick = parse_bitstamp_tick(raw if isinstance(raw, str) else raw.decode())
                        if tick is None:
                            continue
                        coin, mid = tick
                        self._remember(coin, mid, time.time())
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("bitstamp ws прервался: %s", type(exc).__name__)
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
                    log.info("binance ws подключен (BTCUSDT + ETHUSDT)")
                    async for raw in ws:
                        tick = parse_binance_tick(raw if isinstance(raw, str) else raw.decode())
                        if tick is None:
                            continue
                        coin, mid = tick
                        self._remember(coin, mid, time.time())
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

    def __init__(self, wake: asyncio.Event) -> None:
        self._wake = wake
        self.connected = False
        self._books: dict[str, _Book] = {}
        self._want: tuple[str, ...] = ()
        self._resub = False
        self._last_rx: float = 0.0
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    def want(self, asset_ids: list[str]) -> None:
        fresh = tuple(dict.fromkeys(item for item in asset_ids if item))
        if fresh != self._want:
            self._want = fresh
            self._resub = True
            self._wake.set()

    def quote(self, asset_id: str, now: float | None = None) -> dict | None:
        book = self._books.get(asset_id)
        if book is None or book.bid is None or book.ask is None:
            return None
        moment = time.time() if now is None else now
        if moment - book.at > WS_STALE:
            return None
        return {"bid": book.bid, "ask": book.ask, "last": book.last, "at": book.at}

    def age(self) -> float | None:
        if not self._books:
            return None
        latest = max(book.at for book in self._books.values())
        return max(0.0, time.time() - latest)

    def _apply(self, updates: list[dict], now: float) -> None:
        changed = False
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
            self._books[asset] = _Book(bid, ask, last, now)
            changed = True
        if changed:
            self._wake.set()

    async def _run(self) -> None:
        import websockets

        while True:
            if not self._want:
                await asyncio.sleep(0.5)
                continue
            subscribed = self._want
            reopen_fast = False
            try:
                async with websockets.connect(CLOB_URL, ping_interval=None, open_timeout=10) as ws:
                    self.connected = True
                    self._resub = False
                    self._books.clear()
                    await ws.send(json.dumps({"assets_ids": list(subscribed), "type": "market"}))
                    log.info("clob ws подключен (%d токенов)", len(subscribed))
                    ping_at = time.time()
                    while True:
                        if self._resub and self._want != subscribed:
                            reopen_fast = True
                            break
                        if time.time() - ping_at >= 10:
                            await ws.send("PING")
                            ping_at = time.time()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        if isinstance(raw, bytes):
                            raw = raw.decode()
                        now_rx = time.time()
                        self._last_rx = now_rx
                        if raw in ("PONG", "pong"):
                            continue
                        self._apply(parse_clob(raw), now_rx)
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                log.info("clob ws прервался: %s", type(exc).__name__)
                await asyncio.sleep(2)
                continue
            if not reopen_fast:
                self.connected = False
                await asyncio.sleep(1)


class FeedHub:
    def __init__(self) -> None:
        self.wake = asyncio.Event()
        self.bitstamp = BitstampTickerFeed(self.wake)
        self.deribit = DeribitTickerFeed(self.wake)
        self.binance = BinanceTickerFeed(self.wake)
        self.clob = ClobMarketFeed(self.wake)
        self.started = False

    def start(self) -> None:
        if self.started:
            return
        self.started = True
        self.bitstamp.start()
        self.deribit.start()
        self.binance.start()
        self.clob.start()

    def _ordered_spots(self) -> tuple[_SpotFeedBase, ...]:
        # Приоритет: Deribit LD4 (~28 мс, частые котировки) -> Bitstamp USD (~20 мс, сделки) -> Binance (~125 мс).
        return (self.deribit, self.bitstamp, self.binance)

    def _is_spot_fresh(self, feed: _SpotFeedBase, coin: str) -> bool:
        max_age = 30.0 if feed is self.bitstamp else 5.0
        return feed.is_fresh(coin, max_age=max_age)

    def spot_mid(self, coin: str = "btc") -> float | None:
        for feed in (self.bitstamp, self.deribit, self.binance):
            if self._is_spot_fresh(feed, coin):
                return feed.mid_for(coin)
        for feed in (self.bitstamp, self.deribit, self.binance):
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
        min_sig = 0.05 if coin == "eth" else 1.0
        for feed in self._ordered_spots():
            if not self._is_spot_fresh(feed, coin):
                continue
            side = toxic_side(feed.d_3s(coin), feed.sigma_1s(coin), min_sigma=min_sig)
            if side is not None:
                return side
        return None

    def status(self) -> dict:
        clob_age = self.clob.age()
        clob_rx_age = None if self.clob._last_rx <= 0 else max(0.0, time.time() - self.clob._last_rx)
        d3, sig = self.impulse("btc")
        btc = self.spot_mid("btc")
        eth = self.spot_mid("eth")
        source = next((f.name for f in (self.bitstamp, self.deribit, self.binance) if self._is_spot_fresh(f, "btc")), None)
        return {
            "bitstamp": self._is_spot_fresh(self.bitstamp, "btc"),
            "deribit": self._is_spot_fresh(self.deribit, "btc"),
            "binance": self._is_spot_fresh(self.binance, "btc"),
            "clob": bool(self.clob.connected and clob_rx_age is not None and clob_rx_age <= 15.0),
            "source": source,
            "btc": None if btc is None else round(btc, 2),
            "eth": None if eth is None else round(eth, 2),
            "d_btc_3s": None if d3 is None else round(d3, 2),
            "sigma_1s": None if sig is None else round(sig, 2),
            "toxic": self.toxic("btc"),
            "eth_toxic": self.toxic("eth"),
            "clob_age": None if clob_age is None else round(clob_age, 1),
        }


hub = FeedHub()


def consider_tick(memory: dict, frame: str, now: float, up_bid, up_ask, down_bid, down_ask, spot) -> dict | None:
    """Строка ws_ticks, если стакан сдвинулся на 1 цент, спот на порог или прошла 1 секунда."""
    key = frame
    prev = memory.get(key)
    moved = prev is None
    spot_step = 0.30 if str(frame).startswith("eth-") else 5.0
    time_step = 5.0 if str(frame) in ("4h", "1d") else 1.0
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
    """


def insert_tick(conn, start_ts: int, row: dict) -> None:
    conn.execute(
        """insert into ws_ticks (ts, frame, start_ts, up_bid, up_ask, down_bid, down_ask, btc_mid)
           values (?, ?, ?, ?, ?, ?, ?, ?)""",
        (row["ts"], row["frame"], int(start_ts), row["up_bid"], row["up_ask"],
         row["down_bid"], row["down_ask"], row["btc_mid"]),
    )


def prune_ticks(conn, now: float) -> None:
    conn.execute("delete from ws_ticks where ts < ?", (now - TICK_KEEP,))
