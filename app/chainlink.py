"""Живые цены Chainlink BTC/USD из публичного потока Polymarket (RTDS), без ключей.

Два ряда раз в секунду: спот (`crypto_prices_chainlink`) и 60-секундный TWAP (`crypto_prices_twap_sixty`) —
источник, по которому резолвятся 5-минутные рынки. При подписке сервер присылает снимок последних минут.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time

import websockets

log = logging.getLogger("chainlink")

RTDS_URL = "wss://ws-live-data.polymarket.com"
PING_EVERY = 5
SILENCE_RECONNECT = 20
KEEP_SECONDS = 1200
# Сервер сравнивает фильтр как строку: с пробелом после двоеточия приходит только снимок, без обновлений.
SYMBOL_FILTER = json.dumps({"symbol": "btc/usd"}, separators=(",", ":"))
TOPICS = {"crypto_prices_chainlink": "spot", "crypto_prices_twap_sixty": "twap"}
# Снимок спота при подписке приходит под темой crypto_prices (с символом btc/usd).
KINDS = {**TOPICS, "crypto_prices": "spot"}


class ChainlinkFeed:
    def __init__(self, symbol: str = "btc/usd") -> None:
        # Без аргумента — BTC, как раньше. Фильтр без пробела: с пробелом поток отдаёт только снимок.
        self.symbol = symbol
        self._filter = json.dumps({"symbol": symbol}, separators=(",", ":"))
        self.series: dict[str, dict[int, float]] = {"spot": {}, "twap": {}}
        self.last_message = 0.0

    @property
    def alive(self) -> bool:
        return time.time() - self.last_message < 15

    def status(self) -> dict:
        return {"alive": self.alive, "age": round(time.time() - self.last_message, 1) if self.last_message else None,
                "spot_n": len(self.series["spot"]), "twap_n": len(self.series["twap"])}

    def latest(self, kind: str = "spot") -> tuple[int, float] | None:
        data = self.series[kind]
        if not data:
            return None
        ts = max(data)
        return ts, data[ts]

    def at(self, kind: str, ts: int, tolerance: int = 2) -> float | None:
        """Значение ровно в секунду ts или ближайшее раньше в пределах tolerance."""
        data = self.series[kind]
        for t in range(ts, ts - tolerance - 1, -1):
            if t in data:
                return data[t]
        return None

    def spot_sum(self, from_ts: int, to_ts: int) -> tuple[float, int]:
        """Сумма и число секундных спот-цен в [from_ts, to_ts)."""
        values = [v for t, v in self.series["spot"].items() if from_ts <= t < to_ts]
        return sum(values), len(values)

    def _add(self, topic: str, item: dict) -> None:
        kind = KINDS.get(topic)
        value = item.get("value")
        ts = item.get("timestamp")
        if kind is None or value is None or ts is None:
            return
        try:
            raw = int(float(ts))
            price = float(value)
        except (TypeError, ValueError):
            return
        # NaN не отсекается проверкой «<= 0» и дальше читается как падение.
        if not math.isfinite(price) or price <= 0:
            return
        # Живой поток шлёт миллисекунды, часть снимков — уже секунды.
        sec = raw // 1000 if raw >= 10_000_000_000 else raw
        self.series[kind][sec] = price

    def _trim(self) -> None:
        cutoff = int(time.time()) - KEEP_SECONDS
        for kind, data in self.series.items():
            if len(data) > KEEP_SECONDS + 120:
                self.series[kind] = {t: v for t, v in data.items() if t >= cutoff}

    def handle(self, raw: str) -> None:
        if not raw.strip() or raw == "PONG":
            return
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        payload = msg.get("payload") or {}
        if payload.get("symbol") != self.symbol:
            return
        topic = msg.get("topic")
        self.last_message = time.time()
        if "data" in payload:
            for item in payload["data"]:
                self._add(topic, item)
        else:
            self._add(topic, payload)
        self._trim()

    async def run(self) -> None:
        while True:
            try:
                async with websockets.connect(RTDS_URL, open_timeout=15, ping_interval=None) as ws:
                    await ws.send(json.dumps({"action": "subscribe", "subscriptions": [
                        {"topic": topic, "type": "*", "filters": self._filter} for topic in TOPICS
                    ]}))
                    log.info("поток Chainlink %s подключён", self.symbol)
                    pinger = asyncio.create_task(self._ping(ws))
                    try:
                        while True:
                            raw = await asyncio.wait_for(ws.recv(), SILENCE_RECONNECT)
                            self.handle(raw if isinstance(raw, str) else raw.decode())
                    finally:
                        pinger.cancel()
                        await asyncio.gather(pinger, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("поток Chainlink прервался: %r; переподключение через 5 с", exc)
            await asyncio.sleep(5)

    @staticmethod
    async def _ping(ws) -> None:
        try:
            while True:
                await asyncio.sleep(PING_EVERY)
                await ws.send("PING")
        except asyncio.CancelledError:
            raise
        except Exception:
            return
