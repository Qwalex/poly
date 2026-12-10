"""Живые цены спота и 60-секундного TWAP из PolyBolt.

Публичный RTDS больше не отдаёт тики. Сокет: wss://ws-live-v2.polymarket.com/ws.
Сначала auth ключами CLOB, затем подписка. Символ btc/usd на проводе — btcusd.
Провайдер chainlink — если задан CHAINLINK_API_KEY; иначе binance, и fair берёт
цену старта из Gamma, потому что TWAP есть только у Chainlink.
Золото (xau/usd) идёт каналом price.equity, провайдер pyth.
Текстовый PING не шлём: сервер сам пингует.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import threading
import time

import websockets

log = logging.getLogger("chainlink")

POLYBOLT_URL = "wss://ws-live-v2.polymarket.com/ws"
CLOB = "https://clob.polymarket.com"
CHAIN_ID = 137
SILENCE_RECONNECT = 45
KEEP_SECONDS = 1200
# Старый RTDS, если сообщение всё же придёт в этом виде.
_RTDS_KINDS = {
    "crypto_prices_chainlink": "spot",
    "crypto_prices_twap_sixty": "twap",
    "crypto_prices": "spot",
}
_POLY_KINDS = {
    "price.crypto": "spot",
    "prices.crypto": "spot",
    "price.crypto.twap": "twap",
    "prices.crypto.twap": "twap",
    "price.equity": "spot",
    "prices.equity": "spot",
}

_creds_lock = threading.Lock()
_creds_value: tuple[str, str, str] | None = None
_creds_at = 0.0


def canon_symbol(symbol: str) -> str:
    return symbol.replace("/", "").replace("-", "").lower()


def clob_api_creds() -> tuple[str, str, str] | None:
    """Ключ, секрет и passphrase CLOB. Из .env или один раз через derive. В лог не пишутся."""
    global _creds_value, _creds_at
    key = os.environ.get("POLYMARKET_API_KEY", "").strip()
    secret = os.environ.get("POLYMARKET_API_SECRET", "").strip()
    phrase = os.environ.get("POLYMARKET_API_PASSPHRASE", "").strip()
    if key and secret and phrase:
        return key, secret, phrase
    with _creds_lock:
        if _creds_value is not None:
            return _creds_value
        if _creds_at and time.time() - _creds_at < 300:
            return None
        _creds_at = time.time()
        private = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
        funder = os.environ.get("POLYMARKET_FUNDER", "").strip()
        if not private or not funder:
            return None
        try:
            from py_clob_client_v2 import ClobClient
        except ImportError:
            log.warning("PolyBolt: py-clob-client-v2 не установлен, поток цен без ключей")
            return None
        raw_sig = os.environ.get("POLYMARKET_SIGNATURE_TYPE", "").strip()
        try:
            signature = int(raw_sig) if raw_sig else 0
        except ValueError:
            signature = 0
        try:
            client = ClobClient(
                host=CLOB, chain_id=CHAIN_ID, key=private, signature_type=signature,
                funder=funder, use_server_time=True,
            )
            creds = client.create_or_derive_api_key()
        except Exception as exc:
            log.warning("PolyBolt: ключ CLOB не получен (%s)", type(exc).__name__)
            return None
        api_key = getattr(creds, "api_key", None) or (creds.get("api_key") if isinstance(creds, dict) else None)
        api_secret = getattr(creds, "api_secret", None) or (creds.get("api_secret") if isinstance(creds, dict) else None)
        api_pass = getattr(creds, "api_passphrase", None) or (
            creds.get("api_passphrase") if isinstance(creds, dict) else None)
        if not (api_key and api_secret and api_pass):
            log.warning("PolyBolt: ответ CLOB без ключа")
            return None
        _creds_value = (str(api_key), str(api_secret), str(api_pass))
        return _creds_value


class ChainlinkFeed:
    def __init__(self, symbol: str = "btc/usd") -> None:
        self.symbol = symbol
        self.wire = canon_symbol(symbol)
        self.equity = symbol.startswith("xau")
        self.series: dict[str, dict[int, float]] = {"spot": {}, "twap": {}}
        self.last_message = 0.0
        self._creds_warned = False

    @property
    def alive(self) -> bool:
        return time.time() - self.last_message < 15

    def _provider(self) -> str:
        if self.equity:
            return "pyth"
        if os.environ.get("CHAINLINK_API_KEY", "").strip():
            return "chainlink"
        return "binance"

    def status(self) -> dict:
        return {"alive": self.alive, "age": round(time.time() - self.last_message, 1) if self.last_message else None,
                "spot_n": len(self.series["spot"]), "twap_n": len(self.series["twap"]),
                "provider": self._provider()}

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

    def _same_symbol(self, got: str) -> bool:
        g = canon_symbol(got)
        if not g:
            return True
        if g == self.wire or g == canon_symbol(self.symbol):
            return True
        return self.equity and g in ("xau", "xauusd", "gold")

    def _store(self, kind: str, item: dict) -> None:
        raw_px = item.get("full_accuracy_value")
        if raw_px is None:
            raw_px = item.get("value")
        ts = item.get("timestamp")
        if raw_px is None or ts is None:
            return
        try:
            raw = int(float(ts))
            price = float(raw_px)
        except (TypeError, ValueError):
            return
        if not math.isfinite(price) or price <= 0:
            return
        sec = raw // 1000 if raw >= 10_000_000_000 else raw
        self.series[kind][sec] = price

    def _trim(self) -> None:
        cutoff = int(time.time()) - KEEP_SECONDS
        for kind, data in self.series.items():
            if len(data) > KEEP_SECONDS + 120:
                self.series[kind] = {t: v for t, v in data.items() if t >= cutoff}

    def _ingest(self, kind: str, payload: dict) -> None:
        symbol = payload.get("symbol")
        if symbol is not None and not self._same_symbol(str(symbol)):
            return
        data = payload.get("data")
        self.last_message = time.time()
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    self._store(kind, item)
        else:
            self._store(kind, payload)
        self._trim()

    def handle(self, raw: str) -> None:
        if not raw or not str(raw).strip() or raw == "PONG":
            return
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        if isinstance(msg, list):
            for item in msg:
                if isinstance(item, dict):
                    self._dispatch(item)
            return
        if isinstance(msg, dict):
            self._dispatch(msg)

    def _dispatch(self, msg: dict) -> None:
        topic = msg.get("topic")
        if topic and "channel" not in msg and "op" not in msg:
            payload = msg.get("payload") or {}
            if payload.get("symbol") != self.symbol:
                return
            kind = _RTDS_KINDS.get(topic)
            if kind is None:
                return
            self._ingest(kind, payload)
            return
        op = msg.get("op") or msg.get("type")
        if op in ("auth", "subscribe", "pong"):
            return
        if op == "error":
            log.warning("PolyBolt %s отклонил сообщение", self.symbol)
            return
        channel = msg.get("channel") or msg.get("topic") or ""
        kind = _POLY_KINDS.get(channel)
        payload = msg.get("payload") or {}
        if kind is None or not isinstance(payload, dict):
            return
        self._ingest(kind, payload)

    def _subscriptions(self) -> list[dict]:
        if self.equity:
            return [{"channel": "price.equity", "filter": {"symbol": "xau", "provider": "pyth"}}]
        key = os.environ.get("CHAINLINK_API_KEY", "").strip()
        if key:
            spot = {"symbol": self.wire, "provider": "chainlink", "providerApiKey": key}
            twap = {"symbol": self.wire, "window_seconds": 60, "provider": "chainlink", "providerApiKey": key}
            return [
                {"channel": "price.crypto", "filter": spot},
                {"channel": "price.crypto.twap", "filter": twap},
            ]
        return [{"channel": "price.crypto", "filter": {"symbol": self.wire, "provider": "binance"}}]

    async def run(self) -> None:
        while True:
            try:
                creds = await asyncio.to_thread(clob_api_creds)
                if not creds:
                    if not self._creds_warned:
                        log.warning("PolyBolt %s: нет ключей CLOB, поток цен не подключён", self.symbol)
                        self._creds_warned = True
                    await asyncio.sleep(60)
                    continue
                self._creds_warned = False
                api_key, secret, phrase = creds
                async with websockets.connect(POLYBOLT_URL, open_timeout=15, ping_interval=None) as ws:
                    await ws.send(json.dumps({
                        "op": "auth",
                        "auth": {"apiKey": api_key, "secret": secret, "passphrase": phrase},
                    }))
                    await ws.send(json.dumps({"op": "subscribe", "subscriptions": self._subscriptions()}))
                    log.info("поток цен %s подключён (%s)", self.symbol, self._provider())
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), SILENCE_RECONNECT)
                        self.handle(raw if isinstance(raw, str) else raw.decode())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("поток цен %s прервался: %s; переподключение через 5 с", self.symbol, type(exc).__name__)
            await asyncio.sleep(5)
