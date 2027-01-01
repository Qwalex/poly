"""Таймауты и повтор ConnectTimeout у публичного клиента Polymarket."""

from __future__ import annotations

import asyncio

import httpx

from app.polymarket import PolymarketClient


def test_connect_timeout_is_eight_seconds_when_cap_allows() -> None:
    async def run() -> None:
        wide = PolymarketClient(timeout=30)
        tight = PolymarketClient(timeout=3)
        try:
            assert wide._http.timeout.connect == 8.0
            assert tight._http.timeout.connect == 3.0
            assert wide._http.timeout.read == 30.0
        finally:
            await wide.close()
            await tight.close()

    asyncio.run(run())


def test_request_retries_connect_timeout_when_attempts_allow() -> None:
    async def run() -> None:
        client = PolymarketClient(timeout=8, attempts=2)
        calls = {"n": 0}

        async def fake_once(method, url, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return None
            return httpx.Response(200, json={"ok": True})

        client._once = fake_once  # type: ignore[method-assign]
        try:
            data = await client._request("GET", "https://clob.polymarket.com/time")
            assert data == {"ok": True}
            assert calls["n"] == 2
        finally:
            await client.close()

    asyncio.run(run())
