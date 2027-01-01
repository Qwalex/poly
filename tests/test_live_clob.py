"""Повтор лимитки после 429 без второй локальной заявки."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

from app.live_clob import CLOBLiveExecutor


class _RateLimit(Exception):
    def __init__(self) -> None:
        super().__init__("PolyApiException[status_code=429, error_message=Too Many Requests]")
        self.status_code = 429


def _executor_with_client(client) -> CLOBLiveExecutor:
    ex = CLOBLiveExecutor.__new__(CLOBLiveExecutor)
    ex.exchange = SimpleNamespace(_lock=__import__("threading").Lock())
    ex._client = lambda: client  # type: ignore[method-assign]
    ex._book_meta = lambda token_id: {"tick": 0.01, "neg_risk": False, "version": "v1"}  # type: ignore[method-assign]
    ex._order_options = lambda meta: None  # type: ignore[method-assign]
    ex._asset_kwarg = lambda token_id, meta: {"token_id": token_id}  # type: ignore[method-assign]
    return ex


def test_place_limit_buy_retries_once_after_429() -> None:
    calls = {"n": 0}

    class Client:
        def create_and_post_order(self, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise _RateLimit()
            return {"orderID": "0xok", "status": "live", "success": True}

    executor = _executor_with_client(Client())
    with patch("app.live_clob.time.sleep", lambda _s: None), \
            patch("py_clob_client_v2.OrderArgs", lambda **kwargs: SimpleNamespace(**kwargs)), \
            patch("py_clob_client_v2.OrderType", SimpleNamespace(GTC="GTC")), \
            patch("py_clob_client_v2.Side", SimpleNamespace(BUY="BUY")):
        res = executor.place_limit_buy("tok", 0.40, 5)
    assert res["ok"] is True
    assert res["order_id"] == "0xok"
    assert calls["n"] == 2


def test_place_limit_buy_stops_after_second_429() -> None:
    calls = {"n": 0}

    class Client:
        def create_and_post_order(self, **kwargs):
            calls["n"] += 1
            raise _RateLimit()

    executor = _executor_with_client(Client())
    with patch("app.live_clob.time.sleep", lambda _s: None), \
            patch("py_clob_client_v2.OrderArgs", lambda **kwargs: SimpleNamespace(**kwargs)), \
            patch("py_clob_client_v2.OrderType", SimpleNamespace(GTC="GTC")), \
            patch("py_clob_client_v2.Side", SimpleNamespace(BUY="BUY")):
        res = executor.place_limit_buy("tok", 0.40, 5)
    assert res["ok"] is False
    assert res["status"] == "error"
    assert calls["n"] == 2
