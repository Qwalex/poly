"""HTTP/1.1-клиент CLOB и восстановление после HTML-400 Cloudflare (без сети)."""

from __future__ import annotations

from unittest.mock import patch

from app import clob_http


class _FakeExc(Exception):
    def __init__(self, status, text):
        super().__init__(text)
        self.status_code = status


def test_cloudflare_400_detection() -> None:
    html = "<html><head><title>400 Bad Request</title></head><body><hr><center>cloudflare</center></body></html>"
    assert clob_http.is_cloudflare_400(_FakeExc(400, html))
    assert not clob_http.is_cloudflare_400(_FakeExc(400, '{"error":"Could not create api key"}'))
    assert not clob_http.is_cloudflare_400(_FakeExc(500, html))
    assert not clob_http.is_cloudflare_400(_FakeExc(400, "plain"))
    assert not clob_http.is_cloudflare_400(RuntimeError("x"))


def test_install_uses_http1_and_retries_once_after_cloudflare_400() -> None:
    class _Helpers:
        _http_client = None
        request = staticmethod(lambda *a, **k: "raw")

    fake_helpers = _Helpers()

    def _new_client():
        return object()

    with patch.object(clob_http, "_helpers", lambda: fake_helpers), \
            patch.object(clob_http, "_new_client", _new_client):
        client = clob_http.install()
        assert fake_helpers._http_client is client
        assert fake_helpers.request is not clob_http._ORIGINAL_REQUEST

        calls = []

        def fake_orig(endpoint, method, headers=None, data=None, params=None):
            calls.append(endpoint)
            if len(calls) == 1:
                raise _FakeExc(400, "<html>400 Bad Request cloudflare</html>")
            return "ok"

        clob_http._ORIGINAL_REQUEST = fake_orig
        try:
            assert fake_helpers.request("https://clob.polymarket.com/time", "GET") == "ok"
            assert len(calls) == 2
            assert fake_helpers._http_client is not client  # сброшен на свежий
        finally:
            clob_http._INSTALLED = False
            clob_http._ORIGINAL_REQUEST = None
            clob_http._CURRENT = None


def test_wrapped_request_does_not_retry_real_400() -> None:
    calls = []

    def fake_orig(endpoint, method, headers=None, data=None, params=None):
        calls.append(endpoint)
        raise _FakeExc(400, '{"error":"Could not create api key"}')

    clob_http._ORIGINAL_REQUEST = fake_orig
    try:
        try:
            clob_http._wrapped_request("https://clob.polymarket.com/auth/api-key", "POST")
        except _FakeExc:
            pass
        else:
            raise AssertionError("expected raise")
        assert len(calls) == 1
    finally:
        clob_http._ORIGINAL_REQUEST = None
