"""HTTP-клиент для py_clob_client_v2: без HTTP/2 и с восстановлением после Cloudflare 400.

Библиотека py_clob_client_v2 1.2.2 держит один общий `httpx.Client(http2=True)` на весь
процесс. При конкурентных запросах и обрыве потока h2 оставляет соединение в сломанном
состоянии (`Invalid input StreamInputs.SEND_HEADERS in state 5`), после чего Cloudflare
на этой же connection отвечает HTML `400 Bad Request` на все запросы (включая /time и
/balance-allowance). Свежий клиент работает, поэтому лечим: HTTP/1.1 вместо h2 и сброс
соединения с одним повтором при таком 400.
"""

from __future__ import annotations

import logging
import threading
from typing import Any, Callable

import httpx

log = logging.getLogger("app.clob_http")

_LOCK = threading.Lock()
_INSTALLED = False
_CURRENT: httpx.Client | None = None
_ORIGINAL_REQUEST: Callable[..., Any] | None = None
_MAX_ATTEMPTS = 2


def _new_client() -> httpx.Client:
    return httpx.Client(
        http2=False,
        timeout=httpx.Timeout(12.0, connect=6.0),
        limits=httpx.Limits(max_connections=32, max_keepalive_connections=16, keepalive_expiry=30.0),
    )


def _helpers():
    import py_clob_client_v2.http_helpers.helpers as helpers
    return helpers


def is_cloudflare_400(exc: BaseException) -> bool:
    """HTML-ответ Cloudflare 400 — признак протухшего/битого соединения, а не плохого запроса."""
    status = getattr(exc, "status_code", None)
    if status != 400:
        return False
    text = str(exc).lower()
    return "cloudflare" in text or ("<html" in text and "400 bad request" in text)


def reset_client() -> httpx.Client:
    """Закрывает текущий общий клиент и ставит свежий HTTP/1.1 (безопасно из любого потока)."""
    global _CURRENT
    helpers = _helpers()
    with _LOCK:
        old = getattr(helpers, "_http_client", None)
        client = _new_client()
        helpers._http_client = client
        _CURRENT = client
    if old is not None and old is not client:
        try:
            old.close()
        except Exception:
            pass
    return client


def install() -> httpx.Client:
    """Идемпотентно: подменяет общий httpx.Client библиотеки на HTTP/1.1 и оборачивает request()."""
    global _INSTALLED, _ORIGINAL_REQUEST, _CURRENT
    helpers = _helpers()
    with _LOCK:
        client = getattr(helpers, "_http_client", None)
        if not _INSTALLED or helpers.request is not _wrapped_request:
            _ORIGINAL_REQUEST = helpers.request
            helpers.request = _wrapped_request
            _INSTALLED = True
        # Чужой клиент (httpx.Client(http2=True) из библиотеки) нужно заменить: один и тот же
        # объект h2-client ломается на потоке и потом отвечает Cloudflare 400. Свой узнаём по _CURRENT.
        if current_is_ours(client):
            _CURRENT = client
            return client
        fresh = _new_client()
        helpers._http_client = fresh
        _CURRENT = fresh
        if client is not None and client is not fresh:
            try:
                client.close()
            except Exception:
                pass
        return fresh


def current_is_ours(client: Any) -> bool:
    return client is not None and client is _CURRENT and not getattr(client, "is_closed", False)


def _is_broken_connection(exc: BaseException) -> bool:
    """Cloudflare-HTML 400 или оборванное соединение без HTTP-статуса — лечится сбросом клиента."""
    if is_cloudflare_400(exc):
        return True
    return getattr(exc, "status_code", "missing") is None and "PolyApiException" in type(exc).__name__


def _wrapped_request(endpoint: str, method: str, headers=None, data=None, params=None):
    """Повторяет запрос один раз после сброса соединения (Cloudflare HTML 400 или обрыв)."""
    assert _ORIGINAL_REQUEST is not None
    last_exc: BaseException | None = None
    for attempt in range(_MAX_ATTEMPTS):
        try:
            return _ORIGINAL_REQUEST(endpoint, method, headers=headers, data=data, params=params)
        except BaseException as exc:  # PolyApiException приходит из библиотеки
            last_exc = exc
            if attempt + 1 < _MAX_ATTEMPTS and _is_broken_connection(exc):
                log.warning("clob_http: сброс соединения после обрыва (%s)", endpoint)
                reset_client()
                continue
            raise
    raise last_exc if last_exc is not None else RuntimeError("request failed")


def _self_check() -> None:
    class _Exc(Exception):
        def __init__(self, status, text):
            super().__init__(text)
            self.status_code = status

    assert is_cloudflare_400(_Exc(400, "<html><title>400 Bad Request</title><hr><center>cloudflare</center></html>"))
    assert not is_cloudflare_400(_Exc(400, '{"error":"Could not create api key"}'))
    assert not is_cloudflare_400(_Exc(500, "<html>cloudflare</html>"))
    assert not is_cloudflare_400(RuntimeError("x"))
    calls = []
    global _ORIGINAL_REQUEST
    orig = _ORIGINAL_REQUEST

    def fake(endpoint, method, headers=None, data=None, params=None):
        calls.append(endpoint)
        if len(calls) == 1:
            raise _Exc(400, "<html>400 Bad Request cloudflare</html>")
        return "ok"

    _ORIGINAL_REQUEST = fake
    try:
        assert _wrapped_request("https://clob.polymarket.com/time", "GET") == "ok"
        assert len(calls) == 2
    finally:
        _ORIGINAL_REQUEST = orig


if __name__ == "__main__":
    _self_check()
    print("clob_http ok")
