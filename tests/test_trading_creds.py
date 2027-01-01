"""Вывод CLOB API-ключа: сначала derive, create только если ключа ещё нет."""

from __future__ import annotations

from types import SimpleNamespace

from app.trading import ensure_api_creds, is_rate_limited, rate_limit_wait_s


class _Client:
    def __init__(self, derive=None, derive_exc=None, created=None):
        self.derive = derive
        self.derive_exc = derive_exc
        self.created = created or SimpleNamespace(api_key="created-key")
        self.derive_calls = 0
        self.create_calls = 0

    def derive_api_key(self):
        self.derive_calls += 1
        if self.derive_exc is not None:
            raise self.derive_exc
        return self.derive

    def create_api_key(self):
        self.create_calls += 1
        return self.created


def test_derive_success_skips_create() -> None:
    client = _Client(derive=SimpleNamespace(api_key="derived-key"))
    creds = ensure_api_creds(client)
    assert creds.api_key == "derived-key"
    assert client.derive_calls == 1
    assert client.create_calls == 0


def test_empty_derive_creates_key() -> None:
    client = _Client(derive=SimpleNamespace(api_key=""))
    creds = ensure_api_creds(client)
    assert creds.api_key == "created-key"
    assert client.derive_calls == 1
    assert client.create_calls == 1


def test_derive_error_creates_key() -> None:
    client = _Client(derive_exc=RuntimeError("no existing key"))
    creds = ensure_api_creds(client)
    assert creds.api_key == "created-key"
    assert client.create_calls == 1


def test_rate_limit_detects_429_text_and_retry_after() -> None:
    assert is_rate_limited("PolyApiException[status_code=429, error_message=Too Many Requests]")
    assert is_rate_limited({"status": 429, "reason": "busy"})
    assert not is_rate_limited("post_only rejected")
    assert rate_limit_wait_s("Retry-After: 4") == 4.0
    assert rate_limit_wait_s("busy") == 2.0
