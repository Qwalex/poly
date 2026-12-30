"""Очередь недоставленных Telegram-сообщений: повтор после сбоя, без дублей и потери."""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import telegram_bot as tg


class FakeResponse:
    def __init__(self, status: int, ok: bool = True, description: str = "") -> None:
        self.status_code = status
        self._payload = {"ok": ok}
        if description:
            self._payload["description"] = description

    def json(self) -> dict:
        return self._payload


class FakeClient:
    """Подмена httpx.Client: список ответов или исключение на каждый вызов."""

    def __init__(self, responses: list) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []

    def __enter__(self) -> "FakeClient":
        return self

    def __exit__(self, *args) -> None:
        return None

    def post(self, url: str, json: dict | None = None):
        self.calls.append({"url": url, "json": json or {}})
        if not self.responses:
            return FakeResponse(200, True)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class TestTelegramOutbox(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.saved_path = tg.OUTBOX_PATH
        self.saved_creds = tg.credentials
        self.saved_client = tg.httpx.Client
        tg.OUTBOX_PATH = self.tmp / "telegram_outbox.sqlite"
        tg.credentials = lambda: ("test-token-123", {111})
        self.clients: list[FakeClient] = []

    def tearDown(self) -> None:
        tg.OUTBOX_PATH = self.saved_path
        tg.credentials = self.saved_creds
        tg.httpx.Client = self.saved_client

    def install(self, responses: list) -> FakeClient:
        client = FakeClient(responses)
        self.clients.append(client)
        tg.httpx.Client = lambda *a, **k: client
        return client

    def rows(self) -> list[dict]:
        if not tg.OUTBOX_PATH.exists():
            return []
        conn = sqlite3.connect(tg.OUTBOX_PATH)
        conn.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM outbox ORDER BY id")]
        finally:
            conn.close()

    def test_success_sends_directly_without_queue(self) -> None:
        client = self.install([FakeResponse(200, True)])
        self.assertTrue(tg.notify_text("выигрыш +10.57 $"))
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(client.calls[0]["json"]["chat_id"], 111)
        self.assertEqual(client.calls[0]["json"]["text"], "выигрыш +10.57 $")
        self.assertEqual(self.rows(), [])

    def test_network_failure_is_queued_not_lost(self) -> None:
        self.install([tg.httpx.ConnectError("timed out")])
        self.assertTrue(tg.notify_text("выигрыш +10.57 $"))
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["chat_id"], 111)
        self.assertEqual(rows[0]["text"], "выигрыш +10.57 $")
        self.assertIsNone(rows[0]["delivered_at"])
        self.assertGreater(rows[0]["next_try_at"], time.time())

    def test_flush_resends_after_recovery_once(self) -> None:
        self.install([FakeResponse(500, False, "Internal Server Error")])
        self.assertTrue(tg.notify_text("ВЫИГРЫШ +10.57 $"))
        self.assertEqual(len(self.rows()), 1)

        later = time.time() + tg.OUTBOX_RETRY_AFTER + 1
        retry = self.install([FakeResponse(200, True)])
        result = tg.flush_outbox(now=later)
        self.assertEqual(result["sent"], 1)
        self.assertEqual(retry.calls[0]["json"]["text"], "ВЫИГРЫШ +10.57 $")

        # Повторный flush ничего не шлёт: сообщение уже доставлено.
        second = self.install([FakeResponse(200, True)])
        self.assertEqual(tg.flush_outbox(now=later + 60)["sent"], 0)
        self.assertEqual(second.calls, [])

    def test_flush_waits_for_backoff(self) -> None:
        self.install([tg.httpx.ReadTimeout("timeout")])
        tg.notify_text("сигнал")
        early = self.install([FakeResponse(200, True)])
        result = tg.flush_outbox(now=time.time() + 1)
        self.assertEqual(result["sent"], 0)
        self.assertEqual(early.calls, [])

    def test_flush_drops_after_max_tries(self) -> None:
        self.install([tg.httpx.ConnectError("failed")])
        tg.notify_text("сигнал")
        for _ in range(tg.OUTBOX_MAX_TRIES + 2):
            now = time.time() + 10**7
            self.install([FakeResponse(502, False, "Bad Gateway")])
            tg.flush_outbox(now=now)
            if not self.rows():
                break
        self.assertEqual(self.rows(), [])

    def test_no_credentials_does_not_queue(self) -> None:
        tg.credentials = lambda: ("", set())
        self.assertFalse(tg.notify_text("без бота"))
        self.assertFalse(tg.OUTBOX_PATH.exists())


if __name__ == "__main__":
    unittest.main()
