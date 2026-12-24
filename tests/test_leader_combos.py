"""Тесты сборщика combo-сделок лидера (app/leader_combos.py)."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import leader_combos as lc


class FakeResponse:
    def __init__(self, payload: dict, status_code: int = 200, headers: dict | None = None) -> None:
        self._payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self) -> dict:
        return self._payload


class FakeHttp:
    """Постраничный ответ по URL; курсор из запроса возвращает следующую страницу."""

    def __init__(self, pages: dict[str, list[dict]]) -> None:
        self.pages = pages
        self.calls: list[tuple[str, dict]] = []
        self._first_calls: dict[str, int] = {}

    def get(self, url: str, params: dict | None = None, headers: dict | None = None, timeout: float = 30.0) -> FakeResponse:
        params = dict(params or {})
        self.calls.append((url, params))
        pages = self.pages.get(url, [])
        cursor = params.get("cursor")
        if cursor is None:
            # Повтор того же запроса без курсора (после 429) — следующая страница очереди.
            idx = self._first_calls.get(url, 0)
            self._first_calls[url] = idx + 1
        else:
            idx = int(str(cursor).replace("cur-", ""))
        if idx >= len(pages):
            return FakeResponse({"data": [], "pagination": {"has_more": False, "next_cursor": None}})
        page = pages[idx]
        if page.get("_status"):
            return FakeResponse({}, page["_status"], page.get("_headers"))
        return FakeResponse(page)


class LeaderCombosTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = lc.connect(Path(self.tmp.name) / "leader_combos.sqlite")
        lc.ensure_schema(self.conn)
        self.w = lc.LEADER_WALLET
        self.now = 1798100000

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    def _activity_row(self, **over):
        row = {
            "type": "TRADE", "proxy_wallet": self.w, "is_combo": True, "side": "BUY",
            "size": 100.0, "usdc_size": 60.0, "price": 0.6, "condition_id": "0xcombo",
            "title": "A AND B", "timestamp": self.now - 100, "transaction_hash": "0xhash",
        }
        row.update(over)
        return row

    def test_activity_pagination_and_day_cutoff(self) -> None:
        rows_p1 = [self._activity_row(transaction_hash="h1"), self._activity_row(transaction_hash="h2", is_combo=False)]
        rows_p2 = [self._activity_row(transaction_hash="h3", timestamp=self.now - 400 * 86400)]
        http = FakeHttp({
            f"{lc.DATA_API_BASE}/v2/activity": [
                {"data": rows_p1, "pagination": {"has_more": True, "next_cursor": "cur-1"}},
                {"data": rows_p2, "pagination": {"has_more": False, "next_cursor": None}},
            ],
        })
        stats = lc.fetch_activity(self.conn, http, days=30, sleep_s=0, now=self.now)
        self.assertEqual(stats["rows"], 2)
        self.assertEqual(stats["combo_rows"], 1)
        self.assertEqual(stats["combo_trades"], 1)
        self.assertTrue(stats["stopped_early"])
        self.assertEqual(http.calls[1][1]["cursor"], "cur-1")
        # старый трейд отрезан порогом дней
        self.assertEqual(lc.status(self.conn)["trades"], 2)

    def test_activity_retries_on_429_with_retry_after(self) -> None:
        http = FakeHttp({
            f"{lc.DATA_API_BASE}/v2/activity": [
                {"_status": 429, "_headers": {"Retry-After": "0.01"}},
                {"data": [self._activity_row()], "pagination": {"has_more": False, "next_cursor": None}},
            ],
        })
        stats = lc.fetch_activity(self.conn, http, days=30, sleep_s=0, now=self.now)
        self.assertIsNone(stats["error"])
        self.assertEqual(stats["rows"], 1)

    def test_repeat_sync_is_idempotent(self) -> None:
        page = {"data": [self._activity_row()], "pagination": {"has_more": False, "next_cursor": None}}
        for _ in range(2):
            http = FakeHttp({f"{lc.DATA_API_BASE}/v2/activity": [page]})
            lc.fetch_activity(self.conn, http, days=30, sleep_s=0, now=self.now)
        self.assertEqual(lc.status(self.conn)["activity"], 1)

    def test_combo_activity_and_positions(self) -> None:
        http = FakeHttp({
            f"{lc.DATA_API_BASE}/v2/activity/combos": [{
                "data": [{
                    "id": "tx-1", "type": "SPLIT", "proxy_wallet": self.w, "combo_condition_id": "0xcombo",
                    "combo_position_id": "111", "amount_usdc": 1000.0, "payout_usdc": None,
                    "timestamp": self.now - 50, "block_number": 5, "transaction_hash": "tx",
                    "legs": [{"leg_index": 0, "leg_current_price": 0.5, "market": {"title": "A"}}],
                }],
                "pagination": {"has_more": False, "next_cursor": None},
            }],
            f"{lc.DATA_API_BASE}/v2/positions/combos": [{
                "data": [{
                    "combo_condition_id": "0xcombo", "outcome_label": "Yes", "combo_position_id": "111",
                    "proxy_wallet": self.w, "current_size": 500.0, "entry_avg_price_usdc": 0.6,
                    "entry_cost_usdc": 300.0, "gross_entry_cost_usdc": 305.0, "entry_fees_usdc": 5.0,
                    "realized_payout_usdc": 0.0, "status": "OPEN", "redeemable": False,
                    "first_entry_at": "2026-12-24T05:03:24Z", "resolved_at": None,
                    "legs_total": 1, "legs_resolved": 0, "legs_pending": 1, "legs": [],
                }],
                "pagination": {"has_more": False, "next_cursor": None},
            }],
        })
        self.assertEqual(lc.fetch_combo_activity(self.conn, http, sleep_s=0, now=self.now)["rows"], 1)
        self.assertEqual(lc.fetch_combo_positions(self.conn, http, sleep_s=0, now=self.now)["rows"], 1)
        row = self.conn.execute("select * from combo_positions").fetchone()
        self.assertEqual(row["status"], "OPEN")
        self.assertEqual(row["first_entry_at"], 1798088604)
        self.assertEqual(row["gross_entry_cost_usdc"], 305.0)

    def test_summary_counts_combo_vs_normal(self) -> None:
        page = {"data": [
            self._activity_row(transaction_hash="h1", usdc_size=1000.0, size=1623.9, price=0.6038),
            self._activity_row(transaction_hash="h2", is_combo=False, usdc_size=70.0, size=100.0, price=0.7),
            self._activity_row(transaction_hash="h3", usdc_size=500.0, size=714.0, price=0.7),
            self._activity_row(transaction_hash="h4", side="SELL", usdc_size=300.0, size=500.0, price=0.6),
        ], "pagination": {"has_more": False, "next_cursor": None}}
        http = FakeHttp({f"{lc.DATA_API_BASE}/v2/activity": [page]})
        lc.fetch_activity(self.conn, http, days=30, sleep_s=0, now=self.now)
        s = lc.summary(self.conn, days=30)
        self.assertEqual(s["trades_total"], 4)
        self.assertEqual(s["normal_trades"], 1)
        self.assertEqual(s["combo_trades"], 3)
        self.assertEqual(s["combo_buy_n"], 2)
        self.assertEqual(s["combo_buy_usdc"], 1500.0)
        self.assertEqual(s["combo_median_usdc"], 500.0)


if __name__ == "__main__":
    unittest.main()
