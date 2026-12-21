"""Каркас ИИ-сканера: схема, разбор рынка, архив ключами, история цен, идемпотентность."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import ai_scan as ai


class FakeResponse:
    def __init__(self, status_code: int, payload) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class FakeHttp:
    def __init__(self, routes) -> None:
        self.routes = routes
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, timeout=None):
        params = dict(params or {})
        self.calls.append((url, params))
        key = (url, params.get("after_cursor"), params.get("cursor"), params.get("tag_slug"))
        if key in self.routes:
            payload = self.routes[key]
        elif url in self.routes:
            payload = self.routes[url]
        else:
            return FakeResponse(422, {"error": "no route"})
        if callable(payload):
            payload = payload(params)
        if isinstance(payload, ValueError):
            return FakeResponse(500, {"error": "boom"})
        return FakeResponse(200, payload)


def _event(event_id: str, closed: str, markets: list[dict], **extra) -> dict:
    ev = {
        "id": event_id,
        "slug": f"event-{event_id}",
        "title": f"Event {event_id}",
        "closedTime": closed,
        "endDate": closed,
        "volume": 1000,
        "markets": markets,
    }
    ev.update(extra)
    return ev


def _market(cid: str, prices=("1", "0"), fee_schedule=None, **extra) -> dict:
    m = {
        "conditionId": cid,
        "question": f"Will X happen ({cid})?",
        "slug": f"market-{cid}",
        "outcomes": json.dumps(["Yes", "No"]),
        "clobTokenIds": json.dumps([f"t-{cid}-y", f"t-{cid}-n"]),
        "outcomePrices": json.dumps(list(prices)),
        "startDate": "2026-12-01T00:00:00Z",
        "endDate": "2026-12-18T00:00:00Z",
        "closedTime": "2026-12-19T00:00:00Z",
        "volume": "500",
        "liquidity": "50",
    }
    if fee_schedule is not None:
        m["feeSchedule"] = fee_schedule
    m.update(extra)
    return m


class TestParse(unittest.TestCase):
    def test_resolve_outcome_binary_and_multi(self):
        self.assertEqual(ai.resolve_outcome(["Yes", "No"], ["0.999", "0.001"]), ("Yes", 0))
        self.assertEqual(ai.resolve_outcome(["Dem", "Rep"], ["0", "1"]), ("Rep", 1))
        # неоднозначно / не закрыто
        self.assertEqual(ai.resolve_outcome(["Yes", "No"], ["0.5", "0.5"]), (None, None))
        self.assertEqual(ai.resolve_outcome(["Yes", "No"], ["0.96", "0.96"]), (None, None))
        self.assertEqual(ai.resolve_outcome(["Yes", "No"], ["1.2", "-0.2"]), (None, None))
        self.assertEqual(ai.resolve_outcome(["Yes"], ["1", "0"]), (None, None))

    def test_fee_rate_from_schedule_then_estimated(self):
        row = ai.parse_market("e", _market("0xa", fee_schedule={"rate": 0.0}), "2026-01-01T00:00:00Z")
        self.assertEqual(row["taker_fee_rate"], 0.0)
        self.assertEqual(row["fee_source"], "feeSchedule")

        row2 = ai.parse_market("e", _market("0xb", question="Will Trump say hello?"), "2026-01-01T00:00:00Z")
        self.assertEqual(row2["fee_source"], "estimated")
        self.assertEqual(row2["taker_fee_rate"], 0.01)
        self.assertEqual(row2["outcome"], "Yes")
        self.assertEqual(row2["winner_token"], "t-0xb-y")
        self.assertEqual(row2["yes_token"], "t-0xb-y")
        self.assertEqual(row2["no_token"], "t-0xb-n")

    def test_parse_market_requires_tokens(self):
        m = _market("0xc")
        m["clobTokenIds"] = json.dumps(["only-one"])
        self.assertIsNone(ai.parse_market("e", m, "2026-01-01T00:00:00Z"))
        bad = _market("0xd")
        bad["conditionId"] = ""
        self.assertIsNone(ai.parse_market("e", bad, "2026-01-01T00:00:00Z"))


class TestArchive(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "ai_scan.sqlite"
        self.conn = ai.connect(self.path)
        ai.ensure_schema(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def test_keyset_pages_and_idempotent_rerun(self):
        url = ai.GAMMA_KEYSET_URL
        page1 = {
            "events": [
                _event("1", "2026-12-20T10:00:00Z", [_market("0x1", fee_schedule={"rate": 0.0})]),
                _event("2", "2026-12-19T10:00:00Z", [_market("0x2", fee_schedule={"rate": 0.01}, prices=("0", "1"))]),
            ],
            "next_cursor": "cur1",
        }
        page2 = {
            "events": [
                _event("3", "2026-12-18T10:00:00Z", [_market("0x3", fee_schedule={"rate": 0.05})]),
            ],
            "next_cursor": None,
        }
        http = FakeHttp({
            (url, None, None, "politics"): page1,
            (url, "cur1", None, "politics"): page2,
        })
        stats = ai.archive_events(self.conn, http, tag="politics", max_pages=5, sleep_s=0.0, now=1_800_000_000)
        self.assertEqual(stats["pages"], 2)
        self.assertEqual(stats["events"], 3)
        self.assertEqual(stats["markets"], 3)
        self.assertEqual(stats["new_markets"], 3)
        self.assertIsNone(stats["error"])

        st = ai.status(self.conn)
        self.assertEqual(st["events"], 3)
        self.assertEqual(st["markets"], 3)
        self.assertEqual(st["by_fee"].get("0.0"), 1)
        self.assertEqual(st["max_closed_ts"]["politics"], int(ai._parse_ts("2026-12-20T10:00:00Z")))

        # Рынок 0x2 должен быть No
        row = self.conn.execute("select outcome, winner_token from markets where condition_id='0x2'").fetchone()
        self.assertEqual(row["outcome"], "No")
        self.assertEqual(row["winner_token"], "t-0x2-n")

        # Повторный запуск с тем же дампом и перекрытием: новых строк нет, исходы не меняются
        http.calls.clear()
        stats2 = ai.archive_events(self.conn, http, tag="politics", max_pages=5, sleep_s=0.0, now=1_800_000_100)
        self.assertIsNone(stats2["error"])
        self.assertEqual(stats2["new_events"], 0)
        self.assertEqual(stats2["new_markets"], 0)
        self.assertEqual(ai.status(self.conn)["markets"], 3)
        row2 = self.conn.execute("select outcome, winner_token from markets where condition_id='0x2'").fetchone()
        self.assertEqual(row2["outcome"], "No")
        self.assertEqual(row2["winner_token"], "t-0x2-n")

    def test_overlap_stops_old_pages(self):
        url = ai.GAMMA_KEYSET_URL
        t1 = int(ai._parse_ts("2026-12-20T00:00:00Z"))
        t2 = int(ai._parse_ts("2026-12-15T00:00:00Z"))
        # уже сохранено до t1; новый запуск видит события старше t1 - overlap
        with self.conn:
            ai._meta_set(self.conn, "archive_max_closed_ts:politics", str(t1), "2026-01-01T00:00:00Z")
        page1 = {
            "events": [
                _event("10", "2026-12-19T12:00:00Z", [_market("0x10")]),  # внутри перекрытия
                _event("11", "2026-12-14T00:00:00Z", [_market("0x11")]),  # старше stop_before
            ],
            "next_cursor": "c",
        }
        http = FakeHttp({(url, None, None, "politics"): page1})
        stats = ai.archive_events(self.conn, http, tag="politics", max_pages=5, sleep_s=0.0, now=1_800_000_000)
        self.assertTrue(stats["stopped_early"])
        self.assertEqual(stats["events"], 1)
        cids = [r["condition_id"] for r in self.conn.execute("select condition_id from markets")]
        self.assertEqual(cids, ["0x10"])
        self.assertEqual(ai._parse_ts("2026-12-19T12:00:00Z") > t2, True)

    def test_http_error_reported_without_crash(self):
        url = ai.GAMMA_KEYSET_URL
        http = FakeHttp({(url, None, None, "politics"): ValueError("boom")})
        stats = ai.archive_events(self.conn, http, tag="politics", max_pages=2, sleep_s=0.0, now=1_800_000_000)
        self.assertEqual(stats["pages"], 0)
        self.assertIn("500", stats["error"])


class TestPrices(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "ai_scan.sqlite"
        self.conn = ai.connect(self.path)
        ai.ensure_schema(self.conn)
        row = ai.parse_market("e", _market("0x1", fee_schedule={"rate": 0.0}), "2026-01-01T00:00:00Z")
        row["closed_ts"] = int(ai._parse_ts("2026-12-20T00:00:00Z"))
        row["resolved_ts"] = row["closed_ts"]
        with self.conn:
            ai._upsert_event(self.conn, {
                "event_id": "e", "slug": "e", "title": "E", "description": "", "resolution_source": "",
                "category": "politics", "tags_json": "[]", "start_ts": row["start_ts"],
                "end_ts": row["end_ts"], "closed_ts": row["closed_ts"], "volume": 0, "neg_risk": 0,
                "archived_at": "2026-01-01T00:00:00Z",
            })
            ai._upsert_market(self.conn, row)

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def test_chunks_and_price_history_cursor(self):
        start, end = 1_000_000, 1_000_000 + 3 * ai.MAX_CHUNK_SEC + 10
        chunks = ai.chunk_windows(start, end)
        self.assertEqual(len(chunks), 4)
        self.assertEqual(chunks[0][0], start)
        self.assertEqual(chunks[-1][1], end)
        for a, b in chunks:
            self.assertLessEqual(b - a, ai.MAX_CHUNK_SEC)

        url = ai.PRICE_HISTORY_URL

        def page(params):
            if not params.get("cursor"):
                return {
                    "data": [{"timestamp": 1_700_000_000, "price": 0.1}],
                    "pagination": {"has_more": True, "next_cursor": "p2"},
                }
            return {
                "data": [
                    {"timestamp": 1_700_000_600, "price": 0.2},
                    {"timestamp": 1_700_000_600, "price": 0.21},
                    {"timestamp": 1_700_001_200, "price": 0.0},   # вне (0,1) — отбрасываем
                ],
                "pagination": {"has_more": False, "next_cursor": None},
            }

        http = FakeHttp({url: page})
        pts = ai.fetch_price_history(http, "t-0x1-y", 1_700_000_000, 1_700_100_000)
        self.assertEqual(pts, {1_700_000_000: 0.1, 1_700_000_600: 0.21})
        self.assertEqual(len(http.calls), 2)

    def test_backfill_prices_marks_market_and_is_idempotent(self):
        url = ai.PRICE_HISTORY_URL

        def page(params):
            return {
                "data": [{"timestamp": 1_700_000_000 + int(params["start"]), "price": 0.3}],
                "pagination": {"has_more": False},
            }

        http = FakeHttp({url: page})
        res = ai.backfill_prices(self.conn, http, limit=5, days=21, sleep_s=0.0, now=1_800_000_000)
        self.assertEqual(res["markets"], 1)
        self.assertEqual(res["skipped"], 0)
        self.assertGreaterEqual(res["points"], 2)
        row = self.conn.execute("select price_fetched_at, price_points from markets").fetchone()
        self.assertIsNotNone(row["price_fetched_at"])
        n_first = row["price_points"]
        self.assertEqual(n_first, ai.status(self.conn)["price_points"])

        # второй запуск не берёт уже обработанный рынок
        http.calls.clear()
        res2 = ai.backfill_prices(self.conn, http, limit=5, days=21, sleep_s=0.0, now=1_800_000_100)
        self.assertEqual(res2["markets"], 0)
        self.assertEqual(len(http.calls), 0)


if __name__ == "__main__":
    unittest.main()
