"""Бумажный арбитраж пакетов: полнота, комиссии, вход, резолв."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import bundle_arb as ba


def _market(cid, question, *, group="", yes="y", no="n", fee=0.05, closed=False, active=True):
    return {
        "conditionId": cid,
        "question": question,
        "groupItemTitle": group,
        "outcomes": json.dumps(["Yes", "No"]),
        "clobTokenIds": json.dumps([yes, no]),
        "closed": closed,
        "active": active,
        "feeSchedule": {"rate": fee},
    }


class BundleArbTests(unittest.TestCase):
    def test_nested_ladder_is_not_a_yes_set(self):
        event = {
            "id": "e1", "slug": "fdv-above", "title": "FDV above",
            "negRisk": False,
            "markets": [
                _market("c1", "above 100", group="$100M", yes="y1", no="n1"),
                _market("c2", "above 200", group="$200M", yes="y2", no="n2"),
            ],
        }
        self.assertIsNone(ba.parse_yes_set(event))
        binary = ba.parse_binary(event, event["markets"][0])
        self.assertIsNotNone(binary)
        self.assertEqual(binary["kind"], "binary")

    def test_augmented_without_other_is_incomplete(self):
        event = {
            "id": "e2", "slug": "next-minister", "title": "Next minister",
            "negRisk": True, "negRiskAugmented": True,
            "markets": [
                _market("a", "Ann", group="Ann", yes="ya", no="na"),
                _market("b", "Bob", group="Bob", yes="yb", no="nb"),
            ],
        }
        parsed = ba.parse_yes_set(event)
        self.assertIsNotNone(parsed)
        self.assertFalse(parsed["complete"])
        self.assertEqual(parsed["reason"], "augmented_without_other")

    def test_weather_tails_count_as_complete(self):
        event = {
            "id": "e3", "slug": "highest-temperature-in-london",
            "title": "Highest temperature in London",
            "negRisk": True, "negRiskAugmented": True,
            "markets": [
                _market("t1", "8 or below", group="8°C or below", yes="y1", no="n1", fee=0.01),
                _market("t2", "9", group="9°C", yes="y2", no="n2", fee=0.01),
                _market("t3", "10 or higher", group="10°C or higher", yes="y3", no="n3", fee=0.01),
            ],
        }
        parsed = ba.parse_yes_set(event)
        self.assertTrue(parsed["complete"])

    def test_fees_kill_raw_discount(self):
        raw, net = ba.package_cost([0.08, 0.77, 0.07, 0.069], [0.05, 0.05, 0.05, 0.05])
        self.assertLess(raw, 1.0)
        self.assertGreater(net, 1.0)
        pkg = {
            "kind": "yes_set", "event_id": "pete", "event_slug": "pete", "title": "Pete",
            "complete": True, "reason": "", "payout_per_share": 1.0,
            "legs": [
                {"label": "a", "token": "a", "condition_id": "c1", "fee_rate": 0.05},
                {"label": "b", "token": "b", "condition_id": "c2", "fee_rate": 0.05},
                {"label": "c", "token": "c", "condition_id": "c3", "fee_rate": 0.05},
                {"label": "d", "token": "d", "condition_id": "c4", "fee_rate": 0.05},
            ],
        }
        quotes = {k: {"ask": px, "bid": px - 0.01} for k, px in zip("abcd", [0.08, 0.77, 0.07, 0.069])}
        books = {k: {"asks": [{"price": str(px), "size": "100"}], "min_order_size": 5}
                 for k, px in zip("abcd", [0.08, 0.77, 0.07, 0.069])}
        judged = ba.evaluate_package(pkg, quotes, books)
        self.assertEqual(judged["decision"], "skip")
        self.assertEqual(judged["reason"], "fees_eat_edge")

    def test_paper_enter_and_resolve_binary(self):
        pkg = {
            "kind": "binary", "event_id": "btc", "event_slug": "btc-updown", "title": "Up or Down",
            "complete": True, "reason": "", "payout_per_share": 1.0,
            "legs": [
                {"label": "Up", "token": "up", "condition_id": "cid", "fee_rate": 0.0},
                {"label": "Down", "token": "dn", "condition_id": "cid", "fee_rate": 0.0},
            ],
        }
        quotes = {"up": {"ask": 0.48, "bid": 0.47}, "dn": {"ask": 0.49, "bid": 0.48}}
        books = {
            "up": {"asks": [{"price": "0.48", "size": "50"}], "min_order_size": 5},
            "dn": {"asks": [{"price": "0.49", "size": "50"}], "min_order_size": 5},
        }
        judged = ba.evaluate_package(pkg, quotes, books)
        self.assertEqual(judged["decision"], "enter")
        with tempfile.TemporaryDirectory() as tmp:
            conn = ba.connect(Path(tmp) / "b.sqlite")
            try:
                ba.init_db(conn)
                self.assertTrue(ba.try_enter(conn, judged, "2026-12-25T00:00:00+00:00"))
                cash = float(conn.execute("select cash from paper_account where id=1").fetchone()[0])
                self.assertLess(cash, ba.START_CASH)

                class Http:
                    def get(self, url, params=None, timeout=None):
                        class R:
                            status_code = 200
                            def json(self_inner):
                                return {"closed": True, "tokens": [
                                    {"token_id": "up", "outcome": "Up", "winner": True},
                                    {"token_id": "dn", "outcome": "Down", "winner": False},
                                ]}
                        return R()

                n = ba.resolve_open(conn, Http(), "2026-12-25T01:00:00+00:00")
                self.assertEqual(n, 1)
                row = conn.execute("select status, pnl, close_reason, winners from packages").fetchone()
                self.assertEqual(row["status"], "closed")
                self.assertEqual(row["close_reason"], "resolved_lock")
                self.assertEqual(row["winners"], 1)
                self.assertGreater(row["pnl"], 0)
                ev = ba.evaluate(conn)
                self.assertEqual(ev["total_events"], 1)
                self.assertEqual(ev["status"], "ЭКСПЕРИМЕНТАЛЬНАЯ")
            finally:
                conn.close()

    def test_thin_book_skips(self):
        pkg = {
            "kind": "binary", "event_id": "x", "event_slug": "x", "title": "x",
            "complete": True, "reason": "", "payout_per_share": 1.0,
            "legs": [
                {"label": "Yes", "token": "y", "condition_id": "c", "fee_rate": 0.0},
                {"label": "No", "token": "n", "condition_id": "c", "fee_rate": 0.0},
            ],
        }
        quotes = {"y": {"ask": 0.40, "bid": 0.39}, "n": {"ask": 0.50, "bid": 0.49}}
        books = {
            "y": {"asks": [{"price": "0.40", "size": "2"}], "min_order_size": 5},
            "n": {"asks": [{"price": "0.50", "size": "50"}], "min_order_size": 5},
        }
        judged = ba.evaluate_package(pkg, quotes, books)
        self.assertEqual(judged["reason"], "thin_book")

    def test_dashboard_survives_empty_sqlite(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bundle_arb.sqlite"
            path.write_bytes(b"")
            empty = ba.dashboard_summary(path)
            self.assertEqual(empty["paper"]["equity"], ba.START_CASH)
            conn = ba.connect(path)
            try:
                conn.execute("create table paper_account (id integer primary key, cash real, started_at text)")
                conn.commit()
            finally:
                conn.close()
            half = ba.dashboard_summary(path)
            self.assertEqual(half["paper"]["cash"], ba.START_CASH)

    def test_self_check(self):
        ba._self_check()


if __name__ == "__main__":
    unittest.main()
