"""Бумажные контрольные книги Deribit: no40 / dip40, изоляция, честный филл."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import barrier_engine as be


def _row(now: float, **over) -> dict:
    base = {
        "condition_id": "b1", "asset": "BTC", "direction": "dip", "strike": 45000.0, "horizon": "7d",
        "expiry_ts": int(now + 5 * 86400), "expiry_date": "2026-12-28", "hours_left": 120.0,
        "title": "Will Bitcoin dip to $45,000?", "yes_token": "ty1", "no_token": "tn1", "liq": 20000.0,
        "spot": 50000.0, "iv": 0.55, "p_fair_yes": 0.35,
        "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.56, "no_ask": 0.58,
        "edge_yes": -0.07, "edge_no": 0.07, "ts": now,
    }
    base.update(over)
    return base


class BarrierPaperBooksTest(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.t0 = 1_750_000_000.0

    def test_default_book_still_fills_when_bid_drops(self) -> None:
        store = be.BarrierStore(self.folder / "barrier.sqlite")
        row = {
            **_row(self.t0),
            "direction": "reach", "strike": 55000.0, "p_fair_yes": 0.45,
            "yes_bid": 0.38, "yes_ask": 0.40, "no_bid": 0.60, "no_ask": 0.62,
            "edge_yes": 0.05, "edge_no": -0.07,
        }
        placed = store.process_cycle([row], self.t0)
        self.assertEqual(placed["placed"], 1)
        filled = store.process_cycle([{**row, "yes_bid": 0.37, "yes_ask": 0.38}], self.t0 + 180)
        self.assertEqual(filled["filled"], 1)

    def test_no40_skips_yes_and_cheap_no(self) -> None:
        store = be.BarrierStore(self.folder / "barrier_no40.sqlite")
        cheap = _row(self.t0, condition_id="cheap", no_bid=0.34, no_ask=0.36, p_fair_yes=0.70)
        yes = _row(
            self.t0, condition_id="yes", p_fair_yes=0.80,
            yes_bid=0.50, yes_ask=0.52, no_bid=0.46, no_ask=0.48,
        )
        kw = dict(px_min=be.NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask")
        self.assertEqual(store.process_cycle([cheap], self.t0, **kw)["placed"], 0)
        self.assertEqual(store.process_cycle([yes], self.t0, **kw)["placed"], 0)
        self.assertEqual(store.process_cycle([yes], self.t0, **kw)["filled"], 0)

    def test_no40_honest_fill_requires_ask(self) -> None:
        store = be.BarrierStore(self.folder / "barrier_no40.sqlite")
        row = _row(self.t0)
        kw = dict(px_min=be.NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask")
        self.assertEqual(store.process_cycle([row], self.t0, **kw)["placed"], 1)
        bid_only = store.process_cycle([{**row, "no_bid": 0.54, "no_ask": 0.57}], self.t0 + 180, **kw)
        self.assertEqual(bid_only["filled"], 0)
        ask_hit = store.process_cycle([{**row, "no_bid": 0.54, "no_ask": 0.55}], self.t0 + 360, **kw)
        self.assertEqual(ask_hit["filled"], 1)

    def test_dip40_skips_reach(self) -> None:
        store = be.BarrierStore(self.folder / "barrier_dip40.sqlite")
        reach = _row(self.t0, condition_id="reach", direction="reach", strike=55000.0)
        dip = _row(self.t0, condition_id="dip")
        kw = dict(
            px_min=be.DIP40_PX_MIN, allowed_sides=("No",),
            allowed_directions=("dip",), maker_fill="ask",
        )
        self.assertEqual(store.process_cycle([reach], self.t0, **kw)["placed"], 0)
        self.assertEqual(store.process_cycle([dip], self.t0, **kw)["placed"], 1)

    def test_control_books_are_isolated_and_sync_outcomes(self) -> None:
        source = be.BarrierStore(self.folder / "barrier.sqlite")
        no40 = be.BarrierStore(self.folder / "barrier_no40.sqlite")
        dip40 = be.BarrierStore(self.folder / "barrier_dip40.sqlite")
        row = _row(self.t0)
        source.process_cycle([row], self.t0)
        no40.process_cycle([row], self.t0, px_min=0.40, allowed_sides=("No",), maker_fill="ask")
        dip40.process_cycle(
            [row], self.t0, px_min=0.40, allowed_sides=("No",),
            allowed_directions=("dip",), maker_fill="ask",
        )
        source.process_cycle([{**row, "no_ask": 0.55, "no_bid": 0.54}], self.t0 + 180)
        no40.process_cycle(
            [{**row, "no_ask": 0.55, "no_bid": 0.54}], self.t0 + 180,
            px_min=0.40, allowed_sides=("No",), maker_fill="ask",
        )
        dip40.process_cycle(
            [{**row, "no_ask": 0.55, "no_bid": 0.54}], self.t0 + 180,
            px_min=0.40, allowed_sides=("No",), allowed_directions=("dip",), maker_fill="ask",
        )
        source.set_outcome("b1", "No")
        synced = be.sync_outcomes_from_source(no40, source.path)
        self.assertGreaterEqual(synced, 1)
        be.sync_outcomes_from_source(dip40, source.path)
        self.assertEqual(be.dashboard_summary(source.path)["paper"]["wins"], 1)
        self.assertEqual(be.dashboard_summary(no40.path)["paper"]["wins"], 1)
        self.assertEqual(be.dashboard_summary(dip40.path)["paper"]["wins"], 1)
        self.assertNotEqual(source.path, no40.path)
        self.assertNotEqual(no40.path, dip40.path)

    def test_db_names(self) -> None:
        self.assertEqual(be.db_path_no40().name, "barrier_no40.sqlite")
        self.assertEqual(be.db_path_dip40().name, "barrier_dip40.sqlite")
        self.assertEqual(be.CONTROL_BOOKS["barrier_no40.sqlite"]["allowed_sides"], ("No",))
        self.assertEqual(be.CONTROL_BOOKS["barrier_dip40.sqlite"]["allowed_directions"], ("dip",))


if __name__ == "__main__":
    unittest.main()
