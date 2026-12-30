"""Бумажный «фаворит 4h ≥ 0.90»: вход, порог, один вход на окно, резолв."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import updown_paper as up
from app.timeframes import TF_4H


class _Resp:
    status_code = 200

    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


class _FakeHttp:
    def __init__(self, start: int):
        self.event = {
            "slug": TF_4H.slug_for(start),
            "eventMetadata": {"priceToBeat": 49050.0},
            "markets": [{
                "question": "Bitcoin Up or Down 4h",
                "conditionId": "c1",
                "outcomes": ["Up", "Down"],
                "clobTokenIds": ["tu", "td"],
                "closed": False,
                "outcomePrices": ["0.5", "0.5"],
            }],
        }
        self.quotes = {"tu": {"BUY": "0.91", "SELL": "0.92"}, "td": {"BUY": "0.08", "SELL": "0.09"}}
        self.winner = None

    def get(self, url, params=None, timeout=None):
        if "/events" in url:
            return _Resp([self.event])
        if "/markets/" in url:
            return _Resp({"tokens": [
                {"outcome": "Up", "winner": self.winner == "Up"},
                {"outcome": "Down", "winner": self.winner == "Down"},
            ]})
        if "binance" in url:
            return _Resp([[0, 0, 0, 0, 49000.0, 0], [0, 0, 0, 0, 49250.0, 0], [0, 0, 0, 0, 49200.0, 0]])
        return _Resp({})

    def post(self, url, json=None, timeout=None):
        return _Resp(self.quotes)


class UpDownPaperTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.t0 = 1_790_000_000.0
        self.start = TF_4H.window_start(self.t0)
        self.end = TF_4H.next_start(self.start)

    def _conn(self, name="updown_paper.sqlite"):
        conn = up.connect(self.folder / name)
        up.init_db(conn)
        return conn

    def test_favorite_entry_and_resolve(self) -> None:
        conn = self._conn()
        http = _FakeHttp(self.start)
        r0 = up.run_once(conn, http, now=self.start + 60)
        self.assertEqual(r0["entered"], 0)  # вход только после 1 ч окна
        r1 = up.run_once(conn, http, now=self.start + 3700)
        self.assertEqual(r1["entered"], 1)
        bet = conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["side"], "Up")
        self.assertEqual(bet["entry_ask"], 0.92)
        self.assertAlmostEqual(bet["shares"], 5.0, places=6)
        self.assertAlmostEqual(bet["shares"] * bet["entry_ask"], bet["stake"], places=6)
        self.assertEqual(bet["window_range"], 250.0)
        http.winner = "Up"
        r2 = up.run_once(conn, http, now=self.end + 10)
        self.assertEqual(r2["resolved"], 1)
        s = up.summary(conn, self.end + 20)
        self.assertEqual(s["paper"]["wins"], 1)
        self.assertGreater(s["paper"]["equity"], up.START_CASH)
        json.dumps(s, allow_nan=False)

    def test_second_entry_in_same_window_is_skipped(self) -> None:
        conn = self._conn()
        http = _FakeHttp(self.start)
        self.assertEqual(up.run_once(conn, http, now=self.start + 3700)["entered"], 1)
        self.assertEqual(up.run_once(conn, http, now=self.start + 3800)["entered"], 0)

    def test_below_threshold_no_entry(self) -> None:
        conn = self._conn("b.sqlite")
        http = _FakeHttp(self.start)
        http.quotes = {"tu": {"BUY": "0.85", "SELL": "0.86"}, "td": {"BUY": "0.14", "SELL": "0.15"}}
        self.assertEqual(up.run_once(conn, http, now=self.start + 3700)["entered"], 0)

    def test_near_strike_window_is_skipped(self) -> None:
        conn = self._conn("n.sqlite")
        http = _FakeHttp(self.start)
        # ptb 49050, spot 49050 — дистанция 0 < $50
        def get(url, params=None, timeout=None):
            if "binance" in url:
                return _Resp([[0, 0, 0, 0, 49000.0, 0], [0, 0, 0, 0, 49050.0, 0]])
            return orig(url, params=params, timeout=timeout)
        orig = http.get
        http.get = get
        r = up.run_once(conn, http, now=self.start + 3700)
        self.assertEqual(r["entered"], 0)
        self.assertEqual(r["skippedNear"], 1)

    def test_wide_range_window_is_skipped(self) -> None:
        conn = self._conn("c.sqlite")
        http = _FakeHttp(self.start)

        def wide():  # размах $400 > $300
            return [[0, 0, 0, 0, 48600.0, 0], [0, 0, 0, 0, 49250.0, 0]]

        orig = http.get

        def get(url, params=None, timeout=None):
            if "binance" in url:
                return _Resp(wide())
            return orig(url, params=params, timeout=timeout)

        http.get = get
        r = up.run_once(conn, http, now=self.start + 3700)
        self.assertEqual(r["entered"], 0)
        self.assertEqual(r["skippedRange"], 1)

    def test_market_stop_when_bid_drops(self) -> None:
        conn = self._conn("e.sqlite")
        http = _FakeHttp(self.start)
        up.run_once(conn, http, now=self.start + 3700)
        bet = conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["status"], "open")
        # рынок «сдал» сторону: bid упал ниже 0.40
        http.quotes = {"tu": {"BUY": "0.25", "SELL": "0.26"}, "td": {"BUY": "0.74", "SELL": "0.75"}}
        r = up.run_once(conn, http, now=self.start + 4000)
        self.assertEqual(r["stopped"], 1)
        bet = conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["status"], "closed")
        self.assertEqual(bet["close_reason"], "stop_loss")
        self.assertLess(bet["pnl"], 0)
        # позиция закрыта — повторный резолв её не трогает
        http.winner = "Up"
        up.run_once(conn, http, now=self.end + 10)
        self.assertEqual(conn.execute("select status from paper_bets").fetchone()["status"], "closed")

    def test_gamma_fallback_resolve(self) -> None:
        conn = self._conn("d.sqlite")
        http = _FakeHttp(self.start)
        up.run_once(conn, http, now=self.start + 3700)
        http.event["markets"][0]["closed"] = True
        http.event["markets"][0]["outcomePrices"] = ["0", "1"]
        r = up.run_once(conn, http, now=self.end + 10)
        self.assertEqual(r["resolved"], 1)
        bet = conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["status"], "closed")
        self.assertEqual(bet["close_reason"], "resolved_loss")


if __name__ == "__main__":
    unittest.main()
