"""Бумага по матчевым рынкам: окно входа, коридор, один вход, резолв, комиссия."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import match_paper as mp


class _Resp:
    status_code = 200

    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


class _FakeHttp:
    def __init__(self, start_ts: int, quotes: dict | None = None):
        self.quotes = quotes or {
            "ty1": {"BUY": "0.59", "SELL": "0.60"}, "tn1": {"BUY": "0.40", "SELL": "0.41"},
            "ty2": {"BUY": "0.30", "SELL": "0.31"}, "tn2": {"BUY": "0.69", "SELL": "0.70"},
        }
        self.win_yes = True
        self.event = {
            "slug": "epl-aaa-bbb-2026-12-31",
            "title": "AAA vs. BBB",
            "endDate": datetime.fromtimestamp(start_ts, timezone.utc).isoformat(),
            "closed": False,
            "markets": [
                {"question": "Will AAA win on 2026-12-31?", "outcomes": ["Yes", "No"],
                 "outcomePrices": ["0.60", "0.40"], "clobTokenIds": ["ty1", "tn1"],
                 "conditionId": "c1", "feeSchedule": {"rate": 0.05}, "closed": False},
                {"question": "Will AAA vs. BBB end in a draw?", "outcomes": ["Yes", "No"],
                 "outcomePrices": ["0.25", "0.75"], "clobTokenIds": ["dy1", "dn1"],
                 "conditionId": "c2", "feeSchedule": {"rate": 0.05}, "closed": False},
                {"question": "Will BBB win on 2026-12-31?", "outcomes": ["Yes", "No"],
                 "outcomePrices": ["0.40", "0.60"], "clobTokenIds": ["ty2", "tn2"],
                 "conditionId": "c3", "feeSchedule": {"rate": 0.05}, "closed": False},
            ],
        }

    def get(self, url, params=None, timeout=None):
        if "/events/keyset" in url:
            return _Resp({"events": [self.event], "next_cursor": None})
        if "/events" in url:
            return _Resp([self.event])
        if "clob.polymarket.com/markets/" in url:
            cid = url.rsplit("/", 1)[-1]
            w = self.win_yes if cid == "c1" else (not self.win_yes)
            return _Resp({"tokens": [{"outcome": "Yes", "winner": w}, {"outcome": "No", "winner": not w}]})
        return _Resp({})

    def post(self, url, json=None, timeout=None):
        return _Resp(self.quotes)


class MatchPaperTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.start = 1_790_000_000
        self.conn = mp.connect(self.folder / "match_paper.sqlite")
        mp.init_db(self.conn)

    def test_no_entry_before_24h_window(self) -> None:
        http = _FakeHttp(self.start)
        r = mp.run_once(self.conn, http, now=self.start - 30 * 3600)
        self.assertEqual(r["entered"], 0)

    def test_entry_in_window_and_resolve_win(self) -> None:
        http = _FakeHttp(self.start)
        r = mp.run_once(self.conn, http, now=self.start - 10 * 3600)
        self.assertEqual(r["entered"], 1)
        bet = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["side"], "Yes")
        self.assertEqual(bet["entry_ask"], 0.60)
        self.assertEqual(bet["team"], "AAA")
        self.assertEqual(bet["fee_rate"], 0.05)
        self.assertAlmostEqual(bet["shares"] * bet["entry_ask"], bet["stake"], places=5)
        self.assertAlmostEqual(bet["shares"], 5.0, places=6)  # минимум 5 шаров; 2% от 100 = $2 < 5×0.60
        self.assertAlmostEqual(bet["stake"], 3.0, places=4)
        self.assertGreater(bet["fee"], 0)                     # тейкерская комиссия
        # второй вход на тот же матч запрещён
        self.assertEqual(mp.run_once(self.conn, http, now=self.start - 9 * 3600)["entered"], 0)
        http.win_yes = True
        r2 = mp.run_once(self.conn, http, now=self.start + 60)
        self.assertEqual(r2["resolved"], 1)
        row = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(row["status"], "closed")
        self.assertEqual(row["close_reason"], "resolved_win")
        s = mp.summary(self.conn, self.start + 120)
        self.assertEqual(s["paper"]["wins"], 1)
        self.assertGreater(s["paper"]["equity"], mp.START_CASH)
        json.dumps(s, allow_nan=False)

    def test_resolve_loss(self) -> None:
        http = _FakeHttp(self.start)
        mp.run_once(self.conn, http, now=self.start - 10 * 3600)
        http.win_yes = False
        self.assertEqual(mp.run_once(self.conn, http, now=self.start + 60)["resolved"], 1)
        row = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(row["close_reason"], "resolved_loss")
        self.assertLess(row["pnl"], 0)

    def test_out_of_band_no_entry(self) -> None:
        http = _FakeHttp(self.start, quotes={
            "ty1": {"BUY": "0.71", "SELL": "0.72"}, "tn1": {"BUY": "0.27", "SELL": "0.28"},
            "ty2": {"BUY": "0.20", "SELL": "0.21"}, "tn2": {"BUY": "0.79", "SELL": "0.80"},
        })
        self.assertEqual(mp.run_once(self.conn, http, now=self.start - 10 * 3600)["entered"], 0)

    def test_no_entry_when_event_too_far(self) -> None:
        http = _FakeHttp(self.start)
        # за 50 ч до матча событие отсеивается префильтром (PREFILTER_SEC = 48 ч)
        r = mp.run_once(self.conn, http, now=self.start - 50 * 3600)
        self.assertEqual(r["events"], 0)
        self.assertEqual(r["entered"], 0)


if __name__ == "__main__":
    unittest.main()
