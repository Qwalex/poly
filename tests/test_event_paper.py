"""Бумага «дорогой фаворит 0.90–0.98» на событиях политики: вход по ask, одна ставка на событие, резолв."""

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

from app import event_paper as ep


class _Resp:
    status_code = 200

    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


class _FakeHttp:
    def __init__(self, end_ts: int, quotes: dict | None = None):
        self.end_ts = end_ts
        self.win: str | None = None
        self.quotes = quotes or {
            "y1": {"BUY": "0.94", "SELL": "0.95"}, "n1": {"BUY": "0.05", "SELL": "0.06"},
            "y2": {"BUY": "0.40", "SELL": "0.45"}, "n2": {"BUY": "0.55", "SELL": "0.60"},
        }
        iso = datetime.fromtimestamp(end_ts, timezone.utc).isoformat()
        self.event = {
            "id": "e1", "slug": "s1", "title": "Test politics", "endDate": iso,
            "markets": [
                {"conditionId": "c1", "question": "Q1?", "outcomes": ["Yes", "No"],
                 "clobTokenIds": ["y1", "n1"], "volumeNum": 20000, "active": True, "closed": False,
                 "endDate": iso, "feeSchedule": {"rate": 0.01}},
                {"conditionId": "c2", "question": "Q2?", "outcomes": ["Yes", "No"],
                 "clobTokenIds": ["y2", "n2"], "volumeNum": 20000, "active": True, "closed": False,
                 "endDate": iso, "feeSchedule": {"rate": 0.01}},
            ],
        }

    def get(self, url, params=None, timeout=None):
        if "clob.polymarket.com/markets/" in url:
            w = self.win or ""
            return _Resp({"tokens": [
                {"outcome": "Yes", "winner": w == "Yes"},
                {"outcome": "No", "winner": w == "No"},
            ]})
        if "/events" in url:
            return _Resp([self.event])
        return _Resp({})

    def post(self, url, json=None, timeout=None):
        return _Resp(self.quotes)


class EventPaperTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.now = 1_790_000_000
        self.conn = ep.connect(self.folder / "event_paper.sqlite")
        ep.init_db(self.conn)

    def _http(self, **kw):
        return _FakeHttp(self.now + 24 * 3600, **kw)

    def test_entry_by_ask_in_band_and_resolve_win(self) -> None:
        http = self._http()
        r = ep.run_once(self.conn, http, now=self.now)
        self.assertEqual(r["entered"], 1)  # одна ставка на событие, несмотря на два рынка
        bet = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["side"], "Yes")
        self.assertEqual(bet["entry_ask"], 0.95)
        self.assertEqual(bet["fee_rate"], 0.01)
        self.assertGreater(bet["fee"], 0)
        self.assertAlmostEqual(bet["shares"] * bet["entry_ask"], bet["stake"], places=5)
        # повторный цикл не входит
        self.assertEqual(ep.run_once(self.conn, http, now=self.now + 60)["entered"], 0)
        http.win = "Yes"
        self.assertEqual(ep.run_once(self.conn, http, now=self.now + 25 * 3600)["resolved"], 1)
        row = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(row["close_reason"], "resolved_win")
        s = ep.summary(self.conn, self.now + 26 * 3600)
        self.assertEqual(s["paper"]["wins"], 1)
        self.assertGreater(s["paper"]["equity"], ep.START_CASH)
        json.dumps(s, allow_nan=False)

    def test_resolve_loss(self) -> None:
        http = self._http()
        ep.run_once(self.conn, http, now=self.now)
        http.win = "No"
        self.assertEqual(ep.run_once(self.conn, http, now=self.now + 25 * 3600)["resolved"], 1)
        row = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(row["close_reason"], "resolved_loss")
        self.assertLess(row["pnl"], 0)

    def test_out_of_band_ask_no_entry(self) -> None:
        # mid может быть 0.90, но ask вышел за 0.98 → не входим
        http = self._http(quotes={
            "y1": {"BUY": "0.88", "SELL": "0.99"}, "n1": {"BUY": "0.01", "SELL": "0.02"},
            "y2": {"BUY": "0.50", "SELL": "0.51"}, "n2": {"BUY": "0.49", "SELL": "0.50"},
        })
        self.assertEqual(ep.run_once(self.conn, http, now=self.now)["entered"], 0)

    def test_event_outside_horizon_ignored(self) -> None:
        http = _FakeHttp(self.now + 10 * 86400)  # > 72 ч до конца
        r = ep.run_once(self.conn, http, now=self.now)
        self.assertEqual(r["events"], 0)
        self.assertEqual(r["entered"], 0)

    def test_low_volume_market_ignored(self) -> None:
        http = self._http()
        for m in http.event["markets"]:
            m["volumeNum"] = 100  # < MIN_VOLUME
        self.assertEqual(ep.run_once(self.conn, http, now=self.now)["events"], 0)


if __name__ == "__main__":
    unittest.main()
