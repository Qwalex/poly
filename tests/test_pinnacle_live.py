"""Реальный Pinnacle CLV (Счёт 4, _4): лимиты, один филл, комиссия, резолв."""

from __future__ import annotations

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import pinnacle_live as pl
from app.poly_fees import FEE_RATE_SPORTS, calc_taker_fee


class MockExchange:
    def __init__(self, balance: float = 46.16) -> None:
        self.balance = balance
        self.seq = 0
        self.posts: list[dict] = []
        self.skip_reason: str | None = None
        self.trades: list[dict] = []

    def balance_now(self) -> dict:
        return {"ok": True, "balance": self.balance, "allowance": 1_000_000.0, "message": "ok"}

    def preview(self, token: str, ask: float, slippage: float, stake: float) -> dict:
        return {
            "token": token,
            "stake": stake,
            "limit": round(ask + slippage, 2),
            "balance": self.balance,
            "allowance": 1_000_000.0,
            "skip": None if self.skip_reason is None else self.skip_reason,
        }

    def post(self, preview: dict) -> dict:
        self.seq += 1
        if self.skip_reason:
            return {"status": "rejected", "order_id": "", "filled_usd": 0.0, "shares": 0.0,
                    "fill_price": None, "reason": self.skip_reason}
        px = preview["limit"] - 0.01
        st = float(preview["stake"])
        sh = st / px
        self.posts.append({"token": preview["token"], "stake": st, "price": px, "shares": sh})
        return {
            "status": "filled",
            "order_id": f"ord-{self.seq}",
            "filled_usd": st,
            "shares": sh,
            "fill_price": px,
        }


class TestPinnacleLiveBook(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.ex = MockExchange()
        self.saved_ping = pl._ping
        self.sent: list[str] = []
        pl._ping = self.sent.append
        self.saved_quotes = pl._fresh_ask
        self.ask_now = 0.50
        pl._fresh_ask = lambda token: self.ask_now
        self.book = pl.PinnacleLiveBook(self.tmp / "pinnacle_live.sqlite", executor=self.ex)
        self.book.refresh_wallet()
        self.now = time.time()
        self.rows = [self.make_row()]
        self.snap_ts = self.now

    def tearDown(self) -> None:
        pl._ping = self.saved_ping
        pl._fresh_ask = self.saved_quotes

    def make_row(self, **over) -> dict:
        row = {
            "condition_id": "pc1", "ts": self.now, "pin_p0": 0.56, "pin_p1": 0.44,
            "pin_vig": 0.04, "bid0": 0.49, "ask0": 0.50, "bid1": 0.49, "ask1": 0.50,
            "edge0_ask": 0.06, "edge1_ask": -0.06,
            "steam0_10m": 0.03, "steam1_10m": -0.03,
            "sport": "esports", "market_type": "moneyline",
            "title": "Team A vs Team B", "o0": "Team A", "o1": "Team B",
            "t0": "tok0", "t1": "tok1", "pin_matchup_id": 101,
            "start_ts": self.now + 3600, "liq": 5000.0, "outcome": None,
        }
        row.update(over)
        return row

    def test_disabled_by_default_and_uses_account_4(self) -> None:
        self.assertFalse(self.book.is_enabled())
        self.assertEqual(pl.ENV_SUFFIX, "_4")
        self.assertNotEqual(pl.db_path().name, pl.source_db_path().name)
        self.assertEqual(self.book.summary()["totalPnl"], 0.0)
        self.assertEqual(self.book.summary()["closedCount"], 0)
        self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        self.assertEqual(self.ex.posts, [])

    def test_enabled_places_taker_with_limit(self) -> None:
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        self.assertEqual(res["placed"], 1)
        self.assertEqual(len(self.ex.posts), 1)
        order = self.ex.posts[0]
        self.assertEqual(order["token"], "tok0")
        # 2 % от 40 $ = 0.80 < MIN_STAKE 1.05 => 1.05 $
        self.assertAlmostEqual(order["stake"], 1.05, places=2)
        self.assertAlmostEqual(order["price"], 0.50, places=2)
        open_rows = self.book.summary()["open"]
        self.assertEqual(len(open_rows), 1)
        self.assertEqual(open_rows[0]["pick"], "Team A")
        self.assertAlmostEqual(float(open_rows[0]["fee"]),
                               calc_taker_fee(order["stake"], order["price"], FEE_RATE_SPORTS), places=4)

    def test_edge_filter_blocks_weak_signal(self) -> None:
        self.book.set_enabled(True)
        # steam 0.03, но сырой edge 0.031 - комиссия (0.05*0.5*0.5=0.0125) = 0.0185 < 0.02 => пропуск
        self.rows = [self.make_row(pin_p0=0.531, edge0_ask=0.031)]
        res = self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.posts, [])
        self.assertEqual(self.book.summary()["open"], [])

    def test_live_ask_too_high_blocks_entry(self) -> None:
        self.book.set_enabled(True)
        self.ask_now = 0.62
        res = self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.posts, [])
        decisions = [r["decision"] for r in self.book.summary()["orders"]]
        self.assertIn("skipped", decisions)

    def test_one_order_per_matchup(self) -> None:
        self.book.set_enabled(True)
        first = self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        self.assertEqual(first["placed"], 1)
        second = self.book.apply_snapshot_cycle(self.rows, self.now + 200.0, self.snap_ts + 200.0)
        self.assertEqual(second["placed"], 0)
        self.assertEqual(len(self.ex.posts), 1)

    def test_snapshot_cycle_does_not_duplicate_fill(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        # второй тик с тем же condition_id и новым order_id не покупает повторно
        self.ex.skip_reason = None
        self.snap_ts = self.now + 300.0
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300.0, self.snap_ts)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(len(self.ex.posts), 1)
        self.assertEqual(len(self.book.summary()["open"]), 1)

    def test_resolution_settles_position(self) -> None:
        source = self.tmp / "source.sqlite"
        book = pl.PinnacleLiveBook(self.tmp / "pinnacle_live.sqlite", executor=self.ex,
                                   source_path=source)
        import sqlite3
        conn = sqlite3.connect(source)
        conn.execute("create table matches (condition_id text primary key, outcome text)")
        conn.execute("insert into matches values ('pc1', '0')")
        conn.commit()
        conn.close()
        book.set_enabled(True)
        book.apply_snapshot_cycle(self.rows, self.now, self.snap_ts)
        n = book.settle_open_positions(self.now + 60)
        self.assertEqual(n, 1)
        s = book.summary()
        self.assertEqual(s["open"], [])
        self.assertEqual(s["wins"], 1)
        closed = s["closed"][0]
        self.assertEqual(closed["close_reason"], "resolved_win")
        expected = float(closed["shares"]) * (1.0 - float(closed["price"])) - float(closed["fee"])
        self.assertAlmostEqual(float(closed["pnl"]), expected, places=2)

    def test_first_enable_starts_stats_from_now(self) -> None:
        old_start = self.book.summary()["startedAt"]
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set started_at = '2020-01-01T00:00:00+00:00' where id = 1")
            conn.execute("update equity set observed_at = '2020-01-01T00:00:00+00:00'")
        out = self.book.set_enabled(True)
        self.assertNotEqual(out["startedAt"], "2020-01-01T00:00:00+00:00")
        self.assertEqual(out["closedCount"], 0)
        self.assertEqual(out["totalPnl"], 0.0)


if __name__ == "__main__":
    unittest.main()
