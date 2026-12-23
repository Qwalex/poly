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


class TestPinnacleClvOptimization(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())

    def _seed_store(self, count: int = 12):
        from app import pinnacle_clv as pc

        store = pc.ClvStore(self.tmp / "pinnacle_clv.sqlite")
        base_ts = 1_700_000_000.0
        for i in range(count):
            cid = f"m_{i}"
            # Снимок 1: вход лимитки maker (PinFair=0.56, bid=0.52 => limit=0.52) и база для steam
            pre = {
                "condition_id": cid, "market_id": f"mk_{i}", "sport": "esports", "league": "CS2",
                "market_type": "moneyline", "period": 0, "line": None, "title": f"A vs B {i}",
                "o0": "A", "o1": "B", "t0": f"T0_{i}", "t1": f"T1_{i}", "pin_matchup_id": 1000 + i,
                "start_ts": int(base_ts + i * 3600 + 7200), "liq": 10000.0,
                "pin_p0": 0.56, "pin_p1": 0.44, "pin_vig": 0.04,
                "bid0": 0.52, "ask0": 0.54, "bid1": 0.46, "ask1": 0.48,
                "edge0_ask": 0.02, "edge1_ask": -0.04,
            }
            store.record_batch([pre], base_ts + i * 3600)
            # Снимок 2: steam +4c, ask0=0.51 (ниже limit 0.52 -> филл maker; edge_net ~ 0.09 - 0.0125 > 0.03)
            post = dict(
                pre,
                pin_p0=0.60, pin_p1=0.40,
                bid0=0.50, ask0=0.51, bid1=0.49, ask1=0.50,
                edge0_ask=0.09, edge1_ask=-0.10,
            )
            store.record_batch([post], base_ts + i * 3600 + 120)
            store.set_outcome(cid, "0" if i % 2 == 0 else "1")
        return pc, store

    def test_streaming_backtest_all_rules(self) -> None:
        pc, store = self._seed_store(count=12)
        with store._connect(readonly=True) as conn:
            bt = pc.compute_backtest_data(conn)
        self.assertTrue(bt["ready"])
        self.assertEqual(bt["resolvedMatches"], 12)
        self.assertEqual(bt["trainMatches"], 8)
        self.assertEqual(bt["testMatches"], 4)
        self.assertEqual(len(bt["strategies"]), 4)
        for st in bt["strategies"]:
            self.assertEqual(st["train"]["n"], 8, st["name"])
            self.assertEqual(st["train"]["wins"], 4, st["name"])
            self.assertEqual(st["test"]["n"], 4, st["name"])
            self.assertEqual(st["test"]["wins"], 2, st["name"])
            self.assertIsNotNone(st["train"]["clv"])
            self.assertIsNotNone(st["bank100All"])
            self.assertIsNotNone(st["bank100Test"])

    def test_dashboard_summary_fast_sql_fields(self) -> None:
        pc, store = self._seed_store(count=9)
        now = time.time()
        # Добавим один активный pre-game матч с двумя снимками (должен попасть именно последний)
        active_1 = {
            "condition_id": "active_1", "market_id": "mk_a1", "sport": "tennis", "league": "ATP",
            "market_type": "moneyline", "period": 0, "line": None, "title": "Player X vs Player Y",
            "o0": "Player X", "o1": "Player Y", "t0": "TA0", "t1": "TA1", "pin_matchup_id": 9999,
            "start_ts": int(now + 7200), "liq": 5000.0,
            "pin_p0": 0.55, "pin_p1": 0.45, "pin_vig": 0.04,
            "bid0": 0.50, "ask0": 0.52, "bid1": 0.48, "ask1": 0.50,
            "edge0_ask": 0.03, "edge1_ask": -0.05,
        }
        store.record_batch([active_1], now - 120)
        active_2 = dict(active_1, pin_p0=0.58, ask0=0.53, edge0_ask=0.05)
        store.record_batch([active_2], now - 10)
        store.refresh_backtest_cache(now, async_mode=False)

        pc._SUMMARY_CACHE.clear()
        summary = pc.dashboard_summary(store.path)
        self.assertEqual(summary["totalSnapshots"], 20)
        self.assertEqual(summary["resolvedMatches"], 9)
        self.assertEqual(summary["activeMatches"], 1)
        self.assertEqual(len(summary["liveEdges"]), 1)
        self.assertAlmostEqual(summary["liveEdges"][0]["askEdge"], 0.05, places=4)
        self.assertEqual(len(summary["recentResolved"]), 9)
        for item in summary["recentResolved"]:
            self.assertAlmostEqual(item["bestEdge"], 0.09, places=4)

    def test_async_backtest_refresh_throttled_and_single_flight(self) -> None:
        pc, store = self._seed_store(count=6)
        now = time.time()
        # Пустой кэш -> запускает фоновый пересчёт
        started = store.refresh_backtest_cache(now, async_mode=True)
        self.assertTrue(started)
        # Пока поток активен или кэш не готов — ждём завершения
        deadline = time.time() + 5.0
        while time.time() < deadline:
            with pc._BT_BG_LOCK:
                running = str(store.path.resolve()) in pc._BT_BG_RUNNING
            if not running:
                break
            time.sleep(0.05)
        with store._connect(readonly=True) as conn:
            row = conn.execute("select resolved_n, updated_at from backtest_cache where id = 1").fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(int(row["resolved_n"]), 6)

        # Проверка защиты от дублирующего потока
        key = str(store.path.resolve())
        with pc._BT_BG_LOCK:
            pc._BT_BG_RUNNING.add(key)
        try:
            self.assertFalse(pc._schedule_backtest_refresh(store.path))
        finally:
            with pc._BT_BG_LOCK:
                pc._BT_BG_RUNNING.discard(key)

        # Добавим 7-й закрытый матч, но в пределах 1 часа async_mode не запускает пересчёт
        extra = {
            "condition_id": "m_extra", "market_id": "mk_ex", "sport": "soccer", "league": "EPL",
            "market_type": "moneyline", "period": 0, "line": None, "title": "C vs D",
            "o0": "C", "o1": "D", "t0": "TE0", "t1": "TE1", "pin_matchup_id": 5555,
            "start_ts": int(now + 3600), "liq": 8000.0,
            "pin_p0": 0.55, "pin_p1": 0.45, "pin_vig": 0.04,
            "bid0": 0.50, "ask0": 0.51, "bid1": 0.49, "ask1": 0.50,
            "edge0_ask": 0.04, "edge1_ask": -0.05,
        }
        store.record_batch([extra], now)
        store.set_outcome("m_extra", "0")
        self.assertFalse(store.refresh_backtest_cache(now + 60.0, async_mode=True))
        # После BACKTEST_REFRESH_MIN_SEC запускает пересчёт
        self.assertTrue(store.refresh_backtest_cache(now + pc.BACKTEST_REFRESH_MIN_SEC + 10.0, async_mode=True))
        deadline = time.time() + 5.0
        while time.time() < deadline:
            with pc._BT_BG_LOCK:
                running = key in pc._BT_BG_RUNNING
            if not running:
                break
            time.sleep(0.05)
        with store._connect(readonly=True) as conn:
            row2 = conn.execute("select resolved_n from backtest_cache where id = 1").fetchone()
        self.assertEqual(int(row2["resolved_n"]), 7)

    def test_account_4_secret_is_masked(self) -> None:
        from app.live_clob import _safe_text
        from app.trading import _safe

        saved = os.environ.get("POLYMARKET_PRIVATE_KEY_4")
        fake_secret = "0xdeadbeefcafebabe1234567890abcdef"
        os.environ["POLYMARKET_PRIVATE_KEY_4"] = fake_secret
        try:
            self.assertNotIn(fake_secret, _safe(f"auth failed for {fake_secret}"))
            self.assertNotIn(fake_secret, _safe_text(f"err: {fake_secret}"))
            self.assertIn("***", _safe(f"auth failed for {fake_secret}"))
        finally:
            if saved is None:
                os.environ.pop("POLYMARKET_PRIVATE_KEY_4", None)
            else:
                os.environ["POLYMARKET_PRIVATE_KEY_4"] = saved

    def test_record_batch_picks_max_edge_market_per_matchup_like_live(self) -> None:
        """При нескольких рынках на один pin_matchup_id бумага выбирает рынок с максимальным edge, как реал."""
        from app import pinnacle_clv as pc

        store = pc.ClvStore(self.tmp / "pinnacle_clv_sort.sqlite")
        base_ts = 1_700_000_000.0
        # Рынок 1 (идёт первым в батче): меньший edge (+0.033)
        m1_pre = {
            "condition_id": "cid_smaller_edge", "market_id": "mk1", "sport": "soccer", "league": "Liga",
            "market_type": "soccer_win", "period": 0, "line": None, "title": "Will Team A win?",
            "o0": "Yes", "o1": "No", "t0": "TA0", "t1": "TA1", "pin_matchup_id": 77777,
            "start_ts": int(base_ts + 7200), "liq": 50000.0,
            "pin_p0": 0.073, "pin_p1": 0.927, "pin_vig": 0.06,
            "bid0": 0.13, "ask0": 0.14, "bid1": 0.86, "ask1": 0.89,
            "edge0_ask": -0.067, "edge1_ask": 0.037,
        }
        # Рынок 2 (идёт вторым в батче): больший edge (+0.066)
        m2_pre = {
            "condition_id": "cid_larger_edge", "market_id": "mk2", "sport": "soccer", "league": "Liga",
            "market_type": "soccer_win", "period": 0, "line": None, "title": "Will Team B win?",
            "o0": "Yes", "o1": "No", "t0": "TB0", "t1": "TB1", "pin_matchup_id": 77777,
            "start_ts": int(base_ts + 7200), "liq": 50000.0,
            "pin_p0": 0.797, "pin_p1": 0.203, "pin_vig": 0.06,
            "bid0": 0.68, "ask0": 0.69, "bid1": 0.31, "ask1": 0.32,
            "edge0_ask": 0.107, "edge1_ask": -0.117,
        }
        store.record_batch([m1_pre, m2_pre], base_ts)

        m1_post = dict(
            m1_pre,
            pin_p0=0.173, pin_p1=0.827,
            edge0_ask=0.033, edge1_ask=-0.063,
        )
        m2_post = dict(
            m2_pre,
            pin_p0=0.614, pin_p1=0.386,
            edge0_ask=-0.076, edge1_ask=0.066,
        )
        # Подаём m1 первым, m2 вторым — бумага должна выбрать m2 (edge1_ask=0.066 > edge0_ask=0.033)
        store.record_batch([m1_post, m2_post], base_ts + 120.0)
        with store._connect(readonly=True) as conn:
            bets = [dict(r) for r in conn.execute("select condition_id, pick, side_idx from paper_bets").fetchall()]
        self.assertEqual(len(bets), 1)
        self.assertEqual(bets[0]["condition_id"], "cid_larger_edge")
        self.assertEqual(bets[0]["pick"], "No")
        self.assertEqual(bets[0]["side_idx"], 1)


if __name__ == "__main__":
    unittest.main()
