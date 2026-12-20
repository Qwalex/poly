"""Реальный погодный ансамбль (Счёт 3): лимитки, филлы, отмена, стоп, резолв."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import weather_engine as we
from app import weather_live as wl
from app.live_clob import keep_open_despite_missing


class MockExecutor:
    def __init__(self, balance: float = 40.0) -> None:
        self.balance = balance
        self.seq = 0
        self.open_orders: dict[str, dict] = {}
        self.cancelled: list[str] = []
        self.cancel_all_calls = 0
        self.fills_to_return: list[dict] = []
        self.fak_sells: list[dict] = []
        self.matched: dict[str, dict] = {}
        self.unknown_orders: set[str] = set()
        self.keep_open = False

    def balance_now(self) -> dict:
        return {"ok": True, "balance": self.balance, "allowance": 1_000_000.0, "message": "ok"}

    def place_limit_buy(self, token_id: str, price: float, shares: float) -> dict:
        self.seq += 1
        oid = f"0xord{self.seq}"
        self.open_orders[oid] = {"token_id": token_id, "price": price, "shares": shares}
        return {"ok": True, "status": "live", "order_id": oid, "reason": ""}

    def cancel_order(self, order_id: str) -> dict:
        self.cancelled.append(order_id)
        self.open_orders.pop(order_id, None)
        return {"ok": True, "reason": ""}

    def cancel_all(self) -> dict:
        self.cancel_all_calls += 1
        self.open_orders.clear()
        return {"ok": True, "reason": ""}

    def confirm_cancelled(self, order_ids: list[str]) -> set[str]:
        ids = [str(x).strip() for x in order_ids if str(x).strip()]
        if self.keep_open:
            return {oid.lower() for oid in ids}
        for oid in ids:
            self.cancel_order(oid)
        return set()

    def fetch_open_order_ids(self) -> set[str]:
        return {k.lower() for k in self.open_orders}

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        wanted = {x.lower() for x in order_ids}
        return [f for f in self.fills_to_return if str(f.get("order_id") or "").lower() in wanted]

    def fetch_order_matched(self, order_id: str) -> dict | None:
        oid = str(order_id or "").strip().lower()
        if oid in self.unknown_orders:
            return None
        extra = self.matched.get(oid) or {}
        return {
            "order_id": oid,
            "shares": float(extra.get("shares") or 0.0),
            "price": float(extra.get("price") or 0.0),
            "token_id": str(extra.get("token_id") or ""),
            "status": str(extra.get("status") or ""),
        }

    def market_sell_fak(self, token_id: str, shares: float, min_px: float) -> dict:
        self.seq += 1
        oid = f"0xfaks{self.seq}"
        sold = float(shares)
        cap = getattr(self, "sell_fill_shares", None)
        if cap is not None:
            sold = min(sold, float(cap))
        proceeds = round(sold * min_px, 4)
        self.balance += proceeds
        self.fak_sells.append({"token_id": token_id, "shares": sold, "min_px": min_px, "order_id": oid})
        return {
            "ok": True, "status": "filled", "order_id": oid, "proceeds_usd": proceeds,
            "shares": sold, "fill_price": min_px, "reason": "",
        }


class TestWeatherLiveBook(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.ex = MockExecutor()
        self.saved_ping = wl._ping
        self.sent: list[str] = []
        wl._ping = self.sent.append
        self.book = wl.WeatherLiveBook(self.tmp / "weather_live.sqlite", executor=self.ex)
        self.book.refresh_wallet()
        self.now = time.mktime((2026, 12, 11, 10, 0, 0, 0, 0, 0)) - time.timezone
        self.rows = [self.make_row()]
        self.snap_ts = self.now

    def tearDown(self) -> None:
        wl._ping = self.saved_ping

    def make_row(self, **over) -> dict:
        row = {
            "condition_id": "wc1", "event_key": "london:2026-12-11", "city": "London", "city_key": "london",
            "target_date": "2026-12-11", "unit": "C", "bucket_label": "12°C",
            "title": "London 12°C Dec 11?", "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0,
            "outcome": None, "ts": self.now, "p_ens_yes": 0.65, "ens_mean": 12.0, "ens_std": 0.8,
            "ens_n": 120, "metar_max": None, "yes_bid": 0.54, "yes_ask": 0.57,
            "no_bid": 0.43, "no_ask": 0.46, "edge_yes": 0.08, "edge_no": -0.11,
        }
        row.update(over)
        return row

    def hour_left_now(self) -> float:
        # Внутри суток target_date всегда > 3 ч до конца локального дня
        return 12.0

    def test_disabled_by_default_and_uses_account_3(self) -> None:
        self.assertFalse(self.book.is_enabled())
        self.assertEqual(wl.ENV_SUFFIX, "_3")
        self.assertNotEqual(wl.db_path().name, we.db_path().name)
        self.assertEqual(self.book.summary()["totalPnl"], 0.0)
        self.assertEqual(self.book.summary()["closedCount"], 0)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(self.ex.open_orders, {})

    def test_enabled_places_maker_limit(self) -> None:
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 1)
        self.assertEqual(len(self.ex.open_orders), 1)
        oid, order = next(iter(self.ex.open_orders.items()))
        self.assertEqual(order["token_id"], "ty1")
        self.assertAlmostEqual(order["price"], 0.54)
        self.assertGreaterEqual(order["shares"], we.MIN_SHARES)
        db = self.book.summary()["openOrders"][0]
        self.assertEqual(db["side"], "Yes")
        self.assertEqual(db["order_id"], oid)
        self.assertAlmostEqual(db["limit_px"], 0.54)

    def test_one_clob_fill_is_booked_once(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "ty1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.ex.matched[oid.lower()] = {"shares": shares, "price": 0.54, "token_id": "ty1", "status": "MATCHED"}
        self.book.sync_orders_and_fills()
        open_rows = self.book.summary()["open"]
        self.assertEqual(len(open_rows), 1)
        self.assertAlmostEqual(float(open_rows[0]["shares"]), shares, places=2)
        self.assertAlmostEqual(float(open_rows[0]["stake"]), shares * 0.54, places=2)
        # Повторный синк не добавляет шары повторно.
        self.book._match_checked.clear()
        self.book.sync_orders_and_fills()
        open_rows = self.book.summary()["open"]
        self.assertEqual(len(open_rows), 1)
        self.assertAlmostEqual(float(open_rows[0]["shares"]), shares, places=2)

    def test_cancel_when_model_moves_away(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        # p_side Yes = 0.50 < limit 0.54 + 0.04 => отмена
        self.rows[0] = self.make_row(p_ens_yes=0.50, yes_bid=0.44, yes_ask=0.47)
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertGreaterEqual(res["cancelled"], 1)
        self.assertIn(oid, self.ex.cancelled)
        self.assertEqual(self.book.summary()["openOrders"], [])

    def test_model_stop_sells_in_bid(self) -> None:
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "ty1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        # разворот ансамбля: 0.65 -> 0.30, bid 0.40 <= 0.30? условие p_now <= bid - 0.04 => 0.30 <= 0.36 => стоп
        self.rows[0] = self.make_row(p_ens_yes=0.30, yes_bid=0.40, yes_ask=0.42, edge_yes=-0.12, edge_no=0.18)
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(len(self.ex.fak_sells), 1)
        self.assertEqual(self.ex.fak_sells[0]["token_id"], "ty1")
        s = self.book.summary()
        self.assertEqual(s["open"], [])
        self.assertEqual(s["closedCount"], 1)
        self.assertEqual(s["closed"][0]["close_reason"], "model_stop")

    def test_partial_stop_keeps_unsold_shares(self) -> None:
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "ty1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.sell_fill_shares = 2.0
        self.rows[0] = self.make_row(p_ens_yes=0.30, yes_bid=0.40, yes_ask=0.42, edge_yes=-0.12, edge_no=0.18)
        self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        open_rows = self.book.summary()["open"]
        self.assertEqual(len(open_rows), 1)
        self.assertAlmostEqual(float(open_rows[0]["shares"]), float(order["shares"]) - 2.0, places=2)
        closed = self.book.summary()["closed"]
        self.assertEqual(len(closed), 1)
        self.assertAlmostEqual(float(closed[0]["shares"]), 2.0, places=2)

    def test_resolution_settles_position(self) -> None:
        source = self.tmp / "weather.sqlite"
        store = we.WeatherStore(source)
        sample = {
            "condition_id": "wc1", "event_key": "london:2026-12-11", "city": "London", "city_key": "london",
            "target_date": "2026-12-11", "unit": "C", "bucket_label": "12°C",
            "title": "London 12°C Dec 11?", "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0,
            "hours_left": 24.0, "p_ens_yes": 0.65, "ens_mean": 12.0, "ens_std": 0.8, "ens_n": 120,
            "metar_max": None, "yes_bid": 0.54, "yes_ask": 0.57, "no_bid": 0.43, "no_ask": 0.46,
            "edge_yes": 0.08, "edge_no": -0.11,
        }
        store.process_cycle([sample], self.now)
        store.set_outcome("wc1", "Yes")
        book = wl.WeatherLiveBook(self.tmp / "weather_live.sqlite", executor=self.ex, source_path=source)
        book.set_enabled(True)
        book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "ty1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        book.sync_orders_and_fills()
        n = book.settle_open_positions(self.now + 60)
        self.assertEqual(n, 1)
        s = book.summary()
        self.assertEqual(s["open"], [])
        self.assertEqual(s["wins"], 1)
        self.assertEqual(s["closed"][0]["close_reason"], "resolved_win")
        expected = float(order["shares"]) * (1.0 - 0.54)
        self.assertAlmostEqual(float(s["closed"][0]["pnl"]), expected, places=2)

    def test_empty_book_after_restart_keeps_live_limit(self) -> None:
        self.assertTrue(keep_open_despite_missing({"status": "LIVE", "shares": 0}, 0, 5))
        self.assertTrue(keep_open_despite_missing(None, 0, 5))
        self.assertFalse(keep_open_despite_missing({"status": "CANCELED", "shares": 0}, 0, 5))

        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        order = self.book.summary()["openOrders"][0]
        restarted = MockExecutor()
        book2 = wl.WeatherLiveBook(self.book.path, executor=restarted)
        restarted.matched[order["order_id"].lower()] = {
            "shares": 0.0, "price": float(order["limit_px"]),
            "token_id": "ty1", "status": "LIVE",
        }
        book2.sync_orders_and_fills()
        self.assertEqual(len(book2.summary()["openOrders"]), 1)
        # Новая лимитка на тот же рынок не ставится.
        book2.apply_snapshot_cycle(self.rows, self.now + 10)
        self.assertEqual(len(book2.summary()["openOrders"]), 1)

    def test_hours_left_uses_local_day(self) -> None:
        from app.weather_live import row_hours_left
        # 10:00 UTC 11 декабря в Лондоне (=10:00) -> до 23:59 осталось ~13.98 ч
        hl = row_hours_left({"city_key": "london", "target_date": "2026-12-11"}, self.now)
        self.assertGreater(hl, 13.5)
        self.assertLess(hl, 14.5)

    def test_repeat_cycle_keeps_single_order(self) -> None:
        self.book.set_enabled(True)
        first = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(first["placed"], 1)
        second = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(second["placed"], 0)
        self.assertEqual(len(self.ex.open_orders), 1)
        self.assertEqual(len(self.book.summary()["openOrders"]), 1)

    def test_first_enable_starts_stats_from_now(self) -> None:
        # Старт до включения — время создания базы; включение переносит старт на «сейчас»,
        # а после первых записей кривой повторное включение старт не двигает.
        old_start = self.book.summary()["startedAt"]
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set started_at = '2020-01-01T00:00:00+00:00' where id = 1")
            conn.execute("update equity set observed_at = '2020-01-01T00:00:00+00:00'")
        out = self.book.set_enabled(True)
        self.assertNotEqual(out["startedAt"], "2020-01-01T00:00:00+00:00")
        self.assertEqual(out["closedCount"], 0)
        self.assertEqual(out["totalPnl"], 0.0)
        self.book.record_equity()
        before = self.book.summary()["startedAt"]
        self.book.set_enabled(False)
        after = self.book.set_enabled(True)["startedAt"]
        self.assertEqual(after, before)

    def test_pause_cancels_all(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(len(self.book.summary()["openOrders"]), 1)
        out = self.book.set_enabled(False)
        self.assertFalse(out["enabled"])
        self.assertEqual(out["cancelled"], 1)
        self.assertEqual(self.book.summary()["openOrders"], [])
        # На паузе новый ордер не ставится.
        self.book.apply_snapshot_cycle(self.rows, self.now + 10)
        self.assertEqual(self.book.summary()["openOrders"], [])


if __name__ == "__main__":
    unittest.main()
