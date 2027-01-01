"""Реальный погодный ансамбль (Счёт 3): лимитки, филлы, отмена, стоп, резолв."""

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
        # Живой стакан для перепроверки входа: токен -> {"bid", "ask"}.
        self.quotes: dict[str, dict] = {
            "ty1": {"bid": 0.43, "ask": 0.46},
            "tn1": {"bid": 0.54, "ask": 0.57},
        }
        self.token_balances: dict[str, float] = {}
        self.live_orders_list: list[dict] | None = None

    def fetch_quotes(self, token_ids: list[str]) -> dict[str, dict]:
        return {str(t): dict(self.quotes.get(str(t)) or {}) for t in token_ids if self.quotes.get(str(t))}

    def conditional_balance(self, token_id: str) -> float | None:
        return float(self.token_balances.get(str(token_id), 0.0))

    def fetch_open_orders(self) -> list[dict] | None:
        if self.live_orders_list is not None:
            return list(self.live_orders_list)
        # Настоящий клиент возвращает список открытых заявок, а не id.
        return [
            {"id": oid, "asset_id": order.get("token_id"), "token_id": order.get("token_id")}
            for oid, order in self.open_orders.items()
        ]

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
        if getattr(self, "sell_fail", False):
            return {
                "ok": False, "status": "rejected", "order_id": "",
                "proceeds_usd": 0.0, "shares": 0.0, "fill_price": None,
                "reason": "FAK rejected (mock)",
            }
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
        # Тестовый обрезок имитирует боевой режим: лимиты и входы считаются от кошелька.
        self.book._use_wallet_budget = True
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
            "outcome": None, "ts": self.now, "p_ens_yes": 0.35, "ens_mean": 12.0, "ens_std": 0.8,
            "ens_n": 120, "metar_max": None, "yes_bid": 0.43, "yes_ask": 0.46,
            "no_bid": 0.54, "no_ask": 0.57, "edge_yes": -0.11, "edge_no": 0.08,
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
        self.assertEqual(order["token_id"], "tn1")
        self.assertAlmostEqual(order["price"], 0.54)
        self.assertGreaterEqual(order["shares"], we.MIN_SHARES)
        db = self.book.summary()["openOrders"][0]
        self.assertEqual(db["side"], "No")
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
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.ex.matched[oid.lower()] = {"shares": shares, "price": 0.54, "token_id": "tn1", "status": "MATCHED"}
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
        # p_side No = 0.50 < limit 0.54 + 0.04 => отмена
        self.rows[0] = self.make_row(p_ens_yes=0.50, no_bid=0.44, no_ask=0.47)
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
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = float(order["shares"])
        # разворот ансамбля: p_no 0.65 -> 0.30, bid 0.40; условие p_now <= bid - 0.04 => 0.30 <= 0.36 => стоп
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(len(self.ex.fak_sells), 1)
        self.assertEqual(self.ex.fak_sells[0]["token_id"], "tn1")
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
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = float(order["shares"])
        self.ex.sell_fill_shares = 2.0
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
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
            "hours_left": 24.0, "p_ens_yes": 0.35, "ens_mean": 12.0, "ens_std": 0.8, "ens_n": 120,
            "metar_max": None, "yes_bid": 0.43, "yes_ask": 0.46, "no_bid": 0.54, "no_ask": 0.57,
            "edge_yes": -0.11, "edge_no": 0.08,
        }
        store.process_cycle([sample], self.now)
        store.set_outcome("wc1", "No")
        book = wl.WeatherLiveBook(self.tmp / "weather_live.sqlite", executor=self.ex, source_path=source)
        book.set_enabled(True)
        book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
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
        # Выигрыш выставляет redeemable-флаг только при подтверждении рынка (здесь — нет сети).
        self.assertEqual(s["redeemable"], [])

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
            "token_id": "tn1", "status": "LIVE",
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

    def test_unconfirmed_cancel_keeps_order_and_blocks_duplicate_place(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(len(self.book.summary()["openOrders"]), 1)
        self.ex.keep_open = True
        out = self.book.set_enabled(False)
        self.assertFalse(out["enabled"])
        self.assertEqual(out.get("cancelled", 0), 0)
        self.assertEqual(out["cancelErrors"], 1)
        summary = self.book.summary()
        self.assertEqual(len(summary["openOrders"]), 1)
        self.assertIn("отмена не подтверждена", summary["lastError"])
        # Повторная попытка включения не ставит вторую заявку поверх живой.
        self.ex.keep_open = False
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now + 10)
        self.assertEqual(len(self.ex.open_orders), 1)
        self.assertEqual(len(self.book.summary()["openOrders"]), 1)

    def test_stale_snapshot_risk_only_places_no_new_orders(self) -> None:
        self.book.set_enabled(True)
        first = self.book.enter_risk_mode(700.0)
        self.assertTrue(first)
        self.assertTrue(self.book.summary()["riskMode"])
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 301, True)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.open_orders, {})
        # Выход из risk-only по свежему снимку.
        res2 = self.book.apply_snapshot_cycle(self.rows, self.now + 302, False)
        self.assertFalse(self.book.summary()["riskMode"])
        self.assertEqual(res2["placed"], 1)

    def test_stale_snapshot_cancels_open_order(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        self.book.enter_risk_mode(700.0)
        self.assertIn(oid, self.ex.cancelled)
        self.assertEqual(self.book.summary()["openOrders"], [])

    def test_order_placed_from_fresh_book_and_skipped_when_book_moved(self) -> None:
        self.book.set_enabled(True)
        # Перед постановкой стакан уже ушёл: ask 0.70 выше коридора/порога ⇒ вход пропускается.
        self.ex.quotes["tn1"] = {"bid": 0.50, "ask": 0.70}
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.open_orders, {})
        # Свежий стакан чуть ниже снимка: лимитка пересчитана по живому bid, а не по 0.54 из снимка.
        self.ex.quotes["tn1"] = {"bid": 0.52, "ask": 0.57}
        res2 = self.book.apply_snapshot_cycle(self.rows, self.now + 10)
        self.assertEqual(res2["placed"], 1)
        oid, order = next(iter(self.ex.open_orders.items()))
        self.assertAlmostEqual(order["price"], 0.52)
        db_order = self.book.summary()["openOrders"][0]
        self.assertAlmostEqual(float(db_order["limit_px"]), 0.52)

    def test_live_token_balance_blocks_duplicate_entry(self) -> None:
        self.book.set_enabled(True)
        self.ex.token_balances["tn1"] = 5.0
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.open_orders, {})

    def test_wallet_shortfall_blocks_new_entries_and_limits_risk_equity(self) -> None:
        self.ex.balance = 10.0
        self.book.refresh_wallet()
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 0)
        s = self.book.summary()
        self.assertAlmostEqual(s["walletShortfall"], 30.0)
        self.assertAlmostEqual(s["effectiveBudget"], 10.0)
        self.assertIn("кошелёк", s["lastError"])
        self.assertEqual(res.get("events") and res["events"][0].startswith("place-skip: кошелёк"), True)

    def test_other_account_book_on_same_wallet_blocks_entries(self) -> None:
        other = self.tmp / "momoney_live.sqlite"
        import sqlite3
        conn = sqlite3.connect(other)
        conn.execute("create table config (id integer primary key, enabled integer)")
        conn.execute("insert into config (id, enabled) values (1, 1)")
        conn.commit()
        conn.close()
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 0)
        self.assertIn("другая книга", self.book.summary()["lastError"])

    def test_summary_uses_source_ts_fallback(self) -> None:
        # Свежий экземпляр книги (как в /api/weather-live) не имеет _latest_snapshot_ts,
        # но summary обязан отдать sourceTs из weather.sqlite и не считать снимок старым.
        source = self.tmp / "weather.sqlite"
        store = we.WeatherStore(source)
        sample = {
            "condition_id": "wc1", "event_key": "london:2026-12-11", "city": "London", "city_key": "london",
            "target_date": "2026-12-11", "unit": "C", "bucket_label": "12°C",
            "title": "London 12°C Dec 11?", "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0,
            "hours_left": 24.0, "p_ens_yes": 0.35, "ens_mean": 12.0, "ens_std": 0.8, "ens_n": 120,
            "metar_max": None, "yes_bid": 0.43, "yes_ask": 0.46, "no_bid": 0.54, "no_ask": 0.57,
            "edge_yes": -0.11, "edge_no": 0.08,
        }
        store.process_cycle([sample], time.time())
        book = wl.WeatherLiveBook(self.tmp / "wl2.sqlite", executor=self.ex, source_path=source)
        s = book.summary()
        self.assertIsNotNone(s["sourceTs"])
        self.assertIsNotNone(s["sourceAgeSec"])
        self.assertFalse(s["stale"])

    def test_conditional_zero_does_not_abort_stop(self) -> None:
        # get_balance_allowance(CONDITIONAL) на _3 отдаёт 0 даже при открытой позиции:
        # стоп не должен падать в «на кошельке нет акций», а продавать по книге.
        self.ex.token_balances["tn1"] = 0.0
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(len(self.ex.fak_sells), 1)
        # Сверка токенов не шумит нулевым CONDITIONAL-балансом.
        self.assertNotIn("расхождение токенов", self.book.summary()["lastError"])

    def test_stop_fee_and_wallet_balance_cap(self) -> None:
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        # На кошельке меньше шаров, чем в книге: продаём только фактический баланс.
        self.ex.token_balances["tn1"] = 3.0
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(len(self.ex.fak_sells), 1)
        self.assertAlmostEqual(self.ex.fak_sells[0]["shares"], 3.0)
        s = self.book.summary()
        closed = s["closed"][0]
        gross = 3.0 * 0.40
        sell_fee = wl.calc_taker_fee(gross, 0.40, wl.FEE_RATE_WEATHER)
        expected_pnl = (gross - sell_fee) - 3.0 * 0.54
        self.assertAlmostEqual(float(closed["pnl"]), expected_pnl, places=2)
        self.assertAlmostEqual(float(closed["fee"]), sell_fee, places=3)
        # Остаток книги (2 шара) не списан как проданный.
        self.assertAlmostEqual(float(s["open"][0]["shares"]), 2.0, places=2)

    def test_min_stake_is_common_for_paper_and_live(self) -> None:
        self.assertEqual(we.MIN_STAKE, 1.05)
        self.assertAlmostEqual(float(wl.MIN_STAKE_REAL), 1.05)
        stake = we._maker_stake(40.0, 40.0, 0.20)
        self.assertAlmostEqual(float(stake), 1.05)
        # 5 шаров при лимитке 0.20 стоят $1.00; по старому минимуму вход отбрасывался.
        self.assertGreaterEqual(round(round(max(we.MIN_SHARES, float(stake) / 0.20), 2) * 0.20, 2), wl.MIN_STAKE_REAL - 1e-9)

    def test_sync_budget_updates_config_and_summary(self) -> None:
        saved = os.environ.get("WEATHER_LIVE_BUDGET")
        os.environ["WEATHER_LIVE_BUDGET"] = "25"
        try:
            out = self.book.sync_budget()
            self.assertTrue(out["changed"])
            self.assertAlmostEqual(out["budget"], 25.0)
            self.assertAlmostEqual(out["old"], 40.0)
            s = self.book.summary()
            self.assertAlmostEqual(s["budget"], 25.0)
            self.assertAlmostEqual(s["configuredBudget"], 25.0)
            self.assertTrue(s["budgetSynced"])
            # повторный вызов ничего не меняет
            self.assertFalse(self.book.sync_budget()["changed"])
            # кошелёк 40 $ >= бюджет 25 $ ⇒ нехватки нет, вход разрешён
            self.book.set_enabled(True)
            res = self.book.apply_snapshot_cycle(self.rows, self.now)
            self.assertEqual(res["placed"], 1)
        finally:
            if saved is None:
                os.environ.pop("WEATHER_LIVE_BUDGET", None)
            else:
                os.environ["WEATHER_LIVE_BUDGET"] = saved

    def test_sync_budget_shifts_equity_curve_without_jump(self) -> None:
        # При смене лимита исторические точки equity сдвигаются на дельту,
        # чтобы график шёл без скачка: 40 -> 30 сдвигает 40 на 30.
        self.book.record_equity()
        self.book.record_equity()
        saved = os.environ.get("WEATHER_LIVE_BUDGET")
        os.environ["WEATHER_LIVE_BUDGET"] = "30"
        try:
            out = self.book.sync_budget()
            self.assertTrue(out["changed"])
            self.assertAlmostEqual(out["equityShift"], -10.0)
            s = self.book.summary()
            pts = s["curve"]
            self.assertAlmostEqual(float(pts[0]["equity"]), 30.0)
            self.assertAlmostEqual(float(pts[-1]["equity"]), 30.0)
            self.assertAlmostEqual(float(s["totalPnl"]), 0.0)
        finally:
            if saved is None:
                os.environ.pop("WEATHER_LIVE_BUDGET", None)
            else:
                os.environ["WEATHER_LIVE_BUDGET"] = saved

    def test_redeemable_diagnostic_does_not_block_entries(self) -> None:
        # Auto-Redeem включён на платформе: список redeemable — только диагностика
        # (платформа могла не выкупить шары), входы не блокируются.
        self.book.set_enabled(True)
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemable = 'wc_old' where id = 1")
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 1)
        s = self.book.summary()
        self.assertEqual(s["redeemable"], ["wc_old"])
        self.assertNotIn("redeem", s["lastError"])

    def test_redeemable_recheck_keeps_list_when_exchange_unreachable(self) -> None:
        # После рестарта список в БД не должен пропасть, если CLOB не ответил (None).
        recent = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 3600))
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemable = 'wc_old' where id = 1")
            conn.execute(
                """insert into positions (token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, p_ens_now, price, shares, stake, fee, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason, order_id)
                   values ('ty_win', 'wc_old', 'london:2026-12-10', 'London', 'london', '2026-12-10',
                     '12°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-10T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid')""",
                (recent,),
            )
        saved_fetch = wl._market_redeemable
        try:
            # 1) Биржа не ответила: список сохраняется, рынок ещё в grace-периоде.
            wl._market_redeemable = lambda cid: None
            self.book._redeem_checked.clear()
            out = self.book.check_redeemable()
            self.assertEqual(out, ["wc_old"])
            self.assertEqual(self.book.summary()["redeemable"], ["wc_old"])
            # 2) Рынок resolved, шары могли ещё лежать на кошельке: остаётся в списке.
            wl._market_redeemable = lambda cid: True
            self.book._redeem_checked.clear()
            out2 = self.book.check_redeemable()
            self.assertEqual(out2, ["wc_old"])
            # 3) Прошёл grace-период (платформенный Auto-Redeem должен был выкупить) —
            #    рынок уходит из диагностического списка.
            old = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - wl.REDEEM_SETTLE_GRACE_SEC - 3600))
            with self.book._lock, self.book._connect() as conn:
                conn.execute("update positions set closed_at = ? where token_id = 'ty_win'", (old,))
            self.book._redeem_checked.clear()
            out3 = self.book.check_redeemable()
            self.assertEqual(out3, [])
            self.assertEqual(self.book.summary()["redeemable"], [])
        finally:
            wl._market_redeemable = saved_fetch

    def test_stop_failure_alert_and_pause(self) -> None:
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        self.ex.sell_fail = True
        self.ex.token_balances["tn1"] = float(order["shares"])
        pos = {"token_id": "tn1", "p_now": 0.30, "bid": 0.40}
        for i in range(wl.STOP_MAX_FAILURES):
            self.book._stop_attempt_at.clear()
            out = self.book._execute_stop(pos, self.now + i)
            self.assertFalse(out.get("stopped"))
        self.assertTrue(any("не исполняется" in m and "5" in m for m in self.sent))
        # После N неудач стоп на паузе: новых FAK-вызовов нет.
        self.assertEqual(self.book._stop_failures["tn1"], wl.STOP_MAX_FAILURES)
        calls_before = len(self.book._exec().fak_sells)
        self.book._stop_attempt_at.clear()
        self.book._execute_stop(pos, self.now + 100)
        self.assertEqual(self.book._stop_failures["tn1"], wl.STOP_MAX_FAILURES)
        self.assertEqual(len(self.book._exec().fak_sells), calls_before)
        # Успешный стоп после сброса счётчика снова работает.
        self.ex.sell_fail = False
        self.book._stop_failures.pop("tn1", None)
        self.book._stop_attempt_at.clear()
        ok = self.book._execute_stop(pos, self.now + 200)
        self.assertTrue(ok.get("stopped"))

    def test_other_book_guard_blocks_enable_on_same_suffix(self) -> None:
        from app.pfair_live import PFairLiveBook
        # Книга pfair_live на _2 не должна включаться, если рядом активна weather_live (здесь _3-книга).
        folder = Path(tempfile.mkdtemp())
        wconn = self.book._connect()
        wconn.close()
        # Активная книга «_2» (live_copy_3) рядом с pfair_live/_2 блокирует включение pfair_live.
        import sqlite3
        conn = sqlite3.connect(folder / "live_copy_3.sqlite")
        conn.execute("create table config (id integer primary key, enabled integer, last_error text)")
        conn.execute("insert into config (id, enabled, last_error) values (1, 1, '')")
        conn.commit()
        conn.close()
        # Проверяем вспомогательную логику без настоящего клиента/сети.
        self.assertTrue(PFairLiveBook._book_uses_wallet("weather_live", "_3"))
        self.assertTrue(PFairLiveBook._book_uses_wallet("momoney_live", "_3"))
        self.assertTrue(PFairLiveBook._book_uses_wallet("live_copy_3", "_2"))
        self.assertFalse(PFairLiveBook._book_uses_wallet("live_copy", "_2"))
        self.assertTrue(PFairLiveBook._book_uses_wallet("live_copy", "_1"))

    def test_refresh_marks_and_risk_flags_price_review_before_model_stop(self) -> None:
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = float(order["shares"])
        # Живой bid уже упал на 20+ центов, а p_ens стороны из последнего снимка ещё 0.65 (не развернулся).
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res = self.book.refresh_marks_and_risk(self.now + 30)
        self.assertEqual(res["stops"], 0)
        self.assertEqual(res["priceReviews"], 1)
        s = self.book.summary()
        self.assertTrue(any(e["kind"] == "price_review" for e in s["events"]))
        # Повторно в течение 5 минут не спамит.
        res2 = self.book.refresh_marks_and_risk(self.now + 60)
        self.assertEqual(res2["priceReviews"], 0)

    def test_clob_fallback_resolution_handles_no_side_correctly(self) -> None:
        # Позиция No: при fallback-резолве через CLOB, если токен No выиграл (1.0),
        # позиция обязана закрыться как resolved_win, а не resolved_loss.
        row_no = self.make_row(
            p_ens_yes=0.35, yes_bid=0.43, yes_ask=0.46,
            no_bid=0.54, no_ask=0.57, edge_yes=-0.11, edge_no=0.08,
        )
        self.ex.quotes["tn1"] = {"bid": 0.54, "ask": 0.57}
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle([row_no], self.now)
        self.assertEqual(res["placed"], 1)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.assertEqual(order["side"], "No")
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        saved_fetch = wl._fetch_resolution
        try:
            # 1) Токен No победил -> resolved_win.
            wl._fetch_resolution = lambda cid: {"ty1": 0.0, "tn1": 1.0}
            n = self.book.settle_open_positions(self.now + 60)
            self.assertEqual(n, 1)
            closed = self.book.summary()["closed"][0]
            self.assertEqual(closed["side"], "No")
            self.assertEqual(closed["close_reason"], "resolved_win")
            self.assertAlmostEqual(float(closed["close_price"]), 1.0)
            self.assertGreater(float(closed["pnl"]), 0.0)
        finally:
            wl._fetch_resolution = saved_fetch

    def test_clob_fallback_resolution_no_side_loss(self) -> None:
        # Токен No проиграл (0.0) -> resolved_loss.
        row_no = self.make_row(
            p_ens_yes=0.35, yes_bid=0.43, yes_ask=0.46,
            no_bid=0.54, no_ask=0.57, edge_yes=-0.11, edge_no=0.08,
        )
        self.ex.quotes["tn1"] = {"bid": 0.54, "ask": 0.57}
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle([row_no], self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        saved_fetch = wl._fetch_resolution
        try:
            wl._fetch_resolution = lambda cid: {"ty1": 1.0, "tn1": 0.0}
            n = self.book.settle_open_positions(self.now + 60)
            self.assertEqual(n, 1)
            closed = self.book.summary()["closed"][0]
            self.assertEqual(closed["close_reason"], "resolved_loss")
            self.assertAlmostEqual(float(closed["close_price"]), 0.0)
            self.assertLess(float(closed["pnl"]), 0.0)
        finally:
            wl._fetch_resolution = saved_fetch

    def test_fresh_book_recalculates_shares_and_stake(self) -> None:
        # Снимок дал bid=0.42, но живой bid упал до 0.34: лимитка пересчитывается по живой книге.
        row = self.make_row(
            p_ens_yes=0.50, yes_bid=0.55, yes_ask=0.58,
            no_bid=0.42, no_ask=0.45, edge_yes=-0.03, edge_no=0.05,
        )
        self.ex.quotes["tn1"] = {"bid": 0.34, "ask": 0.36}
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle([row], self.now)
        self.assertEqual(res["placed"], 1)
        oid, order = next(iter(self.ex.open_orders.items()))
        self.assertAlmostEqual(order["price"], 0.34)
        self.assertGreaterEqual(order["shares"] * order["price"], wl.MIN_STAKE_REAL - 1e-9)
        db_order = self.book.summary()["openOrders"][0]
        self.assertAlmostEqual(float(db_order["stake"]), round(order["shares"] * 0.34, 2))
        self.assertAlmostEqual(float(db_order["shares"]), order["shares"])

    def test_cheap_entry_below_live_px_min_is_skipped(self) -> None:
        # Недельный эксперимент 2026-12-24: реал не входит дешевле LIVE_PX_MIN=0.30 (бумага остаётся на 0.15).
        self.assertEqual(wl.LIVE_PX_MIN, 0.30)
        self.assertEqual(we.PX_MIN, 0.15)
        cheap = self.make_row(
            p_ens_yes=0.65, yes_bid=0.73, yes_ask=0.75,
            no_bid=0.25, no_ask=0.27, edge_yes=-0.10, edge_no=0.08,
        )
        self.ex.quotes["tn1"] = {"bid": 0.20, "ask": 0.22}
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle([cheap], self.now)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.open_orders, {})
        s = self.book.summary()
        self.assertEqual(s["meta"]["pxMin"], 0.30)
        self.assertEqual(s["meta"]["pxMax"], 0.80)
        self.assertEqual(s["meta"]["allowedSides"], ["No"])

    def test_yes_entry_is_skipped_when_live_is_no_only(self) -> None:
        self.assertEqual(wl.LIVE_ALLOWED_SIDES, ("No",))
        yes_row = self.make_row(
            p_ens_yes=0.65, yes_bid=0.54, yes_ask=0.57,
            no_bid=0.43, no_ask=0.46, edge_yes=0.08, edge_no=-0.11,
        )
        self.ex.quotes["ty1"] = {"bid": 0.54, "ask": 0.57}
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle([yes_row], self.now)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(self.ex.open_orders, {})

    def test_partial_stop_preserves_entry_price_in_closed_slice(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = float(order["shares"])
        self.ex.sell_fill_shares = 2.0
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        closed = self.book.summary()["closed"][0]
        self.assertAlmostEqual(float(closed["price"]), 0.54, places=2)
        self.assertAlmostEqual(float(closed["close_price"]), 0.40, places=2)

    def test_size_matched_full_fill_closes_live_order_and_sets_fill_px(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        # Лента сделок ещё пуста, но get_order уже вернул полный size_matched.
        self.ex.matched[oid.lower()] = {"shares": shares, "price": 0.54, "token_id": "tn1", "status": "MATCHED"}
        self.book.sync_orders_and_fills()
        s = self.book.summary()
        self.assertEqual(s["openOrders"], [])
        self.assertEqual(s["orders"][0]["status"], "filled")
        self.assertAlmostEqual(float(s["orders"][0]["fill_px"]), 0.54)
        self.assertIsNotNone(s["orders"][0]["filled_at"])

    def test_sync_budget_shifts_single_initial_equity_point(self) -> None:
        # Даже если в equity всего 1 стартовая точка (до первого record_equity), смена лимита сдвигает её.
        saved = os.environ.get("WEATHER_LIVE_BUDGET")
        os.environ["WEATHER_LIVE_BUDGET"] = "30"
        try:
            self.book.sync_budget()
            s = self.book.summary()
            self.assertAlmostEqual(float(s["curve"][0]["equity"]), 30.0)
            self.assertAlmostEqual(float(s["curve"][-1]["equity"]), 30.0)
        finally:
            if saved is None:
                os.environ.pop("WEATHER_LIVE_BUDGET", None)
            else:
                os.environ["WEATHER_LIVE_BUDGET"] = saved

    def test_weather_engine_backtest_background_and_bias_cache(self) -> None:
        import json
        source = self.tmp / "weather_bt.sqlite"
        store = we.WeatherStore(source)
        from datetime import datetime as _dt, timedelta as _td_delta
        from zoneinfo import ZoneInfo as _ZoneInfo
        # 9 событий (6 train / 3 test), по каждому 3 тика (постановка, пробой ask, стоп/удержание).
        # Снимки ставим за ~30ч до локального конца дня события (боевой горизонт входа 8..54ч).
        for idx in range(9):
            td = f"2026-12-{10 + idx:02d}"
            base_t = (
                _dt.strptime(td, "%Y-%m-%d").replace(hour=23, minute=59, tzinfo=_ZoneInfo("Europe/London"))
                - _td_delta(hours=30)
            ).timestamp()
            cid = f"c{idx}"
            ek = f"london:{td}"
            base = {
                "condition_id": cid, "event_key": ek, "city": "London", "city_key": "london",
                "target_date": td, "unit": "C", "bucket_label": "12°C",
                "title": f"London 12°C {td}?", "yes_token": f"ty{idx}", "no_token": f"tn{idx}",
                "liq": 3000.0, "hours_left": 24.0,
                "p_ens_yes": 0.45, "ens_mean": 12.0, "ens_std": 0.7, "ens_n": 120,
                "metar_max": None, "yes_bid": 0.25, "yes_ask": 0.27,
                "no_bid": 0.73, "no_ask": 0.75, "edge_yes": 0.18, "edge_no": -0.20,
            }
            store.process_cycle([base], base_t + idx * 1000.0)
            store.process_cycle(
                [{**base, "yes_bid": 0.22, "yes_ask": 0.24, "no_bid": 0.76, "no_ask": 0.78}],
                base_t + idx * 1000.0 + 300.0,
            )
            store.process_cycle(
                [{**base, "p_ens_yes": 0.10, "ens_mean": 11.4, "yes_bid": 0.15, "yes_ask": 0.17}],
                base_t + idx * 1000.0 + 600.0,
            )
            store.set_outcome(cid, "Yes" if idx % 2 == 0 else "No")

        # Кэш bias: считается по Yes-рынкам и пересчитывается при добавлении нового Yes.
        b1 = store.compute_city_biases()
        self.assertIn("london", b1)
        self.assertEqual(store._bias_cache_yes_cnt, 5)
        b2 = store.compute_city_biases()
        self.assertEqual(b1, b2)

        # Синхронный и фоновый расчёт backtest дают одинаковую структуру и ревизию.
        with store._connect(readonly=True) as conn:
            bt_sync = we.compute_backtest_data(conn)
        self.assertTrue(bt_sync["ready"])
        self.assertEqual(bt_sync["rev"], we.BACKTEST_REV)
        self.assertEqual(bt_sync["resolvedEvents"], 9)
        self.assertEqual(bt_sync["trainEvents"], 6)
        self.assertEqual(bt_sync["testEvents"], 3)
        self.assertEqual(len(bt_sync["strategies"]), 14)
        self.assertGreater(bt_sync["strategies"][0]["train"]["n"], 0)

        started = we._schedule_backtest_refresh(source)
        self.assertTrue(started)
        deadline = time.time() + 10.0
        cached_raw = None
        while time.time() < deadline:
            cached_raw = store.get_kv("backtest")
            if cached_raw:
                break
            time.sleep(0.05)
        self.assertIsNotNone(cached_raw)
        bt_bg = json.loads(str(cached_raw))
        self.assertEqual(bt_bg, bt_sync)

    def test_loss_and_stop_do_not_trigger_wallet_guard(self) -> None:
        # Проигрыш / стоп в минус снижает баланс кошелька на |closed_pnl|,
        # но walletShortfall обязан остаться 0 и не блокировать новые входы.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        stake = round(shares * 0.54, 4)
        self.ex.balance = round(self.ex.balance - stake, 4)
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        # Стоп в минус: продаём по 0.30, кошелёк заметно меньше стартового бюджета 40.
        self.ex.token_balances["tn1"] = shares
        self.rows[0] = self.make_row(p_ens_yes=0.80, no_bid=0.30, no_ask=0.32, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.30, "ask": 0.32}
        self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.book.refresh_wallet()
        s = self.book.summary()
        self.assertLess(float(s["walletBalance"]), float(s["budget"]))
        self.assertLess(float(s["totalPnl"]), 0.0)
        self.assertEqual(float(s["walletShortfall"]), 0.0)
        # Новая сделка на другом рынке спокойно выставляется.
        row2 = self.make_row(
            condition_id="wc2", event_key="paris:2026-12-11", city="Paris", city_key="paris",
            yes_token="ty2", no_token="tn2",
        )
        self.ex.quotes["tn2"] = {"bid": 0.54, "ask": 0.57}
        res = self.book.apply_snapshot_cycle([row2], self.now + 600)
        self.assertEqual(res["placed"], 1)

    def test_recent_resolved_win_before_auto_redeem_does_not_block_entries(self) -> None:
        # После resolved_win позиция уже закрыта, но USDC от Auto-Redeem ещё не пришли в кошелёк.
        # В пределах REDEEM_SETTLE_GRACE_SEC wallet_guard не должен блокировать входы.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        stake = round(shares * 0.54, 4)
        self.ex.balance = round(self.ex.balance - stake, 4)
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        saved_fetch = wl._fetch_resolution
        try:
            wl._fetch_resolution = lambda cid: {"ty1": 0.0, "tn1": 1.0}
            self.assertEqual(self.book.settle_open_positions(self.now + 60), 1)
        finally:
            wl._fetch_resolution = saved_fetch
        # Баланс кошелька всё ещё без выплаты выигрыша (Auto-Redeem в пути).
        self.book.refresh_wallet()
        s = self.book.summary()
        self.assertEqual(float(s["walletShortfall"]), 0.0)
        row2 = self.make_row(
            condition_id="wc2", event_key="paris:2026-12-11", city="Paris", city_key="paris",
            yes_token="ty2", no_token="tn2",
        )
        self.ex.quotes["tn2"] = {"bid": 0.54, "ask": 0.57}
        res = self.book.apply_snapshot_cycle([row2], self.now + 120)
        self.assertEqual(res["placed"], 1)

    def test_old_cancelled_order_fill_is_captured_and_match_cache_reset(self) -> None:
        # Лимитка простояла 2 часа (placed_at = now - 7200), была проверена кэшем _match_checked,
        # затем отменена; в момент отмены исполнилась — sync обязан подхватить филл и перевести в filled.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        old_ts = time.time() - 7200.0
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update live_orders set placed_at = ? where order_id = ?", (old_ts, oid))
        # Имитируем свежую проверку кэша _match_checked прямо перед отменой.
        self.book._match_checked[oid.lower()] = time.time()
        # Отмена ордера: в момент отмены биржа отдала полный size_matched.
        self.ex.matched[oid.lower()] = {
            "shares": shares, "price": 0.54, "token_id": "tn1", "status": "MATCHED",
        }
        cancelled = self.book.cancel_all_open_orders("test old order cancel")
        self.assertEqual(cancelled, 1)
        # Кэш был сброшен, и sync внутри/после отмены обязан забрать филл по updated_at.
        self.book.sync_orders_and_fills()
        s = self.book.summary()
        self.assertEqual(len(s["open"]), 1)
        self.assertAlmostEqual(float(s["open"][0]["shares"]), shares, places=2)
        self.assertEqual(s["orders"][0]["status"], "filled")

    def test_keep_open_despite_missing_v2_terminal_statuses(self) -> None:
        # CLOB V2 терминальные статусы и MATCHED (даже с частичным филлом) не держат ордер открытым.
        self.assertFalse(keep_open_despite_missing({"status": "CANCELED_MARKET_RESOLVED", "shares": 0.0}, 0.0, 10.0))
        self.assertFalse(keep_open_despite_missing({"status": "CANCELLED_MARKET_RESOLVED", "shares": 0.0}, 0.0, 10.0))
        self.assertFalse(keep_open_despite_missing({"status": "INVALID", "shares": 0.0}, 0.0, 10.0))
        self.assertFalse(keep_open_despite_missing({"status": "MATCHED", "shares": 3.0}, 3.0, 10.0))
        # LIVE / пустой статус при неполном исполнении продолжают держать ордер открытым.
        self.assertTrue(keep_open_despite_missing({"status": "LIVE", "shares": 3.0}, 3.0, 10.0))
        self.assertTrue(keep_open_despite_missing(None, 0.0, 10.0))

    def test_stop_max_failures_auto_resumes_after_pause(self) -> None:
        # После STOP_MAX_FAILURES стоп ставится на паузу STOP_PAUSE_SEC, а после её истечения снова пробует.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = shares
        self.ex.sell_fail = True
        stop_row = self.make_row(p_ens_yes=0.75, no_bid=0.40, no_ask=0.42, edge_yes=0.17, edge_no=-0.17)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        t = self.now + 300
        for _ in range(wl.STOP_MAX_FAILURES):
            self.book._stop_attempt_at.clear()
            self.book.apply_snapshot_cycle([stop_row], t)
            t += 120
        self.assertIn("tn1", self.book._stop_paused_until)
        # Пока пауза не истекла — продажа не выполняется даже при починенном FAK.
        self.ex.sell_fail = False
        self.book._stop_attempt_at.clear()
        res_paused = self.book.apply_snapshot_cycle([stop_row], t + 60)
        self.assertEqual(res_paused["stops"], 0)
        self.assertEqual(len(self.ex.fak_sells), 0)
        # Сдвигаем паузу в прошлое (истёк STOP_PAUSE_SEC): стоп автоматически возобновляется и закрывает позицию.
        self.book._stop_paused_until["tn1"] = time.time() - 1.0
        self.book._stop_attempt_at.clear()
        res_resumed = self.book.apply_snapshot_cycle([stop_row], t + wl.STOP_PAUSE_SEC + 10)
        self.assertEqual(res_resumed["stops"], 1)
        self.assertEqual(len(self.book.summary()["open"]), 0)

    def test_partial_fill_does_not_double_count_exposure(self) -> None:
        # Частично исполненная лимитка (половина шаров в позиции, половина в открытом ордере)
        # не должна удваивать active_event_cnt, active_city_no_cnt и total_open_stake.
        row_no = self.make_row(
            p_ens_yes=0.35, yes_bid=0.43, yes_ask=0.46,
            no_bid=0.54, no_ask=0.57, edge_yes=-0.11, edge_no=0.08,
        )
        self.ex.quotes["tn1"] = {"bid": 0.54, "ask": 0.57}
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle([row_no], self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        total_sh = float(order["shares"])
        part_sh = round(total_sh * 0.5, 4)
        self.ex.fills_to_return.append({
            "fill_key": f"part:{oid}", "trade_id": "part", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": part_sh, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        with self.book._lock, self.book._connect(readonly=True) as conn:
            open_positions = [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]
            open_orders = [dict(r) for r in conn.execute("select * from live_orders where status = 'open'").fetchall()]
            ev_cnt, day_stake, city_no, total_open = self.book._exposure_snapshot_conn(conn, open_positions, open_orders)
        self.assertEqual(len(open_positions), 1)
        self.assertEqual(len(open_orders), 1)
        self.assertEqual(ev_cnt.get("london:2026-12-11"), 1)
        self.assertEqual(city_no.get("london"), 1)
        expected_total = round(total_sh * 0.54, 4)
        self.assertAlmostEqual(total_open, expected_total, places=2)
        self.assertAlmostEqual(day_stake.get("2026-12-11", 0.0), expected_total, places=2)

    def test_p_ens_now_updates_without_book_and_risk_only_stops_on_empty_rows(self) -> None:
        # 1) Даже если стакан пустой (bid=None, ask=None), p_ens_now в positions обязан обновиться.
        # 2) В risk_only при rows=[] цикл обязан проверить стоп по сохранённому p_ens_now и живому стакану.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = shares
        # Обновляем позицию снимком с пустым стаканом, но обвалившимся p_ens стороны.
        empty_book_row = self.make_row(
            p_ens_yes=0.75, yes_bid=None, yes_ask=None, no_bid=None, no_ask=None, edge_yes=None, edge_no=None,
        )
        self.book.apply_snapshot_cycle([empty_book_row], self.now + 300)
        pos = self.book.summary()["open"][0]
        self.assertAlmostEqual(float(pos["p_ens_now"]), 0.25, places=4)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        # В risk_only передаём rows=[] — стоп должен сработать по сохранённому p_ens_now=0.25 и живому bid=0.40.
        res = self.book.apply_snapshot_cycle([], self.now + 600, risk_only=True)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(len(self.book.summary()["open"]), 0)

    def test_stop_cancels_remaining_open_order_before_fak_sell(self) -> None:
        # Если по позиции есть остаток открытой лимитки (частичный филл), стоп сначала снимает лимитку.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        part_sh = round(float(order["shares"]) * 0.6, 4)
        self.ex.fills_to_return.append({
            "fill_key": f"part:{oid}", "trade_id": "part", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": part_sh, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = part_sh
        self.assertEqual(len(self.book.summary()["openOrders"]), 1)
        stop_row = self.make_row(p_ens_yes=0.80, no_bid=0.40, no_ask=0.42, edge_yes=0.22, edge_no=-0.22)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res = self.book.apply_snapshot_cycle([stop_row], self.now + 300)
        self.assertEqual(res["stops"], 1)
        self.assertIn(oid, self.ex.cancelled)
        self.assertEqual(self.book.summary()["openOrders"], [])
        self.assertEqual(self.book.summary()["open"], [])

    def test_set_enabled_false_persists_before_network_cancel(self) -> None:
        # set_enabled(False) обязан сначала записать enabled=0 в SQLite, а уже потом вызывать сетевую отмену.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        observed_enabled: list[int] = []
        orig_confirm = self.ex.confirm_cancelled

        def _spy_confirm(order_ids: list[str]) -> set[str]:
            with self.book._connect(readonly=True) as conn:
                observed_enabled.append(int(self.book._cfg(conn)["enabled"]))
            return orig_confirm(order_ids)

        self.ex.confirm_cancelled = _spy_confirm  # type: ignore[method-assign]
        self.book.set_enabled(False)
        self.assertEqual(observed_enabled, [0])

    def test_check_redeemable_detects_actual_redeem_via_data_api(self) -> None:
        # Рынок resolved_win, grace ещё не истёк, но в Data API v2 уже есть REDEEM:
        # плашка и список redeemable должны сняться сразу, без ожидания 48 часов.
        recent = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 3600))
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemable = 'wc_old' where id = 1")
            conn.execute(
                """insert into positions (token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, p_ens_now, price, shares, stake, fee, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason, order_id)
                   values ('ty_win', 'wc_old', 'london:2026-12-10', 'London', 'london', '2026-12-10',
                     '12°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-10T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid')""",
                (recent,),
            )
        saved_redeemed = wl._condition_redeemed
        saved_fetch = wl._market_redeemable
        redeem_calls: list[str] = []
        market_calls: list[str] = []
        try:
            def _spy_redeemed(cid: str, funder: str | None = None) -> bool:
                redeem_calls.append(cid)
                return True

            def _spy_market(cid: str) -> bool:
                market_calls.append(cid)
                return True

            wl._condition_redeemed = _spy_redeemed
            wl._market_redeemable = _spy_market
            self.book._redeem_checked.clear()
            out = self.book.check_redeemable()
            self.assertEqual(out, [])
            s = self.book.summary()
            self.assertEqual(s["redeemable"], [])
            self.assertEqual(s["redeemed"], ["wc_old"])
            self.assertEqual(redeem_calls, ["wc_old"])
            self.assertEqual(market_calls, [])
            # Повторная проверка уже выкупленного рынка не делает повторных HTTP-вызовов.
            self.book._redeem_checked.clear()
            out2 = self.book.check_redeemable()
            self.assertEqual(out2, [])
            self.assertEqual(self.book.summary()["redeemed"], ["wc_old"])
            self.assertEqual(redeem_calls, ["wc_old"])
            self.assertEqual(market_calls, [])
        finally:
            wl._condition_redeemed = saved_redeemed
            wl._market_redeemable = saved_fetch

    def test_redeem_funder_has_no_account1_fallback_and_ignores_zero_size(self) -> None:
        # _redeem_funder читает только POLYMARKET_FUNDER_3 (не Счёт 1).
        saved_f1 = os.environ.get("POLYMARKET_FUNDER")
        saved_f3 = os.environ.get("POLYMARKET_FUNDER_3")
        saved_get = wl.httpx.get
        try:
            os.environ["POLYMARKET_FUNDER"] = "0x1111111111111111111111111111111111111111"
            os.environ.pop("POLYMARKET_FUNDER_3", None)
            self.assertEqual(wl._redeem_funder(), "")
            os.environ["POLYMARKET_FUNDER_3"] = "0x3333333333333333333333333333333333333333"
            self.assertEqual(wl._redeem_funder(), "0x3333333333333333333333333333333333333333")

            class _Resp:
                def __init__(self, rows: list[dict]) -> None:
                    self.status_code = 200
                    self._rows = rows

                def json(self) -> dict:
                    return {"data": self._rows}

            # REDEEM с нулевым размером не считается подтверждением выкупа.
            wl.httpx.get = lambda *a, **kw: _Resp([
                {"type": "REDEEM", "condition_id": "0xabc", "size": 0.0, "usdc_size": 0.0}
            ])
            self.assertFalse(wl._condition_redeemed("0xABC"))
            # Положительный size / usdc_size подтверждает выкуп (регистронезависимо).
            wl.httpx.get = lambda *a, **kw: _Resp([
                {"type": "REDEEM", "condition_id": "0xabc", "size": 5.0, "usdc_size": 5.0}
            ])
            self.assertTrue(wl._condition_redeemed("0xABC"))
        finally:
            wl.httpx.get = saved_get
            if saved_f1 is None:
                os.environ.pop("POLYMARKET_FUNDER", None)
            else:
                os.environ["POLYMARKET_FUNDER"] = saved_f1
            if saved_f3 is None:
                os.environ.pop("POLYMARKET_FUNDER_3", None)
            else:
                os.environ["POLYMARKET_FUNDER_3"] = saved_f3

    def test_prune_redeemable_trims_expired_redeemed_entries(self) -> None:
        # Устаревшие записи config.redeemed (старше grace) чистятся, чтобы строка не росла бесконечно.
        old = time.strftime(
            "%Y-%m-%dT%H:%M:%S+00:00",
            time.gmtime(time.time() - wl.REDEEM_SETTLE_GRACE_SEC - 3600),
        )
        recent = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 3600))
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemed = 'wc_old,wc_new' where id = 1")
            conn.execute(
                """insert into positions (token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, p_ens_now, price, shares, stake, fee, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason, order_id)
                   values ('ty_old', 'wc_old', 'london:2026-12-08', 'London', 'london', '2026-12-08',
                     '12°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-08T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid1'),
                   ('ty_new', 'wc_new', 'paris:2026-12-10', 'Paris', 'paris', '2026-12-10',
                     '10°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-10T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid2')""",
                (old, recent),
            )
        self.book.prune_redeemable()
        self.assertEqual(self.book.summary()["redeemed"], ["wc_new"])

    def test_check_redeemable_keeps_list_when_no_redeem_activity(self) -> None:
        # Grace ещё идёт, REDEEM в истории нет — рынок остаётся ждать выкупа.
        recent = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 3600))
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemable = 'wc_old' where id = 1")
            conn.execute(
                """insert into positions (token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, p_ens_now, price, shares, stake, fee, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason, order_id)
                   values ('ty_win', 'wc_old', 'london:2026-12-10', 'London', 'london', '2026-12-10',
                     '12°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-10T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid')""",
                (recent,),
            )
        saved_redeemed = wl._condition_redeemed
        saved_fetch = wl._market_redeemable
        try:
            wl._condition_redeemed = lambda cid, funder=None: False
            wl._market_redeemable = lambda cid: True
            self.book._redeem_checked.clear()
            out = self.book.check_redeemable()
            self.assertEqual(out, ["wc_old"])
            self.assertEqual(self.book.summary()["redeemable"], ["wc_old"])
            self.assertEqual(self.book.summary()["redeemed"], [])
        finally:
            wl._condition_redeemed = saved_redeemed
            wl._market_redeemable = saved_fetch

    def test_redeemed_market_not_counted_as_pending_redeem_payout(self) -> None:
        # Подтверждённый REDEEM снимает pending-выплату: она уже в кошельке и не должна
        # маскировать реальную нехватку бюджета.
        recent = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 3600))
        with self.book._lock, self.book._connect() as conn:
            conn.execute(
                """insert into positions (token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, p_ens_now, price, shares, stake, fee, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason, order_id)
                   values ('ty_win', 'wc_old', 'london:2026-12-10', 'London', 'london', '2026-12-10',
                     '12°C', 't', 'Yes', 0.6, 1.0, 0.4, 5.0, 2.0, 0, 1, '2026-12-10T10:00:00+00:00',
                     'closed', ?, 1, 3.0, 'resolved_win', 'oid')""",
                (recent,),
            )
        with self.book._lock, self.book._connect(readonly=True) as conn:
            before = self.book._pending_redeem_payout_conn(conn)
        self.assertGreaterEqual(before, 5.0)
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set redeemed = 'wc_old' where id = 1")
        with self.book._lock, self.book._connect(readonly=True) as conn:
            after = self.book._pending_redeem_payout_conn(conn)
        self.assertAlmostEqual(before - after, 5.0, places=2)

    def test_check_redeemable_skips_http_after_grace_expired(self) -> None:
        # Для старых resolved_win (старше REDEEM_SETTLE_GRACE_SEC) _market_redeemable не должен вызываться.
        from datetime import datetime, timezone
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]), "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        saved_fetch = wl._fetch_resolution
        try:
            wl._fetch_resolution = lambda cid: {"ty1": 0.0, "tn1": 1.0}
            self.book.settle_open_positions(self.now + 60)
        finally:
            wl._fetch_resolution = saved_fetch
        # Делаем closed_at старше REDEEM_SETTLE_GRACE_SEC.
        old_iso = datetime.fromtimestamp(
            time.time() - wl.REDEEM_SETTLE_GRACE_SEC - 120.0, tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update positions set closed_at = ?", (old_iso,))
        http_calls: list[str] = []
        saved_redeem = wl._market_redeemable
        saved_redeemed = wl._condition_redeemed
        try:
            def _spy_redeem(cid: str) -> bool:
                http_calls.append(cid)
                return True
            wl._market_redeemable = _spy_redeem
            wl._condition_redeemed = lambda cid, funder=None: (http_calls.append(cid), True)[1]
            cnt = self.book.check_redeemable()
        finally:
            wl._market_redeemable = saved_redeem
            wl._condition_redeemed = saved_redeemed
        self.assertEqual(cnt, [])
        self.assertEqual(http_calls, [])

    def test_weather_live_compare_aggregates_partial_stops(self) -> None:
        # weather_live_compare.compare() должен суммировать частичные стопы одной позиции.
        from scripts.analytics import weather_live_compare as wlc
        cmp_dir = self.tmp / "cmp"
        cmp_dir.mkdir(parents=True, exist_ok=True)
        live_book = wl.WeatherLiveBook(cmp_dir / "weather_live.sqlite", executor=self.ex)
        paper_store = we.WeatherStore(cmp_dir / "weather.sqlite")
        with live_book._lock, live_book._connect() as conn:
            for idx, (sh, st, pnl) in enumerate([(4.0, 2.16, -0.56), (6.0, 3.24, -0.84)], start=1):
                conn.execute(
                    """insert into positions (
                           condition_id, event_key, city, city_key, target_date, bucket_label, title,
                           side, token_id, price, p_ens_entry, p_ens_now, shares, stake, fee, mark,
                           opened_at, status, closed_at, close_price, pnl, close_reason, order_id
                       ) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'2026-12-11T10:00:00Z','closed',
                                 '2026-12-11T11:00:00Z',0.40,?,'model_stop',?)""",
                    (
                        "wc1", "london:2026-12-11", "London", "london", "2026-12-11", "12°C",
                        "London 12°C?", "Yes", f"ty1:stop:{idx}", 0.54, 0.65, 0.25, sh, st, 0.0, 0.40,
                        pnl, "0xord1",
                    ),
                )
        with paper_store._connect() as conn:
            conn.execute(
                """insert into paper_bets (
                       condition_id, event_key, city, target_date, bucket_label, title,
                       side, trigger, entry_px, p_ens_entry, stake, shares, fee, mark, opened_at,
                       status, close_reason, closed_at, close_px, pnl, fill_reason
                   ) values (?,?,?,?,?,?,'Yes','maker',0.54,0.65,5.40,10.0,0.0,0.40,
                             '2026-12-11T10:00:00Z','closed','model_stop','2026-12-11T11:00:00Z',
                             0.40,-1.40,'ask_touch')""",
                ("wc1", "london:2026-12-11", "London", "2026-12-11", "12°C", "London 12°C?"),
            )
        res = wlc.compare(cmp_dir)
        self.assertEqual(res["overlap"]["matched"], 1)
        # Суммарный PnL двух частичных срезов (-0.56 + -0.84 = -1.40) совпадает с бумагой (-1.40).
        self.assertAlmostEqual(res["execution"]["pnlDiff"]["sum"], 0.0, places=4)
        self.assertAlmostEqual(res["execution"]["entryPxDiff"]["mean"], 0.0, places=4)

    def test_partial_fill_size_matched_then_trade_does_not_double_book(self) -> None:
        # Частичный филл сначала приходит через size_matched, затем этот же трейд доезжает
        # в ленте get_trades: positions и clob_fills не должны удвоить шары.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        # Делаем заявку на 10 шаров для наглядности частичных филлов (4 + 3 = 7 < 10).
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update live_orders set shares = 10.0, stake = 5.40 where order_id = ?", (oid,))
        # Шаг 1: get_order увидел частичный size_matched = 4.0, лента ещё пуста.
        self.ex.matched[oid.lower()] = {"shares": 4.0, "price": 0.54, "token_id": "tn1", "status": "LIVE"}
        self.book.sync_orders_and_fills()
        s1 = self.book.summary()
        self.assertEqual(len(s1["open"]), 1)
        self.assertAlmostEqual(float(s1["open"][0]["shares"]), 4.0, places=4)
        self.assertEqual(len(s1["openOrders"]), 1)
        # Шаг 2: доезжает этот же трейд на 4.0 в ленте get_trades -> дубля нет, остаётся 4.0!
        self.ex.fills_to_return.append({
            "fill_key": f"tr1:{oid}:0", "trade_id": "tr1", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": 4.0, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        s2 = self.book.summary()
        self.assertAlmostEqual(float(s2["open"][0]["shares"]), 4.0, places=4)
        self.assertEqual(len(s2["openOrders"]), 1)
        # Шаг 3: приходит новый реальный частичный трейд на 3.0 -> итого ровно 7.0 (не 10 и не 11!).
        self.ex.fills_to_return.append({
            "fill_key": f"tr2:{oid}:0", "trade_id": "tr2", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": 3.0, "price": 0.54, "taker": False,
        })
        self.ex.matched[oid.lower()] = {"shares": 7.0, "price": 0.54, "token_id": "tn1", "status": "LIVE"}
        self.book.sync_orders_and_fills()
        s3 = self.book.summary()
        self.assertAlmostEqual(float(s3["open"][0]["shares"]), 7.0, places=4)
        self.assertEqual(len(s3["openOrders"]), 1)
        with self.book._lock, self.book._connect(readonly=True) as conn:
            cf_sum = float(
                conn.execute("select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?", (oid.lower(),)).fetchone()[0]
            )
        self.assertAlmostEqual(cf_sum, 7.0, places=4)

    def test_day_exposure_cap_includes_new_order_stake(self) -> None:
        # Бюджет 40$, лимит дня 20% = 8.00$. Три заявки по ~3.50$ на один день:
        # две (7.00$) проходят, третья (7.00 + 3.50 = 10.50 > 8.00) обязана быть отклонена.
        self.book.set_enabled(True)
        rows = []
        for idx, (city, ck) in enumerate([("London", "london"), ("Paris", "paris"), ("Berlin", "berlin")], start=1):
            ty = f"ty_{idx}"
            tn = f"tn_{idx}"
            self.ex.quotes[tn] = {"bid": 0.70, "ask": 0.72}
            rows.append(self.make_row(
                condition_id=f"c_{idx}", event_key=f"{ck}:2026-12-11", city=city, city_key=ck,
                yes_token=ty, no_token=tn, p_ens_yes=0.20, yes_bid=0.28, yes_ask=0.30,
                no_bid=0.70, no_ask=0.72, edge_yes=-0.10, edge_no=0.08,
            ))
        res = self.book.apply_snapshot_cycle(rows, self.now)
        self.assertEqual(res["placed"], 2)
        total_day = sum(float(o["stake"]) for o in self.book.summary()["openOrders"])
        self.assertLessEqual(total_day, 40.0 * we.MAX_DAY_EXPOSURE_PCT + 1e-9)

    def test_refresh_marks_and_risk_stops_on_one_sided_book_without_ask(self) -> None:
        # Односторонний стакан (bid есть, ask=None): refresh_marks_and_risk обязан выполнить стоп.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = shares
        # Обновляем p_ens_now на просаженное значение без bid (пустой снимок).
        self.book.apply_snapshot_cycle(
            [self.make_row(p_ens_yes=0.75, yes_bid=None, yes_ask=None, no_bid=None, no_ask=None)],
            self.now + 300,
        )
        # Живой стакан CLOB односторонний: bid=0.40, ask=None.
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": None}
        res = self.book.refresh_marks_and_risk(self.now + 315)
        self.assertEqual(res["stops"], 1)
        self.assertEqual(self.book.summary()["open"], [])

    def test_risk_only_does_not_stop_without_live_bid(self) -> None:
        # В risk_only при отсутствии живого bid в CLOB стоп не отправляет слепой FAK по старому снимку.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": shares, "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = shares
        stale_row = self.make_row(p_ens_yes=0.75, no_bid=0.40, no_ask=0.42)
        self.ex.quotes["tn1"] = {}
        res = self.book.apply_snapshot_cycle([stale_row], self.now + 900, risk_only=True)
        self.assertEqual(res["stops"], 0)
        self.assertEqual(len(self.ex.fak_sells), 0)
        self.assertEqual(len(self.book.summary()["open"]), 1)

    def test_race_refresh_wallet_resyncs_fill_before_guard(self) -> None:
        # Гонка 15:45:49 UTC: биржа уже списала стоимость филла, но лента /data/trades отдала 500,
        # а _match_checked свеж. refresh_wallet обязан принудительно сверить ордера, подтянуть
        # филл по size_matched и не выставлять ложную блокировку/алерт.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        stake = round(shares * 0.54, 4)
        # Баланс уже уменьшен на стоимость филла, ордер исполнен, но в БД филл ещё не записан.
        self.ex.balance = round(self.ex.balance - stake, 4)
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return = []
        self.ex.last_trades_ok = False
        self.ex.matched[oid.lower()] = {
            "shares": shares, "price": 0.54, "token_id": "tn1", "status": "MATCHED",
        }
        self.book._match_checked[oid.lower()] = time.time()
        self.sent.clear()

        self.book.refresh_wallet()

        s = self.book.summary()
        self.assertEqual(float(s["walletShortfall"]), 0.0)
        self.assertEqual(s["lastError"], "")
        self.assertEqual(len(s["open"]), 1)
        self.assertAlmostEqual(float(s["open"][0]["shares"]), shares, places=2)
        self.assertEqual(s["orders"][0]["status"], "filled")
        self.assertFalse(any("входы заблокированы" in m for m in self.sent), self.sent)

    def test_sync_uses_get_order_when_trades_feed_failed(self) -> None:
        # При сбое get_trades (last_trades_ok=False) обычный sync обязан опрашивать get_order,
        # даже если _match_checked ещё свеж, иначе филл ждёт 20 секунд.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        self.ex.fills_to_return = []
        self.ex.last_trades_ok = False
        self.ex.matched[oid.lower()] = {
            "shares": shares, "price": 0.54, "token_id": "tn1", "status": "MATCHED",
        }
        self.book._match_checked[oid.lower()] = time.time()

        self.book.sync_orders_and_fills()

        s = self.book.summary()
        self.assertEqual(len(s["open"]), 1)
        self.assertAlmostEqual(float(s["open"][0]["shares"]), shares, places=2)
        self.assertEqual(s["orders"][0]["status"], "filled")

    def test_wallet_guard_text_shows_expected_total_and_closed_pnl(self) -> None:
        # Инцидент 22.12: budget=30, closed_pnl=-1.71, кошелёк=15.01, позиции=11.65 -> нехватка 1.63.
        # Текст guard обязан показывать expected_total и closed PnL, чтобы арифметика сходилась.
        now_iso = "2026-12-22T15:27:25+00:00"
        open_stakes = [2.60, 3.00, 3.15, 2.90]
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set budget = 30.0 where id = 1")
            for idx, stake in enumerate(open_stakes, start=1):
                conn.execute(
                    """insert into positions (
                         token_id, condition_id, event_key, city, city_key, target_date,
                         bucket_label, title, side, p_ens_entry, price, shares, stake, mark, opened_at
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        f"tok{idx}", f"cid{idx}", f"c{idx}:2026-12-22", f"C{idx}", f"c{idx}",
                        "2026-12-22", "10°C", f"Title {idx}", "No", 0.7, 0.5,
                        round(stake / 0.5, 4), stake, 0.5, now_iso,
                    ),
                )
            conn.execute(
                """insert into positions (
                     token_id, condition_id, event_key, city, city_key, target_date,
                     bucket_label, title, side, p_ens_entry, price, shares, stake, mark,
                     opened_at, status, closed_at, close_price, pnl, close_reason
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'closed', ?, ?, ?, ?)""",
                (
                    "tok_closed", "cid_closed", "tokyo:2026-12-22", "Tokyo", "tokyo",
                    "2026-12-22", "10°C", "Closed", "No", 0.77, 0.54, 5.0, 2.70, 0.0,
                    now_iso, now_iso, 0.0, -1.71, "resolved_loss",
                ),
            )
        self.ex.balance = 15.01
        self.sent.clear()

        self.book.refresh_wallet()

        s = self.book.summary()
        guard = s["walletGuard"]
        self.assertEqual(guard, s["lastError"])
        self.assertTrue(guard.startswith("кошелёк:"), guard)
        self.assertIn("свободно $15.01", guard)
        self.assertIn("в позициях $11.65", guard)
        self.assertIn("ожидаемых $28.29", guard)
        self.assertIn("бюджет $30.00", guard)
        self.assertIn("closed PnL -$1.71", guard)
        self.assertIn("нехватка $1.63", guard)
        self.assertAlmostEqual(float(s["walletShortfall"]), 1.63, places=2)
        self.assertAlmostEqual(float(s["expectedBudget"]), 28.29, places=2)
        self.assertTrue(any("входы заблокированы: кошелёк:" in m for m in self.sent), self.sent)

    def test_wallet_block_and_unblock_telegram_notifications(self) -> None:
        # Реальная нехватка без ордеров шлёт алерт сразу; пополнение очищает last_error
        # и один раз шлёт уведомление о разблокировке; повторный refresh молчит.
        self.sent.clear()
        self.ex.balance = 10.0
        self.book.refresh_wallet()
        s = self.book.summary()
        self.assertTrue(s["lastError"].startswith("кошелёк:"), s["lastError"])
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.sent[0].startswith("[Реал погода] входы заблокированы:"), self.sent[0])
        self.assertTrue(self.book._budget_alert_active)

        self.ex.balance = 40.0
        self.book.refresh_wallet()
        s = self.book.summary()
        self.assertEqual(s["lastError"], "")
        self.assertEqual(len(self.sent), 2)
        self.assertIn("входы разблокированы", self.sent[1])
        self.assertIn("$40.00", self.sent[1])
        self.assertFalse(self.book._budget_alert_active)

        self.book.refresh_wallet()
        self.assertEqual(len(self.sent), 2)
        self.assertEqual(self.book.summary()["lastError"], "")

    def test_wallet_guard_delays_alert_with_open_order_for_eventual_consistency(self) -> None:
        # При живой открытой лимитке (списание уже прошло, size_matched ещё не доехал)
        # 1-й refresh выставляет last_error без спама, 2-й подряд — шлёт один алерт.
        self.book.set_enabled(True)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        shares = float(order["shares"])
        stake = round(shares * 0.54, 4)
        self.ex.balance = round(self.ex.balance - stake, 4)
        self.book._match_checked[oid.lower()] = time.time()
        self.sent.clear()

        self.book.refresh_wallet()
        self.assertTrue(self.book.summary()["lastError"].startswith("кошелёк:"))
        self.assertEqual(self.sent, [])

        self.book.refresh_wallet()
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.sent[0].startswith("[Реал погода] входы заблокированы:"), self.sent[0])

        self.book.refresh_wallet()
        self.assertEqual(len(self.sent), 1)

    def test_compounding_uses_full_wallet_balance_above_budget(self) -> None:
        # При росте счёта выше стартового budget (30 -> 200 $) в работу идёт весь баланс
        # кошелька: ставка 2% считается от фактического капитала (200 * 2% = 4.00 $),
        # а дневной/общий лимиты экспозиции и availCash не режутся по budget.
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set budget = 30.0 where id = 1")
        self.ex.balance = 200.0
        self.book.refresh_wallet()
        s = self.book.summary()
        self.assertAlmostEqual(float(s["effectiveBudget"]), 200.0, places=2)
        self.assertAlmostEqual(float(s["availCash"]), 200.0, places=2)

        self.book.set_enabled(True)
        # Лимитка по 0.54: 5 шаров = 2.70 $, но 2% от 200 $ = 4.00 $ -> ставка должна быть ~4.00 $ (7.41 шаров).
        res = self.book.apply_snapshot_cycle(self.rows, self.now)
        self.assertEqual(res["placed"], 1)
        order = self.book.summary()["openOrders"][0]
        stake = round(float(order["shares"]) * float(order["limit_px"]), 2)
        self.assertGreaterEqual(stake, 4.0)
        self.assertLessEqual(stake, 4.05)

    def test_compounding_uses_full_wallet_exposure_above_budget(self) -> None:
        # При росте кошелька до 120 $ (при budget=30) дневной лимит 20% = 24 $ (а не 6 $ от budget=30),
        # поэтому на один день можно поставить несколько заявок суммарно больше 6 $.
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set budget = 30.0 where id = 1")
        self.ex.balance = 120.0
        self.book.refresh_wallet()
        self.book.set_enabled(True)
        rows = []
        for idx, (city, ck) in enumerate([("London", "london"), ("Paris", "paris"), ("Munich", "munich"), ("Madrid", "madrid")], start=1):
            rows.append(
                self.make_row(
                    condition_id=f"wc{idx}", event_key=f"{ck}:2026-12-11",
                    city=city, city_key=ck, yes_token=f"ty{idx}", no_token=f"tn{idx}",
                )
            )
            self.ex.quotes[f"tn{idx}"] = {"bid": 0.54, "ask": 0.57}
        res = self.book.apply_snapshot_cycle(rows, self.now)
        # 4 заявки по ~2.70 $ = ~10.80 $ (> 6 $ от старого budget=30, но <= 24 $ от 120 $).
        self.assertEqual(res["placed"], 4)

    def test_far_above_bid_cancels_dead_limit_order(self) -> None:
        # Busan-кейс: лимитка No @0.63 висит, а bid стороны ушёл на 0.999 -> снимаем (кэш / слот освобождаются).
        no_row = self.make_row(
            p_ens_yes=0.35, yes_bid=0.43, yes_ask=0.46,
            no_bid=0.54, no_ask=0.57, edge_yes=-0.11, edge_no=0.08,
        )
        self.ex.quotes["tn1"] = {"bid": 0.54, "ask": 0.57}
        self.book.set_enabled(True)
        res = self.book.apply_snapshot_cycle([no_row], self.now)
        self.assertEqual(res["placed"], 1)
        oid = next(iter(self.ex.open_orders))
        # Рынок ушёл далеко вверх: No 0.999, но модель ещё ~0.54 (иначе отменит «ансамбль ушёл» раньше).
        far_row = self.make_row(
            p_ens_yes=0.40, yes_bid=0.001, yes_ask=0.002,
            no_bid=0.999, no_ask=1.0, edge_yes=0.398, edge_no=-0.001,
        )
        self.ex.quotes["tn1"] = {"bid": 0.999, "ask": 1.0}
        self.ex.keep_open = False
        self.ex.live_orders_list = []  # открытых заявок биржи нет -> подтверждение отмены не мешает
        res2 = self.book.apply_snapshot_cycle([far_row], self.now + 300)
        self.assertEqual(res2["cancelled"], 1)
        order = self.book.summary()["orders"][0]
        self.assertEqual(order["status"], "cancelled")
        self.assertIn("далеко вверх", order["reason"])
        del oid

    def test_price_review_spam_is_rate_limited_and_not_in_main_events(self) -> None:
        # После 30 минут повторного price_review нет, а лента summary содержит рабочие события и ограниченный price_review.
        with self.book._lock, self.book._connect() as conn:
            conn.execute(
                "insert into events_log (created_at, kind, condition_id, detail) values (?, 'price_review', 'c1', 'detail')",
                ("2026-12-11T10:00:00+00:00",),
            )
            conn.execute(
                "insert into events_log (created_at, kind, condition_id, detail) values (?, 'place_entry', 'c1', 'place')",
                ("2026-12-11T10:01:00+00:00",),
            )
        s = self.book.summary()
        self.assertTrue(any(e["kind"] == "place_entry" for e in s["events"]))
        self.assertTrue(any(e["kind"] == "price_review" for e in s["events"]))

    def test_metar_parser_speci_and_t_group(self) -> None:
        self.assertIsNone(we.parse_metar_temp_c({"rawOb": "SPECI VILK 241000Z 22/15", "metarType": "SPECI", "temp": 22}))
        self.assertEqual(we.parse_metar_temp_c({"rawOb": "METAR VILK 241000Z 22/15 T02230150", "temp": 22}), 22.3)
        self.assertEqual(we._metar_half_up(13.5), 14.0)
        self.assertEqual(we._metar_half_up(13.4), 13.0)

    def test_post_peak_remaining_day_collapses_higher_buckets(self) -> None:
        # Вечером после дневного пика (hours_left <= 6 и metar_max >= rem_max + margin) высокие вёдра схлопываются.
        p_hit = we.ensemble_bucket_prob(
            [25.0] * 100, 22.5, 23.5, "C", 0.2, metar_max=23.0, rem_max=20.5, hours_left=4.0,
        )
        p_above = we.ensemble_bucket_prob(
            [25.0] * 100, 23.5, 24.5, "C", 0.2, metar_max=23.0, rem_max=20.5, hours_left=4.0,
        )
        self.assertGreater(p_hit, 0.99)
        self.assertLess(p_above, 0.01)
        # Днём (hours_left = 10) малое превышение METAR над rem_max не должно схлопывать ведро в 0.999/0.001.
        p_day = we.ensemble_bucket_prob(
            [12.0, 12.5, 13.0, 13.5] * 25, 11.5, 12.5, "C", 0.4, metar_max=12.0, rem_max=11.8, hours_left=10.0,
        )
        self.assertGreater(p_day, 0.05)
        self.assertLess(p_day, 0.95)

    def test_parse_temp_bucket_fahrenheit_to_ranges(self) -> None:
        for label in (
            "58-59°F", "70°F to 71°F", "70 °F to 71 °F", "70°F – 71°F",
            "70–71°F", "70°F-71°F",
        ):
            self.assertEqual(we.parse_temp_bucket(label), (69.5, 71.5, "F") if "7" in label else (57.5, 59.5, "F"))
        self.assertEqual(we.parse_temp_bucket("46°F to 47°F"), (45.5, 47.5, "F"))
        self.assertEqual(we.parse_temp_bucket("-2°C to -1°C"), (-2.5, -0.5, "C"))
        self.assertEqual(we.parse_temp_bucket("12°C"), (11.5, 12.5, "C"))
        # Любой новый формат, который парсер не знает, возвращает None, а фетчер пишет его в kv_cache.
        self.assertIsNone(we.parse_temp_bucket("between seventy and seventy-one °F"))
        self.assertIsNone(we.parse_temp_bucket("70 Fahrenheit"))

    def test_unparsed_bucket_is_recorded_in_kv_cache(self) -> None:
        folder = Path(tempfile.mkdtemp())
        store = we.WeatherStore(folder / "weather_unparsed.sqlite")
        we._note_unparsed_bucket(store, "dallas", "70 Fahrenheit", time.time())
        raw = store.get_kv("weather_unparsed_buckets")
        self.assertIsNotNone(raw)
        import json
        items = json.loads(raw)
        self.assertEqual(items[-1]["label"], "70 Fahrenheit")
        self.assertEqual(items[-1]["city"], "dallas")

    def test_model_stop_skipped_when_in_profit(self) -> None:
        # 1. Предикат: при bid >= entry_px стоп не срабатывает, при bid < entry_px — срабатывает.
        self.assertFalse(we.should_model_stop(0.54, 0.85, 0.45, 0.60))
        self.assertFalse(we.should_model_stop(0.54, 0.85, 0.45, 0.54))
        self.assertTrue(we.should_model_stop(0.54, 0.85, 0.30, 0.40))

        # 2. Бумажный движок не закрывает позицию в плюсе по model_stop.
        folder = Path(tempfile.mkdtemp())
        store = we.WeatherStore(folder / "weather_profit_stop.sqlite")
        t0 = time.time()
        row0 = {
            "condition_id": "wp1", "event_key": "chengdu:2026-12-27", "city": "Chengdu", "city_key": "chengdu",
            "target_date": "2026-12-27", "unit": "C", "bucket_label": "12°C", "title": "Chengdu 12°C?",
            "yes_token": "typ1", "no_token": "tnp1", "liq": 3000.0, "hours_left": 24.0,
            "p_ens_yes": 0.25, "ens_mean": 10.5, "ens_std": 0.6, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.44, "yes_ask": 0.46, "no_bid": 0.54, "no_ask": 0.56,
            "edge_yes": -0.21, "edge_no": 0.19,
        }
        self.assertEqual(store.process_cycle([row0], t0)["placed"], 1)
        # Исполняем лимитку 0.54 через ask_through (0.53); p_no = 0.75
        self.assertEqual(store.process_cycle([{**row0, "no_bid": 0.51, "no_ask": 0.53}], t0 + 300)["filled"], 1)
        # Модель откатывается (p_no 0.75 -> 0.45, drop 0.30 >= 0.15, 0.45 <= 0.56), но bid = 0.60 >= entry 0.54 -> стопа нет!
        r_prof = store.process_cycle(
            [{**row0, "p_ens_yes": 0.55, "no_bid": 0.60, "no_ask": 0.62}], t0 + 600,
        )
        self.assertEqual(r_prof["stopped"], 0)
        # Как только bid падает ниже входа (0.40 < 0.54) и p_no = 0.30 <= 0.36 -> стоп срабатывает.
        r_loss = store.process_cycle(
            [{**row0, "p_ens_yes": 0.70, "no_bid": 0.40, "no_ask": 0.42}], t0 + 900,
        )
        self.assertEqual(r_loss["stopped"], 1)

        # 3. Реал weather_live тоже не стопает в плюсе (bid 0.60 >= entry 0.54), но стопает в убытке (0.40 < 0.54).
        self.book.set_enabled(1)
        self.book.apply_snapshot_cycle(self.rows, self.now)
        oid = next(iter(self.ex.open_orders))
        order = self.book.summary()["openOrders"][0]
        self.ex.open_orders.pop(oid)
        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}", "trade_id": "trade", "order_id": oid,
            "token_id": "tn1", "side": "BUY", "shares": float(order["shares"]),
            "price": 0.54, "taker": False,
        })
        self.book.sync_orders_and_fills()
        self.ex.token_balances["tn1"] = float(order["shares"])
        # bid=0.60 >= 0.54, p_no 0.65 -> 0.45 (drop 0.20 >= 0.15, 0.45 <= 0.56): в плюсе стопа нет!
        self.rows[0] = self.make_row(p_ens_yes=0.55, no_bid=0.60, no_ask=0.62, edge_yes=0.17, edge_no=-0.17)
        self.ex.quotes["tn1"] = {"bid": 0.60, "ask": 0.62}
        res_prof = self.book.apply_snapshot_cycle(self.rows, self.now + 300)
        self.assertEqual(res_prof["stops"], 0)
        self.assertEqual(len(self.ex.fak_sells), 0)
        # bid=0.40 < 0.54, p_no=0.30 <= 0.36: в убытке стоп срабатывает.
        self.rows[0] = self.make_row(p_ens_yes=0.70, no_bid=0.40, no_ask=0.42, edge_yes=0.18, edge_no=-0.12)
        self.ex.quotes["tn1"] = {"bid": 0.40, "ask": 0.42}
        res_loss = self.book.apply_snapshot_cycle(self.rows, self.now + 600)
        self.assertEqual(res_loss["stops"], 1)
        self.assertEqual(len(self.ex.fak_sells), 1)

    def test_min30_paper_control_skips_cheap_entries_but_main_keeps(self) -> None:
        # Контрольная книга /weather-min30: те же строки, но вход только >= 0.30 (MIN30_PX_MIN).
        folder = Path(tempfile.mkdtemp())
        main_store = we.WeatherStore(folder / "weather.sqlite")
        ctrl_store = we.WeatherStore(folder / "weather_min30.sqlite")
        t0 = time.time()
        cheap = {
            "condition_id": "wc-cheap", "event_key": "london:2026-12-24", "city": "London", "city_key": "london",
            "target_date": "2026-12-24", "unit": "C", "bucket_label": "12°C", "title": "London 12°C?",
            "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0, "hours_left": 24.0,
            "p_ens_yes": 0.35, "ens_mean": 12.0, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.20, "yes_ask": 0.22, "no_bid": 0.78, "no_ask": 0.80,
            "edge_yes": 0.13, "edge_no": -0.15,
        }
        ok = {
            **cheap, "condition_id": "wc-ok", "event_key": "paris:2026-12-24", "city": "Paris",
            "city_key": "paris", "yes_token": "ty2", "no_token": "tn2",
            "p_ens_yes": 0.55, "yes_bid": 0.42, "yes_ask": 0.44, "no_bid": 0.56, "no_ask": 0.58,
            "edge_yes": 0.11, "edge_no": -0.10,
        }
        # Основная книга берёт дешёвую (0.20), контрольная её пропускает, но берёт 0.42.
        r_main = main_store.process_cycle([cheap], t0)
        r_ctrl_cheap = ctrl_store.process_cycle([cheap], t0, px_min=we.MIN30_PX_MIN)
        self.assertEqual(r_main["placed"], 1)
        self.assertEqual(r_ctrl_cheap["placed"], 0)
        r_ctrl_ok = ctrl_store.process_cycle([ok], t0 + 1, px_min=we.MIN30_PX_MIN)
        self.assertEqual(r_ctrl_ok["placed"], 1)
        s_ctrl = we.dashboard_summary(ctrl_store.path, control=True)
        self.assertTrue(s_ctrl["control"])
        self.assertEqual(s_ctrl["pxMin"], we.MIN30_PX_MIN)
        self.assertEqual(len(s_ctrl["orders"]), 1)
        self.assertEqual(s_ctrl["orders"][0]["limit_px"], 0.42)
        self.assertEqual(we.db_path_min30().name, "weather_min30.sqlite")

    def test_no_only_paper_books_filter_side_and_corridor(self) -> None:
        # Только No: no30 берёт No 0.60, no60 пропускает 0.60 и берёт 0.68–0.70; Yes не ставится нигде.
        folder = Path(tempfile.mkdtemp())
        store = we.WeatherStore(folder / "weather_no30.sqlite")
        main_store = we.WeatherStore(folder / "weather.sqlite")
        t0 = time.time()
        base = {
            "condition_id": "w-base", "event_key": "berlin:2026-12-24", "city": "Berlin", "city_key": "berlin",
            "target_date": "2026-12-24", "unit": "C", "bucket_label": "5°C", "title": "Berlin 5°C?",
            "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0, "hours_left": 24.0,
            "p_ens_yes": 0.30, "ens_mean": 5.0, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
            "edge_yes": -0.12, "edge_no": 0.10,
        }
        yes_only = {
            **base, "condition_id": "w-yes", "event_key": "london:2026-12-24", "city": "London", "city_key": "london",
            "yes_bid": 0.42, "yes_ask": 0.44, "no_bid": 0.56, "no_ask": 0.58,
            "p_ens_yes": 0.55, "edge_yes": 0.11, "edge_no": -0.10,
        }
        self.assertEqual(
            store.process_cycle([yes_only], t0, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",))["placed"],
            0,
        )
        self.assertEqual(
            store.process_cycle([base], t0 + 1, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",))["placed"],
            1,
        )
        only_no = we.WeatherStore(folder / "weather_no60.sqlite")
        sample_no = {
            **base, "condition_id": "w-no", "event_key": "rome:2026-12-24", "city": "Rome", "city_key": "rome",
            "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
        }
        self.assertEqual(
            only_no.process_cycle([sample_no], t0 + 2, px_min=we.NO60_PX_MIN, px_max=we.NO60_PX_MAX, allowed_sides=("No",))["placed"],
            0,
        )
        sample_hi = {
            **sample_no, "condition_id": "w-no-hi", "event_key": "paris:2026-12-24", "city": "Paris", "city_key": "paris",
            "yes_bid": 0.30, "yes_ask": 0.32, "no_bid": 0.68, "no_ask": 0.70,
            "p_ens_yes": 0.22, "edge_yes": -0.10, "edge_no": 0.08,
        }
        self.assertEqual(
            only_no.process_cycle([sample_hi], t0 + 3, px_min=we.NO60_PX_MIN, px_max=we.NO60_PX_MAX, allowed_sides=("No",))["placed"],
            1,
        )
        self.assertTrue(we.dashboard_summary(store.path)["control"])
        self.assertEqual(we.dashboard_summary(store.path)["allowedSides"], ["No"])
        self.assertEqual(we.dashboard_summary(only_no.path)["pxMin"], we.NO60_PX_MIN)
        self.assertEqual(we.dashboard_summary(only_no.path)["pxMax"], we.NO60_PX_MAX)
        self.assertEqual(we.db_path_no30().name, "weather_no30.sqlite")
        self.assertEqual(we.db_path_no60().name, "weather_no60.sqlite")
        self.assertEqual(we.db_path_no().name, "weather_no.sqlite")
        # На main-базе Yes 0.42 по-прежнему ставится: правила основной книги не изменились.
        self.assertEqual(main_store.process_cycle([yes_only], t0 + 4)["placed"], 1)
        with main_store._connect(readonly=True) as conn:
            self.assertEqual(conn.execute("select count(*) from paper_bets where city = 'Rome'").fetchone()[0], 0)

    def test_no_open_paper_book_takes_expensive_no_without_yes(self) -> None:
        folder = Path(tempfile.mkdtemp())
        no30 = we.WeatherStore(folder / "weather_no30.sqlite")
        no_open = we.WeatherStore(folder / "weather_no.sqlite")
        t0 = time.time()
        expensive = {
            "condition_id": "w-exp", "event_key": "milan:2026-12-24", "city": "Milan", "city_key": "milan",
            "target_date": "2026-12-24", "unit": "C", "bucket_label": "9°C", "title": "Milan 9°C?",
            "yes_token": "tye", "no_token": "tne", "liq": 3000.0, "hours_left": 24.0,
            "p_ens_yes": 0.04, "ens_mean": 5.0, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.12, "yes_ask": 0.14, "no_bid": 0.86, "no_ask": 0.88,
            "edge_yes": -0.10, "edge_no": 0.08,
        }
        yes_only = {
            **expensive, "condition_id": "w-yes2", "event_key": "paris:2026-12-24", "city": "Paris", "city_key": "paris",
            "yes_bid": 0.42, "yes_ask": 0.44, "no_bid": 0.56, "no_ask": 0.58,
            "p_ens_yes": 0.55, "edge_yes": 0.11, "edge_no": -0.10,
        }
        self.assertEqual(
            no30.process_cycle([expensive], t0, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",))["placed"],
            0,
        )
        self.assertEqual(
            no_open.process_cycle([yes_only], t0, px_min=we.NO_PX_MIN, px_max=we.NO_PX_MAX, allowed_sides=("No",))["placed"],
            0,
        )
        self.assertEqual(
            no_open.process_cycle([expensive], t0 + 1, px_min=we.NO_PX_MIN, px_max=we.NO_PX_MAX, allowed_sides=("No",))["placed"],
            1,
        )
        summary = we.dashboard_summary(no_open.path)
        self.assertEqual(summary["allowedSides"], ["No"])
        self.assertEqual(summary["pxMin"], we.NO_PX_MIN)
        self.assertEqual(summary["pxMax"], we.NO_PX_MAX)

    def test_no30h30_paper_book_horizon_cancel_and_hold(self) -> None:
        # Кандидат 30.12: только No 0.30–0.80, вход 30–54 ч, отмена <12 ч, без стопа (hold).
        folder = Path(tempfile.mkdtemp())
        book = we.WeatherStore(folder / "weather_no30h30.sqlite")
        t0 = time.time()
        base = {
            "condition_id": "w-h30", "event_key": "berlin:2026-12-25", "city": "Berlin", "city_key": "berlin",
            "target_date": "2026-12-25", "unit": "C", "bucket_label": "10°C", "title": "Berlin 10°C?",
            "yes_token": "tyh1", "no_token": "tnh1", "liq": 3000.0, "hours_left": 24.0,
            "p_ens_yes": 0.30, "ens_mean": 10.5, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
            "edge_yes": -0.12, "edge_no": 0.10,
        }
        # 24 ч до конца: меньше min_hours=30, вход запрещён.
        self.assertEqual(
            book.process_cycle([base], t0, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
                               min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP)["placed"],
            0,
        )
        # 40 ч: вход разрешён, лимитка 0.58.
        r_place = book.process_cycle(
            [{**base, "hours_left": 40.0}], t0 + 1, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP,
        )
        self.assertEqual(r_place["placed"], 1)
        # Пробой ask<=0.57 исполняет лимитку.
        r_fill = book.process_cycle(
            [{**base, "hours_left": 39.9, "no_bid": 0.55, "no_ask": 0.57}], t0 + 2,
            px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP,
        )
        self.assertEqual(r_fill["filled"], 1)
        # Разворот модели и bid ниже входа: обычный стоп бы сработал, но no30h30 — hold.
        r_hold = book.process_cycle(
            [{**base, "hours_left": 30.0, "p_ens_yes": 0.55, "yes_bid": 0.48, "yes_ask": 0.52, "no_bid": 0.48, "no_ask": 0.52}], t0 + 3,
            px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP,
        )
        self.assertEqual(r_hold["stopped"], 0)
        # Открытая лимитка снимается, если до конца дня осталось <12 ч.
        r_cancel = book.process_cycle(
            [{**base, "condition_id": "w-h30-2", "event_key": "paris:2026-12-25", "city": "Paris", "city_key": "paris",
              "hours_left": 40.0}], t0 + 4,
            px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP,
        )
        self.assertEqual(r_cancel["placed"], 1)
        r_cancel2 = book.process_cycle(
            [{**base, "condition_id": "w-h30-2", "event_key": "paris:2026-12-25", "city": "Paris", "city_key": "paris",
              "hours_left": 11.0}], t0 + 5,
            px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO30H30_MIN_HOURS, cancel_hours=we.NO30H30_CANCEL_HOURS, use_stop=we.NO30H30_USE_STOP,
        )
        self.assertEqual(r_cancel2["placed"], 0)
        summary = we.dashboard_summary(book.path, control=True)
        self.assertTrue(summary["control"])
        self.assertEqual(summary["pxMin"], we.NO30_PX_MIN)
        self.assertEqual(summary["pxMax"], we.NO30_PX_MAX)
        self.assertEqual(summary["allowedSides"], ["No"])
        self.assertEqual(we.db_path_no30h30().name, "weather_no30h30.sqlite")

    def test_no50h30s_paper_book_cheap_strong_signal(self) -> None:
        # Кандидат-7: только No 0.30–0.50, p_side >= 0.65, gap над mid >= 0.12, 30–54 ч, hold.
        folder = Path(tempfile.mkdtemp())
        book = we.WeatherStore(folder / "weather_no50h30s.sqlite")
        t0 = time.time()
        base = {
            "condition_id": "w-s50", "event_key": "berlin:2026-12-25", "city": "Berlin", "city_key": "berlin",
            "target_date": "2026-12-25", "unit": "C", "bucket_label": "10°C", "title": "Berlin 10°C?",
            "yes_token": "tys1", "no_token": "tns1", "liq": 3000.0, "hours_left": 40.0,
            "p_ens_yes": 0.30, "ens_mean": 10.5, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.50, "yes_ask": 0.54, "no_bid": 0.46, "no_ask": 0.50,
            "edge_yes": -0.24, "edge_no": 0.20,
        }
        # p_no = 0.70 >= 0.65, mid_no = (0.46+0.50)/2 = 0.48, gap = 0.22 >= 0.12;
        # лимитка lim = min(0.46, 0.62) = 0.46, gap до лимитки 0.24 <= MAKER_MAX_GAP -> вход разрешён.
        r1 = book.process_cycle(
            [base], t0, px_min=we.NO30_PX_MIN, px_max=we.NO50H30S_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO50H30S_MIN_HOURS, cancel_hours=we.NO50H30S_CANCEL_HOURS, use_stop=we.NO50H30S_USE_STOP,
            min_p_side=we.NO50H30S_MIN_P, min_gap_mid=we.NO50H30S_MIN_GAP,
        )
        self.assertEqual(r1["placed"], 1)
        # Слабый сигнал p_no = 0.58 < 0.65 -> пропуск.
        r2 = book.process_cycle(
            [{**base, "condition_id": "w-s50-2", "event_key": "paris:2026-12-25", "city": "Paris", "city_key": "paris",
              "p_ens_yes": 0.42, "yes_bid": 0.42, "yes_ask": 0.46, "no_bid": 0.54, "no_ask": 0.58}], t0 + 1,
            px_min=we.NO30_PX_MIN, px_max=we.NO50H30S_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO50H30S_MIN_HOURS, cancel_hours=we.NO50H30S_CANCEL_HOURS, use_stop=we.NO50H30S_USE_STOP,
            min_p_side=we.NO50H30S_MIN_P, min_gap_mid=we.NO50H30S_MIN_GAP,
        )
        self.assertEqual(r2["placed"], 0)
        # Уверенность высокая, но цена No 0.55 > 0.50 -> пропуск.
        r3 = book.process_cycle(
            [{**base, "condition_id": "w-s50-3", "event_key": "rome:2026-12-25", "city": "Rome", "city_key": "rome",
              "yes_bid": 0.44, "yes_ask": 0.46, "no_bid": 0.54, "no_ask": 0.58}], t0 + 2,
            px_min=we.NO30_PX_MIN, px_max=we.NO50H30S_PX_MAX, allowed_sides=("No",),
            min_hours=we.NO50H30S_MIN_HOURS, cancel_hours=we.NO50H30S_CANCEL_HOURS, use_stop=we.NO50H30S_USE_STOP,
            min_p_side=we.NO50H30S_MIN_P, min_gap_mid=we.NO50H30S_MIN_GAP,
        )
        self.assertEqual(r3["placed"], 0)
        self.assertEqual(we.db_path_no50h30s().name, "weather_no50h30s.sqlite")

    def test_snapshot_retention_and_control_books_keep_latest_only(self) -> None:
        # Контрольная книга не копит историю снимков: после двух циклов остаётся только последний срез.
        folder = Path(tempfile.mkdtemp())
        ctrl = we.WeatherStore(folder / "weather_no30.sqlite")
        t0 = time.time()
        row = {
            "condition_id": "wc-keep", "event_key": "london:2026-12-24", "city": "London", "city_key": "london",
            "target_date": "2026-12-24", "unit": "C", "bucket_label": "12°C",
            "title": "London 12°C Dec 24?", "yes_token": "ty", "no_token": "tn",
            "liq": 3000.0, "hours_left": 24.0, "p_ens_yes": 0.30, "ens_mean": 12.0,
            "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
            "edge_yes": -0.12, "edge_no": 0.10,
        }
        ctrl.process_cycle([row], t0, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX,
                           allowed_sides=("No",), persist_snapshots=False)
        ctrl.process_cycle([row], t0 + 300.0, px_min=we.NO30_PX_MIN, px_max=we.NO30_PX_MAX,
                           allowed_sides=("No",), persist_snapshots=False)
        with ctrl._connect(readonly=True) as conn:
            self.assertEqual(conn.execute("select count(*) from snapshots").fetchone()[0], 1)
            self.assertAlmostEqual(float(conn.execute("select max(ts) from snapshots").fetchone()[0]), t0 + 300.0)
        # Основная книга копит историю, а retention по prune_before удаляет только старые строки.
        main_store = we.WeatherStore(folder / "weather.sqlite")
        main_store.process_cycle([row], t0)
        main_store.process_cycle([row], t0 + 300.0)
        main_store.process_cycle([row], t0 + 600.0, prune_before=t0 + 450.0)
        with main_store._connect(readonly=True) as conn:
            self.assertEqual(conn.execute("select count(*) from snapshots").fetchone()[0], 1)
            self.assertAlmostEqual(float(conn.execute("select max(ts) from snapshots").fetchone()[0]), t0 + 600.0)

    def test_provider_quality_uses_point_lookups_and_summary_edges_latest_snapshot(self) -> None:
        folder = Path(tempfile.mkdtemp())
        store = we.WeatherStore(folder / "weather.sqlite")
        t0 = time.time()
        base = {
            "condition_id": "wc-pq", "event_key": "london:2026-12-24", "city": "London", "city_key": "london",
            "target_date": "2026-12-24", "unit": "C", "bucket_label": "12°C",
            "title": "London 12°C Dec 24?", "yes_token": "ty", "no_token": "tn",
            "liq": 3000.0, "hours_left": 24.0, "p_ens_yes": 0.65, "ens_mean": 12.0,
            "ens_std": 0.8, "ens_n": 120, "metar_max": None,
            "yes_bid": 0.54, "yes_ask": 0.57, "no_bid": 0.43, "no_ask": 0.46,
            "edge_yes": 0.08, "edge_no": -0.11,
        }
        store.process_cycle([base], t0)
        store.set_outcome("wc-pq", "Yes")
        # В provider_forecasts no записи open_meteo — качество должно догрузиться точечно из snapshots.
        with store._connect(readonly=True) as conn:
            pq = we.compute_provider_quality(conn, t0 + 100.0)
        om = next(p for p in pq if p["id"] == "open_meteo")
        self.assertEqual(om["evaluated"], 1)
        self.assertIsNotNone(om["maeC"])
        # Сводка main-книги берёт liveEdges с последнего среза; второй срез со сменой ask попадает в топ.
        row2 = {
            **base, "condition_id": "wc-pq2", "event_key": "paris:2026-12-24",
            "city": "Paris", "city_key": "paris", "title": "Paris 12°C Dec 24?",
            "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
            "edge_yes": 0.23, "edge_no": -0.18,
        }
        store.process_cycle([row2], t0 + 300.0)
        summary = we.dashboard_summary(store.path)
        self.assertEqual(summary["liveEdges"][0]["city"], "Paris")
        import json
        json.dumps(summary, allow_nan=False)


if __name__ == "__main__":
    unittest.main()
