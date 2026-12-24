"""Модульные и интеграционные тесты реального движка p_fair+ (app/pfair_live.py)."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import pfair_live as pl


class MockExecutor:
    def __init__(self, balance: float = 37.42) -> None:
        self.balance = balance
        self.seq = 0
        self.open_orders: dict[str, dict] = {}
        self.cancelled: list[str] = []
        self.cancel_all_calls = 0
        self.fills_to_return: list[dict] = []
        self.fak_buys: list[dict] = []
        self.fak_sells: list[dict] = []
        self.depth_usd: float | None = 100.0
        self.keep_open = False
        self.fill_on_cancel: dict | None = None
        self.matched: dict[str, dict] = {}
        self.unknown_orders: set[str] = set()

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
        if self.fill_on_cancel is not None:
            self.fills_to_return.append(self.fill_on_cancel)
            self.fill_on_cancel = None
        return set()

    def ask_depth_usd(self, token_id: str, limit_px: float) -> float | None:
        return self.depth_usd

    def market_buy_fak(self, token_id: str, stake_usd: float, limit_px: float, slippage: float | None = None) -> dict:
        self.seq += 1
        oid = f"0xfakb{self.seq}"
        px = round(limit_px, 2)
        sh = round(stake_usd / px, 4)
        self.balance = max(0.0, self.balance - stake_usd)
        rec = {"token_id": token_id, "stake_usd": stake_usd, "limit_px": limit_px, "order_id": oid}
        self.fak_buys.append(rec)
        return {
            "ok": True,
            "status": "filled",
            "order_id": oid,
            "filled_usd": stake_usd,
            "shares": sh,
            "fill_price": px,
            "balance": self.balance,
            "allowance": 1_000_000.0,
            "reason": "",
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
            "ok": True,
            "status": "filled",
            "order_id": oid,
            "proceeds_usd": proceeds,
            "shares": sold,
            "fill_price": min_px,
            "reason": "",
        }

    def fetch_open_order_ids(self) -> set[str]:
        return {k.lower() for k in self.open_orders}

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        wanted = {x.lower() for x in order_ids}
        return [f for f in self.fills_to_return if f["order_id"].lower() in wanted]

    def fetch_order_matched(self, order_id: str) -> dict | None:
        oid = str(order_id or "").strip().lower()
        if oid in self.unknown_orders:
            return None
        shares = 0.0
        price = 0.0
        token = ""
        for fill in self.fills_to_return:
            if str(fill.get("order_id") or "").lower() != oid:
                continue
            shares += float(fill.get("shares") or 0.0)
            price = float(fill.get("price") or price)
            token = str(fill.get("token_id") or token)
        extra = self.matched.get(oid)
        if extra:
            shares = max(shares, float(extra.get("shares") or 0.0))
            price = float(extra.get("price") or price or 0.0)
            token = str(extra.get("token_id") or token)
        return {"order_id": oid, "shares": shares, "price": price, "token_id": token,
                "status": "LIVE" if oid in self.open_orders else "CANCELED"}


class TestPFairLiveBook(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.ex = MockExecutor(balance=37.42)
        self.saved_ping = pl._ping
        self.sent: list[str] = []
        pl._ping = self.sent.append
        self.book = pl.PFairLiveBook(self.tmp / "pfair_live.sqlite", executor=self.ex)
        self.book.set_enabled(True)
        self.book.refresh_wallet()
        self.ws = 1_797_516_000
        self.w = {"up_token": "TU1", "down_token": "TD1", "condition_id": "cond1", "slug": "btc-1h"}
        self.q_eq = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}

    def tearDown(self) -> None:
        pl._ping = self.saved_ping

    def test_place_fill_lock_and_settle(self) -> None:
        # 1. На официальном gamma_ptb выставляются 2 входные лимитки (Up + Down)
        r = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.open_orders), 2)
        s0 = self.book.summary()
        self.assertEqual(len(s0["openOrders"]), 2)
        up_ord = next(o for o in s0["openOrders"] if o["side"] == "up")
        dn_ord = next(o for o in s0["openOrders"] if o["side"] == "down")

        # 2. Исполняется входная лимитка Up -> встречная входная лимитка Down снимается автоматически!
        self.ex.open_orders.pop(up_ord["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": "t1:up",
            "trade_id": "t1",
            "order_id": up_ord["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": 5.0,
            "price": up_ord["limit_px"],
            "taker": False,
        })
        sync_res = self.book.sync_orders_and_fills()
        self.assertEqual(sync_res["fills"], 1)
        self.assertIn(dn_ord["order_id"], self.ex.cancelled)
        s1 = self.book.summary()
        self.assertEqual(len(s1["open"]), 1)
        self.assertEqual(s1["unhedgedCount"], 1)

        # 3. Повторный синк идемпотентен (fill_key не дублируется)
        self.assertEqual(self.book.sync_orders_and_fills()["fills"], 0)
        self.assertEqual(len(self.book.summary()["open"]), 1)

        # 4. Ask Down даёт выгодную пару <= 0.90 -> срабатывает немедленный тейкер-хедж FAK и фиксируется замок!
        q_hedge = {"up_bid": 0.56, "up_ask": 0.57, "down_bid": 0.41, "down_ask": 0.42}
        rh = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 20.0,
            self.w, q_hedge, None, None, None, 0.57, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_buys), 1)
        self.assertTrue(any("lock" in e for e in rh["events"]))
        s2 = self.book.summary()
        self.assertEqual(len(s2["open"]), 2)
        self.assertEqual(s2["unhedgedCount"], 0)  # замок собран -> слот свободен!

        # 5. Резолв в конце часа закрывает обе ноги с гарантированным плюсом
        closed = self.book.settle_batch([("TU1", "TU1"), ("TD1", "TU1")])
        self.assertEqual(closed, 2)
        s3 = self.book.summary()
        self.assertEqual(len(s3["open"]), 0)
        self.assertEqual(s3["windowsClosed"], 1)
        self.assertGreater(s3["closedPnl"], 0.10)

    def test_pause_cancels_only_owned_and_blocks_new_orders(self) -> None:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.open_orders), 2)
        self.ex.open_orders["other-book"] = {}
        self.book.set_enabled(False)
        self.assertEqual(self.ex.cancel_all_calls, 0)
        self.assertEqual(list(self.ex.open_orders), ["other-book"])
        self.assertEqual(self.book.cancel_all_open_orders(), 0)
        self.assertEqual(len(self.ex.cancelled), 2)
        self.assertFalse(self.book.is_enabled())

        # Пока на паузе — новые ордера не выставляются
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 25.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(list(self.ex.open_orders), ["other-book"])

    def test_archive_does_not_create_db_or_touch_executor(self) -> None:
        path = self.tmp / "empty" / "book.sqlite"
        archive = pl.PFairLiveBook(path, self.ex, archive=True)
        self.assertTrue(archive.summary()["archive"])
        self.assertFalse(path.parent.exists())
        archive = pl.PFairLiveBook(self.book.path, self.ex, archive=True)
        self.assertFalse(archive.summary()["enabled"])
        with self.assertRaises(RuntimeError):
            archive.set_enabled(False)
        self.assertTrue(self.book.is_enabled())

    def test_pending_cancel_survives_hard_stop(self) -> None:
        self.book.apply_tick(self.ws, self.ws+3600, "1h", 60, self.ws+10,
                             self.w, self.q_eq, None, None, None, .50, "gamma_ptb", True)
        self.ex.keep_open = True
        state = self.book.set_enabled(False)
        self.assertEqual(state["cancelPending"], 2)
        self.assertEqual(len(state["openOrders"]), 2)
        self.ex.keep_open = False
        self.assertEqual(self.book.cancel_all_open_orders(), 2)
        self.assertEqual(self.book.summary()["cancelPending"], 0)

    def test_partial_trade_and_matched_are_cumulative_even_after_repair(self) -> None:
        self.book.apply_tick(self.ws, self.ws+3600, "1h", 60, self.ws+10,
                             self.w, self.q_eq, None, None, None, .50, "gamma_ptb", True)
        order = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        oid = order["order_id"]
        self.ex.matched[oid] = {"shares": 2., "price": .46, "token_id": "TU1"}
        self.book.sync_orders_and_fills()
        for key, size, expected in [("t1", 2., 2.), ("t2", 1.5, 3.5), ("t3", 1.5, 5.)]:
            self.ex.fills_to_return.append(dict(fill_key=key, order_id=oid, shares=size, price=.46))
            self.book.sync_orders_and_fills()
            with self.book._connect() as conn:
                self.assertEqual(self.book._repair_double_booked_conn(conn), 0)
            self.assertAlmostEqual(self.book.summary()["open"][0]["shares"], expected)

    def test_net_lock_and_late_fill(self) -> None:
        self._open_main(self.q_eq, .50)
        with self.book._connect() as conn:
            def buy(token, side, price, shares):
                self.book._record_position_fill_conn(
                    conn, start_ts=self.ws, frame="1h", condition_id="cond1", slug="btc",
                    token_id=token, side=side, price=price, stake=price*shares, shares=shares,
                    role="hedge", taker=True, order_id="test")
                return self.book._check_and_mark_lock_conn(conn, self.ws, "1h")
            self.assertGreater(buy("TD1","down",.52,5), 0)
            # Остаток до комиссий 0,005 $, после комиссий он отрицательный.
            self.assertIsNone(buy("TU1","up",.19,.5))
            self.assertFalse(self.book._window_state_conn(conn,self.ws,"1h").get("merged"))
        self.assertEqual(self.book.summary()["unhedgedCount"], 1)

    def test_sync_failure_and_stale_quotes_block_orders(self) -> None:
        self._open_main(self.q_eq,.50)
        q = {"up_bid":.56,"up_ask":.57,"down_bid":.40,"down_ask":.42}
        def tick():
            self.book.apply_tick(self.ws,self.ws+3600,"1h",60,self.ws+30,
                                 self.w,q,None,None,None,.55,"gamma_ptb",True)
        self.ex.fetch_quotes = lambda tokens: {"TD1": {"bid":.49, "ask":.55}}
        tick()
        self.assertFalse(self.ex.fak_buys)
        self.ex.fetch_quotes = lambda tokens: {"TD1": {"bid":.40, "ask":.42}}
        self.book.sync_orders_and_fills = lambda: (_ for _ in ()).throw(RuntimeError("offline"))
        tick()
        self.assertFalse(self.ex.fak_buys)
        self.assertFalse(self.book.sync_healthy)

    def test_sell_fee_once(self) -> None:
        from app.live_clob import _stop_proceeds
        gross = {"proceeds_usd": 1., "fill_price": .20}
        net = dict(gross, gross_usd=1., proceeds_usd=.992)
        for item in (gross, net):
            value, fee = _stop_proceeds(item, 5, "1h")
            self.assertAlmostEqual(value,.992)
            self.assertAlmostEqual(fee,.008)

    def test_stop_sell_after_30s_confirm(self) -> None:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        up_ord = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(up_ord["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": "tstop:up",
            "trade_id": "tstop",
            "order_id": up_ord["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": 5.0,
            "price": up_ord["limit_px"],
            "taker": False,
        })
        self.book.sync_orders_and_fills()

        # Помечаем opened_at в прошлом (> STOP_GRACE_SEC)
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update positions set opened_at = '2026-12-17T00:00:00+00:00' where token_id = 'TU1'")

        q_crash = {"up_bid": 0.11, "up_ask": 0.12, "down_bid": 0.87, "down_ask": 0.89}
        # Первый тик на 0.11 -> ждём подтверждение 30 с
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 100.0,
            self.w, q_crash, None, None, None, 0.10, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_sells), 0)

        # Через 31 с -> срабатывает реальная стоп-продажа FAK SELL
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 131.0,
            self.w, q_crash, None, None, None, 0.10, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_sells), 1)
        self.assertEqual(len(self.book.summary()["open"]), 0)
        self.assertLess(self.book.summary()["closedPnl"], 0.0)

    def _open_main(self, quote: dict, fair: float) -> dict:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, quote, None, None, None, fair, "gamma_ptb", True,
        )
        order = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(order["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": f"main:{order['order_id']}",
            "trade_id": "main",
            "order_id": order["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(order["shares"]),
            "price": float(order["limit_px"]),
            "taker": False,
        })
        self.book.sync_orders_and_fills()
        return order

    def test_taker_waits_until_resting_hedge_is_cancelled(self) -> None:
        self._open_main(self.q_eq, 0.50)
        # Ask второй стороны дороже потолка — ставится лимитка хеджа, тейкера нет.
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = [o for o in self.book.summary()["openOrders"] if o["role"] == "hedge"]
        self.assertEqual(len(hedge), 1)
        self.ex.keep_open = True
        before = len(self.ex.fak_buys)
        q_take = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.42}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_buys), before)
        self.assertTrue(any("hedge wait cancel" in e for e in res["events"]))
        self.assertEqual(len(self.book.summary()["open"]), 1)

    def test_fill_during_cancel_does_not_send_second_hedge(self) -> None:
        order = self._open_main(self.q_eq, 0.50)
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.ex.fill_on_cancel = {
            "fill_key": "hedge-fill",
            "trade_id": "hedge",
            "order_id": hedge["order_id"],
            "token_id": "TD1",
            "side": "BUY",
            "shares": 5.0,
            "price": float(hedge["limit_px"]),
            "taker": False,
        }
        q_take = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.42}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.fak_buys, [])
        self.assertFalse(any(e.startswith("taker hedge") for e in res["events"]))
        sides = {row["side"] for row in self.book.summary()["open"]}
        self.assertEqual(sides, {"up", "down"})
        self.assertEqual(self.book.summary()["unhedgedCount"], 0)
        self.assertNotEqual(order["order_id"], hedge["order_id"])

    def test_size_matched_on_cancel_is_booked_without_a_trade(self) -> None:
        self._open_main(self.q_eq, 0.50)
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.ex.open_orders.pop(hedge["order_id"], None)
        self.ex.matched[hedge["order_id"].lower()] = {
            "shares": float(hedge["shares"]),
            "price": float(hedge["limit_px"]),
            "token_id": "TD1",
        }
        q_take = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.42}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.fak_buys, [])
        self.assertFalse(any(e.startswith("taker hedge") for e in res["events"]))
        down = next(row for row in self.book.summary()["open"] if row["side"] == "down")
        self.assertAlmostEqual(float(down["shares"]), float(hedge["shares"]), places=2)

    def test_unknown_match_keeps_the_limit_and_blocks_taker(self) -> None:
        self._open_main(self.q_eq, 0.50)
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.ex.open_orders.pop(hedge["order_id"], None)
        self.ex.unknown_orders.add(hedge["order_id"].lower())
        q_take = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.42}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.fak_buys, [])
        self.assertTrue(any("hedge wait cancel" in e for e in res["events"]))
        still = [o for o in self.book.summary()["openOrders"] if o["order_id"] == hedge["order_id"]]
        self.assertEqual(len(still), 1)

    def test_cancelled_limit_is_reread_until_the_window_ends(self) -> None:
        start = int(time.time()) // 3600 * 3600
        with self.book._lock, self.book._connect() as conn:
            conn.execute(
                """insert into live_orders (
                     order_id, start_ts, frame, condition_id, slug, token_id,
                     side, limit_px, shares, filled_shares, role, placed_at, status, reason
                   ) values ('0xlate', ?, '1h', 'cond1', 'btc-1h', 'TD1',
                             'down', 0.42, 5, 0, 'hedge', ?, 'cancelled', 'снят биржей / истёк')""",
                (start, time.time()),
            )
        self.ex.matched["0xlate"] = {"shares": 5.0, "price": 0.42, "token_id": "TD1"}
        self.book._match_checked.clear()
        synced = self.book.sync_orders_and_fills()
        self.assertEqual(synced["fills"], 1)
        down = next(row for row in self.book.summary()["open"] if row["side"] == "down")
        self.assertAlmostEqual(float(down["shares"]), 5.0, places=2)
        self.book._match_checked.clear()
        again = self.book.sync_orders_and_fills()
        self.assertEqual(again["fills"], 0)
        down_again = next(row for row in self.book.summary()["open"] if row["side"] == "down")
        self.assertAlmostEqual(float(down_again["shares"]), 5.0, places=2)

    def test_match_after_close_does_not_rewrite_the_position(self) -> None:
        self._open_main(self.q_eq, 0.50)
        self.book.settle_batch([("TU1", "TD1")])
        closed_pnl = self.book.summary()["closedPnl"]
        start = int(time.time()) // 3600 * 3600
        with self.book._lock, self.book._connect() as conn:
            conn.execute(
                """insert into live_orders (
                     order_id, start_ts, frame, condition_id, slug, token_id,
                     side, limit_px, shares, filled_shares, role, placed_at, status, reason
                   ) values ('0xlate2', ?, '1h', 'cond1', 'btc-1h', 'TU1',
                             'up', 0.50, 5, 0, 'entry', ?, 'cancelled', 'снят биржей / истёк')""",
                (start, time.time()),
            )
        self.ex.matched["0xlate2"] = {"shares": 5.0, "price": 0.50, "token_id": "TU1"}
        self.book._match_checked.clear()
        self.book.sync_orders_and_fills()
        summary = self.book.summary()
        self.assertEqual(summary["open"], [])
        self.assertAlmostEqual(summary["closedPnl"], closed_pnl, places=4)

    def test_partial_book_buys_only_size_that_keeps_the_lock(self) -> None:
        quote = {"up_bid": 0.20, "up_ask": 0.29, "down_bid": 0.70, "down_ask": 0.80}
        self._open_main(quote, 0.30)
        self.ex.depth_usd = 1.50
        q_take = {"up_bid": 0.48, "up_ask": 0.49, "down_bid": 0.49, "down_ask": 0.50}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_buys), 1)
        self.assertAlmostEqual(self.ex.fak_buys[0]["stake_usd"], 1.50, places=2)
        self.assertTrue(any("taker hedge" in e for e in res["events"]))
        self.assertEqual(self.book.summary()["unhedgedCount"], 0)

    def test_trade_after_size_matched_does_not_double_shares(self) -> None:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        order = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        oid = order["order_id"]
        self.ex.matched[oid.lower()] = {
            "shares": float(order["shares"]),
            "price": float(order["limit_px"]),
            "token_id": "TU1",
        }
        self.book.sync_orders_and_fills()
        up = next(row for row in self.book.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(up["shares"]), float(order["shares"]), places=2)

        self.ex.fills_to_return.append({
            "fill_key": f"trade:{oid}",
            "trade_id": "trade",
            "order_id": oid,
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(order["shares"]),
            "price": float(order["limit_px"]),
            "taker": False,
        })
        self.book._match_checked.clear()
        self.book.sync_orders_and_fills()
        up_again = next(row for row in self.book.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(up_again["shares"]), float(order["shares"]), places=2)
        self.assertAlmostEqual(float(up_again["stake"]), float(order["shares"]) * float(order["limit_px"]), places=2)

    def test_requote_does_not_place_second_hedge_after_fill(self) -> None:
        self._open_main(self.q_eq, 0.50)
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.ex.fill_on_cancel = {
            "fill_key": "hedge-requote",
            "trade_id": "hedge-requote",
            "order_id": hedge["order_id"],
            "token_id": "TD1",
            "side": "BUY",
            "shares": float(hedge["shares"]),
            "price": float(hedge["limit_px"]),
            "taker": False,
        }
        q_move = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.36, "down_ask": 0.55}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_move, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertFalse(any(e.startswith("place hedge") for e in res["events"]))
        down_orders = [o for o in self.book.summary()["openOrders"] if o["side"] == "down"]
        self.assertEqual(down_orders, [])
        down = next(row for row in self.book.summary()["open"] if row["side"] == "down")
        self.assertAlmostEqual(float(down["shares"]), float(hedge["shares"]), places=2)

    def test_repair_drops_duplicate_fill_once(self) -> None:
        start = self.ws
        with self.book._lock, self.book._connect() as conn:
            conn.execute(
                """insert into live_orders (
                     order_id, start_ts, frame, condition_id, slug, token_id,
                     side, limit_px, shares, filled_shares, role, placed_at, status, reason
                   ) values ('0xdup', ?, '1h', 'cond1', 'btc-1h', 'TU1',
                             'up', 0.46, 5, 10, 'entry', ?, 'filled', 'исполнено 10.00')""",
                (start, float(start)),
            )
            conn.execute(
                """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at)
                   values ('order-matched:0xdup:5.0000', '0xdup', 'TU1', 5, 0.46, 2.3, 0, 't1')"""
            )
            conn.execute(
                """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at)
                   values ('trade:0xdup', '0xdup', 'TU1', 5, 0.46, 2.3, 0, 't2')"""
            )
            conn.execute(
                """insert into positions (
                     token_id, start_ts, frame, condition_id, slug, side, role,
                     price, shares, stake, fee, mark, opened_at, status, order_id
                   ) values ('TU1', ?, '1h', 'cond1', 'btc-1h', 'up', 'main',
                             0.46, 10, 4.6, 0, 0.46, 't1', 'open', '0xdup')""",
                (start,),
            )
            conn.execute(
                """insert into entries (start_ts, frame, kind, reason, created_at)
                   values (?, '1h', 'merged', 'замок', 't1')""",
                (start,),
            )
            n = self.book._repair_double_booked_conn(conn)
        self.assertEqual(n, 1)
        up = next(row for row in self.book.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(up["shares"]), 5.0, places=2)
        self.assertAlmostEqual(float(up["stake"]), 2.3, places=2)
        with self.book._lock, self.book._connect() as conn:
            again = self.book._repair_double_booked_conn(conn)
        self.assertEqual(again, 0)
        up_again = next(row for row in self.book.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(up_again["shares"]), 5.0, places=2)

    def test_tick_below_cent_is_raised(self) -> None:
        self.assertEqual(pl._normalize_tick(0.001), 0.01)
        self.assertEqual(pl._normalize_tick(0.01), 0.01)

    def test_snipe_skips_when_resting_limit_already_filled(self) -> None:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        up = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(up["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": "late-entry",
            "trade_id": "late-entry",
            "order_id": up["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(up["shares"]),
            "price": float(up["limit_px"]),
            "taker": False,
        })
        self.book._pending_fok[("1h", self.ws)] = {
            "side": "up",
            "limit_px": 0.55,
            "p_fair": 0.60,
            "strike_source": "gamma_ptb",
            "arrive_at": self.ws + 20.0,
        }
        q = {"up_bid": 0.48, "up_ask": 0.49, "down_bid": 0.50, "down_ask": 0.51}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 20.0,
            self.w, q, None, None, None, 0.60, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.fak_buys, [])
        self.assertTrue(any("snipe skip" in e for e in res["events"]))
        held = next(row for row in self.book.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(held["shares"]), float(up["shares"]), places=2)

    def test_partial_stop_keeps_the_unsold_shares(self) -> None:
        self._open_main(self.q_eq, 0.50)
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update positions set opened_at = '2026-12-17T00:00:00+00:00' where token_id = 'TU1'")
        self.ex.sell_fill_shares = 2.0
        q_crash = {"up_bid": 0.11, "up_ask": 0.12, "down_bid": 0.87, "down_ask": 0.89}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 100.0,
            self.w, q_crash, None, None, None, 0.10, "gamma_ptb", True,
        )
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 131.0,
            self.w, q_crash, None, None, None, 0.10, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.fak_sells), 1)
        open_rows = [row for row in self.book.summary()["open"] if row["side"] == "up" and ":stop:" not in str(row.get("token") or row.get("token_id") or "")]
        self.assertEqual(len(open_rows), 1)
        self.assertAlmostEqual(float(open_rows[0]["shares"]), 3.0, places=2)
        self.assertLess(self.book.summary()["closedPnl"], 0.0)

    def test_skips_new_entry_at_18_msk(self) -> None:
        from datetime import datetime, timedelta, timezone

        ts = int(datetime(2026, 12, 17, 18, 0, tzinfo=timezone(timedelta(hours=3))).timestamp())
        w = {"up_token": "TU18", "down_token": "TD18", "condition_id": "cond18", "slug": "btc-1h-18"}
        r = self.book.apply_tick(
            ts, ts + 3600, "1h", 60.0, ts + 10.0,
            w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.open_orders, {})
        self.assertTrue(any(e == "skip" for e in r["events"]))

    def test_live_adverse_selection_margins_and_fok_edge(self) -> None:
        self.assertEqual(pl.SYNC_INTERVAL_SEC, 0.5)
        # 1. Входная лимитка ставится с запасом 0.04 от p_fair (0.50 -> 0.46), а не 0.03 (0.47).
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        up = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.assertAlmostEqual(float(up["limit_px"]), 0.46, places=2)

        # 2. Просадка p_fair до 0.475 (зазор 0.015 < LIVE_CANCEL_PAD 0.02) снимает лимитку сразу.
        q_drop = {"up_bid": 0.47, "up_ask": 0.48, "down_bid": 0.51, "down_ask": 0.52}
        r_cancel = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 11.0,
            self.w, q_drop, None, None, None, 0.475, "gamma_ptb", True,
        )
        self.assertIn(up["order_id"], self.ex.cancelled)
        self.assertTrue(any("adverse selection" in e for e in r_cancel["events"]))

        # 3. FOK-снайп не срабатывает при крае 0.04 (< 0.05) и срабатывает при крае 0.05.
        self.book.set_enabled(False)
        book_snipe = pl.PFairLiveBook(self.tmp / "pfair_live_snipe.sqlite", executor=MockExecutor(balance=37.42))
        self.assertFalse(book_snipe.is_enabled())
        book_snipe.set_enabled(True)
        book_snipe.refresh_wallet()
        q_4c = {"up_bid": 0.45, "up_ask": 0.46, "down_bid": 0.53, "down_ask": 0.54}
        book_snipe.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, q_4c, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(book_snipe._pending_fok, {})

        q_5c = {"up_bid": 0.44, "up_ask": 0.45, "down_bid": 0.54, "down_ask": 0.55}
        r_snipe = book_snipe.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 12.0,
            self.w, q_5c, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertIn(("1h", self.ws), book_snipe._pending_fok)
        self.assertTrue(any("queue fok up <=0.45" in e for e in r_snipe["events"]))


if __name__ == "__main__":
    unittest.main()
