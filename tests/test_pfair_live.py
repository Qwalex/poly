"""Модульные и интеграционные тесты реального движка p_fair+ (app/pfair_live.py)."""

from __future__ import annotations

import sys
import tempfile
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

    def market_buy_fak(self, token_id: str, stake_usd: float, limit_px: float) -> dict:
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
        proceeds = round(shares * min_px, 4)
        self.balance += proceeds
        self.fak_sells.append({"token_id": token_id, "shares": shares, "min_px": min_px, "order_id": oid})
        return {
            "ok": True,
            "status": "filled",
            "order_id": oid,
            "proceeds_usd": proceeds,
            "shares": shares,
            "fill_price": min_px,
            "reason": "",
        }

    def fetch_open_order_ids(self) -> set[str]:
        return {k.lower() for k in self.open_orders}

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        wanted = {x.lower() for x in order_ids}
        return [f for f in self.fills_to_return if f["order_id"].lower() in wanted]


class TestPFairLiveBook(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.ex = MockExecutor(balance=37.42)
        self.saved_ping = pl._ping
        self.sent: list[str] = []
        pl._ping = self.sent.append
        self.book = pl.PFairLiveBook(self.tmp / "pfair_live.sqlite", executor=self.ex)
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

    def test_pause_cancels_all_and_blocks_new_orders(self) -> None:
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.open_orders), 2)
        self.book.set_enabled(False)
        self.assertEqual(self.ex.cancel_all_calls, 1)
        self.assertEqual(len(self.ex.open_orders), 0)
        self.assertFalse(self.book.is_enabled())

        # Пока на паузе — новые ордера не выставляются
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 25.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.open_orders), 0)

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


if __name__ == "__main__":
    unittest.main()
