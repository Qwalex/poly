"""Реальный momoney: синк филлов как у p_fair, решение — гауссов fair_maker, счёт 3."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import momoney
from app import momoney_live as ml
from app import pfair_live as pl
from app import pfair_v2 as pv2
from app.live_clob import _normalize_tick, keep_open_despite_missing


class MockExecutor:
    def __init__(self, balance: float = 35.0) -> None:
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
        self.exchange = type("Ex", (), {"env_suffix": "_3"})()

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
        self.fak_buys.append({"token_id": token_id, "stake_usd": stake_usd, "limit_px": limit_px, "order_id": oid})
        return {
            "ok": True, "status": "filled", "order_id": oid, "filled_usd": stake_usd,
            "shares": sh, "fill_price": px, "balance": self.balance, "allowance": 1_000_000.0, "reason": "",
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

    def fetch_open_order_ids(self) -> set[str]:
        return {k.lower() for k in self.open_orders}

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        wanted = {x.lower() for x in order_ids}
        return [f for f in self.fills_to_return if f["order_id"].lower() in wanted]

    def fetch_order_matched(self, order_id: str) -> dict | None:
        oid = str(order_id or "").strip().lower()
        if oid in self.unknown_orders:
            return None
        extra = self.matched.get(oid) or {}
        shares = float(extra.get("shares") or 0.0)
        price = float(extra.get("price") or 0.0)
        token = str(extra.get("token_id") or "")
        return {
            "order_id": oid,
            "shares": shares,
            "price": price,
            "token_id": token,
            "status": str(extra.get("status") or ("LIVE" if oid in self.open_orders else "CANCELED")),
        }


class TestMomoneyLive(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.ex = MockExecutor()
        self.saved_pfair_ping = pl._ping
        self.saved_mm_ping = ml._ping
        pl._ping = lambda text: None
        ml._ping = lambda text: None
        self.book = ml.MoMoneyLiveBook(self.tmp / "momoney_live.sqlite", executor=self.ex)
        self.book.refresh_wallet()
        self.ws = 1_797_516_000
        self.w = {"up_token": "TU1", "down_token": "TD1", "condition_id": "cond1", "slug": "btc-1h"}
        self.q_eq = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}

    def tearDown(self) -> None:
        pl._ping = self.saved_pfair_ping
        ml._ping = self.saved_mm_ping

    def test_starts_paused_and_uses_account_3(self) -> None:
        self.assertFalse(self.book.is_enabled())
        self.assertEqual(ml.ENV_SUFFIX, "_3")
        self.assertNotEqual(ml.db_path().name, momoney.db_path().name)
        self.assertNotEqual(ml.db_path().name, pl.db_path().name)
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.open_orders, {})
        fresh = ml.CLOBLiveExecutor(env_suffix="_3")
        self.assertEqual(fresh.exchange.env_suffix, "_3")

    def test_enabled_book_places_two_limits(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(len(self.ex.open_orders), 2)

    def test_risk_only_persists_and_keeps_hedge(self) -> None:
        self.book.set_enabled(True)
        def tick(q, offset):
            self.book.apply_tick(self.ws, self.ws+3600, "1h", 60, self.ws+offset,
                                 self.w, q, None, None, None, .5, "gamma_ptb", True)
        tick(self.q_eq, 10)
        up = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(up["order_id"])
        self.ex.matched[up["order_id"]] = dict(status="MATCHED", shares=5, price=.47, token_id="TU1")
        self.book.sync_orders_and_fills()
        tick(self.q_eq, 20)
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.book._pending_fok[("1h", self.ws)] = {"arrive_at": self.ws+25}
        self.book.set_mode("risk_only")
        self.assertFalse(self.book._pending_fok)
        self.assertIn(hedge["order_id"], self.ex.open_orders)
        self.book = ml.MoMoneyLiveBook(self.book.path, self.ex)
        self.assertEqual(self.book.summary()["mode"], "risk_only")
        tick(dict(self.q_eq, down_bid=.41, down_ask=.42), 40)
        self.assertEqual(len(self.ex.fak_buys), 1)
        self.assertEqual(self.book.summary()["unhedgedCount"], 0)
        self.book.apply_tick(self.ws, self.ws+3600, "eth-1h", 60, self.ws+50,
                             self.w, self.q_eq, None, None, None, .5, "gamma_ptb", True)
        self.assertFalse(self.ex.open_orders)
        self.assertFalse(self.ex.cancel_all_calls)

    def test_skips_new_entry_at_18_msk(self) -> None:
        from datetime import datetime, timezone, timedelta

        self.book.set_enabled(True)
        ts = int(datetime(2026, 12, 17, 18, 0, tzinfo=timezone(timedelta(hours=3))).timestamp())
        w = {"up_token": "TU18", "down_token": "TD18", "condition_id": "cond18", "slug": "btc-1h-18"}
        r = self.book.apply_tick(
            ts, ts + 3600, "1h", 60.0, ts + 10.0,
            w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.open_orders, {})
        self.assertTrue(any(e == "skip" for e in r["events"]))

    def test_sync_down_places_nothing(self) -> None:
        self.book.set_enabled(True)
        self.book.sync_healthy = False
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.open_orders, {})

    def test_empty_book_with_live_status_does_not_replace_the_limit(self) -> None:
        self.assertTrue(keep_open_despite_missing({"status": "LIVE", "shares": 0}, 0, 5))
        self.assertTrue(keep_open_despite_missing(None, 0, 5))
        self.assertFalse(keep_open_despite_missing({"status": "CANCELED", "shares": 0}, 0, 5))

        self.book.set_enabled(True)
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        resting = list(self.book.summary()["openOrders"])
        self.assertEqual(len(resting), 2)
        restarted = MockExecutor()
        book2 = ml.MoMoneyLiveBook(self.book.path, executor=restarted)
        with book2._lock, book2._connect() as conn:
            conn.execute("update live_orders set placed_at = ? where status = 'open'", (time.time() - 120.0,))
        for order in resting:
            token = "TU1" if order["side"] == "up" else "TD1"
            restarted.matched[order["order_id"].lower()] = {
                "shares": 0.0,
                "price": float(order["limit_px"]),
                "token_id": token,
                "status": "LIVE",
            }
        book2.sync_orders_and_fills()
        self.assertEqual(len(book2.summary()["openOrders"]), 2)
        book2.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 130.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        self.assertEqual(restarted.open_orders, {})
        self.assertEqual(len(book2.summary()["openOrders"]), 2)

        up = next(o for o in resting if o["side"] == "up")
        oid = up["order_id"].lower()
        restarted.matched[oid] = {
            "shares": float(up["shares"]),
            "price": float(up["limit_px"]),
            "token_id": "TU1",
            "status": "MATCHED",
        }
        book2._match_checked.clear()
        book2.sync_orders_and_fills()
        restarted.fills_to_return.append({
            "fill_key": f"trade:{oid}",
            "trade_id": "trade",
            "order_id": oid,
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(up["shares"]),
            "price": float(up["limit_px"]),
            "taker": False,
        })
        book2._match_checked.clear()
        book2.sync_orders_and_fills()
        held = next(row for row in book2.summary()["open"] if row["side"] == "up")
        self.assertAlmostEqual(float(held["shares"]), float(up["shares"]), places=2)
        self.assertAlmostEqual(float(held["stake"]), float(up["shares"]) * float(up["limit_px"]), places=2)

    def test_hedge_waits_until_the_limit_is_gone(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        up = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(up["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": "main",
            "trade_id": "main",
            "order_id": up["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(up["shares"]),
            "price": float(up["limit_px"]),
            "taker": False,
        })
        self.book.sync_orders_and_fills()
        q_limit = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.55}
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 30.0,
            self.w, q_limit, None, None, None, 0.55, "gamma_ptb", True,
        )
        hedge = next(o for o in self.book.summary()["openOrders"] if o["role"] == "hedge")
        self.ex.keep_open = True
        q_take = {"up_bid": 0.55, "up_ask": 0.56, "down_bid": 0.40, "down_ask": 0.42}
        res = self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 40.0,
            self.w, q_take, None, None, None, 0.55, "gamma_ptb", True,
        )
        self.assertEqual(self.ex.fak_buys, [])
        self.assertTrue(any("hedge wait cancel" in e for e in res["events"]))
        self.assertEqual(hedge["order_id"], next(o["order_id"] for o in self.book.summary()["openOrders"] if o["role"] == "hedge"))

    def test_partial_stop_keeps_unsold_shares(self) -> None:
        self.book.set_enabled(True)
        self.book.apply_tick(
            self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0,
            self.w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True,
        )
        up = next(o for o in self.book.summary()["openOrders"] if o["side"] == "up")
        self.ex.open_orders.pop(up["order_id"], None)
        self.ex.fills_to_return.append({
            "fill_key": "main-stop",
            "trade_id": "main-stop",
            "order_id": up["order_id"],
            "token_id": "TU1",
            "side": "BUY",
            "shares": float(up["shares"]),
            "price": float(up["limit_px"]),
            "taker": False,
        })
        self.book.sync_orders_and_fills()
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
        open_rows = [
            row for row in self.book.summary()["open"]
            if row["side"] == "up" and ":stop:" not in str(row.get("token_id") or "")
        ]
        self.assertEqual(len(open_rows), 1)
        self.assertAlmostEqual(float(open_rows[0]["shares"]), 3.0, places=2)

    def test_fair_is_gaussian_not_student_t(self) -> None:
        spot, strike, sigma, left = 100_200.0, 100_000.0, 8.0, 90.0
        gauss = ml.fair_up(spot, strike, sigma, left)
        paper = momoney.fair_prob_up(spot, strike, sigma, left, min_sigma=max(1e-6, spot * 5e-6))
        student = pv2.fair_prob_up_v2(
            spot, strike, sigma, left,
            min_sigma=max(1e-6, spot * 5e-6),
            use_student_t=True,
            df=pv2.STUDENT_T_DF,
            twap_pad=pv2.TWAP_PAD_SEC,
        )
        self.assertAlmostEqual(gauss, paper, places=6)
        self.assertGreater(abs(gauss - student), 0.01)

    def test_tick_below_cent_is_raised(self) -> None:
        self.assertEqual(_normalize_tick(0.001), 0.01)
        self.assertEqual(_normalize_tick(0.01), 0.01)


if __name__ == "__main__":
    unittest.main()
