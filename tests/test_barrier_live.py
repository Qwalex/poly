"""Реальный Deribit IV (Счёт 2): правила входа, пауза, risk-only, филлы, guard кошелька."""

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import barrier_engine as be
from app import barrier_live as bl


def _row(now: float, **over) -> dict:
    base = {
        "condition_id": "b1", "asset": "BTC", "direction": "reach", "strike": 60000.0, "horizon": "7d",
        "expiry_ts": int(now + 5 * 86400), "expiry_date": "2027-01-01", "hours_left": 120.0,
        "title": "Will Bitcoin reach $60,000?", "yes_token": "ty1", "no_token": "tn1", "liq": 20000.0,
        "spot": 48000.0, "iv": 0.55, "p_fair_yes": 0.60,
        "yes_bid": 0.55, "yes_ask": 0.58, "no_bid": 0.41, "no_ask": 0.42,
        "edge_yes": 0.02, "edge_no": -0.02, "ts": now,
    }
    base.update(over)
    return base


class MockExecutor:
    def __init__(self, balance: float = 42.0) -> None:
        self.balance = balance
        self.open_orders: dict[str, dict] = {}
        self.cancelled: list[str] = []
        self.placed: list[dict] = []
        self.fak_buys: list[dict] = []
        self.seq = 0
        self.matched: dict[str, dict] = {}
        self.fills: list[dict] = []
        self.quotes: dict[str, dict] = {
            "ty1": {"bid": 0.55, "ask": 0.58},
            "tn1": {"bid": 0.41, "ask": 0.42},
        }
        self.balances: dict[str, float] = {}
        self.keep_open = False

    def place_limit_buy(self, token_id: str, price: float, shares: float) -> dict:
        self.seq += 1
        oid = f"0xord{self.seq}"
        self.open_orders[oid] = {"token_id": token_id, "price": price, "shares": shares}
        self.placed.append({"token_id": token_id, "price": price, "shares": shares, "order_id": oid})
        return {"ok": True, "status": "live", "order_id": oid, "reason": ""}

    def cancel_order(self, order_id: str) -> dict:
        self.cancelled.append(order_id)
        self.open_orders.pop(order_id, None)
        return {"ok": True, "reason": ""}

    def confirm_cancelled(self, order_ids: list[str]) -> set[str]:
        ids = [str(x).strip() for x in order_ids if str(x).strip()]
        if self.keep_open:
            return {oid.lower() for oid in ids}
        for oid in ids:
            self.cancel_order(oid)
        return set()

    def fetch_open_orders(self) -> list[dict] | None:
        return [
            {"order_id": oid, "token_id": o.get("token_id"), "id": oid, "asset_id": o.get("token_id")}
            for oid, o in self.open_orders.items()
        ]

    def fetch_open_order_ids(self) -> set[str] | None:
        return {oid.lower() for oid in self.open_orders}

    def fetch_order_matched(self, order_id: str) -> dict | None:
        return self.matched.get(str(order_id).lower())

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        wanted = {str(o).lower() for o in order_ids}
        return [f for f in self.fills if str(f.get("order_id") or "").lower() in wanted]

    def fetch_quotes(self, token_ids: list[str]) -> dict[str, dict]:
        return {str(t): dict(self.quotes.get(str(t)) or {}) for t in token_ids if self.quotes.get(str(t))}

    def conditional_balance(self, token_id: str) -> float | None:
        return float(self.balances.get(str(token_id), 0.0))

    def balance_now(self) -> dict:
        return {"ok": True, "balance": self.balance, "allowance": 1_000_000.0, "message": "ok"}

    def market_buy_fak(self, token_id: str, stake_usd: float, limit_px: float, slippage: float | None = None) -> dict:
        self.seq += 1
        oid = f"0xfak{self.seq}"
        px = float(limit_px)
        sh = round(float(stake_usd) / max(px, 1e-6), 2)
        self.fak_buys.append({"token_id": token_id, "stake": stake_usd, "limit_px": limit_px, "order_id": oid})
        return {
            "ok": True, "status": "filled", "order_id": oid, "filled_usd": float(stake_usd),
            "shares": sh, "fill_price": px, "balance": self.balance, "allowance": 1_000_000.0, "reason": "",
        }


class BarrierLiveBookTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.ex = MockExecutor()
        self.book = bl.BarrierLiveBook(self.folder / "barrier_live.sqlite", executor=self.ex)
        self.book.source_path = self.folder / "barrier.sqlite"
        self.book.sync_budget()

    def _enable(self) -> None:
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set enabled = 1, wallet_balance = 42.0 where id = 1")

    def test_disabled_by_default_and_uses_account_2(self) -> None:
        s = self.book.summary()
        self.assertFalse(s["enabled"])
        self.assertEqual(s["meta"]["envSuffix"], "_2")
        self.assertEqual(bl.ENV_SUFFIX, "_2")
        self.assertEqual(s["budget"], 42.0)
        self.assertEqual(s["limits"]["pxMin"], 0.12)
        self.assertEqual(s["limits"]["pxMax"], 0.82)

    def test_paused_does_not_place_order(self) -> None:
        now = time.time()
        res = self.book.apply_snapshot_cycle([_row(now)], now, now)
        self.assertEqual(res["placed"], 0)
        self.assertEqual(res["taker"], 0)
        self.assertEqual(self.ex.placed, [])
        self.assertEqual(self.ex.fak_buys, [])
        with self.book._connect(readonly=True) as conn:
            self.assertEqual(conn.execute("select count(*) from live_orders").fetchone()[0], 0)

    def test_enabled_places_post_only_maker_with_margin(self) -> None:
        self._enable()
        self.ex.quotes["ty1"] = {"bid": 0.55, "ask": 0.58}
        now = time.time()
        rows = [_row(now)]
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": rows[0]})[0]
        self.assertEqual(plan["kind"], "maker")
        self.assertEqual(plan["side"], "Yes")
        self.assertAlmostEqual(plan["px"], 0.55, places=6)
        # Прямой вызов исполнения с моком биржи: ставит лимитку post_only по bid.
        res = self.book._place_maker(self.ex, plan, plan["px"], plan["stake"], plan["shares"])
        self.assertTrue(res)
        self.assertEqual(len(self.ex.placed), 1)
        self.assertAlmostEqual(self.ex.placed[0]["price"], 0.55, places=6)

    def test_taker_requires_ask_edge_8c(self) -> None:
        self._enable()
        now = time.time()
        # Тейкер: p_fair 0.72, ask 0.58 -> edge 14 ¢ >= 8 ¢.
        row_t = _row(now, condition_id="b2", yes_token="ty2", no_token="tn2", p_fair_yes=0.72,
                     yes_bid=0.55, yes_ask=0.58, no_bid=0.41, no_ask=0.44, edge_yes=0.14, edge_no=-0.04)
        with self.book._lock, self.book._connect() as conn:
            plans = self.book.plan_entries_conn(conn, {"b2": row_t})
        self.assertEqual(len(plans), 1)
        self.assertEqual(plans[0]["kind"], "taker")
        self.assertEqual(plans[0]["side"], "Yes")
        # Тейкер через мок FAK.
        res = self.book._place_taker(self.ex, plans[0], plans[0]["stake"], 0.58)
        self.assertTrue(res)
        self.assertEqual(len(self.ex.fak_buys), 1)
        with self.book._connect(readonly=True) as conn:
            pos = dict(conn.execute("select * from positions where token_id = 'ty2'").fetchone())
            order = dict(conn.execute("select * from live_orders where token_id = 'ty2'").fetchone())
        self.assertEqual(pos["trigger"], "taker_8c")
        self.assertGreater(pos["fee"], 0.0)
        self.assertEqual(order["status"], "filled")
        # Повторный _place_taker не удваивает позицию (отдельный резерв не нужен: тест на дубль ниже).

    def test_plan_parity_with_paper_engine(self) -> None:
        self._enable()
        now = time.time()
        paper = be.BarrierStore(self.folder / "paper.sqlite")
        row = _row(now)
        res_p = paper.process_cycle([row], now)
        self.assertEqual(res_p["placed"], 1)
        with paper._connect(readonly=True) as conn:
            p_order = dict(conn.execute("select * from paper_orders").fetchone())
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": row})[0]
        self.assertEqual(plan["side"], p_order["side"])
        self.assertAlmostEqual(plan["px"], float(p_order["limit_px"]), places=9)

    def test_stale_snapshot_goes_risk_only_and_cancels_orders(self) -> None:
        self._enable()
        now = time.time()
        row = _row(now)
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": row})[0]
        self.assertTrue(self.book._place_maker(self.ex, plan, plan["px"], plan["stake"], plan["shares"]))
        self.assertEqual(len(self.ex.open_orders), 1)
        old = now - bl.SNAPSHOT_STALE_SEC - 10.0
        res = self.book.apply_snapshot_cycle([_row(old)], now, old)
        self.assertTrue(res["riskMode"])
        self.assertTrue(self.book.summary()["riskMode"])
        with self.book._connect(readonly=True) as conn:
            open_n = conn.execute("select count(*) from live_orders where status = 'open'").fetchone()[0]
        self.assertEqual(open_n, 0)
        # Свежий снимок снова выводит из risk-only.
        res2 = self.book.apply_snapshot_cycle([_row(now)], now, now)
        self.assertFalse(res2["riskMode"])

    def test_fill_from_size_matched_and_tape_counted_once(self) -> None:
        self._enable()
        now = time.time()
        row = _row(now)
        ex = self.ex
        # Переключим стакан так, чтобы запрет post_only не мешал: план и заявка идут напрямую.
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": row})[0]
        self.assertTrue(self.book._place_maker(ex, plan, plan["px"], plan["stake"], plan["shares"]))
        oid = ex.placed[0]["order_id"]
        # Трейд в ленте: 2 шара @ 0.55.
        ex.fills.append({"fill_key": "t1:oid", "order_id": oid, "token_id": "ty1", "side": "BUY", "shares": 2.0, "price": 0.55})
        self.book.sync_orders_and_fills()
        with self.book._connect(readonly=True) as conn:
            pos = dict(conn.execute("select * from positions where token_id = 'ty1'").fetchone())
        self.assertAlmostEqual(pos["shares"], 2.0, places=6)
        # size_matched сообщает те же 2 шара — второй раз не пишем.
        ex.matched[oid.lower()] = {"order_id": oid.lower(), "shares": 2.0, "price": 0.55, "status": "LIVE"}
        self.book.sync_orders_and_fills(force_match=True)
        with self.book._connect(readonly=True) as conn:
            pos2 = dict(conn.execute("select * from positions where token_id = 'ty1'").fetchone())
            self.assertAlmostEqual(pos2["shares"], 2.0, places=6)
        # Заявка добрала до 5 шаров: size_matched 5, лента уже дала 2 -> пишем +3.
        plan_sh = float(ex.open_orders[oid]["shares"])
        ex.matched[oid.lower()] = {"order_id": oid.lower(), "shares": plan_sh, "price": 0.55, "status": "MATCHED"}
        self.book.sync_orders_and_fills(force_match=True)
        with self.book._connect(readonly=True) as conn:
            pos3 = dict(conn.execute("select * from positions where token_id = 'ty1'").fetchone())
        self.assertAlmostEqual(pos3["shares"], plan_sh, places=6)
        # Повторный синк не меняет позицию.
        self.book.sync_orders_and_fills(force_match=True)
        with self.book._connect(readonly=True) as conn:
            pos4 = dict(conn.execute("select * from positions where token_id = 'ty1'").fetchone())
        self.assertAlmostEqual(pos4["shares"], plan_sh, places=6)

    def test_other_book_on_wallet_2_blocks_enable(self) -> None:
        # Архивный live_copy_3 с leftover enabled=1 не блокирует барьеры.
        archive = self.folder / "live_copy_3.sqlite"
        conn = sqlite3.connect(archive)
        conn.execute("create table config (id integer primary key, enabled integer)")
        conn.execute("insert into config (id, enabled) values (1, 1)")
        conn.commit()
        conn.close()
        self.assertEqual(self.book.guard_reason(), "")
        # Живая pfair_live на том же кошельке _2 запрещает включение.
        other = self.folder / "pfair_live.sqlite"
        conn = sqlite3.connect(other)
        conn.execute("create table config (id integer primary key, enabled integer)")
        conn.execute("insert into config (id, enabled) values (1, 1)")
        conn.commit()
        conn.close()
        self.assertIn("pfair_live", self.book.guard_reason())
        out = self.book.set_enabled(True)
        self.assertFalse(out["enabled"])
        self.assertIn("guard", out)
        conn = sqlite3.connect(other)
        conn.execute("update config set enabled = 0")
        conn.commit()
        conn.close()
        self._enable()
        self.assertTrue(self.book.summary()["enabled"])

    def test_partial_maker_fill_keeps_remainder_open(self) -> None:
        self._enable()
        now = time.time()
        row = _row(now)
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": row})[0]
        self.assertTrue(self.book._place_maker(self.ex, plan, plan["px"], plan["stake"], plan["shares"]))
        oid = self.ex.placed[0]["order_id"]
        self.ex.fills.append({"fill_key": "t-part", "order_id": oid, "token_id": "ty1", "side": "BUY", "shares": 2.0, "price": 0.55})
        self.book.sync_orders_and_fills()
        res = self.book.apply_snapshot_cycle([row], now, now)
        self.assertEqual(res["cancelled"], 0)
        with self.book._connect(readonly=True) as conn:
            order = dict(conn.execute("select status, filled_shares from live_orders where order_id = ?", (oid,)).fetchone())
            pos = dict(conn.execute("select shares from positions where token_id = 'ty1'").fetchone())
        self.assertEqual(order["status"], "open")
        self.assertAlmostEqual(float(order["filled_shares"]), 2.0, places=6)
        self.assertAlmostEqual(float(pos["shares"]), 2.0, places=6)
        self.assertIn(oid, self.ex.open_orders)

    def test_two_tape_trades_in_one_sync_keep_vwap(self) -> None:
        self._enable()
        now = time.time()
        row = _row(now)
        with self.book._lock, self.book._connect() as conn:
            plan = self.book.plan_entries_conn(conn, {"b1": row})[0]
        self.assertTrue(self.book._place_maker(self.ex, plan, plan["px"], plan["stake"], plan["shares"]))
        oid = self.ex.placed[0]["order_id"]
        self.ex.fills.extend([
            {"fill_key": "t-a", "order_id": oid, "token_id": "ty1", "side": "BUY", "shares": 2.0, "price": 0.55},
            {"fill_key": "t-b", "order_id": oid, "token_id": "ty1", "side": "BUY", "shares": 2.0, "price": 0.50},
        ])
        self.book.sync_orders_and_fills()
        with self.book._connect(readonly=True) as conn:
            pos = dict(conn.execute("select shares, price, stake from positions where token_id = 'ty1'").fetchone())
            keys = {r[0] for r in conn.execute("select fill_key from clob_fills")}
        self.assertAlmostEqual(float(pos["shares"]), 4.0, places=6)
        self.assertAlmostEqual(float(pos["price"]), 0.525, places=6)
        self.assertIn("t-a", keys)
        self.assertIn("t-b", keys)
        self.book.sync_orders_and_fills()
        with self.book._connect(readonly=True) as conn:
            pos2 = dict(conn.execute("select shares from positions where token_id = 'ty1'").fetchone())
        self.assertAlmostEqual(float(pos2["shares"]), 4.0, places=6)

    def test_unhealthy_sync_blocks_new_entries(self) -> None:
        self._enable()
        now = time.time()
        row = _row(now)

        def boom(*, force_match: bool = False) -> dict:
            raise RuntimeError("sync down")

        self.book.sync_orders_and_fills = boom  # type: ignore[method-assign]
        self.book.sync_healthy = True
        res = self.book.apply_snapshot_cycle([row], now, now)
        self.assertEqual(res["placed"], 0)
        self.assertFalse(self.book.sync_healthy)
        self.assertEqual(self.ex.placed, [])
        self.assertEqual(self.ex.fak_buys, [])

    def test_open_maker_locks_reduce_available_cash(self) -> None:
        self._enable()
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update config set wallet_balance = 3.0 where id = 1")
            conn.execute(
                """insert into live_orders (
                     order_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, token_id,
                     limit_px, p_fair_placed, iv_entry, spot_entry, stake, shares, filled_shares,
                     placed_at, status, reason, updated_at
                   ) values ('0xlock', 'other', 'ETH', '7d', '2027-01-01', 'bull', 'T', 'Yes',
                             'tok-lock', 0.50, 0.6, 0.5, 3000, 2.50, 5, 0, ?, 'open', '', ?)""",
                (time.time(), "now"),
            )
            cash, _equity = self.book._risk_capital_conn(conn)
            plans = self.book.plan_entries_conn(conn, {"b1": _row(time.time())})
        self.assertAlmostEqual(cash, 0.50, places=6)
        self.assertEqual(plans, [])

    def test_closed_position_is_not_rewritten(self) -> None:
        self._enable()
        now = time.time()
        with self.book._connect() as conn:
            conn.execute(
                """insert into positions (
                     token_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, trigger,
                     p_fair_entry, iv_entry, spot_entry, price, shares, stake, fee, mark, opened_at,
                     status, closed_at, close_price, pnl, close_reason, order_id
                   ) values ('tok-closed', 'c-closed', 'BTC', '7d', '2027-01-01', 'bull', 'T', 'Yes',
                             'maker_5c', 0.6, 0.5, 48000, 0.5, 5, 2.5, 0, 1.0, ?, 'closed', ?, 1.0, 2.5, 'resolved_win', '0xold')""",
                (now, now),
            )
            conn.execute(
                """insert into live_orders (
                     order_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, token_id,
                     limit_px, p_fair_placed, iv_entry, spot_entry, stake, shares, filled_shares,
                     placed_at, status, reason, updated_at
                   ) values ('0xordclosed', 'c-closed', 'BTC', '7d', '2027-01-01', 'bull', 'T', 'Yes',
                             'tok-closed', 0.5, 0.6, 0.5, 48000, 2.5, 5, 0, ?, 'open', '', ?)""",
                (now, now),
            )
            row = dict(conn.execute("select * from live_orders where order_id='0xordclosed'").fetchone())
            added = self.book._book_fill_conn(
                conn, int(row["id"]), cumulative=5.0, fill_key="sm:0xordclosed:5", price=0.5,
            )
        self.assertEqual(added, 0.0)
        with self.book._connect(readonly=True) as conn:
            pos = dict(conn.execute("select * from positions where token_id = 'tok-closed'").fetchone())
        self.assertEqual(pos["status"], "closed")
        self.assertAlmostEqual(pos["shares"], 5.0)

    def test_resolution_settles_position(self) -> None:
        self._enable()
        now = time.time()
        with self.book._connect() as conn:
            conn.execute(
                """insert into positions (
                     token_id, condition_id, asset, horizon, expiry_date, dir_view, title, side, trigger,
                     p_fair_entry, iv_entry, spot_entry, price, shares, stake, fee, mark, opened_at,
                     status, order_id
                   ) values ('tok-win', 'c-win', 'BTC', '7d', '2027-01-01', 'bull', 'T', 'Yes',
                             'maker_5c', 0.6, 0.5, 48000, 0.5, 5, 2.5, 0, 0.5, ?, 'open', '0xw')""",
                (_now := now,),
            )
        saved = self.book._fetch_resolution
        self.book._fetch_resolution = lambda cid: {"tok-win": 1.0} if cid == "c-win" else None  # type: ignore[assignment]
        try:
            self.assertEqual(self.book.settle_open_positions(now), 1)
        finally:
            self.book._fetch_resolution = saved  # type: ignore[assignment]
        with self.book._connect(readonly=True) as conn:
            pos = dict(conn.execute("select * from positions where token_id = 'tok-win'").fetchone())
        self.assertEqual(pos["status"], "closed")
        self.assertAlmostEqual(pos["pnl"], 5.0 - 2.5, places=6)

    def test_summary_curve_is_downsampled(self) -> None:
        with self.book._lock, self.book._connect() as conn:
            conn.executemany(
                "insert into equity (observed_at, cash, equity, wallet_balance) values (?, 42, ?, null)",
                [(f"2027-01-01T00:{i // 60:02d}:{i % 60:02d}+00:00", 40.0 + (i % 9)) for i in range(2200)],
            )
        curve = self.book.summary()["curve"]
        self.assertGreater(len(curve), 100)
        self.assertLessEqual(len(curve), bl.CURVE_LIMIT + 2)
        self.assertAlmostEqual(float(curve[0]["equity"]), float(self.book.summary()["budget"]), places=2)

    def test_env_budget_configured(self) -> None:
        saved = os.environ.get("BARRIER_LIVE_BUDGET")
        os.environ["BARRIER_LIVE_BUDGET"] = "35"
        try:
            self.assertEqual(bl.configured_budget(), 35.0)
            os.environ["BARRIER_LIVE_BUDGET"] = "999"
            self.assertEqual(bl.configured_budget(), bl.BUDGET_CAP)
        finally:
            if saved is None:
                os.environ.pop("BARRIER_LIVE_BUDGET", None)
            else:
                os.environ["BARRIER_LIVE_BUDGET"] = saved


if __name__ == "__main__":
    unittest.main()
