"""Выделенный набор модульных и интеграционных тестов для p_fair+ (app/pfair_v2.py).

Запуск:
  python -m unittest tests/test_pfair_v2.py -v
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import momoney as base_mm
from app import pfair_v2 as pv2
from app import pfair_v2_backtest as pv2_bt


class TestPFairV2Math(unittest.TestCase):
    def test_student_t_symmetry_and_fat_tails(self) -> None:
        self.assertAlmostEqual(pv2.student_t_cdf(0.0, 5.0), 0.5, places=8)
        for z in (-2.5, -1.0, 0.5, 2.0):
            p = pv2.student_t_cdf(z, 5.0)
            self.assertAlmostEqual(pv2.student_t_ppf(p, 5.0), z, places=3)
        # Толстые хвосты Student-t дают меньшую ложную уверенность на краях, чем Normal
        p_norm = base_mm.fair_prob_up(50300.0, 50000.0, 2.5, 1600.0)
        p_t5 = pv2.fair_prob_up_v2(50300.0, 50000.0, 2.5, 1600.0, use_student_t=True, df=5.0, twap_pad=30.0)
        self.assertLess(p_t5, p_norm)
        self.assertGreater(p_t5, 0.90)

    def test_causal_iv_tracker_warmup_and_convergence(self) -> None:
        iv = pv2.CausalIVTrackerV2(sample_interval=15.0, warmup_interval=2.0, use_student_t=True)
        self.assertFalse(iv.is_warm("btc"))
        for i in range(5):
            iv.observe("btc", 1000.0 + i * 2.5, 50120.0, 50000.0, 0.72, 1800.0)
        self.assertTrue(iv.is_warm("btc"))
        sig = iv.sigma_for("btc", 1.0, 50120.0)
        self.assertTrue(2.0 < sig < 8.0, f"unexpected calibrated sigma={sig}")

    def test_spot_strike_tracker_priority(self) -> None:
        tr = pv2.SpotStrikeTracker(max_capture_delay=30.0)
        st = 1_700_000_000
        # В :00:02 Gamma ещё None -> мгновенный локальный spot_at_start
        k, src = tr.resolve("1h", st, st + 2.0, None, 48000.5)
        self.assertEqual((k, src), (48000.5, "spot_at_start"))
        # Как только Gamma отдала price_to_beat -> мгновенно переключаемся на gamma_ptb
        k2, src2 = tr.resolve("1h", st, st + 65.0, 48001.2, 48099.0)
        self.assertEqual((k2, src2), (48001.2, "gamma_ptb"))
        # Если старт был поздно (>30с) без Gamma -> не выдумываем страйк
        k3, src3 = tr.resolve("eth-1h", st, st + 400.0, None, 1500.0)
        self.assertEqual((k3, src3), (None, "none"))

    def test_cross_coin_toxic_btc_lead(self) -> None:
        self.assertEqual(pv2.cross_coin_toxic("eth", None, "down"), ("down", "btc_lead"))
        self.assertEqual(pv2.cross_coin_toxic("sol", "up", "down"), ("up", "own"))
        self.assertEqual(pv2.cross_coin_toxic("btc", None, "down"), (None, None))
        self.assertEqual(pv2.cross_coin_toxic("xrp", None, None), (None, None))


class TestPFairV2BookIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.mo_sentinel = self.tmp / "momoney.sqlite"
        self.book = pv2.PFairV2Book(self.tmp / "pfair.sqlite", instant_merge=True)
        self.ws = 1_700_003_600
        self.q_eq = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}
        self.q_up_fill = {"up_bid": 0.46, "up_ask": 0.47, "down_bid": 0.52, "down_ask": 0.53}
        self.q_dn_hedge = {"up_bid": 0.52, "up_ask": 0.53, "down_bid": 0.46, "down_ask": 0.47}

    def test_isolation_never_creates_or_touches_momoney_db(self) -> None:
        self.assertFalse(self.mo_sentinel.exists())
        w = {"up_token": "UI1", "down_token": "DI1", "condition_id": "ci1", "slug": "btc-1h"}
        self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 5.0, w, self.q_eq, None, None, None, 0.50, "spot_at_start", True)
        self.assertFalse(self.mo_sentinel.exists())
        self.assertTrue((self.tmp / "pfair.sqlite").exists())

    def test_anti_correlation_cap_and_instant_merge_unlock(self) -> None:
        w1 = {"up_token": "U1", "down_token": "D1", "condition_id": "c1", "slug": "btc-1h"}
        w2 = {"up_token": "U2", "down_token": "D2", "condition_id": "c2", "slug": "eth-1h"}
        w3 = {"up_token": "U3", "down_token": "D3", "condition_id": "c3", "slug": "sol-1h"}

        # 2 окна открывают 1-ю ногу (spot_at_start после 10с прогрева, gamma_ptb сразу)
        for fr, w, src, t0 in (("1h", w1, "spot_at_start", 11.0), ("eth-1h", w2, "gamma_ptb", 4.0)):
            self.book.apply_tick(self.ws, self.ws + 3600, fr, 60.0, self.ws + t0, w, self.q_eq, None, None, None, 0.50, src, True)
            r = self.book.apply_tick(self.ws, self.ws + 3600, fr, 60.0, self.ws + t0 + 2.0, w, self.q_up_fill, None, None, None, 0.50, src, True)
            self.assertTrue(r["filled"])

        s = self.book.summary()
        self.assertEqual(s["unhedgedCount"], 2)
        self.assertGreaterEqual(s["ideas"]["counts"]["spot_start_entry"], 1)

        # 3-е окно заблокировано анти-корреляцией (MAX_UNHEDGED_WINDOWS=2)
        r3 = self.book.apply_tick(self.ws, self.ws + 3600, "sol-1h", 60.0, self.ws + 14.0, w3, self.q_eq, None, None, None, 0.50, "gamma_ptb", True)
        self.assertEqual(len(self.book.open_orders(self.ws, "sol-1h")), 0)
        self.assertFalse(any("place entry" in e for e in r3["events"]))
        self.assertGreaterEqual(self.book.summary()["ideas"]["counts"]["anti_corr_block"], 1)

        # 1h собирает хедж -> мгновенный on-chain MERGE возвращает $5.00 - $0.002 в cash и освобождает слот!
        cash_before = self.book.summary()["cash"]
        rm = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 16.0, w1, self.q_dn_hedge, None, None, None, 0.50, "gamma_ptb", True)
        self.assertTrue(any("instant merge" in e for e in rm["events"]))
        s2 = self.book.summary()
        self.assertEqual(s2["unhedgedCount"], 1)
        self.assertGreater(s2["cash"], cash_before + 2.5)
        self.assertEqual(s2["ideas"]["counts"]["instant_merge"], 1)
        self.assertEqual(s2["split"]["pairedCount"], 1)
        self.assertGreater(s2["split"]["pairedPnl"], 0.25)

        # После MERGE 3-е окно сразу разблокировано!
        r3_ok = self.book.apply_tick(self.ws, self.ws + 3600, "sol-1h", 60.0, self.ws + 18.0, w3, self.q_eq, None, None, None, 0.50, "gamma_ptb", True)
        self.assertTrue(any("place entry" in e for e in r3_ok["events"]))

    def test_btc_lead_toxic_cancels_alt_entry_and_logs_telemetry(self) -> None:
        w = {"up_token": "UE", "down_token": "DE", "condition_id": "ce", "slug": "eth-1h"}
        self.book.apply_tick(self.ws, self.ws + 3600, "eth-1h", 60.0, self.ws + 5.0, w, self.q_eq, None, None, None, 0.50, "gamma_ptb", True)
        self.assertEqual(len(self.book.open_orders(self.ws, "eth-1h")), 2)
        # Импульс BTC вверх -> падает Down на ETH -> снимаем входную лимитку Down на ETH
        self.book.apply_tick(self.ws, self.ws + 3600, "eth-1h", 60.0, self.ws + 7.0, w, self.q_eq, "down", "btc_lead", None, 0.50, "gamma_ptb", True)
        rem = self.book.open_orders(self.ws, "eth-1h")
        self.assertTrue(all(o["side"] != "down" for o in rem))
        self.assertGreaterEqual(self.book.summary()["ideas"]["counts"]["btc_lead_cancel"], 1)

    def test_fok_60ms_honest_confirmation_and_cold_block(self) -> None:
        w = {"up_token": "UF", "down_token": "DF", "condition_id": "cf", "slug": "btc-1h-f"}
        q_stale = {"up_bid": 0.53, "up_ask": 0.54, "down_bid": 0.45, "down_ask": 0.46}
        q_gone = {"up_bid": 0.58, "up_ask": 0.59, "down_bid": 0.40, "down_ask": 0.41}
        # Холодный старт (allow_fok=False) -> FOK НЕ ставится в очередь
        r_cold = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 5.0, w, q_stale, None, None, None, 0.60, "gamma_ptb", allow_fok=False)
        self.assertFalse(any("queue fok" in e for e in r_cold["events"]))
        # Прогретый IV на официальном gamma_ptb: если ask ушёл за 60мс -> промах
        self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0, w, q_stale, None, None, None, 0.60, "gamma_ptb", allow_fok=True)
        r_miss = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.08, w, q_gone, None, None, None, 0.60, "gamma_ptb", allow_fok=True)
        self.assertFalse(r_miss["filled"])
        # Если ask удержался 60мс -> честное исполнение
        w2 = {"up_token": "UF2", "down_token": "DF2", "condition_id": "cf2", "slug": "btc-1h-f2"}
        ws2 = self.ws + 3600
        self.book.apply_tick(ws2, ws2 + 3600, "1h", 60.0, ws2 + 10.0, w2, q_stale, None, None, None, 0.60, "gamma_ptb", allow_fok=True)
        r_hit = self.book.apply_tick(ws2, ws2 + 3600, "1h", 60.0, ws2 + 10.08, w2, q_stale, None, None, None, 0.60, "gamma_ptb", allow_fok=True)
        self.assertTrue(r_hit["filled"])
        self.assertTrue(any("snipe fok up @0.54" in e for e in r_hit["events"]))

    def test_spot_start_warmup_10s_and_no_fok(self) -> None:
        w = {"up_token": "US1", "down_token": "DS1", "condition_id": "cs1", "slug": "btc-1h-s"}
        q_stale = {"up_bid": 0.46, "up_ask": 0.47, "down_bid": 0.52, "down_ask": 0.53}
        # 0..10с на сыром spot_at_start: ни FOK, ни пассивных лимиток (защита от базиса на старте часа)
        for dt in (2.8, 6.0, 9.5):
            r = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + dt, w, q_stale, None, None, None, 0.50, "spot_at_start", allow_fok=True)
            self.assertEqual(r["events"], [])
            self.assertEqual(len(self.book.open_orders(self.ws, "1h")), 0)
        # После 10с на spot_at_start: FOK по-прежнему ЗАПРЕЩЁН (даже при p_fair - ask >= 0.03), но пассивная лимитка ставится!
        r_after = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.2, w, q_stale, None, None, None, 0.50, "spot_at_start", allow_fok=True)
        self.assertFalse(any("queue fok" in e for e in r_after["events"]))
        self.assertTrue(any("place entry" in e for e in r_after["events"]))
        self.assertGreaterEqual(len(self.book.open_orders(self.ws, "1h")), 1)
        # При официальном gamma_ptb в первые 3с и лимитка, и FOK разрешены сразу
        w_g = {"up_token": "UG1", "down_token": "DG1", "condition_id": "cg1", "slug": "eth-1h-g"}
        r_g = self.book.apply_tick(self.ws, self.ws + 3600, "eth-1h", 60.0, self.ws + 3.0, w_g, q_stale, None, None, None, 0.55, "gamma_ptb", allow_fok=True)
        self.assertTrue(any("queue fok" in e for e in r_g["events"]))

    def test_hedge_cash_reserve_protects_open_leg(self) -> None:
        with self.book._lock, self.book._connect() as conn:
            conn.execute("update account set cash = 9.0 where id = 1")
        w1 = {"up_token": "UR1", "down_token": "DR1", "condition_id": "cr1", "slug": "btc-1h-r"}
        w2 = {"up_token": "UR2", "down_token": "DR2", "condition_id": "cr2", "slug": "eth-1h-r"}
        self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 4.0, w1, self.q_eq, None, None, None, 0.50, "gamma_ptb", True)
        self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 6.0, w1, self.q_up_fill, None, None, None, 0.50, "gamma_ptb", True)
        # Остаток 6.65$, резерв 2.60$ -> свободно 4.05$ < 4.95$ -> 2-е окно НЕ может забрать кэш хеджа
        r2 = self.book.apply_tick(self.ws, self.ws + 3600, "eth-1h", 60.0, self.ws + 8.0, w2, self.q_eq, None, None, None, 0.50, "gamma_ptb", True)
        self.assertFalse(any("place entry" in e for e in r2["events"]))
        # При этом 1-е окно спокойно закрывается в instant MERGE
        rm = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 12.0, w1, self.q_dn_hedge, None, None, None, 0.50, "gamma_ptb", True)
        self.assertTrue(any("instant merge" in e for e in rm["events"]))
        self.assertEqual(self.book.summary()["hedgeReserve"], 0.0)

    def test_unhedgeable_high_price_entry_blocked_on_5_shares(self) -> None:
        # На 5 шарах: 0.81 (4.05$ + 1.00$ = 5.05$ > 5.00$) и 0.79 (4.952$) заблокированы; 0.75 (4.752$) разрешён!
        self.assertFalse(pv2.is_entry_hedgeable(4.05, 5.0, 0.81))
        self.assertFalse(pv2.is_entry_hedgeable(4.20, 5.0, 0.84))
        self.assertFalse(pv2.is_entry_hedgeable(3.95, 5.0, 0.79))
        self.assertTrue(pv2.is_entry_hedgeable(3.75, 5.0, 0.75))
        self.assertTrue(pv2.is_entry_hedgeable(3.90, 5.0, 0.78))
        # А на крупном лоте (12.2 шаров при equity 500$) даже 0.82 легко хеджируется (10 + 1 < 12.2)!
        self.assertTrue(pv2.is_entry_hedgeable(10.0, 10.0 / 0.82, 0.82))

        # Интеграционно через apply_tick: при p_fair_down = 0.86 и bid_down = 0.83 лимитка @0.83 НЕ выставляется!
        w = {"up_token": "UH1", "down_token": "DH1", "condition_id": "ch1", "slug": "btc-1h-hi"}
        q_hi = {"up_bid": 0.16, "up_ask": 0.17, "down_bid": 0.83, "down_ask": 0.84}
        r = self.book.apply_tick(self.ws, self.ws + 3600, "1h", 60.0, self.ws + 10.0, w, q_hi, None, None, None, 0.14, "gamma_ptb", True)
        self.assertFalse(any("down @0.8" in e for e in r["events"]))
        self.assertTrue(all(o["limit_px"] <= 0.78 for o in self.book.open_orders(self.ws, "1h")))

    def test_backtest_self_check(self) -> None:
        pv2_bt._self_check()


if __name__ == "__main__":
    unittest.main()
