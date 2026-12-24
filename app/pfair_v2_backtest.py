"""Полностью автономный бэктестер (read-only) для сравнения p_fair+ (p_fair_ideas.md) с базовым fair_maker.

Не зависит от app/momoney_backtest.py и не изменяет никакие файлы БД.
Проверяет по правилу 2/3 подбор / 1/3 проверка (на реальных субсекундных ws_ticks):
1. По каждому 1h-рынку отдельно:
   - base       (Normal, без BTC-кросс-токсичности)
   - pfair_norm (Normal + кросс-импульс BTC->альты + газ on-chain MERGE)
   - pfair_t5   (Student-t df=5, T+30с + кросс-импульс BTC->альты + газ on-chain MERGE)

Запуск:
  python app/pfair_v2_backtest.py --self-check
  python app/pfair_v2_backtest.py --data-dir /app/data
"""

from __future__ import annotations

import argparse
import math
import sqlite3
import sys
import time
from collections import defaultdict, deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

if __package__ in (None, ""):
    _root = str(Path(__file__).resolve().parent.parent)
    if _root not in sys.path:
        sys.path.insert(0, _root)

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app import pfair_v2 as pv2
from app.poly_fees import calc_taker_fee, fee_rate_for_frame, taker_sell_net_proceeds

TARGETS = (
    ("1h", 3600, "polyhistory-1h.sqlite"),
    ("eth-1h", 3600, "assets/eth/1h.sqlite"),
    ("sol-1h", 3600, "assets/sol/1h.sqlite"),
    ("xrp-1h", 3600, "assets/xrp/1h.sqlite"),
)


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def load_ws_windows_ro(momoney_db: Path, poly_db: Path, frame: str, span_sec: int) -> list[tuple[int, str, list[dict], dict]]:
    """Read-only загрузка закрытых субсекундных окон ws_ticks + страйков/исходов."""
    if not momoney_db.exists():
        return []
    now = time.time()
    win_meta: dict[int, dict] = {}
    ref_spots: dict[int, float] = {}
    with _open_ro(momoney_db) as mconn:
        starts = [
            int(r["start_ts"])
            for r in mconn.execute(
                "select distinct start_ts from ws_ticks where frame = ? order by start_ts",
                (frame,),
            ).fetchall()
            if int(r["start_ts"]) + span_sec < now - 10
        ]
        if not starts:
            return []
        tick_rows = mconn.execute(
            """select start_ts, ts, up_bid, up_ask, down_bid, down_ask, btc_mid
               from ws_ticks
               where frame = ? and start_ts >= ? and start_ts <= ?
               order by start_ts, ts""",
            (frame, starts[0], starts[-1]),
        ).fetchall()
        has_ww = mconn.execute(
            "select 1 from sqlite_master where type='table' and name='ws_windows'"
        ).fetchone() is not None
        if has_ww:
            ph = ",".join("?" for _ in starts)
            for r in mconn.execute(
                f"select start_ts, price_to_beat, final_price, outcome from ws_windows where frame = ? and start_ts in ({ph})",
                [frame, *starts],
            ).fetchall():
                win_meta[int(r["start_ts"])] = {
                    "outcome": r["outcome"],
                    "price_to_beat": r["price_to_beat"],
                    "final_price": r["final_price"],
                }
        coin = pv2.coin_for_frame(frame)
        ref_frame = "1h" if coin == "btc" else f"{coin}-1h"
        for st in starts:
            row_s = mconn.execute(
                """select btc_mid from ws_ticks
                   where frame = ? and ts between ? and ? and btc_mid is not null
                   order by abs(ts - ?) limit 1""",
                (ref_frame, st - 3.0, st + 3.0, st),
            ).fetchone()
            if row_s is not None:
                ref_spots[st] = float(row_s["btc_mid"])

    if poly_db.exists():
        with _open_ro(poly_db) as pconn:
            ph = ",".join("?" for _ in starts)
            for r in pconn.execute(
                f"""select start_ts, outcome, price_to_beat, final_price
                    from windows where start_ts in ({ph}) and outcome in ('up', 'down')""",
                starts,
            ).fetchall():
                st = int(r["start_ts"])
                prev = win_meta.get(st) or {}
                win_meta[st] = {
                    "outcome": str(r["outcome"]),
                    "price_to_beat": r["price_to_beat"] if r["price_to_beat"] is not None else prev.get("price_to_beat"),
                    "final_price": r["final_price"] if r["final_price"] is not None else prev.get("final_price"),
                }

    by_start: dict[int, list[dict]] = {}
    for r in tick_rows:
        st = int(r["start_ts"])
        ts = float(r["ts"])
        if st <= ts <= st + span_sec:
            by_start.setdefault(st, []).append({
                "ts": ts,
                "up_bid": r["up_bid"], "up_ask": r["up_ask"],
                "down_bid": r["down_bid"], "down_ask": r["down_ask"],
                "btc_mid": r["btc_mid"],
            })

    out: list[tuple[int, str, list[dict], dict]] = []
    for st in starts:
        ticks = by_start.get(st) or []
        if len(ticks) < 10:
            continue
        meta = dict(win_meta.get(st) or {})
        if meta.get("outcome") not in ("up", "down"):
            if (ticks[0]["ts"] - st) > 15.0 or ((st + span_sec) - ticks[-1]["ts"]) > 15.0:
                continue
            oc = None
            for t in reversed(ticks[-10:]):
                ub, db = t.get("up_bid"), t.get("down_bid")
                if ub is not None and float(ub) >= 0.90:
                    oc = "up"
                    break
                if db is not None and float(db) >= 0.90:
                    oc = "down"
                    break
            if oc is None:
                continue
            meta["outcome"] = oc
        if st in ref_spots and meta.get("spot_at_start") is None:
            meta["spot_at_start"] = ref_spots[st]
        out.append((st, str(meta["outcome"]), ticks, meta))
    return out


def _buy(state: dict, side: str, price: float, stake: float, role: str) -> None:
    shares = stake / price
    state["window_stake"] = float(state.get("window_stake") or 0) + stake
    state["stake_by_side"][side] = float(state["stake_by_side"].get(side) or 0) + stake
    state["shares_by_side"][side] = float(state["shares_by_side"].get(side) or 0) + shares
    state["last_by_side"][side] = price
    if role == "main":
        state["main_stake"] = float(state.get("main_stake") or 0) + stake
        if state.get("main_side") is None:
            state["main_side"] = side
    elif role == "hedge":
        state["hedge"] = True


def _window_result(state: dict, outcome: str) -> dict | None:
    cost = base_mm._invested(state)
    if cost <= 1e-9:
        return None
    s_up = base_mm._shares(state, "up")
    s_dn = base_mm._shares(state, "down")
    if state.get("stopped"):
        payout = float(state.get("_stop_proceeds") or 0.0)
        paired = False
    else:
        payout = s_up if outcome == "up" else s_dn
        paired = min(s_up, s_dn) - cost > 1e-9
    pnl = payout - cost
    return {"cost": cost, "pnl": pnl, "roi": pnl / cost, "paired": paired}


def _aggregate(results: list[dict]) -> dict:
    n = len(results)
    if n == 0:
        return {"n": 0, "paired": 0, "one_sided": 0, "pnl": 0.0, "cost": 0.0, "wroi": 0.0, "roi_lo": None}
    pnl = sum(r["pnl"] for r in results)
    cost = sum(r["cost"] for r in results)
    paired = sum(1 for r in results if r["paired"])
    rois = [r["roi"] for r in results]
    mean_r = sum(rois) / n
    if n > 1:
        var = sum((x - mean_r) ** 2 for x in rois) / (n - 1)
        roi_lo = mean_r - 1.96 * math.sqrt(var / n)
    else:
        roi_lo = mean_r
    return {
        "n": n, "paired": paired, "one_sided": n - paired,
        "pnl": pnl, "cost": cost, "wroi": pnl / cost if cost > 0 else 0.0, "roi_lo": roi_lo,
    }


def _spot_stats(buf: deque[tuple[int, float]]) -> tuple[float | None, float | None]:
    if len(buf) < 4:
        return None, None
    cur_sec, cur_p = buf[-1]
    d3 = None
    for s, p in reversed(buf):
        if cur_sec - s >= 3:
            d3 = cur_p - p
            break
    diffs = [buf[i][1] - buf[i - 1][1] for i in range(1, len(buf)) if buf[i][0] - buf[i - 1][0] <= 2]
    if len(diffs) < 5:
        return d3, None
    return d3, math.sqrt(sum(d * d for d in diffs) / len(diffs))


def build_btc_toxic_timeline(btc_wins: list[tuple[int, str, list[dict], dict]]) -> list[tuple[float, str | None]]:
    sec_buf: deque[tuple[int, float]] = deque(maxlen=180)
    min_sig = feeds.MIN_SIGMA_BY_COIN.get("btc", 1.0)
    out: list[tuple[float, str | None]] = []
    last_val = None
    for _st, _out, ticks, _meta in btc_wins:
        for t in ticks:
            sp = t.get("btc_mid")
            if sp is None:
                continue
            ts = float(t["ts"])
            sec = int(ts)
            if sec_buf and sec_buf[-1][0] == sec:
                sec_buf[-1] = (sec, float(sp))
            else:
                sec_buf.append((sec, float(sp)))
            d3, sig = _spot_stats(sec_buf)
            tox = feeds.toxic_side(d3, sig, min_sigma=min_sig)
            if tox != last_val:
                out.append((ts, tox))
                last_val = tox
    return out


def _lookup_btc_tox(timeline: list[tuple[float, str | None]], idx: int, ts: float) -> tuple[str | None, int]:
    while idx + 1 < len(timeline) and timeline[idx + 1][0] <= ts:
        idx += 1
    if idx < len(timeline) and timeline[idx][0] <= ts and (ts - timeline[idx][0]) <= 5.0:
        return timeline[idx][1], idx
    return None, idx


@dataclass(frozen=True)
class Params:
    """Параметры симуляции. Значения по умолчанию = боевой p_fair+ (ptb_delay_sec=0 — совместимость со старыми прогонами)."""

    use_student_t: bool = True
    use_btc_cross_toxic: bool = True
    hedgeable_check: bool = True          # pv2.is_entry_hedgeable для лимиток и FOK
    latency_ms: int = 60
    merge_gas: float = pv2.ONCHAIN_MERGE_GAS_USD
    instant_merge: bool = False           # False = как реал: кэш заперт до резолва (optimistic True давал больше окон)
    ptb_delay_sec: float = 0.0            # задержка появления Gamma price_to_beat после :00:00 (вживую ~180 с)
    allow_fok: bool = True
    fok_edge: float = base_mm.FOK_SNIPE_EDGE
    fair_margin: float = base_mm.FAIR_MARGIN
    cancel_pad: float = base_mm.FAIR_CANCEL_PAD
    maker_sync_sec: float = 0.0
    strict_depth: bool = False
    min_stake: float = base_mm.MIN_STAKE
    slip: float = 0.0
    pair_early: float = base_mm.PAIR_MAX
    pair_late: float = base_mm.PAIR_MAX_LATE
    late_sec: float = 300.0
    stop_px: float = 0.12
    stop_confirm_sec: float = base_mm.STOP_CONFIRM_SEC
    entry_lo: float = base_mm.FAIR_ENTRY_LO
    entry_hi: float = base_mm.FAIR_ENTRY_HI
    entry_hedge_cap: float | None = None
    hedge_asap: bool = False               # тейкер-хедж сразу после филла, если сумма <= pair_late
    use_poly_fees: bool = True            # официальная формула Polymarket CLOB V2 (0.01 на 1h, 0.05 на BTC 5m/15m)
    taker_fee_bps: float = 0.0            # доп. фиксированная ставка в б.п. (если задана поверх / вместо)
    max_unhedged: int = pv2.MAX_UNHEDGED_WINDOWS
    sigma_realized_floor: bool = False    # H5: sigma = max(медиана IV 15 м, реализованная σ)


@contextmanager
def _patched_risk(params: Params):
    """FRAME_RISK[frame] = (late, late, stop_px): шаг каскада и стоп-цена берутся из Params."""
    saved = dict(base_mm.FRAME_RISK)
    try:
        for fr in pv2.TRADE_FRAMES:
            base_mm.FRAME_RISK[fr] = (params.late_sec, params.late_sec, params.stop_px)
        yield
    finally:
        base_mm.FRAME_RISK.clear()
        base_mm.FRAME_RISK.update(saved)


class _FrameCtx:
    """Состояние рынка между окнами: каузальная IV, буфер спота, индекс BTC-токсичности."""

    def __init__(self, frame: str, params: Params) -> None:
        self.frame = frame
        self.coin = pv2.coin_for_frame(frame)
        self.min_sig = feeds.MIN_SIGMA_BY_COIN.get(self.coin, 1.0)
        self.iv = pv2.CausalIVTrackerV2(use_student_t=params.use_student_t, df=pv2.STUDENT_T_DF, twap_pad=pv2.TWAP_PAD_SEC)
        self.sigma_seed: deque[tuple[int, float]] = deque(maxlen=180)
        self.btc_idx = 0
        self.btc_cancels = 0


class _Bank:
    """Банк: кэш и активные окна текущего часа (для анти-корреляции и резерва хеджа)."""

    def __init__(self, cash: float) -> None:
        self.cash = cash
        self.sims: dict[str, "WindowSim"] = {}
        self.anti_corr_blocks: set[tuple[str, int]] = set()

    def others_unhedged(self, me: "WindowSim") -> list[float]:
        out = []
        for sim in self.sims.values():
            if sim is me:
                continue
            res = sim.unhedged_reserve()
            if res is not None:
                out.append(res)
        return out

    def equity_cost(self) -> float:
        return self.cash + sum(s.open_cost() for s in self.sims.values())


class WindowSim:
    """Одно окно 1h: порт логики pfair_v2.apply_tick на субсекундных ws_ticks (лимитки, FOK, хедж, стоп, MERGE)."""

    def __init__(self, frame, st, span_sec, outcome, ticks, meta, ctx: _FrameCtx, bank: _Bank, params: Params, btc_timeline) -> None:
        self.frame, self.st, self.span_sec, self.outcome = frame, st, span_sec, outcome
        self.ticks, self.ctx, self.bank, self.p, self.btc_timeline = ticks, ctx, bank, params, btc_timeline
        ptb = meta.get("price_to_beat")
        strike = float(ptb) if (ptb and float(ptb) > 0) else (float(meta["spot_at_start"]) if meta.get("spot_at_start") else None)
        if not strike or strike <= 0:
            strike = next((float(t["btc_mid"]) for t in ticks if t.get("btc_mid") and (float(t["ts"]) - st) <= 5.0), None)
        self.strike = strike
        self.state = base_mm._empty_state()
        self.btc_seconds: deque[tuple[int, float]] = deque(ctx.sigma_seed, maxlen=180)
        self.open_orders: list[dict] = []
        self.pending_fok: list[dict] = []
        self.next_oid = 1
        self.stop_since: float | None = None
        self.lat = params.latency_ms / 1000.0
        self.fees = 0.0
        self.stopped = False
        self.merged = False
        self.tail_side: str | None = None
        self.tail_shares = 0.0
        self._now = float(st)
        self.entry_method = None
        self._react_at = 0.0
        self.hedge_asap_at: float | None = None
        self.quote = {}

    @property
    def done(self) -> bool:
        return self.stopped or self.merged or self.strike is None

    def open_cost(self) -> float:
        return 0.0 if self.done else base_mm._invested(self.state)

    def unhedged_reserve(self) -> float | None:
        if self.done:
            return None
        st = self.state
        if base_mm._invested(st) <= 1e-9 or base_mm.window_lock(st) > 1e-9:
            return None
        su, sd = base_mm._shares(st, "up"), base_mm._shares(st, "down")
        diff = abs(su - sd)
        if diff <= 1e-9:
            return None
        heavy = "up" if su > sd else "down"
        avg_h = float(st["stake_by_side"].get(heavy) or 0.0) / base_mm._shares(st, heavy)
        return base_mm.own_hedge_need(diff, avg_h)

    def _buy(self, side: str, price: float, stake: float, role: str, taker: bool) -> None:
        if role == "main":
            self.entry_method = "snipe" if taker else "maker"
            self._react_at = self._now + (0 if taker else self.p.maker_sync_sec)
        _buy(self.state, side, price, stake, role)
        self.bank.cash -= stake
        if taker:
            fee = 0.0
            if self.p.use_poly_fees:
                fee += calc_taker_fee(stake, price, fee_rate_for_frame(self.frame))
            if self.p.taker_fee_bps > 0:
                fee += stake * self.p.taker_fee_bps / 1e4
            if fee > 0:
                self.bank.cash -= fee
                if self.p.strict_depth:
                    self.state["window_stake"] += fee
                else:
                    self.fees += fee
        if self.state.get("first_add_ts") is None:
            self.state["first_add_ts"] = self._now

    def _entry_ok(self, stake: float, px: float) -> bool:
        """Фильтры первой ноги как вживую: хеджируемость, анти-корреляция, резерв кэша под хедж."""
        shares = stake / px
        if self.p.strict_depth and (stake < self.p.min_stake or shares < base_mm.MIN_SHARES - 1e-9
                                    or shares - stake - self.p.min_stake - self.p.merge_gas < .05 - 1e-9):
            return False
        if self.p.hedgeable_check and not pv2.is_entry_hedgeable(stake, shares, px, pair_max=self.p.pair_early):
            return False
        others = self.bank.others_unhedged(self)
        if len(others) >= self.p.max_unhedged:
            self.bank.anti_corr_blocks.add((self.frame, self.st))
            return False
        avail = self.bank.cash - base_mm._cents(sum(others))
        return avail + 1e-9 >= stake + base_mm.own_hedge_need(shares, px)

    def _pair_max(self, ts: float) -> float:
        first = self.state.get("first_add_ts")
        age = (ts - float(first)) if first is not None else 0.0
        return self.p.pair_late if age >= self.p.late_sec - 1e-9 else self.p.pair_early

    def _do_merge(self) -> None:
        """MERGE после замка. instant_merge=False (как реал) — кэш не возвращается до резолва."""
        st = self.state
        su, sd = base_mm._shares(st, "up"), base_mm._shares(st, "down")
        paired = min(su, sd)
        if self.p.instant_merge:
            self.bank.cash += max(0.0, paired - self.p.merge_gas)
        if abs(su - sd) > 1e-9:
            self.tail_side = "up" if su > sd else "down"
            self.tail_shares = abs(su - sd)
        self.merged = True

    def step(self, t: dict) -> None:
        if self.done:
            return
        p, ctx, st_ = self.p, self.ctx, self.state
        self.quote = t
        ts = float(t["ts"])
        self._now = ts
        sec_left = (self.st + self.span_sec) - ts
        mins_left = sec_left / 60.0
        ub, ua = base_mm._price(t.get("up_bid")), base_mm._price(t.get("up_ask"))
        db, da = base_mm._price(t.get("down_bid")), base_mm._price(t.get("down_ask"))
        sp = t.get("btc_mid")
        if None in (ub, ua, db, da) or sp is None:
            return
        spot = float(sp)
        sec = int(ts)
        if self.btc_seconds and self.btc_seconds[-1][0] == sec:
            self.btc_seconds[-1] = (sec, spot)
        else:
            self.btc_seconds.append((sec, spot))

        d3, raw_sig = _spot_stats(self.btc_seconds)
        own_tox = feeds.toxic_side(d3, raw_sig, min_sigma=ctx.min_sig)
        btc_tox = None
        if p.use_btc_cross_toxic and self.btc_timeline and ctx.coin != "btc":
            btc_tox, ctx.btc_idx = _lookup_btc_tox(self.btc_timeline, ctx.btc_idx, ts)
        toxic, tox_src = pv2.cross_coin_toxic(ctx.coin, own_tox, btc_tox)
        bq = {"up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da}
        by_side = {"up": (ub, ua), "down": (db, da)}

        # p_fair доступен только после появления Gamma price_to_beat (вживую ~180 с), как в run_loop
        iv_warm = ctx.iv.is_warm(ctx.coin)
        have_ptb = (ts - self.st) >= p.ptb_delay_sec and (not p.strict_depth or t.get("strike") == self.strike)
        up_mid = 0.5 * (ub + ua)
        pf = None
        if have_ptb:
            if p.ptb_delay_sec <= 0 or iv_warm or (raw_sig is not None and abs(up_mid - 0.5) < 0.07):
                sig = ctx.iv.sigma_for(ctx.coin, raw_sig, spot)
                if p.sigma_realized_floor and raw_sig:
                    sig = max(sig, float(raw_sig))
                pf = pv2.fair_prob_up_v2(
                    spot, self.strike, sig, sec_left,
                    min_sigma=max(1e-6, spot * 5e-6), use_student_t=p.use_student_t,
                )
            ctx.iv.observe(ctx.coin, ts, spot, self.strike, up_mid, sec_left)
        allow_fok = bool(p.allow_fok and (iv_warm or p.ptb_delay_sec <= 0))
        pm = self._pair_max(ts)

        # 0. Прилёт FOK (честная задержка latency_ms)
        still_fok = []
        for req in self.pending_fok:
            if ts + 1e-9 < req["arrive_at"]:
                still_fok.append(req)
                continue
            _b, a_cur = by_side[req["side"]]
            a_cur += p.slip
            if (req["role"] == "entry" and p.entry_hedge_cap is not None
                    and a_cur + by_side[base_mm._other(req["side"])][1] + p.slip > float(p.entry_hedge_cap) + 1e-9):
                continue
            if a_cur > req["limit_px"] + 1e-9 or req["stake"] > self.bank.cash + 1e-9:
                continue
            if req["role"] == "hedge":
                plan = base_mm.hedge_plan(self.bank.cash, st_, req["side"], a_cur, pair_max=pm)
                if plan is not None:
                    stake = max(p.min_stake, plan["stake"])
                    if p.strict_depth:
                        size = stake / a_cur
                        floor = min(base_mm._shares(st_, base_mm._other(req["side"])),
                                    base_mm._shares(st_, req["side"]) + size)
                        fee = calc_taker_fee(stake, a_cur, fee_rate_for_frame(self.frame))
                        if (size > (t.get(req["side"] + "_ask_size") or 0) + 1e-9
                                or floor <= base_mm._invested(st_) + stake + fee
                                or stake + fee > self.bank.cash):
                            continue
                    self._buy(req["side"], a_cur, stake, "hedge", taker=True)
            elif base_mm._invested(st_) <= 1e-9:
                st_amt = base_mm.entry_stake(self.bank.equity_cost(), self.bank.cash, a_cur)
                if st_amt is not None and p.strict_depth:
                    st_amt = max(p.min_stake, st_amt)
                    if st_amt / a_cur > (t.get(req["side"] + "_ask_size") or 0) + 1e-9:
                        continue
                if st_amt is not None and self._entry_ok(st_amt, a_cur):
                    self._buy(req["side"], a_cur, st_amt, "main", taker=True)
                    for o in self.open_orders:
                        if o["cancel_at"] is None:
                            o["cancel_at"] = ts + self.lat
        self.pending_fok = still_fok
        if base_mm.window_lock(st_) > 1e-9:
            self._do_merge()
            return

        # 1. Исполнение лимиток
        still_orders = []
        for o in self.open_orders:
            if o["cancel_at"] is not None and ts >= o["cancel_at"] - 1e-9:
                continue
            if ts <= o["placed_at"] + 1e-9:
                still_orders.append(o)
                continue
            b_s, a_s = by_side[o["side"]]
            if p.strict_depth and (t.get(o["side"] + "_ask_size") or 0) + 1e-9 < o["shares"]:
                still_orders.append(o)
                continue
            if base_mm.order_filled(o, b_s, a_s, ts):
                first_entry = o["role"] == "entry" and base_mm._invested(st_) <= 1e-9
                if o["role"] == "entry" and not first_entry:
                    other_s = base_mm._other(o["side"])
                    other_sh = base_mm._shares(st_, other_s)
                    if base_mm._shares(st_, o["side"]) > 1e-9 or other_sh <= 1e-9:
                        continue
                    avg_o = float((st_.get("stake_by_side") or {}).get(other_s) or 0) / other_sh
                    if avg_o + o["limit_px"] > p.pair_early + 1e-9:
                        continue
                stake = max(base_mm.MIN_STAKE, round(o["shares"] * o["limit_px"], 2))
                if first_entry and not self._entry_ok(stake, o["limit_px"]):
                    continue
                if stake <= self.bank.cash + 1e-9:
                    self._buy(o["side"], o["limit_px"], stake, "main" if first_entry else "hedge", taker=False)
                    if first_entry and p.hedge_asap:
                        self.hedge_asap_at = ts
                    continue
            still_orders.append(o)
        self.open_orders = still_orders
        if base_mm.window_lock(st_) > 1e-9:
            self._do_merge()
            return

        if self.hedge_asap_at is not None and self.p.hedge_asap:
            self.hedge_asap_at = None
            heavy, light, need = base_mm._imbalance(st_)
            if heavy and light and need > 1e-9 and base_mm._shares(st_, light) <= 1e-9:
                _b, opp_ask = by_side[light]
                opp_ask += p.slip
                pm_asap = self._pair_max(ts)
                plan = base_mm.hedge_plan(self.bank.cash, st_, light, opp_ask, pair_max=pm_asap)
                if plan is not None and base_mm.window_lock(st_) + 1e-9 >= 0:
                    fee = calc_taker_fee(plan["stake"], opp_ask, fee_rate_for_frame(self.frame))
                    if plan["stake"] + fee <= self.bank.cash + 1e-9:
                        self._buy(light, opp_ask, plan["stake"], "hedge", taker=True)
                        if base_mm.window_lock(st_) > 1e-9:
                            self._do_merge()
                            return
        if ts >= self._react_at:
            self._decide(ts, mins_left, bq, pf, toxic, tox_src, allow_fok, pm)

    def _decide(self, ts, mins_left, bq, pf, toxic, tox_src, allow_fok, pm) -> None:
        p, st_ = self.p, self.state
        visible = [o for o in self.open_orders if o["cancel_at"] is None]
        equity = self.bank.equity_cost()
        inv_now = base_mm._invested(st_)
        others = self.bank.others_unhedged(self) if inv_now <= 1e-9 else []
        cash_dec = max(0.0, self.bank.cash - base_mm._cents(sum(others))) if inv_now <= 1e-9 else self.bank.cash
        act = base_mm.next_actions_fair(
            mins_left, bq, cash_dec, equity, st_, visible, pf, toxic,
            self.span_sec / 60.0, self.frame, ts,
            fair_margin=p.fair_margin, fair_cancel_pad=p.cancel_pad, fok_edge=p.fok_edge,
            allow_fok=allow_fok, allow_stop=p.stop_px > 0, pair_max_override=pm,
            entry_lo=p.entry_lo, entry_hi=p.entry_hi,
            start_ts=self.st, entry_hedge_cap=p.entry_hedge_cap,
        )
        if tox_src == "btc_lead" and any("токсич" in r.lower() or "импульс" in r.lower() for _, r in act["cancel"]):
            self.ctx.btc_cancels += 1
        if inv_now <= 1e-9:
            self._filter_first_leg(act, visible, others, cash_dec)
        self._apply_actions(act, ts)

    def _filter_first_leg(self, act: dict, visible: list[dict], others: list[float], cash_dec: float) -> None:
        """Фильтры первой ноги как в pfair_v2.apply_tick: анти-корреляция, резерв кэша, хеджируемость."""
        p = self.p
        if len(others) >= p.max_unhedged:
            if act["snipe"] is not None or any(x.get("role") == "entry" for x in act.get("places") or []):
                self.bank.anti_corr_blocks.add((self.frame, self.st))
            act["snipe"] = None
            act["places"] = [x for x in (act.get("places") or []) if x.get("role") != "entry"]
            act["place"] = act["places"][0] if act["places"] else None
            for o in visible:
                if o["role"] == "entry" and not any(oid == o["id"] for oid, _ in act["cancel"]):
                    act["cancel"].append((o["id"], "анти-корреляция"))
            return

        def allowed(stake, shares, px) -> bool:
            need = float(stake) + base_mm.own_hedge_need(float(shares), float(px))
            hedgeable = (not p.hedgeable_check) or pv2.is_entry_hedgeable(stake, shares, px, pair_max=p.pair_early)
            return cash_dec + 1e-9 >= need and hedgeable

        if act["snipe"] is not None:
            sn = act["snipe"]
            if not allowed(sn["stake"], sn["shares"], sn["limit_px"]):
                act["snipe"] = None
        kept = [
            x for x in (act.get("places") or [])
            if x.get("role") != "entry" or allowed(x["stake"], x["shares"], x["limit_px"])
        ]
        act["places"] = kept
        act["place"] = kept[0] if kept else None

    def _apply_actions(self, act: dict, ts: float) -> None:
        p, st_ = self.p, self.state
        if act["stop_sell"] is not None:
            if self.stop_since is None:
                self.stop_since = ts
            if (ts - self.stop_since) < p.stop_confirm_sec - 1e-9:
                act["stop_sell"] = None
                act["cancel"] = [(oid, r) for oid, r in act["cancel"] if r != "стоп-продажа односторонней ноги"]
            else:
                self.stop_since = None
        else:
            self.stop_since = None
        cids = {oid for oid, _ in act["cancel"]}
        for o in self.open_orders:
            if o["id"] in cids and o["cancel_at"] is None:
                o["cancel_at"] = ts + self.lat
        if act["stop_sell"] is not None:
            ss = act["stop_sell"]
            sh = base_mm._shares(st_, ss["side"])
            if p.strict_depth and (self.quote.get(ss["side"] + "_bid_size") or 0) < sh:
                self.stop_since = ts - p.stop_confirm_sec
                return
            if sh > 1e-9:
                exit_px = max(.01, float(ss["price"]) - p.slip)
                if p.use_poly_fees:
                    net_proc, _sf = taker_sell_net_proceeds(sh, exit_px, fee_rate_for_frame(self.frame))
                else:
                    net_proc = sh * exit_px
                st_["_stop_proceeds"] = net_proc
                st_["shares_by_side"][ss["side"]] = 0.0
                self.bank.cash += net_proc
                self.stopped = True
                return
        if act["merge"]:
            self._do_merge()
            return
        if act["snipe"] is not None and not any(r["role"] == "entry" for r in self.pending_fok):
            sn = act["snipe"]
            self.pending_fok.append({"side": sn["side"], "limit_px": sn["limit_px"], "stake": sn["stake"], "role": "entry", "arrive_at": ts + self.lat})
        if act["take"] is not None and not any(r["role"] == "hedge" for r in self.pending_fok):
            lg = act["take"]
            self.pending_fok.append({"side": lg["side"], "limit_px": lg["price"], "stake": lg["stake"], "role": "hedge", "arrive_at": ts + self.lat})
        for x in act.get("places") or []:
            self.open_orders.append({
                "id": self.next_oid, "side": x["side"], "limit_px": x["limit_px"], "shares": x["shares"],
                "role": x["role"], "placed_at": ts + self.lat, "cancel_at": None,
            })
            self.next_oid += 1

    def finish(self) -> dict | None:
        """Расчёт окна в конце часа: выплата по исходу, хвост после MERGE, результат для статистики."""
        st = self.state
        cost = base_mm._invested(st)
        for t in self.ticks:  # засев σ для следующего окна
            if t.get("btc_mid") is not None:
                sec = int(float(t["ts"]))
                if self.ctx.sigma_seed and self.ctx.sigma_seed[-1][0] == sec:
                    self.ctx.sigma_seed[-1] = (sec, float(t["btc_mid"]))
                else:
                    self.ctx.sigma_seed.append((sec, float(t["btc_mid"])))
        if cost <= 1e-9:
            return None
        s_up, s_dn = base_mm._shares(st, "up"), base_mm._shares(st, "down")
        payout = s_up if self.outcome == "up" else s_dn
        if self.stopped:
            pnl = float(st.get("_stop_proceeds") or 0.0) - cost - self.fees
            paired = False
        elif self.merged:
            if self.p.instant_merge:
                # optimistic: paired вернулось в кэш при MERGE; платим газ и добавляем хвост на резолве
                if self.tail_side == self.outcome:
                    self.bank.cash += self.tail_shares
                pnl = payout - self.p.merge_gas - cost - self.fees
            else:
                # как реал: кэш не возвращался, на резолве выигравшая нога платит 1 $ за шар
                self.bank.cash += payout
                pnl = payout - cost - self.fees
            paired = True
        else:
            self.bank.cash += payout
            pnl = payout - cost - self.fees
            paired = False
        return {"cost": cost, "pnl": pnl, "roi": pnl / cost, "paired": paired, "frame": self.frame, "st": self.st}

def run_sim(
    loaded: dict[str, list[tuple[int, str, list[dict], dict]]],
    params: Params,
    btc_timeline: list[tuple[float, str | None]] | None,
    shared_bank: bool,
    span_sec: int = 3600,
) -> dict:
    """Прогон по часам. shared_bank=True: один банк 35 $ на все рынки (портфель); иначе банк на каждый рынок."""
    frames = list(loaded)
    hours = sorted({st for wins in loaded.values() for st, _o, _t, _m in wins})
    cut_hour = hours[(2 * len(hours)) // 3] if hours else 0
    by_frame_hour = {fr: {st: (o, t, m) for st, o, t, m in wins} for fr, wins in loaded.items()}
    ctxs = {fr: _FrameCtx(fr, params) for fr in frames}
    banks = {fr: _Bank(pv2.START_CASH) for fr in frames}
    shared = _Bank(pv2.START_CASH)
    results: list[dict] = []
    curve: list[float] = [pv2.START_CASH * (1 if shared_bank else len(frames))]
    with _patched_risk(params):
        for hour in hours:
            sims: dict[str, WindowSim] = {}
            for fr in frames:
                item = by_frame_hour[fr].get(hour)
                if item is None:
                    continue
                bank = shared if shared_bank else banks[fr]
                outcome, ticks, meta = item
                sim = WindowSim(fr, hour, span_sec, outcome, ticks, meta, ctxs[fr], bank, params, btc_timeline)
                bank.sims[fr] = sim
                sims[fr] = sim
            merged_ticks = sorted(
                ((float(t["ts"]), fr, t) for fr, sim in sims.items() for t in sim.ticks),
                key=lambda x: x[0],
            )
            for _ts, fr, t in merged_ticks:
                sims[fr].step(t)
            for fr, sim in sims.items():
                res = sim.finish()
                if res is not None:
                    res["train"] = hour < cut_hour
                    results.append(res)
            for bank in ([shared] if shared_bank else list(banks.values())):
                bank.sims.clear()
            curve.append(shared.cash if shared_bank else sum(b.cash for b in banks.values()))
    peak, max_dd = curve[0], 0.0
    for v in curve:
        peak = max(peak, v)
        max_dd = max(max_dd, peak - v)
    return {
        "results": results,
        "final_equity": curve[-1],
        "max_dd": max_dd,
        "btc_cancels": sum(c.btc_cancels for c in ctxs.values()),
        "anti_corr_blocks": len(shared.anti_corr_blocks) if shared_bank else sum(len(b.anti_corr_blocks) for b in banks.values()),
    }


def _profit_factor(results: list[dict]) -> float | None:
    gw = sum(r["pnl"] for r in results if r["pnl"] > 0)
    gl = -sum(r["pnl"] for r in results if r["pnl"] < 0)
    return gw / gl if gl > 1e-9 else None


def evaluate_frame_v2(
    ws_windows: list[tuple[int, str, list[dict], dict]],
    span_sec: int,
    frame: str,
    use_student_t: bool = True,
    use_btc_cross_toxic: bool = True,
    btc_timeline: list[tuple[float, str | None]] | None = None,
    latency_ms: int = 60,
    merge_gas: float = pv2.ONCHAIN_MERGE_GAS_USD,
    params: Params | None = None,
) -> dict:
    """2/3 подбор / 1/3 проверка для одного 1h-рынка (отдельный банк 35 $), обратно совместимый интерфейс."""
    prm = params or Params(
        use_student_t=use_student_t, use_btc_cross_toxic=use_btc_cross_toxic,
        latency_ms=latency_ms, merge_gas=merge_gas, hedgeable_check=use_btc_cross_toxic,
    )
    out = run_sim({frame: ws_windows}, prm, btc_timeline, shared_bank=False, span_sec=span_sec)
    return {
        "train": _aggregate([r for r in out["results"] if r["train"]]),
        "test": _aggregate([r for r in out["results"] if not r["train"]]),
        "btc_cancels": out["btc_cancels"],
    }


def evaluate_portfolio(
    loaded: dict[str, list[tuple[int, str, list[dict], dict]]],
    params: Params,
    btc_timeline: list[tuple[float, str | None]] | None,
    span_sec: int = 3600,
) -> dict:
    """Портфель 4×1h на общем банке 35 $ (резерв хеджа + MAX_UNHEDGED_WINDOWS) с PnL, PF и MaxDD."""
    out = run_sim(loaded, params, btc_timeline, shared_bank=True, span_sec=span_sec)
    res = out["results"]
    return {
        "train": _aggregate([r for r in res if r["train"]]),
        "test": _aggregate([r for r in res if not r["train"]]),
        "pf_test": _profit_factor([r for r in res if not r["train"]]),
        "pf_all": _profit_factor(res),
        "final_equity": out["final_equity"],
        "max_dd": out["max_dd"],
        "anti_corr_blocks": out["anti_corr_blocks"],
        "per_frame_test": {
            fr: _aggregate([r for r in res if not r["train"] and r["frame"] == fr]) for fr in loaded
        },
    }


def _self_check() -> None:
    st = 1_700_000_000
    ticks = []
    for i in range(60):
        ts = st + i * 10.0
        if i < 20:
            q = (0.49, 0.50, 0.49, 0.50, 50000.0)
        elif i < 40:
            q = (0.45, 0.46, 0.53, 0.54, 49990.0)
        else:
            q = (0.53, 0.54, 0.45, 0.46, 50010.0)
        ticks.append({"ts": ts, "up_bid": q[0], "up_ask": q[1], "down_bid": q[2], "down_ask": q[3], "btc_mid": q[4]})
    wins = [(st + k * 3600, "up", [{**t, "ts": t["ts"] + k * 3600} for t in ticks], {"price_to_beat": 50000.0}) for k in range(6)]
    res = evaluate_frame_v2(wins, 3600, "1h", use_student_t=True, use_btc_cross_toxic=False)
    assert res["train"]["paired"] >= 1 and res["test"]["paired"] >= 1
    assert res["train"]["pnl"] > 0 and res["test"]["pnl"] > 0
    # Портфельный режим на синтетике: общий банк, два «рынка» одновременно, без падений и с положительным PnL
    port = evaluate_portfolio({"1h": wins, "eth-1h": wins}, Params(use_btc_cross_toxic=False), None)
    assert port["test"]["n"] >= 1 and port["final_equity"] > pv2.START_CASH
    print("pfair_v2_backtest ok")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Read-only 2/3 -> 1/3 backtester for p_fair+ vs base fair_maker")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--maker-risk", action="store_true", help="сравнение фильтра одиночной ноги по ws_maker_depth")
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--portfolio", action="store_true", help="общий банк 35 $ на 4×1h (резерв хеджа + анти-корреляция)")
    parser.add_argument("--grid", action="store_true", help="сетка гипотез H1–H5 в портфельном режиме")
    parser.add_argument("--ptb-delay-sec", type=float, default=180.0, help="задержка Gamma price_to_beat (по умолчанию 180 с)")
    parser.add_argument("--latency-ms", type=int, default=60)
    parser.add_argument("--taker-fee-bps", type=float, default=0.0)
    parser.add_argument("--no-fees", action="store_true", help="отключить учёт комиссий Polymarket CLOB V2")
    parser.add_argument("--no-fok", action="store_true")
    parser.add_argument("--fok-edge", type=float, default=Params.fok_edge)
    parser.add_argument("--fair-margin", type=float, default=Params.fair_margin)
    parser.add_argument("--pair-early", type=float, default=Params.pair_early)
    parser.add_argument("--pair-late", type=float, default=Params.pair_late)
    parser.add_argument("--late-sec", type=float, default=Params.late_sec)
    parser.add_argument("--stop-px", type=float, default=Params.stop_px)
    parser.add_argument("--entry-lo", type=float, default=Params.entry_lo)
    parser.add_argument("--entry-hi", type=float, default=Params.entry_hi)
    parser.add_argument("--entry-hedge-cap", type=float, default=None, help="вход только если entry + встречный ask <= cap")
    parser.add_argument("--hedge-asap", action="store_true", help="тейкер-хедж сразу после филла первой ноги")
    parser.add_argument("--max-unhedged", type=int, default=Params.max_unhedged)
    parser.add_argument("--sigma-realized-floor", action="store_true")
    parser.add_argument("--instant-merge", action="store_true", help="оптимистичный возврат кэша из MERGE (по умолчанию выкл, как реал)")
    return parser


def _params_from_args(args) -> Params:
    return Params(
        latency_ms=args.latency_ms, ptb_delay_sec=args.ptb_delay_sec,
        use_poly_fees=not args.no_fees, taker_fee_bps=args.taker_fee_bps,
        allow_fok=not args.no_fok, fok_edge=args.fok_edge, fair_margin=args.fair_margin,
        pair_early=args.pair_early, pair_late=args.pair_late, late_sec=args.late_sec, stop_px=args.stop_px,
        entry_lo=args.entry_lo, entry_hi=args.entry_hi, entry_hedge_cap=args.entry_hedge_cap,
        hedge_asap=args.hedge_asap,
        max_unhedged=args.max_unhedged, sigma_realized_floor=args.sigma_realized_floor,
        instant_merge=args.instant_merge,
    )


GRID = (
    ("current", {}),
    ("H1a no_fok", {"allow_fok": False}),
    ("H1b fok_edge=0.05", {"fok_edge": 0.05}),
    ("H2 late=60s", {"late_sec": 60.0}),
    ("H2 late=120s", {"late_sec": 120.0}),
    ("H4 margin=0.04", {"fair_margin": 0.04}),
    ("H5 sigma_floor", {"sigma_realized_floor": True}),
    ("H1a+H2 no_fok,late=60s", {"allow_fok": False, "late_sec": 60.0}),
    ("H1a+H4 no_fok,margin=0.04", {"allow_fok": False, "fair_margin": 0.04}),
)


def _print_portfolio(name: str, r: dict) -> None:
    tr, te = r["train"], r["test"]
    pf = r["pf_test"]
    per = " ".join(f"{fr}:{a['pnl']:+.2f}(n={a['n']},lo{(a['roi_lo'] or 0) * 100:+.0f}%)" for fr, a in r["per_frame_test"].items())
    print(
        f"  {name:26s} | TR n={tr['n']:3d} {tr['pnl']:+7.2f}$ | TE n={te['n']:3d} {te['pnl']:+7.2f}$ "
        f"PF={'-' if pf is None else f'{pf:.2f}'} | eq={r['final_equity']:.2f} maxDD={r['max_dd']:.2f}$ "
        f"antiCorr={r['anti_corr_blocks']} | {per}"
    )


def main() -> None:
    args = _build_parser().parse_args()
    if args.self_check:
        _self_check()
        return

    data_dir = args.data_dir or (Path("/app/data") if Path("/app/data").is_dir() else Path(__file__).resolve().parent.parent / "data")
    db_mo = data_dir / "momoney.sqlite"
    if args.maker_risk:
        from app.maker_replay import report
        report(db_mo, "pfair")
        return
    loaded = {}
    for fr, span_sec, rel in TARGETS:
        loaded[fr] = (span_sec, load_ws_windows_ro(db_mo, data_dir / rel, fr, span_sec))
    btc_tl = build_btc_toxic_timeline(loaded["1h"][1])

    if args.portfolio or args.grid:
        wins = {fr: loaded[fr][1] for fr, _s, _r in TARGETS}
        base = _params_from_args(args)
        print(
            f"=== Портфель 4×1h, общий банк {pv2.START_CASH:.0f} $, окон: "
            + ", ".join(f"{fr}={len(w)}" for fr, w in wins.items())
            + f", ptb_delay={base.ptb_delay_sec:.0f}с, lat={base.latency_ms}мс, taker_fee={base.taker_fee_bps:.0f}bps ==="
        )
        if args.grid:
            for name, over in GRID:
                _print_portfolio(name, evaluate_portfolio(wins, replace(base, **over), btc_tl))
        else:
            _print_portfolio("custom", evaluate_portfolio(wins, base, btc_tl))
        return
    print(f"=== Бэктест p_fair+ (2/3 подбор / 1/3 проверка, 60 мс, банк {pv2.START_CASH:.0f} $, BTC tox transitions: {len(btc_tl)}) ===")

    totals = {k: [0.0, 0.0, 0, 0, 0, 0] for k in ("base", "pfair_norm", "pfair_t5")}
    for fr, span_sec, _ in TARGETS:
        wins = loaded[fr][1]
        print(f"\n--- {fr} (окон={len(wins)}) ---")
        for name, use_t, use_btc, gas in (
            ("base",       False, False, 0.0),
            ("pfair_norm", False, True,  pv2.ONCHAIN_MERGE_GAS_USD),
            ("pfair_t5",   True,  True,  pv2.ONCHAIN_MERGE_GAS_USD),
        ):
            r = evaluate_frame_v2(wins, span_sec, fr, use_student_t=use_t, use_btc_cross_toxic=use_btc, btc_timeline=btc_tl, merge_gas=gas)
            tr, te = r["train"], r["test"]
            totals[name][0] += tr["pnl"]; totals[name][1] += te["pnl"]
            totals[name][2] += tr["paired"]; totals[name][3] += tr["one_sided"]
            totals[name][4] += te["paired"]; totals[name][5] += te["one_sided"]
            print(
                f"  {name:11s} | TR: {tr['paired']:2d}/{tr['one_sided']:2d} {tr['pnl']:+6.2f}$ (lo {(tr['roi_lo'] or 0)*100:+6.2f}%) | "
                f"TE: {te['paired']:2d}/{te['one_sided']:2d} {te['pnl']:+6.2f}$ (lo {(te['roi_lo'] or 0)*100:+6.2f}%) | btcCanc={r['btc_cancels']}"
            )
    print("\n=== ИТОГО ПО ВСЕМ 4×1h ===")
    for name, v in totals.items():
        print(f"  {name:11s} | TR: {v[2]:3d}/{v[3]:2d} {v[0]:+6.2f}$ | TE: {v[4]:2d}/{v[5]:2d} {v[1]:+6.2f}$ | SUM={v[0]+v[1]:+6.2f}$")


if __name__ == "__main__":
    main()
