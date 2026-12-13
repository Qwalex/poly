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
from collections import deque
from pathlib import Path

if __package__ in (None, ""):
    _root = str(Path(__file__).resolve().parent.parent)
    if _root not in sys.path:
        sys.path.insert(0, _root)

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app import pfair_v2 as pv2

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


def evaluate_frame_v2(
    ws_windows: list[tuple[int, str, list[dict], dict]],
    span_sec: int,
    frame: str,
    use_student_t: bool = True,
    use_btc_cross_toxic: bool = True,
    btc_timeline: list[tuple[float, str | None]] | None = None,
    latency_ms: int = 60,
    merge_gas: float = pv2.ONCHAIN_MERGE_GAS_USD,
) -> dict:
    """2/3 подбор / 1/3 проверка для одного 1h-рынка с честной задержкой 60 мс."""
    coin = pv2.coin_for_frame(frame)
    min_sig = feeds.MIN_SIGMA_BY_COIN.get(coin, 1.0)
    total = len(ws_windows)
    cut = (2 * total) // 3
    sigma_seed: deque[tuple[int, float]] = deque(maxlen=180)
    iv = pv2.CausalIVTrackerV2(use_student_t=use_student_t, df=pv2.STUDENT_T_DF, twap_pad=pv2.TWAP_PAD_SEC)
    tr_res, te_res = [], []
    btc_idx = 0
    btc_cancels = 0
    lat = latency_ms / 1000.0

    for idx, (st, out, ticks, meta) in enumerate(ws_windows):
        ptb = meta.get("price_to_beat")
        strike = float(ptb) if (ptb and float(ptb) > 0) else (float(meta["spot_at_start"]) if meta.get("spot_at_start") else None)
        if not strike or strike <= 0:
            strike = next((float(t["btc_mid"]) for t in ticks if t.get("btc_mid") and (float(t["ts"]) - st) <= 5.0), None)
        if not strike or strike <= 0:
            continue

        state = base_mm._empty_state()
        cash = pv2.START_CASH
        btc_seconds = deque(sigma_seed, maxlen=180)
        open_orders: list[dict] = []
        pending_fok: list[dict] = []
        next_oid = 1
        stop_since = None

        for t in ticks:
            ts = float(t["ts"])
            sec_left = (st + span_sec) - ts
            mins_left = sec_left / 60.0
            ub, ua = base_mm._price(t.get("up_bid")), base_mm._price(t.get("up_ask"))
            db, da = base_mm._price(t.get("down_bid")), base_mm._price(t.get("down_ask"))
            sp = t.get("btc_mid")
            if None in (ub, ua, db, da) or sp is None:
                continue
            spot = float(sp)
            sec = int(ts)
            if btc_seconds and btc_seconds[-1][0] == sec:
                btc_seconds[-1] = (sec, spot)
            else:
                btc_seconds.append((sec, spot))

            d3, raw_sig = _spot_stats(btc_seconds)
            own_tox = feeds.toxic_side(d3, raw_sig, min_sigma=min_sig)
            btc_tox = None
            if use_btc_cross_toxic and btc_timeline and coin != "btc":
                btc_tox, btc_idx = _lookup_btc_tox(btc_timeline, btc_idx, ts)
            toxic, tox_src = pv2.cross_coin_toxic(coin, own_tox, btc_tox)
            bq = {"up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da}
            by_side = {"up": (ub, ua), "down": (db, da)}

            sig = iv.sigma_for(coin, raw_sig, spot)
            pf = pv2.fair_prob_up_v2(
                spot, strike, sig, sec_left,
                min_sigma=max(1e-6, spot * 5e-6),
                use_student_t=use_student_t,
            )
            iv.observe(coin, ts, spot, strike, 0.5 * (ub + ua), sec_left)

            # 0. FOK arrival
            still_fok = []
            for req in pending_fok:
                if ts + 1e-9 < req["arrive_at"]:
                    still_fok.append(req)
                    continue
                _b, a_cur = by_side[req["side"]]
                if a_cur <= req["limit_px"] + 1e-9 and req["stake"] <= cash + 1e-9:
                    if req["role"] == "hedge":
                        plan = base_mm.hedge_plan(cash, state, req["side"], a_cur, pair_max=base_mm.PAIR_MAX_LATE)
                        if plan is not None:
                            _buy(state, req["side"], a_cur, plan["stake"], "hedge")
                            cash -= plan["stake"]
                    elif base_mm._invested(state) <= 1e-9 and not state.get("stopped"):
                        st_amt = base_mm.entry_stake(cash + base_mm._invested(state), cash, a_cur)
                        if st_amt is not None:
                            _buy(state, req["side"], a_cur, st_amt, "main")
                            if state.get("first_add_ts") is None:
                                state["first_add_ts"] = ts
                            cash -= st_amt
                            for o in open_orders:
                                if o["cancel_at"] is None:
                                    o["cancel_at"] = ts + lat
            pending_fok = still_fok
            if base_mm.window_lock(state) > 1e-9:
                break

            # 1. Limit fills
            still_orders = []
            for o in open_orders:
                if o["cancel_at"] is not None and ts >= o["cancel_at"] - 1e-9:
                    continue
                if ts <= o["placed_at"] + 1e-9:
                    still_orders.append(o)
                    continue
                b_s, a_s = by_side[o["side"]]
                if base_mm.order_filled(o, b_s, a_s, ts):
                    if o["role"] == "entry" and base_mm._invested(state) > 1e-9:
                        other_s = base_mm._other(o["side"])
                        other_sh = base_mm._shares(state, other_s)
                        if base_mm._shares(state, o["side"]) > 1e-9 or other_sh <= 1e-9:
                            continue
                        avg_o = float((state.get("stake_by_side") or {}).get(other_s) or 0) / other_sh
                        if avg_o + o["limit_px"] > base_mm.PAIR_MAX + 1e-9:
                            continue
                    stake = max(base_mm.MIN_STAKE, round(o["shares"] * o["limit_px"], 2))
                    if stake <= cash + 1e-9:
                        role_pos = "main" if (o["role"] == "entry" and base_mm._invested(state) <= 1e-9) else "hedge"
                        _buy(state, o["side"], o["limit_px"], stake, role_pos)
                        if state.get("first_add_ts") is None:
                            state["first_add_ts"] = ts
                        cash -= stake
                        continue
                still_orders.append(o)
            open_orders = still_orders
            if base_mm.window_lock(state) > 1e-9:
                break

            # 2. Decisions
            visible = [o for o in open_orders if o["cancel_at"] is None]
            equity = cash + base_mm._shares(state, "up") * (0.5 * (ub + ua)) + base_mm._shares(state, "down") * (0.5 * (db + da))
            act = base_mm.next_actions_fair(
                mins_left, bq, cash, equity, state, visible, pf, toxic,
                span_sec / 60.0, frame, ts, allow_fok=True, allow_stop=True,
            )
            if tox_src == "btc_lead" and any("токсич" in r.lower() or "импульс" in r.lower() for _, r in act["cancel"]):
                btc_cancels += 1
            if act["stop_sell"] is not None:
                if stop_since is None:
                    stop_since = ts
                if (ts - stop_since) < base_mm.STOP_CONFIRM_SEC - 1e-9:
                    act["stop_sell"] = None
                    act["cancel"] = [(oid, r) for oid, r in act["cancel"] if r != "стоп-продажа односторонней ноги"]
                else:
                    stop_since = None
            else:
                stop_since = None
            cids = {oid for oid, _ in act["cancel"]}
            if cids:
                for o in open_orders:
                    if o["id"] in cids and o["cancel_at"] is None:
                        o["cancel_at"] = ts + lat
            if act["stop_sell"] is not None:
                ss = act["stop_sell"]
                sh = base_mm._shares(state, ss["side"])
                if sh > 1e-9:
                    state["_stop_proceeds"] = sh * ss["price"]
                    state["shares_by_side"][ss["side"]] = 0.0
                    state["stopped"] = True
                    break
            if act["merge"]:
                break
            if act["snipe"] is not None and not any(r["role"] == "entry" for r in pending_fok):
                sn = act["snipe"]
                if (not use_btc_cross_toxic) or pv2.is_entry_hedgeable(sn["stake"], sn["shares"], sn["limit_px"]):
                    pending_fok.append({"side": sn["side"], "limit_px": sn["limit_px"], "stake": sn["stake"], "role": "entry", "arrive_at": ts + lat})
            if act["take"] is not None and not any(r["role"] == "hedge" for r in pending_fok):
                lg = act["take"]
                pending_fok.append({"side": lg["side"], "limit_px": lg["price"], "stake": lg["stake"], "role": "hedge", "arrive_at": ts + lat})
            for p in act.get("places") or []:
                if p["role"] == "entry" and use_btc_cross_toxic and not pv2.is_entry_hedgeable(p["stake"], p["shares"], p["limit_px"]):
                    continue
                open_orders.append({"id": next_oid, "side": p["side"], "limit_px": p["limit_px"], "shares": p["shares"], "role": p["role"], "placed_at": ts + lat, "cancel_at": None})
                next_oid += 1

        res = _window_result(state, out)
        if res is not None:
            if res["paired"] and merge_gas > 0:
                res["pnl"] -= merge_gas
                res["roi"] = res["pnl"] / res["cost"]
            (tr_res if idx < cut else te_res).append(res)
        for t in ticks:
            if t.get("btc_mid") is not None:
                sec = int(float(t["ts"]))
                if sigma_seed and sigma_seed[-1][0] == sec:
                    sigma_seed[-1] = (sec, float(t["btc_mid"]))
                else:
                    sigma_seed.append((sec, float(t["btc_mid"])))

    return {
        "train": _aggregate(tr_res),
        "test": _aggregate(te_res),
        "btc_cancels": btc_cancels,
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
    print("pfair_v2_backtest ok")


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only 2/3 -> 1/3 backtester for p_fair+ vs base fair_maker")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()
    if args.self_check:
        _self_check()
        return

    data_dir = args.data_dir or (Path("/app/data") if Path("/app/data").is_dir() else Path(__file__).resolve().parent.parent / "data")
    db_mo = data_dir / "momoney.sqlite"
    loaded = {}
    for fr, span_sec, rel in TARGETS:
        loaded[fr] = (span_sec, load_ws_windows_ro(db_mo, data_dir / rel, fr, span_sec))
    btc_tl = build_btc_toxic_timeline(loaded["1h"][1])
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
