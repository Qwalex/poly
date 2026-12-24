"""Офлайн-бэктестер стратегий momoney с честной проверкой 2/3 подбор и 1/3 проверка.

Читает базы строго в режиме read-only:
  - polyhistory.sqlite (5m, таблица signal_ticks + windows)
  - polyhistory-15m.sqlite (15m, таблица signal_ticks + windows)
  - momoney.sqlite (таблица ws_ticks с субсекундным стаканом и BTC mid, если уже накоплена)

Правила оценки (.cursor/rules/strategy-review.mdc):
  - Единица наблюдения — одно окно (start_ts).
  - Хронологическая отсечка: первые 2/3 окон — подбор, последняя 1/3 — проверка.
  - 5m и 15m считаются строго раздельно.
  - Подтверждение только если стратегия положительна на подборе и на проверке n >= 30, roi_lo > 0.
  - Пока на субсекундных ws_ticks нет >= 30 окон на проверке с roi_lo > 0, мейкер-схема
    явно маркируется как экспериментальная бумажная проверка, а не подтверждённый край.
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

from app import momoney
from app import momoney_feeds as feeds
from app.poly_fees import calc_taker_fee, fee_rate_for_frame, taker_sell_net_proceeds

MIN_WINDOWS_CONFIRM = 30
BANK = 100.0


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def _window_result(state: dict, outcome: str) -> dict | None:
    cost = float(state.get("window_stake") or 0.0)
    if cost <= 1e-9:
        return None
    fees = float(state.get("window_fees") or 0.0)
    u_sh = float((state.get("shares_by_side") or {}).get("up") or 0.0)
    d_sh = float((state.get("shares_by_side") or {}).get("down") or 0.0)
    u_cost = float((state.get("stake_by_side") or {}).get("up") or 0.0)
    d_cost = float((state.get("stake_by_side") or {}).get("down") or 0.0)
    payout = u_sh if outcome == "up" else d_sh
    pnl = payout - cost - fees
    is_pair = u_sh > 1e-9 and d_sh > 1e-9
    pair_pnl = 0.0
    if is_pair:
        matched = min(u_sh, d_sh)
        pair_pnl = matched * (1.0 - (u_cost / u_sh) - (d_cost / d_sh)) - fees
    total_cost = cost + fees
    return {
        "cost": total_cost,
        "pnl": pnl,
        "ret": pnl / total_cost,
        "paired": is_pair,
        "pair_pnl": pair_pnl,
        "dir_pnl": pnl - pair_pnl,
    }


def _aggregate(results: list[dict]) -> dict:
    n = len(results)
    if n == 0:
        return {
            "n": 0,
            "paired": 0,
            "one_sided": 0,
            "cost": 0.0,
            "pnl": 0.0,
            "pair_pnl": 0.0,
            "dir_pnl": 0.0,
            "roi": None,
            "roi_lo": None,
            "weighted_roi": None,
        }
    rets = [r["ret"] for r in results]
    mean = sum(rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    total_cost = sum(r["cost"] for r in results)
    total_pnl = sum(r["pnl"] for r in results)
    return {
        "n": n,
        "paired": sum(1 for r in results if r["paired"]),
        "one_sided": sum(1 for r in results if not r["paired"]),
        "cost": total_cost,
        "pnl": total_pnl,
        "pair_pnl": sum(r["pair_pnl"] for r in results),
        "dir_pnl": sum(r["dir_pnl"] for r in results),
        "roi": mean,
        "roi_lo": mean - half,
        "weighted_roi": total_pnl / total_cost if total_cost > 0 else 0.0,
    }


def _buy(state: dict, side: str, price: float, stake: float, role: str, taker_fee_rate: float = 0.0) -> float:
    shares = stake / price
    fee = calc_taker_fee(stake, price, taker_fee_rate) if taker_fee_rate > 0 else 0.0
    state["window_stake"] += stake
    state["window_fees"] = float(state.get("window_fees") or 0.0) + fee
    state["stake_by_side"][side] = state["stake_by_side"].get(side, 0.0) + stake
    state["shares_by_side"][side] = state["shares_by_side"].get(side, 0.0) + shares
    state["last_by_side"][side] = price
    if role == "main" and state["main_side"] is None:
        state["main_side"] = side
    if role == "hedge":
        state["hedge"] = True
    return fee


def sim_legacy_taker(ticks: list[dict], start_ts: int, span_sec: int, outcome: str) -> dict | None:
    """Прежняя схема: тейкер по ask в 0,40–0,55, усреднение до 8 %, пауза 15/20 с, PAIR_MAX = 0,90."""
    state = momoney._empty_state()
    cool = 20 if span_sec > 480 else 15
    last_add_ts: float | None = None
    cash = BANK

    for t in ticks:
        ts = float(t["ts"])
        elapsed = ts - start_ts
        mins_left = (start_ts + span_sec - ts) / 60.0
        if mins_left < momoney.MIN_LEFT or mins_left > span_sec / 60.0 + 1e-9:
            continue
        up = momoney._price(t.get("up_ask"))
        down = momoney._price(t.get("down_ask"))
        if up is None or down is None:
            continue
        if momoney.window_lock(state) > 1e-9:
            break
        if last_add_ts is not None and (ts - last_add_ts) < cool:
            continue
        quotes = {"up": up, "down": down}
        held = [s for s in ("up", "down") if momoney._shares(state, s) > 1e-9]
        if not held:
            if elapsed < cool:
                continue
            band = [(px, s) for s, px in quotes.items() if 0.40 - 1e-9 <= px <= 0.55 + 1e-9]
            if not band:
                continue
            px, side = min(band)
            stake = min(2.0, cash)
            if stake < 1.0:
                continue
            _buy(state, side, px, stake, "main")
            cash -= stake
            last_add_ts = ts
            continue
        first = held[0]
        second = momoney._other(first)
        # Хедж с порогом 0,90.
        target = momoney._shares(state, first)
        need = target - momoney._shares(state, second)
        avg_first = state["stake_by_side"].get(first, 0.0) / target
        h_px = quotes[second]
        if need > 1e-9 and avg_first + h_px <= 0.90 + 1e-9:
            raw = need * h_px
            stake = momoney._cents(max(1.0, raw))
            if stake + 1e-9 < raw:
                stake = momoney._cents(stake + 0.01)
            if stake <= cash + 1e-9:
                new_sh = momoney._shares(state, second) + stake / h_px
                if min(target, new_sh) - (state["window_stake"] + stake) > 1e-9:
                    _buy(state, second, h_px, stake, "hedge")
                    cash -= stake
                    last_add_ts = ts
                    continue
        if momoney._shares(state, second) > 1e-9 or not (0.40 - 1e-9 <= quotes[first] <= 0.55 + 1e-9):
            continue
        last_px = state["last_by_side"].get(first)
        if last_px is not None and abs(quotes[first] - last_px) + 1e-9 < 0.03:
            continue
        room = BANK * 0.08 - state["stake_by_side"].get(first, 0.0)
        stake = min(2.0, momoney._cents(min(room, cash)))
        if stake >= 1.0:
            _buy(state, first, quotes[first], stake, "main")
            cash -= stake
            last_add_ts = ts
    return _window_result(state, outcome)


def sim_taker_balanced(ticks: list[dict], start_ts: int, span_sec: int, outcome: str) -> dict | None:
    """Тейкер по ask только в сбалансированном стакане 0,42–0,58, без усреднения, PAIR_MAX = 0,96."""
    state = momoney._empty_state()
    cash = BANK

    for t in ticks:
        ts = float(t["ts"])
        mins_left = (start_ts + span_sec - ts) / 60.0
        if mins_left <= 0:
            break
        ub, ua = momoney._price(t.get("up_bid")), momoney._price(t.get("up_ask"))
        db, da = momoney._price(t.get("down_bid")), momoney._price(t.get("down_ask"))
        if None in (ub, ua, db, da):
            continue
        if momoney.window_lock(state) > 1e-9:
            break
        if state["window_stake"] <= 1e-9:
            if mins_left < momoney.MIN_LEFT:
                break
            if not momoney.is_balanced(ub, ua, db, da):
                continue
            side = "up" if ua <= da + 1e-9 else "down"
            px = ua if side == "up" else da
            stake = momoney.entry_stake(BANK, cash)
            if stake is None:
                continue
            _buy(state, side, px, stake, "main")
            cash -= stake
            continue
        heavy, light, _need = momoney._imbalance(state)
        if not light:
            continue
        ask = ua if light == "up" else da
        plan = momoney.hedge_plan(cash, state, light, ask)
        if plan is not None:
            _buy(state, light, plan["price"], plan["stake"], "hedge")
            cash -= plan["stake"]
    return _window_result(state, outcome)


def sim_maker_v2(
    ticks: list[dict],
    start_ts: int,
    span_sec: int,
    outcome: str,
    use_btc_guard: bool = True,
    frame: str | None = None,
) -> dict | None:
    """Новая мейкер-схема (app/momoney.py): консервативное исполнение + фильтр токсичного потока + стоп-продажа."""
    state = momoney._empty_state()
    open_orders: list[dict] = []
    next_oid = 1
    cash = BANK
    span_min = span_sec / 60.0
    eff_frame = frame or (
        "1d" if span_sec >= 86400 else ("4h" if span_sec >= 14400 else ("1h" if span_sec >= 3600 else ("15m" if span_sec > 480 else "5m")))
    )
    coin = eff_frame.split("-", 1)[0] if "-" in eff_frame else "btc"
    min_sig = feeds.MIN_SIGMA_BY_COIN.get(coin, 1.0)
    btc_seconds: deque[tuple[int, float]] = deque(maxlen=180)
    stop_since: float | None = None

    def _btc_toxic(ts: float, btc_mid) -> str | None:
        if not use_btc_guard or btc_mid is None:
            return None
        val = float(btc_mid)
        sec = int(ts)
        if btc_seconds and btc_seconds[-1][0] == sec:
            btc_seconds[-1] = (sec, val)
        else:
            btc_seconds.append((sec, val))
        if len(btc_seconds) < 8:
            return None
        prior = None
        for s, p in reversed(btc_seconds):
            if sec - s >= 3:
                prior = p
                break
        if prior is None:
            return None
        ordered = list(btc_seconds)
        diffs = [
            (rp - lp) / (rs - ls)
            for (ls, lp), (rs, rp) in zip(ordered, ordered[1:])
            if 0 < (rs - ls) <= 3
        ]
        if len(diffs) < 5:
            return None
        mean = sum(diffs) / len(diffs)
        var = sum((d - mean) ** 2 for d in diffs) / (len(diffs) - 1)
        if var <= 0:
            return None
        return feeds.toxic_side(val - prior, var ** 0.5, min_sigma=min_sig)

    for t in ticks:
        ts = float(t["ts"])
        mins_left = (start_ts + span_sec - ts) / 60.0
        ub, ua = momoney._price(t.get("up_bid")), momoney._price(t.get("up_ask"))
        db, da = momoney._price(t.get("down_bid")), momoney._price(t.get("down_ask"))
        if None in (ub, ua, db, da):
            continue
        book_quotes = {"up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da}
        toxic = _btc_toxic(ts, t.get("btc_mid"))

        # 1. Консервативное исполнение открытых лимиток (только на тике t > t0).
        still_open = []
        for order in open_orders:
            side = order["side"]
            b = ub if side == "up" else db
            a = ua if side == "up" else da
            if momoney.order_filled(order, b, a, ts):
                fill_px = float(order["limit_px"])
                stake = round(float(order["shares"]) * fill_px, 2)
                if stake < momoney.MIN_STAKE - 1e-9:
                    stake = momoney.MIN_STAKE
                if stake <= cash + 1e-9:
                    pos_role = "main" if order["role"] == "entry" else "hedge"
                    _buy(state, side, fill_px, stake, pos_role)
                    if state.get("first_add_ts") is None:
                        state["first_add_ts"] = ts
                    cash -= stake
            else:
                still_open.append(order)
        open_orders = still_open

        # 2. Решения мейкера.
        actions = momoney.next_actions(mins_left, book_quotes, cash, BANK, state, open_orders, toxic, span_min, eff_frame, ts)
        if actions.get("stop_sell") is not None:
            if stop_since is None:
                stop_since = ts
            if (ts - stop_since) < momoney.STOP_CONFIRM_SEC - 1e-9:
                actions["stop_sell"] = None
                actions["cancel"] = [
                    (oid, r) for oid, r in actions["cancel"]
                    if r != "стоп-продажа односторонней ноги"
                ]
        else:
            stop_since = None
        if actions["cancel"]:
            cancel_ids = {oid for oid, _reason in actions["cancel"]}
            open_orders = [o for o in open_orders if o["id"] not in cancel_ids]
        if actions.get("stop_sell") is not None:
            ss = actions["stop_sell"]
            sh = momoney._shares(state, ss["side"])
            cost = float(state.get("window_stake") or 0.0)
            fees = float(state.get("window_fees") or 0.0)
            if sh > 1e-9 and cost > 1e-9:
                net_proc, _sf = taker_sell_net_proceeds(sh, float(ss["price"]), fee_rate_for_frame(eff_frame))
                pnl = net_proc - cost - fees
                tot_cost = cost + fees
                return {"cost": tot_cost, "pnl": pnl, "ret": pnl / tot_cost, "paired": False, "pair_pnl": 0.0, "dir_pnl": pnl}
            break
        if actions["take"] is not None:
            leg = actions["take"]
            if leg["stake"] <= cash + 1e-9:
                f = _buy(state, leg["side"], leg["price"], leg["stake"], "hedge", fee_rate_for_frame(eff_frame))
                cash -= leg["stake"] + f
        if actions["merge"]:
            break
        if actions["place"] is not None:
            p = actions["place"]
            open_orders.append({
                "id": next_oid,
                "side": p["side"],
                "limit_px": p["limit_px"],
                "shares": p["shares"],
                "role": p["role"],
                "placed_at": ts,
            })
            next_oid += 1
        if mins_left <= 0:
            break

    return _window_result(state, outcome)


def fair_prob_up(spot: float, strike: float, sigma_1s: float, sec_left: float, min_sigma: float = 1e-6) -> float:
    """Справедливая вероятность Up для цифрового опциона: Phi((S - K) / (sigma_1s * sqrt(T)))."""
    sig = max(float(sigma_1s), float(min_sigma))
    t_left = max(float(sec_left), 1.0)
    z = (float(spot) - float(strike)) / (sig * math.sqrt(t_left))
    p = 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))
    return min(0.99, max(0.01, p))


def _btc_d3s(btc_seconds: deque[tuple[int, float]]) -> float | None:
    if len(btc_seconds) < 2:
        return None
    now_s, now_p = btc_seconds[-1]
    for s, p in reversed(btc_seconds):
        if now_s - s >= 3:
            return now_p - p
    return None


def _estimate_sigma_1s(btc_seconds: deque[tuple[int, float]], min_sigma: float = 1.0) -> float:
    default_sig = min_sigma * 4.0
    if len(btc_seconds) < 6:
        return default_sig
    ordered = list(btc_seconds)
    diffs = [
        (rp - lp) / (rs - ls)
        for (ls, lp), (rs, rp) in zip(ordered, ordered[1:])
        if 0 < (rs - ls) <= 3
    ]
    if len(diffs) < 4:
        return default_sig
    mean = sum(diffs) / len(diffs)
    var = sum((d - mean) ** 2 for d in diffs) / (len(diffs) - 1)
    if var <= 0:
        return min_sigma
    return max(min_sigma, var ** 0.5)


def sim_fair_maker(
    ticks: list[dict],
    start_ts: int,
    span_sec: int,
    outcome: str,
    strike: float | None = None,
    latency_ms: int = 200,
    margin: float = 0.03,
    pair_max: float = 0.96,
    max_unhedged_usd: float = 4.0,
    sigma_seed: deque[tuple[int, float]] | None = None,
    min_sigma: float = 1.0,
) -> dict | None:
    """Реконструированный алгоритм mo-money (fair_maker) с честной задержкой latency_ms.

    - Справедливая цена p_fair по живому BTC (Binance WS) против страйка K.
    - Двустороннее лимитное котирование у min(bid, p_fair - margin) + FOK-снайпинг устаревшего ask <= p_fair - margin.
    - Отмены, постановки и FOK-заявки вступают в силу ТОЛЬКО через latency_ms (учёт adverse selection во время отмены
      и промаха по устаревшему ask на реальном RTT VPS).
    - Точное выравнивание шаров до пары <= pair_max и виртуальный MERGE после положительного замка.
    """
    if strike is None or strike <= 0:
        return None
    state = momoney._empty_state()
    cash = BANK
    lat = max(0.0, float(latency_ms) / 1000.0)
    btc_seconds: deque[tuple[int, float]] = deque(sigma_seed, maxlen=180) if sigma_seed is not None else deque(maxlen=180)

    # Открытые лимитки: {"id", "side", "limit_px", "shares", "role", "placed_at", "cancel_at"}
    open_orders: list[dict] = []
    # Отложенные FOK-заявки, летящие к бирже: {"side", "limit_px", "stake", "role", "arrive_at"}
    pending_fok: list[dict] = []
    next_oid = 1

    for t in ticks:
        ts = float(t["ts"])
        sec_left = (start_ts + span_sec) - ts
        mins_left = sec_left / 60.0
        ub, ua = momoney._price(t.get("up_bid")), momoney._price(t.get("up_ask"))
        db, da = momoney._price(t.get("down_bid")), momoney._price(t.get("down_ask"))
        btc_mid = t.get("btc_mid")
        if None in (ub, ua, db, da) or btc_mid is None:
            continue
        btc = float(btc_mid)
        sec = int(ts)
        if btc_seconds and btc_seconds[-1][0] == sec:
            btc_seconds[-1] = (sec, btc)
        else:
            btc_seconds.append((sec, btc))

        by_side = {"up": (ub, ua), "down": (db, da)}

        # 1. Исполнение отложенных FOK-заявок, долетевших к моменту ts (по АКТУАЛЬНОМУ ask(ts), не старому!).
        still_fok = []
        for req in pending_fok:
            if ts + 1e-9 < req["arrive_at"]:
                still_fok.append(req)
                continue
            b_cur, a_cur = by_side[req["side"]]
            # FOK по предельной цене: исполняется только если реальный ask(ts) <= limit_px.
            if a_cur <= req["limit_px"] + 1e-9 and req["stake"] <= cash + 1e-9:
                if req["role"] == "hedge":
                    plan = momoney.hedge_plan(cash, state, req["side"], a_cur)
                    if plan is not None:
                        _buy(state, req["side"], a_cur, plan["stake"], "hedge")
                        cash -= plan["stake"]
                elif momoney.window_lock(state) <= 1e-9:
                    _buy(state, req["side"], a_cur, req["stake"], "main")
                    cash -= req["stake"]
        pending_fok = still_fok

        # 2. Обработка открытых лимиток: отмена вступает в силу в cancel_at; до cancel_at ордер ещё в стакане!
        still_open = []
        for order in open_orders:
            cancel_at = order.get("cancel_at")
            if cancel_at is not None and ts >= cancel_at - 1e-9:
                continue  # успели снять до этого тика
            if ts <= order["placed_at"] + 1e-9:
                still_open.append(order)  # ордер ещё не долетел или поставлен на этом тике
                continue
            b_cur, a_cur = by_side[order["side"]]
            if momoney.order_filled(order, b_cur, a_cur, ts):
                fill_px = float(order["limit_px"])
                stake = round(float(order["shares"]) * fill_px, 2)
                if stake < momoney.MIN_STAKE - 1e-9:
                    stake = momoney.MIN_STAKE
                if stake <= cash + 1e-9:
                    pos_role = "main" if order["role"] == "entry" else "hedge"
                    _buy(state, order["side"], fill_px, stake, pos_role)
                    cash -= stake
            else:
                still_open.append(order)
        open_orders = still_open

        # Если замок уже строго положительный — виртуальный MERGE, закрываем окно.
        if momoney.window_lock(state) > 1e-9:
            break
        if mins_left <= 0:
            break

        sigma_1s = _estimate_sigma_1s(btc_seconds, min_sigma=min_sigma)
        p_up = fair_prob_up(btc, strike, sigma_1s, sec_left, min_sigma=min_sigma)
        p_fair = {"up": p_up, "down": 1.0 - p_up}

        s_up = momoney._shares(state, "up")
        s_dn = momoney._shares(state, "down")
        heavy, light, need = momoney._imbalance(state)

        # 3. Защита открытых лимиток: если p_fair упала ниже limit_px + 0.01 — немедленно шлём отмену (+latency).
        for order in open_orders:
            if order.get("cancel_at") is not None:
                continue
            s = order["side"]
            pf = p_fair[s]
            if order["role"] == "entry":
                if float(order["limit_px"]) > pf - 0.01 + 1e-9 or mins_left < momoney.MIN_LEFT:
                    order["cancel_at"] = ts + lat
                elif heavy == s and state["stake_by_side"].get(s, 0.0) >= max_unhedged_usd - 1e-9:
                    order["cancel_at"] = ts + lat
            elif order["role"] == "hedge":
                if light != s:
                    order["cancel_at"] = ts + lat

        # 4. Логика хеджа недостающей стороны (симметрично для Up/Down).
        if heavy is not None and light is not None and need > 1e-9:
            avg_heavy = float(state["stake_by_side"].get(heavy, 0.0)) / momoney._shares(state, heavy)
            cap = momoney._cents(pair_max - avg_heavy)
            b_l, a_l = by_side[light]
            pf_l = p_fair[light]
            target_px = momoney._cents(min(cap, pf_l - 0.005))
            if cap >= 0.01 and target_px >= 0.01:
                if a_l <= cap + 1e-9 and not any(r["role"] == "hedge" and r["side"] == light for r in pending_fok):
                    plan = momoney.hedge_plan(cash, state, light, a_l)
                    if plan is not None:
                        for o in open_orders:
                            if o["role"] == "hedge" and o.get("cancel_at") is None:
                                o["cancel_at"] = ts + lat
                        if lat <= 1e-9:
                            _buy(state, light, a_l, plan["stake"], "hedge")
                            cash -= plan["stake"]
                            if momoney.window_lock(state) > 1e-9:
                                break
                        else:
                            pending_fok.append({
                                "side": light,
                                "limit_px": cap,
                                "stake": plan["stake"],
                                "role": "hedge",
                                "arrive_at": ts + lat,
                            })
                else:
                    lim_px = momoney._cents(min(b_l, cap))
                    plan = momoney.hedge_plan(cash, state, light, lim_px, is_limit=True) if lim_px >= 0.01 else None
                    active_h = [o for o in open_orders if o["role"] == "hedge" and o["side"] == light and o.get("cancel_at") is None]
                    if plan is not None:
                        keep = False
                        for o in active_h:
                            if (
                                float(o["limit_px"]) <= cap + 1e-9
                                and abs(float(o["limit_px"]) - lim_px) < 0.02 - 1e-9
                                and abs(float(o["shares"]) - plan["shares"]) <= max(0.05, 0.05 * plan["shares"])
                            ):
                                keep = True
                            else:
                                o["cancel_at"] = ts + lat
                        if not keep:
                            open_orders.append({
                                "id": next_oid,
                                "side": light,
                                "limit_px": lim_px,
                                "shares": plan["shares"],
                                "role": "hedge",
                                "placed_at": ts + lat,
                                "cancel_at": None,
                            })
                            next_oid += 1

        # 5. Двусторонний вход / снайпинг перекосов по p_fair (в пределах лимита неперекрытого риска).
        if mins_left >= momoney.MIN_LEFT and state["window_stake"] < max_unhedged_usd - 1e-9:
            unhedged_cost = abs(state["stake_by_side"].get("up", 0.0) - state["stake_by_side"].get("down", 0.0))
            if unhedged_cost < max_unhedged_usd - 1e-9:
                stake = momoney.entry_stake(BANK, min(cash, max_unhedged_usd - unhedged_cost))
                if stake is not None:
                    for s in ("up", "down"):
                        if light == s:
                            continue  # эту сторону уже ведёт хедж
                        b_s, a_s = by_side[s]
                        fair_lim = momoney._cents(p_fair[s] - margin)
                        if fair_lim < 0.10 or fair_lim > 0.90:
                            continue
                        # A) Снайпинг устаревшего ask <= p_fair - margin (одноценный FOK с задержкой lat).
                        if a_s <= fair_lim + 1e-9:
                            if not any(r["role"] == "entry" and r["side"] == s for r in pending_fok):
                                if lat <= 1e-9 and stake <= cash + 1e-9:
                                    _buy(state, s, a_s, stake, "main")
                                    cash -= stake
                                    break
                                pending_fok.append({
                                    "side": s,
                                    "limit_px": fair_lim,
                                    "stake": stake,
                                    "role": "entry",
                                    "arrive_at": ts + lat,
                                })
                            continue
                        # B) Мейкер-лимитка у min(bid, p_fair - margin) (не меньше 5 шаров).
                        lim_px = momoney._cents(min(b_s, fair_lim))
                        if lim_px < 0.10 or lim_px > 0.90:
                            continue
                        lim_stake = momoney.entry_stake(BANK, min(cash, max_unhedged_usd - unhedged_cost), lim_px)
                        if lim_stake is None:
                            continue
                        active_e = [o for o in open_orders if o["role"] == "entry" and o["side"] == s and o.get("cancel_at") is None]
                        keep = False
                        for o in active_e:
                            if abs(float(o["limit_px"]) - lim_px) < 0.02 - 1e-9:
                                keep = True
                            else:
                                o["cancel_at"] = ts + lat
                        if not keep:
                            open_orders.append({
                                "id": next_oid,
                                "side": s,
                                "limit_px": lim_px,
                                "shares": lim_stake / lim_px,
                                "role": "entry",
                                "placed_at": ts + lat,
                                "cancel_at": None,
                            })
                            next_oid += 1

    return _window_result(state, outcome)


def load_signal_windows(db_file: Path, span_sec: int, max_windows: int | None = None) -> list[tuple[int, str, list[dict]]]:
    """Загружает закрытые окна и их тики из signal_ticks (read-only)."""
    if not db_file.exists():
        return []
    with _open_ro(db_file) as conn:
        cols = {row[1] for row in conn.execute("pragma table_info(signal_ticks)")}
        has_bid = "up_bid" in cols and "down_bid" in cols
        limit_sql = f"order by w.start_ts desc limit {int(max_windows)}" if max_windows else "order by w.start_ts asc"
        win_rows = conn.execute(
            f"""select w.start_ts, w.outcome
                from windows w
                where w.outcome in ('up', 'down')
                  and exists (
                    select 1 from signal_ticks s
                    where s.start_ts = w.start_ts and s.offset >= 0 and s.offset <= ?
                  )
                {limit_sql}""",
            (span_sec,),
        ).fetchall()
        if not win_rows:
            return []
        ordered = sorted((int(r["start_ts"]), str(r["outcome"])) for r in win_rows)
        first_st, last_st = ordered[0][0], ordered[-1][0]
        bid_select = "up_bid, down_bid" if has_bid else "null as up_bid, null as down_bid"
        tick_rows = conn.execute(
            f"""select start_ts, ts, up_ask, down_ask, {bid_select}
                from signal_ticks
                where start_ts >= ? and start_ts <= ? and offset >= 0 and offset <= ?
                order by start_ts, ts""",
            (first_st, last_st, span_sec),
        ).fetchall()
    by_start: dict[int, list[dict]] = {}
    for row in tick_rows:
        st = int(row["start_ts"])
        ua = momoney._price(row["up_ask"])
        da = momoney._price(row["down_ask"])
        ub = momoney._price(row["up_bid"])
        db = momoney._price(row["down_bid"])
        # Если в старых тиках нет bid, используем консервативную оценку ask - 0.01 (без завышения).
        if ub is None and ua is not None and ua > 0.02:
            ub = momoney._cents(ua - 0.01)
        if db is None and da is not None and da > 0.02:
            db = momoney._cents(da - 0.01)
        by_start.setdefault(st, []).append({
            "ts": float(row["ts"]),
            "up_bid": ub,
            "up_ask": ua,
            "down_bid": db,
            "down_ask": da,
            "btc_mid": None,
        })
    return [(st, out, by_start[st]) for st, out in ordered if st in by_start and len(by_start[st]) >= 2]


def load_ws_windows(momoney_db: Path, poly_db: Path, frame: str, span_sec: int) -> list[tuple[int, str, list[dict], dict]]:
    """Загружает субсекундные ws_ticks из momoney.sqlite (poly_db + ws_windows + фоллбек по финалу стакана)."""
    if not momoney_db.exists():
        return []
    now = time.time()
    win_meta: dict[int, dict] = {}
    with _open_ro(momoney_db) as mconn:
        tables = {row[0] for row in mconn.execute("select name from sqlite_master where type = 'table'")}
        if "ws_ticks" not in tables:
            return []
        starts = [
            int(r["start_ts"])
            for r in mconn.execute(
                "select distinct start_ts from ws_ticks where frame = ? order by start_ts", (frame,)
            ).fetchall()
            if int(r["start_ts"]) + span_sec < now - 10.0
        ]
        if not starts:
            return []
        if "ws_windows" in tables:
            placeholders = ",".join("?" for _ in starts)
            for r in mconn.execute(
                f"""select start_ts, outcome, price_to_beat, final_price
                    from ws_windows
                    where frame = ? and start_ts in ({placeholders})""",
                [frame, *starts],
            ).fetchall():
                win_meta[int(r["start_ts"])] = {
                    "outcome": str(r["outcome"]) if r["outcome"] in ("up", "down") else None,
                    "price_to_beat": r["price_to_beat"],
                    "final_price": r["final_price"],
                }
        tick_rows = mconn.execute(
            """select start_ts, ts, up_bid, up_ask, down_bid, down_ask, btc_mid
               from ws_ticks
               where frame = ? and start_ts >= ? and start_ts <= ?
               order by start_ts, ts""",
            (frame, starts[0], starts[-1]),
        ).fetchall()
        coin = frame.split("-", 1)[0] if "-" in frame else "btc"
        ref_frame = "1h" if coin == "btc" else f"{coin}-1h"
        ref_spots: dict[int, float] = {}
        for st in starts:
            if st not in win_meta or win_meta[st].get("price_to_beat") is None:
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
            placeholders = ",".join("?" for _ in starts)
            for r in pconn.execute(
                f"""select start_ts, outcome, price_to_beat, final_price
                    from windows
                    where start_ts in ({placeholders}) and outcome in ('up', 'down')""",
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
        if ts < st or ts > st + span_sec:
            continue
        by_start.setdefault(st, []).append({
            "ts": ts,
            "up_bid": r["up_bid"],
            "up_ask": r["up_ask"],
            "down_bid": r["down_bid"],
            "down_ask": r["down_ask"],
            "btc_mid": r["btc_mid"],
        })
    out: list[tuple[int, str, list[dict], dict]] = []
    for st in starts:
        ticks = by_start.get(st) or []
        if len(ticks) < 10:
            continue
        meta = dict(win_meta.get(st) or {})
        if meta.get("outcome") not in ("up", "down"):
            # Только чистые завершённые окна (не обрезанные у старта/финала > 15 с).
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


def sim_fair_live(
    ticks: list[dict],
    start_ts: int,
    span_sec: int,
    outcome: str,
    strike: float | None = None,
    latency_ms: int = 60,
    frame: str = "1h",
    use_iv: bool = True,
    allow_fok: bool = True,
    allow_stop: bool = True,
    pair_max_override: float | None = None,
    fair_margin: float = momoney.FAIR_MARGIN,
    fok_edge: float = momoney.FOK_SNIPE_EDGE,
    sigma_seed: deque[tuple[int, float]] | None = None,
    iv_tracker: momoney.ImpliedVolTracker | None = None,
    min_sigma: float = 1.0,
    entry_lo: float = momoney.FAIR_ENTRY_LO,
    entry_hi: float = momoney.FAIR_ENTRY_HI,
    max_vol_ratio: float | None = None,
    no_entry: bool = False,
    entry_hedge_cap: float | None = None,
) -> dict | None:
    """Точный симулятор боевой next_actions_fair с честной задержкой latency_ms, IV-калибровкой и стопом 30 с.

    max_vol_ratio: новые входы запрещены, пока реализованная σ₁с / подразумеваемая σ (IV) выше порога.
    no_entry: окно целиком без новых входов (пауза после стопа).
    """
    if strike is None or strike <= 0:
        return None
    coin = frame.split("-", 1)[0] if "-" in frame else "btc"
    state = momoney._empty_state()
    cash = BANK
    lat = max(0.0, float(latency_ms) / 1000.0)
    btc_seconds: deque[tuple[int, float]] = deque(sigma_seed, maxlen=180) if sigma_seed is not None else deque(maxlen=180)
    open_orders: list[dict] = []
    pending_fok: list[dict] = []
    next_oid = 1
    stop_since: float | None = None

    for t in ticks:
        ts = float(t["ts"])
        sec_left = (start_ts + span_sec) - ts
        mins_left = sec_left / 60.0
        ub, ua = momoney._price(t.get("up_bid")), momoney._price(t.get("up_ask"))
        db, da = momoney._price(t.get("down_bid")), momoney._price(t.get("down_ask"))
        btc_mid = t.get("btc_mid")
        if None in (ub, ua, db, da) or btc_mid is None:
            continue
        btc = float(btc_mid)
        sec = int(ts)
        if btc_seconds and btc_seconds[-1][0] == sec:
            btc_seconds[-1] = (sec, btc)
        else:
            btc_seconds.append((sec, btc))
        quotes = {"up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da}
        by_side = {"up": (ub, ua), "down": (db, da)}

        # 1. Исполнение долетевших FOK-заявок по актуальному ask(ts).
        still_fok = []
        for req in pending_fok:
            if ts + 1e-9 < req["arrive_at"]:
                still_fok.append(req)
                continue
            _, a_cur = by_side[req["side"]]
            if (req["role"] == "entry" and entry_hedge_cap is not None
                    and a_cur + by_side[momoney._other(req["side"])][1] > float(entry_hedge_cap) + 1e-9):
                continue
            if a_cur <= req["limit_px"] + 1e-9 and req["stake"] <= cash + 1e-9:
                fr_rate = fee_rate_for_frame(frame)
                if req["role"] == "hedge":
                    age = max(0.0, ts - float(state.get("first_add_ts") or ts))
                    pm = float(pair_max_override) if pair_max_override is not None else momoney.effective_pair_max(frame, age)
                    plan = momoney.hedge_plan(cash, state, req["side"], a_cur, pair_max=pm, is_limit=False)
                    if plan is not None:
                        f = _buy(state, req["side"], a_cur, plan["stake"], "hedge", fr_rate)
                        cash -= plan["stake"] + f
                elif momoney._invested(state) <= 1e-9:
                    f = _buy(state, req["side"], a_cur, req["stake"], "main", fr_rate)
                    state["first_add_ts"] = ts
                    cash -= req["stake"] + f
        pending_fok = still_fok

        # 2. Обработка открытых лимиток (отмена вступает в силу в cancel_at).
        still_open = []
        for order in open_orders:
            cancel_at = order.get("cancel_at")
            if cancel_at is not None and ts >= cancel_at - 1e-9:
                continue
            if ts <= order["placed_at"] + 1e-9:
                still_open.append(order)
                continue
            b_cur, a_cur = by_side[order["side"]]
            if momoney.order_filled(order, b_cur, a_cur, ts):
                fill_px = float(order["limit_px"])
                if order["role"] == "entry" and momoney._invested(state) > 1e-9:
                    other_s = momoney._other(order["side"])
                    other_sh = momoney._shares(state, other_s)
                    if momoney._shares(state, order["side"]) > 1e-9 or other_sh <= 1e-9:
                        continue
                    avg_other = float(state["stake_by_side"].get(other_s, 0.0)) / other_sh
                    if avg_other + fill_px > momoney.PAIR_MAX + 1e-9:
                        continue
                stake = round(float(order["shares"]) * fill_px, 2)
                if stake < momoney.MIN_STAKE - 1e-9:
                    stake = momoney.MIN_STAKE
                if stake <= cash + 1e-9:
                    pos_role = "main" if (order["role"] == "entry" and momoney._invested(state) <= 1e-9) else "hedge"
                    _buy(state, order["side"], fill_px, stake, pos_role)
                    if pos_role == "main" and state.get("first_add_ts") is None:
                        state["first_add_ts"] = ts
                    cash -= stake
            else:
                still_open.append(order)
        open_orders = still_open

        if momoney.window_lock(state) > 1e-9 or mins_left <= 0:
            break

        # 3. Расчёт p_fair (строго каузально, обновление IV ПОСЛЕ оценки тика).
        raw_sig = _estimate_sigma_1s(btc_seconds, min_sigma=min_sigma)
        if use_iv and iv_tracker is not None:
            sig = iv_tracker.sigma_for(coin, raw_sig, btc)
            p_up = momoney.fair_prob_up(btc, strike, sig, sec_left, min_sigma=max(1e-6, btc * 5e-6))
            iv_tracker.observe(coin, ts, btc, strike, 0.5 * (ub + ua), sec_left)
        else:
            p_up = momoney.fair_prob_up(btc, strike, raw_sig, sec_left, min_sigma=min_sigma)

        d3 = _btc_d3s(btc_seconds)
        toxic = feeds.toxic_side(d3, raw_sig, min_sigma=min_sigma)
        active_orders = [o for o in open_orders if o.get("cancel_at") is None]
        actions = momoney.next_actions_fair(
            mins_left,
            quotes,
            cash,
            BANK,
            state,
            active_orders,
            p_up,
            toxic=toxic,
            span=span_sec / 60.0,
            frame=frame,
            now=ts,
            fair_margin=fair_margin,
            fok_edge=fok_edge,
            allow_fok=allow_fok,
            allow_stop=allow_stop,
            pair_max_override=pair_max_override,
            entry_lo=entry_lo,
            entry_hi=entry_hi,
            start_ts=start_ts,
            entry_hedge_cap=entry_hedge_cap,
        )

        # Фильтр режима: на плоском окне не открываем новую первую ногу.
        if momoney._invested(state) <= 1e-9:
            block = no_entry
            if not block and max_vol_ratio is not None and use_iv and iv_tracker is not None and iv_tracker.is_warm(coin):
                # σ без пола MIN_SIGMA_BY_COIN: иначе у XRP/SOL пол выше реальной σ₁с и фильтр режет всё.
                free_sig = _estimate_sigma_1s(btc_seconds, min_sigma=1e-12)
                if len(btc_seconds) >= 30 and sig > 0 and free_sig / sig > max_vol_ratio:
                    block = True
            if block:
                actions["snipe"] = None
                actions["places"] = []
                actions["place"] = None
                for o in open_orders:
                    if o.get("cancel_at") is None and o["id"] not in {oid for oid, _ in actions["cancel"]}:
                        actions["cancel"].append((o["id"], "фильтр режима"))

        # Подтверждение глубокого стоп-выхода >= STOP_CONFIRM_SEC непрерывно.
        if actions["stop_sell"] is not None:
            stop_since = ts if stop_since is None else stop_since
            if (ts - stop_since) < momoney.STOP_CONFIRM_SEC - 1e-9:
                actions["stop_sell"] = None
                actions["cancel"] = [(oid, r) for oid, r in actions["cancel"] if r != "стоп-продажа односторонней ноги"]
            else:
                ss = actions["stop_sell"]
                cost = momoney._invested(state)
                fees = float(state.get("window_fees") or 0.0)
                net_proc, _sf = taker_sell_net_proceeds(momoney._shares(state, ss["side"]), float(ss["price"]), fee_rate_for_frame(frame))
                pnl = net_proc - cost - fees
                tot_cost = cost + fees
                return {"cost": tot_cost, "pnl": pnl, "ret": pnl / tot_cost, "paired": False, "pair_pnl": 0.0, "dir_pnl": pnl, "stopped": True}
        else:
            stop_since = None

        cancel_ids = {oid for oid, _ in actions["cancel"]}
        for o in open_orders:
            if o["id"] in cancel_ids and o.get("cancel_at") is None:
                o["cancel_at"] = ts + lat

        if actions["snipe"] is not None and not any(r["role"] == "entry" for r in pending_fok):
            sn = actions["snipe"]
            if lat <= 1e-9 and sn["stake"] <= cash + 1e-9:
                f = _buy(state, sn["side"], sn["ask"], sn["stake"], "main", fee_rate_for_frame(frame))
                state["first_add_ts"] = ts
                cash -= sn["stake"] + f
            else:
                pending_fok.append({
                    "side": sn["side"],
                    "limit_px": sn["limit_px"],
                    "stake": sn["stake"],
                    "role": "entry",
                    "arrive_at": ts + lat,
                })

        if actions["take"] is not None and not any(r["role"] == "hedge" for r in pending_fok):
            leg = actions["take"]
            if lat <= 1e-9 and leg["stake"] <= cash + 1e-9:
                f = _buy(state, leg["side"], leg["price"], leg["stake"], "hedge", fee_rate_for_frame(frame))
                cash -= leg["stake"] + f
                if momoney.window_lock(state) > 1e-9:
                    break
            else:
                pending_fok.append({
                    "side": leg["side"],
                    "limit_px": leg["price"],
                    "stake": leg["stake"],
                    "role": "hedge",
                    "arrive_at": ts + lat,
                })

        for p in actions.get("places") or []:
            open_orders.append({
                "id": next_oid,
                "side": p["side"],
                "limit_px": p["limit_px"],
                "shares": p["shares"],
                "role": p["role"],
                "placed_at": ts + lat,
                "cancel_at": None,
            })
            next_oid += 1

    return _window_result(state, outcome)


def evaluate_ws_fair_live(
    ws_windows: list[tuple[int, str, list[dict], dict]],
    span_sec: int,
    latency_ms: int = 60,
    frame: str = "1h",
    use_iv: bool = True,
    allow_fok: bool = True,
    allow_stop: bool = True,
    pair_max_override: float | None = None,
    entry_lo: float = momoney.FAIR_ENTRY_LO,
    entry_hi: float = momoney.FAIR_ENTRY_HI,
    fok_edge: float = momoney.FOK_SNIPE_EDGE,
    max_vol_ratio: float | None = None,
    cooldown_windows: int = 0,
    entry_hedge_cap: float | None = None,
) -> dict:
    """Хронологическая оценка боевой fair_maker (2/3 подбор / 1/3 проверка, каузальные σ и IV)."""
    coin = frame.split("-", 1)[0] if "-" in frame else "btc"
    min_sig = feeds.MIN_SIGMA_BY_COIN.get(coin, 1.0)
    total = len(ws_windows)
    cut = (2 * total) // 3
    sigma_seed: deque[tuple[int, float]] = deque(maxlen=180)
    iv_tracker = momoney.ImpliedVolTracker()
    train_res: list[dict] = []
    test_res: list[dict] = []
    cooldown_left = 0

    for idx, (st, out, ticks, meta) in enumerate(ws_windows):
        ptb = meta.get("price_to_beat")
        if ptb is not None and float(ptb) > 0:
            strike = float(ptb)
        elif meta.get("spot_at_start") is not None:
            strike = float(meta["spot_at_start"])
        else:
            strike = next(
                (float(t["btc_mid"]) for t in ticks if t.get("btc_mid") is not None and (float(t["ts"]) - st) <= 5.0),
                None,
            )
        res = sim_fair_live(
            ticks,
            st,
            span_sec,
            out,
            strike=strike,
            latency_ms=latency_ms,
            frame=frame,
            use_iv=use_iv,
            allow_fok=allow_fok,
            allow_stop=allow_stop,
            pair_max_override=pair_max_override,
            sigma_seed=sigma_seed,
            iv_tracker=iv_tracker,
            min_sigma=min_sig,
            entry_lo=entry_lo,
            entry_hi=entry_hi,
            fok_edge=fok_edge,
            max_vol_ratio=max_vol_ratio,
            no_entry=cooldown_left > 0,
            entry_hedge_cap=entry_hedge_cap,
        )
        if cooldown_left > 0:
            cooldown_left -= 1
        if res is not None and res.get("stopped"):
            cooldown_left = int(cooldown_windows)
        if res is not None:
            if idx < cut:
                train_res.append(res)
            else:
                test_res.append(res)
        for t in ticks:
            if t.get("btc_mid") is None:
                continue
            sec = int(float(t["ts"]))
            val = float(t["btc_mid"])
            if sigma_seed and sigma_seed[-1][0] == sec:
                sigma_seed[-1] = (sec, val)
            else:
                sigma_seed.append((sec, val))

    tr = _aggregate(train_res)
    te = _aggregate(test_res)
    train_ok = tr["n"] >= MIN_WINDOWS_CONFIRM and (tr["roi_lo"] is not None and tr["roi_lo"] > 0)
    test_ok = te["n"] >= MIN_WINDOWS_CONFIRM and (te["roi_lo"] is not None and te["roi_lo"] > 0)
    return {
        "total_windows": total,
        "train_windows": cut,
        "test_windows": total - cut,
        "train": tr,
        "test": te,
        "confirmed": bool(train_ok and test_ok),
        "test_only_positive": bool((not train_ok) and test_ok),
    }


HYPO_GRID = (
    ("база: 0.15-0.85, FOK 0.03", dict(entry_lo=0.15, entry_hi=0.85, allow_fok=True, fok_edge=0.03)),
    ("коридор 0.30-0.68, FOK 0.03", dict(entry_lo=0.30, entry_hi=0.68, allow_fok=True, fok_edge=0.03)),
    ("коридор 0.25-0.70, FOK 0.03", dict(entry_lo=0.25, entry_hi=0.70, allow_fok=True, fok_edge=0.03)),
    ("база 0.15-0.85, БЕЗ FOK", dict(entry_lo=0.15, entry_hi=0.85, allow_fok=False, fok_edge=0.03)),
    ("коридор 0.30-0.68, БЕЗ FOK", dict(entry_lo=0.30, entry_hi=0.68, allow_fok=False, fok_edge=0.03)),
    ("коридор 0.30-0.68, FOK 0.06", dict(entry_lo=0.30, entry_hi=0.68, allow_fok=True, fok_edge=0.06)),
    ("коридор 0.25-0.70, БЕЗ FOK", dict(entry_lo=0.25, entry_hi=0.70, allow_fok=False, fok_edge=0.03)),
)

REGIME_GRID = (
    ("база", dict()),
    ("σ_real/IV ≤ 2.0", dict(max_vol_ratio=2.0)),
    ("σ_real/IV ≤ 1.5", dict(max_vol_ratio=1.5)),
    ("σ_real/IV ≤ 1.2", dict(max_vol_ratio=1.2)),
    ("пауза 1 окно после стопа", dict(cooldown_windows=1)),
    ("пауза 2 окна после стопа", dict(cooldown_windows=2)),
    ("σ≤1.5 + пауза 1", dict(max_vol_ratio=1.5, cooldown_windows=1)),
)


def evaluate_ws_fair_maker(
    ws_windows: list[tuple[int, str, list[dict], dict]],
    span_sec: int,
    latency_ms: int = 200,
    margin: float = 0.03,
    frame: str = "15m",
) -> dict:
    """Хронологическая оценка fair_maker (2/3 подбор, 1/3 проверка) со строго каузальным базисом и sigma_1s."""
    coin = frame.split("-", 1)[0] if "-" in frame else "btc"
    min_sig = feeds.MIN_SIGMA_BY_COIN.get(coin, 1.0)
    total = len(ws_windows)
    cut = (2 * total) // 3
    prior_bases: deque[float] = deque(maxlen=20)
    sigma_seed: deque[tuple[int, float]] = deque(maxlen=180)
    train_res: list[dict] = []
    test_res: list[dict] = []

    for idx, (st, out, ticks, meta) in enumerate(ws_windows):
        ptb = meta.get("price_to_beat")
        strike = None
        if ptb is not None and float(ptb) > 0 and prior_bases:
            ordered_b = sorted(prior_bases)
            basis = ordered_b[len(ordered_b) // 2]
            strike = float(ptb) + basis
        else:
            # Если предыдущих окон с базисом ещё нет, берём цену BTC на старте окна (только если тик в первые 3 с).
            first_btc = next((float(t["btc_mid"]) for t in ticks if t.get("btc_mid") is not None and (float(t["ts"]) - st) <= 3.0), None)
            if first_btc is not None:
                strike = first_btc

        res = sim_fair_maker(
            ticks,
            st,
            span_sec,
            out,
            strike=strike,
            latency_ms=latency_ms,
            margin=margin,
            sigma_seed=sigma_seed,
            min_sigma=min_sig,
        )
        if res is not None:
            if idx < cut:
                train_res.append(res)
            else:
                test_res.append(res)

        # Каузальное обновление sigma_seed и базиса ПОСЛЕ завершения окна.
        last_btc = None
        last_ts = None
        for t in ticks:
            if t.get("btc_mid") is None:
                continue
            val = float(t["btc_mid"])
            sec = int(float(t["ts"]))
            if sigma_seed and sigma_seed[-1][0] == sec:
                sigma_seed[-1] = (sec, val)
            else:
                sigma_seed.append((sec, val))
            last_btc = val
            last_ts = float(t["ts"])
        fp = meta.get("final_price")
        if fp is not None and float(fp) > 0 and last_btc is not None and last_ts is not None:
            if abs((st + span_sec) - last_ts) <= 5.0:
                prior_bases.append(last_btc - float(fp))

    tr = _aggregate(train_res)
    te = _aggregate(test_res)
    train_ok = tr["n"] >= MIN_WINDOWS_CONFIRM and (tr["roi_lo"] is not None and tr["roi_lo"] > 0)
    test_ok = te["n"] >= MIN_WINDOWS_CONFIRM and (te["roi_lo"] is not None and te["roi_lo"] > 0)
    return {
        "total_windows": total,
        "train_windows": cut,
        "test_windows": total - cut,
        "train": tr,
        "test": te,
        "confirmed": bool(train_ok and test_ok),
        "test_only_positive": bool((not train_ok) and test_ok),
    }


def evaluate_split(windows: list[tuple[int, str, list[dict]]], span_sec: int, sim_fn, **kwargs) -> dict:
    """Хронологическая отсечка 2/3 подбор и 1/3 проверка. Единица наблюдения — окно."""
    total = len(windows)
    cut = (2 * total) // 3
    train_w = windows[:cut]
    test_w = windows[cut:]
    train_res = [r for st, out, ticks in train_w if (r := sim_fn(ticks, st, span_sec, out, **kwargs)) is not None]
    test_res = [r for st, out, ticks in test_w if (r := sim_fn(ticks, st, span_sec, out, **kwargs)) is not None]
    tr = _aggregate(train_res)
    te = _aggregate(test_res)
    train_ok = tr["n"] >= MIN_WINDOWS_CONFIRM and (tr["roi_lo"] is not None and tr["roi_lo"] > 0)
    test_ok = te["n"] >= MIN_WINDOWS_CONFIRM and (te["roi_lo"] is not None and te["roi_lo"] > 0)
    return {
        "total_windows": total,
        "train_windows": len(train_w),
        "test_windows": len(test_w),
        "train": tr,
        "test": te,
        "confirmed": bool(train_ok and test_ok),
        "test_only_positive": bool((not train_ok) and test_ok),
    }


def _pct(value: float | None) -> str:
    if value is None or not math.isfinite(value):
        return "—"
    return f"{value * 100:+.2f}%"


def _print_row(label: str, ev: dict, is_ws: bool = False) -> None:
    tr = ev["train"]
    te = ev["test"]
    if ev["confirmed"] and is_ws:
        verdict = "ПОДТВЕРЖДЕНА (ws_ticks)"
    elif ev["confirmed"] and not is_ws:
        verdict = "ЭКСПЕРИМЕНТАЛЬНАЯ (грубые ~3с тики; нужна проверка на ws_ticks >= 30 окон)"
    elif ev["test_only_positive"]:
        verdict = "НЕ ПОДТВЕРЖДЕНА (подбор отрицательный — победитель проверки отброшен)"
    else:
        verdict = "ЭКСПЕРИМЕНТАЛЬНАЯ БУМАЖНАЯ ПРОВЕРКА (не подтверждённый край)"
    print(f"  [{label}]")
    print(
        f"    Подбор (2/3, окон {ev['train_windows']}): n={tr['n']} (пары={tr['paired']}, одностор={tr['one_sided']}), "
        f"PnL={tr['pnl']:+.2f}$ (pair={tr['pair_pnl']:+.2f}$, dir={tr['dir_pnl']:+.2f}$), "
        f"wROI={_pct(tr['weighted_roi'])}, ROI={_pct(tr['roi'])}, roi_lo={_pct(tr['roi_lo'])}"
    )
    print(
        f"    Проверка (1/3, окон {ev['test_windows']}): n={te['n']} (пары={te['paired']}, одностор={te['one_sided']}), "
        f"PnL={te['pnl']:+.2f}$ (pair={te['pair_pnl']:+.2f}$, dir={te['dir_pnl']:+.2f}$), "
        f"wROI={_pct(te['weighted_roi'])}, ROI={_pct(te['roi'])}, roi_lo={_pct(te['roi_lo'])}"
    )
    print(f"    Статус: {verdict}")


def _self_check() -> None:
    """Проверка математики разбиения 2/3 на 1/3, консервативного исполнения и флага подтверждения."""
    windows = []
    for i in range(60):
        st = 1_700_000_000 + i * 300
        # Искусственное окно: сбалансированный вход 0.50/0.49 (берём сильную down@0.50 = ровно 5 ш. за 2.50$), пробой bid до 0.49, затем хедж up@0.40 (2.00$ = ровно 5 ш., пара 0.90!).
        ticks = [
            {"ts": st + 5.0, "up_bid": 0.49, "up_ask": 0.50, "down_bid": 0.50, "down_ask": 0.51, "btc_mid": 95000.0},
            {"ts": st + 8.0, "up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50, "btc_mid": 94999.0},
            {"ts": st + 20.0, "up_bid": 0.39, "up_ask": 0.40, "down_bid": 0.59, "down_ask": 0.60, "btc_mid": 95002.0},
        ]
        windows.append((st, "up" if i % 2 == 0 else "down", ticks))
    ev = evaluate_split(windows, 300, sim_maker_v2, use_btc_guard=False)
    assert ev["train_windows"] == 40 and ev["test_windows"] == 20
    assert ev["train"]["paired"] == 40 and ev["test"]["paired"] == 20
    assert ev["test"]["pair_pnl"] > 0 and abs(ev["test"]["dir_pnl"]) < 1e-6
    # На проверке только 20 окон (< 30), поэтому флаг подтверждения ОБЯЗАН быть False!
    assert not ev["confirmed"]

    # Проверка fair_prob_up и модели задержки latency_ms в sim_fair_maker.
    assert abs(fair_prob_up(50000.0, 50000.0, 5.0, 100.0) - 0.5) < 1e-9
    assert fair_prob_up(50100.0, 50000.0, 5.0, 100.0) > 0.9
    assert fair_prob_up(49900.0, 50000.0, 5.0, 100.0) < 0.1

    st = 1_700_000_000
    # 1) FOK-снайпинг: на t=+10s BTC прыгнул (+60$), p_fair Up ~0.77, ask ещё устарел (0.52),
    #    но через 150 мс (t=+10.15s) стакан уже переставлен на 0.78 -> при latency=0ms сделка есть, при 300ms промах!
    snipe_ticks = [
        {"ts": st + 10.00, "up_bid": 0.51, "up_ask": 0.52, "down_bid": 0.48, "down_ask": 0.49, "btc_mid": 50060.0},
        {"ts": st + 10.15, "up_bid": 0.77, "up_ask": 0.78, "down_bid": 0.22, "down_ask": 0.23, "btc_mid": 50060.0},
        {"ts": st + 10.50, "up_bid": 0.78, "up_ask": 0.79, "down_bid": 0.21, "down_ask": 0.22, "btc_mid": 50060.0},
    ]
    r_coloc = sim_fair_maker(snipe_ticks, st, 300, "up", strike=50000.0, latency_ms=0)
    r_vps = sim_fair_maker(snipe_ticks, st, 300, "up", strike=50000.0, latency_ms=300)
    assert r_coloc is not None and r_coloc["pnl"] > 0
    assert r_vps is None  # устаревший ask ушёл раньше, чем долетела заявка с VPS

    # 2) Adverse selection во время отмены: лимитка поставлена в +5s по 0.46; в +10.0s BTC обвалился (-80$),
    #    бот шлёт отмену, но в +10.1s (< 300ms) стакан пробивает 0.46 -> при 300ms ордер ловит нож, при 0ms успевает сняться!
    cancel_ticks = [
        {"ts": st + 5.00, "up_bid": 0.46, "up_ask": 0.48, "down_bid": 0.52, "down_ask": 0.54, "btc_mid": 50000.0},
        {"ts": st + 10.00, "up_bid": 0.46, "up_ask": 0.48, "down_bid": 0.52, "down_ask": 0.54, "btc_mid": 49920.0},
        {"ts": st + 10.10, "up_bid": 0.20, "up_ask": 0.21, "down_bid": 0.79, "down_ask": 0.80, "btc_mid": 49920.0},
    ]
    c_coloc = sim_fair_maker(cancel_ticks, st, 300, "down", strike=50000.0, latency_ms=0)
    c_vps = sim_fair_maker(cancel_ticks, st, 300, "down", strike=50000.0, latency_ms=300)
    assert c_vps is not None and c_vps["pnl"] < 0
    assert (c_coloc is None) or (c_coloc["pnl"] > c_vps["pnl"])

    # 3) Проверка sim_fair_live (боевая next_actions_fair): FOK-снайп на 0ms vs промах на 300ms + MERGE.
    fl_coloc = sim_fair_live(snipe_ticks, st, 300, "up", strike=50000.0, latency_ms=0, frame="1h", use_iv=False)
    fl_vps = sim_fair_live(snipe_ticks, st, 300, "up", strike=50000.0, latency_ms=300, frame="1h", use_iv=False)
    assert fl_coloc is not None and fl_coloc["pnl"] > 0
    assert fl_vps is None


def main() -> None:
    parser = argparse.ArgumentParser(description="Бэктестер momoney (2/3 подбор, 1/3 проверка, read-only)")
    parser.add_argument("--data-dir", type=Path, default=None, help="Папка с polyhistory.sqlite, polyhistory-15m.sqlite, momoney.sqlite")
    parser.add_argument("--max-windows", type=int, default=1500, help="Сколько последних закрытых окон читать (по умолчанию 1500)")
    parser.add_argument("--ws-only", action="store_true", help="Прогонять только субсекундные ws_ticks (быстро по всем 17 рынкам)")
    parser.add_argument("--maker-risk", action="store_true", help="сравнение фильтра одиночной ноги по ws_maker_depth")
    parser.add_argument("--frames", type=str, default="", help="Фильтр фреймов через запятую (например: 15m,1h,eth-15m,sol-15m,xrp-15m)")
    parser.add_argument("--self-check", action="store_true", help="Прогнать внутреннюю самопроверку и выйти")
    parser.add_argument("--hypo", action="store_true", help="Сетка гипотез fair_live (коридор входа, FOK) только по торгуемым 1h-рынкам")
    parser.add_argument("--regime", action="store_true", help="Сетка фильтров режима fair_live (σ_real/IV, пауза после стопа) по торгуемым 1h-рынкам")
    parser.add_argument("--experiments", action="store_true", help="Проверка H1a/H1b/H2 (достижимый хедж, тейкер-хедж сразу, отсечение дешёвых входов) 2/3 → 1/3")
    parser.add_argument("--entry-hedge-cap", type=float, default=None, help="единичный прогон: вход только если entry + встречный ask <= cap")
    args = parser.parse_args()

    _self_check()
    if args.self_check:
        print("momoney_backtest self-check ok")
        return

    if args.data_dir is not None:
        data_dir = args.data_dir
    elif Path("/app/data").is_dir():
        data_dir = Path("/app/data")
    else:
        data_dir = Path(__file__).resolve().parent.parent / "data"

    db_mo = data_dir / "momoney.sqlite"
    if args.maker_risk:
        from app.maker_replay import report
        report(db_mo, "momoney")
        return
    targets: list[tuple[str, int, Path]] = [
        ("5m", 300, data_dir / "polyhistory.sqlite"),
        ("15m", 900, data_dir / "polyhistory-15m.sqlite"),
        ("1h", 3600, data_dir / "polyhistory-1h.sqlite"),
        ("4h", 14400, data_dir / "polyhistory-4h.sqlite"),
        ("1d", 86400, data_dir / "polyhistory-1d.sqlite"),
    ]
    for coin in ("eth", "sol", "xrp"):
        for tf_key, span_sec in (("15m", 900), ("1h", 3600), ("4h", 14400), ("1d", 86400)):
            targets.append((f"{coin}-{tf_key}", span_sec, data_dir / "assets" / coin / f"{tf_key}.sqlite"))
    if args.frames.strip():
        wanted = {item.strip() for item in args.frames.split(",") if item.strip()}
        targets = [t for t in targets if t[0] in wanted]

    if args.regime:
        targets = [t for t in targets if t[0] in momoney.TRADE_FRAMES]
        print(f"=== Фильтры режима fair_live 60 мс (каталог: {data_dir}) ===")
        for frame, span_sec, poly_db in targets:
            ws_windows = load_ws_windows(db_mo, poly_db, frame, span_sec)
            print(f"\n--- {frame}: окон ws_ticks {len(ws_windows)} ---")
            for tag, kw in REGIME_GRID:
                ev = evaluate_ws_fair_live(ws_windows, span_sec, latency_ms=60, frame=frame, use_iv=True, allow_stop=True, **kw)
                _print_row(tag, ev, is_ws=True)
        return

    if args.experiments or args.entry_hedge_cap is not None:
        targets = [t for t in targets if t[0] in momoney.TRADE_FRAMES]
        experiments = args.experiments
        print(f"=== Проверка гипотез 2/3 → 1/3 (каталог: {data_dir}) ===")
        for frame, span_sec, poly_db in targets:
            ws_windows = load_ws_windows(db_mo, poly_db, frame, span_sec)
            print(f"\n--- {frame}: окон ws_ticks {len(ws_windows)} ---")
            if experiments:
                grid = (
                    ("база: 0.15-0.85, стоп 0.12", dict(latency_ms=60, use_iv=True, allow_stop=True)),
                    ("H1a: вход+opp_ask <= 0.99 (достижимый хедж)", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_hedge_cap=0.99)),
                    ("H1b: пара <= 1.00 (pair_max_override 1.00)", dict(latency_ms=60, use_iv=True, allow_stop=True, pair_max_override=1.00)),
                    ("H2a: отсечь входы < 0.35", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_lo=0.35, entry_hi=0.85)),
                    ("H2b: отсечь входы < 0.40", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_lo=0.40, entry_hi=0.85)),
                    ("H2c: только 0.45-0.55", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_lo=0.45, entry_hi=0.55)),
                    ("H2d: без дешёвых < 0.35 и без FOK", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_lo=0.35, entry_hi=0.85, allow_fok=False)),
                    ("H3: стоп 0.20", dict(latency_ms=60, use_iv=True, allow_stop=True)),
                )
            else:
                grid = (("single: entry_hedge_cap", dict(latency_ms=60, use_iv=True, allow_stop=True, entry_hedge_cap=args.entry_hedge_cap)),)
            saved_risk = dict(momoney.FRAME_RISK)
            try:
                for tag, kw in grid:
                    saved = dict(momoney.FRAME_RISK)
                    try:
                        if tag == "H3: стоп 0.20":
                            t1, t2, _ = saved[frame]
                            momoney.FRAME_RISK[frame] = (t1, t2, 0.20)
                        ev = evaluate_ws_fair_live(ws_windows, span_sec, frame=frame, **kw)
                    finally:
                        momoney.FRAME_RISK.clear()
                        momoney.FRAME_RISK.update(saved)
                    _print_row(tag, ev, is_ws=True)
            finally:
                momoney.FRAME_RISK.clear()
                momoney.FRAME_RISK.update(saved_risk)
        return

    if args.hypo:
        targets = [t for t in targets if t[0] in momoney.TRADE_FRAMES]
        print(f"=== Сетка гипотез fair_live 60 мс (каталог: {data_dir}) ===")
        for frame, span_sec, poly_db in targets:
            ws_windows = load_ws_windows(db_mo, poly_db, frame, span_sec)
            print(f"\n--- {frame}: окон ws_ticks {len(ws_windows)} ---")
            for tag, kw in HYPO_GRID:
                ev = evaluate_ws_fair_live(ws_windows, span_sec, latency_ms=60, frame=frame, use_iv=True, allow_stop=True, **kw)
                _print_row(tag, ev, is_ws=True)
        return

    print(f"=== Бэктестер momoney (read-only, каталог: {data_dir}) ===")
    print("Правило подтверждения: подбор (2/3) roi_lo > 0 И проверка (1/3) n >= 30, roi_lo > 0 (на ws_ticks).")

    any_data = False
    for frame, span_sec, poly_db in targets:
        print(f"\n--- Режим {frame} ({poly_db.name}) ---")
        if not args.ws_only:
            windows = load_signal_windows(poly_db, span_sec, args.max_windows)
            if not windows:
                print(f"  База {poly_db} не найдена или нет закрытых окон с signal_ticks.")
            else:
                any_data = True
                print(f"  Загружено закрытых окон signal_ticks (~3с, без спот-фильтра 1s): {len(windows)}")
                for name, fn, kw in (
                    ("legacy_taker_040_055 (старый тейкер, PAIR_MAX=0.90)", sim_legacy_taker, {}),
                    ("taker_balanced_042_058 (тейкер 0.42-0.58, PAIR_MAX=0.96)", sim_taker_balanced, {}),
                    ("maker_v2 (мейкер без спот-фильтра на ~3с тиках)", sim_maker_v2, {"use_btc_guard": False, "frame": frame}),
                ):
                    ev = evaluate_split(windows, span_sec, fn, **kw)
                    _print_row(name, ev, is_ws=False)

        ws_windows = load_ws_windows(db_mo, poly_db, frame, span_sec)
        if ws_windows:
            any_data = True
            print(f"  Загружено субсекундных окон ws_ticks (со спотом Binance): {len(ws_windows)}")
            ws_plain = [(st, out, ticks) for st, out, ticks, _meta in ws_windows]
            ev_ws = evaluate_split(ws_plain, span_sec, sim_maker_v2, use_btc_guard=True, frame=frame)
            _print_row("maker_v2 + ToxicFlowGuard (ws_ticks)", ev_ws, is_ws=True)
            for lat_ms, tag in (
                (0, "потолок колокации 0 мс"),
                (60, "Bitstamp/Deribit + VPS 60 мс"),
                (150, "быстрый VPS 150 мс"),
                (300, "консервативный VPS 300 мс"),
            ):
                ev_fm = evaluate_ws_fair_maker(ws_windows, span_sec, latency_ms=lat_ms, frame=frame)
                _print_row(f"fair_maker (симулятор, {tag})", ev_fm, is_ws=True)
            for tag, kw in (
                ("fair_live (IV + FOK + каскад + стоп 0.12, 60 мс)", dict(latency_ms=60, use_iv=True, allow_fok=True, allow_stop=True)),
                ("fair_live (IV + FOK + каскад, БЕЗ стопа, 60 мс)", dict(latency_ms=60, use_iv=True, allow_fok=True, allow_stop=False)),
                ("fair_live (IV + БЕЗ FOK + каскад + стоп, 60 мс)", dict(latency_ms=60, use_iv=True, allow_fok=False, allow_stop=True)),
                ("fair_live (σ₁с + FOK + каскад + стоп, 60 мс)", dict(latency_ms=60, use_iv=False, allow_fok=True, allow_stop=True)),
            ):
                ev_fl = evaluate_ws_fair_live(ws_windows, span_sec, frame=frame, **kw)
                _print_row(tag, ev_fl, is_ws=True)
        else:
            print(
                f"  ws_ticks ({frame}): пока 0 закрытых окон. "
                "Статус мейкер-схемы: ЭКСПЕРИМЕНТАЛЬНАЯ БУМАЖНАЯ ПРОВЕРКА (нужно >= 30 окон на проверке с roi_lo > 0)."
            )

    if not any_data:
        print("\nЛокальных баз нет — самопроверка алгоритма прошла успешно (momoney_backtest ok).")
        print("Для прогона по живым данным запустите скрипт на сервере или передайте --data-dir <путь>.")


if __name__ == "__main__":
    main()
