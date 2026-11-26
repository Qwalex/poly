"""Оценка эффективности по журналу ставок и закрытым прогнозам — без пересчёта «лучшей» стратегии."""

from __future__ import annotations

import math
import sqlite3
import time
from collections import defaultdict

from app import db, strategies
from app.model import hit_rate, predicted_side
from app.timeframes import TIMEFRAMES, Timeframe

MIN_BETS = strategies.MIN_BETS
METHODS = strategies.METHODS


def _wilson(wins: int, n: int) -> tuple[float, float]:
    return strategies._wilson(wins, n)


def _stats_from_rets(rets: list[float], wins: int) -> dict:
    n = len(rets)
    if not n:
        return {"n": 0}
    mean = sum(rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    lo, hi = _wilson(wins, n)
    return {
        "n": n, "wins": wins, "win_rate": wins / n, "win_lo": lo, "win_hi": hi,
        "roi": mean, "roi_lo": mean - half, "roi_hi": mean + half, "roi_sd": sd,
    }


def _method_block(rows: list[dict]) -> dict:
    """rows — forecast_rows с p_* и outcome."""
    out = {}
    for key in ("system", "fair", "model", "market", "history"):
        pairs = [(p, r["outcome"]) for r in rows
                 if (p := r.get(f"p_{key}")) is not None and isinstance(p, (int, float))
                 and not isinstance(p, bool) and math.isfinite(p)]
        scored = hit_rate(pairs)
        brier = None
        if pairs:
            ys = [1.0 if o == "up" else 0.0 for _, o in pairs]
            brier = sum((p - y) ** 2 for (p, _), y in zip(pairs, ys)) / len(pairs)
        edge_vals = []
        for r in rows:
            p, price = r.get(f"p_{key}"), r.get("p_market")
            side = predicted_side(p)
            if side is None or price is None or not 0 < price < 1:
                continue
            if key == "system" and max(p, 1 - p) < db.SIGNAL_LEVEL:
                continue
            cost = price if side == "up" else 1 - price
            edge_vals.append((1.0 if side == r["outcome"] else 0.0) - cost)
        out[key] = {**scored, "brier": brier,
                    "edge": {"n": len(edge_vals),
                             "per_share": sum(edge_vals) / len(edge_vals) if edge_vals else None}}
    return out


def _call_ok(c: dict) -> bool:
    """Ask вне (0, 1) и фильтр, который не совпадает с записанным направлением, — ошибка записи."""
    ask = c.get("ask")
    if not isinstance(ask, (int, float)) or isinstance(ask, bool) or not 0 < ask < 1:
        return False
    if c.get("ret") is None:
        return False
    key = c.get("trend_key") or ""
    if not key:
        return True
    trend = strategies.trend_from_key(key)
    if not trend:
        return False
    column = {
        "1 ч": "trend_1h", "4 ч": "trend_4h", "24 ч": "trend_24h",
        "3 д": "trend_3d", "7 д": "trend_7d",
    }.get(trend["tf"])
    if not column:
        return False
    return strategies.trend_allows(c.get(column), c.get("side") or "", trend)


def _group_calls(calls: list[dict]) -> dict[tuple, list[dict]]:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for c in calls:
        key = (c["method"], c["entry"], c["rule_key"], c["trend_key"] or "")
        groups[key].append(c)
    return groups


def _strategy_stats(calls: list[dict]) -> dict:
    """Победы считаются только у строк с ret: иначе won без доходности завышает долю побед."""
    settled = [c for c in calls if c.get("ret") is not None]
    rets = [c["ret"] for c in settled]
    wins = sum(1 for c in settled if c.get("won"))
    return _stats_from_rets(rets, wins)


def _lo(stats: dict) -> float | None:
    lo = stats.get("roi_lo")
    if lo is None or isinstance(lo, float) and math.isinf(lo):
        return None
    return lo


def _trend_mode(trend_key: str) -> str:
    """up и with, down и against — разные фильтры, их нельзя складывать в одну выборку."""
    if not trend_key:
        return "none"
    mode = trend_key.partition("|")[2]
    if mode in ("up", "down", "with", "against"):
        return mode
    return "other"


_MODE_LABEL = {"up": "только рост", "down": "только падение", "with": "по тренду", "against": "против тренда"}


def _ensemble(calls: list[dict]) -> dict:
    """Общий счёт: вес стратегии — нижняя граница ROI на первых 2/3 окон.
    Нулевая граница и меньше — вес 0. Сам счёт считается на последней трети, по одному результату на окно."""
    starts = sorted({c["start_ts"] for c in calls})
    if len(starts) < 3:
        return {"status": "short", "windows": len(starts)}
    cut = starts[int(len(starts) * 2 / 3)]
    chosen = []
    for (method, entry, rule_key, tkey), rows in _group_calls(calls).items():
        train = [r for r in rows if r["start_ts"] < cut and r.get("ret") is not None]
        test = [r for r in rows if r["start_ts"] >= cut and r.get("ret") is not None]
        tr = _strategy_stats(train)
        lo = tr.get("roi_lo")
        if tr.get("n", 0) < MIN_BETS or lo is None or lo <= 0 or math.isinf(lo):
            continue
        trend = strategies.trend_from_key(tkey)
        rule = strategies.rule_from_key(rule_key)
        chosen.append({
            "label": strategies.label(method, entry, rule, trend),
            "raw": lo, "train_n": tr["n"], "train_lo": lo, "test": test,
        })
    if not chosen:
        return {
            "status": "no_edge", "windows": len(starts), "split_at": cut,
            "train_windows": sum(s < cut for s in starts),
            "test_windows": sum(s >= cut for s in starts),
        }
    total = sum(c["raw"] for c in chosen)
    by_window: dict[int, list[float]] = defaultdict(lambda: [0.0, 0.0])
    weights = []
    for c in chosen:
        share = c["raw"] / total
        weights.append({"label": c["label"], "share": share, "train_n": c["train_n"], "train_lo": c["train_lo"]})
        for r in c["test"]:
            slot = by_window[r["start_ts"]]
            slot[0] += share
            slot[1] += share * r["ret"]
    weights.sort(key=lambda w: w["share"], reverse=True)
    rets = []
    wins = 0
    for stake, pnl in by_window.values():
        if stake <= 0:
            continue
        ret = pnl / stake
        rets.append(ret)
        wins += ret > 0
    return {
        "status": "weighted", "windows": len(starts), "split_at": cut,
        "train_windows": sum(s < cut for s in starts),
        "test_windows": sum(s >= cut for s in starts),
        "n_strategies": len(chosen),
        "weights": weights[:8],
        "test": _stats_from_rets(rets, wins),
    }


def _split_at(calls: list[dict]) -> int | None:
    """Отсечка подбор/проверка по уникальным окнам, не по строкам журнала."""
    starts = sorted({c["start_ts"] for c in calls})
    if len(starts) < 3:
        return None
    return starts[int(len(starts) * 2 / 3)]


def _train_pick(items: list[dict]) -> dict | None:
    """Лидер подбора: n и нижняя граница ROI на первых 2/3 окон. Нулевая граница не становится −1."""
    ok = [i for i in items if i["train"].get("n", 0) >= MIN_BETS and _lo(i["train"]) is not None]
    if not ok:
        return None
    return max(ok, key=lambda i: i["train"]["n"] * _lo(i["train"]))


def _trend_tests(groups: dict[tuple, list[dict]], cut: int | None) -> list[dict]:
    """Фильтр против той же связки метод × вход × правило на проверке.

    Кандидат берётся только если на подборе его нижняя граница ROI выше связки без фильтра.
    На проверке меньше ставок при том же ROI улучшением не считается.
    """
    if cut is None:
        return []
    bases = {(m, e, rule): rows for (m, e, rule, tkey), rows in groups.items() if not tkey}
    per_mode: dict[str, dict] = {}
    for (method, entry, rule_key, tkey), rows in groups.items():
        mode = _trend_mode(tkey)
        if mode in ("none", "other"):
            continue
        base_rows = bases.get((method, entry, rule_key))
        if not base_rows:
            continue
        tr_f = _strategy_stats([r for r in rows if r["start_ts"] < cut])
        tr_b = _strategy_stats([r for r in base_rows if r["start_ts"] < cut])
        lo_f, lo_b = _lo(tr_f), _lo(tr_b)
        if (tr_f.get("n", 0) < MIN_BETS or tr_b.get("n", 0) < MIN_BETS or lo_f is None or lo_b is None
                or not (lo_f > lo_b and tr_f["roi"] > tr_b["roi"])):
            continue
        te_f = _strategy_stats([r for r in rows if r["start_ts"] >= cut])
        te_b = _strategy_stats([r for r in base_rows if r["start_ts"] >= cut])
        lo_tf, lo_tb = _lo(te_f), _lo(te_b)
        if te_f.get("n", 0) < MIN_BETS or te_b.get("n", 0) < MIN_BETS or lo_tf is None or lo_tb is None:
            continue
        if te_f["n"] < te_b["n"] and abs(te_f["roi"] - te_b["roi"]) <= 1e-9:
            continue
        if not (lo_tf > lo_tb and te_f["roi"] > te_b["roi"]):
            continue
        trend = strategies.trend_from_key(tkey)
        rule = strategies.rule_from_key(rule_key)
        item = {
            "mode": mode, "mode_label": _MODE_LABEL[mode],
            "label": strategies.label(method, entry, rule, trend),
            "base_label": strategies.label(method, entry, rule, None),
            "n": te_f["n"], "filter_roi": te_f["roi"], "base_roi": te_b["roi"],
            "delta": lo_tf - lo_tb,
        }
        prev = per_mode.get(mode)
        if prev is None or item["delta"] > prev["delta"]:
            per_mode[mode] = item
    return list(per_mode.values())


def _strategies_report(calls: list[dict], recent_from: int) -> dict:
    calls = [c for c in calls if _call_ok(c)]
    groups = _group_calls(calls)
    cut = _split_at(calls)
    ranked = []
    for (method, entry, rule_key, tkey), rows in groups.items():
        if cut is None:
            train_rows, test_rows = rows, []
        else:
            train_rows = [r for r in rows if r["start_ts"] < cut]
            test_rows = [r for r in rows if r["start_ts"] >= cut]
        train, test = _strategy_stats(train_rows), _strategy_stats(test_rows)
        if not train.get("n") and not test.get("n"):
            continue
        trend = strategies.trend_from_key(tkey)
        rule = strategies.rule_from_key(rule_key)
        ranked.append({
            "method": method, "entry": entry, "rule_key": rule_key, "trend_key": tkey,
            "trend": trend, "label": strategies.label(method, entry, rule, trend),
            "train": train, "test": test, "all": _strategy_stats(rows),
            "recent_7d": _strategy_stats([r for r in rows if r["start_ts"] >= recent_from]),
            "verified": False,
        })
    eligible = [c for c in ranked if c["train"].get("n", 0) >= MIN_BETS and _lo(c["train"]) is not None]
    eligible.sort(key=lambda c: c["train"]["n"] * _lo(c["train"]), reverse=True)
    # Подтверждён только лидер подбора. Победитель, найденный по проверке, рабочей стратегией не считается.
    best = eligible[0] if eligible else None
    if best and best["test"].get("n", 0) >= MIN_BETS and (_lo(best["test"]) or 0) > 0:
        best["verified"] = True
    by_trend: dict[str, list[dict]] = {k: [] for k in ("none", "up", "down", "with", "against", "other")}
    for item in ranked:
        by_trend.setdefault(_trend_mode(item["trend_key"]), []).append(item)
    return {
        "split_at": cut,
        "top": (eligible or ranked)[:20],
        "best": best,
        "best_no_trend": _train_pick(by_trend.get("none") or []),
        "best_up": _train_pick(by_trend.get("up") or []),
        "best_down": _train_pick(by_trend.get("down") or []),
        "best_with_trend": _train_pick(by_trend.get("with") or []),
        "best_against_trend": _train_pick(by_trend.get("against") or []),
        "by_trend": {k: {"n_strategies": len(v), "best": _train_pick(v)}
                     for k, v in by_trend.items() if k != "other"},
        "trend_tests": _trend_tests(groups, cut),
        "ensemble": _ensemble(calls),
    }


def _vectors(tf: Timeframe, methods: dict, strat: dict, windows: int, forecasts_n: int) -> list[str]:
    out = []
    if windows < MIN_BETS:
        out.append(f"{tf.label}: в журнале {windows} разных окон — меньше {MIN_BETS}, выводы по стратегиям пока ненадёжны")
    elif not (strat.get("best") and strat["best"]["train"].get("n", 0) >= MIN_BETS):
        out.append(f"{tf.label}: ни одна стратегия не набрала {MIN_BETS} ставок на подборе")
    if forecasts_n < MIN_BETS:
        out.append(f"{tf.label}: живых прогнозов с исходом {forecasts_n} — мало для оценки методов")
    sys = methods.get("system") or {}
    if sys.get("n") and sys.get("significant") is False and sys.get("rate") is not None:
        out.append(f"{tf.label}: система пока не отличается от монетки ({sys['rate'] * 100:.1f}% на {sys['n']})")
    elif sys.get("significant") and sys.get("rate") and sys["rate"] > 0.5:
        out.append(f"{tf.label}: система статистически лучше монетки ({sys['rate'] * 100:.1f}% на {sys['n']})")
    edge = (sys.get("edge") or {}).get("per_share")
    if edge is not None and (sys.get("edge") or {}).get("n", 0) >= 10:
        if edge <= 0:
            out.append(f"{tf.label}: покупка по цене рынка в среднем убыточна ({edge * 100:+.1f} ¢ на акцию)")
        else:
            out.append(f"{tf.label}: есть преимущество над ценой ставки ({edge * 100:+.1f} ¢ на акцию)")
    for pair in strat.get("trend_tests") or []:
        out.append(f"{tf.label}: фильтр «{pair['mode_label']}» у «{pair['base_label']}» на проверке лучше той же связки "
                   f"без фильтра (ROI {pair['filter_roi'] * 100:+.1f}% против {pair['base_roi'] * 100:+.1f}% "
                   f"на {pair['n']} ставках)")
    book = strat.get("ensemble") or {}
    if book.get("status") == "no_edge":
        out.append(f"{tf.label}: в общем учёте веса нулевые — на подборе ни одна стратегия с {MIN_BETS}+ ставками не имеет нижней границы ROI выше нуля")
    elif book.get("status") == "weighted":
        test = book.get("test") or {}
        if test.get("n", 0) >= MIN_BETS and (test.get("roi_lo") or 0) > 0:
            out.append(f"{tf.label}: взвешенный счёт на проверке держит нижнюю границу ROI выше нуля "
                       f"({test['roi'] * 100:+.1f}% на {test['n']} окнах)")
        elif test.get("n"):
            out.append(f"{tf.label}: веса заданы по подбору ({book['n_strategies']} стратегий), "
                       f"на проверке общий ROI {test['roi'] * 100:+.1f}% и нижняя граница ещё не выше нуля")
    best = strat.get("best")
    if best and best.get("verified"):
        te = best["test"]
        out.append(f"{tf.label}: лидер подбора «{best['label']}» на проверке держит нижнюю границу ROI выше нуля "
                   f"({te['roi'] * 100:+.1f}% на {te['n']} ставках)")
    elif best and best["train"].get("n", 0) >= MIN_BETS:
        te = best["test"]
        if te.get("n"):
            out.append(f"{tf.label}: лидер подбора «{best['label']}» на проверке ещё не подтверждён "
                       f"(ROI {te['roi'] * 100:+.1f}% на {te['n']} ставках)")
        else:
            out.append(f"{tf.label}: лидер подбора «{best['label']}», на проверке ставок пока нет")
    return out


def for_timeframe(conn: sqlite3.Connection, tf: Timeframe) -> dict:
    now = int(time.time())
    recent_from = now - 7 * 86400
    forecasts = db.forecast_rows(conn, "forecasts")
    calls = [c for c in db.strategy_call_rows(conn) if _call_ok(c)]
    methods = _method_block(forecasts)
    strat = _strategies_report(calls, recent_from)
    windows = len({c["start_ts"] for c in calls})
    best = strat.get("best")
    train_n = (best or {}).get("train", {}).get("n", 0)
    summary = {
        "tf": tf.key, "label": tf.label, "window": tf.window,
        "forecasts": len(forecasts),
        "calls": len(calls),
        "windows": windows,
        "calls_7d": sum(1 for c in calls if c["start_ts"] >= recent_from),
        "best": best,
        "verified": bool(best and best.get("verified")),
        "enough_data": windows >= MIN_BETS and train_n >= MIN_BETS,
    }
    return {
        "tf": tf.info(),
        "generated_at": now,
        "min_bets": MIN_BETS,
        "summary": summary,
        "methods": methods,
        "strategies": strat,
        "vectors": _vectors(tf, methods, strat, windows, len(forecasts)),
    }


def report(conns: dict[str, sqlite3.Connection]) -> dict:
    """conns: key режима → соединение с его базой."""
    by_tf = {}
    vectors = []
    summaries = []
    for key, tf in TIMEFRAMES.items():
        conn = conns.get(key)
        if conn is None:
            continue
        block = for_timeframe(conn, tf)
        by_tf[key] = block
        summaries.append(block["summary"])
        vectors.extend(block["vectors"])
    if not any(s["enough_data"] for s in summaries):
        vectors.insert(0, "Пока ни у одного режима нет стратегии с 30+ ставками на разных окнах — выводы предварительные")
    return {
        "generated_at": int(time.time()),
        "min_bets": MIN_BETS,
        "summaries": summaries,
        "by_tf": by_tf,
        "vectors": vectors,
    }
