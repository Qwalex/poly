"""Оценка эффективности по журналу ставок и закрытым прогнозам — без пересчёта «лучшей» стратегии."""

from __future__ import annotations

import math
import sqlite3
import time
from collections import defaultdict

from app import db, strategies
from app.i18n import market_label, tr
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


def _mode_label(mode: str) -> str:
    return {
        "up": tr("only up"), "down": tr("only down"),
        "with": tr("with the trend"), "against": tr("against the trend"),
    }.get(mode, mode)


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


def _train_pick(items: list[dict], *, need_test: bool = False) -> dict | None:
    """Лидер подбора: самая ровная доходность на первых 2/3 окон. Журнал ставку не включает.

    need_test: проверка уже содержит окна, связка с нулём ставок на ней лидером не становится.
    """
    ok = [i for i in items if i["train"].get("n", 0) >= MIN_BETS and _lo(i["train"]) is not None]
    if need_test:
        ok = [i for i in ok if (i["test"].get("n") or 0) > 0]
    if not ok:
        return None
    return max(ok, key=lambda i: strategies.stability_rank(i["train"]))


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
            "mode": mode, "mode_label": _mode_label(mode),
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
    eligible.sort(key=lambda c: strategies.stability_rank(c["train"]), reverse=True)
    # Подтверждён только лидер подбора. Победитель, найденный по проверке, рабочей стратегией не считается.
    # Ноль ставок на уже открытой проверке лидером не считается: мёртвый поток иначе остаётся первым.
    need_test = cut is not None
    shown = [c for c in eligible if (c["test"].get("n") or 0) > 0] if need_test else eligible
    best = shown[0] if shown else None
    if best and best["test"].get("n", 0) >= MIN_BETS and (_lo(best["test"]) or 0) > 0:
        best["verified"] = True
    # Короткий журнал без отсечки показывает и связки без проверки. С отсечкой пустая проверка в топ не входит.
    top = shown[:20] if need_test or shown else ranked[:20]
    by_trend: dict[str, list[dict]] = {k: [] for k in ("none", "up", "down", "with", "against", "other")}
    for item in ranked:
        by_trend.setdefault(_trend_mode(item["trend_key"]), []).append(item)
    return {
        "split_at": cut,
        "top": top,
        "best": best,
        "best_no_trend": _train_pick(by_trend.get("none") or [], need_test=need_test),
        "best_up": _train_pick(by_trend.get("up") or [], need_test=need_test),
        "best_down": _train_pick(by_trend.get("down") or [], need_test=need_test),
        "best_with_trend": _train_pick(by_trend.get("with") or [], need_test=need_test),
        "best_against_trend": _train_pick(by_trend.get("against") or [], need_test=need_test),
        "by_trend": {k: {"n_strategies": len(v), "best": _train_pick(v, need_test=need_test)}
                     for k, v in by_trend.items() if k != "other"},
        "trend_tests": _trend_tests(groups, cut),
        "ensemble": _ensemble(calls),
    }


def _vectors(tf: Timeframe, methods: dict, strat: dict, windows: int, forecasts_n: int) -> list[str]:
    out = []
    label = market_label(tf)
    if windows < MIN_BETS:
        out.append(tr("{label}: the journal has {windows} different windows — under {min_bets}, strategy conclusions are still thin",
                      label=label, windows=windows, min_bets=MIN_BETS))
    elif not (strat.get("best") and strat["best"]["train"].get("n", 0) >= MIN_BETS):
        out.append(tr("{label}: no strategy has {min_bets} bets on the fit", label=label, min_bets=MIN_BETS))
    if forecasts_n < MIN_BETS:
        out.append(tr("{label}: {n} live forecasts with an outcome — too few to judge methods",
                      label=label, n=forecasts_n))
    sys = methods.get("system") or {}
    if sys.get("n") and sys.get("significant") is False and sys.get("rate") is not None:
        out.append(tr("{label}: the system is still a coin flip ({pct:.1f}% on {n})",
                      label=label, pct=sys["rate"] * 100, n=sys["n"]))
    elif sys.get("significant") and sys.get("rate") and sys["rate"] > 0.5:
        out.append(tr("{label}: the system is statistically better than a coin flip ({pct:.1f}% on {n})",
                      label=label, pct=sys["rate"] * 100, n=sys["n"]))
    edge = (sys.get("edge") or {}).get("per_share")
    if edge is not None and (sys.get("edge") or {}).get("n", 0) >= 10:
        if edge <= 0:
            out.append(tr("{label}: buying at the market price loses on average ({cents:+.1f}¢ per share)",
                          label=label, cents=edge * 100))
        else:
            out.append(tr("{label}: there is an edge over the bet price ({cents:+.1f}¢ per share)",
                          label=label, cents=edge * 100))
    for pair in strat.get("trend_tests") or []:
        out.append(tr(
            "{label}: filter “{mode}” on “{base}” beats the same pair without a filter on the test "
            "(ROI {filt:+.1f}% vs {base_roi:+.1f}% on {n} bets)",
            label=label, mode=pair["mode_label"], base=pair["base_label"],
            filt=pair["filter_roi"] * 100, base_roi=pair["base_roi"] * 100, n=pair["n"],
        ))
    book = strat.get("ensemble") or {}
    if book.get("status") == "no_edge":
        out.append(tr(
            "{label}: the blended book has zero weights — on the fit no strategy with {min_bets}+ bets has a lower ROI bound above zero",
            label=label, min_bets=MIN_BETS,
        ))
    elif book.get("status") == "weighted":
        test = book.get("test") or {}
        if test.get("n", 0) >= MIN_BETS and (test.get("roi_lo") or 0) > 0:
            out.append(tr("{label}: the weighted book keeps a lower ROI bound above zero on the test ({roi:+.1f}% on {n} windows)",
                          label=label, roi=test["roi"] * 100, n=test["n"]))
        elif test.get("n"):
            out.append(tr(
                "{label}: weights come from the fit ({n_strategies} strategies), test ROI is {roi:+.1f}% and the lower bound is not above zero yet",
                label=label, n_strategies=book["n_strategies"], roi=test["roi"] * 100,
            ))
    best = strat.get("best")
    if best and best.get("verified"):
        te = best["test"]
        out.append(tr("{label}: fit leader “{name}” keeps a lower ROI bound above zero on the test ({roi:+.1f}% on {n} bets)",
                      label=label, name=best["label"], roi=te["roi"] * 100, n=te["n"]))
    elif best and best["train"].get("n", 0) >= MIN_BETS:
        te = best["test"]
        if te.get("n"):
            out.append(tr("{label}: fit leader “{name}” is not confirmed on the test yet (ROI {roi:+.1f}% on {n} bets)",
                          label=label, name=best["label"], roi=te["roi"] * 100, n=te["n"]))
        else:
            out.append(tr("{label}: fit leader “{name}”, no test bets yet", label=label, name=best["label"]))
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
        "tf": tf.key, "label": market_label(tf), "window": tf.window,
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


def report(conns: dict[str, sqlite3.Connection], frames: dict[str, Timeframe] | None = None) -> dict:
    """conns: key режима → соединение с его базой. frames — те же режимы, включая ETH, SOL, XRP и золото."""
    by_tf = {}
    vectors = []
    summaries = []
    catalog = frames if frames is not None else TIMEFRAMES
    for key, tf in catalog.items():
        conn = conns.get(key)
        if conn is None:
            continue
        block = for_timeframe(conn, tf)
        by_tf[key] = block
        summaries.append(block["summary"])
        vectors.extend(block["vectors"])
    if not any(s["enough_data"] for s in summaries):
        vectors.insert(0, tr("No market has a strategy with 30+ bets on different windows yet — conclusions are early"))
    return {
        "generated_at": int(time.time()),
        "min_bets": MIN_BETS,
        "summaries": summaries,
        "by_tf": by_tf,
        "vectors": vectors,
    }
