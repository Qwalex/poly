"""Связки BTC 1h, прошедшие подбор, и насколько их проверка далека от подтверждения.

Подтверждение: выбрана на первых 2/3 и на последней трети n >= 30, roi_lo > 0.
Близкие — те, у кого на подборе нижняя граница уже выше нуля. Порядок близости —
нижняя граница проверки, не новый отбор.
"""
import json
import sqlite3
import time

import app.db as db
import app.strategies as st
import app.timeframes as tfmod

TF = tfmod.TF_1H


def ro(path):
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def brief(stats):
    if not stats or not stats.get("n"):
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None, "roi_sd": None}
    return {k: stats.get(k) for k in ("n", "wins", "roi", "roi_lo", "roi_sd")}


def keeps(combo, pool):
    if hasattr(st, "_threshold_keeps"):
        return st._threshold_keeps(combo, pool)
    rule = tuple(combo["rule"])
    kind, level = rule[0], rule[1] if len(rule) > 1 else None
    if kind not in ("conf", "value") or level is None:
        return True
    levels = [r for r in st.RULES if r[0] == kind and r[1] is not None]
    if len(levels) < 2:
        return True
    widest = min(levels, key=lambda r: r[1])
    if widest[1] == level:
        return True
    base = pool.get((combo["method"], combo["entry"], widest, st.trend_key(combo.get("trend"))))
    if not base:
        return True
    broad = base["train"].get("n") or 0
    if broad < st.MIN_BETS:
        return True
    return (combo["train"].get("n") or 0) >= broad * 0.8


def slim(c, rank):
    return {
        "rank": rank,
        "label": c["label"],
        "train": brief(c["train"]),
        "test": brief(c["test"]),
        "confirmed": bool((c["test"].get("n") or 0) >= st.MIN_BETS
                          and c["test"].get("roi_lo") is not None and c["test"]["roi_lo"] > 0),
    }


def main():
    conn = ro("/app/data/polyhistory-1h.sqlite")
    shared = ro("/app/data/polyhistory.sqlite")
    rows = db.signal_rows(conn, min(TF.entries), max(TF.entries) + st.ENTRY_TOLERANCE)
    windows = sorted({r["start_ts"] for r in rows})
    cut = windows[int(len(windows) * st.TRAIN_SHARE)]
    starts = windows
    ctx = st.window_context(
        starts,
        db.klines_closes(shared, starts[0] - TF.history_pad(), starts[-1]),
        db.futures_rows(shared, starts[0] - 7200, starts[-1]),
        TF,
    )
    by_entry = st._entry_rows(rows, TF.entries)
    combos = []
    for entry, picks in by_entry.items():
        for method in st.METHODS:
            for rule in st.RULES:
                if method == "market" and rule[0] == "value":
                    continue
                for trend in st.trend_filters(TF):
                    if trend and not ctx:
                        continue
                    train, test = [], []
                    for start, bet in st._bets(picks, method, rule, trend, ctx):
                        (train if start < cut else test).append(bet)
                    combos.append({
                        "method": method, "entry": entry, "rule": list(rule), "trend": trend,
                        "label": st.label(method, entry, rule, trend),
                        "train": st._stats(train), "test": st._stats(test),
                    })
            for rule in st.UP_ONLY_RULES:
                train, test = [], []
                for start, bet in st._bets(picks, method, rule, None, ctx):
                    (train if start < cut else test).append(bet)
                combos.append({
                    "method": method, "entry": entry, "rule": list(rule), "trend": None,
                    "label": st.label(method, entry, rule),
                    "train": st._stats(train), "test": st._stats(test),
                })
    base_by = {(c["method"], c["entry"], tuple(c["rule"])): c for c in combos if not c.get("trend")}
    pool = {(c["method"], c["entry"], tuple(c["rule"]), st.trend_key(c.get("trend"))): c for c in combos}
    eligible = [c for c in combos
                if (c["train"].get("n") or 0) >= st.MIN_BETS
                and st._trend_passes(c, base_by) and keeps(c, pool)]
    eligible.sort(key=lambda c: c["train"]["n"] * c["train"]["roi_lo"], reverse=True)
    rank = {id(c): i + 1 for i, c in enumerate(eligible)}
    supported = [c for c in eligible if c["train"].get("roi_lo") is not None and c["train"]["roi_lo"] > 0]
    with_test = [c for c in supported if (c["test"].get("n") or 0) >= st.MIN_BETS]
    closest = sorted(with_test, key=lambda c: c["test"].get("roi_lo") if c["test"].get("roi_lo") is not None else -9)
    closest.reverse()
    print(json.dumps({
        "windows": len(windows),
        "train_windows": sum(s < cut for s in windows),
        "test_windows": sum(s >= cut for s in windows),
        "cut": time.strftime("%Y-%m-%d %H:%M", time.gmtime(cut)),
        "eligible": len(eligible),
        "train_lo_positive": len(supported),
        "those_with_test_n": len(with_test),
        "confirmed": sum(1 for c in with_test if c["test"].get("roi_lo") is not None and c["test"]["roi_lo"] > 0),
        "selection": [slim(c, rank[id(c)]) for c in eligible[:8]],
        "closest": [slim(c, rank[id(c)]) for c in closest[:8]],
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
