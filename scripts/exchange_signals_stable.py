"""Несколько устойчивых правил trade против всей истории окон BTC.

Входы берутся из сохранённых прогонов (таблица backtests), не из нового
пересчёта: кэш фида уже не повторяет часть рядов. Один вход биржи — одно окно:
первое, которое стартовало после сигнала и до закрытия сделки. Цена — первая
середина стакана (up_first), не ask: в окне ask не записан. Живые правила не меняет.
"""

from __future__ import annotations

import json
import math
import subprocess
import time
import urllib.error
import urllib.request

TRAIN_SHARE = 2 / 3
SERIES = {"4h": 1760515200, "1h": 1748390400}
BASE = "https://46.8.179.148/api/windows"

# Прогоны с устойчивостью 75 и выше. 245 и 202 — те же входы, что 198 и 195, с другим риском или трейлингом.
RUNS = [
    {"id": 246, "key": "squeeze_volume_burst", "tf": "240", "poly": "4h", "feeds": [], "htf": None,
     "params": {"vz": 0.8, "trend": 100, "sl_atr": 1.5, "rr": 1.4, "direction": "both", "tp_count": 1, "move_sl": True, "trail": True, "runner_pct": 50.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 247, "key": "lsr_psar_trend", "tf": "240", "poly": "4h", "feeds": ["lsr"], "htf": None,
     "params": {"z": 1.0, "step": 0.01, "trend": 0, "sl_atr": 1.8, "rr": 1.4, "direction": "both", "tp_count": 1, "move_sl": True, "trail": False, "runner_pct": 30.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 201, "key": "squeeze_breakout", "tf": "240", "poly": "4h", "feeds": [], "htf": None,
     "params": {"length": 20, "bb_mult": 2.0, "kc_mult": 1.5, "min_squeeze": 6, "trend": 100, "sl_atr": 1.0, "rr": 2.5, "direction": "both", "tp_count": 1, "move_sl": True, "trail": True, "runner_pct": 50.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 198, "key": "connors_rsi", "tf": "240", "poly": "4h", "feeds": [], "htf": None,
     "params": {"low": 5.0, "trend": 200, "sl_atr": 2.0, "rr": 1.5, "direction": "both", "tp_count": 1, "move_sl": True, "trail": False, "runner_pct": 30.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 199, "key": "fng_contrarian", "tf": "120", "poly": "1h", "feeds": ["fng"], "htf": None,
     "params": {"low": 20.0, "high": 75.0, "trend": 0, "sl_atr": 1.5, "rr": 1.5, "direction": "long", "tp_count": 1, "move_sl": True, "trail": True, "runner_pct": 50.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 243, "key": "oi_impulse", "tf": "120", "poly": "1h", "feeds": ["oi"], "htf": "240",
     "params": {"k": 4, "z": 2.5, "n": 20, "trend": 0, "sl_atr": 1.5, "rr": 2.5, "direction": "long", "tp_count": 1, "move_sl": True, "trail": False, "runner_pct": 30.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 249, "key": "btc_regime_sweep", "tf": "240", "poly": "4h", "feeds": ["btc"], "htf": None,
     "params": {"lookback": 25, "btc_ema": 100, "trend": 0, "sl_atr": 1.5, "rr": 1.4, "direction": "both", "tp_count": 1, "move_sl": True, "trail": False, "runner_pct": 30.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
    {"id": 195, "key": "lsr_contrarian", "tf": "240", "poly": "4h", "feeds": ["lsr"], "htf": None,
     "params": {"z": 1.0, "trend": 0, "sl_atr": 1.5, "rr": 2.5, "direction": "both", "tp_count": 1, "move_sl": True, "trail": False, "runner_pct": 30.0, "trail_atr": 1.0, "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0}},
]


def stored_trades() -> dict[int, list[dict]]:
    ids = ",".join(str(run["id"]) for run in RUNS)
    sql = (
        "SELECT json_object_agg(id::text, trades) FROM ("
        "SELECT b.id, json_agg(json_build_object("
        "'side', t->>'side', 'opened_at', (t->>'opened_at')::bigint, 'closed_at', (t->>'closed_at')::bigint"
        ") ORDER BY (t->>'opened_at')::bigint) AS trades "
        "FROM backtests b, json_array_elements(b.trades) t "
        f"WHERE b.id IN ({ids}) AND t->>'symbol' = 'BTCUSDT' GROUP BY b.id) s;"
    )
    raw = subprocess.check_output(
        ["docker", "exec", "trade-db-1", "psql", "-U", "trade", "-d", "trade", "-t", "-A", "-c", sql]
    )
    payload = json.loads(raw.decode())
    return {int(k): v for k, v in payload.items()}


def fetch_windows(poly: str) -> list[dict]:
    start = SERIES[poly]
    rows, before = [], None
    while True:
        url = f"{BASE}?tf={poly}&limit=500" if before is None else f"{BASE}?tf={poly}&limit=500&before={before}"
        page = None
        for attempt in range(4):
            try:
                with urllib.request.urlopen(url, timeout=90) as response:
                    page = json.load(response)
                break
            except (urllib.error.URLError, TimeoutError):
                if attempt == 3:
                    raise
                time.sleep(3 * (attempt + 1))
        if not page:
            break
        rows.extend(page)
        before = page[-1]["start_ts"]
        if before <= start or len(page) < 500:
            break
    unique, seen = [], set()
    for row in sorted((r for r in rows if r.get("outcome") in ("up", "down") and r["start_ts"] >= start), key=lambda r: r["start_ts"]):
        if row["start_ts"] in seen:
            continue
        seen.add(row["start_ts"])
        unique.append(row)
    return unique


def first_window(trade: dict, windows: list[dict]) -> dict | None:
    opened, closed = trade["opened_at"] // 1000, trade["closed_at"] // 1000
    for row in windows:
        start = row["start_ts"]
        if start <= opened:
            continue
        if start >= closed:
            return None
        return row
    return None


def summarize(rows: list[dict]) -> dict:
    n = len(rows)
    wins = sum(1 for r in rows if r["hit"])
    priced = [r for r in rows if r["price"] is not None]
    rets = [((1.0 if r["hit"] else 0.0) / r["price"]) - 1 for r in priced]
    mean = sum(rets) / len(rets) if rets else None
    if len(rets) > 1 and mean is not None:
        sd = math.sqrt(sum((x - mean) ** 2 for x in rets) / (len(rets) - 1))
        half = 1.96 * sd / math.sqrt(len(rets))
        lo = mean - half
    elif len(rets) == 1:
        lo = None
    else:
        lo = None
    signal, market = [], []
    for row in priced:
        y = 1 if row["outcome"] == "up" else 0
        signal.append((1.0 if row["side"] == "up" else 0.0, y))
        market.append((row["quote_up"], y))
    def bri(pairs):
        return None if not pairs else sum((p - y) ** 2 for p, y in pairs) / len(pairs)
    return {
        "n": n, "wins": wins, "rate": (wins / n) if n else None,
        "priced": len(priced), "roi": mean, "roi_lo": lo, "pnl_per_share": sum(rets) if rets else None,
        "brier_signal": bri(signal), "brier_market": bri(market),
    }


def observe(trades: list[dict], windows: list[dict]) -> tuple[list[dict], int]:
    cut = windows[int(len(windows) * TRAIN_SHARE)]["start_ts"]
    rows = []
    for trade in trades:
        window = first_window(trade, windows)
        if window is None:
            continue
        quote = window.get("up_first")
        ok = isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1
        side = "up" if trade["side"] == "long" else "down"
        price = None
        if ok:
            price = quote if side == "up" else 1 - quote
            if not 0 < price < 1:
                price = None
        rows.append({
            "start_ts": window["start_ts"], "side": side, "outcome": window["outcome"],
            "hit": side == window["outcome"], "price": price, "quote_up": quote if ok else None,
            "part": "fit" if window["start_ts"] < cut else "test",
        })
    return rows, cut


def flat(windows: list[dict], side: str, cut: int) -> dict:
    rows = []
    for window in windows:
        quote = window.get("up_first")
        ok = isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1
        price = None
        if ok:
            price = quote if side == "up" else 1 - quote
            if not 0 < price < 1:
                price = None
        rows.append({
            "side": side, "outcome": window["outcome"], "hit": side == window["outcome"],
            "price": price, "quote_up": quote if ok else None,
            "part": "fit" if window["start_ts"] < cut else "test",
        })
    return {
        "up_rate": sum(1 for w in windows if w["outcome"] == "up") / len(windows),
        "all": summarize(rows),
        "test": summarize([r for r in rows if r["part"] == "test"]),
    }


def main() -> None:
    trades = stored_trades()
    cache: dict[str, list[dict]] = {}
    lines = []
    seen_poly = set()
    for run in RUNS:
        poly = run["poly"]
        if poly not in cache:
            cache[poly] = fetch_windows(poly)
        windows = cache[poly]
        book = trades[run["id"]]
        rows, cut = observe(book, windows)
        full, fit, test = summarize(rows), summarize([r for r in rows if r["part"] == "fit"]), summarize([r for r in rows if r["part"] == "test"])
        item = {
            "id": run["id"], "key": run["key"], "bar": run["tf"], "windows": run["poly"],
            "window_n": len(windows), "split_at": cut, "trades": len(book),
            "unique_windows": len({r["start_ts"] for r in rows}),
            "all": full, "fit": fit, "test": test,
        }
        if poly not in seen_poly:
            item["always_up"] = flat(windows, "up", cut)
            seen_poly.add(poly)
        lines.append(item)
    print(json.dumps(lines, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
