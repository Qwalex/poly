"""Проверка одного сигнала Bybit против окон BTC 4ч. Живые правила не меняет.

Конфигурация зафиксирована прогоном trade id 246: squeeze_volume_burst, бар 4ч.
Параметры не перебираются. Один вход биржи — одно окно Polymarket: первое,
которое стартовало после закрытия сигнальной свечи и пока сделка ещё открыта.
"""

from __future__ import annotations

import json
import math
import subprocess
import urllib.request

SERIES_START = 1760515200  # первое окно BTC 4ч
WINDOWS_URL = "https://46.8.179.148/api/windows?tf=4h&limit=500"
TRAIN_SHARE = 2 / 3
MIN_BETS = 30

PARAMS = {
    "vz": 0.8, "trend": 100, "sl_atr": 1.5, "rr": 1.4, "direction": "both",
    "tp_count": 1, "move_sl": True, "trail": True, "runner_pct": 50.0, "trail_atr": 1.0,
    "win_mult": 1.0, "win_steps": 0, "margin_pct": 0.0,
}


def replay_btc() -> list[dict]:
    """Те же свечи и код, что у прогона 246. Кэш на диске только читается."""
    code = r"""
import json
import pandas as pd
from app.backtest import BacktestConfig, simulate
params = json.loads(%r)
df = pd.read_pickle("/app/data/klines/BTCUSDT_240.pkl")
cfg = BacktestConfig(capital=300.0, risk_pct=1.0, leverage=5.0, max_bars=12,
                     fee=0.00055, slippage_bps=2.0, max_cost_r=0.25)
trades = simulate("squeeze_volume_burst", params, df, "240", cfg, "BTCUSDT")
print(json.dumps({"bars": int(len(df)), "trades": [
    {"side": t["side"], "opened_at": t["opened_at"], "closed_at": t["closed_at"]}
    for t in trades]}))
""" % json.dumps(PARAMS)
    raw = subprocess.check_output(["docker", "exec", "-i", "trade-api-1", "python", "-"], input=code.encode())
    payload = json.loads(raw.decode())
    if payload["bars"] < 1000 or len(payload["trades"]) != 74:
        raise SystemExit(f"прогон не совпал с id 246: баров {payload['bars']}, сделок {len(payload['trades'])}")
    return payload["trades"]


def fetch_windows() -> list[dict]:
    rows: list[dict] = []
    before = None
    while True:
        url = WINDOWS_URL if before is None else f"{WINDOWS_URL}&before={before}"
        with urllib.request.urlopen(url, timeout=60) as response:
            page = json.load(response)
        if not page:
            break
        rows.extend(page)
        before = page[-1]["start_ts"]
        if before <= SERIES_START or len(page) < 500:
            break
    confirmed = [r for r in rows if r.get("outcome") in ("up", "down") and r["start_ts"] >= SERIES_START]
    confirmed.sort(key=lambda r: r["start_ts"])
    # Страницы идут с конца, один и тот же старт мог попасть дважды на границе.
    unique = []
    seen = set()
    for row in confirmed:
        if row["start_ts"] in seen:
            continue
        seen.add(row["start_ts"])
        unique.append(row)
    return unique


def first_window(trade: dict, windows: list[dict]) -> dict | None:
    """Первое окно, стартовавшее строго после сигнала и до закрытия сделки."""
    opened = trade["opened_at"] // 1000
    closed = trade["closed_at"] // 1000
    for row in windows:
        start = row["start_ts"]
        if start <= opened:
            continue
        if start >= closed:
            return None
        return row
    return None


def brier(pairs: list[tuple[float, int]]) -> float | None:
    if not pairs:
        return None
    return sum((p - y) ** 2 for p, y in pairs) / len(pairs)


def hit(rows: list[dict]) -> dict:
    n = len(rows)
    wins = sum(1 for r in rows if r["hit"])
    return {"n": n, "wins": wins, "rate": (wins / n) if n else None}


def main() -> None:
    trades = replay_btc()
    windows = fetch_windows()
    if len(windows) < 3:
        raise SystemExit(f"закрытых окон BTC 4ч меньше трёх: {len(windows)}")
    cut = windows[int(len(windows) * TRAIN_SHARE)]["start_ts"]
    observations = []
    for trade in trades:
        window = first_window(trade, windows)
        if window is None:
            continue
        side = "up" if trade["side"] == "long" else "down"
        quote = window.get("up_first")
        quote_ok = isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1
        observations.append({
            "start_ts": window["start_ts"],
            "side": side,
            "outcome": window["outcome"],
            "hit": side == window["outcome"],
            "quote": quote if quote_ok else None,
            "part": "fit" if window["start_ts"] < cut else "test",
        })
    fit = [r for r in observations if r["part"] == "fit"]
    test = [r for r in observations if r["part"] == "test"]

    def side_brier(rows: list[dict]) -> dict:
        signal, market = [], []
        for row in rows:
            if row["quote"] is None:
                continue
            y = 1 if row["outcome"] == "up" else 0
            signal.append((1.0 if row["side"] == "up" else 0.0, y))
            market.append((row["quote"], y))
        return {"n": len(signal), "signal": brier(signal), "market": brier(market)}

    report = {
        "rule": "squeeze_volume_burst",
        "backtest_id": 246,
        "trades": len(trades),
        "windows": len(windows),
        "split_at": cut,
        "observations": len(observations),
        "fit": hit(fit),
        "test": hit(test),
        "brier_test": side_brier(test),
        "ask": None,
        "roi_test": None,
        "verified": False,
        "reason": "",
    }
    test_n = report["test"]["n"]
    if test_n < MIN_BETS:
        report["reason"] = (
            f"на проверке {test_n} независимых входов, нужно не меньше {MIN_BETS}. "
            "Цены покупки (ask) в окне нет, только середина стакана up_first, поэтому доходность по ask не считается."
        )
    else:
        report["reason"] = "ставок на проверке достаточно, но ask в записи окна нет, доходность не посчитана."
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
