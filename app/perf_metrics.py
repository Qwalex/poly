"""Единый расчёт доходности (ROI, APR, APY) и прогноза дохода (день/неделя/месяц/год)
для всех бумажных стратегий и отдельных копитрейдеров.
"""

from __future__ import annotations

import math
import time
from datetime import datetime, timezone

APY_CAP_PCT = 10000.0  # потолок отображения сложного процента (+10 000%)
MIN_ELAPSED_DAYS = 1.0 / 24.0  # минимум 1 час для аннуализации


def _parse_ts(value: str | float | int | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        return v if math.isfinite(v) and v > 0 else None
    text = str(value).strip()
    if not text:
        return None
    try:
        v = float(text)
        return v if math.isfinite(v) and v > 0 else None
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def compute_perf(
    start: float,
    pnl: float,
    started_at: str | float | int | None,
    now_ts: float | None = None,
) -> dict:
    """Считает ROI, APR, APY и потенциальный доход (день/неделя/месяц/год).

    Все проценты возвращаются в процентах (например 12.5 означает +12.5%).
    Потенциальный доход ($ и %) считается линейно от текущего среднесуточного темпа
    на базовом капитале ``start``.
    """
    base = float(start or 0.0)
    net = float(pnl or 0.0)
    now = float(now_ts) if now_ts is not None else time.time()
    st = _parse_ts(started_at)
    elapsed_days = max(0.0, (now - st) / 86400.0) if st is not None else 0.0

    if base <= 0.0:
        return {
            "base": 0.0,
            "pnl": round(net, 2),
            "days": round(elapsed_days, 2),
            "ready": False,
            "preliminary": True,
            "roiPct": None,
            "aprPct": None,
            "apyPct": None,
            "apyCapped": False,
            "dayUsd": None, "dayPct": None,
            "weekUsd": None, "weekPct": None,
            "monthUsd": None, "monthPct": None,
            "yearUsd": None, "yearPct": None,
        }

    roi = net / base
    roi_pct = round(roi * 100.0, 2)
    ready = elapsed_days >= MIN_ELAPSED_DAYS or abs(net) > 1e-6

    if not ready:
        return {
            "base": round(base, 2),
            "pnl": round(net, 2),
            "days": round(elapsed_days, 2),
            "ready": False,
            "preliminary": True,
            "roiPct": roi_pct,
            "aprPct": None,
            "apyPct": None,
            "apyCapped": False,
            "dayUsd": None, "dayPct": None,
            "weekUsd": None, "weekPct": None,
            "monthUsd": None, "monthPct": None,
            "yearUsd": None, "yearPct": None,
        }

    eff_days = max(elapsed_days, MIN_ELAPSED_DAYS)
    daily_rate = roi / eff_days
    daily_usd = net / eff_days
    apr_pct = daily_rate * 365.0 * 100.0

    apy_capped = False
    if 1.0 + roi <= 0.0:
        apy_pct = -100.0
    else:
        log_cap = math.log(1.0 + APY_CAP_PCT / 100.0)
        log_val = math.log(1.0 + roi) * (365.0 / eff_days)
        if log_val >= log_cap:
            apy_pct = APY_CAP_PCT
            apy_capped = True
        elif log_val < -50.0:
            apy_pct = -100.0
        else:
            apy_pct = (math.exp(log_val) - 1.0) * 100.0

    return {
        "base": round(base, 2),
        "pnl": round(net, 2),
        "days": round(elapsed_days, 2),
        "ready": True,
        "preliminary": elapsed_days < 3.0,
        "roiPct": roi_pct,
        "aprPct": round(apr_pct, 1),
        "apyPct": round(apy_pct, 1),
        "apyCapped": apy_capped,
        "dayUsd": round(daily_usd, 2),
        "dayPct": round(daily_rate * 100.0, 2),
        "weekUsd": round(daily_usd * 7.0, 2),
        "weekPct": round(daily_rate * 7.0 * 100.0, 2),
        "monthUsd": round(daily_usd * 30.0, 2),
        "monthPct": round(daily_rate * 30.0 * 100.0, 2),
        "yearUsd": round(daily_usd * 365.0, 2),
        "yearPct": round(apr_pct, 1),
    }


def _self_check() -> None:
    now = 1_765_000_000.0
    # 1. +5% за 10 дней на $100
    p = compute_perf(100.0, 5.0, now - 10 * 86400.0, now_ts=now)
    assert p["ready"] and not p["preliminary"]
    assert p["roiPct"] == 5.0
    assert abs(p["aprPct"] - 182.5) < 0.2
    assert p["apyPct"] > p["aprPct"] and not p["apyCapped"]
    assert p["dayUsd"] == 0.50 and p["weekUsd"] == 3.50 and p["monthUsd"] == 15.00 and p["yearUsd"] == 182.50

    # 2. Слишком быстрый рост (+50% за 1 день) → APY cap
    p2 = compute_perf(100.0, 50.0, now - 86400.0, now_ts=now)
    assert p2["apyCapped"] and p2["apyPct"] == APY_CAP_PCT and p2["preliminary"]

    # 3. Полная потеря → APY -100%
    p3 = compute_perf(100.0, -100.0, now - 5 * 86400.0, now_ts=now)
    assert p3["apyPct"] == -100.0

    # 4. Только что стартовали (5 минут, 0 PnL) → ready = False
    p4 = compute_perf(100.0, 0.0, now - 300.0, now_ts=now)
    assert not p4["ready"] and p4["roiPct"] == 0.0 and p4["aprPct"] is None

    # 5. ISO-строка
    iso = datetime.fromtimestamp(now - 2 * 86400.0, tz=timezone.utc).isoformat()
    p5 = compute_perf(50.0, -2.5, iso, now_ts=now)
    assert p5["roiPct"] == -5.0 and p5["dayUsd"] == -1.25
    print("perf_metrics ok")


if __name__ == "__main__":
    _self_check()
