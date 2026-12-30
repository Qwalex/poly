"""Общие функции read-only аналитики по paper/live базам polyhistory.

Все базы открываются только в режиме mode=ro + PRAGMA query_only, чтобы не мешать живой записи.
Скрипты рассчитаны на запуск внутри контейнера poly-app-1 (данные в /app/data),
но работают и локально (--data-dir).
"""

from __future__ import annotations

import math
import os
import sqlite3
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_DATA_DIR = os.environ.get("POLY_DATA_DIR", "/app/data")

# Правила светофора (см. .clinerules/01-analytics-and-ops.md)
MIN_N = 30
GREEN_PF = 1.25
RED_PF = 0.95
GREEN_MAX_DD_PCT = 15.0

# unit: row — наблюдение = позиция/ставка; window — наблюдение = окно (start_ts, frame).
STRATEGIES: dict[str, dict[str, Any]] = {
    "live": {
        "title": "Live copy", "db": "live_copy.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 0.0,
        "dims": ["close_reason", "outcome"],
    },
    "live2": {
        "title": "Live copy justdance (архив)", "db": "live_copy_2.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 0.0,
        "dims": ["close_reason", "outcome"],
    },
    "barrier-live": {
        "title": "Deribit IV (реал, Счёт 2)", "db": "barrier_live.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 42.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
    },
    "weather-live": {
        "title": "Weather (реал, Счёт 3)", "db": "weather_live.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 40.0,
        "dims": ["city", "close_reason", "side"],
    },
    "pinnacle-live": {
        "title": "Pinnacle (реал, Счёт 4)", "db": "pinnacle_live.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 40.0,
        "dims": ["sport", "market_type", "close_reason"],
    },
    "copy": {
        "title": "Paper copy", "db": "copytrade.sqlite", "table": "positions", "unit": "row",
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 0.0,
        "dims": ["leader_name", "close_reason", "outcome"],
    },
    "momoney": {
        "title": "MoMoney", "db": "momoney.sqlite", "table": "positions", "unit": "window",
        "cost": "stake", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 35.0,
        "dims": ["frame", "close_reason", "role", "side"],
    },
    "pfair": {
        "title": "pFair v2", "db": "pfair.sqlite", "table": "positions", "unit": "window",
        "cost": "stake", "value": "shares * COALESCE(mark, price)",
        "opened": "opened_at", "closed": "closed_at", "start": 35.0,
        "dims": ["frame", "close_reason", "role", "side"],
    },
    "pinnacle": {
        "title": "Pinnacle CLV", "db": "pinnacle_clv.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 100.0,
        "dims": ["sport", "market_type", "trigger"],
    },
    "weather": {
        "title": "Weather", "db": "weather.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 100.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-min30": {
        "title": "Weather (мин. вход 0.30, контроль)", "db": "weather_min30.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-no30": {
        "title": "Weather (только No 0.30–0.80, бумага)", "db": "weather_no30.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-no60": {
        "title": "Weather (только No 0.60–0.85, бумага)", "db": "weather_no60.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-no": {
        "title": "Weather (только No, вход ≥ 0.30, бумага)", "db": "weather_no.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-no30h30": {
        "title": "Weather (только No 0.30–0.80, 30–54 ч, hold)", "db": "weather_no30h30.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "weather-no50h30s": {
        "title": "Weather (No 0.30–0.50, p>=0.65, gap>=0.12, 30–54 ч, hold)", "db": "weather_no50h30s.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
    },
    "barrier": {
        "title": "Barrier", "db": "barrier.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 100.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
    },
    "barrier-no40": {
        "title": "Barrier (только No, вход ≥ 0.40, бумага)", "db": "barrier_no40.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
    },
    "barrier-dip40": {
        "title": "Barrier (только dip-No, вход ≥ 0.40, бумага)", "db": "barrier_dip40.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
    },
    "ai-paper": {
        "title": "AI Politics (paper)", "db": "ai_paper.sqlite", "table": "paper_bets", "unit": "row",
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
        "opened": "opened_at", "closed": "closed_at", "start": 100.0,
        "dims": ["side", "trigger", "close_reason", "outcome"],
    },
    "bundle": {
        "title": "Bundle arb (paper)", "db": "bundle_arb.sqlite", "table": "packages", "unit": "row",
        "cost": "stake", "value": "shares",
        "opened": "opened_at", "closed": "closed_at", "start": 100.0,
        "dims": ["kind", "close_reason"],
    },
}


def open_ro(path: Path) -> sqlite3.Connection | None:
    if not path.exists():
        return None
    uri = f"file:{path.resolve().as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


def parse_ts(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if not math.isfinite(v) or v <= 0:
            return None
        return v / 1000.0 if v > 1e11 else v
    text = str(value).strip()
    if not text:
        return None
    try:
        return parse_ts(float(text))
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def start_cash(key: str, conn: sqlite3.Connection, override: float | None) -> float:
    """Стартовый банк: аргумент -> данные базы / константа приложения -> значение по умолчанию."""
    if override is not None:
        return override
    try:
        if key == "copy":
            row = conn.execute("SELECT COALESCE(SUM(budget), 0) FROM leaders").fetchone()
            if row and row[0] and row[0] > 0:
                return float(row[0])
        if key in ("live", "live2"):
            row = conn.execute("SELECT budget FROM config WHERE id = 1").fetchone()
            if row and row[0]:
                return float(row[0])
        if key == "momoney":
            from app.momoney import START_CASH  # type: ignore

            return float(START_CASH)
        if key == "pfair":
            from app.pfair_v2 import START_CASH  # type: ignore

            return float(START_CASH)
        if key == "pinnacle":
            from app.pinnacle_clv import START_CASH  # type: ignore

            return float(START_CASH)
        if key == "pinnacle-live":
            from app.pinnacle_live import configured_budget  # type: ignore

            return float(configured_budget())
        if key == "weather-live":
            from app.weather_live import configured_budget  # type: ignore

            return float(configured_budget())
        if key == "barrier-live":
            from app.barrier_live import configured_budget  # type: ignore

            return float(configured_budget())
        if key == "ai-paper":
            from app.ai_paper import START_CASH  # type: ignore

            return float(START_CASH)
        if key == "bundle":
            from app.bundle_arb import START_CASH  # type: ignore

            return float(START_CASH)
    except Exception:
        pass
    return float(STRATEGIES[key]["start"]) or 100.0


def load_closed_units(conn: sqlite3.Connection, key: str) -> list[dict[str, Any]]:
    """Закрытые наблюдения (позиция или окно) с PnL и временем закрытия, по возрастанию closed_ts."""
    cfg = STRATEGIES[key]
    tbl, closed, opened = cfg["table"], cfg["closed"], cfg["opened"]
    if cfg["unit"] == "window":
        rows = conn.execute(
            f"""SELECT SUM(COALESCE(pnl, 0)) AS pnl, SUM(stake) AS stake,
                       MAX({closed}) AS closed_at, MIN({opened}) AS opened_at
                FROM {tbl} WHERE status = 'closed' GROUP BY start_ts, frame"""
        ).fetchall()
    else:
        rows = conn.execute(
            f"""SELECT COALESCE(pnl, 0) AS pnl, stake, {closed} AS closed_at, {opened} AS opened_at
                FROM {tbl} WHERE status = 'closed'"""
        ).fetchall()
    out = [
        {
            "pnl": float(r["pnl"] or 0.0),
            "stake": float(r["stake"] or 0.0),
            "closed_ts": parse_ts(r["closed_at"]),
            "opened_ts": parse_ts(r["opened_at"]),
        }
        for r in rows
    ]
    out.sort(key=lambda u: (u["closed_ts"] or 0.0))
    return out


def max_drawdown(pnls: list[float], start: float) -> tuple[float, float]:
    """Максимальная просадка кривой закрытого PnL: ($, % от пика банка)."""
    eq = peak = start
    dd = dd_pct = 0.0
    for p in pnls:
        eq += p
        peak = max(peak, eq)
        drop = peak - eq
        if drop > dd:
            dd = drop
            dd_pct = drop / peak * 100.0 if peak > 0 else 0.0
    return dd, dd_pct


def longest_losing_streak(pnls: list[float]) -> int:
    best = cur = 0
    for p in pnls:
        cur = cur + 1 if p < 0 else 0
        best = max(best, cur)
    return best


def compute_metrics(units: list[dict[str, Any]], start: float) -> dict[str, Any]:
    pnls = [u["pnl"] for u in units]
    n = len(pnls)
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    gp, gl = sum(wins), -sum(losses)
    total = sum(pnls)
    pf = (gp / gl) if gl > 0 else (math.inf if gp > 0 else None)
    mean = total / n if n else None
    se = (statistics.stdev(pnls) / math.sqrt(n)) if n >= 2 else None
    ordered = sorted(pnls, reverse=True)
    dd, dd_pct = max_drawdown(pnls, start)
    stakes = sum(u["stake"] for u in units)
    return {
        "n": n,
        "wins": len(wins),
        "winrate": (len(wins) / n * 100.0) if n else None,
        "pnl": total,
        "gross_profit": gp,
        "gross_loss": gl,
        "pf": pf,
        "expectancy": mean,
        "median": statistics.median(pnls) if n else None,
        "avg_win": (gp / len(wins)) if wins else None,
        "avg_loss": (-gl / len(losses)) if losses else None,
        "ci_lo": (mean - 1.96 * se) if (mean is not None and se is not None) else None,
        "pnl_wo_top2": (total - sum(ordered[:2])) if n > 2 else None,
        "top3_share_of_profit": (sum(ordered[:3]) / gp * 100.0) if gp > 0 and n >= 3 else None,
        "max_dd": dd,
        "max_dd_pct": dd_pct,
        "losing_streak": longest_losing_streak(pnls),
        "turnover": stakes,
        "roi_on_turnover": (total / stakes * 100.0) if stakes > 0 else None,
    }


def verdict(m: dict[str, Any]) -> tuple[str, str]:
    """Светофор GREEN / YELLOW / RED + причина (правила в .clinerules/01-analytics-and-ops.md)."""
    n, pf = m["n"], m["pf"]
    if n < MIN_N:
        return "YELLOW", f"n={n}<{MIN_N}, выборка мала"
    if m["pnl"] < 0 or (pf is not None and pf < RED_PF):
        return "RED", "n>=30 и убыток / PF<0.95"
    reasons = []
    if pf is None or pf < GREEN_PF:
        reasons.append("PF<1.25")
    if m["max_dd_pct"] > GREEN_MAX_DD_PCT:
        reasons.append("DD>15%")
    if m["pnl_wo_top2"] is not None and m["pnl_wo_top2"] <= 0:
        reasons.append("плюс держится на топ-2")
    if m["ci_lo"] is not None and m["ci_lo"] <= 0:
        reasons.append("CI95 включает 0")
    if not reasons and m["pnl"] > 0:
        return "GREEN", "PF>=1.25, DD<=15%, плюс без топ-2, CI95>0"
    return "YELLOW", ", ".join(reasons) or "нужна доп. проверка"


def fmt(v: Any, nd: int = 2, suffix: str = "") -> str:
    if v is None:
        return "—"
    if isinstance(v, float) and math.isinf(v):
        return "inf"
    if isinstance(v, int) and not isinstance(v, bool):
        return f"{v}{suffix}"
    return f"{v:.{nd}f}{suffix}"


def open_state(conn: sqlite3.Connection, key: str) -> dict[str, float]:
    cfg = STRATEGIES[key]
    row = conn.execute(
        f"""SELECT COUNT(*) AS n, COALESCE(SUM({cfg['cost']}), 0) AS cost,
                   COALESCE(SUM({cfg['value']}), 0) AS val
            FROM {cfg['table']} WHERE status = 'open'"""
    ).fetchone()
    return {"n": int(row["n"] or 0), "cost": float(row["cost"] or 0), "value": float(row["val"] or 0)}


def filter_since(units: list[dict[str, Any]], days: float | None) -> list[dict[str, Any]]:
    if not days:
        return units
    cutoff = time.time() - days * 86400.0
    return [u for u in units if (u["closed_ts"] or 0.0) >= cutoff]

