"""Инструменты ИИ-аналитика polyhistory: только чтение, без ордеров и правок.

Модуль не зависит от LLM и Telegram: его можно вызывать из CLI и тестов.
Все базы открываются в режиме mode=ro + PRAGMA query_only, чтобы не мешать живой записи.
"""

from __future__ import annotations

import difflib
import math
import os
import re
import shlex
import signal
import sqlite3
import statistics
import subprocess
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = ROOT / "docs"


def data_dir() -> Path:
    """Папка с базами. В контейнере это /app/data, локально — polyhistory/data."""
    raw = (os.environ.get("AGENT_DATA_DIR") or os.environ.get("POLY_DATA_DIR") or "").strip()
    return Path(raw) if raw else ROOT / "data"


def work_dir() -> Path:
    """Рабочая папка проекта для консоли и правок: AGENT_WORK_DIR или корень репозитория."""
    raw = (os.environ.get("AGENT_WORK_DIR") or "").strip()
    if raw:
        return Path(raw)
    return ROOT


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _parse_ts(value: Any) -> float | None:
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
        return _parse_ts(float(text))
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _iso(ts: float | int | None) -> str | None:
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(float(ts), timezone.utc).isoformat(timespec="seconds")
    except (TypeError, ValueError, OSError):
        return None


def _r(value: Any, nd: int = 3) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isinf(value):
            return "inf" if value > 0 else "-inf"
        if math.isnan(value):
            return None
        return round(value, nd)
    return value


def _open_ro(path: Path) -> sqlite3.Connection | None:
    if not path.exists():
        return None
    try:
        uri = f"file:{path.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        return conn
    except sqlite3.Error:
        return None


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
    return row is not None


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not _table_exists(conn, table):
        return set()
    return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


# ---------------------------------------------------------------------------
# Аудит стратегий (светофор). Наблюдение: окно для оконных книг, строка для сделок.
# ---------------------------------------------------------------------------

STRATEGIES: dict[str, dict[str, Any]] = {
    "live": {
        "title": "Live copy (Счёт 1)", "db": "live_copy.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["close_reason", "outcome"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
    },
    "live-2": {
        "title": "Live copy justdance (архив)", "db": "live_copy_2.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["close_reason", "outcome"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
    },
    "live-3": {
        "title": "Live copy fountaim (архив, Счёт 2)", "db": "live_copy_3.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["close_reason", "outcome"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
    },
    "barrier-live": {
        "title": "Deribit IV (реал, Счёт 2)", "db": "barrier_live.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)", "start": 42.0,
    },
    "weather-live": {
        "title": "Weather (реал, Счёт 3)", "db": "weather_live.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["city", "close_reason", "side"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
    },
    "copy": {
        "title": "Paper copy", "db": "copytrade.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["leader_name", "close_reason", "outcome"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)",
    },
    "momoney": {
        "title": "MoMoney (бумага)", "db": "momoney.sqlite", "table": "positions", "unit": "window",
        "opened": "opened_at", "closed": "closed_at", "dims": ["frame", "close_reason", "role", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, price)", "start": 35.0,
    },
    "pfair": {
        "title": "pFair v2 (бумага)", "db": "pfair.sqlite", "table": "positions", "unit": "window",
        "opened": "opened_at", "closed": "closed_at", "dims": ["frame", "close_reason", "role", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, price)", "start": 35.0,
    },
    "pfair-live": {
        "title": "p_fair+ (реал, Счёт 2)", "db": "pfair_live.sqlite", "table": "positions", "unit": "window",
        "opened": "opened_at", "closed": "closed_at", "dims": ["frame", "close_reason", "role", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, price)", "start": 35.0,
    },
    "momoney-live": {
        "title": "momoney (реал, Счёт 3)", "db": "momoney_live.sqlite", "table": "positions", "unit": "window",
        "opened": "opened_at", "closed": "closed_at", "dims": ["frame", "close_reason", "role", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, price)", "start": 35.0,
    },
    "pinnacle": {
        "title": "Pinnacle CLV", "db": "pinnacle_clv.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["sport", "market_type", "trigger"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)", "start": 50.0,
    },
    "pinnacle-live": {
        "title": "Pinnacle CLV (реал, Счёт 4)", "db": "pinnacle_live.sqlite", "table": "positions", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["sport", "market_type", "close_reason"],
        "cost": "stake + COALESCE(fee, 0)", "value": "shares * COALESCE(mark, price)", "start": 40.0,
    },
    "weather-min30": {
        "title": "Weather (мин. вход 0.30, контроль)", "db": "weather_min30.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at",
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather-no30": {
        "title": "Weather (только No 0.30–0.80, бумага)", "db": "weather_no30.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather-no60": {
        "title": "Weather (только No 0.60–0.85, бумага)", "db": "weather_no60.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather-no": {
        "title": "Weather (только No, вход ≥ 0.30, бумага)", "db": "weather_no.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather-no30h30": {
        "title": "Weather (только No 0.30–0.80, 30–54 ч, hold)", "db": "weather_no30h30.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather-no50h30s": {
        "title": "Weather (No 0.30–0.50, p>=0.65, gap>=0.12, 30–54 ч, hold)", "db": "weather_no50h30s.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "weather": {
        "title": "Weather", "db": "weather.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["city", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)", "start": 75.0,
    },
    "barrier": {
        "title": "Barrier", "db": "barrier.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)", "start": 75.0,
    },
    "barrier-no40": {
        "title": "Barrier (только No, вход ≥ 0.40, бумага)", "db": "barrier_no40.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "barrier-dip40": {
        "title": "Barrier (только dip-No, вход ≥ 0.40, бумага)", "db": "barrier_dip40.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "start": 75.0,
        "dims": ["asset", "horizon", "trigger", "close_reason", "side"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)",
    },
    "ai-paper": {
        "title": "AI Politics (paper)", "db": "ai_paper.sqlite", "table": "paper_bets", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["side", "trigger", "close_reason", "outcome"],
        "cost": "stake", "value": "shares * COALESCE(mark, entry_px)", "start": 100.0,
    },
    "bundle": {
        "title": "Bundle arb (paper)", "db": "bundle_arb.sqlite", "table": "packages", "unit": "row",
        "opened": "opened_at", "closed": "closed_at", "dims": ["kind", "close_reason"],
        "cost": "stake", "value": "shares", "start": 100.0,
    },
}


def _max_drawdown(pnls: list[float], start: float) -> tuple[float, float]:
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


def _longest_losing_streak(pnls: list[float]) -> int:
    best = cur = 0
    for p in pnls:
        cur = cur + 1 if p < 0 else 0
        best = max(best, cur)
    return best


def _metrics(pnls: list[float], stakes: list[float], start: float) -> dict[str, Any]:
    n = len(pnls)
    if not n:
        return {"n": 0}
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    gp, gl = sum(wins), -sum(losses)
    total = sum(pnls)
    pf = (gp / gl) if gl > 0 else (math.inf if gp > 0 else None)
    mean = total / n
    se = (statistics.stdev(pnls) / math.sqrt(n)) if n >= 2 else None
    ordered = sorted(pnls, reverse=True)
    dd, dd_pct = _max_drawdown(pnls, start)
    turnover = sum(stakes)
    return {
        "n": n,
        "wins": len(wins),
        "winrate": len(wins) / n * 100.0,
        "pnl": total,
        "pf": pf,
        "expectancy": mean,
        "avg_win": (gp / len(wins)) if wins else None,
        "avg_loss": (-gl / len(losses)) if losses else None,
        "ci_lo": (mean - 1.96 * se) if (se is not None) else None,
        "pnl_wo_top2": (total - sum(ordered[:2])) if n > 2 else None,
        "max_dd": dd,
        "max_dd_pct": dd_pct,
        "losing_streak": _longest_losing_streak(pnls),
        "roi_on_turnover": (total / turnover * 100.0) if turnover > 0 else None,
    }


def _verdict(m: dict[str, Any]) -> tuple[str, str]:
    if not m.get("n"):
        return "YELLOW", "n=0, выборки нет"
    n, pf = m["n"], m.get("pf")
    if n < 30:
        return "YELLOW", f"n={n}<30, выборка мала"
    if m["pnl"] < 0 or (pf is not None and pf < 0.95):
        return "RED", "n>=30 и убыток / PF<0.95"
    reasons = []
    if pf is None or pf < 1.25:
        reasons.append("PF<1.25")
    if m["max_dd_pct"] > 15.0:
        reasons.append("DD>15%")
    if m["pnl_wo_top2"] is not None and m["pnl_wo_top2"] <= 0:
        reasons.append("плюс держится на топ-2")
    if m["ci_lo"] is not None and m["ci_lo"] <= 0:
        reasons.append("CI95 включает 0")
    if not reasons and m["pnl"] > 0:
        return "GREEN", "PF>=1.25, DD<=15%, плюс без топ-2, CI95>0"
    return "YELLOW", ", ".join(reasons) or "нужна доп. проверка"


def _start_cash(key: str, conn: sqlite3.Connection, spec: dict[str, Any]) -> float:
    """Стартовый банк книги: config.budget, если он есть, иначе константа стратегии."""
    try:
        cols = _columns(conn, "config")
        if "budget" in cols:
            row = conn.execute("SELECT budget FROM config LIMIT 1").fetchone()
            if row and row[0]:
                return float(row[0])
    except sqlite3.Error:
        pass
    return float(spec.get("start") or 100.0)


def _load_units(conn: sqlite3.Connection, spec: dict[str, Any]) -> list[dict[str, Any]]:
    tbl, closed, opened = spec["table"], spec["closed"], spec["opened"]
    if spec["unit"] == "window":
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
            "closed_ts": _parse_ts(r["closed_at"]),
            "opened_ts": _parse_ts(r["opened_at"]),
        }
        for r in rows
    ]
    out.sort(key=lambda u: (u["closed_ts"] or 0.0))
    return out


def _open_state(conn: sqlite3.Connection, spec: dict[str, Any]) -> dict[str, Any]:
    try:
        row = conn.execute(
            f"""SELECT COUNT(*) AS n, COALESCE(SUM({spec['cost']}), 0) AS cost,
                       COALESCE(SUM({spec['value']}), 0) AS val
                FROM {spec['table']} WHERE status = 'open'"""
        ).fetchone()
    except sqlite3.Error:
        return {"n": 0, "unrealized": None}
    return {"n": int(row["n"] or 0), "unrealized": float(row["val"] or 0.0) - float(row["cost"] or 0.0)}


def _strategy_title(conn: sqlite3.Connection, key: str, spec: dict[str, Any]) -> str:
    if key.startswith("live") or key in ("pfair-live", "momoney-live", "pinnacle-live"):
        try:
            cols = _columns(conn, "config")
            if "leader_name" in cols:
                row = conn.execute("SELECT leader_name FROM config LIMIT 1").fetchone()
                leader = str(row[0] or "").strip() if row else ""
                if leader:
                    return f"{spec['title']} · {leader}"
        except sqlite3.Error:
            pass
    return spec["title"]


def audit_one(key: str, days: float | None = None) -> dict[str, Any]:
    spec = STRATEGIES[key]
    path = data_dir() / spec["db"]
    conn = _open_ro(path)
    if conn is None:
        return {"key": key, "title": spec["title"], "error": f"нет базы {spec['db']}"}
    try:
        title = _strategy_title(conn, key, spec)
        start = _start_cash(key, conn, spec)
        units_all = _load_units(conn, spec)
        cutoff = time.time() - days * 86400.0 if days else 0.0
        units = [u for u in units_all if (u["closed_ts"] or 0.0) >= cutoff] if days else units_all
        pnls = [u["pnl"] for u in units]
        stakes = [u["stake"] for u in units]
        m = _metrics(pnls, stakes, start)
        verdict, why = _verdict(m)
        opened = _open_state(conn, spec)
        return {
            "key": key,
            "title": title,
            "unit": "окон" if spec["unit"] == "window" else "сделок",
            "n": m.get("n", 0),
            "pnl": _r(m.get("pnl"), 2),
            "pf": _r(m.get("pf"), 2),
            "winrate": _r(m.get("winrate"), 1),
            "max_dd_pct": _r(m.get("max_dd_pct"), 1),
            "pnl_wo_top2": _r(m.get("pnl_wo_top2"), 2),
            "ci_lo": _r(m.get("ci_lo"), 3),
            "expectancy": _r(m.get("expectancy"), 3),
            "verdict": verdict,
            "why": why,
            "start_bank": _r(start, 2),
            "open_n": opened["n"],
            "open_unrealized": _r(opened["unrealized"], 2),
            "note": "unrealized — оценка открытых по mark, прибылью не считается",
        }
    except sqlite3.Error as exc:
        return {"key": key, "title": spec["title"], "error": f"ошибка чтения: {exc}"}
    finally:
        conn.close()


def audit_strategies(days: float | None = None, only: list[str] | None = None) -> dict[str, Any]:
    keys = only or list(STRATEGIES)
    rows = []
    for key in keys:
        if key not in STRATEGIES:
            rows.append({"key": key, "error": "неизвестная стратегия"})
            continue
        rows.append(audit_one(key, days))
    scope = f"последние {days:g} дн." if days else "всё время"
    return {
        "generated_at": _now_iso(),
        "scope": scope,
        "rows": rows,
        "legend": {
            "GREEN": "n>=30, PnL>0, PF>=1.25, MaxDD<=15%, PnL без топ-2>0, CI95>0",
            "YELLOW": "n<30 или не все условия GREEN",
            "RED": "n>=30 и PnL<0 или PF<0.95 — торговлю отключить, сбор оставить",
        },
    }


# ---------------------------------------------------------------------------
# Свежесть данных и состояние книг
# ---------------------------------------------------------------------------

_BTC_FRAMES = (
    ("5m", "polyhistory.sqlite", 300),
    ("15m", "polyhistory-15m.sqlite", 900),
    ("1h", "polyhistory-1h.sqlite", 3600),
    ("4h", "polyhistory-4h.sqlite", 14400),
    ("1d", "polyhistory-1d.sqlite", 86400),
)


def _frame_freshness(path: Path, key: str, window: int, now: float, market: str) -> dict[str, Any]:
    if not path.exists():
        return {"key": key, "market": market, "db": str(path.name), "exists": False}
    conn = _open_ro(path)
    if conn is None:
        return {"key": key, "market": market, "db": str(path.name), "error": "не открылась"}
    try:
        info: dict[str, Any] = {"key": key, "market": market, "db": str(path.name), "exists": True}
        if _table_exists(conn, "windows"):
            row = conn.execute("SELECT MAX(start_ts), COUNT(*) FROM windows").fetchone()
            mx = row[0]
            info["last_window_start"] = _iso(mx)
            info["windows"] = int(row[1] or 0)
            info["age_h"] = round((now - float(mx)) / 3600.0, 1) if mx else None
            info["stale"] = mx is None or (now - float(mx)) > max(3.0 * window, 3600.0)
        if _table_exists(conn, "strategy_calls"):
            row = conn.execute("SELECT MAX(start_ts) FROM strategy_calls").fetchone()
            info["last_call_start"] = _iso(row[0])
        if _table_exists(conn, "forecasts"):
            row = conn.execute("SELECT MAX(start_ts) FROM forecasts WHERE outcome IN ('up','down')").fetchone()
            info["last_forecast_start"] = _iso(row[0])
        if _table_exists(conn, "alert_history"):
            row = conn.execute("SELECT MAX(start_ts) FROM alert_history").fetchone()
            info["last_alert_start"] = _iso(row[0])
        return info
    except sqlite3.Error as exc:
        return {"key": key, "market": market, "db": str(path.name), "error": str(exc)}
    finally:
        conn.close()


def _book_freshness(name: str, path: Path, now: float) -> dict[str, Any]:
    if not path.exists():
        return {"name": name, "exists": False}
    info: dict[str, Any] = {"name": name, "exists": True}
    info["db_mtime"] = _iso(path.stat().st_mtime)
    conn = _open_ro(path)
    if conn is None:
        info["error"] = "не открылась"
        return info
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "positions" in tables:
            row = conn.execute("SELECT MAX(closed_at) FROM positions WHERE status='closed'").fetchone()
            last = _parse_ts(row[0])
            info["last_closed_at"] = _iso(last) if last else None
            info["last_closed_age_h"] = round((now - last) / 3600.0, 1) if last else None
            row = conn.execute("SELECT COUNT(*) FROM positions WHERE status='open'").fetchone()
            info["open_positions"] = int(row[0] or 0)
            row = conn.execute("SELECT COUNT(*) FROM positions WHERE status='closed'").fetchone()
            info["closed_positions"] = int(row[0] or 0)
        if "config" in tables:
            cols = _columns(conn, "config")
            wanted = [c for c in ("enabled", "budget", "leader_name", "last_error", "started_at", "wallet_balance") if c in cols]
            if wanted:
                row = conn.execute(f"SELECT {', '.join(wanted)} FROM config LIMIT 1").fetchone()
                if row:
                    cfg = dict(zip(wanted, row))
                    info["config"] = cfg
                    if "enabled" in cfg and cfg["enabled"] is not None:
                        info["enabled"] = bool(cfg["enabled"])
        if "orders" in tables:
            row = conn.execute("SELECT MAX(created_at) FROM orders").fetchone()
            last = _parse_ts(row[0])
            info["last_order_at"] = _iso(last) if last else None
            info["last_order_age_h"] = round((now - last) / 3600.0, 1) if last else None
        if "events_log" in tables:
            row = conn.execute("SELECT MAX(created_at) FROM events_log").fetchone()
            last = _parse_ts(row[0])
            info["last_event_at"] = _iso(last) if last else None
            info["last_event_age_h"] = round((now - last) / 3600.0, 1) if last else None
        if "live_orders" in tables:
            row = conn.execute("SELECT MAX(placed_at) FROM live_orders").fetchone()
            last = float(row[0]) if row and row[0] else None
            info["last_order_at"] = _iso(last) if last else None
            info["last_order_age_h"] = round((now - last) / 3600.0, 1) if last else None
        return info
    except sqlite3.Error as exc:
        info["error"] = str(exc)
        return info
    finally:
        conn.close()


def freshness() -> dict[str, Any]:
    now = time.time()
    base = data_dir()
    frames: list[dict[str, Any]] = []
    for key, db, window in _BTC_FRAMES:
        frames.append(_frame_freshness(base / db, key, window, now, "btc"))
    try:
        from app.assets import ASSETS
        alt_frames = [(a.key, tuple(a.frames)) for a in ASSETS]
    except Exception:
        alt_frames = [
            ("eth", ("5m", "15m", "1h", "4h", "1d")),
            ("sol", ("5m", "15m", "1h", "4h", "1d")),
            ("xrp", ("5m", "15m", "1h", "4h", "1d")),
            ("xau", ("15m", "1h")),
        ]
    widths = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}
    for asset, asset_frames in alt_frames:
        for frame in asset_frames:
            frames.append(_frame_freshness(
                base / "assets" / asset / f"{frame}.sqlite", f"{asset}-{frame}", widths[frame], now, asset))
    stale = [f"{f['key']} ({f.get('age_h')} ч)" for f in frames if f.get("stale")]
    books = []
    for name, db in (
        ("pfair (бумага)", "pfair.sqlite"),
        ("momoney (бумага)", "momoney.sqlite"),
        ("pfair-live (реал)", "pfair_live.sqlite"),
        ("momoney-live (реал)", "momoney_live.sqlite"),
        ("live_copy (Счёт 1)", "live_copy.sqlite"),
        ("live_copy_2 (архив justdance)", "live_copy_2.sqlite"),
        ("live_copy_3 (архив fountaim, Счёт 2)", "live_copy_3.sqlite"),
        ("barrier-live (реал, Счёт 2)", "barrier_live.sqlite"),
        ("weather-live (реал, Счёт 3)", "weather_live.sqlite"),
        ("pinnacle-live (реал, Счёт 4)", "pinnacle_live.sqlite"),
        ("copytrade (бумага)", "copytrade.sqlite"),
        ("weather (бумага)", "weather.sqlite"),
        ("barrier (бумага)", "barrier.sqlite"),
        ("barrier-no40 (бумага)", "barrier_no40.sqlite"),
        ("barrier-dip40 (бумага)", "barrier_dip40.sqlite"),
        ("pinnacle (бумага)", "pinnacle_clv.sqlite"),
        ("ai-paper (бумага)", "ai_paper.sqlite"),
        ("bundle (бумага)", "bundle_arb.sqlite"),
    ):
        books.append(_book_freshness(name, base / db, now))
    overview = (os.environ.get("POLY_OVERVIEW_FRAMES") or "").strip()
    return {
        "generated_at": _now_iso(),
        "data_dir": str(base),
        "overview_frames_env": overview or "не задана (в app.main по умолчанию 1d,eth-1d,sol-1d,xrp-1d)",
        "frames": frames,
        "stale_frames": stale,
        "stale_note": (
            "Если процесс запущен без POLY_OVERVIEW_FRAMES=all, app.main обслуживает только 1d-режимы; "
            "просроченные 5m/15m/1h/4h могут не собираться по конфигурации процесса."
        ),
        "books": books,
    }


# ---------------------------------------------------------------------------
# Диагностика реальных книг и сравнение с бумагой на одних окнах
# ---------------------------------------------------------------------------

_LIVE_PAIRS = {
    "pfair-live": ("pfair_live.sqlite", "pfair.sqlite"),
    "momoney-live": ("momoney_live.sqlite", "momoney.sqlite"),
}
_LIVE_ALIASES = {
    "pfair": "pfair-live", "pfair_live": "pfair-live", "pfair-live": "pfair-live",
    "momoney": "momoney-live", "momoney_live": "momoney-live", "momoney-live": "momoney-live",
}


def _window_stats(conn: sqlite3.Connection) -> dict[tuple[int, str], dict[str, Any]]:
    """Закрытые окна книги: PnL, шары по сторонам, ноги, стопы."""
    out: dict[tuple[int, str], dict[str, Any]] = {}
    for r in conn.execute(
        "SELECT start_ts, frame, side, shares, COALESCE(pnl, 0) AS pnl, COALESCE(close_reason, '') AS reason "
        "FROM positions WHERE status = 'closed'"
    ):
        key = (int(r["start_ts"] or 0), str(r["frame"] or ""))
        slot = out.setdefault(key, {
            "pnl": 0.0, "up_shares": 0.0, "down_shares": 0.0, "legs": 0, "stops": 0,
        })
        slot["pnl"] += float(r["pnl"] or 0.0)
        slot["legs"] += 1
        side = str(r["side"] or "").lower()
        if side == "up":
            slot["up_shares"] += float(r["shares"] or 0.0)
        elif side == "down":
            slot["down_shares"] += float(r["shares"] or 0.0)
        reason = str(r["reason"] or "").lower()
        if "стоп" in reason or "stop" in reason:
            slot["stops"] += 1
    for slot in out.values():
        slot["paired"] = slot["up_shares"] > 0.01 and slot["down_shares"] > 0.01
    return out


def _paper_compare(conn_live: sqlite3.Connection, paper_path: Path) -> dict[str, Any]:
    live_windows = _window_stats(conn_live)
    if not live_windows:
        return {"note": "закрытых окон в реальной книге нет"}
    conn_paper = _open_ro(paper_path)
    if conn_paper is None:
        return {"note": f"нет бумажной базы {paper_path.name}"}
    try:
        paper_windows = _window_stats(conn_paper)
    finally:
        conn_paper.close()
    common = sorted(set(live_windows) & set(paper_windows))
    if not common:
        return {"note": "нет общих окон с бумагой", "live_windows": len(live_windows)}
    paper_pnl = sum(paper_windows[k]["pnl"] for k in common)
    live_pnl = sum(live_windows[k]["pnl"] for k in common)
    worse = sum(1 for k in common if live_windows[k]["pnl"] < paper_windows[k]["pnl"] - 1e-9)
    better = sum(1 for k in common if live_windows[k]["pnl"] > paper_windows[k]["pnl"] + 1e-9)
    by_frame: dict[str, dict[str, Any]] = {}
    for key in common:
        frame = key[1]
        slot = by_frame.setdefault(frame, {
            "n": 0, "paper_pnl": 0.0, "live_pnl": 0.0,
            "live_paired": 0, "paper_paired": 0, "live_stops": 0, "paper_stops": 0,
            "live_single_leg": 0,
        })
        slot["n"] += 1
        slot["paper_pnl"] += paper_windows[key]["pnl"]
        slot["live_pnl"] += live_windows[key]["pnl"]
        slot["live_paired"] += int(live_windows[key]["paired"])
        slot["paper_paired"] += int(paper_windows[key]["paired"])
        slot["live_stops"] += live_windows[key]["stops"]
        slot["paper_stops"] += paper_windows[key]["stops"]
        slot["live_single_leg"] += int(not live_windows[key]["paired"])
    for slot in by_frame.values():
        slot["paper_pnl"] = _r(slot["paper_pnl"], 2)
        slot["live_pnl"] = _r(slot["live_pnl"], 2)
        slot["delta_live_minus_paper"] = _r(slot["live_pnl"] - slot["paper_pnl"], 2)
    return {
        "n_common_windows": len(common),
        "paper_pnl_same_windows": _r(paper_pnl, 2),
        "live_pnl_same_windows": _r(live_pnl, 2),
        "delta_live_minus_paper": _r(live_pnl - paper_pnl, 2),
        "windows_live_worse": worse,
        "windows_live_better": better,
        "live_paired_windows": sum(1 for k in common if live_windows[k]["paired"]),
        "paper_paired_windows": sum(1 for k in common if paper_windows[k]["paired"]),
        "live_single_leg_windows": sum(1 for k in common if not live_windows[k]["paired"]),
        "live_stop_legs": sum(live_windows[k]["stops"] for k in common),
        "paper_stop_legs": sum(paper_windows[k]["stops"] for k in common),
        "by_frame": by_frame,
    }


def live_book_diagnostics(book: str) -> dict[str, Any]:
    key = _LIVE_ALIASES.get(book, book)
    if key not in _LIVE_PAIRS:
        return {"error": f"неизвестная реальная книга: {book}; доступны pfair, momoney"}
    live_db, paper_db = _LIVE_PAIRS[key]
    path = data_dir() / live_db
    conn = _open_ro(path)
    if conn is None:
        return {"book": key, "error": f"нет базы {live_db}"}
    now = time.time()
    try:
        out: dict[str, Any] = {"book": key, "generated_at": _now_iso()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "config" in tables:
            cols = _columns(conn, "config")
            wanted = [c for c in ("enabled", "budget", "started_at", "wallet_balance", "last_error") if c in cols]
            row = conn.execute(f"SELECT {', '.join(wanted)} FROM config LIMIT 1").fetchone()
            if row:
                out["config"] = {k: _r(v, 2) if isinstance(v, float) else v for k, v in zip(wanted, row)}
        if "events_log" in tables:
            out["events"] = {}
            for r in conn.execute(
                "SELECT kind, COUNT(*) AS n, MIN(created_at) AS first, MAX(created_at) AS last "
                "FROM events_log GROUP BY kind ORDER BY n DESC"
            ):
                out["events"][r["kind"]] = {"n": int(r["n"]), "first": r["first"], "last": r["last"]}
            stops = [
                {
                    "detail": str(r["detail"] or "")[:140],
                    "n": int(r["n"]),
                    "last": r["last"],
                }
                for r in conn.execute(
                    "SELECT substr(detail, 1, 140) AS detail, COUNT(*) AS n, MAX(created_at) AS last "
                    "FROM events_log WHERE kind='stop_err' GROUP BY substr(detail, 1, 140) ORDER BY n DESC LIMIT 6"
                )
            ]
            out["stop_errors"] = stops
            repairs = [
                {"at": r["created_at"], "frame": r["frame"], "start_ts": int(r["start_ts"] or 0),
                 "detail": str(r["detail"] or "")[:140]}
                for r in conn.execute(
                    "SELECT created_at, frame, start_ts, detail FROM events_log "
                    "WHERE kind='repair' ORDER BY id DESC LIMIT 5"
                )
            ]
            out["repair_events_latest"] = repairs
        if "live_orders" in tables:
            by_status = {
                f"{r['role']}:{r['status']}": int(r["n"])
                for r in conn.execute("SELECT role, status, COUNT(*) AS n FROM live_orders GROUP BY role, status")
            }
            out["orders_by_status"] = by_status
            filled = sum(n for k, n in by_status.items() if k.endswith(":filled"))
            cancelled = sum(n for k, n in by_status.items() if k.endswith(":cancelled"))
            total = filled + cancelled
            out["fill_rate"] = round(filled / total, 3) if total else None
            out["cancel_reasons_top"] = [
                {"reason": str(r["reason"] or "")[:90], "n": int(r["n"])}
                for r in conn.execute(
                    "SELECT reason, COUNT(*) AS n FROM live_orders WHERE status != 'filled' "
                    "GROUP BY reason ORDER BY n DESC LIMIT 10"
                )
            ]
            row = conn.execute("SELECT MAX(placed_at) FROM live_orders").fetchone()
            last = float(row[0]) if row and row[0] else None
            out["last_order_at"] = _iso(last) if last else None
            out["last_order_age_h"] = round((now - last) / 3600.0, 1) if last else None
            out["ping_cancel_orders"] = int(conn.execute(
                "SELECT COUNT(*) FROM live_orders WHERE reason LIKE '%пинг%'").fetchone()[0] or 0)
            dups = [
                {
                    "frame": r["frame"], "start_ts": int(r["start_ts"] or 0), "side": r["side"],
                    "role": r["role"], "orders": int(r["n"]),
                    "filled_shares": _r(float(r["fs"] or 0.0), 2),
                    "prices": r["px"],
                }
                for r in conn.execute(
                    "SELECT frame, start_ts, token_id, side, role, COUNT(*) AS n, "
                    "SUM(filled_shares) AS fs, GROUP_CONCAT(ROUND(limit_px, 2)) AS px "
                    "FROM live_orders WHERE filled_shares > 0 OR status='filled' "
                    "GROUP BY frame, start_ts, token_id, side, role HAVING COUNT(*) > 1 "
                    "ORDER BY start_ts DESC LIMIT 10"
                )
            ]
            out["duplicate_filled_orders"] = dups
            out["overfilled_orders"] = int(conn.execute(
                "SELECT COUNT(*) FROM live_orders WHERE filled_shares > shares + 0.05").fetchone()[0] or 0)
            row = conn.execute(
                "SELECT MIN(start_ts), MAX(start_ts) FROM live_orders WHERE filled_shares > 0"
            ).fetchone()
            out["filled_window_range"] = {"first": _iso(row[0]), "last": _iso(row[1])}
        if "clob_fills" in tables and "live_orders" in tables:
            out["fill_sum_over_order"] = [
                {
                    "order_id": str(r["order_id"])[:20] + "…", "frame": r["frame"], "role": r["role"],
                    "ordered": _r(float(r["shares"] or 0.0), 2), "filled_sum": _r(float(r["fs"] or 0.0), 2),
                    "fill_keys": int(r["nk"]),
                }
                for r in conn.execute(
                    "SELECT lo.order_id, lo.frame, lo.role, lo.shares, SUM(cf.shares) AS fs, COUNT(*) AS nk "
                    "FROM live_orders lo JOIN clob_fills cf ON cf.order_id = lo.order_id "
                    "GROUP BY lo.order_id HAVING SUM(cf.shares) > lo.shares + 0.05 LIMIT 10"
                )
            ] if "frame" in _columns(conn, "live_orders") else []
        if "positions" in tables:
            closed = _window_stats(conn)
            out["closed_windows"] = len(closed)
            out["closed_pnl"] = _r(sum(w["pnl"] for w in closed.values()), 2)
            out["paired_windows"] = sum(1 for w in closed.values() if w["paired"])
            out["single_leg_windows"] = sum(1 for w in closed.values() if not w["paired"])
            out["stop_legs"] = sum(w["stops"] for w in closed.values())
            by_frame: dict[str, dict[str, Any]] = {}
            for (_, frame), w in closed.items():
                slot = by_frame.setdefault(frame, {"windows": 0, "pnl": 0.0, "paired": 0, "single_leg": 0, "stops": 0})
                slot["windows"] += 1
                slot["pnl"] += w["pnl"]
                slot["paired"] += int(w["paired"])
                slot["single_leg"] += int(not w["paired"])
                slot["stops"] += w["stops"]
            for slot in by_frame.values():
                slot["pnl"] = _r(slot["pnl"], 2)
            out["by_frame"] = by_frame
            open_rows = list(conn.execute(
                "SELECT frame, start_ts, side, role, shares, stake FROM positions WHERE status='open'"
            ))
            out["open_positions"] = len(open_rows)
            if open_rows:
                out["open_sample"] = [
                    {"frame": r["frame"], "start_ts": int(r["start_ts"] or 0), "side": r["side"],
                     "role": r["role"], "shares": _r(float(r["shares"] or 0.0), 2), "stake": _r(float(r["stake"] or 0.0), 2)}
                    for r in open_rows[:10]
                ]
            small = [
                {"frame": r["frame"], "side": r["side"], "role": r["role"],
                 "shares": _r(float(r["shares"] or 0.0), 3), "stake": _r(float(r["stake"] or 0.0), 3)}
                for r in conn.execute(
                    "SELECT frame, side, role, shares, stake FROM positions "
                    "WHERE shares < 4.99 ORDER BY stake LIMIT 8"
                )
            ]
            out["small_positions"] = small
            out["paper_compare_same_windows"] = _paper_compare(conn, data_dir() / paper_db)
        out["notes"] = [
            "«снят биржей / истёк» чаще означает наше собственное снятие (перестановка, токсичный импульс, просадка p_fair), это не диагноз пинга или биржи.",
            "Высокий пинг — отдельная причина отмены; без отмен по пингу им нельзя объяснять расхождение с бумагой.",
            "Бумага и реал — разные книги; сравнивать только на одних окнах и не складывать их ROI.",
            "USDC общего кошелька — не PnL книги p_fair/momoney.",
        ]
        return out
    except sqlite3.Error as exc:
        return {"book": key, "error": f"ошибка чтения: {exc}"}
    finally:
        conn.close()


def live_problems(book: str = "all") -> dict[str, Any]:
    if book == "all":
        return {"generated_at": _now_iso(), "books": [live_book_diagnostics(k) for k in _LIVE_PAIRS]}
    return {"generated_at": _now_iso(), "books": [live_book_diagnostics(book)]}


# ---------------------------------------------------------------------------
# Журнал стратегий: 2/3 подбор, 1/3 проверка по времени окон, n>=30 и roi_lo>0
# ---------------------------------------------------------------------------

_JOURNAL_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_JOURNAL_TTL = 300.0

_TREND_COLUMNS = (
    ("1 ч", "trend_1h"),
    ("4 ч", "trend_4h"),
    ("24 ч", "trend_24h"),
    ("3 д", "trend_3d"),
    ("7 д", "trend_7d"),
)


def _q(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _trend_ok_case() -> str:
    branches = []
    for horizon, col in _TREND_COLUMNS:
        h = _q(horizon)
        up_col = f"{col} = 'рост'"
        dn_col = f"{col} = 'падение'"
        branches.append(f"WHEN {_q(horizon + '|up')} THEN ({up_col})")
        branches.append(f"WHEN {_q(horizon + '|down')} THEN ({dn_col})")
        branches.append(f"WHEN {_q(horizon + '|with')} THEN (({up_col} AND side='up') OR ({dn_col} AND side='down'))")
        branches.append(f"WHEN {_q(horizon + '|against')} THEN (({up_col} AND side='down') OR ({dn_col} AND side='up'))")
    return "CASE trend_key " + " ".join(branches) + " ELSE 0 END"


def _journal_db_spec(tf_key: str) -> tuple[Path, str, str]:
    if tf_key in ("5m", "15m", "1h", "4h", "1d"):
        name = "polyhistory.sqlite" if tf_key == "5m" else f"polyhistory-{tf_key}.sqlite"
        return data_dir() / name, tf_key, {"5m": "5 минут", "15m": "15 минут", "1h": "1 час", "4h": "4 часа", "1d": "1 день"}[tf_key]
    if "-" in tf_key:
        asset, frame = tf_key.split("-", 1)
        return data_dir() / "assets" / asset / f"{frame}.sqlite", tf_key, f"{asset.upper()}, {frame}"
    raise ValueError(f"неизвестный рынок журнала: {tf_key}")


def _wilson(wins: int, n: int) -> tuple[float, float]:
    z = 1.96
    p = wins / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return centre - half, centre + half


def _stats_from_agg(n: int, wins: int, total: float, total_sq: float) -> dict[str, Any]:
    if not n:
        return {"n": 0}
    mean = total / n
    if n > 1:
        var = (total_sq - n * mean * mean) / (n - 1)
        sd = math.sqrt(max(0.0, var))
        half = 1.96 * sd / math.sqrt(n)
    else:
        sd = 0.0
        half = float("inf")
    lo, hi = _wilson(int(wins or 0), n)
    return {
        "n": n, "wins": int(wins or 0), "win_rate": wins / n if n else None,
        "win_lo": lo, "win_hi": hi,
        "roi": mean, "roi_lo": mean - half, "roi_hi": mean + half, "roi_sd": sd,
    }


def _lo(stats: dict[str, Any]) -> float | None:
    lo = stats.get("roi_lo")
    if lo is None or isinstance(lo, float) and math.isinf(lo):
        return None
    return lo


def _brief_stats(stats: dict[str, Any]) -> dict[str, Any]:
    keys = ("n", "wins", "win_rate", "roi", "roi_lo", "roi_hi")
    return {k: _r(stats.get(k), 4) for k in keys if k in stats}


def _forecast_summary(conn: sqlite3.Connection) -> dict[str, Any]:
    if not _table_exists(conn, "forecasts"):
        return {}
    cols = _columns(conn, "forecasts")
    wanted = [c for c in ("p_system", "p_model", "p_market", "p_history", "p_fair") if c in cols]
    if not wanted:
        return {}
    rows = conn.execute(
        f"SELECT {', '.join(wanted)}, outcome FROM forecasts WHERE outcome IN ('up', 'down')"
    ).fetchall()

    def pred(p):
        if p is None or p == 0.5:
            return None
        try:
            return "up" if float(p) > 0.5 else "down"
        except (TypeError, ValueError):
            return None

    out: dict[str, Any] = {"n_forecasts": len(rows)}
    for col in wanted:
        key = col[2:]
        pairs = []
        edge_vals = []
        for r in rows:
            p = r[col]
            if p is None or not isinstance(p, (int, float)) or isinstance(p, bool) or not math.isfinite(float(p)):
                continue
            side = pred(p)
            outcome = r["outcome"]
            if side is None or outcome not in ("up", "down"):
                continue
            pairs.append((side == outcome, float(p), outcome))
            price = r["p_market"] if "p_market" in wanted else None
            if price is None or not isinstance(price, (int, float)) or not 0 < float(price) < 1:
                continue
            if key == "system" and max(float(p), 1.0 - float(p)) < 0.55:
                continue
            cost = float(price) if side == "up" else 1.0 - float(price)
            edge_vals.append((1.0 if side == outcome else 0.0) - cost)
        n = len(pairs)
        wins = sum(1 for hit, _, _ in pairs if hit)
        lo, hi = _wilson(wins, n) if n else (None, None)
        z = ((wins - n / 2) / math.sqrt(n / 4)) if n else None
        out[key] = {
            "n": n,
            "hits": wins,
            "rate": _r(wins / n, 4) if n else None,
            "lo": _r(lo, 4),
            "hi": _r(hi, 4),
            "z": _r(z, 2),
            "significant": bool(n and (lo > 0.5 or hi < 0.5)),
            "edge_n": len(edge_vals),
            "edge_per_share": _r(sum(edge_vals) / len(edge_vals), 4) if edge_vals else None,
        }
    return out


def _journal_one(tf_key: str) -> dict[str, Any]:
    path, key, label = _journal_db_spec(tf_key)
    if not path.exists():
        return {"market": key, "label": label, "error": f"нет базы {path.name}"}
    cache_key = f"{path}|{path.stat().st_mtime_ns}|{key}"
    cached = _JOURNAL_CACHE.get(cache_key)
    if cached and time.time() - cached[0] < _JOURNAL_TTL:
        return cached[1]
    conn = _open_ro(path)
    if conn is None:
        return {"market": key, "label": label, "error": "база не открылась"}
    try:
        if not _table_exists(conn, "strategy_calls"):
            return {"market": key, "label": label, "error": "нет таблицы strategy_calls"}
        from app import strategies

        base_where = (
            "outcome IN ('up', 'down') AND ret IS NOT NULL AND ask > 0 AND ask < 1 "
            f"AND (trend_key IS NULL OR trend_key = '' OR ({_trend_ok_case()}))"
        )
        starts = [int(r[0]) for r in conn.execute(
            f"SELECT DISTINCT start_ts FROM strategy_calls WHERE {base_where} ORDER BY start_ts"
        )]
        cut = starts[int(len(starts) * 2 / 3)] if len(starts) >= 3 else None
        if cut is None:
            phase_sql = "0"
            params: tuple = ()
        else:
            phase_sql = "CASE WHEN start_ts < ? THEN 0 ELSE 1 END"
            params = (cut,)
        agg_rows = conn.execute(
            f"""SELECT method, entry, rule_key, COALESCE(trend_key, '') AS tkey,
                       {phase_sql} AS phase,
                       COUNT(*) AS n, SUM(won) AS wins, SUM(ret) AS sum_ret, SUM(ret * ret) AS sum_sq
                FROM strategy_calls WHERE {base_where}
                GROUP BY method, entry, rule_key, COALESCE(trend_key, ''), phase""",
            params,
        ).fetchall()
        groups: dict[tuple, dict[str, list[float]]] = {}
        for r in agg_rows:
            gkey = (str(r["method"]), int(r["entry"]), str(r["rule_key"]), str(r["tkey"]))
            slot = groups.setdefault(gkey, {"train": [0, 0, 0.0, 0.0], "test": [0, 0, 0.0, 0.0]})
            bucket = slot["train"] if int(r["phase"]) == 0 else slot["test"]
            bucket[0] += int(r["n"] or 0)
            bucket[1] += int(r["wins"] or 0)
            bucket[2] += float(r["sum_ret"] or 0.0)
            bucket[3] += float(r["sum_sq"] or 0.0)
        ranked = []
        for (method, entry, rule_key, tkey), phases in groups.items():
            train = _stats_from_agg(*phases["train"])
            test = _stats_from_agg(*phases["test"])
            trend = strategies.trend_from_key(tkey)
            rule = strategies.rule_from_key(rule_key)
            ranked.append({
                "method": method, "entry": entry, "rule_key": rule_key, "trend_key": tkey,
                "label": strategies.label(method, entry, rule, trend),
                "train": train, "test": test,
                "verified": False,
            })
        eligible = [
            c for c in ranked
            if c["train"].get("n", 0) >= strategies.MIN_BETS and _lo(c["train"]) is not None
        ]
        eligible.sort(key=lambda c: strategies.stability_rank(c["train"]), reverse=True)
        best = eligible[0] if eligible else None
        if best and best["test"].get("n", 0) >= strategies.MIN_BETS and (_lo(best["test"]) or 0) > 0:
            best["verified"] = True

        def brief(c: dict[str, Any]) -> dict[str, Any]:
            return {
                "label": c["label"], "method": c["method"], "entry": c["entry"],
                "rule_key": c["rule_key"], "trend_key": c["trend_key"],
                "train": _brief_stats(c["train"]), "test": _brief_stats(c["test"]),
                "verified": bool(c["verified"]),
            }

        top_fit = [brief(c) for c in eligible[:5]]
        best_out = brief(best) if best else None
        test_only = [
            c for c in ranked
            if c["test"].get("n", 0) >= strategies.MIN_BETS and (_lo(c["test"]) or 0) > 0
        ]
        test_only.sort(key=lambda c: c["test"].get("roi") or 0, reverse=True)
        best_key = (best["method"], best["entry"], best["rule_key"], best["trend_key"]) if best else None
        test_only_winners = [
            brief(c) for c in test_only
            if (c["method"], c["entry"], c["rule_key"], c["trend_key"]) != best_key
        ][:5]

        trend_tests = []
        bases = {
            (c["method"], c["entry"], c["rule_key"]): c
            for c in ranked if not c["trend_key"]
        }
        for c in ranked:
            tkey = c["trend_key"]
            if not tkey:
                continue
            mode = tkey.partition("|")[2]
            if mode not in ("up", "down", "with", "against"):
                continue
            base = bases.get((c["method"], c["entry"], c["rule_key"]))
            if not base:
                continue
            tr_f, tr_b = c["train"], base["train"]
            lo_f, lo_b = _lo(tr_f), _lo(tr_b)
            if (tr_f.get("n", 0) < strategies.MIN_BETS or tr_b.get("n", 0) < strategies.MIN_BETS
                    or lo_f is None or lo_b is None
                    or not (lo_f > lo_b and (tr_f.get("roi") or 0) > (tr_b.get("roi") or 0))):
                continue
            te_f, te_b = c["test"], base["test"]
            lo_tf, lo_tb = _lo(te_f), _lo(te_b)
            if (te_f.get("n", 0) < strategies.MIN_BETS or te_b.get("n", 0) < strategies.MIN_BETS
                    or lo_tf is None or lo_tb is None):
                continue
            if te_f["n"] < te_b["n"] and abs((te_f.get("roi") or 0) - (te_b.get("roi") or 0)) <= 1e-9:
                continue
            if not (lo_tf > lo_tb and (te_f.get("roi") or 0) > (te_b.get("roi") or 0)):
                continue
            trend_tests.append({
                "mode": mode, "label": c["label"], "base_label": base["label"],
                "n": te_f["n"], "filter_roi": _r(te_f.get("roi"), 4),
                "base_roi": _r(te_b.get("roi"), 4), "delta": _r(lo_tf - lo_tb, 4),
            })
        trend_tests.sort(key=lambda x: x["delta"] or 0, reverse=True)

        notes = []
        if len(starts) < 3:
            notes.append("окон меньше 3: отсечка подбор/проверка невозможна")
        elif not eligible:
            notes.append("нет связки с n>=30 на подборе")
        if test_only_winners:
            notes.append("связки с roi_lo>0 только на проверке — не являются подтверждёнными")
        result = {
            "market": key, "label": label,
            "generated_at": _now_iso(),
            "windows": len(starts),
            "train_windows": sum(1 for s in starts if cut is not None and s < cut),
            "test_windows": sum(1 for s in starts if cut is not None and s >= cut),
            "split_at": _iso(cut) if cut else None,
            "calls_valid": int(sum((r["n"] or 0) for r in agg_rows)),
            "min_bets": strategies.MIN_BETS,
            "best": best_out,
            "verified": bool(best and best["verified"]),
            "top_fit": top_fit,
            "test_only_winners": test_only_winners,
            "trend_tests": trend_tests[:5],
            "forecasts": _forecast_summary(conn),
            "notes": notes,
        }
        _JOURNAL_CACHE[cache_key] = (time.time(), result)
        return result
    except sqlite3.Error as exc:
        return {"market": key, "label": label, "error": f"ошибка чтения: {exc}"}
    finally:
        conn.close()


def _market_keys(market: str) -> list[str]:
    m = (market or "1d").strip().lower()
    if m in ("btc", "btc-all"):
        return ["5m", "15m", "1h", "4h", "1d"]
    if m in ("eth", "sol", "xrp"):
        return [f"{m}-{f}" for f in ("5m", "15m", "1h", "4h", "1d")]
    if m == "xau":
        return ["xau-15m", "xau-1h"]
    if m == "all":
        return ["5m", "15m", "1h", "4h", "1d", *(
            f"{a}-{f}" for a in ("eth", "sol", "xrp") for f in ("5m", "15m", "1h", "4h", "1d")
        ), "xau-15m", "xau-1h"]
    return [m]


def journal_analysis(market: str = "1d") -> dict[str, Any]:
    keys = _market_keys(market)
    out = []
    for key in keys:
        try:
            out.append(_journal_one(key))
        except ValueError as exc:
            out.append({"market": key, "error": str(exc)})
    return {"generated_at": _now_iso(), "min_bets": 30, "markets": out}


# ---------------------------------------------------------------------------
# Вскрытие убытков
# ---------------------------------------------------------------------------

def loss_autopsy(strategy: str, days: float | None = None, limit: int = 5) -> dict[str, Any]:
    spec = STRATEGIES.get(strategy)
    if not spec:
        return {"error": f"неизвестная стратегия; доступны: {', '.join(STRATEGIES)}"}
    conn = _open_ro(data_dir() / spec["db"])
    if conn is None:
        return {"strategy": strategy, "error": f"нет базы {spec['db']}"}
    try:
        cols = _columns(conn, spec["table"])
        dims = [d for d in spec["dims"] if d in cols]
        extra = [c for c in ("title", "slug", "start_ts") if c in cols]
        sel = ", ".join(dims + ["COALESCE(pnl, 0) AS pnl", "stake",
                                f"{spec['closed']} AS closed_at"] + extra)
        rows = conn.execute(
            f"SELECT {sel} FROM {spec['table']} WHERE status = 'closed'"
        ).fetchall()
        cutoff = time.time() - days * 86400.0 if days else 0.0
        rows = [r for r in rows if (_parse_ts(r["closed_at"]) or 0.0) >= cutoff]

        def group(dim: str) -> list[dict[str, Any]]:
            agg: dict[str, dict[str, Any]] = defaultdict(
                lambda: {"n": 0, "pnl": 0.0, "wins": 0, "gp": 0.0, "gl": 0.0, "stake": 0.0})
            for r in rows:
                g = agg[str(r[dim])]
                p = float(r["pnl"] or 0.0)
                g["n"] += 1
                g["pnl"] += p
                g["wins"] += int(p > 0)
                g["gp"] += max(p, 0.0)
                g["gl"] += max(-p, 0.0)
                g["stake"] += float(r["stake"] or 0.0)
            items = []
            for name, g in sorted(agg.items(), key=lambda kv: kv[1]["pnl"])[:limit]:
                items.append({
                    "value": name, "n": g["n"], "pnl": _r(g["pnl"], 2),
                    "winrate": _r(g["wins"] / g["n"] * 100.0, 1) if g["n"] else None,
                    "pf": _r(g["gp"] / g["gl"], 2) if g["gl"] > 0 else None,
                })
            return items

        out: dict[str, Any] = {
            "strategy": strategy, "title": spec["title"],
            "scope": f"последние {days:g} дн." if days else "всё время",
            "rows": len(rows), "pnl_rows": _r(sum(float(r["pnl"] or 0.0) for r in rows), 2),
            "note": "строки — позиции (ноги); N и вердикт аудита для оконных книг считаются по окнам",
            "worst_by": {d: group(d) for d in dims},
        }
        extra_cols = [c for c in ("title", "slug") if c in cols]
        if extra_cols:
            worst = sorted(rows, key=lambda r: float(r["pnl"] or 0.0))[:limit]
            out["top_losses"] = [
                {"pnl": _r(float(r["pnl"] or 0.0), 2), "stake": _r(float(r["stake"] or 0.0), 2),
                 "closed_at": r["closed_at"],
                 "label": next((str(r[c]) for c in extra_cols if r[c]), "")[:80]}
                for r in worst
            ]
        return out
    except sqlite3.Error as exc:
        return {"strategy": strategy, "error": f"ошибка чтения: {exc}"}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Аудит копирования (живые счета и бумажная корзина)
# ---------------------------------------------------------------------------

FILLED_DECISIONS = {"opened", "added", "closed", "partial_closed"}


def copy_audit(days: float | None = None) -> dict[str, Any]:
    now = time.time()
    cutoff = now - days * 86400.0 if days else 0.0
    cutoff_iso = datetime.fromtimestamp(cutoff, timezone.utc).isoformat() if cutoff else "1970-01-01T00:00:00+00:00"
    base = data_dir()
    live_accounts = []
    for db, account in (("live_copy.sqlite", "Счёт 1 (wangyou1288 + fountaim)"), ("live_copy_2.sqlite", "Счёт 3 (архив justdance)"), ("live_copy_3.sqlite", "Счёт 2 (архив fountaim)")):
        conn = _open_ro(base / db)
        if conn is None:
            live_accounts.append({"db": db, "error": "нет базы"})
            continue
        try:
            out: dict[str, Any] = {"db": db, "account": account}
            if _table_exists(conn, "config"):
                row = conn.execute("SELECT enabled, budget, leader_name, last_error FROM config LIMIT 1").fetchone()
                if row:
                    out["config"] = {"enabled": bool(row["enabled"]), "budget": _r(float(row["budget"] or 0), 2),
                                     "leader_name": row["leader_name"], "last_error": row["last_error"]}
            if _table_exists(conn, "orders"):
                cols = _columns(conn, "orders")
                if "decision" in cols:
                    decisions = {
                        str(r["decision"] or ""): int(r["n"])
                        for r in conn.execute(
                            "SELECT decision, COUNT(*) AS n FROM orders WHERE created_at >= ? GROUP BY decision",
                            (cutoff_iso,))
                    }
                    out["decisions"] = decisions
                    filled = sum(v for k, v in decisions.items() if k.lower() in FILLED_DECISIONS | {"filled"})
                    total = sum(decisions.values())
                    out["fill_rate_of_logged"] = _r(filled / total, 3) if total else None
                    out["reasons_top"] = [
                        {"reason": str(r["reason"] or "")[:100], "n": int(r["n"])}
                        for r in conn.execute(
                            "SELECT reason, COUNT(*) AS n FROM orders WHERE created_at >= ? "
                            "AND decision NOT IN ('filled', 'opened') GROUP BY reason ORDER BY n DESC LIMIT 6",
                            (cutoff_iso,))
                    ]
                row = conn.execute("SELECT MAX(created_at) FROM orders").fetchone()
                last = _parse_ts(row[0])
                out["last_order_at"] = _iso(last) if last else None
            if _table_exists(conn, "positions"):
                row = conn.execute(
                    "SELECT COUNT(*) AS n, COALESCE(SUM(pnl), 0) AS pnl, COUNT(DISTINCT closed_at) AS c "
                    "FROM positions WHERE status='closed' AND closed_at >= ?", (cutoff_iso,)
                ).fetchone()
                row2 = conn.execute("SELECT COUNT(*) FROM positions WHERE status='open'").fetchone()
                out["closed"] = {"n": int(row["n"] or 0), "pnl": _r(float(row["pnl"] or 0.0), 2)}
                out["open"] = int(row2[0] or 0)
                if "leader_name" in _columns(conn, "positions"):
                    out["closed"]["reasons_top"] = [
                        {"reason": str(r["close_reason"] or "")[:80], "n": int(r["n"])}
                        for r in conn.execute(
                            "SELECT close_reason, COUNT(*) AS n FROM positions WHERE status='closed' "
                            "AND closed_at >= ? GROUP BY close_reason ORDER BY n DESC LIMIT 5", (cutoff_iso,))
                    ]
            live_accounts.append(out)
        except sqlite3.Error as exc:
            live_accounts.append({"db": db, "error": str(exc)})
        finally:
            conn.close()

    paper: dict[str, Any] = {}
    conn = _open_ro(base / "copytrade.sqlite")
    if conn is None:
        paper = {"error": "нет copytrade.sqlite"}
    else:
        try:
            leaders = {}
            if _table_exists(conn, "leaders"):
                for r in conn.execute("SELECT wallet, user_name, budget FROM leaders"):
                    leaders[str(r["wallet"])] = {"name": r["user_name"] or str(r["wallet"])[:10],
                                                 "budget": _r(float(r["budget"] or 0), 2)}
            if _table_exists(conn, "positions"):
                pos = {}
                for r in conn.execute(
                    "SELECT leader_wallet, COUNT(*) AS n, COALESCE(SUM(pnl), 0) AS pnl, "
                    "SUM(CASE WHEN pnl > 0 THEN pnl ELSE 0 END) AS gp, "
                    "SUM(CASE WHEN pnl < 0 THEN -pnl ELSE 0 END) AS gl, "
                    "SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) AS wins "
                    "FROM positions WHERE status='closed' AND closed_at >= ? GROUP BY leader_wallet",
                    (cutoff_iso,),
                ):
                    w = str(r["leader_wallet"] or "").lower()
                    name = leaders.get(w, {}).get("name") or (r["leader_wallet"] or "")[:10]
                    pos[name] = {
                        "closed": int(r["n"] or 0), "pnl": _r(float(r["pnl"] or 0.0), 2),
                        "pf": _r(float(r["gp"] or 0) / float(r["gl"]), 2) if float(r["gl"] or 0) > 0 else None,
                        "winrate": _r(int(r["wins"] or 0) / int(r["n"] or 1) * 100.0, 1),
                    }
                for r in conn.execute(
                    "SELECT leader_wallet, COUNT(*) AS n FROM positions WHERE status='open' GROUP BY leader_wallet"
                ):
                    w = str(r["leader_wallet"] or "").lower()
                    name = leaders.get(w, {}).get("name") or (r["leader_wallet"] or "")[:10]
                    pos.setdefault(name, {})["open"] = int(r["n"] or 0)
            if _table_exists(conn, "signals"):
                sig = {}
                for r in conn.execute(
                    "SELECT COALESCE(leader_name, '') AS name, decision, COUNT(*) AS n "
                    "FROM signals WHERE created_at >= ? GROUP BY leader_name, decision",
                    (cutoff_iso,),
                ):
                    slot = sig.setdefault(str(r["name"] or ""), {"total": 0, "filled": 0})
                    n = int(r["n"] or 0)
                    slot["total"] += n
                    if str(r["decision"] or "").lower() in FILLED_DECISIONS:
                        slot["filled"] += n
                for name, s in sig.items():
                    pos.setdefault(name, {})["signals"] = s["total"]
                    pos[name]["signals_filled"] = s["filled"]
                    pos[name]["fill_pct"] = _r(s["filled"] / s["total"] * 100.0, 1) if s["total"] else None
                reasons = [
                    {"reason": str(r["reason"] or "")[:80], "n": int(r["n"])}
                    for r in conn.execute(
                        "SELECT reason, COUNT(*) AS n FROM signals WHERE created_at >= ? "
                        "AND lower(COALESCE(decision,'')) NOT IN ('opened','added','closed','partial_closed') "
                        "GROUP BY reason ORDER BY n DESC LIMIT 8", (cutoff_iso,))
                ]
            else:
                reasons = []
            ordered = sorted(pos.items(), key=lambda kv: kv[1].get("pnl", 0.0))
            paper = {
                "total_leaders": len(leaders),
                "worst_leaders": [{"leader": k, **v} for k, v in ordered[:5]],
                "best_leaders": [{"leader": k, **v} for k, v in ordered[::-1][:5]],
                "skip_reasons_top": reasons,
            }
        except sqlite3.Error as exc:
            paper = {"error": str(exc)}
        finally:
            conn.close()
    return {
        "generated_at": _now_iso(),
        "scope": f"последние {days:g} дн." if days else "всё время",
        "live_accounts": live_accounts,
        "paper_copy": paper,
        "note": "Счета live_copy не смешиваются; бумажная корзина и реальные счета — разные базы.",
    }


# ---------------------------------------------------------------------------
# Документы и файлы проекта (только чтение)
# ---------------------------------------------------------------------------

ALLOWED_DOCS = {
    "rules.md", "README.md", "BACKLOG.md",
    "docs/analytics_workflow.md", "docs/experiments.md", "docs/for_real_maker_pfair.md",
}

_READ_BLOCK_DIRS = {".git", "data", "backups", "__pycache__", ".venv", "venv", "node_modules"}
_READ_BLOCK_SUFFIXES = {".sqlite", ".sqlite-wal", ".sqlite-shm", ".pyc", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".zip", ".gz", ".tgz", ".pem", ".key"}


def _is_blocked_file(path: Path, base: Path) -> str | None:
    try:
        rel = path.resolve().relative_to(base.resolve())
    except ValueError:
        return "путь вне проекта"
    parts = rel.parts
    if not parts:
        return "пустой путь"
    name = parts[-1].lower()
    if name == ".env" or (name.startswith(".env.") and name != ".env.example"):
        return "доступ к .env запрещён"
    if any(part in _READ_BLOCK_DIRS for part in parts[:-1]) or parts[0] in _READ_BLOCK_DIRS:
        return "файл в защищённой папке"
    if path.suffix.lower() in _READ_BLOCK_SUFFIXES:
        return "бинарный или защищённый файл"
    return None


def read_doc(name: str, start: int | None = None, limit: int | None = None) -> dict[str, Any]:
    """Прочитать любой текстовый файл проекта (код, docs, правила) или его часть.

    start — с какого символа (0), limit — сколько символов (по умолчанию 20000, максимум 60000).
    .env, data/, .git/ и бинарные файлы закрыты.
    """
    raw = str(name or "").strip().replace("\\", "/").lstrip("/")
    base = work_dir()
    if not raw:
        return {"error": "нужно имя файла относительно корня проекта", "docs": sorted(ALLOWED_DOCS)}
    if raw.startswith("../") or "/../" in raw:
        return {"error": "путь вне проекта"}
    path = (base / raw).resolve()
    try:
        path.relative_to(base.resolve())
    except ValueError:
        return {"error": "путь вне проекта"}
    blocked = _is_blocked_file(path, base)
    if blocked:
        return {"error": blocked, "path": raw}
    if not path.is_file():
        return {
            "error": f"файл не найден: {raw} (корень {base}). Не выдумывай настройки — проверь путь через run_command (find/grep).",
            "docs": sorted(ALLOWED_DOCS),
        }
    try:
        data = path.read_bytes()
    except OSError as exc:
        return {"error": f"не прочитался: {exc}"}
    if b"\x00" in data[:4096]:
        return {"error": "похоже на бинарный файл", "path": raw}
    text = data.decode("utf-8", errors="replace")
    try:
        offset = max(0, int(start or 0))
    except (TypeError, ValueError):
        offset = 0
    try:
        cap = max(1000, min(60000, int(limit or 20000)))
    except (TypeError, ValueError):
        cap = 20000
    end = min(len(text), offset + cap)
    return {
        "name": raw,
        "characters": len(text),
        "lines": text.count("\n") + 1,
        "start": offset,
        "end": end,
        "truncated": end < len(text),
        "text": text[offset:end],
        "hint": ("продолжение — read_doc с start=%d" % end) if end < len(text) else "файл прочитан целиком",
    }


# ---------------------------------------------------------------------------
# Консоль и правки с подтверждением пользователя
# ---------------------------------------------------------------------------

_FORBIDDEN_PATH_RE = re.compile(
    r"(?<![\w.-])(?:/opt/poly/|/app/)?\.env(?!\.example)(?![\w.-])"
    r"|/root/\.ssh|/etc/shadow|/proc/[^/\s]+/environ|id_rsa|id_ed25519",
    re.I,
)
_SECRET_KEY_RE = re.compile(r"(KEY|TOKEN|SECRET|PASS|PRIVATE|AUTH|OPENROUTER|COOKIE)", re.I)
_SECRET_VALUE_RE = re.compile(
    r"sk-[A-Za-z0-9_\-]{12,}|\b\d{8,12}:[A-Za-z0-9_\-]{25,}\b|0x[a-fA-F0-9]{64}\b"
)
_EDIT_BLOCK_SUFFIXES = {".sqlite", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal", ".pyc", ".png", ".jpg", ".jpeg", ".gif", ".zip", ".gz", ".tgz"}

_READ_ONLY_CMDS = {
    "ls", "cat", "head", "tail", "wc", "grep", "egrep", "fgrep", "find", "stat", "du", "df",
    "pwd", "echo", "which", "file", "sha256sum", "md5sum", "ps", "uptime", "free", "cd",
}
_GIT_READ = {"status", "log", "diff", "show", "blame", "rev-parse", "describe", "shortlog", "ls-files", "grep"}
_DOCKER_READ = {"ps", "logs", "inspect", "images", "port", "version", "info"}
_SYSTEMCTL_READ = {"status", "is-active", "is-enabled", "list-units", "show"}


def _secret_values() -> list[str]:
    """Значения секретов из окружения и .env — для маскировки в выводе команд."""
    values: list[str] = []
    for key, value in os.environ.items():
        if _SECRET_KEY_RE.search(key) and value and len(value) >= 6:
            values.append(value.strip())
    env_path = work_dir() / ".env"
    if env_path.is_file():
        try:
            for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                value = value.strip().strip('"').strip("'")
                if _SECRET_KEY_RE.search(key) and value and len(value) >= 6:
                    values.append(value)
        except OSError:
            pass
    return sorted(set(values), key=len, reverse=True)


def _redact_output(text: str) -> str:
    out = str(text or "")
    for secret in _secret_values():
        if secret and secret in out:
            out = out.replace(secret, "***")
    return _SECRET_VALUE_RE.sub("***", out)


def _truncate_output(text: str, limit: int = 16000) -> str:
    if len(text) <= limit:
        return text
    half = limit // 2
    return text[:half] + f"\n…[обрезано, всего {len(text)} символов]…\n" + text[-half:]


def _simple_auto_command(segment: str) -> tuple[bool, str]:
    try:
        tokens = shlex.split(segment)
    except ValueError:
        return False, "не удалось разобрать команду"
    if not tokens:
        return False, "пустой сегмент"
    head = Path(tokens[0]).name
    args = tokens[1:]
    if head == "cd":
        # cd с перенаправлением или в subshell — не «простая читающая», обрабатывается выше.
        return True, "переход в папку"
    if head in _READ_ONLY_CMDS:
        if head == "echo" and len(args) > 0:
            # echo без перенаправления безопасен, но позволяет наглядно проверить вывод
            return True, "вывод строки"
        if head == "find" and any(
            a in {"-delete", "-exec", "-execdir", "-ok", "-okdir", "-fprint", "-fprint0", "-fprintf", "-fls"}
            or a.startswith("-exec") for a in args
        ):
            return False, "find с изменяющим действием"
        return True, "читающая команда"
    if head == "git":
        if not args:
            return False, "git без подкоманды"
        sub = args[0]
        if sub in _GIT_READ:
            return True, "читающая команда git"
        if sub == "branch":
            rest = args[1:]
            if all(a in {"-a", "-r", "-v", "-vv", "--list", "--all", "--remotes", "--no-color"} for a in rest):
                return True, "список веток git"
            return False, "git branch с изменением"
        return False, f"git {sub} не входит в читающие"
    if head == "docker":
        if args and args[0] in _DOCKER_READ:
            return True, "читающая команда docker"
        return False, "docker-команда может менять состояние или долго идти"
    if head == "systemctl":
        if args and args[0] in _SYSTEMCTL_READ:
            return True, "читающая команда systemctl"
        return False, "systemctl-команда может менять состояние"
    return False, f"команда «{head}» не входит в список простых читающих"


def classify_command(command: str) -> tuple[bool, str]:
    """True — простую читающую команду можно выполнить без подтверждения."""
    cmd = str(command or "").strip()
    if not cmd:
        return False, "пустая команда"
    if _FORBIDDEN_PATH_RE.search(cmd):
        return False, "доступ к .env и секретам запрещён"
    if "\n" in cmd or "\r" in cmd:
        return False, "многострочная команда"
    if any(ch in cmd for ch in (";", "&", ">", "<", "`", "$(", "${", "\x00")):
        return False, "перенаправление или составная команда"
    segments = [s.strip() for s in cmd.split("|")]
    for segment in segments:
        if not segment:
            return False, "пустой сегмент пайпа"
        ok, why = _simple_auto_command(segment)
        if not ok:
            return False, why
    return True, "простая читающая команда"


def _run_shell(command: str, timeout: int = 60) -> dict[str, Any]:
    cwd = work_dir()
    env = os.environ.copy()
    env.setdefault("PYTHONPATH", str(cwd))
    env["AGENT_RUN_COMMAND"] = "1"
    started = time.time()
    kwargs: dict[str, Any] = {
        "shell": True,
        "cwd": str(cwd),
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "env": env,
    }
    if os.name != "nt":
        kwargs["start_new_session"] = True
        if Path("/bin/bash").exists():
            kwargs["executable"] = "/bin/bash"
    # На Windows (локальная разработка) консоль агента не является боевой: на сервере Linux.
    proc = subprocess.Popen(command, **kwargs)
    timed_out = False
    try:
        out, err = proc.communicate(timeout=timeout)
        code = proc.returncode
    except subprocess.TimeoutExpired:
        timed_out = True
        if os.name != "nt":
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                proc.kill()
        else:
            proc.kill()
        out, err = proc.communicate()
        code = -9
        err = (err or "") + f"\n[таймаут {timeout} с — процесс остановлен]"
    return {
        "command": command,
        "exit_code": int(code if code is not None else -1),
        "stdout": _truncate_output(_redact_output(out or "")),
        "stderr": _truncate_output(_redact_output(err or "")),
        "cwd": str(cwd),
        "duration_ms": int((time.time() - started) * 1000),
        "timed_out": timed_out,
    }


def _resolve_edit_path(raw_path: Any) -> tuple[Path | None, str | None]:
    base = work_dir()
    raw = str(raw_path or "").strip().replace("\\", "/")
    if not raw:
        return None, "нужен путь файла"
    candidate = Path(raw)
    path = (candidate if candidate.is_absolute() else base / candidate).resolve()
    try:
        rel = path.relative_to(base.resolve())
    except ValueError:
        return None, "путь вне рабочей папки проекта"
    parts = rel.parts
    name = parts[-1].lower() if parts else ""
    if not parts or any(p in _READ_BLOCK_DIRS for p in parts[:-1]) or parts[0] in _READ_BLOCK_DIRS:
        return None, "эту папку менять нельзя (data/.git/backups/venv и т.п.)"
    if name == ".env" or (name.startswith(".env.") and name != ".env.example"):
        return None, "редактировать .env запрещено"
    if path.suffix.lower() in _EDIT_BLOCK_SUFFIXES:
        return None, "бинарные файлы и базы редактировать через консоль нельзя"
    return path, None


def _diff_preview(rel: str, before: str, after: str, limit: int = 3200) -> str:
    diff = list(difflib.unified_diff(
        before.splitlines(), after.splitlines(),
        fromfile=f"a/{rel}", tofile=f"b/{rel}", lineterm="", n=3,
    ))
    text = "\n".join(diff) if diff else "(файл не изменится)"
    if len(text) > limit:
        text = text[:limit] + "\n…[diff обрезан]"
    return text


def _prepare_edit(name: str, args: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Возвращает (request_approval, error)."""
    path, err = _resolve_edit_path(args.get("path"))
    if err or path is None:
        return None, {"error": err or "неверный путь"}
    base = work_dir().resolve()
    rel = path.relative_to(base).as_posix()
    purpose = str(args.get("purpose") or "").strip()[:200]
    if name == "write_file":
        content = args.get("content")
        if content is None:
            content = ""
        if not isinstance(content, str):
            return None, {"error": "content должен быть строкой"}
        if len(content) > 200_000:
            return None, {"error": "слишком большой файл (лимит 200000 символов)"}
        before = ""
        existed = path.is_file()
        if existed:
            try:
                before = path.read_text(encoding="utf-8", errors="replace")
            except OSError as exc:
                return None, {"error": f"не прочитался: {exc}"}
        action = "Изменить файл" if existed else "Создать файл"
        title = f"{action} {rel}"
        preview = _diff_preview(rel, before, content)
        return {
            "kind": "edit", "tool": name, "title": title, "path": rel,
            "purpose": purpose, "preview": preview, "existed": existed,
        }, None
    # edit_file
    old = args.get("old_string")
    new = args.get("new_string")
    if not isinstance(old, str) or not old:
        return None, {"error": "old_string обязателен и не должен быть пустым"}
    if not isinstance(new, str):
        return None, {"error": "new_string обязателен"}
    if not path.is_file():
        return None, {"error": f"файл не найден: {rel}"}
    try:
        before = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        return None, {"error": f"не прочитался: {exc}"}
    count = before.count(old)
    if count == 0:
        return None, {"error": "old_string не найден в файле"}
    replace_all = bool(args.get("replace_all"))
    if count > 1 and not replace_all:
        return None, {"error": f"old_string встречается {count} раз; уточни контекст или поставь replace_all=true"}
    after = before.replace(old, new) if replace_all else before.replace(old, new, 1)
    return {
        "kind": "edit", "tool": name, "title": f"Изменить файл {rel}", "path": rel,
        "purpose": purpose, "preview": _diff_preview(rel, before, after), "existed": True,
    }, None


def tool_requires_approval(name: str, args: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """None — можно выполнять сразу; словарь с error — запрещено; иначе запрос на подтверждение."""
    args = args if isinstance(args, dict) else {}
    if name == "run_command":
        command = str(args.get("command") or "").strip()
        if not command:
            return {"error": "пустая команда"}
        if len(command) > 4000:
            return {"error": "команда слишком длинная (лимит 4000 символов)"}
        if _FORBIDDEN_PATH_RE.search(command):
            return {"error": "доступ к .env, ключам и системным секретам запрещён"}
        auto, why = classify_command(command)
        if auto:
            return None
        try:
            timeout = int(args.get("timeout") or 60)
        except (TypeError, ValueError):
            timeout = 60
        timeout = max(1, min(300, timeout))
        purpose = str(args.get("purpose") or "").strip()[:200]
        return {
            "kind": "command", "tool": name, "title": "Выполнить команду",
            "purpose": purpose, "preview": command, "reason": why,
            "detail": f"cwd: {work_dir()}, таймаут {timeout} с",
            "timeout": timeout,
        }
    if name in ("write_file", "edit_file"):
        request, error = _prepare_edit(name, args)
        return error if error is not None else request
    return None


def _apply_edit(name: str, args: dict[str, Any]) -> dict[str, Any]:
    request, error = _prepare_edit(name, args)
    if error is not None:
        return error
    assert request is not None
    base = work_dir().resolve()
    path = (base / request["path"]).resolve()
    try:
        if name == "write_file":
            content = args.get("content") or ""
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(str(content), encoding="utf-8")
        else:
            before = path.read_text(encoding="utf-8", errors="replace")
            old = str(args.get("old_string") or "")
            new = str(args.get("new_string") or "")
            after = before.replace(old, new) if args.get("replace_all") else before.replace(old, new, 1)
            path.write_text(after, encoding="utf-8")
    except OSError as exc:
        return {"error": f"не записалось: {exc}", "path": request["path"]}
    return {"ok": True, "path": request["path"], "characters": len(path.read_text(encoding="utf-8", errors="replace"))}


def _run_approved_command(args: dict[str, Any]) -> dict[str, Any]:
    command = str(args.get("command") or "").strip()
    if not command:
        return {"error": "пустая команда"}
    if _FORBIDDEN_PATH_RE.search(command):
        return {"error": "доступ к .env, ключам и системным секретам запрещён"}
    try:
        timeout = int(args.get("timeout") or 60)
    except (TypeError, ValueError):
        timeout = 60
    timeout = max(1, min(300, timeout))
    try:
        return _run_shell(command, timeout)
    except Exception as exc:
        return {"error": f"команда не выполнилась: {type(exc).__name__}: {exc}"[:400]}


# ---------------------------------------------------------------------------
# Диспетчер инструментов для LLM
# ---------------------------------------------------------------------------

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "audit_strategies",
            "description": "Светофор по всем книгам: N, Realized PnL, PF, MaxDD%, PnL без топ-2, CI95lo, вердикт GREEN/YELLOW/RED и причина. Read-only.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "number", "description": "Необязательно: срез за последние N дней по дате закрытия."},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "journal_analysis",
            "description": "Журнал strategy_calls: отсечка 2/3 подбор / 1/3 проверка по времени окон, лидер подбора, подтверждение (n>=30 и roi_lo>0 на проверке), связки только с проверки, парные тесты фильтра тренда, точность методов прогноза. Read-only; тяжёлый запрос, есть кэш.",
            "parameters": {
                "type": "object",
                "properties": {
                    "market": {
                        "type": "string",
                        "description": "1d (по умолчанию), 1h, 4h, 15m, 5m, eth-1d, ...; btc (все ТФ BTC); eth/sol/xrp/xau (все ТФ актива); all (все базы).",
                    },
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "live_problems",
            "description": "Диагностика реальных книг pfair-live/momoney-live: статус/пауза, филлы, причины отмен, дубли заявок на токен, двойные филлы/repair, stop_err (tick size/баланс), пинг, пары/односторонние окна, стопы и сравнение с бумагой на одних окнах.",
            "parameters": {
                "type": "object",
                "properties": {
                    "book": {"type": "string", "description": "pfair, momoney или all (по умолчанию all)."},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "freshness",
            "description": "Свежесть данных по всем режимам BTC/ETH/SOL/XRP/XAU и состояние бумажных/реальных книг: последние окна, простои, пауза, последние сделки. Read-only.",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "loss_autopsy",
            "description": "Вскрытие убытков стратегии: худшие группы по рынку, причине закрытия, роли, стороне; топ потерь. Read-only.",
            "parameters": {
                "type": "object",
                "properties": {
                    "strategy": {"type": "string", "description": "Ключ из audit_strategies: live, live-2, live-3, barrier-live, weather-live, pinnacle-live, copy, momoney, pfair, pfair-live, momoney-live, pinnacle, weather, barrier, barrier-no40, barrier-dip40, ai-paper, bundle."},
                    "days": {"type": "number", "description": "Необязательно: последние N дней."},
                    "limit": {"type": "integer", "description": "Сколько худших групп показать (по умолчанию 5)."},
                },
                "required": ["strategy"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "copy_audit",
            "description": "Аудит копирования: по каждому реальному счёту live_copy решения/причины пропусков/закрытый PnL; по бумажной корзине — лидеры и причины пропусков.",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "number", "description": "Необязательно: последние N дней."},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_doc",
            "description": "Прочитать любой текстовый файл проекта (код app/*.py, docs/*, rules.md, README.md, конфиги, но НЕ .env и не базы). Большой файл читается кусками: start — номер символа, limit — размер куска (по умолчанию 20000, максимум 60000); в ответе есть hint для продолжения. Можно читать только нужные фрагменты после grep.",
            "parameters": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Путь файла относительно корня проекта, например app/weather_engine.py или rules.md."},
                    "start": {"type": "integer", "description": "Необязательно: с какого символа начать чтение (по умолчанию 0)."},
                    "limit": {"type": "integer", "description": "Необязательно: сколько символов прочитать (1000..60000, по умолчанию 20000)."},
                },
                "required": ["name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_command",
            "description": "Выполнить команду в консоли рабочей папки проекта (bash в контейнере/на сервере, cwd = корень репозитория; доступны python3, git, docker, grep и т.п.; PYTHONPATH уже указывает на корень). Простые читающие команды (ls/cat/find/grep/head/tail/wc/git log|status|diff|show/docker ps|logs|inspect) идут сразу. Остальные команды, изменение файлов, запуск тестов, git commit, docker — ТОЛЬКО после подтверждения пользователя в Telegram. Не печатай секреты и не читай .env (запрещено). Read-only по умолчанию: не меняй базы и торговые настройки без явной просьбы.",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "Команда одной строкой (пайпы допустимы; перенаправления и изменяющие сегменты потребуют подтверждения)."},
                    "purpose": {"type": "string", "description": "Кратко: зачем команда (показывается пользователю в запросе на подтверждение)."},
                    "timeout": {"type": "integer", "description": "Таймаут в секундах (1..300, по умолчанию 60)."},
                },
                "required": ["command"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "write_file",
            "description": "Создать или полностью перезаписать текстовый файл проекта. ВСЕГДА требует подтверждения пользователя (показывает diff). .env, data/, .git/ и бинарные файлы менять нельзя.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Путь относительно корня проекта, например docs/experiments.md."},
                    "content": {"type": "string", "description": "Полное новое содержимое файла."},
                    "purpose": {"type": "string", "description": "Кратко: что и зачем меняем."},
                },
                "required": ["path", "content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "edit_file",
            "description": "Точечно заменить old_string на new_string в файле проекта. ВСЕГДА требует подтверждения пользователя (показывает diff). .env, data/, .git/ и бинарные файлы менять нельзя.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Путь относительно корня проекта."},
                    "old_string": {"type": "string", "description": "Точный фрагмент, который надо заменить (уникальный, если replace_all=false)."},
                    "new_string": {"type": "string", "description": "Чем заменить."},
                    "replace_all": {"type": "boolean", "description": "Заменить все вхождения (по умолчанию false)."},
                    "purpose": {"type": "string", "description": "Кратко: что и зачем меняем."},
                },
                "required": ["path", "old_string", "new_string"],
            },
        },
    },
]


def dispatch_tool(name: str, args: dict[str, Any] | None = None, *, approved: bool = False) -> dict[str, Any]:
    """Диспетчер инструментов. Опасные/изменяющие действия без approved=True не выполняются."""
    args = args if isinstance(args, dict) else {}
    try:
        if name == "audit_strategies":
            days = args.get("days")
            return audit_strategies(days=float(days) if days is not None else None)
        if name == "journal_analysis":
            return journal_analysis(str(args.get("market") or "1d"))
        if name == "live_problems":
            return live_problems(str(args.get("book") or "all"))
        if name == "freshness":
            return freshness()
        if name == "loss_autopsy":
            days = args.get("days")
            return loss_autopsy(
                str(args.get("strategy") or ""),
                days=float(days) if days is not None else None,
                limit=int(args.get("limit") or 5),
            )
        if name == "copy_audit":
            days = args.get("days")
            return copy_audit(days=float(days) if days is not None else None)
        if name == "read_doc":
            return read_doc(
                str(args.get("name") or ""),
                start=args.get("start") if args.get("start") is not None else None,
                limit=args.get("limit") if args.get("limit") is not None else None,
            )
        if name == "run_command":
            if not approved:
                auto, _why = classify_command(str(args.get("command") or ""))
                if not auto:
                    return {"error": "команда требует подтверждения пользователя"}
                if _FORBIDDEN_PATH_RE.search(str(args.get("command") or "")):
                    return {"error": "доступ к .env, ключам и системным секретам запрещён"}
            return _run_approved_command(args)
        if name == "write_file":
            return _apply_edit(name, args) if approved else {"error": "изменение файла требует подтверждения пользователя"}
        if name == "edit_file":
            return _apply_edit(name, args) if approved else {"error": "изменение файла требует подтверждения пользователя"}
        return {"error": f"неизвестный инструмент: {name}"}
    except Exception as exc:  # инструмент не должен ронять агента
        return {"error": f"{type(exc).__name__}: {exc}"[:400]}
