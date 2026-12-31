"""Сверхлёгкий кэшированный агрегатор сводки по всем стратегиям для главной страницы `/`.

Правила производительности:
- Только read-only SQLite с коротким timeout (1.5 с), без блокировок записи.
- Никаких HTTP-запросов, бэктестов, сканов ws_ticks или snapshots.
- Спарклайн баланса выбирается точечно по PK (O(32) даже при 100k+ строках).
- Результат кэшируется в памяти на 10 секунд (под Lock).
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.perf_metrics import _parse_ts, compute_perf

log = logging.getLogger("app.home_summary")

CACHE_TTL = 10.0
MIN_FORCE_INTERVAL = 2.0
_PROCESS_START = time.time()

_LOCK = threading.Lock()
_CACHE_AT = 0.0
_CACHE_PAYLOAD: dict[str, Any] | None = None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _running_sec(started_at: str | float | int | None, now_ts: float) -> int | None:
    st = _parse_ts(started_at)
    if st is None:
        return None
    return max(0, int(now_ts - st))


def _compact_perf(start: float | None, pnl: float | None, started_at: str | float | int | None, now_ts: float) -> dict[str, Any] | None:
    if start is None or pnl is None or start <= 0:
        return None
    p = compute_perf(start, pnl, started_at, now_ts=now_ts)
    return {
        "days": p["days"],
        "ready": p["ready"],
        "preliminary": p["preliminary"],
        "dayUsd": p["dayUsd"],
        "dayPct": p["dayPct"],
        "monthUsd": p["monthUsd"],
        "monthPct": p["monthPct"],
    }


def _open_ro(path: Path) -> sqlite3.Connection | None:
    if not path or not path.exists():
        return None
    try:
        uri = f"file:{path.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=1.5, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 1500")
        return conn
    except Exception:
        return None


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (name,),
    ).fetchone()
    return row is not None


def _sparkline(
    conn: sqlite3.Connection,
    table: str,
    col: str = "equity",
    max_points: int = 32,
) -> list[float]:
    """Точечная выборка до max_points значений по PK за O(max_points)."""
    if not _table_exists(conn, table):
        return []
    bounds = conn.execute(f"SELECT MIN(id) AS mn, MAX(id) AS mx, COUNT(*) AS n FROM {table}").fetchone()
    if not bounds or not bounds["n"]:
        return []
    n = int(bounds["n"])
    if n <= max_points:
        rows = conn.execute(f"SELECT {col} FROM {table} ORDER BY id ASC").fetchall()
        return [round(float(r[0]), 2) for r in rows if r[0] is not None]

    mn = int(bounds["mn"])
    mx = int(bounds["mx"])
    span = mx - mn
    if span <= 0:
        return []
    step = span / (max_points - 1)
    # Берём ближайшие id >= target по PK-индексу
    pts: list[float] = []
    last_id = -1
    for i in range(max_points):
        target = mn + int(round(i * step))
        row = conn.execute(
            f"SELECT id, {col} FROM {table} WHERE id >= ? ORDER BY id ASC LIMIT 1",
            (target,),
        ).fetchone()
        if row and int(row["id"]) != last_id and row[col] is not None:
            last_id = int(row["id"])
            pts.append(round(float(row[col]), 2))
    return pts


def _append_current(spark: list[float], start: float, equity: float) -> list[float]:
    out = list(spark)
    if not out:
        out.append(round(start, 2))
    cur = round(equity, 2)
    if not out or abs(out[-1] - cur) >= 0.005:
        out.append(cur)
    elif len(out) == 1:
        out.append(cur)
    return out[-36:]


def _roi_pct(pnl: float, start: float) -> float | None:
    if start <= 0:
        return None
    return round((pnl / start) * 100.0, 2)


def _winrate(wins: int, closed: int) -> float | None:
    if closed <= 0:
        return None
    return round((wins / closed) * 100.0, 1)


def _offline_card(
    key: str,
    title: str,
    href: str,
    mode: str,
    subtitle: str,
    start: float,
    note: str = "БД не найдена",
) -> dict[str, Any]:
    return {
        "key": key,
        "title": title,
        "href": href,
        "mode": mode,
        "status": "offline",
        "available": False,
        "subtitle": subtitle,
        "note": note,
        "start": round(start, 2),
        "cash": None,
        "equity": None,
        "locked": None,
        "pnl": None,
        "roiPct": None,
        "openPositions": 0,
        "openOrders": 0,
        "closedCount": 0,
        "wins": 0,
        "winratePct": None,
        "closedUnit": "сделок",
        "sparkline": [],
        "startedAt": None,
        "runningSec": None,
        "perf": None,
        "updatedAt": None,
    }


def _read_live_copy(account_id: str = "1") -> dict[str, Any]:
    """Один реальный счёт. Базы не смешиваются: у каждого свой sqlite и свой href."""
    from app.live_copy import account_budget, db_path, live_accounts

    spec = live_accounts().get(str(account_id), live_accounts()["1"])
    budget_default = account_budget(spec.id)
    href = "/live" if spec.id == "1" else f"/live?account={spec.id}"
    key = "live" if spec.id == "1" else f"live-{spec.id}"
    path = db_path() if spec.id == "1" else db_path(spec.db_name)
    extra_leaders = [name for _w, name, _s in spec.leaders]
    fallback_leader = " + ".join([spec.leader_name] + extra_leaders)
    conn = _open_ro(path)
    if conn is None:
        return _offline_card(
            key, f"Реальный счёт · {fallback_leader}", href, "live", "Живой CLOB FAK", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, leader_name, leader_slot, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                key, f"Реальный счёт · {fallback_leader}", href, "live", "Живой CLOB FAK", budget_default,
            )

        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        leader = " + ".join([cfg["leader_name"] or spec.leader_name or "—"] + extra_leaders)
        slot = cfg["leader_slot"] or ""
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()

        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM positions WHERE status = 'closed'"""
        ).fetchone()
        last_ord = conn.execute("SELECT MAX(created_at) AS ts FROM orders").fetchone()

        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)

        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity_snapshots"), budget, equity)

        note = f"Лидер: {leader}" + (f" ({slot})" if slot else "")
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"

        return {
            "key": key,
            "title": f"Реальный счёт · {leader}",
            "href": href,
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": f"Живой CLOB FAK · {leader}",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "сделок",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ord["ts"] if last_ord else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_barrier_live() -> dict[str, Any]:
    """Реальный Deribit IV на кошельке Счёта 2 (data/barrier_live.sqlite)."""
    from app.barrier_live import configured_budget, db_path

    budget_default = configured_budget()
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card(
            "barrier-live", "Реальный Deribit IV (Счёт 2)", "/barrier-live", "live",
            "One-Touch барьеры · мейкер/тейкер", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                "barrier-live", "Реальный Deribit IV (Счёт 2)", "/barrier-live", "live",
                "One-Touch барьеры · мейкер/тейкер", budget_default,
            )
        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM positions WHERE status = 'closed'"""
        ).fetchone()
        ord_cnt = int(
            conn.execute("SELECT COUNT(*) FROM live_orders WHERE status = 'open'").fetchone()[0] or 0
        ) if _table_exists(conn, "live_orders") else 0
        last_ev = conn.execute("SELECT MAX(created_at) AS ts FROM events_log").fetchone() if _table_exists(conn, "events_log") else None
        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity"), budget, equity)
        note = "Счёт 2 · Deribit IV (реал)" + ("" if enabled else ", на паузе")
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"
        return {
            "key": "barrier-live",
            "title": "Реальный Deribit IV (Счёт 2)",
            "href": "/barrier-live",
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": "One-Touch барьеры · мейкер/тейкер",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "сделок",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ev["ts"] if last_ev else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_pfair_live() -> dict[str, Any]:
    """Реальный счёт p_fair+ на кошельке Счёта 2 (data/pfair_live.sqlite)."""
    from app.pfair_live import configured_budget, db_path

    budget_default = configured_budget()
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card(
            "pfair-live", "Реальный p_fair+ (Счёт 2)", "/pfair-live", "live",
            "BTC/ETH/SOL/XRP 1h · GTC + FAK", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                "pfair-live", "Реальный p_fair+ (Счёт 2)", "/pfair-live", "live",
                "BTC/ETH/SOL/XRP 1h · GTC + FAK", budget_default,
            )
        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()

        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN wpnl > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(wpnl), 0) AS pnl,
                      MAX(last_at) AS last_at
               FROM (
                 SELECT start_ts, frame, SUM(COALESCE(pnl, 0)) AS wpnl, MAX(closed_at) AS last_at
                 FROM positions
                 WHERE status = 'closed'
                 GROUP BY start_ts, frame
               )"""
        ).fetchone()
        ord_cnt = int(
            conn.execute("SELECT COUNT(*) FROM live_orders WHERE status = 'open'").fetchone()[0] or 0
        ) if _table_exists(conn, "live_orders") else 0
        last_ev = conn.execute("SELECT MAX(created_at) AS ts FROM events_log").fetchone() if _table_exists(conn, "events_log") else None

        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)

        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity"), budget, equity)

        note = "Счёт 2 · 4×1h GTC post_only + FAK хедж"
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"

        return {
            "key": "pfair-live",
            "title": "Реальный p_fair+ (Счёт 2)",
            "href": "/pfair-live",
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": "BTC/ETH/SOL/XRP 1h · GTC + FAK",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "окон",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ev["ts"] if last_ev else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_momoney_live() -> dict[str, Any]:
    """Реальный fair_maker на кошельке Счёта 3 (data/momoney_live.sqlite)."""
    from app.momoney_live import configured_budget, db_path

    budget_default = configured_budget()
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card(
            "momoney-live", "Реальный momoney (Счёт 3)", "/momoney-live", "live",
            "BTC/ETH/SOL/XRP 1h · fair_maker", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                "momoney-live", "Реальный momoney (Счёт 3)", "/momoney-live", "live",
                "BTC/ETH/SOL/XRP 1h · fair_maker", budget_default,
            )
        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN wpnl > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(wpnl), 0) AS pnl,
                      MAX(last_at) AS last_at
               FROM (
                 SELECT start_ts, frame, SUM(COALESCE(pnl, 0)) AS wpnl, MAX(closed_at) AS last_at
                 FROM positions
                 WHERE status = 'closed'
                 GROUP BY start_ts, frame
               )"""
        ).fetchone()
        ord_cnt = int(
            conn.execute("SELECT COUNT(*) FROM live_orders WHERE status = 'open'").fetchone()[0] or 0
        ) if _table_exists(conn, "live_orders") else 0
        last_ev = conn.execute("SELECT MAX(created_at) AS ts FROM events_log").fetchone() if _table_exists(conn, "events_log") else None
        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity"), budget, equity)
        note = "Счёт 3 · 4×1h fair_maker" + ("" if enabled else ", на паузе")
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"
        return {
            "key": "momoney-live",
            "title": "Реальный momoney (Счёт 3)",
            "href": "/momoney-live",
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": "BTC/ETH/SOL/XRP 1h · fair_maker",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "окон",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ev["ts"] if last_ev else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_weather_live() -> dict[str, Any]:
    """Реальный погодный ансамбль на кошельке Счёта 3 (data/weather_live.sqlite)."""
    from app.weather_live import configured_budget, db_path

    budget_default = configured_budget()
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card(
            "weather-live", "Реальный погодный ансамбль (Счёт 3)", "/weather-live", "live",
            "Open-Meteo 122 + METAR · мейкер-лимитка", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                "weather-live", "Реальный погодный ансамбль (Счёт 3)", "/weather-live", "live",
                "Open-Meteo 122 + METAR · мейкер-лимитка", budget_default,
            )
        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM positions WHERE status = 'closed'"""
        ).fetchone()
        ord_cnt = int(
            conn.execute("SELECT COUNT(*) FROM live_orders WHERE status = 'open'").fetchone()[0] or 0
        ) if _table_exists(conn, "live_orders") else 0
        last_ev = conn.execute("SELECT MAX(created_at) AS ts FROM events_log").fetchone() if _table_exists(conn, "events_log") else None
        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity"), budget, equity)
        note = "Счёт 3 · погодный ансамбль (реал)" + ("" if enabled else ", на паузе")
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"
        return {
            "key": "weather-live",
            "title": "Реальный погодный ансамбль (Счёт 3)",
            "href": "/weather-live",
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": "Open-Meteo 122 + METAR · мейкер-лимитка",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "сделок",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ev["ts"] if last_ev else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_pinnacle_live() -> dict[str, Any]:
    """Реальный Pinnacle CLV на кошельке Счёта 4 (data/pinnacle_live.sqlite)."""
    from app.pinnacle_live import configured_budget, db_path

    budget_default = configured_budget()
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card(
            "pinnacle-live", "Реальный Pinnacle CLV (Счёт 4)", "/pinnacle-live", "live",
            "Pre-game CLV · FAK BUY по steam ≥ 2,5¢ и edge ≥ 2¢", budget_default,
        )
    try:
        cfg = conn.execute(
            "SELECT enabled, budget, started_at, wallet_balance, last_error FROM config WHERE id = 1"
        ).fetchone()
        if not cfg:
            return _offline_card(
                "pinnacle-live", "Реальный Pinnacle CLV (Счёт 4)", "/pinnacle-live", "live",
                "Pre-game CLV · FAK BUY по steam ≥ 2,5¢ и edge ≥ 2¢", budget_default,
            )
        enabled = bool(int(cfg["enabled"]))
        budget = float(cfg["budget"] or budget_default)
        wallet_bal = float(cfg["wallet_balance"]) if cfg["wallet_balance"] is not None else None
        last_error = str(cfg["last_error"] or "").strip()
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(stake + COALESCE(fee, 0)), 0) AS cost,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM positions WHERE status = 'closed'"""
        ).fetchone()
        ord_cnt = int(
            conn.execute("SELECT COUNT(*) FROM orders WHERE decision = 'sending'").fetchone()[0] or 0
        ) if _table_exists(conn, "orders") else 0
        last_ev = conn.execute("SELECT MAX(created_at) AS ts FROM events_log").fetchone() if _table_exists(conn, "events_log") else None
        open_cnt = int(op["cnt"] or 0)
        open_cost = float(op["cost"] or 0.0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        closed_pnl = float(cl["pnl"] or 0.0)
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        pnl = equity - budget
        spark = _append_current(_sparkline(conn, "equity"), budget, equity)
        note = "Счёт 4 · Pinnacle CLV (реал)" + ("" if enabled else ", на паузе")
        if wallet_bal is not None:
            note += f" · кошелёк ${wallet_bal:.2f}"
        if last_error:
            note += " · есть ошибка"
        return {
            "key": "pinnacle-live",
            "title": "Реальный Pinnacle CLV (Счёт 4)",
            "href": "/pinnacle-live",
            "mode": "live",
            "status": "active" if enabled else "paused",
            "available": True,
            "subtitle": "Pre-game CLV · FAK BUY",
            "note": note,
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, budget),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "walletBalance": round(wallet_bal, 2) if wallet_bal is not None else None,
            "sparkline": spark,
            "startedAt": cfg["started_at"],
            "updatedAt": (last_ev["ts"] if last_ev else None) or cl["last_at"] or cfg["started_at"],
        }
    finally:
        conn.close()


def _read_copytrade() -> dict[str, Any]:
    from app.copytrade import START_CASH, db_path, leader_default_budget

    subtitle = "Корзина OOS-лидеров · CLOB ask/bid"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("copy", "Бумажное копирование", "/copy", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("copy", "Бумажное копирование", "/copy", "paper", subtitle, START_CASH)

        leaders = conn.execute("SELECT wallet, budget FROM leaders").fetchall()
        cols = {r[1] for r in conn.execute("PRAGMA table_info(positions)")}
        fee_expr = "COALESCE(fee, 0)" if "fee" in cols else "0"

        op_rows = conn.execute(
            f"""SELECT LOWER(leader_wallet) AS lw,
                       COUNT(*) AS cnt,
                       COALESCE(SUM(stake + {fee_expr}), 0) AS cost,
                       COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
                FROM positions WHERE status = 'open'
                GROUP BY LOWER(leader_wallet)"""
        ).fetchall()
        cl_rows = conn.execute(
            """SELECT LOWER(leader_wallet) AS lw,
                      COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM positions WHERE status = 'closed'
               GROUP BY LOWER(leader_wallet)"""
        ).fetchall()
        last_sig = conn.execute("SELECT MAX(created_at) AS ts FROM signals").fetchone()

        op_map = {r["lw"]: r for r in op_rows}
        cl_map = {r["lw"]: r for r in cl_rows}

        total_start = 0.0
        total_cash = 0.0
        total_equity = 0.0
        total_locked = 0.0
        open_cnt = 0
        closed_cnt = 0
        wins = 0
        last_closed = None

        for lr in leaders:
            lw = (lr["wallet"] or "").lower()
            budget = float(lr["budget"] if lr["budget"] is not None else leader_default_budget(lw))
            op = op_map.get(lw)
            cl = cl_map.get(lw)
            op_cost = float(op["cost"]) if op else 0.0
            op_val = float(op["val"]) if op else 0.0
            cl_pnl = float(cl["pnl"]) if cl else 0.0
            l_cash = max(0.0, budget + cl_pnl - op_cost)
            l_eq = max(0.0, l_cash + op_val)
            total_start += budget
            total_cash += l_cash
            total_equity += l_eq
            total_locked += op_val
            if op:
                open_cnt += int(op["cnt"] or 0)
            if cl:
                closed_cnt += int(cl["cnt"] or 0)
                wins += int(cl["wins"] or 0)
                if cl["last_at"] and (last_closed is None or cl["last_at"] > last_closed):
                    last_closed = cl["last_at"]

        if total_start <= 0.0:
            total_start = START_CASH
            total_cash = float(acc["cash"])
            total_locked = sum(float(r["val"]) for r in op_rows)
            total_equity = total_cash + total_locked
            open_cnt = sum(int(r["cnt"] or 0) for r in op_rows)
            closed_cnt = sum(int(r["cnt"] or 0) for r in cl_rows)
            wins = sum(int(r["wins"] or 0) for r in cl_rows)

        pnl = total_equity - total_start
        spark = _append_current(_sparkline(conn, "equity_snapshots"), total_start, total_equity)

        return {
            "key": "copy",
            "title": "Бумажное копирование",
            "href": "/copy",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": f"Корзина из {len(leaders) or 4} лидеров · CLOB ask/bid",
            "note": f"Лидеров: {len(leaders)} · слиппедж ≤ 3¢",
            "start": round(total_start, 2),
            "cash": round(total_cash, 2),
            "equity": round(total_equity, 2),
            "locked": round(total_locked, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, total_start),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "сделок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": (last_sig["ts"] if last_sig else None) or last_closed or acc["started_at"],
        }
    finally:
        conn.close()


def _read_window_maker(
    key: str,
    title: str,
    href: str,
    subtitle: str,
    path: Path,
    start_cash: float,
    note: str,
) -> dict[str, Any]:
    conn = _open_ro(path)
    if conn is None:
        return _offline_card(key, title, href, "paper", subtitle, start_cash)
    try:
        acc = conn.execute("SELECT cash, started_at FROM account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card(key, title, href, "paper", subtitle, start_cash)
        cash = float(acc["cash"])

        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, price)), 0) AS val
               FROM positions WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN wpnl > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(wpnl), 0) AS pnl,
                      MAX(last_at) AS last_at
               FROM (
                 SELECT start_ts, frame, SUM(COALESCE(pnl, 0)) AS wpnl, MAX(closed_at) AS last_at
                 FROM positions
                 WHERE status = 'closed'
                 GROUP BY start_ts, frame
               )"""
        ).fetchone()
        ord_cnt = 0
        if _table_exists(conn, "paper_orders"):
            r_ord = conn.execute("SELECT COUNT(*) FROM paper_orders WHERE status = 'open'").fetchone()
            ord_cnt = int(r_ord[0] or 0) if r_ord else 0

        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)

        equity = cash + open_val
        pnl = equity - start_cash
        spark = _append_current(_sparkline(conn, "equity"), start_cash, equity)

        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity").fetchone() if _table_exists(conn, "equity") else None
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]

        return {
            "key": key,
            "title": title,
            "href": href,
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(start_cash, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, start_cash),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "окон",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_pinnacle() -> dict[str, Any]:
    from app.pinnacle_clv import START_CASH, db_path

    subtitle = "Pre-game CLV · NBA, NHL, NFL, CS2, Tennis, UFC"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("pinnacle", "Pinnacle ↔ Polymarket", "/pinnacle", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("pinnacle", "Pinnacle ↔ Polymarket", "/pinnacle", "paper", subtitle, START_CASH)
        cash = float(acc["cash"])

        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_px)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()

        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH

        # Строим лёгкий спарклайн по последним 30 закрытым ставкам
        tail = conn.execute(
            """SELECT pnl FROM paper_bets
               WHERE status = 'closed' AND pnl IS NOT NULL
               ORDER BY closed_at DESC LIMIT 30"""
        ).fetchall()
        spark: list[float] = []
        if tail:
            # Идём назад от текущего closed_equity = START_CASH + total_closed_pnl
            cur_cl = START_CASH + float(cl["pnl"] or 0.0)
            rev = [round(cur_cl, 2)]
            for r in tail:
                cur_cl -= float(r["pnl"] or 0.0)
                rev.append(round(cur_cl, 2))
            rev.reverse()
            spark = rev
        spark = _append_current(spark, START_CASH, equity)

        return {
            "key": "pinnacle",
            "title": "Pinnacle ↔ Polymarket",
            "href": "/pinnacle",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": "Steam ≥ 2.5¢ & edge ≥ 2¢ · ставка 2%",
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": cl["last_at"] or acc["started_at"],
        }
    finally:
        conn.close()


def _read_ai_paper() -> dict[str, Any]:
    """Бумажная ИИ-стратегия по политическим рынкам (data/ai_paper.sqlite)."""
    from app.ai_paper import START_CASH, db_path

    subtitle = "Политика · слепая оценка ИИ + новости · тейкер, 0.00–0.01"
    note = "Эксперимент · бумага, без ордеров"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("ai-paper", "ИИ на политике (бумага)", "/ai-paper", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("ai-paper", "ИИ на политике (бумага)", "/ai-paper", "paper", subtitle, START_CASH)
        cash = float(acc["cash"])
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_px)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()
        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH
        spark = _append_current(_sparkline(conn, "equity_snapshots"), START_CASH, equity)
        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone()
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]
        return {
            "key": "ai-paper",
            "title": "ИИ на политике (бумага)",
            "href": "/ai-paper",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_bundle() -> dict[str, Any]:
    """Бумажный арбитраж пакетов исходов (data/bundle_arb.sqlite)."""
    from app.bundle_arb import START_CASH, db_path

    subtitle = "Все исходы дешевле 1 $ после комиссии · тейкер по стакану"
    note = "Эксперимент · бумага, без ордеров"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("bundle", "Арбитраж пакетов (бумага)", "/bundle", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("bundle", "Арбитраж пакетов (бумага)", "/bundle", "paper", subtitle, START_CASH)
        cash = float(acc["cash"])
        op = conn.execute(
            """SELECT COUNT(*) AS cnt, COALESCE(SUM(shares), 0) AS val
               FROM packages WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM packages WHERE status = 'closed'"""
        ).fetchone()
        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH
        spark = _append_current(_sparkline(conn, "equity_snapshots"), START_CASH, equity)
        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone()
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]
        return {
            "key": "bundle",
            "title": "Арбитраж пакетов (бумага)",
            "href": "/bundle",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "пакетов",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_updown_generic(key: str, title: str, href: str, subtitle: str, path) -> dict[str, Any]:
    """Бумажный фаворит 4h ≥ 0.90 (updown_paper.sqlite / updown_wide.sqlite)."""
    from app.updown_paper import START_CASH

    note = "Эксперимент · бумага, без ордеров"
    conn = _open_ro(path)
    if conn is None:
        return _offline_card(key, title, href, "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card(key, title, href, "paper", subtitle, START_CASH)
        cash = float(acc["cash"])
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_ask)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()
        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH
        spark = _append_current(_sparkline(conn, "equity_snapshots"), START_CASH, equity)
        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone()
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]
        return {
            "key": key,
            "title": title,
            "href": href,
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_updown() -> dict[str, Any]:
    from app.updown_paper import db_path
    return _read_updown_generic(
        "updown", "Фаворит 4h ≥ 0,90 (бумага)", "/updown",
        "BTC 4h · ask ≥ 0,90 после 1 ч · размах ≤ $300 · стоп 0,40",
        db_path(),
    )


def _read_updown_wide() -> dict[str, Any]:
    from app.updown_paper import db_path_wide
    return _read_updown_generic(
        "updown-wide", "Фаворит 4h ≥ 0,90 — частые ставки (бумага)", "/updown-wide",
        "BTC 4h · ask ≥ 0,90 после 1 ч · размах ≤ $500 · стоп 0,40",
        db_path_wide(),
    )


def _read_events_paper() -> dict[str, Any]:
    """Бумага по событийным рынкам политики: дорогой фаворит 0.90–0.98 (data/event_paper.sqlite)."""
    from app.event_paper import START_CASH, db_path

    subtitle = "Политика · ask 0,90–0,98 ≤72 ч · тейкер 0–1%"
    note = "Эксперимент · бумага, без ордеров (история: 36/36, но всего 2 месяца)"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("events-paper", "События — фаворит 0,90–0,98 (бумага)", "/events-paper", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("events-paper", "События — фаворит 0,90–0,98 (бумага)", "/events-paper", "paper", subtitle, START_CASH)
        cash = float(acc["cash"])
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_ask)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()
        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH
        spark = _append_current(_sparkline(conn, "equity_snapshots"), START_CASH, equity)
        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone()
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]
        return {
            "key": "events-paper",
            "title": "События — фаворит 0,90–0,98 (бумага)",
            "href": "/events-paper",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_matches() -> dict[str, Any]:
    """Бумага по матчевым футбольным рынкам (data/match_paper.sqlite)."""
    from app.match_paper import START_CASH, db_path

    subtitle = "Футбол · фак. 0,55–0,65 за ≤24 ч · тейкер 3–5%"
    note = "Эксперимент · бумага, без ордеров (история: эджа нет)"
    conn = _open_ro(db_path())
    if conn is None:
        return _offline_card("matches", "Матчи — фаворит 0,55–0,65 (бумага)", "/matches", "paper", subtitle, START_CASH)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card("matches", "Матчи — фаворит 0,55–0,65 (бумага)", "/matches", "paper", subtitle, START_CASH)
        cash = float(acc["cash"])
        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_ask)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()
        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - START_CASH
        spark = _append_current(_sparkline(conn, "equity_snapshots"), START_CASH, equity)
        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone()
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]
        return {
            "key": "matches",
            "title": "Матчи — фаворит 0,55–0,65 (бумага)",
            "href": "/matches",
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(START_CASH, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, START_CASH),
            "openPositions": open_cnt,
            "openOrders": 0,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_paper_engine(
    key: str,
    title: str,
    href: str,
    subtitle: str,
    note: str,
    path: Path,
    start_cash: float,
) -> dict[str, Any]:
    conn = _open_ro(path)
    if conn is None:
        return _offline_card(key, title, href, "paper", subtitle, start_cash)
    try:
        acc = conn.execute("SELECT cash, started_at FROM paper_account WHERE id = 1").fetchone()
        if not acc:
            return _offline_card(key, title, href, "paper", subtitle, start_cash)
        cash = float(acc["cash"])

        op = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(shares * COALESCE(mark, entry_px)), 0) AS val
               FROM paper_bets WHERE status = 'open'"""
        ).fetchone()
        cl = conn.execute(
            """SELECT COUNT(*) AS cnt,
                      COALESCE(SUM(CASE WHEN COALESCE(pnl, 0) > 0 THEN 1 ELSE 0 END), 0) AS wins,
                      COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                      MAX(closed_at) AS last_at
               FROM paper_bets WHERE status = 'closed'"""
        ).fetchone()
        ord_cnt = 0
        if _table_exists(conn, "paper_orders"):
            r_ord = conn.execute("SELECT COUNT(*) FROM paper_orders WHERE status = 'open'").fetchone()
            ord_cnt = int(r_ord[0] or 0) if r_ord else 0

        open_cnt = int(op["cnt"] or 0)
        open_val = float(op["val"] or 0.0)
        closed_cnt = int(cl["cnt"] or 0)
        wins = int(cl["wins"] or 0)
        equity = cash + open_val
        pnl = equity - start_cash
        spark = _append_current(_sparkline(conn, "equity_snapshots"), start_cash, equity)

        last_eq = conn.execute("SELECT MAX(observed_at) AS ts FROM equity_snapshots").fetchone() if _table_exists(conn, "equity_snapshots") else None
        updated = (last_eq["ts"] if last_eq and last_eq["ts"] else None) or cl["last_at"] or acc["started_at"]

        return {
            "key": key,
            "title": title,
            "href": href,
            "mode": "paper",
            "status": "active",
            "available": True,
            "subtitle": subtitle,
            "note": note,
            "start": round(start_cash, 2),
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "pnl": round(pnl, 2),
            "roiPct": _roi_pct(pnl, start_cash),
            "openPositions": open_cnt,
            "openOrders": ord_cnt,
            "closedCount": closed_cnt,
            "wins": wins,
            "winratePct": _winrate(wins, closed_cnt),
            "closedUnit": "ставок",
            "sparkline": spark,
            "startedAt": acc["started_at"],
            "updatedAt": updated,
        }
    finally:
        conn.close()


def _read_markets_auto(state: dict, host) -> dict[str, Any]:
    """Сводка по рынкам Up/Down (/markets, /overview) и их автоставкам."""
    tfs = state.get("tfs") or {}
    total_markets = len(tfs) or len(getattr(host, "frames", {}))
    verified_cnt = 0
    for slot in tfs.values():
        col = slot.get("collector")
        if col and getattr(col, "strategy", None):
            verified_cnt += 1

    running_any = False
    enabled_paper = 0
    enabled_live = 0
    paper_bets = 0
    paper_wins = 0
    paper_pnl = 0.0
    live_bets = 0
    live_wins = 0
    live_pnl = 0.0
    first_ts = None
    last_ts = None

    for path, _keys in host.journals():
        conn = _open_ro(path)
        if conn is None:
            continue
        try:
            if _table_exists(conn, "auto_state"):
                row = conn.execute("SELECT running FROM auto_state WHERE id = 1").fetchone()
                if row and int(row["running"]):
                    running_any = True
            if _table_exists(conn, "auto_config"):
                for r in conn.execute("SELECT enabled, mode FROM auto_config WHERE enabled = 1"):
                    if r["mode"] == "live":
                        enabled_live += 1
                    else:
                        enabled_paper += 1
            if _table_exists(conn, "auto_bets"):
                for r in conn.execute(
                    """SELECT mode,
                              COUNT(*) AS cnt,
                              COALESCE(SUM(CASE WHEN COALESCE(won, 0) = 1 THEN 1 ELSE 0 END), 0) AS wins,
                              COALESCE(SUM(COALESCE(pnl, 0)), 0) AS pnl,
                              MIN(created_at) AS first_ts,
                              MAX(updated_at) AS ts
                       FROM auto_bets
                       WHERE status = 'filled' AND outcome IS NOT NULL
                       GROUP BY mode"""
                ):
                    if r["mode"] == "live":
                        live_bets += int(r["cnt"] or 0)
                        live_wins += int(r["wins"] or 0)
                        live_pnl += float(r["pnl"] or 0.0)
                    else:
                        paper_bets += int(r["cnt"] or 0)
                        paper_wins += int(r["wins"] or 0)
                        paper_pnl += float(r["pnl"] or 0.0)
                    if r["first_ts"] and (first_ts is None or int(r["first_ts"]) < first_ts):
                        first_ts = int(r["first_ts"])
                    if r["ts"] and (last_ts is None or int(r["ts"]) > last_ts):
                        last_ts = int(r["ts"])
        finally:
            conn.close()

    total_bets = paper_bets + live_bets
    total_wins = paper_wins + live_wins
    total_pnl = paper_pnl + live_pnl
    started_iso = datetime.fromtimestamp(first_ts, timezone.utc).isoformat(timespec="seconds") if first_ts else None
    updated_iso = datetime.fromtimestamp(last_ts, timezone.utc).isoformat(timespec="seconds") if last_ts else None

    note_parts = [f"Рынков: {total_markets}", f"подтверждено: {verified_cnt}"]
    if running_any:
        note_parts.append(f"авто: ВКЛ (бумага {enabled_paper}, реал {enabled_live})")
    else:
        note_parts.append("авто: СТОП")

    return {
        "key": "markets",
        "title": "Рынки Up/Down и автоставки",
        "href": "/overview",
        "altHref": "/markets",
        "mode": "signals",
        "status": "active" if running_any else "idle",
        "available": True,
        "subtitle": "BTC, ETH, SOL, XRP, XAU · 5m/15m/1h/4h/1d",
        "note": " · ".join(note_parts),
        "start": None,
        "cash": None,
        "equity": None,
        "locked": None,
        "pnl": round(total_pnl, 2),
        "roiPct": None,
        "openPositions": 0,
        "openOrders": 0,
        "closedCount": total_bets,
        "wins": total_wins,
        "winratePct": _winrate(total_wins, total_bets),
        "closedUnit": "ставок",
        "marketsCount": total_markets,
        "verifiedCount": verified_cnt,
        "autoRunning": running_any,
        "enabledPaper": enabled_paper,
        "enabledLive": enabled_live,
        "paperBets": paper_bets,
        "paperPnl": round(paper_pnl, 2),
        "liveBets": live_bets,
        "livePnl": round(live_pnl, 2),
        "sparkline": [],
        "startedAt": started_iso,
        "updatedAt": updated_iso,
    }


def _collect_fresh(state: dict, host) -> dict[str, Any]:
    t0 = time.perf_counter()

    from app import barrier_engine, momoney, pfair_v2, weather_engine

    cards: list[dict[str, Any]] = []
    collectors = (
        ("live", lambda: _read_live_copy("1")),
        ("barrier-live", _read_barrier_live),
        ("weather-live", _read_weather_live),
        ("pinnacle-live", _read_pinnacle_live),
        ("momoney-live", _read_momoney_live),
        # live-2 (justdance) отключён с 20.12.2026: кошелёк _3 ведёт weather-live.
        # Архив остаётся в live_copy_2.sqlite и в /api/live-copy?account=2 не торгует.
        ("copy", _read_copytrade),
        (
            "momoney",
            lambda: _read_window_maker(
                "momoney",
                "Мейкер-замок (momoney)",
                "/momoney",
                "BTC/ETH/SOL/XRP 1h · fair_maker + MERGE",
                momoney.db_path(),
                momoney.START_CASH,
                "Коридор 0.15–0.85 · хедж 0.94→0.98",
            ),
        ),
        (
            "pfair",
            lambda: _read_window_maker(
                "pfair",
                "p_fair+ (эксперимент)",
                "/pfair",
                "BTC/ETH/SOL/XRP 1h · Student-t + instant MERGE",
                pfair_v2.db_path(),
                pfair_v2.START_CASH,
                "Student-t (df=5) · кросс-токсик BTC",
            ),
        ),
        ("pinnacle", _read_pinnacle),
        (
            "weather",
            lambda: _read_paper_engine(
                "weather",
                "Погодный ансамбль",
                "/weather",
                "Open-Meteo 122 + METAR · дневная T° городов",
                "Мейкер с запасом 8¢ · тейкер выкл.",
                weather_engine.db_path(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-min30",
            lambda: _read_paper_engine(
                "weather-min30",
                "Погодный ансамбль — вход ≥ 0,30 (контроль)",
                "/weather-min30",
                "Те же сигналы, что у /weather · вход только от 0,30",
                "Контроль недельного фильтра реала",
                weather_engine.db_path_min30(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-no30",
            lambda: _read_paper_engine(
                "weather-no30",
                "Погода — только No, 0,30–0,80",
                "/weather-no30",
                "Те же сигналы, что у min30 · сторона только No",
                "Эксперимент: вклад Yes",
                weather_engine.db_path_no30(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-no60",
            lambda: _read_paper_engine(
                "weather-no60",
                "Погода — только No, 0,60–0,85",
                "/weather-no60",
                "Те же сигналы · только No в узком коридоре",
                "Эксперимент: вклад коридора",
                weather_engine.db_path_no60(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-no",
            lambda: _read_paper_engine(
                "weather-no",
                "Погода — только No, вход ≥ 0,30",
                "/weather-no",
                "Те же сигналы · только No без потолка 0,80",
                "Эксперимент: без верхней отсечки цены",
                weather_engine.db_path_no(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-no30h30",
            lambda: _read_paper_engine(
                "weather-no30h30",
                "Погода — только No 0,30–0,80, 30–54 ч",
                "/weather-no30h30",
                "Те же сигналы · горизонт 30–54 ч, отмена <12 ч",
                "Кандидат 30.12: без стопа, дальний горизонт",
                weather_engine.db_path_no30h30(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "weather-no50h30s",
            lambda: _read_paper_engine(
                "weather-no50h30s",
                "Погода — No 0,30–0,50, сильный сигнал ≥0,65",
                "/weather-no50h30s",
                "Те же сигналы · дешёвый No, p≥0,65, gap≥0,12, 30–54 ч",
                "Кандидат 30.12: дешёвый вход + перевес над рынком",
                weather_engine.db_path_no50h30s(),
                weather_engine.START_CASH,
            ),
        ),
        (
            "barrier",
            lambda: _read_paper_engine(
                "barrier",
                "Крипто-барьеры (Deribit IV)",
                "/barrier",
                "BTC/ETH one-touch · горизонты 7d и 1m",
                "Мейкер с запасом 5¢ · VRP ×0.85",
                barrier_engine.db_path(),
                barrier_engine.START_CASH,
            ),
        ),
        (
            "barrier-no40",
            lambda: _read_paper_engine(
                "barrier-no40",
                "Барьеры — только No, вход ≥ 0,40",
                "/barrier-no40",
                "Те же сигналы · только No от 0,40",
                "Эксперимент: без дешёвого No",
                barrier_engine.db_path_no40(),
                barrier_engine.START_CASH,
            ),
        ),
        (
            "barrier-dip40",
            lambda: _read_paper_engine(
                "barrier-dip40",
                "Барьеры — только dip-No, вход ≥ 0,40",
                "/barrier-dip40",
                "Те же сигналы · только dip No от 0,40",
                "Эксперимент: без reach-No",
                barrier_engine.db_path_dip40(),
                barrier_engine.START_CASH,
            ),
        ),
        ("ai-paper", _read_ai_paper),
        ("bundle", _read_bundle),
        ("updown", _read_updown),
        ("updown-wide", _read_updown_wide),
        ("matches", _read_matches),
        ("events-paper", _read_events_paper),
        ("markets", lambda: _read_markets_auto(state, host)),
    )

    for key, fn in collectors:
        try:
            cards.append(fn())
        except Exception as exc:
            log.warning("home_summary %s failed: %r", key, exc)
            if key == "live":
                cards.append(_offline_card("live", "Реальный счёт", "/live", "live", "Ошибка чтения", 0.0, str(exc)[:80]))
            elif key == "barrier-live":
                cards.append(_offline_card(
                    "barrier-live", "Реальный Deribit IV (Счёт 2)", "/barrier-live", "live",
                    "Ошибка чтения", 0.0, str(exc)[:80],
                ))
            elif key == "weather-live":
                cards.append(_offline_card(
                    "weather-live", "Реальный погодный ансамбль (Счёт 3)", "/weather-live", "live", "Ошибка чтения", 0.0, str(exc)[:80],
                ))
            elif key == "pinnacle-live":
                cards.append(_offline_card(
                    "pinnacle-live", "Реальный Pinnacle CLV (Счёт 4)", "/pinnacle-live", "live", "Ошибка чтения", 0.0, str(exc)[:80],
                ))
            elif key == "momoney-live":
                cards.append(_offline_card(
                    "momoney-live", "Реальный momoney (Счёт 3)", "/momoney-live", "live", "Ошибка чтения", 0.0, str(exc)[:80],
                ))
            else:
                cards.append(_offline_card(key, key, f"/{key}", "paper", "Ошибка чтения", 0.0, str(exc)[:80]))

    now_ts = time.time()
    for c in cards:
        c["runningSec"] = _running_sec(c.get("startedAt"), now_ts)
        c["perf"] = _compact_perf(c.get("start"), c.get("pnl"), c.get("startedAt"), now_ts)

    paper_cards = [c for c in cards if c["mode"] == "paper" and c["available"]]
    live_cards = [c for c in cards if c["mode"] == "live" and c["available"]]
    trading_cards = paper_cards + live_cards
    markets_card = next((c for c in cards if c["key"] == "markets"), None)

    paper_start = sum(float(c["start"] or 0.0) for c in paper_cards)
    paper_equity = sum(float(c["equity"] or 0.0) for c in paper_cards)
    paper_cash = sum(float(c["cash"] or 0.0) for c in paper_cards)
    paper_locked = sum(float(c["locked"] or 0.0) for c in paper_cards)
    paper_pnl = paper_equity - paper_start
    paper_open_pos = sum(int(c["openPositions"] or 0) for c in paper_cards)
    paper_open_ord = sum(int(c["openOrders"] or 0) for c in paper_cards)
    paper_closed = sum(int(c["closedCount"] or 0) for c in paper_cards)
    paper_wins = sum(int(c["wins"] or 0) for c in paper_cards)

    live_start = sum(float(c["start"] or 0.0) for c in live_cards)
    live_equity = sum(float(c["equity"] or 0.0) for c in live_cards)
    live_pnl = live_equity - live_start
    live_active = sum(1 for c in live_cards if c.get("status") == "active")
    live_enabled = live_active > 0
    # Кошелёк _2 принадлежит barrier-live (реал Deribit IV, бывший fountaim/p_fair+),
    # Счёт 3 общий для weather-live и momoney-live — один кошелёк не суммируем дважды.
    # Архивы justdance (live_copy_2) и fountaim (live_copy_3) больше не торгуют.
    wallet_by_slot: dict[str, float] = {}
    for c in live_cards:
        wb = c.get("walletBalance")
        if wb is None:
            continue
        key = c.get("key")
        if key in ("pfair-live", "barrier-live"):
            slot_key = "2"
        elif key in ("weather-live", "momoney-live"):
            slot_key = "3"
        elif key == "pinnacle-live":
            slot_key = "4"
        else:
            slot_key = str(key or "")
        if slot_key not in wallet_by_slot or c.get("status") == "active":
            wallet_by_slot[slot_key] = float(wb)
    live_wallets = list(wallet_by_slot.values())
    live_wallet = round(sum(live_wallets), 2) if live_wallets else None
    if len(live_wallets) >= 2:
        live_wallet_note = "кошельки " + " + ".join(f"${value:.2f}" for value in live_wallets)
    elif len(live_wallets) == 1:
        live_wallet_note = f"кошелёк ${live_wallets[0]:.2f}"
    else:
        live_wallet_note = ""

    def _earliest_iso(items: list[dict[str, Any]]) -> str | None:
        best_ts = None
        best_iso = None
        for item in items:
            raw = item.get("startedAt")
            ts = _parse_ts(raw)
            if ts is not None and (best_ts is None or ts < best_ts):
                best_ts = ts
                best_iso = raw
        return best_iso

    paper_started_at = _earliest_iso(paper_cards)
    live_started_at = _earliest_iso(live_cards)
    system_started_at = _earliest_iso(trading_cards) or _earliest_iso(cards)
    markets_started_at = markets_card.get("startedAt") if markets_card else None

    profitable_cnt = sum(1 for c in trading_cards if (c.get("pnl") or 0.0) > 0)
    best_pnl_card = max(trading_cards, key=lambda c: float(c.get("pnl") or -1e9), default=None)
    best_roi_card = max(
        [c for c in trading_cards if c.get("roiPct") is not None],
        key=lambda c: float(c["roiPct"]),
        default=None,
    )
    total_closed_tr = sum(int(c.get("closedCount") or 0) for c in trading_cards)
    total_wins_tr = sum(int(c.get("wins") or 0) for c in trading_cards)

    gen_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    return {
        "generatedAt": _now_iso(),
        "genMs": gen_ms,
        "cacheTtlSec": int(CACHE_TTL),
        "system": {
            "startedAt": system_started_at,
            "runningSec": _running_sec(system_started_at, now_ts),
            "marketsStartedAt": markets_started_at,
            "marketsRunningSec": _running_sec(markets_started_at, now_ts),
            "serverUptimeSec": max(0, int(now_ts - _PROCESS_START)),
            "tradingStrategies": len(trading_cards),
            "profitableCount": profitable_cnt,
            "totalClosed": total_closed_tr,
            "totalWins": total_wins_tr,
            "winratePct": _winrate(total_wins_tr, total_closed_tr),
            "paperPerf": _compact_perf(paper_start, paper_pnl, paper_started_at, now_ts),
            "livePerf": _compact_perf(live_start, live_pnl, live_started_at, now_ts),
            "bestByPnl": (
                {
                    "title": best_pnl_card["title"],
                    "href": best_pnl_card["href"],
                    "pnl": best_pnl_card["pnl"],
                    "roiPct": best_pnl_card["roiPct"],
                }
                if best_pnl_card
                else None
            ),
            "bestByRoi": (
                {
                    "title": best_roi_card["title"],
                    "href": best_roi_card["href"],
                    "pnl": best_roi_card["pnl"],
                    "roiPct": best_roi_card["roiPct"],
                }
                if best_roi_card
                else None
            ),
        },
        "totals": {
            "paper": {
                "strategies": len(paper_cards),
                "start": round(paper_start, 2),
                "equity": round(paper_equity, 2),
                "cash": round(paper_cash, 2),
                "locked": round(paper_locked, 2),
                "pnl": round(paper_pnl, 2),
                "roiPct": _roi_pct(paper_pnl, paper_start),
                "openPositions": paper_open_pos,
                "openOrders": paper_open_ord,
                "closedCount": paper_closed,
                "wins": paper_wins,
                "winratePct": _winrate(paper_wins, paper_closed),
            },
            "live": {
                "enabled": live_enabled,
                "count": len(live_cards),
                "activeCount": live_active,
                "start": round(live_start, 2),
                "equity": round(live_equity, 2),
                "pnl": round(live_pnl, 2),
                "roiPct": _roi_pct(live_pnl, live_start),
                "walletBalance": live_wallet,
                "walletNote": live_wallet_note,
            },
            "markets": {
                "count": markets_card.get("marketsCount", 0) if markets_card else 0,
                "verified": markets_card.get("verifiedCount", 0) if markets_card else 0,
                "autoRunning": markets_card.get("autoRunning", False) if markets_card else False,
            },
        },
        "strategies": cards,
    }


def build_home_summary(state: dict, host, force: bool = False) -> dict[str, Any]:
    global _CACHE_AT, _CACHE_PAYLOAD
    now = time.monotonic()
    with _LOCK:
        age = now - _CACHE_AT
        if _CACHE_PAYLOAD is not None:
            if not force and age < CACHE_TTL:
                return {**_CACHE_PAYLOAD, "cached": True, "cacheAgeSec": round(age, 1)}
            if force and age < MIN_FORCE_INTERVAL:
                return {**_CACHE_PAYLOAD, "cached": True, "cacheAgeSec": round(age, 1)}

        payload = _collect_fresh(state, host)
        _CACHE_PAYLOAD = payload
        _CACHE_AT = time.monotonic()
        return {**payload, "cached": False, "cacheAgeSec": 0.0}
