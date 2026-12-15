"""Единый read-only аудит всех стратегий polyhistory.

Запуск внутри контейнера:
    docker exec poly-app-1 python /tmp/analytics/audit_all.py --days 7 --format md
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, "/app")

from _common import (  # noqa: E402
    DEFAULT_DATA_DIR,
    STRATEGIES,
    compute_metrics,
    filter_since,
    fmt,
    load_closed_units,
    open_ro,
    open_state,
    start_cash,
    verdict,
)

ICON = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}


def audit_one(key: str, data_dir: Path, days: float | None, start_override: float | None) -> dict:
    cfg = STRATEGIES[key]
    conn = open_ro(data_dir / cfg["db"])
    if conn is None:
        return {"key": key, "title": cfg["title"], "error": f"нет базы {cfg['db']}"}
    try:
        start = start_cash(key, conn, start_override)
        units_all = load_closed_units(conn, key)
        units = filter_since(units_all, days)
        m = compute_metrics(units, start)
        m_all = compute_metrics(units_all, start)
        op = open_state(conn, key)
        v, why = verdict(m)
        return {
            "key": key,
            "title": cfg["title"],
            "unit": "окон" if cfg["unit"] == "window" else "сделок",
            "start": start,
            "open": op,
            "unrealized": op["value"] - op["cost"],
            "metrics": m,
            "metrics_all_time": m_all,
            "verdict": v,
            "why": why,
        }
    finally:
        conn.close()


def render_compact(results: list[dict], days: float | None) -> str:
    scope = f"{days:g}д" if days else "всё время"
    lines = [f"Аудит ({scope}): стратегия | вердикт | N | Realized$ | PF | DD% | без топ-2 | CI95lo | причина"]
    for r in results:
        if "error" in r:
            lines.append(f"{r['title']} | ⚪ {r['error']}")
            continue
        m = r["metrics"]
        lines.append(
            f"{r['title']} | {ICON[r['verdict']]} | {m['n']} | {fmt(m['pnl'])} | {fmt(m['pf'])} | "
            f"{fmt(m['max_dd_pct'], 1)} | {fmt(m['pnl_wo_top2'])} | {fmt(m['ci_lo'], 3)} | {r['why']}"
        )
    return "\n".join(lines)


def render_md(results: list[dict], days: float | None) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    scope = f"последние {days:g} дн." if days else "всё время"
    lines = [f"# Аудит стратегий ({now}, {scope})", ""]
    lines.append(
        "| Стратегия | Вердикт | N | WinRate % | Realized $ | Unrealized $ | PF | Expectancy $ | Median $ | "
        "Avg win | Avg loss | MaxDD $ (%) | PnL без топ-2 | CI95 lo | Серия минусов | Открыто |"
    )
    lines.append("|" + "---|" * 16)
    for r in results:
        if "error" in r:
            lines.append(f"| {r['title']} | ⚪ {r['error']} |" + " |" * 14)
            continue
        m = r["metrics"]
        lines.append(
            f"| {r['title']} | {ICON[r['verdict']]} {r['verdict']} | {m['n']} {r['unit']} | {fmt(m['winrate'], 1)} | "
            f"{fmt(m['pnl'])} | {fmt(r['unrealized'])} | {fmt(m['pf'])} | {fmt(m['expectancy'], 3)} | "
            f"{fmt(m['median'], 3)} | {fmt(m['avg_win'])} | {fmt(m['avg_loss'])} | "
            f"{fmt(m['max_dd'])} ({fmt(m['max_dd_pct'], 1)}%) | {fmt(m['pnl_wo_top2'])} | {fmt(m['ci_lo'], 3)} | "
            f"{m['losing_streak']} | {r['open']['n']} |"
        )
    lines += ["", "## Причины вердиктов", ""]
    for r in results:
        if "error" not in r:
            m = r["metrics_all_time"]
            lines.append(
                f"- **{r['title']}** — {ICON[r['verdict']]} {r['why']}. "
                f"За всё время: N={m['n']}, PnL={fmt(m['pnl'])}, PF={fmt(m['pf'])}."
            )
    lines += [
        "",
        "_Realized — закрытые окна/сделки. Unrealized — оценка открытых по mark, прибылью не считается. "
        "Вердикт по правилам .clinerules/01-analytics-and-ops.md._",
    ]
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    ap.add_argument("--days", type=float, default=None, help="срез за последние N дней")
    ap.add_argument("--only", nargs="*", choices=list(STRATEGIES), help="ограничить набор стратегий")
    ap.add_argument("--start", type=float, default=None, help="переопределить стартовый банк")
    ap.add_argument("--format", choices=["md", "json"], default="md")
    ap.add_argument("--compact", action="store_true", help="короткая таблица в 1 строку на стратегию")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    keys = args.only or list(STRATEGIES)
    results = [audit_one(k, Path(args.data_dir), args.days, args.start) for k in keys]
    if args.format == "json":
        text = json.dumps(results, ensure_ascii=False, indent=2, default=str)
    elif args.compact:
        text = render_compact(results, args.days)
    else:
        text = render_md(results, args.days)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    else:
        sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
        print(text)


if __name__ == "__main__":
    main()
