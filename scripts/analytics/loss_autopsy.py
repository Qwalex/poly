"""Вскрытие убытков одной стратегии (read-only).

    docker exec poly-app-1 python /tmp/analytics/loss_autopsy.py --strategy momoney --days 14
"""

from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, "/app")

from _common import (  # noqa: E402
    DEFAULT_DATA_DIR,
    STRATEGIES,
    columns,
    compute_metrics,
    fmt,
    open_ro,
    parse_ts,
    start_cash,
)


def load_rows(conn, key: str, days: float | None):
    cfg = STRATEGIES[key]
    cols = columns(conn, cfg["table"])
    dims = [d for d in cfg["dims"] if d in cols]
    sel = ", ".join(dims + [f"COALESCE(pnl, 0) AS pnl", "stake", f"{cfg['closed']} AS closed_at", f"{cfg['opened']} AS opened_at"])
    extra = [c for c in ("title", "slug", "start_ts") if c in cols]
    if extra:
        sel += ", " + ", ".join(extra)
    rows = conn.execute(f"SELECT {sel} FROM {cfg['table']} WHERE status = 'closed'").fetchall()
    import time

    cutoff = time.time() - days * 86400.0 if days else 0.0
    return dims, [r for r in rows if (parse_ts(r["closed_at"]) or 0.0) >= cutoff]


def group(rows, dim: str):
    agg = defaultdict(lambda: {"n": 0, "pnl": 0.0, "win": 0, "gp": 0.0, "gl": 0.0, "stake": 0.0})
    for r in rows:
        g = agg[str(r[dim])]
        p = float(r["pnl"] or 0.0)
        g["n"] += 1
        g["pnl"] += p
        g["win"] += p > 0
        g["gp"] += max(p, 0.0)
        g["gl"] += max(-p, 0.0)
        g["stake"] += float(r["stake"] or 0.0)
    return agg


def table(title: str, agg: dict, limit: int = 5) -> list[str]:
    out = [f"### {title}", "", "| Значение | N | WinRate % | PnL $ | PF | PnL/ставка % |", "|---|---|---|---|---|---|"]
    for name, g in sorted(agg.items(), key=lambda kv: kv[1]["pnl"])[:limit]:
        pf = g["gp"] / g["gl"] if g["gl"] > 0 else None
        roi = g["pnl"] / g["stake"] * 100 if g["stake"] > 0 else None
        out.append(
            f"| {name} | {g['n']} | {fmt(g['win'] / g['n'] * 100, 1)} | {fmt(g['pnl'])} | {fmt(pf)} | {fmt(roi, 1)} |"
        )
    return out + [""]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--strategy", required=True, choices=list(STRATEGIES))
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    ap.add_argument("--days", type=float, default=None)
    ap.add_argument("--top", type=int, default=5, help="сколько самых дорогих потерь показать")
    ap.add_argument("--limit", type=int, default=5, help="строк в каждой таблице (худшие сверху)")
    ap.add_argument("--all", action="store_true", help="показать все строки таблиц")
    args = ap.parse_args()

    cfg = STRATEGIES[args.strategy]
    conn = open_ro(Path(args.data_dir) / cfg["db"])
    if conn is None:
        sys.exit(f"нет базы {cfg['db']}")
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    dims, rows = load_rows(conn, args.strategy, args.days)
    if not rows:
        print("Закрытых наблюдений нет.")
        return

    start = start_cash(args.strategy, conn, None)
    units = [
        {"pnl": float(r["pnl"]), "stake": float(r["stake"] or 0), "closed_ts": parse_ts(r["closed_at"]), "opened_ts": None}
        for r in rows
    ]
    units.sort(key=lambda u: u["closed_ts"] or 0.0)
    m = compute_metrics(units, start)
    out = [
        f"# Вскрытие убытков: {cfg['title']}",
        "",
        f"N={m['n']} · PnL={fmt(m['pnl'])} · PF={fmt(m['pf'])} · WinRate={fmt(m['winrate'], 1)}% · "
        f"avg win={fmt(m['avg_win'])} · avg loss={fmt(m['avg_loss'])} · MaxDD={fmt(m['max_dd'])} "
        f"({fmt(m['max_dd_pct'], 1)}%) · серия минусов={m['losing_streak']}",
        "",
    ]
    if cfg["unit"] == "window":
        out += ["_Примечание: в таблицах ниже строки = позиции (ноги), а N и вердикт в аудите считаются по окнам._", ""]

    lim = 10**6 if args.all else args.limit
    for d in dims:
        out += table(f"По `{d}` (худшие сверху)", group(rows, d), limit=lim)

    by_hour = defaultdict(lambda: {"n": 0, "pnl": 0.0, "win": 0, "gp": 0.0, "gl": 0.0, "stake": 0.0})
    for r in rows:
        ts = parse_ts(r["closed_at"])
        if ts is None:
            continue
        h = datetime.fromtimestamp(ts, timezone.utc).strftime("%H")
        p = float(r["pnl"] or 0.0)
        g = by_hour[h]
        g["n"] += 1
        g["pnl"] += p
        g["win"] += p > 0
        g["gp"] += max(p, 0.0)
        g["gl"] += max(-p, 0.0)
        g["stake"] += float(r["stake"] or 0.0)
    out += table("По часу закрытия UTC (худшие сверху)", by_hour, limit=lim)

    worst = sorted(rows, key=lambda r: float(r["pnl"] or 0.0))[: args.top]
    out += [f"### Топ-{args.top} самых дорогих потерь", "", "| PnL $ | Ставка $ | Закрыто | Описание |", "|---|---|---|---|"]
    for r in worst:
        keys = r.keys()
        label = next((str(r[k]) for k in ("title", "slug") if k in keys and r[k]), "")
        ts = parse_ts(r["closed_at"])
        when = datetime.fromtimestamp(ts, timezone.utc).strftime("%m-%d %H:%M") if ts else "—"
        out.append(f"| {fmt(float(r['pnl']))} | {fmt(float(r['stake'] or 0))} | {when} | {label[:70]} |")

    total_loss = sum(-float(r["pnl"]) for r in rows if float(r["pnl"] or 0) < 0)
    top_loss = sum(-float(r["pnl"]) for r in worst if float(r["pnl"] or 0) < 0)
    if total_loss > 0:
        out += ["", f"Топ-{args.top} потерь = {top_loss / total_loss * 100:.1f}% всего валового убытка ({fmt(total_loss)} $)."]
    print("\n".join(out))


if __name__ == "__main__":
    main()
