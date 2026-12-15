"""Аудит копитрейдинга по лидерам: исполнение, пропуски, проскальзывание, PnL (read-only).

    docker exec poly-app-1 python /tmp/analytics/copy_slippage_audit.py --days 14
"""

from __future__ import annotations

import argparse
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, "/app")

from _common import DEFAULT_DATA_DIR, MIN_N, fmt, open_ro, parse_ts  # noqa: E402


# Решения в signals.decision, при которых бумажная сделка реально исполнена (проверено по copytrade.sqlite).
FILLED_DECISIONS = {"opened", "added", "closed", "partial_closed"}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    ap.add_argument("--days", type=float, default=None)
    ap.add_argument("--active-only", action="store_true", help="скрыть лидеров без закрытых и открытых позиций")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]

    conn = open_ro(Path(args.data_dir) / "copytrade.sqlite")
    if conn is None:
        sys.exit("нет copytrade.sqlite")
    cutoff = time.time() - args.days * 86400.0 if args.days else 0.0

    sig = defaultdict(lambda: {"total": 0, "filled": 0, "skipped": 0, "slip": [], "reasons": defaultdict(int)})
    names: dict[str, str] = {}
    for r in conn.execute(
        "SELECT wallet, leader_name, decision, reason, slippage, created_at, side FROM signals"
    ):
        if (parse_ts(r["created_at"]) or 0.0) < cutoff:
            continue
        w = (r["wallet"] or "").lower()
        names[w] = r["leader_name"] or names.get(w) or w[:8]
        g = sig[w]
        g["total"] += 1
        if (r["decision"] or "").lower() in FILLED_DECISIONS:
            g["filled"] += 1
            if r["slippage"] is not None and (r["side"] or "").upper() == "BUY":
                g["slip"].append(float(r["slippage"]))
        else:
            g["skipped"] += 1
            g["reasons"][(r["reason"] or r["decision"] or "?")[:40]] += 1

    pos = defaultdict(lambda: {"n": 0, "pnl": 0.0, "gp": 0.0, "gl": 0.0, "win": 0, "open": 0})
    for r in conn.execute(
        "SELECT LOWER(leader_wallet) AS w, status, COALESCE(pnl, 0) AS pnl, closed_at FROM positions"
    ):
        g = pos[r["w"]]
        if r["status"] == "open":
            g["open"] += 1
            continue
        if (parse_ts(r["closed_at"]) or 0.0) < cutoff:
            continue
        p = float(r["pnl"])
        g["n"] += 1
        g["pnl"] += p
        g["win"] += p > 0
        g["gp"] += max(p, 0.0)
        g["gl"] += max(-p, 0.0)

    wallets = sorted(set(sig) | set(pos), key=lambda w: pos[w]["pnl"])
    if args.active_only:
        wallets = [w for w in wallets if pos[w]["n"] or pos[w]["open"]]
    print(f"# Аудит копирования ({'последние %g дн.' % args.days if args.days else 'всё время'})\n")
    print("| Лидер | Сигналов | Исполнено % | Проскальз. avg/med ¢ | Закрыто | WinRate % | PnL $ | PF | Открыто | Рекомендация |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for w in wallets:
        s, p = sig[w], pos[w]
        fill = s["filled"] / s["total"] * 100 if s["total"] else None
        slip = s["slip"]
        slip_txt = f"{statistics.mean(slip) * 100:.2f} / {statistics.median(slip) * 100:.2f}" if slip else "—"
        pf = p["gp"] / p["gl"] if p["gl"] > 0 else None
        if p["n"] < MIN_N:
            rec = f"наблюдать (n={p['n']}<{MIN_N})"
        elif p["pnl"] < 0 or (pf is not None and pf < 0.95):
            rec = "кандидат на исключение"
        elif pf is not None and pf >= 1.25:
            rec = "держать"
        else:
            rec = "наблюдать"
        print(
            f"| {names.get(w, w[:8])} | {s['total']} | {fmt(fill, 1)} | {slip_txt} | {p['n']} | "
            f"{fmt(p['win'] / p['n'] * 100 if p['n'] else None, 1)} | {fmt(p['pnl'])} | {fmt(pf)} | {p['open']} | {rec} |"
        )

    print("\n## Причины пропусков (топ-5 по лидеру)\n")
    for w in wallets:
        rs = sorted(sig[w]["reasons"].items(), key=lambda kv: -kv[1])[: 3 if args.active_only else 5]
        if rs:
            print(f"- **{names.get(w, w[:8])}**: " + "; ".join(f"{k} ×{v}" for k, v in rs))
    print(
        "\n_Закрытые PnL по лидеру — по позициям. Исполнено = decision in "
        f"{sorted(FILLED_DECISIONS)}; остальные решения считаются пропусками._"
    )


if __name__ == "__main__":
    main()
