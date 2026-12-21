"""Сверка реальной погоды (weather_live.sqlite) с бумажной (weather.sqlite) на одних рынках.

Read-only. Единица наблюдения — закрытая сделка (token_id) реальной книги; для каждой
находится такая же сделка бумаги по (condition_id, side, entry/close время).

Запуск внутри контейнера:
    docker exec poly-app-1 python /tmp/analytics/weather_live_compare.py
    docker exec poly-app-1 python /tmp/analytics/weather_live_compare.py --data-dir /app/data --format json
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path

DEFAULT_DATA_DIR = "/app/data"
MIN_CONFIRM = 30
CHECK_LIVE_KEYS = ("win", "loss", "stop", "void")


def _ro(path: Path):
    import sqlite3
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _has_table(conn, name: str) -> bool:
    return bool(conn.execute("select 1 from sqlite_master where type='table' and name=?", (name,)).fetchone())


def _live_rows(conn) -> list[dict]:
    if not _has_table(conn, "positions"):
        return []
    return [dict(r) for r in conn.execute(
        """select condition_id, token_id, city, bucket_label, side, price, shares, stake, fee,
                  mark, opened_at, status, closed_at, close_price, pnl, close_reason, order_id
           from positions where status = 'closed'"""
    ).fetchall()]


def _paper_rows(conn) -> list[dict]:
    if not _has_table(conn, "paper_bets"):
        return []
    return [dict(r) for r in conn.execute(
        """select condition_id, city, target_date, bucket_label, side, trigger, entry_px,
                  p_ens_entry, stake, shares, fee, mark, opened_at, status, close_reason,
                  closed_at, close_px, pnl, fill_reason
           from paper_bets where status in ('closed', 'void')"""
    ).fetchall()]


def compare(data_dir: Path) -> dict:
    live_path = data_dir / "weather_live.sqlite"
    paper_path = data_dir / "weather.sqlite"
    out: dict = {
        "minConfirm": MIN_CONFIRM,
        "live": {"closed": 0, "realizedPnl": 0.0, "fills": {}, "stops": 0},
        "paper": {"closed": 0, "realizedPnl": 0.0, "byReason": {}},
        "overlap": {"matched": 0, "liveOnly": 0, "paperOnly": 0},
        "execution": {},
        "liveReasons": {},
        "paperReasons": {},
        "notes": [],
    }
    lconn = _ro(live_path)
    if lconn is None:
        out["notes"].append("weather_live.sqlite не найден")
        return out
    pconn = _ro(paper_path)
    try:
        live_closed = _live_rows(lconn)
        paper_closed = _paper_rows(pconn) if pconn is not None else []
        out["live"]["closed"] = len(live_closed)
        out["live"]["realizedPnl"] = round(sum(float(r["pnl"] or 0.0) for r in live_closed), 4)
        lreasons: dict[str, int] = {}
        for r in live_closed:
            k = str(r.get("close_reason") or "unknown")
            lreasons[k] = lreasons.get(k, 0) + 1
        out["liveReasons"] = lreasons
        out["live"]["stops"] = lreasons.get("model_stop", 0)
        out["paper"]["closed"] = len(paper_closed)
        out["paper"]["realizedPnl"] = round(sum(float(r["pnl"] or 0.0) for r in paper_closed), 4)
        preasons: dict[str, int] = {}
        for r in paper_closed:
            k = str(r.get("close_reason") or "unknown")
            preasons[k] = preasons.get(k, 0) + 1
        out["paperReasons"] = preasons

        # Исполнение реальных заявок: сколько ордеров дошли до филла и на какую долю объёма.
        orders = []
        if _has_table(lconn, "live_orders"):
            orders = [dict(r) for r in lconn.execute(
                "select shares, filled_shares, status, reason, limit_px, fill_px, side, city, bucket_label from live_orders"
            ).fetchall()]
        by_status: dict[str, int] = {}
        filled_full = 0
        filled_part = 0
        for o in orders:
            st = str(o.get("status") or "unknown")
            by_status[st] = by_status.get(st, 0) + 1
            sh = float(o.get("shares") or 0.0)
            fs = float(o.get("filled_shares") or 0.0)
            if fs <= 0.05:
                continue
            if sh > 0 and fs + 0.05 < sh:
                filled_part += 1
            else:
                filled_full += 1
        out["execution"] = {
            "orders": len(orders),
            "byStatus": by_status,
            "filledFull": filled_full,
            "filledPartial": filled_part,
            "fillRate": round(
                (filled_full + filled_part) / len(orders), 4
            ) if orders else None,
        }

        # Сопоставление по (condition_id, side, bucket_label).
        # Частичные стопы создают несколько закрытых строк на одну позицию — агрегируем их.
        def _agg_live(rows: list[dict]) -> dict[tuple[str, str, str], dict]:
            grouped: dict[tuple[str, str, str], dict] = {}
            for r in rows:
                key = (str(r["condition_id"]), str(r["side"]), str(r["bucket_label"]))
                sh = float(r.get("shares") or 0.0)
                st = float(r.get("stake") or 0.0)
                px = float(r.get("price") or 0.0)
                pnl = float(r.get("pnl") or 0.0)
                fee = float(r.get("fee") or 0.0)
                cur = grouped.get(key)
                if cur is None:
                    grouped[key] = {
                        "shares": sh,
                        "stake": st,
                        "weighted_px": px * sh,
                        "pnl": pnl,
                        "fee": fee,
                        "price": px,
                    }
                else:
                    cur["shares"] += sh
                    cur["stake"] += st
                    cur["weighted_px"] += px * sh
                    cur["pnl"] += pnl
                    cur["fee"] += fee
                    cur["price"] = (cur["weighted_px"] / cur["shares"]) if cur["shares"] > 1e-9 else px
            return grouped

        live_map = _agg_live(live_closed)
        paper_map = {(str(r["condition_id"]), str(r["side"]), str(r["bucket_label"])): r for r in paper_closed}
        live_keys = set(live_map.keys())
        paper_keys = set(paper_map.keys())
        overlap = live_keys & paper_keys
        out["overlap"] = {
            "matched": len(overlap),
            "liveOnly": len(live_keys - paper_keys),
            "paperOnly": len(paper_keys - live_keys),
        }

        # Сравнение исполнения: цена входа live vs paper (entry_px) и комиссия.
        diffs_px: list[float] = []
        diffs_pnl: list[float] = []
        for key in overlap:
            lr = live_map[key]
            pr = paper_map[key]
            diffs_px.append(float(lr["price"]) - float(pr["entry_px"]))
            diffs_pnl.append(float(lr["pnl"] or 0.0) - float(pr["pnl"] or 0.0))

        def _med(vals: list[float]) -> float | None:
            return round(statistics.median(vals), 4) if vals else None

        out["execution"]["entryPxDiff"] = {
            "n": len(diffs_px),
            "median": _med(diffs_px),
            "mean": round(sum(diffs_px) / len(diffs_px), 4) if diffs_px else None,
        }
        out["execution"]["pnlDiff"] = {
            "n": len(diffs_pnl),
            "median": _med(diffs_pnl),
            "sum": round(sum(diffs_pnl), 4) if diffs_pnl else None,
        }
        if len(live_closed) < MIN_CONFIRM:
            out["notes"].append(
                f"выборка реальных закрытых сделок {len(live_closed)} < {MIN_CONFIRM}: вывод о подтверждении не делается"
            )
        # Частичные филлы: если их много, бумага «весь объём за 1¢» оптимистичнее реала.
        if orders and filled_part + filled_full:
            out["notes"].append(
                f"реальных исполненных заявок: полных {filled_full}, частичных {filled_part}"
            )
        return out
    finally:
        lconn.close()
        if pconn is not None:
            pconn.close()


def render(data: dict) -> str:
    lines = ["# Сверка погоды: реал vs бумага", ""]
    live, paper = data.get("live", {}), data.get("paper", {})
    lines += [
        f"- Реал (`weather_live`): закрыто {live.get('closed', 0)}, PnL ${live.get('realizedPnl', 0):.2f}, стопов {live.get('stops', 0)}",
        f"- Бумага (`weather`): закрыто {paper.get('closed', 0)}, PnL ${paper.get('realizedPnl', 0):.2f}",
        f"- Совпавшие рынки (condition_id+side+bucket): {data.get('overlap', {}).get('matched', 0)}; "
        f"только реал: {data.get('overlap', {}).get('liveOnly', 0)}; только бумага: {data.get('overlap', {}).get('paperOnly', 0)}",
    ]
    ex = data.get("execution") or {}
    if ex:
        lines += [
            "",
            "## Исполнение реальных лимиток",
            f"- Заявок: {ex.get('orders', 0)}, статусы: {ex.get('byStatus', {})}",
            f"- Полных филлов: {ex.get('filledFull', 0)}, частичных: {ex.get('filledPartial', 0)}, доля филла: {ex.get('fillRate')}",
            f"- Разница цены входа live−paper (n={ex.get('entryPxDiff', {}).get('n', 0)}): "
            f"median {ex.get('entryPxDiff', {}).get('median')}, mean {ex.get('entryPxDiff', {}).get('mean')}",
            f"- Разница PnL live−paper: median {ex.get('pnlDiff', {}).get('median')}, "
            f"sum {ex.get('pnlDiff', {}).get('sum')}",
        ]
    if data.get("liveReasons"):
        lines += ["", f"Причины закрытия реала: {data['liveReasons']}"]
    if data.get("paperReasons"):
        lines += [f"Причины закрытия бумаги: {data['paperReasons']}"]
    notes = data.get("notes") or []
    if notes:
        lines += ["", "## Заметки"] + [f"- {n}" for n in notes]
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    ap.add_argument("--format", choices=["md", "json"], default="md")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    data = compare(Path(args.data_dir))
    text = json.dumps(data, ensure_ascii=False, indent=2, default=str) if args.format == "json" else render(data)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    else:
        sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
        print(text)


if __name__ == "__main__":
    main()
