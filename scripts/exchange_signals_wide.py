"""Тридцать пять стратегий trade против всей истории окон BTC.

Отбор зафиксирован до просмотра Polymarket: прогон со статусом done и историей
не короче 1000 дней, по одной строке на strategy_key — с большей устойчивостью,
при равенстве с большим числом сделок BTC. Прибыль после комиссии Bybit не
требуется. Один вход — первое окно, которое стартовало после сигнала и до
закрытия сделки. Доходность считается по первой середине, без комиссии биржи.
Живые правила не меняет.
"""

from __future__ import annotations

import bisect
import json
import math
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

TRAIN_SHARE = 2 / 3
BASE = "https://46.8.179.148/api/windows"
POLY = {"240": "4h", "120": "1h", "60": "1h", "15": "15m", "5": "5m"}
SERIES = {"4h": 1760515200, "1h": 1748390400, "15m": 1760704200, "5m": 1763683200}
CACHE = os.path.join(os.environ.get("TEMP", "."), "polyhistory_windows")

SELECT = """
SELECT json_agg(row_to_json(q)) FROM (
  SELECT id, strategy_key, timeframe,
         (stats->'stability'->>'score')::int AS stab,
         (per_symbol->'BTCUSDT'->'stats'->>'trades')::int AS btc_n,
         (per_symbol->'BTCUSDT'->'stats'->>'return_pct')::float AS btc_ret
  FROM (
    SELECT DISTINCT ON (strategy_key) *
    FROM backtests
    WHERE status = 'done' AND days >= 1000
      AND COALESCE((per_symbol->'BTCUSDT'->'stats'->>'trades')::int, 0) > 0
    ORDER BY strategy_key,
             (stats->'stability'->>'score')::int DESC NULLS LAST,
             (per_symbol->'BTCUSDT'->'stats'->>'trades')::int DESC,
             id DESC
  ) picked
  ORDER BY (stats->'stability'->>'score')::int DESC, id
) q;
"""


def psql(sql: str) -> str:
    raw = subprocess.check_output(
        ["docker", "exec", "trade-db-1", "psql", "-U", "trade", "-d", "trade", "-t", "-A", "-c", sql]
    )
    return raw.decode()


def selected() -> list[dict]:
    return json.loads(psql(SELECT))


def stored_trades(ids: list[int]) -> dict[int, list[dict]]:
    sql = (
        "SELECT json_object_agg(id::text, trades) FROM ("
        "SELECT b.id, json_agg(json_build_object("
        "'side', t->>'side', 'opened_at', (t->>'opened_at')::bigint, 'closed_at', (t->>'closed_at')::bigint"
        ") ORDER BY (t->>'opened_at')::bigint) AS trades "
        "FROM backtests b, json_array_elements(b.trades) t "
        f"WHERE b.id IN ({','.join(str(i) for i in ids)}) AND t->>'symbol' = 'BTCUSDT' GROUP BY b.id) s;"
    )
    payload = json.loads(psql(sql))
    return {int(k): v for k, v in payload.items()}


def fetch_windows(poly: str) -> list[dict]:
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, f"{poly}.json")
    if os.path.exists(path) and os.path.getsize(path) > 1000:
        with open(path, encoding="utf-8") as handle:
            rows = json.load(handle)
        print(f"{poly}: cache {len(rows)}", file=sys.stderr)
        return rows
    start = SERIES[poly]
    rows, before, pages = [], None, 0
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
        for row in page:
            if row.get("outcome") in ("up", "down") and row["start_ts"] >= start:
                quote = row.get("up_first")
                rows.append({"start_ts": row["start_ts"], "outcome": row["outcome"], "up_first": quote})
        pages += 1
        before = page[-1]["start_ts"]
        if pages % 20 == 0:
            print(f"{poly}: page {pages}, kept {len(rows)}", file=sys.stderr)
        if before <= start or len(page) < 500:
            break
    unique, seen = [], set()
    for row in sorted(rows, key=lambda r: r["start_ts"]):
        if row["start_ts"] in seen:
            continue
        seen.add(row["start_ts"])
        unique.append(row)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(unique, handle)
    print(f"{poly}: fetched {len(unique)}", file=sys.stderr)
    return unique


def summarize(rows: list[dict]) -> dict:
    n = len(rows)
    wins = sum(1 for r in rows if r["hit"])
    rets = [((1.0 if r["hit"] else 0.0) / r["price"]) - 1 for r in rows if r["price"] is not None]
    mean = sum(rets) / len(rets) if rets else None
    lo = None
    if len(rets) > 1 and mean is not None:
        sd = math.sqrt(sum((x - mean) ** 2 for x in rets) / (len(rets) - 1))
        lo = mean - 1.96 * sd / math.sqrt(len(rets))
    return {
        "n": n,
        "wins": wins,
        "rate": (wins / n) if n else None,
        "priced": len(rets),
        "roi": mean,
        "roi_lo": lo,
        "pnl": sum(rets) if rets else None,
    }


def observe(trades: list[dict], windows: list[dict]) -> tuple[list[dict], int]:
    starts = [row["start_ts"] for row in windows]
    cut = windows[int(len(windows) * TRAIN_SHARE)]["start_ts"]
    rows = []
    for trade in trades:
        opened, closed = trade["opened_at"] // 1000, trade["closed_at"] // 1000
        index = bisect.bisect_right(starts, opened)
        if index >= len(windows) or starts[index] >= closed:
            continue
        window = windows[index]
        quote = window.get("up_first")
        ok = isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1
        side = "up" if trade["side"] == "long" else "down"
        price = None
        if ok:
            price = quote if side == "up" else 1 - quote
            if not 0 < price < 1:
                price = None
        rows.append({
            "start_ts": window["start_ts"],
            "hit": side == window["outcome"],
            "price": price,
            "part": "fit" if window["start_ts"] < cut else "test",
        })
    return rows, cut


def flat_up(windows: list[dict], cut: int) -> dict:
    rows = []
    for window in windows:
        quote = window.get("up_first")
        ok = isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1
        rows.append({
            "hit": window["outcome"] == "up",
            "price": quote if ok else None,
            "part": "fit" if window["start_ts"] < cut else "test",
        })
    return {"all": summarize(rows), "test": summarize([r for r in rows if r["part"] == "test"])}


def main() -> None:
    runs = selected()
    print(f"strategies {len(runs)}", file=sys.stderr)
    books = stored_trades([run["id"] for run in runs])
    windows: dict[str, list[dict]] = {}
    lines = []
    baselines: dict[str, dict] = {}
    for run in runs:
        poly = POLY[run["timeframe"]]
        if poly not in windows:
            windows[poly] = fetch_windows(poly)
            baselines[poly] = flat_up(windows[poly], windows[poly][int(len(windows[poly]) * TRAIN_SHARE)]["start_ts"])
        book = books.get(run["id"], [])
        rows, cut = observe(book, windows[poly])
        full = summarize(rows)
        test = summarize([r for r in rows if r["part"] == "test"])
        fit = summarize([r for r in rows if r["part"] == "fit"])
        lines.append({
            "id": run["id"], "key": run["strategy_key"], "bar": run["timeframe"], "windows": poly,
            "stab": run["stab"], "btc_ret": run["btc_ret"], "btc_trades": run["btc_n"],
            "stored": len(book), "split_at": cut,
            "all": full, "fit": fit, "test": test,
        })
    print(json.dumps({"baselines": baselines, "runs": lines}, ensure_ascii=False))


if __name__ == "__main__":
    main()
