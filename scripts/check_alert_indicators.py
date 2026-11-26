"""Сверка тренда, RSI и EMA в уведомлениях со свежими свечами бирж.

Binance — откуда пишутся минутные свечи, поэтому совпадение с ней проверяет запись.
Bybit качается отдельно: знак 15-минутного и часового хода должен совпасть, точные RSI — нет.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app import db  # noqa: E402
from app.model import RSI_EMA_LOOKBACK_SEC, RSI_EMA_SHORT_FIELDS, rsi_ema_snapshot  # noqa: E402
from app.timeframes import TIMEFRAMES  # noqa: E402

TRENDS = (("trend_15m", 15), ("trend_1h", 60), ("trend_4h", 240), ("trend_24h", 1440))
# Доли хода: 0.00005 = 0.005 процентного пункта. RSI — в пунктах 0–100.
TREND_TOL = 5e-5
RSI_TOL = 0.15
GAP_TOL = 2e-5
BYBIT_SIGN_MIN = 0.0002  # мельче этого знаки бирж не сравниваем


def _get(url: str, params: dict) -> dict | list:
    query = urllib.parse.urlencode(params)
    req = urllib.request.Request(url + "?" + query, headers={"User-Agent": "polyhistory-check"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())


def fetch_binance(start: int, end: int) -> list[tuple[int, float]]:
    """Минутные закрытия BTCUSDT, ts — открытие минуты, как в базе."""
    rows: list[tuple[int, float]] = []
    cursor = start
    while cursor <= end:
        payload = _get("https://api.binance.com/api/v3/klines", {
            "symbol": "BTCUSDT", "interval": "1m", "startTime": cursor * 1000,
            "endTime": end * 1000, "limit": 1000,
        })
        if not payload:
            break
        batch = [(int(k[0]) // 1000, float(k[4])) for k in payload]
        rows.extend(batch)
        nxt = batch[-1][0] + 60
        if nxt <= cursor or len(batch) < 1000:
            break
        cursor = nxt
        time.sleep(0.15)
    return _dedupe(rows)


def fetch_bybit(start: int, end: int) -> list[tuple[int, float]]:
    """Минутные закрытия спота Bybit. Ответ идёт от новых к старым."""
    rows: list[tuple[int, float]] = []
    cursor_end = end
    while cursor_end >= start:
        payload = _get("https://api.bybit.com/v5/market/kline", {
            "category": "spot", "symbol": "BTCUSDT", "interval": "1",
            "start": start * 1000, "end": cursor_end * 1000, "limit": 1000,
        })
        batch = payload.get("result", {}).get("list") or []
        if not batch:
            break
        parsed = [(int(k[0]) // 1000, float(k[4])) for k in batch]
        rows.extend(parsed)
        oldest = min(ts for ts, _ in parsed)
        if oldest <= start or len(batch) < 1000:
            break
        cursor_end = oldest - 60
        time.sleep(0.15)
    return _dedupe(rows)


def _dedupe(rows: list[tuple[int, float]]) -> list[tuple[int, float]]:
    by_ts: dict[int, float] = {}
    for ts, close in rows:
        if close > 0:
            by_ts[ts] = close
    return sorted(by_ts.items())


def _close_at(closes: dict[int, float], ts: int) -> float | None:
    return closes.get(ts) or closes.get(ts - 60)


def _trends(closes: dict[int, float], start_ts: int, at: int) -> dict[str, float | None]:
    ref = min(start_ts - 60, at // 60 * 60 - 60)
    now = _close_at(closes, ref)
    out = {}
    for name, minutes in TRENDS:
        past = _close_at(closes, ref - minutes * 60) if now else None
        out[name] = now / past - 1 if now and past else None
    return out


def _alerts(conn, since: int) -> list[dict]:
    rows = conn.execute(
        """SELECT start_ts, at, trend_15m, trend_1h, trend_4h, trend_24h,
                  rsi_1m, rsi_5m, rsi_15m, ema_gap_1m, ema_gap_5m, ema_gap_15m
           FROM alert_history WHERE at >= ? ORDER BY at""",
        (since,),
    ).fetchall()
    return [dict(r) for r in rows]


def _diff(stored, fresh) -> float | None:
    if stored is None or fresh is None:
        return None
    return abs(float(stored) - float(fresh))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hours", type=float, default=1)
    args = parser.parse_args()
    now = int(time.time())
    since = now - int(args.hours * 3600)
    found = []
    for tf in TIMEFRAMES.values():
        conn = db.connect(tf.db_path, init=False, shared=False)
        try:
            for row in _alerts(conn, since):
                row["tf"] = tf.key
                found.append(row)
        finally:
            conn.close()
    if not found:
        print(json.dumps({"since": since, "n": 0, "binance_bad": 0, "bybit_sign": 0}, ensure_ascii=False))
        return 0

    lo = min(r["at"] for r in found) - RSI_EMA_LOOKBACK_SEC - 120
    hi = max(r["at"] for r in found)
    binance = fetch_binance(lo, hi)
    bybit = fetch_bybit(lo, hi)
    b_ts = [t for t, _ in binance]
    b_px = [p for _, p in binance]
    b_map = dict(binance)
    y_ts = [t for t, _ in bybit]
    y_px = [p for _, p in bybit]
    y_map = dict(bybit)

    bad = []
    sign_gap = []
    missing_fresh = 0
    for row in found:
        fresh = rsi_ema_snapshot(b_ts, b_px, int(row["at"]))
        fresh.update(_trends(b_map, int(row["start_ts"]), int(row["at"])))
        other = _trends(y_map, int(row["start_ts"]), int(row["at"]))
        if fresh.get("rsi_1m") is None or fresh.get("trend_15m") is None:
            missing_fresh += 1
            continue
        fields = []
        for name in (*[k for k, _ in TRENDS], *RSI_EMA_SHORT_FIELDS):
            tol = TREND_TOL if name.startswith("trend_") else RSI_TOL if name.startswith("rsi_") else GAP_TOL
            delta = _diff(row.get(name), fresh.get(name))
            if delta is None or delta > tol:
                fields.append({
                    "field": name,
                    "stored": row.get(name),
                    "binance": fresh.get(name),
                    "delta": delta,
                })
        if fields:
            bad.append({"tf": row["tf"], "start_ts": row["start_ts"], "at": row["at"], "fields": fields})
        for name in ("trend_15m", "trend_1h"):
            left, right = fresh.get(name), other.get(name)
            if left is None or right is None:
                continue
            if abs(left) < BYBIT_SIGN_MIN or abs(right) < BYBIT_SIGN_MIN:
                continue
            if (left > 0) != (right > 0):
                sign_gap.append({
                    "tf": row["tf"], "start_ts": row["start_ts"], "field": name,
                    "binance": left, "bybit": right,
                })

    report = {
        "since": since,
        "n": len(found),
        "binance_bars": len(binance),
        "bybit_bars": len(bybit),
        "missing_fresh": missing_fresh,
        "binance_bad": len(bad),
        "bybit_sign": len(sign_gap),
        "bad": bad[:8],
        "sign_gap": sign_gap[:8],
    }
    print(json.dumps(report, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
