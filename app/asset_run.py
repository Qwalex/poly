"""Один проход по ETH, SOL, XRP и золоту: исходы, свечи, середины, модель и два правила.

Пишет только в data/assets/. Базы BTC, Chainlink, журнал автоставок и цикл сервера не трогает.
Цена в правилах — первая середина CLOB внутри окна, не ask.

Запуск: python -m app.asset_run
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import math
import sqlite3
import time

import httpx
import numpy as np

from app import db
from app.assets import SHORT_DAYS, Asset, catalog
from app.backfill import backfill_outcomes, backfill_price_history, fill_btc_from_klines
from app.binance import MAX_LIMIT, fetch_klines
from app.model import (
    _feature_matrix,
    _sigmoid,
    load_klines,
    load_outcomes,
    model_history_bars,
    streaks_before,
    train,
)
from app.polymarket import PolymarketClient
from app.strategies import MIN_BETS, TRAIN_SHARE, _stats
from app.timeframes import DATA_DIR, TIMEFRAMES, Timeframe

log = logging.getLogger("assets")
COIN_BRIER = 0.250
REPORT = DATA_DIR / "assets" / "report.txt"


def _pct(value: float | None) -> str:
    if value is None or not math.isfinite(value):
        return "—"
    return f"{value * 100:+.1f}%"


def _half(bets: list[tuple[float, float, float]]) -> dict:
    return _stats(bets) if bets else {"n": 0}


def _cut(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    rows = sorted(rows, key=lambda r: r["start_ts"])
    k = int(len(rows) * TRAIN_SHARE)
    return rows[:k], rows[k:]


def _bet(outcome: str, mid: float, side_up: bool, p_up: float) -> tuple[float, float, float] | None:
    price = mid if side_up else 1.0 - mid
    if not 0.0 < price < 1.0:
        return None
    p_side = p_up if side_up else 1.0 - p_up
    won = 1.0 if (outcome == "up") == side_up else 0.0
    return won, price, p_side


def _rule_line(name: str, train_bets: list, test_bets: list) -> str:
    test = _half(test_bets)
    fit = _half(train_bets)
    fit_ok = fit.get("n", 0) >= MIN_BETS and fit.get("roi_lo", 0) > 0
    test_ok = test.get("n", 0) >= MIN_BETS and test.get("roi_lo", 0) > 0
    if fit_ok and test_ok:
        mark = "да"
    elif test_ok:
        mark = "нет: на проверке порог пройден, на подборе нижняя граница не выше нуля"
    else:
        mark = "нет"
    return (
        f"  {name}: подбор {_pct(fit.get('roi'))} нижняя {_pct(fit.get('roi_lo'))} n={fit.get('n', 0)}; "
        f"проверка {_pct(test.get('roi'))} нижняя {_pct(test.get('roi_lo'))} n={test.get('n', 0)}; "
        f"подтверждено {mark}"
    )


def _moved_mids(conn: sqlite3.Connection) -> list[dict]:
    """Первая середина окна, которая уже не равна 0.50. Открытие часа золота часто стоит на 0.50 пару минут."""
    return [dict(r) for r in conn.execute(
        """SELECT start_ts, outcome,
                  (SELECT t.ts FROM price_ticks t
                   WHERE t.start_ts = w.start_ts AND t.ts >= w.start_ts AND t.ts < w.end_ts
                     AND t.up > 0 AND t.up < 1 AND ABS(t.up - 0.5) > 1e-9
                   ORDER BY t.ts LIMIT 1) AS ts,
                  (SELECT t.up FROM price_ticks t
                   WHERE t.start_ts = w.start_ts AND t.ts >= w.start_ts AND t.ts < w.end_ts
                     AND t.up > 0 AND t.up < 1 AND ABS(t.up - 0.5) > 1e-9
                   ORDER BY t.ts LIMIT 1) AS mid
           FROM windows w
           WHERE outcome IN ('up', 'down')
           ORDER BY start_ts"""
    )]


def _mids(conn: sqlite3.Connection) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """SELECT start_ts, outcome,
                  (SELECT t.ts FROM price_ticks t
                   WHERE t.start_ts = w.start_ts AND t.ts >= w.start_ts AND t.ts < w.end_ts
                     AND t.up > 0 AND t.up < 1
                   ORDER BY t.ts LIMIT 1) AS ts,
                  (SELECT t.up FROM price_ticks t
                   WHERE t.start_ts = w.start_ts AND t.ts >= w.start_ts AND t.ts < w.end_ts
                     AND t.up > 0 AND t.up < 1
                   ORDER BY t.ts LIMIT 1) AS mid
           FROM windows w
           WHERE outcome IN ('up', 'down')
           ORDER BY start_ts"""
    )]


def evaluate(conn: sqlite3.Connection, asset: Asset, tf: Timeframe, symbol: str | None) -> list[str]:
    rows = [r for r in _mids(conn) if r["mid"] is not None and r["ts"] is not None]
    windows = conn.execute(
        "SELECT COUNT(*) FROM windows WHERE outcome IN ('up', 'down')"
    ).fetchone()[0]
    lines = [
        f"{asset.name} {tf.key.split('-', 1)[1]}: окон с исходом {windows}, "
        f"с серединой {len(rows)}, свечи {symbol or 'нет'}",
        "  цена правил — первая середина в окне, не ask; вероятность модели — на открытии бара этой середины",
    ]
    market_fit, market_test = [], []
    for part, bucket in zip(_cut(rows), (market_fit, market_test)):
        for r in part:
            mid = float(r["mid"])
            if mid == 0.5:
                continue
            bet = _bet(r["outcome"], mid, mid > 0.5, mid)
            if bet:
                bucket.append(bet)
    flat = sum(1 for r in rows if float(r["mid"]) == 0.5)
    if flat:
        lines.append(f"  середин ровно 0.50: {flat} из {len(rows)}, вероятной стороны нет")
    lines.append(_rule_line("вероятная сторона по середине", market_fit, market_test))
    if flat > len(rows) / 2 and _half(market_test).get("n", 0) < MIN_BETS:
        moved = [r for r in _moved_mids(conn) if r["mid"] is not None and r["ts"] is not None]
        moved_fit, moved_test = [], []
        for part, bucket in zip(_cut(moved), (moved_fit, moved_test)):
            for r in part:
                mid = float(r["mid"])
                if mid == 0.5:
                    continue
                bet = _bet(r["outcome"], mid, mid > 0.5, mid)
                if bet:
                    bucket.append(bet)
        lines.append("  повтор: первая середина, которая ушла от 0.50")
        lines.append(_rule_line("вероятная сторона по этой середине", moved_fit, moved_test))
    if windows > len(rows) + 50:
        lines.append(
            f"  середины есть у {len(rows)} последних окон; модель учится на всех {windows} исходах со свечами"
        )

    if symbol is None:
        lines.append("  модель: пропущена, минутных свечей нет")
        lines.append("  сторона модели, если середина ниже её вероятности: пропущено")
        return lines

    result = train(conn, tf, conn)
    if not result:
        if windows < tf.min_windows:
            why = f"исходов {windows}, порог режима {tf.min_windows}"
        else:
            why = (
                f"из {windows} окон последние {tf.test_days} суток уходят в проверку модели, "
                f"на обучение порог {tf.min_windows} не набирается"
            )
        lines.append(f"  модель: не обучилась ({why})")
        lines.append("  сторона модели, если середина ниже её вероятности: пропущено")
        return lines

    ev = result["evaluation"]
    lines.append(
        f"  Brier модели на старте {ev['brier_model_start']:.3f}, монета {COIN_BRIER:.3f}, "
        f"проверка с {time.strftime('%Y-%m-%d', time.gmtime(ev['test_from']))}, "
        f"окон {ev['test_windows']}"
    )
    # Только окна, которых модель не видела. Отсечка 2/3 — по этим окнам, до фильтра цены.
    hold = [r for r in rows if r["start_ts"] >= ev["test_from"]]
    p_up = _model_p(conn, tf, result, hold)
    scored = []
    for r, p in zip(hold, p_up):
        item = {**r, "p": float(p) if np.isfinite(p) else None}
        scored.append(item)
    fit_rows, test_rows = _cut(scored)

    def value_bets(part: list[dict]) -> list[tuple[float, float, float]]:
        bets = []
        for r in part:
            p = r["p"]
            if p is None or p == 0.5:
                continue
            mid = float(r["mid"])
            side_up = p > 0.5
            price = mid if side_up else 1.0 - mid
            if not 0.0 < price < (p if side_up else 1.0 - p):
                continue
            bet = _bet(r["outcome"], mid, side_up, p)
            if bet:
                bets.append(bet)
        return bets

    lines.append(
        f"  правило модели считается на {len(hold)} окнах после обучения, не на всей истории"
    )
    lines.append(_rule_line(
        "сторона модели, если середина ниже её вероятности",
        value_bets(fit_rows),
        value_bets(test_rows),
    ))
    lines.append("  плюс на подборе и чужой актив к BTC не относятся")
    return lines


def _model_p(conn: sqlite3.Connection, tf: Timeframe, result: dict, rows: list[dict]) -> np.ndarray:
    p = np.full(len(rows), np.nan)
    if not rows:
        return p
    ind = load_klines(conn, bar=tf.bar, indicator_bar=tf.indicator_seconds)
    if ind is None:
        return p
    starts, y, _ = load_outcomes(conn)
    streak = streaks_before(starts, y, tf)
    by_start = dict(zip(starts.tolist(), streak.tolist()))
    arr = np.array([r["start_ts"] for r in rows])
    # Модель знает только границы своих баров. Первая середина приходит через 15–60 с,
    # поэтому вероятность берётся на открытии бара, внутри которого она стоит.
    raw = np.array([r["ts"] - r["start_ts"] for r in rows], dtype=float)
    elapsed = np.floor(raw / tf.bar) * tf.bar
    streak_arr = np.array([by_start.get(int(s), 0) for s in arr])
    x, ok = _feature_matrix(ind, arr, elapsed, None, streak_arr, tf)
    if not ok.any():
        return p
    mean = np.array(result["mean"])
    std = np.array(result["std"])
    w = np.array(result["weights"])
    xx = (x[ok] - mean) / std
    p[ok] = _sigmoid(np.column_stack([np.ones(int(ok.sum())), xx]) @ w)
    return p


async def _candles_head(conn: sqlite3.Connection, http: httpx.AsyncClient, symbol: str, start: int) -> int:
    """Свечи раньше уже сохранённых: догрузка часового обучения уходит в прошлое."""
    stop = conn.execute("SELECT MIN(ts) FROM klines").fetchone()[0]
    if stop is None or stop <= start:
        return 0
    cursor, total = start, 0
    while cursor < stop:
        rows = [r for r in await fetch_klines(http, cursor, MAX_LIMIT, symbol=symbol) if r[0] < stop]
        if not rows:
            break
        db.upsert_klines(conn, rows)
        total += len(rows)
        nxt = rows[-1][0] + 60
        if nxt <= cursor:
            break
        cursor = nxt
        if total % 50000 < MAX_LIMIT:
            log.info("ранние свечи %s: до %s, в этом проходе %d", symbol,
                     time.strftime("%Y-%m-%d", time.gmtime(cursor)), total)
    return total


async def _candles(conn: sqlite3.Connection, http: httpx.AsyncClient, tf: Timeframe, symbol: str) -> int:
    pad = max(tf.history_pad(), model_history_bars(tf) * tf.bar)
    start = tf.series_start - pad
    total = await _candles_head(conn, http, symbol, start)
    saved = db.get_meta(conn, "klines_cursor")
    cursor = int(saved) if isinstance(saved, int) else start
    now = int(time.time())
    while cursor < now - 60:
        rows = [r for r in await fetch_klines(http, cursor, MAX_LIMIT, symbol=symbol) if r[0] + 60 <= now]
        if not rows:
            break
        db.upsert_klines(conn, rows)
        total += len(rows)
        cursor = rows[-1][0] + 60
        db.set_meta(conn, "klines_cursor", cursor)
        if total and total % 50000 < MAX_LIMIT:
            log.info("свечи %s %s: до %s, в этом проходе %d", symbol, tf.key,
                     time.strftime("%Y-%m-%d %H:%M", time.gmtime(cursor)), total)
        if len(rows) < MAX_LIMIT:
            break
    return total


async def _symbol(conn: sqlite3.Connection, http: httpx.AsyncClient, asset: Asset, tf: Timeframe) -> str | None:
    saved = db.get_meta(conn, "binance_symbol")
    if isinstance(saved, str) and saved:
        return saved
    probe = tf.series_start - 86400
    for symbol in asset.binance:
        rows = await fetch_klines(http, probe, limit=2, symbol=symbol, attempts=2)
        if rows:
            db.set_meta(conn, "binance_symbol", symbol)
            return symbol
    db.set_meta(conn, "binance_symbol", "")
    return None


async def run_one(asset: Asset, tf: Timeframe) -> list[str]:
    tf.db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = db.connect(tf.db_path, shared=True)
    try:
        client = PolymarketClient(concurrency=8)
        try:
            earliest = conn.execute("SELECT MIN(start_ts) FROM windows").fetchone()[0]
            if tf.series_start < tf.new_format_from and (earliest is None or earliest > tf.series_start + tf.window):
                db.set_meta(conn, "legacy_cursor", tf.series_start)
            await backfill_outcomes(conn, client, tf=tf)
            async with httpx.AsyncClient(timeout=30) as http:
                symbol = await _symbol(conn, http, asset, tf)
                if symbol:
                    n = await _candles(conn, http, tf, symbol)
                    filled = fill_btc_from_klines(conn, int(time.time()))
                    log.info("свечи %s: +%d, цен окон %d", symbol, n, filled)
                else:
                    log.info("минутных свечей %s нет, модель будет пропущена", asset.key)
            # Середины часового режима остаются за последние 30 дней: проверка модели — это они.
            # Более ранние окна нужны только как исходы и свечи для обучения.
            mid_from = tf.series_start
            if tf.key.endswith("-1h"):
                mid_from = max(tf.series_start, tf.window_start(int(time.time()) - SHORT_DAYS * 86400))
            await backfill_price_history(conn, client, mid_from, parallel=8)
        finally:
            await client.close()
        return evaluate(conn, asset, tf, db.get_meta(conn, "binance_symbol") or None)
    finally:
        conn.close()


def evaluate_saved(asset: Asset, tf: Timeframe) -> list[str]:
    conn = db.connect(tf.db_path, shared=True)
    try:
        return evaluate(conn, asset, tf, db.get_meta(conn, "binance_symbol") or None)
    finally:
        conn.close()


def _wanted(only: str | None, asset: Asset, tf: Timeframe) -> bool:
    frame = tf.key.split("-", 1)[1]
    return not only or only in (asset.key, tf.key, frame, f"{asset.key}-{frame}")


async def main(only: str | None, eval_only: bool = False) -> None:
    lines = [
        "Другие активы, отдельно от BTC. Цена — середина CLOB, не ask.",
        "Подтверждено только правило, у которого на последней трети окон n ≥ 30 и нижняя граница ROI > 0.",
        "Плюс на подборе и результат чужого актива к BTC не относятся.",
        "",
    ]
    for asset, tf in catalog():
        if eval_only and not _wanted(only, asset, tf):
            continue
        if tf.key in TIMEFRAMES:
            raise RuntimeError(f"{tf.key} совпал с режимом BTC")
        fresh = not eval_only and _wanted(only, asset, tf)
        log.info("старт %s", tf.key)
        try:
            if fresh:
                lines.extend(await run_one(asset, tf))
            else:
                lines.extend(evaluate_saved(asset, tf))
        except Exception:
            log.exception("сбой %s", tf.key)
            lines.append(f"{asset.name} {tf.key}: сбой, см. журнал")
        lines.append("")
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    log.info("отчёт %s", REPORT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", help="ключ актива или режима, например eth или eth-5m")
    parser.add_argument("--eval-only", action="store_true", help="только модель и правила по уже скачанным базам")
    args = parser.parse_args()
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(REPORT.parent / "run.log", encoding="utf-8"),
        ],
    )
    asyncio.run(main(args.only, args.eval_only))
