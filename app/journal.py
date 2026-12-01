"""Журнал ставок стратегий: запись в момент входа и разовое заполнение из signal_ticks."""

from __future__ import annotations

import logging
import sqlite3
import time

from app import db, strategies
from app.timeframes import TF_5M, Timeframe

log = logging.getLogger("journal")

ENTRY_TOLERANCE = strategies.ENTRY_TOLERANCE
METHODS = strategies.METHODS
RULES = strategies.RULES


def _trends_from_forecast(forecast: dict, tf: Timeframe) -> dict[str, str | None]:
    return {name: strategies.forecast_trend(forecast, name) for name, _ in tf.trend_spans}


def record_window_entry(conn: sqlite3.Connection, start_ts: int, offset: int, forecast: dict,
                        quotes: dict, entries: tuple, tf: Timeframe = TF_5M) -> int:
    """Если offset попал в окно входа стратегии — записать все комбинации, которые ставят.
    Возвращает число новых строк."""
    entry = next((e for e in entries if e <= offset < e + ENTRY_TOLERANCE), None)
    if entry is None:
        return 0
    up_ask = (quotes.get("up") or {}).get("ask")
    down_ask = (quotes.get("down") or {}).get("ask")
    trends = _trends_from_forecast(forecast, tf)
    ts = start_ts + offset
    n = 0
    # Один вход — одна транзакция: обрыв на середине не оставляет половину комбинаций.
    with db.write(conn):
        for method in METHODS:
            p = strategies.forecast_p(forecast, method)
            for rule in RULES:
                if method == "market" and rule[0] == "value":
                    continue
                picked = strategies.pick(p, rule, up_ask, down_ask)
                if not picked:
                    continue
                side, ask, p_side = picked
                for trend in strategies.trend_filters(tf):
                    direction = trends.get(trend["tf"]) if trend else None
                    if not strategies.trend_allows(direction, side, trend):
                        continue
                    before = conn.total_changes
                    db.insert_strategy_call(
                        conn, start_ts, method, entry, strategies.rule_key(rule),
                        strategies.trend_key(trend), ts, offset, side, p_side, ask, trends)
                    if conn.total_changes > before:
                        n += 1
    return n


def backfill(conn: sqlite3.Connection, shared: sqlite3.Connection, tf: Timeframe = TF_5M) -> int:
    """Разовое заполнение журнала из signal_ticks. Тренд — из свечей, на горизонтах режима.
    Повторный запуск ничего не затирает (INSERT OR IGNORE)."""
    flag = db.get_meta(conn, "strategy_calls_backfilled") or {}
    if not isinstance(flag, dict):
        flag = {}
    # Пустой проход раньше помечал журнал заполненным, и уже собранные тики больше не попадали в него.
    if flag.get("rows") or flag.get("n"):
        return 0
    entries = tf.entries
    rows = db.signal_rows(conn, min(entries), max(entries) + ENTRY_TOLERANCE)
    if not rows:
        return 0
    starts = sorted({r["start_ts"] for r in rows})
    closes = db.klines_closes(shared, starts[0] - tf.history_pad(), starts[-1])
    ctx = strategies.window_context(starts, closes, [], tf)
    by_entry = strategies._entry_rows(rows, entries)
    written = 0
    with db.write(conn):
        for entry, picks in by_entry.items():
            for r in picks:
                start = r["start_ts"]
                trends = {
                    name: ctx.get(start, {}).get(strategies.trend_context_key(name))
                    for name, _ in tf.trend_spans
                }
                for method in METHODS:
                    p = strategies._row_p(r, method)
                    for rule in RULES:
                        if method == "market" and rule[0] == "value":
                            continue
                        picked = strategies.pick(p, rule, r.get("up_ask"), r.get("down_ask"))
                        if not picked:
                            continue
                        side, ask, p_side = picked
                        for trend in strategies.trend_filters(tf):
                            direction = trends.get(trend["tf"]) if trend else None
                            if not strategies.trend_allows(direction, side, trend):
                                continue
                            before = conn.total_changes
                            db.insert_strategy_call(
                                conn, start, method, entry, strategies.rule_key(rule),
                                strategies.trend_key(trend), r["start_ts"] + r["offset"], r["offset"],
                                side, p_side, ask, trends)
                            if conn.total_changes > before:
                                written += 1
        settled = db.settle_strategy_calls(conn)
    db.set_meta(conn, "strategy_calls_backfilled",
                {"at": int(time.time()), "n": written, "rows": len(rows), "settled": settled})
    log.info("журнал %s: записано %d ставок из signal_ticks, закрыто %d", tf.key, written, settled)
    return written


LIVE_BATCH = 200


def record_new(conn: sqlite3.Connection, shared: sqlite3.Connection, tf: Timeframe = TF_5M) -> tuple[int, bool]:
    """Дописать входы по тикам, которые живой сборщик уже сохранил.

    Сотни комбинаций не пишутся внутри тика: обслуживание разбирает короткую пачку.
    Повторный тик не затирает строку (INSERT OR IGNORE).
    Возвращает (новых строк, осталась ли ещё пачка).
    """
    since = db.get_meta(conn, "journal_live_ts")
    floor = int(since) - 2 if isinstance(since, int) else int(time.time()) - 2 * tf.window
    entries = tf.entries
    # Только тики в окнах входа: на часе и сутках остальные — почти все строки, и пачка их не проходила.
    in_entry = " OR ".join("(offset >= ? AND offset < ?)" for _ in entries)
    bounds = [x for e in entries for x in (e, e + ENTRY_TOLERANCE)]
    rows = [dict(r) for r in conn.execute(
        f"""SELECT start_ts, ts, offset, up, down, up_ask, down_ask,
                  p_history, p_model, p_system, p_fair
           FROM signal_ticks
           WHERE ts >= ? AND ({in_entry})
           ORDER BY ts
           LIMIT ?""",
        (floor, *bounds, LIVE_BATCH),
    ).fetchall()]
    if not rows:
        db.set_meta(conn, "journal_live_ts", int(time.time()))
        return 0, False
    starts = sorted({r["start_ts"] for r in rows})
    closes = db.klines_closes(shared, starts[0] - tf.history_pad(), starts[-1])
    ctx = strategies.window_context(starts, closes, [], tf)
    by_entry = strategies._entry_rows(rows, entries)
    written = 0
    with db.write(conn):
        for entry, picks in by_entry.items():
            for r in picks:
                start = r["start_ts"]
                trends = {
                    name: ctx.get(start, {}).get(strategies.trend_context_key(name))
                    for name, _ in tf.trend_spans
                }
                for method in METHODS:
                    p = strategies._row_p(r, method)
                    for rule in RULES:
                        if method == "market" and rule[0] == "value":
                            continue
                        picked = strategies.pick(p, rule, r.get("up_ask"), r.get("down_ask"))
                        if not picked:
                            continue
                        side, ask, p_side = picked
                        for trend in strategies.trend_filters(tf):
                            direction = trends.get(trend["tf"]) if trend else None
                            if not strategies.trend_allows(direction, side, trend):
                                continue
                            before = conn.total_changes
                            db.insert_strategy_call(
                                conn, start, method, entry, strategies.rule_key(rule),
                                strategies.trend_key(trend), r["ts"], r["offset"],
                                side, p_side, ask, trends)
                            if conn.total_changes > before:
                                written += 1
    db.set_meta(conn, "journal_live_ts", max(r["ts"] for r in rows))
    return written, len(rows) == LIVE_BATCH
