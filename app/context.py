"""Справка к совету: тренд BTC на старших таймфреймах, серия исходов и доля Up в похожих окнах.

В модель тренд не входит: признаки тренда за 1/4/24 ч на проверке ухудшали Brier, а их эффект на истории
(после сильного движения чаще откат, а не продолжение) с октября 2026 пропал. Поэтому подсказка
появляется, только если перекос виден за последние 30 дней и за всё время направлен в ту же сторону.
"""

from __future__ import annotations

import math
import sqlite3
import time
from functools import partial

from app.i18n import direction_label, span_label, tr
from app.model import load_outcomes, streaks_before
from app.timeframes import TF_5M, Timeframe

# Горизонты 5m/15m. Час и день берут свои — Timeframe.context_spans / hint_spans.
TRENDS = (("1 ч", 60), ("4 ч", 240), ("24 ч", 1440))
# 15 минут видны в прогнозе и уведомлении коротких режимов. В подсказку и фильтр ставки не входят.
ALERT_TRENDS = (("15 мин", 15),) + TRENDS
RECENT_DAYS = 30
STREAK_CAP = 3   # серии длиннее объединяются: их мало
MIN_Z = 2.0      # отличие от 50/50 меньше 2σ считаем случайным


def _streak_text(s: int) -> str:
    side = "Up" if s > 0 else "Down"
    k = abs(s)
    if k == 1:
        return tr("after {side}", side=side)
    if k >= STREAK_CAP:
        return tr("after {k}+ {side} in a row", k=k, side=side)
    return tr("after {k} {side} in a row", k=k, side=side)


def _conditions(trends: dict[str, str], streak: int,
                spans: tuple = TRENDS) -> list[tuple[str, str]]:
    """(ключ, подпись) условий, по которым считается доля Up."""
    s = max(-STREAK_CAP, min(STREAK_CAP, int(streak)))
    out = [("all", tr("all windows"))]
    if s:
        out.append((f"streak {s}", _streak_text(s)))
    for name, _ in spans:
        if name in trends:
            out.append((f"trend {name} {trends[name]}",
                        tr("BTC over {span}: {direction}", span=span_label(name),
                           direction=direction_label(trends[name]))))
    # Самый длинный горизонт режима вместе с серией — как «24 ч + серия» на 5m.
    if s and spans:
        name = spans[-1][0]
        if name in trends:
            out.append((f"trend {name} {trends[name]} streak {s}",
                        tr("BTC over {span}: {direction}, {streak}", span=span_label(name),
                           direction=direction_label(trends[name]), streak=_streak_text(s))))
    return out


def _changes(close, ref_ts: int, spans: tuple = ALERT_TRENDS) -> dict[str, float]:
    """Изменение BTC за каждый горизонт к закрытию минуты ref_ts."""
    ref = close(ref_ts)
    out = {}
    if ref:
        for name, minutes in spans:
            past = close(ref_ts - minutes * 60)
            if past:
                out[name] = ref / past - 1
    return out


def _directions(changes: dict[str, float]) -> dict[str, str]:
    """Нулевое изменение — не направление: фильтр тренда такую ставку не пропускает."""
    out = {}
    for name, v in changes.items():
        if v > 0:
            out[name] = "рост"
        elif v < 0:
            out[name] = "падение"
    return out


def build_tables(conn: sqlite3.Connection, shared: sqlite3.Connection | None = None,
                 tf: Timeframe = TF_5M) -> dict:
    """Счётчики (Up, всего) по условиям: за всё время и за последние RECENT_DAYS дней.
    shared — основная база со свечами; для 5m это та же база, что и conn."""
    starts, y, _ = load_outcomes(conn)
    if not len(starts):
        return {}
    klines = shared or conn
    streak = streaks_before(starts, y, tf)
    closes = dict(klines.execute("SELECT ts, close FROM klines WHERE ts >= ?",
                                 (int(starts[0]) - tf.history_pad(),)).fetchall())
    recent_from = int(starts[-1]) - RECENT_DAYS * 86400
    counts: dict[str, dict] = {"all": {}, "recent": {}}
    for s, up, st in zip(starts.tolist(), y.tolist(), streak.tolist()):
        keys = [k for k, _ in _conditions(
            _directions(_changes(closes.get, s - 60, tf.hint_spans)), st, tf.hint_spans)]
        for period in ("all", "recent") if s >= recent_from else ("all",):
            for k in keys:
                c = counts[period].setdefault(k, [0, 0])
                c[0] += up
                c[1] += 1
    return {"built_at": int(time.time()), "recent_from": recent_from, **counts}


def _rate(tables: dict, period: str, key: str) -> dict | None:
    c = (tables.get(period) or {}).get(key)
    if not c or not c[1]:
        return None
    p = c[0] / c[1]
    return {"p": p, "n": c[1], "z": (p - 0.5) / math.sqrt(0.25 / c[1])}


def _hint(facts: list[dict]) -> dict | None:
    """Сторона, которая в таких условиях выигрывала заметно чаще за 30 дней и чаще за всё время."""
    steady = [f for f in facts if f["recent"] and f["all"] and abs(f["recent"]["z"]) >= MIN_Z
              and (f["recent"]["p"] - 0.5) * (f["all"]["p"] - 0.5) > 0]
    if not steady:
        return None
    best = max(steady, key=lambda f: abs(f["recent"]["z"]))
    side = "up" if best["recent"]["p"] > 0.5 else "down"
    p = best["recent"]["p"]
    return {"side": side, "label": best["label"], "p": p if side == "up" else 1 - p, "n": best["recent"]["n"]}


def _close(conn: sqlite3.Connection, ts: int) -> float | None:
    """Закрытие последней свечи не позже ts: свежая минута записывается сборщиком с задержкой до тика."""
    # Задержка записи — один тик, не пять минут: более старое закрытие меняет знак короткого движения.
    row = conn.execute("SELECT close FROM klines WHERE ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 1",
                       (ts - 60, ts)).fetchone()
    return row[0] if row else None


def _run_lengths(outcomes: list[str]) -> dict[str, list[int]]:
    """Длины непрерывных серий Up и Down по порядку исходов."""
    runs: dict[str, list[int]] = {"up": [], "down": []}
    side: str | None = None
    cur = 0
    for o in outcomes:
        if o not in runs:
            continue
        if o == side:
            cur += 1
        else:
            if side is not None:
                runs[side].append(cur)
            side, cur = o, 1
    if side is not None:
        runs[side].append(cur)
    return runs


def _max_streaks(outcomes: list[str]) -> dict:
    """Самые длинные непрерывные серии Up и Down в списке исходов по времени."""
    runs = _run_lengths(outcomes)
    return {"up": max(runs["up"], default=0), "down": max(runs["down"], default=0)}


def _avg_streaks(outcomes: list[str]) -> dict:
    """Средняя длина серии Up и Down: сумма длин / число серий, не самый длинный отрезок."""
    runs = _run_lengths(outcomes)

    def pack(side: str) -> dict:
        xs = runs[side]
        return {"avg": sum(xs) / len(xs) if xs else None, "n": len(xs)}

    return {"up": pack("up"), "down": pack("down")}


def current(conn: sqlite3.Connection, shared: sqlite3.Connection | None, tables: dict,
            start_ts: int, streak: int, now: float, tf: Timeframe = TF_5M) -> dict:
    """Контекст перед окном start_ts. Для окна, которое ещё не началось, тренд — к последней закрытой минуте."""
    klines = shared or conn
    ref_ts = min(start_ts - 60, int(now) // 60 * 60 - 60)
    changes = _changes(partial(_close, klines), ref_ts, tf.context_spans)
    # Окна за последние ~сутки (у 5m — 288, у дневного — одно предыдущее).
    day_ago = start_ts
    for _ in range(max(1, int(round(tf.windows_per_day)))):
        day_ago = tf.prev_start(day_ago)
    day_rows = conn.execute(
        """SELECT outcome FROM windows
           WHERE outcome IN ('up', 'down') AND start_ts >= ? AND start_ts < ?
           ORDER BY start_ts""",
        (day_ago, start_ts)).fetchall()
    day_outcomes = [r[0] for r in day_rows]
    ups = sum(o == "up" for o in day_outcomes)
    n = len(day_outcomes)
    facts = [{"label": label, "all": _rate(tables, "all", key), "recent": _rate(tables, "recent", key)}
             for key, label in _conditions(_directions(changes), streak, tf.hint_spans)]
    return {
        "trends": [{"name": name, "change": changes[name]} for name, _ in tf.context_spans if name in changes],
        "streak": streak,
        "day": {"ups": ups, "n": n, "longest": _max_streaks(day_outcomes),
                "average": _avg_streaks(day_outcomes)},
        "facts": facts,
        "hint": _hint(facts),
        "recent_days": RECENT_DAYS,
    }
