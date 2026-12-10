"""Пятнадцать правил просадки фаворита на 5-минутных окнах.

Сторона фиксируется по котировке в момент замка. Покупка — позже, если та же сторона
всё ещё фаворит и подешевела не меньше чем на заданную величину. Цена — середина стакана
из price_ticks. Подбор — первые 2/3 окон, проверка — последняя треть. Лидер один: среди правил
с нижней границей выше нуля побеждает самое ровное, не самое доходное.
Совет «Что делать» отсюда не берётся.
"""

from __future__ import annotations

import math
import sqlite3

from app.i18n import tr
from app.strategies import stability_rank

MIN_BETS = 30
TRAIN_SHARE = 2 / 3
WINDOW = 300
GRACE = 20

# lock — секунда слота или None (первая котировка окна).
# buy — секунда слота или None, если покупка по первому касанию в scan.
# scan — (от, до) секунд, до не входит.
# band — допустимая цена покупки стороны, либо None.
Rule = tuple[str, str, int | None, int | None, tuple[int, int] | None, float, float,
             float | None, float | None, str | None, tuple[float, float] | None]

RULES: tuple[Rule, ...] = (
    ("60s-4c", "замок в начале, покупка на 60 с, дешевле на 4¢", None, 60, None, 0.04, 0.50, None, None, None, None),
    ("90s-6c", "замок в начале, покупка на 90 с, дешевле на 6¢", None, 90, None, 0.06, 0.50, None, None, None, None),
    ("150s-5c-52", "замок в начале, покупка на 150 с, дешевле на 5¢ и всё ещё ≥52¢", None, 150, None, 0.05, 0.52, None, None, None, None),
    ("75s-5c-mid", "замок 55–65¢, покупка на 75 с, дешевле на 5¢", None, 75, None, 0.05, 0.50, 0.55, 0.65, None, None),
    ("75s-5c-hot", "замок от 65¢, покупка на 75 с, дешевле на 5¢", None, 75, None, 0.05, 0.50, 0.65, 1.01, None, None),
    ("30-90-4c", "замок на 30 с, покупка на 90 с, дешевле на 4¢", 30, 90, None, 0.04, 0.50, None, None, None, None),
    ("30-120-6c", "замок на 30 с, покупка на 120 с, дешевле на 6¢", 30, 120, None, 0.06, 0.50, None, None, None, None),
    ("75s-5c-up", "только Up: замок в начале, покупка на 75 с, дешевле на 5¢", None, 75, None, 0.05, 0.50, None, None, "up", None),
    ("75s-5c-down", "только Down: замок в начале, покупка на 75 с, дешевле на 5¢", None, 75, None, 0.05, 0.50, None, None, "down", None),
    ("touch-5c", "замок в начале, первое касание −5¢ между 60 и 150 с", None, None, (60, 150), 0.05, 0.50, None, None, None, None),
    ("75s-7c-55", "замок в начале, покупка на 75 с, дешевле на 7¢ и всё ещё ≥55¢", None, 75, None, 0.07, 0.55, None, None, None, None),
    ("180s-8c", "замок в начале, покупка на 180 с, дешевле на 8¢", None, 180, None, 0.08, 0.50, None, None, None, None),
    ("75s-band", "замок в начале, на 75 с цена стороны 52–58¢ и дешевле на 5¢", None, 75, None, 0.05, 0.50, None, None, None, (0.52, 0.58)),
    ("120s-4c-55", "замок в начале, покупка на 120 с, дешевле на 4¢ и всё ещё ≥55¢", None, 120, None, 0.04, 0.55, None, None, None, None),
    ("60-150-4c", "замок на 60 с, покупка на 150 с, дешевле на 4¢", 60, 150, None, 0.04, 0.50, None, None, None, None),
)
assert len(RULES) == 15

# BTC 5m: параметры отобраны на подборе, проверка на 0,8 пункта ниже нуля. Сигнал непроверенный.
ACTIVE: dict[str, tuple[int, float]] = {
    "5m": (75, 0.04),
}
# XRP и ETH 5m: замок по первой цене, первое касание −5¢ между 60 и 150 с.
# На обеих частях средний ROI плюсовой, нижняя граница ниже нуля. Сигнал непроверенный.
# У ETH это уведомление вместо модели через 3 минуты с уверенностью от 70%.
TOUCH: dict[str, tuple[int, int, float]] = {
    "xrp-5m": (60, 150, 0.05),
    "eth-5m": (60, 150, 0.05),
}


def active_label(entry: int, dip: float) -> str:
    return tr(
        "opening side, at {sec}s if it is still the favorite and at least {cents:.0f}¢ cheaper",
        sec=entry, cents=dip * 100,
    )


def touch_label(lo: int, hi: int, dip: float) -> str:
    return tr(
        "opening side, first touch between {lo} and {hi}s if it is still the favorite and at least {cents:.0f}¢ cheaper",
        lo=lo, hi=hi, cents=dip * 100,
    )


def dip_alert(key: str) -> bool:
    """Режим, чьё уведомление — просадка фаворита, а не модель или замороженная связка."""
    return key in ACTIVE or key in TOUCH


def entry_open(watch: dict, offset: int, tolerance: int) -> bool:
    """Секунда, в которую живой тик может купить просадку. Скан — весь интервал, иначе окно допуска."""
    scan = watch.get("scan")
    if scan:
        lo, hi = scan
        return lo <= offset < hi
    entry = watch.get("entry")
    return entry is not None and entry <= offset < entry + tolerance


def watch_stub(key: str) -> dict:
    """Уведомление по просадке. verified ложь: нижняя граница проверки не выше нуля."""
    if key in TOUCH:
        lo, hi, dip = TOUCH[key]
        return {
            "method": "market", "entry": lo, "rule": ["dip", dip], "trend": None,
            "label": touch_label(lo, hi, dip), "verified": False, "alert_source": "dip",
            "kind": "dip", "dip": dip, "scan": (lo, hi),
        }
    entry, dip = ACTIVE[key]
    return {
        "method": "market", "entry": entry, "rule": ["dip", dip], "trend": None,
        "label": active_label(entry, dip), "verified": False, "alert_source": "dip",
        "kind": "dip", "dip": dip,
    }


def live_signal(open_up: float | None, up_now: float | None,
                up_ask: float | None, down_ask: float | None, dip: float) -> dict | None:
    """Сторона первой цены окна. Покупка, если она всё ещё фаворит и дешевле не меньше чем на dip."""
    if open_up is None or up_now is None or not (0 < open_up < 1) or open_up == 0.5:
        return None
    if not (0 < up_now < 1):
        return None
    side = "up" if open_up > 0.5 else "down"
    p0 = open_up if side == "up" else 1 - open_up
    p_now = up_now if side == "up" else 1 - up_now
    if not (0 < p_now < 1) or p_now <= 0.5 or p_now > p0 - dip:
        return None
    ask = up_ask if side == "up" else down_ask
    if ask is None or not (0 < ask < 1):
        return None
    return {"side": side, "ask": float(ask), "p": float(p_now)}


def _stats(bets: list[tuple[float, float]]) -> dict:
    n = len(bets)
    if n < 2:
        return {"n": n, "wins": int(sum(w for w, _ in bets)) if n else 0,
                "hit": None, "px": None, "roi": None, "roi_lo": None, "roi_hi": None}
    rets = [w / p - 1 for w, p in bets]
    mean = sum(rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (n - 1))
    half = 1.96 * sd / math.sqrt(n)
    wins = sum(w for w, _ in bets)
    return {
        "n": n, "wins": int(wins), "hit": wins / n,
        "px": sum(p for _, p in bets) / n,
        "roi": mean, "roi_lo": mean - half, "roi_hi": mean + half, "roi_sd": sd,
    }


def _side(up: float) -> tuple[str, float] | None:
    if not (0 < up < 1) or up == 0.5:
        return None
    side = "up" if up > 0.5 else "down"
    return side, up if side == "up" else 1 - up


def _quote(ticks: list[tuple[int, float]], start: int, after: int) -> tuple[int, float] | None:
    """Первая котировка в [start, start + GRACE) строго позже offset замка."""
    for off, up in ticks:
        if off <= after:
            continue
        if start <= off < start + GRACE:
            return off, up
        if off >= start + GRACE:
            return None
    return None


def _pick(rule: Rule, ticks: list[tuple[int, float]], outcome: str) -> tuple[float, float] | None:
    _, _, lock, buy, scan_at, dip, floor, open_lo, open_hi, only, band = rule
    if not ticks:
        return None
    if lock is None:
        lock_off, locked = ticks[0]
    else:
        found = _quote(ticks, lock, -1)
        if found is None:
            return None
        lock_off, locked = found
    got = _side(locked)
    if got is None:
        return None
    side, p0 = got
    if only and side != only:
        return None
    if open_lo is not None and not (open_lo <= p0 < (open_hi if open_hi is not None else 1.01)):
        return None
    p_now = None
    if scan_at:
        lo, hi = scan_at
        for off, up in ticks:
            if off <= lock_off or off < lo:
                continue
            if off >= hi:
                break
            price = up if side == "up" else 1 - up
            if 0 < price < 1 and price > floor and price <= p0 - dip:
                p_now = price
                break
    else:
        found = _quote(ticks, buy, lock_off)
        if found is None:
            return None
        _, up = found
        p_now = up if side == "up" else 1 - up
    if p_now is None or not (0 < p_now < 1):
        return None
    if band and not (band[0] <= p_now < band[1]):
        return None
    if p_now <= floor or p_now > p0 - dip:
        return None
    return (1.0 if side == outcome else 0.0, p_now)


def evaluate(conn: sqlite3.Connection, window: int = WINDOW,
             active: tuple[int, float] | None = None) -> dict:
    """Одна ставка на окно. Окна без котировки в нужный момент в ставку не входят.

    active — (секунда, просадка) живого правила этого режима. Считается тем же проходом
    и в список пятнадцати вариантов не входит.
    """
    if window != WINDOW:
        return {"windows": 0, "rules": [], "leader": None, "active": None}
    rows = conn.execute(
        """SELECT w.start_ts, w.outcome, p.ts, p.up
           FROM windows w
           JOIN price_ticks p ON p.start_ts = w.start_ts
           WHERE w.outcome IN ('up', 'down')
             AND p.up > 0 AND p.up < 1
             AND p.ts >= w.start_ts AND p.ts < w.start_ts + ?
           ORDER BY w.start_ts, p.ts""",
        (window,),
    )
    windows: list[tuple[int, str, list[tuple[int, float]]]] = []
    cur = None
    outcome = ""
    ticks: list[tuple[int, float]] = []

    def flush() -> None:
        if cur is not None and ticks:
            windows.append((cur, outcome, ticks))

    for start, out, ts, up in rows:
        if cur != start:
            flush()
            cur, outcome, ticks = start, out, []
        ticks.append((ts - start, up))
    flush()

    if len(windows) < 3:
        return {"windows": len(windows), "split_at": None, "rules": [], "leader": None,
                "active": None, "min_bets": MIN_BETS, "price": "mid"}
    cut = windows[int(len(windows) * TRAIN_SHARE)][0]
    rules: list[Rule] = list(RULES)
    if active:
        entry, dip = active
        rules.append(("active", active_label(entry, dip), None, entry, None, dip, 0.50, None, None, None, None))
    scored = []
    for rule in rules:
        train: list[tuple[float, float]] = []
        test: list[tuple[float, float]] = []
        for start, out, ticks in windows:
            bet = _pick(rule, ticks, out)
            if bet is None:
                continue
            (train if start < cut else test).append(bet)
        tr, te = _stats(train), _stats(test)
        scored.append({
            "key": rule[0], "label": rule[1],
            "train": tr, "test": te,
            "selected": tr["n"] >= MIN_BETS and tr["roi_lo"] is not None and tr["roi_lo"] > 0,
        })
    active_row = next((r for r in scored if r["key"] == "active"), None)
    scored = [r for r in scored if r["key"] != "active"]
    ranked = [r for r in scored if r["selected"]]
    ranked.sort(key=lambda r: stability_rank(r["train"]), reverse=True)
    leader = None
    if ranked:
        best = ranked[0]
        te = best["test"]
        verified = bool(te["n"] >= MIN_BETS and te["roi_lo"] is not None and te["roi_lo"] > 0)
        leader = {"key": best["key"], "label": best["label"], "verified": verified,
                  "train": best["train"], "test": best["test"]}
    return {
        "windows": len(windows), "split_at": cut, "min_bets": MIN_BETS, "price": "mid",
        "rules": scored, "leader": leader, "active": active_row,
    }
