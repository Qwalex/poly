"""Два правила из trade для разбора на окнах BTC. Ордера не ставит и совет не меняет.

Параметры зафиксированы прогонами 199 (fng_contrarian, бар 2ч, только лонг)
и 153 (nr7_breakout, бар 4ч, оба направления). Свечи — минутные Binance из этой
базы. Индекс страха известен через сутки после даты публикации. Один вход —
первое окно, которое стартовало после открытия сделки и пока она ещё открыта.
Цена ставки — первая середина, не ask.
"""

from __future__ import annotations

import math
import time
from bisect import bisect_right

from app import db
from app.strategies import MIN_BETS, TRAIN_SHARE
from app.timeframes import TF_1H, TF_4H

FEE = 0.00055
SLIP_BPS = 2.0
MAX_COST_R = 0.25
MAX_BARS = 12

FNG = {
    "key": "fng_contrarian",
    "title": "Индекс страха: лонг после страха",
    "window": "1h",
    "bar": 7200,
    "warmup": 150,
    "bybit": "На Bybit по BTC прогон 199: +1,1% за 5 лет, 139 сделок. Это счёт сделки, не ставка на окно.",
    "text": "Двухчасовой бар. Индекс страха не выше 20 и цена пересекает EMA 20 снизу вверх — лонг. "
            "Шорт на жадности в этом прогоне выключен. Ставка — Up на первом часовом окне, пока сделка открыта.",
}
NR7 = {
    "key": "nr7_breakout",
    "title": "NR7: пробой самого узкого бара",
    "window": "4h",
    "bar": 14400,
    "warmup": 130,
    "bybit": "На Bybit по BTC прогон 153: −17% за 5 лет, 381 сделка, чаще выход по стопу. Это счёт сделки, не ставка на окно.",
    "text": "Четырёхчасовой бар. После самого узкого диапазона за 7 баров следующая свеча закрывается за его краем "
            "по сторону EMA 100. Ставка — сторона пробоя на первом четырёхчасовом окне, пока сделка открыта.",
}


def fold_bars(minutes: list[tuple], step: int, now: int) -> list[dict]:
    """Минутные свечи (ts, open, high, low, close) в закрытые бары длины step."""
    bars: list[dict] = []
    cur: dict | None = None
    for ts, op, hi, lo, cl in minutes:
        start = int(ts) // step * step
        if cur is None or cur["ts"] != start:
            if cur is not None:
                bars.append(cur)
            cur = {"ts": start, "open": op, "high": hi, "low": lo, "close": cl}
        else:
            cur["high"] = max(cur["high"], hi)
            cur["low"] = min(cur["low"], lo)
            cur["close"] = cl
    if cur is not None:
        bars.append(cur)
    return [bar for bar in bars if bar["ts"] + step <= now]


def _ema(values: list[float], n: int) -> list[float]:
    alpha = 2 / (n + 1)
    out = [values[0]]
    for value in values[1:]:
        out.append(alpha * value + (1 - alpha) * out[-1])
    return out


def _atr(bars: list[dict], n: int = 14) -> list[float]:
    tr = []
    prev = None
    for bar in bars:
        span = bar["high"] - bar["low"]
        if prev is None:
            tr.append(span)
        else:
            tr.append(max(span, abs(bar["high"] - prev), abs(bar["low"] - prev)))
        prev = bar["close"]
    alpha = 1 / n
    out = [tr[0]]
    for value in tr[1:]:
        out.append(alpha * value + (1 - alpha) * out[-1])
    return out


def _fng_at(points: list[tuple[int, float]], moment: int) -> float | None:
    """points отсортированы по времени, когда значение уже можно использовать."""
    if not points:
        return None
    times = [ts for ts, _ in points]
    index = bisect_right(times, moment) - 1
    if index < 0:
        return None
    return points[index][1]


def _slip(price: float, side: str, entry: bool) -> float:
    buying = (side == "long") == entry
    k = SLIP_BPS / 10_000
    return price * (1 + k) if buying else price * (1 - k)


def _cost_r(entry: float, sl: float) -> float:
    dist = abs(entry - sl) / entry if entry else 0
    if dist <= 0:
        return math.inf
    return (2 * FEE + 2 * SLIP_BPS / 10_000) / dist


def _walk(bars: list[dict], entry_i: int, side: str, sl: float, tp: float, atr: float, trail: bool) -> int | None:
    """Индекс бара выхода. None — к концу истории сделка ещё открыта. Стоп проверяется раньше цели."""
    long = side == "long"
    step_sl = sl
    remaining = 1.0
    trail_on = False
    best = None
    trail_dist = atr if trail else 0.0
    runner = 0.5 if trail else 0.0
    be = _slip(bars[entry_i]["open"], side, True)
    be = be + be * (2 * FEE + 2 * SLIP_BPS / 10_000) if long else be - be * (2 * FEE + 2 * SLIP_BPS / 10_000)
    last = min(len(bars), entry_i + MAX_BARS) - 1
    for k in range(entry_i, last + 1):
        bar = bars[k]
        gap = k > entry_i
        if (bar["low"] <= step_sl) if long else (bar["high"] >= step_sl):
            return k
        hit_tp = (bar["high"] >= tp) if long else (bar["low"] <= tp)
        if hit_tp and remaining > 0 and not trail_on:
            qty = remaining if runner == 0 else remaining * (1 - runner)
            remaining -= qty
            if remaining <= 1e-9:
                return k
            step_sl = be
            trail_on = trail_dist > 0
            best = tp
        if trail_on:
            # Новый трейлинг начинает действовать со следующей свечи, как в выходе trade.
            best = max(best, bar["high"]) if long else min(best, bar["low"])
            trailed = best - trail_dist if long else best + trail_dist
            step_sl = max(step_sl, trailed) if long else min(step_sl, trailed)
        if k == last and k == entry_i + MAX_BARS - 1:
            return k
    return None


def _trades(bars: list[dict], step: int, warmup: int, signal, trail: bool, now: int) -> list[dict]:
    found = []
    i = warmup
    while i < len(bars) - 1:
        sig = signal(bars, i)
        if sig is None:
            i += 1
            continue
        side, sl, tp, atr, detail = sig
        entry_i = i + 1
        entry = _slip(bars[entry_i]["open"], side, True)
        ok = (sl < entry < tp) if side == "long" else (tp < entry < sl)
        if not ok or _cost_r(entry, sl) > MAX_COST_R:
            i += 1
            continue
        exit_i = _walk(bars, entry_i, side, sl, tp, atr, trail)
        opened = bars[entry_i]["ts"]
        if exit_i is None:
            closed = now
            i = len(bars)
        else:
            closed = bars[exit_i]["ts"] + step
            i = exit_i
        found.append({
            "side": "up" if side == "long" else "down",
            "opened_at": opened,
            "closed_at": closed,
            "detail": detail,
        })
    return found


def fng_trades(bars: list[dict], points: list[tuple[int, float]], now: int) -> list[dict]:
    if len(bars) < FNG["warmup"] + 2:
        return []
    closes = [bar["close"] for bar in bars]
    ema = _ema(closes, 20)
    atr = _atr(bars)
    step = FNG["bar"]

    def signal(rows, i):
        fear = _fng_at(points, rows[i]["ts"] + step)
        if fear is None or not (fear <= 20 and closes[i] > ema[i] and closes[i - 1] <= ema[i - 1]):
            return None
        sl = closes[i] - 1.5 * atr[i]
        risk = closes[i] - sl
        return "long", sl, closes[i] + 1.5 * risk, atr[i], fear

    return _trades(bars, step, FNG["warmup"], signal, trail=True, now=now)


def nr7_trades(bars: list[dict], now: int) -> list[dict]:
    if len(bars) < NR7["warmup"] + 2:
        return []
    closes = [bar["close"] for bar in bars]
    ema = _ema(closes, 100)
    atr = _atr(bars)
    ranges = [bar["high"] - bar["low"] for bar in bars]

    def narrow(i) -> bool:
        if i < 6:
            return False
        window = ranges[i - 6:i + 1]
        return ranges[i] <= min(window)

    def signal(rows, i):
        if not narrow(i - 1):
            return None
        prev, cl, trend, a = rows[i - 1], closes[i], ema[i], atr[i]
        if cl > prev["high"] and cl > trend:
            sl = prev["low"] - 0.05 * a
            return "long", sl, cl + 2.5 * (cl - sl), a, None
        if cl < prev["low"] and cl < trend:
            sl = prev["high"] + 0.05 * a
            return "short", sl, cl - 2.5 * (sl - cl), a, None
        return None

    return _trades(bars, NR7["bar"], NR7["warmup"], signal, trail=False, now=now)


def _windows(path) -> list[dict]:
    if not path.exists():
        return []
    conn = db.connect(path, init=False, shared=False)
    try:
        return [dict(row) for row in conn.execute(
            """SELECT start_ts, outcome, up_first FROM windows
               WHERE start_ts >= ? ORDER BY start_ts""",
            (TF_1H.series_start if path == TF_1H.db_path else TF_4H.series_start,),
        )]
    finally:
        conn.close()


def _attach(trades: list[dict], windows: list[dict]) -> list[dict]:
    confirmed = [row for row in windows if row["outcome"] in ("up", "down")]
    starts = [row["start_ts"] for row in confirmed]
    attached = []
    for trade in trades:
        index = bisect_right(starts, trade["opened_at"])
        if index >= len(confirmed) or confirmed[index]["start_ts"] >= trade["closed_at"]:
            continue
        window = confirmed[index]
        quote = window.get("up_first")
        side = trade["side"]
        price = None
        if isinstance(quote, (int, float)) and math.isfinite(quote) and 0 < quote < 1:
            price = quote if side == "up" else 1 - quote
            if not 0 < price < 1:
                price = None
        hit = side == window["outcome"]
        attached.append({
            **trade,
            "start_ts": window["start_ts"],
            "outcome": window["outcome"],
            "price": price,
            "hit": hit,
            "ret": ((1.0 if hit else 0.0) / price - 1) if price else None,
        })
    return attached


def _stats(rows: list[dict]) -> dict:
    done = [row for row in rows if row.get("outcome") in ("up", "down")]
    wins = sum(1 for row in done if row["hit"])
    rets = [row["ret"] for row in done if row.get("ret") is not None]
    mean = sum(rets) / len(rets) if rets else None
    lo = None
    if len(rets) > 1 and mean is not None:
        sd = math.sqrt(sum((value - mean) ** 2 for value in rets) / (len(rets) - 1))
        lo = mean - 1.96 * sd / math.sqrt(len(rets))
    return {
        "n": len(done),
        "wins": wins,
        "rate": (wins / len(done)) if done else None,
        "roi": mean,
        "roi_lo": lo,
        "pnl": sum(rets) if rets else None,
    }


def _pack(rule: dict, rows: list[dict], windows: list[dict], slices: list[tuple[str, list[dict]]]) -> dict:
    confirmed = [row for row in windows if row["outcome"] in ("up", "down")]
    cut = confirmed[int(len(confirmed) * TRAIN_SHARE)]["start_ts"] if confirmed else None
    fit = [row for row in rows if cut is not None and row["start_ts"] < cut]
    test = [row for row in rows if cut is not None and row["start_ts"] >= cut]
    test_stats = _stats(test)
    return {
        "key": rule["key"],
        "title": rule["title"],
        "window": rule["window"],
        "text": rule["text"],
        "bybit": rule["bybit"],
        "orders": False,
        "split_at": cut,
        "window_n": len(confirmed),
        "signals": None,
        "all": _stats(rows),
        "fit": _stats(fit),
        "test": test_stats,
        "verified": bool(test_stats["n"] >= MIN_BETS and test_stats["roi_lo"] is not None and test_stats["roi_lo"] > 0),
        "slices": [{"label": label, **_stats(part)} for label, part in slices],
    }


def _fear_slices(rows: list[dict]) -> list[tuple[str, list[dict]]]:
    bands = (("Страх 5–10, те же ставки", 0, 10), ("Страх 11–15, те же ставки", 11, 15),
             ("Страх 16–20, те же ставки", 16, 20))
    return [(label, [row for row in rows if row.get("detail") is not None and lo <= row["detail"] <= hi])
            for label, lo, hi in bands]


def build(minutes: list[tuple], points: list[tuple[int, float]], hour: list[dict], four: list[dict],
          now: int | None = None) -> tuple[dict, list[dict]]:
    now = int(now or time.time())
    fng_rows = _attach(fng_trades(fold_bars(minutes, FNG["bar"], now), points, now), hour)
    nr7_rows = _attach(nr7_trades(fold_bars(minutes, NR7["bar"], now), now), four)
    fng = _pack(FNG, fng_rows, hour, _fear_slices(fng_rows))
    nr7 = _pack(NR7, nr7_rows, four, [
        ("Лонг, те же ставки", [row for row in nr7_rows if row["side"] == "up"]),
        ("Шорт, те же ставки", [row for row in nr7_rows if row["side"] == "down"]),
    ])
    report = {
        "generated_at": now,
        "orders": False,
        "price": "mid",
        "min_bets": MIN_BETS,
        "note": "Разбор двух правил по BTC, не разрешение торговать. Цена — первая середина. Свечи Binance, не сделки Bybit. "
                "Подтверждение то же: на последней трети окон не меньше 30 ставок и нижняя граница выше нуля.",
        "rules": [fng, nr7],
    }
    bets = []
    for rule, rows in ((FNG["key"], fng_rows), (NR7["key"], nr7_rows)):
        for row in rows:
            bets.append((rule, row["opened_at"], row["closed_at"], row["side"], row["start_ts"],
                         row["price"], row["outcome"], int(row["hit"]), row["ret"], row["detail"]))
    return report, bets


def replace_bets(conn, bets: list[tuple]) -> None:
    with db.write(conn):
        conn.execute("DELETE FROM exchange_rule_bets")
        conn.executemany(
            """INSERT INTO exchange_rule_bets
               (rule, opened_at, closed_at, side, start_ts, price, outcome, hit, ret, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            bets,
        )


def rebuild(points: list[tuple[int, float]] | None = None) -> tuple[dict, list[tuple]]:
    """Считать отчёт по базам. points — уже известный индекс страха (ts, value)."""
    conn = db.connect(db.DB_PATH, init=False, shared=False)
    try:
        minutes = [tuple(row) for row in conn.execute(
            "SELECT ts, open, high, low, close FROM klines ORDER BY ts")]
        if points is None:
            points = [(int(row["ts"]), float(row["value"])) for row in conn.execute(
                """SELECT ts, value FROM external_points
                   WHERE source = 'alternative' AND name = 'fng' ORDER BY ts""")]
    finally:
        conn.close()
    return build(minutes, points, _windows(TF_1H.db_path), _windows(TF_4H.db_path))
