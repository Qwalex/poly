"""Сравнение стратегий торговли на собранных тиках (`signal_ticks`).

Стратегия = метод прогноза × момент входа × правило ставки × необязательный фильтр тренда BTC.
В каждом окне берётся первый тик в [вход, вход + ENTRY_TOLERANCE); ставка — покупка стороны по
реальному ask. Доходность считается на $1 ставки (ROI), отдельно — на акцию, на фиксированную сумму
и по дробному Келли от банка.

Лучшая стратегия выбирается на ранних 2/3 окон и проверяется на поздней трети: из сотен комбинаций
хотя бы одна покажется прибыльной случайно, поэтому верим только проверке. Фильтр тренда —
опциональный поиск, не признак модели. На 5m и 15m это 1 и 4 часа; сутки там не фильтруем
(соседние окна почти всегда в одном состоянии). На часе — 4 часа и сутки, на дне — 3 и 7 дней.
"""

from __future__ import annotations

import bisect
import math
import time
from datetime import datetime, timezone

from app.i18n import span_label, tr
from app.poly_fees import FEE_RATE_CRYPTO, fee_per_share, fee_rate_for_frame, taker_buy_net_return
from app.timeframes import TF_5M, Timeframe

METHODS = {
    "market": tr("Market"), "history": tr("History"), "model": tr("Model"),
    "system": tr("System"), "fair": "Chainlink",
}
ENTRIES = TF_5M.entries  # по умолчанию 5m; evaluate(tf=...) берёт моменты из режима
ENTRY_TOLERANCE = 10
# Живой сборщик иногда тикает с паузой 15–20 с; узкое окно [вход, вход+10) для 1d — один шанс в сутки.
ALERT_CATCH_UP = 90
RULES = (("fav", None), ("conf", 0.55), ("conf", 0.6), ("conf", 0.7),
         ("value", 0.0), ("value", 0.03), ("value", 0.05), ("value", 0.1))
def trend_filters(tf: Timeframe | None = None) -> tuple:
    """Без фильтра и четыре режима на каждый горизонт этого рынка. Число комбинаций не растёт."""
    spans = (tf or TF_5M).trend_spans
    return (None, *(
        {"tf": name, "mode": mode}
        for name, _minutes in spans
        for mode in ("up", "down", "with", "against")
    ))


def trend_context_key(name: str) -> str:
    return f"Тренд {name}"


# 5m/15m. Час и день подставляют свои горизонты в evaluate(tf=...).
TREND_FILTERS: tuple = trend_filters(TF_5M)
MIN_BETS = 30          # меньше ставок — оценке не верим
TRAIN_SHARE = 2 / 3
FLAT_STAKE = 10.0      # фиксированная ставка, $
BANK = 100.0           # стартовый банк для Келли, $
KELLY_FRACTION = 0.25  # четверть Келли: полный Келли при ошибке в вероятности быстро обнуляет банк
KELLY_CAP = 0.10       # не больше 10% банка в одну ставку
WINDOWS_PER_DAY = TF_5M.windows_per_day
CALIBRATION_EDGES = (0.5, 0.55, 0.6, 0.65, 0.7, 0.8, 0.9, 1.0001)
WATCH = ("model", -10, ("fav", None))  # строка сравнения входов; уведомление идёт по FROZEN, не по этому правилу
# Уведомление не следует лидеру подбора. Вход −15 с и допуск 10 с: первый тик в [−15, −5).
# Покупка, если котировка не выше p системы. Допуск цены сюда не входит: он только на ордере.
FROZEN_METHOD = "system"
FROZEN_ENTRY = -15
FROZEN_RULE = ("value", 0.0)
# Час: рынок, через 15 мин после старта, всегда вероятная сторона.
# Подбор выбирал первую минуту. На проверке сильнее выглядела 15-я, нижняя граница всё ещё не выше нуля.
HOUR_METHOD = "market"
HOUR_ENTRY = 900
HOUR_RULE = ("fav", None)
# 5 минут BTC идут тем же замороженным правилом, что и остальные режимы, кроме часа.
# Окна 21–25 ноября уже смотрели. В подтверждение входят только более поздние.
FROZEN_FRESH_FROM = int(datetime(2026, 11, 26, tzinfo=timezone.utc).timestamp())
# ETH 5m: лидер подбора прошёл проверку (n ≥ 30, нижняя граница > 0). Уведомление этого режима
# идёт по нему, а не по замороженной связке. Другие режимы ETH проверку не прошли.
ETH_CONFIRMED_TF = "eth-5m"
ETH_CONFIRMED = ("model", 180, ("conf", 0.7))
# SOL 5m: уведомление — модель в момент старта, уверенность от 55%.
# Доходность на подборе и на проверке около +10%. Нижняя граница проверки ниже нуля,
# поэтому verified ложь, пока проверка не даст n ≥ 30 и roi_lo > 0.
SOL_ALERT_TF = "sol-5m"
SOL_ALERT = ("model", 0, ("conf", 0.55))


def _duration(seconds: int) -> str:
    s = abs(seconds)
    if s >= 3600 and s % 3600 == 0:
        return tr("{n} h", n=s // 3600)
    if s >= 60 and s % 60 == 0:
        return tr("{n} min", n=s // 60)
    return tr("{n} s", n=s)


def entry_label(entry: int) -> str:
    if entry < 0:
        return tr("{when} before the start", when=_duration(entry))
    if entry == 0:
        return tr("at the start")
    return tr("{when} after the start", when=_duration(entry))


def _method_by(method: str) -> str:
    return {
        "market": tr("according to the market"), "history": tr("according to history"),
        "model": tr("according to the model"), "system": tr("according to the system"),
        "fair": tr("according to Chainlink"),
    }[method]


def rule_label(rule: tuple, method: str) -> str:
    kind, x = rule
    by = _method_by(method)
    if kind == "fav":
        return tr("always buy the side more likely {by}", by=by)
    if kind == "fav_up":
        return tr("buy Up only when it is more likely {by}", by=by)
    if kind == "conf":
        return tr("buy the likely side at {pct:.0f}% or higher {by}", by=by, pct=x * 100)
    return tr(
        "buy the likely side when it is at least {cents:.0f}¢ above the buy price {by}",
        by=by, cents=x * 100,
    )


def trend_key(trend: dict | None) -> str:
    """Ключ фильтра для PRIMARY KEY журнала: '' = без фильтра."""
    if not trend:
        return ""
    return f"{trend['tf']}|{trend['mode']}"


def trend_from_key(key: str | None) -> dict | None:
    if not key:
        return None
    tf, _, mode = key.partition("|")
    return {"tf": tf, "mode": mode} if tf and mode else None


def rule_key(rule: tuple) -> str:
    """Ключ правила для PRIMARY KEY журнала: fav | conf:0.55 | value:0.03."""
    kind, x = rule
    return kind if x is None else f"{kind}:{x}"


def alert_rule_identity(tf) -> tuple[str, int, str, str]:
    """Правило, которое может отправить ордер. Ворота проверяются только на нём."""
    key = getattr(tf, "key", "")
    if key == ETH_CONFIRMED_TF:
        method, entry, rule = ETH_CONFIRMED
    elif key == SOL_ALERT_TF:
        method, entry, rule = SOL_ALERT
    elif key == "1h" or str(key).endswith("-1h"):
        method, entry, rule = HOUR_METHOD, HOUR_ENTRY, HOUR_RULE
    else:
        method, entry, rule = FROZEN_METHOD, FROZEN_ENTRY, FROZEN_RULE
    return method, entry, rule_key(rule), label(method, entry, rule)


def rule_from_key(key: str) -> tuple:
    if ":" not in key:
        return (key, None)
    kind, _, raw = key.partition(":")
    return (kind, float(raw))


def trend_label(trend: dict | None) -> str:
    if not trend:
        return ""
    name, mode = span_label(trend["tf"]), trend["mode"]
    if mode == "up":
        return tr("only if the {name} trend is up", name=name)
    if mode == "down":
        return tr("only if the {name} trend is down", name=name)
    if mode == "with":
        return tr("only with the {name} trend", name=name)
    return tr("only against the {name} trend", name=name)


def label(method: str, entry: int, rule: tuple, trend: dict | None = None) -> str:
    base = f"{METHODS[method]}, {entry_label(entry)}: {rule_label(rule, method)}"
    extra = trend_label(trend)
    return f"{base}, {extra}" if extra else base


def trend_allows(direction: str | None, side: str, filt: dict | None) -> bool:
    """Фильтр тренда: нет фильтра — всегда да; нет направления в контексте — ставка не проходит."""
    if not filt:
        return True
    if direction not in ("рост", "падение"):
        return False
    mode = filt["mode"]
    if mode == "up":
        return direction == "рост"
    if mode == "down":
        return direction == "падение"
    want = "up" if direction == "рост" else "down"
    if mode == "against":
        want = "down" if want == "up" else "up"
    return side == want


def forecast_trend(forecast: dict, tf: str) -> str | None:
    """Направление из живого forecast['context']['trends'] → 'рост' / 'падение'."""
    for t in (forecast.get("context") or {}).get("trends") or []:
        change = t.get("change")
        if t.get("name") == tf and isinstance(change, (int, float)) and math.isfinite(change) and change != 0:
            return "рост" if change > 0 else "падение"
    return None


def _row_p(row: dict, method: str) -> float | None:
    return row["up"] if method == "market" else row[f"p_{method}"]


def forecast_p(forecast: dict, method: str) -> float | None:
    if method == "history":
        return (forecast.get("history") or {}).get("p")
    return forecast.get(method)


def pick(p: float | None, rule: tuple, up_ask: float | None, down_ask: float | None) -> tuple | None:
    """(сторона, цена покупки, вероятность стороны по методу) или None, если правило не ставит."""
    if p is None or not math.isfinite(p) or p == 0.5:
        return None
    side = "up" if p > 0.5 else "down"
    p_side = p if side == "up" else 1 - p
    ask = up_ask if side == "up" else down_ask
    if ask is None or not 0 < ask < 1:
        return None
    kind, x = rule
    if kind == "fav_up" and side != "up":
        return None
    if kind == "conf" and p_side < x:
        return None
    if kind == "value" and p_side - ask < x:
        return None
    return side, ask, p_side


def _phi(z: float) -> float:
    return 0.5 * (1 + math.erf(z / math.sqrt(2)))


def _wilson(wins: int, n: int) -> tuple[float, float]:
    z = 1.96
    p = wins / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return centre - half, centre + half


def _p_profit(roi: float, sd: float, n: int, bets: float) -> float | None:
    """Вероятность, что за `bets` будущих ставок итог в плюсе. Учитывает и случайность исходов (sd²·bets),
    и неточность самой оценки ROI по n ставкам (sd²/n·bets²)."""
    if sd <= 0 or n < 2 or bets <= 0:
        return None
    return _phi(roi * bets / math.sqrt(sd * sd * bets + sd * sd / n * bets * bets))


def success(test: dict, bets_per_day: float) -> dict | None:
    """Вероятность успеха стратегии по проверке (окна, которых подбор не видел)."""
    n = test.get("n", 0)
    if n < 2:
        return None
    lo, hi = _wilson(test["wins"], n)
    sd = test["roi_sd"]
    return {
        "win_rate": test["wins"] / n, "win_lo": lo, "win_hi": hi,
        "p_profitable": _phi(test["roi"] / (sd / math.sqrt(n))) if sd > 0 else None,
        "bets_per_day": bets_per_day,
        "p_day": _p_profit(test["roi"], sd, n, bets_per_day),
        "p_week": _p_profit(test["roi"], sd, n, bets_per_day * 7),
    }


def _stats(bets: list[tuple[float, float, float]], fee_rate: float = FEE_RATE_CRYPTO) -> dict:
    """bets: (выиграл 0/1, цена покупки, вероятность стороны по методу), по времени.
    Учитывает официальную taker fee Polymarket CLOB V2 при покупке по ask."""
    n = len(bets)
    if not n:
        return {"n": 0}
    returns = [taker_buy_net_return(bool(won), ask, fee_rate) for won, ask, _ in bets]
    mean = sum(returns) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in returns) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")

    pnl, peak, drawdown = 0.0, 0.0, 0.0
    for r in returns:
        pnl += FLAT_STAKE * r
        peak = max(peak, pnl)
        drawdown = max(drawdown, peak - pnl)

    bank, kelly_bets = BANK, 0
    for (won, ask, p_side), r in zip(bets, returns):
        eff_ask = min(0.999, ask + fee_per_share(ask, fee_rate))
        f = min(KELLY_CAP, KELLY_FRACTION * max(0.0, (p_side - eff_ask) / (1 - eff_ask)))
        if f > 0:
            kelly_bets += 1
            bank *= 1 + f * r

    return {
        "n": n, "wins": int(sum(b[0] for b in bets)), "avg_ask": sum(b[1] for b in bets) / n,
        "roi": mean, "roi_lo": mean - half, "roi_hi": mean + half, "roi_sd": sd,
        "ev_share": sum(won - ask - fee_per_share(ask, fee_rate) for won, ask, _ in bets) / n,
        "flat_pnl": pnl, "flat_drawdown": drawdown, "kelly_bank": bank, "kelly_bets": kelly_bets,
    }


def stability_rank(stats: dict) -> tuple:
    """Порядок лидера на подборе: ровнее край, а не выше доходность.

    Мера — t-статистика ROI, среднее / (разброс / sqrt(n)). Связка с небольшим,
    но повторяемым плюсом обходит связку с высоким ROI, который скачет от ставки
    к ставке. При равной устойчивости выше та, где больше ставок. Одинаковая
    доходность у всех ставок (разброс 0) идеально ровная: плюс выше любого шума,
    минус — ниже. Проверка в этот ключ не входит.
    """
    n = stats.get("n") or 0
    roi = stats.get("roi")
    sd = stats.get("roi_sd")
    if not isinstance(roi, (int, float)) or isinstance(roi, bool) or not math.isfinite(roi) or n < 2:
        return (0, float("-inf"), 0)
    if not isinstance(sd, (int, float)) or isinstance(sd, bool) or not math.isfinite(sd):
        return (0, float("-inf"), 0)
    if sd <= 0:
        sign = 1 if roi > 0 else (-1 if roi < 0 else 0)
        return (sign, float(roi), n)
    t = roi * math.sqrt(n) / sd
    if not math.isfinite(t):
        return (0, float("-inf"), 0)
    return (0, t, n)


def _entry_rows(rows: list[dict], entries: tuple = ENTRIES) -> dict[int, list[dict]]:
    """Для каждого момента входа — первый тик каждого окна в [вход, вход + допуск)."""
    out: dict[int, list[dict]] = {e: [] for e in entries}
    taken: set[tuple[int, int]] = set()
    for r in rows:
        for e in entries:
            if e <= r["offset"] < e + ENTRY_TOLERANCE and (r["start_ts"], e) not in taken:
                taken.add((r["start_ts"], e))
                out[e].append(r)
    return out


def _reliability(picks: list[dict], method: str) -> dict:
    pairs = [(_row_p(r, method), r["outcome"] == "up") for r in picks if _row_p(r, method) is not None]
    decided = [(p, y) for p, y in pairs if p != 0.5]
    if not pairs:
        return {"n": 0}
    return {"n": len(pairs),
            "accuracy": sum((p > 0.5) == y for p, y in decided) / len(decided) if decided else None,
            "brier": sum((p - y) ** 2 for p, y in pairs) / len(pairs)}


def calibration(rows: list[dict], *, offset_lo: int | None = None,
                 offset_hi: int | None = None) -> dict[str, list[dict]]:
    """Как часто сторона метода выигрывала при данной уверенности; из каждого окна — первый тик в диапазоне,
    иначе одно окно с сотней тиков весило бы как сотня окон.
    offset_lo/offset_hi — окно секунд до старта (hi не входит), отдельно от калибровки внутри окна."""
    out = {}
    for method in METHODS:
        seen: set[tuple[int, int]] = set()
        acc: dict[int, list[int]] = {}
        for r in rows:
            if offset_lo is not None and not (offset_lo <= r["offset"] < offset_hi):
                continue
            p = _row_p(r, method)
            if p is None or p == 0.5:
                continue
            i = bisect.bisect_right(CALIBRATION_EDGES, max(p, 1 - p)) - 1
            if (r["start_ts"], i) in seen:
                continue
            seen.add((r["start_ts"], i))
            a = acc.setdefault(i, [0, 0])
            a[0] += ("up" if p > 0.5 else "down") == r["outcome"]
            a[1] += 1
        out[method] = [{"lo": CALIBRATION_EDGES[i], "hi": CALIBRATION_EDGES[i + 1], "n": n, "win": w / n,
                        "win_lo": _wilson(w, n)[0], "win_hi": _wilson(w, n)[1]}
                       for i, (w, n) in sorted(acc.items())]
    return out


def window_context(starts: list[int], closes: list[tuple[int, float]], futures: list[dict],
                   tf: Timeframe = TF_5M) -> dict[int, dict]:
    """Условия рынка перед каждым окном (по данным до минуты перед стартом): тренд BTC на горизонтах
    режима, волатильность за час, время, перевес покупок тейкеров, изменение открытого интереса за час."""
    price = dict(closes)
    fut = {r["ts"]: r for r in futures}
    raw: dict[int, dict] = {}
    for s in starts:
        ref = price.get(s - 60)
        ctx: dict = {"Время (UTC)": f"{(time.gmtime(s).tm_hour // 6) * 6:02d}–{(time.gmtime(s).tm_hour // 6) * 6 + 6:02d}",
                     "День": "выходные" if time.gmtime(s).tm_wday >= 5 else "будни"}
        for name, minutes in tf.trend_spans:
            past = price.get(s - 60 - minutes * 60)
            if (ref and past and ref != past and math.isfinite(ref) and math.isfinite(past)):
                ctx[trend_context_key(name)] = "рост" if ref > past else "падение"
        hour = [price.get(s - 60 - 60 * i) for i in range(61)]
        if ref and all(v is not None and v > 0 and math.isfinite(v) for v in hour):
            rets = [math.log(a / b) for a, b in zip(hour, hour[1:])]
            m = sum(rets) / len(rets)
            ctx["_vol"] = math.sqrt(sum((r - m) ** 2 for r in rets) / len(rets))
        last = fut.get((s // 300) * 300 - 300)
        hour_ago = fut.get((s // 300) * 300 - 3900)
        ratio = last.get("taker_ratio") if last else None
        # Ноль — это все продажи, а не «нет данных»; ровно 1 — не перевес.
        if ratio is not None and math.isfinite(ratio) and ratio != 1:
            ctx["Покупки тейкеров, 5 мин"] = "перевес покупок" if ratio > 1 else "перевес продаж"
        oi = last.get("open_interest") if last else None
        prev_oi = hour_ago.get("open_interest") if hour_ago else None
        if (oi is not None and prev_oi is not None and math.isfinite(oi) and math.isfinite(prev_oi)
                and oi != prev_oi):
            ctx["Открытый интерес за час"] = "рост" if oi > prev_oi else "падение"
        raw[s] = ctx
    vols = sorted(c["_vol"] for c in raw.values() if "_vol" in c)
    if len(vols) >= 3:
        lo, hi = vols[len(vols) // 3], vols[2 * len(vols) // 3]
        for c in raw.values():
            if "_vol" in c:
                c["Волатильность за час"] = "низкая" if c["_vol"] < lo else "высокая" if c["_vol"] >= hi else "средняя"
    for c in raw.values():
        c.pop("_vol", None)
    return raw


def _slices(bets: list[tuple[int, tuple]], context: dict[int, dict], outcomes: dict[int, str]) -> list[dict]:
    """Результат стратегии и доля Up в разрезе каждого условия."""
    names = sorted({k for c in context.values() for k in c})
    out = []
    for name in names:
        values = sorted({c[name] for c in context.values() if name in c})
        rows = []
        for value in values:
            wins = [s for s, c in context.items() if c.get(name) == value and s in outcomes]
            rows.append({"value": value, "windows": len(wins),
                         "up_rate": sum(outcomes[s] == "up" for s in wins) / len(wins) if wins else None,
                         "bets": _stats([b for s, b in bets if context.get(s, {}).get(name) == value])})
        out.append({"name": name, "values": rows})
    return out


# Уровни уверенности для порога, где край (выигрыш − ask) на проверке положительный.
EDGE_LEVELS = tuple(e for e in CALIBRATION_EDGES if 0.55 <= e < 1)
# Входы семейства WATCH: модель, без тренда. Сравниваем отдельно, методы не смешиваем.
COMPARE_ENTRIES = (-10, 0, 10)
COMPARE_RULES = (("fav", None), ("fav_up", None))
# Ставка только на Up: Down пропускаем. В пары с фильтром тренда не входит.
UP_ONLY_RULES = (("fav_up", None),)


def _brief_stats(stats: dict) -> dict:
    n = stats.get("n") or 0
    wins = stats.get("wins") or 0
    return {"n": n, "wins": wins, "hit": (wins / n if n else None),
            "roi": stats.get("roi"), "roi_lo": stats.get("roi_lo")}


def _trend_passes(combo: dict, base_by: dict) -> bool:
    """Тренд в лидеры — только если на той же проверке ROI не хуже связки без фильтра.
    Меньше ставок при том же ROI — не улучшение; при лучшем ROI выборка не уже 80% базы."""
    if not combo.get("trend"):
        return True
    base = base_by.get((combo["method"], combo["entry"], tuple(combo["rule"])))
    if not base:
        return False
    te, be = combo["test"], base["test"]
    bn, tn = be.get("n") or 0, te.get("n") or 0
    broi, troi = be.get("roi"), te.get("roi")
    if bn < 1 or broi is None or troi is None or troi < broi:
        return False
    if troi == broi:
        return tn >= bn
    return tn >= bn * 0.8


def _widest_rule(kind: str) -> tuple | None:
    levels = [rule for rule in RULES if rule[0] == kind and rule[1] is not None]
    if len(levels) < 2:
        return None
    return min(levels, key=lambda rule: rule[1])


def _threshold_keeps(combo: dict, pool: dict) -> bool:
    """Более жёсткий порог той же связки не входит в отбор, если на подборе оставляет меньше 80% ставок
    самого широкого порога. Узкая уверенность с высоким ROI на малой выборке чаще случайность.
    Сравнение только по подбору, проверка в отбор не входит."""
    rule = tuple(combo["rule"])
    kind = rule[0]
    level = rule[1] if len(rule) > 1 else None
    if kind not in ("conf", "value") or level is None:
        return True
    widest = _widest_rule(kind)
    if widest is None or widest[1] == level:
        return True
    base = pool.get((combo["method"], combo["entry"], widest, trend_key(combo.get("trend"))))
    if not base:
        return True
    broad = base["train"].get("n") or 0
    if broad < MIN_BETS:
        return True
    return (combo["train"].get("n") or 0) >= broad * 0.8


def edge_level(rows: list[dict], cut: int, method: str = "system") -> dict | None:
    """Минимальная уверенность на проверке, где средний край (выигрыш − ask) > 0 и ставок ≥ 30.
    Берётся первый тик окна в [−15, 0). Нет такого уровня — в совете остаётся 55%."""
    seen: set[int] = set()
    bets: list[tuple[float, float]] = []
    for r in rows:
        if r["start_ts"] < cut or not (-15 <= r["offset"] < 0) or r["start_ts"] in seen:
            continue
        p = _row_p(r, method)
        if p is None or p == 0.5:
            continue
        side = "up" if p > 0.5 else "down"
        ask = r["up_ask"] if side == "up" else r["down_ask"]
        if ask is None or not 0 < ask < 1:
            continue
        seen.add(r["start_ts"])
        won = 1.0 if side == r["outcome"] else 0.0
        bets.append((max(p, 1 - p), won - ask))
    for level in EDGE_LEVELS:
        subset = [edge for conf, edge in bets if conf >= level]
        if len(subset) >= MIN_BETS and sum(subset) / len(subset) > 0:
            return {"method": method, "level": level, "n": len(subset),
                    "edge": sum(subset) / len(subset)}
    return None


def evaluate(rows: list[dict], context: dict[int, dict] | None = None, tf: Timeframe = TF_5M) -> dict:
    windows = sorted({r["start_ts"] for r in rows})
    entries = tf.entries
    per_day = tf.windows_per_day
    result: dict = {"generated_at": int(time.time()), "windows": len(windows), "min_bets": MIN_BETS,
                    "flat_stake": FLAT_STAKE, "bank": BANK, "kelly_fraction": KELLY_FRACTION,
                    "tf": tf.key, "best": None, "top": [], "reliability": [],
                    "calibration": calibration(rows),
                    "calibration_prestart": calibration(rows, offset_lo=-15, offset_hi=0),
                    "entry_compare": [], "edge_level": None}
    if len(windows) < 3:
        return result
    cut = windows[int(len(windows) * TRAIN_SHARE)]
    result["split_at"] = cut

    combos = []
    fee_rate = fee_rate_for_frame(tf.key)
    by_entry = _entry_rows(rows, entries)
    ctx = context or {}
    for entry, picks in by_entry.items():
        for method in METHODS:
            result["reliability"].append({"method": method, "entry": entry, **_reliability(picks, method)})
            for rule in RULES:
                if method == "market" and rule[0] == "value":
                    continue  # у рынка ценность всегда минус спред
                for trend in trend_filters(tf):
                    if trend and not ctx:
                        continue  # фильтр тренда без контекста не считаем
                    train, test = [], []
                    for s, bet in _bets(picks, method, rule, trend, ctx):
                        (train if s < cut else test).append(bet)
                    combos.append({"method": method, "entry": entry, "rule": list(rule),
                                   "trend": trend, "label": label(method, entry, rule, trend),
                                   "train": _stats(train, fee_rate), "test": _stats(test, fee_rate), "all": _stats(train + test, fee_rate)})
            # Только Up, без тренда: Down в эту выборку не входит и с fav не смешивается.
            for rule in UP_ONLY_RULES:
                train, test = [], []
                for s, bet in _bets(picks, method, rule, None, ctx):
                    (train if s < cut else test).append(bet)
                combos.append({"method": method, "entry": entry, "rule": list(rule),
                               "trend": None, "label": label(method, entry, rule),
                               "train": _stats(train, fee_rate), "test": _stats(test, fee_rate), "all": _stats(train + test, fee_rate)})

    # Лидер — самый устойчивый край на подборе, не самый большой. Тренд — только если
    # проверка не хуже базы. Жёсткий порог уверенности или края — только если на подборе
    # ставок не меньше 80% широкого.
    base_by = {(c["method"], c["entry"], tuple(c["rule"])): c for c in combos if not c.get("trend")}
    pool = {(c["method"], c["entry"], tuple(c["rule"]), trend_key(c.get("trend"))): c for c in combos}
    ranked = sorted((c for c in combos if c["train"]["n"] >= MIN_BETS
                     and _trend_passes(c, base_by) and _threshold_keeps(c, pool)),
                    key=lambda c: stability_rank(c["train"]), reverse=True)
    result["top"] = ranked[:15]
    result["entry_compare"] = _entry_compare(combos, entries)
    result["edge_level"] = edge_level(rows, cut, "system")
    # Звук и WATCH — только без тренд-фильтра, иначе переключится на случайного лидера с фильтром.
    watch_key = WATCH if WATCH[1] in entries else (WATCH[0], entries[0] if entries else 0, WATCH[2])
    watch = next((c for c in combos if c.get("trend") is None
                  and (c["method"], c["entry"], tuple(c["rule"])) == watch_key), None)
    if watch is None and combos:
        # В режимах без входа −10 с смотрим ту же модель «всегда за сторону» на ближайшем входе.
        watch = next((c for c in combos if c.get("trend") is None
                      and c["method"] == WATCH[0] and tuple(c["rule"]) == WATCH[2]), None)
    result["watch"] = {**watch, "verified": _verified(watch["test"])} if watch else None
    # WATCH не снимаем: verified только при n≥30 и roi_lo>0 на проверке этого режима.
    if ranked:
        best = dict(ranked[0])
        best_test = best["test"]
        best["verified"] = _verified(best_test)
        train = best["train"]
        best["bets_needed"] = (math.ceil((1.96 * train["roi_sd"] / train["roi"]) ** 2)
                               if train["roi"] > 0 and train["roi_sd"] > 0 else None)
        best["success"] = success(best_test, best["all"]["n"] / len(windows) * per_day)
        if context:
            outcomes = {r["start_ts"]: r["outcome"] for r in rows}
            best["slices"] = _slices(
                _bets(by_entry[best["entry"]], best["method"], tuple(best["rule"]), best.get("trend"), ctx),
                {s: c for s, c in context.items() if s in outcomes}, outcomes)
        result["best"] = best
    return result


def _entry_compare(combos: list[dict], entries: tuple) -> list[dict]:
    """Модель без тренда на −10 / 0 / +10 с: fav и только Up, отдельно."""
    out = []
    for entry in COMPARE_ENTRIES:
        if entry not in entries:
            continue
        for rule in COMPARE_RULES:
            combo = next((c for c in combos if c["method"] == "model" and c["entry"] == entry
                          and tuple(c["rule"]) == rule and not c.get("trend")), None)
            if not combo:
                continue
            out.append({"method": "model", "entry": entry, "rule": list(rule), "trend": None,
                        "label": combo["label"], "train": _brief_stats(combo["train"]),
                        "test": _brief_stats(combo["test"]), "verified": _verified(combo["test"])})
    return out


def _verified(test: dict) -> bool:
    n = test.get("n") or 0
    lo = test.get("roi_lo")
    return n >= MIN_BETS and lo is not None and lo > 0


def is_frozen(strategy: dict | None) -> bool:
    """Замороженная связка: система, −15 с, value 0, без тренда. Допуск цены на ордере, не здесь."""
    if not strategy:
        return False
    rule = strategy.get("rule")
    try:
        rule_t = tuple(rule) if rule is not None else ()
    except TypeError:
        return False
    return (strategy.get("method") == FROZEN_METHOD and strategy.get("entry") == FROZEN_ENTRY
            and rule_t == FROZEN_RULE and not strategy.get("trend"))


def _pinned(method: str, entry: int, rule: tuple, source: str, *, tight: bool = False) -> dict:
    out = {"method": method, "entry": entry, "rule": list(rule), "trend": None,
           "label": label(method, entry, rule), "verified": False, "alert_source": source,
           "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None}}
    if tight:
        out["tight"] = True
    return out


def score_pinned(rows: list[dict] | None, method: str, entry: int, rule: tuple, source: str,
                 *, tight: bool = False) -> dict:
    """Ставки заданной связки на той же отсечке, что и отбор. verified — только проверка этой связки."""
    out = _pinned(method, entry, rule, source, tight=tight)
    windows = sorted({r["start_ts"] for r in (rows or [])})
    if len(windows) < 3:
        return out
    cut = windows[int(len(windows) * TRAIN_SHARE)]
    picks = _entry_rows(rows or [], (entry,)).get(entry, [])
    train, test = [], []
    for start, bet in _bets(picks, method, rule):
        (train if start < cut else test).append(bet)
    out["train"] = _stats(train)
    out["test"] = _stats(test)
    out["verified"] = _verified(out["test"])
    return out


def confirmed_stub() -> dict:
    """ETH 5m до пересчёта. verified ложь, пока проверка этой связки не даст n ≥ 30 и roi_lo > 0."""
    return _pinned(*ETH_CONFIRMED, "leader")


def score_confirmed(rows: list[dict] | None) -> dict:
    """Ставки ETH 5m на той же отсечке, что и отбор. Подтверждение — только проверка этой связки."""
    return score_pinned(rows, *ETH_CONFIRMED, "leader")


def sol_alert_stub() -> dict:
    """SOL 5m до пересчёта. verified ложь: нижняя граница проверки ещё не выше нуля."""
    return _pinned(*SOL_ALERT, "sol", tight=True)


def score_sol_alert(rows: list[dict] | None) -> dict:
    """Ставки SOL 5m на той же отсечке, что и отбор. Подтверждение — только проверка этой связки."""
    return score_pinned(rows, *SOL_ALERT, "sol", tight=True)


def frozen_stub() -> dict:
    """Связка уведомления до пересчёта. verified ложь, пока новая пачка окон её не подтвердит."""
    return {"method": FROZEN_METHOD, "entry": FROZEN_ENTRY, "rule": list(FROZEN_RULE), "trend": None,
            "label": label(FROZEN_METHOD, FROZEN_ENTRY, FROZEN_RULE), "verified": False,
            "alert_source": "frozen", "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None}}


def frozen_bets(picks: list[dict]) -> list[tuple[int, tuple]]:
    """Ставки правила по котировке. Допуск ордера в цену ставки не входит."""
    return _bets(picks, FROZEN_METHOD, FROZEN_RULE)


def score_frozen(rows: list[dict] | None) -> dict:
    """Ставки замороженного правила только на окнах после 25 ноября. Перебор evaluate сюда не входит."""
    out = frozen_stub()
    fresh = [r for r in (rows or []) if r["start_ts"] >= FROZEN_FRESH_FROM]
    picks = _entry_rows(fresh, (FROZEN_ENTRY,)).get(FROZEN_ENTRY, [])
    bets = [bet for _, bet in frozen_bets(picks)]
    test = _stats(bets)
    out["test"] = test
    out["verified"] = _verified(test)
    return out


def watch_stub() -> dict:
    """Запасное правило, пока у режима нет лидера подбора."""
    method, entry, rule = WATCH
    return {"method": method, "entry": entry, "rule": list(rule), "trend": None,
            "label": label(method, entry, rule), "verified": False, "alert_source": "watch",
            "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None}}


def _selection_pct(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value * 100:+.1f}%"


def selection_event(result: dict, previous: dict | None, tf: str) -> dict | None:
    """Строка хронологии отбора. None — пересчёт ничего не изменил, в журнал не пишем.

    Лидер выбран по подбору. «Подтверждена» только при n ≥ 30 и нижней границе доходности > 0
    на проверке. Иначе подпись «на проверке»."""
    best = (result or {}).get("best")
    now = int(time.time())
    split_at = (result or {}).get("split_at")
    windows = (result or {}).get("windows") or 0
    if not best:
        if previous and not previous.get("label"):
            return None
        return {
            "tf": tf, "at": now, "split_at": split_at, "windows": windows,
            "method": None, "entry": None, "rule_key": None, "trend_key": None,
            "label": None, "verified": 0,
            "train_n": 0, "train_roi": None, "train_lo": None,
            "test_n": 0, "test_roi": None, "test_lo": None,
            "message": tr("No leader: no rule has 30 bets on the fit."),
        }
    train, test = best.get("train") or {}, best.get("test") or {}
    rule = tuple(best["rule"]) if best.get("rule") else ("", None)
    current = {
        "method": best.get("method"),
        "entry": best.get("entry"),
        "rule_key": rule_key(rule) if rule[0] else None,
        "trend_key": trend_key(best.get("trend")) or None,
        "verified": 1 if best.get("verified") else 0,
        "split_at": split_at,
        "train_n": train.get("n") or 0,
        "test_n": test.get("n") or 0,
    }
    if previous and all(previous.get(key) == current[key] for key in current):
        return None
    if previous is None:
        head = tr("First selection")
    elif (previous.get("method"), previous.get("entry"), previous.get("rule_key"), previous.get("trend_key")) != (
            current["method"], current["entry"], current["rule_key"], current["trend_key"]):
        head = tr("Leader changed")
    elif previous.get("verified") != current["verified"]:
        head = tr("Leader status changed")
    elif previous.get("split_at") != current["split_at"]:
        head = tr("Split moved, same leader")
    else:
        head = tr("Sample grew, same leader")
    status = tr("confirmed") if current["verified"] else tr("on test")
    message = tr(
        _SELECTION_LINE,
        head=head, label=best.get("label"), status=status,
        train_n=current["train_n"], train_roi=_selection_pct(train.get("roi")),
        train_lo=_selection_pct(train.get("roi_lo")),
        test_n=current["test_n"], test_roi=_selection_pct(test.get("roi")),
        test_lo=_selection_pct(test.get("roi_lo")), windows=windows,
    )
    return {
        "tf": tf, "at": now, "windows": windows, "label": best.get("label"),
        "train_roi": train.get("roi"), "train_lo": train.get("roi_lo"),
        "test_roi": test.get("roi"), "test_lo": test.get("roi_lo"),
        "message": message, **current,
    }


_SELECTION_HEADS = (
    ("First selection", "Первый отбор"),
    ("Leader changed", "Лидер сменился"),
    ("Leader status changed", "Статус лидера сменился"),
    ("Split moved, same leader", "Отсечка сдвинулась, лидер тот же"),
    ("Sample grew, same leader", "Выборка выросла, лидер тот же"),
    ("Selection", "Отбор"),
)
_NO_LEADER = (
    "No leader: no rule has 30 bets on the fit.",
    "Лидера нет: на подборе ни у одного правила нет 30 ставок.",
)
_SELECTION_LINE = (
    "{head}: “{label}”, {status}. Fit {train_n} bets, return {train_roi}, lower bound {train_lo}. "
    "Test {test_n} bets, return {test_roi}, lower bound {test_lo}. Windows {windows}."
)


def strategy_label_from_row(row: dict) -> str | None:
    """Подпись на текущем языке. Коды правила в журнале важнее сохранённого текста."""
    method, entry, rule_key = row.get("method"), row.get("entry"), row.get("rule_key")
    if not method or entry is None or not rule_key:
        return row.get("label")
    return label(method, int(entry), rule_from_key(str(rule_key)), trend_from_key(row.get("trend_key")))


def present_selection(row: dict) -> dict:
    """Строка хронологии на языке APP_LANG, даже если она записана на другом."""
    out = dict(row)
    message = out.get("message") or ""
    if any(message.startswith(item) for item in _NO_LEADER):
        out["label"] = None
        out["message"] = tr("No leader: no rule has 30 bets on the fit.")
        return out
    shown = strategy_label_from_row(out)
    if shown:
        out["label"] = shown
    head = next((en for en, ru in _SELECTION_HEADS if message.startswith(en) or message.startswith(ru)), None)
    if head is None or out.get("entry") is None or not out.get("rule_key"):
        return out
    out["message"] = tr(
        _SELECTION_LINE,
        head=tr(head), label=shown or out.get("label"),
        status=tr("confirmed") if out.get("verified") else tr("on test"),
        train_n=out.get("train_n") or 0,
        train_roi=_selection_pct(out.get("train_roi")),
        train_lo=_selection_pct(out.get("train_lo")),
        test_n=out.get("test_n") or 0,
        test_roi=_selection_pct(out.get("test_roi")),
        test_lo=_selection_pct(out.get("test_lo")),
        windows=out.get("windows") or 0,
    )
    return out


def hour_stub() -> dict:
    """Час до пересчёта: рынок, через 1 мин, всегда вероятная сторона."""
    return {"method": HOUR_METHOD, "entry": HOUR_ENTRY, "rule": list(HOUR_RULE), "trend": None,
            "label": label(HOUR_METHOD, HOUR_ENTRY, HOUR_RULE), "verified": False,
            "alert_source": "hour", "test": {"n": 0, "wins": 0, "roi": None, "roi_lo": None}}


def _is_hour_rule(strategy: dict | None) -> bool:
    if not strategy:
        return False
    rule = strategy.get("rule")
    try:
        rule_t = tuple(rule) if rule is not None else ()
    except TypeError:
        return False
    return (strategy.get("method") == HOUR_METHOD and strategy.get("entry") == HOUR_ENTRY
            and rule_t == HOUR_RULE and not strategy.get("trend"))


def score_hour(rows: list[dict] | None, result: dict | None = None) -> dict:
    """Ставки часового правила на той же отсечке, что и отбор. verified — только если это лидер и проверка пройдена."""
    out = hour_stub()
    windows = sorted({r["start_ts"] for r in (rows or [])})
    if len(windows) < 3:
        return out
    cut = windows[int(len(windows) * TRAIN_SHARE)]
    picks = _entry_rows(rows or [], (HOUR_ENTRY,)).get(HOUR_ENTRY, [])
    train, test = [], []
    for start, bet in _bets(picks, HOUR_METHOD, HOUR_RULE):
        (train if start < cut else test).append(bet)
    out["train"] = _stats(train)
    out["test"] = _stats(test)
    best = (result or {}).get("best") or {}
    out["verified"] = bool(_is_hour_rule(best) and best.get("verified"))
    return out


def alert_strategy(result: dict | None) -> dict:
    """Уведомление всегда по замороженной связке, не по сменяющемуся лидеру подбора.

    verified остаётся ложью, пока на окнах после 25 ноября не будет n ≥ 30 и roi_lo > 0.
    Уже просмотренные окна 21–25 ноября в этот счёт не входят.
    Звук на машине без открытого дашборда по-прежнему только у verified."""
    frozen = (result or {}).get("frozen") or frozen_stub()
    return {**frozen, "alert_source": "frozen", "verified": bool(frozen.get("verified"))}


def watch_summary(watch: dict | None) -> dict | None:
    if not watch:
        return None
    test = watch.get("test") or {}
    return {"label": watch.get("label"), "verified": bool(watch.get("verified")),
            "min_bets": MIN_BETS, "alert_source": watch.get("alert_source") or "watch",
            "entry": watch.get("entry"),
            "test": {k: test.get(k) for k in ("n", "wins", "roi", "roi_lo")}}


# Уведомление не ставит сторону хода, который уже отыгран: за 30 минут цена сходила
# минимум на 0,5% и с тех пор отошла от экстремума хотя бы на 0,2%. На поздней трети окон
# покупка Up в такой момент совпала с исходом в 46,7% случаев (721 окно). Это тормоз сигнала,
# не новая стратегия: подбор лидера по-прежнему без этого условия.
PLAYED_LOOKBACK = 30 * 60
PLAYED_MOVE = 0.005
PLAYED_PULLBACK = 0.002
PLAYED_MIN_POINTS = 10
PLAYED_MIN_SPAN = 20 * 60


def played_move(samples: list[tuple[int, float]], side: str) -> str | None:
    """Причина не входить или None. samples — (секунда, цена) от старых к новым за ~30 минут.

    Мало точек или короткий ряд запрет не ставят: дыра в ценах не должна глушить сигнал."""
    if side not in ("up", "down"):
        return None
    clean = [(int(ts), float(px)) for ts, px in samples
             if isinstance(px, (int, float)) and math.isfinite(px) and px > 0]
    if len(clean) < PLAYED_MIN_POINTS or clean[-1][0] - clean[0][0] < PLAYED_MIN_SPAN:
        return None
    ref, now = clean[0][1], clean[-1][1]
    prices = [px for _, px in clean]
    if side == "up":
        extreme = max(prices)
        move = extreme / ref - 1
        pullback = extreme / now - 1
        done = move >= PLAYED_MOVE and pullback >= PLAYED_PULLBACK and now < extreme
        if not done:
            return None
        return tr(
            "Up already moved {move:.2f}% in 30 min, price is {pull:.2f}% under the high",
            move=move * 100, pull=pullback * 100,
        )
    extreme = min(prices)
    move = 1 - extreme / ref
    pullback = now / extreme - 1
    if not (move >= PLAYED_MOVE and pullback >= PLAYED_PULLBACK and now > extreme):
        return None
    return tr(
        "Down already moved {move:.2f}% in 30 min, price is {pull:.2f}% above the low",
        move=move * 100, pull=pullback * 100,
    )


def signal(strategy: dict, forecast: dict, up_ask: float | None, down_ask: float | None,
           offset: int, *, prev_offset: int | None = None,
           catch_up: int = 0) -> dict | None:
    """Ставка стратегии, если сейчас её момент входа, правило и фильтр тренда выполнены.

    catch_up > 0: если тик перепрыгнул окно входа (prev_offset < entry ≤ offset), всё равно
    срабатываем, пока опоздание меньше catch_up секунд — иначе 1d/1h пропускают сигнал."""
    if is_frozen(strategy) or strategy.get("tight"):
        catch_up = 0  # поздний тик берёт уже другую цену
    method, entry, rule = strategy["method"], strategy["entry"], tuple(strategy["rule"])
    trend = strategy.get("trend")
    in_window = entry <= offset < entry + ENTRY_TOLERANCE
    crossed = (catch_up > 0 and prev_offset is not None
               and prev_offset < entry <= offset < entry + catch_up)
    if not (in_window or crossed):
        return None
    x = pick(forecast_p(forecast, method), rule, up_ask, down_ask)
    if not x:
        return None
    direction = forecast_trend(forecast, trend["tf"]) if trend else None
    if not trend_allows(direction, x[0], trend):
        return None
    return {"side": x[0], "ask": x[1], "p": x[2]}


def _bets(picks: list[dict], method: str, rule: tuple, trend: dict | None = None,
          context: dict[int, dict] | None = None) -> list[tuple[int, tuple]]:
    """(окно, (выиграл 0/1, цена покупки, вероятность стороны)) для каждой ставки правила."""
    out = []
    key = trend_context_key(trend["tf"]) if trend else None
    # Один раз на связку, не на каждые 500 окон: частая пауза отдаёт процессор
    # пачке чужих чтений, и подбор одного режима растягивается на десятки минут.
    time.sleep(0)
    for r in picks:
        x = pick(_row_p(r, method), rule, r["up_ask"], r["down_ask"])
        if not x:
            continue
        direction = (context or {}).get(r["start_ts"], {}).get(key) if key else None
        if not trend_allows(direction, x[0], trend):
            continue
        out.append((r["start_ts"], (float(x[0] == r["outcome"]), x[1], x[2])))
    return out


def summary(result: dict | None) -> dict:
    """Короткое состояние для блока «Что делать»."""
    if not result:
        return {"status": "collecting", "windows": 0}
    best = result.get("best")
    if not best:
        return {"status": "collecting", "windows": result["windows"], "min_bets": result["min_bets"]}
    return {"status": "verified" if best["verified"] else "testing", "windows": result["windows"],
            "label": best["label"], "trend": best.get("trend"), "train": best["train"], "test": best["test"],
            "bets_needed": best["bets_needed"], "success": best["success"]}


def apply(advice: dict, strategy: dict, forecast: dict, up_ask: float | None, down_ask: float | None,
          offset: int, prev_offset: int | None = None, catch_up: int = 0) -> dict:
    """Совет по подтверждённой стратегии: ждать момента входа, купить по правилу или не ставить.

    catch_up совпадает с уведомлением: если тик перепрыгнул окно входа, ставка ещё возможна,
    пока опоздание меньше catch_up. Иначе экран говорит «не ставить», а звук — «купить»."""
    if is_frozen(strategy) or strategy.get("tight"):
        catch_up = 0  # поздний тик берёт уже другую цену
    method, entry, rule = strategy["method"], strategy["entry"], tuple(strategy["rule"])
    trend = strategy.get("trend")
    name = strategy["label"]
    advice["from_strategy"] = True
    in_window = entry <= offset < entry + ENTRY_TOLERANCE
    crossed = (catch_up > 0 and prev_offset is not None
               and prev_offset < entry <= offset < entry + catch_up)
    if not (in_window or crossed):
        if offset < entry:
            advice.update(action="wait_entry", pick=None,
                          title=tr("Wait for the entry: in {when}", when=_duration(entry - offset)),
                          reason=tr("strategy “{name}”", name=name))
        else:
            advice.update(action="skip", pick=None,
                          title=tr("Do not bet: this strategy has no bet in this window"),
                          reason=tr("strategy “{name}” — the entry passed with no signal", name=name))
        return advice
    p = forecast_p(forecast, method)
    x = pick(p, rule, up_ask, down_ask)
    if not x:
        advice.update(action="skip", pick=None, title=tr("Do not bet: the strategy rule is not met"),
                      reason=tr("strategy “{name}”", name=name))
        return advice
    side, ask, p_side = x
    direction = forecast_trend(forecast, trend["tf"]) if trend else None
    if not trend_allows(direction, side, trend):
        advice.update(action="skip", pick=None, title=tr("Do not bet: the strategy trend is not met"),
                      reason=tr("strategy “{name}” — {trend}", name=name, trend=trend_label(trend)))
        return advice
    test = strategy.get("test") or {}
    roi = test.get("roi")
    roi_txt = "—" if roi is None else f"{roi * 100:+.1f}%"
    advice.update(action="bet", pick=side, confirmed=True, basis=METHODS[method], basis_method=method,
                  price={"up": up_ask, "down": down_ask},
                  value={"up": p - up_ask if up_ask is not None else None,
                         "down": (1 - p) - down_ask if down_ask is not None else None},
                  title=tr("Buy {side} by the strategy", side="Up" if side == "up" else "Down"),
                  reason=tr(
                      "“{name}”: {pct:.1f}% at price {ask:.2f}; test ROI {roi} on {n} bets",
                      name=name, pct=p_side * 100, ask=ask, roi=roi_txt, n=test.get("n") or 0,
                  ))
    return advice
