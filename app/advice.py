"""Итоговая рекомендация по окну: голоса методов и ценность каждой стороны относительно цены ставки.

Ценность считается по справедливой вероятности из Chainlink — она не зависит от цены рынка, поэтому
может показать, где рынок ошибается. Если Chainlink недоступен — по системе (модель + рынок).
Разбор истории показал, что рынок хорошо откалиброван, поэтому «ставить» советуется только с запасом.
"""

from __future__ import annotations

import math
import time

from app.db import SIGNAL_LEVEL
from app.i18n import tr

SPREAD = 0.01        # покупка по ask: примерно на цент выше середины
MIN_VALUE = 0.05     # минимальная ценность на акцию после спреда, чтобы советовать ставку
LATE_SECONDS = 20    # ближе к концу окна цена уже почти 0 или 1
# Если рынок ставит сторону дешевле этого, а оценка считает её вероятнее, расходятся они слишком сильно:
# скорее ошибается оценка (σ, цена старта), чем рынок.
MIN_BET_PRICE = 0.20
BET_CONFIRM_TICKS = 2  # ставка фиксируется, если ценность держится столько тиков подряд (тик ~3 с)


def _side(p: float | None) -> str | None:
    # NaN не равен 0.5 и не больше 0.5, поэтому без проверки он становится Down.
    if p is None or not math.isfinite(p) or p == 0.5:
        return None
    return "up" if p > 0.5 else "down"


def _name(side: str | None) -> str:
    return {"up": "Up", "down": "Down"}.get(side or "", "—")


def side_values(p: float, up_price: float, down_price: float) -> dict:
    return {"up": p - up_price - SPREAD, "down": (1 - p) - down_price - SPREAD}


def bet_side(p: float | None, up_price: float | None, down_price: float | None,
             remaining: int | None) -> tuple[str, float] | None:
    """Сторона и ценность, если по правилу совета надо ставить; иначе None.

    Ставим только на сторону, которую оценка считает вероятнее: ценность аутсайдера держится на
    разнице в несколько пунктов между оценкой и рынком и противоречит прогнозу исхода."""
    side = _side(p)
    if side is None or up_price is None or (remaining is not None and remaining < LATE_SECONDS):
        return None
    prices = {"up": up_price, "down": down_price if down_price is not None else 1 - up_price}
    value = side_values(p, prices["up"], prices["down"])[side]
    if value < MIN_VALUE or prices[side] < MIN_BET_PRICE:
        return None
    return side, value


def advise(forecast: dict, up_price: float | None, down_price: float | None, remaining: int | None,
           up_bias: float | None, *, signal_level: float | None = None, prefer_market: bool = False) -> dict:
    history = (forecast.get("history") or {}).get("p")
    fair = forecast.get("fair")
    system = forecast.get("system")
    market = forecast.get("market")
    if system is None:
        system = forecast.get("model")
    level = signal_level if isinstance(signal_level, (int, float)) and signal_level >= SIGNAL_LEVEL else SIGNAL_LEVEL
    # Пока стратегия не подтверждена и живая модель не точнее рынка — опираемся на цену Up.
    if prefer_market and market is not None and math.isfinite(market):
        p = market
        basis, basis_method = tr("market"), "market"
    else:
        p = fair if fair is not None else system
        basis = "Chainlink" if fair is not None else tr("system")
        basis_method = "fair" if fair is not None else "system" if forecast.get("system") is not None else "model"
    votes = {
        "market": _side(forecast.get("market")),
        "model": _side(forecast.get("model")),
        "history": _side(history),
        "system": _side(system),
        "fair": _side(fair),
    }
    side = _side(p)
    # side — вероятный исход; pick в ответе — сторона ставки (может быть аутсайдером, если он дёшев).
    out: dict = {"votes": votes, "side": side, "basis": basis, "basis_method": basis_method,
                 "signal_level": level, "confidence": None, "value": None,
                 "value_system": None, "agree": sum(v == side for v in votes.values() if v) if side else 0,
                 "total": sum(1 for v in votes.values() if v), "up_bias": up_bias}
    if p is None or up_price is None:
        out.update(action="skip", pick=None, title=tr("No data"),
                   reason=tr("waiting for the market price and a forecast"))
        return out
    if down_price is None:
        down_price = 1 - up_price
    out["confidence"] = max(p, 1 - p)
    out["value"] = side_values(p, up_price, down_price)
    if system is not None:
        out["value_system"] = side_values(system, up_price, down_price)

    best = max(out["value"], key=out["value"].get)
    best_value = out["value"][best]
    price = {"up": up_price, "down": down_price}
    out["price"] = price
    estimate = {"up": p, "down": 1 - p}

    if remaining is not None and remaining < LATE_SECONDS:
        lead = "up" if up_price >= 0.5 else "down"
        out.update(action="late", pick=lead, title=tr("Do not bet: too late"),
                   reason=tr("{left}s left, {side} price {price:.2f} — the outcome is almost settled, buying has no edge",
                             left=remaining, side=_name(lead), price=price[lead]))
    elif bet_side(p, up_price, down_price, remaining):
        out.update(action="bet", pick=side, title=tr("Buy {side}", side=_name(side)),
                   reason=tr("{basis}: {side} {pct:.1f}% versus price {price:.2f} — +{cents:.1f}¢ per share after the spread",
                             basis=basis, side=_name(side), pct=estimate[side] * 100,
                             price=price[side], cents=out["value"][side] * 100))
    else:
        underdog = (tr("; {side} is cheaper than its chance ({cents:+.1f}¢), but it is the less likely side — no underdog bets",
                       side=_name(best), cents=best_value * 100)
                    if side and best != side and best_value >= MIN_VALUE else "")
        if side and out["confidence"] >= level:
            out.update(action="lean", pick=side,
                       title=tr("Do not bet: {side} is more likely, but the price already says so", side=_name(side)),
                       reason=tr("{basis}: {pct:.1f}% for {side}, price {price:.2f} ({cents:+.1f}¢ per share) — you can guess it, you cannot expect to earn",
                                 basis=basis, pct=out["confidence"] * 100, side=_name(side),
                                 price=price[side], cents=out["value"][side] * 100) + underdog)
        else:
            out.update(action="skip", pick=None, title=tr("Do not bet: about 50/50"),
                       reason=tr("{basis} {pct:.1f}%", basis=basis, pct=out["confidence"] * 100)
                              + (tr(" for {side}, price {price:.2f} ({cents:+.1f}¢ per share)",
                                    side=_name(side), price=price[side], cents=out["value"][side] * 100)
                                 if side else "")
                              + underdog)
    return out


def threshold(advice: dict, asks: dict, calibration: dict | None,
              prestart: dict | None = None) -> dict | None:
    """Порог входа за более вероятную сторону: с какой вероятности покупка окупается (цена покупки), с какой
    совет говорит «купить», и как часто эта сторона выигрывала, когда метод давал такую же уверенность.
    Если есть калибровка до старта [−15, 0), сравниваем её нижнюю границу с ценой покупки."""
    side, p = advice.get("side"), advice.get("side_p")
    price = (advice.get("price") or {}).get(side)
    if side is None or p is None or price is None:
        return None
    method = advice.get("basis_method")
    rows = (calibration or {}).get(method) or []
    pre_rows = (prestart or {}).get(method) or []
    need = asks.get(side) or price + SPREAD
    pre = next((r for r in pre_rows if r["lo"] <= p < r["hi"]), None)
    thin = bool(pre and pre.get("n", 0) >= 30 and pre.get("win_lo") is not None and pre["win_lo"] <= need)
    calib = pre or next((r for r in rows if r["lo"] <= p < r["hi"]), None)
    return {"side": side, "p": p, "need": need,
            "advise": price + SPREAD + MIN_VALUE,
            "calib": calib, "calib_prestart": pre is not None, "thin_edge": thin}


class DecisionKeeper:
    """Убирает дёрганье совета внутри окна.

    Исход меняет сторону, только когда другая сторона наберёт SIGNAL_LEVEL (между 45% и 55% держится
    прежняя). Ставка фиксируется после BET_CONFIRM_TICKS тиков подряд и до конца окна не отменяется:
    купленную акцию держат до резолва, а текущая ценность показывается рядом.
    """

    def __init__(self, window: int = 300) -> None:
        self.window = window
        self.windows: dict[int, dict] = {}

    def apply(self, start_ts: int, advice: dict, now: float) -> dict:
        # Держим текущее и прошлое окно: иначе при длине > 5 мин состояние текущего стирается,
        # когда обрабатывается следующее (зафиксированная ставка пропадает).
        self.windows = {k: v for k, v in self.windows.items() if k >= start_ts - 2 * self.window}
        st = self.windows.setdefault(start_ts, {"side": None, "bet": None, "pending": None, "streak": 0})
        raw_side, conf = advice["side"], advice["confidence"]
        level = advice.get("signal_level") or SIGNAL_LEVEL
        if raw_side and conf is not None and (conf >= level or advice["action"] == "bet"):
            st["side"] = raw_side
        side = st["side"]
        p_up = None if conf is None else (conf if raw_side != "down" else 1 - conf)
        advice.update(raw_side=raw_side, side=side,
                      side_p=None if side is None or p_up is None else (p_up if side == "up" else 1 - p_up),
                      agree=sum(v == side for v in advice["votes"].values() if v) if side else 0)

        if st["bet"]:
            b = st["bet"]
            value_now = (advice.get("value") or {}).get(b["side"])
            was = f"+{b['value'] * 100:.1f} ¢" if b.get("value") is not None else "—"
            price_txt = f"{b['price']:.2f}" if b.get("price") is not None else "—"
            advice.update(action="bet", pick=b["side"], locked=b,
                          title=tr("Buy {side} — decision locked at {at}", side=_name(b["side"]), at=b["at"]),
                          reason=tr("at price {price} the edge was {was}; hold the bought share until the window ends",
                                    price=price_txt, was=was)
                                 + (tr("; edge now {cents:+.1f}¢", cents=value_now * 100) if value_now is not None else "")
                                 + (tr("; {side} is more likely now — the bet can lose", side=_name(side))
                                    if side and side != b["side"] else ""))
            return advice

        if advice.get("from_strategy") and advice["action"] in ("skip", "wait_entry"):
            # Текст стратегии не подменяется общим «цена это учитывает».
            st["pending"], st["streak"] = None, 0
            return advice

        if advice["action"] == "bet":
            pick = advice["pick"]
            st["streak"] = st["streak"] + 1 if st["pending"] == pick else 1
            st["pending"] = pick
            if st["streak"] >= BET_CONFIRM_TICKS or advice.get("confirmed"):
                price = (advice.get("price") or {}).get(pick)
                value = (advice.get("value") or {}).get(pick)
                if price is None or value is None:
                    advice.update(action="skip", pick=None, title=tr("Do not bet: no buy price"),
                                  reason=advice.get("reason") or tr("the side price did not arrive"))
                    st["pending"], st["streak"] = None, 0
                    return advice
                st["bet"] = {"side": pick, "price": price, "value": value,
                             "at": time.strftime("%H:%M:%S", time.localtime(now))}
                advice["reason"] = (advice.get("reason") or "") + tr("; decision is locked until the window ends")
            else:
                advice.update(action="wait", title=tr("Maybe buy {side} — checking", side=_name(pick)),
                              reason=tr("{reason} — waiting for the next tick to confirm", reason=advice["reason"]))
            return advice
        st["pending"], st["streak"] = None, 0

        # confidence нет, когда цена ставки не пришла: сравнение с порогом роняло весь тик,
        # и на экране оставался прошлый снимок.
        if (advice["action"] in ("lean", "skip") and side and conf is not None
                and (raw_side != side or conf < level)):
            advice.update(action="lean", pick=side,
                          title=tr("Do not bet: {side} is more likely, but the price already says so", side=_name(side)),
                          reason=tr("{basis}: {side} is {pct:.1f}% now — the side changes only when the other reaches {level:.0f}%",
                                    basis=advice["basis"], side=_name(side), pct=advice["side_p"] * 100,
                                    level=level * 100))
        return advice
