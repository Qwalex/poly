"""Справедливая вероятность Up без цены рынка: только Chainlink и волатильность BTC.

Окно резолвится как TWAP60(конец) ≥ TWAP60(старт). Цена BTC считается случайным блужданием без сноса
с секундной дисперсией σ² (по минутным свечам Binance). Тогда разность TWAP распределена нормально:

- текущее окно, до конца R ≥ 60 с: среднее S − старт, дисперсия σ²(R − 40);
- последняя минута, R < 60 с: часть итогового TWAP уже известна по секундным ценам,
  среднее ((60 − R)·Ā + R·S)/60 − старт, дисперсия σ²R³/10800;
- следующее окно, до старта R' ≤ 60 с: цена старта ещё формируется, среднее (60 − R')/60·(S − Ā),
  дисперсия σ²(260 + R' − R'²/60 + R'³/10800); раньше чем за минуту до старта — 50%.

На истории (Binance вместо Chainlink) формула без подгонки откалибрована и точнее логистической модели.
"""

from __future__ import annotations

import math

from app.chainlink import ChainlinkFeed
from app.timeframes import TF_5M, Timeframe

TWAP_SECONDS = 60


def _phi(z: float) -> float:
    return 0.5 * (1 + math.erf(z / math.sqrt(2)))


def _prob(mean: float, var: float) -> float:
    if var <= 0:
        return 1.0 if mean >= 0 else 0.0
    return min(0.999, max(0.001, _phi(mean / math.sqrt(var))))


def sigma_per_second(sigma_1m: float, spot: float) -> float:
    """σ минутной лог-доходности → σ цены в долларах за секунду."""
    return sigma_1m * spot / math.sqrt(60)


def _realized_avg(feed: ChainlinkFeed, from_ts: int, to_ts: int, fallback: float) -> float:
    total, n = feed.spot_sum(from_ts, to_ts)
    return total / n if n else fallback


def current(feed: ChainlinkFeed, start_ts: int, sigma_1m: float | None, ptb_fallback: float | None,
            fallback_source: str = "gamma", end_ts: int | None = None,
            tf: Timeframe = TF_5M) -> dict | None:
    last = feed.latest("spot")
    if not last or not sigma_1m or not math.isfinite(sigma_1m) or sigma_1m <= 0:
        return None
    t, spot = last
    if not math.isfinite(spot) or spot <= 0:
        return None
    ptb = feed.at("twap", start_ts) or ptb_fallback
    if ptb is None or not math.isfinite(ptb) or ptb <= 0:
        return None
    end = end_ts if end_ts is not None else tf.next_start(start_ts)
    remaining = end - t
    sig2 = sigma_per_second(sigma_1m, spot) ** 2
    if remaining <= 0:
        final = feed.at("twap", end) or spot
        mean, var = final - ptb, 0.0
    elif remaining >= TWAP_SECONDS:
        mean, var = spot - ptb, sig2 * (remaining - 40)
    else:
        avg = _realized_avg(feed, end - TWAP_SECONDS, t + 1, spot)
        mean = ((TWAP_SECONDS - remaining) * avg + remaining * spot) / TWAP_SECONDS - ptb
        var = sig2 * remaining ** 3 / 10800
    if not math.isfinite(mean) or not math.isfinite(var) or var < 0:
        return None
    twap_now = feed.latest("twap")
    return {"p": _prob(mean, var), "ptb": ptb, "ptb_source": "rtds" if feed.at("twap", start_ts) else fallback_source,
            "spot": spot, "twap": twap_now[1] if twap_now else None, "lead": mean,
            "sd": math.sqrt(var) if var > 0 else 0.0, "remaining": remaining, "at": t}


def upcoming(feed: ChainlinkFeed, start_ts: int, sigma_1m: float | None) -> dict | None:
    last = feed.latest("spot")
    if not last or not sigma_1m or not math.isfinite(sigma_1m) or sigma_1m <= 0:
        return None
    t, spot = last
    if not math.isfinite(spot) or spot <= 0:
        return None
    until = start_ts - t
    if until > TWAP_SECONDS:
        return {"p": 0.5, "spot": spot, "lead": 0.0, "sd": None, "until_start": until, "at": t}
    until = max(until, 0)
    sig2 = sigma_per_second(sigma_1m, spot) ** 2
    avg = _realized_avg(feed, start_ts - TWAP_SECONDS, t + 1, spot)
    mean = (TWAP_SECONDS - until) / TWAP_SECONDS * (spot - avg)
    var = sig2 * (260 + until - until ** 2 / 60 + until ** 3 / 10800)
    if not math.isfinite(mean) or not math.isfinite(var) or var < 0:
        return None
    return {"p": _prob(mean, var), "spot": spot, "lead": mean, "sd": math.sqrt(var), "until_start": until, "at": t}
