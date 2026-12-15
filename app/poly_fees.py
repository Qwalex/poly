"""Единый модуль расчёта комиссий Polymarket CLOB V2.

Формула: fee = C * feeRate * p * (1 - p) = notional * feeRate * (1 - p).
Maker fee = 0. Taker fee берётся при BUY (в ask) и SELL (в bid). При резолве и MERGE комиссии нет.
"""

from __future__ import annotations

FEE_RATE_ZERO = 0.0
FEE_RATE_LOW = 0.01
FEE_RATE_HIGH = 0.05

FEE_RATE_SPORTS = FEE_RATE_HIGH
FEE_RATE_CRYPTO_HFT = FEE_RATE_HIGH
FEE_RATE_CRYPTO = FEE_RATE_LOW
FEE_RATE_WEATHER = FEE_RATE_LOW


def calc_taker_fee(notional: float, price: float, fee_rate: float) -> float:
    """Комиссия тейкера в USDC: notional * fee_rate * (1 - p)."""
    if notional <= 0 or fee_rate <= 0 or not (0.0 < price < 1.0):
        return 0.0
    fee = float(notional) * float(fee_rate) * (1.0 - float(price))
    return round(fee, 5) if fee >= 0.00001 else 0.0


def fee_per_share(price: float, fee_rate: float) -> float:
    """Комиссия тейкера в USDC на 1 акцию: fee_rate * p * (1 - p)."""
    if fee_rate <= 0 or not (0.0 < price < 1.0):
        return 0.0
    return float(fee_rate) * float(price) * (1.0 - float(price))


def taker_buy_net_return(won: bool, ask: float, fee_rate: float) -> float:
    """Чистая доходность на $1 общих затрат (stake + fee) при тейкер-покупке до резолва."""
    if not (0.0 < ask < 1.0):
        return 0.0
    if not won:
        return -1.0
    cost_mult = 1.0 + max(0.0, float(fee_rate)) * (1.0 - float(ask))
    return (1.0 / float(ask)) / cost_mult - 1.0


def taker_sell_net_proceeds(shares: float, bid: float, fee_rate: float) -> tuple[float, float]:
    """Чистая выручка и комиссия при тейкер-продаже акций в bid."""
    gross = max(0.0, float(shares) * float(bid))
    fee = calc_taker_fee(gross, bid, fee_rate)
    return max(0.0, gross - fee), fee


def fee_rate_for_frame(frame: str | None) -> float:
    """Ставка taker fee для крипто-фреймов: 0.05 для BTC 5m/15m, 0.01 для остальных."""
    f = (frame or "").strip().lower()
    if f in ("5m", "15m", "btc-5m", "btc-15m"):
        return FEE_RATE_CRYPTO_HFT
    return FEE_RATE_CRYPTO


def estimate_taker_fee_rate(event_slug: str, title: str, quote: dict | None = None) -> float:
    """Оценка ставки taker fee Polymarket CLOB V2 по метаданным рынка."""
    if quote and quote.get("fee_rate") is not None:
        try:
            v = float(quote["fee_rate"])
            if v >= 0:
                return v
        except (TypeError, ValueError):
            pass
    s = f"{event_slug} {title}".lower()

    if any(k in s for k in (
        "ornn", "rental-price", "rental price", "gpu-rental",
        "ceasefire", "prisoner-exchange", "prisoner exchange",
        "airspace", "strike-on-", "strike on ", "invade", "invasion", "war-",
        "nato", "iran", "israel", "ukraine", "russia", "taiwan", "gaza", "hezbollah",
        "geopolit", "nuclear", "treaty", "sanction",
    )):
        return FEE_RATE_ZERO

    if ("btc" in s or "bitcoin" in s) and any(k in s for k in ("-updown-5m-", "-updown-15m-", "5 min", "15 min", "5m", "15m")):
        return FEE_RATE_HIGH

    if any(k in s for k in (
        "dota2-", "dota 2", "cs2-", "counter-strike", "val-", "valorant",
        "lol-", "league of legends", "honor of kings", "map 1", "map 2", "map 3",
        "game 1", "game 2", "game 3", "bo3", "bo5", "bo1",
        "nba-", "nfl-", "nhl-", "mlb-", "ufc-", "atp-", "wta-", "epl-",
        "nba ", "nfl ", "nhl ", "mlb ", "ufc ", "soccer", "football", "tennis",
        "basketball", "hockey", "champions league", "premier league", "la liga",
        "serie a", "bundesliga", "ncaa", "esports", " vs ", " vs. ",
    )):
        return FEE_RATE_HIGH

    if any(k in s for k in (
        "election", "presidential", "senate", "house of representatives", "governor",
        "mayor", "parliament", "prime minister", "nominee", "primary", "ballot",
        "s&p 500", "sp500", "nasdaq", "dow jones", "stock", "earnings", "ipo",
        "nvda", "aapl", "tsla", "msft", "googl", "meta", "amzn", "gold ", "oil ",
        "openai", "gpt-", "claude", "gemini", "apple", "tesla", "spacex", "starship",
        "ai model", "llm", "tech ",
    )):
        return FEE_RATE_HIGH

    if any(k in s for k in (
        "fed-decision", "fed ", "interest rate", "fomc", "cpi", "gdp", "inflation",
        "unemployment", "recession", "tariff",
        "temperature", "highest temp", "weather", "rain", "snow", "hurricane",
        "btc", "bitcoin", "eth", "ethereum", "sol", "solana", "xrp", "crypto", "doge",
        "oscar", "grammy", "box office", "movie", "album", "spotify", "youtube",
        "tweet", "say ", "mention", "truth social",
        "trump", "biden", "congress", "supreme court", "cabinet",
    )):
        return FEE_RATE_LOW

    return FEE_RATE_HIGH



def _self_check() -> None:
    assert abs(calc_taker_fee(50.0, 0.50, 0.05) - 1.25) < 1e-6
    assert abs(calc_taker_fee(50.0, 0.50, 0.01) - 0.25) < 1e-6
    assert abs(calc_taker_fee(10.0, 0.10, 0.05) - 0.45) < 1e-6
    assert abs(calc_taker_fee(10.0, 0.10, 0.01) - 0.09) < 1e-6
    assert abs(calc_taker_fee(30.0, 0.30, 0.05) - 1.05) < 1e-6
    assert abs(calc_taker_fee(70.0, 0.70, 0.05) - 1.05) < 1e-6
    assert abs(taker_buy_net_return(True, 0.50, 0.0) - 1.0) < 1e-9
    assert abs(taker_buy_net_return(True, 0.50, 0.05) - (2.0 / 1.025 - 1.0)) < 1e-9
    assert taker_buy_net_return(False, 0.50, 0.05) == -1.0
    assert fee_rate_for_frame("5m") == 0.05
    assert fee_rate_for_frame("15m") == 0.05
    assert fee_rate_for_frame("1h") == 0.01
    assert fee_rate_for_frame("eth-5m") == 0.01
    assert estimate_taker_fee_rate("ornn-gpu-rental", "Ornn GPU") == 0.0
    assert estimate_taker_fee_rate("nba-lal-bos", "Lakers vs Celtics") == 0.05
    assert estimate_taker_fee_rate("highest-temperature-nyc", "Highest temperature in NYC") == 0.01
    assert estimate_taker_fee_rate("presidential-election-2028", "Election winner") == 0.05
    assert estimate_taker_fee_rate("unknown-misc-market", "Random event") == 0.05
    print("poly_fees self-check OK")


if __name__ == "__main__":
    _self_check()
