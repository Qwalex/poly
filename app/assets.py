"""Каталог ETH, SOL, XRP и золота. Эти режимы не входят в TIMEFRAMES и не живут в цикле BTC.

Окна — в data/assets/{актив}/{режим}.sqlite. Общие свечи, Chainlink и фьючерсы — в
data/assets/{актив}/market.sqlite. Автоставки всех этих режимов — в data/assets/auto.sqlite.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, replace
from pathlib import Path

from .timeframes import DATA_DIR, TF_15M, TF_1D, TF_1H, TF_4H, TF_5M, Timeframe

SHORT_DAYS = 30
# Сутки: 30 дней не дают 30 окон на проверке, берём всю серию с той же эпохи, что у BTC.
DAILY_SERIES_START = TF_1D.series_start

_TEMPLATES = {"5m": TF_5M, "15m": TF_15M, "1h": TF_1H, "4h": TF_4H, "1d": TF_1D}


@dataclass(frozen=True)
class Asset:
    key: str
    name: str
    binance: tuple[str, ...]
    frames: tuple[str, ...]


ASSETS: tuple[Asset, ...] = (
    Asset("eth", "ETH", ("ETHUSDT",), ("5m", "15m", "1h", "4h", "1d")),
    Asset("sol", "SOL", ("SOLUSDT",), ("5m", "15m", "1h", "4h", "1d")),
    Asset("xrp", "XRP", ("XRPUSDT",), ("5m", "15m", "1h", "4h", "1d")),
    Asset("xau", "золото", ("XAUUSDT", "PAXGUSDT"), ("15m", "1h")),
)

# Поток PolyBolt. Если символ молчит, цену старта добирают Gamma и свечи.
CHAINLINK = {"eth": "eth/usd", "sol": "sol/usd", "xrp": "xrp/usd", "xau": "xau/usd"}

# Проверено по Gamma: префикс slug + unix старта. У золота нет 5 минут, 4 часов и дня.
_SERIES = {
    "eth": {
        "5m": ("eth-up-or-down-5m", 10683, "eth-updown-5m-"),
        "15m": ("eth-up-or-down-15m", 10191, "eth-updown-15m-"),
        "1h": ("eth-up-or-down-hourly", 10117, "eth-updown-1h-"),
        "4h": ("eth-up-or-down-4h", 10332, "eth-updown-4h-"),
        "1d": ("eth-up-or-down-daily", 40, "eth-updown-1d-"),
    },
    "sol": {
        "5m": ("sol-up-or-down-5m", 10686, "sol-updown-5m-"),
        "15m": ("sol-up-or-down-15m", 10423, "sol-updown-15m-"),
        "1h": ("solana-up-or-down-hourly", 10122, "sol-updown-1h-"),
        "4h": ("sol-up-or-down-4h", 10333, "sol-updown-4h-"),
        "1d": ("solana-up-or-down-daily", 10086, "sol-updown-1d-"),
    },
    "xrp": {
        "5m": ("xrp-up-or-down-5m", 10685, "xrp-updown-5m-"),
        "15m": ("xrp-up-or-down-15m", 10422, "xrp-updown-15m-"),
        "1h": ("xrp-up-or-down-hourly", 10123, "xrp-updown-1h-"),
        "4h": ("xrp-up-or-down-4h", 10327, "xrp-updown-4h-"),
        "1d": ("xrp-up-or-down-daily", 10100, "xrp-updown-1d-"),
    },
    "xau": {
        "15m": ("gold-up-or-down-15m", 12967, "xau-updown-15m-"),
        "1h": ("gold-up-or-down-1h", 12976, "xau-updown-1h-"),
    },
}


def market_path(asset: Asset) -> Path:
    """Свечи, Chainlink и фьючерсы актива. Не база BTC."""
    return DATA_DIR / "assets" / asset.key / "market.sqlite"


def auto_db_path() -> Path:
    """Журнал автоставок ETH, SOL, XRP и золота. Строки BTC сюда не пишутся."""
    return DATA_DIR / "assets" / "auto.sqlite"


def writer_frame(asset: Asset) -> str:
    """Кто пишет общие свечи. У золота пяти минут нет — пишет 15м."""
    return "5m" if "5m" in asset.frames else asset.frames[0]


def _bounds(template: Timeframe, frame: str, now: int, asset_key: str) -> tuple[int, int]:
    if frame == "4h":
        # Slug числовой с начала серии. Сетка часов Нью-Йорка — у шаблона TF_4H.
        start = template.window_start(TF_4H.series_start)
        return start, start
    if frame == "1d":
        return DAILY_SERIES_START, template.new_format_from
    if frame == "1h" and asset_key != "xau":
        # 30 дней целиком уходят в проверку модели (test_days=30), на обучение не остаётся порога.
        # Берём ту же эпоху, что у часовой серии BTC: пустые ранние куски API просто не возвращает.
        start = template.window_start(TF_1H.series_start)
        return start, template.new_format_from
    if frame == "1h":
        # Золото на часе началось в конце октября 2026. Раньше серии нет.
        start = template.window_start(now - 40 * 86400)
        new_format = template.new_format_from
        if start >= new_format:
            new_format = start
        return start, new_format
    start = template.window_start(now - SHORT_DAYS * 86400)
    return start, start


def frame_for(asset: Asset, frame: str, now: int | None = None) -> Timeframe:
    """Режим актива. Ключ уникальный, в TIMEFRAMES его нет."""
    template = _TEMPLATES[frame]
    slug, series_id, prefix = _SERIES[asset.key][frame]
    start, new_format = _bounds(template, frame, int(time.time()) if now is None else now, asset.key)
    return replace(
        template,
        key=f"{asset.key}-{frame}",
        label=f"{asset.name}, {template.label}",
        series_slug=slug,
        series_id=series_id,
        slug_prefix=prefix,
        series_start=start,
        new_format_from=new_format,
        db_name=f"assets/{asset.key}/{frame}.sqlite",
        crypto_price_variant=None,
    )


def catalog(now: int | None = None) -> list[tuple[Asset, Timeframe]]:
    stamp = int(time.time()) if now is None else now
    return [(asset, frame_for(asset, frame, stamp)) for asset in ASSETS for frame in asset.frames]
