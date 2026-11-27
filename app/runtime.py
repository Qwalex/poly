"""Какой набор режимов обслуживает этот процесс.

BTC-процесс оставляет ACTIVE пустым. Процесс активов записывает туда свой набор
до импорта app.main, поэтому цикл на порту 8050 этот модуль не подменяет.
"""

from __future__ import annotations

from pathlib import Path

ACTIVE = None


class Market:
    """Общая база одного актива: свечи, Chainlink, фьючерсы."""

    def __init__(self, path: Path, symbols: tuple[str, ...], chainlink: str, kline_start: int | None):
        self.path = path
        self.symbols = symbols
        self.chainlink = chainlink
        self.kline_start = kline_start
        self.symbol = symbols[0]


class Host:
    def __init__(self, frames: dict, markets_by_tf: dict[str, Market], auto_path: Path,
                 telegram: bool, cors: bool, writer_keys: set[str]):
        self.frames = frames
        self._markets = markets_by_tf
        self.auto_path = auto_path
        self.telegram = telegram
        self.cors = cors
        self.writer_keys = writer_keys

    def market_for(self, tf) -> Market:
        return self._markets[tf.key]

    def is_writer(self, tf) -> bool:
        return tf.key in self.writer_keys

    def markets(self) -> list[Market]:
        seen: list[Market] = []
        for market in self._markets.values():
            if market not in seen:
                seen.append(market)
        return seen


def btc_host() -> Host:
    from app import db
    from app.binance import SYMBOL
    from app.timeframes import TIMEFRAMES

    market = Market(db.DB_PATH, (SYMBOL,), "btc/usd", None)
    return Host(
        frames=dict(TIMEFRAMES),
        markets_by_tf={key: market for key in TIMEFRAMES},
        auto_path=db.DB_PATH,
        telegram=True,
        cors=False,
        writer_keys={"5m"},
    )


def asset_host() -> Host:
    """ETH, SOL, XRP и золото. Меняет список автоставок только в этом процессе."""
    from app import db
    from app.assets import CHAINLINK, auto_db_path, catalog, market_path, writer_frame

    rows = catalog()
    frames = {tf.key: tf for _, tf in rows}
    by_asset: dict[str, list] = {}
    for asset, tf in rows:
        by_asset.setdefault(asset.key, []).append((asset, tf))
    markets_by_tf: dict[str, Market] = {}
    writers: set[str] = set()
    for pairs in by_asset.values():
        asset = pairs[0][0]
        start = min(tf.series_start for _, tf in pairs) - 10 * 86400
        market = Market(market_path(asset), asset.binance, CHAINLINK[asset.key], start)
        writer = f"{asset.key}-{writer_frame(asset)}"
        for _, tf in pairs:
            markets_by_tf[tf.key] = market
            if tf.key == writer:
                writers.add(tf.key)
    db.AUTO_TFS = tuple(frames)
    return Host(
        frames=frames,
        markets_by_tf=markets_by_tf,
        auto_path=auto_db_path(),
        telegram=False,
        cors=True,
        writer_keys=writers,
    )


def current_host() -> Host:
    return ACTIVE if ACTIVE is not None else btc_host()
