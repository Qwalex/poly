"""Какой набор режимов обслуживает процесс.

Обычный запуск — один сервер: BTC, ETH, SOL, XRP и золото. Журналы автоставок
остаются разными файлами. ACTIVE подменяет набор только если его записали до импорта app.main.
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
                 telegram: bool, cors: bool, writer_keys: set[str],
                 auto_paths: dict[str, Path] | None = None):
        self.frames = frames
        self._markets = markets_by_tf
        self.auto_path = auto_path
        self.telegram = telegram
        self.cors = cors
        self.writer_keys = writer_keys
        self._auto = dict(auto_paths or {})

    def market_for(self, tf) -> Market:
        return self._markets[tf.key]

    def is_writer(self, tf) -> bool:
        return tf.key in self.writer_keys

    def auto_path_for(self, key: str) -> Path:
        """Журнал автоставок этого режима. BTC и остальные активы лежат в разных файлах."""
        return self._auto.get(key, self.auto_path)

    def journals(self) -> list[tuple[Path, tuple[str, ...]]]:
        """Группы режимов с общим журналом, в порядке кадров."""
        groups: dict[Path, list[str]] = {}
        order: list[Path] = []
        for key in self.frames:
            path = self.auto_path_for(key)
            if path not in groups:
                groups[path] = []
                order.append(path)
            groups[path].append(key)
        return [(path, tuple(groups[path])) for path in order]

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
    frames = dict(TIMEFRAMES)
    return Host(
        frames=frames,
        markets_by_tf={key: market for key in frames},
        auto_path=db.DB_PATH,
        telegram=True,
        cors=False,
        writer_keys={"5m"},
        auto_paths={key: db.DB_PATH for key in frames},
    )


def asset_host() -> Host:
    """ETH, SOL, XRP и золото. Их журнал не пишется в базу BTC."""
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
    journal = auto_db_path()
    return Host(
        frames=frames,
        markets_by_tf=markets_by_tf,
        auto_path=journal,
        telegram=False,
        cors=False,
        writer_keys=writers,
        auto_paths={key: journal for key in frames},
    )


def full_host() -> Host:
    """BTC и остальные активы в одном процессе. Журналы автоставок не смешиваются."""
    btc = btc_host()
    assets = asset_host()
    return Host(
        frames={**btc.frames, **assets.frames},
        markets_by_tf={**btc._markets, **assets._markets},
        auto_path=btc.auto_path,
        telegram=True,
        cors=False,
        writer_keys=set(btc.writer_keys) | set(assets.writer_keys),
        auto_paths={**btc._auto, **assets._auto},
    )


def current_host() -> Host:
    return ACTIVE if ACTIVE is not None else full_host()
