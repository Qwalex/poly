"""SQLite: окна, тики ставок, прогнозы, свечи BTC и агрегаты для дашборда."""

from __future__ import annotations

import json
import math
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DB_PATH = DATA_DIR / "polyhistory.sqlite"
# Прогноз системы считается сигналом, если за одну из сторон не меньше 55%.
SIGNAL_LEVEL = 0.55

SCHEMA = """
CREATE TABLE IF NOT EXISTS windows (
    start_ts          INTEGER PRIMARY KEY,
    slug              TEXT NOT NULL UNIQUE,
    end_ts            INTEGER NOT NULL,
    event_id          TEXT,
    condition_id      TEXT,
    up_token          TEXT,
    down_token        TEXT,
    resolution_source TEXT,
    price_to_beat     REAL,
    final_price       REAL,
    btc_price_source  TEXT,            -- gamma (TWAP Polymarket) | rtds (TWAP из потока) | chainlink (спот, ориентир) | binance (свечи; старые 1h/1d так и резолвились)
    outcome           TEXT NOT NULL DEFAULT 'pending',  -- up | down | pending | void (рынок так и не закрыли)
    provisional       TEXT,            -- up | down по цене ставки сразу после конца окна, до подтверждения
    volume            REAL,
    up_first          REAL,
    up_min            REAL,
    up_max            REAL,
    up_last           REAL,
    ticks_source      TEXT,            -- history | live
    history_checked   INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER
);
CREATE INDEX IF NOT EXISTS idx_windows_outcome ON windows(outcome, start_ts);

CREATE TABLE IF NOT EXISTS price_ticks (
    start_ts INTEGER NOT NULL,
    ts       INTEGER NOT NULL,
    up       REAL NOT NULL,
    down     REAL,
    source   TEXT NOT NULL,            -- history | live
    PRIMARY KEY (start_ts, ts)
);

CREATE TABLE IF NOT EXISTS forecasts (
    start_ts  INTEGER PRIMARY KEY,
    made_at   INTEGER NOT NULL,
    elapsed   INTEGER NOT NULL,
    p_market  REAL,
    p_history REAL,
    p_model   REAL,
    outcome   TEXT,
    p_system  REAL,                    -- модель + рынок; итоговый прогноз системы
    rsi_1m    REAL,                    -- RSI(14) закрытой минутной свечи на момент записи
    rsi_5m    REAL,
    rsi_15m   REAL,
    ema_gap_1m REAL,                   -- (close − EMA(20)) / close, доля; плюс = цена выше EMA
    ema_gap_5m REAL,
    ema_gap_15m REAL,
    rsi_1h    REAL,
    rsi_4h    REAL,
    rsi_1d    REAL,
    ema_gap_1h REAL,
    ema_gap_4h REAL,
    ema_gap_1d REAL,
    side_ask  REAL                    -- цена покупки стороны прогноза системы; серединой не подменяется
);

-- Каждый тик сборщика для текущего и следующего окна: цены и вероятность Up по каждому методу.
-- offset = ts − start_ts: до старта окна отрицательный. По ним сравниваются стратегии (app/strategies.py).
CREATE TABLE IF NOT EXISTS signal_ticks (
    start_ts  INTEGER NOT NULL,
    ts        INTEGER NOT NULL,
    offset    INTEGER NOT NULL,
    up        REAL,                    -- середина Up (она же прогноз рынка)
    down      REAL,
    up_ask    REAL,                    -- цена покупки Up
    down_ask  REAL,
    p_history REAL,
    p_model   REAL,
    p_system  REAL,
    p_fair    REAL,
    PRIMARY KEY (start_ts, ts)
);

-- Прогнозы на старте окна для проверочных дней последнего обучения (вне обучающей выборки)
CREATE TABLE IF NOT EXISTS backtest_predictions (
    start_ts  INTEGER PRIMARY KEY,
    p_model   REAL,
    p_history REAL,
    p_market  REAL,
    outcome   TEXT NOT NULL,
    p_system  REAL
);

-- Ставка стратегии в момент входа: пишется один раз и не пересчитывается при смене «лучшей».
-- trend_key: '' = без фильтра; иначе «1 ч|up» / «4 ч|against» / «7 д|with» и т.п.
CREATE TABLE IF NOT EXISTS strategy_calls (
    start_ts   INTEGER NOT NULL,
    method     TEXT NOT NULL,
    entry      INTEGER NOT NULL,
    rule_key   TEXT NOT NULL,          -- fav | conf:0.55 | value:0.03
    trend_key  TEXT NOT NULL DEFAULT '', -- '' | 1 ч|up | 4 ч|against | 7 д|with
    ts         INTEGER NOT NULL,
    offset     INTEGER NOT NULL,
    side       TEXT NOT NULL,           -- up | down
    p_side     REAL NOT NULL,
    ask        REAL NOT NULL,
    trend_1h   TEXT,                   -- рост | падение на момент входа
    trend_4h   TEXT,
    trend_24h  TEXT,
    trend_3d   TEXT,
    trend_7d   TEXT,
    outcome    TEXT,                   -- up | down после резолва
    won        INTEGER,                -- 1/0
    ret        REAL,                   -- won/ask - 1
    PRIMARY KEY (start_ts, method, entry, rule_key, trend_key)
);
CREATE INDEX IF NOT EXISTS idx_strategy_calls_outcome ON strategy_calls(outcome, start_ts);

-- Что было известно в момент ставки правила, которое может отправить ордер.
-- Сторону не выбирает: по этим числам потом видно, когда ту же ставку лучше пропустить.
CREATE TABLE IF NOT EXISTS gate_readings (
    start_ts INTEGER NOT NULL,
    source   TEXT NOT NULL,
    name     TEXT NOT NULL,
    ts       INTEGER NOT NULL,
    value    REAL NOT NULL,
    PRIMARY KEY (start_ts, source, name)
);

-- Уведомления стратегии «модель за 10 с»: одно на окно, хранятся постоянно; исход и ROI — после резолва.
CREATE TABLE IF NOT EXISTS alert_history (
    start_ts  INTEGER PRIMARY KEY,
    at        INTEGER NOT NULL,   -- когда сработал сигнал
    side      TEXT NOT NULL,      -- up | down
    ask       REAL NOT NULL,
    p         REAL NOT NULL,      -- вероятность стороны по модели
    verified  INTEGER NOT NULL,   -- 1 = стратегия уже была подтверждена
    label     TEXT,
    method    TEXT,               -- метод стратегии на момент сигнала
    entry     INTEGER,            -- момент входа, с от старта
    p_market  REAL,               -- P(Up) рынка в момент сигнала
    p_history REAL,               -- P(Up) истории
    p_model   REAL,               -- P(Up) модели
    p_system  REAL,               -- P(Up) системы
    p_fair    REAL,               -- P(Up) Chainlink
    trend_15m REAL,               -- изменение BTC за 15 мин к моменту сигнала
    trend_1h  REAL,               -- изменение BTC за 1 ч к моменту сигнала
    trend_4h  REAL,               -- за 4 ч
    trend_24h REAL,               -- за 24 ч
    trend_1d  REAL,               -- за сутки; на дневном рынке это прошлый день
    trend_3d  REAL,
    trend_7d  REAL,
    rsi_1m    REAL,               -- RSI(14) закрытой минутной свечи на момент сигнала
    rsi_5m    REAL,
    rsi_15m   REAL,
    ema_gap_1m REAL,              -- (close − EMA(20)) / close, доля
    ema_gap_5m REAL,
    ema_gap_15m REAL,
    rsi_1h    REAL,
    rsi_4h    REAL,
    rsi_1d    REAL,
    ema_gap_1h REAL,
    ema_gap_4h REAL,
    ema_gap_1d REAL,
    outcome   TEXT,               -- up | down после резолва
    won       INTEGER,            -- 1/0
    ret       REAL                -- won/ask - 1 после резолва
);
CREATE INDEX IF NOT EXISTS idx_alert_history_at ON alert_history(at DESC);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
"""

# Общие для всех режимов ряды живут только в основной базе (DB_PATH); базы других режимов читают их
# через отдельное соединение с ней.
SHARED_SCHEMA = """
-- Секундные цены Chainlink BTC/USD из потока RTDS: спот и 60-секундный TWAP (по нему резолвятся окна).
-- Задним числом поток их не отдаёт, поэтому пишем сразу.
CREATE TABLE IF NOT EXISTS chainlink_ticks (
    ts   INTEGER PRIMARY KEY,
    spot REAL,
    twap REAL
);

-- Фьючерсы BTCUSDT на Binance, 5 минут, ts = начало интервала. Binance хранит эти ряды только 30 дней.
CREATE TABLE IF NOT EXISTS futures_5m (
    ts            INTEGER PRIMARY KEY,
    open_interest REAL,                -- открытый интерес, BTC
    oi_value      REAL,                -- открытый интерес, $
    taker_ratio   REAL,                -- объём покупок тейкеров / объём продаж
    taker_buy     REAL,
    taker_sell    REAL,
    long_share    REAL                 -- доля счетов в лонге
);

-- Binance BTCUSDT, 1 минута, ts = начало минуты (UTC, секунды)
CREATE TABLE IF NOT EXISTS klines (
    ts     INTEGER PRIMARY KEY,
    open   REAL NOT NULL,
    high   REAL NOT NULL,
    low    REAL NOT NULL,
    close  REAL NOT NULL,
    volume REAL NOT NULL
);

-- Разбор двух правил trade. Не журнал автоставок и не выбор совета.
-- Одна строка — первый вход правила и первое окно, которое он накрыл.
CREATE TABLE IF NOT EXISTS exchange_rule_bets (
    rule      TEXT NOT NULL,
    opened_at INTEGER NOT NULL,
    closed_at INTEGER NOT NULL,
    side      TEXT NOT NULL,            -- up | down
    start_ts  INTEGER NOT NULL,
    price     REAL,                     -- середина стороны, не ask
    outcome   TEXT,
    hit       INTEGER,
    ret       REAL,
    detail    REAL,                     -- индекс страха у fng_contrarian
    PRIMARY KEY (rule, opened_at)
);

-- Чужие ряды (финансирование, CoinGecko, Kalshi): точка живёт своим временем.
CREATE TABLE IF NOT EXISTS external_points (
    source TEXT NOT NULL,
    name   TEXT NOT NULL,
    ts     INTEGER NOT NULL,
    value  REAL NOT NULL,
    PRIMARY KEY (source, name, ts)
);

-- Снимок ряда на окно: последнее значение не позже момента прогноза. Позже не переписывается.
CREATE TABLE IF NOT EXISTS window_features (
    start_ts INTEGER NOT NULL,
    source   TEXT NOT NULL,
    name     TEXT NOT NULL,
    ts       INTEGER NOT NULL,
    value    REAL NOT NULL,
    PRIMARY KEY (start_ts, source, name)
);

-- Автоставки: один журнал на все режимы. master.running — общий стоп/запуск.
-- Настройки режима не сбрасываются стопом: пока running = 0, ордера не уходят.
CREATE TABLE IF NOT EXISTS auto_config (
    tf             TEXT PRIMARY KEY,             -- master | 5m | 15m | 1h | 4h | 1d
    running        INTEGER NOT NULL DEFAULT 0,   -- только master: 1 = запуск
    enabled        INTEGER NOT NULL DEFAULT 0,
    mode           TEXT NOT NULL DEFAULT 'paper', -- paper | live
    base_usd       REAL NOT NULL DEFAULT 1,
    progression    TEXT NOT NULL DEFAULT 'off',  -- off | add | multiply
    add_usd        REAL NOT NULL DEFAULT 0.01,
    factor         REAL NOT NULL DEFAULT 1.1,
    max_usd        REAL NOT NULL DEFAULT 5,
    daily_loss_usd REAL NOT NULL DEFAULT 10,
    pnl_since      INTEGER NOT NULL DEFAULT 0,   -- счёт лимита с этой секунды, если она позже полуночи UTC
    slippage       REAL NOT NULL DEFAULT 0.02,   -- допуск сверх цены уведомления
    pause_hours    REAL NOT NULL DEFAULT 0,      -- после поражения не ставить столько часов; 0 — без перерыва
    verified_only  INTEGER NOT NULL DEFAULT 0,
    updated_at     INTEGER NOT NULL DEFAULT 0
);

-- Одна строка на режим и окно. Сначала резерв, потом ордер: повтор того же окна не ставит второй раз.
CREATE TABLE IF NOT EXISTS auto_bets (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    tf          TEXT NOT NULL,
    start_ts    INTEGER NOT NULL,
    alert_at    INTEGER NOT NULL,
    side        TEXT NOT NULL,            -- up | down
    ask         REAL NOT NULL,            -- цена из уведомления
    p           REAL NOT NULL,
    verified    INTEGER NOT NULL,
    label       TEXT,
    method      TEXT,
    entry       INTEGER,
    token_id    TEXT,
    mode        TEXT NOT NULL,            -- paper | live на момент решения
    status      TEXT NOT NULL,            -- reserved | sending | filled | rejected | skipped | unconfirmed
    reason      TEXT,
    stake_usd   REAL,                     -- сколько собирались поставить
    prog_note   TEXT,                     -- сколько прибавок или умножений уже в этой сумме
    filled_usd  REAL,                     -- сколько списано
    shares      REAL,
    limit_price REAL,
    fill_price  REAL,
    order_id    TEXT,
    outcome     TEXT,
    won         INTEGER,
    pnl         REAL,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    UNIQUE (tf, start_ts)
);
CREATE INDEX IF NOT EXISTS idx_auto_bets_tf ON auto_bets(tf, id DESC);

-- Лента для экрана и разбор сбоя: каждое решение, без ключей и секретов.
CREATE TABLE IF NOT EXISTS auto_bet_events (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    bet_id   INTEGER,
    tf       TEXT NOT NULL,
    start_ts INTEGER,
    ts       INTEGER NOT NULL,
    event    TEXT NOT NULL,
    message  TEXT NOT NULL,
    detail   TEXT
);
CREATE INDEX IF NOT EXISTS idx_auto_events_ts ON auto_bet_events(ts DESC);
CREATE INDEX IF NOT EXISTS idx_auto_events_bet ON auto_bet_events(bet_id);

-- Хронология отбора по режиму. Повторный пересчёт без нового действия строку не добавляет.
CREATE TABLE IF NOT EXISTS selection_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    tf         TEXT NOT NULL,
    at         INTEGER NOT NULL,
    split_at   INTEGER,
    windows    INTEGER NOT NULL DEFAULT 0,
    method     TEXT,
    entry      INTEGER,
    rule_key   TEXT,
    trend_key  TEXT,
    label      TEXT,
    verified   INTEGER NOT NULL DEFAULT 0,
    train_n    INTEGER NOT NULL DEFAULT 0,
    train_roi  REAL,
    train_lo   REAL,
    test_n     INTEGER NOT NULL DEFAULT 0,
    test_roi   REAL,
    test_lo    REAL,
    message    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_selection_log_tf ON selection_log(tf, id DESC);
"""

WINDOW_FIELDS = (
    "start_ts", "slug", "end_ts", "event_id", "condition_id", "up_token", "down_token",
    "resolution_source", "price_to_beat", "final_price", "btc_price_source", "outcome", "volume",
)


def connect(path: Path = DB_PATH, init: bool = True, shared: bool | None = None,
            auto_tfs: tuple[str, ...] | None = None) -> sqlite3.Connection:
    """Автокоммит; запись — только через `write()`. Соединение не делить между потоками.
    shared — создавать общие таблицы (свечи, Chainlink, фьючерсы); по умолчанию только в основной базе."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    if init:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        if shared if shared is not None else path.resolve() == DB_PATH.resolve():
            conn.executescript(SHARED_SCHEMA)
            columns = {r["name"] for r in conn.execute("PRAGMA table_info(auto_config)")}
            if "pnl_since" not in columns:
                conn.execute("ALTER TABLE auto_config ADD COLUMN pnl_since INTEGER NOT NULL DEFAULT 0")
            if "pause_hours" not in columns:
                conn.execute("ALTER TABLE auto_config ADD COLUMN pause_hours REAL NOT NULL DEFAULT 0")
            bet_columns = {r["name"] for r in conn.execute("PRAGMA table_info(auto_bets)")}
            if "prog_note" not in bet_columns:
                conn.execute("ALTER TABLE auto_bets ADD COLUMN prog_note TEXT")
            # Строки BTC не сеются в журнал активов и в их базы свечей.
            if path.resolve() == DB_PATH.resolve():
                ensure_auto_config(conn)
            elif auto_tfs is not None:
                ensure_auto_config(conn, auto_tfs)
        for table, column, kind in (("windows", "provisional", "TEXT"), ("forecasts", "p_system", "REAL"),
                                    ("backtest_predictions", "p_system", "REAL"), ("forecasts", "p_fair", "REAL"),
                                    ("backtest_predictions", "p_fair", "REAL"), ("price_ticks", "fair", "REAL"),
                                    ("signal_ticks", "up_bid", "REAL"), ("signal_ticks", "down_bid", "REAL"),
                                    ("signal_ticks", "action", "TEXT"), ("signal_ticks", "pick", "TEXT"),
                                    ("signal_ticks", "model_at", "INTEGER"),
                                    ("alert_history", "method", "TEXT"), ("alert_history", "entry", "INTEGER"),
                                    ("alert_history", "ret", "REAL"),
                                    ("alert_history", "p_market", "REAL"),
                                    ("alert_history", "p_history", "REAL"),
                                    ("alert_history", "p_model", "REAL"),
                                    ("alert_history", "p_system", "REAL"),
                                    ("alert_history", "p_fair", "REAL"),
                                    ("alert_history", "trend_15m", "REAL"),
                                    ("alert_history", "trend_1h", "REAL"),
                                    ("alert_history", "trend_4h", "REAL"),
                                    ("alert_history", "trend_24h", "REAL"),
                                    ("forecasts", "rsi_1m", "REAL"),
                                    ("forecasts", "rsi_5m", "REAL"),
                                    ("forecasts", "rsi_15m", "REAL"),
                                    ("forecasts", "ema_gap_1m", "REAL"),
                                    ("forecasts", "ema_gap_5m", "REAL"),
                                    ("forecasts", "ema_gap_15m", "REAL"),
                                    ("alert_history", "rsi_1m", "REAL"),
                                    ("alert_history", "rsi_5m", "REAL"),
                                    ("alert_history", "rsi_15m", "REAL"),
                                    ("alert_history", "ema_gap_1m", "REAL"),
                                    ("alert_history", "ema_gap_5m", "REAL"),
                                    ("alert_history", "ema_gap_15m", "REAL"),
                                    ("forecasts", "rsi_1h", "REAL"),
                                    ("forecasts", "rsi_4h", "REAL"),
                                    ("forecasts", "rsi_1d", "REAL"),
                                    ("forecasts", "ema_gap_1h", "REAL"),
                                    ("forecasts", "ema_gap_4h", "REAL"),
                                    ("forecasts", "ema_gap_1d", "REAL"),
                                    ("alert_history", "rsi_1h", "REAL"),
                                    ("alert_history", "rsi_4h", "REAL"),
                                    ("alert_history", "rsi_1d", "REAL"),
                                    ("alert_history", "ema_gap_1h", "REAL"),
                                    ("alert_history", "ema_gap_4h", "REAL"),
                                    ("alert_history", "ema_gap_1d", "REAL"),
                                    ("alert_history", "trend_1d", "REAL"),
                                    ("alert_history", "trend_3d", "REAL"),
                                    ("alert_history", "trend_7d", "REAL"),
                                    ("strategy_calls", "trend_24h", "TEXT"),
                                    ("strategy_calls", "trend_3d", "TEXT"),
                                    ("strategy_calls", "trend_7d", "TEXT"),
                                    ("forecasts", "side_ask", "REAL")):
            columns = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
            if column not in columns:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {kind}")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def _begin_write(conn: sqlite3.Connection) -> None:
    """Чужой SELECT или зависшая читающая транзакция на этом соединении
    отвечают ошибкой сразу, не дожидаясь busy_timeout. Снимаем их и повторяем."""
    if conn.in_transaction:
        conn.rollback()
    try:
        conn.execute("BEGIN IMMEDIATE")
        return
    except sqlite3.DatabaseError as exc:
        text = str(exc)
        if "another row available" not in text and "database is locked" not in text:
            raise
    try:
        conn.rollback()
    except sqlite3.Error:
        pass
    conn.execute("BEGIN IMMEDIATE")


@contextmanager
def write(conn: sqlite3.Connection):
    """BEGIN IMMEDIATE берёт блокировку записи сразу и ждёт её по busy_timeout,
    поэтому параллельный бэкафилл в другом процессе не роняет запись."""
    _begin_write(conn)
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


# --- запись -----------------------------------------------------------------

def upsert_windows(conn: sqlite3.Connection, rows: Iterable[dict]) -> int:
    """Не затирает уже известные значения пустыми: исход не возвращается в pending."""
    now = int(time.time())
    sql = f"""
        INSERT INTO windows ({", ".join(WINDOW_FIELDS)}, updated_at)
        VALUES ({", ".join("?" for _ in WINDOW_FIELDS)}, ?)
        ON CONFLICT(start_ts) DO UPDATE SET
            event_id          = COALESCE(excluded.event_id, windows.event_id),
            condition_id      = COALESCE(excluded.condition_id, windows.condition_id),
            up_token          = COALESCE(excluded.up_token, windows.up_token),
            down_token        = COALESCE(excluded.down_token, windows.down_token),
            resolution_source = COALESCE(excluded.resolution_source, windows.resolution_source),
            price_to_beat     = CASE WHEN excluded.price_to_beat IS NOT NULL
                                     THEN excluded.price_to_beat ELSE windows.price_to_beat END,
            final_price       = CASE WHEN excluded.final_price IS NOT NULL
                                     THEN excluded.final_price ELSE windows.final_price END,
            btc_price_source  = CASE WHEN excluded.price_to_beat IS NOT NULL
                                     THEN excluded.btc_price_source ELSE windows.btc_price_source END,
            outcome           = CASE WHEN excluded.outcome != 'pending'
                                     THEN excluded.outcome ELSE windows.outcome END,
            volume            = MAX(COALESCE(excluded.volume, 0), COALESCE(windows.volume, 0)),
            updated_at        = excluded.updated_at
    """
    data = [tuple(r.get(f) for f in WINDOW_FIELDS) + (now,) for r in rows]
    with write(conn):
        conn.executemany(sql, data)
    return len(data)


def set_btc_prices(conn: sqlite3.Connection, start_ts: int, price_to_beat: float | None,
                   final_price: float | None, source: str) -> None:
    """Только заполняет пустые поля: TWAP-цены из Gamma не перетираются спотовыми."""
    conn.execute(
        """UPDATE windows SET
               btc_price_source = CASE WHEN price_to_beat IS NULL AND ? IS NOT NULL
                                       THEN ? ELSE btc_price_source END,
               price_to_beat = COALESCE(price_to_beat, ?),
               final_price = COALESCE(final_price, ?)
           WHERE start_ts = ?""",
        (price_to_beat, source, price_to_beat, final_price, start_ts),
    )


def set_stream_price_to_beat(conn: sqlite3.Connection, start_ts: int, price_to_beat: float) -> None:
    """TWAP на старте из потока Chainlink: точнее спота crypto-price, но цену из Gamma не перетирает."""
    conn.execute(
        """UPDATE windows SET price_to_beat = ?, btc_price_source = 'rtds'
           WHERE start_ts = ? AND COALESCE(btc_price_source, '') NOT IN ('gamma', 'rtds')""",
        (price_to_beat, start_ts),
    )


# Имя горизонта в фильтре → колонка журнала. Направление на входе, не изменение цены.
STRATEGY_TREND_COLUMNS = (
    ("1 ч", "trend_1h"),
    ("4 ч", "trend_4h"),
    ("24 ч", "trend_24h"),
    ("3 д", "trend_3d"),
    ("7 д", "trend_7d"),
)
# Имя в контексте прогноза → колонка снимка уведомления (доля изменения цены).
ALERT_TREND_COLUMNS = (
    ("15 мин", "trend_15m"),
    ("1 ч", "trend_1h"),
    ("4 ч", "trend_4h"),
    ("24 ч", "trend_24h"),
    ("1 д", "trend_1d"),
    ("3 д", "trend_3d"),
    ("7 д", "trend_7d"),
)


def insert_strategy_call(conn: sqlite3.Connection, start_ts: int, method: str, entry: int,
                         rule_key: str, trend_key: str, ts: int, offset: int,
                         side: str, p_side: float, ask: float,
                         directions: dict | None = None) -> None:
    """Одна ставка стратегии в момент входа. Повтор с тем же ключом игнорируется.

    directions — «рост» / «падение» по имени горизонта («1 ч», «7 д»). Пустое имя не пишется.
    """
    dirs = directions or {}
    cols = ", ".join(col for _, col in STRATEGY_TREND_COLUMNS)
    conn.execute(
        f"""INSERT OR IGNORE INTO strategy_calls
           (start_ts, method, entry, rule_key, trend_key, ts, offset,
            side, p_side, ask, {cols})
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {", ".join("?" for _ in STRATEGY_TREND_COLUMNS)})""",
        (start_ts, method, entry, rule_key, trend_key or "", ts, offset,
         side, p_side, ask, *(dirs.get(name) for name, _ in STRATEGY_TREND_COLUMNS)),
    )


def _indicator(value) -> float | None:
    """Число индикатора или пусто: NaN и нечисло в историю не пишем."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def _valid_ask(value) -> float | None:
    ask = _indicator(value)
    if ask is None or not 0 < ask < 1:
        return None
    return ask


def quote_side_ask(quotes: dict | None, p_system: float | None) -> float | None:
    """Цена покупки стороны, за которую говорит система. Ровно 50% и цена вне (0, 1) — пусто."""
    if p_system is None or p_system == 0.5:
        return None
    side = "up" if p_system > 0.5 else "down"
    return _valid_ask(((quotes or {}).get(side) or {}).get("ask"))


def _rsi_ema_fields():
    from app.model import RSI_EMA_FIELDS
    return RSI_EMA_FIELDS


def insert_alert(conn: sqlite3.Connection, start_ts: int, at: int, side: str, ask: float,
                 p: float, verified: bool, label: str | None,
                 method: str | None = None, entry: int | None = None,
                 indicators: dict | None = None) -> None:
    """Сигнал уведомления. Пишется сразу и хранится постоянно; повтор для того же окна игнорируется.

    indicators — снимок на момент сигнала: вероятности, тренд по горизонтам режима, RSI и зазор до EMA.
    """
    snap = indicators or {}
    fields = _rsi_ema_fields()
    trend_cols = [col for _, col in ALERT_TREND_COLUMNS]
    with write(conn):
        conn.execute(
            f"""INSERT OR IGNORE INTO alert_history
               (start_ts, at, side, ask, p, verified, label, method, entry,
                p_market, p_history, p_model, p_system, p_fair,
                {", ".join(trend_cols)},
                {", ".join(fields)})
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                       {", ".join("?" for _ in trend_cols)}, {", ".join("?" for _ in fields)})""",
            (start_ts, at, side, ask, p, int(bool(verified)), label, method, entry,
             _indicator(snap.get("p_market")), _indicator(snap.get("p_history")),
             _indicator(snap.get("p_model")), _indicator(snap.get("p_system")),
             _indicator(snap.get("p_fair")),
             *(_indicator(snap.get(col)) for col in trend_cols),
             *(_indicator(snap.get(name)) for name in fields)),
        )


def settle_alerts(conn: sqlite3.Connection, start_ts: int | None = None) -> int:
    """Проставляет исход и ROI уведомлений по закрытым окнам; дописывает ret у старых строк без него."""
    scope = " AND start_ts = ?" if start_ts is not None else ""
    params: list = [start_ts] if start_ts is not None else []
    with write(conn):
        cur = conn.execute(
            f"""UPDATE alert_history SET
                   outcome = (SELECT outcome FROM windows w WHERE w.start_ts = alert_history.start_ts),
                   won = CASE WHEN side = (SELECT outcome FROM windows w WHERE w.start_ts = alert_history.start_ts)
                              THEN 1 ELSE 0 END,
                   ret = CASE
                            WHEN NOT (ask > 0 AND ask < 1) THEN NULL
                            WHEN side = (SELECT outcome FROM windows w WHERE w.start_ts = alert_history.start_ts)
                            THEN 1.0 / ask - 1 ELSE -1.0 END
               WHERE (outcome IS NULL OR ret IS NULL OR NOT (ask > 0 AND ask < 1)) AND EXISTS (
                   SELECT 1 FROM windows w WHERE w.start_ts = alert_history.start_ts
                     AND w.outcome IN ('up', 'down')){scope}""",
            params,
        )
        return cur.rowcount


def backfill_alert_snapshots(conn: sqlite3.Connection, klines: sqlite3.Connection) -> None:
    """Старые уведомления без снимка: вероятности — из ближайшего тика того же окна, тренд — из свечей BTC.

    Ближайший тик считается отдельно: UPDATE с ORDER BY по столбцу той же таблицы
    SQLite 3.46 (образ Debian) отклоняет, 3.53 на Windows — принимает."""
    with write(conn):
        pending = conn.execute(
            """SELECT start_ts, at FROM alert_history
               WHERE p_market IS NULL AND p_history IS NULL AND p_model IS NULL
                 AND p_system IS NULL AND p_fair IS NULL
                 AND EXISTS (SELECT 1 FROM signal_ticks s WHERE s.start_ts = alert_history.start_ts)"""
        ).fetchall()
        for row in pending:
            tick = conn.execute(
                """SELECT up, p_history, p_model, p_system, p_fair
                   FROM signal_ticks WHERE start_ts = ?
                   ORDER BY ABS(ts - ?), ts DESC LIMIT 1""",
                (row["start_ts"], row["at"]),
            ).fetchone()
            if not tick:
                continue
            conn.execute(
                """UPDATE alert_history
                   SET p_market = ?, p_history = ?, p_model = ?, p_system = ?, p_fair = ?
                   WHERE start_ts = ?""",
                (tick["up"], tick["p_history"], tick["p_model"], tick["p_system"], tick["p_fair"],
                 row["start_ts"]),
            )
    _backfill_trend_15m(conn, klines)
    pending = conn.execute(
        """SELECT start_ts, at FROM alert_history
           WHERE trend_1h IS NULL AND trend_4h IS NULL AND trend_24h IS NULL"""
    ).fetchall()
    if not pending:
        return
    lo = min(r["at"] for r in pending) - 1440 * 60 - 180
    hi = max(r["at"] for r in pending)
    closes = dict(klines.execute(
        "SELECT ts, close FROM klines WHERE ts BETWEEN ? AND ? AND close > 0", (lo, hi)).fetchall())
    if not closes:
        return

    def close_at(ts: int) -> float | None:
        return closes.get(ts) or closes.get(ts - 60)

    updates = []
    for row in pending:
        ref = min(row["start_ts"] - 60, row["at"] // 60 * 60 - 60)
        now = close_at(ref)
        if not now:
            continue
        changes = {}
        for name, minutes, key in (("1 ч", 60, "trend_1h"), ("4 ч", 240, "trend_4h"), ("24 ч", 1440, "trend_24h")):
            past = close_at(ref - minutes * 60)
            changes[key] = now / past - 1 if past else None
        if any(v is not None for v in changes.values()):
            updates.append((changes["trend_1h"], changes["trend_4h"], changes["trend_24h"], row["start_ts"]))
    if not updates:
        return
    with write(conn):
        conn.executemany(
            "UPDATE alert_history SET trend_1h = ?, trend_4h = ?, trend_24h = ? WHERE start_ts = ?",
            updates,
        )
    _backfill_long_trends(conn, klines)


def _backfill_trend_15m(conn: sqlite3.Connection, klines: sqlite3.Connection) -> None:
    """Изменение BTC за 15 минут к моменту сигнала. Час, 4 часа и сутки уже записаны отдельно."""
    pending = conn.execute(
        "SELECT start_ts, at FROM alert_history WHERE trend_15m IS NULL"
    ).fetchall()
    if not pending:
        return
    lo = min(r["at"] for r in pending) - 20 * 60
    hi = max(r["at"] for r in pending)
    closes = dict(klines.execute(
        "SELECT ts, close FROM klines WHERE ts BETWEEN ? AND ? AND close > 0", (lo, hi)).fetchall())
    if not closes:
        return

    def close_at(ts: int) -> float | None:
        return closes.get(ts) or closes.get(ts - 60)

    updates = []
    for row in pending:
        ref = min(row["start_ts"] - 60, row["at"] // 60 * 60 - 60)
        now = close_at(ref)
        past = close_at(ref - 15 * 60)
        if now and past:
            updates.append((now / past - 1, row["start_ts"]))
    if not updates:
        return
    with write(conn):
        conn.executemany(
            "UPDATE alert_history SET trend_15m = ? WHERE start_ts = ? AND trend_15m IS NULL",
            updates,
        )


def _backfill_long_trends(conn: sqlite3.Connection, klines: sqlite3.Connection) -> None:
    """Сутки, 3 и 7 дней в старых уведомлениях. Строка без семи дней истории свечей больше не берётся."""
    first = klines.execute("SELECT MIN(ts) FROM klines").fetchone()[0]
    if not first:
        return
    pending = conn.execute(
        "SELECT start_ts, at FROM alert_history WHERE trend_7d IS NULL AND at >= ?",
        (int(first) + 8 * 86400,),
    ).fetchall()
    if not pending:
        return
    spans = (("1 д", 1440, "trend_1d"), ("3 д", 3 * 1440, "trend_3d"), ("7 д", 7 * 1440, "trend_7d"))
    lo = min(r["at"] for r in pending) - 7 * 1440 * 60 - 180
    hi = max(r["at"] for r in pending)
    closes = dict(klines.execute(
        "SELECT ts, close FROM klines WHERE ts BETWEEN ? AND ? AND close > 0", (lo, hi)).fetchall())
    if not closes:
        return

    def close_at(ts: int) -> float | None:
        return closes.get(ts) or closes.get(ts - 60)

    updates = []
    for row in pending:
        ref = min(row["start_ts"] - 60, row["at"] // 60 * 60 - 60)
        now = close_at(ref)
        if not now:
            continue
        changes = {}
        for _name, minutes, key in spans:
            past = close_at(ref - minutes * 60)
            changes[key] = now / past - 1 if past else None
        if changes.get("trend_7d") is None:
            continue
        updates.append((changes["trend_1d"], changes["trend_3d"], changes["trend_7d"], row["start_ts"]))
    if not updates:
        return
    with write(conn):
        conn.executemany(
            "UPDATE alert_history SET trend_1d = ?, trend_3d = ?, trend_7d = ? WHERE start_ts = ?",
            updates,
        )


def alert_rows(conn: sqlite3.Connection, limit: int | None = 50) -> list[dict]:
    """История уведомлений, новые сверху. limit=None — все строки за всё время."""
    fields = ", ".join(_rsi_ema_fields())
    trends = ", ".join(col for _, col in ALERT_TREND_COLUMNS)
    sql = f"""SELECT start_ts, at, side, ask, p, verified, label, method, entry,
                    p_market, p_history, p_model, p_system, p_fair,
                    {trends}, {fields}, outcome, won, ret
             FROM alert_history ORDER BY at DESC"""
    if limit is None:
        return [dict(r) for r in conn.execute(sql)]
    return [dict(r) for r in conn.execute(sql + " LIMIT ?", (limit,))]


def alert_streaks(conn: sqlite3.Connection) -> dict:
    """Самые длинные серии выигрышей и проигрышей закрытых уведомлений одного режима.

    Окна без уведомления серию не обрывают: ставки не было, как и в прогрессии автоставок.
    """
    best = {
        "win": {"n": 0, "from": None, "to": None},
        "loss": {"n": 0, "from": None, "to": None},
    }
    run_n = 0
    run_hit = None
    run_from = None
    rows = conn.execute(
        "SELECT start_ts, won FROM alert_history WHERE won IS NOT NULL ORDER BY start_ts"
    )
    for start, hit in rows:
        start, hit = int(start), int(hit)
        if hit != run_hit:
            run_n = 1
            run_hit = hit
            run_from = start
        else:
            run_n += 1
        slot = best["win" if hit else "loss"]
        if run_n > slot["n"] or (run_n == slot["n"] and (slot["to"] or 0) <= start):
            slot["n"] = run_n
            slot["from"] = run_from
            slot["to"] = start
    return best


def alert_points(conn: sqlite3.Connection) -> list[dict]:
    """Точки для графика тенденции: время, исход и результат. Без индикаторов."""
    return [dict(r) for r in conn.execute(
        "SELECT at, won, ret FROM alert_history ORDER BY at"
    )]


def alert_stats(conn: sqlite3.Connection) -> dict:
    """Сводка по всей таблице уведомлений (не по странице)."""
    row = conn.execute(
        """SELECT COUNT(*) AS n,
                  SUM(CASE WHEN ret IS NOT NULL THEN 1 ELSE 0 END) AS settled,
                  SUM(CASE WHEN won = 1 AND ret IS NOT NULL THEN 1 ELSE 0 END) AS wins,
                  AVG(CASE WHEN ret IS NOT NULL THEN ret END) AS avg_ret,
                  MIN(at) AS first_at, MAX(at) AS last_at
           FROM alert_history"""
    ).fetchone()
    return dict(row) if row else {"n": 0, "settled": 0, "wins": 0, "avg_ret": None,
                                  "first_at": None, "last_at": None}


def settle_strategy_calls(conn: sqlite3.Connection, start_ts: int | None = None) -> int:
    """Проставляет исход и результат по закрытым окнам. start_ts — только одно окно, иначе все pending."""
    # ask вне (0, 1) — ошибка записи: проигрыш по такой цене не должен становиться −100%.
    where = """(outcome IS NULL OR NOT (ask > 0 AND ask < 1)) AND EXISTS (
                   SELECT 1 FROM windows w WHERE w.start_ts = strategy_calls.start_ts
                     AND w.outcome IN ('up', 'down'))"""
    params: list = []
    if start_ts is not None:
        where += " AND start_ts = ?"
        params.append(start_ts)
    cur = conn.execute(
        f"""UPDATE strategy_calls SET
               outcome = (SELECT outcome FROM windows w WHERE w.start_ts = strategy_calls.start_ts),
               won = CASE WHEN side = (SELECT outcome FROM windows w WHERE w.start_ts = strategy_calls.start_ts)
                          THEN 1 ELSE 0 END,
               ret = CASE
                        WHEN NOT (ask > 0 AND ask < 1) THEN NULL
                        WHEN side = (SELECT outcome FROM windows w WHERE w.start_ts = strategy_calls.start_ts)
                        THEN 1.0 / ask - 1 ELSE -1.0 END
           WHERE {where}""",
        params,
    )
    return cur.rowcount


def strategy_call_rows(conn: sqlite3.Connection, since: int = 0) -> list[dict]:
    """Закрытые ставки журнала с известным исходом, по времени."""
    rows = conn.execute(
        """SELECT start_ts, method, entry, rule_key, trend_key, ts, offset,
                  side, p_side, ask, trend_1h, trend_4h, trend_24h, trend_3d, trend_7d,
                  outcome, won, ret
           FROM strategy_calls
           WHERE outcome IN ('up', 'down') AND start_ts >= ?
           ORDER BY start_ts, entry""",
        (since,),
    ).fetchall()
    return [dict(r) for r in rows]


def ensure_gate_readings(conn: sqlite3.Connection) -> None:
    conn.execute(
        """CREATE TABLE IF NOT EXISTS gate_readings (
               start_ts INTEGER NOT NULL,
               source   TEXT NOT NULL,
               name     TEXT NOT NULL,
               ts       INTEGER NOT NULL,
               value    REAL NOT NULL,
               PRIMARY KEY (start_ts, source, name)
           )"""
    )


def alert_rule_calls(conn: sqlite3.Connection, method: str, entry: int, rule_key: str) -> list[dict]:
    """Сработавшие уведомления этого правила. Сторона уже выбрана, ворота её не меняют."""
    return [dict(r) for r in conn.execute(
        """SELECT start_ts, at AS ts, side, ask, p AS p_side, won
           FROM alert_history
           WHERE method = ? AND entry = ?
             AND outcome IN ('up', 'down') AND won IS NOT NULL
             AND ask > 0 AND ask < 1
           ORDER BY start_ts""",
        (method, entry),
    )]


def gate_reading_map(conn: sqlite3.Connection) -> dict[int, dict[tuple[str, str], float]]:
    found: dict[int, dict[tuple[str, str], float]] = {}
    try:
        rows = conn.execute("SELECT start_ts, source, name, value FROM gate_readings")
    except sqlite3.OperationalError:
        return found
    for row in rows:
        found.setdefault(int(row["start_ts"]), {})[(row["source"], row["name"])] = float(row["value"])
    return found


def _asof(series: list[tuple[int, float]], ts: int) -> tuple[int, float] | None:
    lo, hi = 0, len(series)
    while lo < hi:
        mid = (lo + hi) // 2
        if series[mid][0] <= ts:
            lo = mid + 1
        else:
            hi = mid
    if lo == 0:
        return None
    return series[lo - 1]


def _series_index(conn: sqlite3.Connection, sql: str, names: tuple[str, ...]) -> dict[tuple[str, str], list[tuple[int, float]]]:
    found: dict[tuple[str, str], list[tuple[int, float]]] = {}
    try:
        rows = conn.execute(sql)
    except sqlite3.OperationalError:
        return found
    for row in rows:
        stamp = int(row["ts"])
        for name in names:
            value = _indicator(row[name])
            if value is None:
                continue
            found.setdefault((row["source"], name), []).append((stamp, value))
    for series in found.values():
        series.sort()
    return found


def gate_reading_rows(market_conn: sqlite3.Connection, calls: list[tuple[int, int]]) -> list[tuple]:
    """calls: (start_ts, ts ставки). Берётся последнее значение не позже этого ts."""
    if not calls:
        return []
    series = _series_index(
        market_conn,
        """SELECT 'binance' AS source, ts, taker_ratio, open_interest FROM futures_5m ORDER BY ts""",
        ("taker_ratio", "open_interest"),
    )
    try:
        points = market_conn.execute("SELECT source, name, ts, value FROM external_points ORDER BY ts")
    except sqlite3.OperationalError:
        points = []
    for row in points:
        value = _indicator(row["value"])
        if value is None:
            continue
        series.setdefault((row["source"], row["name"]), []).append((int(row["ts"]), value))
    for items in series.values():
        items.sort()
    ranges = {key: (items[0][0], items[-1][0]) for key, items in series.items() if items}
    rows = []
    for start_ts, stamp in calls:
        stamp = int(stamp)
        rows.append((int(start_ts), "clock", "hour", stamp, float(time.gmtime(stamp).tm_hour)))
        rows.append((int(start_ts), "clock", "weekend", stamp, 1.0 if time.gmtime(stamp).tm_wday >= 5 else 0.0))
        for key, items in series.items():
            first = ranges[key][0]
            if stamp < first:
                continue
            hit = _asof(items, stamp)
            if hit is None:
                continue
            rows.append((int(start_ts), key[0], key[1], hit[0], hit[1]))
    return rows


def missing_gate_calls(conn: sqlite3.Connection, market_conn: sqlite3.Connection,
                       method: str, entry: int, rule_key: str, limit: int = 200) -> list[tuple[int, int]]:
    """Ставки правила, у которых на момент входа ещё не записан хотя бы один уже известный ряд."""
    ensure_gate_readings(conn)
    ranges = {("clock", "hour"): (0, 0), ("clock", "weekend"): (0, 0)}
    try:
        for source, name, first in market_conn.execute(
                "SELECT source, name, MIN(ts) FROM external_points GROUP BY source, name"):
            if first is not None:
                ranges[(source, name)] = (int(first), 0)
    except sqlite3.OperationalError:
        pass
    try:
        for name, first in (
            ("taker_ratio", "taker_ratio"),
            ("open_interest", "open_interest"),
        ):
            stamp = market_conn.execute(
                f"SELECT MIN(ts) FROM futures_5m WHERE {name} IS NOT NULL").fetchone()[0]
            if stamp is not None:
                ranges[("binance", name)] = (int(stamp), 0)
    except sqlite3.OperationalError:
        pass
    have: dict[int, set[tuple[str, str]]] = {}
    for start_ts, source, name in conn.execute("SELECT start_ts, source, name FROM gate_readings"):
        have.setdefault(int(start_ts), set()).add((source, name))
    pending = []
    rows = conn.execute(
        """SELECT start_ts, at FROM alert_history
           WHERE method = ? AND entry = ?
           ORDER BY at DESC""",
        (method, entry),
    )
    for start_ts, stamp in rows:
        stamp = int(stamp)
        expected = {key for key, (first, _) in ranges.items() if first <= stamp}
        if expected - have.get(int(start_ts), set()):
            pending.append((int(start_ts), stamp))
        if len(pending) >= limit:
            break
    return pending


def insert_gate_readings(conn: sqlite3.Connection, rows: list[tuple]) -> int:
    """Повтор того же имени не затирает уже записанное на эту ставку."""
    if not rows:
        return 0
    ensure_gate_readings(conn)
    inserted = 0
    with write(conn):
        for start_ts, source, name, stamp, value in rows:
            number = _indicator(value)
            if number is None:
                continue
            cur = conn.execute(
                """INSERT OR IGNORE INTO gate_readings (start_ts, source, name, ts, value)
                   VALUES (?, ?, ?, ?, ?)""",
                (int(start_ts), source, name, int(stamp), number),
            )
            inserted += cur.rowcount
    return inserted


def insert_signal_tick(conn: sqlite3.Connection, start_ts: int, ts: int, up: float | None, down: float | None,
                       quotes: dict, forecast: dict, model_at: int | None) -> None:
    """quotes: {"up": {"bid", "ask"}, "down": {...}}; совет (action, pick) — тот, что показал дашборд."""
    advice = forecast.get("advice") or {}

    def q(side: str, key: str) -> float | None:
        return (quotes.get(side) or {}).get(key)

    conn.execute(
        """INSERT OR IGNORE INTO signal_ticks
           (start_ts, ts, offset, up, down, up_ask, down_ask, up_bid, down_bid,
            p_history, p_model, p_system, p_fair, action, pick, model_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (start_ts, ts, ts - start_ts, up, down, q("up", "ask"), q("down", "ask"), q("up", "bid"), q("down", "bid"),
         (forecast.get("history") or {}).get("p"), forecast.get("model"), forecast.get("system"),
         forecast.get("fair"), advice.get("action"), advice.get("pick"), model_at),
    )


FUTURES_COLUMNS = ("open_interest", "oi_value", "taker_ratio", "taker_buy", "taker_sell", "long_share")

# Эти ряды пишутся в базу BTC и попадают в снимок окна другого актива.
GLOBAL_FEATURES = (
    ("coingecko", "btc_dominance"),
    ("coingecko", "total_market_cap"),
    ("cmc", "btc_dominance"),
    ("cmc", "total_market_cap"),
    ("kalshi", "btc_mid"),
)


def futures_last(conn: sqlite3.Connection, column: str) -> int | None:
    if column not in FUTURES_COLUMNS:
        raise ValueError(column)
    return conn.execute(f"SELECT MAX(ts) FROM futures_5m WHERE {column} IS NOT NULL").fetchone()[0]


def external_last(conn: sqlite3.Connection, source: str, name: str) -> int | None:
    row = conn.execute(
        "SELECT MAX(ts) FROM external_points WHERE source = ? AND name = ?", (source, name)
    ).fetchone()
    return row[0] if row else None


def upsert_external(conn: sqlite3.Connection, rows: list[tuple]) -> int:
    """rows: (source, name, ts, value). Пустое и нечисло не пишем."""
    clean = []
    for source, name, ts, value in rows:
        number = _indicator(value)
        if number is None or not source or not name:
            continue
        clean.append((str(source), str(name), int(ts), number))
    if not clean:
        return 0
    with write(conn):
        conn.executemany(
            """INSERT INTO external_points (source, name, ts, value) VALUES (?, ?, ?, ?)
               ON CONFLICT(source, name, ts) DO UPDATE SET value = excluded.value""",
            clean,
        )
    return len(clean)


def _latest_external(conn: sqlite3.Connection, as_of: int) -> list[tuple]:
    rows = conn.execute(
        """SELECT p.source, p.name, p.ts, p.value
           FROM external_points p
           JOIN (
               SELECT source, name, MAX(ts) AS ts
               FROM external_points
               WHERE ts <= ?
               GROUP BY source, name
           ) m ON m.source = p.source AND m.name = p.name AND m.ts = p.ts""",
        (as_of,),
    ).fetchall()
    return [(r["source"], r["name"], int(r["ts"]), float(r["value"])) for r in rows]


def _btc_global_features(as_of: int) -> list[tuple]:
    """Доля BTC и чужой прогноз BTC читаются из основной базы, если снимок пишется в другую."""
    if not DB_PATH.exists():
        return []
    try:
        other = sqlite3.connect(DB_PATH, timeout=5)
    except sqlite3.Error:
        return []
    other.row_factory = sqlite3.Row
    other.execute("PRAGMA query_only=ON")
    try:
        wanted = set(GLOBAL_FEATURES)
        return [row for row in _latest_external(other, as_of) if (row[0], row[1]) in wanted]
    except sqlite3.Error:
        return []
    finally:
        other.close()


def snapshot_window_features(conn: sqlite3.Connection, start_ts: int, as_of: int) -> int:
    """Первое известное значение на окно остаётся. Позже пришедшая точка то же имя не затирает."""
    points = _latest_external(conn, as_of)
    path = conn.execute("PRAGMA database_list").fetchone()[2]
    if path and Path(path).resolve() != DB_PATH.resolve():
        have = {(source, name) for source, name, _, _ in points}
        for row in _btc_global_features(as_of):
            if (row[0], row[1]) not in have:
                points.append(row)
    if not points:
        return 0
    inserted = 0
    with write(conn):
        for source, name, ts, value in points:
            cur = conn.execute(
                """INSERT OR IGNORE INTO window_features (start_ts, source, name, ts, value)
                   VALUES (?, ?, ?, ?, ?)""",
                (start_ts, source, name, ts, value),
            )
            inserted += cur.rowcount
    return inserted


def missing_feature_windows(forecast_conn: sqlite3.Connection, market_conn: sqlite3.Connection,
                             limit: int = 200) -> list[tuple[int, int]]:
    """Окна, у которых нет хотя бы одного уже скачанного ряда. Снимок берётся на момент прогноза."""
    try:
        names = {(row[0], row[1]) for row in market_conn.execute(
            "SELECT DISTINCT source, name FROM external_points")}
    except sqlite3.OperationalError:
        return []
    if not names:
        return []
    oldest = market_conn.execute("SELECT MIN(ts) FROM external_points").fetchone()[0] or 0
    have: dict[int, set[tuple[str, str]]] = {}
    for start_ts, source, name in market_conn.execute(
            "SELECT start_ts, source, name FROM window_features"):
        have.setdefault(int(start_ts), set()).add((source, name))
    pending = []
    rows = forecast_conn.execute(
        "SELECT start_ts, made_at FROM forecasts ORDER BY start_ts DESC")
    for start_ts, made_at in rows:
        as_of = int(made_at or start_ts)
        if as_of < oldest:
            continue
        if names - have.get(int(start_ts), set()):
            pending.append((int(start_ts), as_of))
        if len(pending) >= limit:
            break
    return pending


def forecast_indicator_rows(conn: sqlite3.Connection) -> list[dict]:
    """Закрытые прогнозы системы для проверки индикаторов. Цена — только side_ask."""
    return [dict(r) for r in conn.execute(
        """SELECT start_ts, outcome, p_system, side_ask FROM forecasts
           WHERE outcome IN ('up', 'down') AND p_system IS NOT NULL AND p_system != 0.5
           ORDER BY start_ts"""
    )]


def window_feature_map(conn: sqlite3.Connection) -> dict[int, dict[tuple[str, str], float]]:
    found: dict[int, dict[tuple[str, str], float]] = {}
    try:
        rows = conn.execute("SELECT start_ts, source, name, value FROM window_features")
    except sqlite3.OperationalError:
        return found
    for row in rows:
        found.setdefault(int(row["start_ts"]), {})[(row["source"], row["name"])] = float(row["value"])
    return found


def upsert_futures(conn: sqlite3.Connection, rows: list[tuple[int, dict]]) -> None:
    """Каждый ряд приходит отдельным запросом, поэтому обновляем только свои колонки."""
    for ts, values in rows:
        cols = [c for c in values if c in FUTURES_COLUMNS]
        conn.execute(
            f"""INSERT INTO futures_5m (ts, {", ".join(cols)}) VALUES (?, {", ".join("?" for _ in cols)})
                ON CONFLICT(ts) DO UPDATE SET {", ".join(f"{c} = excluded.{c}" for c in cols)}""",
            (ts, *(values[c] for c in cols)),
        )


def klines_closes(conn: sqlite3.Connection, from_ts: int, to_ts: int) -> list[tuple[int, float]]:
    return [tuple(r) for r in conn.execute(
        "SELECT ts, close FROM klines WHERE ts BETWEEN ? AND ? ORDER BY ts", (from_ts, to_ts))]


# Сборщики старших режимов читают один и тот же ряд свечей. Без очереди десяток
# таких чтений одновременно держит процессор и растягивает подбор стратегий.
_kline_read = threading.Lock()


def klines_range(conn: sqlite3.Connection, from_ts: int, to_ts: int) -> list[tuple]:
    """(ts, open, high, low, close, volume) минутных свечей в [from_ts, to_ts], по возрастанию."""
    with _kline_read:
        return [tuple(r) for r in conn.execute(
            "SELECT ts, open, high, low, close, volume FROM klines WHERE ts BETWEEN ? AND ? ORDER BY ts",
            (from_ts, to_ts))]


def kline_open(conn: sqlite3.Connection, ts: int) -> float | None:
    row = conn.execute("SELECT open FROM klines WHERE ts = ?", (ts,)).fetchone()
    return row[0] if row else None


def rsi_ema_at(conn: sqlite3.Connection, as_of: int, extra_bars: list | None = None,
               long: bool = False) -> dict:
    """RSI и зазор до EMA по свечам базы на момент as_of. extra_bars — живой хвост (ts, …, close).

    long — ещё час, 4 часа и сутки. Для этого читается около 120 дней минутных свечей.
    """
    from app.model import (RSI_EMA_LONG_LOOKBACK_SEC, RSI_EMA_LOOKBACK_SEC, RSI_EMA_SPECS,
                           RSI_EMA_SHORT_SPECS, rsi_ema_snapshot)

    as_of = int(as_of)
    lo = as_of - (RSI_EMA_LONG_LOOKBACK_SEC if long else RSI_EMA_LOOKBACK_SEC)
    rows = list(klines_closes(conn, lo, as_of))
    if extra_bars:
        have = {ts for ts, _ in rows}
        for bar in extra_bars:
            ts, close = int(bar[0]), bar[4]
            if ts in have or not close or ts < lo or ts + 60 > as_of:
                continue
            rows.append((ts, float(close)))
            have.add(ts)
        rows.sort()
    specs = RSI_EMA_SPECS if long else RSI_EMA_SHORT_SPECS
    return rsi_ema_snapshot([r[0] for r in rows], [r[1] for r in rows], as_of, specs)


def backfill_rsi_ema(conn: sqlite3.Connection, klines: sqlite3.Connection) -> int:
    """Дописывает RSI и EMA в прогнозы и уведомления, где минутного RSI ещё нет.

    Момент снимка — made_at прогноза и at уведомления: те же свечи, что были закрыты тогда.
    """
    from app.model import RSI_EMA_LOOKBACK_SEC, rsi_ema_snapshot

    fields = _rsi_ema_fields()
    forecasts = conn.execute(
        "SELECT start_ts, made_at FROM forecasts WHERE rsi_1m IS NULL AND made_at IS NOT NULL"
    ).fetchall()
    alerts = conn.execute(
        "SELECT start_ts, at FROM alert_history WHERE rsi_1m IS NULL"
    ).fetchall()
    if not forecasts and not alerts:
        return 0
    times = [int(r["made_at"]) for r in forecasts] + [int(r["at"]) for r in alerts]
    closes = klines_closes(klines, min(times) - RSI_EMA_LOOKBACK_SEC, max(times))
    if not closes:
        return 0
    ts = [r[0] for r in closes]
    px = [r[1] for r in closes]

    def pack(as_of: int, start_ts: int) -> tuple | None:
        snap = rsi_ema_snapshot(ts, px, as_of)
        if snap.get("rsi_1m") is None:
            return None
        return tuple(_indicator(snap[name]) for name in fields) + (start_ts,)

    forecast_rows_upd = [row for row in (pack(int(r["made_at"]), r["start_ts"]) for r in forecasts) if row]
    alert_rows_upd = [row for row in (pack(int(r["at"]), r["start_ts"]) for r in alerts) if row]
    if not forecast_rows_upd and not alert_rows_upd:
        return 0
    sets = ", ".join(f"{name} = ?" for name in fields)
    with write(conn):
        if forecast_rows_upd:
            conn.executemany(
                f"UPDATE forecasts SET {sets} WHERE start_ts = ? AND rsi_1m IS NULL", forecast_rows_upd)
        if alert_rows_upd:
            conn.executemany(
                f"UPDATE alert_history SET {sets} WHERE start_ts = ? AND rsi_1m IS NULL", alert_rows_upd)
    return len(forecast_rows_upd) + len(alert_rows_upd)


def chainlink_twap_at(conn: sqlite3.Connection, ts: int, tolerance: int = 2) -> float | None:
    """TWAP Chainlink ровно в секунду ts или ближайший раньше в пределах tolerance (как ChainlinkFeed.at)."""
    row = conn.execute(
        "SELECT twap FROM chainlink_ticks WHERE ts BETWEEN ? AND ? AND twap IS NOT NULL ORDER BY ts DESC LIMIT 1",
        (ts - tolerance, ts)).fetchone()
    return row[0] if row else None


def futures_rows(conn: sqlite3.Connection, from_ts: int, to_ts: int) -> list[dict]:
    return [dict(r) for r in conn.execute(
        "SELECT ts, open_interest, taker_ratio FROM futures_5m WHERE ts BETWEEN ? AND ? ORDER BY ts", (from_ts, to_ts))]


def insert_chainlink(conn: sqlite3.Connection, rows: list[tuple[int, float | None, float | None]]) -> None:
    """Пустое поле не затирает уже записанное: спот и TWAP приходят разными сообщениями."""
    with write(conn):
        conn.executemany(
            """INSERT INTO chainlink_ticks (ts, spot, twap) VALUES (?, ?, ?)
               ON CONFLICT(ts) DO UPDATE SET
                   spot = COALESCE(excluded.spot, chainlink_ticks.spot),
                   twap = COALESCE(excluded.twap, chainlink_ticks.twap)""",
            rows,
        )


def signal_rows(conn: sqlite3.Connection, min_offset: int, max_offset: int) -> list[dict]:
    """Тики окон с известным исходом в диапазоне offset, по порядку окон и времени."""
    rows = conn.execute(
        """SELECT s.start_ts, s.offset, s.up, s.down, s.up_ask, s.down_ask,
                  s.p_history, s.p_model, s.p_system, s.p_fair, w.outcome
           FROM signal_ticks s JOIN windows w ON w.start_ts = s.start_ts
           WHERE w.outcome IN ('up', 'down') AND s.offset BETWEEN ? AND ?
           ORDER BY s.start_ts, s.offset""",
        (min_offset, max_offset),
    ).fetchall()
    return [dict(r) for r in rows]


def signal_coverage(conn: sqlite3.Connection) -> dict:
    row = conn.execute(
        """SELECT COUNT(DISTINCT s.start_ts) AS windows, MIN(s.ts) AS since, COUNT(*) AS ticks
           FROM signal_ticks s JOIN windows w ON w.start_ts = s.start_ts
           WHERE w.outcome IN ('up', 'down')"""
    ).fetchone()
    gaps = conn.execute(
        """SELECT prev, ts - prev AS seconds FROM (
               SELECT ts, LAG(ts) OVER (ORDER BY ts) AS prev FROM (SELECT DISTINCT ts FROM signal_ticks))
           WHERE ts - prev > 60 ORDER BY prev"""
    ).fetchall()
    return {**dict(row), "gaps": len(gaps), "lost_seconds": sum(g["seconds"] for g in gaps),
            "last_gaps": [dict(g) for g in gaps[-5:]]}


def set_provisional(conn: sqlite3.Connection, start_ts: int, value: str) -> None:
    conn.execute(
        "UPDATE windows SET provisional = ? WHERE start_ts = ? AND outcome = 'pending'", (value, start_ts)
    )


def set_outcome(conn: sqlite3.Connection, start_ts: int, outcome: str) -> None:
    conn.execute(
        "UPDATE windows SET outcome = ?, updated_at = ? WHERE start_ts = ? AND outcome = 'pending'",
        (outcome, int(time.time()), start_ts),
    )


def mark_void(conn: sqlite3.Connection, ended_before: int) -> int:
    return conn.execute(
        "UPDATE windows SET outcome = 'void' WHERE outcome = 'pending' AND end_ts <= ?", (ended_before,)
    ).rowcount


def insert_ticks(conn: sqlite3.Connection, start_ts: int, ticks: Iterable[tuple]) -> None:
    """ticks: (ts, up, down, source[, fair]). Живой тик важнее исторической точки с тем же ts.
    fair — справедливая вероятность Up по Chainlink в этот момент (только у живых тиков)."""
    with write(conn):
        conn.executemany(
            """INSERT INTO price_ticks (start_ts, ts, up, down, source, fair) VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(start_ts, ts) DO UPDATE SET
                   up = excluded.up, down = excluded.down, source = excluded.source,
                   fair = COALESCE(excluded.fair, price_ticks.fair)
               WHERE excluded.source = 'live' OR price_ticks.source = 'history'""",
            [(start_ts, *t, *([None] * (5 - len(t)))) for t in ticks],
        )


def refresh_tick_summary(conn: sqlite3.Connection, start_ts: int, history_checked: bool = False) -> None:
    conn.execute(
        """UPDATE windows SET
               up_first = (SELECT up FROM price_ticks t WHERE t.start_ts = windows.start_ts
                           AND t.ts >= windows.start_ts AND t.ts < windows.end_ts ORDER BY ts LIMIT 1),
               up_last  = (SELECT up FROM price_ticks t WHERE t.start_ts = windows.start_ts
                           AND t.ts >= windows.start_ts AND t.ts < windows.end_ts ORDER BY ts DESC LIMIT 1),
               up_min   = (SELECT MIN(up) FROM price_ticks t WHERE t.start_ts = windows.start_ts
                           AND t.ts >= windows.start_ts AND t.ts < windows.end_ts),
               up_max   = (SELECT MAX(up) FROM price_ticks t WHERE t.start_ts = windows.start_ts
                           AND t.ts >= windows.start_ts AND t.ts < windows.end_ts),
               ticks_source = CASE
                   WHEN EXISTS (SELECT 1 FROM price_ticks t WHERE t.start_ts = windows.start_ts
                                AND t.source = 'live') THEN 'live'
                   WHEN EXISTS (SELECT 1 FROM price_ticks t WHERE t.start_ts = windows.start_ts)
                        THEN 'history'
                   ELSE NULL END,
               history_checked = MAX(history_checked, ?)
           WHERE start_ts = ?""",
        (int(history_checked), start_ts),
    )


def upsert_klines(conn: sqlite3.Connection, rows: Iterable[tuple]) -> None:
    with write(conn):
        conn.executemany(
            """INSERT INTO klines (ts, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(ts) DO UPDATE SET open = excluded.open, high = excluded.high,
                   low = excluded.low, close = excluded.close, volume = excluded.volume""",
            list(rows),
        )


def save_forecast(conn: sqlite3.Connection, start_ts: int, elapsed: int, p_market: float | None,
                  p_history: float | None, p_model: float | None, p_system: float | None,
                  p_fair: float | None, rsi_ema: dict | None = None,
                  side_ask: float | None = None) -> None:
    """elapsed < 0 — прогноз до старта окна: перезаписывается до самого старта и главнее прогноза
    первых секунд окна, который пишется, только если до старта прогноза не было.

    rsi_ema — RSI и зазор до EMA по свечам, уже закрытым к моменту записи. Пустое новое
    значение не затирает уже записанное. side_ask — цена покупки стороны системы.
    """
    fields = _rsi_ema_fields()
    snap = rsi_ema or {}
    ask = _valid_ask(side_ask)
    conn.execute(
        f"""INSERT INTO forecasts
               (start_ts, made_at, elapsed, p_market, p_history, p_model, p_system, p_fair,
                side_ask, {", ".join(fields)})
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, {", ".join("?" for _ in fields)})
           ON CONFLICT(start_ts) DO UPDATE SET
               made_at = excluded.made_at, elapsed = excluded.elapsed, p_market = excluded.p_market,
               p_history = excluded.p_history, p_model = excluded.p_model, p_system = excluded.p_system,
               p_fair = excluded.p_fair,
               side_ask = COALESCE(excluded.side_ask, forecasts.side_ask),
               {", ".join(f"{name} = COALESCE(excluded.{name}, forecasts.{name})" for name in fields)}
           WHERE excluded.elapsed < 0 AND forecasts.elapsed < 0""",
        (start_ts, int(time.time()), elapsed, p_market, p_history, p_model, p_system, p_fair, ask,
         *(_indicator(snap.get(name)) for name in fields)),
    )


def backfill_forecast_side_ask(conn: sqlite3.Connection) -> int:
    """Один проход: цена покупки из ближайшего тика, не дальше 8 секунд от момента прогноза.

    Нет тика в этом окне — ячейка остаётся пустой. Серединой не заполняем.
    """
    pending = conn.execute(
        """SELECT COUNT(*) FROM forecasts
           WHERE side_ask IS NULL AND p_system IS NOT NULL AND p_system != 0.5"""
    ).fetchone()[0]
    if not pending:
        return 0
    with write(conn):
        cur = conn.execute(
            """UPDATE forecasts SET side_ask = (
                   SELECT ask FROM (
                       SELECT CASE WHEN forecasts.p_system > 0.5 THEN t.up_ask ELSE t.down_ask END AS ask,
                              ABS(t.ts - (forecasts.start_ts + forecasts.elapsed)) AS dist, t.ts AS ts
                       FROM signal_ticks t
                       WHERE t.start_ts = forecasts.start_ts
                         AND ABS(t.ts - (forecasts.start_ts + forecasts.elapsed)) <= 8
                   )
                   WHERE ask > 0 AND ask < 1
                   ORDER BY dist, ts
                   LIMIT 1
               )
               WHERE side_ask IS NULL AND p_system IS NOT NULL AND p_system != 0.5
                 AND EXISTS (
                   SELECT 1 FROM signal_ticks t
                   WHERE t.start_ts = forecasts.start_ts
                     AND ABS(t.ts - (forecasts.start_ts + forecasts.elapsed)) <= 8
                     AND CASE WHEN forecasts.p_system > 0.5 THEN t.up_ask ELSE t.down_ask END > 0
                     AND CASE WHEN forecasts.p_system > 0.5 THEN t.up_ask ELSE t.down_ask END < 1
                 )"""
        )
    return cur.rowcount


def settle_forecasts(conn: sqlite3.Connection) -> None:
    conn.execute(
        """UPDATE forecasts SET outcome = (SELECT outcome FROM windows w WHERE w.start_ts = forecasts.start_ts)
           WHERE outcome IS NULL AND EXISTS (SELECT 1 FROM windows w WHERE w.start_ts = forecasts.start_ts
                                             AND w.outcome IN ('up', 'down'))"""
    )


def replace_backtest(conn: sqlite3.Connection, rows: Iterable[tuple]) -> None:
    """rows: (start_ts, p_model, p_history, p_market, p_system, outcome)."""
    with write(conn):
        conn.execute("DELETE FROM backtest_predictions")
        conn.executemany(
            """INSERT INTO backtest_predictions (start_ts, p_model, p_history, p_market, p_system, outcome)
               VALUES (?, ?, ?, ?, ?, ?)""",
            list(rows),
        )


def fair_ticks(conn: sqlite3.Connection) -> list[dict]:
    """Живые тики со справедливой вероятностью в закрытых окнах — для проверки советов «ставить»."""
    rows = conn.execute(
        """SELECT p.start_ts, p.ts, p.up, p.down, p.fair, w.outcome, w.end_ts
           FROM price_ticks p JOIN windows w ON w.start_ts = p.start_ts
           WHERE p.source = 'live' AND p.fair IS NOT NULL AND w.outcome IN ('up', 'down')
           ORDER BY p.start_ts, p.ts"""
    ).fetchall()
    return [dict(r) for r in rows]


def up_price_bias(conn: sqlite3.Connection, since: int) -> dict | None:
    """Насколько первая цена Up в первую минуту окна выше фактической доли Up (одна точка на окно)."""
    row = conn.execute(
        """SELECT COUNT(*) AS n, AVG(price) AS price, AVG(win) AS win FROM (
               SELECT p.up AS price, w.outcome = 'up' AS win,
                      ROW_NUMBER() OVER (PARTITION BY p.start_ts ORDER BY p.ts) AS rn
               FROM price_ticks p JOIN windows w ON w.start_ts = p.start_ts
               WHERE w.outcome IN ('up', 'down') AND p.start_ts >= ?
                 AND p.ts >= p.start_ts AND p.ts < p.start_ts + 60)
           WHERE rn = 1""",
        (since,),
    ).fetchone()
    if not row or not row["n"]:
        return None
    return {"n": row["n"], "price": row["price"], "win": row["win"], "bias": row["price"] - row["win"]}


def accuracy_counts(conn: sqlite3.Connection, table: str, since: int = 0) -> dict:
    """Счётчики точности одним проходом. Страница не читает каждую строку прогноза.

    Попадание — как hit_rate: вероятность не пустая и не ровно 0.5, сторона p > 0.5
    совпала с исходом. Brier считает и ровно 0.5. Край — только уверенный сигнал системы
    с ценой рынка внутри (0, 1).
    """
    assert table in ("forecasts", "backtest_predictions")
    level = SIGNAL_LEVEL
    confident = "(CASE WHEN p_system >= 0.5 THEN p_system ELSE 1.0 - p_system END) >= ?"
    scored = "p_{key} IS NOT NULL AND p_{key} != 0.5"
    hit = f"({scored}) AND ((p_{{key}} > 0.5) = (outcome = 'up'))"
    parts = ["COUNT(*) AS rows_n"]
    params: list = []
    for key in ("system", "fair", "model", "market", "history"):
        parts.append(f"SUM({scored.format(key=key)}) AS {key}_n")
        parts.append(f"SUM({hit.format(key=key)}) AS {key}_hits")
    for key in ("model", "market"):
        parts.append(
            f"SUM(CASE WHEN p_{key} IS NOT NULL "
            f"THEN (p_{key} - (outcome = 'up')) * (p_{key} - (outcome = 'up')) END) AS {key}_brier_sum")
        parts.append(f"SUM(p_{key} IS NOT NULL) AS {key}_brier_n")
    parts.append(f"SUM(p_system IS NOT NULL AND {confident}) AS signal_n")
    params.append(level)
    parts.append(
        f"SUM(p_system IS NOT NULL AND {confident} AND (p_system > 0.5) = (outcome = 'up')) AS signal_hits")
    params.append(level)
    edge_when = (
        f"p_system IS NOT NULL AND {confident} AND p_market > 0 AND p_market < 1")
    parts.append(
        "SUM(CASE WHEN " + edge_when + " THEN "
        "(CASE WHEN (p_system > 0.5) = (outcome = 'up') THEN 1.0 ELSE 0.0 END) "
        "- (CASE WHEN p_system > 0.5 THEN p_market ELSE 1.0 - p_market END) END) AS edge_sum")
    params.append(level)
    parts.append(f"SUM({edge_when}) AS edge_n")
    params.append(level)
    row = conn.execute(
        f"""SELECT {", ".join(parts)}
            FROM {table}
            WHERE outcome IN ('up', 'down') AND start_ts >= ?""",
        (*params, since),
    ).fetchone()
    return dict(row)


def forecast_rows(conn: sqlite3.Connection, table: str, since: int = 0) -> list[dict]:
    """Прогнозы с подтверждённым исходом: живые (forecasts) или проверочные (backtest_predictions).

    p_system — записанный прогноз системы. Пустое значение не подменяется моделью:
    иначе точность системы на странице режима не совпадает со сводкой.
    """
    assert table in ("forecasts", "backtest_predictions")
    extra = ", " + ", ".join(_rsi_ema_fields()) if table == "forecasts" else ""
    rows = conn.execute(
        f"""SELECT start_ts, p_model, p_history, p_market, p_system, p_fair, outcome
                   {extra}
            FROM {table}
            WHERE outcome IN ('up', 'down') AND start_ts >= ? ORDER BY start_ts""",
        (since,),
    ).fetchall()
    return [dict(r) for r in rows]


def get_meta(conn: sqlite3.Connection, key: str, default=None):
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return json.loads(row["value"]) if row else default


def set_meta(conn: sqlite3.Connection, key: str, value) -> None:
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, json.dumps(value)),
    )


# --- чтение -----------------------------------------------------------------

def max_window_start(conn: sqlite3.Connection) -> int | None:
    return conn.execute("SELECT MAX(start_ts) FROM windows").fetchone()[0]


def pending_windows(conn: sqlite3.Connection, before_ts: int) -> list[int]:
    rows = conn.execute(
        "SELECT start_ts FROM windows WHERE outcome = 'pending' AND end_ts <= ? ORDER BY start_ts",
        (before_ts,),
    ).fetchall()
    return [r[0] for r in rows]


def windows_missing_btc(conn: sqlite3.Connection, min_start: int, max_end: int) -> list[int]:
    rows = conn.execute(
        """SELECT start_ts FROM windows
           WHERE (price_to_beat IS NULL OR final_price IS NULL)
             AND start_ts >= ? AND end_ts <= ? ORDER BY start_ts DESC""",
        (min_start, max_end),
    ).fetchall()
    return [r[0] for r in rows]


def windows_need_history(conn: sqlite3.Connection, min_start: int, max_end: int, limit: int) -> list[dict]:
    """Словари, не Row: список Row держит курсор, а догрузка истории между запросами ждёт сеть."""
    return [dict(r) for r in conn.execute(
        """SELECT start_ts, end_ts, up_token FROM windows
           WHERE history_checked = 0 AND up_token IS NOT NULL
             AND start_ts >= ? AND end_ts <= ?
           ORDER BY start_ts DESC LIMIT ?""",
        (min_start, max_end, limit),
    ).fetchall()]


def get_window(conn: sqlite3.Connection, start_ts: int) -> dict | None:
    row = conn.execute("SELECT * FROM windows WHERE start_ts = ?", (start_ts,)).fetchone()
    return dict(row) if row else None


def get_window_by_slug(conn: sqlite3.Connection, slug: str) -> dict | None:
    row = conn.execute("SELECT * FROM windows WHERE slug = ?", (slug,)).fetchone()
    return dict(row) if row else None


def recent_windows(conn: sqlite3.Connection, limit: int = 50, before: int | None = None) -> list[dict]:
    """Закрытые окна плюс завершившиеся, у которых пока есть только предварительный исход.
    `result` — подтверждённый исход, а если его нет — предварительный.
    `forecast_p` — прогноз системы до старта окна (или в первые секунды): живой, а если его нет — проверочный;
    `forecast_side` — сторона этого прогноза. `signal` — его уверенность не ниже SIGNAL_LEVEL.
    `hit` — угадала ли ставка уведомления по этому окну; если уведомления не было —
    угадал ли прогноз системы. None — ни ставки, ни стороны прогноза (ровно 50%)."""
    sql = """SELECT w.*,
                    CASE WHEN w.outcome IN ('up', 'down') THEN w.outcome ELSE w.provisional END AS result,
                    w.outcome IN ('up', 'down') AS confirmed,
                    COALESCE(f.p_system, f.p_model, b.p_system, b.p_model) AS forecast_p,
                    CASE WHEN COALESCE(f.p_system, f.p_model) IS NOT NULL THEN 'live'
                         WHEN COALESCE(b.p_system, b.p_model) IS NOT NULL THEN 'backtest' END AS forecast_source,
                    f.rsi_1m, f.rsi_5m, f.rsi_15m, f.ema_gap_1m, f.ema_gap_5m, f.ema_gap_15m,
                    a.side AS alert_side
             FROM windows w
             LEFT JOIN forecasts f ON f.start_ts = w.start_ts
             LEFT JOIN backtest_predictions b ON b.start_ts = w.start_ts
             LEFT JOIN alert_history a ON a.start_ts = w.start_ts
             WHERE (w.outcome IN ('up', 'down') OR (w.outcome = 'pending' AND w.provisional IS NOT NULL))"""
    params: list = []
    if before:
        sql += " AND w.start_ts < ?"
        params.append(before)
    sql += " ORDER BY w.start_ts DESC LIMIT ?"
    params.append(limit)
    out = []
    for r in conn.execute(sql, params).fetchall():
        row = dict(r)
        p = row["forecast_p"]
        side = None if p is None or not math.isfinite(p) or p == 0.5 else ("up" if p > 0.5 else "down")
        row["forecast_side"] = side
        alert_side = row["alert_side"] if row["alert_side"] in ("up", "down") else None
        mark = alert_side or side
        row["hit"] = None if mark is None or row["result"] is None else int(mark == row["result"])
        row["signal"] = p is not None and max(p, 1 - p) >= SIGNAL_LEVEL
        out.append(row)
    return out


def window_ticks(conn: sqlite3.Connection, start_ts: int) -> list[dict]:
    rows = conn.execute(
        "SELECT ts, up, down, source, fair FROM price_ticks WHERE start_ts = ? ORDER BY ts", (start_ts,)
    ).fetchall()
    return [dict(r) for r in rows]


BUCKET_FORMATS = {"day": "%Y-%m-%d", "week": "%Y-W%W", "month": "%Y-%m"}


def aggregates(conn: sqlite3.Connection, bucket: str, limit: int = 60) -> list[dict]:
    fmt = BUCKET_FORMATS[bucket]
    rows = conn.execute(
        f"""SELECT strftime('{fmt}', start_ts, 'unixepoch') AS bucket,
                   COUNT(*) AS n,
                   SUM(outcome = 'up') AS ups,
                   AVG(outcome = 'up') AS up_rate,
                   AVG(volume) AS avg_volume,
                   SUM(volume) AS total_volume,
                   AVG(CASE WHEN outcome = 'up' THEN up_min ELSE 1 - up_max END) AS avg_winner_min,
                   SUM(up_min IS NOT NULL) AS n_with_prices,
                   AVG(CASE WHEN final_price IS NOT NULL AND price_to_beat IS NOT NULL
                            THEN ABS(final_price - price_to_beat) END) AS avg_abs_move
            FROM windows WHERE outcome IN ('up', 'down')
            GROUP BY bucket ORDER BY bucket DESC LIMIT ?""",
        (limit,),
    ).fetchall()
    return [dict(r) for r in reversed(rows)]


def winner_min_histogram(conn: sqlite3.Connection, since_ts: int) -> list[dict]:
    """Распределение минимальной цены, до которой опускалась ставка победившей стороны."""
    rows = conn.execute(
        """SELECT MIN(CAST(wmin * 10 AS INTEGER), 9) AS bin, COUNT(*) AS n FROM (
               SELECT CASE WHEN outcome = 'up' THEN up_min ELSE 1 - up_max END AS wmin
               FROM windows WHERE outcome IN ('up', 'down') AND up_min IS NOT NULL AND start_ts >= ?)
           GROUP BY bin ORDER BY bin""",
        (since_ts,),
    ).fetchall()
    counts = {r["bin"]: r["n"] for r in rows}
    return [{"from": b / 10, "to": (b + 1) / 10, "n": counts.get(b, 0)} for b in range(10)]


def summary(conn: sqlite3.Connection, shared: sqlite3.Connection | None = None) -> dict:
    """shared — соединение с основной базой, где лежат свечи; для режима 5m это та же база."""
    row = conn.execute(
        """SELECT COUNT(*) AS total,
                  SUM(outcome = 'up') AS ups,
                  SUM(outcome = 'down') AS downs,
                  SUM(outcome = 'pending') AS pending,
                  SUM(outcome = 'void') AS void,
                  MIN(start_ts) AS first_ts,
                  MAX(CASE WHEN outcome IN ('up', 'down') THEN start_ts END) AS last_closed_ts,
                  SUM(up_min IS NOT NULL) AS with_prices,
                  SUM(final_price IS NOT NULL) AS with_btc
           FROM windows"""
    ).fetchone()
    out = dict(row)
    out["ticks"] = conn.execute("SELECT COUNT(*) FROM price_ticks").fetchone()[0]
    out["klines"] = (shared or conn).execute("SELECT COUNT(*) FROM klines").fetchone()[0]
    return out


# --- автоставки -------------------------------------------------------------

AUTO_TFS = ("5m", "15m", "1h", "4h", "1d")
_AUTO_BET_FIELDS = {
    "status", "reason", "stake_usd", "filled_usd", "shares", "limit_price", "fill_price",
    "order_id", "token_id", "outcome", "won", "pnl", "mode",
}
_AUTO_CFG_FIELDS = {
    "enabled", "mode", "base_usd", "progression", "add_usd", "factor", "max_usd",
    "daily_loss_usd", "pnl_since", "slippage", "pause_hours", "verified_only",
}


def _auto_cfg(row: sqlite3.Row) -> dict:
    data = dict(row)
    for key in ("running", "enabled", "verified_only"):
        data[key] = bool(data.get(key))
    return data


def selection_last(conn: sqlite3.Connection, tf: str) -> dict | None:
    row = conn.execute(
        "SELECT * FROM selection_log WHERE tf = ? ORDER BY id DESC LIMIT 1", (tf,)
    ).fetchone()
    return dict(row) if row else None


def selection_rows(conn: sqlite3.Connection, tf: str, limit: int = 40) -> list[dict]:
    rows = conn.execute(
        """SELECT id, at, split_at, windows, method, entry, rule_key, trend_key, label, verified,
                  train_n, train_roi, train_lo, test_n, test_roi, test_lo, message
           FROM selection_log WHERE tf = ? ORDER BY id DESC LIMIT ?""",
        (tf, limit),
    ).fetchall()
    return [dict(r) for r in rows]


def insert_selection(conn: sqlite3.Connection, row: dict) -> None:
    with write(conn):
        conn.execute(
            """INSERT INTO selection_log (
                   tf, at, split_at, windows, method, entry, rule_key, trend_key, label, verified,
                   train_n, train_roi, train_lo, test_n, test_roi, test_lo, message
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                row["tf"], row["at"], row.get("split_at"), row.get("windows") or 0,
                row.get("method"), row.get("entry"), row.get("rule_key"), row.get("trend_key"),
                row.get("label"), 1 if row.get("verified") else 0,
                row.get("train_n") or 0, row.get("train_roi"), row.get("train_lo"),
                row.get("test_n") or 0, row.get("test_roi"), row.get("test_lo"),
                row["message"],
            ),
        )


def ensure_auto_config(conn: sqlite3.Connection, tfs: tuple[str, ...] | None = None) -> None:
    """Пустые строки настроек. Повторный запуск не затирает уже сохранённые.

    Один раз включает «только подтверждённые» на всех режимах журнала, снимает день с живых ставок
    и оставляет базу 1 $. Дальше эти поля меняет только пользователь. tfs — режимы этого журнала, не чужого."""
    keys = AUTO_TFS if tfs is None else tfs
    now = int(time.time())
    with write(conn):
        conn.execute(
            """INSERT OR IGNORE INTO auto_config (tf, running, updated_at) VALUES ('master', 0, ?)""",
            (now,),
        )
        for tf in keys:
            conn.execute(
                """INSERT OR IGNORE INTO auto_config
                       (tf, verified_only, base_usd, slippage, updated_at)
                   VALUES (?, 1, 1, 0.03, ?)""",
                (tf, now),
            )
    if not get_meta(conn, "frozen_live_gate"):
        with write(conn):
            conn.execute(
                """UPDATE auto_config SET verified_only = 1, base_usd = 1, updated_at = ?
                   WHERE tf IN ('5m', '15m', '1h', '1d')""",
                (now,),
            )
            conn.execute(
                """UPDATE auto_config SET mode = 'paper', updated_at = ?
                   WHERE tf = '1d' AND mode = 'live'""",
                (now,),
            )
        set_meta(conn, "frozen_live_gate", {"at": now})
    # Живой ордер только у правила с n ≥ 30 и roi_lo > 0 на проверке. Один раз на журнал,
    # в том числе ETH, SOL, XRP и золото: прошлый проход трогал только 5m, 15m, 1h и 1d.
    if not get_meta(conn, "verified_only_on"):
        with write(conn):
            conn.execute(
                """UPDATE auto_config SET verified_only = 1, updated_at = ?
                   WHERE tf != 'master'""",
                (now,),
            )
        set_meta(conn, "verified_only_on", {"at": now})
    # Допуск только на ордере: 3 ¢ хватает на худший промах исполненных ставок.
    if get_meta(conn, "order_slippage_3c"):
        return
    with write(conn):
        conn.execute(
            """UPDATE auto_config SET slippage = 0.03, updated_at = ?
               WHERE tf IN ('5m', '15m', '1h', '1d')""",
            (now,),
        )
    set_meta(conn, "order_slippage_3c", {"at": now, "slippage": 0.03})


def auto_config_map(conn: sqlite3.Connection) -> dict[str, dict]:
    rows = conn.execute("SELECT * FROM auto_config").fetchall()
    return {r["tf"]: _auto_cfg(r) for r in rows}


def set_auto_running(conn: sqlite3.Connection, running: bool) -> None:
    with write(conn):
        conn.execute(
            "UPDATE auto_config SET running = ?, updated_at = ? WHERE tf = 'master'",
            (int(running), int(time.time())),
        )


def set_auto_tf(conn: sqlite3.Connection, tf: str, fields: dict) -> None:
    data = {k: fields[k] for k in fields if k in _AUTO_CFG_FIELDS}
    if not data:
        return
    if "enabled" in data:
        data["enabled"] = int(bool(data["enabled"]))
    if "verified_only" in data:
        data["verified_only"] = int(bool(data["verified_only"]))
    data["updated_at"] = int(time.time())
    cols = ", ".join(f"{k} = ?" for k in data)
    with write(conn):
        conn.execute(f"UPDATE auto_config SET {cols} WHERE tf = ?", (*data.values(), tf))


def claim_auto_bet(conn: sqlite3.Connection, row: dict) -> int | None:
    """Резерв окна. None — это окно режима уже занято, второй ордер не нужен."""
    now = int(time.time())
    try:
        with write(conn):
            cur = conn.execute(
                """INSERT INTO auto_bets (
                       tf, start_ts, alert_at, side, ask, p, verified, label, method, entry,
                       token_id, mode, status, reason, stake_usd, prog_note, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'reserved', NULL, ?, ?, ?, ?)""",
                (row["tf"], row["start_ts"], row["alert_at"], row["side"], row["ask"], row["p"],
                 int(bool(row["verified"])), row.get("label"), row.get("method"), row.get("entry"),
                 row.get("token_id"), row["mode"], row.get("stake_usd"), row.get("prog_note"), now, now),
            )
            return cur.lastrowid
    except sqlite3.IntegrityError:
        return None


def save_auto_bet(conn: sqlite3.Connection, bet_id: int, *, event: str, message: str,
                  detail: dict | None = None, **fields) -> None:
    """Обновляет ставку и пишет событие одной транзакцией."""
    data = {k: fields[k] for k in fields if k in _AUTO_BET_FIELDS}
    now = int(time.time())
    data["updated_at"] = now
    bet = conn.execute("SELECT tf, start_ts FROM auto_bets WHERE id = ?", (bet_id,)).fetchone()
    if not bet:
        return
    cols = ", ".join(f"{k} = ?" for k in data)
    with write(conn):
        conn.execute(f"UPDATE auto_bets SET {cols} WHERE id = ?", (*data.values(), bet_id))
        conn.execute(
            """INSERT INTO auto_bet_events (bet_id, tf, start_ts, ts, event, message, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (bet_id, bet["tf"], bet["start_ts"], now, event, message,
             json.dumps(detail, ensure_ascii=False) if detail else None),
        )


def insert_auto_event(conn: sqlite3.Connection, tf: str, event: str, message: str,
                      bet_id: int | None = None, start_ts: int | None = None,
                      detail: dict | None = None) -> None:
    with write(conn):
        conn.execute(
            """INSERT INTO auto_bet_events (bet_id, tf, start_ts, ts, event, message, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (bet_id, tf, start_ts, int(time.time()), event, message,
             json.dumps(detail, ensure_ascii=False) if detail else None),
        )


def mark_auto_unconfirmed(conn: sqlite3.Connection) -> list[dict]:
    """Зависшие между резервом и ответом биржи. Повторно не отправляются."""
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM auto_bets WHERE status IN ('reserved', 'sending')")]
    if not rows:
        return []
    now = int(time.time())
    reason = "не подтверждена, повтор не отправлялся"
    with write(conn):
        conn.execute(
            """UPDATE auto_bets SET status = 'unconfirmed', reason = ?, updated_at = ?
               WHERE status IN ('reserved', 'sending')""",
            (reason, now),
        )
        for row in rows:
            stake = row.get("stake_usd")
            text = "не подтверждена, повтор не отправлялся"
            if isinstance(stake, (int, float)):
                text += f", планировали {stake:.2f} $"
            if row.get("prog_note"):
                text += f", {row['prog_note']}"
            conn.execute(
                """INSERT INTO auto_bet_events (bet_id, tf, start_ts, ts, event, message, detail)
                   VALUES (?, ?, ?, ?, 'unconfirmed', ?, NULL)""",
                (row["id"], row["tf"], row["start_ts"], now, text),
            )
    return rows


def live_settled_brief(conn: sqlite3.Connection, tf: str) -> dict:
    """Закрытые живые сделки режима: сумма, число, победы и поражения."""
    row = conn.execute(
        """SELECT COUNT(*) AS n, COALESCE(SUM(won), 0) AS wins, SUM(pnl) AS pnl
           FROM auto_bets
           WHERE tf = ? AND mode = 'live' AND status = 'filled'
             AND won IS NOT NULL AND pnl IS NOT NULL""",
        (tf,),
    ).fetchone()
    n = int(row["n"] or 0)
    wins = int(row["wins"] or 0)
    return {"n": n, "wins": wins, "losses": n - wins, "pnl": row["pnl"] if n else None}


def settled_auto_bets(conn: sqlite3.Connection, tf: str, mode: str) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """SELECT id, stake_usd, filled_usd, won, pnl, start_ts FROM auto_bets
           WHERE tf = ? AND mode = ? AND status = 'filled' AND won IS NOT NULL
           ORDER BY start_ts, id""",
        (tf, mode),
    )]


def today_auto_pnl(conn: sqlite3.Connection, tf: str, mode: str, day_start: int) -> float:
    row = conn.execute(
        """SELECT COALESCE(SUM(pnl), 0) AS pnl FROM auto_bets
           WHERE tf = ? AND mode = ? AND pnl IS NOT NULL AND updated_at >= ?""",
        (tf, mode, day_start),
    ).fetchone()
    return float(row["pnl"] or 0)


def unsettled_filled_bets(conn: sqlite3.Connection, tf: str) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """SELECT * FROM auto_bets
           WHERE tf = ? AND status = 'filled' AND won IS NULL
           ORDER BY start_ts""",
        (tf,),
    )]


def auto_bet_rows(conn: sqlite3.Connection, tf: str | None, limit: int) -> list[dict]:
    if tf and tf != "all":
        rows = conn.execute(
            "SELECT * FROM auto_bets WHERE tf = ? ORDER BY id DESC LIMIT ?", (tf, limit))
    else:
        rows = conn.execute("SELECT * FROM auto_bets ORDER BY id DESC LIMIT ?", (limit,))
    return [dict(r) for r in rows]


def auto_event_rows(conn: sqlite3.Connection, limit: int, since: int | None = None) -> list[dict]:
    if since:
        rows = conn.execute(
            "SELECT * FROM auto_bet_events WHERE id > ? ORDER BY id ASC LIMIT ?", (since, limit))
        return [dict(r) for r in rows]
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM auto_bet_events ORDER BY id DESC LIMIT ?", (limit,))]
    rows.reverse()
    return rows


def last_auto_skip(conn: sqlite3.Connection, tf: str) -> dict | None:
    row = conn.execute(
        """SELECT id, status, reason, updated_at, stake_usd FROM auto_bets
           WHERE tf = ? AND status IN ('skipped', 'rejected', 'unconfirmed')
           ORDER BY id DESC LIMIT 1""",
        (tf,),
    ).fetchone()
    return dict(row) if row else None
