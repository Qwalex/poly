"""FastAPI: дашборд, API и фоновые задачи (живой сборщик, догрузка истории, переобучение модели).

Запуск: uvicorn app.main:app --port 8050
Все эндпоинты принимают ?tf=5m|15m|1h|4h|1d (по умолчанию 5m).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from app import context, db, dip_rules, effectiveness, journal, strategies
from app.backfill import (
    backfill_btc_prices,
    backfill_klines,
    backfill_outcomes,
    backfill_price_history,
)
from app.advice import BET_CONFIRM_TICKS, SPREAD, bet_side
from app.chainlink import ChainlinkFeed
from app.collector import BarsCache, Collector, _DB_POOL
from app.external import backfill_binance_context, backfill_coingecko_chart, poll_market_quotes
from app.futures import backfill_futures
from app import indicators as indicator_report
from app.model import Predictor, counts_hit_rate, hit_rate, train
from app.copytrade import CopyBook, fetch_clob_quotes
from app.polymarket import PolymarketClient
from app.runtime import Host, current_host
from app.i18n import LANG, market_label, tr
from app.timeframes import Timeframe
from app.telegram_bot import run_telegram
from app.trading import AutoTrader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("app")

STATIC = Path(__file__).resolve().parent.parent / "static"
MAINTENANCE_EVERY = 600
JOURNAL_BUDGET = 60       # с на догон журнала ставок одного режима за проход
JOURNAL_EVERY = 60        # пауза между проходами журнала по всем режимам
JOURNAL_SLICE = 15        # с подряд на пачки журнала за один вызов писателя; тик ждёт не дольше
STALE_AFTER = 30          # live старше этого — снимок устарел, сигналы −10 с могут не писаться
STALE_PING_AFTER = 300    # дольше — мягкий пинг кэша свечей, процесс не убиваем
WATCHDOG_EVERY = 60
RETRAIN_EVERY = 86400
HISTORY_PER_RUN = 300
RECENT_HISTORY_DAYS = 30

def _load_env(override: bool = False) -> None:
    """Ключи Polymarket и CoinMarketCap из .env. В лог и в ответы API они не попадают.

    override подхватывает файл заново: проверка ключей видит правку без перезапуска.
    Остальные переменные окружения не трогает."""
    path = Path(__file__).resolve().parent.parent / ".env"
    found: dict[str, str] = {}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            name, value = line.split("=", 1)
            name = name.strip()
            if not name.startswith("POLYMARKET_") and name != "CMC_API_KEY":
                continue
            found[name] = value.strip().strip('"').strip("'")
    if override:
        # Нет файла — не затирать переменные, которые передал Docker.
        if path.is_file():
            for name in [key for key in os.environ if key.startswith("POLYMARKET_") and key not in found]:
                os.environ.pop(name, None)
            os.environ.update(found)
        return
    for name, value in found.items():
        os.environ.setdefault(name, value)


_load_env()

# ИИ-сканер и бумажная ИИ-стратегия читают свои ключи (AI_PAPER_*, AGENT_*) из файла сами;
# здесь их в окружение не тянем, чтобы не смешивать с ключами Polymarket.

state: dict = {}
HOST: Host = current_host()
_OVERVIEW_FRAMES_RAW = os.environ.get("POLY_OVERVIEW_FRAMES", "1d,eth-1d,sol-1d,xrp-1d").strip()
if _OVERVIEW_FRAMES_RAW and _OVERVIEW_FRAMES_RAW.lower() != "all":
    _wanted = {item.strip() for item in _OVERVIEW_FRAMES_RAW.split(",") if item.strip()}
    _filtered = {k: v for k, v in HOST.frames.items() if k in _wanted}
    if _filtered:
        HOST.frames = _filtered
        HOST._markets = {k: v for k, v in HOST._markets.items() if k in _filtered}
        HOST._auto = {k: v for k, v in HOST._auto.items() if k in _filtered}
        HOST.writer_keys = set(_filtered.keys())
_DEFAULT_TF = next(iter(HOST.frames))
# Ключ режима: 5m или eth-5m. Проверка вхождения — в _frame, чтобы один код обслуживал оба процесса.
_TF_RE = r"^[a-z0-9]+(?:-[a-z0-9]+)?$"
_TF_ALL_RE = r"^(?:all|[a-z0-9]+(?:-[a-z0-9]+)?)$"


def _frame(tf: str) -> Timeframe:
    frame = HOST.frames.get(tf)
    if frame is None:
        raise HTTPException(404, tr("unknown market"))
    return frame


def _same(tf: Timeframe) -> bool:
    """Окна и общие свечи лежат в одном файле. Так устроен только 5m BTC."""
    return HOST.market_for(tf).path.resolve() == tf.db_path.resolve()


def _open_market(tf: Timeframe):
    """Своё соединение со свечами режима. Соединение сборщика из пула потоков не берём."""
    return db.connect(HOST.market_for(tf).path, init=False, shared=False)


def _open_auto(tf: Timeframe | None = None):
    """Журнал автоставок режима. Без режима — журнал BTC."""
    path = HOST.auto_path if tf is None else HOST.auto_path_for(tf.key)
    return db.connect(path, init=False, shared=False)


def _slot(tf: Timeframe) -> dict:
    return state["tfs"][tf.key]


def _train_job(tf: Timeframe) -> dict | None:
    from app.writer import writer_for

    def persist(result, rows):
        def store(conn, result=result, rows=rows):
            db.set_meta(conn, "model", result)
            db.replace_backtest(conn, rows)
        writer_for(tf.db_path).call(store)

    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = conn if _same(tf) else _open_market(tf)
    try:
        return train(conn, tf, shared, persist=persist)
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


def _strategies_job(tf: Timeframe) -> dict:
    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = conn if _same(tf) else _open_market(tf)
    try:
        entries = tf.entries
        rows = db.signal_rows(conn, min(entries), max(entries) + strategies.ENTRY_TOLERANCE)
        ctx = {}
        if rows:
            starts = sorted({r["start_ts"] for r in rows})
            ctx = strategies.window_context(
                starts, db.klines_closes(shared, starts[0] - tf.history_pad(), starts[-1]),
                db.futures_rows(shared, starts[0] - 7200, starts[-1]), tf)
        result = strategies.evaluate(rows, ctx, tf)
        # Просадка фаворита считается по уже собранным price_ticks и совет не меняет.
        if tf.window == dip_rules.WINDOW:
            try:
                result["dips"] = dip_rules.evaluate(conn, tf.window, dip_rules.ACTIVE.get(tf.key))
            except Exception as exc:
                log.warning("просадка фаворита %s: %r", tf.key, exc)
                result["dips"] = None
        result["frozen"] = strategies.score_frozen(rows)
        if tf.key == "1h":
            result["hour"] = strategies.score_hour(rows, result)
        if tf.key == strategies.ETH_CONFIRMED_TF:
            result["confirmed"] = strategies.score_confirmed(rows)
        if tf.key == strategies.SOL_ALERT_TF:
            result["sol_alert"] = strategies.score_sol_alert(rows)
        return {**result, "coverage": db.signal_coverage(conn)}
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


async def refresh_strategies(tf: Timeframe) -> None:
    slot = _slot(tf)
    result = await asyncio.to_thread(_strategies_job, tf)
    slot["strategies"] = result
    collector = slot["collector"]
    best = result.get("best")
    collector.strategy = best if best and best["verified"] else None
    collector.strategy_summary = strategies.summary(result)
    collector.calibration = result.get("calibration") or {}
    collector.calibration_prestart = result.get("calibration_prestart") or {}
    collector.edge_level = result.get("edge_level")
    collector.prefer_market = await asyncio.to_thread(_prefer_market_job, tf)
    if dip_rules.dip_alert(tf.key):
        collector.watch = dip_rules.watch_stub(tf.key)
    elif tf.key == "1h":
        collector.watch = result.get("hour") or strategies.hour_stub()
    elif tf.key == strategies.ETH_CONFIRMED_TF:
        collector.watch = result.get("confirmed") or strategies.confirmed_stub()
    elif tf.key == strategies.SOL_ALERT_TF:
        collector.watch = result.get("sol_alert") or strategies.sol_alert_stub()
    else:
        collector.watch = strategies.alert_strategy(result)
    _log_selection(tf, result)


def _log_selection(tf: Timeframe, result: dict) -> None:
    """Пишет действие отбора в журнал режима и в лог. Повтор без изменений пропускает."""
    conn = _open_auto(tf)
    try:
        event = strategies.selection_event(result, db.selection_last(conn, tf.key), tf.key)
        if not event:
            return
        db.insert_selection(conn, event)
    finally:
        conn.close()
    log.info("отбор %s: %s", tf.key, event["message"])


def _prefer_market_job(tf: Timeframe) -> bool:
    """Живая модель не точнее рынка (Δ accuracy ≤ 0, оба n ≥ 30) — совет без подтверждённой стратегии смотрит на рынок."""
    conn = db.connect(tf.db_path, init=False, shared=False)
    try:
        rows = db.forecast_rows(conn, "forecasts")
    finally:
        conn.close()
    model = hit_rate([(r["p_model"], r["outcome"]) for r in rows])
    market = hit_rate([(r["p_market"], r["outcome"]) for r in rows])
    if (model.get("n") or 0) < 30 or (market.get("n") or 0) < 30:
        return False
    if model.get("rate") is None or market.get("rate") is None:
        return False
    return model["rate"] <= market["rate"]


def _accuracy_from_counts(counts: dict) -> dict:
    """Блок /api/accuracy из агрегата. Форма та же, что у разбора строк в Python."""
    out = {}
    for key in ("system", "fair", "model", "market", "history"):
        out[key] = counts_hit_rate(counts[f"{key}_n"], counts[f"{key}_hits"])
    for key in ("model", "market"):
        n = int(counts[f"{key}_brier_n"] or 0)
        total = counts[f"{key}_brier_sum"]
        out[key]["brier"] = (total / n) if n and total is not None else None
    rows_n = int(counts["rows_n"] or 0)
    out["signals"] = counts_hit_rate(counts["signal_n"], counts["signal_hits"])
    out["signals"]["share"] = (out["signals"]["n"] / rows_n) if rows_n else None
    edge_n = int(counts["edge_n"] or 0)
    edge_sum = counts["edge_sum"]
    out["edge"] = {"n": edge_n, "per_share": (edge_sum / edge_n) if edge_n and edge_sum is not None else None}
    out["vs_market"] = _vs_market(out)
    return out


def _vs_market(block: dict) -> dict | None:
    """Модель минус рынок: accuracy (выше — модель точнее) и Brier (ниже — модель лучше)."""
    model, market = block.get("model") or {}, block.get("market") or {}
    if not model.get("n") or not market.get("n"):
        return None
    acc = None
    if model.get("rate") is not None and market.get("rate") is not None:
        acc = model["rate"] - market["rate"]
    brier = None
    if model.get("brier") is not None and market.get("brier") is not None:
        brier = model["brier"] - market["brier"]
    return {"accuracy": acc, "brier": brier, "n_model": model["n"], "n_market": market["n"],
            "prefer_market": bool((model["n"] or 0) >= 30 and (market["n"] or 0) >= 30
                                  and acc is not None and acc <= 0)}


def _stale_for(live: dict, now: float | None = None) -> int | None:
    """Сколько секунд снимок не обновлялся; None — сборщик ещё не записал updated_at."""
    updated = (live or {}).get("updated_at")
    if not updated:
        return None
    return int((now or time.time()) - updated)


def _with_stale(payload: dict) -> dict:
    age = _stale_for(payload)
    payload["stale"] = age is None or age > STALE_AFTER
    payload["stale_for"] = age
    return payload


async def live_watchdog(http: httpx.AsyncClient) -> None:
    """Раз в минуту: WARNING, если live застыл. Дольше 5 минут — один пинг свечей, без рестарта."""
    while True:
        await asyncio.sleep(WATCHDOG_EVERY)
        now = time.time()
        stuck = []
        worst = 0
        for key, slot in state.get("tfs", {}).items():
            age = _stale_for(slot["collector"].live, now)
            if age is None or age > STALE_AFTER:
                stuck.append(f"{key}={'нет снимка' if age is None else f'{age} с'}")
                if age:
                    worst = max(worst, age)
        if not stuck:
            continue
        log.warning("сборщик не обновляется: %s", ", ".join(stuck))
        if worst <= STALE_PING_AFTER:
            continue
        for cache in state.get("caches") or []:
            try:
                await asyncio.wait_for(cache.get(http), timeout=6)
                log.warning("мягкий пинг свечей после простоя сборщика")
            except Exception as exc:
                log.warning("пинг свечей не удался: %r", exc)


def _context_job(tf: Timeframe) -> dict:
    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = conn if _same(tf) else _open_market(tf)
    try:
        return context.build_tables(conn, shared, tf)
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


def _journal_job(tf: Timeframe) -> int:
    from app.writer import read_connection, writer_for

    def shared_for(conn):
        return conn if _same(tf) else read_connection(HOST.market_for(tf).path)

    def slice_(conn):
        # Несколько пачек за один вызов: ожидание очереди писателя дороже самой пачки.
        shared = shared_for(conn)
        until = time.monotonic() + JOURNAL_SLICE
        n, more = 0, True
        while more and time.monotonic() < until:
            k, more = journal.record_new(conn, shared, tf)
            n += k
        return n, more

    writer = writer_for(tf.db_path)
    written = writer.call(lambda conn: journal.backfill(conn, shared_for(conn), tf))
    # Отрезки отдельными вызовами: между ними писатель пропускает живые тики.
    deadline = time.monotonic() + JOURNAL_BUDGET
    more = True
    while more and time.monotonic() < deadline:
        n, more = writer.call(slice_)
        written += n
    if written:
        last = writer.call(lambda conn: db.get_meta(conn, "journal_live_ts"))
        log.info("журнал %s: новых ставок %d, до ts %s%s", tf.key, written, last,
                 ", догон продолжится" if more else "")
    return written


async def _journal_loop() -> None:
    """Журнал ставок отдельно от круга обслуживания: подбор стратегий под нагрузкой идёт полчаса и дольше."""
    while True:
        for tf in HOST.frames.values():
            try:
                # Своё соединение: запись журнала из пула потоков на соединении сборщика останавливает API.
                await asyncio.get_running_loop().run_in_executor(_DB_POOL, _journal_job, tf)
            except Exception as exc:
                log.warning("журнал ставок %s: %r", tf.key, exc)
        await asyncio.sleep(JOURNAL_EVERY)


def _effectiveness_job() -> dict:
    conns = {key: db.connect(tf.db_path, init=False, shared=False) for key, tf in HOST.frames.items()}
    try:
        return effectiveness.report(conns)
    finally:
        for conn in conns.values():
            conn.close()


def _load_predictor(predictor: Predictor, tf: Timeframe) -> None:
    conn = db.connect(tf.db_path, init=False, shared=False)
    try:
        predictor.load(conn)
    finally:
        conn.close()


async def _choose_symbol(http: httpx.AsyncClient, symbols: tuple[str, ...]) -> str:
    """Первый символ, по которому Binance отдал свечу. Один символ не проверяем: BTC так и остаётся BTCUSDT."""
    if len(symbols) == 1:
        return symbols[0]
    from app.binance import fetch_klines
    start = int(time.time()) - 180
    for symbol in symbols:
        if await fetch_klines(http, start, limit=2, symbol=symbol, attempts=2):
            return symbol
    log.warning("свечи %s не ответили, беру %s", ", ".join(symbols), symbols[0])
    return symbols[0]


async def _startup_asks() -> None:
    """Первый проход по уже записанным прогнозам. Дальше это делает обслуживание."""
    from app.writer import writer_for

    await asyncio.sleep(2)
    loop = asyncio.get_running_loop()
    for tf in HOST.frames.values():
        try:
            writer = writer_for(tf.db_path)
            filled = await loop.run_in_executor(_DB_POOL, writer.call, db.backfill_forecast_side_ask)
            if filled:
                log.info("цена покупки прогноза %s: заполнено %d", tf.key, filled)
        except Exception as exc:
            log.warning("цена покупки прогноза %s: %r", tf.key, exc)


async def _fill_gates(tf: Timeframe) -> int:
    """На момент ставки правила пишется, что тогда было известно. Позже это не переписывается."""
    from app.writer import writer_for

    method, entry, rule_key, _label = strategies.alert_rule_identity(tf)

    def read() -> list[tuple]:
        # Вне цикла событий: на догоне журнала чтение шло больше минуты и останавливало сбор тиков.
        conn = db.connect(tf.db_path, init=False, shared=False)
        market = conn if _same(tf) else db.connect(HOST.market_for(tf).path, init=False, shared=False)
        try:
            pending = db.missing_gate_calls(conn, market, method, entry, rule_key)
            return db.gate_reading_rows(market, pending) if pending else []
        finally:
            conn.close()
            if market is not conn:
                market.close()

    rows = await asyncio.get_running_loop().run_in_executor(_DB_POOL, read)
    if not rows:
        return 0
    writer = writer_for(tf.db_path)

    def write(target, rows=rows):
        return db.insert_gate_readings(target, rows)

    filled = await asyncio.get_running_loop().run_in_executor(_DB_POOL, writer.call, write)
    if filled:
        log.info("ворота %s: %d показаний", tf.key, filled)
    return filled or 0


async def _fill_features(tf: Timeframe) -> int:
    """Старым окнам — снимок ряда на момент прогноза. Уже записанное имя не затирается."""
    from app.writer import writer_for

    def read() -> list:
        # Вне цикла событий, как и чтение ворот.
        conn = db.connect(tf.db_path, init=False, shared=False)
        market = conn if _same(tf) else db.connect(HOST.market_for(tf).path, init=False, shared=False)
        try:
            return db.missing_feature_windows(conn, market)
        finally:
            conn.close()
            if market is not conn:
                market.close()

    pending = await asyncio.get_running_loop().run_in_executor(_DB_POOL, read)
    if not pending:
        return 0
    writer = writer_for(HOST.market_for(tf).path)

    def write(target, pending=pending):
        filled = 0
        for start_ts, as_of in pending:
            filled += db.snapshot_window_features(target, start_ts, as_of)
        return filled

    filled = await asyncio.get_running_loop().run_in_executor(_DB_POOL, writer.call, write)
    if filled:
        log.info("снимок индикаторов %s: %d значений", tf.key, filled)
    return filled or 0


async def _fill_asks(tf: Timeframe, commit) -> int:
    """Старым прогнозам один раз ставится цена покупки из тика. Новые пишет сборщик."""
    conn = db.connect(tf.db_path, init=False, shared=False)
    try:
        return await commit(db.backfill_forecast_side_ask)
    finally:
        conn.close()


async def _external_loop(http: httpx.AsyncClient) -> None:
    """Живые точки CoinGecko, Kalshi и CoinMarketCap. Без ключа CMC этот источник молчит."""
    from app.writer import writer_for

    await asyncio.sleep(20)
    while True:
        opened = []
        try:
            books = []
            loop = asyncio.get_running_loop()
            for market in HOST.markets():
                conn = db.connect(market.path, init=False, shared=False)
                opened.append(conn)
                writer = writer_for(market.path)

                async def commit(fn, writer=writer):
                    return await loop.run_in_executor(_DB_POOL, writer.call, fn)

                books.append((conn, commit, market.symbol, market.path))
            await poll_market_quotes(http, books)
        except Exception as exc:
            log.warning("опрос индикаторов: %r", exc)
        finally:
            for conn in opened:
                conn.close()
        await asyncio.sleep(180)


async def maintenance(clients: dict[str, PolymarketClient], http: httpx.AsyncClient) -> None:
    """Догоняет пропущенные окна, свечи и цены; по 300 окон за проход добирает историю ставок;
    пересчитывает сравнение стратегий. Свечи и фьючерсы — по одному разу на каждую общую базу."""
    from app.writer import writer_for

    def commit_for(path):
        writer = writer_for(path)

        async def commit(fn, writer=writer):
            return await asyncio.get_running_loop().run_in_executor(_DB_POOL, writer.call, fn)

        return commit

    async def price_history(tf: Timeframe) -> None:
        # Не живой клиент и не соединение сборщика: история пишется тем же писателем, что и тик.
        client = clients[tf.key]
        conn = db.connect(tf.db_path, init=False, shared=False)
        commit = commit_for(tf.db_path)
        try:
            now = int(time.time())
            if await backfill_price_history(
                    conn, client, now - RECENT_HISTORY_DAYS * 86400, HISTORY_PER_RUN, commit=commit) == 0:
                await backfill_price_history(conn, client, tf.series_start, HISTORY_PER_RUN, commit=commit)
        finally:
            conn.close()

    async def market_context(tf: Timeframe) -> None:
        _slot(tf)["collector"].context_tables = await asyncio.get_running_loop().run_in_executor(
            _DB_POOL, _context_job, tf)

    async def retrain(tf: Timeframe) -> None:
        predictor = _slot(tf)["predictor"]
        model = predictor.model or {}
        # Нет ключа — модель училась на баре режима. На часе и дне этого мало, учим сразу.
        trained_bar = model.get("indicator_bar", tf.bar)
        if (time.time() - model.get("trained_at", 0) >= RETRAIN_EVERY
                or trained_bar != tf.indicator_seconds):
            result = await asyncio.get_running_loop().run_in_executor(_DB_POOL, _train_job, tf)
            if result:
                predictor.model = result

    while True:
        # Лидер для уведомлений не ждёт догон свечей: это чтение своей базы.
        for tf in HOST.frames.values():
            try:
                await refresh_strategies(tf)
            except Exception as exc:
                log.warning("фоновое обслуживание, шаг «сравнение стратегий %s»: %r", tf.key, exc)

        # Свечи нужны дописанию цены старта. У BTC база одна, у активов — своя на символ.
        seen: list = []
        for tf in HOST.frames.values():
            market = HOST.market_for(tf)
            if market in seen:
                continue
            seen.append(market)
            conn = db.connect(market.path, init=False, shared=False)
            commit = commit_for(market.path)
            try:
                for name, step in (
                    (f"свечи {market.symbol}", lambda m=market, c=conn, commit=commit: backfill_klines(
                        c, http, m.symbol, m.kline_start, commit=commit)),
                    (f"фьючерсы {market.symbol}", lambda m=market, c=conn, commit=commit: backfill_futures(
                        c, http, m.symbol, commit=commit)),
                    (f"контекст {market.symbol}", lambda m=market, c=conn, commit=commit: backfill_binance_context(
                        c, http, m.symbol, m.kline_start, commit=commit)),
                    (f"история CoinGecko {market.symbol}", lambda m=market, c=conn, commit=commit: backfill_coingecko_chart(
                        c, http, m.symbol, commit=commit)),
                ):
                    try:
                        await step()
                    except Exception as exc:
                        log.warning("фоновое обслуживание, шаг «%s»: %r", name, exc)
            finally:
                conn.close()

        for tf in HOST.frames.values():
            client = clients[tf.key]
            read = db.connect(tf.db_path, init=False, shared=False)
            commit = commit_for(tf.db_path)
            shared_path = None if _same(tf) else str(HOST.market_for(tf).path)
            steps = {
                f"тренд и серии {tf.key}": lambda t=tf: market_context(t),
                f"исходы {tf.key}": lambda t=tf, c=read, cl=client, commit=commit: backfill_outcomes(
                    c, cl, parallel=2, tf=t, commit=commit),
                f"цены {tf.key}": lambda t=tf, c=read, commit=commit, path=shared_path: backfill_btc_prices(
                    c, client, t, commit=commit, shared_path=path),
                f"история цен ставок {tf.key}": lambda t=tf: price_history(t),
                f"переобучение {tf.key}": lambda t=tf: retrain(t),
                f"цена покупки прогноза {tf.key}": lambda t=tf, commit=commit: _fill_asks(t, commit),
                f"снимок индикаторов {tf.key}": lambda t=tf: _fill_features(t),
                f"ворота {tf.key}": lambda t=tf: _fill_gates(t),
            }
            try:
                for name, step in steps.items():
                    try:
                        await step()
                    except Exception as exc:
                        log.warning("фоновое обслуживание, шаг «%s»: %r", name, exc)
            finally:
                read.close()
        await asyncio.sleep(MAINTENANCE_EVERY)


def _advice_job(tf: Timeframe) -> dict:
    """Проверка советов «ставить» вне запроса страницы. Один режим за раз, не пул HTTP."""
    conn = db.connect(tf.db_path, init=False, shared=False)
    try:
        return advice_bets(db.fair_ticks(conn))
    finally:
        conn.close()


async def _advice_loop() -> None:
    while True:
        for tf in HOST.frames.values():
            try:
                result = await asyncio.get_running_loop().run_in_executor(_DB_POOL, _advice_job, tf)
                _slot(tf)["advice_bets"] = result
            except Exception as exc:
                log.warning("фоновый подсчёт советов %s: %r", tf.key, exc)
        await asyncio.sleep(MAINTENANCE_EVERY)


async def _effectiveness_loop() -> None:
    """Кэш эффективности отдельно от догона истории и не в пуле страницы."""
    while True:
        try:
            state["effectiveness"] = await asyncio.get_running_loop().run_in_executor(
                _DB_POOL, _effectiveness_job)
        except Exception as exc:
            log.warning("фоновое обслуживание, шаг «эффективность»: %r", exc)
        await asyncio.sleep(MAINTENANCE_EVERY)


async def _copy_loop(client: PolymarketClient) -> None:
    """Переоценка и резолв бумажных и реальных копий."""
    from app.live_copy import all_live_books
    book = CopyBook()
    live_books = all_live_books()
    tick = 0
    while True:
        await asyncio.sleep(60)
        tick += 1
        for live_book in live_books:
            try:
                await asyncio.to_thread(live_book.settle)
                if tick == 1 or tick % 5 == 0:
                    await asyncio.to_thread(live_book.refresh_wallet)
            except Exception:
                log.info("реальное копирование: ошибка обновления статуса счёта %s", live_book.account_id)
        try:
            opens = await asyncio.to_thread(book.open_positions)
            if not opens:
                continue
            try:
                mids = await client.midpoints([row["token_id"] for row in opens if row.get("token_id")])
                await asyncio.to_thread(book.mark, mids or {})
            except Exception:
                log.info("бумажное копирование: midpoint недоступен")
            seen: set[str] = set()
            for row in opens:
                condition = row.get("condition_id") or ""
                if not condition or condition in seen:
                    continue
                seen.add(condition)
                winner = await client.resolved_token(condition)
                if not winner:
                    continue
                for item in opens:
                    if item.get("condition_id") == condition and item.get("status", "open") == "open":
                        await asyncio.to_thread(book.settle, item["token_id"], winner)
        except Exception:
            log.warning("бумажное копирование: переоценка не удалась", exc_info=True)


async def _balance_loop(traders: list[AutoTrader]) -> None:
    """Баланс для шапки, пока включён хотя бы один живой режим. Ставку этот цикл не ставит."""
    while True:
        await asyncio.sleep(30)
        try:
            if any(trader.wants_balance() for trader in traders):
                await asyncio.to_thread(traders[0].exchange.refresh_balance)
        except Exception:
            log.info("баланс автоставок не прочитан")


@asynccontextmanager
async def lifespan(app: FastAPI):
    http = httpx.AsyncClient(timeout=15, trust_env=False)
    markets = HOST.markets()
    for market in markets:
        market.symbol = await _choose_symbol(http, market.symbols)
    # Общая база создаётся здесь. У BTC это polyhistory.sqlite, у актива — его market.sqlite.
    market_conns = {market.path.resolve(): db.connect(market.path, shared=True) for market in markets}
    from app.trading import Exchange
    exchange = Exchange()
    journal_conns: list = []
    traders: list[AutoTrader] = []
    traders_by_tf: dict[str, AutoTrader] = {}
    for path, keys in HOST.journals():
        conn = market_conns.get(path.resolve())
        if conn is None:
            conn = db.connect(path, shared=True, auto_tfs=keys)
            journal_conns.append(conn)
        trader = AutoTrader(conn, exchange, keys, path)
        trader.recover()
        traders.append(trader)
        for key in keys:
            traders_by_tf[key] = trader
    state["trader"] = traders_by_tf.get("5m") or traders[0]
    state["asset_trader"] = next((item for item in traders if item is not state["trader"]), None)
    state["traders"] = traders_by_tf
    feeds = {}
    caches = {}
    for market in markets:
        feeds.setdefault(market.chainlink, ChainlinkFeed(market.chainlink))
        caches.setdefault(market.symbol, BarsCache(market.symbol))
    state["caches"] = list(caches.values())
    tfs: dict[str, dict] = {}
    # Один пул на все режимы. Свой клиент у каждого из 22 сборщиков открывал сотню рукопожатий
    # разом, Gamma и CLOB отвечали ConnectTimeout, и тик занимал минуту.
    # Клиент цен не ходит в Gamma. Пакет цен — одна попытка.
    # Срок 3 с: ответ CLOB с этой машины приходит примерно за 2,5 с, при 2 с цена не успевала ни разу.
    try:
        from app import clob_http
        clob_http.install()
    except Exception:
        pass
    live = PolymarketClient(concurrency=8, timeout=3, attempts=1)
    resolve = PolymarketClient(concurrency=2, timeout=6, attempts=2)
    bg = PolymarketClient(concurrency=2)
    # Текущее окно — одна короткая попытка Gamma. Клиент обслуживания ходит по 30 с пять раз
    # и на это время оставляет страницу без токенов.
    windows = PolymarketClient(concurrency=4, timeout=6, attempts=1)
    shared_clients = (live, resolve, bg, windows)
    clients: dict[str, PolymarketClient] = {}
    tasks = []
    if os.environ.get("POLY_CHAINLINK", "0").strip() == "1":
        tasks = [asyncio.create_task(feed.run()) for feed in feeds.values()]
    tasks.append(asyncio.create_task(_balance_loop(traders)))
    tasks.append(asyncio.create_task(_copy_loop(resolve)))
    from app.live_copy import pause_archived_books
    pause_archived_books()
    from app.momoney import run_loop as momoney_loop
    tasks.append(asyncio.create_task(momoney_loop(resolve)))
    from app.pfair_v2 import run_loop as pfair_loop
    tasks.append(asyncio.create_task(pfair_loop(resolve)))
    # С 23.12.2026 fountaim копируется вместе с wangyou1288 на Счёте 1 (live_copy.sqlite),
    # а кошелёк _2 (ключи _2) закреплён за реальным Deribit IV (barrier_live.sqlite).
    # Архивные live_copy_3 (fountaim) и pfair_live на _2 не торгуют.
    # Кошелёк _3 (ключи _3) закреплён за реальным погодным ансамблем: momoney_live
    # и live copy justdance на нём не запускаются. Книги остаются архивом/дашбордом.
    # Счёт 3 (_3): с 20.12.2026 реальный погодный ансамбль. Своя база weather_live.sqlite.
    from app.weather_live import run_loop as weather_live_loop
    tasks.append(asyncio.create_task(weather_live_loop(resolve)))
    # Счёт 2 (_2): реальный Deribit IV по сигналам бумажного barrier.sqlite.
    # Своя база barrier_live.sqlite, тумблер по умолчанию выключен.
    from app.barrier_live import run_loop as barrier_live_loop
    tasks.append(asyncio.create_task(barrier_live_loop(resolve)))
    # Счёт 4 (_4): реальный Pinnacle CLV по сигналам бумажного pinnacle_clv.sqlite.
    # Своя база pinnacle_live.sqlite, тумблер по умолчанию выключен.
    from app.pinnacle_live import run_loop as pinnacle_live_loop
    tasks.append(asyncio.create_task(pinnacle_live_loop(resolve)))
    # Бумажная ИИ-стратегия по политическим рынкам: своя база ai_paper.sqlite, без ордеров.
    from app.ai_paper import run_loop as ai_paper_loop
    tasks.append(asyncio.create_task(ai_paper_loop(resolve)))
    # Бумажный арбитраж пакетов исходов: своя база bundle_arb.sqlite, без ордеров.
    from app.bundle_arb import run_loop as bundle_arb_loop
    tasks.append(asyncio.create_task(bundle_arb_loop(resolve)))
    # Бумажный фаворит 4h ≥ 0.90 (BTC Up/Down): своя база updown_paper.sqlite, без ордеров.
    from app.updown_paper import run_loop as updown_paper_loop
    tasks.append(asyncio.create_task(updown_paper_loop(resolve)))
    # Контрольная книга «частые ставки»: размах окна ≤ $500 (updown_wide.sqlite), без ордеров.
    from app.updown_paper import run_loop_wide as updown_wide_loop
    tasks.append(asyncio.create_task(updown_wide_loop(resolve)))
    # Бумага по матчевым футбольным рынкам «Will X win on …?» (match_paper.sqlite), без ордеров.
    from app.match_paper import run_loop as match_paper_loop
    tasks.append(asyncio.create_task(match_paper_loop(resolve)))
    # Бумага по событийным рынкам политики: дорогой фаворит 0.90–0.98 (event_paper.sqlite), без ордеров.
    from app.event_paper import run_loop as event_paper_loop
    tasks.append(asyncio.create_task(event_paper_loop(resolve)))

    for tf in HOST.frames.values():
        market = HOST.market_for(tf)
        shared = market_conns[market.path.resolve()]
        conn = shared if _same(tf) else db.connect(tf.db_path)
        predictor = Predictor(tf)
        await asyncio.to_thread(_load_predictor, predictor, tf)
        collector = Collector(
            tf, conn, shared, live, http, predictor, feeds[market.chainlink], resolve,
            caches[market.symbol], traders_by_tf[tf.key], writes_shared=HOST.is_writer(tf),
            window_client=windows)
        tfs[tf.key] = {"conn": conn, "collector": collector, "predictor": predictor,
                       "strategies": None, "clients": shared_clients}
        clients[tf.key] = bg
        tasks += [
            asyncio.create_task(collector.run()),
            asyncio.create_task(collector.run_alerts()),
            asyncio.create_task(collector.run_resolver()),
        ]

    state["tfs"] = tfs
    state["shared"] = market_conns[HOST.auto_path.resolve()]
    first = next(iter(tfs))
    state["collector"] = tfs[first]["collector"]
    state["predictor"] = tfs[first]["predictor"]
    tasks.append(asyncio.create_task(maintenance(clients, http)))
    tasks.append(asyncio.create_task(_dashboard_loop()))
    tasks.append(asyncio.create_task(_journal_loop()))
    tasks.append(asyncio.create_task(_external_loop(http)))
    tasks.append(asyncio.create_task(_startup_asks()))
    tasks.append(asyncio.create_task(_advice_loop()))
    tasks.append(asyncio.create_task(_effectiveness_loop()))
    tasks.append(asyncio.create_task(live_watchdog(http)))
    if HOST.telegram:
        tasks.append(asyncio.create_task(run_telegram()))
    else:
        log.info("активы без телеграма: %s", ", ".join(HOST.frames))
    # ИИ-аналитик в Telegram. По умолчанию работает отдельным процессом на хосте
    # (systemd poly-agent.service), где доступны git/docker/консоль для правок с подтверждением.
    # Внутри сервера включается только явно: AGENT_IN_SERVER=1.
    if os.environ.get("AGENT_IN_SERVER", "").strip() == "1":
        from app.agent_bot import run_agent_bot
        tasks.append(asyncio.create_task(run_agent_bot()))
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for slot in tfs.values():
            if slot["conn"] not in market_conns.values() and slot["conn"] not in journal_conns:
                slot["conn"].close()
        for c in shared_clients:
            await c.close()
        await http.aclose()
        for conn in journal_conns:
            conn.close()
        for conn in market_conns.values():
            conn.close()


def reader(tf: str = Query(_DEFAULT_TF, pattern=_TF_RE)):
    """Своё соединение на запрос: эндпоинты выполняются в пуле потоков, а сборщик пишет из цикла событий."""
    frame = _frame(tf)
    conn = db.connect(frame.db_path, init=False, shared=False)
    try:
        yield conn, frame
    finally:
        conn.close()


app = FastAPI(title="polyhistory", lifespan=lifespan)
if HOST.cors:
    from fastapi.middleware.cors import CORSMiddleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://127.0.0.1:8050", "http://localhost:8050",
                       "http://127.0.0.1:8051", "http://localhost:8051"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.middleware("http")
async def revalidate_static(request: Request, call_next):
    response = await call_next(request)
    if request.url.path in ("/", "/markets", "/overview", "/copy", "/live", "/momoney", "/momoney-live", "/pfair", "/pfair-live", "/pinnacle", "/pinnacle-live", "/weather", "/weather-live", "/weather-min30", "/weather-no30", "/weather-no60", "/weather-no", "/weather-no30h30", "/weather-no50h30s", "/barrier", "/barrier-no40", "/barrier-dip40", "/barrier-live", "/ai-paper", "/bundle", "/updown", "/updown-wide", "/matches", "/events-paper") or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"
    elif request.url.path.startswith("/api/"):
        # Иначе браузер может оставить на экране старый снимок /api/live.
        response.headers["Cache-Control"] = "no-store"
    return response


def _html_page(name: str) -> HTMLResponse:
    html = (STATIC / name).read_text(encoding="utf-8")
    html = html.replace('<html lang="en">', f'<html lang="{LANG}">', 1)
    return HTMLResponse(html)


@app.get("/")
def home() -> HTMLResponse:
    return _html_page("home.html")


@app.get("/api/home")
async def home_state(refresh: bool = False) -> dict:
    from app.home_summary import build_home_summary
    return await asyncio.to_thread(build_home_summary, state, HOST, refresh)


@app.get("/markets")
def index() -> HTMLResponse:
    return _html_page("index.html")


@app.get("/overview")
def overview() -> HTMLResponse:
    return _html_page("overview.html")


@app.get("/copy")
def copy_page() -> HTMLResponse:
    return _html_page("copy.html")


def _copy_secret_ok(request: Request) -> bool:
    import hmac
    secret = (os.environ.get("COPY_SECRET") or "").strip()
    given = request.headers.get("x-copy-secret") or ""
    if not secret or not given:
        return False
    return hmac.compare_digest(given, secret)


@app.get("/api/copy")
async def copy_state() -> dict:
    return await _dashboard_get("copy")


@app.post("/api/copy/commands")
async def copy_commands(request: Request) -> dict:
    if not _copy_secret_ok(request):
        raise HTTPException(status_code=401, detail="секрет копирования не принят")
    body = await request.json()
    commands = body.get("commands") if isinstance(body, dict) else None
    if not isinstance(commands, list):
        raise HTTPException(status_code=400, detail="нужен список commands")
    batch = commands[:200]
    tokens = [str(c.get("tokenId") or c.get("token_id") or "").strip() for c in batch if isinstance(c, dict)]
    quotes = await asyncio.to_thread(fetch_clob_quotes, [t for t in tokens if t])
    results = await asyncio.to_thread(CopyBook().apply, batch, quotes, True)
    live_results: list[dict] = []
    try:
        from app.live_copy import all_live_books
        for live_book in all_live_books():
            try:
                part = await asyncio.to_thread(live_book.apply, batch, quotes)
            except Exception:
                log.exception("live_copy apply failed for account %s", live_book.account_id)
                continue
            live_results.extend(part)
    except Exception:
        log.exception("live_copy apply failed")
    return {"results": results, "liveResults": live_results}


@app.get("/live")
def live_copy_page() -> HTMLResponse:
    return _html_page("live.html")


def _live_account_id(raw: str | None) -> str:
    from app.live_copy import ARCHIVED_LIVE_ACCOUNTS, live_accounts
    key = str(raw or "1").strip() or "1"
    if key in live_accounts() or key in ARCHIVED_LIVE_ACCOUNTS:
        return key
    return "1"


@app.get("/api/live-copy")
def live_copy_state(account: str = "1") -> dict:
    from app.live_copy import book_for
    return book_for(_live_account_id(account)).summary()


@app.post("/api/live-copy/toggle")
async def live_copy_toggle(request: Request, account: str = "1") -> dict:
    from app.live_copy import book_for
    body = await request.json()
    enabled = bool(body.get("enabled")) if isinstance(body, dict) else False
    if isinstance(body, dict) and body.get("account"):
        account = str(body.get("account"))
    return await asyncio.to_thread(book_for(_live_account_id(account)).set_enabled, enabled)


@app.post("/api/live-copy/refresh")
async def live_copy_refresh(account: str = "1") -> dict:
    from app.live_copy import book_for
    book = book_for(_live_account_id(account))
    info = await asyncio.to_thread(book.refresh_wallet)
    await asyncio.to_thread(book.settle)
    return {"wallet": info, "state": await asyncio.to_thread(book.summary)}


@app.get("/momoney")
def momoney_page() -> HTMLResponse:
    return _html_page("momoney.html")


# Сводки считаются в фоне. Запрос страницы отдаёт уже готовый снимок и не ждёт
# очередь потоков, в которой сидят циклы mo-money и копирования.
_DASHBOARD_TTL = {
    "momoney": 5.0,
    "pfair": 5.0,
    "copy": 5.0,
    "barrier": 15.0,
    "barrier-no40": 15.0,
    "barrier-dip40": 15.0,
    "weather": 15.0,
    "weather-min30": 15.0,
    "weather-no30": 15.0,
    "weather-no60": 15.0,
    "weather-no": 15.0,
    "weather-no30h30": 15.0,
    "weather-no50h30s": 15.0,
    "pinnacle": 15.0,
    "ai-paper": 15.0,
    "bundle": 15.0,
    "updown": 15.0,
    "updown-wide": 15.0,
    "matches": 15.0,
    "events-paper": 15.0,
}
_dashboard_cache: dict[str, tuple[float, dict]] = {}
_dashboard_locks: dict[str, asyncio.Lock] = {}


def _dashboard_compute(name: str) -> dict:
    if name == "momoney":
        from app.momoney import MoMoneyBook
        return MoMoneyBook().summary()
    if name == "barrier":
        from app.barrier_engine import dashboard_summary
        return dashboard_summary()
    if name == "barrier-no40":
        from app.barrier_engine import dashboard_summary_no40
        return dashboard_summary_no40()
    if name == "barrier-dip40":
        from app.barrier_engine import dashboard_summary_dip40
        return dashboard_summary_dip40()
    if name == "weather":
        from app.weather_engine import dashboard_summary
        return dashboard_summary()
    if name == "weather-min30":
        from app.weather_engine import dashboard_summary_min30
        return dashboard_summary_min30()
    if name == "weather-no30":
        from app.weather_engine import dashboard_summary_no30
        return dashboard_summary_no30()
    if name == "weather-no60":
        from app.weather_engine import dashboard_summary_no60
        return dashboard_summary_no60()
    if name == "weather-no":
        from app.weather_engine import dashboard_summary_no
        return dashboard_summary_no()
    if name == "weather-no30h30":
        from app.weather_engine import dashboard_summary_no30h30
        return dashboard_summary_no30h30()
    if name == "weather-no50h30s":
        from app.weather_engine import dashboard_summary_no50h30s
        return dashboard_summary_no50h30s()
    if name == "pinnacle":
        from app.pinnacle_clv import dashboard_summary
        return dashboard_summary()
    if name == "pfair":
        from app.pfair_v2 import PFairV2Book
        return PFairV2Book().summary()
    if name == "copy":
        return CopyBook().summary()
    if name == "ai-paper":
        from app.ai_paper import dashboard_summary
        return dashboard_summary()
    if name == "bundle":
        from app.bundle_arb import dashboard_summary
        return dashboard_summary()
    if name == "updown":
        from app.updown_paper import dashboard_summary
        return dashboard_summary()
    if name == "updown-wide":
        from app.updown_paper import dashboard_summary_wide
        return dashboard_summary_wide()
    if name == "matches":
        from app.match_paper import dashboard_summary
        return dashboard_summary()
    if name == "events-paper":
        from app.event_paper import dashboard_summary
        return dashboard_summary()
    raise KeyError(name)


async def _dashboard_refresh(name: str) -> None:
    lock = _dashboard_locks.setdefault(name, asyncio.Lock())
    cached = _dashboard_cache.get(name)
    if lock.locked() and cached is not None:
        return
    async with lock:
        cached = _dashboard_cache.get(name)
        if cached is not None and time.time() - cached[0] < _DASHBOARD_TTL[name]:
            return
        try:
            data = await asyncio.to_thread(_dashboard_compute, name)
            _dashboard_cache[name] = (time.time(), data)
        except Exception:
            log.warning("сводка %s не обновлена", name, exc_info=True)


async def _dashboard_loop() -> None:
    await asyncio.sleep(1)
    while True:
        now = time.time()
        for name, ttl in _DASHBOARD_TTL.items():
            cached = _dashboard_cache.get(name)
            if cached is None or now - cached[0] >= ttl:
                await _dashboard_refresh(name)
        await asyncio.sleep(1)


def _dashboard_view(name: str) -> dict | None:
    cached = _dashboard_cache.get(name)
    return None if cached is None else cached[1]


async def _dashboard_get(name: str) -> dict:
    cached = _dashboard_view(name)
    if cached is not None:
        return cached
    asyncio.create_task(_dashboard_refresh(name))
    return {"pending": True}


@app.get("/api/momoney")
async def momoney_state() -> dict:
    return await _dashboard_get("momoney")


@app.get("/pinnacle")
def pinnacle_page() -> HTMLResponse:
    return _html_page("pinnacle.html")


@app.get("/api/pinnacle")
async def pinnacle_state() -> dict:
    return await _dashboard_get("pinnacle")


@app.get("/pinnacle-live")
def pinnacle_live_page() -> HTMLResponse:
    return _html_page("pinnacle_live.html")


@app.get("/api/pinnacle-live")
async def pinnacle_live_state() -> dict:
    from app.pinnacle_live import PinnacleLiveBook
    return await asyncio.to_thread(PinnacleLiveBook().summary)


@app.post("/api/pinnacle-live/toggle")
async def pinnacle_live_toggle(request: Request) -> dict:
    from app.pinnacle_live import PinnacleLiveBook
    body = await request.json()
    enabled = bool(body.get("enabled")) if isinstance(body, dict) else False
    return await asyncio.to_thread(PinnacleLiveBook().set_enabled, enabled)


@app.post("/api/pinnacle-live/refresh")
async def pinnacle_live_refresh() -> dict:
    from app.pinnacle_live import PinnacleLiveBook, SNAPSHOT_STALE_SEC, load_latest_snapshot_rows
    book = PinnacleLiveBook()
    info = await asyncio.to_thread(book.refresh_wallet)
    await asyncio.to_thread(book.reconcile_orders)
    ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
    book.note_snapshot(ts)
    if ts is not None and time.time() - ts <= SNAPSHOT_STALE_SEC:
        await asyncio.to_thread(book.apply_snapshot_cycle, rows, time.time(), ts)
    return {"wallet": info, "state": await asyncio.to_thread(book.summary)}


@app.get("/weather")
def weather_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather")
async def weather_state() -> dict:
    return await _dashboard_get("weather")


@app.get("/weather-min30")
def weather_min30_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-min30")
async def weather_min30_state() -> dict:
    return await _dashboard_get("weather-min30")


@app.get("/weather-no30")
def weather_no30_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-no30")
async def weather_no30_state() -> dict:
    return await _dashboard_get("weather-no30")


@app.get("/weather-no60")
def weather_no60_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-no60")
async def weather_no60_state() -> dict:
    return await _dashboard_get("weather-no60")


@app.get("/weather-no")
def weather_no_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-no")
async def weather_no_state() -> dict:
    return await _dashboard_get("weather-no")


@app.get("/weather-no30h30")
def weather_no30h30_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-no30h30")
async def weather_no30h30_state() -> dict:
    return await _dashboard_get("weather-no30h30")


@app.get("/weather-no50h30s")
def weather_no50h30s_page() -> HTMLResponse:
    return _html_page("weather.html")


@app.get("/api/weather-no50h30s")
async def weather_no50h30s_state() -> dict:
    return await _dashboard_get("weather-no50h30s")


@app.get("/weather-live")
def weather_live_page() -> HTMLResponse:
    return _html_page("weather_live.html")


@app.get("/api/weather-live")
async def weather_live_state() -> dict:
    from app.weather_live import get_book
    return await asyncio.to_thread(get_book().summary)


@app.post("/api/weather-live/toggle")
async def weather_live_toggle(request: Request) -> dict:
    from app.weather_live import get_book
    body = await request.json()
    enabled = bool(body.get("enabled")) if isinstance(body, dict) else False
    return await asyncio.to_thread(get_book().set_enabled, enabled)


@app.post("/api/weather-live/cancel-all")
async def weather_live_cancel_all() -> dict:
    from app.weather_live import get_book
    book = get_book()
    cancelled = await asyncio.to_thread(book.cancel_all_open_orders, "ручная отмена из дашборда")
    return {"cancelled": cancelled, "state": await asyncio.to_thread(book.summary)}


@app.post("/api/weather-live/refresh")
async def weather_live_refresh() -> dict:
    from app.weather_live import SNAPSHOT_STALE_SEC, get_book, load_latest_snapshot_rows
    book = get_book()
    book.reset_stop_pauses()
    await asyncio.to_thread(book.sync_budget)
    await asyncio.to_thread(book.sync_orders_and_fills)
    info = await asyncio.to_thread(book.refresh_wallet)
    ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
    book.note_snapshot(ts)
    now = time.time()
    if ts is None or now - ts > SNAPSHOT_STALE_SEC:
        await asyncio.to_thread(book.enter_risk_mode, None if ts is None else now - ts)
        await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, True)
    else:
        await asyncio.to_thread(book.apply_snapshot_cycle, rows, now)
    return {"wallet": info, "state": await asyncio.to_thread(book.summary)}


@app.get("/barrier")
def barrier_page() -> HTMLResponse:
    return _html_page("barrier.html")


@app.get("/api/barrier")
async def barrier_state() -> dict:
    return await _dashboard_get("barrier")


@app.get("/barrier-no40")
def barrier_no40_page() -> HTMLResponse:
    return _html_page("barrier.html")


@app.get("/api/barrier-no40")
async def barrier_no40_state() -> dict:
    return await _dashboard_get("barrier-no40")


@app.get("/barrier-dip40")
def barrier_dip40_page() -> HTMLResponse:
    return _html_page("barrier.html")


@app.get("/api/barrier-dip40")
async def barrier_dip40_state() -> dict:
    return await _dashboard_get("barrier-dip40")


@app.get("/barrier-live")
def barrier_live_page() -> HTMLResponse:
    return _html_page("barrier_live.html")


@app.get("/api/barrier-live")
async def barrier_live_state() -> dict:
    from app.barrier_live import get_book
    return await asyncio.to_thread(get_book().summary)


@app.post("/api/barrier-live/toggle")
async def barrier_live_toggle(request: Request) -> dict:
    from app.barrier_live import get_book
    body = await request.json()
    enabled = bool(body.get("enabled")) if isinstance(body, dict) else False
    return await asyncio.to_thread(get_book().set_enabled, enabled)


@app.post("/api/barrier-live/cancel-all")
async def barrier_live_cancel_all() -> dict:
    from app.barrier_live import get_book
    book = get_book()
    cancelled = await asyncio.to_thread(book.cancel_all_open_orders, "ручная отмена из дашборда")
    return {"cancelled": cancelled, "state": await asyncio.to_thread(book.summary)}


@app.post("/api/barrier-live/refresh")
async def barrier_live_refresh() -> dict:
    from app.barrier_live import SNAPSHOT_STALE_SEC, get_book, load_latest_snapshot_rows
    book = get_book()
    await asyncio.to_thread(book.sync_budget)
    await asyncio.to_thread(book.sync_orders_and_fills)
    info = await asyncio.to_thread(book.refresh_wallet)
    ts, rows = await asyncio.to_thread(load_latest_snapshot_rows, book.source_path)
    book.note_snapshot(ts)
    now = time.time()
    if ts is None or now - ts > SNAPSHOT_STALE_SEC:
        await asyncio.to_thread(book.enter_risk_mode, None if ts is None else now - ts)
        await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, ts)
    else:
        await asyncio.to_thread(book.apply_snapshot_cycle, rows, now, ts)
    return {"wallet": info, "state": await asyncio.to_thread(book.summary)}


@app.get("/ai-paper")
def ai_paper_page() -> HTMLResponse:
    return _html_page("ai_paper.html")


@app.get("/api/ai-paper")
async def ai_paper_state() -> dict:
    return await _dashboard_get("ai-paper")


@app.get("/bundle")
def bundle_page() -> HTMLResponse:
    return _html_page("bundle.html")


@app.get("/api/bundle")
async def bundle_state() -> dict:
    return await _dashboard_get("bundle")


@app.get("/updown")
def updown_page() -> HTMLResponse:
    return _html_page("updown.html")


@app.get("/api/updown")
async def updown_state() -> dict:
    return await _dashboard_get("updown")


@app.get("/updown-wide")
def updown_wide_page() -> HTMLResponse:
    return _html_page("updown.html")


@app.get("/api/updown-wide")
async def updown_wide_state() -> dict:
    return await _dashboard_get("updown-wide")


@app.get("/matches")
def matches_page() -> HTMLResponse:
    return _html_page("matches.html")


@app.get("/api/matches")
async def matches_state() -> dict:
    return await _dashboard_get("matches")


@app.get("/events-paper")
def events_paper_page() -> HTMLResponse:
    return _html_page("events.html")


@app.get("/api/events-paper")
async def events_paper_state() -> dict:
    return await _dashboard_get("events-paper")


@app.get("/pfair")
def pfair_page() -> HTMLResponse:
    return _html_page("pfair.html")


@app.get("/api/pfair")
async def pfair_state() -> dict:
    return await _dashboard_get("pfair")


@app.get("/pfair-live")
def pfair_live_page() -> HTMLResponse:
    return _html_page("pfair_live.html")


@app.get("/api/pfair-live")
async def pfair_live_state() -> dict:
    from app.pfair_live import PFairLiveBook
    return await asyncio.to_thread(PFairLiveBook(archive=True).summary)


@app.post("/api/pfair-live/toggle")
@app.post("/api/pfair-live/cancel-all")
@app.post("/api/pfair-live/refresh")
@app.post("/api/momoney-live/toggle")
@app.post("/api/momoney-live/cancel-all")
@app.post("/api/momoney-live/refresh")
async def archived_maker_action() -> None:
    # Старые вкладки не должны обращаться к кошелькам копирования и погоды.
    raise HTTPException(status_code=409, detail="Архив мейкера доступен только для чтения")


@app.get("/momoney-live")
def momoney_live_page() -> HTMLResponse:
    return _html_page("momoney_live.html")


@app.get("/api/momoney-live")
async def momoney_live_state() -> dict:
    from app.momoney_live import MoMoneyLiveBook
    return await asyncio.to_thread(MoMoneyLiveBook(archive=True).summary)




def _forecast_brief(conn) -> dict:
    """Точность и уверенность системы по всем записанным прогнозам одного режима.

    Один проход SQL, та же выборка, что hit_rate по p_system: пустой прогноз не подменяется
    моделью, ровно 50% не считается. Доходность — только по цене покупки side_ask.
    Окно без неё в roi не входит. Серединой стакана цену не подменяем.
    """
    row = conn.execute(
        """WITH scored AS (
               SELECT (p_system > 0.5) = (outcome = 'up') AS hit,
                      side_ask AS px,
                      CASE WHEN p_system >= 0.5 THEN p_system ELSE 1.0 - p_system END AS conf
               FROM forecasts
               WHERE outcome IN ('up', 'down')
                 AND p_system IS NOT NULL AND p_system != 0.5
           )
           SELECT COUNT(*) AS n,
                  SUM(hit) AS hits,
                  SUM(conf >= ?) AS confident,
                  AVG(conf) AS confidence,
                  SUM(CASE WHEN px > 0 AND px < 1 THEN
                        CASE WHEN hit THEN 1.0 / px - 1 ELSE -1.0 END END) AS pnl,
                  SUM(px > 0 AND px < 1) AS priced
           FROM scored""",
        (db.SIGNAL_LEVEL,),
    ).fetchone()
    n = int(row["n"] or 0)
    priced = int(row["priced"] or 0)
    pnl = row["pnl"] if priced else None
    return {
        "n": n,
        "accuracy": (row["hits"] / n) if n else None,
        "confident_share": (row["confident"] / n) if n else None,
        "confidence": row["confidence"],
        "pnl": pnl,
        "roi": (pnl / priced) if priced else None,
        "priced": priced,
    }


def _leader_brief(conn, tf_key: str) -> dict:
    """Последний лидер подбора. Подтверждён только если проверка уже пройдена."""
    row = db.selection_last(conn, tf_key)
    if not row or not row.get("label"):
        return {"label": None, "verified": False}
    shown = strategies.present_selection(row)
    return {
        "label": shown.get("label"),
        "verified": bool(row.get("verified")),
        "train_n": row.get("train_n") or 0,
        "train_roi": row.get("train_roi"),
        "train_lo": row.get("train_lo"),
        "test_n": row.get("test_n") or 0,
        "test_roi": row.get("test_roi"),
        "test_lo": row.get("test_lo"),
        "windows": row.get("windows") or 0,
        "split_at": row.get("split_at"),
    }


def _names(tf: Timeframe) -> tuple[str, str, str]:
    if "-" in tf.key:
        asset, frame = tf.key.split("-", 1)
        from app.i18n import asset_title, frame_title
        return asset_title(asset), frame, frame_title(frame)
    return "BTC", tf.key, market_label(tf)


def _auto_book(conn) -> tuple[bool, dict]:
    """Общий запуск и настройки режимов. Без лестницы ставок: сводке хватает флагов."""
    cfg = db.auto_config_map(conn)
    master = cfg.get("master") or {}
    return bool(master.get("running")), cfg


def _auto_brief(cfg: dict | None, running: bool, watch_verified: bool) -> dict:
    """Включены ли автоставки режима и доходит ли это до ордера."""
    row = cfg or {}
    enabled = bool(row.get("enabled"))
    mode = row.get("mode") or "paper"
    verified_only = bool(row.get("verified_only"))
    if not enabled:
        state = "off"
    elif not running:
        state = "stopped"
    elif verified_only and not watch_verified:
        state = "waiting"
    elif mode == "live":
        state = "live"
    else:
        state = "paper"
    return {
        "enabled": enabled,
        "mode": mode,
        "running": running,
        "verified_only": verified_only,
        "state": state,
    }


def _counts(block: dict | None) -> tuple[int, float | None, float | None]:
    """n, ROI и нижняя граница из статистики ставки. Пустой блок — нули, не цифры другого правила."""
    block = block or {}
    lo = block.get("roi_lo")
    if lo is None:
        lo = block.get("lo")
    return block.get("n") or 0, block.get("roi"), lo


def _dip_watch_stats(tf_key: str) -> tuple[dict, dict]:
    """Подбор и проверка того правила просадки, которое шлёт сигнал. Лидер отбора сюда не подставляется."""
    slot = (state.get("tfs") or {}).get(tf_key) or {}
    dips = (slot.get("strategies") or {}).get("dips") or {}
    row = None
    if tf_key in dip_rules.TOUCH:
        row = next((item for item in dips.get("rules") or [] if item.get("key") == "touch-5c"), None)
    elif tf_key in dip_rules.ACTIVE:
        row = dips.get("active")
    if not row:
        return {}, {}
    return row.get("train") or {}, row.get("test") or {}


def _board_row(tf: Timeframe, selection, watch: dict | None, auto_cfg: dict | None, running: bool) -> dict:
    asset, frame, frame_label = _names(tf)
    conn = db.connect(tf.db_path, init=False, shared=False)
    try:
        accuracy = _forecast_brief(conn)
    finally:
        conn.close()
    leader = _leader_brief(selection, tf.key)
    live = db.live_settled_brief(selection, tf.key)
    watch = watch or {}
    verified = bool(watch.get("verified"))
    train_n, train_roi, train_lo = _counts(watch.get("train"))
    test_n, test_roi, test_lo = _counts(watch.get("test"))
    return {
        "key": tf.key,
        "asset": asset,
        "frame": frame,
        "frame_label": frame_label,
        "accuracy": accuracy,
        "live": live,
        "leader": leader,
        "auto": _auto_brief(auto_cfg, running, verified),
        "watch": {
            "label": watch.get("label"),
            "entry": watch.get("entry"),
            "verified": verified,
            "train_n": train_n,
            "train_roi": train_roi,
            "train_lo": train_lo,
            "test_n": test_n,
            "test_roi": test_roi,
            "test_lo": test_lo,
        },
    }


def _board_payload() -> dict:
    """Сводка по тикерам и интервалам. Лидер подбора не становится рабочим из-за плюса на проверке."""
    rows = []
    for path, keys in HOST.journals():
        selection = db.connect(path, init=False, shared=False)
        try:
            running, cfg = _auto_book(selection)
            for key in keys:
                tf = HOST.frames[key]
                watch = None
                slot = state.get("tfs", {}).get(tf.key)
                if dip_rules.dip_alert(tf.key):
                    watch = dict(dip_rules.watch_stub(tf.key))
                    train, test = _dip_watch_stats(tf.key)
                    if train:
                        watch["train"] = train
                    if test:
                        watch["test"] = test
                elif slot:
                    watch = (slot["collector"].watch or {})
                    watch = strategies.watch_summary(watch) or watch
                rows.append(_board_row(tf, selection, watch, cfg.get(tf.key), running))
        finally:
            selection.close()
    return {"rows": rows, "assets_note": None}


@app.get("/api/board")
async def board() -> dict:
    return await asyncio.to_thread(_board_payload)


_indicator_lock = threading.Lock()
_indicator_cache: dict[str, tuple[float, dict]] = {}


def _indicator_build() -> dict:
    """Один проход по режимам. Карта признаков общей базы читается один раз на файл."""
    rows = []
    features: dict[str, dict] = {}
    for tf in HOST.frames.values():
        conn = db.connect(tf.db_path, init=False, shared=False)
        market_path = HOST.market_for(tf).path.resolve()
        same = market_path == tf.db_path.resolve()
        market = conn if same else db.connect(market_path, init=False, shared=False)
        try:
            key = str(market_path)
            if key not in features:
                features[key] = db.window_feature_map(market)
            report = indicator_report.evaluate(db.forecast_indicator_rows(conn), features[key])
            method, entry, rule_key, gate_label = strategies.alert_rule_identity(tf)
            gates = indicator_report.evaluate_gates(
                db.alert_rule_calls(conn, method, entry, rule_key), db.gate_reading_map(conn))
        finally:
            conn.close()
            if market is not conn:
                market.close()
        asset, frame, frame_label = _names(tf)
        rows.append({
            "key": tf.key, "asset": asset, "frame": frame, "frame_label": frame_label,
            "indicators": report,
            "gates": gates,
            "gate_rule": gate_label,
        })
    return {"rows": rows}


def _indicator_payload() -> dict:
    """Покрытие и проверка ряда по каждому режиму. Ордер отсюда не меняется.

    Пока проход читает базы, повторный опрос получает уже готовый ответ и второй
    проход не начинает. Иначе каждая минута страницы открывает свой обход всех
    режимов и отбирает процессор у подбора стратегий.
    """
    now = time.time()
    hit = _indicator_cache.get("all")
    if hit and now - hit[0] < 60:
        return hit[1]
    if not _indicator_lock.acquire(blocking=False):
        if hit:
            return hit[1]
        with _indicator_lock:
            hit = _indicator_cache.get("all")
            if hit:
                return hit[1]
            payload = _indicator_build()
            _indicator_cache["all"] = (time.time(), payload)
            return payload
    try:
        hit = _indicator_cache.get("all")
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        payload = _indicator_build()
        _indicator_cache["all"] = (time.time(), payload)
        return payload
    finally:
        _indicator_lock.release()


@app.get("/api/indicators")
async def indicators() -> dict:
    return await asyncio.to_thread(_indicator_payload)


@app.get("/api/timeframes")
def timeframes() -> list[dict]:
    return [tf.info() for tf in HOST.frames.values()]


@app.get("/api/watch")
def watch_all() -> dict:
    """Статус отслеживаемой стратегии по каждому режиму — для переключателей уведомлений."""
    out = {}
    for tf in HOST.frames.values():
        collector = _slot(tf)["collector"]
        age = _stale_for(collector.live)
        skip = collector.alert_skip
        fresh = skip if skip and time.time() - skip["at"] < 2 * tf.window else None
        out[tf.key] = {
            **(strategies.watch_summary(collector.watch) or strategies.watch_summary(strategies.frozen_stub())),
            "window": tf.window, "label_tf": market_label(tf),
            "stale": age is None or age > STALE_AFTER, "stale_for": age,
            "skip": fresh["reason"] if fresh else None,
        }
    return out


_summary_cache: dict[str, tuple[float, dict]] = {}


def _cached_summary(conn, shared, key: str) -> dict:
    """Полный проход по окнам и свечам на каждый опрос экрана занимал поток, пока база была занята."""
    now = time.time()
    hit = _summary_cache.get(key)
    if hit and now - hit[0] < 30:
        return hit[1]
    data = db.summary(conn, shared)
    _summary_cache[key] = (now, data)
    return data


@app.get("/api/live")
def live(dep=Depends(reader)) -> dict:
    conn, tf = dep
    slot = _slot(tf)
    # Своё соединение: state["shared"] — это соединение сборщика 5m, а синхронный
    # эндпоинт выполняется в пуле потоков. Совместный доступ роняет запись сборщика.
    shared = conn if _same(tf) else _open_market(tf)
    try:
        payload = {**slot["collector"].live, "summary": _cached_summary(conn, shared, tf.key),
                   "tf": tf.info()}
    finally:
        if shared is not conn:
            shared.close()
    return _with_stale(payload)


@app.get("/api/forecast")
def forecast(tf: str = Query(_DEFAULT_TF, pattern=_TF_RE)) -> dict:
    frame = _frame(tf)
    slot = _slot(frame)
    live = slot["collector"].live
    model = slot["predictor"].model or {}
    return {
        "tf": frame.key,
        "current": (live.get("current") or {}).get("forecast"),
        "next": (live.get("next") or {}).get("forecast"),
        "model_trained_at": model.get("trained_at"),
        "evaluation": model.get("evaluation"),
    }


@app.get("/api/windows")
def windows(limit: int = Query(50, ge=1, le=500), before: int | None = None,
            dep=Depends(reader)) -> list[dict]:
    conn, _ = dep
    return db.recent_windows(conn, limit, before)


@app.get("/api/aggregates")
def aggregates(bucket: str = Query("day", pattern="^(day|week|month)$"),
               limit: int = Query(60, ge=1, le=400), dep=Depends(reader)) -> list[dict]:
    conn, _ = dep
    return db.aggregates(conn, bucket, limit)


@app.get("/api/windows/{slug}/ticks")
def window_ticks(slug: str, dep=Depends(reader)) -> dict:
    conn, _ = dep
    window = db.get_window_by_slug(conn, slug)
    if not window:
        raise HTTPException(404, tr("window not found"))
    return {"window": window, "ticks": db.window_ticks(conn, window["start_ts"])}


@app.get("/api/winner-min")
def winner_min(days: int = Query(30, ge=1, le=400), dep=Depends(reader)) -> list[dict]:
    conn, _ = dep
    return db.winner_min_histogram(conn, int(time.time()) - days * 86400)


@app.get("/api/patterns")
def patterns(tf: str = Query(_DEFAULT_TF, pattern=_TF_RE)) -> dict:
    tables = _slot(_frame(tf))["predictor"].tables or {}
    return {k: tables.get(k) for k in ("overall", "hour", "dow", "streak")}


@app.get("/api/calibration")
def calibration(dep=Depends(reader)) -> dict:
    conn, tf = dep
    rows = conn.execute(
        """SELECT p_market, p_history, p_model, outcome = 'up' AS y FROM forecasts
           WHERE outcome IN ('up', 'down')"""
    ).fetchall()

    def score(key: str) -> dict:
        pairs = [(r[key], r["y"]) for r in rows if r[key] is not None]
        if not pairs:
            return {"n": 0, "brier": None}
        return {"n": len(pairs), "brier": sum((p - y) ** 2 for p, y in pairs) / len(pairs)}

    model = _slot(tf)["predictor"].model or {}
    return {
        "tf": tf.key,
        "test_days": tf.test_days,
        "second_checkpoint": tf.checkpoints[1],
        "backtest": model.get("evaluation"),
        "trained_at": model.get("trained_at"),
        "live": {"market": score("p_market"), "history": score("p_history"), "model": score("p_model")},
    }


_EMPTY_ADVICE = {"windows": 0, "n": 0, "wins": 0, "per_share": None, "total": 0}


@app.get("/api/accuracy")
def accuracy(dep=Depends(reader)) -> dict:
    """Доля угаданных исходов: прогноз системы (модель + рынок), отдельно — уверенные сигналы,
    и для сравнения модель, рынок и история.

    Счётчики — один проход SQL. Проверка советов «ставить» берётся из фонового кэша:
    полный журнал тиков в этом запросе страницу и тик сборщика останавливал.
    """
    conn, tf = dep
    now = int(time.time())
    model = _slot(tf)["predictor"].model or {}
    return {
        "tf": tf.key,
        "test_days": tf.test_days,
        "signal_level": db.SIGNAL_LEVEL,
        "edge_level": (_slot(tf).get("strategies") or {}).get("edge_level"),
        "system_evaluation": (model.get("system") or {}).get("evaluation"),
        "live": _accuracy_from_counts(db.accuracy_counts(conn, "forecasts")),
        "live_24h": _accuracy_from_counts(db.accuracy_counts(conn, "forecasts", now - 86400)),
        "backtest": _accuracy_from_counts(db.accuracy_counts(conn, "backtest_predictions")),
        "backtest_from": (model.get("evaluation") or {}).get("test_from"),
        "trained_at": model.get("trained_at"),
        "advice_bets": _slot(tf).get("advice_bets") or _EMPTY_ADVICE,
    }


def _trader_for(tf: str | None) -> AutoTrader:
    """Журнал режима. Без режима — журнал BTC, им пользуется телеграм."""
    if tf:
        found = state.get("traders", {}).get(tf)
        if found is None:
            raise HTTPException(400, tr("unknown market"))
        return found
    return state["trader"]


def _unique_traders() -> list[AutoTrader]:
    """Журналы без повторов: BTC и остальные монеты — разные файлы, один процесс."""
    seen: list[AutoTrader] = []
    for trader in state.get("traders", {}).values():
        if trader not in seen:
            seen.append(trader)
    if not seen and state.get("trader"):
        seen.append(state["trader"])
    return seen


def _master_flags() -> dict:
    flags = [trader.master_running() for trader in _unique_traders()]
    return {"all": bool(flags) and all(flags), "any": any(flags)}


def _autotrade_view(tf: str | None = None) -> dict:
    data = _trader_for(tf).snapshot()
    for key, block in data["timeframes"].items():
        watch = (_slot(HOST.frames[key])["collector"].watch or {})
        block["strategy_label"] = watch.get("label")
        block["strategy_verified"] = bool(watch.get("verified"))
    data["masters"] = _master_flags()
    return data


@app.get("/api/autotrade")
async def autotrade_status(tf: str | None = Query(None, pattern=_TF_RE)) -> dict:
    """Состояние автоставок журнала этого режима. Торговлю само по себе не включает."""
    return await asyncio.to_thread(_autotrade_view, tf)


@app.get("/api/autotrade/bets")
async def autotrade_bets(tf: str = Query("all", pattern=_TF_ALL_RE),
                         limit: int = Query(80, ge=1, le=500)) -> dict:
    book = None if tf == "all" else tf
    rows = _trader_for(book).bets(None if tf == "all" else tf, limit)
    return {"tf": tf, "rows": rows}


@app.get("/api/autotrade/events")
async def autotrade_events(limit: int = Query(40, ge=1, le=200),
                           since: int = Query(0, ge=0)) -> dict:
    return {"events": state["trader"].events(limit, since or None)}


@app.post("/api/autotrade/keys/test")
async def autotrade_keys_test() -> dict:
    """Перечитывает .env и проверяет вход на Polymarket. Ордер не ставит."""
    _load_env(override=True)
    return await asyncio.to_thread(state["trader"].exchange.probe)


@app.post("/api/autotrade/day/reset")
async def autotrade_reset_day(body: dict = Body(...)) -> dict:
    """Сбрасывает накопленный дневной результат режима. Лимит в долларах не меняет."""
    tf = body.get("tf") if isinstance(body.get("tf"), str) else None
    try:
        _trader_for(tf).reset_daily(body.get("tf"))
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return _autotrade_view(tf)


@app.post("/api/autotrade")
async def autotrade_update(body: dict = Body(...)) -> dict:
    """Настройки одного режима. everywhere включает или выключает BTC и остальные монеты вместе."""
    tf = body.get("tf") if isinstance(body.get("tf"), str) else None
    everywhere = body.get("everywhere") is True
    try:
        if everywhere and "running" in body:
            for trader in _unique_traders():
                trader.apply_update({"running": body["running"]})
            rest = {key: value for key, value in body.items() if key not in ("running", "everywhere")}
            if any(key != "tf" for key in rest):
                _trader_for(tf).apply_update(rest)
        else:
            cleaned = {key: value for key, value in body.items() if key != "everywhere"}
            _trader_for(tf).apply_update(cleaned)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return _autotrade_view(tf)


@app.get("/api/alerts")
async def alerts(request: Request, tf: str = Query("all", pattern=_TF_ALL_RE)) -> StreamingResponse:
    """Сигнал отслеживаемой стратегии потоком (Server-Sent Events): фоновые вкладки браузер опрашивает
    не чаще раза в минуту, а 10-секундный момент входа пропускать нельзя.

    Один поток на все режимы: четыре отдельных EventSource занимали весь лимит соединений браузера
    (6 на хост), и запрос /api/live больше не доходил — на экране застывали старые цены."""
    frames = list(HOST.frames.values()) if tf == "all" else [_frame(tf)]
    collectors = [_slot(frame)["collector"] for frame in frames]

    async def stream():
        for collector in collectors:
            collector.listeners += 1
        try:
            last = {collector.tf.key: None for collector in collectors}
            idle = 0
            yield "retry: 3000\n\n"
            while not await request.is_disconnected():
                sent = False
                for collector in collectors:
                    alert = collector.live.get("alert")
                    body = {"tf": collector.tf.key, "alert": alert} if tf == "all" else alert
                    payload = json.dumps(body, default=str)
                    if payload == last[collector.tf.key]:
                        continue
                    last[collector.tf.key] = payload
                    sent = True
                    yield f"data: {payload}\n\n"
                if sent:
                    idle = 0
                elif idle >= 15:
                    idle = 0
                    yield ": ping\n\n"
                await asyncio.sleep(0.25)
                idle += 1
        finally:
            for collector in collectors:
                collector.listeners -= 1

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


@app.get("/api/alerts/active")
def alerts_active() -> dict:
    """Активные сигналы всех режимов сразу — надёжнее четырёх SSE при одновременном 5m+15m+1h."""
    out = {}
    for frame in HOST.frames.values():
        alert = _slot(frame)["collector"].live.get("alert")
        if alert:
            out[frame.key] = alert
    return out


def _longest_streaks(kind: str) -> dict:
    """Рекорд серии по всем режимам. Одинаковая длина — несколько рынков, самые поздние первыми."""
    found: list[dict] = []
    for frame in HOST.frames.values():
        conn = db.connect(frame.db_path, shared=False, init=False)
        try:
            streak = db.alert_streaks(conn)[kind]
        finally:
            conn.close()
        if streak["n"]:
            found.append({**streak, "tf": frame.key})
    if not found:
        return {"n": 0, "rows": []}
    best = max(item["n"] for item in found)
    rows = [item for item in found if item["n"] == best]
    rows.sort(key=lambda item: item["to"] or 0, reverse=True)
    return {"n": best, "rows": rows[:4]}


@app.get("/api/alerts/streaks")
def alert_streaks() -> dict:
    """Самые длинные серии выигрышей и проигрышей уведомлений за всё время, по каждому рынку отдельно."""
    return {"wins": _longest_streaks("win"), "losses": _longest_streaks("loss")}


@app.get("/api/alerts/trend")
def alerts_trend(tf: str = Query("all", pattern=_TF_ALL_RE)) -> dict:
    """Точки уведомлений для графика на сводке. tf=all — каждый режим своей меткой."""
    frames = list(HOST.frames.values()) if tf == "all" else [_frame(tf)]
    rows: list[dict] = []
    for frame in frames:
        conn = db.connect(frame.db_path, shared=False, init=False)
        try:
            for row in db.alert_points(conn):
                row["tf"] = frame.key
                rows.append(row)
        finally:
            conn.close()
    rows.sort(key=lambda row: row["at"] or 0)
    return {"tf": tf, "rows": rows}


@app.get("/api/alerts/history")
def alerts_history(tf: str = Query(_DEFAULT_TF, pattern=_TF_ALL_RE),
                   limit: int = Query(0, ge=0, le=20000)) -> dict:
    """История уведомлений лидера режима. Пишутся в БД сразу при сигнале и хранятся постоянно.
    tf=all — все режимы; limit=0 — все строки за всё время, иначе последние N."""
    frames = list(HOST.frames.values()) if tf == "all" else [_frame(tf)]
    rows: list[dict] = []
    total = {"n": 0, "settled": 0, "wins": 0, "avg_ret": None, "first_at": None, "last_at": None}
    all_rets: list[float] = []
    for frame in frames:
        conn = db.connect(frame.db_path, shared=False, init=False)
        try:
            # Исход дописывает сборщик. Здесь только чтение: запись на каждый
            # просмотр держала блокировку, и страница обрывала ожидание.
            # limit=0 — вся история режима. Для всех режимов сразу берём по limit свежих:
            # глобальные последние N лежат среди последних N каждой базы.
            part = db.alert_rows(conn, None if limit == 0 else limit)
            for r in part:
                r["tf"] = frame.key
                r["window"] = frame.window
            rows.extend(part)
            st = db.alert_stats(conn)
            total["n"] += st["n"] or 0
            total["settled"] += st["settled"] or 0
            total["wins"] += st["wins"] or 0
            if st.get("first_at") is not None:
                total["first_at"] = st["first_at"] if total["first_at"] is None else min(total["first_at"], st["first_at"])
            if st.get("last_at") is not None:
                total["last_at"] = st["last_at"] if total["last_at"] is None else max(total["last_at"], st["last_at"])
            all_rets.extend(r[0] for r in conn.execute(
                "SELECT ret FROM alert_history WHERE ret IS NOT NULL").fetchall())
        finally:
            conn.close()
    total["avg_ret"] = sum(all_rets) / len(all_rets) if all_rets else None
    rows.sort(key=lambda r: r["at"], reverse=True)
    if limit:
        rows = rows[:limit]
    settled = [r for r in rows if r.get("won") is not None]
    page_rets = [r["ret"] for r in rows if r.get("ret") is not None]
    return {
        "tf": tf, "rows": rows, "n": len(rows),
        "wins": sum(r["won"] for r in settled), "settled": len(settled),
        "avg_ret": sum(page_rets) / len(page_rets) if page_rets else None,
        "total": total,
    }


@app.get("/api/selection")
def selection_log(tf: str = Query(_DEFAULT_TF, pattern=_TF_RE),
                  limit: int = Query(40, ge=1, le=200)) -> dict:
    """Текущий лидер режима и хронология отбора. Сама ставка отсюда не ставится."""
    frame = _frame(tf)
    current = _slot(frame).get("strategies") or {}
    best = current.get("best")
    train = (best or {}).get("train") or {}
    test = (best or {}).get("test") or {}
    conn = _open_auto(frame)
    try:
        rows = [strategies.present_selection(row) for row in db.selection_rows(conn, tf, limit)]
    finally:
        conn.close()
    return {
        "tf": tf,
        "generated_at": current.get("generated_at"),
        "windows": current.get("windows"),
        "split_at": current.get("split_at"),
        "leader": None if not best else {
            "label": best.get("label"),
            "verified": bool(best.get("verified")),
            "train_n": train.get("n") or 0,
            "train_roi": train.get("roi"),
            "train_lo": train.get("roi_lo"),
            "test_n": test.get("n") or 0,
            "test_roi": test.get("roi"),
            "test_lo": test.get("roi_lo"),
        },
        "rows": rows,
    }


@app.get("/api/strategies")
def strategies_report(tf: str = Query(_DEFAULT_TF, pattern=_TF_RE)) -> dict:
    """Сравнение стратегий: пересчитывается в фоне раз в MAINTENANCE_EVERY секунд."""
    frame = _frame(tf)
    return _slot(frame).get("strategies") or strategies.evaluate([], tf=frame)


@app.get("/api/effectiveness")
def effectiveness_report() -> dict:
    """Журнал ставок из фонового кэша. Запрос страницы отчёт заново не считает."""
    cached = state.get("effectiveness")
    if cached:
        return cached
    return {
        "pending": True,
        "generated_at": None,
        "min_bets": strategies.MIN_BETS,
        "summaries": [],
        "by_tf": {},
        "vectors": [],
    }


def advice_bets(ticks: list[dict]) -> dict:
    """Проверка правила «ставить» на живых тиках: первая подтверждённая ставка по совету в каждом окне
    (BET_CONFIRM_TICKS тиков подряд за одну сторону), покупка по середине плюс спред,
    результат — выигрыш минус цена."""
    bets, seen, wins = [], set(), 0
    pending: tuple[int, str, int] | None = None
    for t in ticks:
        if t["start_ts"] in seen:
            continue
        pick = bet_side(t["fair"], t["up"], t["down"], t["end_ts"] - t["ts"])
        if not pick:
            pending = None
            continue
        side, _ = pick
        streak = pending[2] + 1 if pending and pending[:2] == (t["start_ts"], side) else 1
        pending = (t["start_ts"], side, streak)
        if streak < BET_CONFIRM_TICKS:
            continue
        down = t["down"] if t["down"] is not None else (None if t["up"] is None else 1 - t["up"])
        price = t["up"] if side == "up" else down
        if price is None:
            continue
        seen.add(t["start_ts"])
        price += SPREAD
        won = side == t["outcome"]
        wins += won
        bets.append(float(won) - price)
    windows = len({t["start_ts"] for t in ticks})
    return {"windows": windows, "n": len(bets), "wins": wins,
            "per_share": sum(bets) / len(bets) if bets else None, "total": sum(bets)}
