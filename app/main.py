"""FastAPI: дашборд, API и фоновые задачи (живой сборщик, догрузка истории, переобучение модели).

Запуск: uvicorn app.main:app --port 8050
Все эндпоинты принимают ?tf=5m|15m|1h|4h|1d (по умолчанию 5m).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from app import context, db, effectiveness, journal, strategies
from app.backfill import (
    backfill_btc_prices,
    backfill_klines,
    backfill_outcomes,
    backfill_price_history,
)
from app.advice import BET_CONFIRM_TICKS, SPREAD, bet_side
from app.chainlink import ChainlinkFeed
from app.collector import BarsCache, Collector
from app.futures import backfill_futures
from app.model import Predictor, hit_rate, train
from app.polymarket import PolymarketClient
from app.timeframes import TF_5M, TF_OR_ALL, TF_PATTERN, TIMEFRAMES, Timeframe
from app.telegram_bot import run_telegram
from app.trading import AutoTrader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("app")

STATIC = Path(__file__).resolve().parent.parent / "static"
MAINTENANCE_EVERY = 600
STALE_AFTER = 30          # live старше этого — снимок устарел, сигналы −10 с могут не писаться
STALE_PING_AFTER = 300    # дольше — мягкий пинг кэша свечей, процесс не убиваем
WATCHDOG_EVERY = 60
RETRAIN_EVERY = 86400
HISTORY_PER_RUN = 300
RECENT_HISTORY_DAYS = 30

def _load_env(override: bool = False) -> None:
    """Ключи Polymarket из .env. В лог и в ответы API они не попадают.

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
            if not name.startswith("POLYMARKET_"):
                continue
            found[name] = value.strip().strip('"').strip("'")
    if override:
        for name in [key for key in os.environ if key.startswith("POLYMARKET_") and key not in found]:
            os.environ.pop(name, None)
        os.environ.update(found)
        return
    for name, value in found.items():
        os.environ.setdefault(name, value)


_load_env()

state: dict = {}


def _slot(tf: Timeframe) -> dict:
    return state["tfs"][tf.key]


def _train_job(tf: Timeframe) -> dict | None:
    conn = db.connect(tf.db_path, shared=tf is TF_5M)
    shared = conn if tf is TF_5M else db.connect(init=False)
    try:
        return train(conn, tf, shared)
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


def _strategies_job(tf: Timeframe) -> dict:
    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = db.connect(init=False) if tf is not TF_5M else conn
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
        result["frozen"] = strategies.score_frozen(rows)
        if tf.key == "1h":
            result["hour"] = strategies.score_hour(rows, result)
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
    if tf.key == "1h":
        collector.watch = result.get("hour") or strategies.hour_stub()
    else:
        collector.watch = strategies.alert_strategy(result)
    _log_selection(tf, result)


def _log_selection(tf: Timeframe, result: dict) -> None:
    """Пишет действие отбора в общую базу и в лог. Повтор без изменений пропускает."""
    conn = db.connect(init=False)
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


async def live_watchdog(bars_cache: BarsCache, http: httpx.AsyncClient) -> None:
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
        try:
            await asyncio.wait_for(bars_cache.get(http), timeout=6)
            log.warning("мягкий пинг свечей после простоя сборщика")
        except Exception as exc:
            log.warning("пинг свечей не удался: %r", exc)


def _context_job(tf: Timeframe) -> dict:
    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = db.connect(init=False) if tf is not TF_5M else conn
    try:
        return context.build_tables(conn, shared, tf)
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


def _journal_job(tf: Timeframe) -> int:
    conn = db.connect(tf.db_path, init=False, shared=False)
    shared = conn if tf is TF_5M else db.connect(init=False)
    try:
        return journal.backfill(conn, shared, tf)
    finally:
        if shared is not conn:
            shared.close()
        conn.close()


def _effectiveness_job() -> dict:
    conns = {key: db.connect(tf.db_path, init=False, shared=False) for key, tf in TIMEFRAMES.items()}
    try:
        return effectiveness.report(conns)
    finally:
        for conn in conns.values():
            conn.close()


def _load_predictor(predictor: Predictor, tf: Timeframe) -> None:
    conn = db.connect(tf.db_path, shared=tf is TF_5M)
    try:
        predictor.load(conn)
    finally:
        conn.close()


async def maintenance(shared, clients: dict[str, PolymarketClient], http: httpx.AsyncClient) -> None:
    """Догоняет пропущенные окна, свечи и цены BTC; по 300 окон за проход добирает историю ставок;
    пересчитывает сравнение стратегий. Общие шаги (свечи, фьючерсы) — один раз."""
    async def price_history(tf: Timeframe) -> None:
        conn = _slot(tf)["conn"]
        # Не живой клиент: его очередь из сотен исторических запросов перестаёт пускать цены текущего окна.
        client = _slot(tf)["collector"].resolve_client
        now = int(time.time())
        if await backfill_price_history(conn, client, now - RECENT_HISTORY_DAYS * 86400, HISTORY_PER_RUN) == 0:
            await backfill_price_history(conn, client, tf.series_start, HISTORY_PER_RUN)

    async def market_context(tf: Timeframe) -> None:
        _slot(tf)["collector"].context_tables = await asyncio.to_thread(_context_job, tf)

    async def retrain(tf: Timeframe) -> None:
        predictor = _slot(tf)["predictor"]
        model = predictor.model or {}
        # Нет ключа — модель училась на баре режима. На часе и дне этого мало, учим сразу.
        trained_bar = model.get("indicator_bar", tf.bar)
        if (time.time() - model.get("trained_at", 0) >= RETRAIN_EVERY
                or trained_bar != tf.indicator_seconds):
            result = await asyncio.to_thread(_train_job, tf)
            if result:
                predictor.model = result

    async def fill_journal(tf: Timeframe) -> None:
        # Своё соединение: запись журнала из пула потоков на соединении сборщика останавливает API.
        await asyncio.to_thread(_journal_job, tf)

    async def refresh_effectiveness() -> None:
        state["effectiveness"] = await asyncio.to_thread(_effectiveness_job)

    while True:
        # Лидер для уведомлений не ждёт догон свечей: это чтение своей базы.
        for tf in TIMEFRAMES.values():
            try:
                await refresh_strategies(tf)
            except Exception as exc:
                log.warning("фоновое обслуживание, шаг «сравнение стратегий %s»: %r", tf.key, exc)

        # Общие шаги сначала: свечи нужны всем режимам для fill_btc_from_klines.
        for name, step in (
            ("свечи Binance", lambda: backfill_klines(shared, http)),
            ("фьючерсы Binance", lambda: backfill_futures(shared, http)),
        ):
            try:
                await step()
            except Exception as exc:
                log.warning("фоновое обслуживание, шаг «%s»: %r", name, exc)

        for tf in TIMEFRAMES.values():
            conn = _slot(tf)["conn"]
            client = clients[tf.key]
            steps = {
                f"журнал ставок {tf.key}": lambda t=tf: fill_journal(t),
                f"тренд и серии {tf.key}": lambda t=tf: market_context(t),
                f"исходы {tf.key}": lambda t=tf, c=conn, cl=client: backfill_outcomes(c, cl, parallel=2, tf=t),
                f"цены BTC {tf.key}": lambda t=tf, c=conn, cl=client: backfill_btc_prices(c, cl, t, shared),
                f"история цен ставок {tf.key}": lambda t=tf: price_history(t),
                f"переобучение {tf.key}": lambda t=tf: retrain(t),
            }
            for name, step in steps.items():
                try:
                    await step()
                except Exception as exc:
                    log.warning("фоновое обслуживание, шаг «%s»: %r", name, exc)
        try:
            await refresh_effectiveness()
        except Exception as exc:
            log.warning("фоновое обслуживание, шаг «эффективность»: %r", exc)
        await asyncio.sleep(MAINTENANCE_EVERY)


async def _balance_loop(trader: AutoTrader) -> None:
    """Баланс для шапки, пока включён хотя бы один живой режим. Ставку этот цикл не ставит."""
    while True:
        await asyncio.sleep(30)
        try:
            if trader.wants_balance():
                await asyncio.to_thread(trader.exchange.refresh_balance)
        except Exception:
            log.info("баланс автоставок не прочитан")


@asynccontextmanager
async def lifespan(app: FastAPI):
    shared = db.connect()
    trader = AutoTrader(shared)
    trader.recover()
    state["trader"] = trader
    http = httpx.AsyncClient(timeout=15, trust_env=False)
    feed = ChainlinkFeed()
    bars_cache = BarsCache()
    tfs: dict[str, dict] = {}
    clients: dict[str, PolymarketClient] = {}
    tasks = [asyncio.create_task(feed.run()), asyncio.create_task(_balance_loop(trader))]

    for tf in TIMEFRAMES.values():
        conn = shared if tf is TF_5M else db.connect(tf.db_path)
        # У режимов кроме 5m — свои клиенты, чтобы не занимать семафор 5m.
        # Одна короткая попытка: повтор на 8 с держал тик ~17 с, и часы на экране стояли.
        live = PolymarketClient(concurrency=4 if tf is TF_5M else 2, timeout=4, attempts=1)
        resolve = PolymarketClient(concurrency=2, timeout=8, attempts=2)
        bg = PolymarketClient(concurrency=2)
        predictor = Predictor(tf)
        await asyncio.to_thread(_load_predictor, predictor, tf)
        collector = Collector(tf, conn, shared, live, http, predictor, feed, resolve, bars_cache, trader)
        tfs[tf.key] = {"conn": conn, "collector": collector, "predictor": predictor,
                       "strategies": None, "clients": (live, resolve, bg)}
        clients[tf.key] = bg
        tasks += [
            asyncio.create_task(collector.run()),
            asyncio.create_task(collector.run_alerts()),
            asyncio.create_task(collector.run_resolver()),
        ]

    state["tfs"] = tfs
    state["shared"] = shared
    # Совместимость: старый код и дашборд по умолчанию смотрят на 5m.
    state["collector"] = tfs["5m"]["collector"]
    state["predictor"] = tfs["5m"]["predictor"]
    tasks.append(asyncio.create_task(maintenance(shared, clients, http)))
    tasks.append(asyncio.create_task(live_watchdog(bars_cache, http)))
    tasks.append(asyncio.create_task(run_telegram()))
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for slot in tfs.values():
            for c in slot["clients"]:
                await c.close()
            if slot["conn"] is not shared:
                slot["conn"].close()
        await http.aclose()
        shared.close()


def reader(tf: str = Query("5m", pattern=TF_PATTERN)):
    """Своё соединение на запрос: эндпоинты выполняются в пуле потоков, а сборщик пишет из цикла событий."""
    frame = TIMEFRAMES[tf]
    conn = db.connect(frame.db_path, init=False, shared=False)
    try:
        yield conn, frame
    finally:
        conn.close()


app = FastAPI(title="polyhistory", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.middleware("http")
async def revalidate_static(request: Request, call_next):
    response = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"
    elif request.url.path.startswith("/api/"):
        # Иначе браузер может оставить на экране старый снимок /api/live.
        response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/timeframes")
def timeframes() -> list[dict]:
    return [tf.info() for tf in TIMEFRAMES.values()]


@app.get("/api/watch")
def watch_all() -> dict:
    """Статус отслеживаемой стратегии по каждому режиму — для переключателей уведомлений."""
    out = {}
    for tf in TIMEFRAMES.values():
        collector = _slot(tf)["collector"]
        age = _stale_for(collector.live)
        skip = collector.alert_skip
        fresh = skip if skip and time.time() - skip["at"] < 2 * tf.window else None
        out[tf.key] = {
            **(strategies.watch_summary(collector.watch) or strategies.watch_summary(strategies.frozen_stub())),
            "window": tf.window, "label_tf": tf.label,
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
    shared = conn if tf is TF_5M else db.connect(init=False)
    try:
        payload = {**slot["collector"].live, "summary": _cached_summary(conn, shared, tf.key),
                   "tf": tf.info()}
    finally:
        if shared is not conn:
            shared.close()
    return _with_stale(payload)


@app.get("/api/forecast")
def forecast(tf: str = Query("5m", pattern=TF_PATTERN)) -> dict:
    frame = TIMEFRAMES[tf]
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
        raise HTTPException(404, "окно не найдено")
    return {"window": window, "ticks": db.window_ticks(conn, window["start_ts"])}


@app.get("/api/winner-min")
def winner_min(days: int = Query(30, ge=1, le=400), dep=Depends(reader)) -> list[dict]:
    conn, _ = dep
    return db.winner_min_histogram(conn, int(time.time()) - days * 86400)


@app.get("/api/patterns")
def patterns(tf: str = Query("5m", pattern=TF_PATTERN)) -> dict:
    tables = _slot(TIMEFRAMES[tf])["predictor"].tables or {}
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


@app.get("/api/accuracy")
def accuracy(dep=Depends(reader)) -> dict:
    """Доля угаданных исходов: прогноз системы (модель + рынок), отдельно — уверенные сигналы,
    и для сравнения модель, рынок и история."""
    conn, tf = dep

    def is_signal(p: float | None) -> bool:
        return p is not None and max(p, 1 - p) >= db.SIGNAL_LEVEL

    def edge(rows: list[dict]) -> dict:
        """Средний результат покупки одной акции стороны сигнала по цене рынка в момент прогноза."""
        values = []
        for r in rows:
            p, price = r["p_system"], r["p_market"]
            if not is_signal(p) or price is None or not 0 < price < 1:
                continue
            side = "up" if p > 0.5 else "down"
            cost = price if side == "up" else 1 - price
            values.append((1.0 if side == r["outcome"] else 0.0) - cost)
        return {"n": len(values), "per_share": sum(values) / len(values) if values else None}

    def _brier(rows: list[dict], key: str) -> float | None:
        pairs = [(r[f"p_{key}"], 1.0 if r["outcome"] == "up" else 0.0)
                 for r in rows if r.get(f"p_{key}") is not None]
        if not pairs:
            return None
        return sum((p - y) ** 2 for p, y in pairs) / len(pairs)

    def block(rows: list[dict]) -> dict:
        out = {key: hit_rate([(r[f"p_{key}"], r["outcome"]) for r in rows])
               for key in ("system", "fair", "model", "market", "history")}
        for key in ("model", "market"):
            out[key]["brier"] = _brier(rows, key)
        signals = [r for r in rows if is_signal(r["p_system"])]
        out["signals"] = hit_rate([(r["p_system"], r["outcome"]) for r in signals])
        out["signals"]["share"] = len(signals) / len(rows) if rows else None
        out["edge"] = edge(rows)
        out["vs_market"] = _vs_market(out)
        return out

    now = int(time.time())
    live_rows = db.forecast_rows(conn, "forecasts")
    back_rows = db.forecast_rows(conn, "backtest_predictions")
    model = _slot(tf)["predictor"].model or {}
    live_block = block(live_rows)
    back_block = block(back_rows)
    return {
        "tf": tf.key,
        "test_days": tf.test_days,
        "signal_level": db.SIGNAL_LEVEL,
        "edge_level": (_slot(tf).get("strategies") or {}).get("edge_level"),
        "system_evaluation": (model.get("system") or {}).get("evaluation"),
        "live": live_block,
        "live_24h": block([r for r in live_rows if r["start_ts"] >= now - 86400]),
        "backtest": back_block,
        "backtest_from": (model.get("evaluation") or {}).get("test_from"),
        "trained_at": model.get("trained_at"),
        "advice_bets": advice_bets(db.fair_ticks(conn)),
    }


def _autotrade_view() -> dict:
    data = state["trader"].snapshot()
    for key, block in data["timeframes"].items():
        watch = (_slot(TIMEFRAMES[key])["collector"].watch or {})
        block["strategy_label"] = watch.get("label")
        block["strategy_verified"] = bool(watch.get("verified"))
    return data


@app.get("/api/autotrade")
async def autotrade_status() -> dict:
    """Состояние автоставок всех режимов, лента и журнал. Торговлю само по себе не включает."""
    return _autotrade_view()


@app.get("/api/autotrade/bets")
async def autotrade_bets(tf: str = Query("all", pattern=TF_OR_ALL),
                         limit: int = Query(80, ge=1, le=500)) -> dict:
    rows = state["trader"].bets(None if tf == "all" else tf, limit)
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
    try:
        state["trader"].reset_daily(body.get("tf"))
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return _autotrade_view()


@app.post("/api/autotrade")
async def autotrade_update(body: dict = Body(...)) -> dict:
    """Общий стоп/запуск и настройки одного режима. Чужие поля не затирают сохранённые."""
    try:
        state["trader"].apply_update(body)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return _autotrade_view()


@app.get("/api/alerts")
async def alerts(request: Request, tf: str = Query("all", pattern=TF_OR_ALL)) -> StreamingResponse:
    """Сигнал отслеживаемой стратегии потоком (Server-Sent Events): фоновые вкладки браузер опрашивает
    не чаще раза в минуту, а 10-секундный момент входа пропускать нельзя.

    Один поток на все режимы: четыре отдельных EventSource занимали весь лимит соединений браузера
    (6 на хост), и запрос /api/live больше не доходил — на экране застывали старые цены."""
    frames = list(TIMEFRAMES.values()) if tf == "all" else [TIMEFRAMES[tf]]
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
    for frame in TIMEFRAMES.values():
        alert = _slot(frame)["collector"].live.get("alert")
        if alert:
            out[frame.key] = alert
    return out


@app.get("/api/alerts/history")
def alerts_history(tf: str = Query("5m", pattern=TF_OR_ALL),
                   limit: int = Query(0, ge=0, le=20000)) -> dict:
    """История уведомлений лидера режима. Пишутся в БД сразу при сигнале и хранятся постоянно.
    tf=all — все режимы; limit=0 — все строки за всё время, иначе последние N."""
    frames = list(TIMEFRAMES.values()) if tf == "all" else [TIMEFRAMES[tf]]
    rows: list[dict] = []
    total = {"n": 0, "settled": 0, "wins": 0, "avg_ret": None, "first_at": None, "last_at": None}
    all_rets: list[float] = []
    for frame in frames:
        conn = db.connect(frame.db_path, shared=False, init=False)
        try:
            # Исход дописывает сборщик. Здесь только чтение: запись на каждый
            # просмотр держала блокировку, и страница обрывала ожидание.
            part = db.alert_rows(conn, None if tf == "all" or limit == 0 else limit)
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
def selection_log(tf: str = Query("5m", pattern=TF_PATTERN),
                  limit: int = Query(40, ge=1, le=200)) -> dict:
    """Текущий лидер режима и хронология отбора. Сама ставка отсюда не ставится."""
    frame = TIMEFRAMES[tf]
    current = _slot(frame).get("strategies") or {}
    best = current.get("best")
    train = (best or {}).get("train") or {}
    test = (best or {}).get("test") or {}
    conn = db.connect(init=False)
    try:
        rows = db.selection_rows(conn, tf, limit)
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
def strategies_report(tf: str = Query("5m", pattern=TF_PATTERN)) -> dict:
    """Сравнение стратегий: пересчитывается в фоне раз в MAINTENANCE_EVERY секунд."""
    frame = TIMEFRAMES[tf]
    return _slot(frame).get("strategies") or strategies.evaluate([], tf=frame)


@app.get("/api/effectiveness")
def effectiveness_report() -> dict:
    """Журнал ставок и оценка по всем режимам: пишется в фоне, не зависит от смены «лучшей» стратегии."""
    cached = state.get("effectiveness")
    if cached:
        return cached
    # Не соединения сборщиков: этот эндпоинт синхронный и идёт из пула потоков.
    conns = {key: db.connect(tf.db_path, init=False, shared=False) for key, tf in TIMEFRAMES.items()}
    try:
        return effectiveness.report(conns)
    finally:
        for conn in conns.values():
            conn.close()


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
