"""Живой сборщик: текущее окно раз в 3 секунды, фиксация исходов прошлых окон.

На каждый режим (`Timeframe`) — свой экземпляр. Свечи Binance и поток Chainlink общие:
только сборщик 5m пишет их в основную базу; остальные читают из неё и из общего кэша баров.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import httpx

import numpy as np

try:
    import winsound
except ImportError:
    winsound = None

from app import context, db, dip_rules, fair, strategies
from app.advice import DecisionKeeper, advise, threshold
from app.binance import SYMBOL, fetch_klines
from app.chainlink import ChainlinkFeed
from app.model import RSI_EMA_FIELDS, RSI_EMA_SHORT_SPECS, Predictor, model_history_bars, resample, rsi_ema_snapshot, streak_from_recent
from app.polymarket import PolymarketClient
from app.timeframes import TF_5M, Timeframe
from app.writer import read_connection, writer_for

log = logging.getLogger("collector")
# Свой пул: тики не занимают потоки, в которых FastAPI отвечает на страницу.
_DB_POOL = ThreadPoolExecutor(max_workers=32, thread_name_prefix="collector-db")


def _connection_path(conn: sqlite3.Connection) -> str:
    return conn.execute("PRAGMA database_list").fetchone()[2]


def _thread_connection(path: str) -> sqlite3.Connection:
    """Своё соединение на поток. Одно соединение из двух потоков даёт «another row available» и стопорит тик."""
    return read_connection(path)

TICK_SECONDS = 3
# Один запрос CLOB (срок клиента 3 с) и короткий сбор пакета. Вторую очередь не ждём:
# нет ответа к этому сроку — на экране прошлая цена.
PRICE_WAIT = 4
RESOLVE_EVERY = 15
PRICE_TO_BEAT_RETRY = 10
PROVISIONAL_DELAY = 5
PROVISIONAL_THRESHOLD = 0.95
CLOB_CHECK_WINDOWS = 6
TABLES_REFRESH = 300
FORECAST_MAX_ELAPSED = 60
PRESTART_SECONDS = 30  # прогноз окна для отметок берётся из блока «Следующее окно» за столько секунд до старта
BARS_LIMIT = 150
ALERT_KEEP = 180  # сигнал на экране до этой секунды после старта окна (чтобы не пропустить)
BARS_CACHE_TTL = 5


class BarsCache:
    """Общий кэш минутных свечей: один запрос Binance на все режимы.

    Кто пришёл, пока запрос ещё идёт, получает прошлый набор и не ждёт. Иначе четыре режима
    стоят в очереди за одним таймаутом, и экран не обновляется."""

    def __init__(self, symbol: str = SYMBOL) -> None:
        self.symbol = symbol
        self.bars: list[tuple] = []
        self.updated_at = 0.0
        self._lock = asyncio.Lock()
        self._fetching = False
        self._retry_at = 0.0

    async def get(self, http: httpx.AsyncClient) -> list[tuple]:
        now = time.time()
        if self._fetching or now < self._retry_at or (self.bars and now - self.updated_at < BARS_CACHE_TTL):
            return self.bars
        async with self._lock:
            now = time.time()
            if self._fetching or now < self._retry_at or (self.bars and now - self.updated_at < BARS_CACHE_TTL):
                return self.bars
            self._fetching = True
        bars: list[tuple] = []
        try:
            bars = await asyncio.wait_for(
                fetch_klines(http, None, BARS_LIMIT, attempts=1, timeout=3, symbol=self.symbol), timeout=4)
        except asyncio.TimeoutError:
            log.info("свечи Binance не успели за 4 с, на экране остаётся прошлый набор")
        finally:
            self._fetching = False
        if bars:
            self.bars = bars
            self.updated_at = time.time()
        else:
            # Молчащий Binance не должен начинать новый запрос на каждом тике.
            self._retry_at = time.time() + 15
        return self.bars


def _alert_indicators(forecast: dict) -> dict:
    """Вероятности Up и тренд BTC, которые были в прогнозе в момент сигнала."""
    history = forecast.get("history") if isinstance(forecast.get("history"), dict) else {}
    trends = {}
    for item in (forecast.get("context") or {}).get("trends") or []:
        if isinstance(item, dict):
            trends[item.get("name")] = item.get("change")
    return {
        "p_market": forecast.get("market"),
        "p_history": history.get("p"),
        "p_model": forecast.get("model"),
        "p_system": forecast.get("system"),
        "p_fair": forecast.get("fair"),
        **{col: trends.get(name) for name, col in db.ALERT_TREND_COLUMNS},
        **{name: (forecast.get("rsi_ema") or {}).get(name) for name in RSI_EMA_FIELDS},
    }


class Collector:
    def __init__(self, tf: Timeframe, conn: sqlite3.Connection, shared: sqlite3.Connection,
                 client: PolymarketClient, http: httpx.AsyncClient, predictor: Predictor,
                 feed: ChainlinkFeed, resolve_client: PolymarketClient, bars_cache: BarsCache,
                 trader=None, writes_shared: bool | None = None, window_client: PolymarketClient | None = None):
        self.tf = tf
        # None — прежняя проверка «это пятиминутный BTC». Явный флаг пишет свечи только своего актива.
        self._writes_shared = writes_shared
        self.conn = conn
        self.shared = shared
        self._conn_path = _connection_path(conn)
        self._shared_path = _connection_path(shared)
        # Один поток на сборщик: подмена соединения не пересекается сама с собой.
        self._db_lock = asyncio.Lock()
        self.client = client
        self.resolve_client = resolve_client
        # Окна Gamma не стоят в очереди цен: у цен свой клиент, у нового окна — фоновый.
        self.window_client = window_client or resolve_client
        self.writer = writer_for(self._conn_path)
        self.shared_writer = writer_for(self._shared_path)
        self.http = http
        self.predictor = predictor
        self.feed = feed
        self.bars_cache = bars_cache
        self.trader = trader
        self.keeper = DecisionKeeper(tf.window)
        self._chainlink_saved = 0
        self.strategy: dict | None = None  # лучшая стратегия из strategies.evaluate; применяется, если подтверждена
        self.strategy_summary: dict = strategies.summary(None)
        self.calibration: dict = {}     # strategies.calibration: угадываемость методов по уверенности
        self.calibration_prestart: dict = {}  # то же, только offset ∈ [−15, 0)
        self.edge_level: dict | None = None   # порог уверенности с положительным краем на проверке
        self.prefer_market: bool = False      # живая модель не точнее рынка — базис совета = рынок
        self.context_tables: dict = {}  # context.build_tables: доля Up по тренду и серии
        self._dip_open: dict[int, float] = {}
        self._dip_mid: dict[int, float] = {}
        if dip_rules.dip_alert(tf.key):
            self.watch: dict | None = dip_rules.watch_stub(tf.key)
        elif tf.key == "1h":
            self.watch = strategies.hour_stub()
        elif tf.key == strategies.ETH_CONFIRMED_TF:
            self.watch = strategies.confirmed_stub()
        elif tf.key == strategies.SOL_ALERT_TF:
            self.watch = strategies.sol_alert_stub()
        else:
            self.watch = strategies.frozen_stub()
        self.alert: dict | None = None  # её сигнал в момент входа
        self.listeners = 0              # открытые вкладки дашборда, слушающие /api/alerts
        self.live: dict = {}
        self._tasks: set[asyncio.Task] = set()
        self.bars: list[tuple] = []     # минутные свечи (как у Binance)
        self._bars_blank_logged = False
        self._model_bar_cache = None    # (from_ts, built_at, (ts, open, close)) — старший RSI не пересчитывать каждый тик
        self._rsi_cache = None          # (минута, снимок) для часа и дня
        self._windows: dict[int, dict] = {}
        self._window_fetches: set[int] = set()
        self._window_miss_at: dict[int, float] = {}
        self._recent: list[dict] = []
        self._context_cache = None
        self._context_refreshing = False
        self._bars_refreshing = False
        self._ptb_tried: dict[int, float] = {}
        self._summarized: set[int] = set()
        self._watch_offset: dict[int, int] = {}  # последний offset по окну — для ловли пропуска −10 с
        self._entry_offset: dict[int, int] = {}  # то же для совета по подтверждённой стратегии
        self._alerted: set[int] = set()          # окна, по которым уже слали уведомление
        self.alert_skip: dict | None = None      # последний пропуск: ход уже отыгран
        # Прогноз и котировки последнего тика: сигнал не ждёт, пока текущий тик дойдёт до CLOB.
        self._alert_cache: dict[int, tuple[float, dict, dict]] = {}

    def _bind(self, saved_conn, saved_shared, args):
        conn = _thread_connection(self._conn_path)
        shared = conn if self._shared_path == self._conn_path else _thread_connection(self._shared_path)
        self.conn, self.shared = conn, shared
        return tuple(conn if a is saved_conn else shared if a is saved_shared else a for a in args)

    def _on_thread(self, fn, args):
        saved = (self.conn, self.shared)
        try:
            return fn(*self._bind(saved[0], saved[1], args))
        finally:
            self.conn, self.shared = saved

    async def _db_call(self, fn, *args):
        """Вызов базы не на цикле событий и не в пуле HTTP: ожидание SQLite не останавливает страницу."""
        async with self._db_lock:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(_DB_POOL, partial(self._on_thread, fn, args))

    async def _pool_call(self, fn, *args):
        """Чтение сборщика не в пуле страницы: тяжёлый HTTP не задерживает тик."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_DB_POOL, partial(fn, *args))

    @property
    def is_shared_writer(self) -> bool:
        if self._writes_shared is not None:
            return self._writes_shared
        return self.tf is TF_5M

    async def run(self) -> None:
        # Иначе после старта все 22 тика встают в одну очередь и экран несколько минут видит простой.
        await asyncio.sleep(sum(ord(ch) for ch in self.tf.key) % 12)
        try:
            await self._pool_call(self._load_recent)
        except Exception:
            log.exception("серия исходов %s не прочитана", self.tf.key)
        self._spawn(self._prime_context())
        while True:
            started = time.time()
            task = asyncio.create_task(self.tick())
            while not task.done():
                now = time.time()
                st = self.tf.window_start(now)
                self._publish_clock(now, st, self.tf.next_start(st))
                try:
                    await asyncio.wait_for(asyncio.shield(task), 2)
                except asyncio.TimeoutError:
                    continue
            exc = task.exception()
            if exc:
                log.exception("ошибка тика сборщика %s", self.tf.key, exc_info=exc)
            took = time.time() - started
            if took > 10:
                log.info("тик сборщика %s занял %.0f с", self.tf.key, took)
            await asyncio.sleep(max(0.2, TICK_SECONDS - took))

    async def run_alerts(self) -> None:
        """Сигнал в секунду входа. Полный тик в это время может ещё ждать Gamma или CLOB."""
        while True:
            await asyncio.sleep(0.35)
            try:
                await self._alert_from_cache()
            except Exception:
                log.exception("быстрый сигнал %s", self.tf.key)

    async def run_resolver(self) -> None:
        """Отдельная задача со своим клиентом: медленные Gamma и CLOB не должны задерживать тики.

        Режимы разъезжаются по первым 15 секундам, иначе 22 фиксации открывают соединения разом."""
        await asyncio.sleep(sum(ord(ch) for ch in self.tf.key) % RESOLVE_EVERY)
        while True:
            started = time.time()
            try:
                await self.resolve_pending()
            except Exception:
                log.exception("ошибка фиксации исходов %s", self.tf.key)
            took = time.time() - started
            if took > 20:
                log.info("фиксация исходов %s заняла %.0f с", self.tf.key, took)
            await asyncio.sleep(max(1.0, RESOLVE_EVERY - took))

    async def window(self, start_ts: int) -> dict | None:
        """Токены окна из памяти. В Gamma за новым окном ходит фоновый клиент, не очередь цен."""
        w = self._windows.get(start_ts)
        if w and w.get("up_token"):
            return w
        w = await self._pool_call(self._read_window, start_ts)
        if w and w.get("up_token"):
            self._remember_window(start_ts, w)
            return w
        if start_ts not in self._window_fetches:
            self._window_fetches.add(start_ts)
            self._spawn(self._fetch_window(start_ts))
        return None

    def _read_window(self, start_ts: int) -> dict | None:
        return db.get_window(_thread_connection(self._conn_path), start_ts)

    def _remember_window(self, start_ts: int, w: dict) -> None:
        self._windows[start_ts] = w
        for old in [k for k in self._windows if k < start_ts - 2 * self.tf.window]:
            self._windows.pop(old, None)

    async def _fetch_window(self, start_ts: int) -> None:
        try:
            fetched = await self.window_client.event(start_ts, self.tf)
            if not fetched or not fetched.get("up_token"):
                logged = self._window_miss_at.get(start_ts, 0)
                if time.time() - logged >= 60:
                    self._window_miss_at[start_ts] = time.time()
                    log.info("окно %s %s не получено", self.tf.key, start_ts)
                return
            self._remember_window(start_ts, fetched)
            row = fetched
            self.writer.submit(lambda conn, row=row: db.upsert_windows(conn, [row]))
        except Exception as exc:
            log.info("окно %s %s недоступно: %s", self.tf.key, start_ts, exc)
        finally:
            self._window_fetches.discard(start_ts)

    def _load_recent(self) -> None:
        """Серия для прогноза. Это не recent_windows: без трёх JOIN, один раз на старте."""
        limit = max(32, int(round(self.tf.windows_per_day)) + 2)
        rows = _thread_connection(self._conn_path).execute(
            """SELECT start_ts, outcome, provisional FROM windows
               WHERE outcome IN ('up', 'down')
                  OR (outcome = 'pending' AND provisional IN ('up', 'down'))
               ORDER BY start_ts DESC LIMIT ?""",
            (limit,),
        ).fetchall()
        self._recent = [
            {"start_ts": r[0], "outcome": r[1],
             "result": r[1] if r[1] in ("up", "down") else r[2]}
            for r in rows
        ]

    def _remember_outcome(self, start_ts: int, outcome: str, provisional: str | None = None) -> None:
        result = outcome if outcome in ("up", "down") else provisional
        if result not in ("up", "down"):
            return
        self._recent = [w for w in self._recent if w["start_ts"] != start_ts]
        self._recent.append({"start_ts": start_ts, "outcome": outcome, "result": result})
        self._recent.sort(key=lambda w: w["start_ts"], reverse=True)
        cap = max(32, int(round(self.tf.windows_per_day)) + 2)
        del self._recent[cap:]

    async def _prime_context(self) -> None:
        now = time.time()
        start = self.tf.window_start(now)
        await self._pool_call(self._refresh_context, start, streak_from_recent(self._recent, start, self.tf), now)

    def _end(self, w: dict | None, start: int) -> int:
        return w["end_ts"] if w and w.get("end_ts") else self.tf.next_start(start)

    def _spawn(self, coro) -> None:
        """Ссылка на задачу нужна: цикл событий держит задачу слабо, и её может собрать сборщик мусора."""
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _publish_clock(self, now: float, st: int, nxt_start: int) -> None:
        """Часы окна не ждут Gamma и CLOB. Смена окна не оставляет цену прошлого окна."""
        end = self.tf.next_start(st)
        prev = (self.live.get("current") or {}) if self.live.get("tf") == self.tf.key else {}
        current = dict(prev) if prev.get("start_ts") == st else {"up": None, "down": None}
        current.update(start_ts=st, end_ts=end, elapsed=int(now - st), remaining=max(0, end - int(now)))
        price_at = current.get("price_at") or 0
        if current.get("up") is not None and int(now) - int(price_at) > 2 * TICK_SECONDS:
            current["price_previous"] = True
        nxt_prev = (self.live.get("next") or {}) if self.live.get("tf") == self.tf.key else {}
        nxt = dict(nxt_prev) if nxt_prev.get("start_ts") == nxt_start else {"up": None}
        nxt.update(start_ts=nxt_start, end_ts=self.tf.next_start(nxt_start))
        nxt_at = nxt.get("price_at") or 0
        if nxt.get("up") is not None and int(now) - int(nxt_at) > 2 * TICK_SECONDS:
            nxt["price_previous"] = True
        self.live = {
            **self.live,
            "updated_at": int(now),
            "tf": self.tf.key,
            "window": self.tf.window,
            "current": current,
            "next": nxt,
        }

    async def tick(self) -> None:
        now = time.time()
        st = self.tf.window_start(now)
        nxt_start = self.tf.next_start(st)
        prev = self.tf.prev_start(st)
        elapsed = int(now - st)
        self._publish_clock(now, st, nxt_start)
        cur, nxt, prev_w = await asyncio.gather(self.window(st), self.window(nxt_start), self.window(prev))
        end = self._end(cur, st)
        remaining = max(0, end - int(now))
        # Пока Gamma не закрыла прошлое окно, исход виден по цене ставки: победитель уходит к 0.99+.
        # Предварительный исход обновляется, пока Gamma не закрыла окно: первая вспышка к 0.95
        # не должна застревать, если цена потом ушла к другой стороне.
        watch_prev = (prev_w is not None and prev_w["outcome"] == "pending" and elapsed >= PROVISIONAL_DELAY)

        tokens = [t for w in (cur, nxt) if w for t in (w["up_token"], w["down_token"]) if t]
        if watch_prev:
            tokens.append(prev_w["up_token"])
        mids, bars, book = await asyncio.gather(
            self._mids(tokens),
            self.bars_cache.get(self.http),
            self._quotes(tokens),
        )
        fetch_ptb = self._publish_market(
            now, st, nxt_start, prev, elapsed, cur, nxt, prev_w,
            end, remaining, watch_prev, mids, bars, book)
        if fetch_ptb:
            self._spawn(self._fetch_price_to_beat(fetch_ptb))
        cached = []
        for start in (st, nxt_start):
            item = self._alert_cache.get(start)
            if item:
                cached.append((start, item[1], item[2]))
        await self._watch_signal(int(now), cached)
        self._kick_memory(now, st)

    def _publish_market(self, now, st, nxt_start, prev, elapsed, cur, nxt, prev_w, end, remaining,
                        watch_prev, mids, bars, book) -> dict | None:
        """Прогноз по свечам и таблицам в памяти. Цена публикуется до записи в базу."""
        if bars:
            self.bars = bars
        sigma_1m = self._sigma_1m(now)
        fair_cur = fair_next = None
        stream_ptb = self.feed.at("twap", st) if self.feed else None
        if cur and stream_ptb and cur.get("btc_price_source") not in ("gamma", "rtds"):
            cur.update(price_to_beat=stream_ptb, btc_price_source="rtds")
        if self.feed.alive:
            source = cur.get("btc_price_source") if cur else None
            known_ptb = cur["price_to_beat"] if source in ("gamma", "rtds") else None
            fair_cur = fair.current(self.feed, st, sigma_1m, known_ptb, source, end, self.tf)
            fair_next = fair.upcoming(self.feed, nxt_start, sigma_1m)

        shown = (self.live.get("current") or {}) if self.live.get("tf") == self.tf.key else {}
        fresh_up = mids.get(cur["up_token"]) if cur and cur.get("up_token") else None
        if fresh_up is None and shown.get("start_ts") == st:
            up, down = shown.get("up"), shown.get("down")
            price_at = shown.get("price_at")
            price_previous = up is not None
        else:
            up = fresh_up
            down = mids.get(cur["down_token"], round(1 - up, 4)) if cur and up is not None else None
            price_at = int(now) if up is not None else None
            price_previous = False

        verdict = None
        fresh_verdict = None
        if watch_prev and prev_w.get("up_token") in mids:
            prev_up = mids[prev_w["up_token"]]
            verdict = "up" if prev_up >= PROVISIONAL_THRESHOLD else "down" if prev_up <= 1 - PROVISIONAL_THRESHOLD else None
            if verdict and verdict != prev_w.get("provisional"):
                fresh_verdict = verdict
                prev_w["provisional"] = verdict
                self._remember_outcome(prev, "pending", verdict)
                log.info("предварительный исход %s %s: %s (цена Up %.3f)",
                         self.tf.key, time.strftime("%H:%M", time.gmtime(prev)), verdict, prev_up)

        spot = self.bars[-1][4] if self.bars else None
        spot_open = next((b[1] for b in self.bars if b[0] == st), None)
        recent = list(self._recent)
        forecast_cur = self.forecast(st, elapsed, spot, up, recent)
        forecast_cur["fair"] = fair_cur["p"] if fair_cur else None
        forecast_cur["fair_info"] = fair_cur
        snap = self._rsi_ema(int(now))
        forecast_cur["rsi_ema"] = snap

        shown_next = (self.live.get("next") or {}) if self.live.get("tf") == self.tf.key else {}
        fresh_next = mids.get(nxt["up_token"]) if nxt and nxt.get("up_token") else None
        if fresh_next is None and shown_next.get("start_ts") == nxt_start:
            next_up = shown_next.get("up")
            next_down = shown_next.get("down")
            next_price_at = shown_next.get("price_at")
            next_previous = next_up is not None
        else:
            next_up = fresh_next
            next_down = mids.get(nxt["down_token"]) if nxt and fresh_next is not None else None
            next_price_at = int(now) if next_up is not None else None
            next_previous = False
        forecast_next = self.forecast(nxt_start, 0, spot, next_up, recent)
        forecast_next["fair"] = fair_next["p"] if fair_next else None
        forecast_next["fair_info"] = fair_next
        forecast_next["rsi_ema"] = snap

        def quotes(w: dict | None) -> dict:
            return {side: book.get(w[f"{side}_token"]) or {} for side in ("up", "down")} if w else {}

        q_cur, q_next = quotes(cur), quotes(nxt)
        if dip_rules.dip_alert(self.tf.key) and up is not None and 0 < up < 1 and up != 0.5:
            self._dip_open.setdefault(st, float(up))
            self._dip_mid[st] = float(up)
            stale = [k for k in self._dip_open if k < st - 2 * self.tf.window]
            for key in stale:
                self._dip_open.pop(key, None)
                self._dip_mid.pop(key, None)
        ts = int(now)
        bias = self.predictor.up_bias
        forecast_cur["advice"] = self._safe_advice(
            st, forecast_cur, up, down, q_cur.get("up", {}).get("ask"),
            q_cur.get("down", {}).get("ask"), remaining, ts - st, bias, now)
        forecast_next["advice"] = self._safe_advice(
            nxt_start, forecast_next, next_up, next_down, q_next.get("up", {}).get("ask"),
            q_next.get("down", {}).get("ask"), None, ts - nxt_start, bias, now)

        self._remember_alert_inputs(st, forecast_cur, q_cur)
        self._remember_alert_inputs(nxt_start, forecast_next, q_next)

        self.live = {
            "updated_at": int(now),
            "tf": self.tf.key,
            "window": self.tf.window,
            "chainlink_feed": self.feed.status(),
            "current": {
                "start_ts": st,
                "end_ts": end,
                "slug": cur["slug"] if cur else None,
                "market_missing": not (cur and cur.get("up_token")),
                "elapsed": elapsed,
                "remaining": remaining,
                "up": up,
                "down": down,
                "price_at": price_at,
                "price_previous": price_previous,
                **self._price_to_beat(cur, fair_cur),
                "chainlink": {"spot": fair_cur["spot"], "twap": fair_cur["twap"]} if fair_cur else None,
                "spot": spot,
                "spot_open": spot_open,
                "spot_change": (spot - spot_open) if spot and spot_open else None,
                "leader": None if up is None else ("up" if up >= 0.5 else "down"),
                "forecast": forecast_cur,
            },
            "next": {
                "start_ts": nxt_start,
                "end_ts": self._end(nxt, nxt_start),
                "slug": nxt["slug"] if nxt else None,
                "up": next_up,
                "down": next_down,
                "price_at": next_price_at,
                "price_previous": next_previous,
                "forecast": forecast_next,
            },
            "alert": self.alert,
            "watch": strategies.watch_summary(self.watch),
        }
        self._enqueue_tick(
            now, st, nxt_start, prev, elapsed, cur, nxt, stream_ptb, bars,
            fresh_up, down if fresh_up is not None else None, fair_cur, fresh_next,
            next_down if fresh_next is not None else None, fair_next, forecast_cur, forecast_next,
            q_cur, q_next, snap, fresh_verdict, remaining)
        fetch_ptb = None
        if cur and cur.get("btc_price_source") != "gamma" and now - self._ptb_tried.get(st, 0) >= PRICE_TO_BEAT_RETRY:
            self._ptb_tried = {k: v for k, v in self._ptb_tried.items() if k >= st - self.tf.window}
            self._ptb_tried[st] = now
            fetch_ptb = cur
        return fetch_ptb

    def _enqueue_tick(self, now, st, nxt_start, prev, elapsed, cur, nxt, stream_ptb, bars,
                      up, down, fair_cur, next_up, next_down, fair_next, forecast_cur, forecast_next,
                      q_cur, q_next, snap, verdict, remaining) -> None:
        """Короткая запись тика и прогноза. Журнал стратегий сюда не входит."""
        shared_ops = []
        if self.is_shared_writer:
            series = self.feed.series
            since = max(self._chainlink_saved - 5, int(now) - 120)
            secs = sorted({t for kind in ("spot", "twap") for t in list(series[kind]) if t > since})
            if secs:
                rows = [(t, series["spot"].get(t), series["twap"].get(t)) for t in secs]
                shared_ops.append(lambda conn, rows=rows: db.insert_chainlink(conn, rows))
                self._chainlink_saved = secs[-1]
            if bars:
                closed = [b for b in bars[-5:] if b[0] + 60 <= now]
                if closed:
                    shared_ops.append(lambda conn, closed=closed: db.upsert_klines(conn, closed))

        ops = []
        if cur and stream_ptb and cur.get("btc_price_source") == "rtds":
            ops.append(lambda conn, start=st, px=stream_ptb: db.set_stream_price_to_beat(conn, start, px))
        if cur and up is not None:
            fair_p = fair_cur["p"] if fair_cur else None
            tick = (int(now), up, down, "live", fair_p)
            ops.append(lambda conn, start=st, tick=tick: db.insert_ticks(conn, start, [tick]))
        if verdict:
            ops.append(lambda conn, start=prev, verdict=verdict: db.set_provisional(conn, start, verdict))
        if prev not in self._summarized:
            self._summarized.add(prev)
            self._summarized = {s for s in self._summarized if s >= prev - 12 * self.tf.window}
            ops.append(lambda conn, start=prev: db.refresh_tick_summary(conn, start))
        if cur and elapsed < FORECAST_MAX_ELAPSED and forecast_cur["market"] is not None:
            ask = db.quote_side_ask(q_cur, forecast_cur.get("system"))
            ops.append(lambda conn, start=st, elapsed=elapsed, forecast=forecast_cur, snap=snap, ask=ask:
                       db.save_forecast(conn, start, elapsed, forecast["market"],
                                        (forecast["history"] or {}).get("p"), forecast["model"],
                                        forecast["system"], forecast["fair"], snap, ask))
            self._queue_feature(st, int(now), shared_ops)
        if nxt and remaining <= PRESTART_SECONDS and forecast_next["market"] is not None:
            pre = elapsed - (nxt_start - st)
            ask = db.quote_side_ask(q_next, forecast_next.get("system"))
            ops.append(lambda conn, start=nxt_start, pre=pre, forecast=forecast_next, snap=snap, ask=ask:
                       db.save_forecast(conn, start, pre, forecast["market"],
                                        (forecast["history"] or {}).get("p"), forecast["model"],
                                        forecast["system"], forecast["fair"], snap, ask))
            self._queue_feature(nxt_start, int(now), shared_ops)
        model_at = (self.predictor.model or {}).get("trained_at")
        ts = int(now)
        if cur and up is not None:
            ops.append(lambda conn, start=st, ts=ts, up=up, down=down, quotes=q_cur, forecast=forecast_cur, at=model_at:
                       db.insert_signal_tick(conn, start, ts, up, down, quotes, forecast, at))
        if nxt and next_up is not None:
            ops.append(lambda conn, start=nxt_start, ts=ts, up=next_up, down=next_down, quotes=q_next,
                       forecast=forecast_next, at=model_at:
                       db.insert_signal_tick(conn, start, ts, up, down, quotes, forecast, at))
        self._submit(shared_ops, ops)

    def _queue_feature(self, start: int, as_of: int, shared_ops: list) -> None:
        """Снимок на момент прогноза. Уже записанное имя не затирается, новое имя ещё может добавиться."""

        def snap(conn, start=start, as_of=as_of):
            db.snapshot_window_features(conn, start, as_of)

        shared_ops.append(snap)

    def _submit(self, shared_ops: list, ops: list) -> None:
        def run(conn, fns):
            for fn in fns:
                try:
                    fn(conn)
                except Exception:
                    log.exception("короткая запись %s", self.tf.key)

        if self.shared_writer is self.writer:
            both = shared_ops + ops
            if both:
                self.writer.submit(lambda conn, both=both: run(conn, both))
            return
        if shared_ops:
            self.shared_writer.submit(lambda conn, fns=shared_ops: run(conn, fns))
        if ops:
            self.writer.submit(lambda conn, fns=ops: run(conn, fns))

    def _kick_memory(self, now: float, start: int) -> None:
        cached = self._model_bar_cache
        # 5m тоже читает базу, если в памяти меньше прогрева: кэш из 150 минут бывает короче или с дырами.
        need_db = self.tf.bar != 60 or len(self.bars) < model_history_bars(self.tf)
        if need_db and not self._bars_refreshing and (not cached or now - cached[1] >= 30):
            self._bars_refreshing = True
            def refresh(now=now):
                try:
                    self._model_bars(now, allow_db=True)
                finally:
                    self._bars_refreshing = False
            _DB_POOL.submit(refresh)
        ctx = self._context_cache
        if not self._context_refreshing and (not ctx or now - ctx[0] >= 30):
            self._context_refreshing = True
            streak = streak_from_recent(self._recent, start, self.tf)
            def refresh_ctx(start=start, streak=streak, now=now):
                try:
                    self._refresh_context(start, streak, now)
                finally:
                    self._context_refreshing = False
            _DB_POOL.submit(refresh_ctx)

    def _refresh_context(self, start: int, streak: int, now: float) -> None:
        conn = _thread_connection(self._conn_path)
        shared = conn if self._shared_path == self._conn_path else _thread_connection(self._shared_path)
        try:
            ctx = context.current(conn, shared, self.context_tables, start, streak, now, self.tf)
        except Exception:
            log.exception("контекст %s", self.tf.key)
            return
        self._context_cache = (time.time(), ctx)

    def _context_now(self, start_ts: int, streak: int) -> dict:
        cached = self._context_cache
        if cached:
            ctx = dict(cached[1])
            ctx["streak"] = streak
            return ctx
        return {"streak": streak, "trends": [], "facts": [], "day": {}}

    async def _mids(self, tokens: list[str]) -> dict[str, float]:
        """Цены ставок. Сбой CLOB не должен оставлять на экране уже закончившееся окно."""
        if not tokens:
            return {}
        try:
            return await asyncio.wait_for(self.client.midpoints(tokens), PRICE_WAIT)
        except asyncio.TimeoutError:
            log.info("цены ставок %s не успели к сроку", self.tf.key)
            return {}
        except Exception as exc:
            log.info("цены ставок недоступны: %s", exc)
            return {}

    async def _quotes(self, tokens: list[str]) -> dict[str, dict]:
        """Bid и ask нужны только для сравнения стратегий: их сбой не должен ронять тик."""
        if not tokens:
            return {}
        try:
            return await asyncio.wait_for(self.client.quotes(tokens), PRICE_WAIT)
        except asyncio.TimeoutError:
            log.info("котировки %s не успели к сроку", self.tf.key)
            return {}
        except Exception as exc:
            log.info("котировки недоступны: %s", exc)
            return {}

    def _remember_alert_inputs(self, start: int, forecast: dict, quotes: dict) -> None:
        self._alert_cache[start] = (time.time(), forecast, quotes)
        stale = [k for k in self._alert_cache if k < start - 2 * self.tf.window]
        for key in stale:
            self._alert_cache.pop(key, None)

    async def _alert_from_cache(self) -> None:
        """Пока полный тик занят сетью, вход проверяется по прогнозу и цене прошлого тика."""
        watch = self.watch
        if not watch:
            return
        now = time.time()
        start = self.tf.window_start(now)
        pending = []
        for window_start in (start, self.tf.next_start(start)):
            if window_start in self._alerted:
                continue
            offset = int(now) - window_start
            if watch.get("kind") == "dip":
                if not dip_rules.entry_open(watch, offset, strategies.ENTRY_TOLERANCE):
                    continue
            else:
                entry = watch.get("entry")
                if entry is None or not (entry <= offset < entry + strategies.ENTRY_TOLERANCE):
                    continue
            cached = self._alert_cache.get(window_start)
            if not cached or now - cached[0] > 15:
                continue
            pending.append((window_start, cached[1], cached[2]))
        if pending:
            await self._watch_signal(int(now), pending)

    async def _watch_signal(self, ts: int, windows: list[tuple[int, dict, dict]]) -> None:
        """Сигнал отслеживаемой стратегии: первый тик в окне входа, либо тик, перепрыгнувший его."""
        if self.alert and ts >= self.alert["start_ts"] + ALERT_KEEP:
            self.alert = None
        w = self.watch
        if not w:
            return
        keep_after = ts - 2 * self.tf.window
        self._watch_offset = {s: o for s, o in self._watch_offset.items() if s >= keep_after}
        self._alerted = {s for s in self._alerted if s >= keep_after}
        for start, forecast, q in windows:
            offset = ts - start
            prev = self._watch_offset.get(start)
            self._watch_offset[start] = offset
            if start in self._alerted or (self.alert and self.alert["start_ts"] == start):
                continue
            if w.get("kind") == "dip":
                if not dip_rules.entry_open(w, offset, strategies.ENTRY_TOLERANCE):
                    continue
                sig = dip_rules.live_signal(
                    self._dip_open.get(start), self._dip_mid.get(start),
                    q.get("up", {}).get("ask"), q.get("down", {}).get("ask"), float(w["dip"]))
            else:
                sig = strategies.signal(
                    w, forecast, q.get("up", {}).get("ask"), q.get("down", {}).get("ask"), offset,
                    prev_offset=prev, catch_up=strategies.ALERT_CATCH_UP)
            if not sig:
                continue
            played = None if w.get("kind") == "dip" else strategies.played_move(
                await self._pool_call(self._move_samples, ts), sig["side"])
            if played:
                self._alerted.add(start)
                self.alert_skip = {"at": ts, "start_ts": start, "side": sig["side"], "reason": played}
                log.info("сигнал %s пропущен, %s", self.tf.key, played)
                continue
            self._alerted.add(start)
            self.alert = {**sig, "start_ts": start, "at": ts, "verified": w["verified"],
                          "tf": self.tf.key, "window": self.tf.window, "label": w["label"]}
            if self.live.get("tf") == self.tf.key:
                self.live = {**self.live, "alert": self.alert, "updated_at": ts}
            indicators = _alert_indicators(forecast)
            fresh = self._rsi_ema(ts)
            if fresh.get("rsi_1m") is not None:
                indicators.update(fresh)
            side, ask, p = sig["side"], sig["ask"], sig["p"]
            verified, label = w["verified"], w["label"]
            method, entry = w.get("method"), w.get("entry")
            self.writer.submit(lambda conn, start=start, ts=ts, side=side, ask=ask, p=p, verified=verified,
                               label=label, method=method, entry=entry, indicators=indicators: db.insert_alert(
                                   conn, start, ts, side, ask, p, verified, label, method, entry, indicators))
            log.info("сигнал стратегии %s «%s»: %s по %.2f (%s)", self.tf.key, w["label"], sig["side"], sig["ask"],
                     "подтверждена" if w["verified"] else "на проверке")
            self._spawn(self._dispatch_alert(start, ts, sig, w))
            if w["verified"] and not self.listeners and winsound:
                # Дашборд не открыт — звук на самом компьютере: сервер работает в сеансе пользователя.
                # time.sleep остановил бы цикл событий и все режимы сразу.
                for _ in range(3):
                    winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
                    await asyncio.sleep(0.35)
                winsound.PlaySound("SystemExclamation", winsound.SND_ALIAS | winsound.SND_ASYNC)

    async def _dispatch_alert(self, start: int, ts: int, sig: dict, strategy: dict) -> None:
        """Ставка по уже записанному уведомлению. Сеть биржи не держит цикл сигналов."""
        if not self.trader:
            return
        window = self._windows.get(start)
        if not window or not window.get("up_token") or not window.get("down_token"):
            window = await self.window(start)
        token = None
        if window:
            token = window.get("up_token") if sig["side"] == "up" else window.get("down_token")
        await self.trader.on_alert({
            "tf": self.tf.key, "start_ts": start, "at": ts, "side": sig["side"],
            "ask": sig["ask"], "p": sig["p"], "verified": bool(strategy.get("verified")),
            "label": strategy.get("label"), "method": strategy.get("method"),
            "entry": strategy.get("entry"), "token_id": token,
        })

    def _move_samples(self, now: int) -> list[tuple[int, float]]:
        """Chainlink за 30 минут; если потока не хватает — минутные закрытия Binance."""
        since = now - strategies.PLAYED_LOOKBACK
        shared = _thread_connection(self._shared_path)
        rows = shared.execute(
            """SELECT ts, spot FROM chainlink_ticks
               WHERE ts >= ? AND ts <= ? AND spot > 0 ORDER BY ts""",
            (since, now),
        ).fetchall()
        if len(rows) >= 30 and rows[-1][0] - rows[0][0] >= strategies.PLAYED_MIN_SPAN:
            return [(r[0], r[1]) for r in rows]
        bars = shared.execute(
            """SELECT ts, close FROM klines
               WHERE ts >= ? AND ts < ? AND close > 0 ORDER BY ts""",
            (since, now),
        ).fetchall()
        return [(r[0], r[1]) for r in bars]

    def _safe_advice(self, start: int, forecast: dict, up: float | None, down: float | None,
                     up_ask: float | None, down_ask: float | None, remaining: int | None,
                     offset: int, bias: dict | None, now: float) -> dict:
        """Сбой совета не должен обрывать тик: иначе цена и прогноз на экране замирают."""
        try:
            return self._advice(start, forecast, up, down, up_ask, down_ask, remaining, offset, bias, now)
        except Exception:
            log.exception("совет %s не посчитан", self.tf.key)
            from app.i18n import tr
            return {"action": "skip", "title": tr("No advice"),
                    "reason": tr("the advice calculation failed"), "votes": {}}

    def _advice(self, start: int, forecast: dict, up: float | None, down: float | None, up_ask: float | None,
                down_ask: float | None, remaining: int | None, offset: int, bias: dict | None, now: float) -> dict:
        verified = bool(self.strategy and self.strategy.get("verified"))
        level = (self.edge_level or {}).get("level")
        advice = advise(forecast, up, down, remaining, bias,
                        signal_level=level, prefer_market=self.prefer_market and not verified)
        prev = self._entry_offset.get(start)
        if verified:
            advice = strategies.apply(advice, self.strategy, forecast, up_ask, down_ask, offset,
                                      prev_offset=prev, catch_up=strategies.ALERT_CATCH_UP)
        self._entry_offset[start] = offset
        self._entry_offset = {k: v for k, v in self._entry_offset.items() if k >= start - 2 * self.tf.window}
        advice["strategy"] = self.strategy_summary
        advice = self.keeper.apply(start, advice, now)
        advice["threshold"] = threshold(
            advice, {"up": up_ask, "down": down_ask}, self.calibration, self.calibration_prestart)
        from app.i18n import tr
        cushion = tr("no price cushion")
        reason = advice.get("reason") or ""
        if (advice.get("threshold") or {}).get("thin_edge") and cushion not in reason and "запаса в цене нет" not in reason:
            advice["reason"] = reason.rstrip() + " — " + cushion
        return advice

    def _sigma_1m(self, now: float) -> float | None:
        """σ минутной лог-доходности BTC по последним 60 закрытым свечам Binance."""
        closes = [b[4] for b in self.bars if b[0] + 60 <= now][-61:]
        if len(closes) < 30:
            return None
        sigma = float(np.std(np.diff(np.log(closes))))
        return sigma if np.isfinite(sigma) and sigma > 0 else None

    @staticmethod
    def _price_to_beat(cur: dict | None, fair_cur: dict | None) -> dict:
        """TWAP на старте из Gamma; пока его нет — из потока Chainlink, иначе спот crypto-price."""
        if cur and cur.get("btc_price_source") == "gamma":
            return {"price_to_beat": cur["price_to_beat"], "price_to_beat_source": "gamma"}
        if fair_cur and fair_cur.get("ptb_source") == "rtds":
            return {"price_to_beat": fair_cur["ptb"], "price_to_beat_source": "rtds"}
        return {"price_to_beat": cur.get("price_to_beat") if cur else None,
                "price_to_beat_source": cur.get("btc_price_source") if cur else None}

    async def _fetch_price_to_beat(self, window: dict) -> None:
        """Рынок резолвится по TWAP; его цену на старте Gamma публикует с задержкой.
        До этого показываем спотовую цену Chainlink из crypto-price как ориентир.
        Выполняется отдельной задачей: тик сборщика ждать сетевых повторов не должен."""
        start = window["start_ts"]
        try:
            fetched = await self.resolve_client.event(start, self.tf)
            if fetched and fetched["price_to_beat"] is not None:
                row = fetched
                self.writer.submit(lambda conn, row=row: db.upsert_windows(conn, [row]))
                window["price_to_beat"] = fetched["price_to_beat"]
                window["btc_price_source"] = fetched.get("btc_price_source") or "gamma"
                return
            if window.get("price_to_beat") is None:
                price = await self.resolve_client.crypto_price(start, self.tf)
                if price and price["open"] is not None:
                    open_px = price["open"]
                    self.writer.submit(lambda conn, start=start, open_px=open_px:
                                       db.set_btc_prices(conn, start, open_px, None, "chainlink"))
                    window["price_to_beat"] = open_px
                    window["btc_price_source"] = "chainlink"
        except Exception as exc:
            log.info("цена на старте %s пока недоступна: %s", window["slug"], exc)

    def _rsi_ema(self, as_of: int) -> dict:
        """RSI по свечам, которые уже лежат в памяти. Длинный ряд из базы тик не читает."""
        bucket = int(as_of) // 60
        cached = self._rsi_cache
        if cached and cached[0] == bucket:
            return cached[1]
        bars = [b for b in self.bars if b[0] + 60 <= as_of]
        try:
            snap = rsi_ema_snapshot([b[0] for b in bars], [b[4] for b in bars], as_of, RSI_EMA_SHORT_SPECS)
        except Exception:
            log.exception("RSI/EMA %s", self.tf.key)
            return {}
        if cached and cached[1]:
            merged = dict(cached[1])
            for key, value in snap.items():
                if value is not None:
                    merged[key] = value
            snap = merged
        self._rsi_cache = (bucket, snap)
        return snap

    def _model_bars(self, now: float, allow_db: bool = False) -> tuple[list, list, list] | None:
        """Бары режима для признаков: живой хвост, а если его короче прогрева — ряд из базы.

        На часе и дне ряд длиннее: старший RSI и MACD должны успеть прогреться.
        Готовый ряд из базы держится 30 секунд — ход внутри окна модель и так берёт из спота.
        """
        bar = self.tf.bar
        need_bars = model_history_bars(self.tf)
        if bar == 60 and len(self.bars) >= need_bars and not allow_db:
            return [b[0] for b in self.bars], [b[1] for b in self.bars], [b[4] for b in self.bars]
        need = max(need_bars * bar, 2 * self.tf.window + 10 * bar)
        from_ts = int(now) - need
        cached = self._model_bar_cache
        if cached and cached[0] <= from_ts and now - cached[1] < 30:
            return cached[2]
        if not allow_db:
            return cached[2] if cached else None
        try:
            rows = db.klines_range(_thread_connection(self._shared_path), from_ts, int(now))
        except Exception:
            log.exception("свечи модели %s", self.tf.key)
            return cached[2] if cached else None
        if self.bars:
            last = rows[-1][0] if rows else 0
            rows = list(rows) + [b for b in self.bars if b[0] > last]
        if bar == 60:
            if len(rows) < need_bars:
                return cached[2] if cached else None
            packed = ([r[0] for r in rows], [r[1] for r in rows], [r[4] for r in rows])
        else:
            if len(rows) < 200:
                return cached[2] if cached else None
            ts, opens, closes = resample([r[0] for r in rows], [r[1] for r in rows], [r[4] for r in rows], bar)
            if len(ts) < need_bars:
                return cached[2] if cached else None
            packed = (ts.tolist(), opens.tolist(), closes.tolist())
        self._model_bar_cache = (from_ts, now, packed)
        return packed

    def forecast(self, start_ts: int, elapsed: int, spot: float | None, market_up: float | None,
                 recent: list[dict]) -> dict:
        streak = streak_from_recent(recent, start_ts, self.tf)
        history = self.predictor.history_probability(start_ts, streak)
        model_p = None
        bars = self._model_bars(time.time()) if spot else None
        if spot and bars is None and not self._bars_blank_logged:
            log.info("модель %s: ряда баров ещё нет (в памяти %d)", self.tf.key, len(self.bars))
            self._bars_blank_logged = True
        elif bars:
            self._bars_blank_logged = False
        if bars:
            try:
                model_p = self.predictor.model_probability(*bars, start_ts, elapsed, spot, streak)
            except Exception:
                log.exception("ошибка модели %s", self.tf.key)
        try:
            system_p = self.predictor.system_probability(market_up, model_p, elapsed)
        except Exception:
            log.exception("ошибка системы %s", self.tf.key)
            system_p = model_p
        try:
            ctx = self._context_now(start_ts, streak)
        except Exception:
            log.exception("ошибка контекста %s", self.tf.key)
            ctx = {}
        return {"market": market_up, "history": history, "model": model_p, "system": system_p, "streak": streak,
                "context": ctx}

    async def _gamma_events(self, starts: list[int]) -> list[dict]:
        """Сбой Gamma не отменяет проверку CLOB и закрытие прогнозов."""
        if not starts:
            return []
        try:
            return await self.resolve_client.events_by_starts(starts, self.tf)
        except Exception as exc:
            log.info("Gamma для исходов %s недоступна: %s", self.tf.key, exc)
            return []

    def _windows_needing_price(self, now: int) -> list[int]:
        price_lookback = max(6 * 3600, 2 * self.tf.window)
        conn = _thread_connection(self._conn_path)
        return [r[0] for r in conn.execute(
            """SELECT start_ts FROM windows WHERE outcome IN ('up', 'down')
               AND (final_price IS NULL OR btc_price_source NOT IN ('gamma', 'binance'))
               AND end_ts <= ? AND end_ts >= ? ORDER BY start_ts DESC LIMIT 20""",
            (now, now - price_lookback),
        ).fetchall()]

    def _store_resolved(self, rows: list[dict]) -> dict[int, str]:
        found = {r["start_ts"]: r["outcome"] for r in rows if r["outcome"] != "pending"}
        self.writer.submit(lambda conn, rows=rows: db.upsert_windows(conn, rows))
        return found

    def _settle_resolved_window(self, start: int, outcome: str) -> None:
        def job(conn, start=start, outcome=outcome):
            db.set_outcome(conn, start, outcome)
            db.refresh_tick_summary(conn, start)
            db.settle_strategy_calls(conn, start)
            db.settle_alerts(conn, start)
        self.writer.submit(job)

    def _settle_books(self) -> None:
        """Короткие записи в очередь писателя. Тик цены эту работу не ждёт."""
        def step(fn):
            self.writer.submit(fn)

        step(db.settle_forecasts)
        step(db.settle_strategy_calls)
        step(db.settle_alerts)

        def snaps(conn):
            shared = conn if self._shared_path == self._conn_path else _thread_connection(self._shared_path)
            db.backfill_alert_snapshots(conn, shared)

        def rsi(conn):
            shared = conn if self._shared_path == self._conn_path else _thread_connection(self._shared_path)
            db.backfill_rsi_ema(conn, shared)

        step(snaps)
        step(rsi)
        if self.trader:
            def settle_trader(conn):
                try:
                    self.trader.settle_resolved(self.tf.key, conn)
                except Exception:
                    log.exception("закрытие автоставок %s", self.tf.key)
            step(settle_trader)

    def _pending(self, now: int):
        return db.pending_windows(_thread_connection(self._conn_path), now)

    def _one_window(self, start: int):
        return db.get_window(_thread_connection(self._conn_path), start)

    async def resolve_pending(self) -> None:
        now = int(time.time())
        pending = await self._pool_call(self._pending, now)
        need_price = await self._pool_call(self._windows_needing_price, now)
        resolved: dict[int, str] = {}
        if pending:
            rows = await self._gamma_events(pending[-100:])
            resolved.update(self._store_resolved(rows))

            # Gamma закрывает окно с задержкой; флаг winner в CLOB бывает раньше.
            # Смотрим по end_ts, а не по start_ts — иначе длинные окна выпадают из проверки.
            still = [s for s in pending if s not in resolved][-CLOB_CHECK_WINDOWS:]
            # Дольше шести секунд этот проход сеть не держит: остаток закроет следующий.
            deadline = time.monotonic() + 6
            for s in still:
                if time.monotonic() >= deadline:
                    break
                w = await self._pool_call(self._one_window, s)
                if not w or not w.get("condition_id") or w["end_ts"] < now - 2 * 3600:
                    continue
                try:
                    winner = await self.resolve_client.clob_winner(w["condition_id"])
                except Exception as exc:
                    log.info("CLOB для %s недоступен: %s", w["slug"], exc)
                    continue
                if winner:
                    self._settle_resolved_window(s, winner)
                    resolved[s] = winner
            for start, outcome in resolved.items():
                self._remember_outcome(start, outcome)
            if resolved:
                log.info("исходы %s зафиксированы: %s", self.tf.key, ", ".join(
                    f"{time.strftime('%H:%M', time.gmtime(s))}={o}" for s, o in sorted(resolved.items())))

        # TWAP-цены (priceToBeat, finalPrice) Gamma дописывает позже исхода — дозапрашиваем.
        need_price = [s for s in need_price if s not in resolved]
        if need_price:
            price_rows = await self._gamma_events(need_price)
            self.writer.submit(lambda conn, price_rows=price_rows: db.upsert_windows(conn, price_rows))
        self._settle_books()
        if now - self.predictor.tables_at >= TABLES_REFRESH:
            await self._pool_call(self._refresh_tables)

    def _refresh_tables(self) -> None:
        conn = db.connect(self.tf.db_path, shared=False)
        try:
            self.predictor.refresh_tables(conn)
        finally:
            conn.close()
