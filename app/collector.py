"""Живой сборщик: текущее окно раз в 3 секунды, фиксация исходов прошлых окон.

На каждый режим (`Timeframe`) — свой экземпляр. Свечи Binance и поток Chainlink общие:
только сборщик 5m пишет их в основную базу; остальные читают из неё и из общего кэша баров.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time

import httpx

import numpy as np

try:
    import winsound
except ImportError:
    winsound = None

from app import context, db, fair, journal, strategies
from app.advice import DecisionKeeper, advise, threshold
from app.binance import SYMBOL, fetch_klines
from app.chainlink import ChainlinkFeed
from app.model import RSI_EMA_FIELDS, Predictor, model_history_bars, resample, streak_from_recent
from app.polymarket import PolymarketClient
from app.timeframes import TF_5M, Timeframe

log = logging.getLogger("collector")

TICK_SECONDS = 3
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
                 trader=None, writes_shared: bool | None = None):
        self.tf = tf
        # None — прежняя проверка «это пятиминутный BTC». Явный флаг пишет свечи только своего актива.
        self._writes_shared = writes_shared
        self.conn = conn
        self.shared = shared
        self.client = client
        self.resolve_client = resolve_client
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
        if tf.key == "1h":
            self.watch: dict | None = strategies.hour_stub()
        else:
            self.watch = strategies.frozen_stub()
        self.alert: dict | None = None  # её сигнал в момент входа
        self.listeners = 0              # открытые вкладки дашборда, слушающие /api/alerts
        self.live: dict = {}
        self._tasks: set[asyncio.Task] = set()
        self.bars: list[tuple] = []     # минутные свечи (как у Binance)
        self._model_bar_cache = None    # (from_ts, built_at, (ts, open, close)) — старший RSI не пересчитывать каждый тик
        self._rsi_cache = None          # (минута, снимок) для часа и дня
        self._windows: dict[int, dict] = {}
        self._ptb_tried: dict[int, float] = {}
        self._summarized: set[int] = set()
        self._watch_offset: dict[int, int] = {}  # последний offset по окну — для ловли пропуска −10 с
        self._entry_offset: dict[int, int] = {}  # то же для совета по подтверждённой стратегии
        self._alerted: set[int] = set()          # окна, по которым уже слали уведомление
        self.alert_skip: dict | None = None      # последний пропуск: ход уже отыгран
        # Прогноз и котировки последнего тика: сигнал не ждёт, пока текущий тик дойдёт до CLOB.
        self._alert_cache: dict[int, tuple[float, dict, dict]] = {}

    @property
    def is_shared_writer(self) -> bool:
        if self._writes_shared is not None:
            return self._writes_shared
        return self.tf is TF_5M

    async def run(self) -> None:
        while True:
            started = time.time()
            try:
                await self.tick()
            except Exception:
                log.exception("ошибка тика сборщика %s", self.tf.key)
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
        """Отдельная задача со своим клиентом: медленные Gamma и CLOB не должны задерживать тики."""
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
        w = self._windows.get(start_ts)
        if w and w.get("up_token"):
            return w
        w = db.get_window(self.conn, start_ts)
        if not w or not w.get("up_token"):
            try:
                fetched = await self.client.event(start_ts, self.tf)
            except Exception as exc:
                log.info("окно %s %s недоступно: %s", self.tf.key, start_ts, exc)
                fetched = None
            if fetched:
                db.upsert_windows(self.conn, [fetched])
                w = db.get_window(self.conn, start_ts)
        if w:
            self._windows[start_ts] = w
            for old in [k for k in self._windows if k < start_ts - 2 * self.tf.window]:
                self._windows.pop(old, None)
        return w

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
        nxt_prev = (self.live.get("next") or {}) if self.live.get("tf") == self.tf.key else {}
        nxt = dict(nxt_prev) if nxt_prev.get("start_ts") == nxt_start else {"up": None}
        nxt.update(start_ts=nxt_start, end_ts=self.tf.next_start(nxt_start))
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
        if self.is_shared_writer:
            self._save_chainlink(now)

        if bars:
            self.bars = bars
        sigma_1m = self._sigma_1m(now)
        fair_cur = fair_next = None
        stream_ptb = self.feed.at("twap", st) or db.chainlink_twap_at(self.shared, st)
        if cur and stream_ptb and cur.get("btc_price_source") not in ("gamma", "rtds"):
            db.set_stream_price_to_beat(self.conn, st, stream_ptb)
            cur.update(price_to_beat=stream_ptb, btc_price_source="rtds")
        if self.feed.alive:
            source = cur.get("btc_price_source") if cur else None
            known_ptb = cur["price_to_beat"] if source in ("gamma", "rtds") else None
            fair_cur = fair.current(self.feed, st, sigma_1m, known_ptb, source, end, self.tf)
            fair_next = fair.upcoming(self.feed, nxt_start, sigma_1m)

        up = down = None
        if cur and cur["up_token"] in mids:
            up = mids[cur["up_token"]]
            down = mids.get(cur["down_token"], round(1 - up, 4))
            db.insert_ticks(self.conn, st, [(int(now), up, down, "live", fair_cur["p"] if fair_cur else None)])

        if watch_prev and prev_w["up_token"] in mids:
            prev_up = mids[prev_w["up_token"]]
            verdict = "up" if prev_up >= PROVISIONAL_THRESHOLD else "down" if prev_up <= 1 - PROVISIONAL_THRESHOLD else None
            if verdict and verdict != prev_w.get("provisional"):
                db.set_provisional(self.conn, prev, verdict)
                prev_w["provisional"] = verdict
                log.info("предварительный исход %s %s: %s (цена Up %.3f)",
                         self.tf.key, time.strftime("%H:%M", time.gmtime(prev)), verdict, prev_up)

        if self.is_shared_writer and bars:
            closed = [b for b in bars[-5:] if b[0] + 60 <= now]
            if closed:
                db.upsert_klines(self.shared, closed)
        spot = self.bars[-1][4] if self.bars else None
        spot_open = next((b[1] for b in self.bars if b[0] == st), None)
        if spot_open is None:
            spot_open = db.kline_open(self.shared, st)

        if cur and cur.get("btc_price_source") != "gamma" and now - self._ptb_tried.get(st, 0) >= PRICE_TO_BEAT_RETRY:
            self._ptb_tried = {k: v for k, v in self._ptb_tried.items() if k >= st - self.tf.window}
            self._ptb_tried[st] = now
            self._spawn(self._fetch_price_to_beat(cur))

        if prev not in self._summarized:
            db.refresh_tick_summary(self.conn, prev)
            self._summarized.add(prev)
            self._summarized = {s for s in self._summarized if s >= prev - 12 * self.tf.window}

        recent = db.recent_windows(self.conn, 12)
        forecast_cur = self.forecast(st, elapsed, spot, up, recent)
        forecast_cur["fair"] = fair_cur["p"] if fair_cur else None
        forecast_cur["fair_info"] = fair_cur
        snap = self._rsi_ema(int(now))
        forecast_cur["rsi_ema"] = snap
        if cur and elapsed < FORECAST_MAX_ELAPSED and forecast_cur["market"] is not None:
            db.save_forecast(self.conn, st, elapsed, forecast_cur["market"],
                             (forecast_cur["history"] or {}).get("p"), forecast_cur["model"],
                             forecast_cur["system"], forecast_cur["fair"], snap)

        next_up = mids.get(nxt["up_token"]) if nxt else None
        next_down = mids.get(nxt["down_token"]) if nxt else None
        forecast_next = self.forecast(nxt_start, 0, spot, next_up, recent)
        forecast_next["fair"] = fair_next["p"] if fair_next else None
        forecast_next["fair_info"] = fair_next
        forecast_next["rsi_ema"] = snap
        if nxt and remaining <= PRESTART_SECONDS and forecast_next["market"] is not None:
            db.save_forecast(self.conn, nxt_start, elapsed - (nxt_start - st), forecast_next["market"],
                             (forecast_next["history"] or {}).get("p"), forecast_next["model"],
                             forecast_next["system"], forecast_next["fair"], snap)

        def quotes(w: dict | None) -> dict:
            return {side: book.get(w[f"{side}_token"]) or {} for side in ("up", "down")} if w else {}

        q_cur, q_next = quotes(cur), quotes(nxt)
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
        await self._watch_signal(ts, [(st, forecast_cur, q_cur), (nxt_start, forecast_next, q_next)])

        model_at = (self.predictor.model or {}).get("trained_at")
        if cur and up is not None:
            db.insert_signal_tick(self.conn, st, ts, up, down, q_cur, forecast_cur, model_at)
            journal.record_window_entry(self.conn, st, ts - st, forecast_cur, q_cur, self.tf.entries, self.tf)
        if nxt and next_up is not None:
            db.insert_signal_tick(self.conn, nxt_start, ts, next_up, next_down, q_next, forecast_next, model_at)
            journal.record_window_entry(
                self.conn, nxt_start, ts - nxt_start, forecast_next, q_next, self.tf.entries, self.tf)

        self.live = {
            "updated_at": int(now),
            "tf": self.tf.key,
            "window": self.tf.window,
            "chainlink_feed": self.feed.status(),
            "current": {
                "start_ts": st,
                "end_ts": end,
                "slug": cur["slug"] if cur else None,
                "elapsed": elapsed,
                "remaining": remaining,
                "up": up,
                "down": down,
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
                "forecast": forecast_next,
            },
            "alert": self.alert,
            "watch": strategies.watch_summary(self.watch),
        }

    async def _mids(self, tokens: list[str]) -> dict[str, float]:
        """Цены ставок. Сбой CLOB не должен оставлять на экране уже закончившееся окно."""
        if not tokens:
            return {}
        try:
            return await self.client.midpoints(tokens)
        except Exception as exc:
            log.info("цены ставок недоступны: %s", exc)
            return {}

    async def _quotes(self, tokens: list[str]) -> dict[str, dict]:
        """Bid и ask нужны только для сравнения стратегий: их сбой не должен ронять тик."""
        if not tokens:
            return {}
        try:
            return await self.client.quotes(tokens)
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
        entry = None if not watch else watch.get("entry")
        if entry is None:
            return
        now = time.time()
        start = self.tf.window_start(now)
        pending = []
        for window_start in (start, self.tf.next_start(start)):
            if window_start in self._alerted:
                continue
            offset = int(now) - window_start
            if not (entry <= offset < entry + strategies.ENTRY_TOLERANCE):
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
            sig = strategies.signal(
                w, forecast, q.get("up", {}).get("ask"), q.get("down", {}).get("ask"), offset,
                prev_offset=prev, catch_up=strategies.ALERT_CATCH_UP)
            if not sig:
                continue
            played = strategies.played_move(self._move_samples(ts), sig["side"])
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
            db.insert_alert(self.conn, start, ts, sig["side"], sig["ask"], sig["p"],
                            w["verified"], w["label"], w.get("method"), w.get("entry"),
                            indicators)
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
        rows = self.shared.execute(
            """SELECT ts, spot FROM chainlink_ticks
               WHERE ts >= ? AND ts <= ? AND spot > 0 ORDER BY ts""",
            (since, now),
        ).fetchall()
        if len(rows) >= 30 and rows[-1][0] - rows[0][0] >= strategies.PLAYED_MIN_SPAN:
            return [(r[0], r[1]) for r in rows]
        bars = self.shared.execute(
            """SELECT ts, close FROM klines
               WHERE ts >= ? AND ts < ? AND close > 0 ORDER BY ts""",
            (since, now),
        ).fetchall()
        return [(r[0], r[1]) for r in bars]

    def _save_chainlink(self, now: float) -> None:
        """Дописывает в базу секунды потока Chainlink, пришедшие с прошлого тика (с запасом на опоздавшие)."""
        series = self.feed.series
        since = max(self._chainlink_saved - 5, int(now) - 120)
        secs = sorted({t for kind in ("spot", "twap") for t in series[kind] if t > since})
        if secs:
            db.insert_chainlink(self.shared, [(t, series["spot"].get(t), series["twap"].get(t)) for t in secs])
            self._chainlink_saved = secs[-1]

    def _safe_advice(self, start: int, forecast: dict, up: float | None, down: float | None,
                     up_ask: float | None, down_ask: float | None, remaining: int | None,
                     offset: int, bias: dict | None, now: float) -> dict:
        """Сбой совета не должен обрывать тик: иначе цена и прогноз на экране замирают."""
        try:
            return self._advice(start, forecast, up, down, up_ask, down_ask, remaining, offset, bias, now)
        except Exception:
            log.exception("совет %s не посчитан", self.tf.key)
            return {"action": "skip", "title": "Нет совета", "reason": "расчёт совета не удался", "votes": {}}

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
        if (advice.get("threshold") or {}).get("thin_edge") and "запаса в цене нет" not in (advice.get("reason") or ""):
            advice["reason"] = (advice.get("reason") or "").rstrip() + " — запаса в цене нет"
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
                db.upsert_windows(self.conn, [fetched])
                window["price_to_beat"] = fetched["price_to_beat"]
                window["btc_price_source"] = fetched.get("btc_price_source") or "gamma"
                return
            if window.get("price_to_beat") is None:
                price = await self.resolve_client.crypto_price(start, self.tf)
                if price and price["open"] is not None:
                    db.set_btc_prices(self.conn, start, price["open"], None, "chainlink")
                    window["price_to_beat"] = price["open"]
                    window["btc_price_source"] = "chainlink"
        except Exception as exc:
            log.info("цена на старте %s пока недоступна: %s", window["slug"], exc)

    def _rsi_ema(self, as_of: int) -> dict:
        """RSI и зазор до EMA по уже закрытым свечам. Сбой чтения не роняет тик.

        На часе и дне к минутным полям добавляются час, 4 часа и сутки. Этот ряд
        пересчитывается раз в минуту: 120 дней свечей на каждом тике не читаем.
        """
        long = self.tf.indicator_seconds > self.tf.bar
        bucket = int(as_of) // 60
        if long and self._rsi_cache and self._rsi_cache[0] == bucket:
            return self._rsi_cache[1]
        try:
            snap = db.rsi_ema_at(self.shared, as_of, self.bars, long=long)
        except Exception:
            log.exception("RSI/EMA %s", self.tf.key)
            return {}
        if long:
            self._rsi_cache = (bucket, snap)
        return snap

    def _model_bars(self, now: float) -> tuple[list, list, list] | None:
        """Бары режима для признаков: из основной базы + живой хвост; для 5m — только живые минутки.

        На часе и дне ряд длиннее: старший RSI и MACD должны успеть прогреться.
        Готовый ряд держится 30 секунд — ход внутри окна модель и так берёт из спота.
        """
        bar = self.tf.bar
        if self.tf.bar == 60:
            if len(self.bars) < 100:
                return None
            return [b[0] for b in self.bars], [b[1] for b in self.bars], [b[4] for b in self.bars]
        need_bars = model_history_bars(self.tf)
        need = max(need_bars * bar, 2 * self.tf.window + 10 * bar)
        from_ts = int(now) - need
        cached = self._model_bar_cache
        if cached and cached[0] <= from_ts and now - cached[1] < 30:
            return cached[2]
        rows = db.klines_range(self.shared, from_ts, int(now))
        if self.bars:
            last = rows[-1][0] if rows else 0
            rows = list(rows) + [b for b in self.bars if b[0] > last]
        if len(rows) < 200:
            return None
        ts, opens, closes = resample([r[0] for r in rows], [r[1] for r in rows], [r[4] for r in rows], bar)
        if len(ts) < need_bars:
            return None
        packed = (ts.tolist(), opens.tolist(), closes.tolist())
        self._model_bar_cache = (from_ts, now, packed)
        return packed

    def forecast(self, start_ts: int, elapsed: int, spot: float | None, market_up: float | None,
                 recent: list[dict]) -> dict:
        streak = streak_from_recent(recent, start_ts, self.tf)
        history = self.predictor.history_probability(start_ts, streak)
        model_p = None
        bars = self._model_bars(time.time()) if spot else None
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
            ctx = context.current(self.conn, self.shared, self.context_tables, start_ts, streak,
                                  time.time(), self.tf)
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

    async def resolve_pending(self) -> None:
        now = int(time.time())
        pending = db.pending_windows(self.conn, now)
        price_lookback = max(6 * 3600, 2 * self.tf.window)
        # Закрытые окна, у которых ещё нет TWAP-цен из Gamma.
        need_price = [r[0] for r in self.conn.execute(
            """SELECT start_ts FROM windows WHERE outcome IN ('up', 'down')
               AND (final_price IS NULL OR btc_price_source NOT IN ('gamma', 'binance'))
               AND end_ts <= ? AND end_ts >= ? ORDER BY start_ts DESC LIMIT 20""",
            (now, now - price_lookback),
        ).fetchall()]
        resolved: dict[int, str] = {}
        if pending:
            rows = await self._gamma_events(pending[-100:])
            db.upsert_windows(self.conn, rows)
            resolved.update({r["start_ts"]: r["outcome"] for r in rows if r["outcome"] != "pending"})

            # Gamma закрывает окно с задержкой; флаг winner в CLOB бывает раньше.
            # Смотрим по end_ts, а не по start_ts — иначе длинные окна выпадают из проверки.
            still = [s for s in pending if s not in resolved][-CLOB_CHECK_WINDOWS:]
            for s in still:
                w = db.get_window(self.conn, s)
                if not w or not w.get("condition_id") or w["end_ts"] < now - 2 * 3600:
                    continue
                try:
                    winner = await self.resolve_client.clob_winner(w["condition_id"])
                except Exception as exc:
                    log.info("CLOB для %s недоступен: %s", w["slug"], exc)
                    continue
                if winner:
                    db.set_outcome(self.conn, s, winner)
                    resolved[s] = winner

            for s in resolved:
                db.refresh_tick_summary(self.conn, s)
                db.settle_strategy_calls(self.conn, s)
                db.settle_alerts(self.conn, s)
            if resolved:
                log.info("исходы %s зафиксированы: %s", self.tf.key, ", ".join(
                    f"{time.strftime('%H:%M', time.gmtime(s))}={o}" for s, o in sorted(resolved.items())))

        # TWAP-цены (priceToBeat, finalPrice) Gamma дописывает позже исхода — дозапрашиваем.
        need_price = [s for s in need_price if s not in resolved]
        if need_price:
            db.upsert_windows(self.conn, await self._gamma_events(need_price))
        db.settle_forecasts(self.conn)
        db.settle_strategy_calls(self.conn)
        db.settle_alerts(self.conn)
        db.backfill_alert_snapshots(self.conn, self.shared)
        db.backfill_rsi_ema(self.conn, self.shared)
        if self.trader:
            try:
                self.trader.settle_resolved(self.tf.key, self.conn)
            except Exception:
                log.exception("закрытие автоставок %s", self.tf.key)
        if now - self.predictor.tables_at >= TABLES_REFRESH:
            await asyncio.to_thread(self._refresh_tables)

    def _refresh_tables(self) -> None:
        conn = db.connect(self.tf.db_path, shared=False)
        try:
            self.predictor.refresh_tables(conn)
        finally:
            conn.close()
