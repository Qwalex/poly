"""Публичные API Polymarket (Gamma, CLOB, crypto-price) для серий BTC Up/Down (режимы — app/timeframes.py)."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any

import httpx

from app.timeframes import NEW_YORK, TF_5M, Timeframe

log = logging.getLogger(__name__)

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
CRYPTO_PRICE = "https://polymarket.com/api/crypto/crypto-price"

# crypto-price отвечает "Timestamp too old" для окон старше 30 дней.
CRYPTO_PRICE_MAX_AGE = 30 * 86400
SERIES_PAGE = 100  # больше Gamma за один запрос не отдаёт
# Одновременные тики 22 режимов собираются в один запрос, а не в 22 рукопожатия.
_COALESCE_S = 0.08
_GAMMA_BATCH = 20


def start_from_slug(slug: str) -> int:
    return int(slug.rsplit("-", 1)[1])


def _iso_ts(value: Any) -> int | None:
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def _iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


MONTHS = ("january", "february", "march", "april", "may", "june", "july", "august", "september", "october",
          "november", "december")
_MONTH = "(" + "|".join(MONTHS) + ")"
# bitcoin-up-or-down-may-28-1-am-et-candle, bitcoin-up-or-down-october-15-2026-1pm-et
HOURLY_SLUG = re.compile(_MONTH + r"-(\d{1,2})(?:-(\d{4}))?-(\d{1,2})-?(am|pm)-et")
# bitcoin-up-or-down-on-march-15-noon, bitcoin-up-or-down-on-june-1-2026 (дата — день конца окна)
DAILY_SLUG = re.compile(r"-on-" + _MONTH + r"-(\d{1,2})(?:-(\d{4}))?")


def _legacy_start(slug: str, tf: Timeframe, year_hint: int) -> int | None:
    """Старт окна по текстовому slug: даты в Gamma у старых событий округлены и неточны."""
    m = (DAILY_SLUG if tf.noon_et else HOURLY_SLUG).search(slug)
    if not m:
        return None
    month, day = MONTHS.index(m.group(1)) + 1, int(m.group(2))
    year = int(m.group(3)) if m.group(3) else year_hint
    try:
        if tf.noon_et:
            return tf.prev_start(int(datetime(year, month, day, 12, tzinfo=NEW_YORK).timestamp()))
        hour = int(m.group(4)) % 12 + (12 if m.group(5) == "pm" else 0)
        return int(datetime(year, month, day, hour, tzinfo=NEW_YORK).timestamp())
    except ValueError:
        return None


def _loads(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return default
    return value


def _float(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def parse_event(event: dict, tf: Timeframe = TF_5M, legacy: bool = False) -> dict | None:
    """Сводит событие Gamma к строке таблицы `windows`.

    legacy — событие старого формата из выгрузки по серии (текстовый slug вида
    bitcoin-up-or-down-october-15-2026-1pm-et): старт берётся из eventStartTime или из конца окна."""
    slug = event.get("slug") or ""
    if not event.get("markets"):
        return None
    market = event["markets"][0]
    if slug.startswith(tf.slug_prefix):
        start = start_from_slug(slug)
        end = tf.next_start(start)
    elif legacy:
        end = _iso_ts(market.get("endDate") or event.get("endDate"))
        start = _iso_ts(market.get("eventStartTime") or event.get("startTime"))
        if start is not None and tf.window_start(start) == start:
            # Разовые рынки другой длины в серии пропускаем.
            if end is not None and abs(end - tf.next_start(start)) > tf.window // 2:
                return None
        else:
            # У ранних событий старта нет, а конец округлён (у часовых — общий 12:00 UTC на весь день),
            # поэтому окно берём из даты в slug.
            year = datetime.fromtimestamp(end or 0, timezone.utc).year
            start = _legacy_start(slug, tf, year)
            if start is not None and end is not None and start > end + 2 * 86400:
                start = _legacy_start(slug, tf, year - 1)
            if start is None or tf.window_start(start) != start:
                return None
        end = tf.next_start(start)
    else:
        return None

    outcomes = _loads(market.get("outcomes"), ["Up", "Down"])
    prices = _loads(market.get("outcomePrices"), [])
    tokens = _loads(market.get("clobTokenIds"), [])
    up_idx = outcomes.index("Up") if "Up" in outcomes else 0
    down_idx = outcomes.index("Down") if "Down" in outcomes else 1 - up_idx

    outcome = "pending"
    if market.get("closed") and isinstance(prices, list) and len(prices) == 2 and up_idx < len(prices):
        up_price = _float(prices[up_idx])
        # Закрытый рынок часто остаётся на 0.99/0.01, а не ровно на 0 и 1.
        if up_price is not None and up_price >= 0.99:
            outcome = "up"
        elif up_price is not None and up_price <= 0.01:
            outcome = "down"

    meta = event.get("eventMetadata") or {}
    price_to_beat = _float(meta.get("priceToBeat"))
    final_price = _float(meta.get("finalPrice"))
    volume = _float(market.get("volumeNum")) or _float(event.get("volume")) or 0.0
    resolution_source = market.get("resolutionSource") or event.get("resolutionSource")
    price_source = "binance" if "binance" in (resolution_source or "").lower() else "gamma"

    return {
        "start_ts": start,
        "slug": slug,
        "end_ts": end,
        "event_id": str(event.get("id") or ""),
        "condition_id": market.get("conditionId"),
        "up_token": tokens[up_idx] if isinstance(tokens, list) and len(tokens) == 2 and up_idx < 2 else None,
        "down_token": tokens[down_idx] if isinstance(tokens, list) and len(tokens) == 2 and 0 <= down_idx < 2 else None,
        "resolution_source": resolution_source,
        "price_to_beat": price_to_beat,
        "final_price": final_price,
        "btc_price_source": price_source if price_to_beat is not None else None,
        "outcome": outcome,
        "volume": volume,
    }


class _Joined:
    """Короткое окно: запросы, пришедшие вместе, уходят одним вызовом."""

    def __init__(self, delay: float, run) -> None:
        self._delay = delay
        self._run = run
        self._batch: list[tuple[Any, asyncio.Future]] = []
        self._scheduled = False

    def add(self, item: Any) -> asyncio.Future:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._batch.append((item, fut))
        if not self._scheduled:
            self._scheduled = True
            loop.call_later(self._delay, self._kick)
        return fut

    def _kick(self) -> None:
        self._scheduled = False
        batch, self._batch = self._batch, []
        if batch:
            asyncio.get_running_loop().create_task(self._finish(batch))

    async def _finish(self, batch: list[tuple[Any, asyncio.Future]]) -> None:
        try:
            await self._run(batch)
        except Exception as exc:
            for _, fut in batch:
                if not fut.done():
                    fut.set_exception(exc)


def _pool_stuck(client: httpx.AsyncClient) -> tuple[bool, str]:
    """Пул забит, если слоты заняты, а живого запроса уже нет.

    Отменённое рукопожатие оставляет соединение в списке. Пока запрос ещё идёт,
    в очереди пула есть запись, и такой пул менять не нужно.
    """
    try:
        pool = client._transport._pool
        conns = list(pool._connections)
        reqs = list(pool._requests)
        limit = int(pool._max_connections or 0)
    except Exception as exc:
        return False, f"состояние пула не прочитано: {type(exc).__name__}"
    occupied = [item for item in conns if not item.is_idle() and not item.is_closed()]
    brief = f"соединений {len(conns)}, занятых {len(occupied)}, запросов {len(reqs)}, предел {limit}"
    return bool(limit) and len(occupied) >= limit and not reqs, brief


class PolymarketClient:
    def __init__(self, concurrency: int = 4, timeout: float = 30.0, attempts: int = 5):
        self._timeout = timeout
        self._concurrency = concurrency
        self._http = self._open()
        self._sem = asyncio.Semaphore(concurrency)
        self._reset_lock = asyncio.Lock()
        self._attempts = attempts
        self._replacements = 0
        self._events = _Joined(_COALESCE_S, self._flush_events)
        self._mid_wait: list[tuple[asyncio.Future, list[str]]] = []
        self._quote_wait: list[tuple[asyncio.Future, list[str]]] = []
        self._pump: asyncio.Task | None = None

    def _open(self) -> httpx.AsyncClient:
        # Пул не хранит сокеты: полузакрытое соединение молчит до таймаута, а новый запрос рядом проходит.
        # Рукопожатий мало, потому что одновременные тики уже слиты в один вызов, и слотов всего несколько.
        cap = max(1.0, float(self._timeout))
        return httpx.AsyncClient(
            timeout=httpx.Timeout(cap, connect=min(3.0, cap), pool=1.0),
            headers={"User-Agent": "polyhistory/0.1"},
            trust_env=False,
            limits=httpx.Limits(
                max_connections=self._concurrency,
                max_keepalive_connections=0,
            ),
        )

    async def close(self) -> None:
        if self._pump is not None:
            self._pump.cancel()
            try:
                await self._pump
            except asyncio.CancelledError:
                pass
        await self._http.aclose()

    def _ensure_pump(self) -> None:
        if self._pump is None or self._pump.done():
            self._pump = asyncio.get_running_loop().create_task(self._serve_prices())

    async def _serve_prices(self) -> None:
        """Один запрос цен и один запрос котировок на все режимы, а не по запросу на каждый."""
        while True:
            await asyncio.sleep(0.35)
            mids, self._mid_wait = self._mid_wait, []
            quotes, self._quote_wait = self._quote_wait, []
            if not mids and not quotes:
                continue
            mid_tokens = list(dict.fromkeys(t for _fut, tokens in mids for t in tokens))
            quote_tokens = list(dict.fromkeys(t for _fut, tokens in quotes for t in tokens))

            async def load_mids():
                if not mid_tokens:
                    return None
                try:
                    return await self._request(
                        "POST", f"{CLOB}/midpoints", json=[{"token_id": t} for t in mid_tokens])
                except Exception as exc:
                    log.info("цены пакетом недоступны: %s", exc)
                    return None

            async def load_quotes():
                if not quote_tokens:
                    return None
                try:
                    return await self._request(
                        "POST", f"{CLOB}/prices",
                        json=[{"token_id": t, "side": s} for t in quote_tokens for s in ("BUY", "SELL")])
                except Exception as exc:
                    log.info("котировки пакетом недоступны: %s", exc)
                    return None

            # Цена и котировка делят один срок: последовательный запрос удваивал ожидание тика.
            data, quote_data = await asyncio.gather(load_mids(), load_quotes())
            prices: dict[str, float] = {}
            books: dict[str, dict] = {}
            if isinstance(data, dict) and "_error" not in data:
                prices = {k: float(v) for k, v in data.items() if _float(v) is not None}
            if isinstance(quote_data, dict) and "_error" not in quote_data:
                books = {token: {"bid": _float(sides.get("BUY")), "ask": _float(sides.get("SELL"))}
                         for token, sides in quote_data.items() if isinstance(sides, dict)}
            for fut, tokens in mids:
                if not fut.done():
                    fut.set_result({t: prices[t] for t in tokens if t in prices})
            for fut, tokens in quotes:
                if not fut.done():
                    fut.set_result({t: books[t] for t in tokens if t in books})

    async def _drop_client(self, failed: httpx.AsyncClient) -> None:
        """Старый клиент закрываем, следующий запрос идёт новым."""
        async with self._reset_lock:
            if self._http is not failed:
                return
            self._http = self._open()
            self._replacements += 1
            replaced = self._replacements
        log.warning("клиент Polymarket заменён, раз за жизнь процесса %d", replaced)
        try:
            await failed.aclose()
        except Exception:
            log.info("старый клиент Polymarket не закрылся")

    async def _once(self, method: str, url: str, **kwargs) -> httpx.Response | None:
        """Срок запроса держит сам httpx: он закрывает соединение.

        asyncio.wait_for отменял запрос в щели, когда соединение уже лежало в пуле,
        а рукопожатие ещё не началось. Такое соединение навсегда остаётся
        «подключается» и занимает слот. Когда заняты все слоты, биржа жива,
        а каждый новый запрос получает PoolTimeout. Чужой рабочий запрос при этом
        не трогаем: пул заменяем, только если в нём нет ни одного живого запроса.
        """
        short = url.split("?", 1)[0]
        replace = False
        async with self._sem:
            client = self._http
            try:
                return await client.request(method, url, **kwargs)
            except httpx.PoolTimeout:
                stuck, brief = _pool_stuck(client)
                if stuck:
                    replace = True
                    log.warning("%s %s: пул забит соединениями без запроса (%s)", method, short, brief)
                else:
                    log.warning("%s %s: PoolTimeout, пул занят работой (%s)", method, short, brief)
                    return None
            except httpx.HTTPError as exc:
                log.warning("%s %s: %s %s", method, short, type(exc).__name__, exc)
                if client.is_closed:
                    replace = True
                else:
                    return None
        if replace:
            await self._drop_client(client)
        return None

    async def _request(self, method: str, url: str, **kwargs) -> Any:
        delay = 1.0
        for attempt in range(self._attempts):
            if attempt:
                await asyncio.sleep(delay)
                delay = min(delay * 2, 8)
            resp = await self._once(method, url, **kwargs)
            if resp is None:
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                log.warning("%s %s -> %s, повтор", method, url.split("?", 1)[0], resp.status_code)
                continue
            if resp.status_code >= 400:
                return {"_error": resp.status_code, "_body": resp.text[:300]}
            return resp.json()
        raise RuntimeError(f"{method} {url.split('?', 1)[0]}: запрос не удался после повторов")

    async def _flush_events(self, batch: list[tuple[Any, asyncio.Future]]) -> None:
        pairs: list[tuple[Timeframe, int]] = []
        seen: set[tuple[str, int]] = set()
        for item, _fut in batch:
            tf, start = item
            key = (tf.key, int(start))
            if key not in seen:
                seen.add(key)
                pairs.append((tf, int(start)))
        found: dict[tuple[str, int], dict] = {}
        for offset in range(0, len(pairs), _GAMMA_BATCH):
            chunk = pairs[offset:offset + _GAMMA_BATCH]
            params = [("slug", tf.slug_for(start)) for tf, start in chunk] + [("limit", str(len(chunk)))]
            data: Any = None
            try:
                data = await self._request("GET", f"{GAMMA}/events", params=params)
            except Exception as exc:
                log.info("пакет окон Gamma не собран: %s", exc)
            by_slug = {event.get("slug"): event for event in data if isinstance(event, dict)} if isinstance(data, list) else {}
            for tf, start in chunk:
                raw = by_slug.get(tf.slug_for(start))
                parsed = parse_event(raw, tf) if raw else None
                if parsed:
                    found[(tf.key, start)] = parsed
        for item, fut in batch:
            if fut.done():
                continue
            tf, start = item
            fut.set_result(found.get((tf.key, int(start))))

    async def events_by_starts(self, starts: list[int], tf: Timeframe = TF_5M) -> list[dict]:
        """Пакет событий по slug; отсутствующие окна API просто не возвращает."""
        params = [("slug", tf.slug_for(s)) for s in starts] + [("limit", len(starts))]
        data = await self._request("GET", f"{GAMMA}/events", params=params)
        if not isinstance(data, list):
            return []
        return [w for w in (parse_event(e, tf) for e in data) if w]

    async def event(self, start: int, tf: Timeframe = TF_5M) -> dict | None:
        """Одно окно. Соседние режимы, спросившие в ту же долю секунды, делят один запрос Gamma."""
        return await self._events.add((tf, start))

    async def series_events(self, tf: Timeframe, end_min: int, end_max: int) -> list[dict]:
        """Окна серии с концом в [end_min, end_max] — в том числе старого формата с текстовыми slug."""
        out, offset = [], 0
        while True:
            data = await self._request("GET", f"{GAMMA}/events", params={
                "series_id": tf.series_id, "end_date_min": _iso(end_min), "end_date_max": _iso(end_max),
                "order": "endDate", "ascending": "true", "limit": SERIES_PAGE, "offset": offset})
            if not isinstance(data, list):
                break
            out += [w for w in (parse_event(e, tf, legacy=True) for e in data) if w]
            if len(data) < SERIES_PAGE:
                break
            offset += SERIES_PAGE
        return out

    async def midpoints(self, tokens: list[str]) -> dict[str, float]:
        if not tokens:
            return {}
        self._ensure_pump()
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._mid_wait.append((fut, list(tokens)))
        return await fut

    async def quotes(self, tokens: list[str]) -> dict[str, dict]:
        """Лучшие bid и ask: ask — цена, по которой можно купить сейчас, bid — продать.
        В /prices сторона SELL отдаёт ask, BUY — bid. Все режимы делят один запрос за цикл."""
        if not tokens:
            return {}
        self._ensure_pump()
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._quote_wait.append((fut, list(tokens)))
        return await fut

    async def clob_winner(self, condition_id: str) -> str | None:
        """Победитель по CLOB (флаг winner у токена); часто появляется раньше, чем closed в Gamma."""
        data = await self._request("GET", f"{CLOB}/markets/{condition_id}")
        if not isinstance(data, dict) or "_error" in data:
            return None
        for token in data.get("tokens") or []:
            if token.get("winner"):
                outcome = str(token.get("outcome", "")).lower()
                if outcome in ("up", "down"):
                    return outcome
        return None

    async def resolved_token(self, condition_id: str) -> str | None:
        """Токен-победитель любого рынка. None, пока биржа победителя не отметила."""
        data = await self._request("GET", f"{CLOB}/markets/{condition_id}")
        if not isinstance(data, dict) or "_error" in data:
            return None
        for token in data.get("tokens") or []:
            if token.get("winner"):
                found = str(token.get("token_id") or token.get("tokenId") or "").strip()
                return found or None
        return None

    async def prices_history(self, token: str, start_ts: int, end_ts: int) -> list[tuple[int, float]]:
        data = await self._request(
            "GET",
            f"{CLOB}/prices-history",
            params={"market": token, "startTs": start_ts, "endTs": end_ts, "fidelity": 1},
        )
        if not isinstance(data, dict):
            return []
        return [(int(p["t"]), float(p["p"])) for p in data.get("history", [])]

    async def crypto_price(self, start_ts: int, tf: Timeframe = TF_5M, symbol: str = "BTC") -> dict | None:
        """openPrice = цена на старте окна (price to beat), closePrice = итоговая цена.

        symbol по умолчанию BTC. У режимов без crypto_price_variant метод по-прежнему ничего не делает."""
        if not tf.crypto_price_variant:
            return None
        data = await self._request(
            "GET",
            CRYPTO_PRICE,
            params={"symbol": symbol, "eventStartTime": start_ts, "variant": tf.crypto_price_variant},
        )
        if not isinstance(data, dict) or "_error" in data or "error" in data:
            return None
        return {
            "open": _float(data.get("openPrice")),
            "close": _float(data.get("closePrice")),
            "completed": bool(data.get("completed")),
        }
