"""Реальный fair_maker (бумажный momoney) на Polymarket CLOB, кошелёк Счёта 3.

Своя база data/momoney_live.sqlite. Математика — app/momoney.py (гауссов p_fair,
ImpliedVolTracker, токсичность своей монеты), исполнение — app/live_clob.py.
Бумажный /momoney и реальный p_fair на счёте 2 не трогает. По умолчанию на паузе.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app.live_clob import CLOBLiveExecutor
from app.pfair_live import PFairLiveBook, _data_dir

log = logging.getLogger("app.momoney_live")

ENV_SUFFIX = "_3"
WALLET_SUFFIX = "_3"
DEFAULT_BUDGET = 35.0
BUDGET_CAP = 50.0
SYNC_INTERVAL_SEC = 1.5
WALLET_SYNC_SEC = 60.0
EQUITY_INTERVAL_SEC = 30.0

MARKETS = (
    ("1h", "Биткоин 1 час"),
    ("eth-1h", "Эфир 1 час"),
    ("sol-1h", "Solana 1 час"),
    ("xrp-1h", "XRP 1 час"),
)

_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: CLOBLiveExecutor | None = None

_LIVE_FAIR: dict[str, dict] = {}
_LIVE_META: dict[str, object] = {
    "unhedgedCount": 0,
    "maxUnhedged": base_mm.MAX_UNHEDGED_WINDOWS,
    "loopAlive": False,
    "lastTickAt": None,
}


def db_path() -> Path:
    raw = (os.environ.get("MOMONEY_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "momoney_live.sqlite"


def configured_budget() -> float:
    raw = (os.environ.get("MOMONEY_LIVE_BUDGET") or "").strip()
    try:
        value = float(raw) if raw else DEFAULT_BUDGET
    except ValueError:
        value = DEFAULT_BUDGET
    if not math.isfinite(value):
        value = DEFAULT_BUDGET
    return max(base_mm.MIN_STAKE * 5.0, min(BUDGET_CAP, value))


def fair_up(spot: float, strike: float, sigma_1s: float, sec_left: float) -> float:
    """Та же гауссова оценка, что у бумажного momoney. Не Student-t."""
    return base_mm.fair_prob_up(
        spot, strike, sigma_1s, sec_left,
        min_sigma=max(1e-6, float(spot) * 5e-6),
    )


def get_executor() -> CLOBLiveExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = CLOBLiveExecutor(env_suffix=ENV_SUFFIX)
        return _EXECUTOR


def _deliver_tg(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("momoney_live: телеграм не отправлен")


def _ping(text: str) -> None:
    threading.Thread(target=_deliver_tg, args=(text,), daemon=True, name="momoney-live-tg").start()


class MoMoneyLiveBook(PFairLiveBook):
    """Книга реального momoney. Схема и синк филлов общие с p_fair, решение — fair_maker бумаги."""

    enabled_default = 0
    wallet_suffix = WALLET_SUFFIX
    notice_prefix = "[Реал momoney]"
    strategy_key = "momoney_live"
    strategy_label = "Реальный счёт 3 · momoney (4×1h)"
    fair_margin = base_mm.FAIR_MARGIN
    fair_cancel_pad = base_mm.FAIR_CANCEL_PAD
    fok_edge = base_mm.FOK_SNIPE_EDGE

    def __init__(self, path: Path | None = None, executor: Any | None = None, *, archive: bool = False) -> None:
        self.fair_state = _LIVE_FAIR
        self.live_meta = _LIVE_META
        self.markets = MARKETS
        super().__init__(path if path is not None else db_path(), executor, archive=archive)

    def fallback_executor(self) -> CLOBLiveExecutor:
        return get_executor()

    def starting_budget(self) -> float:
        return configured_budget()

    def entry_is_hedgeable(self, stake: float, shares: float, price: float) -> bool:
        return base_mm.is_entry_hedgeable(stake, shares, price)

    def notify(self, text: str) -> None:
        _ping(text)


async def _settle_expired(client, book: MoMoneyLiveBook, runtime, now: float) -> None:
    opens = await asyncio.to_thread(book.open_positions)
    if not opens:
        return
    if now - runtime.mid_at >= 10.0:
        runtime.mid_at = now
        missing = [r["token_id"] for r in opens if feeds.hub.clob_quote(r["token_id"], now) is None]
        if missing:
            try:
                mids = await client.midpoints(missing)
                if mids:
                    await asyncio.to_thread(book.mark, mids)
            except Exception:
                pass
    expired_by_cond: dict[str, list[dict]] = {}
    for row in opens:
        cond = row.get("condition_id") or ""
        if cond and now >= int(row.get("start_ts") or 0) + 3600 + 5:
            expired_by_cond.setdefault(cond, []).append(row)
    if not expired_by_cond:
        return
    settled: list[tuple[str, str]] = []
    for cond, rows in expired_by_cond.items():
        try:
            winner = await client.resolved_token(cond)
        except Exception:
            log.warning("momoney_live: ошибка resolved_token", exc_info=True)
            continue
        if winner:
            for row in rows:
                settled.append((row["token_id"], winner))
    if settled:
        n = await asyncio.to_thread(book.settle_batch, settled)
        if n:
            log.info("momoney_live: закрыто %d позиций после end_ts", n)
            await asyncio.to_thread(book.refresh_wallet)


async def run_loop(resolve) -> None:
    """Фоновый цикл реального fair_maker на кошельке Счёта 3. Новые заявки — только после синка."""
    del resolve
    from app.assets import ASSETS, frame_for
    from app.momoney import _load_window, _quotes_for
    from app.polymarket import PolymarketClient
    from app.timeframes import TF_1H

    book = MoMoneyLiveBook()
    client = PolymarketClient()
    runtime = base_mm._LoopState()
    feeds.hub.start()

    frames = [TF_1H]
    for ak in ("eth", "sol", "xrp"):
        asset = next((a for a in ASSETS if a.key == ak), None)
        if asset is not None and "1h" in asset.frames:
            frames.append(frame_for(asset, "1h"))

    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "momoney_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, рынки=%s)",
            book.is_enabled(), configured_budget(), info.get("balance"), ", ".join(f.key for f in frames),
        )
    except Exception:
        log.warning("momoney_live: не удалось прочитать баланс на старте", exc_info=True)

    _LIVE_META["loopAlive"] = True
    book.sync_healthy = False
    try:
        await asyncio.to_thread(book.sync_orders_and_fills)
        book.sync_healthy = True
    except Exception:
        log.warning("momoney_live: стартовый sync не удался, новые заявки не ставятся", exc_info=True)
        book.sync_healthy = False

    sync_at = time.time()
    wallet_at = time.time()
    equity_at = 0.0
    settle_at = 0.0
    wake_mirror = feeds.hub.wake.mirror

    while True:
        pending = any(k[0] in base_mm.TRADE_FRAMES for k in book._pending_fok)
        try:
            await asyncio.wait_for(wake_mirror.wait(), timeout=0.05 if pending else 0.25)
        except asyncio.TimeoutError:
            pass
        wake_mirror.clear()
        await asyncio.sleep(0.02)
        now = time.time()
        _LIVE_META["lastTickAt"] = round(now, 1)

        if now - sync_at >= SYNC_INTERVAL_SEC:
            sync_at = now
            try:
                sync_res = await asyncio.to_thread(book.sync_orders_and_fills)
                book.sync_healthy = True
                if sync_res.get("fills"):
                    await asyncio.to_thread(book.refresh_wallet)
                    wallet_at = now
            except Exception:
                book.sync_healthy = False
                log.warning("momoney_live: ошибка sync_orders_and_fills", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("momoney_live: refresh_wallet skipped")

        if now - settle_at >= 10.0:
            settle_at = now
            try:
                await _settle_expired(client, book, runtime, now)
            except Exception:
                log.warning("momoney_live: ошибка settle", exc_info=True)

        write_equity = (now - equity_at) >= EQUITY_INTERVAL_SEC
        if write_equity:
            equity_at = now
        bad_ping = feeds.hub.bad_ping_reason()

        for tf in frames:
            try:
                start = tf.window_start(now)
                end = start + tf.window
                coin = base_mm._frame_coin(tf.key)
                spot_mid = feeds.hub.spot_mid(coin)
                win = await _load_window(client, runtime, tf, start, now)
                quotes = await _quotes_for(client, runtime, tf.key, win, now)
                if quotes is None:
                    continue
                toxic = feeds.hub.toxic(coin)
                strike = (win or {}).get("price_to_beat")
                p_fair_up = None
                iv_warm = runtime.iv.is_warm(coin)
                sec_left = end - now
                if strike is not None and float(strike) > 0 and spot_mid is not None and spot_mid > 0 and sec_left > 0:
                    up_mid = 0.5 * (quotes["up_bid"] + quotes["up_ask"])
                    raw_sig = feeds.hub.sigma_1s(coin)
                    can_price = iv_warm or (raw_sig is not None and abs(up_mid - 0.5) < 0.07)
                    if can_price:
                        sig = runtime.iv.sigma_for(coin, raw_sig, spot_mid)
                        p_fair_up = fair_up(float(spot_mid), float(strike), sig, sec_left)
                        _LIVE_FAIR[tf.key] = {
                            "p_up": round(p_fair_up, 4),
                            "strike": round(float(strike), 4),
                            "spot": round(float(spot_mid), 4),
                            "sigma": round(sig, 5),
                            "ivWarm": iv_warm,
                            "toxic": toxic,
                            "at": round(now, 1),
                        }
                    runtime.iv.observe(coin, now, float(spot_mid), float(strike), up_mid, sec_left)

                res = await asyncio.to_thread(
                    book.apply_tick,
                    start, end, tf.key, tf.window / 60.0, now, win, quotes,
                    toxic, None, bad_ping, p_fair_up,
                    "gamma_ptb" if strike is not None else "none",
                    iv_warm, write_equity,
                )
                write_equity = False
                if res.get("events"):
                    log.info("momoney_live %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("momoney_live: ошибка шага %s", tf.key, exc_info=True)
