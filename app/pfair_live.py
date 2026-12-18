"""Реальная (живая) торговля стратегией p_fair+ на Polymarket CLOB V2 (кошелёк Счёта 2, env_suffix='_2').

Полностью изолирована от бумажных баз (собственная БД data/pfair_live.sqlite) и от live_copy_2.sqlite.
Использует ту же математику и сигналы, что и app/pfair_v2.py:
- 4 рынка 1h: BTC / ETH / SOL / XRP (TRADE_FRAMES)
- Student-t (df=5, T+30с), каузальный CausalIVTrackerV2, только официальный Gamma price_to_beat
- Кросс-импульс BTC -> альты (ToxicFlowGuard)
- Анти-корреляция <= 2 одновременных нехеджированных окон + резерв кэша под хедж
- Реальные GTC post_only BUY лимитки в стакане CLOB, реальный FAK BUY для тейкер-хеджа и снайпа,
  реальный FAK SELL для стоп-продажи односторонней ноги (подтверждение 30 с)
- Без on-chain MERGE (виртуальная фиксация замка: ордера снимаются, слот освобождается,
  средства возвращаются в кошелёк на резолве в конце часа)
- Жёсткий потолок бюджета (по умолчанию 35 $, макс. 50 $), рубильник ВКЛ/ПАУЗА,
  аварийная отмена всех ордеров при постановке на паузу.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app import pfair_v2 as pv2
from app.perf_metrics import compute_perf
from app.poly_fees import calc_taker_fee, fee_rate_for_frame

log = logging.getLogger("app.pfair_live")

ENV_SUFFIX = "_2"
DEFAULT_BUDGET = 35.0
BUDGET_CAP = 50.0
MIN_STAKE = 1.05          # $1.00 минимум CLOB V2 + буфер на округление/комиссию
MIN_SHARES = 5.0          # биржевой минимум для GTC лимитного ордера Polymarket CLOB
MAX_UNHEDGED_WINDOWS = pv2.MAX_UNHEDGED_WINDOWS
STOP_CONFIRM_SEC = pv2.STOP_CONFIRM_SEC
ORDER_SLIPPAGE = 0.01     # допуск цены при отправке FAK (тейкер-хедж / стоп-продажа)
REQUOTE_COOLDOWN_SEC = 3.0  # анти-спам для неэкстренной перестановки лимитки
SYNC_INTERVAL_SEC = 1.5     # частота сверки открытых ордеров и трейдов на бирже
ORDER_MATCH_AFTER_END_SEC = 300.0  # сверять снятую лимитку до конца окна и ещё 5 минут
MATCH_RECHECK_SEC = 20.0    # как часто перечитывать size_matched у уже снятых заявок
WALLET_SYNC_SEC = 60.0      # частота обновления баланса USDC кошелька
EQUITY_INTERVAL_SEC = 30.0
REST_FALLBACK_INTERVAL = 4.0

TRADE_FRAMES = pv2.TRADE_FRAMES
MARKETS = pv2.MARKETS

_URGENT_CANCEL_WORDS = (
    "токсич",
    "импульс",
    "adverse",
    "просела",
    "высокий пинг",
    "первая нога уже",
    "стоп-продажа",
    "замок",
    "немедленный хедж",
    "окно завершено",
    "окно закрылось",
    "окно сменилось",
    "вышло время",
    "анти-корреляция",
    "нехеджируем",
    "резерв кэша",
    "перекос сменил",
    "выше порога пары",
    "пауза",
)

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: "CLOBLiveExecutor | None" = None

_LIVE_FAIR: dict[str, dict] = {}
_LIVE_META: dict[str, object] = {
    "btcToxic": None,
    "unhedgedCount": 0,
    "maxUnhedged": MAX_UNHEDGED_WINDOWS,
    "loopAlive": False,
    "lastTickAt": None,
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _data_dir() -> Path:
    raw = os.getenv("POLY_DATA_DIR") or os.getenv("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    raw = (os.environ.get("PFAIR_LIVE_DB") or "").strip()
    if raw:
        return Path(raw)
    return _data_dir() / "pfair_live.sqlite"


def configured_budget() -> float:
    raw = (os.environ.get("LIVE_PFAIR_BUDGET") or "").strip()
    try:
        value = float(raw) if raw else DEFAULT_BUDGET
    except ValueError:
        value = DEFAULT_BUDGET
    if not math.isfinite(value):
        value = DEFAULT_BUDGET
    return max(MIN_STAKE * 5.0, min(BUDGET_CAP, value))


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


def _safe_text(text: Any) -> str:
    raw = str(text or "")
    try:
        from app.trading import _safe
        raw = _safe(raw)
    except Exception:
        raw = raw[:280]
    return " ".join(raw.split())[:280]


def _is_urgent_cancel(reason: str) -> bool:
    low = (reason or "").lower()
    return any(w in low for w in _URGENT_CANCEL_WORDS)


def _normalize_tick(tick: float) -> float:
    """Шаг цены для CLOB. Мельче 0.01 биржа часовых крипто-рынков отвергает."""
    try:
        value = float(tick)
    except (TypeError, ValueError):
        return 0.01
    if not math.isfinite(value) or value < 0.01:
        return 0.01
    return value


def _deliver_tg(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("pfair_live: телеграм не отправлен")


def _ping(text: str) -> None:
    threading.Thread(target=_deliver_tg, args=(text,), daemon=True, name="pfair-live-tg").start()


# ---------- Исполнитель реальных ордеров Polymarket CLOB V2 ----------

class CLOBLiveExecutor:
    """Обёртка над Exchange(env_suffix='_2') для лимитных GTC, рыночных FAK BUY/SELL и синка филлов."""

    def __init__(self, env_suffix: str = ENV_SUFFIX) -> None:
        from app.trading import Exchange
        self.exchange = Exchange(env_suffix=env_suffix)
        self._meta_cache: dict[str, tuple[float, dict]] = {}
        self._meta_lock = threading.Lock()

    def balance_now(self) -> dict:
        return self.exchange.balance_now()

    def _client(self):
        return self.exchange._ensure()

    def _book_meta(self, token_id: str) -> dict:
        now = time.time()
        with self._meta_lock:
            cached = self._meta_cache.get(token_id)
            if cached and now - cached[0] < 300.0:
                return cached[1]
        from app.trading import _read_book
        with self.exchange._lock:
            cl = self._client()
            raw = cl.get_order_book(token_id)
        bk = _read_book(raw)
        meta = {
            "tick": _normalize_tick(float(bk.get("tick") or 0.01)),
            "min_size": float(bk.get("min_size") or MIN_SHARES),
            "neg_risk": bool(bk.get("neg_risk")),
            "version": str(bk.get("version") or "v2").lower(),
        }
        with self._meta_lock:
            self._meta_cache[token_id] = (now, meta)
            if len(self._meta_cache) > 64:
                oldest = sorted(self._meta_cache.items(), key=lambda x: x[1][0])[:32]
                for k, _ in oldest:
                    self._meta_cache.pop(k, None)
        return meta

    @staticmethod
    def _asset_kwarg(token_id: str, meta: dict) -> dict:
        if meta.get("version") == "v2":
            return {"position_id": str(token_id)}
        return {"token_id": str(token_id)}

    @staticmethod
    def _order_options(meta: dict):
        from py_clob_client_v2 import PartialCreateOrderOptions
        try:
            return PartialCreateOrderOptions(tick_size=str(meta["tick"]), neg_risk=bool(meta["neg_risk"]))
        except TypeError:
            return PartialCreateOrderOptions(tick_size=str(meta["tick"]))

    def place_limit_buy(self, token_id: str, price: float, shares: float) -> dict:
        """Выставляет GTC BUY post_only лимитный ордер на Polymarket CLOB V2."""
        from py_clob_client_v2 import OrderArgs, OrderType, Side
        from app.trading import _plain

        px = round(float(price), 2)
        sz = round(max(MIN_SHARES, float(shares)), 2)
        if not (0.01 <= px <= 0.99) or sz < MIN_SHARES - 1e-9:
            return {"ok": False, "status": "invalid", "order_id": "", "reason": f"bad params px={px} sz={sz}"}
        try:
            meta = self._book_meta(token_id)
            opts = self._order_options(meta)
            kwargs = {
                **self._asset_kwarg(token_id, meta),
                "price": px,
                "size": sz,
                "side": Side.BUY,
            }
            with self.exchange._lock:
                cl = self._client()
                args = OrderArgs(**kwargs)
                resp = cl.create_and_post_order(
                    order_args=args,
                    options=opts,
                    order_type=OrderType.GTC,
                    post_only=True,
                )
            plain = _plain(resp) if not isinstance(resp, dict) else resp
            oid = str(plain.get("orderID") or plain.get("orderId") or plain.get("id") or "").strip()
            status = str(plain.get("status") or "").lower()
            err = str(plain.get("errorMsg") or plain.get("error") or "").strip()
            success = plain.get("success", True)
            if oid and success is not False and not err:
                return {"ok": True, "status": status or "live", "order_id": oid, "reason": ""}
            return {
                "ok": False,
                "status": status or "rejected",
                "order_id": oid,
                "reason": _safe_text(err or f"status={status or 'rejected'}"),
            }
        except Exception as exc:
            msg = _safe_text(exc)
            low = msg.lower()
            if "post-only" in low or "post only" in low or "crosses book" in low:
                return {"ok": False, "status": "post_only_rejected", "order_id": "", "reason": "post_only пересёк стакан"}
            return {"ok": False, "status": "error", "order_id": "", "reason": msg}

    def cancel_order(self, order_id: str) -> dict:
        if not order_id:
            return {"ok": True, "reason": ""}
        try:
            from py_clob_client_v2 import OrderPayload
            with self.exchange._lock:
                cl = self._client()
                cl.cancel_order(OrderPayload(orderID=str(order_id)))
            return {"ok": True, "reason": ""}
        except Exception as exc:
            return {"ok": False, "reason": _safe_text(exc)}

    def confirm_cancelled(self, order_ids: list[str]) -> set[str]:
        """Снимает заявки и возвращает id, которые биржа всё ещё держит открытыми.

        Пустой набор значит, что каждую заявку можно считать снятой или уже исполненной.
        Если стакан открытых заявок прочитать не удалось, id остаются в ответе:
        тейкер поверх них не отправляется.
        """
        ids: list[str] = []
        seen: set[str] = set()
        for raw in order_ids:
            oid = str(raw or "").strip()
            key = oid.lower()
            if not oid or key in seen:
                continue
            seen.add(key)
            ids.append(oid)
        if not ids:
            return set()
        for oid in ids:
            self.cancel_order(oid)
        pending = {oid.lower() for oid in ids}
        for _ in range(4):
            if not pending:
                break
            time.sleep(0.2)
            live = self.fetch_open_order_ids()
            if live is None:
                continue
            pending = {oid for oid in pending if oid in live}
        return pending

    def ask_depth_usd(self, token_id: str, limit_px: float) -> float | None:
        """Сколько долларов продаётся по ask не дороже limit_px. None, если стакан не прочитан."""
        try:
            from app.trading import _read_book
            with self.exchange._lock:
                raw = self._client().get_order_book(token_id)
            book = _read_book(raw)
        except Exception as exc:
            log.info("pfair_live depth %s: %s", str(token_id)[:12], _safe_text(exc))
            return None
        cap = float(limit_px) + 1e-9
        return sum(size * price for price, size in book["asks"] if price <= cap)

    def cancel_all(self) -> dict:
        try:
            with self.exchange._lock:
                cl = self._client()
                cl.cancel_all()
            return {"ok": True, "reason": ""}
        except Exception as exc:
            return {"ok": False, "reason": _safe_text(exc)}

    def market_buy_fak(
        self,
        token_id: str,
        stake_usd: float,
        limit_px: float,
        slippage: float | None = None,
    ) -> dict:
        """Рыночная покупка FAK не дороже limit_px.

        slippage=0 не даёт заплатить выше переданного потолка. Для хеджа потолок — цена замка.
        """
        slip = ORDER_SLIPPAGE if slippage is None else float(slippage)
        try:
            prev = self.exchange.preview(token_id, float(limit_px), slip, float(stake_usd))
            if prev.get("skip"):
                return {
                    "ok": False,
                    "status": "skipped",
                    "order_id": "",
                    "filled_usd": 0.0,
                    "shares": 0.0,
                    "fill_price": None,
                    "balance": prev.get("balance"),
                    "allowance": prev.get("allowance"),
                    "reason": _safe_text(prev["skip"]),
                }
            res = self.exchange.post(prev)
            oid = str(res.get("order_id") or "")
            filled_usd = float(res.get("filled_usd") or 0.0)
            shares = float(res.get("shares") or 0.0)
            fill_px = float(res["fill_price"]) if res.get("fill_price") is not None else None
            if filled_usd <= 0 and oid:
                confirmed = self._confirm_taker_order(oid, attempts=2, pause_s=1.0)
                if confirmed:
                    shares, fill_px, filled_usd = confirmed
            if filled_usd > 0 and (fill_px is None or fill_px <= 0):
                fill_px = float(limit_px)
            if filled_usd > 0 and shares <= 0 and fill_px:
                shares = filled_usd / fill_px
            return {
                "ok": filled_usd > 0 and shares > 0,
                "status": "filled" if filled_usd > 0 else str(res.get("status") or "rejected"),
                "order_id": oid,
                "filled_usd": filled_usd,
                "shares": shares,
                "fill_price": fill_px,
                "balance": prev.get("balance"),
                "allowance": prev.get("allowance"),
                "reason": _safe_text(res.get("reason") or ""),
            }
        except Exception as exc:
            return {
                "ok": False,
                "status": "error",
                "order_id": "",
                "filled_usd": 0.0,
                "shares": 0.0,
                "fill_price": None,
                "balance": None,
                "allowance": None,
                "reason": _safe_text(exc),
            }

    def market_sell_fak(self, token_id: str, shares: float, min_px: float) -> dict:
        """Рыночная продажа FAK (стоп-продажа односторонней ноги)."""
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams, MarketOrderArgs, OrderType, Side
        from app.trading import _field, _plain

        try:
            meta = self._book_meta(token_id)
            opts = self._order_options(meta)
            with self.exchange._lock:
                cl = self._client()
                raw_bal = cl.get_balance_allowance(
                    BalanceAllowanceParams(asset_type=AssetType.CONDITIONAL, token_id=str(token_id))
                )
                on_chain_sh = int(_field(raw_bal, "balance") or 0) / 1_000_000.0
                sell_sh = math.floor(min(float(shares), on_chain_sh if on_chain_sh > 0 else float(shares)) * 100.0) / 100.0
                if sell_sh <= 0.01:
                    return {
                        "ok": False,
                        "status": "no_shares",
                        "order_id": "",
                        "proceeds_usd": 0.0,
                        "shares": 0.0,
                        "fill_price": None,
                        "reason": f"на кошельке нет акций ({on_chain_sh:.4f})",
                    }
                floor_px = max(0.01, round(float(min_px) - ORDER_SLIPPAGE, 2))
                kwargs = {
                    **self._asset_kwarg(token_id, meta),
                    "amount": sell_sh,
                    "price": floor_px,
                    "side": Side.SELL,
                    "order_type": OrderType.FAK,
                }
                args = MarketOrderArgs(**kwargs)
                resp = cl.create_and_post_market_order(order_args=args, options=opts, order_type=OrderType.FAK)
            plain = _plain(resp) if not isinstance(resp, dict) else resp
            oid = str(plain.get("orderID") or plain.get("orderId") or plain.get("id") or "").strip()
            making = float(plain.get("makingAmount") or 0.0)
            taking = float(plain.get("takingAmount") or 0.0)
            if making > sell_sh * 50:
                making /= 1_000_000.0
            if taking > max(sell_sh * 50, 1000.0):
                taking /= 1_000_000.0
            if making <= 0 and oid:
                confirmed = self._confirm_taker_order(oid, attempts=2, pause_s=1.0)
                if confirmed:
                    making, c_px, taking = confirmed
            if making > 0 and taking > 0:
                return {
                    "ok": True,
                    "status": "filled",
                    "order_id": oid,
                    "proceeds_usd": taking,
                    "shares": making,
                    "fill_price": taking / making,
                    "reason": "",
                }
            return {
                "ok": False,
                "status": str(plain.get("status") or "rejected"),
                "order_id": oid,
                "proceeds_usd": 0.0,
                "shares": 0.0,
                "fill_price": None,
                "reason": _safe_text(plain.get("errorMsg") or plain.get("error") or "sell FAK не исполнен"),
            }
        except Exception as exc:
            return {
                "ok": False,
                "status": "error",
                "order_id": "",
                "proceeds_usd": 0.0,
                "shares": 0.0,
                "fill_price": None,
                "reason": _safe_text(exc),
            }

    def _confirm_taker_order(self, order_id: str, attempts: int = 2, pause_s: float = 1.0) -> tuple[float, float, float] | None:
        oid = order_id.strip().lower()
        for i in range(max(1, attempts)):
            if pause_s > 0:
                time.sleep(pause_s)
            try:
                with self.exchange._lock:
                    trades = self._client().get_trades(only_first_page=True)
            except Exception:
                continue
            if not isinstance(trades, list):
                continue
            tot_sh = 0.0
            tot_usd = 0.0
            for t in trades[:80]:
                if not isinstance(t, dict):
                    continue
                if str(t.get("taker_order_id") or "").strip().lower() != oid:
                    continue
                st = str(t.get("status") or "").upper()
                if st in ("FAILED", "CANCELLED"):
                    continue
                try:
                    sh = float(t.get("size") or 0.0)
                    px = float(t.get("price") or 0.0)
                except (TypeError, ValueError):
                    continue
                if sh > 0 and 0 < px < 1:
                    tot_sh += sh
                    tot_usd += sh * px
            if tot_sh > 0 and tot_usd > 0:
                return tot_sh, tot_usd / tot_sh, tot_usd
        return None

    def fetch_order_matched(self, order_id: str) -> dict | None:
        """Сколько шаров ордер уже набрал. None — биржа не ответила, ноль отличать нельзя.

        size_matched живёт и после отмены: лимитка часто исполняется в тот же момент,
        когда мы её снимаем, и в журнале иначе остаётся «0 шаров».
        """
        oid = str(order_id or "").strip()
        if not oid:
            return None
        try:
            with self.exchange._lock:
                raw = self._client().get_order(oid)
        except Exception as exc:
            log.warning("pfair_live get_order %s: %s", oid[:12], _safe_text(exc))
            return None
        if not isinstance(raw, dict):
            return None
        raw_sh = raw.get("size_matched")
        if raw_sh is None:
            raw_sh = raw.get("sizeMatched")
        try:
            shares = float(raw_sh or 0.0)
        except (TypeError, ValueError):
            return None
        if shares > 1_000_000:
            shares /= 1_000_000.0
        try:
            price = float(raw.get("price") or 0.0)
        except (TypeError, ValueError):
            price = 0.0
        token = str(raw.get("asset_id") or raw.get("assetId") or "")
        return {"order_id": oid.lower(), "shares": shares, "price": price, "token_id": token}

    def fetch_open_order_ids(self) -> set[str] | None:
        try:
            with self.exchange._lock:
                rows = self._client().get_open_orders(only_first_page=True)
            if not isinstance(rows, list):
                return set()
            ids: set[str] = set()
            for r in rows:
                if isinstance(r, dict):
                    oid = str(r.get("id") or r.get("orderID") or r.get("order_id") or "").strip().lower()
                    if oid:
                        ids.add(oid)
            return ids
        except Exception as exc:
            log.warning("pfair_live get_open_orders error: %s", _safe_text(exc))
            return None

    def fetch_recent_fills_for_orders(self, order_ids: set[str]) -> list[dict]:
        """Возвращает список подтверждённых трейдов с биржи для указанных order_id (и maker, и taker)."""
        if not order_ids:
            return []
        wanted = {oid.strip().lower() for oid in order_ids if oid}
        try:
            with self.exchange._lock:
                trades = self._client().get_trades(only_first_page=True)
        except Exception as exc:
            log.warning("pfair_live get_trades error: %s", _safe_text(exc))
            return []
        if not isinstance(trades, list):
            return []
        fills: list[dict] = []
        for t in trades[:120]:
            if not isinstance(t, dict):
                continue
            st = str(t.get("status") or "").upper()
            if st in ("FAILED", "CANCELLED"):
                continue
            tid = str(t.get("id") or "").strip()
            if not tid:
                continue
            taker_oid = str(t.get("taker_order_id") or "").strip().lower()
            if taker_oid and taker_oid in wanted:
                try:
                    sh = float(t.get("size") or 0.0)
                    px = float(t.get("price") or 0.0)
                except (TypeError, ValueError):
                    sh, px = 0.0, 0.0
                if sh > 0 and 0 < px < 1:
                    fills.append({
                        "fill_key": f"{tid}:{taker_oid}",
                        "trade_id": tid,
                        "order_id": taker_oid,
                        "token_id": str(t.get("asset_id") or "").strip(),
                        "side": str(t.get("side") or "BUY").upper(),
                        "shares": sh,
                        "price": px,
                        "taker": True,
                    })
            for idx, mo in enumerate(t.get("maker_orders") or []):
                if not isinstance(mo, dict):
                    continue
                m_oid = str(mo.get("order_id") or "").strip().lower()
                if m_oid and m_oid in wanted:
                    try:
                        sh = float(mo.get("matched_amount") or 0.0)
                        px = float(mo.get("price") or 0.0)
                    except (TypeError, ValueError):
                        sh, px = 0.0, 0.0
                    if sh > 0 and 0 < px < 1:
                        fills.append({
                            "fill_key": f"{tid}:{m_oid}:{idx}",
                            "trade_id": tid,
                            "order_id": m_oid,
                            "token_id": str(mo.get("asset_id") or t.get("asset_id") or "").strip(),
                            "side": str(mo.get("side") or "BUY").upper(),
                            "shares": sh,
                            "price": px,
                            "taker": False,
                        })
        return fills


def get_executor() -> CLOBLiveExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = CLOBLiveExecutor(env_suffix=ENV_SUFFIX)
        return _EXECUTOR


# ---------- Изолированная книга реальной торговли PFairLiveBook ----------

class PFairLiveBook:
    """Книга реальной торговли p_fair+ (отдельная БД data/pfair_live.sqlite)."""

    def __init__(self, path: Path | None = None, executor: Any | None = None) -> None:
        self.path = Path(path) if path is not None else db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        self._executor = executor
        self._pending_fok: dict[tuple[str, int], dict] = {}
        self._stop_since: dict[tuple[str, int], float] = {}
        self._match_checked: dict[str, float] = {}
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)

    def _exec(self):
        return self._executor if self._executor is not None else get_executor()

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly and self.path.exists():
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=15)
        else:
            conn = sqlite3.connect(str(self.path), timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout = 30000")
        if not readonly:
            conn.execute("pragma journal_mode = wal")
            conn.execute("pragma synchronous = normal")
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                create table if not exists config (
                  id integer primary key check (id = 1),
                  enabled integer not null default 1,
                  budget real not null default 35.0,
                  started_at text not null,
                  wallet_balance real,
                  wallet_allowance real,
                  wallet_checked_at text,
                  last_error text not null default ''
                );
                create table if not exists positions (
                  token_id text primary key,
                  start_ts integer not null,
                  frame text not null,
                  condition_id text not null,
                  slug text not null,
                  side text not null,
                  role text not null,
                  price real not null,
                  shares real not null,
                  stake real not null,
                  fee real not null default 0,
                  mark real,
                  opened_at text not null,
                  status text not null,
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text,
                  order_id text not null default ''
                );
                create table if not exists entries (
                  start_ts integer not null,
                  frame text not null,
                  kind text not null,
                  reason text not null,
                  created_at text not null,
                  primary key (start_ts, frame)
                );
                create table if not exists live_orders (
                  id integer primary key autoincrement,
                  order_id text not null default '',
                  start_ts integer not null,
                  frame text not null,
                  condition_id text not null default '',
                  slug text not null default '',
                  token_id text not null default '',
                  side text not null,
                  limit_px real not null,
                  shares real not null,
                  filled_shares real not null default 0,
                  role text not null,
                  placed_at real not null,
                  status text not null,
                  filled_at real,
                  fill_px real,
                  reason text not null default ''
                );
                create index if not exists idx_pfl_orders_open on live_orders (status, frame, start_ts);
                create index if not exists idx_pfl_orders_oid on live_orders (order_id);
                create table if not exists clob_fills (
                  fill_key text primary key,
                  order_id text not null,
                  token_id text not null,
                  shares real not null,
                  price real not null,
                  stake real not null,
                  fee real not null default 0,
                  created_at text not null
                );
                create table if not exists equity (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null,
                  wallet_balance real
                );
                create table if not exists events_log (
                  id integer primary key autoincrement,
                  created_at text not null,
                  frame text not null,
                  start_ts integer not null,
                  kind text not null,
                  detail text not null default ''
                );
                create index if not exists idx_pfl_events on events_log (id desc);
                """
            )
            now = _now()
            b = configured_budget()
            conn.execute(
                """insert or ignore into config (id, enabled, budget, started_at)
                   values (1, 1, ?, ?)""",
                (b, now),
            )
            if not conn.execute("select 1 from equity limit 1").fetchone():
                cfg = conn.execute("select budget, started_at from config where id = 1").fetchone()
                cb = float(cfg["budget"])
                conn.execute(
                    "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, null)",
                    (cfg["started_at"], cb, cb),
                )
            self._repair_double_booked_conn(conn)

    def _cfg(self, conn: sqlite3.Connection) -> dict:
        return dict(conn.execute("select * from config where id = 1").fetchone())

    def _log_event_conn(self, conn: sqlite3.Connection, frame: str, start_ts: int, kind: str, detail: str) -> None:
        conn.execute(
            "insert into events_log (created_at, frame, start_ts, kind, detail) values (?, ?, ?, ?, ?)",
            (_now(), frame, int(start_ts), kind, _safe_text(detail)),
        )
        conn.execute("delete from events_log where id < (select coalesce(max(id), 0) - 2000 from events_log)")

    def _balances_conn(self, conn: sqlite3.Connection) -> tuple[float, float, float, float]:
        """Возвращает (cash, equity, open_cost, open_val) внутри выделенного бюджета и реального кошелька."""
        cfg = self._cfg(conn)
        budget = float(cfg["budget"])
        cl = conn.execute(
            "select coalesce(sum(pnl), 0) as p from positions where status = 'closed'"
        ).fetchone()
        closed_pnl = float(cl["p"] or 0.0)
        open_cost = 0.0
        open_val = 0.0
        for row in conn.execute("select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"):
            open_cost += float(row["stake"]) + float(row["fee"])
            mk = float(row["mark"]) if row["mark"] is not None else float(row["price"])
            open_val += float(row["shares"]) * mk
        # Деньги в открытых лимитных ордерах тоже резервируются биржей из wallet_balance,
        # но в виртуальном cash стратегии учитываем бюджет - open_cost (плюс отдельно ограничиваем по wallet_balance).
        budget_cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, budget_cash + open_val)
        return budget_cash, equity, open_cost, open_val

    def _available_cash_conn(self, conn: sqlite3.Connection) -> float:
        """Свободный кэш для новых ордеров: минимум из лимита бюджета и реального баланса кошелька."""
        budget_cash, _eq, _oc, _ov = self._balances_conn(conn)
        cfg = self._cfg(conn)
        # Учитываем открытые лимитки, уже выставленные этой стратегией
        ord_locked = float(
            conn.execute(
                "select coalesce(sum(max(0.0, shares - filled_shares) * limit_px), 0) from live_orders where status = 'open'"
            ).fetchone()[0]
            or 0.0
        )
        eff_budget_cash = max(0.0, budget_cash - ord_locked)
        wb = cfg.get("wallet_balance")
        if wb is not None and math.isfinite(float(wb)):
            # wallet_balance от Polymarket уже без открытых позиций, но включает средства под ордера
            return max(0.0, min(eff_budget_cash, max(0.0, float(wb) - ord_locked)))
        return eff_budget_cash

    def _unhedged_windows_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> list[dict]:
        rows = conn.execute(
            "select frame, start_ts, side, shares, stake from positions where status = 'open'"
        ).fetchall()
        by_win: dict[tuple[str, int], dict[str, dict[str, float]]] = {}
        for row in rows:
            fr = row["frame"] or "1h"
            st_ts = int(row["start_ts"] or 0)
            if exclude_frame is not None and fr == exclude_frame and st_ts == int(exclude_start_ts or 0):
                continue
            b = by_win.setdefault(
                (fr, st_ts),
                {"shares": {"up": 0.0, "down": 0.0}, "stake": {"up": 0.0, "down": 0.0}},
            )
            sd = row["side"]
            if sd in ("up", "down"):
                b["shares"][sd] += float(row["shares"] or 0.0)
                b["stake"][sd] += float(row["stake"] or 0.0)
        out: list[dict] = []
        for (fr, st_ts), b in by_win.items():
            su, sd = b["shares"]["up"], b["shares"]["down"]
            inv = b["stake"]["up"] + b["stake"]["down"]
            if min(su, sd) - inv > 1e-9:
                continue  # замок собран — слот и резерв свободны
            diff = abs(su - sd)
            if diff <= 1e-9:
                continue
            heavy = "up" if su > sd else "down"
            sh_h = b["shares"][heavy]
            if sh_h <= 1e-9:
                continue
            avg_h = b["stake"][heavy] / sh_h
            out.append({
                "frame": fr,
                "start_ts": st_ts,
                "heavy": heavy,
                "need": diff,
                "reserve": base_mm.own_hedge_need(diff, avg_h),
            })
        return out

    def _window_state_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> dict:
        state = base_mm._empty_state()
        entry = conn.execute(
            "select kind from entries where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchone()
        if entry is not None:
            if entry["kind"] == "skip":
                state["skipped"] = True
            elif entry["kind"] == "merged":
                state["merged"] = True
            elif entry["kind"] == "stopped":
                state["stopped"] = True
        rows = conn.execute(
            "select side, role, price, shares, stake, opened_at from positions where start_ts = ? and frame = ? and status = 'open'",
            (int(start_ts), frame),
        ).fetchall()
        for row in rows:
            side = row["side"]
            st_val = float(row["stake"] or 0)
            sh_val = float(row["shares"] or 0)
            px_val = float(row["price"] or 0)
            state["window_stake"] += st_val
            state["stake_by_side"][side] = state["stake_by_side"].get(side, 0.0) + st_val
            state["shares_by_side"][side] = state["shares_by_side"].get(side, 0.0) + sh_val
            state["last_by_side"][side] = px_val
            if row["role"] == "main":
                state["main_stake"] += st_val
                state["main_side"] = state["main_side"] or side
            elif row["role"] == "hedge":
                state["hedge"] = True
            try:
                ot = datetime.fromisoformat(row["opened_at"]).timestamp()
                if state["first_add_ts"] is None or ot < state["first_add_ts"]:
                    state["first_add_ts"] = ot
            except Exception:
                pass
        return state

    def _open_orders_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> list[dict]:
        rows = conn.execute(
            "select * from live_orders where status = 'open' and start_ts = ? and frame = ? order by id",
            (int(start_ts), frame),
        ).fetchall()
        return [dict(r) for r in rows]

    def _record_position_fill_conn(
        self,
        conn: sqlite3.Connection,
        *,
        start_ts: int,
        frame: str,
        condition_id: str,
        slug: str,
        token_id: str,
        side: str,
        price: float,
        shares: float,
        stake: float,
        role: str,
        taker: bool,
        order_id: str,
    ) -> None:
        fee = calc_taker_fee(stake, price, fee_rate_for_frame(frame)) if taker else 0.0
        held = conn.execute(
            "select status from positions where token_id = ?", (token_id,)
        ).fetchone()
        if held is not None and str(held["status"]) != "open":
            self._log_event_conn(
                conn, frame, int(start_ts), "late_fill",
                f"{side} {shares:.2f} @{price:.2f} не добавлен: позиция уже закрыта",
            )
            return
        existing = conn.execute(
            "select * from positions where token_id = ? and status = 'open'", (token_id,)
        ).fetchone()
        if existing is not None:
            new_stake = float(existing["stake"]) + stake
            new_shares = float(existing["shares"]) + shares
            new_fee = float(existing["fee"] or 0.0) + fee
            new_price = new_stake / max(new_shares, 1e-9)
            conn.execute(
                "update positions set price = ?, shares = ?, stake = ?, fee = ?, mark = ?, order_id = ? where token_id = ?",
                (new_price, new_shares, new_stake, new_fee, price, order_id or existing["order_id"], token_id),
            )
        else:
            conn.execute(
                """insert or replace into positions (
                     token_id, start_ts, frame, condition_id, slug, side, role,
                     price, shares, stake, fee, mark, opened_at, status,
                     closed_at, close_price, pnl, close_reason, order_id
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, null, ?)""",
                (
                    token_id, int(start_ts), frame, condition_id, slug, side, role,
                    price, shares, stake, fee, price, _now(), order_id,
                ),
            )
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'add', ?, ?)
               on conflict(start_ts, frame) do update set reason = excluded.reason""",
            (int(start_ts), frame, f"{role} {side} @{price:.2f} ({stake:.2f}$)", _now()),
        )

    def _check_and_mark_lock_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> float | None:
        """Если собран положительный замок Up+Down, фиксирует виртуальный MERGE (ордера снимаются снаружи)."""
        state = self._window_state_conn(conn, start_ts, frame)
        lock = base_mm.window_lock(state)
        if lock <= 1e-9 or state.get("merged"):
            return None
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'merged', ?, ?)
               on conflict(start_ts, frame) do update set kind = 'merged', reason = excluded.reason""",
            (int(start_ts), frame, f"реальный замок (+{lock:.2f}$, ждёт резолва)", _now()),
        )
        self._log_event_conn(conn, frame, start_ts, "lock", f"замок собран +{lock:.2f}$ (ждёт резолва)")
        return lock

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        cfg = self._cfg(conn)
        cash, equity, _oc, _ov = self._balances_conn(conn)
        conn.execute(
            "insert into equity (observed_at, cash, equity, wallet_balance) values (?, ?, ?, ?)",
            (_now(), round(cash, 4), round(equity, 4), cfg.get("wallet_balance")),
        )
        conn.execute(
            """delete from equity
               where id != (select min(id) from equity)
                 and id not in (select id from (select id from equity order by id desc limit 50000))"""
        )

    # ---------- Управление рубильником, балансом и синхронизацией ----------

    def is_enabled(self) -> bool:
        with self._lock, self._connect(readonly=True) as conn:
            return bool(int(self._cfg(conn)["enabled"]))

    def set_enabled(self, enabled: bool) -> dict:
        with self._lock, self._connect() as conn:
            conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
            self._log_event_conn(conn, "sys", 0, "toggle", "включена" if enabled else "поставлена на паузу")
        if not enabled:
            self.cancel_all_open_orders("пауза реальной торговли")
        _ping(f"[Реал p_fair+] {'включена' if enabled else 'на паузе (ордера сняты)'}")
        return self.summary()

    def refresh_wallet(self) -> dict:
        info = self._exec().balance_now()
        now = _now()
        with self._lock, self._connect() as conn:
            if info.get("ok"):
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ?, last_error = '' where id = 1",
                    (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                )
            else:
                conn.execute(
                    "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                    (now, _safe_text(info.get("message") or "wallet check failed")),
                )
        return info

    def cancel_all_open_orders(self, reason: str = "отмена всех ордеров") -> int:
        with self._lock, self._connect(readonly=True) as conn:
            rows = [dict(r) for r in conn.execute("select * from live_orders where status = 'open'").fetchall()]
        res = self._exec().cancel_all()
        cancelled = 0
        with self._lock, self._connect() as conn:
            for r in rows:
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = ? where id = ? and status = 'open'",
                    (reason, r["id"]),
                )
                cancelled += 1
            if not res.get("ok"):
                conn.execute("update config set last_error = ? where id = 1", (_safe_text(res.get("reason")),))
            self._log_event_conn(conn, "sys", 0, "cancel_all", f"{reason} (снято {cancelled})")
        return cancelled

    def _repair_double_booked_conn(self, conn: sqlite3.Connection) -> int:
        """Убирает шары, которые один и тот же филл записал и из size_matched, и из ленты трейдов.

        Повторный запуск ничего не меняет: лишние строки журнала обнуляются в том же проходе.
        """
        orders = conn.execute("select * from live_orders where order_id <> ''").fetchall()
        fixed = 0
        windows: set[tuple[int, str]] = set()
        for order in orders:
            oid = str(order["order_id"] or "").strip().lower()
            if not oid:
                continue
            fills = list(conn.execute(
                "select fill_key, shares, stake from clob_fills where lower(order_id) = ? order by created_at",
                (oid,),
            ))
            if not fills:
                continue
            synthetic: list[sqlite3.Row] = []
            trades: list[sqlite3.Row] = []
            synthetic_sh = 0.0
            trade_sh = 0.0
            for fill in fills:
                sh = float(fill["shares"] or 0.0)
                if str(fill["fill_key"] or "").startswith("order-matched:"):
                    synthetic.append(fill)
                    synthetic_sh += sh
                else:
                    trades.append(fill)
                    trade_sh += sh
            cap = float(order["shares"] or 0.0)
            if cap <= 0:
                continue
            true = min(cap, max(synthetic_sh, trade_sh))
            extra = synthetic_sh + trade_sh - true
            if extra <= 0.05:
                if float(order["filled_shares"] or 0.0) > true + 0.05:
                    conn.execute(
                        "update live_orders set filled_shares = ? where id = ?",
                        (true, order["id"]),
                    )
                continue
            remaining = extra
            stake_cut = 0.0
            share_cut = 0.0
            for fill in list(reversed(trades)) + list(reversed(synthetic)):
                if remaining <= 0.05:
                    break
                sh = float(fill["shares"] or 0.0)
                if sh <= 1e-9:
                    continue
                cut = min(sh, remaining)
                st = float(fill["stake"] or 0.0)
                st_cut = st * (cut / sh)
                conn.execute(
                    "update clob_fills set shares = ?, stake = ? where fill_key = ?",
                    (sh - cut, max(0.0, st - st_cut), fill["fill_key"]),
                )
                remaining -= cut
                stake_cut += st_cut
                share_cut += cut
            if share_cut <= 0.05:
                continue
            true_now = min(cap, synthetic_sh + trade_sh - share_cut)
            conn.execute(
                "update live_orders set filled_shares = ? where id = ? and filled_shares > ?",
                (true_now, order["id"], true_now),
            )
            pos = conn.execute(
                "select * from positions where token_id = ?",
                (order["token_id"],),
            ).fetchone()
            # Закрытый результат не переписываем. Открытую ногу уменьшаем, иначе
            # хедж и стоп уходят на шары, которых на кошельке нет.
            if pos is not None and str(pos["status"]) == "open":
                new_sh = max(0.0, float(pos["shares"]) - share_cut)
                new_st = max(0.0, float(pos["stake"]) - stake_cut)
                new_px = (new_st / new_sh) if new_sh > 1e-9 else float(pos["price"])
                conn.execute(
                    """update positions
                       set shares = ?, stake = ?, price = ?, mark = ?
                       where token_id = ?""",
                    (new_sh, new_st, new_px, new_px, order["token_id"]),
                )
            windows.add((int(order["start_ts"]), str(order["frame"])))
            fixed += 1
            self._log_event_conn(
                conn, str(order["frame"]), int(order["start_ts"]), "repair",
                f"снят двойной филл {order['side']} {share_cut:.2f} шар.",
            )
        for st_ts, fr in windows:
            entry = conn.execute(
                "select kind from entries where start_ts = ? and frame = ?",
                (st_ts, fr),
            ).fetchone()
            if entry is None or entry["kind"] != "merged":
                continue
            state = self._window_state_conn(conn, st_ts, fr)
            if base_mm._invested(state) > 1e-9 and base_mm.window_lock(state) <= 1e-9:
                conn.execute(
                    "update entries set kind = 'add', reason = ? where start_ts = ? and frame = ?",
                    ("замок снят: лишние шары были двойной записью филла", st_ts, fr),
                )
        if fixed:
            log.info("pfair_live: снят двойной учёт филлов, ордеров %d", fixed)
        return fixed

    def _book_order_match_conn(self, conn: sqlite3.Connection, order: dict, snap: dict) -> bool:
        """Дописывает шары, которые биржа уже набрала по лимитке, но журнал ещё не видел.

        Закрытую позицию не переписывает: поздний филл только отмечается в clob_fills.
        """
        oid = str(order.get("order_id") or "").strip().lower()
        if not oid:
            return False
        try:
            matched = float(snap.get("shares") or 0.0)
        except (TypeError, ValueError):
            return False
        cap = float(order.get("shares") or 0.0)
        if cap > 0:
            matched = min(matched, cap)
        if matched <= 0.01:
            return False
        known = float(conn.execute(
            "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
            (oid,),
        ).fetchone()[0] or 0.0)
        delta = matched - known
        conn.execute(
            "update live_orders set filled_shares = ? where id = ? and filled_shares < ?",
            (matched, order["id"], matched),
        )
        if delta <= 0.05:
            return False
        try:
            px = float(snap.get("price") or 0.0)
        except (TypeError, ValueError):
            px = 0.0
        if not (0.0 < px < 1.0):
            px = float(order["limit_px"])
        stake = delta * px
        fill_key = f"order-matched:{oid}:{matched:.4f}"
        if conn.execute("select 1 from clob_fills where fill_key = ?", (fill_key,)).fetchone():
            return False
        token = str(snap.get("token_id") or order.get("token_id") or "")
        held = conn.execute(
            "select status from positions where token_id = ?", (token,)
        ).fetchone() if token else None
        conn.execute(
            """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at)
               values (?, ?, ?, ?, ?, ?, 0, ?)""",
            (fill_key, oid, token, delta, px, stake, _now()),
        )
        if held is not None and str(held["status"]) != "open":
            self._log_event_conn(
                conn, order["frame"], int(order["start_ts"]), "late_fill",
                f"{order['side']} +{delta:.2f} @{px:.2f} после закрытия, в позицию не добавлен",
            )
            return False
        state_before = self._window_state_conn(conn, int(order["start_ts"]), order["frame"])
        is_first = base_mm._invested(state_before) <= 1e-9
        pos_role = "main" if (order["role"] == "entry" and is_first) else "hedge"
        self._record_position_fill_conn(
            conn,
            start_ts=int(order["start_ts"]),
            frame=order["frame"],
            condition_id=order.get("condition_id") or "",
            slug=order.get("slug") or "",
            token_id=token,
            side=order["side"],
            price=px,
            shares=delta,
            stake=stake,
            role=pos_role,
            taker=False,
            order_id=oid,
        )
        self._log_event_conn(
            conn, order["frame"], int(order["start_ts"]), "fill",
            f"{pos_role} {order['side']} {delta:.2f} @{px:.2f} ({stake:.2f}$) по size_matched",
        )
        return True

    def _match_targets(self, orders: list[dict], now: float) -> list[dict]:
        """Открытые заявки всегда. Снятые с нулевым филлом — пачкой, пока окно не закрылось."""
        chosen: list[dict] = []
        cancelled: list[dict] = []
        horizon = now - ORDER_MATCH_AFTER_END_SEC
        for order in orders:
            oid = str(order.get("order_id") or "").strip().lower()
            if not oid:
                continue
            if order["status"] == "open":
                chosen.append(order)
                continue
            if order["status"] != "cancelled":
                continue
            if float(order.get("filled_shares") or 0.0) + 0.05 >= float(order.get("shares") or 0.0):
                continue
            if float(order.get("start_ts") or 0.0) + 3600.0 < horizon:
                continue
            if now - self._match_checked.get(oid, 0.0) < MATCH_RECHECK_SEC:
                continue
            cancelled.append(order)
        cancelled.sort(key=lambda row: float(row.get("placed_at") or 0.0), reverse=True)
        return chosen + cancelled[:8]

    def _read_matches(self, orders: list[dict], now: float) -> dict[str, dict | None]:
        ex = self._exec()
        if not hasattr(ex, "fetch_order_matched"):
            return {}
        found: dict[str, dict | None] = {}
        for order in orders:
            oid = str(order.get("order_id") or "").strip()
            key = oid.lower()
            if not key:
                continue
            found[key] = ex.fetch_order_matched(oid)
            self._match_checked[key] = now
        return found

    def sync_orders_and_fills(self) -> dict:
        """Сверяет открытые и недавно снятые лимитки с биржей и фиксирует реальные филлы."""
        now = time.time()
        with self._lock, self._connect(readonly=True) as conn:
            # Снятые заявки текущего окна тоже читаем: size_matched часто появляется
            # уже после того, как стакан перестал показывать ордер.
            tracked = [
                dict(r)
                for r in conn.execute(
                    """select * from live_orders
                       where order_id <> '' and status = 'open'
                       union all
                       select * from live_orders
                       where id in (
                         select id from live_orders
                         where order_id <> ''
                           and status = 'cancelled'
                           and filled_shares + 0.05 < shares
                           and start_ts + 3600 >= ?
                         order by placed_at desc
                         limit 8
                       )""",
                    (now - ORDER_MATCH_AFTER_END_SEC,),
                ).fetchall()
            ]
        if not tracked:
            return {"fills": 0, "closed_missing": 0}

        order_by_oid = {str(r["order_id"]).strip().lower(): r for r in tracked if r.get("order_id")}
        open_on_exchange = self._exec().fetch_open_order_ids()
        recent_fills = self._exec().fetch_recent_fills_for_orders(set(order_by_oid.keys()))
        matches = self._read_matches(self._match_targets(tracked, now), now)
        if open_on_exchange is not None:
            retry: list[dict] = []
            for order in tracked:
                if order["status"] != "open":
                    continue
                oid = str(order.get("order_id") or "").strip().lower()
                if not oid or oid in open_on_exchange:
                    continue
                if now - float(order.get("placed_at") or 0.0) < 4.0:
                    continue
                snap = matches.get(oid)
                if snap is not None and float(snap.get("shares") or 0.0) <= 0.01:
                    retry.append(order)
            if retry:
                # Филл в гонке с отменой часто виден со второй попытки, уже после ухода из стакана.
                time.sleep(0.25)
                for key, snap in self._read_matches(retry, time.time()).items():
                    if snap is not None:
                        matches[key] = snap

        new_fills = 0
        closed_missing = 0
        notices: list[str] = []
        orders_to_cancel_after_fill: list[tuple[int, str]] = []

        with self._lock, self._connect() as conn:
            # 1. Применяем новые подтверждённые филлы (идемпотентно по clob_fills.fill_key)
            for f in recent_fills:
                fk = f["fill_key"]
                if conn.execute("select 1 from clob_fills where fill_key = ?", (fk,)).fetchone():
                    continue
                oid = f["order_id"]
                ord_row = order_by_oid.get(oid)
                if ord_row is None:
                    continue
                sh = float(f["shares"])
                px = float(f["price"])
                if sh <= 0 or not (0.0 < px < 1.0):
                    continue
                cap = float(ord_row["shares"] or 0.0)
                known = float(conn.execute(
                    "select coalesce(sum(shares), 0) from clob_fills where lower(order_id) = ?",
                    (str(oid).strip().lower(),),
                ).fetchone()[0] or 0.0)
                # size_matched и лента трейдов описывают одни и те же шары.
                # В позицию пишем только то, чего журнал по этой заявке ещё не видел.
                book_sh = max(0.0, min(sh, cap - known)) if cap > 0 else 0.0
                stake = book_sh * px
                taker = bool(f.get("taker"))
                fr = ord_row["frame"]
                st_ts = int(ord_row["start_ts"])
                fee = calc_taker_fee(stake, px, fee_rate_for_frame(fr)) if taker and book_sh > 0 else 0.0
                conn.execute(
                    """insert into clob_fills (fill_key, order_id, token_id, shares, price, stake, fee, created_at)
                       values (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (fk, oid, ord_row["token_id"], book_sh, px, stake, fee, _now()),
                )
                if book_sh <= 0.05:
                    continue
                state_before = self._window_state_conn(conn, st_ts, fr)
                is_first = base_mm._invested(state_before) <= 1e-9
                pos_role = "main" if (ord_row["role"] == "entry" and is_first) else "hedge"
                self._record_position_fill_conn(
                    conn,
                    start_ts=st_ts,
                    frame=fr,
                    condition_id=ord_row["condition_id"],
                    slug=ord_row["slug"],
                    token_id=ord_row["token_id"],
                    side=ord_row["side"],
                    price=px,
                    shares=book_sh,
                    stake=stake,
                    role=pos_role,
                    taker=taker,
                    order_id=oid,
                )
                new_filled = min(cap, known + book_sh)
                fully = new_filled >= cap - 0.05
                conn.execute(
                    """update live_orders
                       set filled_shares = ?, fill_px = ?, filled_at = ?,
                           status = case when ? then 'filled' else status end,
                           reason = case when ? then ? else reason end
                       where id = ?""",
                    (
                        new_filled, px, now,
                        1 if fully else 0,
                        1 if fully else 0,
                        f"исполнено {new_filled:.2f} шар. @{px:.2f}",
                        ord_row["id"],
                    ),
                )
                new_fills += 1
                self._log_event_conn(conn, fr, st_ts, "fill", f"{pos_role} {ord_row['side']} {book_sh:.2f} @{px:.2f} ({stake:.2f}$)")
                notices.append(f"[Реал p_fair+] {fr}: филл {pos_role} {ord_row['side'].upper()} {book_sh:.2f} шар. @{px:.2f} ({stake:.2f} $)")

                # Если сработал entry, нужно немедленно снять встречную входную лимитку в этом окне
                if ord_row["role"] == "entry":
                    siblings = conn.execute(
                        "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ? and id <> ? and role = 'entry'",
                        (fr, st_ts, ord_row["id"]),
                    ).fetchall()
                    for sib in siblings:
                        if sib["order_id"]:
                            orders_to_cancel_after_fill.append((int(sib["id"]), str(sib["order_id"])))

                # Проверяем замок
                lock_pnl = self._check_and_mark_lock_conn(conn, st_ts, fr)
                if lock_pnl is not None:
                    notices.append(f"[Реал p_fair+] {fr}: ЗАМОК собран (+{lock_pnl:.2f} $, ждёт резолва)")
                    rest = conn.execute(
                        "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ?",
                        (fr, st_ts),
                    ).fetchall()
                    for ro in rest:
                        if ro["order_id"]:
                            orders_to_cancel_after_fill.append((int(ro["id"]), str(ro["order_id"])))

            # 1b. size_matched самой заявки. Лента трейдов его иногда ещё не содержит.
            for order in tracked:
                oid = str(order.get("order_id") or "").strip().lower()
                snap = matches.get(oid)
                if not snap:
                    continue
                if self._book_order_match_conn(conn, order, snap):
                    new_fills += 1
                    fr = order["frame"]
                    notices.append(
                        f"[Реал p_fair+] {fr}: филл {order['side'].upper()} "
                        f"{float(snap.get('shares') or 0):.2f} шар. по заявке"
                    )
                    if order["role"] == "entry":
                        siblings = conn.execute(
                            "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ? and id <> ? and role = 'entry'",
                            (fr, int(order["start_ts"]), order["id"]),
                        ).fetchall()
                        for sib in siblings:
                            if sib["order_id"]:
                                orders_to_cancel_after_fill.append((int(sib["id"]), str(sib["order_id"])))
                    lock_pnl = self._check_and_mark_lock_conn(conn, int(order["start_ts"]), order["frame"])
                    if lock_pnl is not None:
                        notices.append(f"[Реал p_fair+] {fr}: ЗАМОК собран (+{lock_pnl:.2f} $, ждёт резолва)")
                        rest = conn.execute(
                            "select id, order_id from live_orders where status = 'open' and frame = ? and start_ts = ?",
                            (fr, int(order["start_ts"])),
                        ).fetchall()
                        for ro in rest:
                            if ro["order_id"]:
                                orders_to_cancel_after_fill.append((int(ro["id"]), str(ro["order_id"])))

            # 2. Если ордер числится open в БД, но его уже нет в стакане (и он старше 4 с).
            # Неизвестный size_matched не превращаем в «снят с нулём»: тейкер тогда купит вторую ногу.
            if open_on_exchange is not None:
                for r in tracked:
                    if r["status"] != "open":
                        continue
                    oid = str(r["order_id"]).strip().lower()
                    if oid in open_on_exchange:
                        continue
                    if now - float(r["placed_at"] or 0.0) < 4.0:
                        continue
                    if oid in matches and matches[oid] is None:
                        continue
                    cur = conn.execute("select filled_shares, status from live_orders where id = ?", (r["id"],)).fetchone()
                    if cur and cur["status"] == "open":
                        fs = float(cur["filled_shares"] or 0.0)
                        new_st = "filled" if fs > 0.01 else "cancelled"
                        why = f"исполнено ({fs:.2f} шар.)" if fs > 0.01 else "снят биржей / истёк"
                        conn.execute(
                            "update live_orders set status = ?, reason = ? where id = ?",
                            (new_st, why, r["id"]),
                        )
                        closed_missing += 1

            if new_fills:
                self._snapshot_equity_conn(conn)

        # Снимаем лишние ордера на бирже (вне SQLite lock)
        seen_c: set[int] = set()
        for db_id, oid in orders_to_cancel_after_fill:
            if db_id in seen_c:
                continue
            seen_c.add(db_id)
            self._exec().cancel_order(oid)
            with self._lock, self._connect() as conn:
                conn.execute(
                    "update live_orders set status = 'cancelled', reason = 'снят после филла / замка' where id = ? and status = 'open'",
                    (db_id,),
                )

        for msg in notices:
            _ping(msg)

        return {"fills": new_fills, "closed_missing": closed_missing}

    @staticmethod
    def _lock_after_buy(state: dict, side: str, add_shares: float, add_stake: float) -> float:
        """Замок после дополнительной покупки. Положительный — пара уже в плюсе."""
        shares = {
            "up": base_mm._shares(state, "up"),
            "down": base_mm._shares(state, "down"),
        }
        shares[side] = shares.get(side, 0.0) + float(add_shares)
        cost = base_mm._invested(state) + float(add_stake)
        return min(shares["up"], shares["down"]) - cost

    def _hedge_buy(
        self,
        ex: Any,
        state: dict,
        side: str,
        token_id: str,
        need_shares: float,
        cap_px: float,
        ask: float | None,
    ) -> tuple[float, float] | None:
        """Ставка тейкер-хеджа: не дороже потолка замка и не больше доступного ask.

        Возвращает (stake, limit_px) либо None, если объёма не хватает на положительный замок.
        """
        cap = round(float(cap_px), 2)
        if cap < 0.01 or need_shares <= 1e-6:
            return None
        if ask is None or ask > cap + 1e-9:
            return None
        unit = min(float(ask), cap)
        full = max(MIN_STAKE, round(need_shares * unit + 1e-9, 2))
        if full / unit + 1e-9 < need_shares:
            full = round(full + 0.01, 2)
        depth = ex.ask_depth_usd(token_id, cap) if hasattr(ex, "ask_depth_usd") else None
        if depth is None:
            stake = full
        else:
            stake = min(full, math.floor(float(depth) * 100.0) / 100.0)
        if stake + 1e-9 < MIN_STAKE:
            return None
        shares = stake / unit
        if self._lock_after_buy(state, side, shares, stake) <= 1e-9:
            return None
        # Лимит равен текущему ask, не потолку. Если книга уйдёт выше, этот тик
        # пропускается и следующий повторит попытку, пока ask ещё внутри замка.
        return stake, round(unit, 2)

    # ---------- Один тик стратегии (реальные ордера) ----------

    def apply_tick(
        self,
        start_ts: int,
        end_ts: int,
        frame: str,
        span: float,
        now: float,
        window: dict | None,
        book_quotes: dict | None,
        toxic: str | None,
        toxic_source: str | None = None,
        bad_ping: str | None = None,
        p_fair_up: float | None = None,
        strike_source: str = "gamma_ptb",
        allow_fok: bool = True,
        write_equity: bool = False,
    ) -> dict:
        events: list[str] = []
        mins_left = (end_ts - now) / 60.0
        slug = (window or {}).get("slug") or ""
        cond = (window or {}).get("condition_id") or ""
        tokens = (
            {"up": window["up_token"], "down": window["down_token"]}
            if window and window.get("up_token") and window.get("down_token")
            else None
        )
        win_key = (frame, int(start_ts))

        # Фаза 1: читаем состояние и планируем действия под блокировкой SQLite (без сетевых вызовов!)
        stale_orders_to_cancel: list[dict] = []
        plan_cancels: list[tuple[dict, str]] = []
        plan_places: list[dict] = []
        plan_take: dict | None = None
        plan_snipe: dict | None = None
        plan_stop_sell: dict | None = None
        enabled = False

        with self._lock, self._connect() as conn:
            cfg = self._cfg(conn)
            enabled = bool(int(cfg["enabled"]))

            # Старые ордера из предыдущих окон — снять
            stale = conn.execute(
                "select * from live_orders where status = 'open' and frame = ? and start_ts < ?",
                (frame, int(start_ts)),
            ).fetchall()
            for r in stale:
                stale_orders_to_cancel.append(dict(r))

            for old_key in [k for k in self._pending_fok if k[0] == frame and k[1] < int(start_ts)]:
                self._pending_fok.pop(old_key, None)

            state = self._window_state_conn(conn, start_ts, frame)
            open_orders = self._open_orders_conn(conn, start_ts, frame)

            # Переоценка открытых позиций по середине стакана
            if tokens and book_quotes and base_mm._invested(state) > 1e-9 and write_equity:
                for side in ("up", "down"):
                    b = base_mm._price(book_quotes.get(f"{side}_bid"))
                    a = base_mm._price(book_quotes.get(f"{side}_ask"))
                    if b is not None and a is not None:
                        conn.execute(
                            "update positions set mark = ? where token_id = ? and status = 'open'",
                            ((b + a) / 2.0, tokens[side]),
                        )

            if not enabled:
                for o in open_orders:
                    plan_cancels.append((o, "пауза реальной торговли"))
            elif state.get("merged"):
                for o in open_orders:
                    plan_cancels.append((o, "окно уже закрыто замком"))
            elif tokens and book_quotes:
                _bcash, equity, _oc, _ov = self._balances_conn(conn)
                avail_cash = self._available_cash_conn(conn)
                inv_now = base_mm._invested(state)
                other_unh = self._unhedged_windows_conn(conn, frame, start_ts) if inv_now <= 1e-9 else []
                other_res = base_mm._cents(sum(u["reserve"] for u in other_unh)) if inv_now <= 1e-9 else 0.0
                avail_decision = max(0.0, avail_cash - other_res) if inv_now <= 1e-9 else avail_cash
                anti_corr_full = inv_now <= 1e-9 and len(other_unh) >= MAX_UNHEDGED_WINDOWS

                # 0. Проверка долетевшего FOK-снайпа (60 мс подтверждение)
                pending_req = self._pending_fok.get(win_key)
                if pending_req is not None and now >= float(pending_req["arrive_at"]) - 1e-9:
                    self._pending_fok.pop(win_key, None)
                    if (
                        pending_req.get("strike_source") == "gamma_ptb"
                        and inv_now <= 1e-9
                        and not state.get("skipped")
                        and not state.get("stopped")
                        and not anti_corr_full
                        and frame in TRADE_FRAMES
                    ):
                        f_side = pending_req["side"]
                        live_ask = base_mm._price(book_quotes.get(f"{f_side}_ask"))
                        if live_ask is not None and live_ask <= float(pending_req["limit_px"]) + 1e-9:
                            f_stake = base_mm.entry_stake(equity, avail_decision, live_ask)
                            if f_stake is not None:
                                f_stake = max(MIN_STAKE, f_stake)
                                own_res = base_mm.own_hedge_need(f_stake / live_ask, live_ask)
                                if (
                                    avail_decision + 1e-9 >= f_stake + own_res
                                    and pv2.is_entry_hedgeable(f_stake, f_stake / live_ask, live_ask)
                                ):
                                    plan_snipe = {
                                        "side": f_side,
                                        "token_id": tokens[f_side],
                                        "limit_px": float(pending_req["limit_px"]),
                                        "ask": live_ask,
                                        "stake": f_stake,
                                    }

                if plan_snipe is None:
                    # Только официальный Gamma price_to_beat (как в pfair_v2)
                    effective_allow_fok = bool(allow_fok and strike_source == "gamma_ptb")
                    spot_start_blocked = strike_source != "gamma_ptb"

                    # Для next_actions_fair даём доступный кэш С УЧЁТОМ уже выставленных наших лимиток в этом окне,
                    # чтобы он не снимал собственные лимитки из-за того, что их сумма уже вычтена из avail_cash.
                    own_ord_locked = sum(
                        max(0.0, float(o["shares"]) - float(o.get("filled_shares") or 0.0)) * float(o["limit_px"])
                        for o in open_orders
                    )
                    actions = base_mm.next_actions_fair(
                        mins_left,
                        book_quotes,
                        avail_decision + own_ord_locked,
                        equity,
                        state,
                        open_orders,
                        p_fair_up,
                        toxic,
                        span,
                        frame,
                        now,
                        bad_ping,
                        allow_fok=effective_allow_fok,
                    )

                    if inv_now <= 1e-9 and spot_start_blocked:
                        actions["snipe"] = None
                        actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                        for order in open_orders:
                            if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                                actions["cancel"].append((order["id"], "ждём официальный Gamma price_to_beat"))

                    if frame not in TRADE_FRAMES or anti_corr_full:
                        actions["snipe"] = None
                        actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                        if anti_corr_full:
                            for order in open_orders:
                                if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                                    actions["cancel"].append((order["id"], "анти-корреляция 1h (≥2 открытых ног)"))

                    # Резерв кэша под собственный хедж + защита от нехеджируемых входов
                    if inv_now <= 1e-9:
                        if actions["snipe"] is not None:
                            sn_c = actions["snipe"]
                            sn_need = float(sn_c["stake"]) + base_mm.own_hedge_need(float(sn_c["shares"]), float(sn_c["limit_px"]))
                            if (
                                avail_decision + own_ord_locked + 1e-9 < sn_need
                                or not pv2.is_entry_hedgeable(float(sn_c["stake"]), float(sn_c["shares"]), float(sn_c["limit_px"]))
                            ):
                                actions["snipe"] = None
                        kept_places = []
                        rem_cash = avail_decision
                        for p in actions.get("places") or []:
                            if p.get("role") == "entry":
                                p_sh = max(MIN_SHARES, float(p["shares"]))
                                p_st = max(MIN_STAKE, round(p_sh * float(p["limit_px"]), 2))
                                p_need = p_st + base_mm.own_hedge_need(p_sh, float(p["limit_px"]))
                                if (
                                    rem_cash + 1e-9 < p_need
                                    or not pv2.is_entry_hedgeable(p_st, p_sh, float(p["limit_px"]))
                                ):
                                    continue
                                p = {**p, "shares": p_sh, "stake": p_st}
                                rem_cash -= p_st
                            kept_places.append(p)
                        actions["places"] = kept_places

                        for order in open_orders:
                            if order.get("role") != "entry":
                                continue
                            if any(oid == order["id"] for oid, _ in actions["cancel"]):
                                continue
                            o_stake = max(MIN_STAKE, round(float(order["shares"]) * float(order["limit_px"]), 2))
                            o_sh = o_stake / float(order["limit_px"])
                            o_need = o_stake + base_mm.own_hedge_need(o_sh, float(order["limit_px"]))
                            if not pv2.is_entry_hedgeable(o_stake, o_sh, float(order["limit_px"])):
                                actions["cancel"].append((order["id"], "вход нехеджируем (мин. хедж 1$)"))
                            elif avail_decision + own_ord_locked + 1e-9 < o_need:
                                actions["cancel"].append((order["id"], "резерв кэша под хедж"))

                    # Подтверждение стопа 30 с
                    if actions["stop_sell"] is not None:
                        since = self._stop_since.setdefault(win_key, now)
                        if (now - since) < STOP_CONFIRM_SEC - 1e-9:
                            actions["stop_sell"] = None
                            actions["cancel"] = [
                                (oid, r) for oid, r in actions["cancel"]
                                if r != "стоп-продажа односторонней ноги"
                            ]
                        else:
                            self._stop_since.pop(win_key, None)
                    else:
                        self._stop_since.pop(win_key, None)

                    ord_by_id = {int(o["id"]): o for o in open_orders}
                    cancelled_ids: set[int] = set()
                    for oid, reason in actions["cancel"]:
                        o = ord_by_id.get(int(oid))
                        if o is None:
                            continue
                        # Анти-спам: неэкстренную перестановку делаем не чаще REQUOTE_COOLDOWN_SEC
                        age_ord = now - float(o.get("placed_at") or 0.0)
                        if not _is_urgent_cancel(reason) and age_ord < REQUOTE_COOLDOWN_SEC:
                            continue
                        plan_cancels.append((o, reason))
                        cancelled_ids.add(int(oid))

                    if actions["stop_sell"] is not None:
                        ss = actions["stop_sell"]
                        pos_row = conn.execute(
                            "select * from positions where start_ts = ? and frame = ? and side = ? and status = 'open'",
                            (int(start_ts), frame, ss["side"]),
                        ).fetchone()
                        if pos_row is not None:
                            plan_stop_sell = {
                                "side": ss["side"],
                                "price": float(ss["price"]),
                                "token_id": pos_row["token_id"],
                                "shares": float(pos_row["shares"]),
                                "stake": float(pos_row["stake"]),
                                "fee": float(pos_row["fee"] or 0.0),
                            }
                    elif actions["skip"]:
                        conn.execute(
                            "insert or ignore into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'skip', ?, ?)",
                            (int(start_ts), frame, actions["skip"], _now()),
                        )
                        events.append("skip")
                    elif actions["snipe"] is not None and win_key not in self._pending_fok:
                        sn = actions["snipe"]
                        self._pending_fok[win_key] = {
                            "side": sn["side"],
                            "limit_px": sn["limit_px"],
                            "p_fair": sn["p_fair"],
                            "strike_source": strike_source,
                            "arrive_at": now + pv2.FOK_CONFIRM_SEC,
                        }
                        events.append(f"queue fok {sn['side']} <={sn['limit_px']:.2f}")
                    elif actions["take"] is not None:
                        leg = actions["take"]
                        heavy, _light, need = base_mm._imbalance(state)
                        avg_heavy = 0.0
                        if heavy and base_mm._shares(state, heavy) > 1e-9:
                            avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0.0) / base_mm._shares(state, heavy)
                        age = 0.0
                        if state.get("first_add_ts") is not None:
                            age = max(0.0, float(now) - float(state["first_add_ts"]))
                        cap_px = base_mm._cents(base_mm.effective_pair_max(frame, age) - avg_heavy)
                        plan_take = {
                            "side": leg["side"],
                            "token_id": tokens[leg["side"]],
                            "price": float(leg["price"]),
                            "stake": max(MIN_STAKE, float(leg["stake"])),
                            "cap_px": cap_px,
                            "need_shares": float(need),
                        }
                    elif actions["merge"] and not state.get("merged"):
                        lock_pnl = self._check_and_mark_lock_conn(conn, start_ts, frame)
                        if lock_pnl is not None:
                            events.append(f"lock +{lock_pnl:.2f}$")
                    else:
                        # Новые лимитки ставим только если нет активного (не отменяемого) ордера на этой стороне
                        active_sides = {
                            o["side"] for o in open_orders if int(o["id"]) not in cancelled_ids
                        }
                        for p in actions.get("places") or []:
                            if p["side"] in active_sides:
                                continue
                            p_sh = max(MIN_SHARES, round(float(p["shares"]), 2))
                            p_px = round(float(p["limit_px"]), 2)
                            plan_places.append({
                                "side": p["side"],
                                "token_id": tokens[p["side"]],
                                "limit_px": p_px,
                                "shares": p_sh,
                                "role": p["role"],
                            })

            if write_equity:
                self._snapshot_equity_conn(conn)
            _LIVE_META["unhedgedCount"] = len(self._unhedged_windows_conn(conn))

        # Фаза 2: сетевые вызовы на Polymarket CLOB (вне блокировки SQLite!)
        ex = self._exec()
        notices: list[str] = []
        changed = False

        # 2a. Снять заявки и дождаться, что биржа их отпустила. В базе строка
        # остаётся открытой, пока sync не увидит филл или отсутствие в стакане:
        # иначе тейкер уходит поверх ещё живой лимитки.
        cancel_rows = list(stale_orders_to_cancel) + [o for o, _reason in plan_cancels]
        cancel_ids = [str(o.get("order_id") or "") for o in cancel_rows if o.get("order_id")]
        if hasattr(ex, "confirm_cancelled"):
            still_open = ex.confirm_cancelled(cancel_ids)
        else:
            for oid in cancel_ids:
                ex.cancel_order(oid)
            still_open = set()
        if cancel_ids:
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("pfair_live: sync после отмены не удался", exc_info=True)
        for o in stale_orders_to_cancel:
            events.append(f"cancel stale {o['side']}")
        for o, reason in plan_cancels:
            events.append(f"cancel {o['side']} ({reason})")

        # 2b. Стоп-продажа односторонней ноги (FAK SELL).
        # Если за время отмены хедж уже исполнился, продавать ногу нельзя.
        if plan_stop_sell is not None:
            with self._lock, self._connect() as conn:
                state_now = self._window_state_conn(conn, start_ts, frame)
            _heavy, _light, need_now = base_mm._imbalance(state_now)
            if state_now.get("merged") or _heavy != plan_stop_sell["side"] or need_now <= 1e-6:
                plan_stop_sell = None
                events.append("stop skipped")
        if plan_stop_sell is not None:
            res_s = ex.market_sell_fak(plan_stop_sell["token_id"], plan_stop_sell["shares"], plan_stop_sell["price"])
            with self._lock, self._connect() as conn:
                if res_s.get("ok"):
                    proceeds = float(res_s["proceeds_usd"])
                    cpx = float(res_s["fill_price"] or plan_stop_sell["price"])
                    book_sh = float(plan_stop_sell["shares"])
                    sold = min(book_sh, float(res_s.get("shares") or book_sh))
                    stake0 = float(plan_stop_sell["stake"])
                    fee0 = float(plan_stop_sell["fee"])
                    part = (sold / book_sh) if book_sh > 1e-9 else 1.0
                    cost = stake0 * part
                    fee_part = fee0 * part
                    pnl = proceeds - cost - fee_part
                    partial = sold + 0.05 < book_sh
                    if partial:
                        remain_sh = book_sh - sold
                        remain_px = (stake0 - cost) / remain_sh if remain_sh > 1e-9 else cpx
                        slice_id = f"{plan_stop_sell['token_id']}:stop:{res_s.get('order_id') or int(now * 1000)}"
                        conn.execute(
                            """insert or ignore into positions (
                                 token_id, start_ts, frame, condition_id, slug, side, role,
                                 price, shares, stake, fee, mark, opened_at, status,
                                 closed_at, close_price, pnl, close_reason, order_id
                               ) values (?, ?, ?, '', '', ?, 'stop', ?, ?, ?, ?, ?, ?, 'closed', ?, ?, ?, ?, ?)""",
                            (
                                slice_id, int(start_ts), frame, plan_stop_sell["side"],
                                cpx, sold, cost, fee_part, cpx, _now(),
                                _now(), cpx, pnl, f"стоп-продажа CLOB @{cpx:.2f} частично",
                                str(res_s.get("order_id") or ""),
                            ),
                        )
                        conn.execute(
                            """update positions
                               set shares = ?, stake = ?, fee = ?, price = ?, mark = ?
                               where token_id = ? and status = 'open'""",
                            (
                                remain_sh, max(0.0, stake0 - cost), max(0.0, fee0 - fee_part),
                                remain_px, cpx, plan_stop_sell["token_id"],
                            ),
                        )
                    else:
                        conn.execute(
                            """update positions
                               set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                               where token_id = ? and status = 'open'""",
                            (_now(), cpx, pnl, f"стоп-продажа CLOB @{cpx:.2f}", cpx, plan_stop_sell["token_id"]),
                        )
                        conn.execute(
                            """insert into entries (start_ts, frame, kind, reason, created_at)
                               values (?, ?, 'stopped', ?, ?)
                               on conflict(start_ts, frame) do update set kind = 'stopped', reason = excluded.reason""",
                            (int(start_ts), frame, f"стоп-продажа {plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)", _now()),
                        )
                    self._log_event_conn(conn, frame, start_ts, "stop_sell", f"{plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)" + (" частично" if partial else ""))
                    self._snapshot_equity_conn(conn)
                    changed = True
                    events.append(f"stop-sell {plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)")
                    notices.append(f"[Реал p_fair+] {frame}: СТОП-продажа {plan_stop_sell['side'].upper()} @{cpx:.2f} ({pnl:+.2f} $)")
                else:
                    err = _safe_text(res_s.get("reason") or "stop sell failed")
                    conn.execute("update config set last_error = ? where id = 1", (err,))
                    self._log_event_conn(conn, frame, start_ts, "stop_err", err)
                    events.append(f"stop-sell err: {err}")

        # 2c. FOK/FAK снайп (первая нога тейкером).
        # Лимитка, снятая на прошлом тике, могла исполниться уже после решения о снайпе.
        if plan_snipe is not None:
            try:
                self.sync_orders_and_fills()
            except Exception:
                log.warning("pfair_live: sync перед снайпом не удался", exc_info=True)
            with self._lock, self._connect(readonly=True) as conn:
                state_now = self._window_state_conn(conn, start_ts, frame)
            if state_now.get("merged") or base_mm._invested(state_now) > 1e-9:
                events.append("snipe skip: нога уже открыта")
                plan_snipe = None
        if plan_snipe is not None:
            res_f = ex.market_buy_fak(plan_snipe["token_id"], plan_snipe["stake"], plan_snipe["limit_px"])
            with self._lock, self._connect() as conn:
                if res_f.get("balance") is not None:
                    conn.execute(
                        "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ? where id = 1",
                        (float(res_f["balance"]), float(res_f.get("allowance") or 0.0), _now()),
                    )
                if res_f.get("ok"):
                    sh = float(res_f["shares"])
                    px = float(res_f["fill_price"])
                    st = float(res_f["filled_usd"])
                    self._record_position_fill_conn(
                        conn,
                        start_ts=start_ts,
                        frame=frame,
                        condition_id=cond,
                        slug=slug,
                        token_id=plan_snipe["token_id"],
                        side=plan_snipe["side"],
                        price=px,
                        shares=sh,
                        stake=st,
                        role="main",
                        taker=True,
                        order_id=str(res_f.get("order_id") or ""),
                    )
                    self._log_event_conn(conn, frame, start_ts, "snipe", f"{plan_snipe['side']} {sh:.2f} @{px:.2f} ({st:.2f}$)")
                    self._snapshot_equity_conn(conn)
                    changed = True
                    events.append(f"snipe {plan_snipe['side']} @{px:.2f} ({st:.2f}$)")
                    notices.append(f"[Реал p_fair+] {frame}: снайп {plan_snipe['side'].upper()} @{px:.2f} ({st:.2f} $)")
                else:
                    self._log_event_conn(conn, frame, start_ts, "snipe_miss", res_f.get("reason") or res_f.get("status") or "")

        # 2d. Немедленный тейкер-хедж (FAK BUY) только на недостающие шары
        # и только после того, как лимитка на этот токен ушла из стакана.
        if plan_take is not None:
            with self._lock, self._connect() as conn:
                busy = conn.execute(
                    "select 1 from live_orders where status = 'open' and token_id = ?",
                    (plan_take["token_id"],),
                ).fetchone()
                state_now = self._window_state_conn(conn, start_ts, frame)
            if busy is not None or str(plan_take["token_id"]).lower() in {x.lower() for x in still_open}:
                events.append("hedge wait cancel")
            elif state_now.get("merged"):
                events.append("hedge already locked")
            else:
                _heavy, light, need = base_mm._imbalance(state_now)
                ask = base_mm._price((book_quotes or {}).get(f"{plan_take['side']}_ask"))
                sized = None
                if light == plan_take["side"] and need > 1e-6:
                    sized = self._hedge_buy(
                        ex, state_now, plan_take["side"], plan_take["token_id"],
                        need, float(plan_take.get("cap_px") or plan_take["price"]), ask,
                    )
                if sized is None:
                    with self._lock, self._connect() as conn:
                        self._log_event_conn(conn, frame, start_ts, "hedge_miss", "хедж не даёт замок или ask выше потолка")
                    events.append("hedge skip")
                else:
                    stake, cap_px = sized
                    res_t = ex.market_buy_fak(plan_take["token_id"], stake, cap_px, slippage=0.0)
                    with self._lock, self._connect() as conn:
                        if res_t.get("balance") is not None:
                            conn.execute(
                                "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ? where id = 1",
                                (float(res_t["balance"]), float(res_t.get("allowance") or 0.0), _now()),
                            )
                        if res_t.get("ok"):
                            sh = float(res_t["shares"])
                            px = float(res_t["fill_price"])
                            st = float(res_t["filled_usd"])
                            self._record_position_fill_conn(
                                conn,
                                start_ts=start_ts,
                                frame=frame,
                                condition_id=cond,
                                slug=slug,
                                token_id=plan_take["token_id"],
                                side=plan_take["side"],
                                price=px,
                                shares=sh,
                                stake=st,
                                role="hedge",
                                taker=True,
                                order_id=str(res_t.get("order_id") or ""),
                            )
                            self._log_event_conn(conn, frame, start_ts, "taker_hedge", f"{plan_take['side']} {sh:.2f} @{px:.2f} ({st:.2f}$)")
                            lock_pnl = self._check_and_mark_lock_conn(conn, start_ts, frame)
                            self._snapshot_equity_conn(conn)
                            changed = True
                            events.append(f"taker hedge {plan_take['side']} @{px:.2f} ({st:.2f}$)")
                            if lock_pnl is not None:
                                events.append(f"lock +{lock_pnl:.2f}$")
                                notices.append(f"[Реал p_fair+] {frame}: ЗАМОК (тейкер-хедж @{px:.2f}, +{lock_pnl:.2f} $)")
                            else:
                                notices.append(f"[Реал p_fair+] {frame}: тейкер-хедж {plan_take['side'].upper()} @{px:.2f} ({st:.2f} $)")
                        else:
                            err = _safe_text(res_t.get("reason") or res_t.get("status") or "hedge rejected")
                            self._log_event_conn(conn, frame, start_ts, "hedge_miss", err)

        # 2e. Постановка реальных GTC post_only BUY лимиток.
        # На токен, где заявка ещё открыта, новую не ставим.
        for p in plan_places:
            place_shares = float(p["shares"])
            with self._lock, self._connect(readonly=True) as conn:
                busy = conn.execute(
                    "select 1 from live_orders where status = 'open' and token_id = ?",
                    (p["token_id"],),
                ).fetchone()
                state_now = self._window_state_conn(conn, start_ts, frame)
                if state_now.get("merged") or base_mm.window_lock(state_now) > 1e-9:
                    events.append(f"place-skip {p['side']}: замок уже собран")
                    continue
                if p["role"] == "entry" and base_mm._invested(state_now) > 1e-9:
                    events.append(f"place-skip {p['side']}: первая нога уже открыта")
                    continue
                if p["role"] == "hedge":
                    _heavy, light, need = base_mm._imbalance(state_now)
                    if light != p["side"] or need <= 0.05:
                        events.append(f"place-skip {p['side']}: хедж больше не нужен")
                        continue
                    place_shares = min(place_shares, max(MIN_SHARES, round(float(need), 2)))
            if busy is not None:
                events.append(f"place-wait {p['side']}")
                continue
            res_p = ex.place_limit_buy(p["token_id"], p["limit_px"], place_shares)
            with self._lock, self._connect() as conn:
                if res_p.get("ok") and res_p.get("order_id"):
                    conn.execute(
                        """insert into live_orders (
                             order_id, start_ts, frame, condition_id, slug, token_id,
                             side, limit_px, shares, filled_shares, role, placed_at, status, reason
                           ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 'open', '')""",
                        (
                            res_p["order_id"], int(start_ts), frame, cond, slug, p["token_id"],
                            p["side"], p["limit_px"], place_shares, p["role"], now,
                        ),
                    )
                    conn.execute("update config set last_error = '' where id = 1")
                    events.append(f"place {p['role']} {p['side']} @{p['limit_px']:.2f} ({place_shares:.1f}sh)")
                else:
                    st = str(res_p.get("status") or "error")
                    why = _safe_text(res_p.get("reason") or st)
                    if st != "post_only_rejected":
                        conn.execute("update config set last_error = ? where id = 1", (why,))
                        self._log_event_conn(conn, frame, start_ts, "order_err", f"{p['role']} {p['side']} @{p['limit_px']:.2f}: {why}")
                    events.append(f"place-skip {p['side']}: {why}")

        for msg in notices:
            _ping(msg)

        return {"events": events, "changed": changed}

    # ---------- Резолв и переоценка ----------

    def open_positions(self) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            return [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]

    def mark(self, prices: dict[str, float]) -> None:
        if not prices:
            return
        with self._lock, self._connect() as conn:
            for token, px in prices.items():
                if px is not None and 0 < float(px) < 1:
                    conn.execute(
                        "update positions set mark = ? where token_id = ? and status = 'open'",
                        (float(px), token),
                    )

    def settle_batch(self, items: list[tuple[str, str]]) -> int:
        if not items:
            return 0
        count = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for token_id, winning_token in items:
                row = conn.execute(
                    "select * from positions where token_id = ? and status = 'open'", (token_id,)
                ).fetchone()
                if row is None or not winning_token:
                    continue
                won = winning_token == token_id
                close_price = 1.0 if won else 0.0
                proceeds = float(row["shares"]) * close_price
                entry_fee = float(row["fee"] or 0.0)
                pnl = proceeds - float(row["stake"]) - entry_fee
                reason = "окно закрылось в нашу сторону" if won else "окно закрылось против нас"
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                       where token_id = ?""",
                    (_now(), close_price, pnl, reason, close_price, token_id),
                )
                self._log_event_conn(
                    conn, row["frame"], int(row["start_ts"]), "settle",
                    f"{row['side']} {row['role']} {'WIN' if won else 'LOSS'} {pnl:+.2f}$",
                )
                count += 1
            if count:
                self._snapshot_equity_conn(conn)
                notices.append(f"[Реал p_fair+] закрыто по резолву позиций: {count}")
        for msg in notices:
            _ping(msg)
        return count

    # ---------- Сводка для API и дашборда /pfair-live ----------

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            enabled = bool(int(cfg["enabled"]))
            cash, equity, open_cost, _open_val = self._balances_conn(conn)
            avail_cash = self._available_cash_conn(conn)
            unhedged = self._unhedged_windows_conn(conn)
            hedge_reserve = base_mm._cents(sum(u["reserve"] for u in unhedged))
            fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from positions").fetchone()[0] or 0.0)
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()]
            closed = [dict(r) for r in conn.execute("select * from positions where status = 'closed' order by closed_at desc limit 50").fetchall()]
            open_orders = [dict(r) for r in conn.execute("select * from live_orders where status = 'open' order by placed_at desc").fetchall()]
            recent_orders = [dict(r) for r in conn.execute("select * from live_orders order by id desc limit 40").fetchall()]
            recent_events = [dict(r) for r in conn.execute("select * from events_log order by id desc limit 30").fetchall()]
            eq_rows = conn.execute("select observed_at, equity from equity order by id asc").fetchall()
            history = conn.execute(
                """select start_ts, frame, max(closed_at) as closed_at,
                          sum(pnl) as pnl, count(distinct side) as sides
                   from positions
                   where status = 'closed' and closed_at is not null
                   group by start_ts, frame
                   order by max(closed_at)"""
            ).fetchall()
            closed_pnl_by_frame = {
                row["frame"] or "1h": float(row["pnl"] or 0.0)
                for row in conn.execute("select frame, sum(pnl) as pnl from positions where status = 'closed' group by frame")
            }

        open_rows = []
        floating: dict[str, float] = {}
        for item in opened:
            mk = float(item["mark"]) if item["mark"] is not None else float(item["price"])
            val = float(item["shares"]) * mk
            fee = float(item.get("fee") or 0.0)
            unr = val - float(item["stake"]) - fee
            item["value"] = round(val, 4)
            item["pnl"] = round(unr, 4)
            open_rows.append(item)
            fr = item.get("frame") or "1h"
            floating[fr] = floating.get(fr, 0.0) + unr

        markets_view = []
        for fr, label in MARKETS:
            cp = closed_pnl_by_frame.get(fr, 0.0)
            op = floating.get(fr, 0.0)
            markets_view.append({
                "frame": fr,
                "label": label,
                "closedPnl": round(cp, 2),
                "openPnl": round(op, 2),
                "pnl": round(cp + op, 2),
                "fair": _LIVE_FAIR.get(fr),
                "orders": [o for o in open_orders if o.get("frame") == fr],
            })

        wins = sum(1 for r in history if float(r["pnl"] or 0.0) > 1e-9)
        losses = sum(1 for r in history if float(r["pnl"] or 0.0) < -1e-9)
        closed_pnl_total = sum(float(r["pnl"] or 0.0) for r in history)
        total_pnl = equity - budget

        if eq_rows:
            if len(eq_rows) > 1500:
                head, tail = eq_rows[:-750], eq_rows[-750:]
                step = max(1, len(head) // 750)
                sampled = [head[0]] + head[1::step] + tail
            else:
                sampled = eq_rows
            curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in sampled]
        else:
            curve = [{"observed_at": started, "equity": round(budget, 2)}]
        curve.append({"observed_at": _now(), "equity": round(equity, 2)})

        return {
            "strategy": "pfair_live",
            "label": "Реальный счёт 2 · p_fair+ (4×1h)",
            "enabled": enabled,
            "budget": round(budget, 2),
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "availCash": round(avail_cash, 2),
            "equity": round(equity, 2),
            "openStake": round(open_cost, 2),
            "closedPnl": round(closed_pnl_total, 2),
            "totalPnl": round(total_pnl, 2),
            "feesPaid": round(fees_paid, 4),
            "hedgeReserve": round(hedge_reserve, 2),
            "unhedgedCount": len(unhedged),
            "maxUnhedged": MAX_UNHEDGED_WINDOWS,
            "windowsClosed": len(history),
            "wins": wins,
            "losses": losses,
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "startedAt": started,
            "perf": compute_perf(budget, total_pnl, started),
            "markets": markets_view,
            "open": open_rows,
            "closed": closed,
            "openOrders": open_orders,
            "orders": recent_orders,
            "events": recent_events,
            "curve": curve,
            "meta": dict(_LIVE_META),
            "feeds": feeds.hub.status(),
        }


# ---------- Фоновый цикл реального p_fair+ ----------

async def _settle_expired(client, book: PFairLiveBook, runtime: pv2._LoopState, now: float) -> None:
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
    for r in opens:
        cond = r.get("condition_id") or ""
        if cond and now >= int(r.get("start_ts") or 0) + 3600 + 5:
            expired_by_cond.setdefault(cond, []).append(r)
    if not expired_by_cond:
        return
    settled_items: list[tuple[str, str]] = []
    for cond, rows in expired_by_cond.items():
        try:
            winner = await client.resolved_token(cond)
        except Exception:
            log.warning("pfair_live: ошибка resolved_token(%s)", cond[:16], exc_info=True)
            continue
        if winner:
            for r in rows:
                settled_items.append((r["token_id"], winner))
    if settled_items:
        n = await asyncio.to_thread(book.settle_batch, settled_items)
        if n:
            log.info("pfair_live: закрыто %d позиций после end_ts", n)
            await asyncio.to_thread(book.refresh_wallet)


async def run_loop(resolve) -> None:
    """Фоновый цикл реальной торговли p_fair+ на кошельке Счёта 2 (_2)."""
    del resolve
    from app.assets import ASSETS, frame_for
    from app.polymarket import PolymarketClient
    from app.timeframes import TF_1H

    book = PFairLiveBook()
    client = PolymarketClient()
    runtime = pv2._LoopState()
    feeds.hub.start()

    frames = [TF_1H]
    for ak in ("eth", "sol", "xrp"):
        asset = next((a for a in ASSETS if a.key == ak), None)
        if asset is not None and "1h" in asset.frames:
            frames.append(frame_for(asset, "1h"))

    # На старте обновляем баланс кошелька
    try:
        info = await asyncio.to_thread(book.refresh_wallet)
        log.info(
            "pfair_live: запущен (enabled=%s, budget=%.0f$, wallet=%s, рынки=%s)",
            book.is_enabled(), configured_budget(), info.get("balance"), ", ".join(f.key for f in frames),
        )
    except Exception:
        log.warning("pfair_live: не удалось прочитать баланс на старте", exc_info=True)

    _LIVE_META["loopAlive"] = True
    sync_at = 0.0
    wallet_at = time.time()
    wake_mirror = feeds.hub.wake.mirror

    while True:
        pending = any(k[0] in TRADE_FRAMES for k in book._pending_fok)
        try:
            await asyncio.wait_for(wake_mirror.wait(), timeout=0.05 if pending else 0.25)
        except asyncio.TimeoutError:
            pass
        wake_mirror.clear()
        await asyncio.sleep(0.02)
        now = time.time()
        _LIVE_META["lastTickAt"] = round(now, 1)

        # Периодический синк ордеров и филлов с биржей
        if now - sync_at >= SYNC_INTERVAL_SEC:
            sync_at = now
            try:
                sync_res = await asyncio.to_thread(book.sync_orders_and_fills)
                if sync_res.get("fills"):
                    await asyncio.to_thread(book.refresh_wallet)
                    wallet_at = now
            except Exception:
                log.warning("pfair_live: ошибка sync_orders_and_fills", exc_info=True)

        if now - wallet_at >= WALLET_SYNC_SEC:
            wallet_at = now
            try:
                await asyncio.to_thread(book.refresh_wallet)
            except Exception:
                log.info("pfair_live: refresh_wallet skipped")

        if now - runtime.settle_at >= 10.0:
            runtime.settle_at = now
            try:
                await _settle_expired(client, book, runtime, now)
            except Exception:
                log.warning("pfair_live: ошибка settle", exc_info=True)

        write_equity = (now - runtime.equity_at) >= EQUITY_INTERVAL_SEC
        if write_equity:
            runtime.equity_at = now

        btc_toxic = feeds.hub.toxic("btc")
        _LIVE_META["btcToxic"] = btc_toxic
        bad_ping = feeds.hub.ping_alert_reason() if pv2.PFAIR_PING_GUARD_ENABLED else feeds.hub.bad_ping_reason()

        for tf in frames:
            try:
                start = tf.window_start(now)
                end = start + tf.window
                coin = pv2.coin_for_frame(tf.key)
                spot_mid = feeds.hub.spot_mid(coin)
                win = await pv2._load_window(client, runtime, tf, start, now)
                quotes = await pv2._quotes_for(client, runtime, tf.key, win, now)
                if quotes is None:
                    continue

                strike, strike_src = runtime.strikes.resolve(
                    tf.key, start, now, (win or {}).get("price_to_beat"), spot_mid
                )
                tox, tox_src = pv2.cross_coin_toxic(coin, feeds.hub.toxic(coin), btc_toxic)

                sig_tuple = (
                    start,
                    quotes["up_bid"], quotes["up_ask"], quotes["down_bid"], quotes["down_ask"],
                    round(spot_mid, 4) if spot_mid is not None else None,
                    tox,
                    strike_src,
                )
                has_pending_fok = (tf.key, start) in book._pending_fok
                if (
                    not write_equity
                    and not has_pending_fok
                    and runtime.last_sig.get(tf.key) == sig_tuple
                    and (now - runtime.last_tick_at.get(tf.key, 0.0)) < 1.0
                ):
                    continue
                runtime.last_sig[tf.key] = sig_tuple
                runtime.last_tick_at[tf.key] = now

                p_fair_up = None
                iv_warm = runtime.iv.is_warm(coin)
                sec_left = end - now
                if strike is not None and strike > 0 and spot_mid is not None and spot_mid > 0 and sec_left > 0:
                    up_mid = 0.5 * (quotes["up_bid"] + quotes["up_ask"])
                    raw_sig = feeds.hub.sigma_1s(coin)
                    can_price = iv_warm or (raw_sig is not None and abs(up_mid - 0.5) < 0.07)
                    if can_price:
                        sig = runtime.iv.sigma_for(coin, raw_sig, spot_mid)
                        p_fair_up = pv2.fair_prob_up_v2(
                            spot_mid, strike, sig, sec_left,
                            min_sigma=max(1e-6, spot_mid * 5e-6),
                            use_student_t=pv2.USE_STUDENT_T,
                            df=pv2.STUDENT_T_DF,
                            twap_pad=pv2.TWAP_PAD_SEC,
                        )
                        _LIVE_FAIR[tf.key] = {
                            "p_up": round(p_fair_up, 4),
                            "strike": round(strike, 4),
                            "strikeSource": strike_src,
                            "spot": round(float(spot_mid), 4),
                            "sigma": round(sig, 5),
                            "ivWarm": iv_warm,
                            "toxic": tox,
                            "toxicSource": tox_src,
                            "at": round(now, 1),
                        }
                    if strike_src == "gamma_ptb":
                        runtime.iv.observe(coin, now, spot_mid, strike, up_mid, sec_left)

                res = await asyncio.to_thread(
                    book.apply_tick,
                    start, end, tf.key, tf.window / 60.0, now, win, quotes,
                    tox, tox_src, bad_ping, p_fair_up, strike_src, iv_warm, write_equity,
                )
                write_equity = False
                if res.get("events"):
                    log.info("pfair_live %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("pfair_live: ошибка шага %s", tf.key, exc_info=True)
