"""Общий исполнитель CLOB для реальных мейкеров.

Один филл приходит дважды: size_matched, затем лента сделок. Пустой список
открытых заявок после рестарта не снимает лимитку, пока get_order говорит LIVE
или биржа не ответила.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from typing import Any

log = logging.getLogger("app.live_clob")

MIN_STAKE = 1.05
MIN_SHARES = 5.0
ORDER_SLIPPAGE = 0.01

LIVE_ORDER_STATUSES = {"LIVE", "OPEN", "UNMATCHED", "DELAYED"}
CANCEL_ORDER_STATUSES = {
    "CANCELED",
    "CANCELLED",
    "EXPIRED",
    "CANCELED_MARKET_RESOLVED",
    "CANCELLED_MARKET_RESOLVED",
    "INVALID",
}


def _safe_text(text: Any) -> str:
    raw = str(text or "")
    try:
        from app.trading import _safe
        raw = _safe(raw)
    except Exception:
        raw = raw[:280]
    return " ".join(raw.split())[:280]


def _normalize_tick(tick: float) -> float:
    """Шаг цены для CLOB. Мельче 0.01 биржа часовых крипто-рынков отвергает."""
    try:
        value = float(tick)
    except (TypeError, ValueError):
        return 0.01
    if not math.isfinite(value) or value < 0.01:
        return 0.01
    return value


def maker_size(shares: float, price: float) -> float:
    """Лот мейкера с округлением вверх до денежного минимума."""
    return max(MIN_SHARES, round(shares, 2), math.ceil(MIN_STAKE / price * 100 - 1e-9) / 100)


def keep_open_despite_missing(snap: dict | None, filled_shares: float, order_shares: float) -> bool:
    """Пустой стакан не закрывает строку, если заявка ещё LIVE или ответ не пришёл.

    False — вызывающий код помечает заявку исполненной или снятой.
    Нет статуса и нулевой матч (старые ответы и тесты) по-прежнему считаются снятием.
    """
    if snap is None:
        return True
    status = str(snap.get("status") or "").upper()
    try:
        matched = float(snap.get("shares") or 0.0)
    except (TypeError, ValueError):
        matched = 0.0
    seen = max(matched, float(filled_shares or 0.0))
    cap = float(order_shares or 0.0)
    if cap > 0 and seen + 0.05 >= cap:
        return False
    if status in LIVE_ORDER_STATUSES:
        return True
    if status in CANCEL_ORDER_STATUSES or status == "MATCHED":
        return False
    if not status:
        return False
    return True


class CLOBLiveExecutor:
    """Обёртка над Exchange для лимитных GTC, рыночных FAK BUY/SELL и синка филлов."""

    def __init__(self, env_suffix: str = "") -> None:
        from app.trading import Exchange
        self.exchange = Exchange(env_suffix=env_suffix)
        self._meta_cache: dict[str, tuple[float, dict]] = {}
        self._meta_lock = threading.Lock()
        self.last_trades_ok: bool = True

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
        last_rate_limit = ""
        for attempt in range(2):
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
                reason = _safe_text(err or f"status={status or 'rejected'}")
                from app.trading import is_rate_limited, rate_limit_wait_s
                if attempt == 0 and (is_rate_limited(plain) or is_rate_limited(reason)):
                    last_rate_limit = reason
                    time.sleep(rate_limit_wait_s(reason or plain))
                    continue
                if is_rate_limited(plain) or is_rate_limited(reason):
                    return {"ok": False, "status": "error", "order_id": oid, "reason": reason or "rate limit 429"}
                return {
                    "ok": False,
                    "status": status or "rejected",
                    "order_id": oid,
                    "reason": reason,
                }
            except Exception as exc:
                msg = _safe_text(exc)
                low = msg.lower()
                if "post-only" in low or "post only" in low or "crosses book" in low:
                    return {"ok": False, "status": "post_only_rejected", "order_id": "", "reason": "post_only пересёк стакан"}
                from app.trading import is_rate_limited, rate_limit_wait_s
                if attempt == 0 and is_rate_limited(exc):
                    last_rate_limit = msg
                    time.sleep(rate_limit_wait_s(exc))
                    continue
                if is_rate_limited(exc):
                    return {"ok": False, "status": "error", "order_id": "", "reason": msg or last_rate_limit or "rate limit 429"}
                return {"ok": False, "status": "error", "order_id": "", "reason": msg}
        return {"ok": False, "status": "error", "order_id": "", "reason": last_rate_limit or "rate limit 429"}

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
            log.info("live_clob depth %s: %s", str(token_id)[:12], _safe_text(exc))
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
            from app.trading import is_rate_limited
            # Exchange.post уже делает один повтор при 429.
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
            status = "filled" if filled_usd > 0 else str(res.get("status") or "rejected")
            reason = _safe_text(res.get("reason") or "")
            if filled_usd <= 0 and (is_rate_limited(res) or is_rate_limited(reason)):
                status = "error"
                reason = reason or "rate limit 429"
            return {
                "ok": filled_usd > 0 and shares > 0,
                "status": status,
                "order_id": oid,
                "filled_usd": filled_usd,
                "shares": shares,
                "fill_price": fill_px,
                "balance": prev.get("balance"),
                "allowance": prev.get("allowance"),
                "reason": reason,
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

    def market_sell_fak(self, token_id: str, shares: float, min_px: float, *, require_balance: bool = False) -> dict:
        """Рыночная продажа FAK (стоп-продажа односторонней ноги)."""
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams, MarketOrderArgs, OrderType, Side
        from app.trading import _field, _plain

        try:
            meta = self._book_meta(token_id)
            opts = self._order_options(meta)
            with self.exchange._lock:
                cl = self._client()
                on_chain_sh = self._read_conditional_balance_locked(cl, str(token_id)) or 0.0
                available = on_chain_sh if require_balance or on_chain_sh > 0 else float(shares)
                sell_sh = math.floor(min(float(shares), available) * 100.0) / 100.0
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
            # Для мейкеров сверяем выручку с валовой суммой по фактическим ценам
            # трейдов: takingAmount сам по себе не говорит, удержана ли комиссия.
            gross = None
            if require_balance and making > 0 and oid:
                trade = self._confirm_taker_order(oid, attempts=2, pause_s=0.25)
                if trade and abs(trade[0] - making) < 1e-6:
                    gross = trade[2]
            if making <= 0 and oid:
                confirmed = self._confirm_taker_order(oid, attempts=2, pause_s=1.0)
                if confirmed:
                    making, c_px, taking = confirmed
                    gross = taking
                else:
                    snap = self.fetch_order_matched(oid)
                    if snap and float(snap.get("shares") or 0.0) > 0.0:
                        making = float(snap["shares"])
                        s_px = float(snap.get("price") or 0.0)
                        c_px = s_px if 0.0 < s_px < 1.0 else floor_px
                        taking = making * c_px
            if making > 0 and taking > 0:
                return {
                    "ok": True,
                    "status": "filled",
                    "order_id": oid,
                    "proceeds_usd": taking,
                    "gross_usd": gross,
                    "shares": making,
                    "fill_price": (gross or taking) / making,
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
            log.warning("live_clob get_order %s: %s", oid[:12], _safe_text(exc))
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
        status = str(raw.get("status") or raw.get("order_status") or "").upper()
        return {
            "order_id": oid.lower(),
            "shares": shares,
            "price": price,
            "token_id": token,
            "status": status,
        }

    def fetch_quotes(self, token_ids: list[str]) -> dict[str, dict]:
        """Живые bid/ask из CLOB /prices одним батчем. Пустой словарь — не прочитано."""
        from app.copytrade import fetch_clob_quotes
        return fetch_clob_quotes([str(t) for t in token_ids if str(t or "").strip()])

    def _read_conditional_balance_locked(self, cl: Any, token_id: str) -> float | None:
        """Читает баланс условного токена (с поддержкой Protocol V2 CONDITIONAL-V2).

        Вызывается под self.exchange._lock. Возвращает None, если ни один запрос не удался.
        """
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
        from app.trading import _field

        with self._meta_lock:
            cached = self._meta_cache.get(token_id)
            version = str(cached[1].get("version") or "v2").lower() if cached else "v2"
        asset_types = (
            [AssetType.CONDITIONAL]
            if version != "v2"
            else ["CONDITIONAL-V2", AssetType.CONDITIONAL]
        )
        got_zero = False
        for asset_type in asset_types:
            try:
                raw = cl.get_balance_allowance(
                    BalanceAllowanceParams(asset_type=asset_type, token_id=str(token_id))
                )
                bal = int(_field(raw, "balance") or 0) / 1_000_000.0
                if bal > 0.0:
                    return bal
                got_zero = True
            except Exception as exc:
                log.info(
                    "live_clob conditional balance %s (%s): %s",
                    str(token_id)[:12], asset_type, _safe_text(exc),
                )
        return 0.0 if got_zero else None

    def conditional_balance(self, token_id: str) -> float | None:
        """Баланс ERC-1155 / V2-позиции на кошельке. None — биржа не ответила."""
        if not token_id:
            return None
        try:
            with self.exchange._lock:
                return self._read_conditional_balance_locked(self._client(), str(token_id))
        except Exception as exc:
            log.info("live_clob conditional balance %s: %s", str(token_id)[:12], _safe_text(exc))
            return None

    def fetch_open_orders(self, only_first_page: bool = False) -> list[dict] | None:
        """Открытые заявки с токенами. None — биржа не ответила.

        По умолчанию читаются все страницы: первая страница могла не содержать
        нужный токен, и тогда лимитка выше книги сочлась бы отсутствующей.
        """
        try:
            with self.exchange._lock:
                rows = self._client().get_open_orders(only_first_page=only_first_page)
            if not isinstance(rows, list):
                return None
            out: list[dict] = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                oid = str(r.get("id") or r.get("orderID") or r.get("order_id") or "").strip()
                out.append({
                    "order_id": oid.lower(),
                    "token_id": str(r.get("asset_id") or r.get("token_id") or "").strip(),
                    "side": str(r.get("side") or "").upper(),
                    "price": r.get("price"),
                    "shares": r.get("original_size") or r.get("size"),
                })
            return out
        except Exception as exc:
            log.warning("live_clob get_open_orders error: %s", _safe_text(exc))
            return None

    def fetch_open_order_ids(self) -> set[str] | None:
        rows = self.fetch_open_orders()
        if rows is None:
            return None
        return {str(r.get("order_id") or "").lower() for r in rows if r.get("order_id")}

    def fetch_recent_fills_for_orders(self, order_ids: set[str], *, strict: bool = False) -> list[dict]:
        """Возвращает список подтверждённых трейдов с биржи для указанных order_id (и maker, и taker)."""
        if not order_ids:
            return []
        wanted = {oid.strip().lower() for oid in order_ids if oid}
        try:
            with self.exchange._lock:
                trades = self._client().get_trades(only_first_page=True)
        except Exception as exc:
            self.last_trades_ok = False
            log.warning("live_clob get_trades error: %s", _safe_text(exc))
            if strict:
                raise
            return []
        if not isinstance(trades, list):
            self.last_trades_ok = False
            if strict:
                raise RuntimeError("Некорректный ответ ленты сделок")
            return []
        self.last_trades_ok = True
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

def _now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def _stop_proceeds(result: dict, sold: float, frame: str) -> tuple[float, float]:
    """Не списывать комиссию повторно, если биржа уже вычла её из выручки."""
    from app.poly_fees import calc_taker_fee, fee_rate_for_frame
    received = float(result["proceeds_usd"])
    gross = float(result.get("gross_usd") or sold * result["fill_price"])
    fee = calc_taker_fee(gross, gross / sold, fee_rate_for_frame(frame))
    if result.get("proceeds_net") or received < gross - 1e-5:
        return received, max(0.0, gross - received)
    return received - fee, fee


def execute_phase2(
    book,
    *,
    events: list[str],
    start_ts: int,
    frame: str,
    now: float,
    cond: str,
    slug: str,
    book_quotes: dict | None,
    stale_orders_to_cancel: list,
    plan_cancels: list,
    plan_places: list,
    plan_take: dict | None,
    plan_snipe: dict | None,
    plan_stop_sell: dict | None,
) -> dict:
    """Отмена, синк, стоп, снайп, тейкер-хедж и новая лимитка. Решение уже принято."""
    from app import momoney as base_mm

    # Фаза 2: сетевые вызовы на Polymarket CLOB (вне блокировки SQLite!)
    notices: list[str] = []
    changed = False

    # 2a. Снять заявки и дождаться, что биржа их отпустила. В базе строка
    # остаётся открытой, пока sync не увидит филл или отсутствие в стакане:
    # иначе тейкер уходит поверх ещё живой лимитки.
    cancel_rows = list(stale_orders_to_cancel) + [o for o, _reason in plan_cancels]
    for o in stale_orders_to_cancel:
        events.append(f"cancel stale {o['side']}")
    for o, reason in plan_cancels:
        events.append(f"cancel {o['side']} ({reason})")

    def blocked(reason: str) -> dict:
        events.append(reason)
        return {"events": events, "changed": changed}

    planned = [*plan_places, *(p for p in (plan_stop_sell, plan_snipe, plan_take) if p)]
    if not planned and not cancel_rows:
        return {"events": events, "changed": changed}
    ex = book._exec()
    healthy = book.sync_healthy
    try:
        pending = book._request_cancels([r["id"] for r in cancel_rows], "отмена при пересчёте окна")
        if not healthy and not cancel_rows:
            return blocked("sync down")
        book.sync_orders_and_fills()
        if not healthy or not planned:
            return blocked("sync down" if not healthy else "cancel sync")
        with book._connect(readonly=True) as conn:
            cfg = book._cfg(conn)
            resting = book._open_orders_conn(conn, start_ts, frame)
            waiting = any(o["cancel_pending"] for o in resting)
            if plan_snipe or any(p["role"] == "entry" for p in plan_places):
                waiting = waiting or conn.execute(
                    "select 1 from live_orders where status='open' and cancel_pending=1 limit 1"
                ).fetchone()
        if pending or waiting or (resting and (plan_snipe or plan_stop_sell)):
            if plan_snipe:
                return blocked("snipe skip: отмена не подтверждена")
            return blocked("hedge wait cancel" if plan_take else "wait cancel")
        if not cfg["enabled"]:
            return blocked("stopped")
        if cfg["risk_only"]:
            plan_snipe = None
            plan_places = [p for p in plan_places if p["role"] == "hedge"]
        tokens = [p["token_id"] for p in planned]
        if hasattr(ex, "fetch_open_orders"):
            remote = ex.fetch_open_orders()
            if remote is None or any(o.get("token_id") in tokens for o in remote):
                return blocked("нет сверки или уже есть активная заявка на токен")
        if hasattr(ex, "fetch_quotes"):
            fresh = ex.fetch_quotes(tokens)
            if not fresh:
                return blocked("нет свежей котировки")
            book_quotes = dict(book_quotes or {})
            for p in planned:
                q = fresh.get(p["token_id"]) or {}
                bid, ask = base_mm._price(q.get("bid")), base_mm._price(q.get("ask"))
                if bid is None or ask is None or bid > ask:
                    return blocked("нет свежей котировки")
                book_quotes[p["side"] + "_bid"] = bid
                book_quotes[p["side"] + "_ask"] = ask
    except Exception:
        book.sync_healthy = False
        log.warning("live_clob: сверка перед отправкой не удалась", exc_info=True)
        return blocked("sync down")

    # 2b. Стоп-продажа односторонней ноги (FAK SELL).
    # Если за время отмены хедж уже исполнился, продавать ногу нельзя.
    if plan_stop_sell is not None:
        with book._lock, book._connect(readonly=True) as conn:
            state_now = book._window_state_conn(conn, start_ts, frame)
            current = conn.execute("select shares, stake, fee from positions where token_id=? and status='open'",
                                   (plan_stop_sell["token_id"],)).fetchone()
        _heavy, _light, need_now = base_mm._imbalance(state_now)
        bid = book_quotes[plan_stop_sell["side"] + "_bid"]
        if (not current or state_now.get("merged") or _heavy != plan_stop_sell["side"]
                or need_now <= 1e-6 or base_mm._shares(state_now, _light) > 1e-9
                or bid > base_mm.risk_params(frame)[2]):
            return blocked("stop skipped")
        plan_stop_sell.update(dict(current), price=bid)
    if plan_stop_sell is not None:
        token = plan_stop_sell["token_id"]
        amount = float(plan_stop_sell["shares"])
        if isinstance(ex, CLOBLiveExecutor):
            res_s = ex.market_sell_fak(token, amount, bid, require_balance=True)
        else:
            if hasattr(ex, "conditional_balance"):
                amount = min(amount, float(ex.conditional_balance(token) or 0))
                if amount <= 0:
                    return blocked("нет подтверждённого остатка")
            res_s = ex.market_sell_fak(token, amount, bid)
        with book._lock, book._connect() as conn:
            if res_s.get("ok") and float(res_s.get("shares") or 0) > 0:
                cpx = float(res_s["fill_price"] or plan_stop_sell["price"])
                book_sh = float(plan_stop_sell["shares"])
                sold = min(book_sh, float(res_s["shares"]))
                proceeds, sell_fee = _stop_proceeds(res_s, sold, frame)
                stake0 = float(plan_stop_sell["stake"])
                fee0 = float(plan_stop_sell["fee"])
                part = (sold / book_sh) if book_sh > 1e-9 else 1.0
                cost = stake0 * part
                fee_part = fee0 * part
                pnl = proceeds - cost - fee_part
                partial = sold + 1e-9 < book_sh
                if partial:
                    remain_sh = book_sh - sold
                    remain_px = (stake0 - cost) / remain_sh if remain_sh > 1e-9 else cpx
                    slice_id = f"{plan_stop_sell['token_id']}:stop:{res_s.get('order_id') or int(now * 1000)}"
                    inserted = conn.execute(
                        """insert or ignore into positions (
                             token_id, start_ts, frame, condition_id, slug, side, role,
                             price, shares, stake, fee, mark, opened_at, status,
                             closed_at, close_price, pnl, close_reason, order_id
                           ) values (?, ?, ?, '', '', ?, 'stop', ?, ?, ?, ?, ?, ?, 'closed', ?, ?, ?, ?, ?)""",
                        (
                            slice_id, int(start_ts), frame, plan_stop_sell["side"],
                            cpx, sold, cost, fee_part + sell_fee, cpx, _now(),
                            _now(), cpx, pnl, f"стоп-продажа CLOB @{cpx:.2f} частично",
                            str(res_s.get("order_id") or ""),
                        ),
                    )
                    if not inserted.rowcount:
                        return blocked("повтор частичного стопа")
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
                           set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?, fee=fee+?
                           where token_id = ? and status = 'open'""",
                        (_now(), cpx, pnl, f"стоп-продажа CLOB @{cpx:.2f}", cpx, sell_fee, plan_stop_sell["token_id"]),
                    )
                    conn.execute(
                        """insert into entries (start_ts, frame, kind, reason, created_at)
                           values (?, ?, 'stopped', ?, ?)
                           on conflict(start_ts, frame) do update set kind = 'stopped', reason = excluded.reason""",
                        (int(start_ts), frame, f"стоп-продажа {plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)", _now()),
                    )
                book._log_event_conn(conn, frame, start_ts, "stop_sell", f"{plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)" + (" частично" if partial else ""))
                book._snapshot_equity_conn(conn)
                changed = True
                events.append(f"stop-sell {plan_stop_sell['side']} @{cpx:.2f} ({pnl:+.2f}$)")
                notices.append(f"{book.notice_prefix} {frame}: СТОП-продажа {plan_stop_sell['side'].upper()} @{cpx:.2f} ({pnl:+.2f} $)")
            else:
                err = _safe_text(res_s.get("reason") or "stop sell failed")
                conn.execute("update config set last_error = ? where id = 1", (err,))
                book._log_event_conn(conn, frame, start_ts, "stop_err", err)
                events.append(f"stop-sell err: {err}")

    # 2c. FOK/FAK снайп (первая нога тейкером).
    # Лимитка, снятая на прошлом тике, могла исполниться уже после решения о снайпе.
    if plan_snipe is not None:
        with book._lock, book._connect(readonly=True) as conn:
            state_now = book._window_state_conn(conn, start_ts, frame)
        if (state_now.get("merged") or state_now.get("stopped") or base_mm._invested(state_now) > 1e-9
                or book_quotes[plan_snipe["side"] + "_ask"] > plan_snipe["limit_px"]):
            events.append("snipe skip: нога уже открыта")
            plan_snipe = None
    if plan_snipe is not None:
        res_f = ex.market_buy_fak(plan_snipe["token_id"], plan_snipe["stake"], plan_snipe["limit_px"], slippage=0.0)
        with book._lock, book._connect() as conn:
            if res_f.get("balance") is not None:
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ? where id = 1",
                    (float(res_f["balance"]), float(res_f.get("allowance") or 0.0), _now()),
                )
            if res_f.get("ok"):
                sh = float(res_f["shares"])
                px = float(res_f["fill_price"])
                st = float(res_f["filled_usd"])
                book._record_position_fill_conn(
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
                book._log_event_conn(conn, frame, start_ts, "snipe", f"{plan_snipe['side']} {sh:.2f} @{px:.2f} ({st:.2f}$)")
                book._snapshot_equity_conn(conn)
                changed = True
                events.append(f"snipe {plan_snipe['side']} @{px:.2f} ({st:.2f}$)")
                notices.append(f"{book.notice_prefix} {frame}: снайп {plan_snipe['side'].upper()} @{px:.2f} ({st:.2f} $)")
            else:
                book._log_event_conn(conn, frame, start_ts, "snipe_miss", res_f.get("reason") or res_f.get("status") or "")

    # 2d. Немедленный тейкер-хедж (FAK BUY) только на недостающие шары
    # и только после того, как лимитка на этот токен ушла из стакана.
    if plan_take is not None:
        with book._lock, book._connect() as conn:
            busy = conn.execute(
                "select 1 from live_orders where status = 'open' and token_id = ?",
                (plan_take["token_id"],),
            ).fetchone()
            state_now = book._window_state_conn(conn, start_ts, frame)
        if busy is not None or resting:
            events.append("hedge wait cancel")
        elif state_now.get("merged"):
            events.append("hedge already locked")
        else:
            _heavy, light, need = base_mm._imbalance(state_now)
            ask = base_mm._price((book_quotes or {}).get(f"{plan_take['side']}_ask"))
            sized = None
            if light == plan_take["side"] and need > 1e-6:
                sized = book._hedge_buy(
                    ex, state_now, plan_take["side"], plan_take["token_id"],
                    need, float(plan_take.get("cap_px") or plan_take["price"]), ask, frame,
                )
            if sized is None:
                with book._lock, book._connect() as conn:
                    book._log_event_conn(conn, frame, start_ts, "hedge_miss", "хедж не даёт замок или ask выше потолка")
                events.append("hedge skip")
            else:
                stake, cap_px = sized
                res_t = ex.market_buy_fak(plan_take["token_id"], stake, cap_px, slippage=0.0)
                with book._lock, book._connect() as conn:
                    if res_t.get("balance") is not None:
                        conn.execute(
                            "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ? where id = 1",
                            (float(res_t["balance"]), float(res_t.get("allowance") or 0.0), _now()),
                        )
                    if res_t.get("ok"):
                        sh = float(res_t["shares"])
                        px = float(res_t["fill_price"])
                        st = float(res_t["filled_usd"])
                        book._record_position_fill_conn(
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
                        book._log_event_conn(conn, frame, start_ts, "taker_hedge", f"{plan_take['side']} {sh:.2f} @{px:.2f} ({st:.2f}$)")
                        lock_pnl = book._check_and_mark_lock_conn(conn, start_ts, frame)
                        book._snapshot_equity_conn(conn)
                        changed = True
                        events.append(f"taker hedge {plan_take['side']} @{px:.2f} ({st:.2f}$)")
                        if lock_pnl is not None:
                            events.append(f"lock +{lock_pnl:.2f}$")
                            notices.append(f"{book.notice_prefix} {frame}: ЗАМОК (тейкер-хедж @{px:.2f}, +{lock_pnl:.2f} $)")
                        else:
                            notices.append(f"{book.notice_prefix} {frame}: тейкер-хедж {plan_take['side'].upper()} @{px:.2f} ({st:.2f} $)")
                    else:
                        err = _safe_text(res_t.get("reason") or res_t.get("status") or "hedge rejected")
                        book._log_event_conn(conn, frame, start_ts, "hedge_miss", err)

    # 2e. Постановка реальных GTC post_only BUY лимиток.
    # На токен, где заявка ещё открыта, новую не ставим.
    for index, p in enumerate(plan_places):
        if index:
            # Первая из двух входных лимиток уже могла исполниться.
            try:
                book.sync_orders_and_fills()
                if hasattr(ex, "fetch_quotes"):
                    latest = ex.fetch_quotes([p["token_id"]]) or {}
                    ask = base_mm._price((latest.get(p["token_id"]) or {}).get("ask"))
                    if ask is None or p["limit_px"] >= ask:
                        continue
            except Exception:
                book.sync_healthy = False
                return blocked("sync down")
        if p["limit_px"] >= book_quotes[p["side"] + "_ask"]:
            continue
        place_shares = float(p["shares"])
        with book._lock, book._connect(readonly=True) as conn:
            busy = conn.execute(
                "select 1 from live_orders where status = 'open' and token_id = ?",
                (p["token_id"],),
            ).fetchone()
            state_now = book._window_state_conn(conn, start_ts, frame)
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
                place_shares = min(place_shares, maker_size(need, p["limit_px"]))
                cost = place_shares * p["limit_px"]
                if (cost > book._available_cash_conn(conn) + 1e-9
                        or book._lock_after_buy(state_now, p["side"], place_shares, cost) <= 1e-9):
                    continue
        if busy is not None:
            events.append(f"place-wait {p['side']}")
            continue
        res_p = ex.place_limit_buy(p["token_id"], p["limit_px"], place_shares)
        with book._lock, book._connect() as conn:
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
                    book._log_event_conn(conn, frame, start_ts, "order_err", f"{p['role']} {p['side']} @{p['limit_px']:.2f}: {why}")
                events.append(f"place-skip {p['side']}: {why}")

    for msg in notices:
        book.notify(msg)

    return {"events": events, "changed": changed}

