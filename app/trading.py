"""Автоставки по уведомлению: бумага или живой ордер Polymarket.

Решение принимается один раз на окно режима. Сначала строка-резерв, потом ордер.
Рейтинг эффективности торговлю не включает — только записанное уведомление и выключатель.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from app import db
from app.i18n import tr
from app.timeframes import TIMEFRAMES

log = logging.getLogger("app.autotrade")

CLOB = "https://clob.polymarket.com"
CHAIN_ID = 137
_FILL_ATTEMPTS = 4
_FILL_PAUSE_S = 0.5
_BOOK_PAUSE_S = 1.0
_BOOK_LIMIT_S = 6 * 60   # сколько держать повтор, если биржа не отвечает
_BOOK_TAIL_S = 15        # в последние секунды окна уже не входим
_SECRET_BASES = (
    "POLYMARKET_PRIVATE_KEY", "POLYMARKET_API_KEY",
    "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE",
)
# Второй, третий и четвёртый реальные счета читают те же имена с суффиксом _2 / _3 / _4. Все наборы маскируются в логах.
_SECRET_ENV = tuple(f"{base}{suffix}" for base in _SECRET_BASES for suffix in ("", "_2", "_3", "_4"))


def utc_day_start(now: float | None = None) -> int:
    ts = int(time.time() if now is None else now)
    return ts - ts % 86400


def day_pnl_start(cfg: dict, now: float | None = None) -> int:
    """Полночь UTC либо момент сброса, если он позже. На следующие сутки сброс сам отпускает."""
    since = int(cfg.get("pnl_since") or 0)
    return max(utc_day_start(now), since)


def money(value: float) -> float:
    return round(float(value) + 1e-9, 2)


def ladder_state(cfg: dict, settled: list[dict]) -> dict:
    """Следующая сумма и накопление. Победа обнуляет серию: прибавка снова 0, множитель снова ×1.

    Каждый проигрыш подряд добавляет прибавку или умножает ещё раз. В ряд входят только
    закрытые исполненные ставки этого режима и этого режима бумаги или живых.
    """
    base = money(cfg["base_usd"])
    cap = money(cfg["max_usd"])
    kind = cfg.get("progression") or "off"
    stake = min(base, cap)
    streak = 0
    if kind != "off":
        for row in settled:
            if row.get("won"):
                stake = min(base, cap)
                streak = 0
                continue
            streak += 1
            if kind == "add":
                stake = money(stake + float(cfg["add_usd"]))
            elif kind == "multiply":
                stake = money(stake * float(cfg["factor"]))
            stake = min(stake, cap)
    added = money(stake - base) if kind == "add" and streak else 0.0
    factor_now = round(stake / base, 4) if kind == "multiply" and streak and base > 0 else 1.0
    return {"stake": stake, "streak": streak, "added": added, "factor_now": factor_now}


def _raw_stake(cfg: dict, streak: int) -> float:
    base = float(cfg["base_usd"])
    if cfg.get("progression") == "add":
        return base + streak * float(cfg["add_usd"])
    if cfg.get("progression") == "multiply":
        return base * (float(cfg["factor"]) ** streak)
    return base


def plan_note(cfg: dict, state: dict) -> str:
    """Сколько прибавок или умножений уже сидит в сумме ставки."""
    kind = cfg.get("progression") or "off"
    streak = int(state.get("streak") or 0)
    stake = float(state["stake"])
    capped = (streak > 0 and stake >= float(cfg["max_usd"]) - 0.001
              and _raw_stake(cfg, streak) > stake + 0.001)
    tail = tr(", at the cap") if capped else ""
    if kind == "add":
        if streak == 0:
            return tr("no adds")
        return tr("{n} adds, +{added:.2f} ${tail}", n=streak, added=state["added"], tail=tail)
    if kind == "multiply":
        if streak == 0:
            return tr("multiplier ×1")
        return tr("{n} multiplies, ×{factor:g}{tail}", n=streak, factor=state["factor_now"], tail=tail)
    return tr("no progression")


def planned(stake: float, note: str) -> str:
    return tr("planned {stake:.2f} $, {note}", stake=stake, note=note)


def stake_after(cfg: dict, settled: list[dict]) -> float:
    return ladder_state(cfg, settled)["stake"]


def _safe(text: str) -> str:
    out = str(text)
    for name in _SECRET_ENV:
        secret = os.environ.get(name) or ""
        if len(secret) >= 6:
            out = out.replace(secret, "***")
    return out[:500]


def _valid_ask(value: Any) -> bool:
    try:
        ask = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(ask) and 0 < ask < 1


def _num(value: Any, name: str) -> float:
    if isinstance(value, bool) or value is None:
        raise ValueError(tr("{name}: a number is required", name=name))
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(tr("{name}: a number is required", name=name)) from None
    if not math.isfinite(number):
        raise ValueError(tr("{name}: a number is required", name=name))
    return number


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _plain(obj: Any) -> Any:
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    if isinstance(obj, dict):
        clean = {}
        for key, value in obj.items():
            if any(word in str(key).lower() for word in ("key", "secret", "pass", "signature")):
                continue
            clean[str(key)] = _plain(value)
        return clean
    if isinstance(obj, (list, tuple)):
        return [_plain(item) for item in obj]
    if hasattr(obj, "__dict__"):
        return _plain({k: v for k, v in vars(obj).items() if not str(k).startswith("_")})
    return str(obj)


def _collateral(value: Any, hint: float) -> float | None:
    """Сумма из ответа биржи: десятичная строка или микродоллары с 6 знаками."""
    if value is None or value == "":
        return None
    try:
        raw = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(raw) or raw < 0:
        return None
    if raw > max(hint * 50, 1000):
        raw /= 1_000_000
    return raw


def _floor_tick(price: float, tick: float) -> float:
    if tick <= 0:
        tick = 0.01
    units = math.floor((price + 1e-12) / tick)
    decimals = 0 if tick >= 1 else min(4, max(0, round(-math.log10(tick))))
    return round(units * tick, decimals)


def _recorded_win(stake: float, price: float) -> float:
    """Прибыль победы в тех же центах, что пишет журнал. Выше порога она уже 0.00."""
    if stake <= 0 or not math.isfinite(price) or price <= 0 or price >= 1:
        return 0.0
    return money(stake / price - stake)


def _max_price_for_cent(stake: float) -> float:
    """Самая высокая цена, при которой победа на эту сумму ещё хотя бы 1 цент."""
    if stake <= 0:
        return 0.0
    least = 0.005 - 1e-9
    return stake / (stake + least)


def clean_tf_patch(current: dict, patch: dict) -> dict:
    """Проверяет кусок настроек режима вместе с тем, что уже сохранено."""
    out: dict[str, Any] = {}
    if "enabled" in patch:
        out["enabled"] = bool(patch["enabled"])
    if "verified_only" in patch:
        out["verified_only"] = bool(patch["verified_only"])
    if "mode" in patch:
        if patch["mode"] not in ("paper", "live"):
            raise ValueError(tr("mode: paper or live"))
        out["mode"] = patch["mode"]
    if "progression" in patch:
        if patch["progression"] not in ("off", "add", "multiply"):
            raise ValueError(tr("progression: off, add, or multiply"))
        out["progression"] = patch["progression"]
    for key, title, digits in (
        ("base_usd", tr("base stake"), 2),
        ("add_usd", tr("add amount"), 2),
        ("max_usd", tr("cap"), 2),
        ("daily_loss_usd", tr("daily loss limit"), 2),
        ("factor", tr("multiplier"), 4),
        ("slippage", tr("price tolerance"), 4),
        ("pause_hours", tr("pause after a loss"), 2),
    ):
        if key in patch:
            out[key] = round(_num(patch[key], title), digits)
    merged = {**current, **out}
    if merged["base_usd"] < 0.01 or merged["base_usd"] > 10000:
        raise ValueError(tr("base stake must be from 0.01 to 10000 $"))
    if merged["max_usd"] < merged["base_usd"]:
        raise ValueError(tr("cap must be at least the base stake"))
    if merged["add_usd"] <= 0:
        raise ValueError(tr("add amount must be above zero"))
    if not 1 < merged["factor"] <= 10:
        raise ValueError(tr("multiplier must be from 1.01 to 10"))
    if merged["daily_loss_usd"] <= 0:
        raise ValueError(tr("daily loss limit must be above zero"))
    if not 0 <= merged["slippage"] <= 0.5:
        raise ValueError(tr("price tolerance must be from 0 to 0.50"))
    if not 0 <= merged.get("pause_hours", 0) <= 168:
        raise ValueError(tr("pause after a loss must be from 0 to 168 hours"))
    if merged["progression"] != "off" and merged["max_usd"] < merged["base_usd"]:
        raise ValueError(tr("progression needs a cap at least the base stake"))
    return out


class Exchange:
    """Живой клиент. Создаётся при первой необходимости и не пишет ключи в лог.

    env_suffix="" — первый кошелёк (POLYMARKET_PRIVATE_KEY).
    env_suffix="_2" / "_3" — второй и третий счета (POLYMARKET_PRIVATE_KEY_2 / _3).
    Тип подписи счёта, если не задан отдельно, берётся у первого.
    API-ключи второго счёта не подменяются ключами первого.
    """

    def __init__(self, env_suffix: str = "") -> None:
        self.env_suffix = str(env_suffix or "")
        self.client = None
        self.error: str | None = None
        self.installed: bool | None = None
        self.balance: float | None = None
        self.balance_at = 0.0
        self._lock = threading.Lock()

    def _env(self, base: str, *, fallback: bool = False) -> str:
        value = (os.environ.get(f"{base}{self.env_suffix}") or "").strip()
        if value or not fallback or not self.env_suffix:
            return value
        return (os.environ.get(base) or "").strip()

    def keys(self) -> dict:
        key = self._env("POLYMARKET_PRIVATE_KEY")
        funder = self._env("POLYMARKET_FUNDER")
        raw_sig = self._env("POLYMARKET_SIGNATURE_TYPE", fallback=True)
        signature = int(raw_sig) if raw_sig.isdigit() else None
        api = all(self._env(name) for name in (
            "POLYMARKET_API_KEY", "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE"))
        return {
            "ready": bool(key and funder),
            "signature_type": signature if signature is not None else (0 if key and funder else None),
            "api_creds": api,
        }

    def public(self) -> dict:
        info = self.keys()
        if self.installed is False:
            state = "not_installed"
        elif self.error:
            state = "error"
        elif self.client is not None:
            state = "ready"
        else:
            state = "unchecked"
        return {
            "ready": info["ready"],
            "signature_type": info["signature_type"],
            "api_creds": info["api_creds"],
            "client": state,
            "client_error": self.error,
            "balance": self.balance,
        }

    def _ensure(self):
        if self.client is not None:
            return self.client
        try:
            from app import clob_http
            clob_http.install()
        except Exception:
            pass
        try:
            from py_clob_client_v2 import ApiCreds, ClobClient
        except ImportError:
            self.installed = False
            self.error = tr("py-clob-client-v2 is not installed")
            raise RuntimeError(self.error) from None
        self.installed = True
        info = self.keys()
        if not info["ready"]:
            raise RuntimeError(tr("keys are not set"))
        kwargs: dict[str, Any] = {
            "host": CLOB,
            "chain_id": CHAIN_ID,
            "key": self._env("POLYMARKET_PRIVATE_KEY"),
            "signature_type": info["signature_type"] if info["signature_type"] is not None else 0,
            "funder": self._env("POLYMARKET_FUNDER"),
            "use_server_time": True,
        }
        if info["api_creds"]:
            kwargs["creds"] = ApiCreds(
                api_key=self._env("POLYMARKET_API_KEY"),
                api_secret=self._env("POLYMARKET_API_SECRET"),
                api_passphrase=self._env("POLYMARKET_API_PASSPHRASE"),
            )
        try:
            client = ClobClient(**kwargs)
            if "creds" not in kwargs:
                client.set_api_creds(ensure_api_creds(client))
        except Exception as exc:
            self.error = _safe(str(exc))[:300]
            raise RuntimeError(self.error) from exc
        self.client = client
        self.error = None
        return client

    def probe(self) -> dict:
        """Проверяет ключи и читает баланс. Ордер не отправляет."""
        info = self.keys()
        funder = self._env("POLYMARKET_FUNDER")
        tail = funder[-4:] if len(funder) >= 4 else ""
        wallet = tr(", wallet …{tail}", tail=tail) if tail else ""
        names = {0: tr("own key"), 1: tr("Magic/email"), 2: tr("Gnosis Safe"), 3: tr("deposit wallet")}
        kind = names.get(info["signature_type"], str(info["signature_type"]))
        if not info["ready"]:
            with self._lock:
                self.client = None
                self.error = tr("keys are not set")
            return {"ok": False, "balance": None, "allowance": None,
                    "message": tr("The .env file has no private key or wallet address. No bet was sent.")}
        problem = _key_problem(self.env_suffix)
        if problem:
            with self._lock:
                self.client = None
                self.error = problem
            return {"ok": False, "balance": None, "allowance": None, "message": problem}
        with self._lock:
            self.client = None
            self.error = None
            try:
                client = self._ensure()
                balance, allowance = self._balance(client)
            except Exception as exc:
                self.error = self._retry_after_loss(exc)
                log.info("проверка ключей не прошла: %s", self.error)
                return {"ok": False, "balance": None, "allowance": None,
                        "message": tr("Keys were rejected ({kind}{wallet}): {error}. No bet was sent.",
                                     kind=kind, wallet=wallet, error=self.error)}
            self.balance = balance
            self.balance_at = time.time()
            self.error = None
        log.info("проверка ключей прошла, баланс %.2f", balance)
        return {"ok": True, "balance": round(balance, 2), "allowance": round(min(allowance, 1_000_000), 2),
                "message": tr(
                    "Keys work, signature type {sig} ({kind}){wallet}. Balance {balance:.2f} $.{allowance} No bet was sent.",
                    sig=info["signature_type"], kind=kind, wallet=wallet, balance=balance,
                    allowance=_allowance_note(allowance),
                )}

    def _retry_after_loss(self, exc: Exception) -> str:
        """Сбрасывает общий HTTP-клиент после HTML-400 Cloudflare, чтобы следующий запрос пошёл по новому соединению."""
        text = _safe(str(exc))[:300]
        try:
            from app import clob_http
            if clob_http.is_cloudflare_400(exc):
                clob_http.reset_client()
        except Exception:
            pass
        return text

    def balance_now(self) -> dict:
        """Читает коллатерал pUSD. Ордер не отправляет и клиент не сбрасывает."""
        info = self.keys()
        if not info["ready"]:
            return {"ok": False, "balance": None, "allowance": None,
                    "message": tr("The .env file has no private key or wallet address. No order was placed.")}
        problem = _key_problem(self.env_suffix)
        if problem:
            return {"ok": False, "balance": None, "allowance": None, "message": problem}
        with self._lock:
            try:
                balance, allowance = self._balance(self._ensure())
            except Exception as exc:
                self.error = self._retry_after_loss(exc)
                log.info("баланс автоставок не прочитан: %s", self.error)
                return {"ok": False, "balance": None, "allowance": None,
                        "message": tr("Balance was not read: {error}. No order was placed.", error=self.error)}
            self.balance = balance
            self.balance_at = time.time()
            self.error = None
        log.info("баланс Polymarket %.2f", balance)
        return {"ok": True, "balance": round(balance, 2),
                "allowance": round(min(allowance, 1_000_000), 2),
                "message": (tr("Polymarket balance {balance:.2f} $.", balance=balance)
                            + _allowance_note(allowance) + tr(" No order was placed."))}

    def refresh_balance(self) -> float | None:
        with self._lock:
            if not self.keys()["ready"]:
                return None
            try:
                balance, _allow = self._balance(self._ensure())
            except Exception as exc:
                self.error = self._retry_after_loss(exc)
                log.info("баланс автоставок не прочитан: %s", self.error)
                return None
            self.balance = balance
            self.balance_at = time.time()
            self.error = None
            return balance

    def _balance(self, client) -> tuple[float, float]:
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
        raw = client.get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL))
        balance = int(_field(raw, "balance") or 0) / 1_000_000
        allowance = _allowance_raw(raw) / 1_000_000
        return balance, allowance

    def preview(self, token: str, ask: float, slippage: float, stake: float) -> dict:
        """Стакан и баланс без отправки ордера."""
        with self._lock:
            client = self._ensure()
            book = _read_book(client.get_order_book(token))
            balance, allowance = self._balance(client)
            self.balance = balance
            self.balance_at = time.time()
        tick = book["tick"]
        # Лимит не поднимается туда, где победа в журнале округляется до 0.00.
        limit = _floor_tick(min(ask + slippage, 1 - tick, _max_price_for_cent(stake)), tick)
        asks = book["asks"]
        best = min((price for price, _size in asks), default=None)
        depth = sum(size * price for price, size in asks if price <= limit + 1e-9)
        detail = {
            "best_ask": best, "limit": limit, "tick": tick, "min_shares": book["min_size"],
            "depth_usd": round(depth, 4), "balance": round(balance, 2),
            "allowance": round(allowance, 2), "neg_risk": book["neg_risk"],
            "book_version": book["version"],
        }
        log.debug("стакан %s %s", str(token)[:12], _safe(json.dumps(detail, ensure_ascii=False)))
        skip = _preview_skip(best, limit, depth, stake, balance, allowance)
        return {**detail, "skip": skip, "token": token, "stake": stake}

    def post(self, preview: dict) -> dict:
        """Рыночная покупка не дороже лимита: что исполнилось сразу, то и берём.
        Неисполненный остаток биржа снимает. Повтор решает вызывающий, и только
        если ответ прямо говорит, что ничего не куплено."""
        with self._lock:
            client = self._ensure()
            from py_clob_client_v2 import (
                MarketOrderArgs, OrderType, PartialCreateOrderOptions, Side,
            )
            kwargs = _market_order_kwargs(preview)
            kwargs["side"] = Side.BUY
            kwargs["order_type"] = OrderType.FAK
            try:
                args = MarketOrderArgs(**kwargs, user_usdc_balance=float(preview["balance"]))
            except TypeError:
                args = MarketOrderArgs(**kwargs)
            options = _order_options(PartialCreateOrderOptions, preview)
            resp = None
            for attempt in range(2):
                try:
                    resp = client.create_and_post_market_order(
                        order_args=args, options=options, order_type=OrderType.FAK)
                    break
                except Exception as exc:
                    killed = _fok_killed(exc)
                    if killed:
                        return killed
                    if attempt == 0 and is_rate_limited(exc):
                        time.sleep(rate_limit_wait_s(exc))
                        continue
                    raise
            if resp is None:
                raise RuntimeError("биржа не ответила на рыночный ордер")
            plain = _plain(resp)
            log.debug("ответ биржи %s", _safe(json.dumps(plain, ensure_ascii=False, default=str)[:1500]))
            parsed = _parse_order(plain if isinstance(plain, dict) else {}, preview["stake"], preview["limit"])
            if parsed.get("resting") and parsed.get("order_id"):
                parsed = self._cancel_resting(client, parsed)
            return parsed

    def _cancel_resting(self, client, parsed: dict) -> dict:
        try:
            from py_clob_client_v2 import OrderPayload
            client.cancel_order(OrderPayload(orderID=parsed["order_id"]))
        except Exception as exc:
            parsed["status"] = "unconfirmed"
            parsed["reason"] = tr("the order stayed on the book, it was not sent again: {error}",
                                  error=_safe(str(exc))[:160])
            return parsed
        parsed["status"] = "rejected"
        parsed["reason"] = tr("the order did not fill immediately and was cancelled")
        return parsed


def _hex_body(value: str) -> str:
    value = value.strip()
    return value[2:] if value.lower().startswith("0x") else value


def _is_hex(value: str, size: int) -> bool:
    body = _hex_body(value)
    return len(body) == size and all(ch in "0123456789abcdefABCDEF" for ch in body)


def _creds_api_key(creds: Any) -> str:
    if creds is None:
        return ""
    if isinstance(creds, dict):
        return str(creds.get("api_key") or creds.get("apiKey") or "").strip()
    return str(getattr(creds, "api_key", "") or "").strip()


def ensure_api_creds(client: Any):
    """Сначала выводит уже существующий ключ. Создаёт новый только если derive пуст."""
    creds = None
    try:
        creds = client.derive_api_key()
    except Exception:
        creds = None
    if _creds_api_key(creds):
        return creds
    return client.create_api_key()


_RATE_LIMIT_PAUSE_S = 2.0


def is_rate_limited(value: Any) -> bool:
    status = getattr(value, "status_code", None)
    if status == 429:
        return True
    if isinstance(value, dict):
        raw_status = value.get("status_code", value.get("status"))
        if raw_status == 429 or str(raw_status) == "429":
            return True
        text = " ".join(str(value.get(key) or "") for key in ("reason", "error", "errorMsg", "message"))
    else:
        text = str(value or "")
    low = text.lower()
    return (
        "too many requests" in low
        or "status_code=429" in low
        or "status code 429" in low
        or low.strip().startswith("429")
    )


def rate_limit_wait_s(value: Any) -> float:
    text = str(value or "")
    match = re.search(r"retry-after[:\s]+(\d+(?:\.\d+)?)", text, re.I)
    if match:
        return min(30.0, max(0.5, float(match.group(1))))
    return _RATE_LIMIT_PAUSE_S


def _key_problem(env_suffix: str = "") -> str | None:
    """Ловит перепутанные поля до запроса на биржу. Значение ключа не возвращает."""
    suffix = str(env_suffix or "")
    key_name = f"POLYMARKET_PRIVATE_KEY{suffix}"
    funder_name = f"POLYMARKET_FUNDER{suffix}"
    key = os.environ.get(key_name) or ""
    funder = os.environ.get(funder_name) or ""
    if not _is_hex(key, 64):
        if not suffix:
            return tr("POLYMARKET_PRIVATE_KEY must be a wallet private key: 64 hex characters, optional 0x prefix. A wallet address or an API key does not belong here. No bet was sent.")
        return tr("{name} must be a wallet private key: 64 hex characters, optional 0x prefix. A wallet address or an API key does not belong here. No bet was sent.", name=key_name)
    if not funder.strip().lower().startswith("0x") or not _is_hex(funder, 40):
        if not suffix:
            return tr("POLYMARKET_FUNDER must be a wallet address: 0x and 40 hex characters. No bet was sent.")
        return tr("{name} must be a wallet address: 0x and 40 hex characters. No bet was sent.", name=funder_name)
    return None


def _allowance_note(allowance: float) -> str:
    if allowance <= 0:
        return tr(" No spending allowance, a live bet will not go through yet.")
    if allowance > 1_000_000:
        return tr(" Spending is allowed.")
    return tr(" Spending allowance {allowance:.2f} $.", allowance=allowance)


def _allowance_raw(raw: Any) -> int:
    """Биржа отдаёт allowances: адрес контракта → сумма. Поля allowance может не быть."""
    single = _field(raw, "allowance")
    if single not in (None, ""):
        return int(single)
    many = _field(raw, "allowances")
    if isinstance(many, dict) and many:
        return min(int(value) for value in many.values())
    return 0


def _fok_killed(exc: Exception) -> dict | None:
    """Биржа ответила отказом, а не тишиной: ордер снят, деньги не списаны."""
    text = str(exc)
    if "no orders found to match" in text or "killed if no match" in text:
        reason = tr("no sellers at the limit, the order was pulled")
    elif "couldn't be fully filled" in text or "fully filled or killed" in text:
        reason = tr("not enough shares at the limit for the whole amount, the order was pulled")
    else:
        return None
    return {
        "status": "rejected", "resting": False, "order_id": None, "retryable": True,
        "reason": reason, "filled_usd": 0, "shares": None, "fill_price": None,
    }


def _can_retry(result: dict) -> bool:
    """Повтор только после явной отмены без исполнения. Молчание биржи сюда не входит."""
    if not result.get("retryable") or result.get("status") != "rejected":
        return False
    try:
        filled = float(result.get("filled_usd") or 0)
    except (TypeError, ValueError):
        return False
    return filled <= 0


def book_retry_deadline(alert: dict, now: float | None = None) -> float:
    """Пока окно открыто и не вышел предел ожидания биржи. Дальше ставку не догоняем."""
    moment = time.time() if now is None else now
    cap = moment + _BOOK_LIMIT_S
    try:
        start = int(alert.get("start_ts"))
    except (TypeError, ValueError):
        return cap
    frame = TIMEFRAMES.get(str(alert.get("tf") or ""))
    if frame is None:
        from app.main import HOST
        frame = HOST.frames.get(str(alert.get("tf") or ""))
    if frame is None:
        return cap
    return min(cap, float(frame.next_start(start) - _BOOK_TAIL_S))


def _starts(skip: str | None, *prefixes: str) -> bool:
    text = "" if skip is None else str(skip)
    return any(text.startswith(prefix) for prefix in prefixes)


def _balance_short(skip: str | None) -> bool:
    return _starts(skip, "на балансе ", "balance ")


def _book_can_retry(skip: str | None) -> bool:
    """Книга на миг ушла или в ней не хватило объёма. Баланс и разрешение так не лечатся."""
    if not skip:
        return False
    return (
        _starts(skip, "книга ", "в стакане до лимита", "book ", "depth up to the limit ")
        or skip in ("в стакане нет продажи", "no ask in the book")
    )


def _market_order_kwargs(preview: dict) -> dict:
    """Исход V2 подписывается как position_id на бирже V3. Старый рынок BTC остаётся token_id."""
    token = str(preview["token"])
    kwargs = {
        "amount": float(preview["stake"]),
        "price": float(preview["limit"]),
    }
    if str(preview.get("book_version") or "").lower() == "v2":
        kwargs["position_id"] = token
    else:
        kwargs["token_id"] = token
    return kwargs


def _order_options(cls, preview: dict):
    try:
        return cls(tick_size=str(preview["tick"]), neg_risk=bool(preview["neg_risk"]))
    except TypeError:
        return cls(tick_size=str(preview["tick"]))


def _read_book(book: Any) -> dict:
    asks = []
    for level in _field(book, "asks") or []:
        try:
            price = float(_field(level, "price"))
            size = float(_field(level, "size"))
        except (TypeError, ValueError):
            continue
        if math.isfinite(price) and math.isfinite(size) and price > 0 and size > 0:
            asks.append((price, size))
    try:
        tick = float(_field(book, "tick_size") or 0.01)
    except (TypeError, ValueError):
        tick = 0.01
    if not math.isfinite(tick) or tick <= 0:
        tick = 0.01
    try:
        min_size = float(_field(book, "min_order_size") or 0)
    except (TypeError, ValueError):
        min_size = 0
    if not math.isfinite(min_size) or min_size < 0:
        min_size = 0
    version = _field(book, "version")
    return {
        "asks": asks, "tick": tick, "min_size": min_size,
        "neg_risk": bool(_field(book, "neg_risk")),
        "version": None if version in (None, "") else str(version),
    }


def _preview_skip(best, limit, depth, stake, balance, allowance) -> str | None:
    if limit <= 0 or limit >= 1:
        return tr("limit {limit:.2f} is outside (0, 1)", limit=limit)
    if best is None:
        return tr("no ask in the book")
    if _recorded_win(stake, best) < 0.01:
        return tr("a win at {price:.3f} is under 1 ¢", price=best)
    if best > limit + 1e-9:
        return tr("book {best:.2f} is worse than limit {limit:.2f}", best=best, limit=limit)
    if depth + 1e-6 < stake:
        return tr("depth up to the limit is {depth:.2f} $, need {stake:.2f} $", depth=depth, stake=stake)
    # Рыночная покупка задаётся суммой в долларах. Сайт принимает от 1 $.
    # Пять акций в стакане — порог заявки, которая остаётся в книге, не этой покупки.
    if stake + 1e-9 < 1:
        return tr("stake {stake:.2f} $ is below the 1 $ market minimum", stake=stake)
    if balance + 1e-9 < stake:
        return tr("balance {balance:.2f} $, need {stake:.2f} $", balance=balance, stake=stake)
    if allowance + 1e-9 < stake:
        return tr("no spending allowance")
    return None


def _parse_order(data: dict, stake: float, limit: float) -> dict:
    status = str(data.get("status") or "").lower()
    success = data.get("success", True)
    err = str(data.get("errorMsg") or data.get("error") or "")
    order_id = data.get("orderID") or data.get("orderId") or data.get("id")
    making = _collateral(data.get("makingAmount"), stake)
    taking = _collateral(data.get("takingAmount"), max(stake, 1))
    empty = not status and making is None and taking is None and "success" not in data
    if empty:
        return {"status": "unconfirmed", "resting": False, "order_id": order_id,
                "reason": tr("the exchange reply could not be read, it was not sent again"),
                "filled_usd": 0, "shares": None, "fill_price": None}
    resting = status in ("live", "delayed")
    filled = success is not False and not resting and (
        status in ("matched", "filled") or (making and taking and making > 0 and taking > 0
                                            and status not in ("unmatched", "cancelled", "canceled", "rejected")))
    if filled and making and making > 0:
        shares = taking if taking and taking > 0 else making / limit
        price = making / shares if shares else limit
        return {"status": "filled", "resting": False, "order_id": order_id, "reason": "",
                "filled_usd": money(making), "shares": round(shares, 4), "fill_price": round(price, 4)}
    # «matched» без суммы нельзя считать отказом: деньги могли списаться, повтор не шлём.
    if status in ("matched", "filled"):
        return {"status": "unconfirmed", "resting": False, "order_id": order_id,
                "reason": tr("the exchange reported a fill without an amount, it was not sent again"),
                "filled_usd": 0, "shares": None, "fill_price": None}
    if resting:
        return {"status": "rejected", "resting": True, "order_id": order_id,
                "reason": err or tr("did not fill immediately"), "filled_usd": 0, "shares": None, "fill_price": None}
    return {"status": "rejected", "resting": False, "order_id": order_id,
            "reason": err or tr("the exchange did not fill"), "filled_usd": 0, "shares": None, "fill_price": None}


class AutoTrader:
    def __init__(self, conn: sqlite3.Connection, exchange: Exchange | None = None,
                 tfs: tuple[str, ...] | None = None, path: Path | None = None) -> None:
        self.conn = conn
        self.exchange = exchange or Exchange()
        self.tfs = tuple(db.AUTO_TFS if tfs is None else tfs)
        self.path = path
        db.ensure_auto_config(conn, self.tfs)

    def recover(self) -> None:
        rows = db.mark_auto_unconfirmed(self.conn)
        for row in rows:
            log.warning("автоставка %s окно %s не подтверждена, повтор не отправлялся",
                        row["tf"], row["start_ts"])
        ready = "заданы" if self.exchange.keys()["ready"] else "не заданы"
        log.info("автоставки на стопе до запуска, ключи %s", ready)

    def wants_balance(self) -> bool:
        cfg = db.auto_config_map(self.conn)
        if not cfg["master"]["running"] or not self.exchange.keys()["ready"]:
            return False
        return any(cfg[tf]["enabled"] and cfg[tf]["mode"] == "live" for tf in self.tfs)

    def _settings(self) -> sqlite3.Connection:
        """Своё соединение: карточка не должна читать застрявший запрос сборщика.

        У BTC это основная база. У остальных активов — их журнал, не база BTC."""
        if self.path is not None:
            return db.connect(self.path, init=False, shared=False)
        from app.main import HOST
        return db.connect(HOST.auto_path, init=False, shared=False)

    def apply_update(self, body: dict) -> None:
        conn = self._settings()
        try:
            if "running" in body and body["running"] is not None:
                if not isinstance(body["running"], bool):
                    raise ValueError(tr("running: yes or no"))
                db.set_auto_running(conn, body["running"])
                text = tr("master start") if body["running"] else tr("master stop")
                db.insert_auto_event(conn, "master", "master", text)
                log.info("автоставки: %s", text)
            if body.get("tf") is None:
                return
            tf = body["tf"]
            if tf not in self.tfs:
                raise ValueError(tr("unknown mode"))
            current = db.auto_config_map(conn)[tf]
            patch = clean_tf_patch(current, body)
            if not patch:
                return
            db.set_auto_tf(conn, tf, patch)
            log.info("автоставки %s: %s", tf, {k: patch[k] for k in patch})
        finally:
            conn.close()

    def reset_daily(self, tf: str) -> None:
        """Обнуляет накопленный дневной результат. Сумма лимита и выключатель не меняются."""
        if tf not in self.tfs:
            raise ValueError(tr("unknown mode"))
        conn = self._settings()
        try:
            cfg = db.auto_config_map(conn)[tf]
            now = int(time.time())
            before = db.today_auto_pnl(conn, tf, cfg["mode"], day_pnl_start(cfg, now))
            db.set_auto_tf(conn, tf, {"pnl_since": now})
            message = tr("{tf}: daily score reset, was {before:.2f} $, limit −{limit:.2f} $",
                         tf=tf, before=before, limit=float(cfg["daily_loss_usd"]))
            db.insert_auto_event(conn, tf, "reset", message)
            log.info("автоставки %s", message)
        finally:
            conn.close()

    def master_running(self) -> bool:
        own = self._settings()
        try:
            return bool(db.auto_config_map(own)["master"]["running"])
        finally:
            own.close()

    def snapshot(self) -> dict:
        own = self._settings()
        try:
            return self._snapshot(own)
        finally:
            own.close()

    def _snapshot(self, conn: sqlite3.Connection) -> dict:
        cfg = db.auto_config_map(conn)
        master = cfg["master"]
        keys = self.exchange.public()
        frames = {}
        for tf in self.tfs:
            row = cfg[tf]
            settled = db.settled_auto_bets(conn, tf, row["mode"])
            ladder = ladder_state(row, settled)
            pnl = db.today_auto_pnl(conn, tf, row["mode"], day_pnl_start(row))
            skip = db.last_auto_skip(conn, tf)
            open_bet = db.unsettled_filled_bets(conn, tf)
            frames[tf] = {
                **row,
                "next_stake": ladder["stake"],
                "loss_streak": ladder["streak"],
                "added": ladder["added"],
                "factor_now": ladder["factor_now"],
                "ladder": _ladder_text(row, ladder),
                "ladder_short": plan_note(row, ladder),
                "today_pnl": money(pnl),
                "status": _status_text(row, master, keys),
                "last_skip": skip,
                "open": open_bet[-1] if open_bet else None,
            }
        return {
            "master": {"running": master["running"]},
            "keys": keys,
            "timeframes": frames,
            "events": db.auto_event_rows(conn, 40),
            "bets": db.auto_bet_rows(conn, None, 80),
        }

    def bets(self, tf: str | None, limit: int) -> list[dict]:
        return db.auto_bet_rows(self.conn, tf, limit)

    def events(self, limit: int, since: int | None = None) -> list[dict]:
        return db.auto_event_rows(self.conn, limit, since)

    async def on_alert(self, alert: dict) -> None:
        bet_id = None
        try:
            prepared = self._prepare(alert)
            if prepared is None:
                return
            bet_id, cfg, master, stake, note = prepared
            await self._decide(bet_id, alert, cfg, master, stake, note)
        except Exception as exc:
            log.exception("автоставка %s окно %s", alert.get("tf"), alert.get("start_ts"))
            if bet_id is None:
                return
            status = self.conn.execute("SELECT status FROM auto_bets WHERE id = ?", (bet_id,)).fetchone()
            if not status:
                return
            text = _safe(str(exc))[:200]
            if status["status"] == "sending":
                self._finish(bet_id, "unconfirmed",
                             tr("no reply, it was not sent again: {text}", text=text), status="unconfirmed")
            elif status["status"] == "reserved":
                self._finish(bet_id, "skipped", tr("failed before send: {text}", text=text), status="skipped")

    def _prepare(self, alert: dict) -> tuple | None:
        tf = alert.get("tf")
        if tf not in self.tfs:
            log.info("автоставка: режим %s не обслуживается", tf)
            return None
        cfg = db.auto_config_map(self.conn)
        row_cfg = cfg[tf]
        ladder = ladder_state(row_cfg, db.settled_auto_bets(self.conn, tf, row_cfg["mode"]))
        stake = ladder["stake"]
        note = plan_note(row_cfg, ladder)
        bet_id = db.claim_auto_bet(self.conn, _claim_row(alert, row_cfg, stake, note))
        if bet_id is None:
            log.info("автоставка %s окно %s уже есть, повтор пропущен", tf, alert.get("start_ts"))
            return None
        return bet_id, row_cfg, cfg["master"], stake, note

    async def _decide(self, bet_id: int, alert: dict, row_cfg: dict, master: dict,
                      stake: float, note: str) -> None:
        tf = alert.get("tf")
        self._finish(bet_id, "alert", _received(alert), detail=_alert_detail(alert))
        skip = _loss_pause(self.conn, tf, row_cfg, alert, stake, note) or _gate(
            alert, master, row_cfg, stake, note, db.today_auto_pnl(
                self.conn, tf, row_cfg["mode"], day_pnl_start(row_cfg)))
        if skip == "daily":
            self._pause(tf, row_cfg)
            skip = tr("daily limit, {plan}", plan=planned(stake, note))
        if skip:
            self._finish(bet_id, "skipped", tr("{tf}: bet not placed: {why}", tf=tf, why=skip),
                         status="skipped")
            return bet_id
        if row_cfg["mode"] == "paper":
            ask = float(alert["ask"])
            if _recorded_win(stake, ask) < 0.01:
                why = tr("a win at {price:.3f} is under 1 ¢", price=ask)
                self._finish(bet_id, "skipped", tr("{tf}: bet not placed: {why}, {plan}",
                                                   tf=tf, why=why, plan=planned(stake, note)),
                             status="skipped")
                return bet_id
            self._fill_paper(bet_id, alert, stake, note)
            return bet_id
        await self._buy_live(bet_id, alert, row_cfg, stake, note)
        return bet_id

    async def _buy_live(self, bet_id: int, alert: dict, row_cfg: dict, stake: float, note: str) -> None:
        """Стакан читаем, пока окно открыто. После отправки ордера молчание биржи повтор не запускает."""
        tf = alert.get("tf")
        slippage = float(row_cfg["slippage"])
        token = alert.get("token_id")
        ask = float(alert["ask"])
        deadline = book_retry_deadline(alert)
        preview = None
        result = None
        sent = False
        book_try = 0
        order_try = 0
        while True:
            book_try += 1
            if book_try > 400:
                self._give_up_book(bet_id, tf, stake, note, preview, result, sent, tr("too many retries"))
                return
            late = time.time() >= deadline
            try:
                preview = await asyncio.to_thread(self.exchange.preview, token, ask, slippage, stake)
            except Exception as exc:
                why = _safe(str(exc))[:160]
                if sent or late:
                    self._give_up_book(bet_id, tf, stake, note, preview, result, sent, why)
                    return
                self._note_retry(
                    bet_id, tf, False, preview,
                    tr("the book did not answer, retry {n}", n=book_try + 1))
                await asyncio.sleep(_BOOK_PAUSE_S)
                continue
            skip = preview.get("skip")
            if _balance_short(skip):
                self._halt_for_balance(tf, stake, float(preview.get("balance") or 0))
                self._give_up_book(bet_id, tf, stake, note, preview, result, sent, skip)
                return
            if skip and not _book_can_retry(skip):
                self._give_up_book(bet_id, tf, stake, note, preview, result, sent, skip)
                return
            if skip:
                if sent or late:
                    self._give_up_book(bet_id, tf, stake, note, preview, result, sent, skip)
                    return
                self._note_retry(
                    bet_id, tf, False, preview,
                    tr("{skip}, retry {n}, tolerance {slip:.2f}", skip=skip, n=book_try + 1, slip=slippage))
                await asyncio.sleep(_BOOK_PAUSE_S)
                continue
            order_try += 1
            which = "" if order_try == 1 else tr(", order retry {n} of {total}", n=order_try, total=_FILL_ATTEMPTS)
            self._finish(
                bet_id, "sent" if order_try == 1 else "retry",
                tr("{tf}: bet sent, {plan}, limit {limit:.2f}{which}",
                   tf=tf, plan=planned(stake, note), limit=preview["limit"], which=which),
                status="sending", limit_price=preview["limit"], detail={**preview, "attempt": order_try})
            try:
                result = await asyncio.to_thread(self.exchange.post, preview)
            except Exception as exc:
                self._finish(
                    bet_id, "unconfirmed",
                    tr("{tf}: no reply, it was not sent again, {plan}: {error}",
                       tf=tf, plan=planned(stake, note), error=_safe(str(exc))[:160]),
                    status="unconfirmed", limit_price=preview["limit"])
                return
            sent = True
            if not _can_retry(result) or order_try >= _FILL_ATTEMPTS:
                self._apply_live(bet_id, tf, stake, note, preview, result)
                return
            self._note_retry(
                bet_id, tf, True, preview,
                tr("{reason}, order retry {n} of {total}, tolerance {slip:.2f}",
                   reason=result.get("reason"), n=order_try + 1, total=_FILL_ATTEMPTS, slip=slippage))
            await asyncio.sleep(_FILL_PAUSE_S)

    def _note_retry(self, bet_id: int, tf: str, sent: bool, preview: dict | None, message: str) -> None:
        detail = None if preview is None else {**preview, "retry": True}
        limit = None if preview is None else preview.get("limit")
        self._finish(
            bet_id, "retry", f"{tf}: {message}",
            status="sending" if sent else "reserved", limit_price=limit, detail=detail)

    def _halt_for_balance(self, tf: str, stake: float, have: float) -> None:
        """Общий стоп. Окно на дашборде и в телеграме показывает событие broke."""
        db.set_auto_running(self.conn, False)
        message = tr(
            "Not enough balance to keep trading. Account has {have:.2f} $, the bet needs {stake:.2f} $. Auto-bets are stopped.",
            have=have, stake=stake,
        )
        db.insert_auto_event(self.conn, "master", "broke", message)
        log.warning("автоставки остановлены: %s", message)

    def _give_up_book(
        self, bet_id: int, tf: str, stake: float, note: str, preview: dict | None, result: dict | None,
        sent: bool, why: str,
    ) -> None:
        if sent and result is not None:
            result = {**result, "reason": tr("{reason}; retry was not sent: {why}",
                                             reason=result.get("reason"), why=why)}
            self._apply_live(bet_id, tf, stake, note, preview or {"limit": None}, result)
            return
        limit = None if preview is None else preview.get("limit")
        prefix = tr("book unavailable: ") if preview is None else ""
        self._finish(
            bet_id, "skipped",
            tr("{tf}: bet not placed: {why}, {plan}", tf=tf, why=f"{prefix}{why}", plan=planned(stake, note)),
            status="skipped", limit_price=limit, detail=preview)

    def _fill_paper(self, bet_id: int, alert: dict, stake: float, note: str) -> None:
        ask = float(alert["ask"])
        shares = round(stake / ask, 4)
        self._finish(
            bet_id, "filled",
            tr("{tf}: filled for {stake:.2f} $ at {ask:.2f}, {shares:.4f} shares, paper, {note}",
               tf=alert["tf"], stake=stake, ask=ask, shares=shares, note=note),
            status="filled", stake_usd=stake, filled_usd=stake, shares=shares,
            limit_price=ask, fill_price=ask,
            detail={"paper": True, "alert_at": alert.get("at"), "label": alert.get("label"), "prog_note": note})

    def _apply_live(self, bet_id: int, tf: str, stake: float, note: str, preview: dict, result: dict) -> None:
        order_id = result.get("order_id")
        if result["status"] == "filled":
            filled = float(result["filled_usd"])
            price = result["fill_price"]
            self._finish(
                bet_id, "filled",
                tr("{tf}: filled for {filled:.2f} $, planned {stake:.2f} $, {shares} shares at {price}, {note}",
                   tf=tf, filled=filled, stake=stake, shares=result["shares"], price=price, note=note),
                status="filled", filled_usd=filled, shares=result["shares"], fill_price=price,
                order_id=None if order_id is None else str(order_id), limit_price=preview["limit"],
                detail={"order_id": order_id, "planned": stake})
            return
        reason = result.get("reason") or tr("the exchange did not fill")
        event = "unconfirmed" if result["status"] == "unconfirmed" else "rejected"
        self._finish(
            bet_id, event,
            tr("{tf}: not filled, {plan}: {reason}", tf=tf, plan=planned(stake, note), reason=reason),
            status=result["status"], order_id=None if order_id is None else str(order_id),
            limit_price=preview["limit"], filled_usd=0, detail={"order_id": order_id, "reason": reason})

    def settle_resolved(self, tf: str, windows: sqlite3.Connection) -> None:
        if tf not in self.tfs:
            return
        for bet in db.unsettled_filled_bets(self.conn, tf):
            row = windows.execute(
                "SELECT outcome FROM windows WHERE start_ts = ?", (bet["start_ts"],)).fetchone()
            if not row or row["outcome"] not in ("up", "down"):
                continue
            self._settle(bet, row["outcome"])

    def _settle(self, bet: dict, outcome: str) -> None:
        from app.poly_fees import calc_taker_fee, fee_rate_for_frame

        won = bet["side"] == outcome
        filled = float(bet["filled_usd"] or 0)
        fill_px = float(bet["fill_price"]) if bet.get("fill_price") else 0.0
        shares = bet["shares"]
        if not shares and fill_px:
            shares = filled / fill_px
        shares = float(shares or 0)
        # Для бумажного режима вычитаем официальную taker fee Polymarket CLOB V2
        fee = calc_taker_fee(filled, fill_px, fee_rate_for_frame(bet.get("tf"))) if bet.get("mode") == "paper" and fill_px else 0.0
        pnl = money(shares - filled - fee) if won else money(-filled - fee)
        sign = f"+{pnl:.2f}" if pnl > 0 else f"−{abs(pnl):.2f}"
        word = tr("won") if won else tr("lost")
        self._finish(
            bet["id"], "won" if won else "lost",
            tr("{tf} {word}: {sign} $, staked {filled:.2f} $, outcome {outcome}",
               tf=bet["tf"], word=word, sign=sign, filled=filled, outcome=outcome),
            outcome=outcome, won=int(won), pnl=pnl,
            detail={"filled_usd": filled, "shares": shares, "stake_usd": bet.get("stake_usd")})
        self._pause_if_needed(bet["tf"], bet["mode"])

    def _pause_if_needed(self, tf: str, mode: str) -> None:
        cfg = db.auto_config_map(self.conn)[tf]
        if not cfg["enabled"]:
            return
        pnl = db.today_auto_pnl(self.conn, tf, mode, day_pnl_start(cfg))
        if pnl > -float(cfg["daily_loss_usd"]):
            return
        self._pause(tf, cfg, pnl)

    def _pause(self, tf: str, cfg: dict, pnl: float | None = None) -> None:
        if pnl is None:
            pnl = db.today_auto_pnl(self.conn, tf, cfg["mode"], day_pnl_start(cfg))
        if not cfg["enabled"]:
            return
        db.set_auto_tf(self.conn, tf, {"enabled": False})
        message = tr("{tf} turned off: daily result {pnl:.2f} $, limit −{limit:.2f} $",
                     tf=tf, pnl=pnl, limit=float(cfg["daily_loss_usd"]))
        db.insert_auto_event(self.conn, tf, "paused", message)
        log.warning("автоставка %s", message)

    def _finish(self, bet_id: int, event: str, message: str, detail: dict | None = None, **fields) -> None:
        if event in ("skipped", "rejected", "unconfirmed") and "reason" not in fields:
            fields["reason"] = message
        db.save_auto_bet(self.conn, bet_id, event=event, message=message, detail=_plain(detail) if detail else None, **fields)
        log.info("автоставка %s", message)


def _claim_row(alert: dict, cfg: dict, stake: float, note: str) -> dict:
    ask = float(alert["ask"]) if _valid_ask(alert.get("ask")) else 0.0
    try:
        prob = float(alert.get("p") or 0)
    except (TypeError, ValueError):
        prob = 0.0
    if not math.isfinite(prob):
        prob = 0.0
    entry = alert.get("entry")
    try:
        entry = None if entry is None else int(entry)
    except (TypeError, ValueError):
        entry = None
    return {
        "tf": alert["tf"], "start_ts": int(alert["start_ts"]), "alert_at": int(alert.get("at") or time.time()),
        "side": alert.get("side") or "", "ask": ask, "p": prob, "verified": bool(alert.get("verified")),
        "label": alert.get("label"), "method": alert.get("method"), "entry": entry,
        "token_id": alert.get("token_id"), "mode": cfg["mode"], "stake_usd": stake,
        "prog_note": note,
    }


def _received(alert: dict) -> str:
    side = "Up" if alert.get("side") == "up" else "Down" if alert.get("side") == "down" else alert.get("side")
    check = tr("confirmed one") if alert.get("verified") else tr("on test")
    ask = float(alert["ask"]) if _valid_ask(alert.get("ask")) else 0
    try:
        prob = float(alert.get("p") or 0) * 100
    except (TypeError, ValueError):
        prob = 0
    label = alert.get("label") or tr("unsigned")
    return tr(
        "alert received {tf}: {side} at {ask:.2f}, probability {prob:.0f}%, “{label}”, {check}",
        tf=alert.get("tf"), side=side, ask=ask, prob=prob, label=label, check=check,
    )


def _alert_detail(alert: dict) -> dict:
    return {
        "start_ts": alert.get("start_ts"), "at": alert.get("at"), "side": alert.get("side"),
        "ask": alert.get("ask"), "p": alert.get("p"), "verified": bool(alert.get("verified")),
        "label": alert.get("label"), "method": alert.get("method"), "entry": alert.get("entry"),
    }


def _loss_pause(conn, tf: str, cfg: dict, alert: dict, stake: float, note: str) -> str | None:
    """После поражения этого режима не ставить, пока не пройдут pause_hours. 0 — без перерыва."""
    hours = float(cfg.get("pause_hours") or 0)
    if hours <= 0:
        return None
    row = conn.execute(
        """SELECT start_ts FROM auto_bets
           WHERE tf = ? AND mode = ? AND status = 'lost' AND start_ts IS NOT NULL
           ORDER BY start_ts DESC LIMIT 1""",
        (tf, cfg["mode"]),
    ).fetchone()
    if not row:
        return None
    start = int(alert.get("start_ts") or 0)
    until = int(row["start_ts"]) + int(round(hours * 3600))
    if start >= until:
        return None
    left = max(0.0, (until - start) / 3600)
    return tr("pause after a loss for {hours:.1f} h, {plan}", hours=left, plan=planned(stake, note))


def _gate(alert: dict, master: dict, cfg: dict, stake: float, note: str, today: float) -> str | None:
    """Причина не ставить или None. «daily» — отдельно выключить режим."""
    plan = planned(stake, note)
    if not _valid_ask(alert.get("ask")):
        return tr("alert price is outside (0, 1), {plan}", plan=plan)
    if alert.get("side") not in ("up", "down"):
        return tr("alert side is not Up or Down, {plan}", plan=plan)
    if not master["running"]:
        return tr("master stop, {plan}", plan=plan)
    if not cfg["enabled"]:
        return tr("mode is off, {plan}", plan=plan)
    if cfg["verified_only"] and not alert.get("verified"):
        return tr("strategy is on test and only confirmed bets are on, {plan}", plan=plan)
    if today <= -float(cfg["daily_loss_usd"]):
        return "daily"
    if stake + 1e-9 < 0.01:
        return tr("stake {stake:.2f} $ is under 0.01, {note}", stake=stake, note=note)
    if stake > float(cfg["max_usd"]) + 1e-9:
        return tr("stake {stake:.2f} $ is above the cap {cap:.2f} $, {note}",
                  stake=stake, cap=float(cfg["max_usd"]), note=note)
    if cfg["mode"] == "live" and not (os.environ.get("POLYMARKET_PRIVATE_KEY") and os.environ.get("POLYMARKET_FUNDER")):
        return tr("keys are not set, {plan}", plan=plan)
    if cfg["mode"] == "live" and not alert.get("token_id"):
        return tr("no token for the side, {plan}", plan=plan)
    return None


def _ladder_text(cfg: dict, state: dict) -> str:
    stake = state["stake"]
    streak = state["streak"]
    cap = float(cfg["max_usd"])
    if cfg["progression"] == "add":
        step = float(cfg["add_usd"])
        if streak == 0:
            return tr("add 0, next {stake:.2f} $. Each loss +{step:.2f} $, a win clears the add",
                      stake=stake, step=step)
        return tr(
            "add +{added:.2f} after {streak} losses in a row, next {stake:.2f} $, cap {cap:.2f} $. A win clears the add",
            added=state["added"], streak=streak, stake=stake, cap=cap,
        )
    if cfg["progression"] == "multiply":
        step = float(cfg["factor"])
        if streak == 0:
            return tr("multiplier ×1, next {stake:.2f} $. Each loss ×{step:g}, a win returns ×1",
                      stake=stake, step=step)
        return tr(
            "multiplier ×{factor:g} after {streak} losses in a row, next {stake:.2f} $, cap {cap:.2f} $. A win returns ×1",
            factor=state["factor_now"], streak=streak, stake=stake, cap=cap,
        )
    return tr("no progression, next {stake:.2f} $", stake=stake)


def _status_text(cfg: dict, master: dict, keys: dict) -> str:
    if not master["running"]:
        return tr("stopped")
    if not cfg["enabled"]:
        return tr("off")
    if cfg["mode"] == "live" and not keys["ready"]:
        return tr("keys are not set")
    if cfg["mode"] == "live" and keys["client"] == "not_installed":
        return tr("exchange client is not installed")
    if cfg["mode"] == "live" and keys["client"] == "error":
        return tr("exchange is unavailable")
    if cfg["mode"] == "paper":
        return tr("paper")
    return tr("live")
