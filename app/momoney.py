"""Бумажный мейкер-симулятор окон по схеме fair_maker (mo-money). Живые ордера не ставит.

Один счёт на 35 $, торгуются 4 часовых рынка (BTC/ETH/SOL/XRP 1h), остальные
(5m/15m/4h/1d) идут фоновым сбором ws_ticks на отдельном CLOB WS сокете. Справедливая
вероятность p_fair(S, K, σ, T) с каузальной калибровкой волатильности по стакану
(ImpliedVolTracker): двусторонние мейкер-лимитки min(bid, p_fair − 0,03), немедленная отмена
при просадке p_fair или токсичном импульсе спота, оппортунистический FOK-снайп при
ask ≤ p_fair − 0,03 (честное подтверждение 60 мс), жёсткий резерв кэша под хедж всех
открытых первых ног, симметричный хедж 0,94 → 0,98 и виртуальный MERGE.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import sqlite3
import sys
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__ in (None, ""):
    _root = str(Path(__file__).resolve().parent.parent)
    if _root not in sys.path:
        sys.path.insert(0, _root)

from app import momoney_feeds as feeds
from app.perf_metrics import compute_perf
from app.poly_fees import calc_taker_fee, fee_rate_for_frame, taker_sell_net_proceeds

log = logging.getLogger("momoney")

START_CASH = 35.0
MIN_STAKE = 1.0
MIN_SHARES = 5.0
MIN_LEFT = 0.2
ENTRY_LO = 0.46
ENTRY_HI = 0.54
PAIR_MAX_EARLY = 0.94
PAIR_MAX = 0.94
PAIR_MAX_LATE = 0.98
MARGIN = 1.0 - PAIR_MAX
FAIR_MARGIN = 0.03
FAIR_CANCEL_PAD = 0.01
FOK_SNIPE_EDGE = 0.03
FOK_CONFIRM_SEC = 0.06  # честная задержка долёта FOK до CLOB (60 мс), без телепортации 0 мс
FAIR_ENTRY_LO = 0.15
FAIR_ENTRY_HI = 0.85
STOP_GRACE_SEC = 15.0
STOP_CONFIRM_SEC = 30.0  # bid <= 0.12 должен держаться >= 30с непрерывно, чтобы не выбивать секундный прокол стакана
REQUOTE_STEP = 0.02
UI_TICK_INTERVAL = 4.0
EQUITY_INTERVAL = 30.0
PRUNE_INTERVAL = 600.0
RESOLVE_INTERVAL = 10.0
REST_FALLBACK_INTERVAL = 3.0

TRADE_FRAMES = ("1h", "eth-1h", "sol-1h", "xrp-1h")
CORRELATED_15M = ("15m", "eth-15m")
MAX_UNHEDGED_WINDOWS = 2  # на 4×1h не больше двух незакрытых первых ног одновременно
MSK = timezone(timedelta(hours=3))
SKIP_ENTRY_HOURS_MSK = frozenset({18})
SKIP_ENTRY_REASON = "пропуск часа 18:00 МСК"
FREEZE_ENTRY_REASON = "входы заморожены"


def entries_frozen() -> bool:
    """Аварийная заморозка новых входов (env MOMONEY_FREEZE_ENTRIES=1): ws_ticks и хедж продолжают работать."""
    return os.environ.get("MOMONEY_FREEZE_ENTRIES", "0").strip().lower() in ("1", "true", "yes", "on")

# Параметры входа по фреймам: (entry_lo, entry_hi, max_entry_elapsed_sec)
FRAME_ENTRY = {
    "15m": (0.46, 0.54, 900.0 - MIN_LEFT * 60.0),
    "1h": (0.46, 0.54, 3600.0 - MIN_LEFT * 60.0),
    "4h": (0.46, 0.54, 14400.0 - MIN_LEFT * 60.0),
    "1d": (0.46, 0.54, 86400.0 - MIN_LEFT * 60.0),
    "eth-1h": (0.46, 0.54, 3600.0 - MIN_LEFT * 60.0),
    "sol-1h": (0.46, 0.54, 3600.0 - MIN_LEFT * 60.0),
    "xrp-1h": (0.46, 0.54, 3600.0 - MIN_LEFT * 60.0),
    "eth-15m": (0.46, 0.54, 900.0 - MIN_LEFT * 60.0),
    "5m": (0.46, 0.54, 90.0),
}

# Защита и каскад пары по фреймам: (шаг 0.94->0.98 через сек, резерв t2, глубокая стоп-продажа bid <= 0.12)
FRAME_RISK = {
    "15m": (90.0, 90.0, 0.12),
    "1h": (300.0, 300.0, 0.12),
    "4h": (900.0, 900.0, 0.12),
    "1d": (3600.0, 3600.0, 0.12),
    "eth-1h": (300.0, 300.0, 0.12),
    "sol-1h": (300.0, 300.0, 0.12),
    "xrp-1h": (300.0, 300.0, 0.12),
    "eth-15m": (90.0, 90.0, 0.12),
    "5m": (30.0, 30.0, 0.12),
}

MARKETS = (
    ("1h", "Биткоин 1 час", 30),
    ("4h", "Биткоин 4 часа", 120),
    ("1d", "Биткоин 1 день", 720),
    ("eth-1h", "Эфир 1 час", 30),
    ("sol-1h", "Solana 1 час", 30),
    ("xrp-1h", "XRP 1 час", 30),
    ("15m", "Биткоин 15 минут (только сбор ws_ticks)", 9),
    ("eth-15m", "Эфир 15 минут (только сбор ws_ticks)", 9),
    ("5m", "Биткоин 5 минут (только сбор ws_ticks)", 3),
)

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_WS_STATS_CACHE: dict[str, tuple[float, dict, int]] = {}
_LIVE_FAIR: dict[str, dict] = {}


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


def db_path() -> Path:
    raw = (os.environ.get("MOMONEY_DB") or "").strip()
    if raw:
        return Path(raw)
    volume = Path("/app/data")
    if volume.is_dir():
        return volume / "momoney.sqlite"
    return Path("data") / "momoney.sqlite"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _price(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number <= 0 or number >= 1:
        return None
    return number


def _clock(mins_left: float) -> str:
    total = max(0, int(round(mins_left * 60)))
    minutes, seconds = divmod(total, 60)
    if minutes:
        return f"{minutes} мин {seconds:02d} с"
    return f"{seconds} с"


def _px(value) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if number != number or number < 0 or number > 1:
        return "—"
    return f"{number:.2f}".replace(".", ",")


def _usd(value: float) -> str:
    return f"{float(value):.2f}".replace(".", ",")


def _cents(value: float) -> float:
    return int(float(value) * 100 + 1e-6) / 100


def _frame_span(frame: str) -> int:
    text = str(frame or "5m")
    if text.endswith("15m"):
        return 900
    if text.endswith("1h"):
        return 3600
    if text.endswith("4h"):
        return 14400
    if text.endswith("1d"):
        return 86400
    return 300


def _empty_state() -> dict:
    return {
        "main_side": None,
        "main_stake": 0.0,
        "window_stake": 0.0,
        "last_by_side": {},
        "share_packet": None,
        "last_add_ts": None,
        "first_add_ts": None,
        "last_ts_by_side": {},
        "stake_by_side": {},
        "shares_by_side": {},
        "hedge": False,
        "slots": set(),
        "skipped": False,
        "merged": False,
        "stopped": False,
    }


def _shares(state: dict, side: str) -> float:
    return float((state.get("shares_by_side") or {}).get(side) or 0)


def _other(side: str) -> str:
    return "down" if side == "up" else "up"


def _invested(state: dict) -> float:
    if "window_stake" in state:
        return float(state["window_stake"])
    return float(state.get("main_stake") or 0)


def window_lock(state: dict) -> float:
    """Плюс при любом исходе: меньшие шары минус все доллары окна."""
    spent = _invested(state)
    return min(_shares(state, "up"), _shares(state, "down")) - spent


def entry_bounds(frame: str = "15m", span: float = 15.0) -> tuple[float, float, float]:
    """Коридор (lo, hi) и предельное время входа от старта окна (сек) для данного фрейма."""
    cfg = FRAME_ENTRY.get(frame)
    if cfg is not None:
        return cfg
    return ENTRY_LO, ENTRY_HI, max(0.0, float(span) * 60.0 - MIN_LEFT * 60.0)


def is_balanced(up_bid, up_ask, down_bid, down_ask, lo: float = ENTRY_LO, hi: float = ENTRY_HI) -> bool:
    """Сбалансированный стакан: обе стороны целиком внутри коридора [lo, hi]."""
    ub = _price(up_bid)
    ua = _price(up_ask)
    db = _price(down_bid)
    da = _price(down_ask)
    if None in (ub, ua, db, da):
        return False
    return (
        lo - 1e-9 <= ub and ua <= hi + 1e-9
        and lo - 1e-9 <= db and da <= hi + 1e-9
    )


def entry_stake(equity: float, cash: float, price: float | None = None) -> float | None:
    """Лот первого захода: ~2 % оценки, не меньше 1 $ и не меньше 5 шаров (биржевой минимум CLOB)."""
    if cash + 1e-9 < MIN_STAKE:
        return None
    clip = _cents(max(MIN_STAKE, 2.0 * float(equity) / 100.0))
    need = clip
    px = _price(price) if price is not None else None
    if px is not None:
        raw_min = MIN_SHARES * px
        min_usd = _cents(raw_min)
        if min_usd / px + 1e-9 < MIN_SHARES:
            min_usd = _cents(min_usd + 0.01)
        need = max(need, min_usd, MIN_STAKE)
    if cash + 1e-9 < need:
        return None
    return need


def own_hedge_need(shares: float, entry_px: float, pair_max: float = PAIR_MAX_LATE) -> float:
    """Резерв кэша на хедж второй ноги для открытой первой ноги (по потолку PAIR_MAX_LATE + 5¢ запаса)."""
    px = _price(entry_px)
    sh = max(float(shares or 0.0), MIN_SHARES)
    if px is None or sh <= 1e-9:
        return 0.0
    cap = max(0.01, float(pair_max) - px)
    raw = sh * cap
    need = _cents(max(MIN_STAKE, raw))
    if need / cap + 1e-9 < sh:
        need = _cents(need + 0.01)
    return _cents(need + 0.05)


ENTRY_HEDGE_GAS_USD = 0.002  # как в /pfair (ONCHAIN_MERGE_GAS_USD): единый порог входа 0,79 на лоте 5 шаров
ENTRY_MIN_LOCK_USD = 0.05


def skip_entry_hour_msk(start_ts: int | float | None) -> bool:
    """Новый вход запрещён, если окно стартует в 18:00 МСК. Хедж и стоп уже открытой ноги не трогает."""
    if start_ts is None:
        return False
    try:
        ts = int(start_ts)
    except (TypeError, ValueError):
        return False
    if ts <= 0:
        return False
    return datetime.fromtimestamp(ts, MSK).hour in SKIP_ENTRY_HOURS_MSK


def is_entry_hedgeable(
    stake: float,
    shares: float,
    entry_px: float,
    pair_max: float = PAIR_MAX,
    min_lock_usd: float = ENTRY_MIN_LOCK_USD,
) -> bool:
    """Первая нога допустима, только если после неё возможен замок > 0 с минимальным хеджем MIN_STAKE (1 $).

    На лоте 5 шаров это отсекает входы >= 0,79: 3,95 $ + 1,00 $ хеджа уже не оставляют прибыли.
    Правка 2026-12-15 (перенос из /pfair), проверка результата — docs/experiments.md.
    """
    px = _price(entry_px)
    if px is None or float(shares) <= 1e-9 or float(stake) <= 1e-9:
        return False
    if px >= float(pair_max) - 0.01:
        return False
    min_total_cost = float(stake) + MIN_STAKE + ENTRY_HEDGE_GAS_USD
    return (float(shares) - min_total_cost) >= float(min_lock_usd) - 1e-9


def risk_params(frame: str = "15m") -> tuple[float, float, float]:
    """(шаг 0,90->0,94 в сек, шаг 0,94->0,98 в сек, цена bid для стоп-продажи односторонней ноги)."""
    return FRAME_RISK.get(frame, (90.0, 240.0, 0.25))


def effective_pair_max(frame: str, age_sec: float) -> float:
    """Трёхступенчатый порог пары: 0,90 (+10%) -> 0,94 (+6%) -> 0,98 (+2%)."""
    t1, t2, _stop = risk_params(frame)
    if age_sec >= t2 - 1e-9:
        return PAIR_MAX_LATE
    if age_sec >= t1 - 1e-9:
        return PAIR_MAX
    return PAIR_MAX_EARLY


def hedge_plan(
    cash: float,
    state: dict,
    side: str,
    price: float,
    pair_max: float = PAIR_MAX,
    is_limit: bool = False,
) -> dict | None:
    """План добора недостающей стороны ровно на |S_up - S_down| шаров с гарантией замка > 0.

    Для лимитного ордера в стакане (is_limit=True) соблюдается биржевой минимум Polymarket CLOB: >= 5 шаров.
    """
    px = _price(price)
    if px is None or cash + 1e-9 < MIN_STAKE:
        return None
    heavy = _other(side)
    target = _shares(state, heavy)
    need = target - _shares(state, side)
    if target <= 1e-9 or need <= 1e-9:
        return None
    spent_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0)
    avg_heavy = spent_heavy / target
    if avg_heavy + px > pair_max + 1e-9:
        return None
    want_shares = max(need, MIN_SHARES) if is_limit else need
    raw = want_shares * px
    stake = _cents(max(MIN_STAKE, raw))
    if stake / px + 1e-9 < want_shares:
        stake = _cents(stake + 0.01)
    if stake + 1e-9 < MIN_STAKE or stake > cash + 1e-9:
        return None
    new_shares = _shares(state, side) + stake / px
    new_cost = _invested(state) + stake
    if min(target, new_shares) - new_cost <= 1e-9:
        return None
    return {
        "side": side,
        "price": px,
        "stake": stake,
        "shares": stake / px,
        "role": "hedge",
    }


def order_filled(order: dict, bid, ask, now: float) -> bool:
    """Исполнение BUY-лимитки на CLOB: только на тике t > t0 при пересечении ask <= L.

    Правило bid < L (кто-то ударил наш bid ниже лимитки) давало фантомные филлы:
    заявка в стакане не обязана исполниться, а на CLOB исполняется только сторона,
    которую реально ударили. Поэтому для входа и хеджа считаем филл только по ask.
    """
    if float(now) <= float(order["placed_at"]) + 1e-9:
        return False
    limit_px = float(order["limit_px"])
    a = _price(ask)
    return a is not None and a <= limit_px + 1e-9


def _imbalance(state: dict) -> tuple[str | None, str | None, float]:
    """(тяжёлая сторона, лёгкая сторона, нехватка шаров). Симметрично для Up и Down."""
    s_up = _shares(state, "up")
    s_down = _shares(state, "down")
    if s_up > s_down + 1e-9:
        return "up", "down", s_up - s_down
    if s_down > s_up + 1e-9:
        return "down", "up", s_down - s_up
    return None, None, 0.0


def next_actions(
    mins_left: float,
    book_quotes: dict | None,
    cash: float,
    equity: float,
    state: dict,
    open_orders: list[dict],
    toxic: str | None = None,
    span: float = 5,
    frame: str | None = None,
    now: float | None = None,
    bad_ping: str | None = None,
) -> dict:
    """Решения мейкера на один тик: отмены, стоп-продажа, немедленный хедж, новая лимитка, MERGE."""
    result = {
        "cancel": [],
        "take": None,
        "place": None,
        "stop_sell": None,
        "merge": False,
        "skip": None,
    }
    fr = frame or ("15m" if float(span) > 8 else "5m")
    lo, hi, max_el = entry_bounds(fr, span)
    elapsed_sec = max(0.0, (float(span) - float(mins_left)) * 60.0)
    if state.get("skipped") or state.get("stopped"):
        for order in open_orders:
            result["cancel"].append((order["id"], "окно завершено"))
        return result

    if window_lock(state) > 1e-9:
        for order in open_orders:
            result["cancel"].append((order["id"], "замок в плюсе"))
        result["merge"] = True
        return result

    if mins_left <= 0:
        for order in open_orders:
            result["cancel"].append((order["id"], "окно закрылось"))
        return result

    if not book_quotes:
        return result
    up_bid = _price(book_quotes.get("up_bid"))
    up_ask = _price(book_quotes.get("up_ask"))
    down_bid = _price(book_quotes.get("down_bid"))
    down_ask = _price(book_quotes.get("down_ask"))
    if None in (up_bid, up_ask, down_bid, down_ask):
        return result
    by_side = {
        "up": {"bid": up_bid, "ask": up_ask},
        "down": {"bid": down_bid, "ask": down_ask},
    }

    s_up = _shares(state, "up")
    s_down = _shares(state, "down")

    # 1. Плоское окно: вход только в сбалансированном стакане [lo, hi] и в пределах окна входа max_el.
    if s_up <= 1e-9 and s_down <= 1e-9:
        if mins_left < MIN_LEFT or elapsed_sec > max_el + 1e-9:
            for order in open_orders:
                result["cancel"].append((order["id"], "вышло время входа"))
            if mins_left < MIN_LEFT:
                result["skip"] = "окно закрылось без сбалансированного входа"
            else:
                result["skip"] = f"вышли первые {int(round(max_el))} с для входа на {fr}"
            return result
        balanced = is_balanced(up_bid, up_ask, down_bid, down_ask, lo, hi)
        kept = []
        for order in open_orders:
            oid = order["id"]
            if order.get("role") != "entry":
                result["cancel"].append((oid, "нет открытой ноги"))
                continue
            if toxic is not None and order["side"] == toxic:
                result["cancel"].append((oid, "токсичный импульс BTC"))
                continue
            if bad_ping is not None:
                result["cancel"].append((oid, f"высокий пинг ({bad_ping})"))
                continue
            if not balanced:
                result["cancel"].append((oid, f"стакан вышел из {_px(lo)}–{_px(hi)}"))
                continue
            cur_bid = by_side[order["side"]]["bid"]
            if cur_bid - float(order["limit_px"]) >= REQUOTE_STEP - 1e-9:
                result["cancel"].append((oid, "bid ушёл выше лимитки"))
                continue
            if float(order["limit_px"]) > cur_bid + 0.01 + 1e-9:
                result["cancel"].append((oid, "лимитка выше рынка"))
                continue
            kept.append(order)
        if len(kept) > 1:
            for extra in kept[1:]:
                result["cancel"].append((extra["id"], "дублирующая лимитка"))
            kept = kept[:1]
        if not kept and balanced and toxic is None and bad_ping is None and mins_left <= float(span) + 1e-9:
            # Берём более сильную сторону (max bid), чтобы не вставать против уже идущего движения.
            side = "up" if up_bid >= down_bid - 1e-9 else "down"
            limit_px = _cents(by_side[side]["bid"])
            stake = entry_stake(equity, cash, limit_px)
            if stake is not None and lo - 1e-9 <= limit_px <= hi + 1e-9:
                result["place"] = {
                    "side": side,
                    "limit_px": limit_px,
                    "shares": stake / limit_px,
                    "stake": stake,
                    "role": "entry",
                }
        return result

    # 2. Есть открытая нога: усреднение первой ноги запрещено; стоп-продажа или ступенчатый хедж 0,96 -> 0,99.
    heavy, light, need = _imbalance(state)
    if heavy is None or light is None or need <= 1e-9:
        for order in open_orders:
            result["cancel"].append((order["id"], "шары равны, добор не улучшит замок"))
        return result

    first_ts = state.get("first_add_ts")
    if first_ts is None:
        first_ts = state.get("last_add_ts")
    age = max(0.0, float(now) - float(first_ts)) if (now is not None and first_ts is not None) else 0.0
    _t1, _t2, stop_px = risk_params(fr)

    # Стоп-продажа неперекрытой первой ноги в bid, чтобы срезать убыток −100 % до −40..−45 %.
    if _shares(state, light) <= 1e-9 and age >= STOP_GRACE_SEC - 1e-9:
        heavy_bid = by_side[heavy]["bid"]
        if heavy_bid <= stop_px + 1e-9:
            for order in open_orders:
                result["cancel"].append((order["id"], "стоп-продажа односторонней ноги"))
            result["stop_sell"] = {"side": heavy, "price": heavy_bid}
            return result

    eff_pair_max = effective_pair_max(fr, age)
    avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0) / _shares(state, heavy)
    cap = _cents(eff_pair_max - avg_heavy)
    if cap < 0.01:
        for order in open_orders:
            result["cancel"].append((order["id"], f"сумма пары выше {_px(eff_pair_max)}"))
        return result

    other_ask = by_side[light]["ask"]
    other_bid = by_side[light]["bid"]

    # Если ask уже даёт пару <= eff_pair_max и замок > 0 — немедленно закрываем пару тейкером (FOK >= 1 $).
    if other_ask <= cap + 1e-9:
        plan = hedge_plan(cash, state, light, other_ask, pair_max=eff_pair_max, is_limit=False)
        if plan is not None:
            for order in open_orders:
                result["cancel"].append((order["id"], "немедленный хедж по ask"))
            result["take"] = plan
            return result

    # Иначе держим хедж-лимитку на недостающей стороне по min(other_bid, cap) (биржевой минимум >= 5 шаров).
    target_px = _cents(min(other_bid, cap))
    plan = hedge_plan(cash, state, light, target_px, pair_max=eff_pair_max, is_limit=True) if target_px >= 0.01 else None
    if plan is None:
        for order in open_orders:
            result["cancel"].append((order["id"], "хедж не даёт положительный замок"))
        return result

    kept = []
    for order in open_orders:
        oid = order["id"]
        if order.get("role") != "hedge":
            result["cancel"].append((oid, "первая нога уже есть, усреднение запрещено"))
            continue
        if order["side"] != light:
            result["cancel"].append((oid, "перекос сменил сторону"))
            continue
        if float(order["limit_px"]) > cap + 1e-9:
            result["cancel"].append((oid, f"цена выше порога пары {_px(eff_pair_max)}"))
            continue
        if abs(float(order["shares"]) - plan["shares"]) > max(0.05, 0.05 * plan["shares"]):
            result["cancel"].append((oid, "изменилось число недостающих шаров"))
            continue
        if abs(target_px - float(order["limit_px"])) >= REQUOTE_STEP - 1e-9:
            result["cancel"].append((oid, "перестановка хедж-лимитки"))
            continue
        kept.append(order)

    if len(kept) > 1:
        for extra in kept[1:]:
            result["cancel"].append((extra["id"], "дублирующая хедж-лимитка"))
        kept = kept[:1]

    if not kept:
        result["place"] = {
            "side": light,
            "limit_px": target_px,
            "shares": plan["shares"],
            "stake": plan["stake"],
            "role": "hedge",
        }
    return result


def norm_ppf(p: float) -> float:
    """Обратная функция стандартного нормального распределения Φ⁻¹(p) без внешних зависимостей."""
    prob = min(0.9999, max(0.0001, float(p)))
    lo, hi = -4.0, 4.0
    for _ in range(28):
        mid = 0.5 * (lo + hi)
        if 0.5 * (1.0 + math.erf(mid / 1.4142135623730951)) < prob:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def fair_prob_up(spot: float, strike: float, sigma_1s: float, sec_left: float, min_sigma: float = 1e-6) -> float:
    """Справедливая вероятность Up цифрового опциона: Φ((S − K) / (σ₁с · √T))."""
    sig = max(float(sigma_1s), float(min_sigma))
    t_left = max(float(sec_left), 1.0)
    z = (float(spot) - float(strike)) / (sig * math.sqrt(t_left))
    p = 0.5 * (1.0 + math.erf(z / 1.4142135623730951))
    return min(0.99, max(0.01, p))


class ImpliedVolTracker:
    """Каузальная калибровка σ₁с по истории стакана (медиана подразумеваемой волатильности за ~15 мин).

    Обновляется ПОСЛЕ оценки текущего тика, чтобы в спокойном стакане p_fair ≈ mid, а при быстром
    импульсе спота (28–40 мс) p_fair мгновенно опережала устаревший CLOB без ложных снайпов.
    """

    def __init__(self, maxlen: int = 60, sample_interval: float = 15.0, warmup_interval: float = 2.0) -> None:
        self._maxlen = maxlen
        self._interval = sample_interval
        self._warmup_interval = warmup_interval
        self._samples: dict[str, deque[float]] = {}
        self._last_at: dict[str, float] = {}

    def is_warm(self, coin: str) -> bool:
        buf = self._samples.get(coin)
        return bool(buf and len(buf) >= 5)

    def sigma_for(self, coin: str, fallback_sigma: float | None, spot: float) -> float:
        buf = self._samples.get(coin)
        if buf and len(buf) >= 5:
            ordered = sorted(buf)
            return ordered[len(ordered) // 2]
        rel_floor = max(1e-6, float(spot) * 2e-5)
        if fallback_sigma is not None and fallback_sigma > 0:
            return max(rel_floor, float(fallback_sigma))
        return rel_floor * 3.0

    def observe(self, coin: str, ts: float, spot: float, strike: float, up_mid: float, sec_left: float) -> None:
        if sec_left < 60.0 or strike <= 0 or spot <= 0:
            return
        cur_buf = self._samples.get(coin)
        gap = self._warmup_interval if (not cur_buf or len(cur_buf) < 5) else self._interval
        if ts - self._last_at.get(coin, 0.0) < gap:
            return
        if up_mid < 0.15 or up_mid > 0.85 or abs(up_mid - 0.5) < 0.07:
            return
        z = norm_ppf(up_mid)
        if (spot - strike) * z <= 0:
            return
        iv = abs(spot - strike) / (abs(z) * math.sqrt(sec_left))
        if spot * 5e-6 <= iv <= spot * 2e-3:
            buf = self._samples.setdefault(coin, deque(maxlen=self._maxlen))
            buf.append(iv)
            self._last_at[coin] = ts


def next_actions_fair(
    mins_left: float,
    book_quotes: dict | None,
    cash: float,
    equity: float,
    state: dict,
    open_orders: list[dict],
    p_fair_up: float | None,
    toxic: str | None = None,
    span: float = 60.0,
    frame: str | None = None,
    now: float | None = None,
    bad_ping: str | None = None,
    fair_margin: float = FAIR_MARGIN,
    fair_cancel_pad: float = FAIR_CANCEL_PAD,
    fok_edge: float = FOK_SNIPE_EDGE,
    allow_fok: bool = True,
    allow_stop: bool = True,
    pair_max_override: float | None = None,
    entry_lo: float = FAIR_ENTRY_LO,
    entry_hi: float = FAIR_ENTRY_HI,
    start_ts: int | float | None = None,
    entry_hedge_cap: float | None = None,
) -> dict:
    """Решения fair_maker: двусторонний мейкер у min(bid, p_fair − margin) + FOK-снайп + замок MERGE.

    Строгий лимит риска: максимум 1 неперекрытая нога до хеджа; немедленная отмена лимиток при
    просадке p_fair (защита от adverse selection) или токсичном импульсе спота.
    """
    result = {
        "cancel": [],
        "take": None,
        "snipe": None,
        "place": None,
        "places": [],
        "stop_sell": None,
        "merge": False,
        "skip": None,
    }
    fr = frame or ("1h" if float(span) >= 45 else ("15m" if float(span) > 8 else "5m"))
    if state.get("skipped") or state.get("stopped"):
        for order in open_orders:
            result["cancel"].append((order["id"], "окно завершено"))
        return result

    if window_lock(state) > 1e-9:
        for order in open_orders:
            result["cancel"].append((order["id"], "замок в плюсе"))
        result["merge"] = True
        return result

    if mins_left <= 0:
        for order in open_orders:
            result["cancel"].append((order["id"], "окно закрылось"))
        return result

    if not book_quotes:
        return result
    up_bid = _price(book_quotes.get("up_bid"))
    up_ask = _price(book_quotes.get("up_ask"))
    down_bid = _price(book_quotes.get("down_bid"))
    down_ask = _price(book_quotes.get("down_ask"))
    if None in (up_bid, up_ask, down_bid, down_ask):
        return result
    by_side = {
        "up": {"bid": up_bid, "ask": up_ask},
        "down": {"bid": down_bid, "ask": down_ask},
    }

    s_up = _shares(state, "up")
    s_down = _shares(state, "down")

    def hedge_reachable(side: str, entry_px: float) -> bool:
        """Ограничение входа: entry_px + встречный ask на том же тике <= entry_hedge_cap."""
        if entry_hedge_cap is None:
            return True
        other_ask = by_side[_other(side)]["ask"]
        return float(entry_px) + float(other_ask) <= float(entry_hedge_cap) + 1e-9

    # 1. Плоское окно: котируем обе стороны строго ниже p_fair и ловим устаревшие аски FOK-снайпом.
    if s_up <= 1e-9 and s_down <= 1e-9:
        win_ts = start_ts
        if win_ts is None and now is not None:
            elapsed_sec = max(0.0, (float(span) - float(mins_left)) * 60.0)
            win_ts = float(now) - elapsed_sec
        if skip_entry_hour_msk(win_ts):
            for order in open_orders:
                result["cancel"].append((order["id"], SKIP_ENTRY_REASON))
            result["skip"] = SKIP_ENTRY_REASON
            return result
        if mins_left < MIN_LEFT:
            for order in open_orders:
                result["cancel"].append((order["id"], "вышло время входа"))
            result["skip"] = "окно закрылось без входа по p_fair"
            return result
        if p_fair_up is None:
            for order in open_orders:
                result["cancel"].append((order["id"], "ждём price_to_beat / p_fair"))
            return result

        p_fair = {"up": float(p_fair_up), "down": 1.0 - float(p_fair_up)}

        # A) Оппортунистический FOK-снайп: ask <= p_fair - fok_edge (выбираем сторону с наибольшим краем).
        if allow_fok and bad_ping is None and mins_left <= float(span) + 1e-9:
            best_snipe = None
            for side in ("up", "down"):
                if toxic == side:
                    continue
                a_s = by_side[side]["ask"]
                fair_lim = _cents(p_fair[side] - fok_edge)
                if fair_lim < entry_lo - 1e-9 or fair_lim > entry_hi + 1e-9:
                    continue
                if a_s < entry_lo - 1e-9 or a_s > entry_hi + 1e-9:
                    continue
                if not hedge_reachable(side, a_s):
                    continue
                if a_s <= fair_lim + 1e-9:
                    edge = p_fair[side] - a_s
                    if best_snipe is None or edge > best_snipe[0]:
                        best_snipe = (edge, side, a_s, fair_lim)
            if best_snipe is not None:
                _edge, side, a_s, fair_lim = best_snipe
                stake = entry_stake(equity, cash, a_s)
                if stake is not None and not is_entry_hedgeable(stake, stake / a_s, a_s):
                    stake = None
                if stake is not None:
                    for order in open_orders:
                        result["cancel"].append((order["id"], "FOK-снайп по p_fair"))
                    result["snipe"] = {
                        "side": side,
                        "limit_px": fair_lim,
                        "ask": a_s,
                        "stake": stake,
                        "shares": stake / a_s,
                        "role": "main",
                        "p_fair": p_fair[side],
                    }
                    return result

        # B) Проверка и защита открытых двусторонних мейкер-лимиток.
        kept_by_side: dict[str, dict] = {}
        for order in open_orders:
            oid = order["id"]
            side = order["side"]
            if order.get("role") != "entry":
                result["cancel"].append((oid, "нет открытой ноги"))
                continue
            if toxic is not None and side == toxic:
                result["cancel"].append((oid, "токсичный импульс спота"))
                continue
            if bad_ping is not None:
                result["cancel"].append((oid, f"высокий пинг ({bad_ping})"))
                continue
            lim_now = float(order["limit_px"])
            if lim_now > p_fair[side] - fair_cancel_pad + 1e-9:
                result["cancel"].append((oid, "p_fair просела под лимитку (adverse selection)"))
                continue
            fair_lim = _cents(p_fair[side] - fair_margin)
            target_px = _cents(min(by_side[side]["bid"], fair_lim))
            if target_px < entry_lo - 1e-9 or target_px > entry_hi + 1e-9:
                result["cancel"].append((oid, "цена вне коридора fair_maker"))
                continue
            if abs(target_px - lim_now) >= REQUOTE_STEP - 1e-9:
                result["cancel"].append((oid, "перестановка лимитки по p_fair"))
                continue
            if lim_now > by_side[side]["bid"] + 0.01 + 1e-9:
                result["cancel"].append((oid, "лимитка выше рынка"))
                continue
            if not hedge_reachable(side, lim_now):
                result["cancel"].append((oid, "вход без достижимого хеджа"))
                continue
            if side in kept_by_side:
                result["cancel"].append((oid, "дублирующая лимитка"))
                continue
            kept_by_side[side] = order

        # C) Выставление недостающих мейкер-лимиток у min(bid, p_fair - margin) (до 1 на сторону).
        if bad_ping is None and mins_left <= float(span) + 1e-9:
            for side in ("up", "down"):
                if side in kept_by_side or toxic == side:
                    continue
                fair_lim = _cents(p_fair[side] - fair_margin)
                lim_px = _cents(min(by_side[side]["bid"], fair_lim))
                if lim_px < entry_lo - 1e-9 or lim_px > entry_hi + 1e-9:
                    continue
                if not hedge_reachable(side, lim_px):
                    continue
                stake = entry_stake(equity, cash, lim_px)
                if stake is None or not is_entry_hedgeable(stake, stake / lim_px, lim_px):
                    continue
                result["places"].append({
                    "side": side,
                    "limit_px": lim_px,
                    "shares": stake / lim_px,
                    "stake": stake,
                    "role": "entry",
                })
            if result["places"]:
                result["place"] = result["places"][0]
        return result

    # 2. Есть открытая нога: усреднение запрещено, немедленно снимаем входные ордера и ведём хедж.
    heavy, light, need = _imbalance(state)
    if heavy is None or light is None or need <= 1e-9:
        for order in open_orders:
            result["cancel"].append((order["id"], "шары равны, добор не улучшит замок"))
        return result

    first_ts = state.get("first_add_ts")
    if first_ts is None:
        first_ts = state.get("last_add_ts")
    age = max(0.0, float(now) - float(first_ts)) if (now is not None and first_ts is not None) else 0.0
    _t1, _t2, stop_px = risk_params(fr)

    if allow_stop and _shares(state, light) <= 1e-9 and age >= STOP_GRACE_SEC - 1e-9:
        heavy_bid = by_side[heavy]["bid"]
        if heavy_bid <= stop_px + 1e-9:
            for order in open_orders:
                result["cancel"].append((order["id"], "стоп-продажа односторонней ноги"))
            result["stop_sell"] = {"side": heavy, "price": heavy_bid}
            return result

    eff_pair_max = float(pair_max_override) if pair_max_override is not None else effective_pair_max(fr, age)
    avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0) / _shares(state, heavy)
    cap = _cents(eff_pair_max - avg_heavy)
    if cap < 0.01:
        for order in open_orders:
            result["cancel"].append((order["id"], f"сумма пары выше {_px(eff_pair_max)}"))
        return result

    other_ask = by_side[light]["ask"]
    other_bid = by_side[light]["bid"]

    if other_ask <= cap + 1e-9:
        plan = hedge_plan(cash, state, light, other_ask, pair_max=eff_pair_max, is_limit=False)
        if plan is not None:
            for order in open_orders:
                result["cancel"].append((order["id"], "немедленный хедж по ask"))
            result["take"] = plan
            return result

    target_px = _cents(min(other_bid, cap))
    plan = hedge_plan(cash, state, light, target_px, pair_max=eff_pair_max, is_limit=True) if target_px >= 0.01 else None
    if plan is None:
        for order in open_orders:
            result["cancel"].append((order["id"], "хедж не даёт положительный замок"))
        return result

    kept = []
    for order in open_orders:
        oid = order["id"]
        if order.get("role") != "hedge":
            result["cancel"].append((oid, "первая нога уже есть, усреднение запрещено"))
            continue
        if order["side"] != light:
            result["cancel"].append((oid, "перекос сменил сторону"))
            continue
        if float(order["limit_px"]) > cap + 1e-9:
            result["cancel"].append((oid, f"цена выше порога пары {_px(eff_pair_max)}"))
            continue
        if abs(float(order["shares"]) - plan["shares"]) > max(0.05, 0.05 * plan["shares"]):
            result["cancel"].append((oid, "изменилось число недостающих шаров"))
            continue
        if abs(target_px - float(order["limit_px"])) >= REQUOTE_STEP - 1e-9:
            result["cancel"].append((oid, "перестановка хедж-лимитки"))
            continue
        kept.append(order)

    if len(kept) > 1:
        for extra in kept[1:]:
            result["cancel"].append((extra["id"], "дублирующая хедж-лимитка"))
        kept = kept[:1]

    if not kept:
        item = {
            "side": light,
            "limit_px": target_px,
            "shares": plan["shares"],
            "stake": plan["stake"],
            "role": "hedge",
        }
        result["place"] = item
        result["places"] = [item]
    return result


def explain(
    mins_left: float,
    book_quotes: dict | None,
    cash: float,
    equity: float,
    state: dict,
    open_orders: list[dict] | None = None,
    toxic: str | None = None,
    span: float = 5,
    frame: str = "15m",
    bad_ping: str | None = None,
) -> tuple[str, str]:
    """Фаза и пояснение для карточки окна."""
    del cash, equity
    orders = open_orders or []
    clock = _clock(mins_left)
    up_ask = None if not book_quotes else book_quotes.get("up_ask")
    down_ask = None if not book_quotes else book_quotes.get("down_ask")
    up_bid = None if not book_quotes else book_quotes.get("up_bid")
    down_bid = None if not book_quotes else book_quotes.get("down_bid")
    prices = f"Up {_px(up_bid)}/{_px(up_ask)}, Down {_px(down_bid)}/{_px(down_ask)}."
    filled = _invested(state)

    if frame not in TRADE_FRAMES and filled <= 1e-9:
        return "выключен", f"До конца {clock}. Режим {frame} отключён для торговли; пишем ws_ticks, торгуются BTC 1h/4h/1d. {prices}"
    if state.get("stopped"):
        return "стоп-выход", f"До конца {clock}. Односторонняя нога закрыта по стоп-продаже в bid. {prices}"
    if state.get("skipped"):
        return "пропуск", f"До конца {clock}. Окно без входа. {prices}"
    if up_ask is None or down_ask is None or up_bid is None or down_bid is None:
        return "ждём цену", f"До конца {clock}. Стакан ещё не пришёл. Уже {_usd(filled)} $."
    lock = window_lock(state)
    if lock > 1e-9 and filled > 0:
        return "MERGE / замок", f"До конца {clock}. Замок +{_usd(lock)} $. Виртуальный MERGE, доборы закрыты. {prices}"

    if filled > 0:
        heavy, light, need = _imbalance(state)
        hedge_orders = [o for o in orders if o.get("role") == "hedge"]
        if hedge_orders:
            o = hedge_orders[0]
            return "хедж-лимитка", (
                f"До конца {clock}. Уже {_usd(filled)} $. Лимитка на {o['side']} по {_px(o['limit_px'])} "
                f"({o['shares']:.2f} ш., порог 0,94→0,98). {prices}"
            )
        if heavy and light:
            avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0) / _shares(state, heavy)
            cap = max(0.0, _cents(PAIR_MAX - avg_heavy))
            return "ждём хедж", (
                f"До конца {clock}. Уже {_usd(filled)} $. Нужно {need:.2f} ш. {light} не дороже {_px(cap)}. {prices}"
            )
        return "ждём финал", f"До конца {clock}. Шары равны, вложено {_usd(filled)} $. {prices}"

    if toxic is not None:
        return "импульс BTC", f"До конца {clock}. Резкий импульс BTC: падает {toxic}, вход приостановлен. {prices}"
    if bad_ping is not None:
        return "высокий пинг", f"До конца {clock}. Пауза новых входов из-за задержки: {bad_ping}. {prices}"
    entry_orders = [o for o in orders if o.get("role") == "entry"]
    if entry_orders:
        o = entry_orders[0]
        return "лимитка", f"До конца {clock}. Стоит мейкер-лимитка на {o['side']} по {_px(o['limit_px'])}. {prices}"
    lo, hi, max_el = entry_bounds(frame, span)
    elapsed_sec = max(0.0, (float(span) - float(mins_left)) * 60.0)
    if mins_left < MIN_LEFT or elapsed_sec > max_el + 1e-9:
        return "смотрим", f"До конца {clock}. Время для входа вышло (лимит {int(round(max_el))} с). {prices}"
    if not is_balanced(up_bid, up_ask, down_bid, down_ask, lo, hi):
        return "вне коридора", f"До конца {clock}. Ждём сбалансированный стакан {_px(lo)}–{_px(hi)}. {prices}"
    return "начало", f"До конца {clock}. Вход мейкером в {_px(lo)}–{_px(hi)}, хедж 0,94→0,98, стоп ≤ 0,12. {prices}"


def _market_view(conn: sqlite3.Connection, frame: str, label: str, add_from: int) -> dict:
    del conn
    return {
        "frame": frame,
        "label": label,
        "addFrom": add_from,
        "live": None,
        "ticks": [],
    }


def _compute_split(conn: sqlite3.Connection) -> dict:
    """Разбивка закрытого профита: собранные пары vs односторонние, плюс pair edge vs dir PnL."""
    rows = conn.execute(
        """select start_ts, frame, side, shares, stake, pnl
           from positions
           where status = 'closed'"""
    ).fetchall()
    grouped: dict[tuple[int, str], dict] = {}
    for row in rows:
        key = (int(row["start_ts"]), row["frame"] or "5m")
        bucket = grouped.setdefault(key, {"up_sh": 0.0, "down_sh": 0.0, "up_cost": 0.0, "down_cost": 0.0, "pnl": 0.0})
        side = row["side"]
        if side == "up":
            bucket["up_sh"] += float(row["shares"] or 0)
            bucket["up_cost"] += float(row["stake"] or 0)
        elif side == "down":
            bucket["down_sh"] += float(row["shares"] or 0)
            bucket["down_cost"] += float(row["stake"] or 0)
        bucket["pnl"] += float(row["pnl"] or 0)

    def _agg(items: list[dict]) -> dict:
        paired_n = one_n = 0
        paired_pnl = one_pnl = pair_edge = total_pnl = 0.0
        for item in items:
            u_sh, d_sh = item["up_sh"], item["down_sh"]
            u_cost, d_cost = item["up_cost"], item["down_cost"]
            pnl = item["pnl"]
            total_pnl += pnl
            if u_sh > 1e-9 and d_sh > 1e-9:
                paired_n += 1
                paired_pnl += pnl
                matched = min(u_sh, d_sh)
                pu = u_cost / u_sh
                pd = d_cost / d_sh
                pair_edge += matched * (1.0 - pu - pd)
            else:
                one_n += 1
                one_pnl += pnl
        return {
            "pairedCount": paired_n,
            "pairedPnl": round(paired_pnl, 2),
            "oneSidedCount": one_n,
            "oneSidedPnl": round(one_pnl, 2),
            "pairEdgePnl": round(pair_edge, 2),
            "dirPnl": round(total_pnl - pair_edge, 2),
        }

    overall = _agg(list(grouped.values()))
    by_frame = {}
    for frame, _label, _add in MARKETS:
        by_frame[frame] = _agg([v for (_st, fr), v in grouped.items() if fr == frame])
    overall["byFrame"] = by_frame
    return overall


class MoMoneyBook:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        self._stop_since: dict[tuple[str, int], float] = {}
        self._pending_fok: dict[tuple[str, int], dict] = {}
        key = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key)

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly and self.path.exists():
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=15)
        else:
            conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout=10000")
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("pragma journal_mode=wal")
            conn.execute("pragma synchronous=normal")
            conn.executescript(
                """
                create table if not exists account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
                );
                create table if not exists entries (
                  start_ts integer not null,
                  frame text not null default '5m',
                  kind text not null,
                  reason text not null default '',
                  created_at text not null,
                  primary key (start_ts, frame)
                );
                create table if not exists slots (
                  start_ts integer not null,
                  frame text not null default '5m',
                  slot text not null,
                  price real not null,
                  at_ts integer,
                  side text,
                  primary key (start_ts, frame, slot)
                );
                create table if not exists equity (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  equity real not null
                );
                create table if not exists ping_log (
                  ts real primary key,
                  clob_ms real,
                  bitstamp_ms real,
                  deribit_ms real,
                  kraken_ms real,
                  binance_ms real,
                  spot_ms real
                );
                create table if not exists ticks (
                  id integer primary key autoincrement,
                  start_ts integer not null,
                  end_ts integer not null,
                  observed_at text not null,
                  mins_left real not null,
                  up_ask real,
                  down_ask real,
                  phase text not null,
                  note text not null,
                  slug text not null default '',
                  frame text not null default '5m'
                );
                create table if not exists positions (
                  token_id text primary key,
                  start_ts integer not null,
                  condition_id text not null default '',
                  slug text not null default '',
                  side text not null,
                  role text not null,
                  shares real not null,
                  price real not null,
                  stake real not null,
                  opened_at text not null,
                  status text not null,
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text not null default '',
                  mark real,
                  frame text not null default '5m'
                );
                create table if not exists paper_orders (
                  id integer primary key autoincrement,
                  start_ts integer not null,
                  frame text not null default '5m',
                  side text not null,
                  limit_px real not null,
                  shares real not null,
                  role text not null,
                  placed_at real not null,
                  status text not null default 'open',
                  filled_at real,
                  fill_px real,
                  cancel_reason text not null default ''
                );
                create index if not exists paper_orders_open on paper_orders(status, frame, start_ts);
                create table if not exists ws_windows (
                  frame text not null,
                  start_ts integer not null,
                  price_to_beat real,
                  final_price real,
                  outcome text,
                  updated_at text not null,
                  primary key (frame, start_ts)
                );
                """
                + feeds.tick_sql()
            )
            columns = {row[1] for row in conn.execute("pragma table_info(positions)")}
            if "last_px" not in columns:
                conn.execute("alter table positions add column last_px real")
                conn.execute("update positions set last_px = price")
                mains = conn.execute(
                    """select start_ts, side from positions
                       where role = 'main'
                       group by start_ts
                       having count(*) = 1"""
                ).fetchall()
                for row in mains:
                    slot = conn.execute(
                        "select price from slots where start_ts = ? order by rowid desc limit 1",
                        (row["start_ts"],),
                    ).fetchone()
                    if slot is not None:
                        conn.execute(
                            """update positions set last_px = ?
                               where start_ts = ? and side = ? and role = 'main'""",
                            (float(slot["price"]), row["start_ts"], row["side"]),
                        )
            columns = {row[1] for row in conn.execute("pragma table_info(positions)")}
            if "packet" not in columns:
                conn.execute("alter table positions add column packet real")
            conn.execute(
                """update positions set packet = shares
                   where packet is null and role = 'main' and status = 'open'
                     and shares > 0 and abs(price - ifnull(last_px, price)) < 0.011"""
            )
            self._migrate_frames(conn)
            conn.execute(
                "insert or ignore into account (id, cash, started_at) values (1, ?, ?)",
                (START_CASH, _now()),
            )
            self._seed_equity(conn)

    def _migrate_frames(self, conn: sqlite3.Connection) -> None:
        """Пятиминутка и пятнадцатиминутка могут начаться в одну секунду. Их записи не смешиваются."""
        entry_cols = {row[1] for row in conn.execute("pragma table_info(entries)")}
        if "frame" not in entry_cols:
            conn.execute(
                """create table entries_new (
                     start_ts integer not null,
                     frame text not null default '5m',
                     kind text not null,
                     reason text not null default '',
                     created_at text not null,
                     primary key (start_ts, frame)
                   )"""
            )
            conn.execute(
                """insert into entries_new (start_ts, frame, kind, reason, created_at)
                   select start_ts, '5m', kind, reason, created_at from entries"""
            )
            conn.execute("drop table entries")
            conn.execute("alter table entries_new rename to entries")
        slot_cols = {row[1] for row in conn.execute("pragma table_info(slots)")}
        if "frame" not in slot_cols:
            conn.execute(
                """create table slots_new (
                     start_ts integer not null,
                     frame text not null default '5m',
                     slot text not null,
                     price real not null,
                     primary key (start_ts, frame, slot)
                   )"""
            )
            conn.execute(
                """insert into slots_new (start_ts, frame, slot, price)
                   select start_ts, '5m', slot, price from slots"""
            )
            conn.execute("drop table slots")
            conn.execute("alter table slots_new rename to slots")
        tick_cols = {row[1] for row in conn.execute("pragma table_info(ticks)")}
        if "frame" not in tick_cols:
            conn.execute("alter table ticks add column frame text not null default '5m'")
        pos_cols = {row[1] for row in conn.execute("pragma table_info(positions)")}
        if "frame" not in pos_cols:
            conn.execute("alter table positions add column frame text not null default '5m'")
        if "clob_ping_ms" not in pos_cols:
            conn.execute("alter table positions add column clob_ping_ms real")
        if "spot_ping_ms" not in pos_cols:
            conn.execute("alter table positions add column spot_ping_ms real")
        if "fee" not in pos_cols:
            conn.execute("alter table positions add column fee real not null default 0")
        slot_time = {row[1] for row in conn.execute("pragma table_info(slots)")}
        if "at_ts" not in slot_time:
            conn.execute("alter table slots add column at_ts integer")
        slot_side = {row[1] for row in conn.execute("pragma table_info(slots)")}
        if "side" not in slot_side:
            conn.execute("alter table slots add column side text")

    def _seed_equity(self, conn: sqlite3.Connection) -> None:
        count = conn.execute("select count(*) as n from equity").fetchone()["n"]
        if count:
            return
        started = conn.execute("select started_at from account where id = 1").fetchone()["started_at"]
        conn.execute("insert into equity (observed_at, equity) values (?, ?)", (started, START_CASH))
        running = START_CASH
        closed = conn.execute(
            """select closed_at, pnl from positions
               where status = 'closed' and closed_at is not null
               order by closed_at, token_id"""
        ).fetchall()
        for row in closed:
            running += float(row["pnl"] or 0)
            conn.execute(
                "insert into equity (observed_at, equity) values (?, ?)",
                (row["closed_at"], running),
            )

    def _balances_conn(self, conn: sqlite3.Connection) -> tuple[float, float]:
        cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
        marked = 0.0
        for row in conn.execute("select shares, price, mark from positions where status = 'open'"):
            mark = row["mark"] if row["mark"] is not None else row["price"]
            marked += float(row["shares"]) * float(mark)
        return cash, cash + marked

    def _hedge_reserve_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> float:
        """Кэш, зарезервированный под хедж всех открытых неперекрытых первых ног (чтобы на малом банке хедж не голодал)."""
        rows = conn.execute(
            """select frame, start_ts, side, shares, stake
               from positions
               where status = 'open'"""
        ).fetchall()
        by_win: dict[tuple[str, int], dict[str, dict[str, float]]] = {}
        for row in rows:
            fr = row["frame"] or "5m"
            st_ts = int(row["start_ts"] or 0)
            if exclude_frame is not None and fr == exclude_frame and st_ts == int(exclude_start_ts or 0):
                continue
            bucket = by_win.setdefault(
                (fr, st_ts),
                {"shares": {"up": 0.0, "down": 0.0}, "stake": {"up": 0.0, "down": 0.0}},
            )
            side = row["side"]
            if side in ("up", "down"):
                bucket["shares"][side] += float(row["shares"] or 0.0)
                bucket["stake"][side] += float(row["stake"] or 0.0)
        total = 0.0
        for bucket in by_win.values():
            su = bucket["shares"]["up"]
            sd = bucket["shares"]["down"]
            inv = bucket["stake"]["up"] + bucket["stake"]["down"]
            if min(su, sd) - inv > 1e-9:
                continue  # пара уже собрана в плюс
            diff = abs(su - sd)
            if diff <= 1e-9:
                continue
            heavy = "up" if su > sd else "down"
            sh_h = bucket["shares"][heavy]
            if sh_h <= 1e-9:
                continue
            avg_h = bucket["stake"][heavy] / sh_h
            total += own_hedge_need(diff, avg_h)
        return _cents(total)

    def _window_state_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str = "5m") -> dict:
        state = _empty_state()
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
        slots = conn.execute(
            "select slot, at_ts, side from slots where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchall()
        state["slots"] = {row["slot"] for row in slots}
        stamps = [int(row["at_ts"]) for row in slots if row["at_ts"] is not None]
        state["last_add_ts"] = max(stamps) if stamps else None
        state["first_add_ts"] = min(stamps) if stamps else None
        state["last_ts_by_side"] = {}
        for row in slots:
            if row["side"] and row["at_ts"] is not None:
                prev = state["last_ts_by_side"].get(row["side"])
                if prev is None or int(row["at_ts"]) > prev:
                    state["last_ts_by_side"][row["side"]] = int(row["at_ts"])
        rows = conn.execute(
            """select side, role, stake, shares, price, last_px, packet
               from positions where start_ts = ? and frame = ?""",
            (int(start_ts), frame),
        ).fetchall()
        for row in rows:
            stake = float(row["stake"])
            state["window_stake"] += stake
            state["stake_by_side"][row["side"]] = state["stake_by_side"].get(row["side"], 0.0) + stake
            state["shares_by_side"][row["side"]] = state["shares_by_side"].get(row["side"], 0.0) + float(row["shares"])
            paid = row["last_px"] if row["last_px"] is not None else row["price"]
            state["last_by_side"][row["side"]] = float(paid)
            if row["role"] == "hedge":
                state["hedge"] = True
            elif row["role"] == "main":
                state["main_side"] = row["side"]
                state["main_stake"] += stake
                if row["packet"] is not None and float(row["packet"]) > 0:
                    state["share_packet"] = float(row["packet"])
                elif float(row["shares"]) > 0 and abs(float(row["price"]) - float(paid)) < 0.011:
                    state["share_packet"] = float(row["shares"])
        return state

    def _open_orders_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> list[dict]:
        rows = conn.execute(
            """select * from paper_orders
               where status = 'open' and frame = ? and start_ts = ?
               order by id""",
            (frame, int(start_ts)),
        ).fetchall()
        return [dict(row) for row in rows]

    def _next_slot_name(self, conn: sqlite3.Connection, start_ts: int, frame: str) -> str:
        existing = {
            row["slot"]
            for row in conn.execute(
                "select slot from slots where start_ts = ? and frame = ?",
                (int(start_ts), frame),
            )
        }
        if "early" not in existing:
            return "early"
        n = len(existing) + 1
        while f"add{n}" in existing:
            n += 1
        return f"add{n}"

    def _add_clip_conn(
        self,
        conn: sqlite3.Connection,
        start_ts: int,
        condition_id: str,
        slug: str,
        tokens: dict[str, str],
        legs: list[dict],
        slot: str,
        frame: str = "5m",
        at_ts: int | None = None,
    ) -> dict:
        if conn.execute(
            "select 1 from slots where start_ts = ? and frame = ? and slot = ?",
            (int(start_ts), frame, slot),
        ).fetchone():
            return {"kind": "already"}
        cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
        fr_rate = fee_rate_for_frame(frame)
        leg_fees = [
            calc_taker_fee(float(leg["stake"]), float(leg["price"]), fr_rate) if leg.get("taker") else 0.0
            for leg in legs
        ]
        cost = sum(float(leg["stake"]) for leg in legs) + sum(leg_fees)
        if cash + 1e-9 < cost:
            return {"kind": "wait"}
        slot_price = None
        slot_side = None
        for leg, leg_fee in zip(legs, leg_fees):
            token = tokens[leg["side"]]
            stake = float(leg["stake"])
            price = float(leg["price"])
            if slot_price is None:
                slot_price = price
                slot_side = leg["side"]
            shares = stake / price
            current = conn.execute(
                "select shares, stake, coalesce(fee, 0) as fee from positions where token_id = ? and status = 'open'", (token,)
            ).fetchone()
            conn.execute("update account set cash = cash - ? where id = 1", (stake + leg_fee,))
            if current is None:
                cp = feeds.hub.current_pings()
                conn.execute(
                    """insert into positions (
                         token_id, start_ts, condition_id, slug, side, role, shares, price, stake, fee,
                         opened_at, status, mark, last_px, packet, frame, clob_ping_ms, spot_ping_ms
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?)""",
                    (
                        token, int(start_ts), condition_id, slug, leg["side"], leg["role"],
                        shares, price, stake, leg_fee, _now(), price, price,
                        shares if leg["role"] == "main" else None, frame,
                        cp.get("clob_ms"), cp.get("spot_ms"),
                    ),
                )
            else:
                total_stake = float(current["stake"]) + stake
                total_shares = float(current["shares"]) + shares
                total_fee = float(current["fee"] or 0.0) + leg_fee
                conn.execute(
                    """update positions
                       set shares = ?, stake = ?, fee = ?, price = ?, mark = ?, last_px = ?
                       where token_id = ? and status = 'open'""",
                    (total_shares, total_stake, total_fee, total_stake / total_shares, price, price, token),
                )
        if slot_price is None:
            return {"kind": "wait"}
        stamp = int(at_ts) if at_ts is not None else int(datetime.now(timezone.utc).timestamp())
        conn.execute(
            "insert into slots (start_ts, frame, slot, price, at_ts, side) values (?, ?, ?, ?, ?, ?)",
            (int(start_ts), frame, slot, slot_price, stamp, slot_side),
        )
        parts = conn.execute(
            "select role, side, stake from positions where start_ts = ? and frame = ? order by opened_at",
            (int(start_ts), frame),
        ).fetchall()
        reason = ", ".join(f"{row['role']} {row['side']} {float(row['stake']):.2f} $" for row in parts)
        if conn.execute(
            "select 1 from entries where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchone():
            conn.execute(
                "update entries set kind = 'enter', reason = ? where start_ts = ? and frame = ?",
                (reason, int(start_ts), frame),
            )
        else:
            conn.execute(
                "insert into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'enter', ?, ?)",
                (int(start_ts), frame, reason, _now()),
            )
        return {"kind": "add", "slot": slot}

    def _has_unhedged_peer_conn(self, conn: sqlite3.Connection, frame: str) -> bool:
        """Анти-корреляция BTC 15m <-> ETH 15m: не держать одновременно две неперекрытые 15m ноги."""
        if frame not in CORRELATED_15M:
            return False
        peers = [p for p in CORRELATED_15M if p != frame]
        for peer in peers:
            if conn.execute(
                """select 1 from positions
                   where status = 'open' and frame = ?
                   group by start_ts
                   having count(distinct side) = 1
                   limit 1""",
                (peer,),
            ).fetchone():
                return True
            if conn.execute(
                "select 1 from paper_orders where status = 'open' and frame = ? and role = 'entry' limit 1",
                (peer,),
            ).fetchone():
                return True
        return False

    def _unhedged_window_count_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> int:
        """Число других окон с ровно одной открытой стороной (замок и стоп не считаются)."""
        rows = conn.execute(
            """select frame, start_ts, count(distinct side) as sides
               from positions
               where status = 'open'
               group by frame, start_ts
               having sides = 1"""
        ).fetchall()
        count = 0
        for row in rows:
            if exclude_frame is not None and row["frame"] == exclude_frame and int(row["start_ts"] or 0) == int(exclude_start_ts or 0):
                continue
            count += 1
        return count

    def _stop_sell_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str, side: str, sell_px: float) -> float | None:
        row = conn.execute(
            """select * from positions
               where start_ts = ? and frame = ? and side = ? and status = 'open'
               limit 1""",
            (int(start_ts), frame, side),
        ).fetchone()
        if row is None:
            return None
        entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
        proceeds, sell_fee = taker_sell_net_proceeds(float(row["shares"]), float(sell_px), fee_rate_for_frame(frame))
        pnl = proceeds - float(row["stake"]) - entry_fee
        close_reason = f"стоп-продажа в bid {_px(sell_px)}"
        conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
        conn.execute(
            """update positions
               set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, fee = ?, close_reason = ?, mark = ?
               where token_id = ?""",
            (_now(), sell_px, pnl, entry_fee + sell_fee, close_reason, sell_px, row["token_id"]),
        )
        reason = f"стоп-продажа {side} @{_px(sell_px)} ({pnl:+.2f} $)"
        if conn.execute(
            "select 1 from entries where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchone():
            conn.execute(
                "update entries set kind = 'stopped', reason = ? where start_ts = ? and frame = ?",
                (reason, int(start_ts), frame),
            )
        else:
            conn.execute(
                "insert into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'stopped', ?, ?)",
                (int(start_ts), frame, reason, _now()),
            )
        return pnl

    def _mark_merge_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str, lock: float) -> None:
        parts = conn.execute(
            "select role, side, stake from positions where start_ts = ? and frame = ? order by opened_at",
            (int(start_ts), frame),
        ).fetchall()
        detail = ", ".join(f"{row['role']} {row['side']} {float(row['stake']):.2f} $" for row in parts)
        reason = f"MERGE замок +{_usd(lock)} $ ({detail})" if detail else f"MERGE замок +{_usd(lock)} $"
        if conn.execute(
            "select 1 from entries where start_ts = ? and frame = ?", (int(start_ts), frame)
        ).fetchone():
            conn.execute(
                "update entries set kind = 'merged', reason = ? where start_ts = ? and frame = ?",
                (reason, int(start_ts), frame),
            )
        else:
            conn.execute(
                "insert into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'merged', ?, ?)",
                (int(start_ts), frame, reason, _now()),
            )

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        self._seed_equity(conn)
        _cash, equity = self._balances_conn(conn)
        conn.execute("insert into equity (observed_at, equity) values (?, ?)", (_now(), equity))
        conn.execute(
            """delete from equity
               where id != (select min(id) from equity)
                 and id not in (
                   select id from (select id from equity order by id desc limit 50000)
                 )"""
        )
        cp = feeds.hub.current_pings()
        if any(v is not None for v in cp.values()):
            now_ts = time.time()
            conn.execute(
                """insert or replace into ping_log (
                     ts, clob_ms, bitstamp_ms, deribit_ms, kraken_ms, binance_ms, spot_ms
                   ) values (?, ?, ?, ?, ?, ?, ?)""",
                (
                    now_ts,
                    cp.get("clob_ms"),
                    cp.get("bitstamp_ms"),
                    cp.get("deribit_ms"),
                    cp.get("kraken_ms"),
                    cp.get("binance_ms"),
                    cp.get("spot_ms"),
                ),
            )
            conn.execute("delete from ping_log where ts < ?", (now_ts - 14 * 86400.0,))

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
        ws_tick_row: dict | None = None,
        write_ui_tick: bool = False,
        write_equity: bool = False,
        prune_ws: bool = False,
        bad_ping: str | None = None,
        p_fair_up: float | None = None,
        strategy: str = "maker_v2",
        allow_fok: bool = True,
        depth_spot: float | None = None,
    ) -> dict:
        """Один объединённый SQLite-тик: ws_ticks, FOK-подтверждение, исполнение лимиток, решения мейкера."""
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

        with self._lock, self._connect() as conn:
            # Снять зависшие ордера прошлых окон этого фрейма (только если они есть, чтобы не брать write-lock впустую).
            if conn.execute(
                "select 1 from paper_orders where status = 'open' and frame = ? and start_ts < ? limit 1",
                (frame, int(start_ts)),
            ).fetchone():
                conn.execute(
                    """update paper_orders
                       set status = 'cancelled', cancel_reason = 'окно сменилось'
                       where status = 'open' and frame = ? and start_ts < ?""",
                    (frame, int(start_ts)),
                )
            for old_key in [k for k in self._pending_fok if k[0] == frame and k[1] < int(start_ts)]:
                self._pending_fok.pop(old_key, None)

            if ws_tick_row is not None:
                feeds.insert_tick(conn, start_ts, ws_tick_row)
            if (feeds.RECORD_MAKER_DEPTH and frame in TRADE_FRAMES and depth_spot
                    and book_quotes and book_quotes.get("source") == "ws"):
                feeds.insert_maker_depth(conn, frame, start_ts, time.time(), book_quotes, depth_spot,
                                         (window or {}).get("price_to_beat"))
            if prune_ws:
                feeds.prune_ticks(conn, now)

            state = self._window_state_conn(conn, start_ts, frame)
            open_orders = self._open_orders_conn(conn, start_ts, frame)
            filled_any = False

            # Обновить mark открытых позиций текущего окна прямо из стакана (только если есть открытая позиция).
            if tokens and book_quotes and _invested(state) > 1e-9 and (write_ui_tick or write_equity):
                for side in ("up", "down"):
                    b = _price(book_quotes.get(f"{side}_bid"))
                    a = _price(book_quotes.get(f"{side}_ask"))
                    if b is not None and a is not None:
                        conn.execute(
                            "update positions set mark = ? where token_id = ? and status = 'open'",
                            ((b + a) / 2.0, tokens[side]),
                        )

            frozen = entries_frozen()
            # 0. Честная проверка долетевшего FOK-снайпа (через FOK_CONFIRM_SEC по актуальному ask!).
            if (skip_entry_hour_msk(start_ts) or frozen) and _invested(state) <= 1e-9:
                self._pending_fok.pop(win_key, None)
            pending_req = self._pending_fok.get(win_key)
            if pending_req is not None and now >= float(pending_req["arrive_at"]) - 1e-9:
                self._pending_fok.pop(win_key, None)
                if (
                    tokens
                    and book_quotes
                    and not frozen
                    and _invested(state) <= 1e-9
                    and not state.get("skipped")
                    and not state.get("stopped")
                    and frame in TRADE_FRAMES
                    and not skip_entry_hour_msk(start_ts)
                ):
                    f_side = pending_req["side"]
                    live_ask = _price(book_quotes.get(f"{f_side}_ask"))
                    if live_ask is not None and live_ask <= float(pending_req["limit_px"]) + 1e-9:
                        if self._unhedged_window_count_conn(conn, frame, start_ts) >= MAX_UNHEDGED_WINDOWS:
                            live_ask = None
                    if live_ask is not None and live_ask <= float(pending_req["limit_px"]) + 1e-9:
                        cash_now, eq_now = self._balances_conn(conn)
                        other_res = self._hedge_reserve_conn(conn, frame, start_ts)
                        avail_entry = max(0.0, cash_now - other_res)
                        f_stake = entry_stake(eq_now, avail_entry, live_ask)
                        if f_stake is not None:
                            own_res = own_hedge_need(f_stake / live_ask, live_ask)
                            if avail_entry + 1e-9 < f_stake + own_res:
                                f_stake = None
                        if f_stake is not None:
                            slot = self._next_slot_name(conn, start_ts, frame)
                            added = self._add_clip_conn(
                                conn,
                                start_ts,
                                cond,
                                slug,
                                tokens,
                                [{"side": f_side, "price": live_ask, "stake": f_stake, "role": "main", "taker": True}],
                                slot,
                                frame,
                                at_ts=int(now),
                            )
                            if added.get("kind") == "add":
                                filled_any = True
                                events.append(
                                    f"snipe fok {f_side} @{live_ask:.2f} (pf={pending_req['p_fair']:.2f}, {f_stake:.2f}$)"
                                )

            if filled_any:
                state = self._window_state_conn(conn, start_ts, frame)

            # 1. Проверка консервативного исполнения открытых лимиток.
            if tokens and book_quotes and open_orders:
                for order in open_orders:
                    side = order["side"]
                    b = book_quotes.get(f"{side}_bid")
                    a = book_quotes.get(f"{side}_ask")
                    if frozen and order["role"] == "entry":
                        conn.execute(
                            """update paper_orders set status = 'cancelled', cancel_reason = ?
                               where id = ?""",
                            (FREEZE_ENTRY_REASON, order["id"]),
                        )
                        events.append(f"frozen cancel entry {side}")
                        continue
                    if not order_filled(order, b, a, now):
                        continue
                    fill_px = float(order["limit_px"])
                    # Защита от двойного одностороннего входа в одном тике при двустороннем котировании:
                    if order["role"] == "entry" and _invested(state) > 1e-9:
                        other_s = _other(side)
                        other_sh = _shares(state, other_s)
                        if _shares(state, side) > 1e-9 or other_sh <= 1e-9:
                            conn.execute(
                                """update paper_orders
                                   set status = 'cancelled', cancel_reason = 'первая нога уже открыта'
                                   where id = ?""",
                                (order["id"],),
                            )
                            continue
                        avg_other = float((state.get("stake_by_side") or {}).get(other_s) or 0) / other_sh
                        if avg_other + fill_px > PAIR_MAX + 1e-9:
                            conn.execute(
                                """update paper_orders
                                   set status = 'cancelled', cancel_reason = 'второй вход не даёт пару <= 0,94'
                                   where id = ?""",
                                (order["id"],),
                            )
                            continue
                    stake = round(float(order["shares"]) * fill_px, 2)
                    if stake < MIN_STAKE - 1e-9:
                        stake = MIN_STAKE
                    # Жёсткий резерв кэша под хедж: первая нога не может съесть резерв других окон или собственного хеджа.
                    if order["role"] == "entry" and _invested(state) <= 1e-9:
                        if self._unhedged_window_count_conn(conn, frame, start_ts) >= MAX_UNHEDGED_WINDOWS:
                            conn.execute(
                                """update paper_orders
                                   set status = 'cancelled', cancel_reason = 'анти-корреляция 1h: уже 2 незакрытые ноги'
                                   where id = ?""",
                                (order["id"],),
                            )
                            continue
                        cash_now, _eq_now = self._balances_conn(conn)
                        other_res = self._hedge_reserve_conn(conn, frame, start_ts)
                        own_res = own_hedge_need(stake / fill_px, fill_px)
                        if cash_now - other_res + 1e-9 < stake + own_res:
                            conn.execute(
                                """update paper_orders
                                   set status = 'cancelled', cancel_reason = 'резерв кэша под хедж'
                                   where id = ?""",
                                (order["id"],),
                            )
                            continue
                    slot = self._next_slot_name(conn, start_ts, frame)
                    pos_role = "main" if (order["role"] == "entry" and _invested(state) <= 1e-9) else "hedge"
                    added = self._add_clip_conn(
                        conn,
                        start_ts,
                        cond,
                        slug,
                        tokens,
                        [{"side": side, "price": fill_px, "stake": stake, "role": pos_role}],
                        slot,
                        frame,
                        at_ts=int(now),
                    )
                    if added.get("kind") == "add":
                        conn.execute(
                            """update paper_orders
                               set status = 'filled', filled_at = ?, fill_px = ?
                               where id = ?""",
                            (now, fill_px, order["id"]),
                        )
                        filled_any = True
                        events.append(f"fill {order['role']} {side} @{fill_px:.2f} ({stake:.2f}$)")
                        state = self._window_state_conn(conn, start_ts, frame)
                    else:
                        conn.execute(
                            """update paper_orders
                               set status = 'cancelled', cancel_reason = 'недостаточно свободных средств'
                               where id = ?""",
                            (order["id"],),
                        )

            # Перечитываем состояние после возможных исполнений.
            if filled_any:
                state = self._window_state_conn(conn, start_ts, frame)
                open_orders = self._open_orders_conn(conn, start_ts, frame)

            cash, equity = self._balances_conn(conn)

            # 2. Решения мейкера: отмены, FOK-снайп, немедленный хедж, MERGE, новые лимитки.
            # Для отключённых фреймов (5m, 15m) новые входы запрещены; открытая нога (если осталась) ещё может дохеджиться.
            if frame not in TRADE_FRAMES and _invested(state) <= 1e-9:
                for order in open_orders:
                    conn.execute(
                        """update paper_orders
                           set status = 'cancelled', cancel_reason = 'фрейм отключён (только сбор ws_ticks)'
                           where id = ? and status = 'open'""",
                        (order["id"],),
                    )
                if open_orders:
                    open_orders = []
            elif tokens and book_quotes:
                inv_now = _invested(state)
                other_res = self._hedge_reserve_conn(conn, frame, start_ts) if inv_now <= 1e-9 else 0.0
                avail_for_decision = max(0.0, cash - other_res) if inv_now <= 1e-9 else cash
                if strategy == "fair":
                    actions = next_actions_fair(
                        mins_left, book_quotes, avail_for_decision, equity, state, open_orders,
                        p_fair_up, toxic, span, frame, now, bad_ping, allow_fok=allow_fok,
                        start_ts=start_ts,
                    )
                else:
                    actions = next_actions(
                        mins_left, book_quotes, avail_for_decision, equity, state, open_orders,
                        toxic, span, frame, now, bad_ping,
                    )
                    actions.setdefault("snipe", None)
                    actions["places"] = [actions["place"]] if actions.get("place") is not None else []
                if frame not in TRADE_FRAMES:
                    actions["snipe"] = None
                    actions["places"] = [p for p in actions["places"] if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                if frozen and inv_now <= 1e-9:
                    actions["snipe"] = None
                    actions["places"] = [p for p in actions["places"] if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], FREEZE_ENTRY_REASON))
                # Резерв на собственный хедж новой первой ноги: не ставим и снимаем входные ордера без кэша на полную пару.
                if inv_now <= 1e-9:
                    if actions["snipe"] is not None:
                        sn_c = actions["snipe"]
                        sn_need = float(sn_c["stake"]) + own_hedge_need(float(sn_c["shares"]), float(sn_c["limit_px"]))
                        if avail_for_decision + 1e-9 < sn_need:
                            actions["snipe"] = None
                    kept_places = []
                    for p in actions.get("places") or []:
                        if p.get("role") == "entry":
                            p_need = float(p["stake"]) + own_hedge_need(float(p["shares"]), float(p["limit_px"]))
                            if avail_for_decision + 1e-9 < p_need:
                                continue
                        kept_places.append(p)
                    actions["places"] = kept_places
                    actions["place"] = kept_places[0] if kept_places else None
                    for order in open_orders:
                        if order.get("role") != "entry":
                            continue
                        if any(oid == order["id"] for oid, _ in actions["cancel"]):
                            continue
                        o_stake = max(MIN_STAKE, round(float(order["shares"]) * float(order["limit_px"]), 2))
                        o_need = o_stake + own_hedge_need(o_stake / float(order["limit_px"]), float(order["limit_px"]))
                        if avail_for_decision + 1e-9 < o_need:
                            actions["cancel"].append((order["id"], "резерв кэша под хедж"))
                if _invested(state) <= 1e-9 and self._unhedged_window_count_conn(conn, frame, start_ts) >= MAX_UNHEDGED_WINDOWS:
                    actions["snipe"] = None
                    actions["places"] = [p for p in actions["places"] if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], "анти-корреляция 1h: уже 2 незакрытые ноги"))
                if _invested(state) <= 1e-9 and self._has_unhedged_peer_conn(conn, frame):
                    actions["snipe"] = None
                    actions["places"] = [p for p in actions["places"] if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], "анти-корреляция 15m: открыта нога на парном активе"))
                stop_key = win_key
                if actions["stop_sell"] is not None:
                    since = self._stop_since.setdefault(stop_key, now)
                    if (now - since) < STOP_CONFIRM_SEC - 1e-9:
                        actions["stop_sell"] = None
                        actions["cancel"] = [
                            (oid, r) for oid, r in actions["cancel"]
                            if r != "стоп-продажа односторонней ноги"
                        ]
                    else:
                        self._stop_since.pop(stop_key, None)
                else:
                    self._stop_since.pop(stop_key, None)

                for oid, reason in actions["cancel"]:
                    conn.execute(
                        """update paper_orders
                           set status = 'cancelled', cancel_reason = ?
                           where id = ? and status = 'open'""",
                        (reason, oid),
                    )
                if actions["stop_sell"] is not None:
                    ss = actions["stop_sell"]
                    pnl = self._stop_sell_conn(conn, start_ts, frame, ss["side"], ss["price"])
                    if pnl is not None:
                        filled_any = True
                        events.append(f"stop-sell {ss['side']} @{ss['price']:.2f} ({pnl:+.2f}$)")
                if actions["skip"]:
                    conn.execute(
                        """insert or ignore into entries (start_ts, frame, kind, reason, created_at)
                           values (?, ?, 'skip', ?, ?)""",
                        (int(start_ts), frame, actions["skip"], _now()),
                    )
                    events.append("skip")
                if actions["snipe"] is not None and win_key not in self._pending_fok:
                    sn = actions["snipe"]
                    self._pending_fok[win_key] = {
                        "side": sn["side"],
                        "limit_px": sn["limit_px"],
                        "p_fair": sn["p_fair"],
                        "arrive_at": now + FOK_CONFIRM_SEC,
                    }
                    events.append(f"queue fok {sn['side']} <={sn['limit_px']:.2f} (pf={sn['p_fair']:.2f})")
                if actions["take"] is not None:
                    leg = actions["take"]
                    slot = self._next_slot_name(conn, start_ts, frame)
                    added = self._add_clip_conn(
                        conn,
                        start_ts,
                        cond,
                        slug,
                        tokens,
                        [{"side": leg["side"], "price": leg["price"], "stake": leg["stake"], "role": "hedge", "taker": True}],
                        slot,
                        frame,
                        at_ts=int(now),
                    )
                    if added.get("kind") == "add":
                        filled_any = True
                        events.append(f"taker hedge {leg['side']} @{leg['price']:.2f} ({leg['stake']:.2f}$)")
                        state = self._window_state_conn(conn, start_ts, frame)
                        if window_lock(state) > 1e-9:
                            self._mark_merge_conn(conn, start_ts, frame, window_lock(state))
                            events.append(f"merge +{window_lock(state):.2f}$")
                elif actions["merge"] and not state.get("merged"):
                    self._mark_merge_conn(conn, start_ts, frame, window_lock(state))
                    events.append(f"merge +{window_lock(state):.2f}$")
                for p in actions.get("places") or []:
                    conn.execute(
                        """insert into paper_orders (
                             start_ts, frame, side, limit_px, shares, role, placed_at, status
                           ) values (?, ?, ?, ?, ?, ?, ?, 'open')""",
                        (int(start_ts), frame, p["side"], p["limit_px"], p["shares"], p["role"], now),
                    )
                    events.append(f"place {p['role']} {p['side']} @{p['limit_px']:.2f}")

                if events:
                    state = self._window_state_conn(conn, start_ts, frame)
                    open_orders = self._open_orders_conn(conn, start_ts, frame)
                    cash, equity = self._balances_conn(conn)

            # 3. Запись equity (карточки с графиками окон убраны, таблицу ticks больше не пишем — всё в ws_ticks).
            if write_equity or filled_any:
                self._snapshot_equity_conn(conn)

        return {"events": events, "filled": filled_any}

    def upsert_ws_windows(self, items: list[tuple[str, int, float | None, float | None, str | None]]) -> None:
        """Сохраняет price_to_beat / final_price / outcome для закрытых и активных окон ws_ticks."""
        if not items:
            return
        stamp = _now()
        with self._lock, self._connect() as conn:
            for frame, start_ts, ptb, fp, outcome in items:
                conn.execute(
                    """insert into ws_windows (frame, start_ts, price_to_beat, final_price, outcome, updated_at)
                       values (?, ?, ?, ?, ?, ?)
                       on conflict(frame, start_ts) do update set
                         price_to_beat = coalesce(excluded.price_to_beat, ws_windows.price_to_beat),
                         final_price = coalesce(excluded.final_price, ws_windows.final_price),
                         outcome = coalesce(excluded.outcome, ws_windows.outcome),
                         updated_at = excluded.updated_at""",
                    (frame, int(start_ts), ptb, fp, outcome, stamp),
                )

    def record_ws_batch(self, rows: list[tuple[int, dict]], prune_now: float | None = None) -> None:
        """Пакетная запись фоновых ws_ticks за одну SQLite-транзакцию (без ордеров и UI-тиков)."""
        if not rows and prune_now is None:
            return
        with self._lock, self._connect() as conn:
            for start_ts, row in rows:
                feeds.insert_tick(conn, start_ts, row)
            if prune_now is not None:
                feeds.prune_ticks(conn, prune_now)

    def snapshot_equity(self) -> None:
        with self._lock, self._connect() as conn:
            self._snapshot_equity_conn(conn)

    def balances(self) -> tuple[float, float]:
        with self._lock, self._connect(readonly=True) as conn:
            return self._balances_conn(conn)

    def cash(self) -> float:
        return self.balances()[0]

    def entry(self, start_ts: int):
        with self._lock, self._connect(readonly=True) as conn:
            return conn.execute("select kind, reason from entries where start_ts = ?", (int(start_ts),)).fetchone()

    def observe(self, start_ts: int, end_ts: int, mins_left: float, up_ask, down_ask, phase: str, note: str, slug: str, frame: str = "5m") -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """insert into ticks (
                     start_ts, end_ts, observed_at, mins_left, up_ask, down_ask, phase, note, slug, frame
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (int(start_ts), int(end_ts), _now(), float(mins_left), up_ask, down_ask, phase, note, slug, frame),
            )
            conn.execute(
                "delete from ticks where frame = ? and start_ts < ?",
                (frame, int(start_ts)),
            )

    def window_state(self, start_ts: int, frame: str = "5m") -> dict:
        with self._lock, self._connect(readonly=True) as conn:
            return self._window_state_conn(conn, start_ts, frame)

    def open_orders(self, start_ts: int | None = None, frame: str | None = None) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            if start_ts is not None and frame is not None:
                return self._open_orders_conn(conn, start_ts, frame)
            rows = conn.execute(
                "select * from paper_orders where status = 'open' order by frame, placed_at desc"
            ).fetchall()
            return [dict(row) for row in rows]

    def add_clip(self, start_ts: int, condition_id: str, slug: str, tokens: dict[str, str], legs: list[dict], slot: str, frame: str = "5m") -> dict:
        with self._lock, self._connect() as conn:
            return self._add_clip_conn(conn, start_ts, condition_id, slug, tokens, legs, slot, frame)

    def note(self, start_ts: int, kind: str, reason: str, frame: str = "5m") -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "insert or ignore into entries (start_ts, frame, kind, reason, created_at) values (?, ?, ?, ?, ?)",
                (int(start_ts), frame, kind, reason, _now()),
            )

    def open_positions(self) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            rows = conn.execute(
                "select * from positions where status = 'open' order by opened_at"
            ).fetchall()
        return [dict(row) for row in rows]

    def mark(self, mids: dict[str, float]) -> None:
        if not mids:
            return
        with self._lock, self._connect() as conn:
            for token, mid in mids.items():
                price = _price(mid)
                if price is None:
                    continue
                conn.execute(
                    "update positions set mark = ? where token_id = ? and status = 'open'",
                    (price, token),
                )

    def settle(self, token_id: str, winning_token: str) -> bool:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select * from positions where token_id = ? and status = 'open'", (token_id,)
            ).fetchone()
            if row is None or not winning_token:
                return False
            won = winning_token == token_id
            close_price = 1.0 if won else 0.0
            proceeds = float(row["shares"]) * close_price
            entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
            pnl = proceeds - float(row["stake"]) - entry_fee
            reason = "окно закрылось в нашу сторону" if won else "окно закрылось против нас"
            conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update positions
                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                   where token_id = ?""",
                (_now(), close_price, pnl, reason, close_price, token_id),
            )
            return True

    def settle_batch(self, items: list[tuple[str, str]]) -> int:
        if not items:
            return 0
        count = 0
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
                entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
                pnl = proceeds - float(row["stake"]) - entry_fee
                reason = "окно закрылось в нашу сторону" if won else "окно закрылось против нас"
                conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
                conn.execute(
                    """update positions
                       set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                       where token_id = ?""",
                    (_now(), close_price, pnl, reason, close_price, token_id),
                )
                count += 1
            if count:
                self._snapshot_equity_conn(conn)
        return count

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
            hedge_reserve = self._hedge_reserve_conn(conn)
            fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from positions").fetchone()[0] or 0.0)
            opened = conn.execute("select * from positions where status = 'open' order by opened_at").fetchall()
            closed = conn.execute(
                "select * from positions where status = 'closed' order by closed_at desc limit 30"
            ).fetchall()
            recent = conn.execute(
                "select * from entries order by start_ts desc limit 20"
            ).fetchall()
            started = conn.execute("select started_at from account where id = 1").fetchone()["started_at"]
            history = conn.execute(
                """select start_ts, frame, max(closed_at) as closed_at,
                          sum(pnl) as pnl, count(distinct side) as sides
                   from positions
                   where status = 'closed' and closed_at is not null
                   group by start_ts, frame
                   order by max(closed_at)"""
            ).fetchall()
            eq_rows = conn.execute(
                "select observed_at, equity from equity order by id"
            ).fetchall()
            windows = [_market_view(conn, frame, label, add_from) for frame, label, add_from in MARKETS]
            closed_pnl = {
                row["frame"] or "5m": float(row["pnl"] or 0)
                for row in conn.execute(
                    "select frame, sum(pnl) as pnl from positions where status = 'closed' group by frame"
                )
            }
            open_orders = [
                dict(row)
                for row in conn.execute(
                    "select * from paper_orders where status = 'open' order by frame, placed_at desc"
                ).fetchall()
            ]
            split = _compute_split(conn)
            cache_key = str(self.path.resolve())
            cached_ws = _WS_STATS_CACHE.get(cache_key)
            now_m = time.time()
            if cached_ws is not None and (now_m - cached_ws[0]) < 60.0:
                ws_by_frame, ws_ticks_count = cached_ws[1], cached_ws[2]
            else:
                ws_by_frame = {
                    row["frame"]: {
                        "rows": int(row["n"]),
                        "windows": int(row["w"]),
                        "last_ts": round(float(row["last_ts"] or 0), 1),
                    }
                    for row in conn.execute(
                        "select frame, count(*) as n, count(distinct start_ts) as w, max(ts) as last_ts from ws_ticks group by frame"
                    )
                }
                ws_ticks_count = sum(item["rows"] for item in ws_by_frame.values())
                _WS_STATS_CACHE[cache_key] = (now_m, ws_by_frame, ws_ticks_count)
            # count(*) по ws_ticks держится в кэше 60 с, а точка 5m зелёная только при last_ts ≤ 10 с.
            for frame, ts in feeds.live_tick_ts().items():
                item = ws_by_frame.get(frame)
                if item is not None and ts > float(item.get("last_ts") or 0):
                    item["last_ts"] = round(float(ts), 1)

        equity = cash
        open_rows = []
        for row in opened:
            item = dict(row)
            mark = item["mark"] if item["mark"] is not None else item["price"]
            value = float(item["shares"]) * float(mark)
            pos_fee = float(item.get("fee") or 0.0)
            item["value"] = round(value, 4)
            item["pnl"] = round(value - float(item["stake"]) - pos_fee, 4)
            equity += value
            open_rows.append(item)
        floating = {}
        for item in open_rows:
            frame = item.get("frame") or "5m"
            floating[frame] = floating.get(frame, 0.0) + float(item["pnl"])
        for window in windows:
            frame = window["frame"]
            settled_sum = closed_pnl.get(frame, 0.0)
            marked = floating.get(frame, 0.0)
            window["closedPnl"] = round(settled_sum, 2)
            window["openPnl"] = round(marked, 2)
            window["pnl"] = round(window["closedPnl"] + window["openPnl"], 2)
            window["orders"] = [o for o in open_orders if o.get("frame") == frame]
        if eq_rows:
            if len(eq_rows) > 2000:
                head = eq_rows[:-1000]
                tail = eq_rows[-1000:]
                step = max(1, len(head) // 1000)
                sampled = [head[0]] + head[1::step] + tail
            else:
                sampled = eq_rows
            curve = [{"observed_at": row["observed_at"], "equity": round(float(row["equity"]), 4)} for row in sampled]
        else:
            curve = [{"observed_at": started, "equity": START_CASH}]
        now_iso = _now()
        if not curve or curve[-1]["observed_at"] != now_iso or abs(curve[-1]["equity"] - equity) > 1e-4:
            curve.append({"observed_at": now_iso, "equity": round(equity, 4)})
        markers = [
            {
                "observed_at": row["closed_at"],
                "frame": row["frame"] or "15m",
                "pnl": round(float(row["pnl"] or 0), 2),
                "paired": int(row["sides"] or 0) >= 2,
            }
            for row in history
        ]
        return {
            "cash": round(cash, 4),
            "feesPaid": round(fees_paid, 4),
            "hedgeReserve": round(hedge_reserve, 2),
            "freeCash": round(max(0.0, cash - hedge_reserve), 4),
            "equity": round(equity, 4),
            "start": START_CASH,
            "perf": compute_perf(START_CASH, equity - START_CASH, started),
            "mainStake": _cents(max(MIN_STAKE, 2.0 * equity / 100.0, MIN_SHARES * 0.50)),
            "hedgeStake": MIN_STAKE,
            "open": open_rows,
            "closed": [dict(row) for row in closed],
            "recent": [dict(row) for row in recent],
            "windows": windows,
            "live": windows[0]["live"],
            "ticks": windows[0]["ticks"],
            "curve": curve,
            "markers": markers,
            "orders": open_orders,
            "feeds": feeds.hub.status(),
            "strategy": "fair_maker",
            "fair": dict(_LIVE_FAIR),
            "split": split,
            "pingAnalysis": self._ping_analysis_conn(conn),
            "wsTicks": ws_ticks_count,
            "wsByFrame": ws_by_frame,
            "entriesFrozen": entries_frozen(),
        }

    def _ping_analysis_conn(self, conn: sqlite3.Connection) -> dict:
        """Сопоставление закрытых окон с пингом CLOB при входе + суточная сводка ping_log."""
        now_ts = time.time()
        day_ago = now_ts - 86400.0
        has_table = conn.execute(
            "select 1 from sqlite_master where type='table' and name='ping_log'"
        ).fetchone()
        log_count = 0
        clob_24h = None
        spot_24h = None
        if has_table:
            log_count = int(conn.execute("select count(*) from ping_log").fetchone()[0])
            rows_24 = conn.execute(
                "select clob_ms, spot_ms from ping_log where ts >= ?", (day_ago,)
            ).fetchall()

            def _stats(vals: list[float]) -> dict | None:
                if not vals:
                    return None
                arr = sorted(vals)
                n = len(arr)
                return {
                    "min": round(arr[0], 1),
                    "p50": round(arr[n // 2], 1),
                    "p95": round(arr[min(n - 1, int(n * 0.95))], 1),
                    "max": round(arr[-1], 1),
                    "n": n,
                }

            clob_24h = _stats([float(r["clob_ms"]) for r in rows_24 if r["clob_ms"] is not None])
            spot_24h = _stats([float(r["spot_ms"]) for r in rows_24 if r["spot_ms"] is not None])

        pos_cols = {r[1] for r in conn.execute("pragma table_info(positions)")}
        has_ping_cols = "clob_ping_ms" in pos_cols
        sel_ping = "min(clob_ping_ms) as clob_ms, min(spot_ping_ms) as spot_ms" if has_ping_cols else "null as clob_ms, null as spot_ms"
        win_rows = conn.execute(
            f"""select frame, start_ts,
                       count(distinct side) as sides,
                       sum(stake) as stake,
                       sum(ifnull(pnl, 0)) as pnl,
                       {sel_ping}
                from positions
                where status = 'closed'
                group by frame, start_ts"""
        ).fetchall()

        bucket_defs = (
            ("< 80 мс", lambda v: v is not None and v < 80.0),
            ("80–150 мс", lambda v: v is not None and 80.0 <= v < 150.0),
            ("150–250 мс", lambda v: v is not None and 150.0 <= v <= 250.0),
            ("> 250 мс", lambda v: v is not None and v > 250.0),
            ("без пинга (архив)", lambda v: v is None),
        )
        buckets = []
        for label, pred in bucket_defs:
            matched = [r for r in win_rows if pred(r["clob_ms"])]
            if not matched and label.startswith("без пинга"):
                continue
            n = len(matched)
            paired = sum(1 for r in matched if int(r["sides"] or 0) >= 2)
            one_sided = n - paired
            stake = sum(float(r["stake"] or 0.0) for r in matched)
            pnl = sum(float(r["pnl"] or 0.0) for r in matched)
            roi = (pnl / stake * 100.0) if stake > 1e-9 else None
            buckets.append({
                "label": label,
                "n": n,
                "paired": paired,
                "oneSided": one_sided,
                "stake": round(stake, 2),
                "pnl": round(pnl, 2),
                "roi": None if roi is None else round(roi, 2),
            })
        return {
            "logCount": log_count,
            "clob24h": clob_24h,
            "spot24h": spot_24h,
            "buckets": buckets,
        }


class _LoopState:
    def __init__(self) -> None:
        self.events: dict[tuple[str, int], dict] = {}
        self.event_try: dict[tuple[str, int], float] = {}
        self.ui_tick_at: dict[str, float] = {}
        self.equity_at: float = 0.0
        self.prune_at: float = 0.0
        self.resolve_at: dict[str, float] = {}
        self.rest_quote_at: dict[str, float] = {}
        self.rest_quote_cache: dict[str, dict] = {}
        self.mid_at: float = 0.0
        self.ws_tick_mem: dict = {}
        self.iv = ImpliedVolTracker()
        self.open_frames_at: float = 0.0
        self.open_frames: set[str] = set()
        self.seen_ptb: set[tuple[str, int]] = set()
        self.prev_starts: dict[str, int] = {}
        self.pending_ws_outcomes: dict[tuple[str, int], tuple[object, float]] = {}
        self.ws_outcome_at: float = 0.0


async def _load_window(client, runtime: _LoopState, tf, start: int, now: float) -> dict | None:
    key = (tf.key, start)
    cached = runtime.events.get(key)
    if cached is not None:
        if cached.get("price_to_beat") is not None or (now - runtime.event_try.get(key, 0.0) < 5.0):
            return cached
    elif now - runtime.event_try.get(key, 0.0) < 3.0:
        return None
    runtime.event_try[key] = now
    try:
        window = await client.event(start, tf)
    except Exception:
        log.info("демо mo-money: окно %s не прочитано", tf.key)
        return cached
    if window and window.get("up_token") and window.get("down_token"):
        runtime.events[key] = window
        # Не раздувать кэш старых окон (хватает на все 17 активных рынков с запасом).
        if len(runtime.events) > 64:
            for old in sorted(runtime.events, key=lambda item: item[1])[:-32]:
                runtime.events.pop(old, None)
        return window
    return cached


async def _settle_expired(client, book: MoMoneyBook, runtime: _LoopState, now: float) -> None:
    opens = await asyncio.to_thread(book.open_positions)
    runtime.open_frames = {p.get("frame") for p in opens if p.get("frame")}
    runtime.open_frames_at = now
    if not opens:
        return

    # 1. Сначала маркаем открытые позиции, которых нет в текущем WS-стакане, не чаще раза в 10 с.
    if now - runtime.mid_at >= 10.0:
        runtime.mid_at = now
        missing = [
            row["token_id"]
            for row in opens
            if feeds.hub.clob_quote(row["token_id"], now) is None
        ]
        if missing:
            try:
                mids = await client.midpoints(missing)
                if mids:
                    await asyncio.to_thread(book.mark, mids)
            except Exception:
                log.info("демо mo-money: midpoint недоступен")

    # 2. Резолвим ТОЛЬКО те позиции, у которых уже наступил end_ts (now >= start_ts + span).
    expired_by_cond: dict[str, list[dict]] = {}
    for row in opens:
        condition = row.get("condition_id") or ""
        if not condition:
            continue
        span_sec = _frame_span(row.get("frame") or "5m")
        end_ts = int(row["start_ts"]) + span_sec
        if now < end_ts:
            continue
        if now - runtime.resolve_at.get(condition, 0.0) < RESOLVE_INTERVAL:
            continue
        expired_by_cond.setdefault(condition, []).append(row)

    to_settle: list[tuple[str, str]] = []
    for condition, rows in expired_by_cond.items():
        runtime.resolve_at[condition] = now
        try:
            winner = await client.resolved_token(condition)
        except Exception:
            continue
        if not winner:
            continue
        for item in rows:
            to_settle.append((item["token_id"], winner))
    if to_settle:
        settled_n = await asyncio.to_thread(book.settle_batch, to_settle)
        if settled_n:
            log.info("демо mo-money: закрыто %d позиций после end_ts", settled_n)


async def _quotes_for(client, runtime: _LoopState, frame: str, window: dict | None, now: float) -> dict | None:
    if not window or not window.get("up_token") or not window.get("down_token"):
        return None
    up_tok = window["up_token"]
    dn_tok = window["down_token"]
    uq = feeds.hub.clob_quote(up_tok, now)
    dq = feeds.hub.clob_quote(dn_tok, now)
    if uq is not None and dq is not None:
        return {
            "up_bid": uq["bid"],
            "up_ask": uq["ask"],
            "down_bid": dq["bid"],
            "down_ask": dq["ask"],
            "up_at": uq.get("quote_at"), "down_at": dq.get("quote_at"),
            "up_bid_size": uq.get("bid_size"), "up_ask_size": uq.get("ask_size"),
            "down_bid_size": dq.get("bid_size"), "down_ask_size": dq.get("ask_size"),
            "source": "ws",
        }
    # Fallback на REST только если WS-снимок старше 3 с и не чаще раза в 3 с.
    if now - runtime.rest_quote_at.get(frame, 0.0) >= REST_FALLBACK_INTERVAL:
        runtime.rest_quote_at[frame] = now
        try:
            quotes = await client.quotes([up_tok, dn_tok])
            ub = (quotes.get(up_tok) or {}).get("bid")
            ua = (quotes.get(up_tok) or {}).get("ask")
            db = (quotes.get(dn_tok) or {}).get("bid")
            da = (quotes.get(dn_tok) or {}).get("ask")
            if None not in (ub, ua, db, da):
                runtime.rest_quote_cache[frame] = {
                    "up_bid": ub,
                    "up_ask": ua,
                    "down_bid": db,
                    "down_ask": da,
                    "source": "rest",
                    "at": now,
                }
        except Exception:
            log.info("демо mo-money: REST-котировка %s недоступна", frame)
    cached = runtime.rest_quote_cache.get(frame)
    if cached and now - cached.get("at", 0.0) <= 6.0:
        return cached
    return None


def _frame_coin(frame: str) -> str:
    text = str(frame or "")
    for coin in ("eth", "sol", "xrp"):
        if text.startswith(f"{coin}-"):
            return coin
    return "btc"


async def _poll_ws_outcome(client, book: MoMoneyBook, runtime: _LoopState, now: float) -> None:
    """Фоново дописывает price_to_beat / final_price / outcome завершившихся окон в ws_windows (не блокируя торги)."""
    if not runtime.pending_ws_outcomes or (now - runtime.ws_outcome_at) < 5.0:
        return
    runtime.ws_outcome_at = now
    ready = [(k, v) for k, v in runtime.pending_ws_outcomes.items() if now >= v[1]]
    if not ready:
        return
    (frame, st), (tf, _due) = ready[0]
    try:
        ev = await client.event(st, tf)
    except Exception:
        ev = None
    if ev and ev.get("outcome") in ("up", "down"):
        await asyncio.to_thread(
            book.upsert_ws_windows,
            [(frame, st, ev.get("price_to_beat"), ev.get("final_price"), ev.get("outcome"))],
        )
        runtime.pending_ws_outcomes.pop((frame, st), None)
    else:
        # Повторим позже; старше 30 мин после конца окна — отбрасываем, чтобы очередь не росла.
        if now - (st + tf.window) > 1800.0:
            runtime.pending_ws_outcomes.pop((frame, st), None)
        else:
            runtime.pending_ws_outcomes[(frame, st)] = (tf, now + 30.0)


async def run_loop(client) -> None:
    """Реактивный цикл fair_maker на WS-потоках Bitstamp/Deribit/Kraken/Binance и двух сокетах CLOB. Живые ордера не ставит."""
    from app.assets import ASSETS, frame_for
    from app.timeframes import TF_15M, TF_1D, TF_1H, TF_4H, TF_5M

    book = MoMoneyBook()
    feeds.hub.start()
    runtime = _LoopState()
    alt_frames = []
    for asset_key in ("eth", "sol", "xrp"):
        asset = next((a for a in ASSETS if a.key == asset_key), None)
        if asset is None:
            continue
        for span_key in ("15m", "1h", "4h", "1d"):
            if span_key in asset.frames:
                alt_frames.append(frame_for(asset, span_key))
    # Основные рынки (торги + карточки UI) + фоновые рынки (только пакетная запись ws_ticks).
    frames = (TF_15M, TF_1H, TF_4H, TF_1D, TF_5M, *alt_frames)
    log.info(
        "демо mo-money: fair_maker на бумажных %.0f $ (торги: %s; ws_ticks: %d рынков; 2 CLOB сокета), живые ордера не ставятся",
        START_CASH, ", ".join(TRADE_FRAMES), len(frames),
    )

    while True:
        try:
            await asyncio.wait_for(feeds.hub.wake.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass
        feeds.hub.wake.clear()
        await asyncio.sleep(0.05)

        now = time.time()
        if now - runtime.open_frames_at >= 2.0:
            try:
                await _settle_expired(client, book, runtime, now)
            except Exception:
                log.warning("демо mo-money: проверка закрытых окон не удалась", exc_info=True)

        # Загружаем метаданные текущих окон и разделяем подписку CLOB WS на торговый и фоновый сокеты!
        active_windows = {}
        wanted_trade: list[str] = []
        wanted_bg: list[str] = []
        ws_win_updates: list[tuple[str, int, float | None, float | None, str | None]] = []
        for tf in frames:
            start = tf.window_start(now)
            prev_st = runtime.prev_starts.get(tf.key)
            if prev_st is not None and prev_st < start:
                runtime.pending_ws_outcomes[(tf.key, prev_st)] = (tf, now + 15.0)
            runtime.prev_starts[tf.key] = start

            win = await _load_window(client, runtime, tf, start, now)
            active_windows[tf.key] = (start, start + tf.window, win)
            if win and win.get("up_token") and win.get("down_token"):
                toks = [win["up_token"], win["down_token"]]
                if tf.key in TRADE_FRAMES or tf.key in runtime.open_frames:
                    wanted_trade.extend(toks)
                else:
                    wanted_bg.extend(toks)
                if win.get("price_to_beat") is not None and (tf.key, start) not in runtime.seen_ptb:
                    runtime.seen_ptb.add((tf.key, start))
                    ws_win_updates.append((tf.key, start, float(win["price_to_beat"]), None, None))
                    if len(runtime.seen_ptb) > 256:
                        runtime.seen_ptb.clear()
        if wanted_trade:
            feeds.hub.clob.want(wanted_trade)
        if wanted_bg:
            feeds.hub.clob_bg.want(wanted_bg)
        if ws_win_updates:
            try:
                await asyncio.to_thread(book.upsert_ws_windows, ws_win_updates)
            except Exception:
                log.info("демо mo-money: запись ws_windows не удалась")

        write_equity = (now - runtime.equity_at) >= EQUITY_INTERVAL
        prune_ws = (now - runtime.prune_at) >= PRUNE_INTERVAL
        if write_equity:
            runtime.equity_at = now
        if prune_ws:
            runtime.prune_at = now

        open_frames = runtime.open_frames
        bg_ws_rows: list[tuple[int, dict]] = []
        for tf in frames:
            try:
                start, end, win = active_windows[tf.key]
                coin = _frame_coin(tf.key)
                spot_mid = feeds.hub.spot_mid(coin)
                is_active = tf.key in TRADE_FRAMES or tf.key in open_frames
                if not is_active:
                    # Чистый фоновый рынок (5m, 15m, альты): берём только фоновый WS-стакан, без REST-спама!
                    if not win:
                        continue
                    uq = feeds.hub.clob_quote(win["up_token"], now)
                    dq = feeds.hub.clob_quote(win["down_token"], now)
                    if uq is None or dq is None:
                        continue
                    ws_row = feeds.consider_tick(
                        runtime.ws_tick_mem,
                        tf.key,
                        now,
                        uq["bid"],
                        uq["ask"],
                        dq["bid"],
                        dq["ask"],
                        spot_mid,
                    )
                    if ws_row is not None:
                        bg_ws_rows.append((start, ws_row))
                    continue

                quotes = await _quotes_for(client, runtime, tf.key, win, now)
                toxic = feeds.hub.toxic(coin)
                bad_ping = feeds.hub.bad_ping_reason()
                ws_row = None
                p_fair_up = None
                iv_warm = runtime.iv.is_warm(coin)
                if quotes is not None:
                    ws_row = feeds.consider_tick(
                        runtime.ws_tick_mem,
                        tf.key,
                        now,
                        quotes["up_bid"],
                        quotes["up_ask"],
                        quotes["down_bid"],
                        quotes["down_ask"],
                        spot_mid,
                    )
                    strike = (win or {}).get("price_to_beat")
                    sec_left = end - now
                    if strike is not None and float(strike) > 0 and spot_mid is not None and spot_mid > 0 and sec_left > 0:
                        up_mid = 0.5 * (quotes["up_bid"] + quotes["up_ask"])
                        raw_sig = feeds.hub.sigma_1s(coin)
                        # На холодном старте при перекошенном стакане ждём ~10 с прогрева ImpliedVolTracker,
                        # чтобы некалиброванная σ₁с не стреляла ложным FOK в аутсайдера.
                        can_price = iv_warm or (raw_sig is not None and abs(up_mid - 0.5) < 0.07)
                        if can_price:
                            sig = runtime.iv.sigma_for(coin, raw_sig, spot_mid)
                            p_fair_up = fair_prob_up(
                                spot_mid, float(strike), sig, sec_left,
                                min_sigma=max(1e-6, spot_mid * 5e-6),
                            )
                            _LIVE_FAIR[tf.key] = {
                                "p_up": round(p_fair_up, 4),
                                "strike": round(float(strike), 4),
                                "spot": round(float(spot_mid), 4),
                                "sigma": round(sig, 5),
                                "ivWarm": iv_warm,
                                "at": round(now, 1),
                            }
                        # Каузальное обновление IV строго ПОСЛЕ расчёта p_fair текущего тика!
                        runtime.iv.observe(coin, now, spot_mid, float(strike), up_mid, sec_left)
                ui_gap = 30.0 if tf.key.endswith(("4h", "1d")) else (10.0 if tf.key.endswith("1h") else UI_TICK_INTERVAL)
                write_ui = (now - runtime.ui_tick_at.get(tf.key, 0.0)) >= ui_gap
                if write_ui:
                    runtime.ui_tick_at[tf.key] = now
                res = await asyncio.to_thread(
                    book.apply_tick,
                    start,
                    end,
                    tf.key,
                    tf.window / 60.0,
                    now,
                    win,
                    quotes,
                    toxic,
                    ws_row,
                    write_ui,
                    write_equity,
                    prune_ws,
                    bad_ping,
                    p_fair_up,
                    "fair",
                    iv_warm,
                    depth_spot=spot_mid,
                )
                prune_ws = False
                write_equity = False
                if res.get("filled"):
                    runtime.open_frames_at = 0.0
                if res.get("events"):
                    log.info("демо mo-money %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("демо mo-money: шаг %s не удался", tf.key, exc_info=True)

        if bg_ws_rows or prune_ws:
            try:
                await asyncio.to_thread(book.record_ws_batch, bg_ws_rows, now if prune_ws else None)
            except Exception:
                log.warning("демо mo-money: пакетная запись фоновых ws_ticks не удалась", exc_info=True)

        try:
            await _poll_ws_outcome(client, book, runtime, now)
        except Exception:
            log.info("демо mo-money: проверка исхода фонового окна не удалась")


def _self_check() -> None:
    import tempfile

    # 1. Парсеры потоков и фильтр токсичного потока (Bitstamp + Deribit + Binance).
    assert abs(feeds.parse_binance('{"b":"100000.0","a":"100002.0"}') - 100001.0) < 1e-9
    assert feeds.parse_binance_tick('{"stream":"ethusdt@bookTicker","data":{"s":"ETHUSDT","b":"2400.0","a":"2402.0"}}') == ("eth", 2401.0)
    assert feeds.parse_binance_tick('{"stream":"btcusdt@bookTicker","data":{"s":"BTCUSDT","b":"50000.0","a":"50002.0"}}') == ("btc", 50001.0)
    assert feeds.parse_deribit_tick('{"method":"subscription","params":{"channel":"quote.BTC-PERPETUAL","data":{"best_bid_price":48000.0,"best_ask_price":48001.0}}}') == ("btc", 48000.5)
    assert feeds.parse_deribit_tick('{"method":"subscription","params":{"channel":"quote.ETH-PERPETUAL","data":{"best_bid_price":1450.0,"best_ask_price":1451.0}}}') == ("eth", 1450.5)
    assert feeds.parse_bitstamp_tick('{"event":"data","channel":"order_book_btcusd","data":{"bids":[["48000.0","1"]],"asks":[["48002.0","1"]]}}') == ("btc", 48001.0)
    assert feeds.parse_bitstamp_tick('{"event":"trade","channel":"live_trades_btcusd","data":{"price":48100.5}}') == ("btc", 48100.5)
    assert feeds.parse_bitstamp_tick('{"event":"trade","channel":"live_trades_ethusd","data":{"price":1465.25}}') == ("eth", 1465.25)
    assert feeds.parse_bitstamp_tick('{"event":"trade","channel":"live_trades_solusd","data":{"price":59.21}}') == ("sol", 59.21)
    assert feeds.parse_bitstamp_tick('{"event":"trade","channel":"live_trades_xrpusd","data":{"price":1.42}}') == ("xrp", 1.42)
    assert _frame_coin("sol-4h") == "sol" and _frame_coin("xrp-1d") == "xrp" and _frame_coin("1h") == "btc"
    assert feeds.parse_bitstamp_tick('{"event":"data","channel":"order_book_ethusd","data":{"bids":[["1450.0","1"]],"asks":[["1452.0","1"]]}}') == ("eth", 1451.0)
    assert risk_params("1h") == (300.0, 300.0, 0.12) and risk_params("eth-15m") == (90.0, 90.0, 0.12)
    assert risk_params("4h") == (900.0, 900.0, 0.12) and risk_params("1d") == (3600.0, 3600.0, 0.12)
    assert effective_pair_max("5m", 0) == 0.94 and effective_pair_max("5m", 35) == 0.98
    assert effective_pair_max("15m", 0) == 0.94 and effective_pair_max("15m", 95) == 0.98
    parsed_book = feeds.parse_clob(
        '[{"event_type":"book","asset_id":"U1","bids":[{"price":"0.47","size":"10"}],"asks":[{"price":"0.48","size":"10"}],"last_trade_price":"0.48"}]'
    )
    assert len(parsed_book) == 1 and parsed_book[0]["bid"] == 0.47 and parsed_book[0]["ask"] == 0.48
    parsed_chg = feeds.parse_clob(
        '{"event_type":"price_change","price_changes":[{"asset_id":"U1","best_bid":"0.46","best_ask":"0.47","price":"0.46"}]}'
    )
    assert len(parsed_chg) == 1 and parsed_chg[0]["bid"] == 0.46 and parsed_chg[0]["ask"] == 0.47
    assert feeds.toxic_side(20.0, 5.0) == "down"   # BTC резко вверх -> падает Down
    assert feeds.toxic_side(-20.0, 5.0) == "up"    # BTC резко вниз -> падает Up
    assert feeds.toxic_side(5.0, 5.0) is None      # спокойный рынок

    # 2. Строгое исполнение лимитки: только ask <= L на тике t > t0 (без bid < L и без t == t0).
    lim = {"id": 1, "side": "up", "limit_px": 0.48, "shares": 4.0, "role": "entry", "placed_at": 100.0}
    assert not order_filled(lim, 0.47, 0.48, 100.0)   # тот же тик t == t0
    assert not order_filled(lim, 0.47, 0.49, 101.0)   # bid < L без пересечения ask не исполняет
    assert not order_filled(lim, 0.48, 0.49, 101.0)   # касание bid == L не исполняет
    assert order_filled(lim, 0.48, 0.48, 101.0)       # ask <= L -> исполнение

    # 3. Вход только в сбалансированном стакане 0,42–0,58, выбирается более сильная сторона (max bid) и >= 5 шаров!
    bal_q = {"up_bid": 0.47, "up_ask": 0.48, "down_bid": 0.52, "down_ask": 0.53}
    skew_q = {"up_bid": 0.59, "up_ask": 0.60, "down_bid": 0.40, "down_ask": 0.41}
    assert is_balanced(**bal_q)
    assert not is_balanced(**skew_q)
    act_bal = next_actions(4.5, bal_q, 100, 100, _empty_state(), [], None, 5)
    assert act_bal["place"] is not None and act_bal["place"]["side"] == "down" and act_bal["place"]["limit_px"] == 0.52
    assert act_bal["place"]["stake"] == 2.60 and act_bal["place"]["shares"] >= MIN_SHARES - 1e-9
    act_skew = next_actions(4.5, skew_q, 100, 100, _empty_state(), [], None, 5)
    assert act_skew["place"] is None

    # 4. Токсичный импульс BTC немедленно снимает входную лимитку на падающей стороне.
    open_up = [{"id": 10, "side": "up", "limit_px": 0.47, "shares": 5.0, "role": "entry", "placed_at": 10.0}]
    act_tox = next_actions(4.0, bal_q, 100, 100, _empty_state(), open_up, toxic="up", span=5)
    assert len(act_tox["cancel"]) == 1 and act_tox["cancel"][0][0] == 10 and act_tox["place"] is None

    # 5. Запрет усреднения первой ноги до хеджа + ступень пары 0,94 -> 0,98 (>= 5 шаров).
    held = _empty_state()
    held["main_side"] = "up"
    held["first_add_ts"] = 1000.0
    held["window_stake"] = 2.5
    held["stake_by_side"] = {"up": 2.5}
    held["shares_by_side"] = {"up": 5.0}  # avg = 0.50 -> сначала cap=0.44 (0.94), через 30с cap=0.48 (0.98)
    q_no_ask = {"up_bid": 0.45, "up_ask": 0.46, "down_bid": 0.54, "down_ask": 0.55}
    act_h = next_actions(3.5, q_no_ask, 97.5, 100, held, [], None, 5, "5m", now=1005.0)
    assert act_h["take"] is None and act_h["place"] is not None
    assert act_h["place"]["role"] == "hedge" and act_h["place"]["side"] == "down"
    assert abs(act_h["place"]["limit_px"] - 0.44) < 1e-9 and act_h["place"]["shares"] >= MIN_SHARES - 1e-9
    # На старте (0,94) 0,50+0,47=0,97 ждёт лимиткой, а через 35 с (0,98) берёт сразу тейкером!
    q_take = {"up_bid": 0.52, "up_ask": 0.53, "down_bid": 0.46, "down_ask": 0.47}
    assert next_actions(3.0, q_take, 97.5, 100, held, [], None, 5, "5m", now=1010.0)["take"] is None
    act_t = next_actions(3.0, q_take, 97.5, 100, held, [], None, 5, "5m", now=1035.0)
    assert act_t["take"] is not None and act_t["take"]["side"] == "down" and act_t["take"]["price"] == 0.47

    # 6. Симметричная балансировка: если у Down больше шаров, добираем Up (даже если Up был первой ногой).
    skew_held = _empty_state()
    skew_held["main_side"] = "up"
    skew_held["window_stake"] = 4.80
    skew_held["stake_by_side"] = {"up": 1.80, "down": 3.0}
    skew_held["shares_by_side"] = {"up": 4.0, "down": 6.0}  # heavy=down (avg 0.50), need 2 sh of up, cap 0.46, lock=+0.20
    q_up_cheap = {"up_bid": 0.30, "up_ask": 0.31, "down_bid": 0.69, "down_ask": 0.70}
    act_sym = next_actions(2.5, q_up_cheap, 95, 100, skew_held, [], None, 5)
    assert act_sym["take"] is not None and act_sym["take"]["side"] == "up"
    # А если минимум 1 $ даёт нулевой замок (5.0 + 1.0 == 6.0), не покупаем.
    skew_zero = dict(skew_held, window_stake=5.0, stake_by_side={"up": 2.0, "down": 3.0})
    assert next_actions(2.5, q_up_cheap, 95, 100, skew_zero, [], None, 5)["take"] is None

    # 7. Минимум 1 $, обнуляющий замок, не покупается.
    thin = _empty_state()
    thin["main_side"] = "up"
    thin["window_stake"] = 1.0
    thin["stake_by_side"] = {"up": 1.0}
    thin["shares_by_side"] = {"up": 1.5}
    q_thin = {"up_bid": 0.96, "up_ask": 0.97, "down_bid": 0.02, "down_ask": 0.03}
    act_thin = next_actions(2.0, q_thin, 99, 100, thin, [], None, 5)
    assert act_thin["take"] is None and act_thin["place"] is None

    # 8. После положительного замка окно фиксируется (MERGE) и больше не добирается.
    locked = _empty_state()
    locked["window_stake"] = 3.80
    locked["stake_by_side"] = {"up": 2.0, "down": 1.80}
    locked["shares_by_side"] = {"up": 4.0, "down": 4.0}
    assert window_lock(locked) > 0
    act_lock = next_actions(2.0, q_take, 96, 100, locked, open_up, None, 5)
    assert act_lock["merge"] and act_lock["place"] is None and act_lock["take"] is None and len(act_lock["cancel"]) == 1

    # 9. Конец пустого окна -> пропуск.
    assert next_actions(0.1, bal_q, 100, 100, _empty_state(), [], None, 5)["skip"] is not None

    # 10. Тесты книги (сохранение cash, слотов, разделения 5m/15m, settle, paper_orders, ws_ticks).
    folder = Path(tempfile.mkdtemp())
    book = MoMoneyBook(folder / "mo.sqlite")
    tokens = {"up": "U", "down": "D"}
    first = [{"side": "up", "price": 0.66, "stake": 1.0, "role": "main"}]
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, first, "early")["kind"] == "add"
    assert abs(book.summary()["cash"] - (START_CASH - 1)) < 1e-9
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, first, "early")["kind"] == "already"
    again = [{"side": "up", "price": 0.8, "stake": 1.0, "role": "main"}]
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, again, "add2")["kind"] == "add"
    assert abs(book.summary()["cash"] - (START_CASH - 2)) < 1e-9
    state = book.window_state(1_700_000_000)
    assert state["main_stake"] == 2 and state["last_by_side"]["up"] == 0.8 and not state["hedge"]
    assert abs(state["share_packet"] - (1 / 0.66)) < 1e-9
    assert state["last_ts_by_side"]["up"] > 0
    with book._lock, book._connect() as conn:
        conn.execute("update positions set packet = null where token_id = 'U'")
    repaired = book.window_state(1_700_000_000)
    assert repaired["share_packet"] is None
    hedge = [{"side": "down", "price": 0.2, "stake": 1.0, "role": "hedge"}]
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, hedge, "add3")["kind"] == "add"
    hedged = book.window_state(1_700_000_000)
    assert hedged["hedge"] and hedged["last_by_side"]["down"] == 0.2 and hedged["stake_by_side"]["down"] == 1
    assert abs(hedged["shares_by_side"]["down"] - (1 / 0.2)) < 1e-9
    assert book.settle("U", "U")
    assert book.settle("D", "U")
    assert len(book.summary()["closed"]) == 2
    shared = 1_700_000_600
    assert book.add_clip(shared, "c5", "btc-updown-5m", {"up": "U5", "down": "D5"}, first, "early", "5m")["kind"] == "add"
    assert book.add_clip(shared, "c15", "btc-updown-15m", {"up": "U15", "down": "D15"}, first, "early", "15m")["kind"] == "add"
    assert book.window_state(shared, "5m")["slots"] == {"early"}
    assert book.window_state(shared, "15m")["slots"] == {"early"}
    assert book.window_state(shared, "5m")["main_stake"] == 1
    assert book.window_state(shared, "15m")["main_stake"] == 1
    book.settle("U5", "U5")
    book.settle("U15", "U15")

    # 11. Интеграционный прогон apply_tick: 5m, 15m и eth-15m отключены для торгов; 1h проходит цикл 0,94 -> MERGE.
    w_start = 1_700_001_200
    win5 = {"up_token": "UM5", "down_token": "DM5", "condition_id": "cm5", "slug": "btc-updown-5m-m"}
    r5 = book.apply_tick(w_start, w_start + 300, "5m", 5.0, w_start + 20.0, win5, bal_q, None)
    assert not r5["events"] and len(book.open_orders(w_start, "5m")) == 0
    win15_off = {"up_token": "UM15", "down_token": "DM15", "condition_id": "cm15", "slug": "btc-updown-15m-off"}
    r15_off = book.apply_tick(w_start, w_start + 900, "15m", 15.0, w_start + 20.0, win15_off, bal_q, None)
    assert not r15_off["events"] and len(book.open_orders(w_start, "15m")) == 0
    win_eth = {"up_token": "UE", "down_token": "DE", "condition_id": "ce", "slug": "eth-updown-15m-m"}
    r_eth = book.apply_tick(w_start, w_start + 900, "eth-15m", 15.0, w_start + 20.0, win_eth, bal_q, None)
    assert not r_eth["events"] and len(book.open_orders(w_start, "eth-15m")) == 0

    win = {"up_token": "UM", "down_token": "DM", "condition_id": "cm", "slug": "btc-updown-1h-m"}
    r1 = book.apply_tick(w_start, w_start + 3600, "1h", 60.0, w_start + 10.0, win, bal_q, None, write_ui_tick=True)
    assert any("place entry down" in e for e in r1["events"])
    assert len(book.open_orders(w_start, "1h")) == 1
    # Тик через 2 с: down_bid падает ниже 0.52 -> лимитка исполняется, сразу ставится хедж-лимитка на up.
    q_fill = {"up_bid": 0.48, "up_ask": 0.49, "down_bid": 0.51, "down_ask": 0.52}
    r2 = book.apply_tick(w_start, w_start + 3600, "1h", 60.0, w_start + 12.0, win, q_fill, None)
    assert r2["filled"] and any("place hedge up" in e for e in r2["events"])
    # Тик через 5 с: up_ask падает до 0.42 (0.52+0.42=0.94) -> немедленный хедж по ask и виртуальный MERGE!
    q_done = {"up_bid": 0.41, "up_ask": 0.42, "down_bid": 0.57, "down_ask": 0.58}
    r3 = book.apply_tick(w_start, w_start + 3600, "1h", 60.0, w_start + 17.0, win, q_done, None)
    assert r3["filled"] and any("merge" in e for e in r3["events"])
    assert window_lock(book.window_state(w_start, "1h")) > 0
    assert len(book.open_orders(w_start, "1h")) == 0

    # 12. Проверка ступени 0,94 -> 0,98 и глубокой стоп-продажи bid <= 0,12 (на 0,24 не паникует!).
    held_late = _empty_state()
    held_late["first_add_ts"] = 1000.0
    held_late["window_stake"] = 2.45
    held_late["stake_by_side"] = {"down": 2.45}
    held_late["shares_by_side"] = {"down": 5.0}  # avg = 0.49 -> при 0.94 нужен up<=0.45, при 0.98 <=0.49
    q_98 = {"up_bid": 0.48, "up_ask": 0.49, "down_bid": 0.50, "down_ask": 0.51}
    assert next_actions(12.0, q_98, 97, 100, held_late, [], None, 15, "15m", now=1030.0)["take"] is None
    act_98 = next_actions(10.0, q_98, 97, 100, held_late, [], None, 15, "15m", now=1100.0)
    assert act_98["take"] is not None and act_98["take"]["side"] == "up" and act_98["take"]["price"] == 0.49
    # На bid=0.24 стопа НЕТ (даём окну развернуться!), на bid=0.12 после 15 с стоп срабатывает.
    q_mid_dip = {"up_bid": 0.75, "up_ask": 0.76, "down_bid": 0.24, "down_ask": 0.25}
    assert next_actions(12.0, q_mid_dip, 97, 100, held_late, [], None, 15, "15m", now=1030.0)["stop_sell"] is None
    q_drop = {"up_bid": 0.87, "up_ask": 0.88, "down_bid": 0.12, "down_ask": 0.13}
    assert next_actions(12.0, q_drop, 97, 100, held_late, [], None, 15, "15m", now=1010.0)["stop_sell"] is None
    act_ss = next_actions(12.0, q_drop, 97, 100, held_late, [], None, 15, "15m", now=1020.0)
    assert act_ss["stop_sell"] is not None and act_ss["stop_sell"]["side"] == "down" and act_ss["stop_sell"]["price"] == 0.12
    # Интеграция глубокого stop-sell (0,12) в apply_tick на 1h.
    w_ss = 1_700_004_800
    win_ss = {"up_token": "USS", "down_token": "DSS", "condition_id": "css", "slug": "btc-updown-1h-ss"}
    book.apply_tick(w_ss, w_ss + 3600, "1h", 60.0, w_ss + 5.0, win_ss, bal_q, None)
    book.apply_tick(w_ss, w_ss + 3600, "1h", 60.0, w_ss + 8.0, win_ss, q_fill, None)  # вход down @ 0.52
    cash_before_ss = book.cash()
    q_dn_drop = {"up_bid": 0.87, "up_ask": 0.88, "down_bid": 0.12, "down_ask": 0.13}
    r_ss_early = book.apply_tick(w_ss, w_ss + 3600, "1h", 60.0, w_ss + 30.0, win_ss, q_dn_drop, None)
    assert not any("stop-sell" in e for e in r_ss_early["events"])  # секундный прокол не выбивает
    r_ss = book.apply_tick(w_ss, w_ss + 3600, "1h", 60.0, w_ss + 61.0, win_ss, q_dn_drop, None)
    assert any("stop-sell down @0.12" in e for e in r_ss["events"])
    assert book.cash() > cash_before_ss + 0.5
    assert book.window_state(w_ss, "1h")["stopped"]
    r_ss_again = book.apply_tick(w_ss, w_ss + 3600, "1h", 60.0, w_ss + 70.0, win_ss, bal_q, None)
    assert not r_ss_again["events"] and len(book.open_orders(w_ss, "1h")) == 0

    report = book.summary()
    by_frame = {item["frame"]: item for item in report["windows"]}
    assert "5m" not in TRADE_FRAMES and "15m" not in TRADE_FRAMES and "eth-15m" not in TRADE_FRAMES and "5m" in by_frame and "15m" in by_frame
    assert by_frame["4h"]["closedPnl"] == 0 and by_frame["eth-15m"]["closedPnl"] == 0
    assert by_frame["1h"]["closedPnl"] != 0
    assert abs(by_frame["1h"]["pnl"] - (by_frame["1h"]["closedPnl"] + by_frame["1h"]["openPnl"])) < 1e-9
    assert entry_stake(100, 100) == 2.0
    assert entry_stake(100, 100, 0.52) == 2.60
    assert report["hedgeStake"] == 1 and report["mainStake"] >= 2.5
    assert "feeds" in report and "orders" in report and "split" in report
    assert report["split"]["pairedCount"] == 1

    # 12. Отслеживание пинга и блокировка новых входов при плохом пинге (хедж не блокируется).
    ps = feeds.PingStats()
    for ms in (42.0, 48.0, 55.0, 310.0):
        ps.record(ms)
    s_ping = ps.summary(limit_ms=250.0)
    assert s_ping["min"] == 42.0 and s_ping["max"] == 310.0 and s_ping["last"] == 310.0 and s_ping["bad"] is True
    open_entry = [{"id": 77, "role": "entry", "side": "up", "limit_px": 0.50, "shares": 5.0}]
    act_bp = next_actions(50.0, bal_q, 100, 100, _empty_state(), open_entry, None, 60.0, "1h", None, bad_ping="CLOB 310 мс > 250 мс")
    assert act_bp["place"] is None and any(oid == 77 for oid, _ in act_bp["cancel"])
    one_leg = {
        "shares_by_side": {"up": 5.0, "down": 0.0},
        "stake_by_side": {"up": 2.50, "down": 0.0},
        "first_entry_at": 1000.0,
        "skipped": False,
        "stopped": False,
    }
    act_bp_hedge = next_actions(50.0, bal_q, 97.5, 100, one_leg, [], None, 60.0, "1h", 1010.0, bad_ping="CLOB 310 мс > 250 мс")
    assert act_bp_hedge["place"] is not None and act_bp_hedge["place"]["role"] == "hedge"
    kr = feeds.parse_kraken_tick('{"channel":"ticker","type":"update","data":[{"symbol":"SOL/USD","bid":57.19,"ask":57.21}]}')
    assert kr == [("sol", 57.2)]

    # 13. Проверка fair_maker: двусторонние лимитки у min(bid, p_fair - 0.03), отмена по adverse selection,
    #     честная 60мс задержка FOK-снайпа (hit и miss), и запись ws_windows.
    assert abs(fair_prob_up(50000.0, 50000.0, 5.0, 1800.0) - 0.5) < 1e-9
    assert abs(norm_ppf(0.5)) < 1e-6 and norm_ppf(0.8413) > 0.95
    ivt = ImpliedVolTracker(maxlen=20, sample_interval=10.0, warmup_interval=2.0)
    assert not ivt.is_warm("btc")
    for step in range(5):
        ivt.observe("btc", 1000.0 + step * 2.5, 50100.0, 50000.0, 0.70, 1800.0)
    assert ivt.is_warm("btc")
    cal_sig = ivt.sigma_for("btc", 1.0, 50100.0)
    assert 3.5 < cal_sig < 5.5
    assert feeds.FeedHub().sigma_1s("btc") is None
    # Плоское окно с p_fair=0.50 и сбалансированным стаканом 0.49/0.50 -> двусторонние лимитки по 0.47 <= p_fair-0.03!
    q_even = {"up_bid": 0.49, "up_ask": 0.50, "down_bid": 0.49, "down_ask": 0.50}
    act_f = next_actions_fair(50.0, q_even, 500.0, 500.0, _empty_state(), [], 0.50, None, 60.0, "1h", 1000.0)
    assert len(act_f["places"]) == 2 and all(p["limit_px"] == 0.47 for p in act_f["places"])
    # Если p_fair Up упала до 0.46 -> лимитка Up @0.47 немедленно снимается (adverse selection: 0.47 > 0.46 - 0.01)!
    open_f = [{"id": 91, "role": "entry", "side": "up", "limit_px": 0.47, "shares": 22.0}]
    act_adv = next_actions_fair(49.0, q_even, 500.0, 500.0, _empty_state(), open_f, 0.46, None, 60.0, "1h", 1010.0)
    assert any(oid == 91 for oid, _ in act_adv["cancel"])
    # Честный FOK-снайп: при p_fair Up = 0.60 и устаревшем ask = 0.54 ставится в очередь на +60 мс.
    w_fm = 1_700_010_000
    win_fm = {"up_token": "UFM", "down_token": "DFM", "condition_id": "cfm", "slug": "btc-updown-1h-fm"}
    q_stale = {"up_bid": 0.53, "up_ask": 0.54, "down_bid": 0.45, "down_ask": 0.46}
    q_gone = {"up_bid": 0.58, "up_ask": 0.59, "down_bid": 0.40, "down_ask": 0.41}
    # 13a) Стакан ушёл за 60 мс -> FOK промах (0 позиций).
    r_q = book.apply_tick(w_fm, w_fm + 3600, "1h", 60.0, w_fm + 10.0, win_fm, q_stale, None, p_fair_up=0.60, strategy="fair")
    assert any("queue fok up" in e for e in r_q["events"]) and _invested(book.window_state(w_fm, "1h")) == 0
    r_miss = book.apply_tick(w_fm, w_fm + 3600, "1h", 60.0, w_fm + 10.08, win_fm, q_gone, None, p_fair_up=0.60, strategy="fair")
    assert not r_miss["filled"] and _invested(book.window_state(w_fm, "1h")) == 0
    # 13b) Устаревший ask удержался 60 мс -> честное исполнение FOK по актуальному ask 0.54 и сразу хедж-лимитка!
    w_fm2 = 1_700_013_600
    win_fm2 = {"up_token": "UFM2", "down_token": "DFM2", "condition_id": "cfm2", "slug": "btc-updown-1h-fm2"}
    book.apply_tick(w_fm2, w_fm2 + 3600, "1h", 60.0, w_fm2 + 10.0, win_fm2, q_stale, None, p_fair_up=0.60, strategy="fair")
    r_hit = book.apply_tick(w_fm2, w_fm2 + 3600, "1h", 60.0, w_fm2 + 10.08, win_fm2, q_stale, None, p_fair_up=0.60, strategy="fair")
    assert r_hit["filled"] and any("snipe fok up @0.54" in e for e in r_hit["events"])
    assert any("place hedge down" in e for e in r_hit["events"])
    book.upsert_ws_windows([("1h", w_fm2, 50000.0, 50120.0, "up")])
    assert book.summary()["strategy"] == "fair_maker"

    # 14. Проверка минимального банка 35 $, 4×1h и жёсткого резерва кэша под хедж:
    #     при кэше 9 $ первое окно забирает 2.50 $ и резервирует 2.45 $ под свой хедж;
    #     второе окно НЕ может съесть резерв первого, а первое успешно закрывает хедж!
    assert START_CASH == 35.0
    assert TRADE_FRAMES == ("1h", "eth-1h", "sol-1h", "xrp-1h")
    assert "4h" not in TRADE_FRAMES and "1d" not in TRADE_FRAMES
    small_book = MoMoneyBook(folder / "mo_small.sqlite")
    with small_book._lock, small_book._connect() as conn:
        conn.execute("update account set cash = 9.0 where id = 1")
    w_s = 1_700_020_000
    win_a = {"up_token": "USA", "down_token": "DSA", "condition_id": "csa", "slug": "btc-updown-1h-s"}
    win_b = {"up_token": "USB", "down_token": "DSB", "condition_id": "csb", "slug": "eth-updown-1h-s"}
    q_s = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}
    q_s_fill = {"up_bid": 0.46, "up_ask": 0.47, "down_bid": 0.52, "down_ask": 0.53}
    # Окно A ставит вход up @0.47 (2.35$ + резерв ~2.60$ = 4.95$ <= 9.0$) и исполняется.
    ra1 = small_book.apply_tick(w_s, w_s + 3600, "1h", 60.0, w_s + 10.0, win_a, q_s, None, p_fair_up=0.50, strategy="fair")
    assert any("place entry up @0.47" in e for e in ra1["events"])
    ra2 = small_book.apply_tick(w_s, w_s + 3600, "1h", 60.0, w_s + 12.0, win_a, q_s_fill, None, p_fair_up=0.50, strategy="fair")
    assert ra2["filled"] and small_book.summary()["hedgeReserve"] >= 2.50
    # Остаток кэша ~6.65$, из них ~2.60$ зарезервировано под хедж A -> свободно ~4.05$ < 4.95$ -> окно B не входит!
    rb1 = small_book.apply_tick(w_s, w_s + 3600, "eth-1h", 60.0, w_s + 15.0, win_b, q_s, None, p_fair_up=0.50, strategy="fair")
    assert not any("place entry" in e for e in rb1["events"]) and len(small_book.open_orders(w_s, "eth-1h")) == 0
    # При этом окно A спокойно добирает свой хедж down @0.47 (0.47 + 0.47 = 0.94 -> MERGE)!
    q_s_hedge = {"up_bid": 0.52, "up_ask": 0.53, "down_bid": 0.46, "down_ask": 0.47}
    ra3 = small_book.apply_tick(w_s, w_s + 3600, "1h", 60.0, w_s + 20.0, win_a, q_s_hedge, None, p_fair_up=0.50, strategy="fair")
    assert ra3["filled"] and any("merge" in e for e in ra3["events"])
    assert small_book.summary()["hedgeReserve"] == 0.0

    # 15. На 4×1h одновременно не больше двух незакрытых первых ног; хедж уже открытой ноги не блокируется.
    cap_book = MoMoneyBook(folder / "mo_cap.sqlite")
    q_cap = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}
    q_cap_fill = {"up_bid": 0.46, "up_ask": 0.47, "down_bid": 0.52, "down_ask": 0.53}
    w_cap = 1_700_030_000
    for fr, token in (("1h", "A"), ("eth-1h", "B")):
        win_cap = {"up_token": f"U{token}", "down_token": f"D{token}", "condition_id": f"c{token}", "slug": f"{fr}-cap"}
        cap_book.apply_tick(w_cap, w_cap + 3600, fr, 60.0, w_cap + 4.0, win_cap, q_cap, None, p_fair_up=0.50, strategy="fair")
        filled_cap = cap_book.apply_tick(w_cap, w_cap + 3600, fr, 60.0, w_cap + 6.0, win_cap, q_cap_fill, None, p_fair_up=0.50, strategy="fair")
        assert filled_cap["filled"]
    win_c = {"up_token": "UC", "down_token": "DC", "condition_id": "cC", "slug": "sol-1h-cap"}
    blocked = cap_book.apply_tick(w_cap, w_cap + 3600, "sol-1h", 60.0, w_cap + 8.0, win_c, q_cap, None, p_fair_up=0.50, strategy="fair")
    assert not any("place entry" in e for e in blocked["events"]) and len(cap_book.open_orders(w_cap, "sol-1h")) == 0
    win_a_cap = {"up_token": "UA", "down_token": "DA", "condition_id": "cA", "slug": "1h-cap"}
    q_cap_hedge = {"up_bid": 0.52, "up_ask": 0.53, "down_bid": 0.46, "down_ask": 0.47}
    hedged_cap = cap_book.apply_tick(w_cap, w_cap + 3600, "1h", 60.0, w_cap + 12.0, win_a_cap, q_cap_hedge, None, p_fair_up=0.50, strategy="fair")
    assert any("hedge" in e for e in hedged_cap["events"])

    # 16. Вход, после которого замок невозможен (5 шаров, цена >= 0,79), не открывается ни лимиткой, ни FOK.
    assert is_entry_hedgeable(2.50, 5.0, 0.50) is True
    assert is_entry_hedgeable(3.90, 5.0, 0.78) is True
    assert is_entry_hedgeable(3.95, 5.0, 0.79) is False
    assert is_entry_hedgeable(4.20, 5.0, 0.84) is False
    assert is_entry_hedgeable(2.0, 5.0, None) is False
    q_hi = {"up_bid": 0.84, "up_ask": 0.85, "down_bid": 0.14, "down_ask": 0.16}
    act_hi = next_actions_fair(30.0, q_hi, 35.0, 35.0, _empty_state(), [], 0.90, frame="1h", span=60.0, now=1000.0)
    assert act_hi["snipe"] is None and not any(p["role"] == "entry" and p["limit_px"] >= 0.79 for p in act_hi["places"])
    q_mid = {"up_bid": 0.60, "up_ask": 0.61, "down_bid": 0.38, "down_ask": 0.40}
    act_mid = next_actions_fair(30.0, q_mid, 35.0, 35.0, _empty_state(), [], 0.62, frame="1h", span=60.0, now=1000.0)
    assert any(p["side"] == "up" and p["limit_px"] == 0.59 for p in act_mid["places"])

    # 17. Пропуск нового входа в 18:00 МСК; хедж уже открытой ноги не блокируется.
    ts_18 = int(datetime(2026, 12, 17, 18, 0, tzinfo=MSK).timestamp())
    q_even18 = {"up_bid": 0.49, "up_ask": 0.50, "down_bid": 0.49, "down_ask": 0.50}
    act_skip = next_actions_fair(
        50.0, q_even18, 500.0, 500.0, _empty_state(), [], 0.50, None, 60.0, "1h", ts_18 + 10.0, start_ts=ts_18,
    )
    assert act_skip["skip"] == SKIP_ENTRY_REASON and act_skip["places"] == [] and act_skip["snipe"] is None
    open_18 = [{"id": 18, "role": "entry", "side": "up", "limit_px": 0.47, "shares": 5.0}]
    act_c18 = next_actions_fair(
        50.0, q_even18, 500.0, 500.0, _empty_state(), open_18, 0.50, None, 60.0, "1h", ts_18 + 10.0, start_ts=ts_18,
    )
    assert any(oid == 18 and reason == SKIP_ENTRY_REASON for oid, reason in act_c18["cancel"])
    held_18 = _empty_state()
    held_18["shares_by_side"] = {"up": 5.0}
    held_18["stake_by_side"] = {"up": 2.50}
    held_18["first_add_ts"] = float(ts_18 + 5)
    held_18["window_stake"] = 2.50
    act_h18 = next_actions_fair(
        50.0, q_even18, 500.0, 500.0, held_18, [], 0.50, None, 60.0, "1h", ts_18 + 120.0, start_ts=ts_18,
    )
    assert act_h18["skip"] is None
    assert act_h18["place"] is not None and act_h18["place"]["role"] == "hedge"
    win_18 = {"up_token": "U18", "down_token": "D18", "condition_id": "c18", "slug": "btc-updown-1h-18"}
    r18 = book.apply_tick(
        ts_18, ts_18 + 3600, "1h", 60.0, ts_18 + 10.0, win_18, q_even18, None, p_fair_up=0.50, strategy="fair",
    )
    assert any(e == "skip" for e in r18["events"]) and len(book.open_orders(ts_18, "1h")) == 0
    assert skip_entry_hour_msk(ts_18) is True
    assert skip_entry_hour_msk(ts_18 - 3600) is False

    # 18. Заморозка новых входов (MOMONEY_FREEZE_ENTRIES=1): на плоском окне входов нет, ws_ticks и хедж работают.
    assert entries_frozen() is False
    os.environ["MOMONEY_FREEZE_ENTRIES"] = "1"
    try:
        assert entries_frozen() is True
        frz = MoMoneyBook(folder / "mo_frozen.sqlite")
        w_frz = {"up_token": "UFZ", "down_token": "DFZ", "condition_id": "cfz", "slug": "btc-updown-1h-frz"}
        t_frz = 1_700_040_000
        ws_row = {"ts": float(t_frz + 10), "frame": "1h", "up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50, "btc_mid": 50000.0}
        r_frz = frz.apply_tick(
            t_frz, t_frz + 3600, "1h", 60.0, t_frz + 10.0, w_frz, bal_q, None,
            ws_tick_row=ws_row, p_fair_up=0.50, strategy="fair",
        )
        assert not any("place entry" in e or "queue fok" in e for e in r_frz["events"])
        assert len(frz.open_orders(t_frz, "1h")) == 0
        assert frz.summary()["entriesFrozen"] is True
        with frz._lock, frz._connect(readonly=True) as conn:
            assert conn.execute("select count(*) from ws_ticks where frame='1h' and start_ts=?", (t_frz,)).fetchone()[0] == 1
        # Уже открытая нога дохеджируется и при заморозке (ход в fair_maker, q_done даёт пару 0.52+0.42).
        frz.add_clip(t_frz + 3600, "cfz2", "btc-updown-1h-frz2", {"up": "UFZ2", "down": "DFZ2"},
                     [{"side": "down", "price": 0.52, "stake": 2.60, "role": "main"}], "early", "1h")
        w_frz2 = {"up_token": "UFZ2", "down_token": "DFZ2", "condition_id": "cfz2", "slug": "btc-updown-1h-frz2"}
        r_h = frz.apply_tick(
            t_frz + 3600, t_frz + 7200, "1h", 60.0, t_frz + 3612.0, w_frz2, q_done, None,
            p_fair_up=0.50, strategy="fair",
        )
        assert any("merge" in e for e in r_h["events"])
        assert window_lock(frz.window_state(t_frz + 3600, "1h")) > 0
    finally:
        os.environ.pop("MOMONEY_FREEZE_ENTRIES", None)


if __name__ == "__main__":
    _self_check()
    print("momoney ok")
