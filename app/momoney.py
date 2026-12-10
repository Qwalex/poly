"""Бумажный мейкер-симулятор окон биткоина по схеме mo-money. Живые ордера не ставит.

Один счёт на 100 $, рынки BTC 5m и 15m. Вход только в сбалансированном стакане
(обе стороны в 0,42–0,58) лимиткой у bid (~2 % оценки, не меньше 1 $) с фильтром
токсичного потока BTC (Binance WS). Усреднение первой ноги до хеджа запрещено.
После исполнения первой ноги ставится хедж-лимитка на недостающие шары по цене
min(other_bid, PAIR_MAX - p1) (PAIR_MAX = 0,96), либо пара закрывается сразу по ask.
После положительного замка окно фиксируется (виртуальный MERGE) и больше не добирается.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    _root = str(Path(__file__).resolve().parent.parent)
    if _root not in sys.path:
        sys.path.insert(0, _root)

from app import momoney_feeds as feeds

log = logging.getLogger("momoney")

START_CASH = 100.0
MIN_STAKE = 1.0
MIN_LEFT = 0.2
ENTRY_LO = 0.42
ENTRY_HI = 0.58
PAIR_MAX = 0.96
PAIR_MAX_LATE = 0.99
MARGIN = 1.0 - PAIR_MAX
STOP_GRACE_SEC = 15.0
REQUOTE_STEP = 0.02
UI_TICK_INTERVAL = 4.0
EQUITY_INTERVAL = 30.0
PRUNE_INTERVAL = 600.0
RESOLVE_INTERVAL = 10.0
REST_FALLBACK_INTERVAL = 3.0

TRADE_FRAMES = ("15m", "1h", "4h", "1d", "eth-15m")
CORRELATED_15M = ("15m", "eth-15m")

# Параметры входа по фреймам: (entry_lo, entry_hi, max_entry_elapsed_sec)
FRAME_ENTRY = {
    "15m": (0.42, 0.58, 900.0 - MIN_LEFT * 60.0),
    "1h": (0.42, 0.58, 3600.0 - MIN_LEFT * 60.0),
    "4h": (0.42, 0.58, 14400.0 - MIN_LEFT * 60.0),
    "1d": (0.42, 0.58, 86400.0 - MIN_LEFT * 60.0),
    "eth-15m": (0.46, 0.54, 900.0 - MIN_LEFT * 60.0),
    "5m": (0.45, 0.55, 90.0),
}

# Защита односторонней ноги по фреймам: (шаг 0.96->0.99 через сек, стоп-продажа при bid <= px)
FRAME_RISK = {
    "15m": (90.0, 0.25),
    "1h": (300.0, 0.25),
    "4h": (900.0, 0.25),
    "1d": (3600.0, 0.25),
    "eth-15m": (90.0, 0.25),
    "5m": (30.0, 0.28),
}

MARKETS = (
    ("15m", "Биткоин 15 минут", 9),
    ("1h", "Биткоин 1 час", 30),
    ("4h", "Биткоин 4 часа", 120),
    ("1d", "Биткоин 1 день", 720),
    ("eth-15m", "Эфир 15 минут", 9),
    ("5m", "Биткоин 5 минут (только сбор ws_ticks)", 3),
)

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_WS_STATS_CACHE: dict[str, tuple[float, dict, int]] = {}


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


def entry_stake(equity: float, cash: float) -> float | None:
    """Лот первого захода: ~2 % оценки, не меньше 1 $, не больше свободных денег."""
    if cash + 1e-9 < MIN_STAKE:
        return None
    clip = _cents(max(MIN_STAKE, 2.0 * float(equity) / 100.0))
    stake = min(clip, _cents(cash))
    if stake + 1e-9 < MIN_STAKE:
        return None
    return stake


def risk_params(frame: str = "15m") -> tuple[float, float]:
    """(время перехода порога пары 0,96 -> 0,99 в сек, цена bid для стоп-продажи односторонней ноги)."""
    return FRAME_RISK.get(frame, (90.0, 0.25))


def hedge_plan(cash: float, state: dict, side: str, price: float, pair_max: float = PAIR_MAX) -> dict | None:
    """План добора недостающей стороны ровно на |S_up - S_down| шаров с гарантией замка > 0."""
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
    raw = need * px
    stake = _cents(max(MIN_STAKE, raw))
    if stake + 1e-9 < raw:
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
    """Консервативное исполнение BUY-лимитки: только на тике t > t0 при ask <= L или bid < L."""
    if float(now) <= float(order["placed_at"]) + 1e-9:
        return False
    limit_px = float(order["limit_px"])
    b = _price(bid)
    a = _price(ask)
    if a is not None and a <= limit_px + 1e-9:
        return True
    if b is not None and b < limit_px - 1e-9:
        return True
    return False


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
        if not kept and balanced and toxic is None and mins_left <= float(span) + 1e-9:
            # Берём более сильную сторону (max bid), чтобы не вставать против уже идущего движения.
            side = "up" if up_bid >= down_bid - 1e-9 else "down"
            limit_px = _cents(by_side[side]["bid"])
            stake = entry_stake(equity, cash)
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
    step_sec, stop_px = risk_params(fr)

    # Стоп-продажа неперекрытой первой ноги в bid, чтобы срезать убыток −100 % до −40..−45 %.
    if _shares(state, light) <= 1e-9 and age >= STOP_GRACE_SEC - 1e-9:
        heavy_bid = by_side[heavy]["bid"]
        if heavy_bid <= stop_px + 1e-9:
            for order in open_orders:
                result["cancel"].append((order["id"], "стоп-продажа односторонней ноги"))
            result["stop_sell"] = {"side": heavy, "price": heavy_bid}
            return result

    eff_pair_max = PAIR_MAX_LATE if age >= step_sec - 1e-9 else PAIR_MAX
    avg_heavy = float((state.get("stake_by_side") or {}).get(heavy) or 0) / _shares(state, heavy)
    cap = _cents(eff_pair_max - avg_heavy)
    if cap < 0.01:
        for order in open_orders:
            result["cancel"].append((order["id"], f"сумма пары выше {_px(eff_pair_max)}"))
        return result

    other_ask = by_side[light]["ask"]
    other_bid = by_side[light]["bid"]

    # Если ask уже даёт пару <= eff_pair_max и замок > 0 — немедленно закрываем пару тейкером.
    if other_ask <= cap + 1e-9:
        plan = hedge_plan(cash, state, light, other_ask, pair_max=eff_pair_max)
        if plan is not None:
            for order in open_orders:
                result["cancel"].append((order["id"], "немедленный хедж по ask"))
            result["take"] = plan
            return result

    # Иначе держим хедж-лимитку на недостающей стороне по min(other_bid, cap).
    target_px = _cents(min(other_bid, cap))
    plan = hedge_plan(cash, state, light, target_px, pair_max=eff_pair_max) if target_px >= 0.01 else None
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
        return "выключен", f"До конца {clock}. Режим {frame} отключён для торговли; пишем ws_ticks, работает только 15m. {prices}"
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
                f"({o['shares']:.2f} ш.) до пары ≤ 0,96. {prices}"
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
    return "начало", f"До конца {clock}. Вход мейкером в {_px(lo)}–{_px(hi)}, хедж до пары ≤ 0,96. {prices}"


def _market_view(conn: sqlite3.Connection, frame: str, label: str, add_from: int) -> dict:
    latest = conn.execute(
        "select * from ticks where frame = ? order by id desc limit 1", (frame,)
    ).fetchone()
    ticks = []
    if latest is not None:
        ticks = conn.execute(
            "select * from ticks where frame = ? and start_ts = ? order by id",
            (frame, latest["start_ts"]),
        ).fetchall()
    live = None if latest is None else dict(latest)
    if live is not None:
        live["label"] = label
        live["add_from"] = add_from
    return {
        "frame": frame,
        "label": label,
        "addFrom": add_from,
        "live": live,
        "ticks": [dict(row) for row in ticks],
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
        cost = sum(float(leg["stake"]) for leg in legs)
        if cash + 1e-9 < cost:
            return {"kind": "wait"}
        slot_price = None
        slot_side = None
        for leg in legs:
            token = tokens[leg["side"]]
            stake = float(leg["stake"])
            price = float(leg["price"])
            if slot_price is None:
                slot_price = price
                slot_side = leg["side"]
            shares = stake / price
            current = conn.execute(
                "select shares, stake from positions where token_id = ? and status = 'open'", (token,)
            ).fetchone()
            conn.execute("update account set cash = cash - ? where id = 1", (stake,))
            if current is None:
                conn.execute(
                    """insert into positions (
                         token_id, start_ts, condition_id, slug, side, role, shares, price, stake,
                         opened_at, status, mark, last_px, packet, frame
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?)""",
                    (
                        token, int(start_ts), condition_id, slug, leg["side"], leg["role"],
                        shares, price, stake, _now(), price, price,
                        shares if leg["role"] == "main" else None, frame,
                    ),
                )
            else:
                total_stake = float(current["stake"]) + stake
                total_shares = float(current["shares"]) + shares
                conn.execute(
                    """update positions
                       set shares = ?, stake = ?, price = ?, mark = ?, last_px = ?
                       where token_id = ? and status = 'open'""",
                    (total_shares, total_stake, total_stake / total_shares, price, price, token),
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

    def _stop_sell_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str, side: str, sell_px: float) -> float | None:
        row = conn.execute(
            """select * from positions
               where start_ts = ? and frame = ? and side = ? and status = 'open'
               limit 1""",
            (int(start_ts), frame, side),
        ).fetchone()
        if row is None:
            return None
        proceeds = float(row["shares"]) * float(sell_px)
        pnl = proceeds - float(row["stake"])
        close_reason = f"стоп-продажа в bid {_px(sell_px)}"
        conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
        conn.execute(
            """update positions
               set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
               where token_id = ?""",
            (_now(), sell_px, pnl, close_reason, sell_px, row["token_id"]),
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
                   select id from (select id from equity order by id desc limit 2000)
                 )"""
        )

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
    ) -> dict:
        """Один объединённый SQLite-тик: ws_ticks, исполнение лимиток, решения мейкера, UI-тик."""
        events: list[str] = []
        mins_left = (end_ts - now) / 60.0
        slug = (window or {}).get("slug") or ""
        cond = (window or {}).get("condition_id") or ""
        tokens = (
            {"up": window["up_token"], "down": window["down_token"]}
            if window and window.get("up_token") and window.get("down_token")
            else None
        )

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

            if ws_tick_row is not None:
                feeds.insert_tick(conn, start_ts, ws_tick_row)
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

            # 1. Проверка консервативного исполнения открытых лимиток.
            if tokens and book_quotes and open_orders:
                for order in open_orders:
                    side = order["side"]
                    b = book_quotes.get(f"{side}_bid")
                    a = book_quotes.get(f"{side}_ask")
                    if not order_filled(order, b, a, now):
                        continue
                    fill_px = float(order["limit_px"])
                    stake = round(float(order["shares"]) * fill_px, 2)
                    if stake < MIN_STAKE - 1e-9:
                        stake = MIN_STAKE
                    slot = self._next_slot_name(conn, start_ts, frame)
                    pos_role = "main" if order["role"] == "entry" else "hedge"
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

            # 2. Решения мейкера: отмены, немедленный хедж, MERGE, новая лимитка.
            # Для отключённых фреймов (5m) новые входы запрещены; открытая нога (если осталась) ещё может дохеджиться.
            peer_busy = False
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
                actions = next_actions(mins_left, book_quotes, cash, equity, state, open_orders, toxic, span, frame, now)
                if frame not in TRADE_FRAMES and actions["place"] is not None and actions["place"].get("role") == "entry":
                    actions["place"] = None
                if _invested(state) <= 1e-9 and self._has_unhedged_peer_conn(conn, frame):
                    peer_busy = True
                    if actions["place"] is not None and actions["place"].get("role") == "entry":
                        actions["place"] = None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], "анти-корреляция 15m: открыта нога на парном активе"))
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
                if actions["take"] is not None:
                    leg = actions["take"]
                    slot = self._next_slot_name(conn, start_ts, frame)
                    added = self._add_clip_conn(
                        conn,
                        start_ts,
                        cond,
                        slug,
                        tokens,
                        [{"side": leg["side"], "price": leg["price"], "stake": leg["stake"], "role": "hedge"}],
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
                if actions["place"] is not None:
                    p = actions["place"]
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

            # 3. Запись UI-тика (раз в 3–5 с или сразу при событии) и equity.
            if write_ui_tick or filled_any or events:
                if peer_busy and _invested(state) <= 1e-9:
                    phase = "ждём парный 15m"
                    note = f"До конца {_clock(mins_left)}. Анти-корреляция: на парном 15m уже открыта неперекрытая нога."
                else:
                    phase, note = explain(mins_left, book_quotes, cash, equity, state, open_orders, toxic, span, frame)
                up_ask = None if not book_quotes else book_quotes.get("up_ask")
                down_ask = None if not book_quotes else book_quotes.get("down_ask")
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

            if write_equity or filled_any:
                self._snapshot_equity_conn(conn)

        return {"events": events, "filled": filled_any}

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
            pnl = proceeds - float(row["stake"])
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
                pnl = proceeds - float(row["stake"])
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
            if cached_ws is not None and (now_m - cached_ws[0]) < 10.0:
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

        equity = cash
        open_rows = []
        for row in opened:
            item = dict(row)
            mark = item["mark"] if item["mark"] is not None else item["price"]
            value = float(item["shares"]) * float(mark)
            item["value"] = round(value, 4)
            item["pnl"] = round(value - float(item["stake"]), 4)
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
            curve = [{"observed_at": row["observed_at"], "equity": round(float(row["equity"]), 4)} for row in eq_rows]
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
            "equity": round(equity, 4),
            "start": START_CASH,
            "mainStake": _cents(max(MIN_STAKE, 2.0 * equity / 100.0)),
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
            "split": split,
            "wsTicks": ws_ticks_count,
            "wsByFrame": ws_by_frame,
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


async def _load_window(client, runtime: _LoopState, tf, start: int, now: float) -> dict | None:
    key = (tf.key, start)
    cached = runtime.events.get(key)
    if cached is not None:
        return cached
    if now - runtime.event_try.get(key, 0.0) < 3.0:
        return None
    runtime.event_try[key] = now
    try:
        window = await client.event(start, tf)
    except Exception:
        log.info("демо mo-money: окно %s не прочитано", tf.key)
        return None
    if window and window.get("up_token") and window.get("down_token"):
        runtime.events[key] = window
        # Не раздувать кэш старых окон.
        if len(runtime.events) > 16:
            for old in sorted(runtime.events, key=lambda item: item[1])[:-8]:
                runtime.events.pop(old, None)
        return window
    return None


async def _settle_expired(client, book: MoMoneyBook, runtime: _LoopState, now: float) -> None:
    opens = await asyncio.to_thread(book.open_positions)
    if not opens:
        return

    # 1. Сначала маркаем открытые позиции, которых нет в текущем WS-стакане, не чаще раза в 10 с.
    if now - runtime.mid_at >= 10.0:
        runtime.mid_at = now
        missing = [
            row["token_id"]
            for row in opens
            if feeds.hub.clob.quote(row["token_id"], now) is None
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
    uq = feeds.hub.clob.quote(up_tok, now)
    dq = feeds.hub.clob.quote(dn_tok, now)
    if uq is not None and dq is not None:
        return {
            "up_bid": uq["bid"],
            "up_ask": uq["ask"],
            "down_bid": dq["bid"],
            "down_ask": dq["ask"],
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
    return "eth" if str(frame or "").startswith("eth-") else "btc"


async def run_loop(client) -> None:
    """Реактивный цикл мейкера на WS-потоках Bitstamp/Deribit/Binance и Polymarket CLOB. Живые ордера не ставит."""
    from app.assets import ASSETS, frame_for
    from app.timeframes import TF_15M, TF_1D, TF_1H, TF_4H, TF_5M

    book = MoMoneyBook()
    feeds.hub.start()
    runtime = _LoopState()
    eth_asset = next(a for a in ASSETS if a.key == "eth")
    eth_15m = frame_for(eth_asset, "15m")
    # 5m идёт в цикл только для фоновой записи ws_ticks (в TRADE_FRAMES его нет, сделок по 5m не ставит).
    frames = (TF_15M, TF_1H, TF_4H, TF_1D, eth_15m, TF_5M)
    log.info("демо mo-money: мейкер на бумажных %.0f $ (торги: %s; ws_ticks: %s), живые ордера не ставятся",
             START_CASH, ", ".join(TRADE_FRAMES), ", ".join(tf.key for tf in frames))

    while True:
        try:
            await asyncio.wait_for(feeds.hub.wake.wait(), timeout=1.0)
        except asyncio.TimeoutError:
            pass
        feeds.hub.wake.clear()
        await asyncio.sleep(0.25)

        now = time.time()
        try:
            await _settle_expired(client, book, runtime, now)
        except Exception:
            log.warning("демо mo-money: проверка закрытых окон не удалась", exc_info=True)

        # Загружаем метаданные текущих окон и обновляем подписку CLOB WS.
        active_windows = {}
        wanted_tokens: list[str] = []
        for tf in frames:
            start = tf.window_start(now)
            win = await _load_window(client, runtime, tf, start, now)
            active_windows[tf.key] = (start, start + tf.window, win)
            if win and win.get("up_token") and win.get("down_token"):
                wanted_tokens.extend([win["up_token"], win["down_token"]])
        if wanted_tokens:
            feeds.hub.clob.want(wanted_tokens)

        write_equity = (now - runtime.equity_at) >= EQUITY_INTERVAL
        prune_ws = (now - runtime.prune_at) >= PRUNE_INTERVAL
        if write_equity:
            runtime.equity_at = now
        if prune_ws:
            runtime.prune_at = now

        for tf in frames:
            try:
                start, end, win = active_windows[tf.key]
                quotes = await _quotes_for(client, runtime, tf.key, win, now)
                coin = _frame_coin(tf.key)
                toxic = feeds.hub.toxic(coin)
                spot_mid = feeds.hub.spot_mid(coin)
                ws_row = None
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
                write_ui = (now - runtime.ui_tick_at.get(tf.key, 0.0)) >= UI_TICK_INTERVAL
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
                )
                prune_ws = False
                write_equity = False
                if res.get("events"):
                    log.info("демо mo-money %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("демо mo-money: шаг %s не удался", tf.key, exc_info=True)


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
    assert feeds.parse_bitstamp_tick('{"event":"data","channel":"order_book_ethusd","data":{"bids":[["1450.0","1"]],"asks":[["1452.0","1"]]}}') == ("eth", 1451.0)
    assert risk_params("1h") == (300.0, 0.25) and risk_params("eth-15m") == (90.0, 0.25)
    assert risk_params("4h") == (900.0, 0.25) and risk_params("1d") == (3600.0, 0.25)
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

    # 2. Консервативное исполнение лимитки (без касания bid == L и без t == t0).
    lim = {"id": 1, "side": "up", "limit_px": 0.48, "shares": 4.0, "role": "entry", "placed_at": 100.0}
    assert not order_filled(lim, 0.47, 0.48, 100.0)   # тот же тик t == t0
    assert not order_filled(lim, 0.48, 0.49, 101.0)   # касание bid == L не исполняет
    assert order_filled(lim, 0.47, 0.49, 101.0)       # bid < L пробит -> исполнение
    assert order_filled(lim, 0.48, 0.48, 101.0)       # ask <= L -> исполнение

    # 3. Вход только в сбалансированном стакане 0,42–0,58, выбирается более сильная сторона (max bid).
    bal_q = {"up_bid": 0.47, "up_ask": 0.48, "down_bid": 0.52, "down_ask": 0.53}
    skew_q = {"up_bid": 0.59, "up_ask": 0.60, "down_bid": 0.40, "down_ask": 0.41}
    assert is_balanced(**bal_q)
    assert not is_balanced(**skew_q)
    act_bal = next_actions(4.5, bal_q, 100, 100, _empty_state(), [], None, 5)
    assert act_bal["place"] is not None and act_bal["place"]["side"] == "down" and act_bal["place"]["limit_px"] == 0.52
    assert act_bal["place"]["stake"] == 2.0
    act_skew = next_actions(4.5, skew_q, 100, 100, _empty_state(), [], None, 5)
    assert act_skew["place"] is None

    # 4. Токсичный импульс BTC немедленно снимает входную лимитку на падающей стороне.
    open_up = [{"id": 10, "side": "up", "limit_px": 0.47, "shares": 4.25, "role": "entry", "placed_at": 10.0}]
    act_tox = next_actions(4.0, bal_q, 100, 100, _empty_state(), open_up, toxic="up", span=5)
    assert len(act_tox["cancel"]) == 1 and act_tox["cancel"][0][0] == 10 and act_tox["place"] is None

    # 5. Запрет усреднения первой ноги до хеджа + немедленная хедж-лимитка на PAIR_MAX = 0,96.
    held = _empty_state()
    held["main_side"] = "up"
    held["window_stake"] = 2.0
    held["stake_by_side"] = {"up": 2.0}
    held["shares_by_side"] = {"up": 4.0}  # avg = 0.50 -> cap = 0.96 - 0.50 = 0.46
    q_no_ask = {"up_bid": 0.45, "up_ask": 0.46, "down_bid": 0.54, "down_ask": 0.55}
    act_h = next_actions(3.5, q_no_ask, 98, 100, held, [], None, 5)
    assert act_h["take"] is None and act_h["place"] is not None
    assert act_h["place"]["role"] == "hedge" and act_h["place"]["side"] == "down"
    assert abs(act_h["place"]["limit_px"] - 0.46) < 1e-9  # min(0.54, 0.46) = 0.46
    # Пару 0,50 + 0,45 = 0,95 (внутри 0,96, раньше 0,90 отказывало!) закрываем сразу тейкером по ask.
    q_take = {"up_bid": 0.54, "up_ask": 0.55, "down_bid": 0.44, "down_ask": 0.45}
    act_t = next_actions(3.0, q_take, 98, 100, held, [], None, 5)
    assert act_t["take"] is not None and act_t["take"]["side"] == "down" and act_t["take"]["price"] == 0.45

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
    assert abs(book.summary()["cash"] - 99) < 1e-9
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, first, "early")["kind"] == "already"
    again = [{"side": "up", "price": 0.8, "stake": 1.0, "role": "main"}]
    assert book.add_clip(1_700_000_000, "cond", "slug", tokens, again, "add2")["kind"] == "add"
    assert abs(book.summary()["cash"] - 98) < 1e-9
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

    # 11. Интеграционный прогон apply_tick: 5m отключён, 15m проходит цикл лимитка -> исполнение -> хедж -> MERGE.
    w_start = 1_700_001_200
    win5 = {"up_token": "UM5", "down_token": "DM5", "condition_id": "cm5", "slug": "btc-updown-5m-m"}
    r5 = book.apply_tick(w_start, w_start + 300, "5m", 5.0, w_start + 10.0, win5, bal_q, None)
    assert not r5["events"] and len(book.open_orders(w_start, "5m")) == 0

    win = {"up_token": "UM", "down_token": "DM", "condition_id": "cm", "slug": "btc-updown-15m-m"}
    r1 = book.apply_tick(w_start, w_start + 900, "15m", 15.0, w_start + 10.0, win, bal_q, None, write_ui_tick=True)
    assert any("place entry down" in e for e in r1["events"])
    assert len(book.open_orders(w_start, "15m")) == 1
    # Пока у 15m есть открытая входная лимитка, анти-корреляция не пускает eth-15m!
    win_eth = {"up_token": "UE", "down_token": "DE", "condition_id": "ce", "slug": "eth-updown-15m-m"}
    r_eth_blk = book.apply_tick(w_start, w_start + 900, "eth-15m", 15.0, w_start + 11.0, win_eth, bal_q, None)
    assert len(book.open_orders(w_start, "eth-15m")) == 0
    # Тик через 2 с: down_bid падает ниже 0.52 -> лимитка исполняется, сразу ставится хедж-лимитка на up.
    q_fill = {"up_bid": 0.48, "up_ask": 0.49, "down_bid": 0.51, "down_ask": 0.52}
    r2 = book.apply_tick(w_start, w_start + 900, "15m", 15.0, w_start + 12.0, win, q_fill, None)
    assert r2["filled"] and any("place hedge up" in e for e in r2["events"])
    # Тик через 5 с: up_ask падает до 0.43 -> немедленный хедж по ask и виртуальный MERGE!
    q_done = {"up_bid": 0.42, "up_ask": 0.43, "down_bid": 0.56, "down_ask": 0.57}
    r3 = book.apply_tick(w_start, w_start + 900, "15m", 15.0, w_start + 17.0, win, q_done, None)
    assert r3["filled"] and any("merge" in e for e in r3["events"])
    assert window_lock(book.window_state(w_start, "15m")) > 0
    assert len(book.open_orders(w_start, "15m")) == 0
    # После закрытия пары 15m (уже заперта, не односторонняя!) eth-15m разблокирован (при сбалансированном 0,46–0,54).
    # Но при наличии незакрытой односторонней позиции shared (U15) проверим после её закрытия:
    assert book.settle("U15", "U15")
    r_eth_ok = book.apply_tick(w_start, w_start + 900, "eth-15m", 15.0, w_start + 18.0, win_eth, bal_q, None)
    assert any("place entry down" in e for e in r_eth_ok["events"])
    # Снимем ордер eth-15m перед следующим тестом
    with book._lock, book._connect() as conn:
        conn.execute("update paper_orders set status = 'cancelled' where frame = 'eth-15m'")

    # 12. Проверка ступенчатого хеджа 0,96 -> 0,99 и стоп-продажи односторонней ноги (15m).
    held_late = _empty_state()
    held_late["first_add_ts"] = 1000.0
    held_late["window_stake"] = 2.0
    held_late["stake_by_side"] = {"down": 2.0}
    held_late["shares_by_side"] = {"down": 2.0 / 0.49}
    q_99 = {"up_bid": 0.49, "up_ask": 0.50, "down_bid": 0.49, "down_ask": 0.50}
    assert next_actions(12.0, q_99, 98, 100, held_late, [], None, 15, "15m", now=1030.0)["take"] is None
    act_99 = next_actions(12.0, q_99, 98, 100, held_late, [], None, 15, "15m", now=1095.0)
    assert act_99["take"] is not None and act_99["take"]["side"] == "up" and act_99["take"]["price"] == 0.50
    q_drop = {"up_bid": 0.75, "up_ask": 0.76, "down_bid": 0.24, "down_ask": 0.25}
    assert next_actions(12.0, q_drop, 98, 100, held_late, [], None, 15, "15m", now=1010.0)["stop_sell"] is None
    act_ss = next_actions(12.0, q_drop, 98, 100, held_late, [], None, 15, "15m", now=1020.0)
    assert act_ss["stop_sell"] is not None and act_ss["stop_sell"]["side"] == "down" and act_ss["stop_sell"]["price"] == 0.24
    # Интеграция stop-sell в apply_tick на 15m: возврат кэша, закрытие позиции и запрет повторного входа.
    w_ss = 1_700_002_100
    win_ss = {"up_token": "USS", "down_token": "DSS", "condition_id": "css", "slug": "btc-updown-15m-ss"}
    book.apply_tick(w_ss, w_ss + 900, "15m", 15.0, w_ss + 5.0, win_ss, bal_q, None)
    book.apply_tick(w_ss, w_ss + 900, "15m", 15.0, w_ss + 8.0, win_ss, q_fill, None)  # вход down @ 0.52
    cash_before_ss = book.cash()
    q_dn_drop = {"up_bid": 0.75, "up_ask": 0.76, "down_bid": 0.24, "down_ask": 0.25}
    r_ss = book.apply_tick(w_ss, w_ss + 900, "15m", 15.0, w_ss + 30.0, win_ss, q_dn_drop, None)
    assert any("stop-sell down @0.24" in e for e in r_ss["events"])
    assert book.cash() > cash_before_ss + 0.5
    assert book.window_state(w_ss, "15m")["stopped"]
    r_ss_again = book.apply_tick(w_ss, w_ss + 900, "15m", 15.0, w_ss + 40.0, win_ss, bal_q, None)
    assert not r_ss_again["events"] and len(book.open_orders(w_ss, "15m")) == 0

    report = book.summary()
    by_frame = {item["frame"]: item for item in report["windows"]}
    assert "5m" not in TRADE_FRAMES and "5m" in by_frame
    assert by_frame["1h"]["closedPnl"] == 0 and by_frame["eth-15m"]["closedPnl"] == 0
    assert by_frame["15m"]["closedPnl"] != 0
    assert abs(by_frame["15m"]["pnl"] - (by_frame["15m"]["closedPnl"] + by_frame["15m"]["openPnl"])) < 1e-9
    assert entry_stake(100, 100) == 2.0
    assert report["hedgeStake"] == 1 and report["mainStake"] >= 1
    assert "feeds" in report and "orders" in report and "split" in report
    assert report["split"]["pairedCount"] == 1


if __name__ == "__main__":
    _self_check()
    print("momoney ok")
