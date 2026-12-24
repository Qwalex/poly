"""Изолированная экспериментальная бумажная стратегия p_fair+ (реализация p_fair_ideas.md).

Полностью изолирована от /momoney (отдельная БД data/pfair.sqlite, отдельный счёт 35 $,
отдельный дашборд /pfair, нулевые записи в momoney.sqlite и без модификации app/momoney.py).

Реализованные идеи из p_fair_ideas.md на 4×1h (BTC/ETH/SOL/XRP 1h):
1.1. Мгновенный страйк spot_at_start в :00:00 (до прихода price_to_beat от Gamma, базис ~0 bps).
1.2. Кросс-импульс BTC -> альты в ToxicFlowGuard (снимает входные лимитки на ETH/SOL/XRP при импульсе BTC).
1.3. Анти-корреляция 1h (максимум 2 одновременных нехеджированных окна) + жёсткий резерв кэша под хедж.
1.4. Симуляция on-chain CTF.mergePositions: по умолчанию выключена (INSTANT_MERGE_ENABLED=False),
    как в реале кэш заперт до резолва; опциональный возврат кэша/слота — только для A/B.
2.1. Опциональные толстые хвосты Student-t (df=5) + T_eff = T + 30 с (учёт 60с Chainlink TWAP).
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
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    _root = str(Path(__file__).resolve().parent.parent)
    if _root not in sys.path:
        sys.path.insert(0, _root)

from app import momoney as base_mm
from app import momoney_feeds as feeds
from app.perf_metrics import compute_perf
from app.poly_fees import calc_taker_fee, fee_rate_for_frame, taker_sell_net_proceeds

log = logging.getLogger("pfair_v2")

START_CASH = 35.0
MIN_STAKE = base_mm.MIN_STAKE
MIN_SHARES = base_mm.MIN_SHARES
PAIR_MAX = base_mm.PAIR_MAX
PAIR_MAX_LATE = base_mm.PAIR_MAX_LATE
FAIR_MARGIN = base_mm.FAIR_MARGIN
FOK_SNIPE_EDGE = base_mm.FOK_SNIPE_EDGE
FOK_CONFIRM_SEC = base_mm.FOK_CONFIRM_SEC
STOP_CONFIRM_SEC = base_mm.STOP_CONFIRM_SEC

TRADE_FRAMES = ("1h", "eth-1h", "sol-1h", "xrp-1h")
MARKETS = (
    ("1h", "Биткоин 1 час"),
    ("eth-1h", "Эфир 1 час"),
    ("sol-1h", "Solana 1 час"),
    ("xrp-1h", "XRP 1 час"),
)

# Параметры идей из p_fair_ideas.md
SPOT_STRIKE_ENABLED = False        # Идея 1.1: ОТКЛЮЧЕНА — базис spot vs Chainlink (1–5 bps) давал 7/8 стопов (-13.70$)
SPOT_STRIKE_MAX_AGE_SEC = 30.0     # Идея 1.1 (если включить): окно захвата локального spot_at_start
SPOT_STRIKE_WARMUP_SEC = 10.0      # Идея 1.1 (если включить): пауза на старте часа
SPOT_STRIKE_ALLOW_FOK = False      # Идея 1.1 (если включить): FOK-снайп разрешён только при официальном Gamma price_to_beat
MAX_UNHEDGED_WINDOWS = 2           # Идея 1.3: не более 2 одновременных неперекрытых первых ног
INSTANT_MERGE_ENABLED = False      # Идея 1.4: реал НЕ возвращает кэш из MERGE до резолва (средства заперты до конца часа).
                                   # Включённый мгновенный MERGE был оптимистичен: открывал больше окон на 35 $, чем реальный счёт.
ONCHAIN_MERGE_GAS_USD = 0.002      # Идея 1.4: консервативный газ Polygon за CTF.mergePositions
USE_STUDENT_T = True               # Идея 2.1: толстые хвосты Student-t (df=5) + T_eff = T + 30 с
STUDENT_T_DF = 5.0
TWAP_PAD_SEC = 30.0
FREEZE_ENTRY_REASON = base_mm.FREEZE_ENTRY_REASON


def entries_frozen() -> bool:
    """Аварийная заморозка новых входов (env PFAIR_FREEZE_ENTRIES=1): ws_ticks и хедж продолжают работать."""
    return os.environ.get("PFAIR_FREEZE_ENTRIES", "0").strip().lower() in ("1", "true", "yes", "on")

PFAIR_PING_GUARD_ENABLED = os.environ.get("PFAIR_PING_GUARD", "1").strip() == "1"  # порог: MOMONEY_MAX_CLOB_PING_MS (250)

EQUITY_INTERVAL = 30.0
REST_FALLBACK_INTERVAL = 4.0

_LIVE_FAIR: dict[str, dict] = {}
_LIVE_META: dict[str, object] = {
    "btcToxic": None,
    "unhedgedCount": 0,
    "maxUnhedged": MAX_UNHEDGED_WINDOWS,
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _data_dir() -> Path:
    raw = os.getenv("DATA_DIR")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent.parent / "data"


def db_path() -> Path:
    return _data_dir() / "pfair.sqlite"


def coin_for_frame(frame: str) -> str:
    for c in ("eth", "sol", "xrp"):
        if frame.startswith(f"{c}-"):
            return c
    return "btc"


# ---------- Идея 2.1: Толстые хвосты Student-t (df=5) + T_eff = T + 30 с ----------

def student_t_cdf(z: float, df: float = STUDENT_T_DF) -> float:
    """Точная CDF распределения Стьюдента (численное интегрирование Симпсона, погрешность < 1e-6)."""
    if abs(z) < 1e-12:
        return 0.5
    az = min(abs(float(z)), 20.0)
    n = 24
    h = az / n
    c = math.exp(math.lgamma(0.5 * (df + 1.0)) - math.lgamma(0.5 * df)) / math.sqrt(df * math.pi)
    half_pow = -0.5 * (df + 1.0)
    s = c + c * ((1.0 + (az * az) / df) ** half_pow)
    for i in range(1, n):
        u = i * h
        s += (4.0 if (i & 1) else 2.0) * c * ((1.0 + (u * u) / df) ** half_pow)
    area = s * h / 3.0
    p = 0.5 + area if z > 0 else 0.5 - area
    return min(0.99, max(0.01, p))


def student_t_ppf(p: float, df: float = STUDENT_T_DF) -> float:
    """Обратная CDF распределения Стьюдента (бисекция на [-12, 12])."""
    prob = min(0.995, max(0.005, float(p)))
    lo, hi = -12.0, 12.0
    for _ in range(28):
        mid = 0.5 * (lo + hi)
        if student_t_cdf(mid, df) < prob:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def fair_prob_up_v2(
    spot: float,
    strike: float,
    sigma_1s: float,
    sec_left: float,
    min_sigma: float = 1e-6,
    use_student_t: bool = USE_STUDENT_T,
    df: float = STUDENT_T_DF,
    twap_pad: float = TWAP_PAD_SEC,
) -> float:
    """Справедливая вероятность Up: Student-t(df=5) с учётом Chainlink TWAP (T + 30 с) или Normal."""
    if not use_student_t:
        return base_mm.fair_prob_up(spot, strike, sigma_1s, sec_left, min_sigma=min_sigma)
    sig = max(float(sigma_1s), float(min_sigma))
    t_eff = max(float(sec_left) + float(twap_pad), 1.0)
    z = (float(spot) - float(strike)) / (sig * math.sqrt(t_eff))
    return student_t_cdf(z, df=df)


class CausalIVTrackerV2:
    """Каузальная 15-минутная медиана подразумеваемой σ₁с (согласована с Student-t или Normal).

    Сохраняет лучшую out-of-sample устойчивость медианы (обыгравшей быструю EWMA на тесте 1/3),
    с быстрым прогревом на холодном старте (~10 с = 5 замеров по 2 с).
    """

    def __init__(
        self,
        maxlen: int = 60,
        sample_interval: float = 15.0,
        warmup_interval: float = 2.0,
        use_student_t: bool = USE_STUDENT_T,
        df: float = STUDENT_T_DF,
        twap_pad: float = TWAP_PAD_SEC,
    ) -> None:
        self._maxlen = maxlen
        self._interval = sample_interval
        self._warmup_interval = warmup_interval
        self._use_t = use_student_t
        self._df = df
        self._twap_pad = twap_pad if use_student_t else 0.0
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
        z = student_t_ppf(up_mid, self._df) if self._use_t else base_mm.norm_ppf(up_mid)
        if (spot - strike) * z <= 0:
            return
        t_eff = max(float(sec_left) + self._twap_pad, 1.0)
        iv = abs(spot - strike) / (abs(z) * math.sqrt(t_eff))
        if spot * 5e-6 <= iv <= spot * 2e-3:
            buf = self._samples.setdefault(coin, deque(maxlen=self._maxlen))
            buf.append(iv)
            self._last_at[coin] = ts


# ---------- Идея 1.1: Мгновенный страйк spot_at_start в :00:00 ----------

class SpotStrikeTracker:
    """Фиксирует локальный spot_mid в первые секунды часа как временный страйк до ответа Gamma."""

    def __init__(
        self,
        max_capture_delay: float = SPOT_STRIKE_MAX_AGE_SEC,
        enabled: bool = SPOT_STRIKE_ENABLED,
    ) -> None:
        self._max_delay = float(max_capture_delay)
        self._enabled = bool(enabled)
        self._strikes: dict[tuple[str, int], tuple[float, float]] = {}

    def record_if_start(self, frame: str, start_ts: int, now: float, spot: float | None) -> float | None:
        key = (frame, int(start_ts))
        if key in self._strikes:
            return self._strikes[key][0]
        if spot is None or float(spot) <= 0:
            return None
        age = float(now) - float(start_ts)
        if -2.0 <= age <= self._max_delay:
            self._strikes[key] = (float(spot), float(now))
            if len(self._strikes) > 64:
                for old in sorted(self._strikes, key=lambda k: k[1])[:-32]:
                    self._strikes.pop(old, None)
            return float(spot)
        return None

    def resolve(
        self,
        frame: str,
        start_ts: int,
        now: float,
        gamma_ptb: float | None,
        spot: float | None,
    ) -> tuple[float | None, str]:
        """Возвращает (strike, source) с приоритетом официального Gamma price_to_beat над spot_at_start."""
        if gamma_ptb is not None and float(gamma_ptb) > 0:
            return float(gamma_ptb), "gamma_ptb"
        if not self._enabled:
            return None, "none"
        local = self.record_if_start(frame, start_ts, now, spot)
        if local is not None and local > 0:
            return local, "spot_at_start"
        return None, "none"


# ---------- Идея 1.2: Кросс-импульс BTC -> альты в ToxicFlowGuard ----------

def cross_coin_toxic(
    coin: str,
    own_toxic: str | None,
    btc_toxic: str | None,
) -> tuple[str | None, str | None]:
    """Для альтов (ETH/SOL/XRP) учитывает опережающий импульс BTC как защитный сигнал."""
    if own_toxic in ("up", "down"):
        return own_toxic, "own"
    if coin != "btc" and btc_toxic in ("up", "down"):
        return btc_toxic, "btc_lead"
    return None, None


def is_entry_hedgeable(
    stake: float,
    shares: float,
    entry_px: float,
    pair_max: float = PAIR_MAX,
    min_lock_usd: float = 0.05,
) -> bool:
    """Проверяет, что первая нога способна дать замок > 0 с учётом биржевого минимума хеджа MIN_STAKE (1 $).

    На минимальном лоте 5 шаров вход >= 0.79 (3.95$+) + MIN_STAKE (1.00$) >= 4.95$ -> замок невозможен/обнулён.
    При росте счёта и лота (> 5 шаров) порог автоматически расширяется сам.
    """
    px = base_mm._price(entry_px)
    if px is None or float(shares) <= 1e-9 or float(stake) <= 1e-9:
        return False
    if px >= float(pair_max) - 0.01:
        return False
    min_total_cost = float(stake) + MIN_STAKE + ONCHAIN_MERGE_GAS_USD
    return (float(shares) - min_total_cost) >= float(min_lock_usd) - 1e-9


# ---------- Изолированная бумажная книга PFairV2Book (pfair.sqlite) ----------

QUALITY_MIN_WINDOWS = 90    # на КАЖДЫЙ рынок: 1/3 проверки = n ≥ 30 (rules.md)
PROJECTION_MIN_DAYS = 7.0   # линейный прогноз день/месяц/год и APR показываем только после недели торговли


def _wilson_lower(wins: int, n: int, z: float = 1.96) -> float | None:
    if n <= 0:
        return None
    p = wins / n
    denom = 1.0 + z * z / n
    centre = p + z * z / (2.0 * n)
    margin = z * math.sqrt(p * (1.0 - p) / n + z * z / (4.0 * n * n))
    return (centre - margin) / denom


def compute_quality(history: list, eq_rows: list, start_cash: float) -> dict:
    """Честные метрики качества: PF, break-even WR, нижняя граница WR (Вильсон), MaxDD, концентрация прибыли."""
    pnls = [float(r["pnl"] or 0.0) for r in history]
    n = len(pnls)
    per_frame: dict[str, int] = {fr: 0 for fr, _ in MARKETS}
    for r in history:
        per_frame[r["frame"] or "1h"] = per_frame.get(r["frame"] or "1h", 0) + 1
    min_frame = min(per_frame.values()) if per_frame else 0
    wins = [x for x in pnls if x > 1e-9]
    losses = [x for x in pnls if x < -1e-9]
    gw, gl = sum(wins), -sum(losses)
    avg_w = gw / len(wins) if wins else 0.0
    avg_l = gl / len(losses) if losses else 0.0
    be_wr = avg_l / (avg_w + avg_l) if (avg_w + avg_l) > 1e-9 else None
    wr = len(wins) / n if n else None
    wr_lo = _wilson_lower(len(wins), n)

    peak, max_dd, max_dd_pct = None, 0.0, 0.0
    for r in eq_rows:
        v = float(r["equity"])
        peak = v if peak is None else max(peak, v)
        if peak - v > max_dd:
            max_dd, max_dd_pct = peak - v, ((peak - v) / peak * 100.0 if peak > 0 else 0.0)

    by_day: dict[str, float] = {}
    for r in history:
        day = str(r["closed_at"] or "")[:10]
        by_day[day] = by_day.get(day, 0.0) + float(r["pnl"] or 0.0)
    total = sum(pnls)
    best_day = max(by_day.values()) if by_day else 0.0
    best_share = (best_day / total * 100.0) if total > 1e-9 and by_day else None
    days_pos = sum(1 for v in by_day.values() if v > 0)

    warnings: list[str] = []
    if min_frame < QUALITY_MIN_WINDOWS:
        weakest = min(per_frame, key=per_frame.get)
        warnings.append(
            f"Выборка предварительная: у самого слабого рынка ({weakest}) {min_frame} окон из {QUALITY_MIN_WINDOWS} нужных "
            f"(n ≥ 30 на проверке 1/3 по каждому рынку)."
        )
    if wr is not None and be_wr is not None and wr_lo is not None and wr_lo < be_wr:
        warnings.append(
            f"Нижняя граница WR ({wr_lo * 100:.1f}%) ниже точки безубыточности ({be_wr * 100:.1f}%): плюс может быть случайным."
        )
    if best_share is not None and best_share > 50.0:
        warnings.append(f"{best_share:.0f}% всей прибыли дал один лучший день.")
    warnings.append("Бумага: комиссия taker учтена (maker = 0), fills по ws_ticks; проскальзывание и задержки реального исполнения не учтены.")

    return {
        "windows": n, "wins": len(wins), "losses": len(losses),
        "winRatePct": None if wr is None else round(wr * 100.0, 1),
        "winRateLoPct": None if wr_lo is None else round(wr_lo * 100.0, 1),
        "breakEvenWrPct": None if be_wr is None else round(be_wr * 100.0, 1),
        "profitFactor": None if gl <= 1e-9 else round(gw / gl, 2),
        "avgWin": round(avg_w, 3), "avgLoss": round(-avg_l, 3),
        "maxDd": round(max_dd, 2), "maxDdPct": round(max_dd_pct, 1),
        "bestDayShare": None if best_share is None else round(best_share, 1),
        "positiveDays": days_pos, "days": len(by_day),
        "minWindows": QUALITY_MIN_WINDOWS,
        "minFrameWindows": min_frame, "perFrame": per_frame,
        "preliminary": min_frame < QUALITY_MIN_WINDOWS,
        "warnings": warnings,
    }


class PFairV2Book:
    """Полностью изолированная бумажная книга для p_fair+ (собственная SQLite БД data/pfair.sqlite)."""

    def __init__(self, path: Path | None = None, instant_merge: bool = INSTANT_MERGE_ENABLED) -> None:
        self.path = Path(path) if path is not None else db_path()
        self.instant_merge = bool(instant_merge)
        self._lock = threading.Lock()
        self._pending_fok: dict[tuple[str, int], dict] = {}
        self._stop_since: dict[tuple[str, int], float] = {}
        self._init()

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly:
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=15)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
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
                create table if not exists account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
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
                  close_reason text
                );
                create table if not exists entries (
                  start_ts integer not null,
                  frame text not null,
                  kind text not null,
                  reason text not null,
                  created_at text not null,
                  primary key (start_ts, frame)
                );
                create table if not exists paper_orders (
                  id integer primary key autoincrement,
                  start_ts integer not null,
                  frame text not null,
                  side text not null,
                  limit_px real not null,
                  shares real not null,
                  role text not null,
                  placed_at real not null,
                  status text not null,
                  filled_at real,
                  fill_px real,
                  cancel_reason text not null default ''
                );
                create index if not exists idx_pf2_orders_open on paper_orders (status, frame, start_ts);
                create table if not exists equity (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  equity real not null
                );
                create table if not exists idea_events (
                  id integer primary key autoincrement,
                  ts real not null,
                  frame text not null,
                  start_ts integer not null,
                  idea text not null,
                  detail text not null default ''
                );
                create index if not exists idx_pf2_idea on idea_events (idea, ts);
                """
            )
            pos_cols = {r[1] for r in conn.execute("pragma table_info(positions)")}
            if "fee" not in pos_cols:
                conn.execute("alter table positions add column fee real not null default 0")
            conn.execute(
                "insert or ignore into account (id, cash, started_at) values (1, ?, ?)",
                (START_CASH, _now()),
            )
            if not conn.execute("select 1 from equity limit 1").fetchone():
                started = conn.execute("select started_at from account where id = 1").fetchone()["started_at"]
                conn.execute("insert into equity (observed_at, equity) values (?, ?)", (started, START_CASH))

    def _log_idea_conn(self, conn: sqlite3.Connection, now: float, frame: str, start_ts: int, idea: str, detail: str = "") -> None:
        conn.execute(
            "insert into idea_events (ts, frame, start_ts, idea, detail) values (?, ?, ?, ?, ?)",
            (float(now), frame, int(start_ts), idea, detail),
        )
        conn.execute("delete from idea_events where id < (select coalesce(max(id), 0) - 5000 from idea_events)")

    def _balances_conn(self, conn: sqlite3.Connection) -> tuple[float, float]:
        cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
        marked = 0.0
        for row in conn.execute("select shares, price, mark from positions where status = 'open'"):
            mark = row["mark"] if row["mark"] is not None else row["price"]
            marked += float(row["shares"]) * float(mark)
        return cash, cash + marked

    def _unhedged_windows_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> list[dict]:
        """Возвращает список всех открытых неперекрытых первых ног (с оценкой резерва под хедж)."""
        rows = conn.execute(
            "select frame, start_ts, side, shares, stake from positions where status = 'open' and role != 'tail'"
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
                continue  # уже собран положительный замок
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

    def _hedge_reserve_conn(
        self,
        conn: sqlite3.Connection,
        exclude_frame: str | None = None,
        exclude_start_ts: int | None = None,
    ) -> float:
        items = self._unhedged_windows_conn(conn, exclude_frame, exclude_start_ts)
        return base_mm._cents(sum(item["reserve"] for item in items))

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
            "select side, role, price, shares, stake, opened_at from positions where start_ts = ? and frame = ? and status = 'open' and role != 'tail'",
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
            "select * from paper_orders where status = 'open' and start_ts = ? and frame = ? order by id",
            (int(start_ts), frame),
        ).fetchall()
        return [dict(r) for r in rows]

    def _buy_conn(
        self,
        conn: sqlite3.Connection,
        start_ts: int,
        frame: str,
        condition_id: str,
        slug: str,
        tokens: dict[str, str],
        side: str,
        price: float,
        stake: float,
        role: str,
        taker: bool = False,
    ) -> bool:
        cash = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
        fee = calc_taker_fee(stake, price, fee_rate_for_frame(frame)) if taker else 0.0
        if cash + 1e-9 < stake + fee:
            return False
        token_id = tokens[side]
        shares = stake / price
        existing = conn.execute(
            "select * from positions where token_id = ? and status = 'open'", (token_id,)
        ).fetchone()
        if existing is not None:
            new_stake = float(existing["stake"]) + stake
            new_shares = float(existing["shares"]) + shares
            new_fee = float(existing["fee"] if "fee" in existing.keys() and existing["fee"] is not None else 0.0) + fee
            new_price = new_stake / new_shares
            conn.execute(
                "update positions set price = ?, shares = ?, stake = ?, fee = ?, mark = ? where token_id = ?",
                (new_price, new_shares, new_stake, new_fee, price, token_id),
            )
        else:
            conn.execute(
                """insert or replace into positions (
                     token_id, start_ts, frame, condition_id, slug, side, role,
                     price, shares, stake, fee, mark, opened_at, status,
                     closed_at, close_price, pnl, close_reason
                   ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, null)""",
                (
                    token_id, int(start_ts), frame, condition_id, slug, side, role,
                    price, shares, stake, fee, price, _now(),
                ),
            )
        conn.execute("update account set cash = cash - ? where id = 1", (stake + fee,))
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'add', ?, ?)
               on conflict(start_ts, frame) do update set reason = excluded.reason""",
            (int(start_ts), frame, f"{role} {side} @{price:.2f} ({stake:.2f}$)", _now()),
        )
        return True

    def _stop_sell_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str, side: str, bid_px: float) -> float | None:
        row = conn.execute(
            "select * from positions where start_ts = ? and frame = ? and side = ? and status = 'open'",
            (int(start_ts), frame, side),
        ).fetchone()
        if row is None:
            return None
        entry_fee = float(row["fee"] if "fee" in row.keys() and row["fee"] is not None else 0.0)
        proceeds, sell_fee = taker_sell_net_proceeds(float(row["shares"]), float(bid_px), fee_rate_for_frame(frame))
        pnl = proceeds - float(row["stake"]) - entry_fee
        conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
        conn.execute(
            """update positions
               set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, fee = ?, close_reason = ?, mark = ?
               where token_id = ?""",
            (_now(), bid_px, pnl, entry_fee + sell_fee, f"стоп-продажа односторонней ноги @{bid_px:.2f}", bid_px, row["token_id"]),
        )
        conn.execute(
            """update paper_orders
               set status = 'cancelled', cancel_reason = 'стоп-продажа односторонней ноги'
               where start_ts = ? and frame = ? and status = 'open'""",
            (int(start_ts), frame),
        )
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'stopped', ?, ?)
               on conflict(start_ts, frame) do update set kind = 'stopped', reason = excluded.reason""",
            (int(start_ts), frame, f"стоп-продажа {side} @{bid_px:.2f} ({pnl:+.2f}$)", _now()),
        )
        return pnl

    def _merge_conn(self, conn: sqlite3.Connection, start_ts: int, frame: str, now: float) -> float | None:
        """Идея 1.4: MERGE после замка. instant_merge=False (по умолчанию, как у реала) — кэш заперт до резолва."""
        rows = conn.execute(
            "select * from positions where start_ts = ? and frame = ? and status = 'open'",
            (int(start_ts), frame),
        ).fetchall()
        if len(rows) < 2:
            return None
        by_s = {r["side"]: r for r in rows}
        if "up" not in by_s or "down" not in by_s:
            return None
        ru, rd = by_s["up"], by_s["down"]
        su, sd = float(ru["shares"]), float(rd["shares"])
        inv = float(ru["stake"]) + float(rd["stake"])
        paired = min(su, sd)
        if paired - inv <= 1e-9:
            return None

        conn.execute(
            """update paper_orders
               set status = 'cancelled', cancel_reason = 'замок MERGE собран'
               where start_ts = ? and frame = ? and status = 'open'""",
            (int(start_ts), frame),
        )

        if not self.instant_merge:
            lock_pnl = paired - inv
            conn.execute(
                """insert into entries (start_ts, frame, kind, reason, created_at)
                   values (?, ?, 'merged', ?, ?)
                   on conflict(start_ts, frame) do update set kind = 'merged', reason = excluded.reason""",
                (int(start_ts), frame, f"виртуальный MERGE (+{lock_pnl:.2f}$)", _now()),
            )
            return lock_pnl

        # Мгновенный on-chain MERGE: сжигаем paired Up + paired Down -> paired USDC - gas.
        # Лишние шары более тяжёлой ноги (su != sd) НЕ сжигаем: оставляем открытым «хвостом» до резолва.
        proceeds = max(0.0, paired - ONCHAIN_MERGE_GAS_USD)
        stamp = _now()
        heavy = ru if su > sd + 1e-6 else (rd if sd > su + 1e-6 else None)
        tail_shares = abs(su - sd) if heavy is not None else 0.0
        tail_stake = 0.0
        tail_fee = 0.0
        ru_fee = float(ru["fee"] if "fee" in ru.keys() and ru["fee"] is not None else 0.0)
        rd_fee = float(rd["fee"] if "fee" in rd.keys() and rd["fee"] is not None else 0.0)
        if heavy is not None and tail_shares > 1e-4:
            tail_frac = tail_shares / float(heavy["shares"])
            tail_stake = float(heavy["stake"]) * tail_frac
            heavy_fee = ru_fee if heavy["token_id"] == ru["token_id"] else rd_fee
            tail_fee = heavy_fee * tail_frac
        merged_fees = (ru_fee + rd_fee) - tail_fee
        net_pnl = proceeds - (inv - tail_stake) - merged_fees
        half_pnl = net_pnl / 2.0
        conn.execute("update account set cash = cash + ? where id = 1", (proceeds,))
        for r in (ru, rd):
            is_tail_leg = heavy is not None and r["token_id"] == heavy["token_id"] and tail_shares > 1e-4
            merged_shares = paired if is_tail_leg else float(r["shares"])
            merged_stake = float(r["stake"]) - (tail_stake if is_tail_leg else 0.0)
            cpx = (merged_stake + half_pnl) / max(merged_shares, 1e-9)
            if is_tail_leg:
                r_fee = ru_fee if r["token_id"] == ru["token_id"] else rd_fee
                # Закрытая часть ноги пишется отдельной строкой, хвост остаётся открытым в исходной позиции.
                conn.execute(
                    """insert or replace into positions (
                         token_id, start_ts, frame, condition_id, slug, side, role,
                         price, shares, stake, fee, mark, opened_at, status,
                         closed_at, close_price, pnl, close_reason
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'closed', ?, ?, ?, ?)""",
                    (
                        f"{r['token_id']}#merged{int(start_ts)}", int(start_ts), frame, r["condition_id"], r["slug"],
                        r["side"], r["role"], float(r["price"]), merged_shares, merged_stake, max(0.0, r_fee - tail_fee), cpx, r["opened_at"],
                        stamp, cpx, half_pnl,
                        f"on-chain MERGE (сим., газ {ONCHAIN_MERGE_GAS_USD:.3f}$; хвост {tail_shares:.2f} шар. до резолва)",
                    ),
                )
                conn.execute(
                    "update positions set shares = ?, stake = ?, fee = ?, role = 'tail' where token_id = ?",
                    (tail_shares, tail_stake, tail_fee, r["token_id"]),
                )
                continue
            conn.execute(
                """update positions
                   set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                   where token_id = ?""",
                (stamp, cpx, half_pnl, f"on-chain MERGE (сим., газ {ONCHAIN_MERGE_GAS_USD:.3f}$)", cpx, r["token_id"]),
            )
        conn.execute(
            """insert into entries (start_ts, frame, kind, reason, created_at)
               values (?, ?, 'merged', ?, ?)
               on conflict(start_ts, frame) do update set kind = 'merged', reason = excluded.reason""",
            (int(start_ts), frame, f"on-chain MERGE (+{net_pnl:.2f}$, кэш возвращён)", stamp),
        )
        self._log_idea_conn(conn, now, frame, start_ts, "instant_merge", f"+{net_pnl:.2f}$ (вернули {proceeds:.2f}$)")
        return net_pnl

    def _snapshot_equity_conn(self, conn: sqlite3.Connection) -> None:
        _cash, equity = self._balances_conn(conn)
        conn.execute("insert into equity (observed_at, equity) values (?, ?)", (_now(), equity))
        conn.execute(
            """delete from equity
               where id != (select min(id) from equity)
                 and id not in (select id from (select id from equity order by id desc limit 50000))"""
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
        toxic_source: str | None = None,
        bad_ping: str | None = None,
        p_fair_up: float | None = None,
        strike_source: str = "gamma_ptb",
        allow_fok: bool = True,
        write_equity: bool = False,
    ) -> dict:
        """Один атомарный тик p_fair+ (FOK 60мс + лимитки + анти-корреляция <=2 ног + резерв + instant MERGE)."""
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

            state = self._window_state_conn(conn, start_ts, frame)
            open_orders = self._open_orders_conn(conn, start_ts, frame)
            filled_any = False

            if tokens and book_quotes and base_mm._invested(state) > 1e-9 and write_equity:
                for side in ("up", "down"):
                    b = base_mm._price(book_quotes.get(f"{side}_bid"))
                    a = base_mm._price(book_quotes.get(f"{side}_ask"))
                    if b is not None and a is not None:
                        conn.execute(
                            "update positions set mark = ? where token_id = ? and status = 'open'",
                            ((b + a) / 2.0, tokens[side]),
                        )

            frozen = entries_frozen()
            # 0. Честная проверка долетевшего FOK-снайпа (через 60 мс по актуальному ask).
            if (base_mm.skip_entry_hour_msk(start_ts) or frozen) and base_mm._invested(state) <= 1e-9:
                self._pending_fok.pop(win_key, None)
            pending_req = self._pending_fok.get(win_key)
            if pending_req is not None and now >= float(pending_req["arrive_at"]) - 1e-9:
                self._pending_fok.pop(win_key, None)
                fok_src_ok = SPOT_STRIKE_ALLOW_FOK or (pending_req.get("strike_source") == "gamma_ptb")
                if (
                    fok_src_ok
                    and tokens
                    and book_quotes
                    and not frozen
                    and base_mm._invested(state) <= 1e-9
                    and not state.get("skipped")
                    and not state.get("stopped")
                    and not state.get("merged")
                    and frame in TRADE_FRAMES
                    and not base_mm.skip_entry_hour_msk(start_ts)
                ):
                    other_unh = self._unhedged_windows_conn(conn, frame, start_ts)
                    if len(other_unh) >= MAX_UNHEDGED_WINDOWS:
                        self._log_idea_conn(conn, now, frame, start_ts, "anti_corr_block", "fok blocked (>=2 legs)")
                    else:
                        f_side = pending_req["side"]
                        live_ask = base_mm._price(book_quotes.get(f"{f_side}_ask"))
                        if live_ask is not None and live_ask <= float(pending_req["limit_px"]) + 1e-9:
                            cash_now, eq_now = self._balances_conn(conn)
                            other_res = base_mm._cents(sum(u["reserve"] for u in other_unh))
                            avail_entry = max(0.0, cash_now - other_res)
                            f_stake = base_mm.entry_stake(eq_now, avail_entry, live_ask)
                            if f_stake is not None:
                                own_res = base_mm.own_hedge_need(f_stake / live_ask, live_ask)
                                if avail_entry + 1e-9 < f_stake + own_res or not is_entry_hedgeable(f_stake, f_stake / live_ask, live_ask):
                                    f_stake = None
                            if f_stake is not None and self._buy_conn(
                                conn, start_ts, frame, cond, slug, tokens, f_side, live_ask, f_stake, "main", taker=True
                            ):
                                filled_any = True
                                events.append(f"snipe fok {f_side} @{live_ask:.2f} ({f_stake:.2f}$)")
                                if pending_req.get("strike_source") == "spot_at_start":
                                    self._log_idea_conn(conn, now, frame, start_ts, "spot_start_entry", f"fok {f_side} @{live_ask:.2f}")

            if filled_any:
                state = self._window_state_conn(conn, start_ts, frame)

            # 1. Консервативное исполнение открытых лимиток.
            if tokens and book_quotes and open_orders and not state.get("merged"):
                for order in open_orders:
                    side = order["side"]
                    b = book_quotes.get(f"{side}_bid")
                    a = book_quotes.get(f"{side}_ask")
                    if frozen and order["role"] == "entry":
                        conn.execute(
                            "update paper_orders set status = 'cancelled', cancel_reason = ? where id = ?",
                            (FREEZE_ENTRY_REASON, order["id"]),
                        )
                        events.append(f"frozen cancel entry {side}")
                        continue
                    if not base_mm.order_filled(order, b, a, now):
                        continue
                    fill_px = float(order["limit_px"])
                    if order["role"] == "entry" and base_mm._invested(state) > 1e-9:
                        other_s = base_mm._other(side)
                        other_sh = base_mm._shares(state, other_s)
                        if base_mm._shares(state, side) > 1e-9 or other_sh <= 1e-9:
                            conn.execute(
                                "update paper_orders set status = 'cancelled', cancel_reason = 'первая нога уже открыта' where id = ?",
                                (order["id"],),
                            )
                            continue
                        avg_other = float((state.get("stake_by_side") or {}).get(other_s) or 0) / other_sh
                        if avg_other + fill_px > PAIR_MAX + 1e-9:
                            conn.execute(
                                "update paper_orders set status = 'cancelled', cancel_reason = 'пара > 0,94' where id = ?",
                                (order["id"],),
                            )
                            continue
                    stake = max(MIN_STAKE, round(float(order["shares"]) * fill_px, 2))
                    is_first_entry = order["role"] == "entry" and base_mm._invested(state) <= 1e-9
                    if is_first_entry:
                        if not is_entry_hedgeable(stake, stake / fill_px, fill_px):
                            conn.execute(
                                "update paper_orders set status = 'cancelled', cancel_reason = 'вход нехеджируем (мин. хедж 1$)' where id = ?",
                                (order["id"],),
                            )
                            continue
                        other_unh = self._unhedged_windows_conn(conn, frame, start_ts)
                        if len(other_unh) >= MAX_UNHEDGED_WINDOWS:
                            conn.execute(
                                "update paper_orders set status = 'cancelled', cancel_reason = 'анти-корреляция 1h (≥2 открытых ног)' where id = ?",
                                (order["id"],),
                            )
                            self._log_idea_conn(conn, now, frame, start_ts, "anti_corr_block", f"fill {side} blocked")
                            continue
                        cash_now, _eq_now = self._balances_conn(conn)
                        other_res = base_mm._cents(sum(u["reserve"] for u in other_unh))
                        own_res = base_mm.own_hedge_need(stake / fill_px, fill_px)
                        if cash_now - other_res + 1e-9 < stake + own_res:
                            conn.execute(
                                "update paper_orders set status = 'cancelled', cancel_reason = 'резерв кэша под хедж' where id = ?",
                                (order["id"],),
                            )
                            continue
                    pos_role = "main" if is_first_entry else "hedge"
                    if self._buy_conn(conn, start_ts, frame, cond, slug, tokens, side, fill_px, stake, pos_role):
                        conn.execute(
                            "update paper_orders set status = 'filled', filled_at = ?, fill_px = ? where id = ?",
                            (now, fill_px, order["id"]),
                        )
                        filled_any = True
                        events.append(f"fill {order['role']} {side} @{fill_px:.2f} ({stake:.2f}$)")
                        if is_first_entry and strike_source == "spot_at_start":
                            self._log_idea_conn(conn, now, frame, start_ts, "spot_start_entry", f"limit {side} @{fill_px:.2f}")
                        state = self._window_state_conn(conn, start_ts, frame)
                        if base_mm.window_lock(state) > 1e-9:
                            m_pnl = self._merge_conn(conn, start_ts, frame, now)
                            if m_pnl is not None:
                                events.append(f"instant merge {m_pnl:+.2f}$")
                                state = self._window_state_conn(conn, start_ts, frame)
                                break
                    else:
                        conn.execute(
                            "update paper_orders set status = 'cancelled', cancel_reason = 'недостаточно свободных средств' where id = ?",
                            (order["id"],),
                        )

            if filled_any:
                state = self._window_state_conn(conn, start_ts, frame)
                open_orders = self._open_orders_conn(conn, start_ts, frame)

            cash, equity = self._balances_conn(conn)

            # 2. Решения fair_maker + анти-корреляция 1h + кросс-токсичность BTC + резерв хеджа.
            if tokens and book_quotes and not state.get("merged"):
                inv_now = base_mm._invested(state)
                other_unh = self._unhedged_windows_conn(conn, frame, start_ts) if inv_now <= 1e-9 else []
                other_res = base_mm._cents(sum(u["reserve"] for u in other_unh)) if inv_now <= 1e-9 else 0.0
                avail_decision = max(0.0, cash - other_res) if inv_now <= 1e-9 else cash
                anti_corr_full = inv_now <= 1e-9 and len(other_unh) >= MAX_UNHEDGED_WINDOWS
                # Идея 1.1: если spot_at_start отключён — блокируем любые входы до Gamma price_to_beat;
                # если включён — запрещаем FOK-снайп и выдерживаем первые SPOT_STRIKE_WARMUP_SEC окна.
                effective_allow_fok = bool(allow_fok and (SPOT_STRIKE_ALLOW_FOK or strike_source == "gamma_ptb"))
                spot_start_blocked = (
                    strike_source == "spot_at_start"
                    and (
                        (not SPOT_STRIKE_ENABLED)
                        or ((float(now) - float(start_ts)) < SPOT_STRIKE_WARMUP_SEC - 1e-9)
                    )
                )

                actions = base_mm.next_actions_fair(
                    mins_left, book_quotes, avail_decision, equity, state, open_orders,
                    p_fair_up, toxic, span, frame, now, bad_ping, allow_fok=effective_allow_fok,
                    start_ts=start_ts,
                )

                # Телеметрия идеи 1.2: фиксируем, когда именно кросс-импульс BTC снял входную лимитку на альте!
                if toxic_source == "btc_lead" and toxic is not None:
                    for oid, reason in actions["cancel"]:
                        if "токсич" in reason.lower() or "импульс" in reason.lower():
                            self._log_idea_conn(conn, now, frame, start_ts, "btc_lead_cancel", f"btc->cancel {toxic}")
                            break

                if inv_now <= 1e-9 and spot_start_blocked:
                    actions["snipe"] = None
                    actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], "ждём официальный Gamma price_to_beat"))

                if inv_now <= 1e-9 and frozen:
                    actions["snipe"] = None
                    actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    for order in open_orders:
                        if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                            actions["cancel"].append((order["id"], FREEZE_ENTRY_REASON))

                if frame not in TRADE_FRAMES or anti_corr_full:
                    had_entry_intent = (actions["snipe"] is not None) or any(
                        p.get("role") == "entry" for p in (actions.get("places") or [])
                    )
                    actions["snipe"] = None
                    actions["places"] = [p for p in (actions.get("places") or []) if p.get("role") != "entry"]
                    actions["place"] = actions["places"][0] if actions["places"] else None
                    if anti_corr_full:
                        cancelled_any = False
                        for order in open_orders:
                            if order.get("role") == "entry" and not any(oid == order["id"] for oid, _ in actions["cancel"]):
                                actions["cancel"].append((order["id"], "анти-корреляция 1h (≥2 открытых ног)"))
                                cancelled_any = True
                        if cancelled_any:
                            self._log_idea_conn(conn, now, frame, start_ts, "anti_corr_block", "cancelled entry (>=2 legs)")
                        elif had_entry_intent and not open_orders:
                            # Чтобы не спамить на каждом тике, логируем блок не чаще 1 раза на окно/минуту
                            recent_blk = conn.execute(
                                "select 1 from idea_events where idea = 'anti_corr_block' and frame = ? and start_ts = ? and ts > ? limit 1",
                                (frame, int(start_ts), now - 60.0),
                            ).fetchone()
                            if recent_blk is None:
                                self._log_idea_conn(conn, now, frame, start_ts, "anti_corr_block", "entry deferred (>=2 legs)")

                # Резерв кэша под собственный хедж + защита от нехеджируемых входов (>= 0.79 на 5 шарах)
                if inv_now <= 1e-9:
                    if actions["snipe"] is not None:
                        sn_c = actions["snipe"]
                        sn_need = float(sn_c["stake"]) + base_mm.own_hedge_need(float(sn_c["shares"]), float(sn_c["limit_px"]))
                        if (
                            avail_decision + 1e-9 < sn_need
                            or not is_entry_hedgeable(float(sn_c["stake"]), float(sn_c["shares"]), float(sn_c["limit_px"]))
                        ):
                            actions["snipe"] = None
                    kept = []
                    for p in actions.get("places") or []:
                        if p.get("role") == "entry":
                            p_need = float(p["stake"]) + base_mm.own_hedge_need(float(p["shares"]), float(p["limit_px"]))
                            if (
                                avail_decision + 1e-9 < p_need
                                or not is_entry_hedgeable(float(p["stake"]), float(p["shares"]), float(p["limit_px"]))
                            ):
                                continue
                        kept.append(p)
                    actions["places"] = kept
                    actions["place"] = kept[0] if kept else None
                    for order in open_orders:
                        if order.get("role") != "entry":
                            continue
                        if any(oid == order["id"] for oid, _ in actions["cancel"]):
                            continue
                        o_stake = max(MIN_STAKE, round(float(order["shares"]) * float(order["limit_px"]), 2))
                        o_sh = o_stake / float(order["limit_px"])
                        o_need = o_stake + base_mm.own_hedge_need(o_sh, float(order["limit_px"]))
                        if not is_entry_hedgeable(o_stake, o_sh, float(order["limit_px"])):
                            actions["cancel"].append((order["id"], "вход нехеджируем (мин. хедж 1$)"))
                        elif avail_decision + 1e-9 < o_need:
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

                for oid, reason in actions["cancel"]:
                    conn.execute(
                        "update paper_orders set status = 'cancelled', cancel_reason = ? where id = ? and status = 'open'",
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
                        "insert or ignore into entries (start_ts, frame, kind, reason, created_at) values (?, ?, 'skip', ?, ?)",
                        (int(start_ts), frame, actions["skip"], _now()),
                    )
                    events.append("skip")
                if actions["snipe"] is not None and win_key not in self._pending_fok:
                    sn = actions["snipe"]
                    self._pending_fok[win_key] = {
                        "side": sn["side"],
                        "limit_px": sn["limit_px"],
                        "p_fair": sn["p_fair"],
                        "strike_source": strike_source,
                        "arrive_at": now + FOK_CONFIRM_SEC,
                    }
                    events.append(f"queue fok {sn['side']} <={sn['limit_px']:.2f} ({strike_source})")
                if actions["take"] is not None:
                    leg = actions["take"]
                    if self._buy_conn(conn, start_ts, frame, cond, slug, tokens, leg["side"], leg["price"], leg["stake"], "hedge", taker=True):
                        filled_any = True
                        events.append(f"taker hedge {leg['side']} @{leg['price']:.2f} ({leg['stake']:.2f}$)")
                        state = self._window_state_conn(conn, start_ts, frame)
                        if base_mm.window_lock(state) > 1e-9:
                            m_pnl = self._merge_conn(conn, start_ts, frame, now)
                            if m_pnl is not None:
                                events.append(f"instant merge {m_pnl:+.2f}$")
                elif actions["merge"] and not state.get("merged"):
                    m_pnl = self._merge_conn(conn, start_ts, frame, now)
                    if m_pnl is not None:
                        filled_any = True
                        events.append(f"instant merge {m_pnl:+.2f}$")
                for p in actions.get("places") or []:
                    conn.execute(
                        """insert into paper_orders (
                             start_ts, frame, side, limit_px, shares, role, placed_at, status
                           ) values (?, ?, ?, ?, ?, ?, ?, 'open')""",
                        (int(start_ts), frame, p["side"], p["limit_px"], p["shares"], p["role"], now),
                    )
                    events.append(f"place {p['role']} {p['side']} @{p['limit_px']:.2f}")

            if write_equity or filled_any:
                self._snapshot_equity_conn(conn)

            _LIVE_META["unhedgedCount"] = len(self._unhedged_windows_conn(conn))

        return {"events": events, "filled": filled_any}

    def open_positions(self) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            return [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]

    def open_orders(self, start_ts: int, frame: str) -> list[dict]:
        with self._lock, self._connect(readonly=True) as conn:
            return self._open_orders_conn(conn, start_ts, frame)

    def window_state(self, start_ts: int, frame: str) -> dict:
        with self._lock, self._connect(readonly=True) as conn:
            return self._window_state_conn(conn, start_ts, frame)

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

    def _compute_split_conn(self, conn: sqlite3.Connection) -> dict:
        rows = conn.execute(
            """select start_ts, frame,
                      count(distinct side) as sides,
                      sum(pnl) as pnl
               from positions
               where status = 'closed'
               group by start_ts, frame"""
        ).fetchall()
        empty = lambda: {"pairedCount": 0, "pairedPnl": 0.0, "oneSidedCount": 0, "oneSidedPnl": 0.0, "totalPnl": 0.0}
        tot = empty()
        by_frame: dict[str, dict] = {fr: empty() for fr, _ in MARKETS}
        for r in rows:
            fr = r["frame"] or "1h"
            b = by_frame.setdefault(fr, empty())
            pnl = float(r["pnl"] or 0.0)
            paired = int(r["sides"] or 0) >= 2
            for tgt in (tot, b):
                tgt["totalPnl"] += pnl
                if paired:
                    tgt["pairedCount"] += 1
                    tgt["pairedPnl"] += pnl
                else:
                    tgt["oneSidedCount"] += 1
                    tgt["oneSidedPnl"] += pnl
        # Округляем один раз в конце: пошаговое round() давало дрейф (+0,46 $ на 238 сделках).
        for tgt in (tot, *by_frame.values()):
            for key in ("totalPnl", "pairedPnl", "oneSidedPnl"):
                tgt[key] = round(tgt[key], 2)
        tot["byFrame"] = by_frame
        return tot

    def _read_baseline_momoney(self) -> dict | None:
        """Read-only срез базового /momoney для A/B сравнения на дашборде (никаких записей/локов)."""
        mo_path = _data_dir() / "momoney.sqlite"
        if not mo_path.exists():
            return None
        try:
            with sqlite3.connect(f"file:{mo_path}?mode=ro", uri=True, timeout=3) as mconn:
                mconn.row_factory = sqlite3.Row
                acc = mconn.execute("select cash, started_at from account where id = 1").fetchone()
                if acc is None:
                    return None
                cash = float(acc["cash"])
                marked = 0.0
                open_cnt = 0
                for row in mconn.execute("select shares, price, mark from positions where status = 'open'"):
                    open_cnt += 1
                    mk = row["mark"] if row["mark"] is not None else row["price"]
                    marked += float(row["shares"]) * float(mk)
                eq = cash + marked
                closed = mconn.execute(
                    """select count(*) as n,
                              sum(case when sides >= 2 then 1 else 0 end) as paired,
                              sum(case when sides < 2 then 1 else 0 end) as one_sided,
                              coalesce(sum(pnl), 0) as pnl
                       from (
                         select start_ts, frame, count(distinct side) as sides, sum(pnl) as pnl
                         from positions where status = 'closed' group by start_ts, frame
                       )"""
                ).fetchone()
                return {
                    "start": base_mm.START_CASH,
                    "equity": round(eq, 2),
                    "pnl": round(eq - base_mm.START_CASH, 2),
                    "openPositions": open_cnt,
                    "pairedCount": int(closed["paired"] or 0),
                    "oneSidedCount": int(closed["one_sided"] or 0),
                    "closedPnl": round(float(closed["pnl"] or 0.0), 2),
                    "startedAt": acc["started_at"],
                }
        except Exception:
            return None

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            acc = conn.execute("select cash, started_at from account where id = 1").fetchone()
            cash = float(acc["cash"])
            started = acc["started_at"]
            unhedged = self._unhedged_windows_conn(conn)
            hedge_reserve = base_mm._cents(sum(u["reserve"] for u in unhedged))
            fees_paid = float(conn.execute("select coalesce(sum(fee), 0) from positions").fetchone()[0] or 0.0)
            opened = conn.execute("select * from positions where status = 'open' order by opened_at").fetchall()
            closed = conn.execute(
                "select * from positions where status = 'closed' order by closed_at desc limit 40"
            ).fetchall()
            recent = conn.execute(
                "select * from entries order by start_ts desc limit 24"
            ).fetchall()
            history = conn.execute(
                """select start_ts, frame, max(closed_at) as closed_at,
                          sum(pnl) as pnl, count(distinct side) as sides
                   from positions
                   where status = 'closed' and closed_at is not null
                   group by start_ts, frame
                   order by max(closed_at)"""
            ).fetchall()
            eq_rows = conn.execute("select observed_at, equity from equity order by id").fetchall()
            open_orders = [
                dict(r)
                for r in conn.execute(
                    "select * from paper_orders where status = 'open' order by frame, placed_at desc"
                ).fetchall()
            ]
            split = self._compute_split_conn(conn)
            closed_pnl = {
                row["frame"] or "1h": float(row["pnl"] or 0)
                for row in conn.execute("select frame, sum(pnl) as pnl from positions where status = 'closed' group by frame")
            }
            idea_counts = {
                row["idea"]: int(row["n"])
                for row in conn.execute("select idea, count(*) as n from idea_events group by idea")
            }
            idea_recent = [
                dict(r)
                for r in conn.execute("select ts, frame, start_ts, idea, detail from idea_events order by id desc limit 20").fetchall()
            ]

        equity = cash
        open_rows = []
        floating: dict[str, float] = {}
        for row in opened:
            item = dict(row)
            mark = item["mark"] if item["mark"] is not None else item["price"]
            value = float(item["shares"]) * float(mark)
            pos_fee = float(item.get("fee") or 0.0)
            item["value"] = round(value, 4)
            item["pnl"] = round(value - float(item["stake"]) - pos_fee, 4)
            equity += value
            open_rows.append(item)
            fr = item.get("frame") or "1h"
            floating[fr] = floating.get(fr, 0.0) + item["pnl"]

        markets_view = []
        for fr, label in MARKETS:
            cp = closed_pnl.get(fr, 0.0)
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

        quality = compute_quality(history, eq_rows, START_CASH)
        perf = compute_perf(START_CASH, equity - START_CASH, started)
        # Линейная экстраполяция за 2–3 дня (APR +5500%, «год +1900 $») вводит в заблуждение — прячем до недели торговли.
        perf["projectionHidden"] = bool(
            quality["preliminary"] or float(perf.get("days") or 0.0) < PROJECTION_MIN_DAYS
        )
        if perf["projectionHidden"]:
            perf["projectionNote"] = (
                f"прогноз скрыт: у слабейшего рынка {quality['minFrameWindows']} из {QUALITY_MIN_WINDOWS} окон, "
                f"{float(perf.get('days') or 0.0):.1f} из {PROJECTION_MIN_DAYS:.0f} дн."
            )

        if eq_rows:
            if len(eq_rows) > 2000:
                head, tail = eq_rows[:-1000], eq_rows[-1000:]
                step = max(1, len(head) // 1000)
                sampled = [head[0]] + head[1::step] + tail
            else:
                sampled = eq_rows
            curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 4)} for r in sampled]
        else:
            curve = [{"observed_at": started, "equity": START_CASH}]
        now_iso = _now()
        if not curve or curve[-1]["observed_at"] != now_iso or abs(curve[-1]["equity"] - equity) > 1e-4:
            curve.append({"observed_at": now_iso, "equity": round(equity, 4)})

        markers = [
            {
                "observed_at": r["closed_at"],
                "frame": r["frame"] or "1h",
                "pnl": round(float(r["pnl"] or 0), 2),
                "paired": int(r["sides"] or 0) >= 2,
            }
            for r in history
        ]

        return {
            "strategy": "pfair_v2",
            "config": {
                "spotAtStart": SPOT_STRIKE_ENABLED,
                "spotStartWarmupSec": SPOT_STRIKE_WARMUP_SEC,
                "spotStartAllowFok": SPOT_STRIKE_ALLOW_FOK,
                "btcLeadToxic": True,
                "maxUnhedged": MAX_UNHEDGED_WINDOWS,
                "instantMerge": self.instant_merge,
                "mergeGasUsd": ONCHAIN_MERGE_GAS_USD,
                "useStudentT": USE_STUDENT_T,
                "studentTDf": STUDENT_T_DF if USE_STUDENT_T else None,
                "twapPadSec": TWAP_PAD_SEC if USE_STUDENT_T else 0.0,
            },
            "start": START_CASH,
            "cash": round(cash, 4),
            "feesPaid": round(fees_paid, 4),
            "hedgeReserve": round(hedge_reserve, 2),
            "freeCash": round(max(0.0, cash - hedge_reserve), 4),
            "equity": round(equity, 4),
            "perf": perf,
            "quality": quality,
            "mainStake": base_mm._cents(max(MIN_STAKE, 2.0 * equity / 100.0, MIN_SHARES * 0.50)),
            "unhedgedCount": len(unhedged),
            "maxUnhedged": MAX_UNHEDGED_WINDOWS,
            "markets": markets_view,
            "open": open_rows,
            "closed": [dict(r) for r in closed],
            "recent": [dict(r) for r in recent],
            "orders": open_orders,
            "curve": curve,
            "markers": markers,
            "split": split,
            "fair": dict(_LIVE_FAIR),
            "meta": dict(_LIVE_META),
            "ideas": {
                "counts": {
                    "spot_start_entry": idea_counts.get("spot_start_entry", 0),
                    "btc_lead_cancel": idea_counts.get("btc_lead_cancel", 0),
                    "anti_corr_block": idea_counts.get("anti_corr_block", 0),
                    "instant_merge": idea_counts.get("instant_merge", 0),
                },
                "recent": idea_recent,
            },
            "baseline": self._read_baseline_momoney(),
            "feeds": feeds.hub.status(),
            "entriesFrozen": entries_frozen(),
        }


# ---------- Фоновый цикл pfair_v2 (читает общий feeds.hub read-only, не мешает momoney!) ----------

class _LoopState:
    def __init__(self) -> None:
        self.events: dict[tuple[str, int], dict] = {}
        self.event_try: dict[tuple[str, int], float] = {}
        self.rest_at: dict[str, float] = {}
        self.rest_quotes: dict[str, dict] = {}
        self.last_sig: dict[str, tuple] = {}
        self.last_tick_at: dict[str, float] = {}
        self.equity_at: float = 0.0
        self.settle_at: float = 0.0
        self.mid_at: float = 0.0
        self.strikes = SpotStrikeTracker()
        self.iv = CausalIVTrackerV2(use_student_t=USE_STUDENT_T, df=STUDENT_T_DF, twap_pad=TWAP_PAD_SEC)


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
        return cached
    if window and window.get("up_token") and window.get("down_token"):
        runtime.events[key] = window
        if len(runtime.events) > 32:
            for old in sorted(runtime.events, key=lambda item: item[1])[:-16]:
                runtime.events.pop(old, None)
        return window
    return cached


async def _quotes_for(client, runtime: _LoopState, frame: str, window: dict | None, now: float) -> dict | None:
    if not window or not window.get("up_token") or not window.get("down_token"):
        return None
    uq = feeds.hub.clob_quote(window["up_token"], now)
    dq = feeds.hub.clob_quote(window["down_token"], now)
    if uq is not None and dq is not None:
        return {
            "up_bid": uq["bid"], "up_ask": uq["ask"],
            "down_bid": dq["bid"], "down_ask": dq["ask"],
        }
    if now - runtime.rest_at.get(frame, 0.0) < REST_FALLBACK_INTERVAL:
        return runtime.rest_quotes.get(frame)
    runtime.rest_at[frame] = now
    try:
        books = await client.books([window["up_token"], window["down_token"]])
    except Exception:
        return runtime.rest_quotes.get(frame)
    ub = base_mm._best(books.get(window["up_token"]), "bid")
    ua = base_mm._best(books.get(window["up_token"]), "ask")
    db = base_mm._best(books.get(window["down_token"]), "bid")
    da = base_mm._best(books.get(window["down_token"]), "ask")
    if None in (ub, ua, db, da):
        return None
    q = {"up_bid": ub, "up_ask": ua, "down_bid": db, "down_ask": da}
    runtime.rest_quotes[frame] = q
    return q


async def _settle_expired(client, book: PFairV2Book, runtime: _LoopState, now: float) -> None:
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
        if cond and now >= int(r.get("start_ts") or 0) + 3600 + 2:
            expired_by_cond.setdefault(cond, []).append(r)
    if not expired_by_cond:
        return
    settled_items: list[tuple[str, str]] = []
    for cond, rows in expired_by_cond.items():
        try:
            winner = await client.resolved_token(cond)
        except Exception:
            log.warning("p_fair+: ошибка resolved_token(%s)", cond[:16], exc_info=True)
            continue
        if winner:
            for r in rows:
                settled_items.append((r["token_id"], winner))
    if settled_items:
        n = await asyncio.to_thread(book.settle_batch, settled_items)
        if n:
            log.info("p_fair+: закрыто %d позиций после end_ts", n)


async def run_loop(resolve) -> None:
    """Независимый фоновый цикл p_fair+. Читает feeds.hub строго read-only и НЕ трогает wake/momoney."""
    del resolve
    from app.assets import ASSETS, frame_for
    from app.polymarket import PolymarketClient
    from app.timeframes import TF_1H

    book = PFairV2Book()
    client = PolymarketClient()
    runtime = _LoopState()
    feeds.hub.start()  # идемпотентно; подпиской управляет momoney_loop

    frames = [TF_1H]
    for ak in ("eth", "sol", "xrp"):
        asset = next((a for a in ASSETS if a.key == ak), None)
        if asset is not None and "1h" in asset.frames:
            frames.append(frame_for(asset, "1h"))

    log.info(
        "p_fair+: запущен изолированный тест на %.0f $ (рынки: %s; maxUnhedged=%d; instantMerge=%s; studentT=%s)",
        START_CASH, ", ".join(f.key for f in frames), MAX_UNHEDGED_WINDOWS, INSTANT_MERGE_ENABLED, USE_STUDENT_T,
    )

    wake_mirror = feeds.hub.wake.mirror  # событие-зеркало: momoney сбрасывает свой wake, p_fair+ — свой
    while True:
        # Событийный режим вместо жёсткого sleep(0.10): тик по любому движению стакана/спота.
        pending = any(k[0] in TRADE_FRAMES for k in book._pending_fok)
        try:
            await asyncio.wait_for(wake_mirror.wait(), timeout=0.02 if pending else 0.2)
        except asyncio.TimeoutError:
            pass
        wake_mirror.clear()
        await asyncio.sleep(0.01)
        now = time.time()

        if now - runtime.settle_at >= 5.0:
            runtime.settle_at = now
            try:
                await _settle_expired(client, book, runtime, now)
            except Exception:
                log.warning("p_fair+: ошибка settle", exc_info=True)

        write_equity = (now - runtime.equity_at) >= EQUITY_INTERVAL
        if write_equity:
            runtime.equity_at = now

        btc_toxic = feeds.hub.toxic("btc")
        _LIVE_META["btcToxic"] = btc_toxic
        # Собственный ping-guard p_fair+ (не зависит от MOMONEY_PING_GUARD): блокирует новые входы/FOK, хедж не трогает.
        bad_ping = feeds.hub.ping_alert_reason() if PFAIR_PING_GUARD_ENABLED else feeds.hub.bad_ping_reason()

        for tf in frames:
            try:
                start = tf.window_start(now)
                end = start + tf.window
                coin = coin_for_frame(tf.key)
                spot_mid = feeds.hub.spot_mid(coin)
                win = await _load_window(client, runtime, tf, start, now)
                quotes = await _quotes_for(client, runtime, tf.key, win, now)
                if quotes is None:
                    continue

                # Идея 1.1: мгновенный страйк spot_at_start до ответа Gamma
                strike, strike_src = runtime.strikes.resolve(
                    tf.key, start, now, (win or {}).get("price_to_beat"), spot_mid
                )
                # Идея 1.2: кросс-токсичность BTC -> альты
                tox, tox_src = cross_coin_toxic(coin, feeds.hub.toxic(coin), btc_toxic)

                # Не дергаем SQLite вхолостую, если стакан/спот не менялись и нет летящего FOK
                spot_ready = (strike_src == "gamma_ptb") or ((now - start) >= SPOT_STRIKE_WARMUP_SEC)
                sig_tuple = (
                    start,
                    quotes["up_bid"], quotes["up_ask"], quotes["down_bid"], quotes["down_ask"],
                    round(spot_mid, 4) if spot_mid is not None else None,
                    tox,
                    strike_src,
                    spot_ready,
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
                        p_fair_up = fair_prob_up_v2(
                            spot_mid, strike, sig, sec_left,
                            min_sigma=max(1e-6, spot_mid * 5e-6),
                            use_student_t=USE_STUDENT_T,
                            df=STUDENT_T_DF,
                            twap_pad=TWAP_PAD_SEC,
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
                    log.info("p_fair+ %s %s: %s", tf.key, start, "; ".join(res["events"]))
            except Exception:
                log.warning("p_fair+: ошибка шага %s", tf.key, exc_info=True)


def _self_check() -> None:
    import tempfile

    # 1. Student-t CDF / PPF симметрия и толстые хвосты vs Normal
    assert abs(student_t_cdf(0.0, 5.0) - 0.5) < 1e-9
    assert abs(student_t_ppf(student_t_cdf(1.75, 5.0), 5.0) - 1.75) < 1e-4
    # При z=2.5 Student-t даёт заметно более толстый хвост (меньше уверенность), чем Normal!
    p_n = base_mm.fair_prob_up(50250.0, 50000.0, 2.5, 1600.0)
    p_t = fair_prob_up_v2(50250.0, 50000.0, 2.5, 1600.0, use_student_t=True, df=5.0, twap_pad=30.0)
    assert p_t < p_n and 0.90 < p_t < 0.99

    # 2. Идея 1.1: SpotStrikeTracker — по умолчанию отключена (только официальный Gamma price_to_beat)
    st_off = SpotStrikeTracker(max_capture_delay=30.0)
    assert st_off.resolve("1h", 1_700_000_000, 1_700_000_003.0, None, 48000.0) == (None, "none")
    assert st_off.resolve("1h", 1_700_000_000, 1_700_000_090.0, 48001.5, 48050.0) == (48001.5, "gamma_ptb")
    st_tr = SpotStrikeTracker(max_capture_delay=30.0, enabled=True)
    k1, s1 = st_tr.resolve("1h", 1_700_000_000, 1_700_000_003.0, None, 48000.0)
    assert k1 == 48000.0 and s1 == "spot_at_start"
    k2, s2 = st_tr.resolve("1h", 1_700_000_000, 1_700_000_090.0, 48001.5, 48050.0)
    assert k2 == 48001.5 and s2 == "gamma_ptb"
    # Поздний старт без Gamma не выдумывает ложный страйк
    k3, s3 = st_tr.resolve("eth-1h", 1_700_000_000, 1_700_000_600.0, None, 1500.0)
    assert k3 is None and s3 == "none"

    # 3. Идея 1.2: кросс-токсичность BTC -> альты
    assert cross_coin_toxic("eth", None, "down") == ("down", "btc_lead")
    assert cross_coin_toxic("eth", "up", "down") == ("up", "own")
    assert cross_coin_toxic("btc", None, "down") == (None, None)

    # 4. Идеи 1.3 (анти-корреляция <= 2 ног) + 1.4 (мгновенный on-chain MERGE) + резерв хеджа
    folder = Path(tempfile.mkdtemp())
    book = PFairV2Book(folder / "pfair.sqlite", instant_merge=True)
    ws = 1_700_003_600
    q_eq = {"up_bid": 0.50, "up_ask": 0.51, "down_bid": 0.49, "down_ask": 0.50}
    q_up_fill = {"up_bid": 0.46, "up_ask": 0.47, "down_bid": 0.52, "down_ask": 0.53}
    q_dn_hedge = {"up_bid": 0.52, "up_ask": 0.53, "down_bid": 0.46, "down_ask": 0.47}

    w1 = {"up_token": "U1", "down_token": "D1", "condition_id": "c1", "slug": "btc-1h"}
    w2 = {"up_token": "U2", "down_token": "D2", "condition_id": "c2", "slug": "eth-1h"}
    w3 = {"up_token": "U3", "down_token": "D3", "condition_id": "c3", "slug": "sol-1h"}

    # При отключённом spot_at_start любые входы на нём заблокированы (даже после 10 с)
    r_spot = book.apply_tick(ws, ws + 3600, "1h", 60.0, ws + 15.0, w1, q_eq, None, None, None, 0.50, "spot_at_start", True)
    assert not r_spot["events"] and len(book.open_orders(ws, "1h")) == 0

    # На официальном gamma_ptb открываем 1-ю ногу на 1h и на eth-1h -> 2 нехеджированных окна!
    book.apply_tick(ws, ws + 3600, "1h", 60.0, ws + 11.0, w1, q_eq, None, None, None, 0.50, "gamma_ptb", True)
    r1 = book.apply_tick(ws, ws + 3600, "1h", 60.0, ws + 13.0, w1, q_up_fill, None, None, None, 0.50, "gamma_ptb", True)
    assert r1["filled"]

    book.apply_tick(ws, ws + 3600, "eth-1h", 60.0, ws + 5.0, w2, q_eq, None, None, None, 0.50, "gamma_ptb", True)
    r2 = book.apply_tick(ws, ws + 3600, "eth-1h", 60.0, ws + 7.0, w2, q_up_fill, None, None, None, 0.50, "gamma_ptb", True)
    assert r2["filled"]
    assert book.summary()["unhedgedCount"] == 2

    # 3-е окно (sol-1h) БЛОКИРУЕТСЯ анти-корреляцией (2 из 2 слотов заняты)!
    r3 = book.apply_tick(ws, ws + 3600, "sol-1h", 60.0, ws + 14.0, w3, q_eq, None, None, None, 0.50, "gamma_ptb", True)
    assert not any("place entry" in e for e in r3["events"]) and len(book.open_orders(ws, "sol-1h")) == 0
    assert book.summary()["ideas"]["counts"]["anti_corr_block"] >= 1

    # Как только 1h добирает хедж -> срабатывает мгновенный on-chain MERGE (кэш и слот СРАЗУ освобождаются)!
    cash_before_merge = book.summary()["cash"]
    r1_m = book.apply_tick(ws, ws + 3600, "1h", 60.0, ws + 16.0, w1, q_dn_hedge, None, None, None, 0.50, "gamma_ptb", True)
    assert r1_m["filled"] and any("instant merge" in e for e in r1_m["events"])
    s_after = book.summary()
    assert s_after["unhedgedCount"] == 1
    assert s_after["cash"] > cash_before_merge + 2.0  # $5.00 - $0.002 вернулось в кэш!
    assert s_after["ideas"]["counts"]["instant_merge"] == 1
    assert s_after["split"]["pairedCount"] == 1 and s_after["split"]["pairedPnl"] > 0

    # Теперь sol-1h СРАЗУ получает разрешение на вход!
    r3_ok = book.apply_tick(ws, ws + 3600, "sol-1h", 60.0, ws + 18.0, w3, q_eq, None, None, None, 0.50, "gamma_ptb", True)
    assert any("place entry" in e for e in r3_ok["events"])

    # Кросс-токсичность BTC снимает входную лимитку на падающей стороне sol-1h
    r3_tox = book.apply_tick(ws, ws + 3600, "sol-1h", 60.0, ws + 19.0, w3, q_eq, "down", "btc_lead", None, 0.50, "gamma_ptb", True)
    assert all(o["side"] != "down" for o in book.open_orders(ws, "sol-1h"))
    assert book.summary()["ideas"]["counts"]["btc_lead_cancel"] >= 1

    print("pfair_v2 ok")


if __name__ == "__main__":
    _self_check()
