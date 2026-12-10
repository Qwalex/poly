"""Три оценки вероятности Up: рынок, историческая частота, логистическая модель.

Модель учится на всех закрытых окнах, кроме последних дней режима (у 5m — 7); они — проверка (Brier score).
Признаки считаются по барам из минутных свечей Binance одинаково для обучения и для живого прогноза.
Длина бара зависит от режима (`Timeframe.bar`): у 5m это сами минутные свечи, у старших режимов —
агрегаты, чтобы на окно приходилось примерно столько же баров. Ход цены и сигма остаются на этом баре.
RSI, Боллинджер и MACD на часе и дне считаются по более длинному бару (`Timeframe.indicator_bar`):
час — по часовым свечам, день — по дневным. На 5m и 15m шаг индикатора совпадает с баром модели.
"""

from __future__ import annotations

import logging
import math
import sqlite3
import time
from dataclasses import dataclass

import numpy as np

from app import db
from app.i18n import tr
from app.timeframes import TF_5M, Timeframe

log = logging.getLogger(__name__)

TEST_DAYS = 7    # перекос цены Up считается за столько последних дней
MIN_SAMPLE = 30
STREAK_CAP = 5
SIGMA_BARS = 60
L2 = 1.0

# Снимок для журнала прогнозов и уведомлений. Не признак модели.
# RSI(14) в шкале 0–100 и (close − EMA(20)) / close. Только закрытые бары.
# 300 баров хвоста: к последней точке прогрев EMA и RSI уже не сдвигает значение.
# Короткие поля — для 5m/15m. Час, 4 часа и сутки — то, что смотрят 1h и 1d.
RSI_EMA_SHORT_SPECS = (("1m", 60), ("5m", 300), ("15m", 900))
RSI_EMA_LONG_SPECS = (("1h", 3600), ("4h", 14400), ("1d", 86400))
RSI_EMA_SPECS = RSI_EMA_SHORT_SPECS + RSI_EMA_LONG_SPECS


def _rsi_ema_names(specs: tuple) -> tuple:
    return tuple(f"rsi_{name}" for name, _ in specs) + tuple(f"ema_gap_{name}" for name, _ in specs)


RSI_EMA_SHORT_FIELDS = _rsi_ema_names(RSI_EMA_SHORT_SPECS)
RSI_EMA_FIELDS = _rsi_ema_names(RSI_EMA_SPECS)
RSI_EMA_BARS = 300
RSI_EMA_LOOKBACK_SEC = RSI_EMA_BARS * 900
# 120 дневных баров: EMA(20) и MACD(12, 26, 9) на сутках уже не зависят от начала ряда.
RSI_EMA_LONG_LOOKBACK_SEC = 120 * 86400
# Столько баров старшего шага нужно, прежде чем RSI/MACD перестают помнить первое значение.
INDICATOR_WARM = 26 + 9 + 14

FEATURES = [
    "drift_z",      # ln(spot / цена на старте) в единицах ожидаемого хода до конца окна
    "prev1_z",      # ход BTC за прошлое окно
    "prev3_z",      # ход BTC за три прошлых окна
    "rsi",          # RSI(14) по барам, центрирован
    "bb",           # положение в полосах Боллинджера(20, 2)
    "macd",         # гистограмма MACD(12, 26, 9) в сигмах
    "streak",       # серия одинаковых исходов подряд, знак = направление
    "hour_sin",
    "hour_cos",
    "weekend",
    "elapsed",      # доля прошедшего времени окна
    "drift_x_elapsed",
]


# --- индикаторы по ряду закрытий ---------------------------------------------

def _ema(x: np.ndarray, span: int) -> np.ndarray:
    alpha = 2.0 / (span + 1)
    out = np.empty_like(x)
    acc = x[0]
    for i, v in enumerate(x):
        acc = alpha * v + (1 - alpha) * acc
        out[i] = acc
    return out


def _rsi(close: np.ndarray, period: int = 14) -> np.ndarray:
    delta = np.diff(close, prepend=close[0])
    gain = np.clip(delta, 0, None)
    loss = np.clip(-delta, 0, None)
    out = np.full_like(close, 50.0)
    avg_g = avg_l = 0.0
    for i in range(len(close)):
        avg_g = (avg_g * (period - 1) + gain[i]) / period
        avg_l = (avg_l * (period - 1) + loss[i]) / period
        if avg_l > 0:
            out[i] = 100 - 100 / (1 + avg_g / avg_l)
        elif avg_g > 0:
            out[i] = 100.0
    return out


def _rolling_mean_std(x: np.ndarray, n: int) -> tuple[np.ndarray, np.ndarray]:
    c1 = np.concatenate([[0.0], np.cumsum(x)])
    c2 = np.concatenate([[0.0], np.cumsum(x * x)])
    idx = np.arange(len(x)) + 1
    lo = np.maximum(idx - n, 0)
    cnt = idx - lo
    mean = (c1[idx] - c1[lo]) / cnt
    var = np.maximum((c2[idx] - c2[lo]) / cnt - mean * mean, 0)
    return mean, np.sqrt(var)


@dataclass
class Indicators:
    ts: np.ndarray
    open: np.ndarray
    close: np.ndarray
    sigma: np.ndarray  # std лог-доходностей баров за 60 баров — масштаб хода внутри окна
    rsi: np.ndarray
    bb: np.ndarray
    macd: np.ndarray
    bar: int = 60
    indicator_bar: int = 60

    @property
    def mid(self) -> np.ndarray:
        return (self.open + self.close) / 2

    @classmethod
    def from_klines(cls, ts, open_, close, bar: int = 60, indicator_bar: int = 60) -> "Indicators":
        """Сигма — по барам модели. RSI, Боллинджер и MACD — по indicator_bar, если он длиннее.

        Значение старшего бара попадает на бар модели, только когда старший бар уже закрылся.
        Первые INDICATOR_WARM старших баров пустые: иначе прогрев EMA попадает в обучение.
        """
        ts = np.asarray(ts, dtype=np.int64)
        open_ = np.asarray(open_, dtype=float)
        close = np.asarray(close, dtype=float)
        ret = np.diff(np.log(close), prepend=np.log(close[0]))
        _, sigma = _rolling_mean_std(ret, SIGMA_BARS)
        sigma = np.maximum(sigma, 1e-5)
        mean20, std20 = _rolling_mean_std(close, 20)
        bb = np.clip((close - mean20) / np.maximum(2 * std20, 1e-9), -3, 3)
        macd_line = _ema(close, 12) - _ema(close, 26)
        hist = macd_line - _ema(macd_line, 9)
        macd = np.clip(hist / (close * sigma), -10, 10)
        rsi = (_rsi(close) - 50) / 50
        ind = cls(ts, open_, close, sigma, rsi, bb, macd, int(bar), int(bar))
        if indicator_bar <= bar or len(ts) == 0:
            return ind
        cts, copen, cclose = resample(ts, open_, close, indicator_bar)
        if len(cts) == 0:
            return ind
        coarse = cls.from_klines(cts, copen, cclose, bar=indicator_bar, indicator_bar=indicator_bar)
        warm = min(INDICATOR_WARM, len(cts))
        for series in (coarse.rsi, coarse.bb, coarse.macd):
            series[:warm] = np.nan
        ind.rsi = _align_closed(ts, bar, cts, indicator_bar, coarse.rsi)
        ind.bb = _align_closed(ts, bar, cts, indicator_bar, coarse.bb)
        ind.macd = _align_closed(ts, bar, cts, indicator_bar, coarse.macd)
        ind.indicator_bar = int(indicator_bar)
        return ind

    def index(self, t: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        pos = np.clip(np.searchsorted(self.ts, t), 0, len(self.ts) - 1)
        return pos, self.ts[pos] == t


def _align_closed(fine_ts: np.ndarray, fine_bar: int, coarse_ts: np.ndarray, coarse_bar: int,
                  values: np.ndarray) -> np.ndarray:
    """Значение последнего старшего бара, который закрылся не позже конца этого бара модели."""
    out = np.full(len(fine_ts), np.nan)
    if len(coarse_ts) == 0:
        return out
    idx = np.searchsorted(coarse_ts + int(coarse_bar), fine_ts + int(fine_bar), side="right") - 1
    ok = idx >= 0
    out[ok] = values[idx[ok]]
    return out


def model_history_bars(tf: Timeframe) -> int:
    """Сколько баров режима нужно живому прогнозу, чтобы старший RSI/MACD уже прогрелся."""
    step = max(1, tf.indicator_seconds // tf.bar)
    if step == 1:
        return 100
    # Два закрытых старших бара после прогрева, иначе весь ряд остаётся пустым.
    return (INDICATOR_WARM + 2) * step


def rsi_ema_snapshot(ts, close, as_of: int, specs: tuple | None = None) -> dict:
    """RSI(14) и зазор до EMA(20) к моменту as_of.

    Минута входит, если она уже закрылась (открытие + 60 с ≤ as_of). Старший бар —
    только целиком закрытый. ts обязан расти. Пустое поле — ряда короче 20 баров.
    По умолчанию 1, 5 и 15 минут. Час, 4 часа и сутки — если передать RSI_EMA_SPECS.
    """
    specs = specs or RSI_EMA_SHORT_SPECS
    empty = {name: None for name in RSI_EMA_FIELDS}
    ts = np.asarray(ts, dtype=np.int64)
    close = np.asarray(close, dtype=float)
    if ts.size == 0:
        return empty
    hi = int(np.searchsorted(ts, int(as_of) - 60, side="right"))
    if hi < 20:
        return empty
    widest = max(bar for _, bar in specs)
    lo = max(0, hi - RSI_EMA_BARS * max(1, widest // 60))
    ts = ts[lo:hi]
    close = close[lo:hi]
    out = dict(empty)
    for name, bar in specs:
        if bar == 60:
            bclose = close
        else:
            bts, _, bclose = resample(ts, close, close, bar)
            done = bts + bar <= as_of
            bclose = bclose[done]
        if bclose.size < 20:
            continue
        tail = bclose[-RSI_EMA_BARS:]
        rsi = float(_rsi(tail)[-1])
        ema = float(_ema(tail, 20)[-1])
        last = float(tail[-1])
        if not (math.isfinite(rsi) and math.isfinite(ema) and last > 0):
            continue
        gap = (last - ema) / last
        if not math.isfinite(gap):
            continue
        out[f"rsi_{name}"] = rsi
        out[f"ema_gap_{name}"] = gap
    return out


def resample(ts, open_, close, bar: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Минутные свечи → бары длиной bar секунд (open первой минуты, close последней).
    Последний бар может быть неполным — его close равен последней цене, как у незакрытой минуты."""
    ts = np.asarray(ts, dtype=np.int64)
    open_ = np.asarray(open_, dtype=float)
    close = np.asarray(close, dtype=float)
    if bar == 60 or not len(ts):
        return ts, open_, close
    bucket = ts // bar * bar
    first = np.concatenate([[True], bucket[1:] != bucket[:-1]])
    last = np.concatenate([bucket[1:] != bucket[:-1], [True]])
    return bucket[first], open_[first], close[last]


def _prev_starts(starts: np.ndarray, n: int, tf: Timeframe) -> np.ndarray:
    """Старт окна на n окон раньше. Для дневного режима учитывает 23/25-часовые дни DST."""
    if not tf.noon_et:
        return starts - n * tf.window
    out = starts.astype(np.int64).copy()
    for _ in range(n):
        out = np.array([tf.prev_start(int(s)) for s in out], dtype=np.int64)
    return out


def _feature_matrix(ind: Indicators, starts: np.ndarray, elapsed: np.ndarray, spot: np.ndarray | None,
                    streak: np.ndarray, tf: Timeframe = TF_5M) -> tuple[np.ndarray, np.ndarray]:
    """Матрица признаков и маска строк, для которых хватило свечей. elapsed кратен длине бара."""
    bar, window = tf.bar, tf.window
    i0, ok0 = ind.index(starts)
    ilast, ok_last = ind.index(starts + elapsed - bar)
    ip1, ok1 = ind.index(_prev_starts(starts, 1, tf))
    ip3, ok3 = ind.index(_prev_starts(starts, 3, tf))
    ok = ok0 & ok_last & ok1 & ok3

    # Цена старта Polymarket — 60-секундное среднее Chainlink перед окном; ближе всего к ней
    # середина бара перед стартом (разница бирж в отношении цен сокращается).
    ib, okb = ind.index(starts - bar)
    ok &= okb
    ref = ind.mid[ib]
    p0 = ind.open[i0]
    if spot is None:
        ie, oke = ind.index(starts + elapsed)
        ok &= oke
        pe = ind.open[ie]
    else:
        pe = spot
    sigma = ind.sigma[ilast]
    remaining = np.maximum(window - elapsed - 30, 15) / float(bar)

    drift = np.log(pe / ref) / (sigma * np.sqrt(remaining))
    prev1 = np.log(p0 / ind.open[ip1]) / (sigma * math.sqrt(window // bar))
    prev3 = np.log(p0 / ind.open[ip3]) / (sigma * math.sqrt(3 * window // bar))
    hours = (starts % 86400) / 3600.0
    dow = ((starts // 86400) + 3) % 7  # 0 = понедельник
    frac = elapsed / window

    x = np.column_stack([
        np.clip(drift, -6, 6),
        np.clip(prev1, -6, 6),
        np.clip(prev3, -6, 6),
        ind.rsi[ilast],
        ind.bb[ilast],
        ind.macd[ilast],
        streak / STREAK_CAP,
        np.sin(2 * np.pi * hours / 24),
        np.cos(2 * np.pi * hours / 24),
        (dow >= 5).astype(float),
        frac,
        np.clip(drift, -6, 6) * frac,
    ])
    ok &= np.isfinite(x).all(axis=1)
    return x, ok


# --- логистическая регрессия ------------------------------------------------

def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))


def fit_logistic(x: np.ndarray, y: np.ndarray, l2: float = L2, iters: int = 25) -> np.ndarray:
    """Ньютон с L2 (без штрафа на свободный член). Возвращает [b0, b1..bk]."""
    xb = np.column_stack([np.ones(len(x)), x])
    w = np.zeros(xb.shape[1])
    reg = np.full(xb.shape[1], l2)
    reg[0] = 0.0
    for _ in range(iters):
        p = _sigmoid(xb @ w)
        grad = xb.T @ (p - y) + reg * w
        hess = (xb * (p * (1 - p))[:, None]).T @ xb + np.diag(reg)
        try:
            step = np.linalg.solve(hess, grad)
        except np.linalg.LinAlgError:
            # Насыщенная вероятность обнуляет гессиан свободного члена: шаг по псевдообратной, обучение не падает.
            step = np.linalg.lstsq(hess, grad, rcond=None)[0]
        w -= step
        if np.abs(step).max() < 1e-7:
            break
    return w


def brier(p: np.ndarray, y: np.ndarray) -> float | None:
    return float(np.mean((p - y) ** 2)) if len(p) else None


# --- система: модель + цена рынка -------------------------------------------

SYSTEM_FEATURES = ["market", "model", "market_x_elapsed", "model_x_elapsed"]
# Цена рынка берётся не позже чем через 30 с после минуты, по которой посчитана модель
# (точки истории Polymarket приходят на 10–30 с минуты). Фора рынка в свежести данных
# занижает вес модели, а не завышает его.
MARKET_LAG = 30
START_MARKET_MAX = 10


def _logit(p: np.ndarray) -> np.ndarray:
    p = np.clip(np.asarray(p, dtype=float), 0.01, 0.99)
    return np.log(p / (1 - p))


def _system_x(p_market, p_model, frac) -> np.ndarray:
    lm, lp = _logit(p_market), _logit(p_model)
    frac = np.asarray(frac, dtype=float)
    return np.column_stack([lm, lp, lm * frac, lp * frac])


def _scores(p: np.ndarray, y: np.ndarray) -> dict:
    return {"brier": brier(p, y), "accuracy": float(((p > 0.5) == y).mean()) if len(p) else None}


def _train_system(conn: sqlite3.Connection, ind: Indicators, starts: np.ndarray, y: np.ndarray,
                  streak: np.ndarray, model_p, test_from: int, tf: Timeframe = TF_5M) -> dict | None:
    """Логистическая регрессия поверх логитов рынка и модели в моменты, где известны оба."""
    bar, window = tf.bar, tf.window
    rows = conn.execute(
        f"""SELECT start_ts, ts - start_ts AS el, up FROM price_ticks
            WHERE ts >= start_ts AND ts - start_ts < {window - 50} AND (ts - start_ts) % {bar} <= {MARKET_LAG}
            ORDER BY start_ts, ts"""
    ).fetchall()
    seen, pts = set(), []
    for n, (start, el, up) in enumerate(rows):
        if n and n % 5000 == 0:
            time.sleep(0)
        key = (start, el - el % bar)
        if key not in seen:
            seen.add(key)
            pts.append((start, key[1], up, el))
    if not pts:
        return None
    pt_start = np.array([p[0] for p in pts], dtype=np.int64)
    idx = np.clip(np.searchsorted(starts, pt_start), 0, len(starts) - 1)
    known = starts[idx] == pt_start
    idx = idx[known]
    e = np.array([p[1] for p in pts], dtype=np.int64)[known]
    market = np.array([p[2] for p in pts], dtype=float)[known]
    el = np.array([p[3] for p in pts], dtype=np.int64)[known]

    x, ok = _feature_matrix(ind, starts[idx], e, None, streak[idx], tf)
    idx, e, market, el, x = idx[ok], e[ok], market[ok], el[ok], x[ok]
    p_mod = model_p(x)
    yy = y[idx]
    xs = _system_x(market, p_mod, e / window)
    tr = starts[idx] < test_from
    te = ~tr
    if tr.sum() < tf.min_windows or te.sum() < tf.min_windows // 5:
        log.warning("мало точек рынка для системы: обучение %d, проверка %d", tr.sum(), te.sum())
        return None
    w = fit_logistic(xs[tr], yy[tr])
    p_sys = _sigmoid(np.column_stack([np.ones(len(xs)), xs]) @ w)

    def block(m: np.ndarray) -> dict:
        return {"n": int(m.sum()), "market": _scores(market[m], yy[m]), "model": _scores(p_mod[m], yy[m]),
                "system": _scores(p_sys[m], yy[m])}

    start0 = te & (e == 0)
    # Живой прогноз делается в первые секунды окна; в проверку прогнозов на старте берём
    # только такие же ранние цены рынка, иначе у системы фора в 10–30 с.
    early = start0 & (el <= START_MARKET_MAX)
    return {
        "features": SYSTEM_FEATURES,
        "weights": w.tolist(),
        "train_rows": int(tr.sum()),
        "evaluation": {"all": block(te), "start": block(start0),
                       "by_checkpoint": {int(c): block(te & (e == c)) for c in tf.checkpoints}},
        "start_p": {int(starts[i]): float(p) for i, p, m in zip(idx, p_sys, early) if m},
    }


# --- данные -----------------------------------------------------------------

def load_klines(conn: sqlite3.Connection, since: int | None = None, bar: int = 60,
                indicator_bar: int | None = None) -> Indicators | None:
    """conn — основная база (там свечи); бары длиной bar секунд."""
    sql = "SELECT ts, open, close FROM klines"
    params: tuple = ()
    if since is not None:
        sql += " WHERE ts >= ?"
        params = (since,)
    rows = conn.execute(sql + " ORDER BY ts", params).fetchall()
    if len(rows) < 200:
        return None
    arr = np.array([tuple(r) for r in rows], dtype=float)
    step = indicator_bar or bar
    if bar == 60:
        return Indicators.from_klines(arr[:, 0], arr[:, 1], arr[:, 2], bar=bar, indicator_bar=step)
    return Indicators.from_klines(*resample(arr[:, 0], arr[:, 1], arr[:, 2], bar), bar=bar, indicator_bar=step)


def load_outcomes(conn: sqlite3.Connection) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rows = conn.execute(
        "SELECT start_ts, outcome = 'up', up_first FROM windows WHERE outcome IN ('up', 'down') ORDER BY start_ts"
    ).fetchall()
    if not rows:
        return np.array([], dtype=np.int64), np.array([]), np.array([])
    starts = np.array([r[0] for r in rows], dtype=np.int64)
    y = np.array([r[1] for r in rows], dtype=float)
    up_first = np.array([np.nan if r[2] is None else r[2] for r in rows], dtype=float)
    return starts, y, up_first


def streaks_before(starts: np.ndarray, y: np.ndarray, tf: Timeframe = TF_5M) -> np.ndarray:
    """Серия исходов, закончившаяся прямо перед окном. Разрыв в серии окон обнуляет счёт."""
    out = np.zeros(len(starts))
    cur = 0
    for i in range(len(starts)):
        out[i] = cur
        if i + 1 < len(starts) and starts[i + 1] != tf.next_start(int(starts[i])):
            cur = 0
            continue
        sign = 1 if y[i] == 1 else -1
        cur = cur + sign if cur * sign > 0 else sign
        cur = max(-STREAK_CAP, min(STREAK_CAP, cur))
    return out


def streak_from_recent(recent: list[dict], start_ts: int, tf: Timeframe = TF_5M) -> int:
    """recent — закрытые окна по убыванию времени. Пропуски из-за неразрешённых окон допускаются."""
    cur = 0
    expected = None
    for w in recent:
        if w["start_ts"] >= start_ts:
            continue
        if expected is not None and w["start_ts"] != expected:
            break
        sign = 1 if (w.get("result") or w["outcome"]) == "up" else -1
        if cur == 0 or cur * sign > 0:
            cur += sign
        else:
            break
        if abs(cur) >= STREAK_CAP:
            break
        expected = tf.prev_start(w["start_ts"])
    return cur


# --- историческая частота ----------------------------------------------------

def wilson(ups: float, n: float, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return 0.0, 1.0
    p = ups / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return centre - half, centre + half


def predicted_side(p: float | None) -> str | None:
    """Сторона, за которую прогноз дал больше 50%; ровно 50% и нечисло — прогноза нет."""
    if p is None or p == 0.5:
        return None
    try:
        if not math.isfinite(p):
            return None
    except TypeError:
        return None
    return "up" if p > 0.5 else "down"


def counts_hit_rate(n: int, hits: int) -> dict:
    """Доля угаданных по уже посчитанным n и попаданиям. Та же формула, что у hit_rate."""
    n, hits = int(n or 0), int(hits or 0)
    if not n:
        return {"n": 0, "hits": 0, "rate": None, "lo": None, "hi": None, "z": None, "significant": False}
    lo, hi = wilson(hits, n)
    z = (hits - n / 2) / math.sqrt(n / 4)
    return {"n": n, "hits": hits, "rate": hits / n, "lo": lo, "hi": hi, "z": z,
            "significant": lo > 0.5 or hi < 0.5}


def hit_rate(pairs: list[tuple[float | None, str]]) -> dict:
    """pairs: (вероятность Up, исход). Доля угаданных, 95% интервал Уилсона и отличие от монетки."""
    scored = [(predicted_side(p), outcome) for p, outcome in pairs]
    scored = [(side, outcome) for side, outcome in scored if side and outcome in ("up", "down")]
    hits = sum(side == outcome for side, outcome in scored)
    return counts_hit_rate(len(scored), hits)


def _rate(ups: float, n: float) -> dict:
    ups, n = float(ups), int(n)
    lo, hi = wilson(ups, n)
    return {"p": (ups / n) if n else None, "n": n, "lo": lo, "hi": hi, "signal": n >= MIN_SAMPLE}


def history_tables(starts: np.ndarray, y: np.ndarray, tf: Timeframe = TF_5M) -> dict:
    hours = ((starts % 86400) // 3600).astype(int)
    dows = (((starts // 86400) + 3) % 7).astype(int)
    streak = streaks_before(starts, y, tf).astype(int)
    tables: dict = {"overall": _rate(y.sum(), len(y)), "hour": {}, "dow": {}, "streak": {}, "hour_streak": {}}
    for h in range(24):
        m = hours == h
        tables["hour"][h] = _rate(y[m].sum(), m.sum())
    for d in range(7):
        m = dows == d
        tables["dow"][d] = _rate(y[m].sum(), m.sum())
    for s in range(-STREAK_CAP, STREAK_CAP + 1):
        m = streak == s
        tables["streak"][s] = _rate(y[m].sum(), m.sum())
        for h in range(24):
            mh = m & (hours == h)
            tables["hour_streak"][(h, s)] = _rate(y[mh].sum(), mh.sum())
    return tables


def history_estimate(tables: dict, start_ts: int, streak: int) -> dict:
    """Доля Up при том же часе UTC и той же серии; при малой выборке — только по серии."""
    hour = (start_ts % 86400) // 3600
    dow = ((start_ts // 86400) + 3) % 7
    streak = max(-STREAK_CAP, min(STREAK_CAP, streak))
    hs = tables["hour_streak"].get((hour, streak))
    if hs and hs["signal"]:
        main, basis = hs, tr("hour + streak")
    elif tables["streak"].get(streak, {}).get("signal"):
        main, basis = tables["streak"][streak], tr("streak")
    else:
        main, basis = tables["overall"], tr("all windows")
    return {
        "p": main["p"], "n": main["n"], "lo": main["lo"], "hi": main["hi"], "signal": main["signal"],
        "basis": basis, "hour": int(hour), "dow": int(dow), "streak": int(streak),
        "by_hour": tables["hour"][hour], "by_dow": tables["dow"][dow],
        "by_streak": tables["streak"].get(streak), "overall": tables["overall"],
    }


# --- обучение и проверка -----------------------------------------------------

def train(conn: sqlite3.Connection, tf: Timeframe = TF_5M, shared: sqlite3.Connection | None = None,
          persist=None) -> dict | None:
    """conn — база режима, shared — основная база со свечами (для 5m это одна и та же база)."""
    t0 = time.time()
    starts, y, up_first = load_outcomes(conn)
    ind = load_klines(shared or conn, bar=tf.bar, indicator_bar=tf.indicator_seconds)
    if ind is None or len(starts) < tf.min_windows:
        log.warning("мало данных для обучения %s: окон %d", tf.key, len(starts))
        return None

    streak = streaks_before(starts, y, tf)
    test_from = int(starts.max()) - tf.test_days * 86400
    train_mask = starts < test_from
    test_mask = ~train_mask

    xs, ys, es, groups = [], [], [], []
    for e in tf.checkpoints:
        x, ok = _feature_matrix(ind, starts, np.full(len(starts), e), None, streak, tf)
        xs.append(x[ok]); ys.append(y[ok]); es.append(np.full(ok.sum(), e)); groups.append(np.nonzero(ok)[0])
    x_all = np.vstack(xs); y_all = np.concatenate(ys); e_all = np.concatenate(es); g_all = np.concatenate(groups)
    tr = train_mask[g_all]
    te = test_mask[g_all]
    if tr.sum() < tf.min_windows:
        log.warning("мало строк со свечами для обучения %s: %d", tf.key, int(tr.sum()))
        return None

    mean = x_all[tr].mean(axis=0)
    std = x_all[tr].std(axis=0)
    std[std == 0] = 1.0
    w = fit_logistic((x_all[tr] - mean) / std, y_all[tr])
    p_all = _sigmoid(np.column_stack([np.ones(len(x_all)), (x_all - mean) / std]) @ w)

    # Историческая частота и константа считаются только на обучающей части.
    tables_train = history_tables(starts[train_mask], y[train_mask], tf)
    base_rate = float(y[train_mask].mean())
    test_idx = np.nonzero(test_mask)[0]
    hist = []
    for n, i in enumerate(test_idx):
        if n and n % 2000 == 0:
            time.sleep(0)
        hist.append(history_estimate(tables_train, int(starts[i]), int(streak[i]))["p"])
    p_hist = np.array(hist)
    y_test = y[test_mask]

    by_checkpoint = {}
    for e in tf.checkpoints:
        m = te & (e_all == e)
        by_checkpoint[e] = {"n": int(m.sum()), "brier": brier(p_all[m], y_all[m]),
                            "accuracy": float(((p_all[m] > 0.5) == y_all[m]).mean()) if m.any() else None}

    m0 = te & (e_all == 0)
    model_p0 = dict(zip(g_all[m0].tolist(), p_all[m0].tolist()))
    m60 = te & (e_all == tf.checkpoints[1])  # для 5m — первая минута
    model_p60 = dict(zip(g_all[m60].tolist(), p_all[m60].tolist()))
    market_mask = test_mask & np.isfinite(up_first)
    market_idx = np.nonzero(market_mask)[0]
    same = [i for i in market_idx if i in model_p0]
    model_60_y = [float(y[i]) for i in same if i in model_p60]
    model_60_p = [model_p60[i] for i in same if i in model_p60]
    hist_by_idx = dict(zip(test_idx.tolist(), p_hist.tolist()))

    evaluation = {
        "test_from": test_from,
        "test_windows": int(test_mask.sum()),
        "base_rate_train": base_rate,
        "brier_constant": brier(np.full(len(y_test), base_rate), y_test),
        "brier_history": brier(p_hist, y_test),
        "brier_model_start": by_checkpoint[0]["brier"],
        "brier_market_first": brier(up_first[market_idx], y[market_idx]),
        "market_n": int(len(market_idx)),
        # Сравнение на одном и том же наборе окон, где есть первая цена рынка
        # (первая точка prices-history приходит через 20–60 с после старта).
        "same_set": {
            "n": len(same),
            "market": brier(np.array([up_first[i] for i in same]), np.array([y[i] for i in same])),
            "model": brier(np.array([model_p0[i] for i in same]), np.array([y[i] for i in same])),
            "model_60": brier(np.array(model_60_p), np.array(model_60_y)),
            "model_60_n": len(model_60_p),
            "history": brier(np.array([hist_by_idx[i] for i in same]), np.array([y[i] for i in same])),
        },
        "model_by_checkpoint": by_checkpoint,
    }
    result = {
        "features": FEATURES,
        "indicator_bar": tf.indicator_seconds,
        "weights": w.tolist(),
        "mean": mean.tolist(),
        "std": std.tolist(),
        "trained_at": int(time.time()),
        "train_rows": int(tr.sum()),
        "train_windows": int(train_mask.sum()),
        "evaluation": evaluation,
        "seconds": round(time.time() - t0, 1),
    }
    def model_p(x: np.ndarray) -> np.ndarray:
        return _sigmoid(np.column_stack([np.ones(len(x)), (x - mean) / std]) @ w)

    system = _train_system(conn, ind, starts, y, streak, model_p, test_from, tf)
    start_p = system.pop("start_p") if system else {}
    result["system"] = system
    backtest_rows = [
        (int(starts[i]), model_p0.get(int(i)), hist_by_idx.get(int(i)),
         None if not np.isfinite(up_first[i]) else float(up_first[i]),
         start_p.get(int(starts[i]), model_p0.get(int(i))), "up" if y[i] == 1 else "down")
        for i in test_idx
    ]
    if persist is None:
        db.set_meta(conn, "model", result)
        db.replace_backtest(conn, backtest_rows)
    else:
        persist(result, backtest_rows)
    if system:
        ev = system["evaluation"]["all"]
        log.info("система (модель + рынок) на проверке: %d точек, Brier %.4f (рынок %.4f, модель %.4f)",
                 ev["n"], ev["system"]["brier"], ev["market"]["brier"], ev["model"]["brier"])
    log.info("модель %s обучена: %d строк, Brier на тесте %.4f (константа %.4f)",
             tf.key, result["train_rows"], evaluation["brier_model_start"] or float("nan"),
             evaluation["brier_constant"] or float("nan"))
    return result


class Predictor:
    """Держит в памяти модель и таблицы частот; пересчитывается раз в сутки."""

    def __init__(self, tf: Timeframe = TF_5M) -> None:
        self.tf = tf
        self.model: dict | None = None
        self.tables: dict | None = None
        self.tables_at = 0
        self.up_bias: dict | None = None
        self._blank_reason: str | None = None

    def load(self, conn: sqlite3.Connection) -> None:
        self.model = db.get_meta(conn, "model")
        self.refresh_tables(conn)

    def refresh_tables(self, conn: sqlite3.Connection) -> None:
        starts, y, _ = load_outcomes(conn)
        if len(starts):
            self.tables = history_tables(starts, y, self.tf)
            self.tables_at = int(time.time())
        self.up_bias = db.up_price_bias(conn, int(time.time()) - TEST_DAYS * 86400)

    def _note_blank(self, reason: str) -> None:
        """Один раз на причину: пустой прогноз иначе не отличить от котировки."""
        if self._blank_reason == reason:
            return
        self._blank_reason = reason
        log.info("модель %s пустая: %s", self.tf.key, reason)

    def _trained_indicator_bar(self) -> int | None:
        """Бар, на котором учили веса. Нет ключа или 0 — текущий шаг индикатора, не бар режима.

        Явно записанный чужой шаг по-прежнему отказывает: короткий RSI на длинном ряду — другая величина.
        """
        if not self.model:
            return None
        raw = self.model.get("indicator_bar")
        if raw in (None, "", 0, "0"):
            return self.tf.indicator_seconds
        try:
            return int(raw)
        except (TypeError, ValueError):
            return self.tf.indicator_seconds

    def model_probability(self, bars_ts, opens, closes, start_ts: int, elapsed: int, spot: float,
                          streak: int) -> float | None:
        """bars_* — бары режима по возрастанию, последний может быть незакрытым (его close = спот)."""
        trained = self._trained_indicator_bar()
        need = model_history_bars(self.tf)
        if not self.model:
            self._note_blank("модель не загружена")
            return None
        if trained != self.tf.indicator_seconds:
            self._note_blank(f"бар индикатора {trained} не совпал с {self.tf.indicator_seconds}")
            return None
        if len(bars_ts) < need:
            self._note_blank(f"ряд короче прогрева ({len(bars_ts)} из {need})")
            return None
        bar, window = self.tf.bar, self.tf.window
        ind = Indicators.from_klines(bars_ts, opens, closes, bar=bar,
                                     indicator_bar=self.tf.indicator_seconds)
        # Для окна, которое ещё не началось, цена старта = текущий спот.
        if start_ts > bars_ts[-1]:
            ind = _with_virtual_bar(ind, start_ts, spot, bar)
        elapsed = max(0, min(int(elapsed), window - 1))
        e_floor = (elapsed // bar) * bar
        x, ok = _feature_matrix(ind, np.array([start_ts]), np.array([e_floor]), np.array([spot]),
                                np.array([float(streak)]), self.tf)
        if not ok[0]:
            self._note_blank("нет бара на отметке входа")
            return None
        # Ход с точным прошедшим временем, сигма — по последнему закрытому бару.
        ref = ind.mid[ind.index(np.array([start_ts - bar]))[0][0]]
        sigma = ind.sigma[ind.index(np.array([start_ts + e_floor - bar]))[0][0]]
        remaining = max(window - elapsed - 30, 15) / float(bar)
        drift = float(np.clip(math.log(spot / ref) / (sigma * math.sqrt(remaining)), -6, 6))
        frac = elapsed / window
        x[0, FEATURES.index("drift_z")] = drift
        x[0, FEATURES.index("elapsed")] = frac
        x[0, FEATURES.index("drift_x_elapsed")] = drift * frac
        w = np.array(self.model["weights"], dtype=float)
        mean = np.array(self.model["mean"], dtype=float)
        std = np.array(self.model["std"], dtype=float)
        if w.shape != (x.shape[1] + 1,) or mean.shape != (x.shape[1],) or std.shape != (x.shape[1],):
            self._note_blank("длина весов не совпала с признаками")
            return None
        z = (x[0] - mean) / std
        p = float(_sigmoid(np.array([w[0] + z @ w[1:]]))[0])
        if not math.isfinite(p):
            self._note_blank("вероятность не число")
            return None
        self._blank_reason = None
        return p

    def system_probability(self, p_market: float | None, p_model: float | None, elapsed: int) -> float | None:
        """Итоговый прогноз: модель + рынок; без одного из них — то, что есть."""
        system = (self.model or {}).get("system")
        if p_market is None or p_model is None or not system:
            return p_model if p_model is not None else p_market
        window = self.tf.window
        x = _system_x([p_market], [p_model], [max(0, min(elapsed, window)) / window])[0]
        w = np.array(system["weights"])
        p = float(_sigmoid(np.array([w[0] + x @ w[1:]]))[0])
        return p if math.isfinite(p) else None

    def history_probability(self, start_ts: int, streak: int) -> dict | None:
        if not self.tables:
            return None
        return history_estimate(self.tables, start_ts, streak)


def _with_virtual_bar(ind: Indicators, start_ts: int, spot: float, bar: int | None = None) -> Indicators:
    """Добавляет бары до start_ts по текущей цене, чтобы признаки следующего окна считались тем же кодом."""
    bar = ind.bar if bar is None else bar
    last = int(ind.ts[-1])
    extra_ts = np.arange(last + bar, start_ts + 1, bar)
    if not len(extra_ts):
        return ind
    ts = np.concatenate([ind.ts, extra_ts])
    opens = np.concatenate([ind.open, np.full(len(extra_ts), spot)])
    closes = np.concatenate([ind.close, np.full(len(extra_ts), spot)])
    return Indicators.from_klines(ts, opens, closes, bar=ind.bar, indicator_bar=ind.indicator_bar)
