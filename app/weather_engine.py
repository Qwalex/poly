"""Бумажный движок и бэктестер погодного ансамбля (Open-Meteo 122 + METAR <-> Polymarket).

Отдельный независимый модуль ($75 минимальный бумажный счёт, база weather.sqlite).
Не трогает momoney.sqlite, copytrade.sqlite, pinnacle_clv.sqlite. Живые ордера НЕ отправляет.

Режимы запуска:
  python app/weather_engine.py collect       # фоновый сбор и бумажная торговля каждые 5 мин
  python app/weather_engine.py collect-min30 # контроль: вход от 0.30, обе стороны
  python app/weather_engine.py collect-no30  # контроль: только No, 0.30–0.80
  python app/weather_engine.py collect-no60  # контроль: только No, 0.60–0.85
  python app/weather_engine.py collect-no    # контроль: только No, вход от 0.30 без потолка 0.80
  python app/weather_engine.py once          # один цикл + сводка
  python app/weather_engine.py status        # состояние базы и живые перекосы
  python app/weather_engine.py backtest      # проверка 2/3 -> 1/3 (единица = город-день)
  python app/weather_engine.py --self-check  # юнит-тесты
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

try:
    from app.perf_metrics import compute_perf
    from app.poly_fees import FEE_RATE_WEATHER, calc_taker_fee, taker_buy_net_return, taker_sell_net_proceeds
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_WEATHER, calc_taker_fee, taker_buy_net_return, taker_sell_net_proceeds

log = logging.getLogger("weather_engine")

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
ENSEMBLE_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
METAR_URL = "https://aviationweather.gov/api/data/metar"
HKO_RHRREAD_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=rhrread&lang=en"
METNO_URL = "https://api.met.no/weatherapi/locationforecast/2.0/complete"
NOAA_POINTS_URL = "https://api.weather.gov/points/{lat:.4f},{lon:.4f}"
YANDEX_URL = "https://api.weather.yandex.ru/v2/forecast"
PROVIDER_HEADERS = {"User-Agent": "polyhistory-weather/1.0 (https://github.com/polyhistory)"}
PROVIDER_META = [
    ("open_meteo", "Open-Meteo Ensemble (ECMWF+GFS+ICON)"),
    ("open_meteo_5m", "Open-Meteo 5-моделей (ECMWF+GFS+ICON+GEM+JMA)"),
    ("met_no", "MET Norway (ECMWF/MEPS)"),
    ("noaa", "NOAA / NWS (США)"),
    ("yandex", "Яндекс Погода"),
    ("best_match", "Open-Meteo best_match (AROME/HRRR/ICON-D2)"),
]

START_CASH = 75.0
MIN_STAKE = 1.05           # единый минимум бумаги и реала (CLOB V2: $1.00 + буфер $0.05)
MIN_SHARES = 5.0
STAKE_PCT = 0.02
MIN_LIQ = 1000.0
PX_MIN = 0.15
PX_MAX = 0.80
MAKER_MARGIN = 0.08
MAKER_MAX_GAP = 0.24       # p − лимитка шире 24¢ на проверке 1/3 убыточно (подбор по нижней границе ROI)
MAKER_CANCEL_MARGIN = 0.04
CANCEL_HOURS_LEFT = 3.0   # не держать входную лимитку ближе этого числа часов до конца локального дня
FAR_ABOVE_CANCEL_MARGIN = 0.15  # bid ушёл на +15¢ выше лимитки — заявка уже «мёртвая», снимаем
FAR_ABOVE_CANCEL_BID = 0.92     # или bid стороны >= 0.92
BACKTEST_REV = 7           # rev 7: фикс парсера °F to, буфер коллапса rem_max, стоп только в убытке + No 0.30-0.80
ALLOW_TAKER = False      # тейкер отключён по бэктесту 2/3 -> 1/3 (-40.6% train / -22.7% test)
TAKER_EDGE = 0.14
MAX_EDGE_SANITY = 0.32   # >32¢ расхождение с ликвидным рынком — почти всегда смещение станции, пропускаем
MIN_HOURS_LEFT = 8.0     # не входим после локального дневного пика температуры
STOP_PROB_DROP = 0.15
STOP_BID_MARGIN = 0.04
PEAK_COLLAPSE_HOURS_LEFT = 6.0   # схлопывание в 0.999/0.001 только вечером после 18:00 локального времени
PEAK_COLLAPSE_MARGIN_C = 1.5     # запас над hourly best_match (°C) перед жёстким схлопыванием
PEAK_COLLAPSE_MARGIN_F = 2.7     # то же в °F (1.5 * 9/5)
MAX_POS_PER_CITY_DAY = 2
MAX_OPEN_NO_PER_CITY = 2     # не набираем однотипные No подряд по одному городу на несколько дней
MAX_DAY_EXPOSURE_PCT = 0.20
MAX_TOTAL_EXPOSURE_PCT = 0.60
POLL_INTERVAL = 300.0
RESOLVE_INTERVAL = 900.0
# Хранение истории снимков основной книги: 0 = хранить всё (нужно бэктесту и калибровке).
# Задать WEATHER_SNAPSHOT_RETENTION_DAYS > 0, если потребуется ограничить размер weather.sqlite.
SNAPSHOT_RETENTION_SEC = 0.0
PROVIDER_QUALITY_REFRESH_SEC = 1800.0   # пересчёт качества источников не чаще раза в 30 мин
BACKTEST_REFRESH_MIN_SEC = 3600.0  # фоновый пересчёт бэктеста в collect не чаще раза в час
MIN_CONFIRM = 30
SIGMA_CALIB_MULT = 1.00      # множитель разброса: ens_std уже ≈ фактической RMSE (Brier подбор 0.0683->0.0620, проверка 0.0732->0.0705)
KERNEL_SIGMA_C = 0.35        # минимальное сглаживание сетки ансамбля (°C), не раздувает σ сверх ens_std
KERNEL_SIGMA_F = 0.63        # то же в °F (0.35 * 9/5)
OLD_KERNEL_BASE_C = 0.95     # прежняя широкая база сглаживания (°C) — только для сравнения в бэктесте
OLD_KERNEL_BASE_F = 1.60
DEFAULT_BIAS_C = 0.60        # базовое смещение Open-Meteo (холоднее факта) до накопления истории станции
DEFAULT_BIAS_F = 1.00
MIN_BIAS_SAMPLES = 2
BIAS_CLIP_C = 3.5
BIAS_CLIP_F = 6.0
MAKER_FILL_PENETRATION = 0.01  # исполнение лимитки только при пробое цены минимум на 1¢

# Справочник городов Polymarket: ключ (lower) -> (lat, lon, icao, iana_tz)
# Станции сверены с resolutionSource / description Polymarket (Paris=LFPB, Taipei=RCSS, Dallas=KDAL, Houston=KHOU, Hong Kong=HKO)
CITIES: dict[str, tuple[float, float, str, str]] = {
    "nyc": (40.7772, -73.8726, "KLGA", "America/New_York"),
    "new york city": (40.7772, -73.8726, "KLGA", "America/New_York"),
    "new york": (40.7772, -73.8726, "KLGA", "America/New_York"),
    "london": (51.5053, 0.0553, "EGLC", "Europe/London"),
    "seoul": (37.4602, 126.4407, "RKSI", "Asia/Seoul"),
    "seoul (incheon)": (37.4602, 126.4407, "RKSI", "Asia/Seoul"),
    "busan": (35.1796, 128.9382, "RKPK", "Asia/Seoul"),
    "tokyo": (35.5533, 139.7811, "RJTT", "Asia/Tokyo"),
    "hong kong": (22.3019, 114.1742, "HKO", "Asia/Hong_Kong"),
    "beijing": (40.0799, 116.6031, "ZBAA", "Asia/Shanghai"),
    "shanghai": (31.1443, 121.8083, "ZSPD", "Asia/Shanghai"),
    "shenzhen": (22.6393, 113.8107, "ZGSZ", "Asia/Shanghai"),
    "guangzhou": (23.3924, 113.2988, "ZGGG", "Asia/Shanghai"),
    "wuhan": (30.7838, 114.2081, "ZHHH", "Asia/Shanghai"),
    "chengdu": (30.5785, 103.9471, "ZUUU", "Asia/Shanghai"),
    "chongqing": (29.7192, 106.6417, "ZUCK", "Asia/Shanghai"),
    "qingdao": (36.2661, 120.3744, "ZSQD", "Asia/Shanghai"),
    "taipei": (25.0690, 121.5520, "RCSS", "Asia/Taipei"),
    "wellington": (-41.3272, 174.8053, "NZWN", "Pacific/Auckland"),
    "seattle": (47.4502, -122.3088, "KSEA", "America/Los_Angeles"),
    "san francisco": (37.6213, -122.3790, "KSFO", "America/Los_Angeles"),
    "los angeles": (33.9416, -118.4085, "KLAX", "America/Los_Angeles"),
    "austin": (30.1975, -97.6664, "KAUS", "America/Chicago"),
    "houston": (29.6458, -95.2821, "KHOU", "America/Chicago"),
    "dallas": (32.8384, -96.8358, "KDAL", "America/Chicago"),
    "chicago": (41.9742, -87.9073, "KORD", "America/Chicago"),
    "atlanta": (33.6407, -84.4277, "KATL", "America/New_York"),
    "miami": (25.7959, -80.2870, "KMIA", "America/New_York"),
    "denver": (39.8561, -104.6737, "KDEN", "America/Denver"),
    "toronto": (43.6777, -79.6248, "CYYZ", "America/Toronto"),
    "paris": (48.9670, 2.4280, "LFPB", "Europe/Paris"),
    "madrid": (40.4983, -3.5676, "LEMD", "Europe/Madrid"),
    "munich": (48.3537, 11.7750, "EDDM", "Europe/Berlin"),
    "warsaw": (52.1657, 20.9671, "EPWA", "Europe/Warsaw"),
    "amsterdam": (52.3105, 4.7683, "EHAM", "Europe/Amsterdam"),
    "helsinki": (60.3172, 24.9633, "EFHK", "Europe/Helsinki"),
    "moscow": (55.5915, 37.2615, "UUWW", "Europe/Moscow"),
    "milan": (45.6301, 8.7255, "LIMC", "Europe/Rome"),
    "istanbul": (41.2753, 28.7519, "LTFM", "Europe/Istanbul"),
    "ankara": (40.1281, 32.9951, "LTAC", "Europe/Istanbul"),
    "tel aviv": (32.0055, 34.8854, "LLBG", "Asia/Jerusalem"),
    "lucknow": (26.7606, 80.8893, "VILK", "Asia/Kolkata"),
    "karachi": (24.9065, 67.1608, "OPKC", "Asia/Karachi"),
    "jeddah": (21.6796, 39.1565, "OEJN", "Asia/Riyadh"),
    "singapore": (1.3644, 103.9915, "WSSS", "Asia/Singapore"),
    "kuala lumpur": (2.7456, 101.7072, "WMKK", "Asia/Kuala_Lumpur"),
    "manila": (14.5086, 121.0194, "RPLL", "Asia/Manila"),
    "mexico city": (19.4361, -99.0719, "MMMX", "America/Mexico_City"),
    "panama city": (8.9670, -79.5550, "MPMG", "America/Panama"),
    "sao paulo": (-23.4356, -46.4731, "SBGR", "America/Sao_Paulo"),
    "buenos aires": (-34.8222, -58.5358, "SAEZ", "America/Argentina/Buenos_Aires"),
    "cape town": (-33.9715, 18.6021, "FACT", "Africa/Johannesburg"),
}

_TZ_CACHE: dict[str, ZoneInfo] = {}


def _city_tz(city_key: str) -> ZoneInfo:
    tz_name = CITIES[city_key][3]
    tz = _TZ_CACHE.get(tz_name)
    if tz is None:
        tz = ZoneInfo(tz_name)
        _TZ_CACHE[tz_name] = tz
    return tz


def _extract_event_icao(ev: dict) -> str | None:
    """Извлекает код метеостанции (ICAO / HKO) из описания/источника разрешения рынка Polymarket."""
    text = f"{ev.get('description') or ''} {ev.get('resolutionSource') or ''}"
    if "weather.gov.hk" in text.lower() or "hko.gov.hk" in text.lower():
        return "HKO"
    m = re.search(r"ids=([A-Z0-9]{4})\b", text)
    if m:
        return m.group(1).upper()
    m = re.search(r"wunderground\.com/history/daily/[^/\s]+/[^/\s]+/([A-Z0-9]{4})\b", text, re.I)
    if m:
        return m.group(1).upper()
    return None

MONTH_MAP = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}


def db_path() -> Path:
    raw = (os.environ.get("WEATHER_DB") or "").strip()
    if raw:
        return Path(raw)
    volume = Path("/app/data")
    if volume.is_dir():
        return volume / "weather.sqlite"
    return Path(__file__).resolve().parent.parent / "data" / "weather.sqlite"


def db_path_min30() -> Path:
    """Вторая бумажная книга «мин. вход 0.30» (контрольный эксперимент к реалу)."""
    raw = (os.environ.get("WEATHER_MIN30_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_min30.sqlite"


def db_path_no30() -> Path:
    """Третья бумажная книга: только No, вход 0.30–0.80 (контроль вклада Yes)."""
    raw = (os.environ.get("WEATHER_NO30_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_no30.sqlite"


def db_path_no60() -> Path:
    """Четвёртая бумажная книга: только No, коридор 0.60–0.85 (контроль коридора)."""
    raw = (os.environ.get("WEATHER_NO60_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_no60.sqlite"


def db_path_no() -> Path:
    """Пятая бумажная книга: только No, вход от 0.30 без потолка 0.80."""
    raw = (os.environ.get("WEATHER_NO_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_no.sqlite"


def db_path_no30h30() -> Path:
    """Шестая бумажная книга: только No 0.30–0.80, вход 30–54 ч, отмена <12 ч, без стопа."""
    raw = (os.environ.get("WEATHER_NO30H30_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_no30h30.sqlite"


def db_path_no50h30s() -> Path:
    """Седьмая бумажная книга: No 0.30–0.50, сильный сигнал модели p>=0.65 и gap>=0.12, 30–54 ч, hold."""
    raw = (os.environ.get("WEATHER_NO50H30S_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "weather_no50h30s.sqlite"


# Фильтр контрольной бумажной книги: те же сигналы/правила, но вход только >= 0.30 (как LIVE_PX_MIN реала).
MIN30_PX_MIN = 0.30
NO30_PX_MIN = 0.30
NO30_PX_MAX = 0.80
NO60_PX_MIN = 0.60
NO60_PX_MAX = 0.85
NO_PX_MIN = 0.30
NO_PX_MAX = 0.99  # без потолка 0.80; цена CLOB остаётся строго ниже 1
# Кандидат после проверки 30.12: только No 0.30–0.80, горизонт 30–54 ч, отмена <12 ч, без стопа.
NO30H30_MIN_HOURS = 30.0
NO30H30_CANCEL_HOURS = 12.0
NO30H30_USE_STOP = False
# Кандидат-7 (30.12): дешёвый No 0.30–0.50 + сильный сигнал модели p_side >= 0.65 и gap >= 0.12,
# горизонт 30–54 ч, отмена <12 ч, без стопа. Требует признаков рынка (mid), поэтому только бумага.
NO50H30S_PX_MAX = 0.50
NO50H30S_MIN_P = 0.65
NO50H30S_MIN_GAP = 0.12
NO50H30S_MIN_HOURS = 30.0
NO50H30S_CANCEL_HOURS = 12.0
NO50H30S_USE_STOP = False

# Параметры контрольных книг по имени файла базы. Основная /weather в словарь не входит.
CONTROL_BOOKS: dict[str, dict] = {
    "weather_min30.sqlite": {"px_min": MIN30_PX_MIN, "px_max": PX_MAX, "sides": ("Yes", "No")},
    "weather_no30.sqlite": {"px_min": NO30_PX_MIN, "px_max": NO30_PX_MAX, "sides": ("No",)},
    "weather_no60.sqlite": {"px_min": NO60_PX_MIN, "px_max": NO60_PX_MAX, "sides": ("No",)},
    "weather_no.sqlite": {"px_min": NO_PX_MIN, "px_max": NO_PX_MAX, "sides": ("No",)},
    "weather_no30h30.sqlite": {
        "px_min": NO30_PX_MIN, "px_max": NO30_PX_MAX, "sides": ("No",),
        "min_hours": NO30H30_MIN_HOURS, "cancel_hours": NO30H30_CANCEL_HOURS,
        "use_stop": NO30H30_USE_STOP,
    },
    "weather_no50h30s.sqlite": {
        "px_min": NO30_PX_MIN, "px_max": NO50H30S_PX_MAX, "sides": ("No",),
        "min_hours": NO50H30S_MIN_HOURS, "cancel_hours": NO50H30S_CANCEL_HOURS,
        "use_stop": NO50H30S_USE_STOP,
        "min_p_side": NO50H30S_MIN_P, "min_gap_mid": NO50H30S_MIN_GAP,
    },
}


def _book_params(target: Path) -> dict:
    """Параметры бумажной книги по имени её базы (основная /weather — базовые правила)."""
    book = CONTROL_BOOKS.get(Path(target).name)
    if book:
        return book
    return {"px_min": PX_MIN, "px_max": PX_MAX, "sides": ("Yes", "No")}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def maker_order_far_above(bid: float | None, limit_px: float) -> bool:
    """Лимитка BUY стала «мёртвой»: встречный bid ушёл далеко вверх выше нашей цены."""
    if bid is None:
        return False
    try:
        b = float(bid)
        lim = float(limit_px)
    except (TypeError, ValueError):
        return False
    if not (0.0 < b < 1.0) or not (0.0 < lim < 1.0):
        return False
    return b >= lim + FAR_ABOVE_CANCEL_MARGIN - 1e-9 or b >= FAR_ABOVE_CANCEL_BID - 1e-9


def should_model_stop(
    entry_px: float,
    p_entry: float,
    p_now: float,
    bid: float | None,
) -> bool:
    """Единое правило model_stop для бумаги, бэктеста и реала: только в убытке (bid < entry_px)."""
    if bid is None:
        return False
    try:
        bid_f = float(bid)
        entry_f = float(entry_px)
        pe_f = float(p_entry)
        pn_f = float(p_now)
    except (TypeError, ValueError):
        return False
    if bid_f < 0.05:
        return False
    # Не стопать позицию в плюсе: тейкер-продажа в bid срезает будущие победы и платит комиссию.
    if bid_f >= entry_f - 1e-9:
        return False
    return (
        (pe_f - pn_f) >= STOP_PROB_DROP - 1e-9
        and pn_f <= bid_f - STOP_BID_MARGIN + 1e-9
    )


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


def _maker_stake(
    equity: float,
    cash: float,
    limit_px: float,
    min_stake: float = MIN_STAKE,
    min_shares: float = MIN_SHARES,
) -> float | None:
    """Ставка мейкер-лимитки: max(min_stake, 2% equity, минимум 5 шаров CLOB)."""
    base = max(float(min_stake), _cents(equity * STAKE_PCT))
    min_usd = _cents(float(min_shares) * limit_px)
    if min_usd / limit_px + 1e-9 < float(min_shares):
        min_usd = _cents(min_usd + 0.01)
    need = max(base, min_usd)
    if cash + 1e-9 < need:
        return None
    return need


def _finite(v) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


_UNPARSED_BUCKET_KEY = "weather_unparsed_buckets"


def _note_unparsed_bucket(
    store: "WeatherStore | None",
    city_key: str,
    label: str,
    now_ts: float,
) -> None:
    """Фиксирует нераспознанный заголовок ведра в kv_cache (последние 20 меток) и пишет warning."""
    clean = " ".join(str(label or "").split())[:120]
    if not clean:
        return
    warned = getattr(_note_unparsed_bucket, "_warned", None)
    if warned is None:
        warned = {}
        setattr(_note_unparsed_bucket, "_warned", warned)
    if clean not in warned or (now_ts - float(warned.get(clean, 0.0))) > 3600:
        warned[clean] = now_ts
        log.warning("weather: не удалось разобрать температурное ведро %s (%s)", clean, city_key)
    if store is None:
        return
    try:
        rec = store.get_kv(_UNPARSED_BUCKET_KEY)
        items = json.loads(rec) if rec else []
        if not isinstance(items, list):
            items = []
        items.append({"ts": round(float(now_ts), 0), "city": str(city_key), "label": clean})
        if len(items) > 20:
            items = items[-20:]
        store.set_kv(_UNPARSED_BUCKET_KEY, json.dumps(items, ensure_ascii=False), now_ts)
    except Exception:
        log.info("weather: не удалось записать unparsed bucket", exc_info=True)


def parse_temp_bucket(label: str, question: str = "") -> tuple[float | None, float | None, str] | None:
    """Разбирает температурное ведро в полуоткрытый интервал (low, high, unit 'C'|'F')."""
    text = f"{label or ''} {question or ''}".replace("º", "°")
    unit = "F" if "°F" in text or "°f" in text else ("C" if "°C" in text or "°c" in text else "")
    if not unit:
        return None
    src = (label or question).replace("º", "°").strip()

    # "17°C or below" / "45°F or lower"
    m = re.search(r"(-?\d+(?:\.\d+)?)\s*°[CF]\s*(?:or\s+below|or\s+lower|or\s+less)", src, re.I)
    if m:
        hi = float(m.group(1))
        return (None, hi + 0.5, unit)

    # "25°C or higher" / "70°F or above"
    m = re.search(r"(-?\d+(?:\.\d+)?)\s*°[CF]\s*(?:or\s+higher|or\s+above|or\s+more)", src, re.I)
    if m:
        lo = float(m.group(1))
        return (lo - 0.5, None, unit)

    # Range: "50-51°F" / "70°F to 71°F" / "between 50 and 51°F" / "50–51°F"
    m = re.search(
        r"(-?\d+(?:\.\d+)?)\s*(?:°[CF])?\s*(?:-|–|to|and)\s*(-?\d+(?:\.\d+)?)\s*°[CF]",
        src,
        re.I,
    )
    if m:
        a, b = float(m.group(1)), float(m.group(2))
        lo, hi = min(a, b), max(a, b)
        return (lo - 0.5, hi + 0.5, unit)

    # Exact integer: "18°C" / "be -2°C on"
    m = re.search(r"(?:^|be\s+)(-?\d+(?:\.\d+)?)\s*°[CF](?:\s|$|\?)", src, re.I)
    if m:
        v = float(m.group(1))
        return (v - 0.5, v + 0.5, unit)

    return None


def parse_event_city_date(ev: dict) -> tuple[str, str, str] | None:
    """Извлекает (city_display, city_key, YYYY-MM-DD) из события Polymarket."""
    title = str(ev.get("title") or "").strip()
    slug = str(ev.get("slug") or "").strip().lower()
    if not slug.startswith("highest-temperature-in-"):
        return None
    m = re.search(r"^Highest temperature in (.+?) on ([A-Za-z]+)\s+(\d{1,2})\??$", title, re.I)
    if not m:
        return None
    city_disp = m.group(1).strip()
    city_key = city_disp.lower()
    if city_key not in CITIES:
        # Попробуем без скобок: "Seoul (Incheon)" -> "seoul"
        base = re.sub(r"\s*\([^)]*\)", "", city_key).strip()
        if base in CITIES:
            city_key = base
        else:
            return None
    month = MONTH_MAP.get(m.group(2).lower())
    day = int(m.group(3))
    if not month:
        return None
    # Год из слага или endDate
    ym = re.search(r"(202\d)", slug)
    if ym:
        year = int(ym.group(1))
    else:
        ed = str(ev.get("endDate") or "")
        year = int(ed[:4]) if len(ed) >= 4 and ed[:4].isdigit() else datetime.now(timezone.utc).year
    try:
        dt = datetime(year, month, day, tzinfo=timezone.utc)
    except ValueError:
        return None
    return city_disp, city_key, dt.strftime("%Y-%m-%d")


def ensemble_bucket_prob(
    members: list[float],
    low: float | None,
    high: float | None,
    unit: str,
    days_ahead: float,
    metar_max: float | None = None,
    bias_shift: float = 0.0,
    sigma_mult: float = SIGMA_CALIB_MULT,
    kernel_sigma: float | None = None,
    rem_max: float | None = None,
    hours_left: float | None = None,
) -> float:
    """Вероятность ведра по ансамблю (чистый разброс членов) + поправка смещения + METAR пол.

    Разброс ансамбля (ens_std самих членов) почти совпадает с фактической остаточной RMSE
    (0.95°C / 1.58°F), поэтому к нему добавляется только минимальное сглаживание сетки
    (KERNEL_SIGMA_C/F или явный kernel_sigma), без широкого ядра base_sigma * 1.3.

    `rem_max` — ожидаемый максимум температуры за оставшиеся часы локального дня (в тех же
    единицах, что `members`). Жёсткое схлопывание в 0.999/0.001 допускается только вечером
    (`hours_left <= PEAK_COLLAPSE_HOURS_LEFT`) и с температурным запасом над `rem_eff`
    (`PEAK_COLLAPSE_MARGIN_C/F`), чтобы шум hourly `best_match` в разгар дня не обнулял
    вероятность вёдер и не вызывал ложные `model_stop`.
    """
    if not members:
        return 0.0
    shifted = [v + bias_shift for v in members] if bias_shift else list(members)
    rem_eff = (float(rem_max) + bias_shift) if rem_max is not None else None
    margin = PEAK_COLLAPSE_MARGIN_F if unit == "F" else PEAK_COLLAPSE_MARGIN_C
    if rem_eff is not None:
        # Мягкий потолок с запасом на ошибку hourly best_match.
        cap = rem_eff + margin
        shifted = [min(v, cap) for v in shifted]
    if metar_max is not None:
        past_peak_window = hours_left is None or float(hours_left) <= PEAK_COLLAPSE_HOURS_LEFT + 1e-9
        if rem_eff is not None and past_peak_window and float(metar_max) >= rem_eff + margin - 1e-9:
            val = float(metar_max)
            in_bucket = (low is None or val >= float(low) - 1e-9) and (
                high is None or val < float(high) - 1e-9
            )
            return 0.999 if in_bucket else 0.001
        # Для сегодняшнего дня фактический максимум не может быть ниже уже зафиксированного METAR/HKO
        eff = [max(v, metar_max) for v in shifted]
    else:
        eff = shifted
    if kernel_sigma is None:
        kernel_sigma = KERNEL_SIGMA_F if unit == "F" else KERNEL_SIGMA_C
    sigma = max(0.05, float(kernel_sigma)) * max(0.5, float(sigma_mult))

    acc = 0.0
    for val in eff:
        if low is None and high is not None:
            p = _norm_cdf((high - val) / sigma)
        elif low is not None and high is None:
            p = 1.0 - _norm_cdf((low - val) / sigma)
        elif low is not None and high is not None:
            p = _norm_cdf((high - val) / sigma) - _norm_cdf((low - val) / sigma)
        else:
            p = 0.0
        acc += p
    return max(0.001, min(0.999, acc / len(eff)))


def fetch_weather_events(http: httpx.Client, store: "WeatherStore | None" = None) -> list[dict]:
    """Загружает все активные дневные температурные события Polymarket с постраничной пагинацией."""
    raw_events: list[dict] = []
    seen_ids: set[str] = set()
    page_size = 100
    store_kv = store
    now_ts = time.time()
    for offset in range(0, 600, page_size):
        try:
            r = http.get(
                f"{GAMMA_BASE}/events",
                params={
                    "active": "true",
                    "closed": "false",
                    "tag_slug": "weather",
                    "limit": page_size,
                    "offset": offset,
                    "order": "volume24hr",
                    "ascending": "false",
                },
            )
            if r.status_code != 200:
                break
            batch = r.json()
        except Exception:
            break
        if not batch:
            break
        for ev in batch:
            eid = str(ev.get("id") or ev.get("slug") or "")
            if eid and eid in seen_ids:
                continue
            if eid:
                seen_ids.add(eid)
            raw_events.append(ev)
        if len(batch) < page_size:
            break

    out: list[dict] = []
    for ev in raw_events:
        parsed = parse_event_city_date(ev)
        if parsed is None:
            continue
        city_disp, city_key, target_date = parsed
        ev_icao = _extract_event_icao(ev)
        cfg_icao = CITIES[city_key][2]
        if ev_icao and ev_icao != cfg_icao:
            log.warning("weather: станция в рынке %s=%s отличается от справочника %s", city_key, ev_icao, cfg_icao)
        buckets = []
        for m in ev.get("markets") or []:
            if m.get("closed") or not m.get("active"):
                continue
            liq = float(m.get("liquidityNum") or 0)
            outs = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else (m.get("outcomes") or [])
            tids = json.loads(m["clobTokenIds"]) if isinstance(m.get("clobTokenIds"), str) else (m.get("clobTokenIds") or [])
            if len(outs) != 2 or len(tids) != 2:
                continue
            yes_idx = 0 if outs[0].lower() == "yes" else (1 if outs[1].lower() == "yes" else None)
            if yes_idx is None:
                continue
            gtitle = str(m.get("groupItemTitle") or "").strip()
            question = str(m.get("question") or "").strip()
            b = parse_temp_bucket(gtitle, question)
            if b is None:
                # Рынок с температурным заголовком не разобрался: фиксируем метку в kv_cache,
                # чтобы смена формата Polymarket не прошла незамеченной.
                _note_unparsed_bucket(store_kv, city_key, gtitle or question[:80], now_ts)
                continue
            low, high, unit = b
            buckets.append({
                "condition_id": str(m.get("conditionId") or "").strip(),
                "title": str(m.get("question") or "").strip(),
                "bucket_label": str(m.get("groupItemTitle") or "").strip() or str(m.get("question") or "")[:40],
                "low": low,
                "high": high,
                "unit": unit,
                "yes_token": tids[yes_idx],
                "no_token": tids[1 - yes_idx],
                "liq": liq,
            })
        if not buckets:
            unparsed = [str(m.get("groupItemTitle") or "").strip() for m in ev.get("markets") or [] if not m.get("closed") and m.get("active")]
            if unparsed:
                _note_unparsed_bucket(store_kv, city_key, f"event {target_date}: " + "; ".join(unparsed[:5]), now_ts)
        if buckets:
            out.append({
                "event_key": f"{city_key}:{target_date}",
                "city": city_disp,
                "city_key": city_key,
                "target_date": target_date,
                "unit": buckets[0]["unit"],
                "station_code": ev_icao or cfg_icao,
                "buckets": buckets,
            })
    return out


def fetch_clob_quotes(http: httpx.Client, tokens: list[str]) -> dict[str, dict]:
    quotes: dict[str, dict] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 80):
        body = []
        for tok in uniq[i : i + 80]:
            body.append({"token_id": tok, "side": "BUY"})
            body.append({"token_id": tok, "side": "SELL"})
        try:
            r = http.post(f"{CLOB_BASE}/prices", json=body)
            if r.status_code != 200:
                continue
            for tok, sides in r.json().items():
                quotes[tok] = {
                    "bid": _finite(sides.get("BUY")),
                    "ask": _finite(sides.get("SELL")),
                }
        except Exception:
            continue
    return quotes


ENSEMBLE_CACHE_TTL = 6 * 3600.0
ENSEMBLE_CACHE_TTL_NEAR = 2 * 3600.0   # ближние рынки (<=30ч): лёгкий best_match/5m обновляем чаще
NEAR_HORIZON_CHECKS = 30.0
ENSEMBLE_429_BACKOFF = 3600.0
_OPEN_METEO_BACKOFF_UNTIL = 0.0


def _is_near_horizon(target_date: str, now: float) -> bool:
    """Целевой локальный день наступает/идёт в пределах ~30ч от now (UTC-дата)."""
    try:
        td = datetime.strptime(str(target_date), "%Y-%m-%d").date()
    except ValueError:
        return False
    now_utc = datetime.fromtimestamp(float(now), tz=timezone.utc)
    horizon = (now_utc + timedelta(hours=NEAR_HORIZON_CHECKS)).date()
    return (now_utc.date() - timedelta(days=1)) <= td <= horizon


def _local_day_start_ts(city_key: str, target_date: str) -> float:
    """Полночь локального дня события (начало дня) в unix-времени."""
    tz = _city_tz(str(city_key))
    dt = datetime.strptime(str(target_date), "%Y-%m-%d").replace(hour=0, minute=0, second=0, tzinfo=tz)
    return dt.timestamp()


def fetch_best_match_daily(
    http: httpx.Client,
    city_units: list[tuple[str, str]],
    store: "WeatherStore | None" = None,
) -> dict[tuple[str, str], float]:
    """Лёгкий запрос daily temperature_2m_max по best_match (AROME/HRRR/ICON-D2 1-3 км) с кэшем 2ч."""
    global _FORECAST_BACKOFF_UNTIL
    now = time.time()
    cached: dict[tuple[str, str], float] = {}
    cached_at = 0.0
    if store is not None:
        try:
            raw = store.get_kv("best_match_daily_cache")
            if raw:
                obj = json.loads(raw)
                cached_at = float(obj.get("fetched_at") or 0.0)
                for k, v in (obj.get("vals") or {}).items():
                    ck, _sep, td = str(k).partition("|")
                    if ck and td and v is not None:
                        cached[(ck, td)] = float(v)
        except Exception:
            cached = {}
            cached_at = 0.0
    if cached and (now - cached_at) <= ENSEMBLE_CACHE_TTL_NEAR:
        return dict(cached)
    if now < _FORECAST_BACKOFF_UNTIL:
        return dict(cached)

    by_unit: dict[str, list[str]] = {"C": [], "F": []}
    seen: set[tuple[str, str]] = set()
    for ck, unit in city_units:
        if ck not in CITIES or (ck, unit) in seen:
            continue
        seen.add((ck, unit))
        by_unit[unit].append(ck)
    out: dict[tuple[str, str], float] = dict(cached)
    for unit, cities in by_unit.items():
        temp_unit = "fahrenheit" if unit == "F" else "celsius"
        for i in range(0, len(cities), 12):
            batch = cities[i : i + 12]
            try:
                r = http.get(
                    FORECAST_URL,
                    params={
                        "latitude": ",".join(str(CITIES[k][0]) for k in batch),
                        "longitude": ",".join(str(CITIES[k][1]) for k in batch),
                        "daily": "temperature_2m_max",
                        "models": "best_match",
                        "forecast_days": 3,
                        "temperature_unit": temp_unit,
                        "timezone": "auto",
                    },
                    timeout=15.0,
                )
                if r.status_code == 429:
                    _FORECAST_BACKOFF_UNTIL = time.time() + _FORECAST_429_BACKOFF
                    log.warning("open-meteo best_match 429 — пауза %d мин", int(_FORECAST_429_BACKOFF // 60))
                    break
                if r.status_code != 200:
                    continue
                payload = r.json()
                items = payload if isinstance(payload, list) else [payload]
                for ck, item in zip(batch, items):
                    daily = item.get("daily") or {}
                    dates = daily.get("time") or []
                    highs = daily.get("temperature_2m_max") or []
                    for idx, dt_str in enumerate(dates):
                        if idx < len(highs) and highs[idx] is not None:
                            out[(ck, str(dt_str))] = float(highs[idx])
            except Exception as exc:
                log.debug("open-meteo best_match error: %s", exc)
    if store is not None and out:
        try:
            store.set_kv(
                "best_match_daily_cache",
                json.dumps({
                    "fetched_at": time.time(),
                    "vals": {f"{ck}|{td}": v for (ck, td), v in out.items()},
                }),
                time.time(),
            )
        except Exception:
            pass
    return out


def _apply_near_best_match_shift(
    ensembles: dict[tuple[str, str], list[float]],
    best_match: dict[tuple[str, str], float],
    now: float,
) -> dict[tuple[str, str], float]:
    """Лёгкий сдвиг ансамбля ближних рынков к свежему best_match (вес 0.25 на обновление).

    Возвращает множитель применения: сдвигаем ансамбль на `(bm - ens_mean) * 0.25`
    и запоминаем время последнего сдвига в kv_cache, чтобы не накапливать его на каждом цикле.
    """
    applied: dict[tuple[str, str], float] = {}
    for (ck, td), members in ensembles.items():
        if not members or (ck, td) not in best_match or not _is_near_horizon(td, now):
            continue
        bm = float(best_match[(ck, td)])
        ens_m = sum(members) / len(members)
        delta = (bm - ens_m) * 0.25
        if abs(delta) < 0.05:
            continue
        ensembles[(ck, td)] = [v + delta for v in members]
        applied[(ck, td)] = round(delta, 3)
    return applied


def fetch_ensembles(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], list[float]]:
    """Тянет 122-членный ансамбль Open-Meteo (ECMWF + GFS + ICON) для уникальных (city_key, unit)."""
    global _OPEN_METEO_BACKOFF_UNTIL
    now = time.time()
    if now < _OPEN_METEO_BACKOFF_UNTIL:
        return {}
    out: dict[tuple[str, str], list[float]] = {}
    # Группируем по unit ('C' или 'F') и батчим по 12 городов за запрос
    by_unit: dict[str, list[str]] = {"C": [], "F": []}
    seen = set()
    for ck, u in city_units:
        if (ck, u) in seen or ck not in CITIES:
            continue
        seen.add((ck, u))
        by_unit[u].append(ck)

    rate_limited = False
    for unit, keys in by_unit.items():
        if rate_limited:
            break
        temp_unit = "fahrenheit" if unit == "F" else "celsius"
        for i in range(0, len(keys), 12):
            batch = keys[i : i + 12]
            lats = ",".join(str(CITIES[k][0]) for k in batch)
            lons = ",".join(str(CITIES[k][1]) for k in batch)
            got_batch = False
            try:
                api_key = (os.environ.get("OPEN_METEO_API_KEY") or "").strip()
                ens_url = "https://customer-ensemble-api.open-meteo.com/v1/ensemble" if api_key else ENSEMBLE_URL
                params = {
                    "latitude": lats,
                    "longitude": lons,
                    "daily": "temperature_2m_max",
                    "models": "ecmwf_ifs025,gfs_seamless,icon_seamless",
                    "forecast_days": 4,
                    "temperature_unit": temp_unit,
                    "timezone": "auto",
                }
                if api_key:
                    params["apikey"] = api_key
                r = http.get(ens_url, params=params, timeout=25.0)
                if r.status_code == 429:
                    _OPEN_METEO_BACKOFF_UNTIL = time.time() + ENSEMBLE_429_BACKOFF
                    log.warning("open-meteo 429 (дневной лимит) — пауза %d мин, работаем на кэше", int(ENSEMBLE_429_BACKOFF // 60))
                    rate_limited = True
                    break
                if r.status_code != 200:
                    continue
                payload = r.json()
                items = payload if isinstance(payload, list) else [payload]
                for ck, item in zip(batch, items):
                    daily = item.get("daily") or {}
                    dates = daily.get("time") or []
                    member_cols = [
                        vals for k, vals in daily.items()
                        if k.startswith("temperature_2m_max") and isinstance(vals, list)
                    ]
                    for idx, dt_str in enumerate(dates):
                        vals = [float(col[idx]) for col in member_cols if idx < len(col) and col[idx] is not None]
                        if vals:
                            out[(ck, dt_str)] = vals
                            got_batch = True
            except Exception as exc:
                log.warning("open-meteo batch error: %s", exc)

            if not got_batch:
                continue
            # High-res best_match коррекция (AROME/HRRR/ICON-D2 1-3 км убирает смещение грубой 0.25° сетки)
            try:
                rf = http.get(
                    FORECAST_URL,
                    params={
                        "latitude": lats,
                        "longitude": lons,
                        "daily": "temperature_2m_max",
                        "models": "best_match",
                        "forecast_days": 4,
                        "temperature_unit": temp_unit,
                        "timezone": "auto",
                    },
                    timeout=20.0,
                )
                if rf.status_code == 429:
                    _OPEN_METEO_BACKOFF_UNTIL = time.time() + ENSEMBLE_429_BACKOFF
                    rate_limited = True
                    break
                if rf.status_code == 200:
                    fp = rf.json()
                    fitems = fp if isinstance(fp, list) else [fp]
                    for ck, item in zip(batch, fitems):
                        daily = item.get("daily") or {}
                        dates = daily.get("time") or []
                        highs = daily.get("temperature_2m_max") or []
                        for idx, dt_str in enumerate(dates):
                            if idx < len(highs) and highs[idx] is not None and (ck, dt_str) in out:
                                members = out[(ck, dt_str)]
                                ens_m = sum(members) / len(members)
                                shift = (float(highs[idx]) - ens_m) * 0.25
                                out[(ck, dt_str)] = [v + shift for v in members]
            except Exception:
                pass
    return out


_NOAA_GRID_CACHE: dict[str, str] = {}


def _is_us_city(ck: str) -> bool:
    info = CITIES.get(ck)
    if not info:
        return False
    lat, lon, _icao, _tz = info
    return 24.0 <= lat <= 50.0 and -125.0 <= lon <= -66.0


def _to_unit(temp_c: float, unit: str) -> float:
    return (temp_c * 9.0 / 5.0 + 32.0) if unit == "F" else temp_c


def fetch_open_meteo_5model(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[float, float]]:
    """Лёгкий 5-модельный Open-Meteo v1/forecast (ECMWF+GFS+ICON+GEM+JMA, в ~20x меньше квоты чем ensemble-api)."""
    out: dict[tuple[str, str], tuple[float, float]] = {}
    by_unit: dict[str, list[str]] = {"C": [], "F": []}
    seen: set[tuple[str, str]] = set()
    for ck, u in city_units:
        if (ck, u) in seen or ck not in CITIES:
            continue
        seen.add((ck, u))
        by_unit[u].append(ck)

    base_sd = {"C": 1.0, "F": 1.8}
    api_key = (os.environ.get("OPEN_METEO_API_KEY") or "").strip()
    url = "https://customer-api.open-meteo.com/v1/forecast" if api_key else FORECAST_URL
    for unit, keys in by_unit.items():
        temp_unit = "fahrenheit" if unit == "F" else "celsius"
        for i in range(0, len(keys), 15):
            batch = keys[i : i + 15]
            params = {
                "latitude": ",".join(str(CITIES[k][0]) for k in batch),
                "longitude": ",".join(str(CITIES[k][1]) for k in batch),
                "daily": "temperature_2m_max",
                "models": "ecmwf_ifs025,gfs_seamless,icon_seamless,gem_seamless,jma_seamless",
                "forecast_days": 4,
                "temperature_unit": temp_unit,
                "timezone": "auto",
            }
            if api_key:
                params["apikey"] = api_key
            try:
                r = http.get(url, params=params, timeout=20.0)
                if r.status_code != 200:
                    continue
                payload = r.json()
                items = payload if isinstance(payload, list) else [payload]
                for ck, item in zip(batch, items):
                    daily = item.get("daily") or {}
                    dates = daily.get("time") or []
                    mcols = [v for k, v in daily.items() if k.startswith("temperature_2m_max") and isinstance(v, list)]
                    for idx, dt_str in enumerate(dates):
                        vals = [float(col[idx]) for col in mcols if idx < len(col) and col[idx] is not None]
                        if vals:
                            mu = sum(vals) / len(vals)
                            var_m = sum((x - mu) ** 2 for x in vals) / max(1, len(vals) - 1) if len(vals) > 1 else 0.0
                            sd = math.sqrt(var_m + base_sd[unit] ** 2)
                            out[(ck, dt_str)] = (round(mu, 2), round(sd, 2))
            except Exception as exc:
                log.debug("open-meteo 5m error: %s", exc)
    return out


def fetch_met_no_forecasts(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[float, float]]:
    """Резервный провайдер MET Norway (бесплатный, без ключа, ECMWF/MEPS по всему миру)."""
    out: dict[tuple[str, str], tuple[float, float]] = {}
    seen: set[tuple[str, str]] = set()
    for ck, unit in city_units:
        if (ck, unit) in seen or ck not in CITIES:
            continue
        seen.add((ck, unit))
        lat, lon, _icao, _tz_name = CITIES[ck]
        tz = _city_tz(ck)
        try:
            r = http.get(
                METNO_URL,
                params={"lat": f"{lat:.4f}", "lon": f"{lon:.4f}"},
                headers=PROVIDER_HEADERS,
                timeout=15.0,
            )
            if r.status_code != 200:
                continue
            ts_list = (r.json().get("properties") or {}).get("timeseries") or []
        except Exception as exc:
            log.debug("met.no error %s: %s", ck, exc)
            continue

        by_day: dict[str, list[float]] = {}
        for entry in ts_list:
            t_str = entry.get("time")
            if not t_str:
                continue
            try:
                dt_utc = datetime.fromisoformat(str(t_str).replace("Z", "+00:00"))
            except ValueError:
                continue
            day_str = dt_utc.astimezone(tz).strftime("%Y-%m-%d")
            data = entry.get("data") or {}
            inst = (data.get("instant") or {}).get("details") or {}
            t_val = _finite(inst.get("air_temperature"))
            if t_val is not None:
                by_day.setdefault(day_str, []).append(t_val)
            next6 = (data.get("next_6_hours") or {}).get("details") or {}
            t_max6 = _finite(next6.get("air_temperature_max"))
            if t_max6 is not None:
                by_day.setdefault(day_str, []).append(t_max6)

        std_u = 2.5 if unit == "F" else 1.4
        for day_str, vals in by_day.items():
            if len(vals) >= 3:
                out[(ck, day_str)] = (round(_to_unit(max(vals), unit), 2), std_u)
    return out


def fetch_noaa_forecasts(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[float, float]]:
    """Резервный провайдер NOAA / National Weather Service (бесплатный, без ключа, города США)."""
    out: dict[tuple[str, str], tuple[float, float]] = {}
    seen: set[tuple[str, str]] = set()
    for ck, unit in city_units:
        if (ck, unit) in seen or not _is_us_city(ck):
            continue
        seen.add((ck, unit))
        lat, lon, _icao, _tz = CITIES[ck]
        f_url = _NOAA_GRID_CACHE.get(ck)
        if not f_url:
            try:
                rp = http.get(NOAA_POINTS_URL.format(lat=lat, lon=lon), headers=PROVIDER_HEADERS, timeout=12.0)
                if rp.status_code != 200:
                    continue
                f_url = ((rp.json().get("properties") or {}).get("forecast") or "").strip()
                if not f_url:
                    continue
                _NOAA_GRID_CACHE[ck] = f_url
            except Exception:
                continue
        try:
            rf = http.get(f_url, headers=PROVIDER_HEADERS, timeout=12.0)
            if rf.status_code != 200:
                continue
            periods = (rf.json().get("properties") or {}).get("periods") or []
        except Exception:
            continue

        std_u = 2.3 if unit == "F" else 1.3
        for p in periods:
            if not p.get("isDaytime"):
                continue
            st = str(p.get("startTime") or "")
            if len(st) < 10:
                continue
            day_str = st[:10]
            temp = _finite(p.get("temperature"))
            if temp is None:
                continue
            p_unit = str(p.get("temperatureUnit") or "F").upper()
            if p_unit == "F" and unit == "C":
                temp = (temp - 32.0) * 5.0 / 9.0
            elif p_unit == "C" and unit == "F":
                temp = temp * 9.0 / 5.0 + 32.0
            out[(ck, day_str)] = (round(temp, 2), std_u)
    return out


_YANDEX_BACKOFF_UNTIL = 0.0
_YANDEX_LAST_ERR = ""


def _load_yandex_keys() -> tuple[list[str], bool]:
    """Читает список ключей Яндекс Погоды из /app/data/yandex_keys.txt (на лету) или env YANDEX_WEATHER_KEYS/KEY.
    Возвращает (keys, explicitly_disabled). Файл с 'OFF' отключает провайдер без рестарта."""
    key_file = db_path().parent / "yandex_keys.txt"
    if key_file.is_file():
        try:
            lines = [ln.strip() for ln in key_file.read_text(encoding="utf-8").splitlines() if ln.strip() and not ln.strip().startswith("#")]
            if lines and lines[0].upper() in ("OFF", "NONE", "DISABLED", "0"):
                return [], True
            if lines:
                return lines, False
        except Exception:
            pass
    raw = (os.environ.get("YANDEX_WEATHER_KEYS") or os.environ.get("YANDEX_WEATHER_KEY") or "").strip()
    if raw.upper() in ("OFF", "NONE", "DISABLED", "0"):
        return [], True
    keys = [k.strip() for k in raw.replace(";", ",").split(",") if k.strip()]
    return keys, False


def fetch_yandex_forecasts(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[float, float]]:
    """Резервный провайдер Яндекс Погода v2: ротация ключей (файл yandex_keys.txt или env) и автоотключение при 403/429."""
    global _YANDEX_BACKOFF_UNTIL, _YANDEX_LAST_ERR
    now = time.time()
    keys, disabled = _load_yandex_keys()
    if disabled or not keys or now < _YANDEX_BACKOFF_UNTIL:
        return {}

    out: dict[tuple[str, str], tuple[float, float]] = {}
    seen: set[tuple[str, str]] = set()
    key_idx = 0
    _YANDEX_LAST_ERR = ""

    for ck, unit in city_units:
        if (ck, unit) in seen or ck not in CITIES:
            continue
        seen.add((ck, unit))
        lat, lon, _icao, _tz = CITIES[ck]
        forecasts = None
        while key_idx < len(keys):
            headers = {**PROVIDER_HEADERS, "X-Yandex-Weather-Key": keys[key_idx]}
            try:
                r = http.get(
                    YANDEX_URL,
                    params={"lat": f"{lat:.4f}", "lon": f"{lon:.4f}", "limit": 4, "hours": "true"},
                    headers=headers,
                    timeout=12.0,
                )
                if r.status_code == 200:
                    forecasts = r.json().get("forecasts") or []
                    break
                if r.status_code in (401, 403):
                    log.warning("yandex key #%d -> %s (истёк/невалиден), переключаемся дальше", key_idx + 1, r.status_code)
                    _YANDEX_LAST_ERR = f"{r.status_code} (ключ истёк)"
                    key_idx += 1
                    continue
                if r.status_code == 429:
                    log.warning("yandex key #%d -> 429 (лимит), переключаемся дальше", key_idx + 1)
                    _YANDEX_LAST_ERR = "429 (лимит)"
                    key_idx += 1
                    continue
                break
            except Exception as exc:
                log.debug("yandex weather error %s: %s", ck, exc)
                break

        if key_idx >= len(keys):
            backoff = 6 * 3600.0 if "истёк" in _YANDEX_LAST_ERR else 3600.0
            _YANDEX_BACKOFF_UNTIL = time.time() + backoff
            log.warning("yandex: все ключи (%d) недоступны (%s) — пауза %d мин, работают резервы", len(keys), _YANDEX_LAST_ERR, int(backoff // 60))
            break
        if not forecasts:
            continue

        std_u = 2.5 if unit == "F" else 1.4
        for f in forecasts:
            day_str = str(f.get("date") or "")[:10]
            if not day_str:
                continue
            temps: list[float] = []
            for h in f.get("hours") or []:
                tv = _finite(h.get("temp"))
                if tv is not None:
                    temps.append(tv)
            day_part = (f.get("parts") or {}).get("day") or {}
            tmax = _finite(day_part.get("temp_max"))
            if tmax is not None:
                temps.append(tmax)
            if temps:
                out[(ck, day_str)] = (round(_to_unit(max(temps), unit), 2), std_u)
    return out


def _blend_backup_ensemble(preds: list[tuple[float, float]]) -> list[float]:
    """Строит 25-членный синтетический ансамбль из одного или нескольких резервных провайдеров."""
    if not preds:
        return []
    from statistics import NormalDist
    means = [p[0] for p in preds]
    mu = sum(means) / len(means)
    var_between = sum((m - mu) ** 2 for m in means) / max(1, len(means))
    var_within = sum(p[1] * p[1] for p in preds) / len(preds)
    sd = max(0.8, math.sqrt(var_within + var_between))
    nd = NormalDist(mu, sd)
    return [round(nd.inv_cdf((i + 0.5) / 25.0), 3) for i in range(25)]


def fetch_hko_current_temp(http: httpx.Client) -> float | None:
    """Читает текущую температуру Hong Kong Observatory (HKO Open Data API) в °C."""
    try:
        r = http.get(HKO_RHRREAD_URL, headers=PROVIDER_HEADERS, timeout=12.0)
        if r.status_code != 200:
            return None
        for row in (r.json().get("temperature") or {}).get("data") or []:
            if str(row.get("place") or "").strip().lower() == "hong kong observatory":
                val = _finite(row.get("value"))
                if val is not None:
                    return val
    except Exception:
        return None
    return None


_METAR_T_RE = re.compile(r"(?:^|\s)T([01])(\d{3})(\d{4})(?=\s|$)")


def _metar_half_up(value: float) -> float:
    """Округление к ближайшему целому, half-up (как в правилах резолва Polymarket)."""
    return float(math.floor(float(value) + 0.5))


def parse_metar_temp_c(row: dict) -> float | None:
    """Температура наблюдения METAR в °C.

    Правила резолва Polymarket: SPECI не считается; приоритет у часовой T-группы
    (десятые доли °C), иначе используется целая `temp` из ответа AWC.
    """
    if not isinstance(row, dict):
        return None
    raw = str(row.get("rawOb") or "").strip()
    mtype = str(row.get("metarType") or "").upper()
    if mtype == "SPECI" or raw.upper().startswith("SPECI"):
        return None
    m = _METAR_T_RE.search(raw)
    if m:
        sign = -1.0 if m.group(1) == "1" else 1.0
        return sign * float(m.group(2)) / 10.0
    return _finite(row.get("temp"))


def fetch_metar_today_stats(
    http: httpx.Client,
    city_keys: list[str],
    station_overrides: dict[str, str] | None = None,
    store: "WeatherStore | None" = None,
) -> dict[str, dict]:
    """Фактические METAR за сегодня по локальной дате станции (+ HKO для Гонконга).

    Возвращает по городу: max_raw (°C, половина десятых), max_rounded (half-up °C),
    last (последняя температура °C), last_ts (время последнего наблюдения).
    """
    overrides = station_overrides or {}
    city_station: dict[str, str] = {}
    for k in set(city_keys):
        if k in CITIES:
            city_station[k] = (overrides.get(k) or CITIES[k][2]).upper()

    icaos = sorted({code for code in city_station.values() if code != "HKO"})
    by_icao: dict[str, list[tuple[int, float]]] = {}
    for i in range(0, len(icaos), 25):
        chunk = ",".join(icaos[i : i + 25])
        try:
            r = http.get(METAR_URL, params={"ids": chunk, "hours": 24, "format": "json"}, timeout=15.0)
            if r.status_code != 200:
                continue
            for row in r.json():
                code = str(row.get("icaoId") or "").upper()
                temp = parse_metar_temp_c(row)
                obs = row.get("obsTime")
                if code and temp is not None and obs is not None:
                    by_icao.setdefault(code, []).append((int(obs), float(temp)))
        except Exception:
            continue

    now_utc = datetime.now(timezone.utc)
    out: dict[str, dict] = {}
    hko_temp: float | None = None
    if "HKO" in city_station.values():
        hko_temp = fetch_hko_current_temp(http)

    for ck, code in city_station.items():
        tz = _city_tz(ck)
        local_today = now_utc.astimezone(tz).strftime("%Y-%m-%d")
        if code == "HKO":
            if hko_temp is None:
                continue
            today_max = float(hko_temp)
            if store is not None:
                try:
                    prev = store.get_kv(f"hko_daily_max:{local_today}")
                    if prev:
                        today_max = max(today_max, float(prev))
                except Exception:
                    pass
                try:
                    store.set_kv(f"hko_daily_max:{local_today}", str(today_max), time.time())
                except Exception:
                    pass
            out[ck] = {
                "max_raw": today_max,
                "max_rounded": _metar_half_up(today_max),
                "last": float(hko_temp),
                "last_ts": int(now_utc.timestamp()),
            }
            continue
        obs_list = by_icao.get(code) or []
        today = [
            (ts, t)
            for ts, t in obs_list
            if datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(tz).strftime("%Y-%m-%d") == local_today
        ]
        if not today:
            continue
        today.sort(key=lambda x: x[0])
        mx = max(t for _ts, t in today)
        last_ts, last_t = today[-1]
        out[ck] = {
            "max_raw": mx,
            "max_rounded": _metar_half_up(mx),
            "last": last_t,
            "last_ts": int(last_ts),
        }
    return out


def fetch_metar_today_max(
    http: httpx.Client,
    city_keys: list[str],
    station_overrides: dict[str, str] | None = None,
    store: "WeatherStore | None" = None,
) -> dict[str, float]:
    """Совместимая обёртка: max °C по городу (сырое значение до округления half-up)."""
    stats = fetch_metar_today_stats(http, city_keys, station_overrides=station_overrides, store=store)
    return {ck: float(info["max_raw"]) for ck, info in stats.items()}


def _metar_value_for_unit(info: dict | None, unit: str) -> float | None:
    """Максимум METAR в единицах рынка, округлённый half-up к целому градусу."""
    if not info:
        return None
    raw = info.get("max_raw")
    if raw is None:
        return None
    temp_c = float(raw)
    if unit == "F":
        return _metar_half_up(temp_c * 9.0 / 5.0 + 32.0)
    return _metar_half_up(temp_c)


HOURLY_TTL_SEC = 1800.0
_HOURLY_CACHE_KEY = "hourly_profile_cache"
_FORECAST_BACKOFF_UNTIL = 0.0
_FORECAST_429_BACKOFF = 3600.0


def _parse_hourly_profile(payload: dict, target_date: str, tz, now_utc: datetime) -> dict | None:
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    temps = hourly.get("temperature_2m") or []
    if not times or not temps:
        return None
    local_now = now_utc.astimezone(tz)
    current_hour = local_now.replace(minute=0, second=0, microsecond=0)
    all_vals: list[float] = []
    rem_vals: list[float] = []
    for ts_str, val in zip(times, temps):
        if val is None or not str(ts_str).startswith(target_date):
            continue
        try:
            hour_dt = datetime.strptime(str(ts_str), "%Y-%m-%dT%H:%M").replace(tzinfo=tz)
        except ValueError:
            continue
        all_vals.append(float(val))
        if hour_dt >= current_hour:
            rem_vals.append(float(val))
    if not all_vals or not rem_vals:
        return None
    return {"full_max": max(all_vals), "rem_max": max(rem_vals)}


def fetch_remaining_day_profiles(
    http: httpx.Client,
    city_units: list[tuple[str, str]],
    target_dates: dict[str, str],
    now_utc: datetime,
    store: "WeatherStore | None" = None,
) -> dict[tuple[str, str], dict]:
    """Ожидаемый максимум оставшихся часов локального дня по hourly best_match.

    Запрашивается только для городов с торгуемым сегодняшним рынком; кэш в kv_cache
    `HOURLY_TTL_SEC` (защита от лишних запросов, при 429 — часовой backoff).
    """
    global _FORECAST_BACKOFF_UNTIL
    keys: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for ck, _unit in city_units:
        td = target_dates.get(ck)
        if not td or ck not in CITIES or (ck, td) in seen:
            continue
        seen.add((ck, td))
        keys.append((ck, td))
    if not keys:
        return {}
    now_ts = time.time()
    cached_profiles: dict[tuple[str, str], dict] = {}
    fetched_at = 0.0
    if store is not None:
        try:
            raw = store.get_kv(_HOURLY_CACHE_KEY)
            if raw:
                cache = json.loads(raw)
                fetched_at = float(cache.get("fetched_at") or 0.0)
                for k, v in (cache.get("profiles") or {}).items():
                    ck, _sep, td = str(k).partition("|")
                    if ck and td and isinstance(v, dict):
                        cached_profiles[(ck, td)] = v
        except Exception:
            cached_profiles = {}
            fetched_at = 0.0
    if cached_profiles and (now_ts - fetched_at) <= HOURLY_TTL_SEC:
        return {k: cached_profiles[k] for k in keys if k in cached_profiles}
    if now_ts < _FORECAST_BACKOFF_UNTIL:
        return {k: cached_profiles[k] for k in keys if k in cached_profiles}

    unit_by_city = {ck: unit for ck, unit in city_units}
    by_unit: dict[str, list[str]] = {"C": [], "F": []}
    for ck, _td in keys:
        u = unit_by_city.get(ck, "C")
        if ck not in by_unit[u]:
            by_unit[u].append(ck)

    profiles: dict[tuple[str, str], dict] = dict(cached_profiles)
    for unit, cities in by_unit.items():
        if not cities:
            continue
        temp_unit = "fahrenheit" if unit == "F" else "celsius"
        for i in range(0, len(cities), 12):
            batch = cities[i : i + 12]
            try:
                r = http.get(
                    FORECAST_URL,
                    params={
                        "latitude": ",".join(str(CITIES[k][0]) for k in batch),
                        "longitude": ",".join(str(CITIES[k][1]) for k in batch),
                        "hourly": "temperature_2m",
                        "forecast_days": 2,
                        "temperature_unit": temp_unit,
                        "timezone": "auto",
                    },
                    timeout=20.0,
                )
                if r.status_code == 429:
                    _FORECAST_BACKOFF_UNTIL = time.time() + _FORECAST_429_BACKOFF
                    log.warning(
                        "open-meteo forecast 429 — hourly-профиль на паузе %d мин",
                        int(_FORECAST_429_BACKOFF // 60),
                    )
                    break
                if r.status_code != 200:
                    continue
                payload = r.json()
                items = payload if isinstance(payload, list) else [payload]
                for ck, item in zip(batch, items):
                    td = target_dates.get(ck)
                    if not td or not isinstance(item, dict):
                        continue
                    prof = _parse_hourly_profile(item, td, _city_tz(ck), now_utc)
                    if prof:
                        profiles[(ck, td)] = prof
            except Exception as exc:
                log.debug("open-meteo hourly error: %s", exc)
    if store is not None and profiles:
        try:
            payload = {
                "fetched_at": time.time(),
                "profiles": {f"{ck}|{td}": v for (ck, td), v in profiles.items()},
            }
            store.set_kv(_HOURLY_CACHE_KEY, json.dumps(payload), time.time())
            fetched_at = float(payload["fetched_at"])
        except Exception:
            pass
    # Вернуть только актуальные ключи
    out: dict[tuple[str, str], dict] = {}
    for k in keys:
        if k in profiles:
            out[k] = profiles[k]
        elif k in cached_profiles:
            out[k] = cached_profiles[k]
    return out


class WeatherStore:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._bias_cache_yes_cnt: int | None = None
        self._bias_cache: dict[str, float] = {}
        self._init()

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly and self.path.exists():
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=15)
        else:
            conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout=10000")
        return conn

    def _init(self) -> None:
        with self._connect() as conn:
            conn.execute("pragma journal_mode=wal")
            conn.execute("pragma synchronous=normal")
            conn.executescript(
                """
                create table if not exists markets (
                  condition_id text primary key,
                  event_key text not null,
                  city text not null,
                  city_key text not null,
                  target_date text not null,
                  unit text not null,
                  bucket_label text not null,
                  title text not null,
                  yes_token text not null,
                  no_token text not null,
                  liq real not null default 0,
                  outcome text,
                  resolved_at text,
                  created_at text not null
                );
                create index if not exists wm_event_idx on markets(event_key);
                create index if not exists wm_outcome_idx on markets(outcome, target_date);

                create table if not exists snapshots (
                  id integer primary key autoincrement,
                  condition_id text not null,
                  ts real not null,
                  p_ens_yes real not null,
                  ens_mean real,
                  ens_std real,
                  ens_n integer not null default 0,
                  metar_max real,
                  yes_bid real,
                  yes_ask real,
                  no_bid real,
                  no_ask real,
                  edge_yes real,
                  edge_no real
                );
                create index if not exists ws_cid_ts_idx on snapshots(condition_id, ts);
                create index if not exists ws_ts_idx on snapshots(ts, condition_id);

                create table if not exists ensemble_cache (
                  city_key text not null,
                  target_date text not null,
                  members_json text not null,
                  fetched_at real not null,
                  primary key (city_key, target_date)
                );

                create table if not exists paper_account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
                );

                create table if not exists paper_orders (
                  condition_id text primary key,
                  event_key text not null,
                  city text not null,
                  target_date text not null,
                  bucket_label text not null,
                  side text not null,
                  limit_px real not null,
                  p_ens_placed real not null,
                  stake real not null,
                  placed_at real not null,
                  status text not null default 'open',
                  updated_at text not null
                );

                create table if not exists paper_bets (
                  condition_id text primary key,
                  event_key text not null,
                  city text not null,
                  target_date text not null,
                  bucket_label text not null,
                  title text not null,
                  side text not null,
                  trigger text not null,
                  entry_px real not null,
                  p_ens_entry real not null,
                  p_ens_now real,
                  stake real not null,
                  shares real not null,
                  mark real,
                  opened_at text not null,
                  status text not null default 'open',
                  closed_at text,
                  close_px real,
                  close_reason text not null default '',
                  pnl real
                );
                create index if not exists wb_event_idx on paper_bets(event_key);
                create index if not exists wb_status_idx on paper_bets(status, closed_at);

                create table if not exists equity_snapshots (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null
                );

                create table if not exists kv_cache (
                  k text primary key,
                  v text not null,
                  updated_at real not null
                );

                create table if not exists provider_forecasts (
                  provider text not null,
                  city_key text not null,
                  target_date text not null,
                  unit text not null,
                  pred_max real not null,
                  pred_std real not null,
                  fetched_at real not null,
                  primary key (provider, city_key, target_date)
                );
                create index if not exists pf_date_idx on provider_forecasts(target_date);

                create table if not exists provider_forecasts_log (
                  id integer primary key autoincrement,
                  provider text not null,
                  city_key text not null,
                  target_date text not null,
                  unit text not null,
                  pred_max real not null,
                  pred_std real not null,
                  fetched_at real not null
                );
                create index if not exists pfl_lookup_idx
                  on provider_forecasts_log(provider, city_key, target_date, fetched_at);
                """
            )
            now = _now_iso()
            conn.execute("insert or ignore into paper_account (id, cash, started_at) values (1, ?, ?)", (START_CASH, now))
            if conn.execute("select count(*) from equity_snapshots").fetchone()[0] == 0:
                conn.execute("insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)", (now, START_CASH, START_CASH))
            # Мягкая миграция: колонка fill_reason в paper_bets (не трогает существующие закрытые сделки)
            cols = {r["name"] for r in conn.execute("pragma table_info(paper_bets)")}
            if "fill_reason" not in cols:
                conn.execute("alter table paper_bets add column fill_reason text not null default ''")
            if "fee" not in cols:
                conn.execute("alter table paper_bets add column fee real not null default 0")

    def compute_city_biases(self) -> dict[str, float]:
        """Считает каузальную поправку смещения (факт − прогноз) по закрытым событиям каждой станции."""
        with self._connect(readonly=True) as conn:
            yes_cnt = int(
                conn.execute("select count(*) from markets where outcome = 'Yes'").fetchone()[0] or 0
            )
            if self._bias_cache_yes_cnt == yes_cnt:
                return dict(self._bias_cache)
            # Каузально: среднее ens_mean только по снимкам до локальной полуночи дня события
            # (раньше брались все снимки, включая последние часы с уже фактическим максимумом).
            rows = []
            for mk in conn.execute(
                """select m.condition_id, m.city_key, m.unit, m.target_date, m.bucket_label, m.title
                   from markets m where m.outcome = 'Yes'"""
            ).fetchall():
                cutoff = _local_day_start_ts(str(mk["city_key"]), str(mk["target_date"]))
                mu_row = conn.execute(
                    "select avg(s.ens_mean) as mu from snapshots s where s.condition_id = ? and s.ens_mean is not null and s.ts < ?",
                    (mk["condition_id"], cutoff),
                ).fetchone()
                mu = mu_row["mu"] if mu_row else None
                rows.append({
                    "condition_id": mk["condition_id"], "city_key": mk["city_key"], "unit": mk["unit"],
                    "target_date": mk["target_date"], "bucket_label": mk["bucket_label"],
                    "title": mk["title"], "mu": mu,
                })
        by_city: dict[str, tuple[str, list[float]]] = {}
        for r in rows:
            if r["mu"] is None:
                continue
            b = parse_temp_bucket(str(r["bucket_label"] or ""), str(r["title"] or ""))
            if not b or b[0] is None or b[1] is None:
                continue
            ctr = (b[0] + b[1]) / 2.0
            err = ctr - float(r["mu"])
            ck = str(r["city_key"]).lower()
            u = str(r["unit"] or b[2])
            if ck not in by_city:
                by_city[ck] = (u, [])
            by_city[ck][1].append(err)
        out: dict[str, float] = {}
        for ck, (u, errs) in by_city.items():
            if len(errs) < MIN_BIAS_SAMPLES:
                continue
            mean_err = sum(errs) / len(errs)
            clip = BIAS_CLIP_F if u == "F" else BIAS_CLIP_C
            out[ck] = round(max(-clip, min(clip, mean_err)), 2)
        self._bias_cache_yes_cnt = yes_cnt
        self._bias_cache = dict(out)
        return out

    def _balances(self, conn: sqlite3.Connection) -> tuple[float, float]:
        cash = float(conn.execute("select cash from paper_account where id = 1").fetchone()["cash"])
        marked = 0.0
        for r in conn.execute("select shares, entry_px, mark from paper_bets where status = 'open'"):
            mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_px"])
            marked += float(r["shares"]) * mk
        return cash, cash + marked

    def _record_equity(self, conn: sqlite3.Connection) -> None:
        cash, eq = self._balances(conn)
        conn.execute(
            "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
            (_now_iso(), round(cash, 4), round(eq, 4)),
        )

    def load_ensemble_cache(self, now: float) -> tuple[dict[tuple[str, str], list[float]], set[tuple[str, str]]]:
        """Возвращает (все сохранённые ансамбли <= 36ч, свежие ключи <= ENSEMBLE_CACHE_TTL)."""
        cached: dict[tuple[str, str], list[float]] = {}
        fresh: set[tuple[str, str]] = set()
        with self._connect() as conn:
            rows = conn.execute(
                "select city_key, target_date, members_json, fetched_at from ensemble_cache where fetched_at >= ?",
                (now - 36 * 3600.0,),
            ).fetchall()
        for r in rows:
            try:
                vals = [float(x) for x in json.loads(r["members_json"])]
            except Exception:
                continue
            if not vals:
                continue
            key = (str(r["city_key"]), str(r["target_date"]))
            cached[key] = vals
            if (now - float(r["fetched_at"])) <= ENSEMBLE_CACHE_TTL:
                fresh.add(key)
        return cached, fresh

    def update_ensemble_members(self, ensembles: dict[tuple[str, str], list[float]]) -> None:
        """Обновляет состав ансамбля без сброса fetched_at (не продлевает TTL основного источника)."""
        if not ensembles:
            return
        with self._connect() as conn:
            for (ck, td), vals in ensembles.items():
                if not vals:
                    continue
                conn.execute(
                    "update ensemble_cache set members_json = ? where city_key = ? and target_date = ?",
                    (json.dumps([round(v, 3) for v in vals]), ck, td),
                )

    def save_ensemble_cache(self, ensembles: dict[tuple[str, str], list[float]], now: float) -> None:
        if not ensembles:
            return
        with self._connect() as conn:
            for (ck, td), vals in ensembles.items():
                if not vals:
                    continue
                conn.execute(
                    """insert into ensemble_cache (city_key, target_date, members_json, fetched_at)
                       values (?, ?, ?, ?)
                       on conflict(city_key, target_date) do update set
                         members_json = excluded.members_json,
                         fetched_at = excluded.fetched_at""",
                    (ck, td, json.dumps([round(v, 3) for v in vals]), now),
                )
            conn.execute("delete from ensemble_cache where fetched_at < ?", (now - 5 * 86400.0,))

    def get_kv(self, key: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute("select v from kv_cache where k = ?", (key,)).fetchone()
        return str(row["v"]) if row else None

    def set_kv(self, key: str, value: str, now: float) -> None:
        with self._connect() as conn:
            conn.execute(
                "insert into kv_cache (k, v, updated_at) values (?, ?, ?) on conflict(k) do update set v = excluded.v, updated_at = excluded.updated_at",
                (key, value, now),
            )

    def load_provider_cache(self, provider: str, now: float, ttl_near: float | None = None) -> tuple[dict[tuple[str, str], tuple[float, float]], set[tuple[str, str]]]:
        """Возвращает (кэш прогнозов провайдера <= 36ч, свежие ключи <= ENSEMBLE_CACHE_TTL).

        `ttl_near` — сокращённый TTL для ближних рынков (target_date в пределах ~30ч).
        """
        cached: dict[tuple[str, str], tuple[float, float]] = {}
        fresh: set[tuple[str, str]] = set()
        with self._connect() as conn:
            rows = conn.execute(
                "select city_key, target_date, pred_max, pred_std, fetched_at from provider_forecasts where provider = ? and fetched_at >= ?",
                (provider, now - 36 * 3600.0),
            ).fetchall()
        for r in rows:
            key = (str(r["city_key"]), str(r["target_date"]))
            cached[key] = (float(r["pred_max"]), float(r["pred_std"]))
            ttl = ENSEMBLE_CACHE_TTL
            if ttl_near is not None and _is_near_horizon(str(r["target_date"]), now):
                ttl = ttl_near
            if (now - float(r["fetched_at"])) <= ttl:
                fresh.add(key)
        return cached, fresh

    def save_provider_forecasts(
        self,
        provider: str,
        preds: dict[tuple[str, str], tuple[float, float]],
        unit_by_city: dict[str, str],
        now: float,
    ) -> None:
        if not preds:
            return
        with self._connect() as conn:
            for (ck, td), (mu, sd) in preds.items():
                u = unit_by_city.get(ck, "C")
                mu_r, sd_r = round(float(mu), 2), round(float(sd), 2)
                conn.execute(
                    """insert into provider_forecasts (provider, city_key, target_date, unit, pred_max, pred_std, fetched_at)
                       values (?, ?, ?, ?, ?, ?, ?)
                       on conflict(provider, city_key, target_date) do update set
                         unit = excluded.unit, pred_max = excluded.pred_max,
                         pred_std = excluded.pred_std, fetched_at = excluded.fetched_at""",
                    (provider, ck, td, u, mu_r, sd_r, now),
                )
                # Append-only история прогнозов по времени (для честного 2/3 -> 1/3 бэктеста бленда без lookahead)
                conn.execute(
                    """insert into provider_forecasts_log (provider, city_key, target_date, unit, pred_max, pred_std, fetched_at)
                       values (?, ?, ?, ?, ?, ?, ?)""",
                    (provider, ck, td, u, mu_r, sd_r, now),
                )

    def seed_ensembles_from_snapshots(self) -> dict[tuple[str, str], list[float]]:
        """Аварийный фолбэк при 429 до первого кэша: восстанавливает ансамбль по последним (ens_mean, ens_std) из snapshots."""
        from statistics import NormalDist

        out: dict[tuple[str, str], list[float]] = {}
        nd = NormalDist()
        z_grid = [nd.inv_cdf((i + 0.5) / 51.0) for i in range(51)]
        with self._connect() as conn:
            rows = conn.execute(
                """select m.city_key, m.target_date, s.ens_mean, s.ens_std
                   from snapshots s
                   join markets m on m.condition_id = s.condition_id
                   where s.ens_mean is not null and s.ens_std is not null
                   order by s.ts desc"""
            ).fetchall()
        for r in rows:
            key = (str(r["city_key"]), str(r["target_date"]))
            if key in out:
                continue
            mean = float(r["ens_mean"])
            std = max(0.3, float(r["ens_std"]))
            out[key] = [mean + z * std for z in z_grid]
        return out

    def process_cycle(
        self,
        rows: list[dict],
        now: float,
        px_min: float | None = None,
        px_max: float | None = None,
        allowed_sides: set[str] | tuple[str, ...] | list[str] | None = None,
        min_hours: float | None = None,
        cancel_hours: float | None = None,
        use_stop: bool | None = None,
        min_p_side: float | None = None,
        min_gap_mid: float | None = None,
        persist_snapshots: bool = True,
        prune_before: float | None = None,
    ) -> dict:
        if not rows:
            return {"saved": 0, "filled": 0, "placed": 0, "stopped": 0}
        entry_px_min = float(PX_MIN if px_min is None else px_min)
        entry_px_max = float(PX_MAX if px_max is None else px_max)
        sides: set[str] | None = None if allowed_sides is None else {str(s) for s in allowed_sides}
        entry_min_hours = float(MIN_HOURS_LEFT if min_hours is None else min_hours)
        entry_cancel_hours = float(CANCEL_HOURS_LEFT if cancel_hours is None else cancel_hours)
        stop_enabled = True if use_stop is None else bool(use_stop)
        entry_min_p_side = None if min_p_side is None else float(min_p_side)
        entry_min_gap_mid = None if min_gap_mid is None else float(min_gap_mid)
        now_iso = _now_iso()
        filled = placed = stopped = 0

        with self._connect() as conn:
            # 1. Записываем рынки и снимки
            by_cid: dict[str, dict] = {}
            if not persist_snapshots:
                # Контрольные книги не держат историю снимков: только последний срез.
                conn.execute("delete from snapshots")
            for r in rows:
                cid = r["condition_id"]
                by_cid[cid] = r
                conn.execute(
                    """insert into markets (
                         condition_id, event_key, city, city_key, target_date, unit,
                         bucket_label, title, yes_token, no_token, liq, created_at
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       on conflict(condition_id) do update set liq = excluded.liq""",
                    (
                        cid, r["event_key"], r["city"], r["city_key"], r["target_date"], r["unit"],
                        r["bucket_label"], r["title"], r["yes_token"], r["no_token"], r["liq"], now_iso,
                    ),
                )
                conn.execute(
                    """insert into snapshots (
                         condition_id, ts, p_ens_yes, ens_mean, ens_std, ens_n, metar_max,
                         yes_bid, yes_ask, no_bid, no_ask, edge_yes, edge_no
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        cid, now, r["p_ens_yes"], r["ens_mean"], r["ens_std"], r["ens_n"], r["metar_max"],
                        r["yes_bid"], r["yes_ask"], r["no_bid"], r["no_ask"], r["edge_yes"], r["edge_no"],
                    ),
                )
            if persist_snapshots and prune_before is not None:
                # Retention: снимки старше порога удаляем батчами, чтобы не держать долгую транзакцию.
                while True:
                    cur = conn.execute(
                        "delete from snapshots where id in (select id from snapshots where ts < ? limit 50000)",
                        (float(prune_before),),
                    )
                    if cur.rowcount < 50000:
                        break

            # 2. Обновляем mark открытых позиций + проверяем СТОП ПО СМЕНЕ МОДЕЛИ (механика 0x65f7226a)
            open_bets = conn.execute("select * from paper_bets where status = 'open'").fetchall()
            for bet in open_bets:
                cid = bet["condition_id"]
                snap = by_cid.get(cid)
                if snap is None:
                    continue
                side = bet["side"]
                p_now = snap["p_ens_yes"] if side == "Yes" else (1.0 - snap["p_ens_yes"])
                bid = snap["yes_bid"] if side == "Yes" else snap["no_bid"]
                ask = snap["yes_ask"] if side == "Yes" else snap["no_ask"]
                mk = (bid + ask) / 2.0 if (bid is not None and ask is not None) else (bid or ask)
                if mk is not None and 0 < mk < 1:
                    conn.execute(
                        "update paper_bets set mark = ?, p_ens_now = ? where condition_id = ?",
                        (mk, round(p_now, 4), cid),
                    )
                # Стоп-продажа в bid при сильном развороте ансамбля против нашей стороны (только в убытке).
                # Контрольная книга no30h30 работает без стопа (hold до расчёта).
                if stop_enabled and should_model_stop(float(bet["entry_px"]), float(bet["p_ens_entry"]), p_now, bid):
                    entry_fee = float(bet["fee"] if "fee" in bet.keys() and bet["fee"] is not None else 0.0)
                    proceeds, sell_fee = taker_sell_net_proceeds(float(bet["shares"]), float(bid), FEE_RATE_WEATHER)
                    pnl = proceeds - float(bet["stake"]) - entry_fee
                    conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
                    conn.execute(
                        """update paper_bets
                           set status = 'closed', closed_at = ?, close_px = ?, mark = ?,
                               close_reason = 'model_stop', pnl = ?, fee = ?, p_ens_now = ?
                           where condition_id = ?""",
                        (now_iso, bid, bid, pnl, entry_fee + sell_fee, round(p_now, 4), cid),
                    )
                    stopped += 1
                    log.info("weather model_stop %s %s @%.3f (P_ens %.2f->%.2f, pnl %+.2f$)", bet["city"], bet["bucket_label"], bid, bet["p_ens_entry"], p_now, pnl)

            # 3. Консервативное исполнение виртуальных мейкер-лимиток (пробой цены минимум на 1¢ на тике t > t0)
            open_orders = conn.execute("select * from paper_orders where status = 'open'").fetchall()
            existing_bet_cids = {r[0] for r in conn.execute("select condition_id from paper_bets")}
            for ord_row in open_orders:
                cid = ord_row["condition_id"]
                snap = by_cid.get(cid)
                if snap is None or cid in existing_bet_cids or snap["hours_left"] < entry_cancel_hours:
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))
                    continue
                side = ord_row["side"]
                if sides is not None and str(side) not in sides:
                    conn.execute(
                        "update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?",
                        (now_iso, cid),
                    )
                    continue
                p_side = snap["p_ens_yes"] if side == "Yes" else (1.0 - snap["p_ens_yes"])
                bid = snap["yes_bid"] if side == "Yes" else snap["no_bid"]
                ask = snap["yes_ask"] if side == "Yes" else snap["no_ask"]
                lim = float(ord_row["limit_px"])
                fill_reason = ""
                # Строго ask-only (с 2026-12-21): на CLOB исполняется только сторона,
                # которую реально ударили. Падение bid без пересечения ask филлом не считается.
                if now > float(ord_row["placed_at"]) + 1e-6:
                    if ask is not None and ask <= lim - MAKER_FILL_PENETRATION + 1e-9:
                        fill_reason = "ask_through"
                if fill_reason:
                    cash, _eq = self._balances(conn)
                    stake = min(float(ord_row["stake"]), _cents(cash))
                    shares = stake / lim if lim > 0 else 0.0
                    if stake + 1e-9 >= MIN_STAKE and shares + 1e-9 >= MIN_SHARES:
                        conn.execute("update paper_account set cash = cash - ? where id = 1", (stake,))
                        conn.execute(
                            """insert into paper_bets (
                                 condition_id, event_key, city, target_date, bucket_label, title,
                                 side, trigger, entry_px, p_ens_entry, p_ens_now, stake, shares, mark, opened_at, status, fill_reason
                               ) values (?, ?, ?, ?, ?, ?, ?, 'maker_8c', ?, ?, ?, ?, ?, ?, ?, 'open', ?)""",
                            (
                                cid, ord_row["event_key"], ord_row["city"], ord_row["target_date"],
                                ord_row["bucket_label"], snap["title"], side, lim, round(p_side, 4),
                                round(p_side, 4), stake, shares, lim, now_iso, fill_reason,
                            ),
                        )
                        conn.execute("update paper_orders set status = 'filled', updated_at = ? where condition_id = ?", (now_iso, cid))
                        existing_bet_cids.add(cid)
                        filled += 1
                        continue
                # Отмена лимитки, если ансамбль ушёл (запас <4¢) или стакан ушёл далеко вверх (заявка «мёртвая»)
                if p_side < lim + MAKER_CANCEL_MARGIN - 1e-9 or maker_order_far_above(bid, lim):
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))

            # 4. Новые входы (taker >= 14¢ или мейкер-лимитка с запасом 8¢)
            # Считаем текущую экспозицию по событиям, дням и городам (защита от однотипных No подряд)
            active_event_cnt: dict[str, int] = {}
            active_day_stake: dict[str, float] = {}
            active_city_no_cnt: dict[str, int] = {}
            total_open_stake = 0.0
            for r in conn.execute("select event_key, city, side, target_date, stake from paper_bets where status = 'open'"):
                active_event_cnt[r["event_key"]] = active_event_cnt.get(r["event_key"], 0) + 1
                active_day_stake[r["target_date"]] = active_day_stake.get(r["target_date"], 0.0) + float(r["stake"])
                if r["side"] == "No":
                    ck_b = str(r["event_key"]).split(":", 1)[0]
                    active_city_no_cnt[ck_b] = active_city_no_cnt.get(ck_b, 0) + 1
                total_open_stake += float(r["stake"])
            open_order_cids = {r[0] for r in conn.execute("select condition_id from paper_orders where status = 'open'")}
            for r in conn.execute("select event_key, city, side, target_date, stake from paper_orders where status = 'open'"):
                active_event_cnt[r["event_key"]] = active_event_cnt.get(r["event_key"], 0) + 1
                active_day_stake[r["target_date"]] = active_day_stake.get(r["target_date"], 0.0) + float(r["stake"])
                if r["side"] == "No":
                    ck_o = str(r["event_key"]).split(":", 1)[0]
                    active_city_no_cnt[ck_o] = active_city_no_cnt.get(ck_o, 0) + 1
                total_open_stake += float(r["stake"])

            # Сортируем кандидатов по максимальному перекосу
            candidates = sorted(
                rows,
                key=lambda x: max(x["edge_yes"] if x["edge_yes"] is not None else -9, x["edge_no"] if x["edge_no"] is not None else -9),
                reverse=True,
            )
            for snap in candidates:
                cid = snap["condition_id"]
                if cid in existing_bet_cids or cid in open_order_cids:
                    continue
                if snap["liq"] < MIN_LIQ or snap["hours_left"] < entry_min_hours or snap["hours_left"] > 54.0:
                    continue
                ek = snap["event_key"]
                td = snap["target_date"]
                if active_event_cnt.get(ek, 0) >= MAX_POS_PER_CITY_DAY:
                    continue
                cash, equity = self._balances(conn)
                if cash + 1e-9 < MIN_STAKE:
                    break
                if total_open_stake >= equity * MAX_TOTAL_EXPOSURE_PCT:
                    break
                if active_day_stake.get(td, 0.0) >= equity * MAX_DAY_EXPOSURE_PCT:
                    continue

                # Выбираем лучшую сторону (Yes или No) в коридоре 0.15–0.80 с защитой от station bias (>32¢)
                ck_cur = str(snap["city_key"])
                best = None
                yb, ya = snap["yes_bid"], snap["yes_ask"]
                nb, na = snap["no_bid"], snap["no_ask"]
                mid_yes = 0.5 * (yb + ya) if (yb is not None and ya is not None and 0 < yb < 1 and 0 < ya < 1) else None
                for side, p_side, bid, ask in (
                    ("Yes", snap["p_ens_yes"], yb, ya),
                    ("No", 1.0 - snap["p_ens_yes"], nb, na),
                ):
                    if sides is not None and side not in sides:
                        continue
                    if side == "No" and active_city_no_cnt.get(ck_cur, 0) >= MAX_OPEN_NO_PER_CITY:
                        continue
                    if ask is None or bid is None:
                        continue
                    if not (entry_px_min <= ask <= entry_px_max):
                        continue
                    if entry_min_p_side is not None and p_side < entry_min_p_side - 1e-9:
                        continue
                    if entry_min_gap_mid is not None:
                        if mid_yes is None:
                            continue
                        p_mid_side = mid_yes if side == "Yes" else (1.0 - mid_yes)
                        if (p_side - p_mid_side) < entry_min_gap_mid - 1e-9:
                            continue
                    ask_edge = p_side - ask
                    if ask_edge > MAX_EDGE_SANITY:
                        continue
                    if ALLOW_TAKER and ask_edge >= TAKER_EDGE:
                        cand = (ask_edge, "taker", side, p_side, ask)
                        if best is None or cand[0] > best[0]:
                            best = cand
                    else:
                        lim = _cents(min(bid, p_side - MAKER_MARGIN))
                        gap = p_side - lim
                        if entry_px_min <= lim <= entry_px_max and gap >= MAKER_MARGIN - 1e-9 and gap <= MAKER_MAX_GAP + 1e-9 and 0.03 <= ask_edge <= MAX_EDGE_SANITY:
                            cand = (p_side - lim, "maker", side, p_side, lim)
                            if best is None or cand[0] > best[0]:
                                best = cand

                if best is None:
                    continue
                _score, kind, side, p_side, px_val = best
                if kind == "taker":
                    stake = _cents(min(max(MIN_STAKE, equity * STAKE_PCT), cash))
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                else:
                    stake = _maker_stake(equity, cash, px_val)
                    if stake is None:
                        continue

                if kind == "taker":
                    fee = calc_taker_fee(stake, px_val, FEE_RATE_WEATHER)
                    if stake + fee > cash + 1e-9:
                        denom = 1.0 + FEE_RATE_WEATHER * (1.0 - px_val)
                        stake = _cents(cash / denom) if denom > 0 else _cents(cash)
                        if stake + 1e-9 < MIN_STAKE:
                            continue
                        fee = calc_taker_fee(stake, px_val, FEE_RATE_WEATHER)
                    shares = stake / px_val
                    conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
                    conn.execute(
                        """insert into paper_bets (
                             condition_id, event_key, city, target_date, bucket_label, title,
                             side, trigger, entry_px, p_ens_entry, p_ens_now, stake, shares, fee, mark, opened_at, status
                           ) values (?, ?, ?, ?, ?, ?, ?, 'taker_11c', ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                        (
                            cid, ek, snap["city"], td, snap["bucket_label"], snap["title"],
                            side, px_val, round(p_side, 4), round(p_side, 4), stake, shares, fee, px_val, now_iso,
                        ),
                    )
                    existing_bet_cids.add(cid)
                    filled += 1
                else:
                    conn.execute(
                        """insert into paper_orders (
                             condition_id, event_key, city, target_date, bucket_label,
                             side, limit_px, p_ens_placed, stake, placed_at, status, updated_at
                           ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)
                           on conflict(condition_id) do update set
                             side = excluded.side, limit_px = excluded.limit_px,
                             p_ens_placed = excluded.p_ens_placed, stake = excluded.stake,
                             placed_at = excluded.placed_at, status = 'open', updated_at = excluded.updated_at""",
                        (cid, ek, snap["city"], td, snap["bucket_label"], side, px_val, round(p_side, 4), stake, now, now_iso),
                    )
                    open_order_cids.add(cid)
                    placed += 1

                active_event_cnt[ek] = active_event_cnt.get(ek, 0) + 1
                active_day_stake[td] = active_day_stake.get(td, 0.0) + stake
                if side == "No":
                    active_city_no_cnt[ck_cur] = active_city_no_cnt.get(ck_cur, 0) + 1
                total_open_stake += stake

            self._record_equity(conn)
        return {"saved": len(rows), "filled": filled, "placed": placed, "stopped": stopped}

    def pending_resolve(self, now_utc: datetime) -> list[dict]:
        cutoff_date = (now_utc - timedelta(hours=12)).strftime("%Y-%m-%d")
        with self._connect(readonly=True) as conn:
            rows = conn.execute(
                """select condition_id, yes_token, no_token, target_date
                   from markets
                   where outcome is null and target_date <= ?
                   order by target_date asc limit 80""",
                (cutoff_date,),
            ).fetchall()
        return [dict(r) for r in rows]

    def set_outcome(self, condition_id: str, outcome: str) -> None:
        now_iso = _now_iso()
        with self._connect() as conn:
            conn.execute(
                "update markets set outcome = ?, resolved_at = ? where condition_id = ?",
                (outcome, now_iso, condition_id),
            )
            conn.execute(
                "update paper_orders set status = 'canceled', updated_at = ? where condition_id = ? and status = 'open'",
                (now_iso, condition_id),
            )
            bet = conn.execute(
                "select * from paper_bets where condition_id = ? and status = 'open'", (condition_id,)
            ).fetchone()
            if bet is None:
                return
            bet_fee = float(bet["fee"] if "fee" in bet.keys() and bet["fee"] is not None else 0.0)
            if outcome == "void":
                conn.execute("update paper_account set cash = cash + ? where id = 1", (float(bet["stake"]),))
                conn.execute(
                    "update paper_bets set status = 'void', closed_at = ?, close_reason = 'void', pnl = ? where condition_id = ?",
                    (now_iso, -bet_fee, condition_id),
                )
                self._record_equity(conn)
                return
            won = (outcome == bet["side"])
            proceeds = float(bet["shares"]) if won else 0.0
            pnl = proceeds - float(bet["stake"]) - bet_fee
            conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update paper_bets
                   set status = 'closed', closed_at = ?, close_px = ?, mark = ?,
                       close_reason = ?, pnl = ?
                   where condition_id = ?""",
                (now_iso, 1.0 if won else 0.0, 1.0 if won else 0.0, "resolved_win" if won else "resolved_loss", pnl, condition_id),
            )
            self._record_equity(conn)


def resolve_finished(http: httpx.Client, store: WeatherStore) -> int:
    now_utc = datetime.now(timezone.utc)
    pending = store.pending_resolve(now_utc)
    resolved = 0
    for row in pending:
        cid = row["condition_id"]
        try:
            r = http.get(f"{CLOB_BASE}/markets/{cid}", timeout=10.0)
            if r.status_code != 200:
                continue
            data = r.json()
            winner = None
            for tok in data.get("tokens") or []:
                if tok.get("winner"):
                    winner = str(tok.get("token_id") or tok.get("tokenId") or "").strip()
                    break
            if not winner:
                continue
            if winner == row["yes_token"]:
                store.set_outcome(cid, "Yes")
                resolved += 1
            elif winner == row["no_token"]:
                store.set_outcome(cid, "No")
                resolved += 1
        except Exception:
            continue
    return resolved


_BT_BG_LOCK = threading.Lock()
_BT_BG_RUNNING: set[str] = set()


def _schedule_backtest_refresh(db_file: Path) -> bool:
    """Запускает пересчёт kv_cache['backtest'] в отдельном фоновом потоке, не блокируя сбор снимков."""
    key = str(db_file.resolve())
    with _BT_BG_LOCK:
        if key in _BT_BG_RUNNING:
            return False
        _BT_BG_RUNNING.add(key)

    def _worker() -> None:
        t0 = time.time()
        try:
            ro = sqlite3.connect(f"file:{db_file.resolve().as_posix()}?mode=ro", uri=True, timeout=15)
            ro.row_factory = sqlite3.Row
            ro.execute("pragma busy_timeout=10000")
            try:
                bt = compute_backtest_data(ro)
            finally:
                ro.close()
            rw = sqlite3.connect(db_file, timeout=30)
            rw.execute("pragma busy_timeout=15000")
            try:
                rw.execute(
                    "insert or replace into kv_cache(k, v, updated_at) values ('backtest', ?, ?)",
                    (json.dumps(bt), time.time()),
                )
                rw.commit()
            finally:
                rw.close()
            log.info(
                "weather: фоновый пересчёт backtest завершён за %.1f с (events=%d)",
                time.time() - t0,
                int(bt.get("resolvedEvents") or 0),
            )
        except Exception:
            log.exception("weather: ошибка фонового пересчёта backtest")
        finally:
            with _BT_BG_LOCK:
                _BT_BG_RUNNING.discard(key)

    threading.Thread(target=_worker, daemon=True, name="weather-backtest").start()
    return True


def _snapshot_retention_sec() -> float:
    """Retention снимков основной книги: env WEATHER_SNAPSHOT_RETENTION_DAYS (дни), 0 = выключен."""
    raw = (os.environ.get("WEATHER_SNAPSHOT_RETENTION_DAYS") or "").strip()
    if not raw:
        return float(SNAPSHOT_RETENTION_SEC)
    try:
        days = float(raw)
    except ValueError:
        return float(SNAPSHOT_RETENTION_SEC)
    return max(0.0, days) * 86400.0


def run_once(
    store: WeatherStore,
    http: httpx.Client,
    do_resolve: bool = True,
    async_backtest: bool = False,
) -> dict:
    global _OPEN_METEO_BACKOFF_UNTIL, _YANDEX_BACKOFF_UNTIL, _YANDEX_LAST_ERR
    now = time.time()
    now_utc = datetime.now(timezone.utc)
    if _OPEN_METEO_BACKOFF_UNTIL <= 0:
        saved_bo = store.get_kv("open_meteo_backoff_until")
        if saved_bo:
            try:
                _OPEN_METEO_BACKOFF_UNTIL = float(saved_bo)
            except ValueError:
                pass
    if _YANDEX_BACKOFF_UNTIL <= 0:
        saved_ybo = store.get_kv("yandex_backoff_until")
        if saved_ybo:
            try:
                _YANDEX_BACKOFF_UNTIL = float(saved_ybo)
            except ValueError:
                pass
        _YANDEX_LAST_ERR = store.get_kv("yandex_last_err") or ""

    events = fetch_weather_events(http, store=store)
    all_tokens = [tok for ev in events for b in ev["buckets"] for tok in (b["yes_token"], b["no_token"])]
    quotes = fetch_clob_quotes(http, all_tokens)
    unit_by_city = {ev["city_key"]: ev["unit"] for ev in events}

    # 1. Основной источник: Open-Meteo Ensemble (кэш 6ч)
    cached_ens, fresh_keys = store.load_ensemble_cache(now)
    missing_units = [
        (ev["city_key"], ev["unit"])
        for ev in events
        if (ev["city_key"], ev["target_date"]) not in fresh_keys
    ]
    prev_bo = _OPEN_METEO_BACKOFF_UNTIL
    fetched_ens = fetch_ensembles(http, missing_units) if missing_units else {}
    if _OPEN_METEO_BACKOFF_UNTIL > prev_bo:
        store.set_kv("open_meteo_backoff_until", str(_OPEN_METEO_BACKOFF_UNTIL), now)
    if fetched_ens:
        store.save_ensemble_cache(fetched_ens, now)
        om_preds: dict[tuple[str, str], tuple[float, float]] = {}
        for k, vals in fetched_ens.items():
            mu = sum(vals) / len(vals)
            sd = math.sqrt(sum((x - mu) ** 2 for x in vals) / max(1, len(vals) - 1))
            om_preds[k] = (mu, max(0.5, sd))
        store.save_provider_forecasts("open_meteo", om_preds, unit_by_city, now)

    # 2. Резервные провайдеры (Open-Meteo 5-моделей, MET Norway, NOAA США, Яндекс Погода): сбор для сравнения и страховки от 429
    # NOAA не входит в резервный бленд (RMSE 2.38°C против 1.25°C у Open-Meteo), как и MET Norway —
    # только собираем в provider_forecasts_log для наблюдения.
    backup_by_key: dict[tuple[str, str], list[tuple[float, float]]] = {}
    for pname, fetcher in (
        ("open_meteo_5m", fetch_open_meteo_5model),
        ("met_no", fetch_met_no_forecasts),
        ("noaa", fetch_noaa_forecasts),
        ("yandex", fetch_yandex_forecasts),
    ):
        pcached, pfresh = store.load_provider_cache(pname, now, ttl_near=ENSEMBLE_CACHE_TTL_NEAR)
        pmiss = [
            (ev["city_key"], ev["unit"])
            for ev in events
            if (ev["city_key"], ev["target_date"]) not in pfresh
        ]
        prev_ybo = _YANDEX_BACKOFF_UNTIL
        pfetched = fetcher(http, pmiss) if pmiss else {}
        if pname == "yandex" and _YANDEX_BACKOFF_UNTIL > prev_ybo:
            store.set_kv("yandex_backoff_until", str(_YANDEX_BACKOFF_UNTIL), now)
            store.set_kv("yandex_last_err", _YANDEX_LAST_ERR, now)
        if pfetched:
            store.save_provider_forecasts(pname, pfetched, unit_by_city, now)
            pcached.update(pfetched)
        if pname in ("met_no", "noaa"):
            continue
        for k, pred in pcached.items():
            backup_by_key.setdefault(k, []).append(pred)

    # 3. Каскад: если Open-Meteo не отдал свежий прогноз (429/сбой), строим ансамбль из резервных API
    ensembles = dict(cached_ens)
    ensembles.update(fetched_ens)
    backup_ens_to_save: dict[tuple[str, str], list[float]] = {}
    for ev in events:
        k = (ev["city_key"], ev["target_date"])
        if k not in fetched_ens and k not in fresh_keys and k in backup_by_key:
            blended = _blend_backup_ensemble(backup_by_key[k])
            if blended:
                ensembles[k] = blended
                backup_ens_to_save[k] = blended
    if backup_ens_to_save:
        store.save_ensemble_cache(backup_ens_to_save, now)

    # 3a. Свежий лёгкий best_match сдвигает ансамбль на ближних рынках (<=30ч) без повторного
    # запроса к ensemble-api; чтобы не накапливать сдвиг, применяем его не чаще раза в 2ч на ключ.
    bm_shift_applied: dict[tuple[str, str], float] = {}
    try:
        best_match = fetch_best_match_daily(http, [(ev["city_key"], ev["unit"]) for ev in events], store=store)
        if best_match:
            try:
                last_log = float(store.get_kv("best_match_logged_at") or 0.0)
            except ValueError:
                last_log = 0.0
            if now - last_log >= ENSEMBLE_CACHE_TTL:
                bm_preds = {k: (float(v), 0.8 if unit_by_city.get(k[0], "C") == "C" else 1.4) for k, v in best_match.items()}
                store.save_provider_forecasts("best_match", bm_preds, unit_by_city, now)
                store.set_kv("best_match_logged_at", str(now), now)
        near_keys = [
            (ev["city_key"], ev["target_date"])
            for ev in events
            if (ev["city_key"], ev["target_date"]) in ensembles
            and _is_near_horizon(ev["target_date"], now)
        ]
        if near_keys and best_match:
            state_raw = store.get_kv("best_match_shift_state")
            state = {}
            if state_raw:
                try:
                    state = json.loads(state_raw)
                except (TypeError, ValueError, json.JSONDecodeError):
                    state = {}
            due_ens = {}
            for k in near_keys:
                if k in fetched_ens:
                    # Свежий ансамбль уже получил best_match-коррекцию 0.25 внутри fetch_ensembles.
                    state[f"{k[0]}|{k[1]}"] = now
                    continue
                last = float(state.get(f"{k[0]}|{k[1]}") or 0.0)
                if now - last >= ENSEMBLE_CACHE_TTL_NEAR:
                    due_ens[k] = ensembles[k]
            if due_ens:
                applied = _apply_near_best_match_shift(due_ens, best_match, now)
                for k, shift in applied.items():
                    ensembles[k] = due_ens[k]
                    bm_shift_applied[k] = shift
                    state[f"{k[0]}|{k[1]}"] = now
                if applied:
                    store.update_ensemble_members({k: ensembles[k] for k in applied})
                    store.set_kv("best_match_shift_state", json.dumps(state), now)
                    log.info("weather: best_match сдвинул %d ближних ансамблей", len(applied))
    except Exception:
        log.info("weather: best_match сдвиг пропущен", exc_info=True)

    if any((ev["city_key"], ev["target_date"]) not in ensembles for ev in events):
        seeded = store.seed_ensembles_from_snapshots()
        for k, v in seeded.items():
            ensembles.setdefault(k, v)
    station_overrides = {ev["city_key"]: ev["station_code"] for ev in events if ev.get("station_code")}
    metar_stats = fetch_metar_today_stats(
        http, [ev["city_key"] for ev in events], station_overrides=station_overrides, store=store,
    )
    today_targets = {
        ev["city_key"]: ev["target_date"]
        for ev in events
        if now_utc.astimezone(_city_tz(ev["city_key"])).strftime("%Y-%m-%d") == ev["target_date"]
    }
    hourly_profiles = fetch_remaining_day_profiles(
        http, [(ev["city_key"], ev["unit"]) for ev in events], today_targets, now_utc, store=store,
    )
    city_biases = store.compute_city_biases()

    rows: list[dict] = []
    for ev in events:
        ck = ev["city_key"]
        td = ev["target_date"]
        members = ensembles.get((ck, td))
        if not members:
            continue
        tz = _city_tz(ck)
        local_now = now_utc.astimezone(tz)
        target_end_local = datetime.strptime(td, "%Y-%m-%d").replace(hour=23, minute=59, tzinfo=tz)
        hours_left = (target_end_local - local_now).total_seconds() / 3600.0
        days_ahead = max(0.0, hours_left / 24.0)
        is_today = local_now.strftime("%Y-%m-%d") == td

        metar_val = None
        if is_today and ck in metar_stats:
            metar_val = _metar_value_for_unit(metar_stats[ck], ev["unit"])

        default_bias = DEFAULT_BIAS_F if ev["unit"] == "F" else DEFAULT_BIAS_C
        bias_shift = city_biases.get(ck, default_bias)
        rem_max = None
        profile = hourly_profiles.get((ck, td)) if is_today else None
        if profile:
            rem_max = float(profile["rem_max"])

        ens_mean = sum(members) / len(members)
        ens_std = math.sqrt(sum((x - ens_mean) ** 2 for x in members) / max(1, len(members) - 1))

        for b in ev["buckets"]:
            qy = quotes.get(b["yes_token"]) or {}
            qn = quotes.get(b["no_token"]) or {}
            if qy.get("ask") is None and qn.get("ask") is None:
                continue
            p_yes = ensemble_bucket_prob(
                members, b["low"], b["high"], b["unit"], days_ahead, metar_val,
                bias_shift=bias_shift, sigma_mult=SIGMA_CALIB_MULT, rem_max=rem_max,
                hours_left=hours_left,
            )
            edge_yes = (p_yes - qy["ask"]) if qy.get("ask") is not None else None
            edge_no = ((1.0 - p_yes) - qn["ask"]) if qn.get("ask") is not None else None
            rows.append({
                "condition_id": b["condition_id"],
                "event_key": ev["event_key"],
                "city": ev["city"],
                "city_key": ck,
                "target_date": td,
                "unit": b["unit"],
                "bucket_label": b["bucket_label"],
                "title": b["title"],
                "yes_token": b["yes_token"],
                "no_token": b["no_token"],
                "liq": b["liq"],
                "hours_left": hours_left,
                "p_ens_yes": round(p_yes, 4),
                "ens_mean": round(ens_mean, 2),
                "ens_std": round(ens_std, 2),
                "ens_n": len(members),
                "metar_max": round(metar_val, 1) if metar_val is not None else None,
                "yes_bid": qy.get("bid"),
                "yes_ask": qy.get("ask"),
                "no_bid": qn.get("bid"),
                "no_ask": qn.get("ask"),
                "edge_yes": round(edge_yes, 4) if edge_yes is not None else None,
                "edge_no": round(edge_no, 4) if edge_no is not None else None,
            })

    snap_ts = time.time()
    retention_sec = _snapshot_retention_sec()
    prune_before = (snap_ts - retention_sec) if retention_sec > 0 else None
    stats = store.process_cycle(rows, snap_ts, prune_before=prune_before)
    resolved = resolve_finished(http, store) if do_resolve else 0
    try:
        with store._connect() as conn:
            cached_bt = conn.execute(
                "select v, updated_at from kv_cache where k = 'backtest'"
            ).fetchone()
            fresh = False
            bt_updated = 0.0
            if cached_bt and cached_bt[0]:
                bt_updated = float(cached_bt[1] or 0.0)
                try:
                    fresh = int(json.loads(cached_bt[0]).get("rev") or 0) == BACKTEST_REV
                except (TypeError, ValueError, json.JSONDecodeError):
                    fresh = False
            need_bt = (not fresh) or (
                resolved > 0
                and (not async_backtest or (time.time() - bt_updated) >= BACKTEST_REFRESH_MIN_SEC)
            )
            if need_bt:
                if async_backtest:
                    _schedule_backtest_refresh(store.path)
                else:
                    bt = compute_backtest_data(conn)
                    conn.execute(
                        "insert or replace into kv_cache(k, v, updated_at) values ('backtest', ?, ?)",
                        (json.dumps(bt), time.time()),
                    )
                    conn.commit()
            conn.execute("pragma wal_checkpoint(PASSIVE)")
    except Exception:
        log.exception("weather: ошибка кэширования backtest / checkpoint")
    return {"events": len(events), "buckets": len(rows), "resolved": resolved, **stats}


def read_latest_signal_rows(source_path: Path, now: float | None = None) -> tuple[float | None, list[dict]]:
    """Последний снимок основного weather.sqlite как ready-to-use rows для process_cycle.

    Используется контрольной книгой /weather-min30: те же вероятности и стакан, без
    повторных запросов к Open-Meteo/CLOB.
    """
    path = Path(source_path)
    if not path.exists():
        return None, []
    now_ts = time.time() if now is None else float(now)
    conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=5000")
    try:
        ts_row = conn.execute("select max(ts) as ts from snapshots").fetchone()
        ts = float(ts_row["ts"]) if ts_row and ts_row["ts"] is not None else None
        if ts is None:
            return None, []
        rows: list[dict] = []
        for r in conn.execute(
            """select s.condition_id, m.event_key, m.city, m.city_key, m.target_date, m.unit,
                      m.bucket_label, m.title, m.yes_token, m.no_token, m.liq,
                      s.p_ens_yes, s.ens_mean, s.ens_std, s.ens_n, s.metar_max,
                      s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
               from snapshots s join markets m on m.condition_id = s.condition_id
               where s.ts = ?""",
            (ts,),
        ):
            d = dict(r)
            try:
                tz = _city_tz(str(d["city_key"]))
                end_local = datetime.strptime(str(d["target_date"]), "%Y-%m-%d").replace(
                    hour=23, minute=59, tzinfo=tz
                )
                local_now = datetime.fromtimestamp(now_ts, tz=timezone.utc).astimezone(tz)
                d["hours_left"] = (end_local - local_now).total_seconds() / 3600.0
            except Exception:
                d["hours_left"] = 24.0
            rows.append(d)
        return ts, rows
    finally:
        conn.close()


def _agg_event_returns(by_event: dict[str, list[float]]) -> dict:
    """Единица наблюдения — событие (city:date), а не отдельное ведро."""
    event_rets = [sum(v) / len(v) for v in by_event.values() if v]
    n = len(event_rets)
    if n == 0:
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None}
    mean = sum(event_rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in event_rets) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    return {
        "n": n,
        "wins": sum(1 for r in event_rets if r > 0),
        "roi": mean,
        "roi_lo": mean - half,
    }


def compute_backtest_data(conn: sqlite3.Connection) -> dict:
    events = conn.execute(
        """select distinct event_key, target_date
           from markets
           where outcome in ('Yes', 'No')
           order by target_date asc, event_key asc"""
    ).fetchall()
    total_events = len(events)
    if total_events < 6:
        return {
            "resolvedEvents": total_events,
            "trainEvents": 0,
            "testEvents": 0,
            "minConfirm": MIN_CONFIRM,
            "ready": False,
            "strategies": [],
        }

    cut = (2 * total_events) // 3
    train_keys = {r["event_key"] for r in events[:cut]}
    test_keys = {r["event_key"] for r in events[cut:]}

    cur = conn.cursor()
    cur.row_factory = None
    mkts_raw = cur.execute(
        """select condition_id, event_key, city_key, unit, bucket_label, title, outcome, liq, target_date
           from markets
           where outcome in ('Yes', 'No')"""
    ).fetchall()

    # Предварительно парсим вёдра 1 раз на рынок (вместо парсинга на каждом тике × 11 правил).
    parsed_mkts: list[tuple[str, str, str, str, str, float, str, tuple[float | None, float | None, str] | None]] = []
    train_yes_cids: list[str] = []
    for cid, ek, ck, unit, bl, title, outcome, liq, td in mkts_raw:
        b = parse_temp_bucket(str(bl or ""), str(title or ""))
        ck_l = str(ck).lower()
        parsed_mkts.append((cid, ek, ck_l, str(unit or ""), outcome, float(liq or 0.0), str(td), b))
        if outcome == "Yes" and ek in train_keys and b is not None and b[0] is not None and b[1] is not None:
            train_yes_cids.append(cid)

    # Каузальная поправка смещения (только на train 2/3) — агрегацией SQL без загрузки снимков в RAM.
    train_avg_mu: dict[str, float] = {}
    for i in range(0, len(train_yes_cids), 400):
        part = train_yes_cids[i : i + 400]
        ph = ",".join("?" for _ in part)
        for cid, avg_mu in cur.execute(
            f"select condition_id, avg(ens_mean) from snapshots "
            f"where condition_id in ({ph}) and ens_mean is not null group by condition_id",
            part,
        ):
            if avg_mu is not None:
                train_avg_mu[cid] = float(avg_mu)

    train_bias_errs: dict[str, tuple[str, list[float]]] = {}
    for cid, ek, ck_l, unit, outcome, _liq, _td, b in parsed_mkts:
        if outcome != "Yes" or ek not in train_keys or b is None or b[0] is None or b[1] is None:
            continue
        mu = train_avg_mu.get(cid)
        if mu is None:
            continue
        ctr = (b[0] + b[1]) / 2.0
        u = unit or b[2]
        train_bias_errs.setdefault(ck_l, (u, []))[1].append(ctr - mu)
    train_city_bias: dict[str, float] = {}
    for ck_l, (u, errs) in train_bias_errs.items():
        if len(errs) >= MIN_BIAS_SAMPLES:
            clip = BIAS_CLIP_F if u == "F" else BIAS_CLIP_C
            train_city_bias[ck_l] = max(-clip, min(clip, sum(errs) / len(errs)))

    # Правила: (name, mode, margin, use_stop, p_idx, max_gap, opts).
    # Базовое правило приведено 1:1 с боевым process_cycle/weather_live (rev 7):
    # исправленный парсер °F to, ликвидность, горизонт входа, отмена лимитки, стоп только в убытке.
    rules = (
        ("weather_maker (база rev7: Yes+No 0.15-0.80, стоп в убытке)", "maker", 0.08, True, 2, MAKER_MAX_GAP, {}),
        ("weather_maker rev7: только No 0.30-0.80 (как реал, стоп в убытке)", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"side": "No", "px_min": 0.30}),
        ("weather_maker rev7: только No 0.30-0.80 без стопа (hold)", "maker", 0.08, False, 2, MAKER_MAX_GAP, {"side": "No", "px_min": 0.30}),
        ("weather_maker rev7: только No 0.30-0.80, 24-54ч + отмена <12ч (hold)", "maker", 0.08, False, 2, MAKER_MAX_GAP, {"side": "No", "px_min": 0.30, "min_h": 24.0, "cancel_h": 12.0}),
        ("weather_maker rev7: PX_MIN 0.35 (без дешёвых Yes)", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"px_min": 0.35}),
        ("weather_maker rev7: PX_MIN 0.45", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"px_min": 0.45}),
        ("weather_maker rev7: ранняя отмена <12ч", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"cancel_h": 12.0}),
        ("weather_maker rev7: снятие ушедших лимиток", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"far_above": True}),
        ("weather_maker rev7: shrinkage w=0.6 к рынку", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"shrink": 0.6}),
        ("weather_maker rev7: только No 0.55-0.80", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"side": "No", "px_min": 0.55}),
        ("weather_maker rev7: только No 0.60-0.85", "maker", 0.08, True, 2, MAKER_MAX_GAP, {"side": "No", "px_min": 0.60, "px_max": 0.85}),
        ("weather_maker (чистый ансамбль, потолок 24¢)", "maker", 0.08, False, 2, MAKER_MAX_GAP, {"legacy": True}),
        ("weather_maker (старое ядро 1.3x, потолок 24¢)", "maker", 0.08, False, 3, MAKER_MAX_GAP, {"legacy": True}),
        ("weather_taker (чистый ансамбль, ask edge >= 14¢)", "taker", 0.14, True, 2, None, {"legacy": True}),
    )

    def _sim_rule_fast(
        outcome: str,
        ticks: list[tuple],
        p_idx: int,
        mode: str,
        margin: float,
        use_stop: bool,
        max_gap: float | None,
        px_min: float = PX_MIN,
        px_max: float = PX_MAX,
        side_filter: str | None = None,
        cancel_h: float = CANCEL_HOURS_LEFT,
        min_h: float = MIN_HOURS_LEFT,
        far_above: bool = False,
        shrink: float | None = None,
        realistic: bool = True,
    ) -> float | None:
        order = None
        pos = None
        is_taker = mode == "taker"
        # tick: (ts, p_raw, p_new, p_old, yb, ya, nb, na, hl, liq)
        for tk in ticks:
            ts = tk[0]
            p_yes = tk[p_idx]
            hl = tk[8] if len(tk) > 8 else None
            liq = tk[9] if len(tk) > 9 else MIN_LIQ
            if pos is not None:
                if use_stop:
                    side, entry_px, p_entry = pos
                    p_now = p_yes if side == "Yes" else (1.0 - p_yes)
                    bid = tk[4] if side == "Yes" else tk[6]
                    if should_model_stop(entry_px, p_entry, p_now, bid):
                        entry_mult = 1.0 + (FEE_RATE_WEATHER * (1.0 - entry_px) if is_taker else 0.0)
                        sell_mult = 1.0 - FEE_RATE_WEATHER * (1.0 - float(bid))
                        return (float(bid) * sell_mult) / (entry_px * entry_mult) - 1.0
                else:
                    break
                continue
            if not is_taker and order is not None and ts > order[3] + 1e-6:
                side, lim, _p_entry, _placed = order
                ask = tk[5] if side == "Yes" else tk[7]
                bid_o = tk[4] if side == "Yes" else tk[6]
                p_now = p_yes if side == "Yes" else (1.0 - p_yes)
                if realistic and hl is not None and hl < cancel_h:
                    order = None
                    continue
                if ask is not None and ask <= lim - MAKER_FILL_PENETRATION + 1e-9:
                    pos = (side, lim, p_now)
                    if not use_stop:
                        break
                    continue
                if p_now < lim + MAKER_CANCEL_MARGIN - 1e-9:
                    order = None
                    continue
                if far_above and maker_order_far_above(bid_o, lim):
                    order = None
                    continue
            if order is None:
                if realistic and (liq is None or float(liq) < MIN_LIQ):
                    continue
                if realistic and (hl is None or hl < min_h or hl > 54.0):
                    continue
                p_mid_yes = None
                if shrink is not None and tk[4] is not None and tk[5] is not None:
                    p_mid_yes = 0.5 * (float(tk[4]) + float(tk[5]))
                best = None
                yb, ya, nb, na = tk[4], tk[5], tk[6], tk[7]
                for side, p_s0, bid, ask in (("Yes", p_yes, yb, ya), ("No", 1.0 - p_yes, nb, na)):
                    if side_filter and side != side_filter:
                        continue
                    if ask is None or bid is None or not (px_min <= ask <= px_max):
                        continue
                    p_s = p_s0
                    if shrink is not None and p_mid_yes is not None:
                        mid_side = p_mid_yes if side == "Yes" else (1.0 - p_mid_yes)
                        p_s = shrink * p_s0 + (1.0 - shrink) * mid_side
                    ask_edge = p_s - ask
                    if ask_edge > MAX_EDGE_SANITY:
                        continue
                    if is_taker:
                        if ask_edge >= margin:
                            if best is None or ask_edge > best[0]:
                                best = (ask_edge, side, float(ask), p_s)
                    else:
                        lim = _cents(min(float(bid), p_s - margin))
                        gap = p_s - lim
                        if max_gap is not None and gap > max_gap + 1e-9:
                            continue
                        if px_min <= lim <= px_max and gap >= margin - 1e-9 and ask_edge >= 0.03:
                            if best is None or gap > best[0]:
                                best = (gap, side, lim, p_s)
                if best is not None:
                    if is_taker:
                        pos = (best[1], best[2], best[3])
                    else:
                        order = (best[1], best[2], best[3], ts)
        if pos is None:
            return None
        side, entry_px, _ = pos
        won = outcome == side
        if is_taker:
            return taker_buy_net_return(won, float(entry_px), FEE_RATE_WEATHER)
        return (1.0 / entry_px - 1.0) if won else -1.0

    tr_by_all: list[dict[str, list[float]]] = [{} for _ in rules]
    te_by_all: list[dict[str, list[float]]] = [{} for _ in rules]

    # Потоковая обработка батчами по 200 рынков — низкий расход RAM даже на миллионах строк snapshots.
    batch_size = 200
    for i in range(0, len(parsed_mkts), batch_size):
        batch = parsed_mkts[i : i + batch_size]
        part = [m[0] for m in batch]
        ph = ",".join("?" for _ in part)
        snaps_batch: dict[str, list[tuple]] = {}
        for row in cur.execute(
            f"select condition_id, ts, p_ens_yes, ens_mean, ens_std, metar_max, "
            f"yes_bid, yes_ask, no_bid, no_ask "
            f"from snapshots where condition_id in ({ph}) order by condition_id, ts asc",
            part,
        ):
            snaps_batch.setdefault(row[0], []).append(row)
        for cid, ek, ck_l, _unit, outcome, liq_val, _td, b in batch:
            raw_snaps = snaps_batch.get(cid)
            if not raw_snaps:
                continue
            in_train = ek in train_keys
            in_test = (not in_train) and (ek in test_keys)
            if not in_train and not in_test:
                continue
            if b is not None:
                lo, hi, u = b
                bias = train_city_bias.get(ck_l, DEFAULT_BIAS_F if u == "F" else DEFAULT_BIAS_C)
                base_sig = OLD_KERNEL_BASE_F if u == "F" else OLD_KERNEL_BASE_C
                base_sig2 = base_sig * base_sig
                kernel = KERNEL_SIGMA_F if u == "F" else KERNEL_SIGMA_C
                kernel2 = kernel * kernel
            else:
                lo = hi = None
                bias = base_sig2 = kernel = kernel2 = 0.0

            try:
                target_end_ts = datetime.strptime(
                    str(_td), "%Y-%m-%d"
                ).replace(hour=23, minute=59, tzinfo=_city_tz(ck_l)).timestamp()
            except Exception:
                target_end_ts = None
            ticks: list[tuple] = []
            for _cid, ts, p_raw_v, ens_mean, ens_std, metar_max, yb, ya, nb, na in raw_snaps:
                ts_f = float(ts)
                hl = max(0.0, (target_end_ts - ts_f) / 3600.0) if target_end_ts is not None else 24.0
                p_raw = float(p_raw_v)
                if b is None or ens_mean is None or ens_std is None:
                    p_new = p_raw
                    p_old = p_raw
                else:
                    mu = float(ens_mean) + bias
                    if metar_max is not None:
                        mm = float(metar_max)
                        if mm > mu:
                            mu = mm
                    es2 = float(ens_std) ** 2
                    sd_new = math.sqrt(es2 + kernel2) * SIGMA_CALIB_MULT
                    if sd_new < kernel:
                        sd_new = kernel
                    sd_old = math.sqrt(es2 + base_sig2) * 1.30
                    if lo is None and hi is not None:
                        pn = _norm_cdf((hi - mu) / sd_new)
                        po = _norm_cdf((hi - mu) / sd_old)
                    elif lo is not None and hi is None:
                        pn = 1.0 - _norm_cdf((lo - mu) / sd_new)
                        po = 1.0 - _norm_cdf((lo - mu) / sd_old)
                    elif lo is not None and hi is not None:
                        pn = _norm_cdf((hi - mu) / sd_new) - _norm_cdf((lo - mu) / sd_new)
                        po = _norm_cdf((hi - mu) / sd_old) - _norm_cdf((lo - mu) / sd_old)
                    else:
                        pn = po = 0.0
                    p_new = 0.001 if pn < 0.001 else (0.999 if pn > 0.999 else pn)
                    p_old = 0.001 if po < 0.001 else (0.999 if po > 0.999 else po)
                ticks.append((ts_f, p_raw, p_new, p_old, yb, ya, nb, na, hl, liq_val))

            for r_idx, (_name, mode, margin, use_stop, p_idx, max_gap, opts) in enumerate(rules):
                ret = _sim_rule_fast(
                    outcome, ticks, p_idx, mode, margin, use_stop, max_gap,
                    px_min=float(opts.get("px_min", PX_MIN)),
                    px_max=float(opts.get("px_max", PX_MAX)),
                    side_filter=opts.get("side"),
                    cancel_h=float(opts.get("cancel_h", CANCEL_HOURS_LEFT)),
                    min_h=float(opts.get("min_h", MIN_HOURS_LEFT)),
                    far_above=bool(opts.get("far_above", False)),
                    shrink=opts.get("shrink"),
                    realistic=not bool(opts.get("legacy", False)),
                )
                if ret is None:
                    continue
                if in_train:
                    tr_by_all[r_idx].setdefault(ek, []).append(ret)
                else:
                    te_by_all[r_idx].setdefault(ek, []).append(ret)

    out_strats = []
    for r_idx, (name, _mode, _margin, _use_stop, _p_idx, _max_gap, _opts) in enumerate(rules):
        tr_by = tr_by_all[r_idx]
        te_by = te_by_all[r_idx]
        tr = _agg_event_returns(tr_by)
        te = _agg_event_returns(te_by)
        tr_ok = tr["n"] >= MIN_CONFIRM and tr["roi_lo"] is not None and tr["roi_lo"] > 0
        te_ok = te["n"] >= MIN_CONFIRM and te["roi_lo"] is not None and te["roi_lo"] > 0
        all_ev_rets = [sum(v) / len(v) for v in list(tr_by.values()) + list(te_by.values())]
        te_ev_rets = [sum(v) / len(v) for v in te_by.values()]
        out_strats.append({
            "name": name,
            "train": {"n": tr["n"], "wins": tr["wins"], "roi": _finite(tr["roi"]), "roi_lo": _finite(tr["roi_lo"])},
            "test": {"n": te["n"], "wins": te["wins"], "roi": _finite(te["roi"]), "roi_lo": _finite(te["roi_lo"])},
            "bank100All": round(100.0 + sum(2.0 * r for r in all_ev_rets), 2),
            "bank100Test": round(100.0 + sum(2.0 * r for r in te_ev_rets), 2),
            "confirmed": bool(tr_ok and te_ok),
            "status": "ПОДТВЕРЖДЕНА" if (tr_ok and te_ok) else "ЭКСПЕРИМЕНТАЛЬНАЯ",
        })
    return {
        "rev": BACKTEST_REV,
        "resolvedEvents": total_events,
        "trainEvents": len(train_keys),
        "testEvents": len(test_keys),
        "minConfirm": MIN_CONFIRM,
        "ready": True,
        "strategies": out_strats,
    }


_DASHBOARD_LOCK = threading.Lock()
_DASHBOARD_CACHE: dict[str, tuple[float, dict]] = {}
_BACKTEST_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}
_DASHBOARD_TTL = 15.0
_BACKTEST_TTL = 300.0


def _cached_backtest(conn: sqlite3.Connection, cache_key: tuple[str, int], now: float) -> dict:
    try:
        row = conn.execute("select v from kv_cache where k = 'backtest'").fetchone()
        if row and row[0]:
            return json.loads(row[0])
    except Exception:
        pass
    cached = _BACKTEST_CACHE.get(cache_key)
    if cached is not None and (now - cached[0]) < _BACKTEST_TTL:
        return cached[1]
    res = compute_backtest_data(conn)
    _BACKTEST_CACHE[cache_key] = (now, res)
    return res


_PROVIDER_QUALITY_CACHE: dict[str, tuple[float, list[dict]]] = {}


def _cached_provider_quality(conn: sqlite3.Connection, cache_key: str, now: float) -> list[dict]:
    """Кэш provider_quality в памяти (TTL 30 мин): сама функция точечно читает snapshots."""
    hit = _PROVIDER_QUALITY_CACHE.get(cache_key)
    if hit is not None and (now - hit[0]) < PROVIDER_QUALITY_REFRESH_SEC:
        return hit[1]
    res = compute_provider_quality(conn, now)
    _PROVIDER_QUALITY_CACHE[cache_key] = (now, res)
    return res


def compute_provider_quality(conn: sqlite3.Connection, now: float) -> list[dict]:
    """Сравнивает качество прогнозов (MAE °C, Bias °C, попадание в бакет, P_win) по каждому API."""
    from statistics import NormalDist

    # 1. Выигравшие бакеты закрытых событий: (city_key, target_date) -> (low, high, unit)
    actuals: dict[tuple[str, str], tuple[float | None, float | None, str]] = {}
    actuals_cid: dict[tuple[str, str], str] = {}
    for r in conn.execute("select condition_id, city, target_date, bucket_label, unit from markets where outcome = 'Yes'"):
        ck = str(r["city"] or "").strip().lower()
        td = str(r["target_date"] or "").strip()
        parsed = parse_temp_bucket(str(r["bucket_label"] or ""))
        if ck and td and parsed is not None:
            actuals[(ck, td)] = parsed
            actuals_cid[(ck, td)] = str(r["condition_id"])

    # 2. Загружаем все прогнозы из provider_forecasts
    by_prov: dict[str, dict[tuple[str, str], tuple[float, float, str, float]]] = {k: {} for k, _ in PROVIDER_META}
    has_pf = conn.execute("select 1 from sqlite_master where type='table' and name='provider_forecasts'").fetchone()
    if has_pf:
        for r in conn.execute("select provider, city_key, target_date, unit, pred_max, pred_std, fetched_at from provider_forecasts"):
            p = str(r["provider"])
            if p in by_prov:
                by_prov[p][(str(r["city_key"]).lower(), str(r["target_date"]))] = (
                    float(r["pred_max"]), float(r["pred_std"]), str(r["unit"]), float(r["fetched_at"]),
                )

    # Для open_meteo догружаем исторические оценки по уже закрытым событиям из snapshots
    # (если ещё не в provider_forecasts). Точечно по condition_id — индекс ws_cid_ts_idx,
    # вместо JOIN snapshots × markets по миллионам строк.
    if actuals:
        for key, cid in actuals_cid.items():
            if key in by_prov["open_meteo"]:
                continue
            row = conn.execute(
                "select avg(ens_mean) as mu, avg(ens_std) as sd, max(ts) as ts from snapshots "
                "where condition_id = ? and ens_mean is not null",
                (cid,),
            ).fetchone()
            if row is not None and row["mu"] is not None:
                by_prov["open_meteo"][key] = (
                    float(row["mu"]), max(0.8, float(row["sd"] or 1.2)),
                    str(actuals[key][2] or "C"), float(row["ts"] or 0.0),
                )

    # Читаем backoff Open-Meteo и Яндекс из kv_cache
    om_bo = 0.0
    ya_bo = 0.0
    ya_err = ""
    if conn.execute("select 1 from sqlite_master where type='table' and name='kv_cache'").fetchone():
        for k, v in conn.execute("select k, v from kv_cache where k in ('open_meteo_backoff_until', 'yandex_backoff_until', 'yandex_last_err')"):
            if k == "open_meteo_backoff_until":
                try:
                    om_bo = float(v)
                except ValueError:
                    pass
            elif k == "yandex_backoff_until":
                try:
                    ya_bo = float(v)
                except ValueError:
                    pass
            elif k == "yandex_last_err":
                ya_err = str(v or "")

    out: list[dict] = []
    for pid, label in PROVIDER_META:
        preds = by_prov.get(pid) or {}
        fresh_cnt = sum(1 for _k, v in preds.items() if (now - v[3]) <= ENSEMBLE_CACHE_TTL * 1.5)
        total_cnt = len(preds)

        abs_errs: list[float] = []
        signed_errs: list[float] = []
        hits = 0
        p_wins: list[float] = []

        for key, (lo, hi, u) in actuals.items():
            if key not in preds:
                continue
            pred_max, pred_std, _pu, _ft = preds[key]
            scale = 1.8 if u == "F" else 1.0
            in_bucket = (lo is None or pred_max >= lo) and (hi is None or pred_max <= hi)
            if in_bucket:
                hits += 1
            if lo is not None and hi is not None:
                err = (pred_max - 0.5 * (lo + hi)) / scale
            elif lo is None and hi is not None:
                err = 0.0 if pred_max <= hi else (pred_max - hi) / scale
            elif hi is None and lo is not None:
                err = 0.0 if pred_max >= lo else (pred_max - lo) / scale
            else:
                err = 0.0
            abs_errs.append(abs(err))
            signed_errs.append(err)

            nd = NormalDist(pred_max, max(0.8, pred_std))
            p_hi = 1.0 if hi is None else nd.cdf(hi)
            p_lo = 0.0 if lo is None else nd.cdf(lo)
            p_wins.append(max(0.0, min(1.0, p_hi - p_lo)))

        n_eval = len(abs_errs)
        if pid == "open_meteo":
            if om_bo > now:
                mins_left = max(1, int((om_bo - now) / 60))
                status = f"429 пауза ({mins_left}м, работает резерв)"
            elif (os.environ.get("OPEN_METEO_API_KEY") or "").strip():
                status = "активен (API-ключ)"
            else:
                status = "активен"
        elif pid == "yandex":
            ykeys, ydis = _load_yandex_keys()
            if ydis:
                status = "отключён (OFF)"
            elif not ykeys:
                status = "нет ключа (yandex_keys.txt / env)"
            elif ya_bo > now:
                mins_left = max(1, int((ya_bo - now) / 60))
                status = f"{ya_err or 'пауза'} ({mins_left}м, работают резервы)"
            else:
                status = f"активен (ключей: {len(ykeys)})" if len(ykeys) > 1 else "активен"
        elif pid == "noaa":
            status = ("сбор (вне резерва, США)" if total_cnt > 0 else "ожидает цикл")
        elif pid == "met_no":
            status = "сбор (вне резерва)"
        elif pid == "best_match":
            status = "свежий сдвиг (ближние рынки)" if total_cnt > 0 else "ожидает цикл"
        elif pid == "open_meteo_5m":
            status = "активен (лёгкий, без 429)" if total_cnt > 0 else "ожидает цикл"
        else:
            status = "активен (мир)" if total_cnt > 0 else "ожидает цикл"

        out.append({
            "id": pid,
            "name": label,
            "status": status,
            "freshCnt": fresh_cnt,
            "totalCnt": total_cnt,
            "evaluated": n_eval,
            "maeC": round(sum(abs_errs) / n_eval, 2) if n_eval else None,
            "biasC": round(sum(signed_errs) / n_eval, 2) if n_eval else None,
            "hitRate": round(hits / n_eval, 4) if n_eval else None,
            "avgPWin": round(sum(p_wins) / n_eval, 4) if n_eval else None,
        })
    return out


def dashboard_summary(path: Path | None = None, *, control: bool | None = None) -> dict:
    target = path or db_path()
    book = _book_params(target)
    if control is None:
        control = target.name in CONTROL_BOOKS
    cache_key = f"{target.name}:{target}"
    now = time.time()
    cached = _DASHBOARD_CACHE.get(cache_key)
    if cached is not None and (now - cached[0]) < _DASHBOARD_TTL:
        return cached[1]
    with _DASHBOARD_LOCK:
        now = time.time()
        cached = _DASHBOARD_CACHE.get(cache_key)
        if cached is not None and (now - cached[0]) < _DASHBOARD_TTL:
            return cached[1]
        data = _build_dashboard_summary(target, now, control=bool(control), book=book)
        _DASHBOARD_CACHE[cache_key] = (time.time(), data)
        return data


def dashboard_summary_min30() -> dict:
    """Сводка контрольной бумажной книги «мин. вход 0.30» (/weather-min30)."""
    return dashboard_summary(db_path_min30(), control=True)


def dashboard_summary_no30() -> dict:
    """Сводка бумажной книги «только No, вход 0.30–0.80» (/weather-no30)."""
    return dashboard_summary(db_path_no30(), control=True)


def dashboard_summary_no60() -> dict:
    """Сводка бумажной книги «только No, 0.60–0.85» (/weather-no60)."""
    return dashboard_summary(db_path_no60(), control=True)


def dashboard_summary_no() -> dict:
    """Сводка бумажной книги «только No, вход от 0.30 без потолка 0.80» (/weather-no)."""
    return dashboard_summary(db_path_no(), control=True)


def dashboard_summary_no30h30() -> dict:
    """Сводка бумажной книги «только No 0.30–0.80, 30–54 ч, отмена <12 ч, без стопа» (/weather-no30h30)."""
    return dashboard_summary(db_path_no30h30(), control=True)


def dashboard_summary_no50h30s() -> dict:
    """Сводка бумажной книги «No 0.30–0.50, p>=0.65, gap>=0.12, 30–54 ч, hold» (/weather-no50h30s)."""
    return dashboard_summary(db_path_no50h30s(), control=True)


def _build_dashboard_summary(target: Path, now: float, *, control: bool = False, book: dict | None = None) -> dict:
    """Сводка бумажной книги. control=True — контрольная книга (своя база, свои px_min/px_max/стороны)."""
    if book is None:
        book = _book_params(target)
    if not target.exists():
        now_iso = _now_iso()
        return {
            "online": False, "lastTs": None, "ageSec": None,
            "totalEvents": 0, "totalBuckets": 0, "resolvedEvents": 0, "totalSnapshots": 0,
            "liveEdges": [], "byCity": [], "orders": [], "control": bool(control),
            "pxMin": float(book["px_min"]), "pxMax": float(book["px_max"]),
            "allowedSides": list(book["sides"]),
            "backtest": {"resolvedEvents": 0, "trainEvents": 0, "testEvents": 0, "minConfirm": MIN_CONFIRM, "ready": False, "strategies": []},
            "paper": {
                "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "stake": 2.0,
                "closedPnl": 0.0, "openPnl": 0.0, "wins": 0, "losses": 0, "stops": 0,
                "open": [], "closed": [], "curve": [{"observed_at": now_iso, "equity": START_CASH}],
            },
        }
    conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=5000")
    try:
        tot_ev = int(conn.execute("select count(distinct event_key) from markets").fetchone()[0])
        tot_bk = int(conn.execute("select count(*) from markets").fetchone()[0])
        res_ev = int(conn.execute("select count(distinct event_key) from markets where outcome in ('Yes','No')").fetchone()[0])
        # Контрольные книги держат только последний срез (сотни строк) — count(*) дёшев;
        # у основной книги max(id) вместо COUNT по миллионам строк (порядок величины тот же).
        if control:
            tot_sn = int(conn.execute("select count(*) from snapshots").fetchone()[0])
        else:
            tot_sn = int(conn.execute("select coalesce(max(id), 0) from snapshots").fetchone()[0])
        ts_row = conn.execute("select ts from snapshots order by ts desc limit 1").fetchone()
        last_ts = float(ts_row[0]) if ts_row is not None and ts_row[0] is not None else None
        age_sec = None if last_ts is None else max(0.0, round(now - float(last_ts), 1))

        acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
        cash = float(acc["cash"]) if acc else START_CASH
        open_rows = [dict(r) for r in conn.execute("select * from paper_bets where status = 'open' order by opened_at desc").fetchall()]
        closed_all = [dict(r) for r in conn.execute("select * from paper_bets where status = 'closed' order by closed_at desc").fetchall()]
        orders = [dict(r) for r in conn.execute("select * from paper_orders where status = 'open' order by placed_at desc").fetchall()]
        snaps = conn.execute("select observed_at, equity from equity_snapshots order by id asc").fetchall()

        open_val = 0.0
        open_pnl = 0.0
        city_agg: dict[str, dict] = {}
        for r in open_rows:
            mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_px"])
            val = float(r["shares"]) * mk
            fee = float(r.get("fee") or 0.0)
            pnl = val - float(r["stake"]) - fee
            r["value"] = round(val, 2)
            r["pnl"] = round(pnl, 2)
            open_val += val
            open_pnl += pnl
            ca = city_agg.setdefault(r["city"], {"city": r["city"], "openCnt": 0, "closedCnt": 0, "wins": 0, "openPnl": 0.0, "closedPnl": 0.0})
            ca["openCnt"] += 1
            ca["openPnl"] += pnl

        closed_pnl = 0.0
        wins = losses = stops = 0
        for r in closed_all:
            p = float(r["pnl"] or 0.0)
            closed_pnl += p
            if p > 0:
                wins += 1
            else:
                losses += 1
            if r.get("close_reason") == "model_stop":
                stops += 1
            ca = city_agg.setdefault(r["city"], {"city": r["city"], "openCnt": 0, "closedCnt": 0, "wins": 0, "openPnl": 0.0, "closedPnl": 0.0})
            ca["closedCnt"] += 1
            if p > 0:
                ca["wins"] += 1
            ca["closedPnl"] += p

        by_city = sorted(
            [
                {
                    **v,
                    "openPnl": round(v["openPnl"], 2),
                    "closedPnl": round(v["closedPnl"], 2),
                    "totalPnl": round(v["openPnl"] + v["closedPnl"], 2),
                }
                for v in city_agg.values()
            ],
            key=lambda x: x["totalPnl"],
            reverse=True,
        )

        equity = cash + open_val
        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": acc["started_at"] if acc else _now_iso(), "equity": START_CASH}]
        curve.append({"observed_at": _now_iso(), "equity": round(equity, 2)})

        # Топ живых перекосов по активным торгуемым вёдрам (исключая решённые 0.001 / 0.999).
        # Используем последний срез (ws_ts_idx) вместо GROUP BY max(id) по всей таблице.
        cutoff = now - 1800
        if last_ts is not None and last_ts >= cutoff:
            latest_rows = conn.execute(
                """select m.city, m.target_date, m.unit, m.bucket_label, m.liq,
                          s.ts, s.p_ens_yes, s.ens_mean, s.ens_std, s.ens_n, s.metar_max,
                          s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
                   from snapshots s
                   join markets m on m.condition_id = s.condition_id
                   where s.ts = ?
                     and m.outcome is null
                     and ((s.yes_ask between 0.08 and 0.92) or (s.no_ask between 0.08 and 0.92))
                   order by max(ifnull(s.edge_yes, -9), ifnull(s.edge_no, -9)) desc
                   limit 50""",
                (last_ts,),
            ).fetchall()
        else:
            latest_rows = []
        live_edges = []
        for r in latest_rows:
            ey = r["edge_yes"] if r["edge_yes"] is not None else -9.0
            en = r["edge_no"] if r["edge_no"] is not None else -9.0
            side = "Yes" if ey >= en else "No"
            p_side = float(r["p_ens_yes"]) if side == "Yes" else (1.0 - float(r["p_ens_yes"]))
            bid = _finite(r["yes_bid"] if side == "Yes" else r["no_bid"])
            ask = _finite(r["yes_ask"] if side == "Yes" else r["no_ask"])
            edge_ask = _finite(ey if side == "Yes" else en)
            live_edges.append({
                "city": r["city"],
                "targetDate": r["target_date"],
                "unit": r["unit"],
                "bucket": r["bucket_label"],
                "side": side,
                "pEns": round(p_side, 4),
                "ensMean": r["ens_mean"],
                "ensN": r["ens_n"],
                "metarMax": r["metar_max"],
                "bid": bid,
                "ask": ask,
                "askEdge": None if edge_ask is None else round(edge_ask, 4),
                "liq": round(float(r["liq"] or 0), 0),
            })

        return {
            "online": bool(age_sec is not None and age_sec <= 600),
            "lastTs": last_ts,
            "ageSec": age_sec,
            "totalEvents": tot_ev,
            "totalBuckets": tot_bk,
            "resolvedEvents": res_ev,
            "totalSnapshots": tot_sn,
            "control": bool(control),
            "pxMin": float(book["px_min"]),
            "pxMax": float(book["px_max"]),
            "allowedSides": list(book["sides"]),
            "liveEdges": live_edges,
            "byCity": by_city,
            "orders": orders,
            "providers": [] if control else _cached_provider_quality(conn, str(target), now),
            "backtest": {"resolvedEvents": 0, "trainEvents": 0, "testEvents": 0, "minConfirm": MIN_CONFIRM, "ready": False, "strategies": []} if control else _cached_backtest(conn, (str(target), res_ev), now),
            "paper": {
                "start": START_CASH,
                "cash": round(cash, 2),
                "equity": round(equity, 2),
                "stake": _cents(max(MIN_STAKE, equity * STAKE_PCT)),
                "closedPnl": round(closed_pnl, 2),
                "openPnl": round(open_pnl, 2),
                "feesPaid": round(sum(float(r.get("fee") or 0.0) for r in open_rows + closed_all), 4),
                "wins": wins,
                "losses": losses,
                "stops": stops,
                "perf": compute_perf(START_CASH, equity - START_CASH, acc["started_at"] if acc else None),
                "open": open_rows,
                "closed": closed_all[:30],
                "curve": curve,
            },
        }
    finally:
        conn.close()


def _self_check() -> None:
    import tempfile

    assert parse_temp_bucket("17°C or below") == (None, 17.5, "C")
    assert parse_temp_bucket("25°C or higher") == (24.5, None, "C")
    assert parse_temp_bucket("18°C") == (17.5, 18.5, "C")
    assert parse_temp_bucket("50-51°F") == (49.5, 51.5, "F")
    assert parse_temp_bucket("70°F to 71°F") == (69.5, 71.5, "F")
    assert parse_temp_bucket("46°F to 47°F") == (45.5, 47.5, "F")
    assert parse_temp_bucket("-2°C to -1°C") == (-2.5, -0.5, "C")
    assert parse_temp_bucket("70 °F to 71 °F") == (69.5, 71.5, "F")
    assert parse_temp_bucket("70°F – 71°F") == (69.5, 71.5, "F")
    assert parse_temp_bucket("70–71°F") == (69.5, 71.5, "F")
    assert parse_temp_bucket("70°F-71°F") == (69.5, 71.5, "F")
    assert should_model_stop(0.54, 0.85, 0.45, 0.60) is False
    assert should_model_stop(0.54, 0.85, 0.30, 0.40) is True
    assert db_path_no30h30().name == "weather_no30h30.sqlite"
    assert NO30H30_MIN_HOURS == 30.0 and NO30H30_CANCEL_HOURS == 12.0 and NO30H30_USE_STOP is False
    assert db_path_no50h30s().name == "weather_no50h30s.sqlite"
    assert (NO50H30S_PX_MAX, NO50H30S_MIN_P, NO50H30S_MIN_GAP) == (0.50, 0.65, 0.12)
    assert _maker_stake(100.0, 100.0, 0.71) == 3.55
    assert _maker_stake(200.0, 200.0, 0.50) == 4.00
    assert _maker_stake(100.0, 2.00, 0.71) is None
    # Лимитка 0.20 (5 шаров = $1.00): единый минимум $1.05 проходит как 5.25 шара.
    assert _maker_stake(40.0, 40.0, 0.20) == 1.05
    assert _maker_stake(100.0, 100.0, 0.20, min_stake=1.05, min_shares=5.0) == 2.00

    p_hit = ensemble_bucket_prob([18.0] * 100, 17.5, 18.5, "C", 0.5, sigma_mult=1.0)
    assert 0.75 < p_hit < 0.92
    # Минимальное ядро (0.35°C) не раздувает разброс: при sigma_mult=1.0 результат не меняется
    p_hit_cal = ensemble_bucket_prob([18.0] * 100, 17.5, 18.5, "C", 0.5)
    assert abs(p_hit_cal - p_hit) < 1e-9
    # Широкое ядро (прежняя база) даёт заметно меньшую вероятность узкого ведра
    p_narrow_old = ensemble_bucket_prob([18.0] * 100, 17.5, 18.5, "C", 0.5, kernel_sigma=1.6 * 1.3)
    assert p_narrow_old < 0.25 < p_hit_cal
    # ens_std расширяет вероятность моды, а sigma_mult>1 её только размывает
    wide_members = [16.0, 17.0, 18.0, 19.0, 20.0] * 20
    p_ens = ensemble_bucket_prob(wide_members, 17.5, 18.5, "C", 0.5)
    p_ens_wide = ensemble_bucket_prob(wide_members, 17.5, 18.5, "C", 0.5, sigma_mult=2.0)
    assert p_ens_wide < p_ens
    p_broken = ensemble_bucket_prob([16.0] * 100, None, 17.5, "C", 0.2, metar_max=20.0)
    assert p_broken < 0.02
    # METAR: SPECI не учитывается, T-группа десятых имеет приоритет над целой temp
    assert parse_metar_temp_c({"rawOb": "SPECI VILK 241000Z 22/15 Q1016", "metarType": "SPECI", "temp": 22}) is None
    assert parse_metar_temp_c({"rawOb": "METAR VILK 241000Z 22/15 Q1016 T02230150", "temp": 22}) == 22.3
    assert parse_metar_temp_c({"rawOb": "METAR VILK 241000Z M03/M05 Q1016 T10310105", "temp": 22}) == -3.1
    assert parse_metar_temp_c({"rawOb": "METAR KJFK 100000Z 10/05 Q1016", "temp": 10}) == 10.0
    # Округление half-up к целому градусу (как в правилах резолва)
    assert _metar_half_up(13.5) == 14.0 and _metar_half_up(13.4) == 13.0 and _metar_half_up(-1.7) == -2.0
    assert _metar_value_for_unit({"max_raw": 13.6}, "C") == 14.0
    assert _metar_value_for_unit({"max_raw": 10.0}, "F") == 50.0
    # После вечернего пика (hours_left <= 6 и metar_max >= rem_max + margin) более высокие вёдра схлопываются,
    # а днём (hours_left = 10) при малом превышении METAR над rem_max схлопывания в 0.999/0.001 нет.
    p_peak_hit = ensemble_bucket_prob([25.0] * 100, 22.5, 23.5, "C", 0.2, metar_max=23.0, rem_max=20.5, hours_left=4.0)
    p_peak_above = ensemble_bucket_prob([25.0] * 100, 23.5, 24.5, "C", 0.2, metar_max=23.0, rem_max=20.5, hours_left=4.0)
    assert p_peak_hit > 0.99 and p_peak_above < 0.01
    p_day_no_collapse = ensemble_bucket_prob(
        [12.0, 12.5, 13.0, 13.5] * 25, 11.5, 12.5, "C", 0.4, metar_max=12.0, rem_max=11.8, hours_left=10.0,
    )
    assert 0.05 < p_day_no_collapse < 0.95
    # Пока пик впереди, rem_max + margin мягко ограничивает суточный максимум сверху
    p_rem = ensemble_bucket_prob([28.0] * 100, 25.5, 26.5, "C", 0.2, metar_max=23.0, rem_max=24.0, hours_left=8.0)
    assert p_rem < 0.6 and ensemble_bucket_prob([28.0] * 100, 26.5, 27.5, "C", 0.2, metar_max=23.0, rem_max=24.0, hours_left=8.0) < 0.05
    # Почасовой профиль: остаток дня считается только по часам >= текущего
    from datetime import timedelta as _td
    now_test = datetime(2026, 12, 24, 10, 30, tzinfo=timezone.utc)
    prof = _parse_hourly_profile(
        {
            "hourly": {
                "time": ["2026-12-24T01:00", "2026-12-24T10:00", "2026-12-24T15:00", "2026-12-24T18:00", "2026-12-25T01:00"],
                "temperature_2m": [20.0, 22.0, 25.0, 21.0, 28.0],
            }
        },
        "2026-12-24",
        ZoneInfo("UTC"),
        now_test,
    )
    assert prof == {"full_max": 25.0, "rem_max": 25.0}
    prof2 = _parse_hourly_profile(
        {
            "hourly": {
                "time": ["2026-12-24T01:00", "2026-12-24T10:00", "2026-12-24T17:00", "2026-12-24T18:00"],
                "temperature_2m": [20.0, 22.0, 23.0, 21.0],
            }
        },
        "2026-12-24",
        ZoneInfo("UTC"),
        datetime(2026, 12, 24, 16, 30, tzinfo=timezone.utc),
    )
    assert prof2 == {"full_max": 23.0, "rem_max": 23.0}
    assert _extract_event_icao({"description": "weather.gov/api/data/metar?ids=LFPB&hours=30"}) == "LFPB"
    assert _extract_event_icao({"resolutionSource": "https://www.weather.gov.hk/en/cis/climat.htm"}) == "HKO"
    assert _city_tz("panama city").key == "America/Panama"

    folder = Path(tempfile.mkdtemp())
    store = WeatherStore(folder / "weather.sqlite")
    t0 = 1_750_000_000.0
    sample = {
        "condition_id": "wc1", "event_key": "london:2026-12-11", "city": "London", "city_key": "london",
        "target_date": "2026-12-11", "unit": "C", "bucket_label": "12°C", "title": "London 12°C Dec 11?",
        "yes_token": "ty1", "no_token": "tn1", "liq": 3000.0, "hours_left": 24.0,
        "p_ens_yes": 0.65, "ens_mean": 12.0, "ens_std": 0.8, "ens_n": 120, "metar_max": None,
        "yes_bid": 0.54, "yes_ask": 0.57, "no_bid": 0.43, "no_ask": 0.46,
        "edge_yes": 0.08, "edge_no": -0.11,
    }
    r1 = store.process_cycle([sample], t0)
    assert r1["placed"] == 1 and r1["filled"] == 0
    # Касание без пробоя (ask == 0.54 == limit) НЕ исполняет лимитку
    sample_touch = {**sample, "yes_bid": 0.535, "yes_ask": 0.54}
    r_touch = store.process_cycle([sample_touch], t0 + 150)
    assert r_touch["filled"] == 0
    # Падение bid без пересечения ask больше не исполняет лимитку (ask-only)
    sample_bid = {**sample, "yes_bid": 0.52, "yes_ask": 0.56}
    r_bid = store.process_cycle([sample_bid], t0 + 200)
    assert r_bid["filled"] == 0
    # Пробой на 1¢ (ask <= 0.53) исполняет лимитку и записывает fill_reason
    sample2 = {**sample, "yes_bid": 0.52, "yes_ask": 0.53}
    r2 = store.process_cycle([sample2], t0 + 300)
    assert r2["filled"] == 1 and r2["placed"] == 0
    assert r2["filled"] == 1
    # Стоп по смене прогона модели: P_ens рухнул с 0.65 до 0.30, bid = 0.40 -> продажа в bid
    sample3 = {**sample, "p_ens_yes": 0.30, "yes_bid": 0.40, "yes_ask": 0.42}
    r3 = store.process_cycle([sample3], t0 + 600)
    assert r3["stopped"] == 1
    summary = dashboard_summary(store.path)
    assert summary["paper"]["stops"] == 1 and len(summary["paper"]["open"]) == 0
    json.dumps(summary, allow_nan=False)

    # Контрольная книга min30: дешёвый вход 0.20 пропущен, вход 0.42 на другом городе разрешён.
    ctrl = WeatherStore(folder / "weather_min30.sqlite")
    sample_cheap = {
        **sample, "yes_bid": 0.20, "yes_ask": 0.22, "no_bid": 0.78, "no_ask": 0.80,
        "p_ens_yes": 0.35, "edge_yes": 0.13, "edge_no": -0.15,
    }
    assert ctrl.process_cycle([sample_cheap], t0, px_min=MIN30_PX_MIN)["placed"] == 0
    sample_ok = {
        **sample, "condition_id": "wc2", "event_key": "paris:2026-12-11", "city": "Paris", "city_key": "paris",
        "yes_token": "ty2", "no_token": "tn2", "yes_bid": 0.42, "yes_ask": 0.44, "no_bid": 0.56, "no_ask": 0.58,
        "p_ens_yes": 0.55, "edge_yes": 0.11, "edge_no": -0.10,
    }
    assert ctrl.process_cycle([sample_ok], t0 + 1, px_min=MIN30_PX_MIN)["placed"] == 1
    ctrl_sum = dashboard_summary(ctrl.path, control=True)
    assert ctrl_sum["control"] and ctrl_sum["pxMin"] == MIN30_PX_MIN and len(ctrl_sum["orders"]) == 1
    assert ctrl_sum["pxMax"] == PX_MAX and ctrl_sum["allowedSides"] == ["Yes", "No"]
    json.dumps(ctrl_sum, allow_nan=False)

    # Только No: Yes-кандидат 0.42 в no30/no60 не ставится, No в коридоре 0.30–0.80 ставится только no30.
    no30 = WeatherStore(folder / "weather_no30.sqlite")
    no60 = WeatherStore(folder / "weather_no60.sqlite")
    assert no30.process_cycle([sample_ok], t0, px_min=NO30_PX_MIN, px_max=NO30_PX_MAX, allowed_sides=("No",))["placed"] == 0
    sample_no = {
        **sample, "condition_id": "wc-no", "event_key": "berlin:2026-12-11", "city": "Berlin", "city_key": "berlin",
        "yes_token": "ty3", "no_token": "tn3", "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.58, "no_ask": 0.60,
        "p_ens_yes": 0.30, "edge_yes": -0.12, "edge_no": 0.10,
    }
    assert no30.process_cycle([sample_no], t0 + 1, px_min=NO30_PX_MIN, px_max=NO30_PX_MAX, allowed_sides=("No",))["placed"] == 1
    assert no60.process_cycle([sample_no], t0 + 1, px_min=NO60_PX_MIN, px_max=NO60_PX_MAX, allowed_sides=("No",))["placed"] == 0
    sample_no_hi = {
        **sample_no, "condition_id": "wc-no-hi", "event_key": "rome:2026-12-11", "city": "Rome", "city_key": "rome",
        "yes_token": "ty4", "no_token": "tn4", "yes_bid": 0.30, "yes_ask": 0.32, "no_bid": 0.68, "no_ask": 0.70,
        "p_ens_yes": 0.22, "edge_yes": -0.10, "edge_no": 0.08,
    }
    assert no60.process_cycle([sample_no_hi], t0 + 2, px_min=NO60_PX_MIN, px_max=NO60_PX_MAX, allowed_sides=("No",))["placed"] == 1
    with store._connect(readonly=True) as conn:
        assert conn.execute("select count(*) from paper_bets").fetchone()[0] == 1
        assert conn.execute("select count(*) from paper_bets where status = 'open'").fetchone()[0] == 0
    no30_sum = dashboard_summary(no30.path, control=True)
    no60_sum = dashboard_summary(no60.path, control=True)
    assert no30_sum["control"] and no30_sum["pxMin"] == NO30_PX_MIN and no30_sum["pxMax"] == NO30_PX_MAX
    assert no30_sum["allowedSides"] == ["No"] and no30_sum["orders"][0]["side"] == "No"
    assert no60_sum["control"] and no60_sum["pxMin"] == NO60_PX_MIN and no60_sum["pxMax"] == NO60_PX_MAX
    assert no60_sum["orders"][0]["limit_px"] == 0.68
    json.dumps(no30_sum, allow_nan=False)
    json.dumps(no60_sum, allow_nan=False)

    # Только No без потолка 0.80: дорогой No 0.86 ставится, тот же вход no30 пропускает; Yes не ставится.
    no_open = WeatherStore(folder / "weather_no.sqlite")
    sample_no_cap = {
        **sample_no, "condition_id": "wc-no-cap", "event_key": "milan:2026-12-11", "city": "Milan", "city_key": "milan",
        "yes_token": "ty5", "no_token": "tn5", "yes_bid": 0.12, "yes_ask": 0.14, "no_bid": 0.86, "no_ask": 0.88,
        "p_ens_yes": 0.04, "edge_yes": -0.10, "edge_no": 0.08,
    }
    assert no30.process_cycle([sample_no_cap], t0 + 3, px_min=NO30_PX_MIN, px_max=NO30_PX_MAX, allowed_sides=("No",))["placed"] == 0
    assert no_open.process_cycle([sample_ok], t0 + 3, px_min=NO_PX_MIN, px_max=NO_PX_MAX, allowed_sides=("No",))["placed"] == 0
    assert no_open.process_cycle([sample_no_cap], t0 + 4, px_min=NO_PX_MIN, px_max=NO_PX_MAX, allowed_sides=("No",))["placed"] == 1
    no_sum = dashboard_summary(no_open.path, control=True)
    assert no_sum["control"] and no_sum["pxMin"] == NO_PX_MIN and no_sum["pxMax"] == NO_PX_MAX
    assert no_sum["allowedSides"] == ["No"] and no_sum["orders"][0]["side"] == "No"
    json.dumps(no_sum, allow_nan=False)


def run_control_cycle(
    store: WeatherStore,
    http: httpx.Client,
    *,
    px_min: float,
    px_max: float | None = None,
    allowed_sides: tuple[str, ...] | list[str] | set[str] | None = None,
    min_hours: float | None = None,
    cancel_hours: float | None = None,
    use_stop: bool | None = None,
    min_p_side: float | None = None,
    min_gap_mid: float | None = None,
    do_resolve: bool = True,
) -> dict:
    """Один цикл контрольной бумажной книги по готовым сигналам основного движка."""
    now_ts = time.time()
    ts, rows = read_latest_signal_rows(db_path(), now_ts)
    if rows:
        stats = store.process_cycle(
            rows, now_ts, px_min=px_min, px_max=px_max, allowed_sides=allowed_sides,
            min_hours=min_hours, cancel_hours=cancel_hours, use_stop=use_stop,
            min_p_side=min_p_side, min_gap_mid=min_gap_mid,
            persist_snapshots=False,
        )
    else:
        stats = {"saved": 0, "filled": 0, "placed": 0, "stopped": 0}
    resolved = resolve_finished(http, store) if do_resolve else 0
    try:
        with store._connect() as conn:
            conn.execute("pragma wal_checkpoint(PASSIVE)")
    except Exception:
        pass
    return {"events": 0, "buckets": len(rows), "resolved": resolved, "sourceTs": ts, **stats}


def run_min30_cycle(store: WeatherStore, http: httpx.Client, do_resolve: bool = True) -> dict:
    """Один цикл контрольной бумажной книги «мин. вход 0.30» по готовым сигналам основного движка."""
    return run_control_cycle(store, http, px_min=MIN30_PX_MIN, do_resolve=do_resolve)


_CONTROL_CLI: dict[str, tuple[str, Path, dict]] = {
    "collect-min30": ("weather_min30", db_path_min30(), {"px_min": MIN30_PX_MIN}),
    "collect-no30": (
        "weather_no30",
        db_path_no30(),
        {"px_min": NO30_PX_MIN, "px_max": NO30_PX_MAX, "allowed_sides": ("No",)},
    ),
    "collect-no60": (
        "weather_no60",
        db_path_no60(),
        {"px_min": NO60_PX_MIN, "px_max": NO60_PX_MAX, "allowed_sides": ("No",)},
    ),
    "collect-no": (
        "weather_no",
        db_path_no(),
        {"px_min": NO_PX_MIN, "px_max": NO_PX_MAX, "allowed_sides": ("No",)},
    ),
    "collect-no30h30": (
        "weather_no30h30",
        db_path_no30h30(),
        {
            "px_min": NO30_PX_MIN, "px_max": NO30_PX_MAX, "allowed_sides": ("No",),
            "min_hours": NO30H30_MIN_HOURS, "cancel_hours": NO30H30_CANCEL_HOURS,
            "use_stop": NO30H30_USE_STOP,
        },
    ),
    "collect-no50h30s": (
        "weather_no50h30s",
        db_path_no50h30s(),
        {
            "px_min": NO30_PX_MIN, "px_max": NO50H30S_PX_MAX, "allowed_sides": ("No",),
            "min_hours": NO50H30S_MIN_HOURS, "cancel_hours": NO50H30S_CANCEL_HOURS,
            "use_stop": NO50H30S_USE_STOP,
            "min_p_side": NO50H30S_MIN_P, "min_gap_mid": NO50H30S_MIN_GAP,
        },
    ),
}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Бумажный погодный ансамбль Open-Meteo + METAR")
    parser.add_argument(
        "cmd",
        nargs="?",
        default="status",
        choices=("collect", "collect-min30", "collect-no30", "collect-no60", "collect-no", "collect-no30h30", "collect-no50h30s", "once", "status", "backtest"),
    )
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()

    if args.self_check:
        _self_check()
        print("weather_engine ok")
        return

    if args.cmd in _CONTROL_CLI:
        label, path, params = _CONTROL_CLI[args.cmd]
        store = WeatherStore(path)
        log.info(
            "старт контрольной книги %s (paper $%.0f, база %s, вход %.2f–%.2f, стороны %s)",
            label, START_CASH, store.path, float(params["px_min"]), float(params.get("px_max") or PX_MAX),
            "/".join(params.get("allowed_sides") or ("Yes", "No")),
        )
        last_resolve = 0.0
        while True:
            t0 = time.time()
            do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
            try:
                http = httpx.Client(timeout=20.0, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False)
                res = run_control_cycle(
                    store, http,
                    px_min=float(params["px_min"]),
                    px_max=params.get("px_max"),
                    allowed_sides=params.get("allowed_sides"),
                    min_hours=params.get("min_hours"),
                    cancel_hours=params.get("cancel_hours"),
                    use_stop=params.get("use_stop"),
                    min_p_side=params.get("min_p_side"),
                    min_gap_mid=params.get("min_gap_mid"),
                    do_resolve=do_res,
                )
                http.close()
                if do_res:
                    last_resolve = t0
                log.info("цикл %s: buckets=%d placed=%d filled=%d stopped=%d resolved=%d",
                         label, res["buckets"], res["placed"], res["filled"], res["stopped"], res["resolved"])
            except Exception:
                log.warning("ошибка цикла %s", label, exc_info=True)
            time.sleep(max(15.0, POLL_INTERVAL - (time.time() - t0)))

    store = WeatherStore()
    if args.cmd == "status":
        s = dashboard_summary(store.path)
        print(f"Weather ({store.path}): events={s['totalEvents']} buckets={s['totalBuckets']} resolved={s['resolvedEvents']} equity={s['paper']['equity']}$")
        for e in s["liveEdges"][:8]:
            print(f"  {e['city']} {e['targetDate']} {e['bucket']} [{e['side']}] P_ens={e['pEns']:.3f} vs {e['bid']}/{e['ask']} edge={e['askEdge']} liq=${e['liq']}")
        return
    if args.cmd == "backtest":
        s = dashboard_summary(store.path)
        print(json.dumps(s["backtest"], ensure_ascii=False, indent=2))
        return

    http = httpx.Client(timeout=20.0, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False)
    if args.cmd == "once":
        res = run_once(store, http, do_resolve=True)
        print("Weather once:", res)
        return

    log.info("старт погодного сборщика Open-Meteo + METAR (paper $%.0f, база %s)", START_CASH, store.path)
    last_resolve = 0.0
    while True:
        t0 = time.time()
        do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
        try:
            res = run_once(store, http, do_resolve=do_res, async_backtest=True)
            if do_res:
                last_resolve = t0
            log.info("цикл weather: events=%d buckets=%d placed=%d filled=%d stopped=%d resolved=%d",
                     res["events"], res["buckets"], res["placed"], res["filled"], res["stopped"], res["resolved"])
        except Exception:
            log.warning("ошибка цикла weather_engine", exc_info=True)
        time.sleep(max(15.0, POLL_INTERVAL - (time.time() - t0)))


if __name__ == "__main__":
    main()
