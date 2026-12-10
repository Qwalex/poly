"""Бумажный движок и бэктестер погодного ансамбля (Open-Meteo 122 + METAR <-> Polymarket).

Отдельный независимый модуль ($100 бумажный счёт, база weather.sqlite).
Не трогает momoney.sqlite, copytrade.sqlite, pinnacle_clv.sqlite. Живые ордера НЕ отправляет.

Режимы запуска:
  python app/weather_engine.py collect       # фоновый сбор и бумажная торговля каждые 5 мин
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
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

log = logging.getLogger("weather_engine")

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
ENSEMBLE_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
METAR_URL = "https://aviationweather.gov/api/data/metar"

START_CASH = 100.0
MIN_STAKE = 1.0
STAKE_PCT = 0.02
MIN_LIQ = 1000.0
PX_MIN = 0.15
PX_MAX = 0.80
MAKER_MARGIN = 0.08
MAKER_CANCEL_MARGIN = 0.04
TAKER_EDGE = 0.14
MAX_EDGE_SANITY = 0.32   # >32¢ расхождение с ликвидным рынком — почти всегда смещение станции, пропускаем
MIN_HOURS_LEFT = 8.0     # не входим после локального дневного пика температуры
STOP_PROB_DROP = 0.15
STOP_BID_MARGIN = 0.04
MAX_POS_PER_CITY_DAY = 2
MAX_DAY_EXPOSURE_PCT = 0.20
MAX_TOTAL_EXPOSURE_PCT = 0.60
POLL_INTERVAL = 300.0
RESOLVE_INTERVAL = 900.0
MIN_CONFIRM = 30

# Справочник городов Polymarket: ключ (lower) -> (lat, lon, icao, tz_offset_h)
CITIES: dict[str, tuple[float, float, str, int]] = {
    "nyc": (40.7772, -73.8726, "KLGA", -5),
    "new york city": (40.7772, -73.8726, "KLGA", -5),
    "new york": (40.7772, -73.8726, "KLGA", -5),
    "london": (51.5053, 0.0553, "EGLC", 0),
    "seoul": (37.4602, 126.4407, "RKSI", 9),
    "seoul (incheon)": (37.4602, 126.4407, "RKSI", 9),
    "busan": (35.1796, 128.9382, "RKPK", 9),
    "tokyo": (35.5533, 139.7811, "RJTT", 9),
    "hong kong": (22.3089, 113.9146, "VHHH", 8),
    "beijing": (40.0799, 116.6031, "ZBAA", 8),
    "shanghai": (31.1443, 121.8083, "ZSPD", 8),
    "shenzhen": (22.6393, 113.8107, "ZGSZ", 8),
    "guangzhou": (23.3924, 113.2988, "ZGGG", 8),
    "wuhan": (30.7838, 114.2081, "ZHHH", 8),
    "chengdu": (30.5785, 103.9471, "ZUUU", 8),
    "chongqing": (29.7192, 106.6417, "ZUCK", 8),
    "qingdao": (36.2661, 120.3744, "ZSQD", 8),
    "taipei": (25.0777, 121.2328, "RCTP", 8),
    "wellington": (-41.3272, 174.8053, "NZWN", 13),
    "seattle": (47.4502, -122.3088, "KSEA", -8),
    "san francisco": (37.6213, -122.3790, "KSFO", -8),
    "los angeles": (33.9416, -118.4085, "KLAX", -8),
    "austin": (30.1975, -97.6664, "KAUS", -6),
    "houston": (29.9902, -95.3368, "KIAH", -6),
    "dallas": (32.8998, -97.0403, "KDFW", -6),
    "chicago": (41.9742, -87.9073, "KORD", -6),
    "atlanta": (33.6407, -84.4277, "KATL", -5),
    "miami": (25.7959, -80.2870, "KMIA", -5),
    "denver": (39.8561, -104.6737, "KDEN", -7),
    "toronto": (43.6777, -79.6248, "CYYZ", -5),
    "paris": (49.0097, 2.5479, "LFPG", 1),
    "madrid": (40.4983, -3.5676, "LEMD", 1),
    "munich": (48.3537, 11.7750, "EDDM", 1),
    "warsaw": (52.1657, 20.9671, "EPWA", 1),
    "amsterdam": (52.3105, 4.7683, "EHAM", 1),
    "helsinki": (60.3172, 24.9633, "EFHK", 2),
    "moscow": (55.5915, 37.2615, "UUWW", 3),
    "milan": (45.6301, 8.7255, "LIMC", 1),
    "istanbul": (41.2753, 28.7519, "LTFM", 3),
    "ankara": (40.1281, 32.9951, "LTAC", 3),
    "tel aviv": (32.0055, 34.8854, "LLBG", 2),
    "lucknow": (26.7606, 80.8893, "VILK", 5),
    "karachi": (24.9065, 67.1608, "OPKC", 5),
    "jeddah": (21.6796, 39.1565, "OEJN", 3),
    "singapore": (1.3644, 103.9915, "WSSS", 8),
    "kuala lumpur": (2.7456, 101.7072, "WMKK", 8),
    "manila": (14.5086, 121.0194, "RPLL", 8),
    "mexico city": (19.4361, -99.0719, "MMMX", -6),
    "sao paulo": (-23.4356, -46.4731, "SBGR", -3),
    "buenos aires": (-34.8222, -58.5358, "SAEZ", -3),
    "cape town": (-33.9715, 18.6021, "FACT", 2),
}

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


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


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

    # Range: "50-51°F" / "between 50 and 51°F" / "50–51°F"
    m = re.search(r"(-?\d+(?:\.\d+)?)\s*(?:-|–|to|and)\s*(-?\d+(?:\.\d+)?)\s*°[CF]", src, re.I)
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
) -> float:
    """Калиброванная вероятность ведра по 122 ансамблевым прогонам + METAR пол."""
    if not members:
        return 0.0
    # Для сегодняшнего дня фактический максимум не может быть ниже уже зафиксированного METAR
    eff = [max(v, metar_max) for v in members] if metar_max is not None else members
    # Умеренное сглаживание ядром (kernel sigma) защищает от переоценки узких 1°C вёдер и смещения сетки
    if unit == "F":
        sigma = 1.4 if days_ahead <= 1.0 else (2.0 if days_ahead <= 2.0 else 2.6)
    else:
        sigma = 0.85 if days_ahead <= 1.0 else (1.2 if days_ahead <= 2.0 else 1.6)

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


def fetch_weather_events(http: httpx.Client) -> list[dict]:
    """Загружает все активные дневные температурные события Polymarket."""
    r = http.get(
        f"{GAMMA_BASE}/events",
        params={"active": "true", "closed": "false", "tag_slug": "weather", "limit": 120, "order": "volume24hr", "ascending": "false"},
    )
    if r.status_code != 200:
        return []
    out: list[dict] = []
    for ev in r.json():
        parsed = parse_event_city_date(ev)
        if parsed is None:
            continue
        city_disp, city_key, target_date = parsed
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
            b = parse_temp_bucket(str(m.get("groupItemTitle") or ""), str(m.get("question") or ""))
            if b is None:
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
        if buckets:
            out.append({
                "event_key": f"{city_key}:{target_date}",
                "city": city_disp,
                "city_key": city_key,
                "target_date": target_date,
                "unit": buckets[0]["unit"],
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


def fetch_ensembles(http: httpx.Client, city_units: list[tuple[str, str]]) -> dict[tuple[str, str], list[float]]:
    """Тянет 122-членный ансамбль Open-Meteo (ECMWF + GFS + ICON) для уникальных (city_key, unit)."""
    out: dict[tuple[str, str], list[float]] = {}
    # Группируем по unit ('C' или 'F') и батчим по 12 городов за запрос
    by_unit: dict[str, list[str]] = {"C": [], "F": []}
    seen = set()
    for ck, u in city_units:
        if (ck, u) in seen or ck not in CITIES:
            continue
        seen.add((ck, u))
        by_unit[u].append(ck)

    for unit, keys in by_unit.items():
        temp_unit = "fahrenheit" if unit == "F" else "celsius"
        for i in range(0, len(keys), 12):
            batch = keys[i : i + 12]
            lats = ",".join(str(CITIES[k][0]) for k in batch)
            lons = ",".join(str(CITIES[k][1]) for k in batch)
            try:
                r = http.get(
                    ENSEMBLE_URL,
                    params={
                        "latitude": lats,
                        "longitude": lons,
                        "daily": "temperature_2m_max",
                        "models": "ecmwf_ifs025,gfs_seamless,icon_seamless",
                        "forecast_days": 4,
                        "temperature_unit": temp_unit,
                        "timezone": "auto",
                    },
                    timeout=25.0,
                )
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
            except Exception as exc:
                log.warning("open-meteo batch error: %s", exc)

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


def fetch_metar_today_max(http: httpx.Client, city_keys: list[str]) -> dict[str, float]:
    """Читает фактические METAR-наблюдения за последние 24ч и отдаёт max °C по ICAO/городу."""
    icaos = sorted({CITIES[k][2] for k in city_keys if k in CITIES})
    if not icaos:
        return {}
    by_icao: dict[str, list[tuple[int, float]]] = {}
    for i in range(0, len(icaos), 25):
        chunk = ",".join(icaos[i : i + 25])
        try:
            r = http.get(METAR_URL, params={"ids": chunk, "hours": 24, "format": "json"}, timeout=15.0)
            if r.status_code != 200:
                continue
            for row in r.json():
                code = str(row.get("icaoId") or "").upper()
                temp = _finite(row.get("temp"))
                obs = row.get("obsTime")
                if code and temp is not None and obs is not None:
                    by_icao.setdefault(code, []).append((int(obs), float(temp)))
        except Exception:
            continue

    now_utc = datetime.now(timezone.utc)
    max_c_by_city: dict[str, float] = {}
    for ck in set(city_keys):
        if ck not in CITIES:
            continue
        _lat, _lon, icao, tz_h = CITIES[ck]
        obs_list = by_icao.get(icao) or []
        local_today = (now_utc + timedelta(hours=tz_h)).strftime("%Y-%m-%d")
        today_temps = [
            t for ts, t in obs_list
            if (datetime.fromtimestamp(ts, tz=timezone.utc) + timedelta(hours=tz_h)).strftime("%Y-%m-%d") == local_today
        ]
        if today_temps:
            max_c_by_city[ck] = max(today_temps)
    return max_c_by_city


class WeatherStore:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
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
                """
            )
            now = _now_iso()
            conn.execute("insert or ignore into paper_account (id, cash, started_at) values (1, ?, ?)", (START_CASH, now))
            if conn.execute("select count(*) from equity_snapshots").fetchone()[0] == 0:
                conn.execute("insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)", (now, START_CASH, START_CASH))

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

    def process_cycle(self, rows: list[dict], now: float) -> dict:
        if not rows:
            return {"saved": 0, "filled": 0, "placed": 0, "stopped": 0}
        now_iso = _now_iso()
        filled = placed = stopped = 0

        with self._connect() as conn:
            # 1. Записываем рынки и снимки
            by_cid: dict[str, dict] = {}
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
                # Стоп-продажа в bid при сильном развороте ансамбля против нашей стороны
                if (
                    bid is not None
                    and bid >= 0.05
                    and (float(bet["p_ens_entry"]) - p_now) >= STOP_PROB_DROP
                    and p_now <= bid - STOP_BID_MARGIN
                ):
                    proceeds = float(bet["shares"]) * float(bid)
                    pnl = proceeds - float(bet["stake"])
                    conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
                    conn.execute(
                        """update paper_bets
                           set status = 'closed', closed_at = ?, close_px = ?, mark = ?,
                               close_reason = 'model_stop', pnl = ?, p_ens_now = ?
                           where condition_id = ?""",
                        (now_iso, bid, bid, pnl, round(p_now, 4), cid),
                    )
                    stopped += 1
                    log.info("weather model_stop %s %s @%.3f (P_ens %.2f->%.2f, pnl %+.2f$)", bet["city"], bet["bucket_label"], bid, bet["p_ens_entry"], p_now, pnl)

            # 3. Консервативное исполнение виртуальных мейкер-лимиток (ask <= L или bid < L на тике t > t0)
            open_orders = conn.execute("select * from paper_orders where status = 'open'").fetchall()
            existing_bet_cids = {r[0] for r in conn.execute("select condition_id from paper_bets")}
            for ord_row in open_orders:
                cid = ord_row["condition_id"]
                snap = by_cid.get(cid)
                if snap is None or cid in existing_bet_cids or snap["hours_left"] < 3.0:
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))
                    continue
                side = ord_row["side"]
                p_side = snap["p_ens_yes"] if side == "Yes" else (1.0 - snap["p_ens_yes"])
                bid = snap["yes_bid"] if side == "Yes" else snap["no_bid"]
                ask = snap["yes_ask"] if side == "Yes" else snap["no_ask"]
                lim = float(ord_row["limit_px"])
                if now > float(ord_row["placed_at"]) + 1e-6 and (
                    (ask is not None and ask <= lim + 1e-9) or (bid is not None and bid < lim - 1e-9)
                ):
                    cash, _eq = self._balances(conn)
                    stake = min(float(ord_row["stake"]), _cents(cash))
                    if stake + 1e-9 >= MIN_STAKE:
                        shares = stake / lim
                        conn.execute("update paper_account set cash = cash - ? where id = 1", (stake,))
                        conn.execute(
                            """insert into paper_bets (
                                 condition_id, event_key, city, target_date, bucket_label, title,
                                 side, trigger, entry_px, p_ens_entry, p_ens_now, stake, shares, mark, opened_at, status
                               ) values (?, ?, ?, ?, ?, ?, ?, 'maker_8c', ?, ?, ?, ?, ?, ?, ?, 'open')""",
                            (
                                cid, ord_row["event_key"], ord_row["city"], ord_row["target_date"],
                                ord_row["bucket_label"], snap["title"], side, lim, round(p_side, 4),
                                round(p_side, 4), stake, shares, lim, now_iso,
                            ),
                        )
                        conn.execute("update paper_orders set status = 'filled', updated_at = ? where condition_id = ?", (now_iso, cid))
                        existing_bet_cids.add(cid)
                        filled += 1
                        continue
                # Отмена лимитки, если ансамбль ушёл и запас упал ниже 4¢
                if p_side < lim + MAKER_CANCEL_MARGIN - 1e-9:
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))

            # 4. Новые входы (taker >= 11¢ или мейкер-лимитка с запасом 8¢)
            # Считаем текущую экспозицию по событиям и дням
            active_event_cnt: dict[str, int] = {}
            active_day_stake: dict[str, float] = {}
            total_open_stake = 0.0
            for r in conn.execute("select event_key, target_date, stake from paper_bets where status = 'open'"):
                active_event_cnt[r["event_key"]] = active_event_cnt.get(r["event_key"], 0) + 1
                active_day_stake[r["target_date"]] = active_day_stake.get(r["target_date"], 0.0) + float(r["stake"])
                total_open_stake += float(r["stake"])
            open_order_cids = {r[0] for r in conn.execute("select condition_id from paper_orders where status = 'open'")}
            for r in conn.execute("select event_key, target_date, stake from paper_orders where status = 'open'"):
                active_event_cnt[r["event_key"]] = active_event_cnt.get(r["event_key"], 0) + 1
                active_day_stake[r["target_date"]] = active_day_stake.get(r["target_date"], 0.0) + float(r["stake"])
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
                if snap["liq"] < MIN_LIQ or snap["hours_left"] < MIN_HOURS_LEFT or snap["hours_left"] > 54.0:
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
                best = None
                for side, p_side, bid, ask in (
                    ("Yes", snap["p_ens_yes"], snap["yes_bid"], snap["yes_ask"]),
                    ("No", 1.0 - snap["p_ens_yes"], snap["no_bid"], snap["no_ask"]),
                ):
                    if ask is None or bid is None:
                        continue
                    if not (PX_MIN <= ask <= PX_MAX):
                        continue
                    ask_edge = p_side - ask
                    if ask_edge > MAX_EDGE_SANITY:
                        continue
                    if ask_edge >= TAKER_EDGE:
                        cand = (ask_edge, "taker", side, p_side, ask)
                        if best is None or cand[0] > best[0]:
                            best = cand
                    else:
                        lim = _cents(min(bid, p_side - MAKER_MARGIN))
                        if PX_MIN <= lim <= PX_MAX and (p_side - lim) >= MAKER_MARGIN - 1e-9 and 0.03 <= ask_edge <= MAX_EDGE_SANITY:
                            cand = (p_side - lim, "maker", side, p_side, lim)
                            if best is None or cand[0] > best[0]:
                                best = cand

                if best is None:
                    continue
                _score, kind, side, p_side, px_val = best
                stake = _cents(min(max(MIN_STAKE, equity * STAKE_PCT), cash))
                if stake + 1e-9 < MIN_STAKE:
                    continue

                if kind == "taker":
                    shares = stake / px_val
                    conn.execute("update paper_account set cash = cash - ? where id = 1", (stake,))
                    conn.execute(
                        """insert into paper_bets (
                             condition_id, event_key, city, target_date, bucket_label, title,
                             side, trigger, entry_px, p_ens_entry, p_ens_now, stake, shares, mark, opened_at, status
                           ) values (?, ?, ?, ?, ?, ?, ?, 'taker_11c', ?, ?, ?, ?, ?, ?, ?, 'open')""",
                        (
                            cid, ek, snap["city"], td, snap["bucket_label"], snap["title"],
                            side, px_val, round(p_side, 4), round(p_side, 4), stake, shares, px_val, now_iso,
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
            if outcome == "void":
                conn.execute("update paper_account set cash = cash + ? where id = 1", (float(bet["stake"]),))
                conn.execute(
                    "update paper_bets set status = 'void', closed_at = ?, close_reason = 'void', pnl = 0.0 where condition_id = ?",
                    (now_iso, condition_id),
                )
                self._record_equity(conn)
                return
            won = (outcome == bet["side"])
            proceeds = float(bet["shares"]) if won else 0.0
            pnl = proceeds - float(bet["stake"])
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


def run_once(store: WeatherStore, http: httpx.Client, do_resolve: bool = True) -> dict:
    now = time.time()
    now_utc = datetime.now(timezone.utc)
    events = fetch_weather_events(http)
    all_tokens = [tok for ev in events for b in ev["buckets"] for tok in (b["yes_token"], b["no_token"])]
    quotes = fetch_clob_quotes(http, all_tokens)
    city_units = [(ev["city_key"], ev["unit"]) for ev in events]
    ensembles = fetch_ensembles(http, city_units)
    metar_c = fetch_metar_today_max(http, [ev["city_key"] for ev in events])

    rows: list[dict] = []
    for ev in events:
        ck = ev["city_key"]
        td = ev["target_date"]
        members = ensembles.get((ck, td))
        if not members:
            continue
        _lat, _lon, _icao, tz_h = CITIES[ck]
        local_now = now_utc + timedelta(hours=tz_h)
        target_end_local = datetime.strptime(td, "%Y-%m-%d").replace(tzinfo=timezone.utc) + timedelta(hours=23, minutes=59)
        hours_left = (target_end_local - local_now).total_seconds() / 3600.0
        days_ahead = max(0.0, hours_left / 24.0)
        is_today = local_now.strftime("%Y-%m-%d") == td

        metar_val = None
        if is_today and ck in metar_c:
            metar_val = metar_c[ck] * 9.0 / 5.0 + 32.0 if ev["unit"] == "F" else metar_c[ck]

        ens_mean = sum(members) / len(members)
        ens_std = math.sqrt(sum((x - ens_mean) ** 2 for x in members) / max(1, len(members) - 1))

        for b in ev["buckets"]:
            qy = quotes.get(b["yes_token"]) or {}
            qn = quotes.get(b["no_token"]) or {}
            if qy.get("ask") is None and qn.get("ask") is None:
                continue
            p_yes = ensemble_bucket_prob(members, b["low"], b["high"], b["unit"], days_ahead, metar_val)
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

    stats = store.process_cycle(rows, now)
    resolved = resolve_finished(http, store) if do_resolve else 0
    return {"events": len(events), "buckets": len(rows), "resolved": resolved, **stats}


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

    mkts = [
        dict(r)
        for r in conn.execute("select * from markets where outcome in ('Yes', 'No')").fetchall()
    ]
    cids = [m["condition_id"] for m in mkts]
    snaps_by_cid: dict[str, list[dict]] = {}
    for i in range(0, len(cids), 400):
        part = cids[i : i + 400]
        ph = ",".join("?" for _ in part)
        for s in conn.execute(
            f"select * from snapshots where condition_id in ({ph}) order by condition_id, ts asc", part
        ):
            snaps_by_cid.setdefault(s["condition_id"], []).append(dict(s))

    def sim_rule(m: dict, snaps: list[dict], mode: str, margin: float, use_stop: bool) -> float | None:
        order = None
        pos = None
        for s in snaps:
            ts = float(s["ts"])
            p_yes = float(s["p_ens_yes"])
            if pos is not None:
                if use_stop:
                    side, entry_px, p_entry = pos
                    p_now = p_yes if side == "Yes" else (1.0 - p_yes)
                    bid = s["yes_bid"] if side == "Yes" else s["no_bid"]
                    if bid is not None and bid >= 0.05 and (p_entry - p_now) >= STOP_PROB_DROP and p_now <= bid - STOP_BID_MARGIN:
                        return (float(bid) - entry_px) / entry_px
                continue
            if mode == "maker" and order is not None and ts > order[3] + 1e-6:
                side, lim, p_entry, _placed = order
                bid = s["yes_bid"] if side == "Yes" else s["no_bid"]
                ask = s["yes_ask"] if side == "Yes" else s["no_ask"]
                p_now = p_yes if side == "Yes" else (1.0 - p_yes)
                if (ask is not None and ask <= lim + 1e-9) or (bid is not None and bid < lim - 1e-9):
                    pos = (side, lim, p_now)
                    continue
                if p_now < lim + MAKER_CANCEL_MARGIN - 1e-9:
                    order = None
            if order is None:
                best = None
                for side, p_s, bid, ask in (
                    ("Yes", p_yes, s["yes_bid"], s["yes_ask"]),
                    ("No", 1.0 - p_yes, s["no_bid"], s["no_ask"]),
                ):
                    if ask is None or bid is None or not (PX_MIN <= ask <= PX_MAX):
                        continue
                    if mode == "taker":
                        if p_s - ask >= margin:
                            if best is None or (p_s - ask) > best[0]:
                                best = (p_s - ask, side, float(ask), p_s)
                    else:
                        lim = _cents(min(float(bid), p_s - margin))
                        if PX_MIN <= lim <= PX_MAX and (p_s - lim) >= margin - 1e-9:
                            if best is None or (p_s - lim) > best[0]:
                                best = (p_s - lim, side, lim, p_s)
                if best is not None:
                    if mode == "taker":
                        pos = (best[1], best[2], best[3])
                    else:
                        order = (best[1], best[2], best[3], ts)
        if pos is None:
            return None
        side, entry_px, _ = pos
        won = (m["outcome"] == side)
        return (1.0 / entry_px - 1.0) if won else -1.0

    rules = (
        ("weather_maker (запас 6¢, консерв.)", "maker", 0.06, False),
        ("weather_maker (запас 8¢, консерв.)", "maker", 0.08, False),
        ("weather_maker (8¢ + стоп модели)", "maker", 0.08, True),
        ("weather_taker (ask edge >= 10¢)", "taker", 0.10, True),
    )

    out_strats = []
    for name, mode, margin, use_stop in rules:
        tr_by: dict[str, list[float]] = {}
        te_by: dict[str, list[float]] = {}
        for m in mkts:
            ret = sim_rule(m, snaps_by_cid.get(m["condition_id"], []), mode, margin, use_stop)
            if ret is None:
                continue
            ek = m["event_key"]
            if ek in train_keys:
                tr_by.setdefault(ek, []).append(ret)
            elif ek in test_keys:
                te_by.setdefault(ek, []).append(ret)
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
            "bank100All": round(START_CASH + sum(2.0 * r for r in all_ev_rets), 2),
            "bank100Test": round(START_CASH + sum(2.0 * r for r in te_ev_rets), 2),
            "confirmed": bool(tr_ok and te_ok),
            "status": "ПОДТВЕРЖДЕНА" if (tr_ok and te_ok) else "ЭКСПЕРИМЕНТАЛЬНАЯ",
        })
    return {
        "resolvedEvents": total_events,
        "trainEvents": len(train_keys),
        "testEvents": len(test_keys),
        "minConfirm": MIN_CONFIRM,
        "ready": True,
        "strategies": out_strats,
    }


def dashboard_summary(path: Path | None = None) -> dict:
    target = path or db_path()
    now = time.time()
    if not target.exists():
        now_iso = _now_iso()
        return {
            "online": False, "lastTs": None, "ageSec": None,
            "totalEvents": 0, "totalBuckets": 0, "resolvedEvents": 0, "totalSnapshots": 0,
            "liveEdges": [], "byCity": [], "orders": [],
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
        tot_sn = int(conn.execute("select count(*) from snapshots").fetchone()[0])
        last_ts = conn.execute("select max(ts) from snapshots").fetchone()[0]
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
            pnl = val - float(r["stake"])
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

        # Топ живых перекосов по активным торгуемым вёдрам (исключая решённые 0.001 / 0.999)
        latest_rows = conn.execute(
            """select m.city, m.target_date, m.unit, m.bucket_label, m.liq,
                      s.ts, s.p_ens_yes, s.ens_mean, s.ens_std, s.ens_n, s.metar_max,
                      s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
               from snapshots s
               join (select condition_id, max(id) as max_id from snapshots group by condition_id) last on last.max_id = s.id
               join markets m on m.condition_id = s.condition_id
               where m.outcome is null and s.ts >= ?
                 and ((s.yes_ask between 0.08 and 0.92) or (s.no_ask between 0.08 and 0.92))
               order by max(ifnull(s.edge_yes, -9), ifnull(s.edge_no, -9)) desc
               limit 50""",
            (now - 1800,),
        ).fetchall()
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
            "liveEdges": live_edges,
            "byCity": by_city,
            "orders": orders,
            "backtest": compute_backtest_data(conn),
            "paper": {
                "start": START_CASH,
                "cash": round(cash, 2),
                "equity": round(equity, 2),
                "stake": _cents(max(MIN_STAKE, equity * STAKE_PCT)),
                "closedPnl": round(closed_pnl, 2),
                "openPnl": round(open_pnl, 2),
                "wins": wins,
                "losses": losses,
                "stops": stops,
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

    p_hit = ensemble_bucket_prob([18.0] * 100, 17.5, 18.5, "C", 0.5)
    assert 0.35 < p_hit < 0.70
    p_broken = ensemble_bucket_prob([16.0] * 100, None, 17.5, "C", 0.2, metar_max=20.0)
    assert p_broken < 0.01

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
    # Консервативное исполнение на следующем тике при ask <= limit (0.54)
    sample2 = {**sample, "yes_bid": 0.52, "yes_ask": 0.54}
    r2 = store.process_cycle([sample2], t0 + 300)
    assert r2["filled"] == 1
    # Стоп по смене прогона модели: P_ens рухнул с 0.65 до 0.30, bid = 0.40 -> продажа в bid
    sample3 = {**sample, "p_ens_yes": 0.30, "yes_bid": 0.40, "yes_ask": 0.42}
    r3 = store.process_cycle([sample3], t0 + 600)
    assert r3["stopped"] == 1
    summary = dashboard_summary(store.path)
    assert summary["paper"]["stops"] == 1 and len(summary["paper"]["open"]) == 0
    json.dumps(summary, allow_nan=False)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Бумажный погодный ансамбль Open-Meteo + METAR")
    parser.add_argument("cmd", nargs="?", default="status", choices=("collect", "once", "status", "backtest"))
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()

    if args.self_check:
        _self_check()
        print("weather_engine ok")
        return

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

    log.info("старт погодного сборщика Open-Meteo + METAR (paper $100, база %s)", store.path)
    last_resolve = 0.0
    while True:
        t0 = time.time()
        do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
        try:
            res = run_once(store, http, do_resolve=do_res)
            if do_res:
                last_resolve = t0
            log.info("цикл weather: events=%d buckets=%d placed=%d filled=%d stopped=%d resolved=%d",
                     res["events"], res["buckets"], res["placed"], res["filled"], res["stopped"], res["resolved"])
        except Exception:
            log.warning("ошибка цикла weather_engine", exc_info=True)
        time.sleep(max(15.0, POLL_INTERVAL - (time.time() - t0)))


if __name__ == "__main__":
    main()
