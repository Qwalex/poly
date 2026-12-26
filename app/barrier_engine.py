"""Бумажный движок и бэктестер крипто-барьерных опционов (Deribit IV One-Touch <-> Polymarket).

Отдельный независимый модуль ($75 минимальный бумажный счёт, база barrier.sqlite).
Не трогает momoney.sqlite, copytrade.sqlite, pinnacle_clv.sqlite, weather.sqlite. Живые ордера НЕ отправляет.
Торгует ТОЛЬКО дневные, недельные и месячные касания BTC/ETH (никаких 5m/15m HFT!).

Режимы запуска:
  python app/barrier_engine.py collect       # фоновый сбор и бумажная торговля каждые 3 мин
  python app/barrier_engine.py collect-no40  # контроль: только No, вход от 0.40
  python app/barrier_engine.py collect-dip40 # контроль: только dip-No, вход от 0.40
  python app/barrier_engine.py once          # один цикл + сводка
  python app/barrier_engine.py status        # состояние базы и живые перекосы
  python app/barrier_engine.py backtest      # проверка 2/3 -> 1/3 (единица = актив-экспирация-направление)
  python app/barrier_engine.py --self-check  # юнит-тесты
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
from datetime import datetime, timezone
from pathlib import Path

import httpx

try:
    from app.perf_metrics import compute_perf
    from app.poly_fees import FEE_RATE_CRYPTO, calc_taker_fee, taker_buy_net_return
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_CRYPTO, calc_taker_fee, taker_buy_net_return

log = logging.getLogger("barrier_engine")

_SUMMARY_LOCK = threading.Lock()
_SUMMARY_CACHE: dict[str, tuple[float, dict]] = {}
SUMMARY_CACHE_TTL = 15.0
_BT_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}
BT_CACHE_TTL = 300.0

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
DERIBIT_URL = "https://www.deribit.com/api/v2/public/get_book_summary_by_currency"

START_CASH = 75.0
MIN_STAKE = 1.0
MIN_SHARES = 5.0
STAKE_PCT = 0.02
MIN_LIQ = 2000.0
PX_MIN = 0.12
PX_MAX = 0.82
NO40_PX_MIN = 0.40
DIP40_PX_MIN = 0.40
MAKER_MARGIN = 0.05
MAKER_CANCEL_MARGIN = 0.02
TAKER_EDGE = 0.08
MAX_EDGE_SANITY = 0.30
MAX_DIR_EXPOSURE_PCT = 0.12   # макс. 12% equity в одном направлении (bull/bear) на BTC или ETH
MAX_TOTAL_EXPOSURE_PCT = 0.50
TRADE_HORIZONS = ("7d", "1m") # 1d собирается в snapshots, но не торгуется (слишком высокий VRP и OTM шум)
IV_VRP_MULT = 0.85            # поправка Deribit ATM IV на Variance Risk Premium и дискретность свечей
IV_JUMP_MULT = IV_VRP_MULT
POLL_INTERVAL = 180.0
RESOLVE_INTERVAL = 900.0
MIN_CONFIRM = 30

DERIBIT_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}


def db_path() -> Path:
    raw = (os.environ.get("BARRIER_DB") or "").strip()
    if raw:
        return Path(raw)
    volume = Path("/app/data")
    if volume.is_dir():
        return volume / "barrier.sqlite"
    return Path(__file__).resolve().parent.parent / "data" / "barrier.sqlite"


def db_path_no40() -> Path:
    """Бумажная книга: только No, вход от 0.40."""
    raw = (os.environ.get("BARRIER_NO40_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "barrier_no40.sqlite"


def db_path_dip40() -> Path:
    """Бумажная книга: только dip-No, вход от 0.40."""
    raw = (os.environ.get("BARRIER_DIP40_DB") or "").strip()
    if raw:
        return Path(raw)
    return db_path().parent / "barrier_dip40.sqlite"


CONTROL_BOOKS: dict[str, dict] = {
    "barrier_no40.sqlite": {
        "px_min": NO40_PX_MIN,
        "allowed_sides": ("No",),
        "allowed_directions": ("reach", "dip"),
        "maker_fill": "ask",
    },
    "barrier_dip40.sqlite": {
        "px_min": DIP40_PX_MIN,
        "allowed_sides": ("No",),
        "allowed_directions": ("dip",),
        "maker_fill": "ask",
    },
}


def _hours_left(snap: dict, now: float) -> float:
    raw = snap.get("hours_left")
    if raw is not None:
        try:
            return float(raw)
        except (TypeError, ValueError):
            pass
    exp = snap.get("expiry_ts")
    if exp is None:
        return 0.0
    return (float(exp) - now) / 3600.0


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


def _maker_stake(equity: float, cash: float, px_val: float) -> float | None:
    """Размер мейкер-лимитки: ~2% equity, но не меньше 1$ и не меньше MIN_SHARES=5 шаров (минимум Polymarket CLOB)."""
    min_for_shares = math.ceil(MIN_SHARES * px_val * 100.0 - 1e-9) / 100.0
    need = max(MIN_STAKE, _cents(equity * STAKE_PCT), min_for_shares)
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


def _parse_iso(val: str | None) -> int | None:
    if not val:
        return None
    try:
        return int(datetime.fromisoformat(str(val).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def one_touch_prob(spot: float, strike: float, t_years: float, sigma: float, direction: str) -> float | None:
    """Аналитическая вероятность одностороннего касания барьера (GBM reflection principle, risk-neutral drift = 0)."""
    if spot <= 0 or strike <= 0 or t_years <= 1e-7 or sigma <= 0.01:
        return None
    sig = sigma * IV_JUMP_MULT
    s_root = sig * math.sqrt(t_years)
    if direction == "reach":
        if spot >= strike:
            return 0.999
        h = math.log(strike / spot)
        d1 = (-h - 0.5 * sig * sig * t_years) / s_root
        d2 = (-h + 0.5 * sig * sig * t_years) / s_root
        p = _norm_cdf(d1) + (spot / strike) * _norm_cdf(d2)
    elif direction == "dip":
        if spot <= strike:
            return 0.999
        h = math.log(spot / strike)
        d1 = (-h + 0.5 * sig * sig * t_years) / s_root
        d2 = (-h - 0.5 * sig * sig * t_years) / s_root
        # exp(+h) * N(d2) может переполняться при огромном h, считаем безопасно через log/exp
        term2 = math.exp(min(50.0, h)) * _norm_cdf(d2) if d2 > -35 else 0.0
        p = _norm_cdf(d1) + term2
    else:
        return None
    return max(0.001, min(0.999, p))


def parse_deribit_instrument(name: str) -> tuple[str, int, float] | None:
    """BTC-25DEC26-50000-C -> ('BTC', expiry_ts_utc_0800, 50000.0)."""
    m = re.match(r"^(BTC|ETH)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-[CP]$", name or "")
    if not m:
        return None
    asset = m.group(1)
    day = int(m.group(2))
    mon = DERIBIT_MONTHS.get(m.group(3))
    yr = 2000 + int(m.group(4))
    strike = float(m.group(5))
    if not mon:
        return None
    try:
        exp = int(datetime(yr, mon, day, 8, 0, tzinfo=timezone.utc).timestamp())
    except ValueError:
        return None
    return asset, exp, strike


def fetch_deribit_surface(http: httpx.Client) -> dict[str, dict]:
    """Загружает спот и поверхность IV по всем активным опционам BTC и ETH с Deribit."""
    out: dict[str, dict] = {}
    for asset in ("BTC", "ETH"):
        try:
            r = http.get(DERIBIT_URL, params={"currency": asset, "kind": "option"}, timeout=20.0)
            if r.status_code != 200:
                continue
            rows = r.json().get("result") or []
        except Exception as exc:
            log.warning("deribit %s error: %s", asset, exc)
            continue

        spots = []
        by_exp: dict[int, list[tuple[float, float]]] = {}
        for row in rows:
            iv = _finite(row.get("mark_iv"))
            up = _finite(row.get("underlying_price"))
            if up and up > 0:
                spots.append(up)
            if iv is None or iv <= 5.0 or iv > 300.0:
                continue
            parsed = parse_deribit_instrument(str(row.get("instrument_name") or ""))
            if parsed is None:
                continue
            _a, exp_ts, strike = parsed
            by_exp.setdefault(exp_ts, []).append((strike, iv / 100.0))
        if spots and by_exp:
            spots.sort()
            spot = spots[len(spots) // 2]
            out[asset] = {"spot": spot, "by_exp": by_exp}
    return out


def interpolate_iv(surface: dict, target_exp_ts: int, strike: float, now: float) -> float | None:
    """Интерполирует implied volatility (годовую долю) по сроку T и страйку K в координатах total variance."""
    by_exp: dict[int, list[tuple[float, float]]] = surface.get("by_exp") or {}
    spot = float(surface.get("spot") or 0)
    if not by_exp or spot <= 0 or strike <= 0:
        return None

    def iv_at_exp(exp_ts: int) -> float | None:
        pts = by_exp.get(exp_ts) or []
        if not pts:
            return None
        # Взвешиваем ближайшие страйки по расстоянию в log-moneyness
        scored = sorted(((abs(math.log(k / strike)), iv) for k, iv in pts if k > 0), key=lambda x: x[0])[:6]
        if not scored:
            return None
        if scored[0][0] < 1e-6:
            return scored[0][1]
        num = sum(iv / (d + 0.015) for d, iv in scored)
        den = sum(1.0 / (d + 0.015) for d, _ in scored)
        return num / den if den > 0 else scored[0][1]

    future_exps = sorted(e for e in by_exp if e > now + 1800)
    if not future_exps:
        return None
    if target_exp_ts <= future_exps[0]:
        return iv_at_exp(future_exps[0])
    if target_exp_ts >= future_exps[-1]:
        return iv_at_exp(future_exps[-1])

    lo_exp = max(e for e in future_exps if e <= target_exp_ts)
    hi_exp = min(e for e in future_exps if e >= target_exp_ts)
    if lo_exp == hi_exp:
        return iv_at_exp(lo_exp)
    iv_lo = iv_at_exp(lo_exp)
    iv_hi = iv_at_exp(hi_exp)
    if iv_lo is None or iv_hi is None:
        return iv_lo or iv_hi

    t_lo = max(1e-5, (lo_exp - now) / (365.0 * 86400.0))
    t_hi = max(t_lo + 1e-5, (hi_exp - now) / (365.0 * 86400.0))
    t_tgt = max(t_lo, min(t_hi, (target_exp_ts - now) / (365.0 * 86400.0)))
    w = (t_tgt - t_lo) / (t_hi - t_lo)
    var_tgt = (1.0 - w) * (iv_lo * iv_lo * t_lo) + w * (iv_hi * iv_hi * t_hi)
    return math.sqrt(max(1e-6, var_tgt / t_tgt))


def parse_barrier_market(ev: dict, m: dict, now: float) -> dict | None:
    """Разбирает рынок Polymarket вида 'Will Bitcoin reach $54,000...' / 'Will Ethereum dip to $1,500...'."""
    if m.get("closed") or not m.get("active"):
        return None
    slug = str(m.get("slug") or ev.get("slug") or "").lower()
    if any(tag in slug for tag in ("updown-5m", "updown-15m", "updown-1h", "updown-4h", "up-or-down")):
        return None
    q = str(m.get("question") or "").strip()
    if re.search(r"up or down|all time high|above .* on .* at ", q, re.I):
        return None

    # "Will Bitcoin reach $54,000 December 7-13?" или "Will Ethereum dip to $1,500 by December 31, 2026?"
    mt = re.search(
        r"Will\s+(Bitcoin|Ethereum)\s+(reach|hit|dip to|drop to|fall to)\s+\$([0-9,]+(?:\.[0-9]+)?)",
        q,
        re.I,
    )
    if not mt:
        return None
    asset = "BTC" if mt.group(1).lower() == "bitcoin" else "ETH"
    verb = mt.group(2).lower()
    direction = "reach" if verb in ("reach", "hit") else "dip"
    strike = float(mt.group(3).replace(",", ""))

    end_ts = _parse_iso(m.get("endDate") or ev.get("endDate"))
    if end_ts is None:
        return None
    hours_left = (end_ts - now) / 3600.0
    if hours_left < 2.0 or hours_left > 45.0 * 24.0:
        return None

    horizon = "1d" if hours_left <= 36.0 else ("7d" if hours_left <= 9.0 * 24.0 else "1m")
    expiry_date = datetime.fromtimestamp(end_ts, tz=timezone.utc).strftime("%Y-%m-%d")

    outs = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else (m.get("outcomes") or [])
    tids = json.loads(m["clobTokenIds"]) if isinstance(m.get("clobTokenIds"), str) else (m.get("clobTokenIds") or [])
    if len(outs) != 2 or len(tids) != 2:
        return None
    yes_idx = 0 if outs[0].lower() == "yes" else (1 if outs[1].lower() == "yes" else None)
    if yes_idx is None:
        return None

    return {
        "condition_id": str(m.get("conditionId") or "").strip(),
        "asset": asset,
        "direction": direction,
        "strike": strike,
        "horizon": horizon,
        "expiry_ts": end_ts,
        "expiry_date": expiry_date,
        "hours_left": hours_left,
        "title": q,
        "yes_token": tids[yes_idx],
        "no_token": tids[1 - yes_idx],
        "liq": float(m.get("liquidityNum") or 0),
    }


def fetch_barrier_markets(http: httpx.Client, now: float) -> list[dict]:
    seen = set()
    out: list[dict] = []
    for tag in ("crypto", "bitcoin", "ethereum"):
        try:
            r = http.get(
                f"{GAMMA_BASE}/events",
                params={"active": "true", "closed": "false", "tag_slug": tag, "limit": 80, "order": "volume24hr", "ascending": "false"},
                timeout=15.0,
            )
            if r.status_code != 200:
                continue
            evs = r.json()
        except Exception:
            continue
        for ev in evs:
            for m in ev.get("markets") or []:
                parsed = parse_barrier_market(ev, m, now)
                if parsed is None or not parsed["condition_id"] or parsed["condition_id"] in seen:
                    continue
                seen.add(parsed["condition_id"])
                out.append(parsed)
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
            r = http.post(f"{CLOB_BASE}/prices", json=body, timeout=12.0)
            if r.status_code != 200:
                continue
            for tok, sides in r.json().items():
                quotes[tok] = {"bid": _finite(sides.get("BUY")), "ask": _finite(sides.get("SELL"))}
        except Exception:
            continue
    return quotes


def directional_view(direction: str, side: str) -> str:
    """Определяет направленную дельту по споту: bull (рост выгоден) или bear (падение выгодно)."""
    if (direction == "reach" and side == "Yes") or (direction == "dip" and side == "No"):
        return "bull"
    return "bear"


class BarrierStore:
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
                  asset text not null,
                  direction text not null,
                  strike real not null,
                  horizon text not null,
                  expiry_ts integer not null,
                  expiry_date text not null,
                  title text not null,
                  yes_token text not null,
                  no_token text not null,
                  liq real not null default 0,
                  outcome text,
                  resolved_at text,
                  created_at text not null
                );
                create index if not exists bm_exp_idx on markets(outcome, expiry_ts);

                create table if not exists snapshots (
                  id integer primary key autoincrement,
                  condition_id text not null,
                  ts real not null,
                  spot real not null,
                  iv real not null,
                  p_fair_yes real not null,
                  yes_bid real,
                  yes_ask real,
                  no_bid real,
                  no_ask real,
                  edge_yes real,
                  edge_no real
                );
                create index if not exists bs_cid_ts_idx on snapshots(condition_id, ts);

                create table if not exists paper_account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
                );

                create table if not exists paper_orders (
                  condition_id text primary key,
                  asset text not null,
                  horizon text not null,
                  dir_view text not null,
                  title text not null,
                  side text not null,
                  limit_px real not null,
                  p_fair_placed real not null,
                  stake real not null,
                  placed_at real not null,
                  status text not null default 'open',
                  updated_at text not null
                );

                create table if not exists paper_bets (
                  condition_id text primary key,
                  asset text not null,
                  horizon text not null,
                  expiry_date text not null,
                  dir_view text not null,
                  title text not null,
                  side text not null,
                  trigger text not null,
                  entry_px real not null,
                  p_fair_entry real not null,
                  iv_entry real not null,
                  spot_entry real not null,
                  stake real not null,
                  shares real not null,
                  fee real not null default 0,
                  mark real,
                  opened_at text not null,
                  status text not null default 'open',
                  closed_at text,
                  close_px real,
                  close_reason text not null default '',
                  pnl real
                );
                create index if not exists bb_status_idx on paper_bets(status, closed_at);

                create table if not exists equity_snapshots (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null
                );
                """
            )
            cols = {r[1] for r in conn.execute("pragma table_info(paper_bets)")}
            if "fee" not in cols:
                conn.execute("alter table paper_bets add column fee real not null default 0")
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

    def process_cycle(
        self,
        rows: list[dict],
        now: float,
        *,
        px_min: float | None = None,
        allowed_sides: tuple[str, ...] | list[str] | None = None,
        allowed_directions: tuple[str, ...] | list[str] | None = None,
        maker_fill: str = "bid",
    ) -> dict:
        if not rows:
            return {"saved": 0, "filled": 0, "placed": 0}
        now_iso = _now_iso()
        filled = placed = 0
        px_floor = PX_MIN if px_min is None else float(px_min)
        sides = tuple(allowed_sides) if allowed_sides else ("Yes", "No")
        directions = tuple(allowed_directions) if allowed_directions else ("reach", "dip")
        honest_maker = str(maker_fill or "bid").lower() == "ask"

        with self._connect() as conn:
            by_cid: dict[str, dict] = {}
            for r in rows:
                r["hours_left"] = _hours_left(r, now)
                cid = r["condition_id"]
                by_cid[cid] = r
                conn.execute(
                    """insert into markets (
                         condition_id, asset, direction, strike, horizon, expiry_ts, expiry_date,
                         title, yes_token, no_token, liq, created_at
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       on conflict(condition_id) do update set liq = excluded.liq""",
                    (
                        cid, r["asset"], r["direction"], r["strike"], r["horizon"],
                        r["expiry_ts"], r["expiry_date"], r["title"], r["yes_token"], r["no_token"], r["liq"], now_iso,
                    ),
                )
                conn.execute(
                    """insert into snapshots (
                         condition_id, ts, spot, iv, p_fair_yes,
                         yes_bid, yes_ask, no_bid, no_ask, edge_yes, edge_no
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        cid, now, r["spot"], r["iv"], r["p_fair_yes"],
                        r["yes_bid"], r["yes_ask"], r["no_bid"], r["no_ask"], r["edge_yes"], r["edge_no"],
                    ),
                )

            # 1. Переоценка открытых позиций
            for bet in conn.execute("select condition_id, side from paper_bets where status = 'open'").fetchall():
                snap = by_cid.get(bet["condition_id"])
                if snap is None:
                    continue
                b = snap["yes_bid"] if bet["side"] == "Yes" else snap["no_bid"]
                a = snap["yes_ask"] if bet["side"] == "Yes" else snap["no_ask"]
                mk = (b + a) / 2.0 if (b is not None and a is not None) else (b or a)
                if mk is not None and 0 < mk < 1:
                    conn.execute("update paper_bets set mark = ? where condition_id = ?", (mk, bet["condition_id"]))

            # 2. Консервативное исполнение виртуальных мейкер-лимиток (ask <= L или bid < L)
            existing_bet_cids = {r[0] for r in conn.execute("select condition_id from paper_bets")}
            for ord_row in conn.execute("select * from paper_orders where status = 'open'").fetchall():
                cid = ord_row["condition_id"]
                snap = by_cid.get(cid)
                if snap is None or cid in existing_bet_cids or snap["horizon"] not in TRADE_HORIZONS or snap["hours_left"] < 2.0:
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))
                    continue
                side = ord_row["side"]
                p_side = snap["p_fair_yes"] if side == "Yes" else (1.0 - snap["p_fair_yes"])
                bid = snap["yes_bid"] if side == "Yes" else snap["no_bid"]
                ask = snap["yes_ask"] if side == "Yes" else snap["no_ask"]
                lim = float(ord_row["limit_px"])
                maker_hit = ask is not None and ask <= lim + 1e-9
                if not honest_maker:
                    maker_hit = maker_hit or (bid is not None and bid < lim - 1e-9)
                if now > float(ord_row["placed_at"]) + 1e-6 and maker_hit:
                    cash, _eq = self._balances(conn)
                    stake = min(float(ord_row["stake"]), _cents(cash))
                    shares = stake / lim
                    if stake + 1e-9 >= MIN_STAKE and shares + 1e-6 >= MIN_SHARES:
                        conn.execute("update paper_account set cash = cash - ? where id = 1", (stake,))
                        conn.execute(
                            """insert into paper_bets (
                                 condition_id, asset, horizon, expiry_date, dir_view, title,
                                 side, trigger, entry_px, p_fair_entry, iv_entry, spot_entry,
                                 stake, shares, mark, opened_at, status
                               ) values (?, ?, ?, ?, ?, ?, ?, 'maker_5c', ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                            (
                                cid, snap["asset"], snap["horizon"], snap["expiry_date"], ord_row["dir_view"],
                                snap["title"], side, lim, round(p_side, 4), snap["iv"], snap["spot"],
                                stake, shares, lim, now_iso,
                            ),
                        )
                        conn.execute("update paper_orders set status = 'filled', updated_at = ? where condition_id = ?", (now_iso, cid))
                        existing_bet_cids.add(cid)
                        filled += 1
                        continue
                # Снимаем лимитку при смещении спота/IV (запас упал ниже 2¢)
                if p_side < lim + MAKER_CANCEL_MARGIN - 1e-9:
                    conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ?", (now_iso, cid))

            # 3. Новые входы с жёстким лимитом направленной дельты (12% на (asset, bull/bear))
            dir_stake: dict[tuple[str, str], float] = {}
            total_open = 0.0
            for r in conn.execute("select asset, dir_view, stake from paper_bets where status = 'open'"):
                k = (r["asset"], r["dir_view"])
                dir_stake[k] = dir_stake.get(k, 0.0) + float(r["stake"])
                total_open += float(r["stake"])
            open_order_cids = {r[0] for r in conn.execute("select condition_id from paper_orders where status = 'open'")}
            for r in conn.execute("select asset, dir_view, stake from paper_orders where status = 'open'"):
                k = (r["asset"], r["dir_view"])
                dir_stake[k] = dir_stake.get(k, 0.0) + float(r["stake"])
                total_open += float(r["stake"])

            candidates = sorted(
                rows,
                key=lambda x: max(x["edge_yes"] if x["edge_yes"] is not None else -9, x["edge_no"] if x["edge_no"] is not None else -9),
                reverse=True,
            )
            for snap in candidates:
                cid = snap["condition_id"]
                if (
                    cid in existing_bet_cids
                    or cid in open_order_cids
                    or snap["horizon"] not in TRADE_HORIZONS
                    or snap["liq"] < MIN_LIQ
                    or snap["hours_left"] < 2.0
                    or snap.get("direction") not in directions
                ):
                    continue
                cash, equity = self._balances(conn)
                if cash + 1e-9 < MIN_STAKE or total_open >= equity * MAX_TOTAL_EXPOSURE_PCT:
                    break

                best = None
                for side, p_side, bid, ask in (
                    ("Yes", snap["p_fair_yes"], snap["yes_bid"], snap["yes_ask"]),
                    ("No", 1.0 - snap["p_fair_yes"], snap["no_bid"], snap["no_ask"]),
                ):
                    if side not in sides:
                        continue
                    if ask is None or bid is None or not (px_floor <= ask <= PX_MAX):
                        continue
                    dv = directional_view(snap["direction"], side)
                    if dir_stake.get((snap["asset"], dv), 0.0) >= equity * MAX_DIR_EXPOSURE_PCT:
                        continue
                    ask_edge = p_side - ask
                    if ask_edge > MAX_EDGE_SANITY:
                        continue
                    if ask_edge >= TAKER_EDGE:
                        cand = (ask_edge, "taker", side, dv, p_side, ask)
                        if best is None or cand[0] > best[0]:
                            best = cand
                    else:
                        lim = _cents(min(bid, p_side - MAKER_MARGIN))
                        if px_floor <= lim <= PX_MAX and (p_side - lim) >= MAKER_MARGIN - 1e-9 and 0.02 <= ask_edge <= MAX_EDGE_SANITY:
                            cand = (p_side - lim, "maker", side, dv, p_side, lim)
                            if best is None or cand[0] > best[0]:
                                best = cand

                if best is None:
                    continue
                _sc, kind, side, dv, p_side, px_val = best
                if kind == "taker":
                    stake = _cents(min(max(MIN_STAKE, equity * STAKE_PCT), cash))
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                else:
                    stake = _maker_stake(equity, cash, px_val)
                    if stake is None:
                        continue

                if kind == "taker":
                    fee = calc_taker_fee(stake, px_val, FEE_RATE_CRYPTO)
                    if stake + fee > cash + 1e-9:
                        denom = 1.0 + FEE_RATE_CRYPTO * (1.0 - px_val)
                        stake = _cents(cash / denom) if denom > 0 else _cents(cash)
                        if stake + 1e-9 < MIN_STAKE:
                            continue
                        fee = calc_taker_fee(stake, px_val, FEE_RATE_CRYPTO)
                    shares = stake / px_val
                    conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
                    conn.execute(
                        """insert into paper_bets (
                             condition_id, asset, horizon, expiry_date, dir_view, title,
                             side, trigger, entry_px, p_fair_entry, iv_entry, spot_entry,
                             stake, shares, fee, mark, opened_at, status
                           ) values (?, ?, ?, ?, ?, ?, ?, 'taker_8c', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                        (
                            cid, snap["asset"], snap["horizon"], snap["expiry_date"], dv, snap["title"],
                            side, px_val, round(p_side, 4), snap["iv"], snap["spot"],
                            stake, shares, fee, px_val, now_iso,
                        ),
                    )
                    existing_bet_cids.add(cid)
                    filled += 1
                else:
                    conn.execute(
                        """insert into paper_orders (
                             condition_id, asset, horizon, dir_view, title, side,
                             limit_px, p_fair_placed, stake, placed_at, status, updated_at
                           ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)
                           on conflict(condition_id) do update set
                             side = excluded.side, limit_px = excluded.limit_px,
                             p_fair_placed = excluded.p_fair_placed, stake = excluded.stake,
                             placed_at = excluded.placed_at, status = 'open', updated_at = excluded.updated_at""",
                        (cid, snap["asset"], snap["horizon"], dv, snap["title"], side, px_val, round(p_side, 4), stake, now, now_iso),
                    )
                    open_order_cids.add(cid)
                    placed += 1

                dir_stake[(snap["asset"], dv)] = dir_stake.get((snap["asset"], dv), 0.0) + stake
                total_open += stake

            self._record_equity(conn)
        return {"saved": len(rows), "filled": filled, "placed": placed}

    def pending_resolve(self, now: float) -> list[dict]:
        with self._connect(readonly=True) as conn:
            # Барьер может коснуться и ДО expiry_ts, поэтому проверяем как истёкшие, так и открытые ставки
            rows = conn.execute(
                """select m.condition_id, m.yes_token, m.no_token, m.expiry_ts
                   from markets m
                   left join paper_bets b on b.condition_id = m.condition_id and b.status = 'open'
                   where m.outcome is null and (m.expiry_ts <= ? or b.condition_id is not null)
                   order by m.expiry_ts asc limit 80""",
                (int(now) + 300,),
            ).fetchall()
        return [dict(r) for r in rows]

    def set_outcome(self, condition_id: str, outcome: str) -> None:
        now_iso = _now_iso()
        with self._connect() as conn:
            conn.execute("update markets set outcome = ?, resolved_at = ? where condition_id = ?", (outcome, now_iso, condition_id))
            conn.execute("update paper_orders set status = 'canceled', updated_at = ? where condition_id = ? and status = 'open'", (now_iso, condition_id))
            bet = conn.execute("select * from paper_bets where condition_id = ? and status = 'open'", (condition_id,)).fetchone()
            if bet is None:
                return
            bet_fee = float(bet["fee"] if "fee" in bet.keys() and bet["fee"] is not None else 0.0)
            if outcome == "void":
                conn.execute("update paper_account set cash = cash + ? where id = 1", (float(bet["stake"]),))
                conn.execute("update paper_bets set status = 'void', closed_at = ?, close_reason = 'void', pnl = ? where condition_id = ?", (now_iso, -bet_fee, condition_id))
                self._record_equity(conn)
                return
            won = (outcome == bet["side"])
            proceeds = float(bet["shares"]) if won else 0.0
            pnl = proceeds - float(bet["stake"]) - bet_fee
            conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update paper_bets
                   set status = 'closed', closed_at = ?, close_px = ?, mark = ?, close_reason = ?, pnl = ?
                   where condition_id = ?""",
                (now_iso, 1.0 if won else 0.0, 1.0 if won else 0.0, "resolved_win" if won else "resolved_loss", pnl, condition_id),
            )
            self._record_equity(conn)


def resolve_finished(http: httpx.Client, store: BarrierStore, now: float) -> int:
    resolved = 0
    for row in store.pending_resolve(now):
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


def run_once(store: BarrierStore, http: httpx.Client, do_resolve: bool = True) -> dict:
    now = time.time()
    surfaces = fetch_deribit_surface(http)
    mkts = fetch_barrier_markets(http, now)
    tokens = [tok for m in mkts for tok in (m["yes_token"], m["no_token"])]
    quotes = fetch_clob_quotes(http, tokens)

    rows: list[dict] = []
    for m in mkts:
        surf = surfaces.get(m["asset"])
        if not surf:
            continue
        spot = surf["spot"]
        t_years = max(1e-5, (m["expiry_ts"] - now) / (365.0 * 86400.0))
        # Для GBM One-Touch Barrier берём ATM IV (strike = spot), чтобы не ловить OTM Put/Call skew Deribit (100-150%)
        iv = interpolate_iv(surf, m["expiry_ts"], spot, now)
        if iv is None:
            continue
        p_yes = one_touch_prob(spot, m["strike"], t_years, iv, m["direction"])
        if p_yes is None:
            continue
        qy = quotes.get(m["yes_token"]) or {}
        qn = quotes.get(m["no_token"]) or {}
        if qy.get("ask") is None and qn.get("ask") is None:
            continue
        edge_yes = (p_yes - qy["ask"]) if qy.get("ask") is not None else None
        edge_no = ((1.0 - p_yes) - qn["ask"]) if qn.get("ask") is not None else None
        rows.append({
            **m,
            "spot": round(spot, 2),
            "iv": round(iv, 4),
            "p_fair_yes": round(p_yes, 4),
            "yes_bid": qy.get("bid"),
            "yes_ask": qy.get("ask"),
            "no_bid": qn.get("bid"),
            "no_ask": qn.get("ask"),
            "edge_yes": round(edge_yes, 4) if edge_yes is not None else None,
            "edge_no": round(edge_no, 4) if edge_no is not None else None,
        })

    stats = store.process_cycle(rows, now)
    resolved = resolve_finished(http, store, now) if do_resolve else 0
    return {"markets": len(mkts), "priced": len(rows), "resolved": resolved, "spots": {k: round(v["spot"], 1) for k, v in surfaces.items()}, **stats}


def _agg_group_returns(by_group: dict[str, list[float]]) -> dict:
    rets = [sum(v) / len(v) for v in by_group.values() if v]
    n = len(rets)
    if n == 0:
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None}
    mean = sum(rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    return {"n": n, "wins": sum(1 for r in rets if r > 0), "roi": mean, "roi_lo": mean - half}


def compute_backtest_data(conn: sqlite3.Connection) -> dict:
    groups = conn.execute(
        """select distinct asset || ':' || expiry_date || ':' || direction as gkey, expiry_date
           from markets where outcome in ('Yes', 'No')
           order by expiry_date asc, gkey asc"""
    ).fetchall()
    tot = len(groups)
    if tot < 6:
        return {"resolvedGroups": tot, "trainGroups": 0, "testGroups": 0, "minConfirm": MIN_CONFIRM, "ready": False, "strategies": []}

    cut = (2 * tot) // 3
    train_g = {r["gkey"] for r in groups[:cut]}
    test_g = {r["gkey"] for r in groups[cut:]}

    mkts = [dict(r) for r in conn.execute("select * from markets where outcome in ('Yes', 'No')").fetchall()]
    cids = [m["condition_id"] for m in mkts]
    snaps_by_cid: dict[str, list[dict]] = {}
    for i in range(0, len(cids), 400):
        part = cids[i : i + 400]
        ph = ",".join("?" for _ in part)
        for s in conn.execute(f"select * from snapshots where condition_id in ({ph}) order by condition_id, ts asc", part):
            snaps_by_cid.setdefault(s["condition_id"], []).append(dict(s))

    def sim(m: dict, snaps: list[dict], mode: str, margin: float) -> float | None:
        order = None
        for s in snaps:
            ts = float(s["ts"])
            p_yes = float(s["p_fair_yes"])
            if mode == "maker" and order is not None and ts > order[2] + 1e-6:
                side, lim, _ = order
                bid = s["yes_bid"] if side == "Yes" else s["no_bid"]
                ask = s["yes_ask"] if side == "Yes" else s["no_ask"]
                p_now = p_yes if side == "Yes" else (1.0 - p_yes)
                if (ask is not None and ask <= lim + 1e-9) or (bid is not None and bid < lim - 1e-9):
                    won = (m["outcome"] == side)
                    return (1.0 / lim - 1.0) if won else -1.0
                if p_now < lim + MAKER_CANCEL_MARGIN - 1e-9:
                    order = None
            if order is None:
                best = None
                for side, p_s, bid, ask in (("Yes", p_yes, s["yes_bid"], s["yes_ask"]), ("No", 1.0 - p_yes, s["no_bid"], s["no_ask"])):
                    if ask is None or bid is None or not (PX_MIN <= ask <= PX_MAX):
                        continue
                    if mode == "taker":
                        if p_s - ask >= margin:
                            if best is None or (p_s - ask) > best[0]:
                                best = (p_s - ask, side, float(ask))
                    else:
                        lim = _cents(min(float(bid), p_s - margin))
                        if PX_MIN <= lim <= PX_MAX and (p_s - lim) >= margin - 1e-9:
                            if best is None or (p_s - lim) > best[0]:
                                best = (p_s - lim, side, lim)
                if best is not None:
                    if mode == "taker":
                        won = (m["outcome"] == best[1])
                        return taker_buy_net_return(won, float(best[2]), FEE_RATE_CRYPTO)
                    order = (best[1], best[2], ts)
        return None

    rules = (
        ("barrier_maker (запас 4¢, консерв.)", "maker", 0.04),
        ("barrier_maker (запас 6¢, консерв.)", "maker", 0.06),
        ("barrier_taker (ask edge >= 6¢)", "taker", 0.06),
        ("barrier_taker (ask edge >= 8¢)", "taker", 0.08),
    )
    out = []
    for name, mode, margin in rules:
        tr_by: dict[str, list[float]] = {}
        te_by: dict[str, list[float]] = {}
        for m in mkts:
            ret = sim(m, snaps_by_cid.get(m["condition_id"], []), mode, margin)
            if ret is None:
                continue
            gk = f"{m['asset']}:{m['expiry_date']}:{m['direction']}"
            if gk in train_g:
                tr_by.setdefault(gk, []).append(ret)
            elif gk in test_g:
                te_by.setdefault(gk, []).append(ret)
        tr = _agg_group_returns(tr_by)
        te = _agg_group_returns(te_by)
        tr_ok = tr["n"] >= MIN_CONFIRM and tr["roi_lo"] is not None and tr["roi_lo"] > 0
        te_ok = te["n"] >= MIN_CONFIRM and te["roi_lo"] is not None and te["roi_lo"] > 0
        all_r = [sum(v) / len(v) for v in list(tr_by.values()) + list(te_by.values())]
        te_r = [sum(v) / len(v) for v in te_by.values()]
        out.append({
            "name": name,
            "train": {"n": tr["n"], "wins": tr["wins"], "roi": _finite(tr["roi"]), "roi_lo": _finite(tr["roi_lo"])},
            "test": {"n": te["n"], "wins": te["wins"], "roi": _finite(te["roi"]), "roi_lo": _finite(te["roi_lo"])},
            "bank100All": round(100.0 + sum(2.0 * r for r in all_r), 2),
            "bank100Test": round(100.0 + sum(2.0 * r for r in te_r), 2),
            "confirmed": bool(tr_ok and te_ok),
            "status": "ПОДТВЕРЖДЕНА" if (tr_ok and te_ok) else "ЭКСПЕРИМЕНТАЛЬНАЯ",
        })
    return {"resolvedGroups": tot, "trainGroups": len(train_g), "testGroups": len(test_g), "minConfirm": MIN_CONFIRM, "ready": True, "strategies": out}


def _cached_backtest(conn: sqlite3.Connection, key: tuple[str, int], now: float) -> dict:
    with _SUMMARY_LOCK:
        hit = _BT_CACHE.get(key)
        if hit is not None and (now - hit[0]) < BT_CACHE_TTL:
            return hit[1]
    res = compute_backtest_data(conn)
    with _SUMMARY_LOCK:
        _BT_CACHE[key] = (now, res)
    return res


def dashboard_summary(path: Path | None = None) -> dict:
    target = path or db_path()
    cache_key = str(target.resolve())
    now = time.time()
    if path is None:
        with _SUMMARY_LOCK:
            cached = _SUMMARY_CACHE.get(cache_key)
            if cached is not None and (now - cached[0]) < SUMMARY_CACHE_TTL:
                return cached[1]
    if not target.exists():
        now_iso = _now_iso()
        return {
            "online": False, "lastTs": None, "ageSec": None,
            "totalMarkets": 0, "resolvedMarkets": 0, "totalSnapshots": 0,
            "spots": {}, "liveEdges": [], "byBucket": [], "orders": [],
            "backtest": {"resolvedGroups": 0, "trainGroups": 0, "testGroups": 0, "minConfirm": MIN_CONFIRM, "ready": False, "strategies": []},
            "paper": {
                "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "stake": 2.0,
                "closedPnl": 0.0, "openPnl": 0.0, "wins": 0, "losses": 0,
                "open": [], "closed": [], "curve": [{"observed_at": now_iso, "equity": START_CASH}],
            },
        }
    conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=5000")
    try:
        tot_m = int(conn.execute("select count(*) from markets").fetchone()[0])
        res_m = int(conn.execute("select count(*) from markets where outcome in ('Yes','No')").fetchone()[0])
        tot_s = int(conn.execute("select count(*) from snapshots").fetchone()[0])
        last_ts = conn.execute("select max(ts) from snapshots").fetchone()[0]
        age_sec = None if last_ts is None else max(0.0, round(now - float(last_ts), 1))

        acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
        cash = float(acc["cash"]) if acc else START_CASH
        open_rows = [dict(r) for r in conn.execute("select * from paper_bets where status = 'open' order by opened_at desc").fetchall()]
        closed_all = [dict(r) for r in conn.execute("select * from paper_bets where status = 'closed' order by closed_at desc").fetchall()]
        orders = [dict(r) for r in conn.execute("select * from paper_orders where status = 'open' order by placed_at desc").fetchall()]
        snaps = conn.execute("select observed_at, equity from equity_snapshots order by id asc").fetchall()

        open_val = open_pnl = 0.0
        bucket_agg: dict[str, dict] = {}
        for r in open_rows:
            mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_px"])
            val = float(r["shares"]) * mk
            fee = float(r.get("fee") or 0.0)
            pnl = val - float(r["stake"]) - fee
            r["value"] = round(val, 2)
            r["pnl"] = round(pnl, 2)
            open_val += val
            open_pnl += pnl
            bk = f"{r['asset']} {r['horizon']} ({r['dir_view']})"
            ag = bucket_agg.setdefault(bk, {"bucket": bk, "openCnt": 0, "closedCnt": 0, "wins": 0, "openPnl": 0.0, "closedPnl": 0.0})
            ag["openCnt"] += 1
            ag["openPnl"] += pnl

        closed_pnl = 0.0
        wins = losses = 0
        for r in closed_all:
            p = float(r["pnl"] or 0.0)
            closed_pnl += p
            if p > 0:
                wins += 1
            else:
                losses += 1
            bk = f"{r['asset']} {r['horizon']} ({r['dir_view']})"
            ag = bucket_agg.setdefault(bk, {"bucket": bk, "openCnt": 0, "closedCnt": 0, "wins": 0, "openPnl": 0.0, "closedPnl": 0.0})
            ag["closedCnt"] += 1
            if p > 0:
                ag["wins"] += 1
            ag["closedPnl"] += p

        by_bucket = sorted(
            [{**v, "openPnl": round(v["openPnl"], 2), "closedPnl": round(v["closedPnl"], 2), "totalPnl": round(v["openPnl"] + v["closedPnl"], 2)} for v in bucket_agg.values()],
            key=lambda x: x["totalPnl"],
            reverse=True,
        )

        equity = cash + open_val
        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": acc["started_at"] if acc else _now_iso(), "equity": START_CASH}]
        curve.append({"observed_at": _now_iso(), "equity": round(equity, 2)})

        cutoff = now - 1800
        latest = conn.execute(
            """select m.asset, m.direction, m.strike, m.horizon, m.expiry_date, m.title, m.liq,
                      s.ts, s.spot, s.iv, s.p_fair_yes, s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
               from snapshots s
               join (select condition_id, max(id) as max_id from snapshots where ts >= ? group by condition_id) last on last.max_id = s.id
               join markets m on m.condition_id = s.condition_id
               where m.outcome is null
                 and ((s.yes_ask between 0.06 and 0.94) or (s.no_ask between 0.06 and 0.94))
               order by max(ifnull(s.edge_yes, -9), ifnull(s.edge_no, -9)) desc
               limit 50""",
            (cutoff,),
        ).fetchall()
        spots: dict[str, float] = {}
        live_edges = []
        for r in latest:
            spots[r["asset"]] = round(float(r["spot"]), 1)
            ey = r["edge_yes"] if r["edge_yes"] is not None else -9.0
            en = r["edge_no"] if r["edge_no"] is not None else -9.0
            side = "Yes" if ey >= en else "No"
            p_side = float(r["p_fair_yes"]) if side == "Yes" else (1.0 - float(r["p_fair_yes"]))
            bid = _finite(r["yes_bid"] if side == "Yes" else r["no_bid"])
            ask = _finite(r["yes_ask"] if side == "Yes" else r["no_ask"])
            edge_ask = _finite(ey if side == "Yes" else en)
            live_edges.append({
                "asset": r["asset"],
                "horizon": r["horizon"],
                "expiryDate": r["expiry_date"],
                "direction": r["direction"],
                "strike": r["strike"],
                "title": r["title"],
                "side": side,
                "dirView": directional_view(r["direction"], side),
                "spot": round(float(r["spot"]), 1),
                "ivPct": round(float(r["iv"]) * 100, 1),
                "pFair": round(p_side, 4),
                "bid": bid,
                "ask": ask,
                "askEdge": None if edge_ask is None else round(edge_ask, 4),
                "liq": round(float(r["liq"] or 0), 0),
            })

        result = {
            "online": bool(age_sec is not None and age_sec <= 600),
            "lastTs": last_ts,
            "ageSec": age_sec,
            "totalMarkets": tot_m,
            "resolvedMarkets": res_m,
            "totalSnapshots": tot_s,
            "spots": spots,
            "liveEdges": live_edges,
            "byBucket": by_bucket,
            "orders": orders,
            "backtest": _cached_backtest(conn, (cache_key, res_m), now),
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
                "perf": compute_perf(START_CASH, equity - START_CASH, acc["started_at"] if acc else None),
                "open": open_rows,
                "closed": closed_all[:30],
                "curve": curve,
            },
        }
        if path is None:
            with _SUMMARY_LOCK:
                _SUMMARY_CACHE[cache_key] = (now, result)
        return result
    finally:
        conn.close()


def dashboard_summary_no40() -> dict:
    return dashboard_summary(db_path_no40())


def dashboard_summary_dip40() -> dict:
    return dashboard_summary(db_path_dip40())


def read_latest_signal_rows(source_path: Path | None = None, now: float | None = None) -> tuple[float | None, list[dict]]:
    """Последний снимок каждого нерешённого рынка из основной barrier.sqlite."""
    path = Path(source_path) if source_path else db_path()
    if not path.exists():
        return None, []
    now_ts = time.time() if now is None else float(now)
    conn = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("pragma query_only=ON")
        raw = conn.execute(
            """select m.condition_id, m.asset, m.direction, m.strike, m.horizon,
                      m.expiry_ts, m.expiry_date, m.title, m.yes_token, m.no_token, m.liq,
                      s.ts, s.spot, s.iv, s.p_fair_yes,
                      s.yes_bid, s.yes_ask, s.no_bid, s.no_ask, s.edge_yes, s.edge_no
               from markets m
               join snapshots s on s.id = (
                   select s2.id from snapshots s2
                   where s2.condition_id = m.condition_id
                   order by s2.id desc limit 1
               )
               where (m.outcome is null or m.outcome = '')"""
        ).fetchall()
    except Exception:
        log.warning("barrier control: не удалось прочитать %s", path, exc_info=True)
        return None, []
    finally:
        conn.close()
    rows = []
    for r in raw:
        item = dict(r)
        item["hours_left"] = _hours_left(item, now_ts)
        rows.append(item)
    ts = max((_finite(r.get("ts")) or 0.0) for r in rows) if rows else None
    return (ts if ts and ts > 0 else None), rows


def sync_outcomes_from_source(store: "BarrierStore", source_path: Path | None = None) -> int:
    """Закрывает бумажные ставки контрольной книги по исходам основной barrier.sqlite."""
    path = Path(source_path) if source_path else db_path()
    if not path.exists():
        return 0
    src = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=10)
    src.row_factory = sqlite3.Row
    try:
        src.execute("pragma query_only=ON")
        resolved = {
            r["condition_id"]: r["outcome"]
            for r in src.execute("select condition_id, outcome from markets where outcome in ('Yes','No','void')")
        }
    finally:
        src.close()
    n = 0
    with store._connect(readonly=True) as conn:
        pending = [
            r["condition_id"]
            for r in conn.execute(
                """select condition_id from paper_bets where status = 'open'
                   union
                   select condition_id from markets where outcome is null or outcome = ''"""
            )
        ]
    for cid in pending:
        outcome = resolved.get(cid)
        if outcome:
            store.set_outcome(cid, outcome)
            n += 1
    return n


def run_control_cycle(
    store: "BarrierStore",
    *,
    px_min: float,
    allowed_sides: tuple[str, ...] | list[str],
    allowed_directions: tuple[str, ...] | list[str],
    maker_fill: str = "ask",
    do_resolve: bool = True,
    source_path: Path | None = None,
) -> dict:
    """Один цикл контрольной книги по готовым снимкам основного barrier.sqlite."""
    now_ts = time.time()
    ts, rows = read_latest_signal_rows(source_path, now_ts)
    if rows:
        stats = store.process_cycle(
            rows,
            now_ts,
            px_min=px_min,
            allowed_sides=allowed_sides,
            allowed_directions=allowed_directions,
            maker_fill=maker_fill,
        )
    else:
        stats = {"saved": 0, "filled": 0, "placed": 0}
    resolved = sync_outcomes_from_source(store, source_path) if do_resolve else 0
    return {"markets": len(rows), "resolved": resolved, "sourceTs": ts, **stats}


_CONTROL_CLI: dict[str, tuple[str, Path, dict]] = {
    "collect-no40": (
        "barrier_no40",
        db_path_no40(),
        CONTROL_BOOKS["barrier_no40.sqlite"],
    ),
    "collect-dip40": (
        "barrier_dip40",
        db_path_dip40(),
        CONTROL_BOOKS["barrier_dip40.sqlite"],
    ),
}


def _self_check() -> None:
    import tempfile

    # 1. One-Touch математика (reflection principle)
    p_near = one_touch_prob(50000, 50001, 7 / 365, 0.60, "reach")
    assert p_near is not None and p_near > 0.99
    p_up = one_touch_prob(50000, 55000, 7 / 365, 0.60, "reach")
    assert p_up is not None and 0.08 < p_up < 0.35
    p_dn = one_touch_prob(50000, 45000, 7 / 365, 0.60, "dip")
    assert p_dn is not None and 0.08 < p_dn < 0.35
    assert parse_deribit_instrument("BTC-25DEC26-50000-C") is not None

    # 2. Консервативное исполнение лимитки + лимит направленной дельты 12%
    folder = Path(tempfile.mkdtemp())
    store = BarrierStore(folder / "barrier.sqlite")
    t0 = 1_750_000_000.0
    row = {
        "condition_id": "bc1", "asset": "BTC", "direction": "reach", "strike": 55000.0,
        "horizon": "7d", "expiry_ts": int(t0 + 5 * 86400), "expiry_date": "2026-12-15",
        "hours_left": 120.0, "title": "Will Bitcoin reach $55,000?",
        "yes_token": "by1", "no_token": "bn1", "liq": 10000.0,
        "spot": 50000.0, "iv": 0.62, "p_fair_yes": 0.45,
        "yes_bid": 0.38, "yes_ask": 0.40, "no_bid": 0.60, "no_ask": 0.62,
        "edge_yes": 0.05, "edge_no": -0.07,
    }
    r1 = store.process_cycle([row], t0)
    assert r1["placed"] == 1 and r1["filled"] == 0
    r2 = store.process_cycle([{**row, "yes_bid": 0.37, "yes_ask": 0.38}], t0 + 180)
    assert r2["filled"] == 1
    store.set_outcome("bc1", "Yes")
    s = dashboard_summary(store.path)
    assert s["paper"]["wins"] == 1 and s["paper"]["equity"] > START_CASH
    json.dumps(s, allow_nan=False)

    # 3. Контрольные книги: только No, цена от 0.40, dip-only, честный филл ask <= L
    no40 = BarrierStore(folder / "barrier_no40.sqlite")
    cheap_no = {
        **row, "condition_id": "bc2", "direction": "dip", "strike": 45000.0,
        "p_fair_yes": 0.70, "yes_bid": 0.62, "yes_ask": 0.64, "no_bid": 0.34, "no_ask": 0.36,
        "edge_yes": 0.06, "edge_no": -0.06,
    }
    r_skip = no40.process_cycle(
        [cheap_no], t0, px_min=NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask",
    )
    assert r_skip["placed"] == 0 and r_skip["filled"] == 0
    yes_edge = {
        **row, "condition_id": "bc3", "p_fair_yes": 0.80,
        "yes_bid": 0.50, "yes_ask": 0.52, "no_bid": 0.46, "no_ask": 0.48,
        "edge_yes": 0.28, "edge_no": -0.28,
    }
    r_yes = no40.process_cycle(
        [yes_edge], t0, px_min=NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask",
    )
    assert r_yes["placed"] == 0 and r_yes["filled"] == 0
    good_no = {
        **row, "condition_id": "bc4", "direction": "dip", "strike": 45000.0,
        "p_fair_yes": 0.35, "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.56, "no_ask": 0.58,
        "edge_yes": -0.07, "edge_no": 0.07,
    }
    r_place = no40.process_cycle(
        [good_no], t0, px_min=NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask",
    )
    assert r_place["placed"] == 1 and r_place["filled"] == 0
    r_bid_only = no40.process_cycle(
        [{**good_no, "no_bid": 0.54, "no_ask": 0.57}], t0 + 180,
        px_min=NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask",
    )
    assert r_bid_only["filled"] == 0
    r_ask = no40.process_cycle(
        [{**good_no, "no_bid": 0.54, "no_ask": 0.55}], t0 + 360,
        px_min=NO40_PX_MIN, allowed_sides=("No",), maker_fill="ask",
    )
    assert r_ask["filled"] == 1
    dip40 = BarrierStore(folder / "barrier_dip40.sqlite")
    reach_no = {
        **row, "condition_id": "bc5", "direction": "reach",
        "p_fair_yes": 0.35, "yes_bid": 0.40, "yes_ask": 0.42, "no_bid": 0.56, "no_ask": 0.58,
        "edge_yes": -0.07, "edge_no": 0.07,
    }
    r_reach = dip40.process_cycle(
        [reach_no], t0, px_min=DIP40_PX_MIN, allowed_sides=("No",),
        allowed_directions=("dip",), maker_fill="ask",
    )
    assert r_reach["placed"] == 0 and r_reach["filled"] == 0
    r_dip = dip40.process_cycle(
        [{**good_no, "condition_id": "bc6"}], t0,
        px_min=DIP40_PX_MIN, allowed_sides=("No",), allowed_directions=("dip",), maker_fill="ask",
    )
    assert r_dip["placed"] == 1
    assert db_path_no40().name == "barrier_no40.sqlite"
    assert db_path_dip40().name == "barrier_dip40.sqlite"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Бумажный движок крипто-барьерных опционов Deribit IV")
    parser.add_argument(
        "cmd", nargs="?", default="status",
        choices=("collect", "collect-no40", "collect-dip40", "once", "status", "backtest"),
    )
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()

    if args.self_check:
        _self_check()
        print("barrier_engine ok")
        return

    if args.cmd in _CONTROL_CLI:
        label, path, params = _CONTROL_CLI[args.cmd]
        store = BarrierStore(path)
        log.info(
            "старт контрольной книги %s (paper $%.0f, база %s, вход %.2f–%.2f, стороны %s, направления %s, филл %s)",
            label, START_CASH, store.path, float(params["px_min"]), PX_MAX,
            "/".join(params["allowed_sides"]), "/".join(params["allowed_directions"]), params["maker_fill"],
        )
        last_resolve = 0.0
        while True:
            t0 = time.time()
            do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
            try:
                res = run_control_cycle(
                    store,
                    px_min=float(params["px_min"]),
                    allowed_sides=params["allowed_sides"],
                    allowed_directions=params["allowed_directions"],
                    maker_fill=str(params["maker_fill"]),
                    do_resolve=do_res,
                )
                if do_res:
                    last_resolve = t0
                log.info(
                    "цикл %s: mkts=%d placed=%d filled=%d resolved=%d",
                    label, res["markets"], res["placed"], res["filled"], res["resolved"],
                )
            except Exception:
                log.warning("ошибка цикла %s", label, exc_info=True)
            time.sleep(max(15.0, POLL_INTERVAL - (time.time() - t0)))

    store = BarrierStore()
    if args.cmd == "status":
        s = dashboard_summary(store.path)
        print(f"Barrier ({store.path}): mkts={s['totalMarkets']} resolved={s['resolvedMarkets']} spots={s['spots']} equity={s['paper']['equity']}$")
        for e in s["liveEdges"][:10]:
            print(f"  {e['asset']} {e['horizon']} {e['direction']} ${e['strike']:.0f} [{e['side']}/{e['dirView']}] IV={e['ivPct']}% Fair={e['pFair']:.3f} vs {e['bid']}/{e['ask']} edge={e['askEdge']} liq=${e['liq']}")
        return
    if args.cmd == "backtest":
        print(json.dumps(dashboard_summary(store.path)["backtest"], ensure_ascii=False, indent=2))
        return

    http = httpx.Client(timeout=20.0, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False)
    if args.cmd == "once":
        res = run_once(store, http, do_resolve=True)
        print("Barrier once:", res)
        return

    log.info("старт барьерного сборщика Deribit IV (paper $100, база %s)", store.path)
    last_resolve = 0.0
    while True:
        t0 = time.time()
        do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
        try:
            res = run_once(store, http, do_resolve=do_res)
            if do_res:
                last_resolve = t0
            log.info("цикл barrier: mkts=%d priced=%d placed=%d filled=%d resolved=%d spots=%s",
                     res["markets"], res["priced"], res["placed"], res["filled"], res["resolved"], res["spots"])
        except Exception:
            log.warning("ошибка цикла barrier_engine", exc_info=True)
        time.sleep(max(15.0, POLL_INTERVAL - (time.time() - t0)))


if __name__ == "__main__":
    main()
