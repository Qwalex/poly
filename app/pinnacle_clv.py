"""Бумажный сканер-сборщик и бэктестер Pinnacle ↔ Polymarket (pre-game CLV).

Отдельный независимый модуль: НЕ трогает momoney.sqlite, polyhistory.sqlite,
copytrade.sqlite и app/main.py. Живые ордера НЕ отправляет.

Режимы запуска:
  python app/pinnacle_clv.py collect      # фоновый сбор pre-game пар Pinnacle <-> Polymarket каждые 60 с
  python app/pinnacle_clv.py once         # один цикл сбора + вывод текущих перекосов
  python app/pinnacle_clv.py status       # статистика базы и топ живых перекосов / стим-движений
  python app/pinnacle_clv.py backtest     # честная проверка 2/3 подбор -> 1/3 проверка (единица = матч)
  python app/pinnacle_clv.py --self-check # встроенные юнит-тесты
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
    from app.poly_fees import FEE_RATE_SPORTS, calc_taker_fee, fee_per_share, taker_buy_net_return
except ImportError:
    from perf_metrics import compute_perf
    from poly_fees import FEE_RATE_SPORTS, calc_taker_fee, fee_per_share, taker_buy_net_return

log = logging.getLogger("pinnacle_clv")

_SUMMARY_LOCK = threading.Lock()
_SUMMARY_CACHE: dict[str, tuple[float, dict]] = {}
SUMMARY_CACHE_TTL = 30.0

PINNACLE_BASE = "https://guest.api.arcadia.pinnacle.com/0.1"
GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"

# Виды спорта Pinnacle: ID -> (ключ, теги Polymarket)
PINNACLE_SPORTS = (
    (4, "basketball", ("nba", "basketball")),
    (19, "hockey", ("nhl", "hockey")),
    (15, "football", ("nfl",)),
    (12, "esports", ("esports", "cs2", "lol", "dota-2")),
    (33, "tennis", ("tennis",)),
    (29, "soccer", ("soccer",)),
    (22, "mma", ("ufc", "mma")),
)

POLY_TAGS = ("nba", "nhl", "nfl", "esports", "cs2", "lol", "dota-2", "tennis", "soccer", "ufc")
MIN_LIQ = 1000.0
POLL_INTERVAL = 60.0
RESOLVE_INTERVAL = 900.0
BACKTEST_REFRESH_MIN_SEC = 3600.0  # фоновый пересчёт бэктеста в collect не чаще раза в час
MIN_CONFIRM = 30

# Параметры бумажного счёта (минимально необходимый баланс 50 $: 2% = 1 $ = минимум рынка)
START_CASH = 50.0
MIN_STAKE = 1.0
PAPER_STAKE_PCT = 0.02
PAPER_MIN_LIQ = 2000.0
PAPER_ENABLE_VALUE = False
PAPER_VALUE_EDGE = 0.03
PAPER_STEAM_MIN = 0.025
PAPER_STEAM_EDGE = 0.02


def _cents(value: float) -> float:
    return int(float(value) * 100 + 1e-6) / 100.0


def db_path() -> Path:
    raw = (os.environ.get("PINNACLE_CLV_DB") or "").strip()
    if raw:
        return Path(raw)
    volume = Path("/app/data")
    if volume.is_dir():
        return volume / "pinnacle_clv.sqlite"
    return Path(__file__).resolve().parent.parent / "data" / "pinnacle_clv.sqlite"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _parse_iso(value: str | None) -> int | None:
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def american_to_prob(price: float) -> float | None:
    try:
        am = float(price)
    except (TypeError, ValueError):
        return None
    if am == 0 or am != am:
        return None
    if am < 0:
        return -am / (-am + 100.0)
    return 100.0 / (am + 100.0)


def devig_probs(raw_probs: list[float]) -> tuple[list[float], float] | None:
    """Пропорциональный де-виг (возвращает справедливые вероятности и маржу vig)."""
    if not raw_probs or any(p is None or p <= 0 or p >= 1 for p in raw_probs):
        return None
    total = sum(raw_probs)
    if total <= 0.95 or total > 1.25:
        return None
    return [p / total for p in raw_probs], total - 1.0


_STOPWORDS = {
    "fc", "cf", "sc", "ac", "bc", "hc", "ec", "sk", "bk", "fk", "if",
    "team", "esports", "gaming", "club", "the", "of", "and", "at", "vs",
}
_QUALIFIER_RE = re.compile(r"\b(women|woman|female|ladies|u23|u21|u20|u19|u18|ii|iii|reserves?|academy|youth|b)\b", re.I)


def _qualifiers(text: str) -> set[str]:
    found = set()
    for m in _QUALIFIER_RE.findall(str(text or "").lower()):
        if m in ("women", "woman", "female", "ladies"):
            found.add("women")
        elif m.startswith("reserve"):
            found.add("reserves")
        else:
            found.add(m)
    return found


def norm_name(text: str) -> str:
    clean = re.sub(r"\([^)]*\)", " ", str(text or "").lower())
    clean = re.sub(r"[^a-z0-9 ]", " ", clean)
    return " ".join(clean.split())


def name_tokens(text: str) -> list[str]:
    toks = [w for w in norm_name(text).split() if len(w) >= 2 and w not in _STOPWORDS]
    return toks


def match_team(poly_name: str, pin_name: str) -> bool:
    """Аккуратное сопоставление команд/игроков без ложных склеек (строго с учётом women/U21/II/reserves)."""
    if _qualifiers(poly_name) != _qualifiers(pin_name):
        return False
    a = norm_name(poly_name)
    b = norm_name(pin_name)
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) >= 4 and len(b) >= 4 and (a in b or b in a):
        return True
    at = name_tokens(poly_name)
    bt = name_tokens(pin_name)
    if not at or not bt:
        return False
    if len(at[-1]) >= 4 and at[-1] == bt[-1]:
        if len(at) == 2 and len(bt) == 2 and at[0][0] != bt[0][0]:
            return False
        return True
    aset, bset = set(at), set(bt)
    overlap = aset & bset
    if overlap and len(overlap) / min(len(aset), len(bset)) >= 0.75:
        return True
    return False


def parse_poly_market(ev: dict, m: dict, tag: str) -> dict | None:
    """Разбирает активный рынок Polymarket в структурированный вид (moneyline / total / spread / soccer_win / soccer_draw)."""
    if m.get("closed") or not m.get("active"):
        return None
    liq = float(m.get("liquidityNum") or 0)
    if liq < MIN_LIQ:
        return None
    q = (m.get("question") or "").strip()
    ev_title = (ev.get("title") or "").strip()
    outs = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else (m.get("outcomes") or [])
    tids = json.loads(m["clobTokenIds"]) if isinstance(m.get("clobTokenIds"), str) else (m.get("clobTokenIds") or [])
    if len(outs) != 2 or len(tids) != 2:
        return None
    cid = str(m.get("conditionId") or "").strip()
    if not cid:
        return None
    start_ts = _parse_iso(m.get("gameStartTime") or ev.get("startTime") or m.get("startTime"))
    end_ts = _parse_iso(m.get("endDate") or ev.get("endDate"))

    # Отсекаем сезонные фьючерсы, четверти/таймы/периоды, угловые/карточки и экзотику
    if re.search(
        r"(Finals|Championship|MVP|Award|Playoffs Winner|win the 202|Super Bowl|Stanley Cup|World Cup|Ballon|"
        r"First Blood|Kills|Exact Score|Both Teams|\b1H\b|\b2H\b|\b1Q\b|\b2Q\b|\b3Q\b|\b4Q\b|\b1P\b|\b2P\b|\b3P\b|"
        r"Quarter|Half|Halftime|Period|Set \d|Corner|Card|Yellow|Red|Team Total|Alternative)",
        q,
        re.I,
    ):
        return None
    if re.search(r"(Exact Score|Corners|Cards|Halftime)", ev_title, re.I):
        return None

    # 1. Тотал O/U: "Celtics vs. Hawks: O/U 218.5"
    m_ou = re.search(r"^(.+?)\s+vs\.?\s+(.+?):\s*O/U\s+([0-9]+(?:\.[0-9]+)?)$", q, re.I)
    if m_ou and {o.lower() for o in outs} == {"over", "under"}:
        o0_idx = 0 if outs[0].lower() == "over" else 1
        return {
            "condition_id": cid,
            "market_id": str(m.get("id") or ""),
            "tag": tag,
            "market_type": "total",
            "period": 0,
            "line": float(m_ou.group(3)),
            "team_a": m_ou.group(1).strip(),
            "team_b": m_ou.group(2).strip(),
            "title": q,
            "o0": outs[o0_idx],
            "o1": outs[1 - o0_idx],
            "t0": tids[o0_idx],
            "t1": tids[1 - o0_idx],
            "start_ts": start_ts,
            "end_ts": end_ts,
            "liq": liq,
        }

    # 2. Фора Spread (строго полный матч: "^Spread:"): "Spread: Celtics (-4.5)" внутри события "Celtics vs. Hawks"
    m_sp = re.search(r"^Spread:\s*(.+?)\s*\(([+-]?[0-9]+(?:\.[0-9]+)?)\)$", q, re.I)
    if m_sp and " vs" in ev_title.lower():
        m_vs = re.search(r"^(?:[^:]+:\s*)?(.+?)\s+vs\.?\s+(.+?)(?:\s*\(|$)", ev_title, re.I)
        if m_vs:
            fav_team = m_sp.group(1).strip()
            line = float(m_sp.group(2))
            # Определяем, какой исход соответствует fav_team
            idx0 = 0 if match_team(outs[0], fav_team) else (1 if match_team(outs[1], fav_team) else None)
            if idx0 is not None:
                return {
                    "condition_id": cid,
                    "market_id": str(m.get("id") or ""),
                    "tag": tag,
                    "market_type": "spread",
                    "period": 0,
                    "line": line,
                    "team_a": outs[idx0],
                    "team_b": outs[1 - idx0],
                    "title": f"{ev_title} | {q}",
                    "o0": outs[idx0],
                    "o1": outs[1 - idx0],
                    "t0": tids[idx0],
                    "t1": tids[1 - idx0],
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "liq": liq,
                }

    # 3. Киберспорт Game/Map 1/2 Winner: "Dota 2: Team Liquid vs LGD Gaming - Game 1 Winner"
    m_map = re.search(r"(?:Map|Game)\s+([12])\s+Winner", q, re.I)
    if m_map and {o.lower() for o in outs} != {"yes", "no"}:
        return {
            "condition_id": cid,
            "market_id": str(m.get("id") or ""),
            "tag": tag,
            "market_type": "moneyline",
            "period": int(m_map.group(1)),
            "line": None,
            "team_a": outs[0],
            "team_b": outs[1],
            "title": q,
            "o0": outs[0],
            "o1": outs[1],
            "t0": tids[0],
            "t1": tids[1],
            "start_ts": start_ts,
            "end_ts": end_ts,
            "liq": liq,
        }

    # 4. Футбол 3-way: "Will <Team> win on YYYY-MM-DD?" или "Will <A> vs. <B> end in a draw?"
    if tag == "soccer" and {o.lower() for o in outs} == {"yes", "no"} and " vs" in ev_title.lower():
        m_vs = re.search(r"^(.+?)\s+vs\.?\s+(.+?)(?:\s*-|\s*\(|$)", ev_title, re.I)
        if m_vs:
            yes_idx = 0 if outs[0].lower() == "yes" else 1
            if re.search(r"end in a draw", q, re.I):
                return {
                    "condition_id": cid,
                    "market_id": str(m.get("id") or ""),
                    "tag": tag,
                    "market_type": "soccer_draw",
                    "period": 0,
                    "line": None,
                    "team_a": m_vs.group(1).strip(),
                    "team_b": m_vs.group(2).strip(),
                    "title": q,
                    "o0": "Yes",
                    "o1": "No",
                    "t0": tids[yes_idx],
                    "t1": tids[1 - yes_idx],
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "liq": liq,
                }
            m_win = re.search(r"^Will\s+(.+?)\s+win\s+on\s+\d{4}-\d{2}-\d{2}\??$", q, re.I)
            if m_win:
                return {
                    "condition_id": cid,
                    "market_id": str(m.get("id") or ""),
                    "tag": tag,
                    "market_type": "soccer_win",
                    "period": 0,
                    "line": None,
                    "team_a": m_vs.group(1).strip(),
                    "team_b": m_vs.group(2).strip(),
                    "target_team": m_win.group(1).strip(),
                    "title": q,
                    "o0": "Yes",
                    "o1": "No",
                    "t0": tids[yes_idx],
                    "t1": tids[1 - yes_idx],
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "liq": liq,
                }

    # 5. Обычный H2H Moneyline ("Team A vs. Team B")
    if " vs" in q.lower() and {o.lower() for o in outs} != {"yes", "no"} and not re.search(r"(Map \d|Game \d|Handicap|Spread|O/U|Total)", q, re.I):
        return {
            "condition_id": cid,
            "market_id": str(m.get("id") or ""),
            "tag": tag,
            "market_type": "moneyline",
            "period": 0,
            "line": None,
            "team_a": outs[0],
            "team_b": outs[1],
            "title": q,
            "o0": outs[0],
            "o1": outs[1],
            "t0": tids[0],
            "t1": tids[1],
            "start_ts": start_ts,
            "end_ts": end_ts,
            "liq": liq,
        }
    return None


class ClvStore:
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
                create table if not exists matches (
                  condition_id text primary key,
                  market_id text not null default '',
                  sport text not null,
                  league text not null default '',
                  market_type text not null,
                  period integer not null default 0,
                  line real,
                  title text not null,
                  o0 text not null,
                  o1 text not null,
                  t0 text not null,
                  t1 text not null,
                  pin_matchup_id integer not null,
                  start_ts integer not null,
                  liq real not null default 0,
                  close_p0 real,
                  close_p1 real,
                  outcome text,
                  resolved_at text,
                  created_at text not null
                );
                create index if not exists matches_start_idx on matches(start_ts);
                create index if not exists matches_outcome_idx on matches(outcome, start_ts);

                create table if not exists snapshots (
                  id integer primary key autoincrement,
                  condition_id text not null,
                  ts real not null,
                  pin_p0 real not null,
                  pin_p1 real not null,
                  pin_vig real not null,
                  bid0 real,
                  ask0 real,
                  bid1 real,
                  ask1 real,
                  edge0_ask real,
                  edge1_ask real,
                  steam0_10m real,
                  steam1_10m real
                );
                create index if not exists snap_cid_ts_idx on snapshots(condition_id, ts);

                create table if not exists paper_account (
                  id integer primary key check (id = 1),
                  cash real not null,
                  started_at text not null
                );

                create table if not exists paper_bets (
                  condition_id text primary key,
                  pin_matchup_id integer not null,
                  sport text not null,
                  market_type text not null,
                  title text not null,
                  side_idx integer not null,
                  pick text not null,
                  trigger text not null,
                  entry_px real not null,
                  pin_fair_entry real not null,
                  steam_10m real not null default 0,
                  stake real not null,
                  shares real not null,
                  fee real not null default 0,
                  mark real,
                  opened_at text not null,
                  status text not null default 'open',
                  closed_at text,
                  close_pin real,
                  clv real,
                  pnl real
                );
                create index if not exists paper_bets_matchup_idx on paper_bets(pin_matchup_id);
                create index if not exists paper_bets_status_idx on paper_bets(status, closed_at);
                create index if not exists snap_ts_idx on snapshots(ts);
                create table if not exists backtest_cache (
                  id integer primary key check (id = 1),
                  resolved_n integer not null,
                  updated_at real not null,
                  payload text not null
                );
                """
            )
            cols = {r[1] for r in conn.execute("pragma table_info(paper_bets)")}
            if "fee" not in cols:
                conn.execute("alter table paper_bets add column fee real not null default 0")
            conn.execute(
                "insert or ignore into paper_account (id, cash, started_at) values (1, ?, ?)",
                (START_CASH, _now_iso()),
            )

    def refresh_backtest_cache(self, now: float, async_mode: bool = False) -> bool:
        """Пересчитывает кэш бэктеста при изменении числа закрытых матчей (в collect — в фоне не чаще раза в час)."""
        with self._connect(readonly=async_mode) as conn:
            res_m = int(conn.execute("select count(*) from matches where outcome in ('0','1')").fetchone()[0])
            row = conn.execute("select resolved_n, updated_at from backtest_cache where id = 1").fetchone()
            if row is not None and int(row["resolved_n"]) == res_m:
                return False
            if async_mode:
                updated_at = float(row["updated_at"] or 0.0) if row is not None else 0.0
                if row is not None and (float(now) - updated_at) < BACKTEST_REFRESH_MIN_SEC:
                    return False
        if async_mode:
            return _schedule_backtest_refresh(self.path)
        with self._connect() as conn:
            bt = compute_backtest_data(conn)
            conn.execute(
                """insert into backtest_cache (id, resolved_n, updated_at, payload)
                   values (1, ?, ?, ?)
                   on conflict(id) do update set
                     resolved_n = excluded.resolved_n,
                     updated_at = excluded.updated_at,
                     payload = excluded.payload""",
                (res_m, float(now), json.dumps(bt, ensure_ascii=False)),
            )
            return True

    def _paper_balances_conn(self, conn: sqlite3.Connection) -> tuple[float, float]:
        row = conn.execute("select cash from paper_account where id = 1").fetchone()
        cash = float(row["cash"]) if row else START_CASH
        marked = 0.0
        for bet in conn.execute("select shares, entry_px, mark from paper_bets where status = 'open'"):
            mk = float(bet["mark"]) if bet["mark"] is not None else float(bet["entry_px"])
            marked += float(bet["shares"]) * mk
        return cash, cash + marked

    def record_batch(self, items: list[dict], now: float) -> int:
        if not items:
            return 0
        # Сортируем по убыванию максимального края — как в pinnacle_live.py,
        # чтобы при правиле «одна ставка на pin_matchup_id» бумага и реал выбирали один и тот же рынок матча.
        ordered_items = sorted(
            items,
            key=lambda x: max(
                float(x["edge0_ask"]) if x.get("edge0_ask") is not None else -9.0,
                float(x["edge1_ask"]) if x.get("edge1_ask") is not None else -9.0,
            ),
            reverse=True,
        )
        with self._connect() as conn:
            existing_cids = {r[0] for r in conn.execute("select condition_id from paper_bets")}
            existing_matchups = {int(r[0]) for r in conn.execute("select pin_matchup_id from paper_bets")}
            open_bets = {
                r["condition_id"]: int(r["side_idx"])
                for r in conn.execute("select condition_id, side_idx from paper_bets where status = 'open'")
            }

            for item in ordered_items:
                cid = item["condition_id"]
                conn.execute(
                    """insert into matches (
                         condition_id, market_id, sport, league, market_type, period, line,
                         title, o0, o1, t0, t1, pin_matchup_id, start_ts, liq, close_p0, close_p1, created_at
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       on conflict(condition_id) do update set
                         liq = excluded.liq,
                         start_ts = excluded.start_ts,
                         close_p0 = excluded.close_p0,
                         close_p1 = excluded.close_p1""",
                    (
                        cid, item["market_id"], item["sport"], item["league"], item["market_type"],
                        int(item["period"]), item["line"], item["title"], item["o0"], item["o1"],
                        item["t0"], item["t1"], int(item["pin_matchup_id"]), int(item["start_ts"]),
                        float(item["liq"]), float(item["pin_p0"]), float(item["pin_p1"]), _now_iso(),
                    ),
                )
                prior = conn.execute(
                    """select pin_p0, pin_p1 from snapshots
                       where condition_id = ? and ts >= ? and ts <= ?
                       order by ts asc limit 1""",
                    (cid, now - 660.0, now - 45.0),
                ).fetchone()
                steam0 = (float(item["pin_p0"]) - float(prior["pin_p0"])) if prior else 0.0
                steam1 = (float(item["pin_p1"]) - float(prior["pin_p1"])) if prior else 0.0
                conn.execute(
                    """insert into snapshots (
                         condition_id, ts, pin_p0, pin_p1, pin_vig,
                         bid0, ask0, bid1, ask1, edge0_ask, edge1_ask, steam0_10m, steam1_10m
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        cid, now, item["pin_p0"], item["pin_p1"], item["pin_vig"],
                        item["bid0"], item["ask0"], item["bid1"], item["ask1"],
                        item["edge0_ask"], item["edge1_ask"], steam0, steam1,
                    ),
                )

                # Обновляем mark для открытой бумажной ставки по этому рынку
                if cid in open_bets:
                    sidx = open_bets[cid]
                    b = item.get(f"bid{sidx}")
                    a = item.get(f"ask{sidx}")
                    if b is not None and a is not None:
                        mk = (float(b) + float(a)) / 2.0
                    elif b is not None:
                        mk = float(b)
                    elif a is not None:
                        mk = float(a)
                    else:
                        mk = None
                    if mk is not None and 0 < mk < 1:
                        conn.execute("update paper_bets set mark = ? where condition_id = ? and status = 'open'", (mk, cid))
                    continue

                # Бумажный вход (100 $ счёт): только steam >= 2.5c & edge >= 2c (value_3c отключён по бэктесту 521 матча)
                mid = int(item["pin_matchup_id"])
                if cid in existing_cids or mid in existing_matchups or float(item["liq"]) < PAPER_MIN_LIQ:
                    continue
                chosen = None
                for sidx, edge, steam, ask, pf in (
                    (0, float(item["edge0_ask"]), steam0, item["ask0"], float(item["pin_p0"])),
                    (1, float(item["edge1_ask"]), steam1, item["ask1"], float(item["pin_p1"])),
                ):
                    if ask is None or ask < 0.08 or ask > 0.92:
                        continue
                    edge_net = edge - fee_per_share(float(ask), FEE_RATE_SPORTS)
                    trig = None
                    if steam >= PAPER_STEAM_MIN and edge_net >= PAPER_STEAM_EDGE:
                        trig = "steam_2c"
                    elif PAPER_ENABLE_VALUE and edge_net >= PAPER_VALUE_EDGE:
                        trig = "value_3c"
                    if trig is not None:
                        if chosen is None or edge_net > chosen[1]:
                            chosen = (sidx, edge_net, steam, float(ask), pf, trig)
                if chosen is None:
                    continue
                cash, equity = self._paper_balances_conn(conn)
                if cash + 1e-9 < MIN_STAKE:
                    continue
                clip = _cents(max(MIN_STAKE, equity * PAPER_STAKE_PCT))
                stake = min(clip, _cents(cash))
                if stake + 1e-9 < MIN_STAKE:
                    continue
                sidx, _edge, steam, ask, pf, trig = chosen
                fee = calc_taker_fee(stake, ask, FEE_RATE_SPORTS)
                if stake + fee > cash + 1e-9:
                    denom = 1.0 + FEE_RATE_SPORTS * (1.0 - ask)
                    stake = _cents(cash / denom) if denom > 0 else _cents(cash)
                    if stake + 1e-9 < MIN_STAKE:
                        continue
                    fee = calc_taker_fee(stake, ask, FEE_RATE_SPORTS)
                shares = stake / ask
                pick = item[f"o{sidx}"]
                b_init = item.get(f"bid{sidx}")
                mk_init = (float(b_init) + ask) / 2.0 if b_init is not None else ask
                conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
                conn.execute(
                    """insert into paper_bets (
                         condition_id, pin_matchup_id, sport, market_type, title, side_idx, pick,
                         trigger, entry_px, pin_fair_entry, steam_10m, stake, shares, fee, mark, opened_at, status
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')""",
                    (
                        cid, mid, item["sport"], item["market_type"], item["title"], sidx, pick,
                        trig, ask, pf, steam, stake, shares, fee, mk_init, _now_iso(),
                    ),
                )
                existing_cids.add(cid)
                existing_matchups.add(mid)
                open_bets[cid] = sidx
                log.info("paper bet [%s] %s %s @%.3f (Pin %.3f, %.2f $)", trig, item["sport"], pick, ask, pf, stake)
        return len(items)

    def pending_to_resolve(self, now: float) -> list[dict]:
        with self._connect(readonly=True) as conn:
            rows = conn.execute(
                """select condition_id, t0, t1, start_ts
                   from matches
                   where outcome is null and start_ts <= ?
                   order by start_ts asc limit 60""",
                (int(now) - 5400,),
            ).fetchall()
        return [dict(r) for r in rows]

    def set_outcome(self, condition_id: str, outcome: str) -> None:
        with self._connect() as conn:
            now_iso = _now_iso()
            conn.execute(
                "update matches set outcome = ?, resolved_at = ? where condition_id = ?",
                (outcome, now_iso, condition_id),
            )
            bet = conn.execute(
                "select * from paper_bets where condition_id = ? and status = 'open'",
                (condition_id,),
            ).fetchone()
            if bet is None:
                return
            bet_fee = float(bet["fee"] if "fee" in bet.keys() and bet["fee"] is not None else 0.0)
            if outcome == "void":
                conn.execute("update paper_account set cash = cash + ? where id = 1", (float(bet["stake"]),))
                conn.execute(
                    "update paper_bets set status = 'void', closed_at = ?, pnl = ? where condition_id = ?",
                    (now_iso, -bet_fee, condition_id),
                )
                return
            m = conn.execute("select close_p0, close_p1 from matches where condition_id = ?", (condition_id,)).fetchone()
            sidx = int(bet["side_idx"])
            won = (str(outcome) == str(sidx))
            proceeds = float(bet["shares"]) if won else 0.0
            pnl = proceeds - float(bet["stake"]) - bet_fee
            close_pin = None if m is None else _finite_or_none(m[f"close_p{sidx}"])
            clv = None if close_pin is None else (close_pin - float(bet["entry_px"]))
            conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
            conn.execute(
                """update paper_bets
                   set status = 'closed', closed_at = ?, mark = ?, close_pin = ?, clv = ?, pnl = ?
                   where condition_id = ?""",
                (now_iso, 1.0 if won else 0.0, close_pin, clv, pnl, condition_id),
            )


def fetch_pinnacle_pregame(http: httpx.Client, now: float) -> list[dict]:
    """Загружает все pre-game линии Pinnacle (moneyline / spread / total, периоды 0, 1, 2)."""
    lines: list[dict] = []
    for sid, sport_key, _tags in PINNACLE_SPORTS:
        try:
            ms_r = http.get(f"{PINNACLE_BASE}/sports/{sid}/matchups")
            mk_r = http.get(f"{PINNACLE_BASE}/sports/{sid}/markets/straight")
            if ms_r.status_code != 200 or mk_r.status_code != 200:
                continue
            ms = ms_r.json()
            mkts = mk_r.json()
        except Exception as exc:
            log.info("pinnacle %s недоступен: %s", sport_key, type(exc).__name__)
            continue

        by_id = {}
        for m in ms:
            if m.get("isLive") or m.get("type") != "matchup":
                continue
            league = (m.get("league") or {}).get("name") or ""
            if re.search(r"(Corners|Bookings|Cards|Props|Specials|Kills|Towers|Dragons|Aces|Faults|Shots|Penalty|Offside|Throw)", league, re.I):
                continue
            st = _parse_iso(m.get("startTime"))
            if st is None or st <= int(now) + 30:
                continue
            parts = m.get("participants") or []
            if len(parts) != 2:
                continue
            home = next((p["name"] for p in parts if p.get("alignment") == "home"), parts[0]["name"])
            away = next((p["name"] for p in parts if p.get("alignment") == "away"), parts[1]["name"])
            by_id[m["id"]] = {
                "sport": sport_key,
                "league": league,
                "home": home,
                "away": away,
                "start_ts": st,
                "matchup_id": m["id"],
            }

        for mk in mkts:
            mid = mk.get("matchupId")
            if mid not in by_id:
                continue
            period = int(mk.get("period") or 0)
            if period not in (0, 1, 2):
                continue
            mtype = mk.get("type")
            if mtype not in ("moneyline", "spread", "total"):
                continue
            prices = mk.get("prices") or []
            info = by_id[mid]

            if mtype == "moneyline":
                pmap = {p.get("designation"): american_to_prob(p.get("price")) for p in prices}
                if "home" in pmap and "away" in pmap:
                    if "draw" in pmap and pmap["draw"] is not None:
                        dv = devig_probs([pmap["home"], pmap["away"], pmap["draw"]])
                        if dv is None:
                            continue
                        (ph, pa, pd), vig = dv
                        lines.append({**info, "type": "moneyline3", "period": period, "line": None, "p_home": ph, "p_away": pa, "p_draw": pd, "vig": vig})
                    else:
                        dv = devig_probs([pmap["home"], pmap["away"]])
                        if dv is None:
                            continue
                        (ph, pa), vig = dv
                        lines.append({**info, "type": "moneyline", "period": period, "line": None, "p_home": ph, "p_away": pa, "vig": vig})

            elif mtype == "total":
                pmap = {p.get("designation"): (american_to_prob(p.get("price")), p.get("points")) for p in prices}
                if "over" in pmap and "under" in pmap and pmap["over"][1] is not None:
                    dv = devig_probs([pmap["over"][0], pmap["under"][0]])
                    if dv is None:
                        continue
                    (po, pu), vig = dv
                    lines.append({**info, "type": "total", "period": period, "line": float(pmap["over"][1]), "p_over": po, "p_under": pu, "vig": vig})

            elif mtype == "spread":
                pmap = {p.get("designation"): (american_to_prob(p.get("price")), p.get("points")) for p in prices}
                if "home" in pmap and "away" in pmap and pmap["home"][1] is not None:
                    dv = devig_probs([pmap["home"][0], pmap["away"][0]])
                    if dv is None:
                        continue
                    (ph, pa), vig = dv
                    lines.append({**info, "type": "spread", "period": period, "line": float(pmap["home"][1]), "p_home": ph, "p_away": pa, "vig": vig})
    return lines


def fetch_poly_pregame(http: httpx.Client) -> list[dict]:
    """Загружает активные спортивные/киберспортивные рынки Polymarket."""
    seen: set[str] = set()
    markets: list[dict] = []
    for tag in POLY_TAGS:
        try:
            r = http.get(
                f"{GAMMA_BASE}/events",
                params={
                    "active": "true",
                    "closed": "false",
                    "tag_slug": tag,
                    "limit": 80,
                    "order": "volume24hr",
                    "ascending": "false",
                },
            )
            if r.status_code != 200:
                continue
            evs = r.json()
        except Exception:
            continue
        for ev in evs:
            for m in ev.get("markets") or []:
                parsed = parse_poly_market(ev, m, tag)
                if parsed is None or parsed["condition_id"] in seen:
                    continue
                seen.add(parsed["condition_id"])
                markets.append(parsed)
    return markets


def fetch_clob_quotes(http: httpx.Client, tokens: list[str]) -> dict[str, dict]:
    quotes: dict[str, dict] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 80):
        body = []
        for tok in uniq[i:i + 80]:
            body.append({"token_id": tok, "side": "BUY"})
            body.append({"token_id": tok, "side": "SELL"})
        try:
            r = http.post(f"{CLOB_BASE}/prices", json=body)
            if r.status_code != 200:
                continue
            for tok, sides in r.json().items():
                quotes[tok] = {
                    "bid": float(sides["BUY"]) if sides.get("BUY") is not None else None,
                    "ask": float(sides["SELL"]) if sides.get("SELL") is not None else None,
                }
        except Exception:
            continue
    return quotes


def match_markets(poly_markets: list[dict], pin_lines: list[dict], quotes: dict[str, dict], now: float) -> list[dict]:
    """Сопоставляет pre-game рынки Polymarket с линиями Pinnacle (с быстрым индексом по типу/периоду/линии)."""
    matched: list[dict] = []
    # Кэшируем нормализованные имена команд + квалификаторы (women/U21/II/reserves) один раз на матч Pinnacle.
    name_cache: dict[str, tuple[str, list[str], set[str]]] = {}

    def _norm_cached(s: str) -> tuple[str, list[str], set[str]]:
        res = name_cache.get(s)
        if res is None:
            n = norm_name(s)
            toks = [w for w in n.split() if len(w) >= 2 and w not in _STOPWORDS]
            res = (n, toks, _qualifiers(s))
            name_cache[s] = res
        return res

    def _fast_match(a_pair: tuple[str, list[str], set[str]], b_pair: tuple[str, list[str], set[str]]) -> bool:
        a, at, aq = a_pair
        b, bt, bq = b_pair
        if aq != bq or not a or not b:
            return False
        if a == b:
            return True
        if len(a) >= 4 and len(b) >= 4 and (a in b or b in a):
            return True
        if not at or not bt:
            return False
        if len(at[-1]) >= 4 and at[-1] == bt[-1]:
            if len(at) == 2 and len(bt) == 2 and at[0][0] != bt[0][0]:
                return False
            return True
        aset, bset = set(at), set(bt)
        ov = aset & bset
        return bool(ov and len(ov) / min(len(aset), len(bset)) >= 0.75)

    # Индекс по (type, period, line_bucket): для total — сама линия, для spread — |line|, для ML — None
    by_key: dict[tuple[str, int, float | None], list[tuple[dict, tuple, tuple]]] = {}
    for pl in pin_lines:
        t = pl["type"]
        lk = None
        if t == "total" and pl["line"] is not None:
            lk = round(float(pl["line"]), 2)
        elif t == "spread" and pl["line"] is not None:
            lk = round(abs(float(pl["line"])), 2)
        by_key.setdefault((t, pl["period"], lk), []).append((pl, _norm_cached(pl["home"]), _norm_cached(pl["away"])))

    for pm in poly_markets:
        # Пропускаем уже начавшиеся / live матчи Polymarket (нужен строго pre-game)
        if pm["start_ts"] is not None and pm["start_ts"] <= int(now) + 30:
            continue
        q0 = quotes.get(pm["t0"]) or {}
        q1 = quotes.get(pm["t1"]) or {}
        if q0.get("ask") is None or q1.get("ask") is None:
            continue
        # Отсекаем пустые / уже решившиеся стаканы (ask <= 0.02 или >= 0.99)
        if min(q0["ask"], q1["ask"]) <= 0.02 or max(q0["ask"], q1["ask"]) >= 0.99:
            continue
        mtype = pm["market_type"]
        period = pm["period"]
        pin_type = "moneyline3" if mtype in ("soccer_win", "soccer_draw") else mtype
        lk = None
        if mtype == "total" and pm["line"] is not None:
            lk = round(float(pm["line"]), 2)
        elif mtype == "spread" and pm["line"] is not None:
            lk = round(abs(float(pm["line"])), 2)
        pool = by_key.get((pin_type, period, lk), [])
        if not pool:
            continue

        pa_norm = _norm_cached(pm["team_a"])
        pb_norm = _norm_cached(pm["team_b"])
        tgt_norm = _norm_cached(pm.get("target_team") or "") if mtype == "soccer_win" else None

        best_pl = None
        best_p0 = best_p1 = None
        best_gap = 10**9

        for pl, h_norm, aw_norm in pool:
            if pm["start_ts"] is not None:
                gap = abs(pm["start_ts"] - pl["start_ts"])
                if gap > 18 * 3600:
                    continue
            else:
                gap = abs(pl["start_ts"] - int(now))
                if pl["start_ts"] > int(now) + 7 * 86400:
                    continue

            a_is_home = _fast_match(pa_norm, h_norm) and _fast_match(pb_norm, aw_norm)
            a_is_away = (not a_is_home) and _fast_match(pa_norm, aw_norm) and _fast_match(pb_norm, h_norm)
            if not (a_is_home or a_is_away):
                continue

            if mtype == "moneyline":
                p0, p1 = (pl["p_home"], pl["p_away"]) if a_is_home else (pl["p_away"], pl["p_home"])
            elif mtype == "total":
                p0, p1 = pl["p_over"], pl["p_under"]
            elif mtype == "spread":
                expected_home_line = float(pm["line"]) if a_is_home else -float(pm["line"])
                if abs(expected_home_line - float(pl["line"])) > 1e-6:
                    continue
                p0, p1 = (pl["p_home"], pl["p_away"]) if a_is_home else (pl["p_away"], pl["p_home"])
            elif mtype == "soccer_draw":
                p0 = pl["p_draw"]
                p1 = 1.0 - p0
            elif mtype == "soccer_win":
                if _fast_match(tgt_norm, h_norm):
                    p0 = pl["p_home"]
                elif _fast_match(tgt_norm, aw_norm):
                    p0 = pl["p_away"]
                else:
                    continue
                p1 = 1.0 - p0
            else:
                continue

            if gap < best_gap:
                best_gap = gap
                best_pl = pl
                best_p0, best_p1 = p0, p1

        if best_pl is None:
            continue
        ask0, ask1 = q0["ask"], q1["ask"]
        bid0, bid1 = q0.get("bid"), q1.get("bid")
        matched.append({
            "condition_id": pm["condition_id"],
            "market_id": pm["market_id"],
            "sport": best_pl["sport"],
            "league": best_pl["league"],
            "market_type": mtype,
            "period": period,
            "line": pm["line"],
            "title": pm["title"],
            "o0": pm["o0"],
            "o1": pm["o1"],
            "t0": pm["t0"],
            "t1": pm["t1"],
            "pin_matchup_id": best_pl["matchup_id"],
            "start_ts": best_pl["start_ts"],
            "liq": pm["liq"],
            "pin_p0": best_p0,
            "pin_p1": best_p1,
            "pin_vig": best_pl["vig"],
            "bid0": bid0,
            "ask0": ask0,
            "bid1": bid1,
            "ask1": ask1,
            "edge0_ask": best_p0 - ask0,
            "edge1_ask": best_p1 - ask1,
        })
    return matched


def resolve_finished(http: httpx.Client, store: ClvStore, now: float) -> int:
    """Проставляет реальный исход закрытых матчей через CLOB /markets/{condition_id}."""
    pending = store.pending_to_resolve(now)
    resolved = 0
    for row in pending:
        cid = row["condition_id"]
        try:
            r = http.get(f"{CLOB_BASE}/markets/{cid}")
            if r.status_code != 200:
                continue
            data = r.json()
            winner = None
            for tok in data.get("tokens") or []:
                if tok.get("winner"):
                    winner = str(tok.get("token_id") or tok.get("tokenId") or "").strip()
                    break
            if not winner:
                if data.get("closed") and int(now) - int(row["start_ts"]) > 7 * 86400:
                    store.set_outcome(cid, "void")
                continue
            if winner == row["t0"]:
                store.set_outcome(cid, "0")
                resolved += 1
            elif winner == row["t1"]:
                store.set_outcome(cid, "1")
                resolved += 1
        except Exception:
            continue
    return resolved


_BT_BG_LOCK = threading.Lock()
_BT_BG_RUNNING: set[str] = set()


def _schedule_backtest_refresh(db_file: Path) -> bool:
    """Запускает пересчёт backtest_cache в отдельном фоновом потоке, не блокируя сбор снимков."""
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
            res_m = int(bt.get("resolvedMatches") or 0)
            rw = sqlite3.connect(db_file, timeout=30)
            rw.execute("pragma busy_timeout=15000")
            try:
                rw.execute(
                    """insert into backtest_cache (id, resolved_n, updated_at, payload)
                       values (1, ?, ?, ?)
                       on conflict(id) do update set
                         resolved_n = excluded.resolved_n,
                         updated_at = excluded.updated_at,
                         payload = excluded.payload""",
                    (res_m, time.time(), json.dumps(bt, ensure_ascii=False)),
                )
                rw.commit()
            finally:
                rw.close()
            log.info(
                "pinnacle_clv: фоновый пересчёт backtest_cache завершён за %.1f с (matches=%d)",
                time.time() - t0,
                res_m,
            )
        except Exception:
            log.warning("pinnacle_clv: ошибка фонового пересчёта backtest_cache", exc_info=True)
        finally:
            with _BT_BG_LOCK:
                _BT_BG_RUNNING.discard(key)

    threading.Thread(target=_worker, daemon=True, name="pinnacle-backtest").start()
    return True


def run_once(
    store: ClvStore,
    http: httpx.Client,
    do_resolve: bool = True,
    async_backtest: bool = False,
) -> dict:
    now = time.time()
    pin_lines = fetch_pinnacle_pregame(http, now)
    poly_mkts = fetch_poly_pregame(http)
    tokens = [tok for pm in poly_mkts for tok in (pm["t0"], pm["t1"])]
    quotes = fetch_clob_quotes(http, tokens)
    matched = match_markets(poly_mkts, pin_lines, quotes, now)
    saved = store.record_batch(matched, now)
    resolved = resolve_finished(http, store, now) if do_resolve else 0
    try:
        store.refresh_backtest_cache(now, async_mode=async_backtest)
    except Exception:
        log.warning("pinnacle_clv: не удалось обновить backtest_cache", exc_info=True)
    try:
        with store._connect() as conn:
            conn.execute("pragma wal_checkpoint(PASSIVE)")
    except Exception:
        log.debug("pinnacle_clv: wal_checkpoint skipped", exc_info=True)
    return {"pin_lines": len(pin_lines), "poly_mkts": len(poly_mkts), "matched": saved, "resolved": resolved, "items": matched}


def _agg_returns(entries: list[tuple[float, float]]) -> dict:
    """entries: [(ret, clv), ...] — один элемент = один матч (condition_id)."""
    n = len(entries)
    if n == 0:
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None, "clv": None}
    rets = [e[0] for e in entries]
    clvs = [e[1] for e in entries if e[1] is not None]
    mean = sum(rets) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    return {
        "n": n,
        "wins": sum(1 for r in rets if r > 0),
        "roi": mean,
        "roi_lo": mean - half,
        "clv": (sum(clvs) / len(clvs)) if clvs else None,
    }


def _finite_or_none(value) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def compute_backtest_data(conn: sqlite3.Connection) -> dict:
    """Считает 2/3 подбор -> 1/3 проверка (единица = матч) потоково батчами на кортежах."""
    cur = conn.cursor()
    cur.row_factory = None
    matches = cur.execute(
        """select condition_id, outcome, close_p0, close_p1
           from matches
           where outcome in ('0', '1')
           order by start_ts asc, condition_id asc"""
    ).fetchall()
    total_resolved = len(matches)
    if total_resolved < 6:
        return {
            "resolvedMatches": total_resolved,
            "trainMatches": 0,
            "testMatches": 0,
            "minConfirm": MIN_CONFIRM,
            "ready": False,
            "strategies": [],
        }

    cut = (2 * total_resolved) // 3
    train_n = cut
    test_n = total_resolved - cut

    # Кортеж снимка: (cid, ts, pin_p0, pin_p1, bid0, ask0, bid1, ask1, edge0_ask, edge1_ask, steam0_10m, steam1_10m)
    def sim_value_taker(
        outcome: str,
        close_p0: float | None,
        close_p1: float | None,
        snaps: list[tuple],
        min_edge: float,
        min_steam: float = 0.0,
    ):
        for s in snaps:
            for side_idx in (0, 1):
                edge = s[8 + side_idx]
                steam = s[10 + side_idx] or 0.0
                ask = s[5] if side_idx == 0 else s[7]
                if edge is None or ask is None or ask <= 0.05 or ask >= 0.95:
                    continue
                edge_net = float(edge) - fee_per_share(float(ask), FEE_RATE_SPORTS)
                if edge_net >= min_edge and steam >= min_steam:
                    won = (outcome == str(side_idx))
                    ret = taker_buy_net_return(won, float(ask), FEE_RATE_SPORTS)
                    close_p = close_p0 if side_idx == 0 else close_p1
                    clv = (float(close_p) - float(ask)) if close_p is not None else None
                    return (ret, clv)
        return None

    def sim_pinnacle_maker(
        outcome: str,
        close_p0: float | None,
        close_p1: float | None,
        snaps: list[tuple],
        margin: float = 0.02,
    ):
        order = None  # (side_idx, limit_px, placed_at)
        for s in snaps:
            ts = float(s[1])
            if order is not None and ts > order[2] + 1e-9:
                idx, lim, _placed = order
                b = s[4] if idx == 0 else s[6]
                a = s[5] if idx == 0 else s[7]
                if (a is not None and a <= lim + 1e-9) or (b is not None and b < lim - 1e-9):
                    won = (outcome == str(idx))
                    ret = (1.0 / lim - 1.0) if won else -1.0
                    close_p = close_p0 if idx == 0 else close_p1
                    clv = (float(close_p) - lim) if close_p is not None else None
                    return (ret, clv)
                if s[2 + idx] < lim + 0.01 - 1e-9:
                    order = None
            if order is None:
                best = None
                for idx in (0, 1):
                    pf = s[2 + idx]
                    b = s[4] if idx == 0 else s[6]
                    if pf is None or b is None or pf <= 0.10 or pf >= 0.90:
                        continue
                    lim = int(min(b, pf - margin) * 100 + 1e-6) / 100.0
                    if lim >= 0.05 and (pf - lim) >= margin - 1e-9:
                        if best is None or (pf - lim) > best[0]:
                            best = (pf - lim, idx, lim)
                if best is not None:
                    order = (best[1], best[2], ts)
        return None

    rules = (
        ("value_taker (edge >= 2.0c)", lambda o, c0, c1, sn: sim_value_taker(o, c0, c1, sn, 0.02, 0.0)),
        ("value_taker (edge >= 3.0c)", lambda o, c0, c1, sn: sim_value_taker(o, c0, c1, sn, 0.03, 0.0)),
        ("steam_taker (steam >= 2.5c & edge >= 2.0c)", lambda o, c0, c1, sn: sim_value_taker(o, c0, c1, sn, 0.02, 0.025)),
        ("pinnacle_maker (лимитка PinFair - 2c, консерв.)", lambda o, c0, c1, sn: sim_pinnacle_maker(o, c0, c1, sn, 0.02)),
    )

    tr_all: list[list[tuple[float, float | None]]] = [[] for _ in rules]
    te_all: list[list[tuple[float, float | None]]] = [[] for _ in rules]

    def _eval_match(match_idx: int, outcome: str, close_p0: float | None, close_p1: float | None, snaps: list[tuple]) -> None:
        if not snaps:
            return
        is_train = match_idx < cut
        for r_idx, (_name, fn) in enumerate(rules):
            res = fn(outcome, close_p0, close_p1, snaps)
            if res is not None:
                if is_train:
                    tr_all[r_idx].append(res)
                else:
                    te_all[r_idx].append(res)

    batch_size = 200
    for start in range(0, total_resolved, batch_size):
        batch = matches[start : start + batch_size]
        meta = {
            cid: (start + offset, outcome, close_p0, close_p1)
            for offset, (cid, outcome, close_p0, close_p1) in enumerate(batch)
        }
        part = [m[0] for m in batch]
        ph = ",".join("?" for _ in part)
        cur_cid: str | None = None
        cur_snaps: list[tuple] = []
        for row in cur.execute(
            f"""select condition_id, ts, pin_p0, pin_p1, bid0, ask0, bid1, ask1,
                       edge0_ask, edge1_ask, steam0_10m, steam1_10m
                from snapshots
                where condition_id in ({ph})
                order by condition_id, ts asc""",
            part,
        ):
            rcid = row[0]
            if rcid != cur_cid:
                if cur_cid is not None:
                    m_info = meta.get(cur_cid)
                    if m_info is not None:
                        _eval_match(m_info[0], m_info[1], m_info[2], m_info[3], cur_snaps)
                cur_cid = rcid
                cur_snaps = [row]
            else:
                cur_snaps.append(row)
        if cur_cid is not None:
            m_info = meta.get(cur_cid)
            if m_info is not None:
                _eval_match(m_info[0], m_info[1], m_info[2], m_info[3], cur_snaps)

    def _clean(block: dict) -> dict:
        return {
            "n": int(block["n"]),
            "wins": int(block["wins"]),
            "roi": _finite_or_none(block["roi"]),
            "roi_lo": _finite_or_none(block["roi_lo"]),
            "clv": _finite_or_none(block["clv"]),
        }

    strategies = []
    for r_idx, (name, _fn) in enumerate(rules):
        tr_e = tr_all[r_idx]
        te_e = te_all[r_idx]
        tr = _clean(_agg_returns(tr_e))
        te = _clean(_agg_returns(te_e))
        tr_ok = tr["n"] >= MIN_CONFIRM and tr["roi_lo"] is not None and tr["roi_lo"] > 0
        te_ok = te["n"] >= MIN_CONFIRM and te["roi_lo"] is not None and te["roi_lo"] > 0
        # Ориентир в долларах: старт 100 $, флэт 2 $ на матч
        bank_all = round(100.0 + sum(2.0 * r[0] for r in (tr_e + te_e)), 2)
        bank_test = round(100.0 + sum(2.0 * r[0] for r in te_e), 2)
        strategies.append({
            "name": name,
            "train": tr,
            "test": te,
            "bank100All": bank_all,
            "bank100Test": bank_test,
            "confirmed": bool(tr_ok and te_ok),
            "status": "ПОДТВЕРЖДЕНА" if (tr_ok and te_ok) else "ЭКСПЕРИМЕНТАЛЬНАЯ",
        })

    return {
        "resolvedMatches": total_resolved,
        "trainMatches": train_n,
        "testMatches": test_n,
        "minConfirm": MIN_CONFIRM,
        "ready": True,
        "strategies": strategies,
    }


def _paper_summary_conn(conn: sqlite3.Connection) -> dict:
    tables = {r[0] for r in conn.execute("select name from sqlite_master where type = 'table'")}
    if "paper_account" not in tables or "paper_bets" not in tables:
        now_iso = _now_iso()
        return {
            "start": START_CASH,
            "cash": START_CASH,
            "equity": START_CASH,
            "stake": 2.0,
            "closedPnl": 0.0,
            "openPnl": 0.0,
            "wins": 0,
            "losses": 0,
            "avgClv": None,
            "perf": compute_perf(START_CASH, 0.0, now_iso),
            "open": [],
            "closed": [],
            "curve": [{"observed_at": now_iso, "equity": START_CASH}],
        }
    acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
    cash = float(acc["cash"]) if acc else START_CASH
    started_at = acc["started_at"] if acc else _now_iso()
    opened_rows = conn.execute(
        "select * from paper_bets where status = 'open' order by opened_at desc"
    ).fetchall()
    closed_all = conn.execute(
        """select * from paper_bets
           where status = 'closed' and closed_at is not null
           order by closed_at asc, condition_id asc"""
    ).fetchall()

    open_list = []
    open_val = 0.0
    open_pnl = 0.0
    for r in opened_rows:
        item = dict(r)
        mk = float(item["mark"]) if item["mark"] is not None else float(item["entry_px"])
        val = float(item["shares"]) * mk
        fee = float(item.get("fee") or 0.0)
        pnl = val - float(item["stake"]) - fee
        open_val += val
        open_pnl += pnl
        item["value"] = round(val, 2)
        item["pnl"] = round(pnl, 2)
        item["edgeEntry"] = round(float(item["pin_fair_entry"]) - float(item["entry_px"]), 4)
        open_list.append(item)

    equity = cash + open_val
    running = START_CASH
    curve = [{"observed_at": started_at, "equity": START_CASH}]
    wins = losses = 0
    clvs = []
    closed_pnl = 0.0
    for r in closed_all:
        p = float(r["pnl"] or 0.0)
        closed_pnl += p
        running += p
        if p > 0:
            wins += 1
        else:
            losses += 1
        if r["clv"] is not None and math.isfinite(float(r["clv"])):
            clvs.append(float(r["clv"]))
        curve.append({"observed_at": r["closed_at"], "equity": round(running, 2)})
    curve.append({"observed_at": _now_iso(), "equity": round(equity, 2)})

    closed_recent = [dict(r) for r in reversed(closed_all[-30:])]
    return {
        "start": START_CASH,
        "cash": round(cash, 2),
        "equity": round(equity, 2),
        "stake": _cents(max(MIN_STAKE, equity * PAPER_STAKE_PCT)),
        "closedPnl": round(closed_pnl, 2),
        "openPnl": round(open_pnl, 2),
        "feesPaid": round(sum(float(r["fee"] or 0.0) for r in list(opened_rows) + list(closed_all)), 4),
        "wins": wins,
        "losses": losses,
        "avgClv": round(sum(clvs) / len(clvs), 4) if clvs else None,
        "perf": compute_perf(START_CASH, equity - START_CASH, started_at),
        "open": open_list,
        "closed": closed_recent,
        "curve": curve,
    }


def dashboard_summary(path: Path | None = None) -> dict:
    """Снимок для веб-дашборда /pinnacle (строго read-only, с TTL-кэшем 30 с)."""
    target = path or db_path()
    cache_key = str(target.resolve())
    now = time.time()
    cached = _SUMMARY_CACHE.get(cache_key)
    if cached is not None and (now - cached[0]) < SUMMARY_CACHE_TTL:
        return cached[1]
    with _SUMMARY_LOCK:
        now = time.time()
        cached = _SUMMARY_CACHE.get(cache_key)
        if cached is not None and (now - cached[0]) < SUMMARY_CACHE_TTL:
            return cached[1]
        data = _dashboard_summary_uncached(target, now)
        _SUMMARY_CACHE[cache_key] = (time.time(), data)
        return data


def _dashboard_summary_uncached(target: Path, now: float) -> dict:
    if not target.exists():
        return {
            "online": False,
            "lastTs": None,
            "ageSec": None,
            "totalMatches": 0,
            "activeMatches": 0,
            "resolvedMatches": 0,
            "totalSnapshots": 0,
            "bySport": [],
            "liveEdges": [],
            "steamMoves": [],
            "recentResolved": [],
            "backtest": {"resolvedMatches": 0, "trainMatches": 0, "testMatches": 0, "minConfirm": MIN_CONFIRM, "ready": False, "strategies": []},
            "paper": {
                "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "stake": 2.0,
                "closedPnl": 0.0, "openPnl": 0.0, "wins": 0, "losses": 0, "avgClv": None,
                "open": [], "closed": [], "curve": [{"observed_at": _now_iso(), "equity": START_CASH}],
            },
        }
    conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=5000")
    try:
        tot_m = int(conn.execute("select count(*) from matches").fetchone()[0])
        res_m = int(conn.execute("select count(*) from matches where outcome in ('0','1')").fetchone()[0])
        act_m = int(conn.execute("select count(*) from matches where outcome is null and start_ts > ?", (int(now),)).fetchone()[0])
        tot_s = int(conn.execute("select coalesce(max(id), 0) from snapshots").fetchone()[0])
        last_ts = conn.execute("select max(ts) from snapshots").fetchone()[0]
        age_sec = None if last_ts is None else max(0.0, round(now - float(last_ts), 1))

        by_sport = [
            {
                "sport": r["sport"],
                "total": int(r["total"]),
                "active": int(r["active"]),
                "resolved": int(r["resolved"]),
            }
            for r in conn.execute(
                """select sport,
                          count(*) as total,
                          sum(case when outcome is null and start_ts > ? then 1 else 0 end) as active,
                          sum(case when outcome in ('0','1') then 1 else 0 end) as resolved
                   from matches
                   group by sport
                   order by total desc""",
                (int(now),),
            ).fetchall()
        ]

        # Текущие живые перекосы по всем активным pre-game матчам (через индекс snap_cid_ts_idx без full-scan)
        latest_rows = conn.execute(
            """select m.condition_id, m.sport, m.league, m.market_type, m.line, m.title, m.o0, m.o1, m.liq, m.start_ts,
                      s.ts, s.pin_p0, s.pin_p1, s.pin_vig, s.bid0, s.ask0, s.bid1, s.ask1,
                      s.edge0_ask, s.edge1_ask, s.steam0_10m, s.steam1_10m
               from matches m
               join snapshots s on s.id = (
                 select s2.id from snapshots s2
                 where s2.condition_id = m.condition_id
                 order by s2.ts desc, s2.id desc
                 limit 1
               )
               where m.outcome is null and m.start_ts > ?
               order by max(ifnull(s.edge0_ask, -9), ifnull(s.edge1_ask, -9)) desc
               limit 80""",
            (int(now),),
        ).fetchall()

        live_edges = []
        for r in latest_rows:
            e0 = r["edge0_ask"] if r["edge0_ask"] is not None else -9.0
            e1 = r["edge1_ask"] if r["edge1_ask"] is not None else -9.0
            idx = 0 if e0 >= e1 else 1
            pin_p = float(r[f"pin_p{idx}"])
            bid = _finite_or_none(r[f"bid{idx}"])
            ask = _finite_or_none(r[f"ask{idx}"])
            edge_ask = _finite_or_none(e0 if idx == 0 else e1)
            edge_bid = None if bid is None else round(pin_p - bid, 4)
            steam = _finite_or_none(r[f"steam{idx}_10m"]) or 0.0
            live_edges.append({
                "sport": r["sport"],
                "league": r["league"],
                "marketType": r["market_type"],
                "line": r["line"],
                "title": r["title"],
                "pick": r[f"o{idx}"],
                "pinFair": round(pin_p, 4),
                "vig": round(float(r["pin_vig"] or 0), 4),
                "bid": bid,
                "ask": ask,
                "askEdge": None if edge_ask is None else round(edge_ask, 4),
                "bidEdge": edge_bid,
                "steam10m": round(steam, 4),
                "liq": round(float(r["liq"] or 0), 0),
                "startTs": int(r["start_ts"]),
                "ts": float(r["ts"]),
            })

        # Крупнейшие недавние стим-движения Pinnacle (за последние 6 часов, |steam_10m| >= 1.5c)
        steam_rows = conn.execute(
            """select m.sport, m.market_type, m.title, m.o0, m.o1, m.liq,
                      s.ts, s.pin_p0, s.pin_p1, s.ask0, s.ask1,
                      s.edge0_ask, s.edge1_ask, s.steam0_10m, s.steam1_10m
               from snapshots s
               join matches m on m.condition_id = s.condition_id
               where s.ts >= ?
                 and max(abs(ifnull(s.steam0_10m, 0)), abs(ifnull(s.steam1_10m, 0))) >= 0.015
               order by s.ts desc
               limit 30""",
            (now - 6 * 3600,),
        ).fetchall()
        steam_moves = []
        seen_st = set()
        for r in steam_rows:
            s0 = float(r["steam0_10m"] or 0)
            s1 = float(r["steam1_10m"] or 0)
            idx = 0 if abs(s0) >= abs(s1) else 1
            key = (r["title"], idx)
            if key in seen_st:
                continue
            seen_st.add(key)
            steam_moves.append({
                "sport": r["sport"],
                "marketType": r["market_type"],
                "title": r["title"],
                "pick": r[f"o{idx}"],
                "steam10m": round(s0 if idx == 0 else s1, 4),
                "pinFair": round(float(r[f"pin_p{idx}"]), 4),
                "ask": _finite_or_none(r[f"ask{idx}"]),
                "askEdge": _finite_or_none(r[f"edge{idx}_ask"]),
                "liq": round(float(r["liq"] or 0), 0),
                "ts": float(r["ts"]),
            })

        # Недавно закрытые матчи с исходом (сначала отбираем 30 матчей, затем best_edge только по ним)
        resolved_rows = conn.execute(
            """with top30 as (
                 select condition_id, sport, market_type, title, o0, o1, outcome,
                        close_p0, close_p1, resolved_at, start_ts
                 from matches
                 where outcome in ('0', '1')
                 order by resolved_at desc, start_ts desc
                 limit 30
               )
               select m.sport, m.market_type, m.title, m.o0, m.o1, m.outcome,
                      m.close_p0, m.close_p1, m.resolved_at, m.start_ts,
                      (select max(max(ifnull(s.edge0_ask, -9), ifnull(s.edge1_ask, -9)))
                       from snapshots s where s.condition_id = m.condition_id) as best_edge
               from top30 m"""
        ).fetchall()
        recent_resolved = [
            {
                "sport": r["sport"],
                "marketType": r["market_type"],
                "title": r["title"],
                "winner": r["o0"] if r["outcome"] == "0" else r["o1"],
                "closePin": round(float(r["close_p0"] if r["outcome"] == "0" else r["close_p1"]), 4)
                if r["close_p0"] is not None else None,
                "bestEdge": _finite_or_none(r["best_edge"]),
                "resolvedAt": r["resolved_at"],
                "startTs": int(r["start_ts"]),
            }
            for r in resolved_rows
        ]

        backtest = None
        try:
            bc_row = conn.execute("select payload from backtest_cache where id = 1").fetchone()
            if bc_row is not None and bc_row["payload"]:
                backtest = json.loads(bc_row["payload"])
        except sqlite3.OperationalError:
            backtest = None
        if backtest is None:
            if tot_s <= 50_000:
                backtest = compute_backtest_data(conn)
            else:
                backtest = {
                    "resolvedMatches": res_m,
                    "trainMatches": int(res_m * 2 / 3),
                    "testMatches": res_m - int(res_m * 2 / 3),
                    "minConfirm": MIN_CONFIRM,
                    "ready": False,
                    "strategies": [],
                }
        paper = _paper_summary_conn(conn)
        return {
            "online": bool(age_sec is not None and age_sec <= 180),
            "lastTs": last_ts,
            "ageSec": age_sec,
            "totalMatches": tot_m,
            "activeMatches": act_m,
            "resolvedMatches": res_m,
            "totalSnapshots": tot_s,
            "bySport": by_sport,
            "liveEdges": live_edges,
            "steamMoves": steam_moves,
            "recentResolved": recent_resolved,
            "backtest": backtest,
            "paper": paper,
        }
    finally:
        conn.close()


def eval_backtest(store: ClvStore) -> None:
    """Офлайн-бэктест по накопленным pre-game снимкам: отсечка 2/3 -> 1/3, единица = матч."""
    with store._connect(readonly=True) as conn:
        data = compute_backtest_data(conn)

    print(f"=== Бэктест Pinnacle <-> Polymarket (read-only: {store.path}) ===")
    print(f"Закрытых матчей с исходом: {data['resolvedMatches']}")
    if not data["ready"]:
        print("Недостаточно закрытых матчей для отсечки 2/3 -> 1/3. Нужен дальнейший сбор (минимум 30 матчей на проверке).")
        return

    def _p(v):
        return "—" if (v is None or not math.isfinite(v)) else f"{v * 100:+.2f}%"

    for st in data["strategies"]:
        tr, te = st["train"], st["test"]
        print(f"\n  [{st['name']}]")
        print(f"    Подбор  (2/3, матчей {data['trainMatches']}): n={tr['n']} (win={tr['wins']}), CLV={_p(tr['clv'])}, ROI={_p(tr['roi'])}, roi_lo={_p(tr['roi_lo'])}")
        print(f"    Проверка(1/3, матчей {data['testMatches']}): n={te['n']} (win={te['wins']}), CLV={_p(te['clv'])}, ROI={_p(te['roi'])}, roi_lo={_p(te['roi_lo'])}")
        print(f"    Статус: {st['status']}")


def print_status(store: ClvStore) -> None:
    with store._connect(readonly=True) as conn:
        tot_m = conn.execute("select count(*) from matches").fetchone()[0]
        res_m = conn.execute("select count(*) from matches where outcome in ('0','1')").fetchone()[0]
        tot_s = conn.execute("select coalesce(max(id), 0) from snapshots").fetchone()[0]
        by_sport = conn.execute(
            "select sport, market_type, count(*), count(outcome) from matches group by 1, 2 order by 3 desc"
        ).fetchall()
        latest = conn.execute(
            """select m.sport, m.market_type, m.title, m.o0, m.o1, m.liq,
                      s.ts, s.pin_p0, s.pin_p1, s.bid0, s.ask0, s.bid1, s.ask1,
                      s.edge0_ask, s.edge1_ask, s.steam0_10m, s.steam1_10m
               from matches m
               join snapshots s on s.id = (
                 select s2.id from snapshots s2
                 where s2.condition_id = m.condition_id
                 order by s2.ts desc, s2.id desc
                 limit 1
               )
               where m.outcome is null
               order by max(ifnull(s.edge0_ask, -9), ifnull(s.edge1_ask, -9)) desc
               limit 15"""
        ).fetchall()
    print(f"=== Статус Pinnacle <-> Polymarket CLV ({store.path}) ===")
    print(f"Матчей в базе: {tot_m} (закрыто с исходом: {res_m}), снимков: {tot_s}")
    if by_sport:
        print("По видам спорта:", [(r[0], r[1], r[2], f"res={r[3]}") for r in by_sport])
    if latest:
        print("\nТоп текущих перекосов (ask edge):")
        for r in latest[:10]:
            e0, e1 = r["edge0_ask"] or -9, r["edge1_ask"] or -9
            idx = 0 if e0 >= e1 else 1
            pick = r[f"o{idx}"]
            edge = e0 if idx == 0 else e1
            st = (r[f"steam{idx}_10m"] or 0.0) * 100
            print(
                f"  [{r['sport']:10s}/{r['market_type']:9s}] edge={edge*100:+5.2f}c (steam10m={st:+4.1f}c) | "
                f"Pin={r[f'pin_p{idx}']:.3f} vs Poly {r[f'bid{idx}'] or 0:.3f}/{r[f'ask{idx}'] or 0:.3f} | "
                f"liq=${r['liq']:,.0f} | {pick} ({r['title'][:42]})"
            )


def _self_check() -> None:
    import tempfile

    # 1. Де-виг и конвертация американских коэффициентов
    assert abs(american_to_prob(-110) - 110 / 210) < 1e-9
    assert abs(american_to_prob(+150) - 100 / 250) < 1e-9
    probs, vig = devig_probs([0.5238, 0.5238])
    assert abs(probs[0] - 0.5) < 1e-6 and abs(vig - 0.0476) < 1e-4

    # 2. Сопоставление имён команд/игроков
    assert match_team("Knicks", "New York Knicks")
    assert match_team("LGD Gaming", "LGD Gaming")
    assert match_team("Team Liquid", "Liquid")
    assert match_team("Tin Chen", "Tin Chen")
    assert not match_team("John Smith", "Mike Smith")
    assert not match_team("Boston Celtics", "Atlanta Hawks")
    assert not match_team("NEC", "NEC Women")
    assert not match_team("Real Sociedad", "Real Sociedad B")

    # 3. Парсинг рынков Polymarket (O/U, Spread, H2H, Game 1)
    ev = {"title": "Celtics vs. Hawks", "endDate": "2026-12-11T05:00:00Z"}
    ou_m = {
        "id": "1", "conditionId": "c_ou", "active": True, "closed": False, "liquidityNum": 5000,
        "question": "Celtics vs. Hawks: O/U 218.5", "outcomes": '["Over", "Under"]', "clobTokenIds": '["T1", "T2"]',
    }
    p_ou = parse_poly_market(ev, ou_m, "nba")
    assert p_ou is not None and p_ou["market_type"] == "total" and p_ou["line"] == 218.5

    sp_m = {
        "id": "2", "conditionId": "c_sp", "active": True, "closed": False, "liquidityNum": 5000,
        "question": "Spread: Celtics (-4.5)", "outcomes": '["Celtics", "Hawks"]', "clobTokenIds": '["T3", "T4"]',
    }
    p_sp = parse_poly_market(ev, sp_m, "nba")
    assert p_sp is not None and p_sp["market_type"] == "spread" and p_sp["line"] == -4.5

    # 4. Хранилище + стим + бэктест 2/3 -> 1/3
    folder = Path(tempfile.mkdtemp())
    store = ClvStore(folder / "clv.sqlite")
    base_ts = 1_700_000_000
    for i in range(12):
        cid = f"c{i}"
        item_pre = {
            "condition_id": cid, "market_id": f"m{i}", "sport": "esports", "league": "CS2",
            "market_type": "moneyline", "period": 0, "line": None, "title": f"A vs B {i}",
            "o0": "A", "o1": "B", "t0": f"T0_{i}", "t1": f"T1_{i}", "pin_matchup_id": 100 + i,
            "start_ts": base_ts + i * 3600 + 7200, "liq": 10000,
            "pin_p0": 0.52, "pin_p1": 0.48, "pin_vig": 0.04,
            "bid0": 0.50, "ask0": 0.52, "bid1": 0.48, "ask1": 0.50,
            "edge0_ask": 0.00, "edge1_ask": -0.02,
        }
        store.record_batch([item_pre], base_ts + i * 3600)
        item = dict(item_pre, pin_p0=0.56, pin_p1=0.44, edge0_ask=0.04, edge1_ask=-0.06)
        store.record_batch([item], base_ts + i * 3600 + 120)
        store.set_outcome(cid, "0" if i % 2 == 0 else "1")
    with store._connect(readonly=True) as conn:
        assert conn.execute("select count(*) from matches").fetchone()[0] == 12
        assert conn.execute("select count(*) from snapshots").fetchone()[0] == 24
        assert conn.execute("select count(*) from paper_bets where trigger = 'steam_2c'").fetchone()[0] == 12
        assert float(conn.execute("select sum(fee) from paper_bets").fetchone()[0]) > 0.0
    summary = dashboard_summary(store.path)
    assert summary["totalMatches"] == 12 and summary["resolvedMatches"] == 12
    assert summary["backtest"]["ready"] and len(summary["backtest"]["strategies"]) == 4
    assert "bank100All" in summary["backtest"]["strategies"][0]
    assert summary["paper"]["wins"] == 6 and summary["paper"]["losses"] == 6
    assert summary["paper"]["equity"] > START_CASH - 5.0
    json.dumps(summary, allow_nan=False)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Бумажный сканер и бэктестер Pinnacle <-> Polymarket CLV")
    parser.add_argument("cmd", nargs="?", default="status", choices=("collect", "once", "status", "backtest"))
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()

    if args.self_check:
        _self_check()
        print("pinnacle_clv ok")
        return

    store = ClvStore()
    if args.cmd == "status":
        print_status(store)
        return
    if args.cmd == "backtest":
        eval_backtest(store)
        return

    http = httpx.Client(timeout=15.0, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False)
    if args.cmd == "once":
        res = run_once(store, http, do_resolve=True)
        print(f"Скан выполнен: Pinnacle={res['pin_lines']} линий, Polymarket={res['poly_mkts']} рынков, сматчено={res['matched']}, закрыто={res['resolved']}")
        print_status(store)
        return

    # Фоновый сбор collect (раз в 60 с, резолв раз в 15 мин; живые ордера не ставятся)
    log.info("старт сборщика Pinnacle <-> Polymarket (read-only/paper, база %s)", store.path)
    last_resolve = 0.0
    while True:
        t0 = time.time()
        do_res = (t0 - last_resolve) >= RESOLVE_INTERVAL
        try:
            res = run_once(store, http, do_resolve=do_res, async_backtest=True)
            if do_res:
                last_resolve = t0
            log.info(
                "цикл: pinnacle=%d, poly=%d, сматчено=%d, закрыто=%d",
                res["pin_lines"], res["poly_mkts"], res["matched"], res["resolved"],
            )
        except Exception:
            log.warning("ошибка цикла pinnacle_clv", exc_info=True)
        elapsed = time.time() - t0
        time.sleep(max(5.0, POLL_INTERVAL - elapsed))


if __name__ == "__main__":
    main()
