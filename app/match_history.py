"""История и бэктест матчевых футбольных рынков Polymarket «Will X win on <дата>?».

Источники:
  - Gamma `/events/keyset?tag_slug=soccer&closed=true&order=volume&ascending=false` — события-матчи
    из трёх рынков (две команды «win on» + ничья);
  - Data API v2 `/v2/prices-history?token_id=<yes_token>&interval=max` — точки цены YES (~12-часовые).

База: data/match_history.sqlite (read-only для бэктеста, пишется только collect).

Команды:
  python -m app.match_history collect [--pages N] [--min-vol X]
  python -m app.match_history backtest
  python -m app.match_history status
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    from app.poly_fees import FEE_RATE_HIGH
except ImportError:
    from poly_fees import FEE_RATE_HIGH

log = logging.getLogger("match_history")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
DATA_API = "https://data-api.polymarket.com"
HTTP_TIMEOUT = 25.0

HISTORY_KEEP_SEC = 7 * 86400
BAND_LO = 0.55
BAND_HI = 0.65
ENTRY_HOURS_BEFORE = 24.0
DEFAULT_FEE = FEE_RATE_HIGH

SCHEMA_SQL = """
create table if not exists events (
  slug text primary key,
  title text not null,
  end_ts integer not null,
  event_id text,
  collected_at text not null
);
create table if not exists markets (
  condition_id text primary key,
  event_slug text not null,
  question text not null,
  team text not null,
  yes_token text not null,
  no_token text not null,
  outcome_yes integer not null,
  fee_rate real not null default 0.05,
  volume real not null default 0,
  end_ts integer not null
);
create index if not exists mh_markets_event_idx on markets(event_slug);
create table if not exists price_points (
  condition_id text not null,
  ts integer not null,
  price real not null,
  primary key (condition_id, ts)
);
"""


def db_path() -> Path:
    raw = (os.environ.get("MATCH_HISTORY_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "match_history.sqlite"
    return ROOT / "data" / "match_history.sqlite"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


def _as_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            out = json.loads(value)
        except ValueError:
            return []
        return out if isinstance(out, list) else []
    return []


def _iso_ts(value: str | None) -> int | None:
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def connect(path: Path | None = None, readonly: bool = False) -> sqlite3.Connection:
    p = Path(path) if path is not None else db_path()
    if readonly:
        conn = sqlite3.connect(f"file:{p.resolve().as_posix()}?mode=ro", uri=True, timeout=15)
    else:
        p.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(p, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout=10000")
    if not readonly:
        conn.execute("pragma journal_mode=wal")
        conn.execute("pragma synchronous=normal")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)


def parse_match_event(ev: dict[str, Any]) -> dict[str, Any] | None:
    """Событие-матч: ровно 3 закрытых рынка (2 «win on» + ничья) с исходами."""
    if not isinstance(ev, dict):
        return None
    markets = ev.get("markets") or []
    if len(markets) != 3:
        return None
    win = [m for m in markets if " win on " in str(m.get("question") or "").lower()]
    draw = [m for m in markets if " end in a draw" in str(m.get("question") or "").lower()]
    if len(win) != 2 or len(draw) != 1:
        return None
    end_ts = _iso_ts(ev.get("endDate"))
    if end_ts is None:
        return None
    teams = []
    for m in win:
        outcomes = [str(x) for x in _as_list(m.get("outcomes"))]
        if [o.lower() for o in outcomes] != ["yes", "no"]:
            return None
        prices = _as_list(m.get("outcomePrices"))
        if len(prices) != 2:
            return None
        yes_p = _finite(prices[0])
        if yes_p is None:
            return None
        tokens = _as_list(m.get("clobTokenIds"))
        if len(tokens) != 2:
            return None
        q = str(m.get("question") or "")
        team = q[len("Will "):].split(" win on ")[0].strip() if q.startswith("Will ") else q
        fee = _finite((m.get("feeSchedule") or {}).get("rate"))
        teams.append({
            "condition_id": str(m.get("conditionId") or ""),
            "question": q,
            "team": team,
            "yes_token": str(tokens[0]),
            "no_token": str(tokens[1]),
            "outcome_yes": bool(yes_p >= 0.99),
            "fee_rate": fee if fee is not None else DEFAULT_FEE,
            "volume": _finite(m.get("volumeNum")) or 0.0,
            "end_ts": end_ts,
        })
    if not all(t["condition_id"] for t in teams):
        return None
    return {
        "slug": str(ev.get("slug") or ""),
        "title": str(ev.get("title") or ev.get("slug") or ""),
        "end_ts": end_ts,
        "event_id": str(ev.get("id") or ""),
        "markets": teams,
    }


def fetch_matchday_events(max_pages: int = 30, min_vol: float = 0.0) -> list[dict[str, Any]]:
    """События-матчи через keyset-пагинацию Gamma по объёму."""
    out: dict[str, dict[str, Any]] = {}
    cursor: str | None = None
    with httpx.Client(timeout=HTTP_TIMEOUT, trust_env=False) as http:
        for page in range(max_pages):
            params: dict[str, Any] = {
                "tag_slug": "soccer", "closed": "true", "limit": 100,
                "order": "volume", "ascending": "false",
            }
            if cursor:
                params["after_cursor"] = cursor
            try:
                r = http.get(f"{GAMMA_BASE}/events/keyset", params=params)
            except Exception as exc:
                log.warning("gamma keyset page %d: %s", page, exc)
                break
            if r.status_code != 200:
                log.warning("gamma keyset -> %s", r.status_code)
                break
            data = r.json()
            events = data.get("events") or []
            for ev in events:
                parsed = parse_match_event(ev)
                if parsed is None:
                    continue
                if min_vol > 0 and max(m["volume"] for m in parsed["markets"]) < min_vol:
                    continue
                out[parsed["slug"]] = parsed
            cursor = data.get("next_cursor")
            if not events or not cursor:
                break
    return list(out.values())


def fetch_history(http: httpx.Client, token_id: str) -> list[tuple[int, float]]:
    try:
        r = http.get(f"{DATA_API}/v2/prices-history", params={"token_id": token_id, "interval": "max"})
    except Exception as exc:
        log.warning("history %s: %s", token_id[:12], exc)
        return []
    if r.status_code != 200:
        return []
    try:
        data = r.json()
    except Exception:
        return []
    out = []
    for p in data.get("data") or []:
        ts = p.get("timestamp")
        px = _finite(p.get("price"))
        if ts is None or px is None:
            continue
        out.append((int(ts), float(px)))
    return out


def collect(max_pages: int = 30, min_vol: float = 0.0, workers: int = 8,
            path: Path | None = None) -> dict[str, Any]:
    conn = connect(path)
    init_db(conn)
    try:
        known = {r[0] for r in conn.execute("select condition_id from markets")}
        events = [e for e in fetch_matchday_events(max_pages=max_pages, min_vol=min_vol)
                  if any(m["condition_id"] not in known for m in e["markets"])]
        log.info("новых событий-матчей: %d", len(events))
        now_iso = _now_iso()
        new_points = 0
        done = 0
        with conn:
            for ev in events:
                conn.execute(
                    "insert or ignore into events(slug, title, end_ts, event_id, collected_at) values (?, ?, ?, ?, ?)",
                    (ev["slug"], ev["title"], ev["end_ts"], ev["event_id"], now_iso),
                )
        todo = [(ev["slug"], ev["end_ts"], m) for ev in events for m in ev["markets"]
                if m["condition_id"] not in known]
        log.info("к сбору истории: рынков %d", len(todo))
        with ThreadPoolExecutor(max_workers=max(2, workers)) as pool:
            def task(item):
                slug, end_ts, m = item
                with httpx.Client(timeout=HTTP_TIMEOUT, trust_env=False) as h:
                    return item, fetch_history(h, m["yes_token"])

            futures = [pool.submit(task, it) for it in todo]
            for fut in as_completed(futures):
                item, points = fut.result()
                slug, end_ts, m = item
                cutoff = end_ts - HISTORY_KEEP_SEC
                rows = [(m["condition_id"], ts, px) for ts, px in points if ts >= cutoff]
                with conn:
                    conn.execute(
                        """insert or ignore into markets(condition_id, event_slug, question, team, yes_token,
                               no_token, outcome_yes, fee_rate, volume, end_ts)
                           values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (m["condition_id"], slug, m["question"], m["team"], m["yes_token"],
                         m["no_token"], 1 if m["outcome_yes"] else 0, m["fee_rate"], m["volume"], m["end_ts"]),
                    )
                    conn.executemany(
                        "insert or ignore into price_points(condition_id, ts, price) values (?, ?, ?)",
                        rows,
                    )
                new_points += len(rows)
                done += 1
                if done % 250 == 0:
                    log.info("история: %d/%d рынков, точек %d", done, len(todo), new_points)
        return {"events": len(events), "markets": len(todo), "points": new_points}
    finally:
        conn.close()


def _stats(rets: list[float]) -> dict[str, Any]:
    n = len(rets)
    if n < 2:
        return {"n": n, "wins": sum(1 for x in rets if x > 0), "roi": None, "roi_lo": None}
    mean = sum(rets) / n
    sd = (sum((x - mean) ** 2 for x in rets) / (n - 1)) ** 0.5
    se = sd / (n ** 0.5)
    return {
        "n": n,
        "wins": sum(1 for x in rets if x > 0),
        "winrate": round(sum(1 for x in rets if x > 0) / n, 4),
        "roi": round(mean, 4),
        "roi_lo": round(mean - 1.96 * se, 4),
        "roi_hi": round(mean + 1.96 * se, 4),
        "se": round(se, 4),
        "t": round(mean / se, 2) if se > 0 else None,
    }


def load_market_rows(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = []
    for m in conn.execute("select * from markets order by end_ts asc, condition_id asc"):
        pts = [(int(r[0]), float(r[1])) for r in conn.execute(
            "select ts, price from price_points where condition_id = ? order by ts asc", (m["condition_id"],))]
        d = dict(m)
        d["points"] = pts
        rows.append(d)
    return rows


def entry_point(points: list[tuple[int, float]], end_ts: int, hours_before: float) -> tuple[int, float] | None:
    target = int(end_ts - hours_before * 3600)
    best = None
    for ts, px in points:
        if ts <= target:
            best = (ts, px)
        else:
            break
    return best


def backtest_rows(rows: list[dict[str, Any]], hours_before: float = ENTRY_HOURS_BEFORE,
                  lo: float = BAND_LO, hi: float = BAND_HI, half_spread: float = 0.005,
                  one_per_event: bool = True) -> list[dict[str, Any]]:
    """Ставки «фаворит в [lo, hi)» за hours_before до конца. Одна ставка на событие-матч."""
    bets = []
    for r in rows:
        pt = entry_point(r["points"], int(r["end_ts"]), hours_before)
        if pt is None:
            continue
        _ts, p = pt
        if p <= 0 or p >= 1 or p == 0.5:
            continue
        fav_yes = p >= 0.5
        fav_price = p if fav_yes else 1.0 - p
        if not (lo <= fav_price < hi):
            continue
        won = (bool(r["outcome_yes"]) == fav_yes)
        ask = min(0.999, fav_price + half_spread)
        fee = float(r["fee_rate"] or 0.0)
        cost = ask + fee * ask * (1 - ask)
        ret = (1.0 / cost - 1.0) if won else -1.0
        bets.append({
            "condition_id": r["condition_id"],
            "event_slug": r["event_slug"],
            "question": r["question"],
            "team": r["team"],
            "end_ts": int(r["end_ts"]),
            "entry_ts": pt[0],
            "price": round(p, 4),
            "fav_price": round(fav_price, 4),
            "side": "YES" if fav_yes else "NO",
            "won": won,
            "ret": round(ret, 5),
            "fee_rate": fee,
        })
    if one_per_event:
        best: dict[str, dict[str, Any]] = {}
        for b in bets:
            cur = best.get(b["event_slug"])
            if cur is None or b["fav_price"] > cur["fav_price"]:
                best[b["event_slug"]] = b
        bets = list(best.values())
    bets.sort(key=lambda b: (b["end_ts"], b["condition_id"]))
    return bets


def report(rows: list[dict[str, Any]], hours_before: float = ENTRY_HOURS_BEFORE) -> dict[str, Any]:
    bets = backtest_rows(rows, hours_before=hours_before)
    n = len(bets)
    cut = (2 * n) // 3
    train = [b["ret"] for b in bets[:cut]]
    test = [b["ret"] for b in bets[cut:]]
    out = {
        "hours_before": hours_before,
        "band": [BAND_LO, BAND_HI],
        "total": _stats([b["ret"] for b in bets]),
        "train": _stats(train),
        "test": _stats(test),
        "events": len({b["event_slug"] for b in bets}),
        "days": len({datetime.fromtimestamp(b["end_ts"], timezone.utc).date() for b in bets}),
        "by_band": {},
        "by_side": {},
        "by_time": {},
    }
    for lo, hi in ((0.55, 0.60), (0.60, 0.65)):
        sub = [b["ret"] for b in backtest_rows(rows, hours_before=hours_before, lo=lo, hi=hi)]
        out["by_band"][f"{lo:.2f}-{hi:.2f}"] = _stats(sub)
    for side in ("YES", "NO"):
        sub = [b["ret"] for b in bets if b["side"] == side]
        out["by_side"][side] = _stats(sub)
    for hb in (12, 24, 36, 48, 72):
        sub = [b["ret"] for b in backtest_rows(rows, hours_before=hb)]
        out["by_time"][str(hb)] = _stats(sub)
    # Разбивка по турнирам/лигам и по месяцам закрытия.
    by_league: dict[str, list[float]] = {}
    by_month: dict[str, list[float]] = {}
    for b in bets:
        prefix = b["event_slug"].split("-")[0]
        by_league.setdefault(prefix, []).append(b["ret"])
        month = datetime.fromtimestamp(b["end_ts"], timezone.utc).strftime("%Y-%m")
        by_month.setdefault(month, []).append(b["ret"])
    out["by_league"] = {k: _stats(v) for k, v in sorted(by_league.items(), key=lambda kv: -len(kv[1]))}
    out["by_month"] = {k: _stats(v) for k, v in sorted(by_month.items())}
    # Контроль: коридоры вне рабочего (0.50–0.55 и 0.65–0.80) при том же входе.
    ctrl = []
    for r in rows:
        pt = entry_point(r["points"], int(r["end_ts"]), hours_before)
        if pt is None:
            continue
        p = pt[1]
        if p <= 0 or p >= 1 or p == 0.5:
            continue
        fav_yes = p >= 0.5
        fav = p if fav_yes else 1 - p
        if 0.50 <= fav < 0.55 or 0.65 <= fav < 0.80:
            won = (bool(r["outcome_yes"]) == fav_yes)
            ask = min(0.999, fav + 0.005)
            fee = float(r["fee_rate"] or 0.0)
            cost = ask + fee * ask * (1 - ask)
            ctrl.append((1.0 / cost - 1.0) if won else -1.0)
    out["all_markets_band"] = _stats(ctrl)
    return out


def _fmt(s: dict[str, Any]) -> str:
    if not s or s.get("n", 0) == 0:
        return "n=0"
    return (f"n={s['n']} win={(s.get('winrate') or 0) * 100:.1f}% roi={s['roi'] * 100:+.2f}% "
            f"lo={s['roi_lo'] * 100:+.2f}% t={s.get('t')}") if s.get("roi") is not None else f"n={s['n']}"


def run_backtest(path: Path | None = None) -> dict[str, Any]:
    conn = connect(path, readonly=True)
    try:
        rows = load_market_rows(conn)
    finally:
        conn.close()
    out = report(rows)
    print(f"матчевых рынков: {len(rows)}; ставок в коридоре {BAND_LO:.2f}-{BAND_HI:.2f} за {ENTRY_HOURS_BEFORE:.0f}ч: "
          f"{out['total']['n']} (событий {out['events']}, разных дат {out['days']})")
    print(f"  TRAIN: {_fmt(out['train'])}")
    print(f"  TEST : {_fmt(out['test'])}")
    print(f"  ВСЕ  : {_fmt(out['total'])}")
    print("  по коридорам:")
    for k, v in out["by_band"].items():
        print(f"    {k}: {_fmt(v)}")
    print("  по стороне:")
    for k, v in out["by_side"].items():
        print(f"    {k}: {_fmt(v)}")
    print("  по времени входа:")
    for k, v in out["by_time"].items():
        print(f"    T-{k}h: {_fmt(v)}")
    print("  по лигам/турнирам (топ-8 по n):")
    for i, (k, v) in enumerate(out["by_league"].items()):
        if i >= 8:
            break
        print(f"    {k}: {_fmt(v)}")
    print("  по месяцам:")
    for k, v in out["by_month"].items():
        print(f"    {k}: {_fmt(v)}")
    print(f"  контроль вне коридора (0.50-0.55, 0.65-0.80): {_fmt(out['all_markets_band'])}")
    return out


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="История матчевых футбольных рынков Polymarket")
    parser.add_argument("cmd", nargs="?", default="status", choices=("collect", "backtest", "status"))
    parser.add_argument("--pages", type=int, default=30)
    parser.add_argument("--min-vol", type=float, default=0.0)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args(argv)
    if args.cmd == "collect":
        init_db(connect())
        res = collect(max_pages=args.pages, min_vol=args.min_vol, workers=args.workers)
        print(json.dumps(res, ensure_ascii=False))
        return 0
    if args.cmd == "backtest":
        run_backtest()
        return 0
    conn = connect(readonly=True)
    try:
        print(json.dumps({
            "markets": conn.execute("select count(*) from markets").fetchone()[0],
            "events": conn.execute("select count(*) from events").fetchone()[0],
            "points": conn.execute("select count(*) from price_points").fetchone()[0],
        }, ensure_ascii=False))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
