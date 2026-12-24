"""Диагностика риска первой ноги. Только чтение локального снимка, без CLOB."""

from __future__ import annotations

import sqlite3
import time
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from app import momoney as mm
from app import pfair_v2_backtest as bt
from app.live_clob import MIN_STAKE, maker_size

FRAMES = bt.pv2.TRADE_FRAMES
MIN_PRIOR = 30


@dataclass
class Risk:
    n: int = 0
    locks: int = 0
    gains: float = 0.0
    losses: float = 0.0

    def observe(self, floor: float) -> None:
        # Не учим фильтр на удачном исходе без замка. Все суммы после комиссий.
        self.n += 1
        if floor > 1e-9:
            self.locks += 1
            self.gains += floor
        else:
            self.losses -= floor

    def allows(self) -> bool:
        # p(lock) * mean(gain) - p(no lock) * mean(loss) > 0
        return self.n >= MIN_PRIOR and self.gains > self.losses


def profile(name: str, slip: float) -> bt.Params:
    if name not in ("pfair", "momoney"):
        raise ValueError(name)
    fair = name == "pfair"
    return bt.Params(
        use_student_t=fair, use_btc_cross_toxic=fair, instant_merge=False,
        fair_margin=.04 if fair else mm.FAIR_MARGIN, cancel_pad=.02 if fair else mm.FAIR_CANCEL_PAD,
        fok_edge=.05 if fair else mm.FOK_SNIPE_EDGE, maker_sync_sec=.5 if fair else 1.5,
        min_stake=MIN_STAKE, strict_depth=True, slip=slip,
        # Нужен прогрев IV. Доступность страйка проверяется по каждому снимку.
        ptb_delay_sec=.001,
    )


class DepthWindow(bt.WindowSim):
    def __init__(self, *args, history, filtered):
        super().__init__(*args)
        self.history = history
        self.filtered = filtered

    def _allowed(self, order, method):
        if not self.filtered:
            return True
        prior = self.history.get((self.frame, method))
        side = mm._other(order["side"])
        need = maker_size(order["shares"], order.get("ask", order["limit_px"]))
        return (prior is not None and prior.allows()
                and (self.quote.get(side + "_ask_size") or 0) >= need)

    def _apply_actions(self, act, ts):
        # Фильтр действует до отправки, а не после наблюдения цены исполнения.
        if act["snipe"] and not self._allowed(act["snipe"], "snipe"):
            act["snipe"] = None
        kept = []
        for order in act["places"]:
            if order["role"] == "entry" and not self._allowed(order, "maker"):
                continue
            px = order["limit_px"]
            sh = maker_size(order["shares"], px)
            if order["role"] == "hedge":
                floor = min(mm._shares(self.state, mm._other(order["side"])),
                            mm._shares(self.state, order["side"]) + sh)
                if floor <= mm._invested(self.state) + sh * px:
                    continue
            kept.append({**order, "shares": sh})
        act["places"] = kept
        super()._apply_actions(act, ts)


EDGE_SECONDS = 180
# Для границ и для самого прогона проверяем одни и те же котировки.
# Страйк может появиться позже первого снимка; до его появления вход запрещён.
_VALID_QUOTE = """
    spot>0 and up_at between ts-:stale and ts and down_at between ts-:stale and ts
    and up_bid>0 and up_bid<=up_ask and up_ask<1
    and down_bid>0 and down_bid<=down_ask and down_ask<1
"""


def _hours(conn, end):
    # Одинаковые часы для двух вариантов и их общего банка. Нет исхода по последнему bid.
    frames = defaultdict(dict)
    for fr in FRAMES:
        for st, outcome, strike in conn.execute(
            f"""select w.start_ts, w.outcome, w.price_to_beat from ws_windows w
               where w.frame=:frame and w.start_ts+3600<=:end and w.outcome in ('up','down')
               and w.price_to_beat>0 and exists (
                 select 1 from ws_maker_depth d where d.frame=w.frame and d.start_ts=w.start_ts
                 and d.ts between w.start_ts and w.start_ts+:edge and {_VALID_QUOTE}
               ) and exists (
                 select 1 from ws_maker_depth d where d.frame=w.frame and d.start_ts=w.start_ts
                 and d.ts>=w.start_ts+3600-:edge and d.ts<w.start_ts+3600 and {_VALID_QUOTE}
               ) and exists (
                 select 1 from ws_maker_depth d where d.frame=w.frame and d.start_ts=w.start_ts
                 and d.ts>=w.start_ts and d.ts<w.start_ts+3600 and {_VALID_QUOTE}
                 and d.strike=w.price_to_beat and d.up_ask_size>0 and d.down_ask_size>0
               ) order by w.start_ts""",
            {"frame": fr, "end": end, "edge": EDGE_SECONDS, "stale": bt.feeds.WS_STALE},
        ):
            frames[st][fr] = (outcome, strike)
    return [(st, frames[st]) for st in sorted(frames) if len(frames[st]) == len(FRAMES)]


def _ticks(conn, st, fr):
    return [dict(r) for r in conn.execute(
        f"""select *, spot as btc_mid from ws_maker_depth where frame=:frame and start_ts=:start
            and ts>=start_ts and ts<start_ts+3600 and {_VALID_QUOTE} order by ts""",
        {"frame": fr, "start": st, "stale": bt.feeds.WS_STALE})]


def _stats(rows):
    data = bt._aggregate(rows)
    data["roi"] = sum(r["roi"] for r in rows) / len(rows) if rows else None
    if len(rows) < 2:
        data["roi_lo"] = None
    return data


def meets_threshold(result, key):
    """Порог исследования, не разрешение на торговлю. Проверка не выбирает параметры."""
    for run in result["runs"].values():
        metrics = run["results"][key]
        if not metrics["prior"].allows() or metrics["paired_delta"] <= 0:
            return False
        for part in ("train", "test"):
            sample = metrics["filter"][part]
            if sample["n"] < 30 or sample["pnl"] <= 0 or (sample["roi_lo"] or 0) <= 0:
                return False
    return True


def compare(conn, name, *, end=None):
    """Два независимых банка по 35 $ на сценарий. Не материализует всю ленту в RAM."""
    conn.row_factory = sqlite3.Row
    if not conn.execute("select 1 from sqlite_master where type='table' and name='ws_maker_depth'").fetchone():
        return None
    hours = _hours(conn, end if end is not None else time.time())
    if len(hours) < 3:
        return None
    cut = hours[len(hours) * 2 // 3][0]
    output = {"cut": cut, "hours": len(hours), "runs": {}}
    for slip in (0., .01):
        p = profile(name, slip)
        history = defaultdict(Risk)
        banks = [bt._Bank(35.), bt._Bank(35.)]
        ctx = {(k, fr): bt._FrameCtx(fr, p) for k in (0, 1) for fr in FRAMES}
        if name == "momoney":
            for c in ctx.values():
                c.iv = mm.ImpliedVolTracker()
        rows = defaultdict(list)
        for st, meta in hours:
            ticks = {fr: _ticks(conn, st, fr) for fr in FRAMES}
            timeline = bt.build_btc_toxic_timeline([(st, "", ticks["1h"], {})]) if p.use_btc_cross_toxic else []
            ordered = sorted(((t["ts"], fr, t) for fr in FRAMES for t in ticks[fr]), key=lambda r: r[0])
            samples = []
            for k, bank in enumerate(banks):
                for fr in FRAMES:
                    outcome, strike = meta[fr]
                    c = ctx[k, fr]
                    c.btc_idx = 0
                    bank.sims[fr] = DepthWindow(
                        fr, st, 3600, outcome, ticks[fr], {"price_to_beat": strike},
                        c, bank, p, timeline, history=history, filtered=bool(k))
                for _, fr, tick in ordered:
                    bank.sims[fr].step(tick)
                for fr, sim in bank.sims.items():
                    r = sim.finish()
                    if r is None:
                        continue
                    method = sim.entry_method
                    rows[k, fr, method, st < cut].append(r)
                    if k == 0 and st < cut:
                        floor = r["pnl"] if sim.stopped else mm.window_lock(sim.state)
                        samples.append((fr, method, floor))
                bank.sims.clear()
            # Только по окончании часа и после прогона обеих книг, без обучения на тесте.
            for fr, method, floor in samples:
                history[fr, method].observe(floor)
        results = {}
        for fr in FRAMES:
            for method in ("maker", "snipe"):
                prior = history[fr, method]
                metrics = {}
                for k, variant in enumerate(("base", "filter")):
                    metrics[variant] = {
                        "train": _stats(rows[k, fr, method, True]),
                        "test": _stats(rows[k, fr, method, False]),
                    }
                # На общей сетке пропуски — нули, в ROI они не входят.
                metrics["paired_delta"] = metrics["filter"]["test"]["pnl"] - metrics["base"]["test"]["pnl"]
                metrics["prior"] = prior
                results[fr, method] = metrics
        output["runs"][slip] = {"equity": [b.cash for b in banks], "results": results}
    return output


def report(path: Path, name: str) -> None:
    result = None
    if path.is_file():
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            conn.execute("begin")
            result = compare(conn, name)
    if not result:
        print(f"{name}: недостаточно общих закрытых часов ws_maker_depth. Нет подтверждения.")
        return
    print(f"{name}: часов {result['hours']}, начало 1/3 UTC unix={result['cut']}; только симуляция L1")
    for slip, run in result["runs"].items():
        print(f"Сдвиг тейкера {slip:.2f}; банк база/фильтр: {run['equity'][0]:.2f}/{run['equity'][1]:.2f} $")
        for (fr, method), item in run["results"].items():
            prior = item["prior"]
            status = "порог пройден" if meets_threshold(result, (fr, method)) else "не подтверждено"
            print(f"{fr} {method}: замки {prior.locks}/{prior.n}, ΔPnL проверки {item['paired_delta']:+.2f} $, {status}")
            for variant in ("base", "filter"):
                for part, stats in item[variant].items():
                    roi = "—" if stats["roi"] is None else f"{stats['roi']:+.2%}"
                    lo = "—" if stats["roi_lo"] is None else f"{stats['roi_lo']:+.2%}"
                    print(f"  {variant} {part}: n={stats['n']} PnL={stats['pnl']:+.2f} ROI={roi} roi_lo={lo}")
    print("Эксперимент: очередь, частичные исполнения и задержка резолва не воспроизводятся. Реал не включать.")
