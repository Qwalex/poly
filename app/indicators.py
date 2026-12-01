"""Проверка чужого ряда на одном режиме. В ордер и в выбор стратегии не входит.

Порог и направление считаются только на первых двух третях окон. Последняя треть их проверяет.
Фильтр — ставка системы, только когда ряд с ней согласен. Цена — side_ask.
Меньше ставок при том же ROI улучшением не считается.
"""

from __future__ import annotations

import math

from app.strategies import MIN_BETS, TRAIN_SHARE, _stats

LABELS = {
    ("binance", "funding_rate"): "Funding",
    ("binance", "basis"): "Basis",
    ("coingecko", "price"): "CoinGecko price",
    ("coingecko", "volume_24h"): "CoinGecko volume",
    ("coingecko", "market_cap"): "CoinGecko cap",
    ("coingecko", "change_24h"): "CoinGecko 24h",
    ("coingecko", "btc_dominance"): "BTC dominance",
    ("coingecko", "total_market_cap"): "Total cap",
    ("cmc", "price"): "CMC price",
    ("cmc", "volume_24h"): "CMC volume",
    ("cmc", "market_cap"): "CMC cap",
    ("cmc", "change_24h"): "CMC 24h",
    ("cmc", "btc_dominance"): "CMC dominance",
    ("cmc", "total_market_cap"): "CMC total cap",
    ("kalshi", "btc_mid"): "Kalshi BTC",
    ("kalshi", "eth_mid"): "Kalshi ETH",
    ("binance", "taker_ratio"): "Taker buys",
    ("binance", "open_interest"): "Open interest",
    ("clock", "hour"): "Hour UTC",
    ("clock", "weekend"): "Weekend",
}


def _finite(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return value


def _brief(stats: dict) -> dict:
    n = stats.get("n") or 0
    if not n:
        return {"n": 0, "roi": None, "roi_lo": None}
    return {"n": n, "roi": _finite(stats.get("roi")), "roi_lo": _finite(stats.get("roi_lo"))}


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    return ordered[len(ordered) // 2]


def _system_up(row: dict) -> bool:
    return row["p_system"] > 0.5


def _won(row: dict) -> float:
    return 1.0 if _system_up(row) == (row["outcome"] == "up") else 0.0


def _bet(row: dict) -> tuple[float, float, float]:
    return (_won(row), row["side_ask"], max(row["p_system"], 1.0 - row["p_system"]))


def _agrees(row: dict, threshold: float, high_is_up: bool) -> bool | None:
    if row["value"] == threshold:
        return None
    above = row["value"] > threshold
    indicator_up = above if high_is_up else not above
    return indicator_up == _system_up(row)


def _filter(part: list[dict], threshold: float, high_is_up: bool) -> list[tuple]:
    bets = []
    for row in part:
        agrees = _agrees(row, threshold, high_is_up)
        if agrees:
            bets.append(_bet(row))
    return bets


def _better(stats: dict, base: dict) -> bool:
    """Лучше базы на той же проверке: что-то пропущено, ROI строго выше, выборка не уже 80%.
    Фильтр, который на проверке взял все ставки, — это сама база, а не улучшение."""
    tn, bn = stats.get("n") or 0, base.get("n") or 0
    troi, broi = stats.get("roi"), base.get("roi")
    lo = stats.get("roi_lo")
    if tn < MIN_BETS or bn < 1 or troi is None or broi is None or lo is None or not lo > 0:
        return False
    if tn >= bn or not troi > broi:
        return False
    return tn >= bn * 0.8


def _choose(fit: list[dict], threshold: float) -> bool | None:
    best = None
    best_key = None
    for high_is_up in (True, False):
        stats = _stats(_filter(fit, threshold, high_is_up))
        n = stats.get("n") or 0
        if not n:
            continue
        key = (stats.get("roi_lo") if stats.get("roi_lo") is not None else float("-inf"), n)
        if best_key is None or key > best_key:
            best_key = key
            best = high_is_up
    return best


def evaluate(settled: list[dict], features: dict[int, dict[tuple[str, str], float]]) -> list[dict]:
    """settled — закрытые прогнозы одного режима, по start_ts. features — снимок на это окно."""
    names: set[tuple[str, str]] = set()
    for items in features.values():
        names.update(items)
    reports = []
    forecasts_n = len(settled)
    for source, name in sorted(names):
        paired = []
        for row in settled:
            value = features.get(row["start_ts"], {}).get((source, name))
            if value is None:
                continue
            paired.append({**row, "value": value})
        if not paired:
            continue
        priced = [row for row in paired if row.get("side_ask") is not None and 0 < row["side_ask"] < 1]
        item = {
            "source": source,
            "name": name,
            "label": LABELS.get((source, name), f"{source} {name}"),
            "covered": len(paired),
            "forecasts": forecasts_n,
            "high_is_up": None,
            "fit": {"n": 0, "roi": None, "roi_lo": None},
            "test": {"n": 0, "roi": None, "roi_lo": None},
            "base_test": {"n": 0, "roi": None, "roi_lo": None},
            "passed": False,
        }
        if len(priced) >= 3:
            cut = int(len(priced) * TRAIN_SHARE)
            fit, test = priced[:cut], priced[cut:]
            if fit and test:
                threshold = _median([row["value"] for row in fit])
                high_is_up = _choose(fit, threshold)
                if high_is_up is not None:
                    item["high_is_up"] = high_is_up
                    item["fit"] = _brief(_stats(_filter(fit, threshold, high_is_up)))
                    item["test"] = _brief(_stats(_filter(test, threshold, high_is_up)))
                    item["base_test"] = _brief(_stats([_bet(row) for row in test]))
                    item["passed"] = _better(item["test"], item["base_test"])
        reports.append(item)
    return reports


def _keep_stats(part: list[dict], choose) -> list[tuple]:
    bets = []
    for row in part:
        if choose(row):
            bets.append((float(row["won"]), row["ask"], row.get("p_side") or 0.5))
    return bets


def _choose_gate(fit: list[dict]) -> tuple | None:
    """На подборе решает, какую сторону порога оставлять. Сторону ставки не меняет."""
    values = [row["value"] for row in fit]
    distinct = sorted(set(values))
    if len(distinct) <= 2 and all(item in (0, 1, 0.0, 1.0) for item in distinct):
        best = None
        best_key = None
        for item in distinct:
            stats = _stats(_keep_stats(fit, lambda row, item=item: row["value"] == item))
            n = stats.get("n") or 0
            if not n:
                continue
            key = (stats.get("roi_lo") if stats.get("roi_lo") is not None else float("-inf"), n)
            if best_key is None or key > best_key:
                best_key = key
                best = ("value", item)
        return best
    if len(distinct) < 2:
        return None
    threshold = _median(values)
    best = None
    best_key = None
    for keep_high in (True, False):
        def choose(row, threshold=threshold, keep_high=keep_high):
            if row["value"] == threshold:
                return False
            above = row["value"] > threshold
            return above if keep_high else not above

        stats = _stats(_keep_stats(fit, choose))
        n = stats.get("n") or 0
        if not n:
            continue
        key = (stats.get("roi_lo") if stats.get("roi_lo") is not None else float("-inf"), n)
        if best_key is None or key > best_key:
            best_key = key
            best = ("high" if keep_high else "low", threshold)
    return best


def _gate_takes(row: dict, choice: tuple) -> bool:
    kind, mark = choice
    if kind == "value":
        return row["value"] == mark
    if row["value"] == mark:
        return False
    above = row["value"] > mark
    return above if kind == "high" else not above


def evaluate_gates(calls: list[dict], readings: dict[int, dict[tuple[str, str], float]]) -> list[dict]:
    """Те же ставки правила. Порог только решает, взять окно или пропустить."""
    names: set[tuple[str, str]] = set()
    for items in readings.values():
        names.update(items)
    reports = []
    for source, name in sorted(names):
        paired = []
        for row in calls:
            value = readings.get(row["start_ts"], {}).get((source, name))
            if value is None:
                continue
            paired.append({**row, "value": value})
        if not paired:
            continue
        item = {
            "source": source,
            "name": name,
            "label": LABELS.get((source, name), f"{source} {name}"),
            "covered": len(paired),
            "bets": len(calls),
            "keep": None,
            "fit": {"n": 0, "roi": None, "roi_lo": None},
            "test": {"n": 0, "roi": None, "roi_lo": None},
            "base_test": {"n": 0, "roi": None, "roi_lo": None},
            "skipped_test": {"n": 0, "roi": None, "roi_lo": None},
            "passed": False,
        }
        if len(paired) >= 3:
            cut = int(len(paired) * TRAIN_SHARE)
            fit, test = paired[:cut], paired[cut:]
            choice = _choose_gate(fit) if fit and test else None
            if choice is not None:
                kind, mark = choice
                if source == "clock" and name == "weekend":
                    item["keep"] = "weekend" if mark == 1 else "weekday"
                else:
                    item["keep"] = kind if kind != "value" else ("high" if mark else "low")
                kept = _keep_stats(test, lambda row, choice=choice: _gate_takes(row, choice))
                skipped = _keep_stats(test, lambda row, choice=choice: not _gate_takes(row, choice))
                item["fit"] = _brief(_stats(_keep_stats(fit, lambda row, choice=choice: _gate_takes(row, choice))))
                item["test"] = _brief(_stats(kept))
                item["skipped_test"] = _brief(_stats(skipped))
                item["base_test"] = _brief(_stats(_keep_stats(test, lambda row: True)))
                item["passed"] = _better(item["test"], item["base_test"])
        reports.append(item)
    return reports
