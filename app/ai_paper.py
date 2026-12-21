"""Бумажная ИИ-стратегия по политическим рынкам Polymarket (эксперимент).

Отдельная база data/ai_paper.sqlite, бумажные деньги, старт 100 $. Живые ордера НЕ ставит
и чужие книги не трогает. Пилот: политика с дешёвой комиссией (0,00-0,01), бинарные рынки
без negRisk, горизонт 12 ч .. 14 сут, ликвидность >= $2000, спред <= 6 центов.

Логика цикла:
  1. Скан активных событий Gamma по политическим тегам.
  2. Снапшот живых bid/ask из CLOB /prices и запись в snapshots.
  3. Слепая оценка ИИ: описание/правила рынка + свежие новости Bing News RSS с датами
     (цена рынка в промпт НЕ передаётся). ИИ возвращает p_yes, уверенность и обоснование.
  4. Решение: край p_side против ask после комиссии тейкера >= MIN_EDGE (5 центов) —
     бумажная покупка по ask (тейкер, комиссия списывается). Иначе пропуск с причиной.
  5. Резолв открытых ставок по победителю токена в CLOB.

Подтверждение: только 2/3 подбор -> 1/3 проверка по событиям (event_id), n >= 30 и roi_lo > 0
на проверке, при положительном подборе. До этого статус — ЭКСПЕРИМЕНТАЛЬНАЯ.
Ключ и модель: AI_PAPER_OPENROUTER_KEY / AI_PAPER_MODEL, иначе AGENT_BOT_OPENROUTER_KEY /
AGENT_MODEL (те же, что у телеграм-аналитика). Без ключа или при ошибке ИИ новых ставок нет.

Страница `/ai-paper` и API `/api/ai-paper`. Подробности — `docs/ai_paper.md`.

Команды:
  python -m app.ai_paper once
  python -m app.ai_paper status
  python -m app.ai_paper --self-check
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import re
import sqlite3
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx

try:
    from app import ai_scan
    from app.perf_metrics import compute_perf
    from app.poly_fees import calc_taker_fee, estimate_taker_fee_rate, fee_per_share, taker_buy_net_return
except ImportError:
    import ai_scan
    from perf_metrics import compute_perf
    from poly_fees import calc_taker_fee, estimate_taker_fee_rate, fee_per_share, taker_buy_net_return

log = logging.getLogger("ai_paper")

ROOT = Path(__file__).resolve().parent.parent

GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
BING_NEWS_URL = "https://www.bing.com/news/search"
OPENROUTER_BASE = "https://openrouter.ai/api/v1"

START_CASH = 100.0
MIN_EDGE = 0.05
MIN_LIQ = 2000.0
MAX_FEE_RATE = 0.01
PX_MIN = 0.05
PX_MAX = 0.95
MAX_SPREAD = 0.06
HORIZON_MIN_H = 12.0
HORIZON_MAX_H = 14.0 * 24.0
STAKE_PCT = 0.02
MIN_STAKE = 1.0
MIN_SHARES = 5.0
MAX_OPEN_BETS = 6
MAX_OPEN_PER_EVENT = 1
MAX_TOTAL_EXPOSURE_PCT = 0.30
POLL_INTERVAL = 600.0
RESOLVE_EVERY = 300.0
MAX_ASSESS_PER_CYCLE = 8
REASSESS_HOURS = 6.0
NEWS_LIMIT = 6
PROMPT_VERSION = "ai-paper-v1"
DEFAULT_MODEL = "deepseek/deepseek-v4.1-flash-1214"
MIN_CONFIRM = 30
HTTP_TIMEOUT = 20.0
LLM_TIMEOUT = 120.0
# Модель reasoning-типа: "max_tokens" включает скрытые reasoning_tokens. При 700 ответ часто
# обрывается с finish_reason="length" и пустым content ("в ответе нет JSON").
LLM_MAX_TOKENS = 4000
LLM_MAX_TOKENS_RETRY = 6000
MAX_LLM_ERRORS_PER_CYCLE = 4

SCAN_TAGS = (
    "politics", "geopolitics", "world", "trump", "congress",
    "fed", "macro-indicators", "economics", "midterms",
)
SCAN_MAX_PAGES = 3
SCAN_PAGE_SIZE = 100

PROMPT_SYSTEM = (
    "Ты — вероятностный аналитик Polymarket. Оцени вероятность того, что закрытый бинарный "
    "рынок (Yes/No) разрешится в Yes. Ты НЕ видишь цену рынка и не должен её угадывать: "
    "опирайся на правила резолва рынка, базовую частоту похожих событий, календарь и "
    "приведённые новости с датами. Учитывай, что правила рынка — главный источник истины "
    "(что именно считается событием, сроки, источник резолва). Если данных мало — так и "
    "напиши и поставь низкую уверенность. Ответ — строго JSON без пояснений вне JSON: "
    '{"p_yes": число 0..1, "confidence": "low"|"medium"|"high", "rationale": "кратко, '
    '2-4 предложения", "used_news": [номера новостей, которые учёл]}.'
)

STOPWORDS = {
    "will", "the", "a", "an", "be", "is", "are", "to", "of", "in", "on", "by", "before",
    "after", "for", "and", "or", "at", "this", "that", "any", "there", "than", "from",
    "with", "as", "its", "it", "his", "her", "their", "have", "has", "do", "does", "who",
    "what", "when", "which", "win", "wins", "occur", "happen", "if", "during", "end",
}


class LLMError(Exception):
    pass


def db_path() -> Path:
    raw = (os.environ.get("AI_PAPER_DB") or "").strip()
    if raw:
        return Path(raw)
    base = (os.environ.get("POLY_DATA_DIR") or os.environ.get("DATA_DIR") or "").strip()
    if base:
        return Path(base) / "ai_paper.sqlite"
    return ROOT / "data" / "ai_paper.sqlite"


def _now_iso(now: float | None = None) -> str:
    return datetime.fromtimestamp(now if now is not None else time.time(), timezone.utc).isoformat(timespec="seconds")


def _finite(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _cents(v: float) -> float:
    return int(float(v) * 100 + 1e-6) / 100.0


def load_env_value(name: str) -> str:
    """Значение AI_* из окружения или .env (без вывода в лог и ответы)."""
    raw = (os.environ.get(name) or "").strip()
    if raw:
        return raw
    path = ROOT / ".env"
    if not path.is_file():
        return ""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return ""
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        if k.strip() == name:
            return v.strip().strip('"').strip("'")
    return ""


def api_base() -> str:
    """База API ИИ. AI_PAPER_API_BASE/AGENT_API_BASE (OpenRouter-совместимая) или напрямую DeepSeek."""
    raw = (load_env_value("AI_PAPER_API_BASE") or load_env_value("AGENT_API_BASE") or "").strip()
    if raw:
        return raw.rstrip("/")
    key = load_env_value("AI_PAPER_DEEPSEEK_KEY") or load_env_value("DEEPSEEK_API_KEY")
    if key:
        return "https://api.deepseek.com/v1"
    return OPENROUTER_BASE


def llm_credentials() -> tuple[str, str, bool]:
    """(ключ, модель, is_deepseek). OpenRouter и DeepSeek нельзя смешивать: ключи разных провайдеров."""
    ds_key = load_env_value("AI_PAPER_DEEPSEEK_KEY") or load_env_value("DEEPSEEK_API_KEY")
    ds_model = load_env_value("AI_PAPER_MODEL") or load_env_value("DEEPSEEK_MODEL") or "deepseek-chat"
    or_key = load_env_value("AI_PAPER_OPENROUTER_KEY") or load_env_value("AGENT_BOT_OPENROUTER_KEY")
    or_model = load_env_value("AI_PAPER_MODEL") or load_env_value("AGENT_MODEL") or DEFAULT_MODEL
    base = (load_env_value("AI_PAPER_API_BASE") or load_env_value("AGENT_API_BASE") or "").strip()
    if base.rstrip("/").startswith("https://api.deepseek.com"):
        return ds_key, ds_model, True
    if base:
        return or_key, (load_env_value("AI_PAPER_MODEL") or or_model), False
    if ds_key:
        return ds_key, ds_model, True
    return or_key, or_model, False


SCHEMA_SQL = """
create table if not exists markets (
  condition_id text primary key,
  event_id text not null,
  event_slug text not null,
  slug text not null,
  title text not null,
  question text not null default '',
  description text,
  resolution_source text,
  category text not null default '',
  yes_token text not null,
  no_token text not null,
  end_ts integer,
  volume real not null default 0,
  liquidity real not null default 0,
  taker_fee_rate real not null default 0.05,
  fee_source text not null default '',
  neg_risk integer not null default 0,
  outcome text,
  resolved_at text,
  first_seen_ts integer not null,
  last_seen_ts integer not null
);
create index if not exists apm_outcome_idx on markets(outcome, end_ts);
create index if not exists apm_event_idx on markets(event_id);

create table if not exists snapshots (
  id integer primary key autoincrement,
  condition_id text not null,
  ts integer not null,
  yes_bid real,
  yes_ask real,
  no_bid real,
  no_ask real,
  mid_yes real,
  spread real,
  hours_left real,
  liquidity real,
  created_at text not null
);
create index if not exists aps_cid_ts_idx on snapshots(condition_id, ts);

create table if not exists sources (
  id integer primary key autoincrement,
  condition_id text not null,
  url text not null,
  title text,
  publisher text,
  published_ts integer,
  fetched_ts integer not null,
  kind text not null default 'news',
  snippet text,
  unique(condition_id, url)
);
create index if not exists asrc_cid_idx on sources(condition_id);

create table if not exists assessments (
  id integer primary key autoincrement,
  condition_id text not null,
  ts integer not null,
  stage text not null default 'blind',
  model text not null,
  prompt_version text not null default '',
  p_yes real not null,
  confidence text,
  rationale text,
  used_news_json text not null default '[]',
  sources_json text not null default '[]',
  snapshot_id integer,
  yes_ask real,
  no_ask real,
  edge_yes real,
  edge_no real,
  decision text not null default '',
  bet_usd real,
  created_at text not null
);
create index if not exists aas_cid_ts_idx on assessments(condition_id, ts);

create table if not exists paper_account (
  id integer primary key check (id = 1),
  cash real not null,
  started_at text not null
);

create table if not exists paper_bets (
  condition_id text primary key,
  event_id text not null default '',
  event_slug text not null default '',
  title text not null,
  question text not null default '',
  side text not null,
  trigger text not null,
  entry_px real not null,
  p_ai_entry real not null,
  p_ai_now real,
  taker_fee_rate real not null default 0,
  outcome text,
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
create index if not exists apb_status_idx on paper_bets(status, closed_at);

create table if not exists equity_snapshots (
  id integer primary key autoincrement,
  observed_at text not null,
  cash real not null,
  equity real not null
);

create table if not exists meta (
  key text primary key,
  value text,
  updated_at text not null
);
"""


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
    now = _now_iso()
    conn.execute("insert or ignore into paper_account (id, cash, started_at) values (1, ?, ?)", (START_CASH, now))
    if conn.execute("select count(*) from equity_snapshots").fetchone()[0] == 0:
        conn.execute(
            "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
            (now, START_CASH, START_CASH),
        )


def get_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("select value from meta where key = ?", (key,)).fetchone()
    return str(row["value"]) if row is not None and row["value"] is not None else None


def set_meta(conn: sqlite3.Connection, key: str, value: str, now_iso: str) -> None:
    conn.execute(
        """insert into meta(key, value, updated_at) values (?, ?, ?)
           on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at""",
        (key, value, now_iso),
    )


# ---------------------------------------------------------------------------
# Сбор данных
# ---------------------------------------------------------------------------

def fetch_clob_quotes(http: Any, tokens: list[str]) -> dict[str, dict[str, float | None]]:
    """Лучшие bid/ask из CLOB /prices: BUY -> bid, SELL -> ask."""
    quotes: dict[str, dict[str, float | None]] = {}
    uniq = list(dict.fromkeys(t for t in tokens if t))
    for i in range(0, len(uniq), 80):
        body = []
        for tok in uniq[i : i + 80]:
            body.append({"token_id": tok, "side": "BUY"})
            body.append({"token_id": tok, "side": "SELL"})
        try:
            r = http.post(f"{CLOB_BASE}/prices", json=body, timeout=12.0)
            if getattr(r, "status_code", 0) != 200:
                continue
            data = r.json()
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        for tok, sides in data.items():
            if not isinstance(sides, dict):
                continue
            quotes[tok] = {"bid": _finite(sides.get("BUY")), "ask": _finite(sides.get("SELL"))}
    return quotes


def parse_active_market(event: dict[str, Any], market: dict[str, Any], tag: str) -> dict[str, Any] | None:
    if market.get("closed") or not market.get("active") or market.get("archived"):
        return None
    cid = str(market.get("conditionId") or "").strip()
    if not cid:
        return None
    outcomes = ai_scan._as_list(market.get("outcomes"))
    tokens = ai_scan._as_list(market.get("clobTokenIds"))
    if len(outcomes) != 2 or len(tokens) != 2:
        return None
    lowered = [str(o).strip().lower() for o in outcomes]
    if "yes" not in lowered or "no" not in lowered:
        return None
    yes_token = str(tokens[lowered.index("yes")])
    no_token = str(tokens[lowered.index("no")])
    question = str(market.get("question") or event.get("title") or "").strip()
    slug = str(market.get("slug") or "").strip()
    fee_rate, fee_source = ai_scan.market_fee_rate(market, slug or str(event.get("slug") or ""), question)
    liquidity = _finite(market.get("liquidityNum"))
    if liquidity is None:
        liquidity = _finite(market.get("liquidity")) or 0.0
    volume = _finite(market.get("volumeNum"))
    if volume is None:
        volume = _finite(market.get("volume")) or 0.0
    end_ts = ai_scan._parse_ts(market.get("endDate")) or ai_scan._parse_ts(event.get("endDate"))
    return {
        "condition_id": cid,
        "event_id": str(event.get("id") or event.get("slug") or ""),
        "event_slug": str(event.get("slug") or ""),
        "slug": slug,
        "title": str(event.get("title") or question),
        "question": question,
        "description": str(market.get("description") or event.get("description") or ""),
        "resolution_source": str(market.get("resolutionSource") or event.get("resolutionSource") or ""),
        "category": tag,
        "yes_token": yes_token,
        "no_token": no_token,
        "end_ts": end_ts,
        "volume": volume,
        "liquidity": liquidity,
        "taker_fee_rate": fee_rate,
        "fee_source": fee_source,
        "neg_risk": 1 if (market.get("negRisk") or event.get("negRisk") or event.get("enableNegRisk")) else 0,
    }


def fetch_active_markets(http: Any, now: float) -> list[dict[str, Any]]:
    """Активные бинарные рынки политических тегов (дедуп по condition_id)."""
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for tag in SCAN_TAGS:
        for page in range(SCAN_MAX_PAGES):
            params = {
                "active": "true", "closed": "false", "tag_slug": tag,
                "limit": SCAN_PAGE_SIZE, "offset": page * SCAN_PAGE_SIZE,
                "order": "volume24hr", "ascending": "false",
            }
            try:
                r = http.get(f"{GAMMA_BASE}/events", params=params, timeout=25.0)
            except Exception as exc:
                log.warning("ai_paper gamma %s: %s", tag, exc)
                break
            if getattr(r, "status_code", 0) != 200:
                break
            try:
                batch = r.json()
            except Exception:
                break
            if not isinstance(batch, list) or not batch:
                break
            for event in batch:
                if not isinstance(event, dict):
                    continue
                if str(event.get("closed")).lower() == "true":
                    continue
                for market in event.get("markets") or []:
                    if not isinstance(market, dict):
                        continue
                    row = parse_active_market(event, market, tag)
                    if row is None or row["condition_id"] in seen:
                        continue
                    seen.add(row["condition_id"])
                    out.append(row)
            if len(batch) < SCAN_PAGE_SIZE:
                break
    return out


def build_news_query(question: str, limit: int = 8) -> str:
    words = re.findall(r"[^\W_]+(?:[-'][^\W_]+)*", str(question or ""), flags=re.UNICODE)
    keep = [w for w in words if w.lower() not in STOPWORDS and len(w) > 1]
    return " ".join(keep[:limit]) or str(question or "")[:80]


def _extract_bing_url(link: str) -> str:
    try:
        parsed = urlparse(link)
        qs = parse_qs(parsed.query)
        if qs.get("url"):
            return str(qs["url"][0])
    except ValueError:
        pass
    return str(link or "")


def _parse_rss_date(raw: str | None) -> int | None:
    if not raw:
        return None
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except (TypeError, ValueError, IndexError):
        return None


def parse_bing_rss(xml_text: str, limit: int = NEWS_LIMIT) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return out
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue
        link = _extract_bing_url((item.findtext("link") or "").strip())
        publisher = ""
        if " - " in title:
            head, tail = title.rsplit(" - ", 1)
            if 1 < len(tail) < 60:
                title, publisher = head.strip(), tail.strip()
        if not publisher:
            try:
                publisher = urlparse(link).netloc.replace("www.", "")
            except Exception:
                publisher = ""
        out.append({
            "url": link,
            "title": title,
            "publisher": publisher,
            "published_ts": _parse_rss_date(item.findtext("pubDate")),
            "snippet": (item.findtext("description") or "").strip()[:400],
        })
        if len(out) >= limit:
            break
    return out


def fetch_news(http: Any, question: str, limit: int = NEWS_LIMIT) -> list[dict[str, Any]]:
    query = build_news_query(question)
    if not query:
        return []
    try:
        r = http.get(
            BING_NEWS_URL, params={"q": query, "format": "rss"}, timeout=15.0,
            follow_redirects=True, headers={"User-Agent": "Mozilla/5.0 (compatible; polyhistory-ai-paper/1.0)"},
        )
    except Exception as exc:
        log.warning("ai_paper news: %s", exc)
        return []
    if getattr(r, "status_code", 0) != 200:
        return []
    try:
        return parse_bing_rss(r.text, limit=limit)
    except Exception:
        return []


# ---------------------------------------------------------------------------
# Слепая оценка ИИ
# ---------------------------------------------------------------------------

def build_messages(market: dict[str, Any], news: list[dict[str, Any]], now: float) -> list[dict[str, str]]:
    """Промпт без цены рынка. Новости — только с датами, обрезанные по времени."""
    end_iso = ""
    if market.get("end_ts"):
        end_iso = datetime.fromtimestamp(int(market["end_ts"]), timezone.utc).isoformat(timespec="seconds")
    lines = [
        f"Сейчас: {datetime.fromtimestamp(int(now), timezone.utc).isoformat(timespec='seconds')}",
        f"Вопрос рынка: {market.get('question') or market.get('title') or ''}",
        f"Дедлайн/окончание: {end_iso or 'не указано'}",
        f"Правила резолва (описание): {str(market.get('description') or '')[:3500] or 'не указано'}",
        f"Источник резолва: {str(market.get('resolution_source') or '')[:800] or 'не указан'}",
        "",
        "Свежие новости (номер | дата | издатель | заголовок | фрагмент):",
    ]
    if not news:
        lines.append("Новостей не найдено. Оценка — по правилам рынка и базовой частоте, уверенность низкая.")
    for i, n in enumerate(news, 1):
        ts = n.get("published_ts")
        date_s = datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d") if ts else "дата? "
        lines.append(
            f"{i}. {date_s} | {n.get('publisher') or '—'} | {n.get('title') or ''} | "
            f"{str(n.get('snippet') or '')[:300]}"
        )
    lines.append("")
    lines.append("Оцени P(Yes) для этого рынка и верни строго JSON по формату из системного сообщения.")
    return [
        {"role": "system", "content": PROMPT_SYSTEM},
        {"role": "user", "content": "\n".join(lines)},
    ]


def parse_llm_json(text: str) -> dict[str, Any]:
    raw = str(text or "").strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*", "", raw)
        raw = re.sub(r"\s*```$", "", raw)
    start = raw.find("{")
    end = raw.rfind("}")
    if start < 0 or end <= start:
        raise LLMError("в ответе нет JSON")
    try:
        data = json.loads(raw[start : end + 1])
    except ValueError as exc:
        raise LLMError(f"JSON не разобран: {exc}") from exc
    if not isinstance(data, dict):
        raise LLMError("JSON не объект")
    p = _finite(data.get("p_yes"))
    if p is None or not (0.0 <= p <= 1.0):
        raise LLMError(f"p_yes вне 0..1: {data.get('p_yes')!r}")
    conf = str(data.get("confidence") or "low").strip().lower()
    if conf not in ("low", "medium", "high"):
        conf = "low"
    used = data.get("used_news")
    used_list = [int(x) for x in used if isinstance(x, (int, float)) and int(x) > 0] if isinstance(used, list) else []
    return {
        "p_yes": float(p),
        "confidence": conf,
        "rationale": str(data.get("rationale") or "")[:1500],
        "used_news": used_list[:20],
    }


def llm_assess(http: Any, api_key: str, model: str, messages: list[dict[str, str]], base: str | None = None) -> dict[str, Any]:
    if not api_key:
        raise LLMError("нет ключа ИИ (AI_PAPER_OPENROUTER_KEY / AGENT_BOT_OPENROUTER_KEY или DeepSeek)")
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (compatible; polyhistory-ai-paper/1.0)",
        "HTTP-Referer": "https://github.com/Qwalex/poly",
        "X-Title": "polyhistory ai-paper",
    }
    endpoint = (base.rstrip("/") if base else api_base()) + "/chat/completions"
    last_err: LLMError | None = None
    for attempt, max_tokens in enumerate((LLM_MAX_TOKENS, LLM_MAX_TOKENS_RETRY)):
        payload = {"model": model, "messages": messages, "temperature": 0.0, "max_tokens": max_tokens}
        try:
            r = http.post(endpoint, headers=headers, json=payload, timeout=LLM_TIMEOUT)
        except Exception as exc:
            raise LLMError(f"ИИ недоступен: {type(exc).__name__}: {str(exc)[:150]}") from exc
        if getattr(r, "status_code", 0) >= 400:
            try:
                err = r.json().get("error")
                msg = err.get("message") if isinstance(err, dict) else (err or r.text)
            except Exception:
                msg = getattr(r, "text", "")[:200]
            raise LLMError(f"ИИ {getattr(r, 'status_code', '?')}: {str(msg)[:200]}")
        try:
            data = r.json()
            choice = (data.get("choices") or [{}])[0]
            content = (choice.get("message") or {}).get("content") or ""
            finish = str(choice.get("finish_reason") or "")
        except Exception as exc:
            raise LLMError(f"ответ ИИ не разобран: {exc}") from exc
        if not content.strip():
            last_err = LLMError(f"пустой ответ ИИ (finish_reason={finish or '?'}, max_tokens={max_tokens})")
            if finish == "length" and attempt == 0:
                continue
            raise last_err
        try:
            return parse_llm_json(content)
        except LLMError as exc:
            last_err = exc
            if finish == "length" and attempt == 0:
                continue
            raise
    raise last_err or LLMError("ИИ не вернул ответ")


# ---------------------------------------------------------------------------
# Риск и исполнение (бумага)
# ---------------------------------------------------------------------------

def side_edge(p_side: float, ask: float, fee_rate: float) -> float:
    """Чистый перевес на $1 ставки при покупке по ask с комиссией тейкера."""
    if not (0.0 < ask < 1.0) or not (0.0 <= p_side <= 1.0):
        return -9.0
    cost_mult = 1.0 + max(0.0, float(fee_rate)) * (1.0 - ask)
    return p_side / (ask * cost_mult) - 1.0


def choose_side(p_yes: float, yes_ask: float | None, no_ask: float | None, fee_rate: float) -> tuple[str | None, float, float]:
    """Сторона с максимальным чистым перевесом: (side|None, edge, p_side)."""
    best_side = None
    best_edge = -9.0
    best_p = 0.0
    for side, p_side, ask in (("Yes", p_yes, yes_ask), ("No", 1.0 - p_yes, no_ask)):
        if ask is None:
            continue
        edge = side_edge(p_side, float(ask), fee_rate)
        if edge > best_edge:
            best_side, best_edge, best_p = side, edge, p_side
    return best_side, best_edge, best_p


def stake_for(equity: float, cash: float, px: float) -> float | None:
    min_for_shares = math.ceil(MIN_SHARES * px * 100.0 - 1e-9) / 100.0
    need = max(MIN_STAKE, _cents(equity * STAKE_PCT), min_for_shares)
    return need if cash + 1e-9 >= need else None


def clob_winner(http: Any, condition_id: str) -> str | None:
    """'Yes'/'No' по флагу winner токена в CLOB; None, пока биржа не отметила."""
    try:
        r = http.get(f"{CLOB_BASE}/markets/{condition_id}", timeout=15.0)
    except Exception:
        return None
    if getattr(r, "status_code", 0) != 200:
        return None
    try:
        data = r.json()
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    tokens = data.get("tokens") or []
    winner_outcome = None
    for tok in tokens:
        if isinstance(tok, dict) and tok.get("winner"):
            winner_outcome = str(tok.get("outcome") or "").strip().lower()
            break
    if winner_outcome in ("yes", "no"):
        return "Yes" if winner_outcome == "yes" else "No"
    return None


# ---------------------------------------------------------------------------
# Цикл
# ---------------------------------------------------------------------------

def _upsert_market(conn: sqlite3.Connection, m: dict[str, Any], now: int) -> None:
    conn.execute(
        """insert into markets(condition_id, event_id, event_slug, slug, title, question, description, resolution_source,
                               category, yes_token, no_token, end_ts, volume, liquidity, taker_fee_rate,
                               fee_source, neg_risk, first_seen_ts, last_seen_ts)
           values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           on conflict(condition_id) do update set
             event_id = excluded.event_id,
             event_slug = excluded.event_slug,
             slug = excluded.slug,
             title = excluded.title,
             question = excluded.question,
             description = excluded.description,
             resolution_source = excluded.resolution_source,
             category = excluded.category,
             yes_token = excluded.yes_token,
             no_token = excluded.no_token,
             end_ts = excluded.end_ts,
             volume = excluded.volume,
             liquidity = excluded.liquidity,
             taker_fee_rate = excluded.taker_fee_rate,
             fee_source = excluded.fee_source,
             neg_risk = excluded.neg_risk,
             last_seen_ts = excluded.last_seen_ts""",
        (
            m["condition_id"], m["event_id"], m["event_slug"], m["slug"], m["title"], m["question"],
            m["description"], m["resolution_source"], m["category"], m["yes_token"], m["no_token"],
            m["end_ts"], m["volume"],
            m["liquidity"], m["taker_fee_rate"], m["fee_source"], m["neg_risk"], now, now,
        ),
    )


def _balances(conn: sqlite3.Connection) -> tuple[float, float]:
    cash = float(conn.execute("select cash from paper_account where id = 1").fetchone()["cash"])
    marked = 0.0
    for r in conn.execute("select shares, entry_px, mark from paper_bets where status = 'open'"):
        mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_px"])
        marked += float(r["shares"]) * mk
    return cash, cash + marked


def _record_equity(conn: sqlite3.Connection, now: float) -> None:
    cash, eq = _balances(conn)
    conn.execute(
        "insert into equity_snapshots (observed_at, cash, equity) values (?, ?, ?)",
        (_now_iso(now), round(cash, 4), round(eq, 4)),
    )


def _candidate_quotes(row: dict[str, Any], quotes: dict[str, dict[str, float | None]], now: float) -> dict[str, Any] | None:
    qy = quotes.get(row["yes_token"]) or {}
    qn = quotes.get(row["no_token"]) or {}
    yes_bid, yes_ask = qy.get("bid"), qy.get("ask")
    no_bid, no_ask = qn.get("bid"), qn.get("ask")
    if yes_bid is None or yes_ask is None or no_bid is None or no_ask is None:
        return None
    if not (0.0 < yes_bid < yes_ask < 1.0 and 0.0 < no_bid < no_ask < 1.0):
        return None
    hours_left = (int(row["end_ts"]) - int(now)) / 3600.0 if row.get("end_ts") else None
    mid_yes = (yes_bid + yes_ask) / 2.0
    return {
        "condition_id": row["condition_id"],
        "yes_bid": yes_bid, "yes_ask": yes_ask, "no_bid": no_bid, "no_ask": no_ask,
        "mid_yes": mid_yes, "spread": max(yes_ask - yes_bid, no_ask - no_bid),
        "hours_left": hours_left, "liquidity": row["liquidity"], "taker_fee_rate": row["taker_fee_rate"],
    }


def _market_eligible(row: dict[str, Any], snap: dict[str, Any]) -> tuple[bool, str]:
    if row.get("neg_risk"):
        return False, "neg_risk"
    if float(row.get("taker_fee_rate") or 0.0) > MAX_FEE_RATE + 1e-9:
        return False, "fee"
    if float(snap["liquidity"] or 0.0) < MIN_LIQ:
        return False, "liq"
    if snap["hours_left"] is None or not (HORIZON_MIN_H <= float(snap["hours_left"]) <= HORIZON_MAX_H):
        return False, "horizon"
    if snap["spread"] > MAX_SPREAD + 1e-9:
        return False, "spread"
    if not (PX_MIN <= float(snap["yes_ask"]) <= PX_MAX and PX_MIN <= float(snap["no_ask"]) <= PX_MAX):
        return False, "price"
    return True, "ok"


def run_once(
    conn: sqlite3.Connection,
    http: Any,
    now: float | None = None,
    api_key: str | None = None,
    model: str | None = None,
    do_resolve: bool = True,
) -> dict[str, Any]:
    """Один цикл: скан, снапшоты, слепые оценки, бумажные ставки, резолв."""
    now_f = float(now if now is not None else time.time())
    now_i = int(now_f)
    now_iso = _now_iso(now_f)
    stats: dict[str, Any] = {
        "markets": 0, "snapshots": 0, "eligible": 0, "assessed": 0, "llm_errors": 0,
        "news": 0, "bets": 0, "resolved": 0, "llm_ok": 0, "last_error": None,
    }
    init_db(conn)

    active = fetch_active_markets(http, now_f)
    stats["markets"] = len(active)
    tokens = [tok for m in active for tok in (m["yes_token"], m["no_token"])]
    quotes = fetch_clob_quotes(http, tokens)

    by_cid: dict[str, dict[str, Any]] = {}
    rows_by_cid: dict[str, dict[str, Any]] = {}
    with conn:
        for row in active:
            _upsert_market(conn, row, now_i)
            rows_by_cid[row["condition_id"]] = row
            snap = _candidate_quotes(row, quotes, now_f)
            if snap is None:
                continue
            by_cid[row["condition_id"]] = snap
            conn.execute(
                """insert into snapshots(condition_id, ts, yes_bid, yes_ask, no_bid, no_ask, mid_yes,
                                         spread, hours_left, liquidity, created_at)
                   values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    snap["condition_id"], now_i, snap["yes_bid"], snap["yes_ask"], snap["no_bid"],
                    snap["no_ask"], snap["mid_yes"], snap["spread"], snap["hours_left"],
                    snap["liquidity"], now_iso,
                ),
            )
            stats["snapshots"] += 1

    # Переоценка открытых позиций по середине стакана
    with conn:
        for bet in conn.execute("select condition_id, side from paper_bets where status = 'open'").fetchall():
            snap = by_cid.get(bet["condition_id"])
            if snap is None:
                continue
            mk = snap["mid_yes"] if bet["side"] == "Yes" else (1.0 - snap["mid_yes"])
            if 0.0 < mk < 1.0:
                conn.execute("update paper_bets set mark = ? where condition_id = ?", (round(mk, 4), bet["condition_id"]))

    # Резолв открытых ставок
    if do_resolve:
        with conn:
            for bet in conn.execute("select * from paper_bets where status = 'open'").fetchall():
                cid = bet["condition_id"]
                win = clob_winner(http, cid)
                if win is None:
                    # Запасной путь: рынок уже закрыт в markets (Gamma), исход из его outcomePrices.
                    market_row = conn.execute(
                        "select outcome from markets where condition_id = ?", (cid,)
                    ).fetchone()
                    if market_row is not None and market_row["outcome"] in ("Yes", "No"):
                        win = market_row["outcome"]
                    else:
                        continue
                won = (win == bet["side"])
                proceeds = float(bet["shares"]) if won else 0.0
                bet_fee = float(bet["fee"]) if "fee" in bet.keys() and bet["fee"] is not None else 0.0
                pnl = proceeds - float(bet["stake"]) - bet_fee
                conn.execute("update paper_account set cash = cash + ? where id = 1", (proceeds,))
                conn.execute(
                    """update paper_bets set status = 'closed', closed_at = ?, close_px = ?, mark = ?,
                           close_reason = ?, pnl = ?, outcome = ? where condition_id = ?""",
                    (now_iso, 1.0 if won else 0.0, 1.0 if won else 0.0,
                     "resolved_win" if won else "resolved_loss", round(pnl, 4), win, cid),
                )
                conn.execute(
                    "update markets set outcome = ?, resolved_at = ? where condition_id = ?",
                    (win, now_iso, cid),
                )
                stats["resolved"] += 1

    # Кандидаты для слепой оценки
    bet_cids = {r[0] for r in conn.execute("select condition_id from paper_bets")}
    cut_assess_ts = now_i - int(REASSESS_HOURS * 3600)
    eligible: list[tuple[float, dict[str, Any], dict[str, Any]]] = []
    for cid, snap in by_cid.items():
        row = rows_by_cid.get(cid)
        if row is None or cid in bet_cids:
            continue
        ok, _reason = _market_eligible(row, snap)
        if not ok:
            continue
        last = conn.execute("select max(ts) as ts from assessments where condition_id = ?", (cid,)).fetchone()
        if last is not None and last["ts"] is not None and int(last["ts"]) > cut_assess_ts:
            continue
        eligible.append((float(row["liquidity"]), row, snap))
    eligible.sort(key=lambda x: -x[0])
    stats["eligible"] = len(eligible)

    if api_key is not None or model is not None:
        _dk, _dm, _is_ds = llm_credentials()
        key = api_key if api_key is not None else _dk
        mdl = model if model is not None else _dm
        provider_base = None
    else:
        key, mdl, _is_ds = llm_credentials()
        provider_base = api_base()
    for _liq, row, snap in eligible[:MAX_ASSESS_PER_CYCLE]:
        cid = row["condition_id"]
        news = fetch_news(http, row["question"])
        stats["news"] += len(news)
        with conn:
            for n in news:
                conn.execute(
                    """insert or ignore into sources(condition_id, url, title, publisher, published_ts,
                                                     fetched_ts, kind, snippet)
                       values (?, ?, ?, ?, ?, ?, 'news', ?)""",
                    (cid, n["url"], n["title"], n.get("publisher"), n.get("published_ts"),
                     now_i, n.get("snippet")),
                )
        try:
            assessment = llm_assess(http, key, mdl, build_messages(row, news, now_f), base=provider_base)
            stats["llm_ok"] += 1
        except LLMError as exc:
            stats["llm_errors"] += 1
            stats["last_error"] = str(exc)[:300]
            with conn:
                set_meta(conn, "last_llm_error", str(exc)[:500], now_iso)
                set_meta(conn, "last_cycle_at", now_iso, now_iso)
            log.warning("ai_paper ИИ: %s", exc)
            # Без оценки ИИ ставка не выдумывается — только пропуск; после серии ошибок цикл останавливается.
            if stats["llm_errors"] >= MAX_LLM_ERRORS_PER_CYCLE:
                break
            continue

        p_yes = float(assessment["p_yes"])
        conf = str(assessment.get("confidence") or "low")
        yes_ask = float(snap["yes_ask"])
        no_ask = float(snap["no_ask"])
        fee_rate = float(row.get("taker_fee_rate") or 0.0)
        side, edge, p_side = choose_side(p_yes, yes_ask, no_ask, fee_rate)
        edge_yes = round(side_edge(p_yes, yes_ask, fee_rate), 4)
        edge_no = round(side_edge(1.0 - p_yes, no_ask, fee_rate), 4)

        decision = "skip_low_confidence"
        bet_usd = 0.0
        assessed_done = False
        if conf == "low":
            decision = "skip_low_confidence"
        elif side is None or edge < MIN_EDGE - 1e-9:
            decision = "skip_low_edge"
        else:
            decision = "skip_risk_limit"
            with conn:
                cash, equity = _balances(conn)
                open_cnt = int(conn.execute("select count(*) from paper_bets where status = 'open'").fetchone()[0])
                open_stake = float(conn.execute("select coalesce(sum(stake), 0) from paper_bets where status = 'open'").fetchone()[0])
                event_open = int(conn.execute(
                    "select count(*) from paper_bets where status = 'open' and event_id = ?", (row["event_id"],)
                ).fetchone()[0])
            px = yes_ask if side == "Yes" else no_ask
            if (
                open_cnt < MAX_OPEN_BETS
                and event_open < MAX_OPEN_PER_EVENT
                and open_stake < equity * MAX_TOTAL_EXPOSURE_PCT + 1e-9
            ):
                stake = stake_for(equity, cash, px)
                if stake is not None:
                    # Тейкер: комиссия списывается сразу, шары по цене ask.
                    fee = calc_taker_fee(stake, px, fee_rate)
                    if stake + fee > cash + 1e-9:
                        stake = _cents(cash / (1.0 + fee_rate * (1.0 - px))) if fee_rate > 0 else _cents(cash)
                        fee = calc_taker_fee(stake, px, fee_rate) if stake >= MIN_STAKE else 0.0
                    shares = stake / px if px > 0 else 0.0
                    if stake + 1e-9 >= MIN_STAKE and shares + 1e-6 >= MIN_SHARES and stake + fee <= cash + 1e-9:
                        with conn:
                            conn.execute("update paper_account set cash = cash - ? where id = 1", (stake + fee,))
                            conn.execute(
                                """insert into paper_bets(condition_id, event_id, event_slug, title, question,
                                                          side, trigger, entry_px, p_ai_entry, p_ai_now, taker_fee_rate,
                                                          outcome, stake, shares, fee, mark, opened_at, status)
                                   values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, null, ?, ?, ?, ?, ?, 'open')""",
                                (
                                    cid, row["event_id"], row["event_slug"], row["title"], row["question"],
                                    side, f"ai_blind_{PROMPT_VERSION}", px, round(p_side, 4), round(p_side, 4),
                                    fee_rate, round(stake, 4), round(shares, 6), round(fee, 5), px, now_iso,
                                ),
                            )
                            conn.execute(
                                """insert into assessments(condition_id, ts, stage, model, prompt_version, p_yes, confidence,
                                                           rationale, used_news_json, sources_json, snapshot_id, yes_ask, no_ask,
                                                           edge_yes, edge_no, decision, bet_usd, created_at)
                                   values (?, ?, 'blind', ?, ?, ?, ?, ?, ?, ?, null, ?, ?, ?, ?, ?, ?, ?)""",
                                (
                                    cid, now_i, mdl, PROMPT_VERSION, round(p_yes, 4), conf,
                                    assessment.get("rationale") or "",
                                    json.dumps(assessment.get("used_news") or [], ensure_ascii=False),
                                    json.dumps([n.get("url") for n in news], ensure_ascii=False),
                                    round(yes_ask, 4), round(no_ask, 4), edge_yes, edge_no,
                                    f"bet_{side.lower()}", round(stake, 4), now_iso,
                                ),
                            )
                        decision = f"bet_{side.lower()}"
                        bet_usd = stake
                        stats["bets"] += 1
                        assessed_done = True

        if not assessed_done:
            with conn:
                conn.execute(
                    """insert into assessments(condition_id, ts, stage, model, prompt_version, p_yes, confidence,
                                               rationale, used_news_json, sources_json, snapshot_id, yes_ask, no_ask,
                                               edge_yes, edge_no, decision, bet_usd, created_at)
                       values (?, ?, 'blind', ?, ?, ?, ?, ?, ?, ?, null, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        cid, now_i, mdl, PROMPT_VERSION, round(p_yes, 4), conf, assessment.get("rationale") or "",
                        json.dumps(assessment.get("used_news") or [], ensure_ascii=False),
                        json.dumps([n.get("url") for n in news], ensure_ascii=False),
                        round(yes_ask, 4), round(no_ask, 4), edge_yes, edge_no, decision, round(bet_usd, 4), now_iso,
                    ),
                )
        stats["assessed"] += 1

    with conn:
        if stats["llm_ok"] > 0:
            set_meta(conn, "last_llm_ok_at", now_iso, now_iso)
            set_meta(conn, "last_llm_error", "", now_iso)
        set_meta(conn, "last_cycle_at", now_iso, now_iso)
        set_meta(conn, "last_bets", str(stats["bets"]), now_iso)
        _record_equity(conn, now_f)
    return stats


# ---------------------------------------------------------------------------
# Оценка: калибровка ИИ против рынка и 2/3 -> 1/3
# ---------------------------------------------------------------------------

def _bucket_ci_stats(returns: list[float], n_events: int | None = None) -> dict[str, Any]:
    n = len(returns)
    if n == 0:
        return {"n": 0, "wins": 0, "roi": None, "roi_lo": None}
    mean = sum(returns) / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in returns) / (n - 1)) if n > 1 else 0.0
    half = 1.96 * sd / math.sqrt(n) if n > 1 else float("inf")
    return {
        "n": n,
        "wins": sum(1 for r in returns if r > 0),
        "roi": round(mean, 4),
        "roi_lo": round(mean - half, 4) if n > 1 else None,
    }


def evaluate(conn: sqlite3.Connection) -> dict[str, Any]:
    """Калибровка слепых оценок ИИ против рынка и проверка ставок 2/3 -> 1/3."""
    # 1. Калибровка по разрешённым рынкам, у которых есть оценка и исход
    rows = conn.execute(
        """select a.condition_id, a.p_yes, a.confidence, s.mid_yes, m.outcome
           from assessments a
           join markets m on m.condition_id = a.condition_id
           left join snapshots s on s.condition_id = a.condition_id
             and s.ts = (select max(s2.ts) from snapshots s2 where s2.condition_id = a.condition_id and s2.ts <= a.ts)
           where m.outcome in ('Yes', 'No')
           order by a.ts asc"""
    ).fetchall()
    # одна оценка на рынок — самая ранняя (слепая, до входа)
    seen: set[str] = set()
    scored: list[dict[str, Any]] = []
    for r in rows:
        if r["condition_id"] in seen:
            continue
        seen.add(r["condition_id"])
        y = 1.0 if r["outcome"] == "Yes" else 0.0
        p = float(r["p_yes"])
        mk = _finite(r["mid_yes"])
        scored.append({
            "condition_id": r["condition_id"],
            "p_yes": p, "y": y, "market_mid": mk, "confidence": r["confidence"],
            "brier_ai": (p - y) ** 2,
            "brier_market": ((mk - y) ** 2) if mk is not None else None,
        })
    n_cal = len(scored)
    cal = {
        "n": n_cal,
        "brier_ai": round(sum(s["brier_ai"] for s in scored) / n_cal, 4) if n_cal else None,
        "brier_market": round(
            sum(s["brier_market"] for s in scored if s["brier_market"] is not None)
            / max(1, sum(1 for s in scored if s["brier_market"] is not None)), 4
        ) if any(s["brier_market"] is not None for s in scored) else None,
        "buckets": [],
    }
    buckets: dict[int, list[dict[str, Any]]] = {}
    for s in scored:
        b = min(int(s["p_yes"] * 10), 9)
        buckets.setdefault(b, []).append(s)
    for b in sorted(buckets):
        items = buckets[b]
        cal["buckets"].append({
            "bucket": f"{b / 10:.1f}-{(b + 1) / 10:.1f}",
            "n": len(items),
            "avg_p": round(sum(i["p_yes"] for i in items) / len(items), 3),
            "freq_yes": round(sum(i["y"] for i in items) / len(items), 3),
        })

    # 2. Ставки: единица наблюдения — событие (event_id), не строка ставки
    bets = conn.execute(
        """select condition_id, event_id, stake, pnl, closed_at, outcome, side
           from paper_bets where status = 'closed' and pnl is not null and stake > 0
           order by coalesce(closed_at, '') asc"""
    ).fetchall()
    by_event: dict[str, list[sqlite3.Row]] = {}
    for r in bets:
        by_event.setdefault(str(r["event_id"] or r["condition_id"]), []).append(r)
    events: list[tuple[str, float]] = []
    for eid, items in by_event.items():
        rets = [float(i["pnl"]) / float(i["stake"]) for i in items]
        events.append((max(str(i["closed_at"] or "") for i in items), sum(rets) / len(rets)))
    events.sort(key=lambda x: x[0])
    cut = (2 * len(events)) // 3
    train = _bucket_ci_stats([e[1] for e in events[:cut]])
    test = _bucket_ci_stats([e[1] for e in events[cut:]])
    confirmed = bool(
        train["n"] >= 1 and (train["roi"] or 0) > 0
        and test["n"] >= MIN_CONFIRM and test["roi_lo"] is not None and test["roi_lo"] > 0
    )
    all_stats = _bucket_ci_stats([e[1] for e in events])
    return {
        "calibration": cal,
        "bets": {
            "total_bets": len(bets),
            "total_events": len(events),
            "all": all_stats,
            "train": train,
            "test": test,
            "min_confirm": MIN_CONFIRM,
            "confirmed": confirmed,
            "status": "ПОДТВЕРЖДЕНА" if confirmed else "ЭКСПЕРИМЕНТАЛЬНАЯ",
        },
    }


def summary(conn: sqlite3.Connection, now: float | None = None) -> dict[str, Any]:
    now_f = float(now if now is not None else time.time())
    acc = conn.execute("select cash, started_at from paper_account where id = 1").fetchone()
    cash = float(acc["cash"]) if acc else START_CASH
    open_rows = [dict(r) for r in conn.execute("select * from paper_bets where status = 'open' order by opened_at desc").fetchall()]
    closed_all = [dict(r) for r in conn.execute("select * from paper_bets where status = 'closed' order by closed_at desc").fetchall()]
    closed_pnl = sum(float(r.get("pnl") or 0.0) for r in closed_all)
    open_val = 0.0
    open_pnl = 0.0
    for r in open_rows:
        mk = float(r["mark"]) if r["mark"] is not None else float(r["entry_px"])
        open_val += float(r["shares"]) * mk
        open_pnl += float(r["shares"]) * mk - float(r["stake"]) - float(r.get("fee") or 0.0)
    equity = cash + open_val
    curve = [dict(r) for r in conn.execute("select observed_at, cash, equity from equity_snapshots order by id desc limit 200").fetchall()]
    curve.reverse()
    last_snap = conn.execute("select max(ts) as ts from snapshots").fetchone()
    last_ts = float(last_snap["ts"]) if last_snap and last_snap["ts"] is not None else None
    counts = {
        r["status"]: int(r["n"]) for r in conn.execute("select status, count(*) as n from paper_bets group by status")
    }
    assessment_cnt = int(conn.execute("select count(*) from assessments").fetchone()[0])
    source_cnt = int(conn.execute("select count(*) from sources").fetchone()[0])
    market_cnt = int(conn.execute("select count(*) from markets").fetchone()[0])
    decided = {
        r["decision"]: int(r["n"]) for r in conn.execute("select decision, count(*) as n from assessments group by decision")
    }
    last_assessments = [dict(r) for r in conn.execute(
        """select a.*, m.title as market_title, m.question as market_question
           from assessments a join markets m on m.condition_id = a.condition_id
           order by a.id desc limit 40"""
    ).fetchall()]
    return {
        "online": bool(last_ts is not None and (now_f - last_ts) <= 900.0),
        "lastTs": last_ts,
        "ageSec": None if last_ts is None else round(max(0.0, now_f - last_ts), 1),
        "lastCycleAt": get_meta(conn, "last_cycle_at"),
        "lastLlmOkAt": get_meta(conn, "last_llm_ok_at"),
        "lastLlmError": get_meta(conn, "last_llm_error") or None,
        "markets": market_cnt,
        "sources": source_cnt,
        "assessments": assessment_cnt,
        "decisions": decided,
        "betsCounts": counts,
        "paper": {
            "start": START_CASH,
            "cash": round(cash, 2),
            "equity": round(equity, 2),
            "locked": round(open_val, 2),
            "closedPnl": round(closed_pnl, 2),
            "openPnl": round(open_pnl, 2),
            "feesPaid": round(sum(float(r.get("fee") or 0.0) for r in open_rows + closed_all), 4),
            "wins": sum(1 for r in closed_all if float(r.get("pnl") or 0.0) > 0),
            "losses": sum(1 for r in closed_all if float(r.get("pnl") or 0.0) <= 0),
            "open": open_rows,
            "closed": closed_all[:40],
            "curve": curve,
            "perf": compute_perf(START_CASH, equity - START_CASH, acc["started_at"] if acc else None, now_ts=now_f),
        },
        "evaluation": evaluate(conn),
        "recentAssessments": last_assessments,
    }


def dashboard_summary(path: Path | None = None) -> dict[str, Any]:
    target = Path(path) if path is not None else db_path()
    if not target.exists():
        return {
            "online": False, "lastTs": None, "ageSec": None, "lastLlmError": "база ещё не создана",
            "markets": 0, "sources": 0, "assessments": 0, "decisions": {}, "betsCounts": {},
            "paper": {
                "start": START_CASH, "cash": START_CASH, "equity": START_CASH, "locked": 0.0,
                "closedPnl": 0.0, "openPnl": 0.0, "feesPaid": 0.0, "wins": 0, "losses": 0,
                "open": [], "closed": [], "curve": [],
                "perf": compute_perf(START_CASH, 0.0, _now_iso()),
            },
            "evaluation": {"calibration": {"n": 0, "brier_ai": None, "brier_market": None, "buckets": []},
                           "bets": {"total_bets": 0, "total_events": 0, "all": _bucket_ci_stats([]),
                                    "train": _bucket_ci_stats([]), "test": _bucket_ci_stats([]),
                                    "min_confirm": MIN_CONFIRM, "confirmed": False, "status": "ЭКСПЕРИМЕНТАЛЬНАЯ"}},
            "recentAssessments": [],
        }
    conn = connect(target, readonly=True)
    try:
        return summary(conn, time.time())
    finally:
        conn.close()


def _cycle(path: Path, now: float, do_resolve: bool) -> dict[str, Any]:
    """Цикл в отдельном потоке: соединение SQLite создаётся и закрывается в том же потоке."""
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=True) as http:
            return run_once(conn, http, now=now, do_resolve=do_resolve)
    finally:
        conn.close()


async def run_loop(resolve_client: Any = None) -> None:
    """Фоновый цикл: скан + ИИ-оценки + бумага. Живые ордера не ставит."""
    log.info("ai-paper: старт бумажной ИИ-стратегии (политика, старт %.0f $, база %s)", START_CASH, db_path())
    last_resolve = 0.0
    while True:
        try:
            now = time.time()
            do_res = (now - last_resolve) >= RESOLVE_EVERY
            res = await asyncio.to_thread(_cycle, db_path(), now, do_res)
            if do_res:
                last_resolve = now
            log.info(
                "ai-paper цикл: mkts=%d snaps=%d eligible=%d assessed=%d llm_ok=%d llm_err=%d news=%d bets=%d resolved=%d",
                res["markets"], res["snapshots"], res["eligible"], res["assessed"],
                res["llm_ok"], res["llm_errors"], res["news"], res["bets"], res["resolved"],
            )
        except Exception:
            log.warning("ai-paper цикл: ошибка", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


# ---------------------------------------------------------------------------
# Проверка без сети
# ---------------------------------------------------------------------------

def _self_check() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        conn = connect(Path(tmp) / "ai_paper.sqlite")
        try:
            init_db(conn)
            # край после комиссии
            self_edge = side_edge(0.70, 0.62, 0.01)
            expected = 0.70 / (0.62 * (1 + 0.01 * (1 - 0.62))) - 1.0
            assert abs(self_edge - expected) < 1e-9
            assert side_edge(0.5, 0.5, 0.0) == 0.0
            assert side_edge(0.5, 0.0, 0.01) == -9.0
            # разбор ответа ИИ
            parsed = parse_llm_json('```json\n{"p_yes": 0.73, "confidence": "High", "rationale": "ok", "used_news": [1, "x"]}\n```')
            assert parsed["p_yes"] == 0.73 and parsed["confidence"] == "high" and parsed["used_news"] == [1]
            for bad in ("no json", '{"p_yes": 1.2}', '{"confidence": "high"}'):
                try:
                    parse_llm_json(bad)
                    raise AssertionError("должно было упасть: " + bad)
                except LLMError:
                    pass
            # запрос новостей из вопроса
            q = build_news_query("Will the U.S. invade Iran before 2027?")
            assert "invade" in q and "Iran" in q and "the" not in q.split()
            assert summary(conn)["paper"]["equity"] == START_CASH
        finally:
            conn.close()
    print("ai_paper self-check OK")


def main(argv: list[str] | None = None) -> int:
    args_list = list(argv if argv is not None else sys.argv[1:])
    if args_list == ["--self-check"]:
        _self_check()
        return 0
    parser = argparse.ArgumentParser(description="Бумажная ИИ-стратегия по политическим рынкам")
    parser.add_argument("cmd", nargs="?", default="status", choices=("once", "status"))
    args = parser.parse_args(args_list)
    path = db_path()
    if args.cmd == "status":
        print(json.dumps(dashboard_summary(path), ensure_ascii=False, indent=2))
        return 0
    conn = connect(path)
    try:
        init_db(conn)
        with httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=True) as http:
            res = run_once(conn, http)
        print(json.dumps({"result": res, "summary": summary(conn)["paper"]}, ensure_ascii=False, indent=2))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    raise SystemExit(main())
