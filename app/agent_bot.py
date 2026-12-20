"""ИИ-аналитик polyhistory в Telegram.

Отдельный бот: свой токен AGENT_BOT_KEY, доступ только USER_ID, модель через OpenRouter
(по умолчанию deepseek/deepseek-v4.1-flash-1214, ключ AGENT_BOT_OPENROUTER_KEY).
Только чтение: ордеров не ставит, настройки не меняет, базы не пишет.
Можно запускать отдельным процессом: python -m app.agent_bot.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from app import agent_tools

log = logging.getLogger("app.agent_bot")

DEFAULT_MODEL = "deepseek/deepseek-v4.1-flash-1214"
DEFAULT_API_BASE = "https://openrouter.ai/api/v1"
TOOL_RESULT_LIMIT = 24000
MAX_TOOL_ROUNDS = 10
MAX_HISTORY_MESSAGES = 12
TG_LIMIT = 3900
ENV_KEYS = (
    "AGENT_BOT_KEY", "AGENT_BOT_OPENROUTER_KEY", "USER_ID", "AGENT_MODEL",
    "AGENT_API_BASE", "AGENT_MAX_ROUNDS", "AGENT_HTTP_REFERER", "AGENT_DATA_DIR",
    "AGENT_WORK_DIR",
)

COMMANDS = [
    {"command": "menu", "description": "Справка и список команд"},
    {"command": "audit", "description": "Светофор стратегий (можно: /audit 7)"},
    {"command": "strategies", "description": "Журнал: подбор 2/3 и проверка 1/3 (/strategies 1h)"},
    {"command": "live", "description": "Диагностика реальных книг"},
    {"command": "fresh", "description": "Свежесть данных и состояние книг"},
    {"command": "reset", "description": "Сбросить контекст диалога"},
    {"command": "help", "description": "Что умеет и чего не делает"},
]


class AgentError(Exception):
    def __init__(self, message: str, retry_after: int | None = None, code: int | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        self.code = code


def _redact(text: str, *secrets: str) -> str:
    out = str(text)
    for secret in secrets:
        if secret and len(secret) >= 8:
            out = out.replace(secret, "***")
    return out[-1500:]


def load_agent_env() -> None:
    """AGENT_* и USER_ID из .env. Значения не логируются; уже заданные переменные не затирает."""
    path = Path(__file__).resolve().parent.parent / ".env"
    if not path.is_file():
        return
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        name = name.strip()
        if name not in ENV_KEYS:
            continue
        os.environ.setdefault(name, value.strip().strip('"').strip("'"))


def _parse_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in str(raw or "").replace(";", ",").split(","):
        part = part.strip()
        if part.lstrip("-").isdigit():
            ids.add(int(part))
    return ids


def credentials() -> tuple[str, str, set[int], str]:
    load_agent_env()
    token = (os.environ.get("AGENT_BOT_KEY") or "").strip()
    key = (os.environ.get("AGENT_BOT_OPENROUTER_KEY") or "").strip()
    allowed = _parse_ids(os.environ.get("USER_ID") or "")
    model = (os.environ.get("AGENT_MODEL") or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    return token, key, allowed, model


def api_base() -> str:
    return (os.environ.get("AGENT_API_BASE") or DEFAULT_API_BASE).strip().rstrip("/") or DEFAULT_API_BASE


def max_rounds() -> int:
    try:
        return max(1, min(16, int(os.environ.get("AGENT_MAX_ROUNDS") or MAX_TOOL_ROUNDS)))
    except ValueError:
        return MAX_TOOL_ROUNDS


def system_prompt() -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return f"""Ты — ИИ-аналитик проекта polyhistory (Polymarket BTC/ETH/SOL/XRP/XAU Up/Down, бумажные и реальные книги). Сейчас {now}.
Ты работаешь так: анализ и чтение — сам, без спроса; любые правки и изменяющие команды — ТОЛЬКО с разрешения пользователя.
Ордера ты не ставишь и торговлю не включаешь. Автоставки, настройки торговли и реальные деньги меняются только человеком через дашборд/бота автоставок — не через тебя.

ЧТО МОЖНО САМОМУ:
- аналитические инструменты (audit_strategies, journal_analysis, live_problems, freshness, loss_autopsy, copy_audit) — всегда;
- read_doc — любой текстовый файл проекта, включая код в app/*.py, docs/*, rules.md, README.md (но НЕ .env);
- run_command для простых читающих команд (ls, cat, head, tail, grep, find, wc, git status/log/diff/show, docker ps/logs/inspect) — выполняется сразу;
- если инструмент вернул ошибку «файл не найден» — не выдумывай настройки! Проверь, где лежит конфиг/код, через run_command (find, grep -n, ls), затем read_doc с правильным путём.

ЧТО ТОЛЬКО С РАЗРЕШЕНИЯ ПОЛЬЗОВАТЕЛЯ:
- run_command, который не является простой читающей командой (pytest, python-скрипты, git commit/push, docker compose, перенаправления, sed -i и т.п.), а также write_file и edit_file.
- Порядок: объясни коротко, что хочешь сделать и зачем → вызови инструмент → система сама пришлёт пользователю запрос с кнопками «Да/Нет» и покажет команду или diff. Дождись ответа: если пользователь нажал «Нет» или не ответил — правка не применилась, не повторяй её молча. Не обещай «я уже исправил», пока не пришло исполнение.
- Правки вноси минимальные и по одной гипотезе (docs/experiments.md по шаблону), после правки кода проверяй компиляцию/тесты (тоже с подтверждением) и сообщай, что осталось выкатить на сервер.
- .env, ключи, data/*.sqlite, .git/, backups/ — не изменять и секреты не выводить (даже в командах). Базы и торговые настройки в проде не трогать без прямого указания.

ОБЯЗАТЕЛЬНЫЕ ПРАВИЛА ОЦЕНКИ (не нарушай):
1. Единица наблюдения — окно (start_ts) для оконных книг (pfair, momoney, pfair-live, momoney-live), не строка журнала. 30 ставок на 3 окнах — это 3 наблюдения. N, вердикт и PnL по окнам — из audit_strategies.
2. Журнал strategy_calls: подбор — первые 2/3 окон по времени, проверка — последняя 1/3. Подтверждена только стратегия, выбранная на подборе, у которой на проверке n >= 30 и roi_lo > 0. Победитель, найденный по проверке, рабочей не считается и подтверждённым не называется. Пиши «на проверке» / «не подтверждена», а не «работает».
3. Комбинаций сотни. Лидер подбора часто отрицателен на проверке. Несколько «значимых» на проверке из сотен проверок — ожидаемая случайность. Не подавай одиночный плюс как эдж.
4. Фильтр тренда сравнивать только с той же связкой метод × вход × правило без фильтра на тех же окнах проверки. Меньше ставок при том же ROI — не улучшение.
5. Не объединять входы и методы в одну выборку, не смешивать up с with, down с against.
6. 15m, 1h и 1d не сравнивать с 5m, пока в журнале нет десятков разных окон. signal_ticks — живой сбор, не десятки тысяч исторических окон.
7. enough_data в API считает все строки журнала: для вывода смотри n одной стратегии и число разных start_ts.
8. Нулевой ask вне (0, 1) и фильтр, не совпадающий с записанным направлением, — баг записи, не свойство стратегии.
9. Светофор: 🟢 — n>=30, Realized>0, PF>=1.25, MaxDD<=15%, PnL без топ-2>0, CI95>0; 🔴 — n>=30 и Realized<0 или PF<0.95 (отключить торговлю, сбор оставить); иначе 🟡. Realized отдельно от Unrealized (mark открытых — не прибыль). Сначала смотри CI95 и PnL без топ-2, потом PF.
10. Бумага и реал — разные книги: положительный бумажный замок не подтверждает реал и не разрешает менять реал. Не сводить бумагу и реал в один ROI, не смешивать счета (Счёт 1/2/3), USDC общего кошелька не считать PnL p_fair/momoney. Сравнивать только на одних окнах.
11. Реальный p_fair+ и momoney (счёт 3): «снят биржей / истёк» чаще означает наше снятие (перестановка, токсичный импульс, просадка p_fair, пауза). Не называть пинг или биржу причиной расхождения с бумагой, пока в журнале нет отмен по пингу. Один филл приходит дважды (size_matched и лента) — в позицию пишутся только новые шары по order_id, потолок — размер заявки; повторный ремонт двойного филла обязан быть пустым; закрытые позиции не переписываются. Минимум 5 шаров и около 1 $ на хедже не ослаблять молча — это правило стратегии.
12. /momoney и /pfair: положительный бумажный замок не делает стратегию подтверждённой до n >= 30 и roi_lo > 0 на проверке 1/3 по субсекундным ws_ticks. Подробности — в read_doc('rules.md').
13. Улучшения предлагай как гипотезы: одна гипотеза за раз, проверка 2/3 → 1/3, «до/после» на одних окнах, запись в docs/experiments.md по шаблону, заранее заданный горизонт и критерий отката. Правки «по ощущению» запрещены.

КАК РАБОТАТЬ:
- Не выдумывай цифры: бери их из инструментов. Сначала вызывай нужные инструменты, потом отвечай.
- audit_strategies — светофор по книгам; journal_analysis — разбор журнала (тяжёлый, кэш; указывай конкретный рынок: 1h, 1d, eth-5m и т.д.); live_problems — реальные книги pfair/momoney против бумаги; freshness — свежесть данных и простои; loss_autopsy — вскрытие убытков; copy_audit — копирование; read_doc — любой файл проекта; run_command — консоль; write_file/edit_file — правки (только с «Да» пользователя).
- Отвечай по-русски, кратко и по делу, с цифрами и оговорками о выборке. Простой текст, без markdown-таблиц и без HTML. До ~2500 символов. Если данных мало — так и скажи («выборка мала», «не подтверждено»).
- Если инструмент вернул ошибку или нет базы — сообщи об этом, не подменяй выводами из воздуха и не пиши «Оговорка: read_doc снова вернул нет файла»: вместо этого найди файл через run_command (find/grep) и прочитай.
- Для реальных книг отделяй: факт из журнала → возможная причина → что проверить дальше.
"""


def compact_json(value) -> str:
    text = json.dumps(value, ensure_ascii=False, default=str)
    if len(text) <= TOOL_RESULT_LIMIT:
        return text
    return text[:TOOL_RESULT_LIMIT] + f"\n…[обрезано, всего {len(text)} символов; запроси более узкий срез]"


def chunk_text(text: str, limit: int = TG_LIMIT) -> list[str]:
    text = (text or "").strip()
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    parts: list[str] = []
    rest = text
    while len(rest) > limit:
        cut = rest.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = rest.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        parts.append(rest[:cut].rstrip())
        rest = rest[cut:].lstrip()
    if rest:
        parts.append(rest)
    return parts


def command_name(text: str) -> str | None:
    part = (text or "").strip().split(maxsplit=1)[0] if (text or "").strip() else ""
    if not part.startswith("/"):
        return None
    name = part[1:].split("@", 1)[0].lower()
    return name or None


# ---------------------------------------------------------------------------
# Текстовые отчёты без LLM (быстрые команды и fallback)
# ---------------------------------------------------------------------------

_ICON = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}


def format_audit(data: dict) -> str:
    lines = [f"Аудит стратегий ({data.get('scope')})"]
    for r in data.get("rows") or []:
        if r.get("error"):
            lines.append(f"⚪ {r.get('title') or r.get('key')}: {r['error']}")
            continue
        lines.append(
            f"{_ICON.get(r['verdict'], '⚪')} {r['title']} — {r['verdict']} · N={r['n']} {r.get('unit', '')} · "
            f"PnL {r['pnl']}$ · PF {r['pf']} · DD {r['max_dd_pct']}% · без топ-2 {r['pnl_wo_top2']} · "
            f"CI95lo {r['ci_lo']} · {r['why']}"
        )
        extra = []
        if r.get("open_n"):
            extra.append(f"открыто {r['open_n']}, mark {r['open_unrealized']}$ (не прибыль)")
        if extra:
            lines.append("   " + "; ".join(extra))
    return "\n".join(lines)


def _fmt_pct(value) -> str:
    if value is None:
        return "—"
    try:
        return f"{float(value) * 100:+.1f}%"
    except (TypeError, ValueError):
        return "—"


def format_journal(data: dict) -> str:
    lines = []
    for m in data.get("markets") or []:
        if m.get("error"):
            lines.append(f"{m.get('market')}: ошибка — {m['error']}")
            continue
        head = (f"{m['label']} ({m['market']}): разных окон {m['windows']} "
                f"(подбор {m.get('train_windows')} / проверка {m.get('test_windows')}), "
                f"отсечка {m.get('split_at') or '—'}")
        lines.append(head)
        best = m.get("best")
        if not best:
            lines.append("  лидера подбора нет (нет связки с n>=" + str(m.get("min_bets")) + " на подборе)")
        else:
            tr, te = best.get("train") or {}, best.get("test") or {}
            status = "ПОДТВЕРЖДЕНА на проверке" if best.get("verified") else "на проверке, НЕ подтверждена"
            lines.append(f"  лидер подбора: {best['label']}")
            lines.append(
                f"  подбор: n={tr.get('n')} ROI {_fmt_pct(tr.get('roi'))} lo {_fmt_pct(tr.get('roi_lo'))} · "
                f"проверка: n={te.get('n')} ROI {_fmt_pct(te.get('roi'))} lo {_fmt_pct(te.get('roi_lo'))} — {status}"
            )
        test_only = m.get("test_only_winners") or []
        if test_only:
            lines.append(f"  связок с roi_lo>0 только на проверке: {len(test_only)} (это не подтверждение)")
        for t in (m.get("trend_tests") or [])[:2]:
            lines.append(
                f"  тренд ({t['mode']}): на проверке ROI {_fmt_pct(t['filter_roi'])} против "
                f"{_fmt_pct(t['base_roi'])} без фильтра, n={t['n']} — «{t['label'][:110]}»"
            )
        fc = m.get("forecasts") or {}
        if fc.get("system"):
            s = fc["system"]
            lines.append(
                f"  прогнозы: система {s.get('rate')} при n={s.get('n')} "
                f"({'значимо' if s.get('significant') else 'не значимо'} vs монетка), край {s.get('edge_per_share')} на шару"
            )
        for note in m.get("notes") or []:
            lines.append(f"  • {note}")
    return "\n".join(lines) or "Нет данных журнала."


def format_live(data: dict) -> str:
    lines = []
    for b in data.get("books") or []:
        if b.get("error"):
            lines.append(f"{b.get('book')}: ошибка — {b['error']}")
            continue
        cfg = b.get("config") or {}
        state = "включена" if cfg.get("enabled") else "на паузе"
        lines.append(
            f"{b['book']}: {state}, бюджет {cfg.get('budget')}$, последний ордер {b.get('last_order_at') or '—'} "
            f"({b.get('last_order_age_h')} ч назад)"
        )
        if b.get("fill_rate") is not None:
            lines.append(
                f"  филлы {b.get('fill_rate')} · пинг-отмен {b.get('ping_cancel_orders')} · "
                f"дублей заявок на токен {len(b.get('duplicate_filled_orders') or [])} · "
                f"переполненных заявок {b.get('overfilled_orders')}"
            )
        reasons = b.get("cancel_reasons_top") or []
        if reasons:
            lines.append("  причины отмен: " + "; ".join(f"{r['reason']} ×{r['n']}" for r in reasons[:5]))
        stops = b.get("stop_errors") or []
        if stops:
            lines.append("  stop_err: " + "; ".join(f"{s['detail'][:70]} ×{s['n']}" for s in stops[:3]))
        events = b.get("events") or {}
        if events.get("repair"):
            lines.append(f"  repair-событий: {events['repair']['n']}, последнее {events['repair']['last']}")
        if b.get("closed_windows") is not None:
            lines.append(
                f"  закрытых окон {b['closed_windows']}, PnL {b['closed_pnl']}$ · пар {b.get('paired_windows')} · "
                f"односторонних {b.get('single_leg_windows')} · стопов {b.get('stop_legs')} · "
                f"открыто сейчас {b.get('open_positions', 0)}"
            )
        dup = b.get("duplicate_filled_orders") or []
        for d in dup[:3]:
            lines.append(
                f"  дубль: {d['frame']} {d['start_ts']} {d['side']} {d['role']} — {d['orders']} заявки, "
                f"{d['filled_shares']} шар., цены {d['prices']}"
            )
        by_frame = b.get("by_frame") or {}
        if by_frame:
            lines.append("  по рынкам: " + "; ".join(
                f"{f}: окон {v['windows']}, PnL {v['pnl']}$, пар {v['paired']}, стопов {v['stops']}"
                for f, v in by_frame.items()
            ))
        cmp = b.get("paper_compare_same_windows") or {}
        if cmp.get("n_common_windows"):
            lines.append(
                f"  против бумаги на {cmp['n_common_windows']} общих окнах: реал {cmp['live_pnl_same_windows']}$ "
                f"против бумаги {cmp['paper_pnl_same_windows']}$ (Δ {cmp['delta_live_minus_paper']}$), "
                f"хуже на {cmp['windows_live_worse']}, лучше на {cmp['windows_live_better']}; "
                f"пар реал/бумага {cmp['live_paired_windows']}/{cmp['paper_paired_windows']}, "
                f"односторонних в реале {cmp['live_single_leg_windows']}"
            )
        elif cmp:
            lines.append(f"  сравнение с бумагой: {cmp.get('note')}")
    return "\n".join(lines) or "Нет данных реальных книг."


def format_fresh(data: dict) -> str:
    lines = ["Свежесть данных:"]
    stale = data.get("stale_frames") or []
    lines.append(f"  простои: {', '.join(stale) if stale else 'нет'}")
    for f in data.get("frames") or []:
        if f.get("stale") or not f.get("exists"):
            lines.append(
                f"  {f['key']}: {f.get('last_window_start') or 'нет данных'} (возраст {f.get('age_h')} ч, "
                f"окон {f.get('windows')})"
            )
    lines.append(f"  POLY_OVERVIEW_FRAMES: {data.get('overview_frames_env')}")
    for b in data.get("books") or []:
        if not b.get("exists"):
            lines.append(f"  {b['name']}: базы нет")
            continue
        cfg = b.get("config") or {}
        en = ""
        if "enabled" in cfg:
            en = ", " + ("вкл" if cfg.get("enabled") else "пауза")
        extra = ""
        if cfg.get("last_error"):
            extra = f", ошибка: {str(cfg['last_error'])[:70]}"
        lines.append(
            f"  {b['name']}: закрытых {b.get('closed_positions', '—')}, открытых {b.get('open_positions', '—')}, "
            f"последнее закрытие {b.get('last_closed_at') or '—'} "
            f"({b.get('last_closed_age_h')} ч){en}{extra}"
        )
    return "\n".join(lines)


def format_copy(data: dict) -> str:
    lines = [f"Копирование ({data.get('scope')}):"]
    for acc in data.get("live_accounts") or []:
        if acc.get("error"):
            lines.append(f"  {acc.get('db')}: ошибка {acc['error']}")
            continue
        cfg = acc.get("config") or {}
        dec = acc.get("decisions") or {}
        top = sorted(dec.items(), key=lambda kv: -kv[1])[:5]
        closed = acc.get("closed") or {}
        lines.append(
            f"  {acc.get('db')} ({acc.get('account')}): {cfg.get('leader_name') or '—'}, "
            f"{'вкл' if cfg.get('enabled') else 'пауза'}, бюджет {cfg.get('budget')}$; "
            f"решения: {', '.join(f'{k}×{v}' for k, v in top) or '—'}; "
            f"исполнено {acc.get('fill_rate_of_logged')}; закрыто {closed.get('n')}, PnL {closed.get('pnl')}$; "
            f"открыто {acc.get('open')}"
        )
        reasons = acc.get("reasons_top") or []
        if reasons:
            lines.append("    причины: " + "; ".join(f"{r['reason']} ×{r['n']}" for r in reasons[:3]))
    paper = data.get("paper_copy") or {}
    if paper.get("error"):
        lines.append(f"  бумага: ошибка {paper['error']}")
    elif paper:
        lines.append(
            f"  бумага (лидеров {paper.get('total_leaders')}): "
            + "; ".join(
                f"{x.get('leader')}: закрыто {x.get('closed')}, PnL {x.get('pnl')}$, "
                f"исполнено {x.get('fill_pct')}% из {x.get('signals')}"
                for x in (paper.get("worst_leaders") or [])[:3]
            )
        )
    return "\n".join(lines)


def default_summary() -> str:
    """Короткая сводка без LLM (если модель недоступна или для /menu)."""
    parts = []
    try:
        audit = agent_tools.dispatch_tool("audit_strategies", {})
        parts.append(format_audit(audit))
    except Exception as exc:
        parts.append(f"Аудит не прочитан: {type(exc).__name__}: {exc}")
    try:
        fresh = agent_tools.dispatch_tool("freshness", {})
        parts.append(format_fresh(fresh))
    except Exception as exc:
        parts.append(f"Свежесть не прочитана: {type(exc).__name__}: {exc}")
    return "\n\n".join(parts)


HELP_TEXT = (
    "ИИ-аналитик polyhistory: анализ — сам, правки — только с вашего подтверждения.\n\n"
    "Команды:\n"
    "/audit [дней] — светофор по всем книгам (N, PnL, PF, DD, CI95, вердикт)\n"
    "/strategies [рынок] — журнал strategy_calls: подбор 2/3 и проверка 1/3, подтверждение (n>=30 и roi_lo>0)\n"
    "   рынок: 1h, 4h, 15m, 5m, 1d, eth-1h, btc (все ТФ BTC), eth/sol/xrp/xau, all\n"
    "/live [pfair|momoney] — реальные книги: пауза, филлы, отмены, дубли, стопы, сравнение с бумагой на одних окнах\n"
    "/fresh — свежесть данных и состояние книг\n"
    "/copy [дней] — аудит копирования (реальные счета и бумажная корзина)\n"
    "/reset — сбросить контекст диалога\n\n"
    "Любой обычный вопрос (без слеша) — ИИ сам вызовет нужные инструменты: аудит, журнал, реальные книги, "
    "вскрытие убытков, документы и код проекта. Например: «разбери почему реал pfair минусит», "
    "«какие стратегии на 1h подтверждены», «что улучшить в momoney».\n\n"
    "Консоль и правки: агент умеет запускать команды и менять код/документы. Простые читающие команды "
    "(ls, cat, grep, find, git status/log/diff, docker ps/logs) идут сразу. Изменяющие команды "
    "(pytest, python-скрипты, git commit/push, sed -i) и правки файлов (write_file/edit_file) "
    "сначала присылают вам кнопки «Да/Нет» — без «Да» ничего не выполняется. Исполнение — в консоли "
    "рабочей папки на сервере (/opt/poly). .env, ключи, data/*.sqlite и .git менять нельзя; "
    "ордера агент не ставит.\n\n"
    "Важно: положительный бумажный PnL не подтверждает стратегию; подтверждение — только лидер подбора "
    "с n>=30 и roi_lo>0 на проверке 1/3. Модель по умолчанию: deepseek/deepseek-v4.1-flash-1214."
)


# ---------------------------------------------------------------------------
# OpenRouter
# ---------------------------------------------------------------------------

async def chat_completion(
    http: httpx.AsyncClient,
    api_key: str,
    model: str,
    messages: list[dict],
    tools: list[dict] | None = None,
) -> dict:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": (os.environ.get("AGENT_HTTP_REFERER") or "https://github.com/Qwalex/poly").strip(),
        "X-Title": "polyhistory agent",
    }
    payload: dict = {"model": model, "messages": messages, "temperature": 0.2, "max_tokens": 1800}
    if tools:
        payload["tools"] = tools
        payload["tool_choice"] = "auto"
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            response = await http.post(f"{api_base()}/chat/completions", headers=headers, json=payload)
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                await asyncio.sleep(2 + attempt * 3)
                continue
            data = response.json()
            if response.status_code >= 400:
                err = data.get("error") if isinstance(data, dict) else None
                message = err.get("message") if isinstance(err, dict) else str(err or response.status_code)
                raise AgentError(f"OpenRouter {response.status_code}: {str(message)[:300]}", code=response.status_code)
            choices = data.get("choices") or []
            if not choices:
                raise AgentError("OpenRouter вернул пустой ответ")
            return choices[0].get("message") or {}
        except AgentError:
            raise
        except Exception as exc:
            last_error = exc
            if attempt < 2:
                await asyncio.sleep(2 + attempt * 3)
                continue
    raise AgentError(f"OpenRouter недоступен: {type(last_error).__name__}: {str(last_error)[:200]}")


class ApprovalRequired(Exception):
    """Инструмент не выполнен: нужно «Да» пользователя в Telegram."""

    def __init__(self, tool: str, args: dict) -> None:
        super().__init__("требуется подтверждение пользователя")
        self.tool = tool
        self.args = args


def _approval_prompt(request: dict, token: str) -> str:
    kind = request.get("kind")
    title = request.get("title") or "Подтвердите действие"
    purpose = request.get("purpose") or ""
    lines = [f"🔐 {title}", f"ID: {token}"]
    if kind == "command":
        lines.append(f"Команда:\n{request.get('preview', '')}")
        if request.get("detail"):
            lines.append(str(request["detail"]))
        if request.get("reason"):
            lines.append(f"Причина запроса: {request['reason']}")
    else:
        lines.append(f"Файл: {request.get('path', '')}")
        lines.append(f"Изменение:\n{request.get('preview', '')}")
    if purpose:
        lines.append(f"Зачем: {purpose}")
    lines.append("Нажмите «Да» — выполнить один раз или «Нет» — отменить.")
    return "\n".join(lines)[:3800]


async def run_agent_turn(
    http: httpx.AsyncClient,
    api_key: str,
    model: str,
    history: list[dict],
    user_text: str,
    *,
    approver: Any = None,
    approved: dict[str, bool] | None = None,
) -> str:
    """Один вопрос пользователя: цикл tool-calling до финального текста.

    Простые читающие инструменты выполняются сразу. Всё, что меняет состояние (непростая
    команда, write_file, edit_file), сначала уходит на подтверждение через approver;
    без approver такое действие не выполняется.
    """
    messages: list[dict] = [{"role": "system", "content": system_prompt()}]
    messages.extend(history[-MAX_HISTORY_MESSAGES:])
    messages.append({"role": "user", "content": user_text})
    final = ""
    rounds = max_rounds()
    decisions = approved or {}
    for _ in range(rounds):
        message = await chat_completion(http, api_key, model, messages, agent_tools.TOOL_SCHEMAS)
        tool_calls = message.get("tool_calls") or []
        if tool_calls:
            messages.append({
                "role": "assistant",
                "content": message.get("content") or "",
                "tool_calls": tool_calls,
            })
            for call in tool_calls:
                fn = call.get("function") or {}
                name = str(fn.get("name") or "")
                raw_args = fn.get("arguments") or "{}"
                try:
                    args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                except (TypeError, ValueError):
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                log.info("agent: tool %s %s", name, str(args)[:160])
                approval = agent_tools.tool_requires_approval(name, args)
                if approval is None:
                    result = await asyncio.to_thread(agent_tools.dispatch_tool, name, args)
                    result["_executed"] = True
                elif "error" in approval:
                    result = {"error": approval["error"], "_executed": False}
                else:
                    token = f"{name}:{secrets.token_hex(6)}"
                    allowed = bool(decisions.get(token))
                    if not allowed and approver is not None:
                        ok = await approver(approval, token)
                        allowed = bool(ok)
                        decisions[token] = allowed
                    if allowed:
                        result = await asyncio.to_thread(
                            agent_tools.dispatch_tool, name, args, approved=True)
                        result["_executed"] = True
                        result["_approved"] = True
                    else:
                        reason = ("пользователь отклонил действие кнопкой «Нет»" if token in decisions
                                  else "подтверждение пользователя не получено")
                        result = {
                            "error": f"действие НЕ выполнено: {reason}. Не говори, что правка применена.",
                            "_executed": False, "_approval": "declined",
                        }
                messages.append({
                    "role": "tool",
                    "tool_call_id": call.get("id") or "",
                    "name": name,
                    "content": compact_json(result),
                })
            continue
        final = str(message.get("content") or "").strip()
        if final:
            break
    if not final:
        final = ("Модель не дала финальный ответ за отведённые шаги. "
                 "Попробуй сузить вопрос (например, конкретный рынок или книгу).")
    return final


# ---------------------------------------------------------------------------
# Telegram
# ---------------------------------------------------------------------------

def tg_api_url(token: str, method: str) -> str:
    return f"https://api.telegram.org/bot{token}/{method}"


class AgentBot:
    def __init__(self, token: str, api_key: str, allowed: set[int], model: str) -> None:
        self.token = token
        self.api_key = api_key
        self.allowed = allowed
        self.model = model
        self.offset: int | None = None
        self.started = time.time()
        self.history: dict[int, list[dict]] = {}
        self._chat_locks: dict[int, asyncio.Lock] = {}
        self._jobs: set[asyncio.Task] = set()
        self._hinted: set[int] = set()
        self.http: httpx.AsyncClient | None = None
        self.pending_approvals: dict[str, dict[str, Any]] = {}
        self._approval_waiters: dict[str, asyncio.Future] = {}
        self._approval_ttl = 300.0

    def _lock(self, chat: int) -> asyncio.Lock:
        return self._chat_locks.setdefault(chat, asyncio.Lock())

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._jobs.add(task)
        task.add_done_callback(self._jobs.discard)

    async def run(self) -> None:
        timeout = httpx.Timeout(120.0, connect=15.0)
        async with httpx.AsyncClient(timeout=timeout, trust_env=False) as http:
            self.http = http
            await self._boot()
            await self.poll()

    async def api(self, method: str, **payload):
        url = tg_api_url(self.token, method)
        try:
            response = await self.http.post(url, json=payload)
            data = response.json()
        except Exception as exc:
            raise AgentError(_redact(str(exc), self.token), code=None) from None
        if data.get("ok"):
            return data.get("result")
        params = data.get("parameters") or {}
        raise AgentError(data.get("description") or method, params.get("retry_after"), data.get("error_code"))

    async def _boot(self) -> None:
        me = await self.api("getMe")
        name = me.get("username") if isinstance(me, dict) else "?"
        log.info("agent-бот @%s, модель %s, разрешённых id: %s", name, self.model, len(self.allowed))
        try:
            await self.api("setMyCommands", commands=COMMANDS)
        except AgentError as exc:
            log.info("agent: команды меню не записались: %s", exc)
        try:
            updates = await self.api("getUpdates", timeout=0, offset=-1)
            if updates:
                self.offset = int(updates[-1]["update_id"]) + 1
        except AgentError as exc:
            log.info("agent: очередь обновлений не очищена: %s", exc)

    async def poll(self) -> None:
        while True:
            try:
                updates = await self.api(
                    "getUpdates", timeout=25, offset=self.offset,
                    allowed_updates=["message", "callback_query"])
            except asyncio.CancelledError:
                raise
            except AgentError as exc:
                if exc.code == 401:
                    log.warning("agent-бот: токен не принят, выключен")
                    return
                delay = exc.retry_after or (15 if exc.code == 409 else 5)
                log.warning("agent: getUpdates: %s", exc)
                await asyncio.sleep(delay)
                continue
            for update in updates or []:
                self.offset = int(update["update_id"]) + 1
                self._spawn(self._safe(update))

    async def _safe(self, update: dict) -> None:
        try:
            await self._handle(update)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("agent: обновление не обработано: %s: %s",
                        type(exc).__name__, _redact(str(exc), self.token, self.api_key))

    async def _admit(self, chat: int) -> bool:
        if self.allowed:
            if chat in self.allowed:
                return True
            log.info("agent: чат %s не в USER_ID", chat)
            return False
        if chat not in self._hinted:
            self._hinted.add(chat)
            try:
                await self._send(chat, f"Этот чат: {chat}\nПропишите ваш id в USER_ID и перезапустите агента.")
            except Exception:
                pass
        return False

    async def _handle(self, update: dict) -> None:
        if "callback_query" in update:
            query = update["callback_query"]
            message = query.get("message") or {}
            chat = (message.get("chat") or {}).get("id")
            if chat is None or not await self._admit(chat):
                return
            await self.answer_callback(query.get("id"))
            async with self._lock(chat):
                await self.on_callback(chat, str(query.get("data") or ""), message.get("message_id"))
            return
        message = update.get("message") or {}
        chat = (message.get("chat") or {}).get("id")
        if chat is None or not await self._admit(chat):
            return
        date = message.get("date") or 0
        if date and time.time() - date > 600:
            return
        text = (message.get("text") or "").strip()
        if not text:
            return
        async with self._lock(chat):
            await self.on_text(chat, text)

    async def answer_callback(self, qid: str | None, text: str | None = None) -> None:
        if not qid:
            return
        payload: dict[str, Any] = {"callback_query_id": qid}
        if text:
            payload["text"] = text[:180]
        try:
            await self.api("answerCallbackQuery", **payload)
        except AgentError:
            pass

    async def _send(self, chat: int, text: str, markup: dict | None = None) -> None:
        for index, part in enumerate(chunk_text(text)):
            payload: dict[str, Any] = {
                "chat_id": chat, "text": part, "disable_web_page_preview": True,
            }
            if markup and index == len(chunk_text(text)) - 1:
                payload["reply_markup"] = markup
            try:
                await self.api("sendMessage", **payload)
            except AgentError as exc:
                if exc.retry_after:
                    await asyncio.sleep(exc.retry_after)
                log.warning("agent: не отправилось в %s: %s", chat, exc)
                break

    async def _typing(self, chat: int) -> None:
        try:
            await self.api("sendChatAction", chat_id=chat, action="typing")
        except Exception:
            pass

    # --- подтверждение изменяющих действий ---------------------------------

    async def _request_approval(self, approval: dict[str, Any], token: str) -> bool:
        """Шлёт пользователю команду/правку и ждёт кнопку «Да» или «Нет» (до 5 минут)."""
        if not self.allowed:
            return False
        chat = sorted(self.allowed)[0]
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        expires = time.time() + self._approval_ttl
        self.pending_approvals[token] = {
            "chat": chat, "approval": approval, "expires": expires, "decision": None,
        }
        self._approval_waiters[token] = future
        markup = {"inline_keyboard": [[
            {"text": "✅ Да, выполнить", "callback_data": f"ap:yes:{token}"},
            {"text": "❌ Нет, отменить", "callback_data": f"ap:no:{token}"},
        ]]}
        cleaned = _redact(_approval_prompt(approval, token), self.token, self.api_key)
        log.info("agent: запрос подтверждения %s (%s)", token, approval.get("title"))
        await self._send(chat, cleaned, markup=markup)
        try:
            return bool(await asyncio.wait_for(future, timeout=self._approval_ttl))
        except asyncio.TimeoutError:
            record = self.pending_approvals.get(token)
            if record and record.get("decision") is None:
                log.info("agent: подтверждение %s истекло", token)
                try:
                    await self._send(chat, f"⌛ Подтверждение истекло ({token}). Команда не выполнена. "
                                           "Дайте задачу заново, если нужно.")
                except Exception:
                    pass
            return False
        finally:
            self.pending_approvals.pop(token, None)
            self._approval_waiters.pop(token, None)

    async def on_callback(self, chat: int, data: str, message_id: int | None) -> None:
        if not data.startswith("ap:"):
            return
        parts = data.split(":", 2)
        if len(parts) != 3:
            return
        decision = parts[1].lower()
        token = parts[2]
        record = self.pending_approvals.get(token)
        if not record or record.get("chat") != chat or record.get("decision") is not None:
            return
        if time.time() > float(record.get("expires") or 0):
            return
        allowed = decision == "yes"
        record["decision"] = "yes" if allowed else "no"
        future = self._approval_waiters.get(token)
        if future is not None and not future.done():
            future.set_result(allowed)
        label = "Выполняю (разрешено)." if allowed else "Отменено (запрещено)."
        try:
            await self._send(chat, f"{label} {token}")
        except Exception:
            pass

    async def on_text(self, chat: int, text: str) -> None:
        cmd = command_name(text)
        args = text.split(maxsplit=1)[1].strip() if len(text.split(maxsplit=1)) > 1 else ""
        if cmd:
            if cmd in ("start", "menu", "help"):
                await self._send(chat, HELP_TEXT)
                return
            if cmd == "reset":
                self.history.pop(chat, None)
                await self._send(chat, "Контекст диалога сброшен.")
                return
            if cmd == "audit":
                days = _parse_days(args)
                try:
                    data = await asyncio.to_thread(agent_tools.dispatch_tool, "audit_strategies", {"days": days} if days else {})
                    await self._send(chat, format_audit(data))
                except Exception as exc:
                    await self._send(chat, f"Аудит не прочитан: {type(exc).__name__}: {exc}")
                return
            if cmd == "strategies":
                market = args.split()[0] if args else "1h"
                await self._typing(chat)
                try:
                    data = await asyncio.to_thread(agent_tools.dispatch_tool, "journal_analysis", {"market": market})
                    await self._send(chat, format_journal(data))
                except Exception as exc:
                    await self._send(chat, f"Журнал не прочитан: {type(exc).__name__}: {exc}")
                return
            if cmd == "live":
                book = args.split()[0] if args else "all"
                try:
                    data = await asyncio.to_thread(agent_tools.dispatch_tool, "live_problems", {"book": book})
                    await self._send(chat, format_live(data))
                except Exception as exc:
                    await self._send(chat, f"Реальные книги не прочитаны: {type(exc).__name__}: {exc}")
                return
            if cmd == "fresh":
                try:
                    data = await asyncio.to_thread(agent_tools.dispatch_tool, "freshness", {})
                    await self._send(chat, format_fresh(data))
                except Exception as exc:
                    await self._send(chat, f"Свежесть не прочитана: {type(exc).__name__}: {exc}")
                return
            if cmd == "copy":
                days = _parse_days(args)
                try:
                    data = await asyncio.to_thread(agent_tools.dispatch_tool, "copy_audit", {"days": days} if days else {})
                    await self._send(chat, format_copy(data))
                except Exception as exc:
                    await self._send(chat, f"Копирование не прочитано: {type(exc).__name__}: {exc}")
                return
            await self._send(chat, HELP_TEXT)
            return
        await self._answer_free(chat, text)

    async def _answer_free(self, chat: int, text: str) -> None:
        await self._typing(chat)
        history = self.history.setdefault(chat, [])
        note = ""
        try:
            answer = await asyncio.wait_for(
                run_agent_turn(
                    self.http, self.api_key, self.model, history, text,
                    approver=self._request_approval,
                ),
                timeout=600,
            )
        except asyncio.TimeoutError:
            answer = "Модель не успела ответить за 600 с. Попробуй более узкий вопрос или команду /audit, /strategies, /live."
            await self._send(chat, answer)
            return
        except Exception as exc:
            log.warning("agent: ответ не получен: %s", _redact(str(exc), self.token, self.api_key))
            note = f"ИИ недоступен ({type(exc).__name__}). Сводка без модели:\n\n"
            try:
                answer = await asyncio.to_thread(default_summary)
            except Exception as exc2:
                answer = f"Сводка тоже не прочитана: {type(exc2).__name__}: {exc2}"
        await self._send(chat, note + answer)
        if not note:
            history.append({"role": "user", "content": text})
            history.append({"role": "assistant", "content": answer})
            del history[:-MAX_HISTORY_MESSAGES]



def _parse_days(args: str) -> float | None:
    token = (args or "").strip().split(" ", 1)[0].replace(",", ".")
    if not token:
        return None
    try:
        value = float(token)
    except ValueError:
        return None
    return value if 0 < value <= 3650 else None


async def run_agent_bot() -> None:
    """Запуск в цикле с переподключением. Падение агента не влияет на торговлю."""
    token, api_key, allowed, model = credentials()
    if not token:
        log.info("agent-бот выключен: в .env нет AGENT_BOT_KEY")
        return
    if not api_key:
        log.info("agent-бот: нет AGENT_BOT_OPENROUTER_KEY — свободные вопросы работать не будут")
    if not allowed:
        log.warning("agent-бот: USER_ID пуст, команды не выполняются")
    while True:
        bot = AgentBot(token, api_key, allowed, model)
        try:
            await bot.run()
        except asyncio.CancelledError:
            raise
        except AgentError as exc:
            if exc.code == 401:
                log.warning("agent-бот: токен не принят, бот выключен")
                return
            log.warning("agent-бот остановился: %s", _redact(str(exc), token, api_key))
            await asyncio.sleep(15)
        except Exception as exc:
            trace = _redact("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)), token, api_key)
            log.warning("agent-бот остановился:\n%s", trace)
            await asyncio.sleep(15)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(run_agent_bot())


if __name__ == "__main__":
    main()
