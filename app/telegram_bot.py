"""Телеграм-бот автоставок. Ордер сам не создаёт: только читает состояние и вызывает AutoTrader.

Запуск вместе с сервером. Без TG_TOKEN молчит. Команды принимает только из TELEGRAM_CHAT_ID.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from app import db
from app.i18n import QUIET_SKIP_MARKS, market_label, tr
from app.timeframes import TIMEFRAMES
from app.trading import utc_day_start

log = logging.getLogger("app.telegram")

TZ = ZoneInfo("Europe/Moscow")
TFS = db.AUTO_TFS
STALE_ON = 60
STALE_OFF = 15
START_GRACE = 90
STATE_PATH = db.DATA_DIR / "telegram_state.json"
OUTBOX_PATH = db.DATA_DIR / "telegram_outbox.sqlite"
OUTBOX_RETRY_AFTER = 15.0
OUTBOX_TTL = 24 * 3600
OUTBOX_MAX_TRIES = 48
OUTBOX_KEEP_DAYS = 7
_OUTBOX_LOCK = threading.Lock()

PROG = {"off": tr("none"), "add": tr("add stake"), "multiply": tr("multiply stake")}
PROG_ORDER = ("off", "add", "multiply")
STATUS = {
    "filled": tr("filled"), "skipped": tr("not placed"), "rejected": tr("not filled"),
    "unconfirmed": tr("unconfirmed"), "reserved": tr("reserved"), "sending": tr("sent"),
}
FIELDS = {
    "base": ("base_usd", tr("Base"), tr("from 0.01 to 10000")),
    "max": ("max_usd", tr("Cap"), tr("not below the base")),
    "day": ("daily_loss_usd", tr("Daily limit"), tr("above zero, in dollars")),
    "slip": ("slippage", tr("Price tolerance"), tr("from 0 to 0.50 above the alert price")),
    "pause": ("pause_hours", tr("Pause"), tr("pause after a loss, 0 is off")),
    "add": ("add_usd", tr("Add amount"), tr("above zero")),
    "factor": ("factor", tr("Multiplier"), tr("from 1.01 to 10")),
}
NOTIFY_LABELS = {
    "signals": tr("Signals"),
    "results": tr("Bets and results"),
    "skips": tr("Skipped turn"),
    "leaders": tr("Strategy change"),
    "stale": tr("Collector stalled"),
}
DEFAULT_NOTIFY = {key: False for key in NOTIFY_LABELS}
# Старые файлы состояния были со всеми ключами True, и отсутствующий ключ тоже слал сообщение.
NOTIFY_REV = 2
_SKIP_NOISE = QUIET_SKIP_MARKS
COMMANDS = [
    {"command": "menu", "description": tr("Auto-bet status")},
    {"command": "balance", "description": tr("pUSD balance on Polymarket")},
    {"command": "bets", "description": tr("Recent bets")},
    {"command": "alerts", "description": tr("Strategy signals")},
    {"command": "help", "description": tr("What the bot does and does not do")},
    {"command": "stop", "description": tr("Master stop for auto-bets")},
]


class TelegramError(Exception):
    def __init__(self, description: str, code: int | None = None, retry_after: int | None = None):
        super().__init__(description)
        self.code = code
        self.retry_after = retry_after


def _redact(text: str, token: str) -> str:
    if token and len(token) >= 8:
        text = text.replace(token, "***")
    return text[-1500:]


_ENV_KEYS = ("TG_TOKEN", "TG_CHAT_ID", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID")


def load_telegram_env() -> None:
    """TG_TOKEN и TELEGRAM_* из .env. Уже заданные переменные не затирает, значения не пишет в лог."""
    path = Path(__file__).resolve().parent.parent / ".env"
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        name = name.strip()
        if name not in _ENV_KEYS and not name.startswith("TELEGRAM_"):
            continue
        os.environ.setdefault(name, value.strip().strip('"').strip("'"))


def credentials() -> tuple[str, set[int]]:
    load_telegram_env()
    token = (os.environ.get("TG_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    raw = os.environ.get("TG_CHAT_ID") or os.environ.get("TELEGRAM_CHAT_ID") or ""
    chats: set[int] = set()
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.lstrip("-").isdigit():
            chats.add(int(part))
    return token, chats


def _outbox_connect() -> sqlite3.Connection:
    """Очередь недоставленных уведомлений: отдельная база, сбои не должны ронять торговлю."""
    OUTBOX_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(OUTBOX_PATH, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at REAL NOT NULL,
            chat_id INTEGER NOT NULL,
            text TEXT NOT NULL,
            tries INTEGER NOT NULL DEFAULT 0,
            next_try_at REAL NOT NULL,
            last_error TEXT NOT NULL DEFAULT '',
            delivered_at REAL
        )""")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (delivered_at, next_try_at, id)")
    return conn


def _send_telegram_chat(client: httpx.Client, token: str, chat: int, body: str) -> tuple[bool, str]:
    """Одна попытка отправки одному чату. Исключение не поднимает: (успех, причина)."""
    try:
        response = client.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={
                "chat_id": chat,
                "text": body[:4000],
                "disable_web_page_preview": True,
            },
        )
        try:
            data = response.json()
        except Exception:
            data = {}
        if response.status_code == 200 and data.get("ok"):
            return True, ""
        desc = data.get("description") or f"HTTP {response.status_code}"
        return False, _redact(str(desc), token)
    except Exception as exc:
        return False, _redact(str(exc), token)


def _outbox_enqueue(body: str, chats: set[int], reason: str) -> bool:
    now = time.time()
    try:
        with _OUTBOX_LOCK:
            conn = _outbox_connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                for chat in sorted(chats):
                    conn.execute(
                        "INSERT INTO outbox (created_at, chat_id, text, next_try_at, last_error) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (now, int(chat), body[:4000], now + OUTBOX_RETRY_AFTER, reason[:300]),
                    )
                conn.execute("COMMIT")
                return True
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
                raise
            finally:
                conn.close()
    except Exception as exc:
        log.warning("телеграм: очередь недоступна: %s", _redact(str(exc), ""))
        return False


def _ping_body(text) -> str:
    body = str(text or "").strip()
    return body if len(body) <= 4000 else body[:3999] + "…"


def _prune_outbox(conn: sqlite3.Connection, now: float) -> None:
    keep = now - OUTBOX_KEEP_DAYS * 24 * 3600
    try:
        conn.execute(
            "DELETE FROM outbox WHERE (delivered_at IS NOT NULL AND delivered_at < ?) "
            "OR (delivered_at IS NULL AND created_at < ?)",
            (keep, now - OUTBOX_TTL),
        )
    except sqlite3.Error:
        pass


def flush_outbox(limit: int = 50, now: float | None = None) -> dict:
    """Повторяет недоставленные сообщения из outbox. Вызывается из цикла бота и при старте."""
    now = time.time() if now is None else float(now)
    token, chats = credentials()
    if not token or not chats:
        return {"sent": 0, "kept": 0, "dropped": 0}
    sent = kept = dropped = 0
    try:
        with _OUTBOX_LOCK:
            conn = _outbox_connect()
            try:
                _prune_outbox(conn, now)
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM outbox WHERE delivered_at IS NULL AND next_try_at <= ? "
                    "ORDER BY id ASC LIMIT ?", (now, int(limit)))]
                if not rows:
                    return {"sent": 0, "kept": 0, "dropped": 0}
                with httpx.Client(timeout=8.0, trust_env=False) as client:
                    for row in rows:
                        chat = int(row["chat_id"])
                        body = str(row["text"] or "").strip()
                        if chat not in chats:
                            conn.execute(
                                "UPDATE outbox SET delivered_at = ?, last_error = ? WHERE id = ?",
                                (now, "чат не в TELEGRAM_CHAT_ID", row["id"]),
                            )
                            dropped += 1
                            continue
                        if not body:
                            conn.execute("DELETE FROM outbox WHERE id = ?", (row["id"],))
                            dropped += 1
                            continue
                        ok, err = _send_telegram_chat(client, token, chat, body)
                        if ok:
                            conn.execute(
                                "UPDATE outbox SET delivered_at = ?, last_error = '', tries = tries + 1 WHERE id = ?",
                                (now, row["id"]),
                            )
                            sent += 1
                            continue
                        tries = int(row["tries"] or 0) + 1
                        age = now - float(row["created_at"] or now)
                        if tries >= OUTBOX_MAX_TRIES or age >= OUTBOX_TTL:
                            conn.execute("DELETE FROM outbox WHERE id = ?", (row["id"],))
                            dropped += 1
                            log.warning("телеграм: сообщение из очереди снято после %s попыток: %s", tries, err)
                        else:
                            delay = min(300.0, OUTBOX_RETRY_AFTER * (2 ** min(tries, 5)))
                            conn.execute(
                                "UPDATE outbox SET tries = ?, next_try_at = ?, last_error = ? WHERE id = ?",
                                (tries, now + delay, err[:300], row["id"]),
                            )
                            kept += 1
                            log.warning("телеграм: повтор из очереди не удался в %s: %s", chat, err)
            finally:
                conn.close()
    except Exception as exc:
        log.warning("телеграм: очередь не открылась: %s", _redact(str(exc), token))
        return {"sent": sent, "kept": kept, "dropped": dropped}
    if sent:
        log.info("телеграм: из очереди дослано %d", sent)
    return {"sent": sent, "kept": kept, "dropped": dropped}


def notify_text(text: str) -> bool:
    """Синхронно шлёт обычный текст в чаты из credentials. Сбой чата не поднимает исключение.
    True — доставлено или надёжно сохранено в очереди; False — сообщение потеряно."""
    token, chats = credentials()
    body = _ping_body(text)
    if not token or not chats or not body:
        if body and (not token or not chats):
            log.info("телеграм: сообщение не отправлено, нет токена или чата")
        return False
    failed_chats: list[int] = []
    ok = False
    try:
        with httpx.Client(timeout=8.0, trust_env=False) as client:
            for chat in sorted(chats):
                delivered, err = _send_telegram_chat(client, token, chat, body)
                if delivered:
                    ok = True
                else:
                    failed_chats.append(chat)
                    log.warning("телеграм: не отправилось в %s: %s", chat, err)
    except Exception as exc:
        failed_chats = sorted(chats)
        log.warning("телеграм: отправка не удалась: %s", _redact(str(exc), token))
    if failed_chats:
        queued = _outbox_enqueue(body, set(failed_chats), "не доставлено")
        if queued:
            log.info("телеграм: сообщение поставлено в очередь для чатов %s", failed_chats)
            return True
        log.warning("телеграм: сообщение потеряно, очередь недоступна")
    return ok


def esc(value) -> str:
    return (str(value if value is not None else "")
            .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))


def clip(text, limit: int = 180) -> str:
    text = " ".join(str(text).split())
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def f2(value) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(number):
        return "—"
    return f"{number:.2f}"


def money(value, signed: bool = False) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(number):
        return "—"
    body = f"{abs(number):.2f} $"
    if not signed:
        return body
    if number > 0:
        return f"+{body}"
    if number < 0:
        return f"−{body}"
    return body


def prob(value) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(number):
        return "—"
    return f"{number * 100:.0f}%"


def pct(value) -> str:
    try:
        number = float(value) * 100
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(number):
        return "—"
    sign = "+" if number > 0 else "−" if number < 0 else ""
    return f"{sign}{abs(number):.0f}%"


def when(ts) -> str:
    try:
        moment = datetime.fromtimestamp(int(ts), TZ)
    except (TypeError, ValueError, OSError):
        return "—"
    now = datetime.now(TZ)
    pattern = "%H:%M" if moment.date() == now.date() else "%d.%m %H:%M"
    return moment.strftime(pattern)


def hm(ts) -> str:
    try:
        return datetime.fromtimestamp(int(ts), TZ).strftime("%H:%M")
    except (TypeError, ValueError, OSError):
        return "—"


def side_name(value) -> str:
    if value == "up":
        return "UP"
    if value == "down":
        return "DOWN"
    return esc(value or "—")


def command_name(text: str) -> str | None:
    part = (text or "").strip().split(maxsplit=1)[0] if (text or "").strip() else ""
    if not part.startswith("/"):
        return None
    name = part[1:].split("@", 1)[0].lower()
    return name or None


def parse_number(text: str) -> float:
    raw = (text or "").strip().replace(" ", "").replace(",", ".").rstrip("$")
    try:
        number = float(raw)
    except ValueError:
        match = re.search(r"\d+(?:\.\d+)?", (text or "").replace(",", "."))
        if not match:
            raise ValueError("нужно число") from None
        number = float(match.group(0))
    if not math.isfinite(number):
        raise ValueError("нужно число")
    return number


def limit_hit(row: dict) -> bool:
    try:
        return float(row["today_pnl"]) <= -float(row["daily_loss_usd"])
    except (TypeError, ValueError, KeyError):
        return False


def event_kind(event: dict) -> str | None:
    """Какая лента шлёт событие. None — в телеграм не пишем. risk — даже если ставки приглушены."""
    name = event.get("event") or ""
    if name in ("unconfirmed", "paused", "broke"):
        return "risk"
    if name in ("filled", "won", "lost", "rejected", "sent", "reset", "master"):
        return "results"
    if name == "skipped":
        message = event.get("message") or ""
        if any(part in message for part in _SKIP_NOISE):
            return None
        return "results"
    return None


def kb(rows: list[list[tuple[str, str]]]) -> dict:
    return {"inline_keyboard": [
        [{"text": text, "callback_data": data} for text, data in row]
        for row in rows if row
    ]}


def _with_flash(text: str, flash: str | None) -> str:
    if not flash:
        return text
    return f"<b>{esc(flash)}</b>\n\n{text}"


def live_enabled(view: dict) -> list[str]:
    frames = view.get("timeframes") or {}
    return [tf for tf in TFS
            if frames.get(tf, {}).get("enabled") and frames.get(tf, {}).get("mode") == "live"]


def stale_line(age) -> str:
    if age is None:
        return tr("The collector has not written a snapshot yet.")
    if age >= STALE_ON:
        return tr("The collector has been quiet for {sec}s. The entry signal may not be saved.", sec=int(age))
    return tr("The collector is writing.")


def auto_line(view: dict, tf: str, verified: bool) -> str:
    row = (view.get("timeframes") or {}).get(tf)
    if not row:
        return tr("Auto-bet: this market is not served.")
    if not (view.get("master") or {}).get("running"):
        return tr("Auto-bet will not fire: master stop.")
    if not row.get("enabled"):
        return tr("Auto-bet will not fire: the market is off.")
    if limit_hit(row):
        return tr("Auto-bet will not fire: the daily limit is already used.")
    if row.get("verified_only") and not verified:
        return tr("Auto-bet will not fire: only confirmed bets are on, and the signal is on test.")
    if row.get("mode") == "live" and not (view.get("keys") or {}).get("ready"):
        return tr("Auto-bet will not fire: live mode, keys are not set.")
    mode = tr("live") if row.get("mode") == "live" else tr("paper")
    note = row.get("ladder_short")
    extra = f", {note}" if note else ""
    return tr("Auto-bet: {mode}, plan {amount}{extra}.", mode=mode, amount=money(row.get("next_stake")), extra=extra)


def signal_text(alert: dict, view: dict | None) -> str:
    tf = str(alert.get("tf") or "")
    frame = TIMEFRAMES.get(tf)
    start = alert.get("start_ts")
    if frame and start is not None:
        span = f"{when(start)}–{when(frame.next_start(int(start)))}"
    else:
        span = when(start or 0)
    settled = alert.get("outcome") in ("up", "down") or alert.get("won") is not None
    if settled:
        word = tr("hit") if alert.get("won") else tr("miss") if alert.get("won") is not None else tr("closed")
        timing = tr("outcome {outcome}, signal {word}", outcome=esc(alert.get("outcome") or "—"), word=word)
    else:
        left = int(start or 0) - int(time.time())
        timing = tr("{left}s until the start", left=left) if left > 0 else tr("window is {sec}s in — the price may have moved", sec=-left)
    lines = [
        f"<b>{tr('Signal {tf}: buy {side}', tf=esc(tf), side=side_name(alert.get('side')))}</b>",
        tr("price {price} · probability {prob}", price=f2(alert.get("ask")), prob=prob(alert.get("p"))),
        tr("window {span}", span=span),
        f"“{esc(alert.get('label') or tr('unsigned'))}”, "
        f"{tr('confirmed') if alert.get('verified') else tr('on test')}",
        timing,
    ]
    if alert.get("ret") is not None:
        lines.append(tr("alert result {ret}", ret=pct(alert.get("ret"))))
    if view and not settled:
        lines.append(auto_line(view, tf, bool(alert.get("verified"))))
    return "\n".join(lines)


def event_text(event: dict) -> str:
    message = esc(clip(event.get("message") or "", 700))
    if event.get("event") == "unconfirmed":
        return message + "\n" + tr("It will not retry on its own. Check the trade on Polymarket.")
    if event.get("event") == "paused":
        return message + "\n" + tr("The market stays off at midnight. Resetting the score does not turn it on.")
    return message


def leader_text(tf: str, old: dict, new: dict) -> str:
    def state(item: dict) -> str:
        return tr("confirmed") if item.get("verified") else tr("on test")
    return tr(
        "{tf}: strategy “{now}”, {now_state}. Was: “{old}”, {old_state}.",
        tf=tf, now=esc(new.get("label") or tr("unsigned")), now_state=state(new),
        old=esc(old.get("label") or tr("unsigned")), old_state=state(old),
    )


def skip_text(tf: str, skip: dict) -> str:
    return tr("{tf}: {side} signal skipped. {reason}",
              tf=tf, side=side_name(skip.get("side")), reason=esc(skip.get("reason") or ""))


def stale_push(tf: str, age) -> str:
    if age is None:
        return tr("Collector {tf} has not written a snapshot yet. The entry signal may not be saved, so the bet will not fire.", tf=tf)
    return tr("Collector {tf} has not updated for {sec}s. The entry signal may not be saved, so the bet will not fire.",
              tf=tf, sec=int(age))


def fresh_push(tf: str) -> str:
    return tr("Collector {tf} is writing again.", tf=tf)


def status_keyboard(view: dict) -> dict:
    running = bool((view.get("master") or {}).get("running"))
    master = (tr("Stop"), "stop") if running else (tr("Start"), "run")
    return kb([
        [(tf, f"tf:{tf}") for tf in TFS],
        [master],
        [(tr("Bets"), "bets"), (tr("Signals"), "alerts")],
        [(tr("Balance"), "balance"), (tr("Keys"), "keys")],
        [(tr("Events"), "events"), (tr("Notifications"), "notify")],
        [(tr("Help"), "help")],
        [(tr("ETH SOL XRP gold"), "assets")],
        [(tr("Refresh"), "home")],
    ])


def tf_keyboard(row: dict, tf: str) -> dict:
    switch = (tr("Turn off"), f"on:{tf}") if row.get("enabled") else (tr("Turn on"), f"on:{tf}")
    mode = (tr("To paper"), f"mode:{tf}") if row.get("mode") == "live" else (tr("To live"), f"mode:{tf}")
    prog = PROG.get(row.get("progression"), "—")
    verified = tr("yes") if row.get("verified_only") else tr("no")
    rows = [
        [switch, mode],
        [(tr("Base"), f"set:{tf}:base"), (tr("Cap"), f"set:{tf}:max")],
        [(tr("Day limit"), f"set:{tf}:day"), (tr("Tolerance"), f"set:{tf}:slip")],
        [(tr("Pause"), f"set:{tf}:pause")],
        [(tr("Progression: {prog}", prog=prog), f"prog:{tf}")],
    ]
    if row.get("progression") == "add":
        rows.append([(tr("Add amount"), f"set:{tf}:add")])
    elif row.get("progression") == "multiply":
        rows.append([(tr("Multiplier"), f"set:{tf}:factor")])
    rows.append([(tr("Confirmed only: {value}", value=verified), f"ver:{tf}")])
    rows.append([(tr("Reset daily limit"), f"reset:{tf}")])
    rows.append([(tr("Market bets"), f"bets:{tf}"), (tr("Back to status"), "home")])
    return kb(rows)


def screen_status(view: dict, flash: str | None = None) -> tuple[str, dict]:
    master = tr("running") if (view.get("master") or {}).get("running") else tr("stopped")
    keys = view.get("keys") or {}
    key_line = tr("keys are set") if keys.get("ready") else tr("keys are not set")
    if keys.get("balance") is not None:
        key_line += tr(", balance {amount}", amount=money(keys.get("balance")))
    if keys.get("client") == "not_installed":
        key_line += tr(", exchange client is not installed")
    elif keys.get("client") == "error":
        key_line += tr(", exchange is unavailable")
    lines = [f"<b>{tr('Auto-bets: {state}', state=master)}</b>", key_line]
    paper = live = 0.0
    for tf in TFS:
        row = (view.get("timeframes") or {}).get(tf) or {}
        pnl = float(row.get("today_pnl") or 0)
        if row.get("mode") == "live":
            live += pnl
        else:
            paper += pnl
    lines.append(tr("Today: paper {paper}, live {live}", paper=money(paper, signed=True), live=money(live, signed=True)))
    for tf, alert in (view.get("active_alerts") or {}).items():
        start = int(alert.get("start_ts") or 0)
        left = start - int(time.time())
        timing = tr("{left}s until the start", left=left) if left > 0 else tr("window is {sec}s in", sec=-left)
        lines.append(tr("Now {tf}: {side} {price} · {timing}",
                        tf=esc(tf), side=side_name(alert.get("side")), price=f2(alert.get("ask")), timing=timing))
    lines.append("")
    for tf in TFS:
        row = (view.get("timeframes") or {}).get(tf) or {}
        mode = tr("live") if row.get("mode") == "live" else tr("paper")
        switch = tr("on") if row.get("enabled") else tr("off")
        stake = tr("next {amount}", amount=money(row.get("next_stake")))
        if row.get("ladder_short"):
            stake += f", {esc(row['ladder_short'])}"
        elif row.get("loss_streak"):
            stake += tr(", streak {n}", n=int(row["loss_streak"]))
        lines.append(f"<b>{tf}</b> · {switch} · {mode} · {stake}")
        extra = tr("today {pnl} of {limit}", pnl=money(row.get("today_pnl"), signed=True),
                   limit=money(row.get("daily_loss_usd")))
        if limit_hit(row):
            extra += tr(" · limit used")
        label = esc(clip(row.get("strategy_label") or tr("strategy is not calculated yet"), 80))
        check = tr("confirmed") if row.get("strategy_verified") else tr("on test")
        lines.append(f"{extra} · «{label}», {check}")
        open_bet = row.get("open")
        if open_bet:
            side = "Up" if open_bet.get("side") == "up" else "Down"
            lines.append(tr("open {amount} {side}", amount=money(open_bet.get("filled_usd")), side=side))
    stuck = []
    for tf, age in (view.get("ages") or {}).items():
        if age is not None and age >= STALE_ON:
            stuck.append(f"{tf} {int(age)} с")
    if stuck:
        lines.append(tr("Collector is quiet: {list}", list=", ".join(stuck)))
    hanging = [row for row in (view.get("bets") or []) if row.get("status") == "unconfirmed"]
    if hanging:
        lines.append(tr("Unconfirmed: {n}. It will not retry on its own, check Polymarket.", n=len(hanging)))
    return _with_flash("\n".join(lines), flash), status_keyboard(view)


def screen_tf(view: dict, tf: str, flash: str | None = None) -> tuple[str, dict]:
    row = (view.get("timeframes") or {})[tf]
    frame = TIMEFRAMES[tf]
    mode = tr("live") if row.get("mode") == "live" else tr("paper")
    check = tr("confirmed") if row.get("strategy_verified") else tr("on test")
    lines = [
        f"<b>{esc(market_label(frame))}</b> · {tr('on') if row.get('enabled') else tr('off')} · {esc(row.get('status') or '')}",
        tr("Master {state}", state=tr("running") if (view.get("master") or {}).get("running") else tr("stopped")),
        f"Режим: {mode}",
        (f"База {money(row.get('base_usd'))} · потолок {money(row.get('max_usd'))} · "
         f"лимит дня {money(row.get('daily_loss_usd'))}"),
        f"Прогрессия: {PROG.get(row.get('progression'), '—')}",
    ]
    if row.get("progression") == "add":
        lines.append(f"Прибавка {money(row.get('add_usd'))}")
    elif row.get("progression") == "multiply":
        lines.append(f"Множитель ×{row.get('factor'):g}" if isinstance(row.get("factor"), (int, float))
                     else f"Множитель ×{esc(row.get('factor'))}")
    lines.append(
        f"Допуск {f2(row.get('slippage'))} · перерыв после поражения {f2(row.get('pause_hours'))} ч · "
        f"только подтверждённые: {'да' if row.get('verified_only') else 'нет'}")
    if row.get("ladder"):
        lines.append(esc(row["ladder"]))
    since = int(row.get("pnl_since") or 0)
    reset = f", счёт с {hm(since)}" if since >= utc_day_start() else ""
    lines.append(f"Сегодня {money(row.get('today_pnl'), signed=True)}{reset}")
    if limit_hit(row):
        lines.append("Лимит выбран: режим выключен и в полночь сам не включится.")
    lines.append(f"Стратегия «{esc(row.get('strategy_label') or 'стратегия ещё не посчитана')}», {check}")
    if row.get("enabled") and (view.get("master") or {}).get("running") and not row.get("strategy_verified"):
        lines.append("Стратегия на проверке — это не подтверждённое правило.")
    open_bet = row.get("open")
    if open_bet:
        side = "Up" if open_bet.get("side") == "up" else "Down"
        lines.append(f"Открыта {money(open_bet.get('filled_usd'))} {side}")
    skip = row.get("last_skip") or {}
    if skip.get("reason"):
        lines.append("Последний пропуск: " + esc(clip(skip["reason"], 160)))
    lines.append(stale_line((view.get("ages") or {}).get(tf)))
    lines.append("Сброс дневного лимита обнуляет счёт и не включает режим. Сумма лимита не меняется.")
    return _with_flash("\n".join(lines), flash), tf_keyboard(row, tf)


def bet_block(row: dict) -> str:
    mode = "живые" if row.get("mode") == "live" else "бумага"
    check = "подтверждена" if row.get("verified") else "на проверке"
    note = (f"{side_name(row.get('side'))} {f2(row.get('ask'))} · {prob(row.get('p'))} · "
            f"{esc(clip(row.get('label') or 'без подписи', 80))} · {check}")
    status = esc(STATUS.get(row.get("status"), row.get("status") or "—"))
    filled = money(row.get("filled_usd")) if row.get("status") == "filled" else "—"
    price = f2(row.get("fill_price")) if row.get("fill_price") is not None else "—"
    if row.get("status") != "filled":
        result = "—"
    elif row.get("won") is None:
        result = "ждёт исход"
    elif row.get("won"):
        result = f"выиграла {money(row.get('pnl'), signed=True)}"
    else:
        result = f"проиграла {money(row.get('pnl'), signed=True)}"
    plan = money(row.get("stake_usd"))
    if row.get("prog_note"):
        plan += f", {esc(row['prog_note'])}"
    lines = [
        f"{when(row.get('created_at') or 0)} {esc(row.get('tf'))} {mode}",
        note,
        f"{status}, план {plan}, списано {filled}, цена {price}, {result}",
    ]
    if row.get("reason") and row.get("status") != "filled":
        lines.append(esc(clip(row["reason"], 160)))
    return "\n".join(lines)


def screen_bets(rows: list[dict], tf: str | None = None) -> tuple[str, dict]:
    title = f"Ставки {tf}" if tf else "Ставки"
    body = "\n\n".join(bet_block(row) for row in rows) if rows else "Ставок пока нет."
    picks = [("все", "bets")] + [(name, f"bets:{name}") for name in TFS]
    return f"<b>{title}</b>\n{body}", kb([picks, [("К состоянию", "home")]])


def _alert_line(row: dict) -> str:
    check = "подтверждена" if row.get("verified") else "на проверке"
    if row.get("won") is None:
        result = "ждёт"
    else:
        word = "угадан" if row.get("won") else "не угадан"
        result = f"{word} {pct(row.get('ret'))}"
    return (f"{when(row.get('at') or 0)} {side_name(row.get('side'))} {f2(row.get('ask'))} · "
            f"{prob(row.get('p'))} · {check} · {result}")


def _alert_stats(stats: dict) -> str:
    settled = int(stats.get("settled") or 0)
    wins = int(stats.get("wins") or 0)
    total = int(stats.get("n") or 0)
    if not settled:
        return f"всего {total}, исходов пока нет"
    rate = wins / settled * 100
    return f"всего {total}, закрыто {settled}, угадано {rate:.0f}%, средний результат {pct(stats.get('avg_ret'))}"


def screen_alerts(blocks: list[tuple], active: dict) -> tuple[str, dict]:
    lines = ["<b>Сигналы</b>"]
    if active:
        for tf, alert in active.items():
            lines.append(f"сейчас {esc(tf)}: {side_name(alert.get('side'))} {f2(alert.get('ask'))}")
    else:
        lines.append("Сейчас активного сигнала нет.")
    for tf, rows, stats in blocks:
        lines.append(f"\n<b>{tf}</b> · {_alert_stats(stats)}")
        if rows:
            lines.extend(_alert_line(row) for row in rows)
        else:
            lines.append("сигналов нет")
    return "\n".join(lines), kb([[("Обновить", "alerts")], [("К состоянию", "home")]])


def screen_events(rows: list[dict]) -> tuple[str, dict]:
    if not rows:
        body = "Пока пусто. Событие появится, когда придёт уведомление."
    else:
        body = "\n".join(f"{when(row.get('ts') or 0)} {esc(clip(row.get('message') or '', 180))}" for row in rows)
    return f"<b>События</b>\n{body}", kb([[("Обновить", "events")], [("К состоянию", "home")]])


def screen_notify(prefs: dict) -> tuple[str, dict]:
    lines = ["<b>Уведомления</b>"]
    buttons = []
    for key, title in NOTIFY_LABELS.items():
        on = "вкл" if prefs.get(key, False) else "выкл"
        lines.append(f"{title}: {on}")
        buttons.append((f"{title}: {on}", f"nt:{key}"))
    lines.append("")
    lines.append("Неподтверждённый ордер и дневной лимит приходят всегда.")
    paired = [buttons[i:i + 1] for i in range(len(buttons))]
    paired.append([("К состоянию", "home")])
    return "\n".join(lines), kb(paired)


def screen_help() -> tuple[str, dict]:
    text = (
        "<b>Что умеет бот</b>\n"
        "Состояние автоставок, журнал ставок, сигналы и их исходы, лента событий.\n"
        "Запуск и стоп, включение режима, бумага или живые, база, прогрессия, потолок, "
        "допуск, «только подтверждённые», дневной лимит и его сброс, баланс Polymarket, проверка ключей.\n\n"
        "<b>Чего бот не делает</b>\n"
        "Сам ордер не создаёт. Ставка выходит один раз на окно и только по уведомлению стратегии.\n\n"
        "<b>Как не потерять деньги</b>\n"
        "Живые списывают pUSD с Polymarket. Бумага в биржу не ходит.\n"
        "Общий стоп не стирает настройки.\n"
        "Дневной лимит сам выключает режим и не включает его в полночь. "
        "Сброс обнуляет счёт, сумму лимита не меняет и режим не включает.\n"
        "Неподтверждённая ставка могла списать деньги и сама не повторяется.\n"
        "Если сборщик застыл, сигнал на входе может не записаться.\n\n"
        "/stop сразу останавливает все режимы."
    )
    return text, kb([[("К состоянию", "home")]])


def screen_confirm(text: str, yes: str, back: str, label: str | None = None) -> tuple[str, dict]:
    return text, kb([[(label or tr("Yes"), yes)], [(tr("Cancel"), back)]])


class Store:
    def __init__(self) -> None:
        self.data = {
            "bootstrapped": False,
            "last_event_id": 0,
            "last_alert_at": 0,
            "seen_alerts": [],
            "seen_skips": [],
            "leaders": {},
            "notify": dict(DEFAULT_NOTIFY),
            "notify_rev": NOTIFY_REV,
        }
        self.dirty = False
        self.load()

    def load(self) -> None:
        try:
            raw = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if not isinstance(raw, dict):
            return
        if isinstance(raw.get("bootstrapped"), bool):
            self.data["bootstrapped"] = raw["bootstrapped"]
        if isinstance(raw.get("last_event_id"), int):
            self.data["last_event_id"] = raw["last_event_id"]
        if isinstance(raw.get("last_alert_at"), int):
            self.data["last_alert_at"] = raw["last_alert_at"]
        for key in ("seen_alerts", "seen_skips"):
            if isinstance(raw.get(key), list):
                self.data[key] = [str(item) for item in raw[key]][-200:]
        if isinstance(raw.get("leaders"), dict):
            self.data["leaders"] = raw["leaders"]
        notify = raw.get("notify") if isinstance(raw.get("notify"), dict) else {}
        if raw.get("notify_rev") != NOTIFY_REV:
            self.data["notify"] = dict(DEFAULT_NOTIFY)
            self.data["notify_rev"] = NOTIFY_REV
            self.dirty = True
        else:
            self.data["notify_rev"] = NOTIFY_REV
            for key in DEFAULT_NOTIFY:
                if isinstance(notify.get(key), bool):
                    self.data["notify"][key] = notify[key]

    def save(self) -> None:
        if not self.dirty:
            return
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.data, ensure_ascii=False), encoding="utf-8")
        tmp.replace(STATE_PATH)
        self.dirty = False

    def seen(self, bucket: str, item: str) -> bool:
        return item in self.data[bucket]

    def mark(self, bucket: str, item: str) -> None:
        if item in self.data[bucket]:
            return
        self.data[bucket].append(item)
        del self.data[bucket][:-200]
        self.dirty = True


def live_state() -> dict:
    from app.main import HOST, state
    out = {"alerts": {}, "skips": {}, "ages": {}, "leaders": {}}
    now = time.time()
    for key, slot in state.get("tfs", {}).items():
        collector = slot["collector"]
        watch = collector.watch or {}
        out["leaders"][key] = {
            "label": watch.get("label") or "без подписи",
            "verified": bool(watch.get("verified")),
        }
        updated = (collector.live or {}).get("updated_at")
        out["ages"][key] = None if not updated else max(0, int(now - updated))
        if collector.alert:
            out["alerts"][key] = dict(collector.alert)
        skip = collector.alert_skip
        frame = HOST.frames.get(key)
        if skip and frame and now - float(skip.get("at") or 0) < 2 * frame.window:
            out["skips"][key] = dict(skip)
    return out


def _asset_trader():
    """Журнал ETH, SOL, XRP и золота. Это не журнал BTC."""
    from app.main import state
    trader = state.get("asset_trader")
    if trader is None:
        raise RuntimeError("автоставки активов ещё не готовы")
    return trader


def build_view() -> dict:
    from app.main import state
    trader = state.get("trader")
    if trader is None:
        raise RuntimeError("автоставки ещё не готовы")
    data = trader.snapshot()
    live = live_state()
    for tf, row in data["timeframes"].items():
        leader = live["leaders"].get(tf) or {}
        row["strategy_label"] = leader.get("label")
        row["strategy_verified"] = bool(leader.get("verified"))
    data["ages"] = live["ages"]
    data["active_alerts"] = live["alerts"]
    data["skips"] = live["skips"]
    return data


def max_event_id() -> int:
    conn = db.connect(init=False)
    try:
        row = conn.execute("SELECT MAX(id) AS id FROM auto_bet_events").fetchone()
    finally:
        conn.close()
    if not row or row["id"] is None:
        return 0
    return int(row["id"])


def new_events(since: int, limit: int = 100) -> list[dict]:
    conn = db.connect(init=False)
    try:
        return db.auto_event_rows(conn, limit, since)
    finally:
        conn.close()


def recent_bets(tf: str | None, limit: int = 8) -> list[dict]:
    conn = db.connect(init=False)
    try:
        return db.auto_bet_rows(conn, tf, limit)
    finally:
        conn.close()


def recent_events(limit: int = 12) -> list[dict]:
    conn = db.connect(init=False)
    try:
        rows = db.auto_event_rows(conn, limit)
    finally:
        conn.close()
    rows.reverse()
    return rows


def alert_report() -> list[tuple]:
    blocks = []
    for tf, frame in TIMEFRAMES.items():
        if not frame.db_path.exists():
            blocks.append((tf, [], {"n": 0, "settled": 0, "wins": 0, "avg_ret": None}))
            continue
        conn = db.connect(frame.db_path, init=False, shared=False)
        try:
            rows = db.alert_rows(conn, 3)
            stats = db.alert_stats(conn)
        except sqlite3.Error:
            rows, stats = [], {"n": 0, "settled": 0, "wins": 0, "avg_ret": None}
        finally:
            conn.close()
        blocks.append((tf, rows, stats))
    return blocks


def alerts_after(ts: int) -> list[dict]:
    from app.main import HOST
    found = []
    for tf, frame in HOST.frames.items():
        if not frame.db_path.exists():
            continue
        conn = db.connect(frame.db_path, init=False, shared=False)
        try:
            rows = db.alert_rows(conn, 8)
        except sqlite3.Error:
            continue
        finally:
            conn.close()
        for row in rows:
            if int(row["at"]) >= ts:
                item = dict(row)
                item["tf"] = tf
                item["window"] = frame.window
                found.append(item)
    found.sort(key=lambda row: row["at"])
    return found[-10:]


class Bot:
    def __init__(self, token: str, chats: set[int]) -> None:
        self.token = token
        self.chats = chats
        self.store = Store()
        self.pending: dict[int, dict] = {}
        self.panel: dict[int, int] = {}
        self.offset = None
        self.started = time.time()
        self.stale_open: set[str] = set()
        self.stale_told: set[str] = set()
        self._locks: dict[int, asyncio.Lock] = {}
        self._jobs: set[asyncio.Task] = set()
        self._unknown: set[int] = set()
        self._hinted: set[int] = set()
        self.confirm_until: dict[tuple[int, str], float] = {}
        self.http: httpx.AsyncClient | None = None

    def _lock(self, chat: int) -> asyncio.Lock:
        return self._locks.setdefault(chat, asyncio.Lock())

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._jobs.add(task)
        task.add_done_callback(self._jobs.discard)

    async def run(self) -> None:
        timeout = httpx.Timeout(40.0, connect=10.0)
        async with httpx.AsyncClient(timeout=timeout) as self.http:
            await self._boot()
            await asyncio.gather(self.poll(), self.watch())

    async def api(self, method: str, **payload):
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        try:
            response = await self.http.post(url, json=payload)
            data = response.json()
        except Exception as exc:
            raise TelegramError(_redact(str(exc), self.token)) from None
        if data.get("ok"):
            return data.get("result")
        params = data.get("parameters") or {}
        raise TelegramError(data.get("description") or method, data.get("error_code"), params.get("retry_after"))

    async def _boot(self) -> None:
        me = await self.api("getMe")
        name = me.get("username") if isinstance(me, dict) else "?"
        log.info("телеграм-бот @%s, разрешённых чатов: %s", name, len(self.chats))
        try:
            await self.api("setMyCommands", commands=COMMANDS)
        except TelegramError as exc:
            log.info("телеграм: команды меню не записались: %s", exc)
        try:
            updates = await self.api("getUpdates", timeout=0, offset=-1)
            if updates:
                self.offset = int(updates[-1]["update_id"]) + 1
        except TelegramError as exc:
            log.info("телеграм: очередь обновлений не очищена: %s", exc)

    async def poll(self) -> None:
        while True:
            try:
                updates = await self.api(
                    "getUpdates", timeout=25, offset=self.offset,
                    allowed_updates=["message", "callback_query"])
            except asyncio.CancelledError:
                raise
            except TelegramError as exc:
                if exc.code == 401:
                    raise
                delay = exc.retry_after or (15 if exc.code == 409 else 5)
                if exc.code == 409:
                    log.warning("телеграм: getUpdates занят другим процессом")
                else:
                    log.warning("телеграм: %s", exc)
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
            log.warning("телеграм: обновление не обработано: %s: %s",
                        type(exc).__name__, _redact(str(exc), self.token))

    async def answer(self, qid: str | None, text: str | None = None) -> None:
        if not qid:
            return
        payload = {"callback_query_id": qid}
        if text:
            payload["text"] = text[:180]
        try:
            await self.api("answerCallbackQuery", **payload)
        except TelegramError:
            pass

    async def _admit(self, chat: int, qid: str | None = None) -> bool:
        if chat in self.chats:
            return True
        if qid:
            await self.answer(qid)
        if not self.chats:
            if chat not in self._hinted:
                self._hinted.add(chat)
                await self._setup_hint(chat)
            return False
        if chat not in self._unknown:
            self._unknown.add(chat)
            log.info("телеграм: чат %s не в TELEGRAM_CHAT_ID", chat)
        return False

    async def _setup_hint(self, chat: int) -> None:
        text = (f"Этот чат: <code>{chat}</code>\n"
                "Пропишите его в TELEGRAM_CHAT_ID и перезапустите сервер. Команды пока не выполняются.")
        try:
            await self._send(chat, text)
        except TelegramError as exc:
            log.info("телеграм: подсказку chat id не отправил: %s", exc)

    async def _handle(self, update: dict) -> None:
        if "callback_query" in update:
            query = update["callback_query"]
            message = query.get("message") or {}
            chat = (message.get("chat") or {}).get("id")
            if chat is None:
                return
            if not await self._admit(chat, query.get("id")):
                return
            await self.answer(query.get("id"))
            async with self._lock(chat):
                await self.on_callback(chat, query.get("data") or "", message.get("message_id"))
            return
        message = update.get("message") or {}
        chat = (message.get("chat") or {}).get("id")
        if chat is None or not await self._admit(chat):
            return
        date = message.get("date") or 0
        if date and time.time() - date > 180:
            return
        text = message.get("text") or ""
        if not text:
            return
        async with self._lock(chat):
            await self.on_text(chat, text)

    async def _send(self, chat: int, text: str, markup: dict | None = None):
        payload = {
            "chat_id": chat, "text": text[:4000], "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if markup:
            payload["reply_markup"] = markup
        try:
            return await self.api("sendMessage", **payload)
        except TelegramError as exc:
            if exc.code == 400 and "parse" in str(exc).lower():
                payload.pop("parse_mode")
                return await self.api("sendMessage", **payload)
            raise

    async def show(self, chat: int, text: str, markup: dict, message_id: int | None = None) -> None:
        if message_id:
            try:
                await self.api(
                    "editMessageText", chat_id=chat, message_id=message_id,
                    text=text[:4000], parse_mode="HTML", reply_markup=markup,
                    disable_web_page_preview=True)
                self.panel[chat] = message_id
                return
            except TelegramError as exc:
                if "not modified" in str(exc).lower():
                    self.panel[chat] = message_id
                    return
        sent = await self._send(chat, text, markup)
        if isinstance(sent, dict) and sent.get("message_id"):
            self.panel[chat] = sent["message_id"]

    async def notify(self, text: str) -> bool:
        if not self.chats:
            return False
        ok = False
        for chat in sorted(self.chats):
            try:
                await self._send(chat, text)
                ok = True
            except TelegramError as exc:
                if exc.retry_after:
                    await asyncio.sleep(exc.retry_after)
                log.warning("телеграм: не отправилось в %s: %s", chat, exc)
        return ok

    async def _asset_view(self) -> dict:
        return await asyncio.to_thread(_asset_trader().snapshot)

    async def _asset_post(self, body: dict) -> dict:
        trader = _asset_trader()
        await asyncio.to_thread(trader.apply_update, body)
        return await asyncio.to_thread(trader.snapshot)

    async def _asset_show(self, chat: int, message_id: int | None, view: dict, tf: str | None = None,
                          flash: str | None = None) -> None:
        frames = view.get("timeframes") or {}
        if tf and tf in frames:
            row = frames[tf]
            mode = "живые" if row.get("mode") == "live" else "бумага"
            check = "да" if row.get("verified_only") else "нет"
            text = "\n".join([
                f"<b>{esc(tf)}</b> · {'вкл' if row.get('enabled') else 'выкл'} · {mode}",
                f"Общий {'запуск' if (view.get('master') or {}).get('running') else 'стоп'}",
                f"База {money(row.get('base_usd'))} · допуск {f2(row.get('slippage'))} · "
                f"перерыв после поражения {f2(row.get('pause_hours'))} ч · только подтверждённые: {check}",
                esc(row.get("status") or ""),
            ])
            prog = PROG.get(row.get("progression"), "—")
            markup = kb([
                [("Выключить" if row.get("enabled") else "Включить", f"az:on:{tf}"),
                 ("На бумагу" if row.get("mode") == "live" else "На живые", f"az:mode:{tf}")],
                [("База", f"az:set:{tf}:base"), ("Допуск", f"az:set:{tf}:slip")],
                [("Пауза", f"az:set:{tf}:pause")],
                [(f"Только подтверждённые: {check}", f"az:ver:{tf}")],
                [(f"Прогрессия: {prog}", f"az:prog:{tf}")],
                [("К списку", "assets"), ("К BTC", "home")],
            ])
        else:
            master = "запуск" if (view.get("master") or {}).get("running") else "стоп"
            lines = ["<b>ETH, SOL, XRP, золото</b>", f"Общий {master}. Живые сами не включаются."]
            buttons = []
            row_buttons = []
            for key, row in frames.items():
                switch = "вкл" if row.get("enabled") else "выкл"
                mode = "живые" if row.get("mode") == "live" else "бумага"
                lines.append(f"<b>{esc(key)}</b> · {switch} · {mode}")
                row_buttons.append((key, f"az:tf:{key}"))
                if len(row_buttons) == 2:
                    buttons.append(row_buttons)
                    row_buttons = []
            if row_buttons:
                buttons.append(row_buttons)
            run = ("Стоп", "az:stop") if (view.get("master") or {}).get("running") else ("Запуск", "az:run")
            buttons.append([run, ("К BTC", "home")])
            text, markup = "\n".join(lines), kb(buttons)
        await self.show(chat, _with_flash(text, flash), markup, message_id)

    async def _asset_callback(self, chat: int, data: str, message_id: int | None) -> None:
        try:
            view = await self._asset_view()
        except Exception as exc:
            log.warning("телеграм: активы не прочитаны: %s", exc)
            await self.show(chat, "Автоставки активов ещё не готовы.",
                            kb([[("Ещё раз", "assets"), ("К BTC", "home")]]), message_id)
            return
        if data == "assets":
            await self._asset_show(chat, message_id, view)
            return
        parts = data.split(":")
        action = parts[1] if len(parts) > 1 else ""
        tf = parts[2] if len(parts) > 2 else ""
        frames = view.get("timeframes") or {}
        if action == "tf" and tf in frames:
            await self._asset_show(chat, message_id, view, tf)
            return
        if action == "stop":
            await self._asset_post({"running": False})
            await self._asset_show(chat, message_id, await self._asset_view(), flash="Стоп.")
            return
        if action == "run":
            live = [key for key, row in frames.items() if row.get("enabled") and row.get("mode") == "live"]
            if live:
                self.confirm_until[(chat, "az:yes:run")] = time.time() + 60
                await self.show(chat, f"Запустить живые режимы: {esc(', '.join(live))}?",
                                kb([[("Да", "az:yes:run"), ("Нет", "assets")]]), message_id)
                return
            await self._asset_post({"running": True})
            await self._asset_show(chat, message_id, await self._asset_view(), flash="Запуск.")
            return
        if action == "yes" and parts[2:3] == ["run"]:
            if not self._fresh_confirm(chat, "az:yes:run"):
                await self._expired(chat, message_id)
                return
            await self._asset_post({"running": True})
            await self._asset_show(chat, message_id, await self._asset_view(), flash="Запуск.")
            return
        if action == "yes" and len(parts) > 3:
            kind = parts[2]
            picked = parts[3]
            token = f"az:yes:{kind}:{picked}"
            if not self._fresh_confirm(chat, token) or picked not in frames:
                await self._expired(chat, message_id)
                return
            if kind == "on":
                await self._asset_post({"tf": picked, "enabled": True})
            elif kind == "mode":
                await self._asset_post({"tf": picked, "mode": "live"})
            await self._asset_show(chat, message_id, await self._asset_view(), picked, "Сохранено.")
            return
        if tf not in frames:
            await self._asset_show(chat, message_id, view)
            return
        row = frames[tf]
        if action == "on":
            enabled = not row.get("enabled")
            if enabled and row.get("mode") == "live":
                self.confirm_until[(chat, f"az:yes:on:{tf}")] = time.time() + 60
                await self.show(chat, f"Включить живой режим {esc(tf)}?",
                                kb([[("Да", f"az:yes:on:{tf}"), ("Нет", f"az:tf:{tf}")]]), message_id)
                return
            await self._asset_post({"tf": tf, "enabled": enabled})
        elif action == "mode":
            live = row.get("mode") != "live"
            if live:
                self.confirm_until[(chat, f"az:yes:mode:{tf}")] = time.time() + 60
                await self.show(chat, f"Перевести {esc(tf)} на живые ордера?",
                                kb([[("Да", f"az:yes:mode:{tf}"), ("Нет", f"az:tf:{tf}")]]), message_id)
                return
            await self._asset_post({"tf": tf, "mode": "paper"})
        elif action == "ver":
            await self._asset_post({"tf": tf, "verified_only": not row.get("verified_only")})
        elif action == "prog":
            order = ["off", "add", "multiply"]
            current = row.get("progression") if row.get("progression") in order else "off"
            await self._asset_post({"tf": tf, "progression": order[(order.index(current) + 1) % len(order)]})
        elif action == "set" and len(parts) > 3 and parts[3] in FIELDS:
            field = parts[3]
            key, title, hint = FIELDS[field]
            self.pending[chat] = {"tf": tf, "field": field, "remote": True}
            await self.show(
                chat, f"{esc(title)} для {esc(tf)}. Сейчас {esc(row.get(key))}. Пришлите число ({esc(hint)}).",
                kb([[("Отмена", f"az:tf:{tf}")]]), message_id)
            return
        else:
            await self._asset_show(chat, message_id, view, tf if tf in frames else None)
            return
        await self._asset_show(chat, message_id, await self._asset_view(), tf, "Сохранено.")

    async def _asset_number(self, chat: int, text: str, wait: dict) -> None:
        tf = wait["tf"]
        try:
            number = parse_number(text)
        except ValueError:
            title = FIELDS[wait["field"]][1]
            await self.show(chat, f"Жду число для «{esc(title)}». /menu отменяет.",
                            kb([[("Отмена", f"az:tf:{tf}")]]), self.panel.get(chat))
            return
        field = FIELDS[wait["field"]][0]
        self.pending.pop(chat, None)
        try:
            await self._asset_post({"tf": tf, field: number})
            await self._asset_show(chat, self.panel.get(chat), await self._asset_view(), tf, "Сохранено.")
        except Exception as exc:
            log.warning("телеграм: настройка актива не сохранилась: %s", exc)
            await self.show(chat, "Сервер активов не принял число.",
                            kb([[("К списку", "assets")]]), self.panel.get(chat))

    async def on_text(self, chat: int, text: str) -> None:
        command = command_name(text)
        if command:
            self.pending.pop(chat, None)
            await self.on_command(chat, command)
            return
        wait = self.pending.get(chat)
        if wait and wait.get("remote"):
            await self._asset_number(chat, text, wait)
            return
        if not wait:
            await self._status(chat, None)
            return
        try:
            number = parse_number(text)
        except ValueError:
            title = FIELDS[wait["field"]][1]
            await self.show(
                chat, f"Жду число для «{esc(title)}». /menu отменяет.",
                kb([[("Отмена", f"tf:{wait['tf']}")]]), self.panel.get(chat))
            return
        field = FIELDS[wait["field"]][0]
        tf = wait["tf"]
        self.pending.pop(chat, None)
        await self._update(chat, {"tf": tf, field: number}, self.panel.get(chat), back=tf)

    async def on_command(self, chat: int, command: str) -> None:
        if command in ("start", "menu", "status"):
            await self._status(chat, None)
        elif command == "balance":
            await self._balance(chat, None)
        elif command == "bets":
            await self._bets(chat, None, None)
        elif command == "alerts":
            await self._alerts(chat, None)
        elif command == "help":
            text, markup = screen_help()
            await self.show(chat, text, markup, None)
        elif command == "stop":
            await self._update(chat, {"running": False}, self.panel.get(chat), flash=None)
        elif command == "run":
            await self._ask_run(chat, self.panel.get(chat))
        else:
            text, markup = screen_help()
            await self.show(chat, text, markup, None)

    async def on_callback(self, chat: int, data: str, message_id: int | None) -> None:
        self.pending.pop(chat, None)
        if data == "assets" or data.startswith("az:"):
            await self._asset_callback(chat, data, message_id)
            return
        if data in ("home", "status"):
            await self._status(chat, message_id)
            return
        if data == "help":
            text, markup = screen_help()
            await self.show(chat, text, markup, message_id)
            return
        if data == "notify":
            await self._notify(chat, message_id)
            return
        if data.startswith("nt:"):
            key = data.split(":", 1)[1]
            if key in DEFAULT_NOTIFY:
                prefs = self.store.data["notify"]
                prefs[key] = not prefs.get(key, False)
                self.store.dirty = True
                self.store.save()
            await self._notify(chat, message_id)
            return
        if data == "bets" or data.startswith("bets:"):
            tf = data.split(":", 1)[1] if ":" in data else None
            await self._bets(chat, message_id, tf if tf in TFS else None)
            return
        if data == "alerts":
            await self._alerts(chat, message_id)
            return
        if data == "events":
            await self._events_screen(chat, message_id)
            return
        if data == "balance":
            await self._balance(chat, message_id)
            return
        if data == "keys":
            await self._keys(chat, message_id)
            return
        if data == "stop":
            await self._update(chat, {"running": False}, message_id, flash=None)
            return
        if data == "run":
            await self._ask_run(chat, message_id)
            return
        if data == "yes:run":
            if not self._fresh_confirm(chat, data):
                await self._expired(chat, message_id)
                return
            await self._update(chat, {"running": True}, message_id, flash=None)
            return
        parts = data.split(":")
        tf = parts[1] if len(parts) > 1 else ""
        if tf not in TFS and parts[0] not in ("yes",):
            await self._status(chat, message_id)
            return
        if data.startswith("tf:"):
            await self._open_tf(chat, message_id, tf)
            return
        if data.startswith("set:"):
            field = parts[2] if len(parts) > 2 else ""
            if field in FIELDS:
                await self._ask_number(chat, message_id, tf, field)
            else:
                await self._open_tf(chat, message_id, tf)
            return
        if data.startswith("on:"):
            await self._toggle_enabled(chat, message_id, tf)
            return
        if data.startswith("mode:"):
            await self._toggle_mode(chat, message_id, tf)
            return
        if data.startswith("prog:"):
            await self._cycle_prog(chat, message_id, tf)
            return
        if data.startswith("ver:"):
            view = await self._view(chat, message_id)
            if not view:
                return
            current = bool(view["timeframes"][tf].get("verified_only"))
            await self._update(chat, {"tf": tf, "verified_only": not current}, message_id, back=tf)
            return
        if data.startswith("reset:"):
            await self._ask_reset(chat, message_id, tf)
            return
        if data.startswith("yes:"):
            picked = parts[2] if len(parts) > 2 else ""
            if not self._fresh_confirm(chat, data) or (data != "yes:run" and picked not in TFS):
                await self._expired(chat, message_id)
                return
            if data.startswith("yes:on:"):
                await self._update(chat, {"tf": picked, "enabled": True}, message_id, back=picked)
            elif data.startswith("yes:mode:"):
                await self._update(chat, {"tf": picked, "mode": "live"}, message_id, back=picked)
            elif data.startswith("yes:reset:"):
                await self._reset(chat, message_id, picked)
            else:
                await self._expired(chat, message_id)
            return
        await self._status(chat, message_id)

    async def _view(self, chat: int, message_id: int | None) -> dict | None:
        try:
            return build_view()
        except Exception as exc:
            log.warning("телеграм: снимок не прочитан: %s", exc)
            await self.show(chat, "Не удалось прочитать автоставки. Повторите.",
                            kb([[("Ещё раз", "home")]]), message_id)
            return None

    async def _paint(self, chat: int, message_id: int | None, tf: str | None, flash: str | None) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        if tf in TFS:
            text, markup = screen_tf(view, tf, flash)
        else:
            text, markup = screen_status(view, flash)
        await self.show(chat, text, markup, message_id)

    async def _status(self, chat: int, message_id: int | None) -> None:
        await self._paint(chat, message_id, None, None)

    async def _open_tf(self, chat: int, message_id: int | None, tf: str) -> None:
        await self._paint(chat, message_id, tf, None)

    async def _update(self, chat: int, body: dict, message_id: int | None,
                      back: str | None = None, flash: str | None = "Сохранено.") -> None:
        from app.main import state
        trader = state.get("trader")
        if trader is None:
            await self.show(chat, "Автоставки ещё поднимаются. Повторите через несколько секунд.",
                            kb([[("Ещё раз", "home")]]), message_id)
            return
        try:
            trader.apply_update(body)
        except ValueError as exc:
            await self._paint(chat, message_id, back, str(exc))
            return
        log.info("телеграм %s: %s", chat, body)
        await self._paint(chat, message_id, back, flash)

    def _fresh_confirm(self, chat: int, data: str) -> bool:
        return time.time() <= self.confirm_until.get((chat, data), 0)

    async def _expired(self, chat: int, message_id: int | None) -> None:
        await self.show(
            chat,
            "Подтверждение устарело или пришло не после вопроса этого запуска. Откройте действие ещё раз.",
            kb([[("К состоянию", "home")]]), message_id)

    async def _confirm(self, chat: int, message_id: int | None, text: str,
                       yes: str, back: str, label: str) -> None:
        self.confirm_until[(chat, yes)] = time.time() + 900
        body, markup = screen_confirm(text, yes, back, label)
        await self.show(chat, body, markup, message_id)

    async def _ask_run(self, chat: int, message_id: int | None) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        live = live_enabled(view)
        if not live:
            await self._update(chat, {"running": True}, message_id, flash=None)
            return
        text = ("Запустить автоставки?\n"
                f"Живые режимы: {', '.join(live)}. Они будут покупать на Polymarket.")
        await self._confirm(chat, message_id, text, "yes:run", "home", "Да, запустить")

    async def _toggle_enabled(self, chat: int, message_id: int | None, tf: str) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        row = view["timeframes"][tf]
        if row.get("enabled"):
            await self._update(chat, {"tf": tf, "enabled": False}, message_id, back=tf)
            return
        if row.get("mode") == "live" and (view.get("master") or {}).get("running"):
            text = (f"Включить {TIMEFRAMES[tf].label} в живом режиме? "
                    "Ордера пойдут на Polymarket, пока общий запуск включён.")
            await self._confirm(chat, message_id, text, f"yes:on:{tf}", f"tf:{tf}", "Да, включить")
            return
        await self._update(chat, {"tf": tf, "enabled": True}, message_id, back=tf)

    async def _toggle_mode(self, chat: int, message_id: int | None, tf: str) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        if view["timeframes"][tf].get("mode") == "live":
            await self._update(chat, {"tf": tf, "mode": "paper"}, message_id, back=tf)
            return
        text = (f"Живые ставки «{TIMEFRAMES[tf].label}» списывают деньги с Polymarket. "
                "Переключить с бумаги?")
        await self._confirm(chat, message_id, text, f"yes:mode:{tf}", f"tf:{tf}", "Да, живые")

    async def _cycle_prog(self, chat: int, message_id: int | None, tf: str) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        current = view["timeframes"][tf].get("progression")
        index = PROG_ORDER.index(current) if current in PROG_ORDER else -1
        nxt = PROG_ORDER[(index + 1) % len(PROG_ORDER)]
        await self._update(chat, {"tf": tf, "progression": nxt}, message_id, back=tf)

    async def _ask_reset(self, chat: int, message_id: int | None, tf: str) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        row = view["timeframes"][tf]
        text = (f"Сбросить дневной счёт {TIMEFRAMES[tf].label}? "
                f"Сейчас {money(row.get('today_pnl'), signed=True)}, "
                f"лимит {money(row.get('daily_loss_usd'))} останется. "
                "Дальше в лимит войдут только новые результаты. Режим сам не включится.")
        await self._confirm(chat, message_id, text, f"yes:reset:{tf}", f"tf:{tf}", "Да, сбросить счёт")

    async def _reset(self, chat: int, message_id: int | None, tf: str) -> None:
        from app.main import state
        trader = state.get("trader")
        if trader is None or tf not in TFS:
            await self._status(chat, message_id)
            return
        try:
            trader.reset_daily(tf)
        except ValueError as exc:
            await self._paint(chat, message_id, tf, str(exc))
            return
        log.info("телеграм %s: сброс дневного счёта %s", chat, tf)
        await self._paint(chat, message_id, tf,
                          "Дневной счёт сброшен. Лимит в долларах тот же, режим сам не включился.")

    async def _ask_number(self, chat: int, message_id: int | None, tf: str, field: str) -> None:
        view = await self._view(chat, message_id)
        if not view:
            return
        key, title, hint = FIELDS[field]
        current = view["timeframes"][tf].get(key)
        self.pending[chat] = {"tf": tf, "field": field}
        text = f"{esc(title)} для {tf}. Сейчас {esc(current)}. Пришлите число ({esc(hint)})."
        await self.show(chat, text, kb([[("Отмена", f"tf:{tf}")]]), message_id)

    async def _bets(self, chat: int, message_id: int | None, tf: str | None) -> None:
        try:
            rows = await asyncio.to_thread(recent_bets, tf, 8)
        except Exception as exc:
            log.warning("телеграм: ставки не прочитаны: %s", exc)
            await self.show(chat, "Не удалось прочитать ставки.", kb([[("Ещё раз", "bets")]]), message_id)
            return
        text, markup = screen_bets(rows, tf)
        await self.show(chat, text, markup, message_id)

    async def _alerts(self, chat: int, message_id: int | None) -> None:
        try:
            blocks = await asyncio.to_thread(alert_report)
            view = build_view()
            active = view.get("active_alerts") or {}
        except Exception as exc:
            log.warning("телеграм: сигналы не прочитаны: %s", exc)
            await self.show(chat, "Не удалось прочитать сигналы.", kb([[("Ещё раз", "alerts")]]), message_id)
            return
        text, markup = screen_alerts(blocks, active)
        await self.show(chat, text, markup, message_id)

    async def _events_screen(self, chat: int, message_id: int | None) -> None:
        try:
            rows = await asyncio.to_thread(recent_events, 12)
        except Exception as exc:
            log.warning("телеграм: события не прочитаны: %s", exc)
            await self.show(chat, "Не удалось прочитать события.", kb([[("Ещё раз", "events")]]), message_id)
            return
        text, markup = screen_events(rows)
        await self.show(chat, text, markup, message_id)

    async def _notify(self, chat: int, message_id: int | None) -> None:
        text, markup = screen_notify(self.store.data["notify"])
        await self.show(chat, text, markup, message_id)

    async def _balance(self, chat: int, message_id: int | None) -> None:
        await self.show(chat, "Читаю баланс Polymarket. Ордер не ставлю.",
                        kb([[("К состоянию", "home")]]), message_id)
        try:
            result = await asyncio.wait_for(asyncio.to_thread(self._read_balance), 30)
            text = esc(result.get("message") or "Баланс не прочитан. Ордер не ставился.")
        except asyncio.TimeoutError:
            text = "Баланс не успел ответить за 30 секунд. Ордер не ставился."
        except Exception as exc:
            text = "Баланс не прочитан: " + esc(clip(str(exc), 200)) + ". Ордер не ставился."
        await self.show(chat, text, kb([[("Ещё раз", "balance")], [("К состоянию", "home")]]), message_id)

    def _read_balance(self) -> dict:
        from app.main import _load_env, state
        _load_env(override=True)
        trader = state.get("trader")
        if trader is None:
            return {"ok": False, "message": "Автоставки ещё не готовы. Ордер не ставился."}
        return trader.exchange.balance_now()

    async def _keys(self, chat: int, message_id: int | None) -> None:
        await self.show(chat, "Проверяю ключи. Ордер не ставлю.",
                        kb([[("К состоянию", "home")]]), message_id)
        try:
            result = await asyncio.wait_for(asyncio.to_thread(self._probe), 30)
            text = esc(result.get("message") or "Проверка закончилась без текста. Ставка не отправлялась.")
        except asyncio.TimeoutError:
            text = "Проверка не успела ответить за 30 секунд. Ставка не отправлялась."
        except Exception as exc:
            text = "Ключи не проверены: " + esc(clip(str(exc), 200)) + ". Ставка не отправлялась."
        await self.show(chat, text, kb([[("К состоянию", "home")]]), message_id)

    def _probe(self) -> dict:
        from app.main import _load_env, state
        _load_env(override=True)
        return state["trader"].exchange.probe()

    async def watch(self) -> None:
        await asyncio.sleep(2)
        try:
            await asyncio.to_thread(flush_outbox)
        except Exception as exc:
            log.warning("телеграм: очередь при старте: %s", _redact(str(exc), self.token))
        while True:
            try:
                if not self.store.data.get("bootstrapped"):
                    await self._arm()
                await self._sync()
                await asyncio.to_thread(flush_outbox)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("телеграм: лента: %s", _redact(str(exc), self.token))
            await asyncio.sleep(2)

    async def _arm(self) -> None:
        self.store.data["last_event_id"] = await asyncio.to_thread(max_event_id)
        self.store.data["last_alert_at"] = int(time.time())
        self.store.data["leaders"] = live_state()["leaders"]
        self.store.data["bootstrapped"] = True
        self.store.dirty = True
        self.store.save()
        log.info("телеграм: история до запуска не рассылается, дальше только новое")

    async def _sync(self) -> None:
        await self._push_events()
        live = live_state()
        await self._push_alerts(live)
        await self._push_skips(live)
        await self._push_leaders(live)
        await self._push_stale(live)
        self.store.save()

    async def _push_events(self) -> None:
        # Без чата курсор не двигаем: после появления TELEGRAM_CHAT_ID хвост ещё можно прислать.
        if not self.chats:
            return
        since = int(self.store.data["last_event_id"])
        rows: list[dict] = []
        cursor = since
        while len(rows) < 300:
            part = await asyncio.to_thread(new_events, cursor, 100)
            if not part:
                break
            rows.extend(part)
            cursor = int(part[-1]["id"])
            if len(part) < 100:
                break
        if not rows:
            return
        if len(rows) > 20:
            notice = f"Пока бот молчал, событий {len(rows)}. Присылаю последние 20."
            if not await self.notify(notice):
                return
            self.store.data["last_event_id"] = int(rows[-21]["id"])
            self.store.dirty = True
            rows = rows[-20:]
        prefs = self.store.data["notify"]
        for row in rows:
            kind = event_kind(row)
            want = kind == "risk" or (kind == "results" and prefs.get("results", False))
            if want and not await self.notify(event_text(row)):
                self.store.save()
                return
            self.store.data["last_event_id"] = int(row["id"])
            self.store.dirty = True

    async def _emit_once(self, kind: str | None, bucket: str | None, key: str | None, text: str) -> bool:
        """True — можно запомнить. False — доставка не вышла, повтор позже."""
        if bucket and key and self.store.seen(bucket, key):
            return True
        enabled = True if kind is None else self.store.data["notify"].get(kind, False)
        if enabled and self.chats:
            if not await self.notify(text):
                return False
        elif enabled and not self.chats:
            return False
        if bucket and key:
            self.store.mark(bucket, key)
        return True

    async def _push_alerts(self, live: dict) -> None:
        old = int(self.store.data["last_alert_at"])
        queued = list(live["alerts"].values())
        try:
            queued.extend(await asyncio.to_thread(alerts_after, old))
        except Exception as exc:
            log.warning("телеграм: история сигналов не прочитана: %s", exc)
        queued.sort(key=lambda item: (int(item.get("at") or 0), str(item.get("tf") or "")))
        newest = old
        view = None
        handled: set[str] = set()
        for alert in queued:
            key = f"{alert.get('tf')}:{alert.get('start_ts')}"
            if key in handled:
                continue
            handled.add(key)
            if not self.store.seen("seen_alerts", key):
                if view is None:
                    try:
                        view = build_view()
                    except Exception:
                        view = None
                if not await self._emit_once("signals", "seen_alerts", key, signal_text(alert, view)):
                    break
            newest = max(newest, int(alert.get("at") or 0))
        if newest != old:
            self.store.data["last_alert_at"] = newest
            self.store.dirty = True

    async def _push_skips(self, live: dict) -> None:
        for tf, skip in live["skips"].items():
            key = f"{tf}:{skip.get('start_ts')}"
            await self._emit_once("skips", "seen_skips", key, skip_text(tf, skip))

    async def _push_leaders(self, live: dict) -> None:
        stored = self.store.data["leaders"]
        changed = []
        for tf, now in live["leaders"].items():
            old = stored.get(tf)
            if not isinstance(old, dict):
                continue
            if old.get("label") != now.get("label") or bool(old.get("verified")) != bool(now.get("verified")):
                changed.append(leader_text(tf, old, now))
        enabled = self.store.data["notify"].get("leaders", False)
        if changed and enabled and self.chats:
            if not await self.notify("\n\n".join(changed)):
                return
        elif changed and enabled and not self.chats:
            return
        if stored != live["leaders"]:
            self.store.data["leaders"] = live["leaders"]
            self.store.dirty = True

    async def _push_stale(self, live: dict) -> None:
        uptime = time.time() - self.started
        enabled = self.store.data["notify"].get("stale", False)
        for tf, age in live["ages"].items():
            stuck = (age is None and uptime > START_GRACE) or (age is not None and age >= STALE_ON)
            fresh = age is not None and age <= STALE_OFF
            if stuck and tf not in self.stale_open:
                if enabled and self.chats:
                    if not await self.notify(stale_push(tf, age)):
                        continue
                    self.stale_told.add(tf)
                elif enabled and not self.chats:
                    continue
                self.stale_open.add(tf)
            elif fresh and tf in self.stale_open:
                self.stale_open.discard(tf)
                if tf in self.stale_told and enabled and self.chats:
                    if not await self.notify(fresh_push(tf)):
                        self.stale_open.add(tf)
                        continue
                self.stale_told.discard(tf)


async def run_telegram() -> None:
    """Фоновая задача сервера. Падение бота торговлю не останавливает."""
    token, chats = credentials()
    if not token:
        log.info("телеграм-бот выключен: в .env нет TG_TOKEN")
        return
    if not chats:
        log.info("телеграм-бот: TELEGRAM_CHAT_ID пуст, команды не выполняет, id чата пишет в лог")
    while True:
        bot = Bot(token, chats)
        try:
            await bot.run()
        except asyncio.CancelledError:
            raise
        except TelegramError as exc:
            if exc.code == 401:
                log.warning("телеграм-бот: токен не принят, бот выключен")
                return
            log.warning("телеграм-бот остановился: %s", _redact(str(exc), token))
            await asyncio.sleep(15)
        except Exception as exc:
            trace = _redact("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)), token)
            log.warning("телеграм-бот остановился:\n%s", trace)
            await asyncio.sleep(15)
