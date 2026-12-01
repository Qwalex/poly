"""Следит за удалённым polyhistory и пишет в тот же телеграм, если сервис сломался.

Отдельный процесс на этом ПК. Ключи Polymarket не читает и в лог не пишет.
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
from pathlib import Path

BASE = os.environ.get("WATCH_URL", "https://46.8.179.148").rstrip("/")
INTERVAL = int(os.environ.get("INTERVAL", "30"))
STALE_SECONDS = int(os.environ.get("STALE_SECONDS", "120"))
FAIL_STREAK = int(os.environ.get("FAIL_STREAK", "3"))
REMIND_SECONDS = int(os.environ.get("REMIND_SECONDS", "1800"))
ENV_FILE = Path(os.environ.get("ENV_FILE", "/secrets/app.env"))


def _env_value(name: str) -> str:
    if os.environ.get(name):
        return os.environ[name].strip().strip('"').strip("'")
    if not ENV_FILE.is_file():
        return ""
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == name:
            return value.strip().strip('"').strip("'")
    return ""


def credentials() -> tuple[str, list[int]]:
    token = _env_value("TG_TOKEN") or _env_value("TELEGRAM_BOT_TOKEN")
    raw = _env_value("TG_CHAT_ID") or _env_value("TELEGRAM_CHAT_ID")
    chats: list[int] = []
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.lstrip("-").isdigit():
            chats.append(int(part))
    return token, chats


def _get(path: str):
    request = urllib.request.Request(
        BASE + path, headers={"Accept": "application/json", "User-Agent": "polyhistory-watch"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode())


def check() -> list[str]:
    """Пустой список — сервис жив. Иначе короткие причины для телеграма."""
    try:
        frames = _get("/api/timeframes")
    except Exception as exc:
        return [f"сервис не отвечает ({type(exc).__name__})"]
    if not isinstance(frames, list) or not frames:
        return ["сервис не отдал список рынков"]
    try:
        watch = _get("/api/watch")
    except Exception as exc:
        return [f"снимок рынков не прочитан ({type(exc).__name__})"]
    if not isinstance(watch, dict) or not watch:
        return ["снимок рынков пуст"]
    stuck = []
    for key in sorted(watch):
        row = watch[key] if isinstance(watch[key], dict) else {}
        age = row.get("stale_for")
        if age is None or not isinstance(age, (int, float)) or age > STALE_SECONDS:
            stuck.append(key if age is None else f"{key} {int(age)} с")
    if stuck:
        shown = ", ".join(stuck[:8])
        if len(stuck) > 8:
            shown += f" и ещё {len(stuck) - 8}"
        return [f"сборщик застыл: {shown}"]
    return []


def send(token: str, chats: list[int], text: str) -> None:
    for chat in chats:
        body = json.dumps({
            "chat_id": chat,
            "text": text,
            "disable_web_page_preview": True,
        }).encode()
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=20) as response:
            result = json.loads(response.read().decode())
        if not result.get("ok"):
            raise RuntimeError("телеграм не принял сообщение")


def main() -> None:
    token, chats = credentials()
    if not token or not chats:
        raise SystemExit("в .env нет TG_TOKEN или TELEGRAM_CHAT_ID")
    print(f"монитор {BASE}, чатов {len(chats)}, интервал {INTERVAL} с", flush=True)
    send(token, chats, f"polyhistory: монитор на этом ПК запущен\nпроверяю {BASE} каждые {INTERVAL} с")
    print("стартовое сообщение отправлено", flush=True)

    bad_streak = 0
    alerted = False
    last_alert = 0.0
    while True:
        try:
            problems = check()
        except Exception as exc:
            problems = [f"проверка сорвалась ({type(exc).__name__})"]
        if problems:
            bad_streak += 1
            print(f"проблема {bad_streak}/{FAIL_STREAK}: {'; '.join(problems)}", flush=True)
            due = not alerted or time.time() - last_alert >= REMIND_SECONDS
            if bad_streak >= FAIL_STREAK and due:
                text = "polyhistory: проблема\n" + "\n".join(problems) + f"\n{BASE}"
                try:
                    send(token, chats, text)
                    alerted = True
                    last_alert = time.time()
                    print("уведомление отправлено", flush=True)
                except Exception as exc:
                    print(f"телеграм не отправил уведомление ({type(exc).__name__})", flush=True)
        else:
            if alerted:
                try:
                    send(token, chats, f"polyhistory: снова работает\n{BASE}")
                    print("восстановление отправлено", flush=True)
                except Exception as exc:
                    print(f"телеграм не отправил восстановление ({type(exc).__name__})", flush=True)
            else:
                print("ок", flush=True)
            bad_streak = 0
            alerted = False
            last_alert = 0.0
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
