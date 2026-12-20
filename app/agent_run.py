"""Запуск ИИ-аналитика отдельным процессом.

    python -m app.agent_run              # только агент (нужны AGENT_BOT_KEY, USER_ID, AGENT_BOT_OPENROUTER_KEY)
    python -m app.agent_run --also-bot   # плюс обычный бот автоставок, если есть TG_TOKEN

Нужен, когда сервер polyhistory уже занимает порт 8050 или на машине не запущен app.main.
Read-only: агент не ставит ордера и не пишет в базы.
"""

from __future__ import annotations

import argparse
import asyncio
import logging


async def _main(also_bot: bool) -> None:
    from app.agent_bot import run_agent_bot

    tasks = [asyncio.create_task(run_agent_bot())]
    if also_bot:
        from app.telegram_bot import run_telegram

        tasks.append(asyncio.create_task(run_telegram()))
    await asyncio.gather(*tasks)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--also-bot", action="store_true", help="запустить ещё и обычный бот автоставок (TG_TOKEN)")
    args = parser.parse_args()
    asyncio.run(_main(args.also_bot))


if __name__ == "__main__":
    main()
