"""ETH, SOL, XRP и золото. Запуск: uvicorn app.asset_server:app --port 8051

Базы BTC, журнал автоставок BTC и телеграм не трогает. ACTIVE задаётся до импорта app.main.
"""

import app.runtime as runtime

runtime.ACTIVE = runtime.asset_host()

from app.main import app  # noqa: E402
