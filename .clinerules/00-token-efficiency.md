# Экономия токенов

- Файлы > 300 строк целиком не читать (`app/momoney.py`, `weather_engine.py`, `db.py`, `main.py`, `pinnacle_clv.py`, `pfair_v2.py`, `telegram_bot.py`, `static/app.js`). Сначала `search_codebase`, затем `read_files` с `start_line`/`end_line` (±40 строк).
- Независимые чтения, поиски и команды отправлять одним ходом.
- Вывод ограничивать: `docker logs --tail 50`, `grep | tail -n 40`, SQL только с `LIMIT` или агрегатами, `git diff --stat` перед полным diff.
- Анализ стратегий — через `scripts/analytics/*` (флаги `--compact`, `--limit`), а не россыпью ручных SQL.
- Документы читать по требованию: `rules.md` — только для `/momoney`; `docs/experiments.md` — первые ~100 строк; `docs/analytics_workflow.md` — при работе с аудитом. Свежий отчёт брать из `reports/` (последний по дате).
- Ответы без пересказа прочитанного: цифры, дифф, результат проверки.
