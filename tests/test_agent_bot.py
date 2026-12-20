"""Тесты ИИ-аналитика (app/agent_tools.py, app/agent_bot.py): read-only, без сети и без ордеров."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import agent_bot, agent_tools


def _strategy_calls(conn: sqlite3.Connection) -> None:
    conn.execute(
        """CREATE TABLE strategy_calls (
               start_ts INTEGER NOT NULL, method TEXT NOT NULL, entry INTEGER NOT NULL,
               rule_key TEXT NOT NULL, trend_key TEXT NOT NULL DEFAULT '',
               ts INTEGER NOT NULL, offset INTEGER NOT NULL, side TEXT NOT NULL,
               p_side REAL NOT NULL, ask REAL NOT NULL, trend_1h TEXT, trend_4h TEXT,
               trend_24h TEXT, trend_3d TEXT, trend_7d TEXT, outcome TEXT, won INTEGER, ret REAL,
               PRIMARY KEY (start_ts, method, entry, rule_key, trend_key))"""
    )
    conn.execute(
        """CREATE TABLE forecasts (
               start_ts INTEGER PRIMARY KEY, made_at INTEGER, elapsed INTEGER,
               p_market REAL, p_history REAL, p_model REAL, outcome TEXT, p_system REAL, p_fair REAL)"""
    )


def _add_call(conn, start, method, entry, rule="fav", trend="", side="up", ask=0.5, outcome="up"):
    won = 1 if side == outcome else 0
    ret = (1.0 / ask - 1.0) if won else -1.0
    conn.execute(
        "INSERT INTO strategy_calls VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (start, method, entry, rule, trend, start + entry, entry, side, 0.6, ask, None, None, None, None, None,
         outcome, won, ret),
    )


class TestAgentTools(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self._patch = mock.patch.dict(os.environ, {"AGENT_DATA_DIR": str(self.tmp)})
        self._patch.start()
        agent_tools._JOURNAL_CACHE.clear()

    def tearDown(self) -> None:
        self._patch.stop()

    def test_journal_split_windows_and_verified_only_after_test(self) -> None:
        path = self.tmp / "polyhistory-1h.sqlite"
        conn = sqlite3.connect(path)
        _strategy_calls(conn)
        # 45 окон: подбор 30, проверка 15. Связка system/fav выигрывает на всех окнах подбора.
        for i in range(45):
            _add_call(conn, 1000 + i * 3600, "system", 60, outcome="up")
        # Связка model/fav: те же 45 окон
        for i in range(45):
            _add_call(conn, 1000 + i * 3600, "model", 60, outcome="up", ask=0.5)
        # Битый ask вне (0,1) — должен игнорироваться
        _add_call(conn, 5000, "system", 60, rule="value:0.03", ask=0.0, outcome="down")
        # mismatched trend: side=up при trend down -> запись бракованная, должна отсекаться
        _add_call(conn, 6000, "system", 60, rule="value:0.05", trend="1 ч|down", side="up", outcome="down")
        conn.commit()
        conn.close()

        res = agent_tools.journal_analysis("1h")
        m = res["markets"][0]
        self.assertEqual(m["windows"], 45)
        self.assertEqual(m["train_windows"], 30)
        self.assertEqual(m["test_windows"], 15)
        self.assertEqual(m["calls_valid"], 90)
        best = m["best"]
        self.assertIsNotNone(best)
        # n < 30 на проверке -> не подтверждена
        self.assertFalse(m["verified"])
        self.assertFalse(best["verified"])
        self.assertEqual(best["test"]["n"], 15)

    def test_verified_requires_n30_and_positive_roi_lo(self) -> None:
        path = self.tmp / "polyhistory-1h.sqlite"
        conn = sqlite3.connect(path)
        _strategy_calls(conn)
        # 99 окон: подбор 66, проверка 33. Все выигрывают по 0.5: roi_lo > 0 при n=33.
        for i in range(99):
            _add_call(conn, 1000 + i * 3600, "system", 60, outcome="up")
        conn.commit()
        conn.close()
        m = agent_tools.journal_analysis("1h")["markets"][0]
        self.assertEqual(m["test_windows"], 33)
        self.assertTrue(m["verified"])
        self.assertTrue(m["best"]["verified"])

    def test_trend_test_is_paired_on_same_combo(self) -> None:
        path = self.tmp / "polyhistory-1h.sqlite"
        conn = sqlite3.connect(path)
        _strategy_calls(conn)
        # 100 окон (подбор 66 / проверка 34). База system/fav без фильтра проигрывает часть окон,
        # фильтр «1 ч|up» (тренд рост) оставляет только выигрышные окна — та же связка + фильтр.
        for i in range(100):
            start = 1000 + i * 3600
            outcome = "up" if (i < 45 or 66 <= i < 96) else "down"
            _add_call(conn, start, "system", 60, outcome=outcome)
        for i in list(range(45)) + list(range(66, 96)):
            start = 1000 + i * 3600
            conn.execute(
                "INSERT INTO strategy_calls VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (start, "system", 60, "fav", "1 ч|up", start + 60, 60, "up", 0.6, 0.5,
                 "рост", None, None, None, None, "up", 1, 1.0),
            )
        conn.commit()
        conn.close()
        m = agent_tools.journal_analysis("1h")["markets"][0]
        self.assertTrue(m["trend_tests"], "нет парного теста фильтра тренда")
        t = m["trend_tests"][0]
        self.assertEqual(t["mode"], "up")
        self.assertIn("base_roi", t)
        self.assertIn("filter_roi", t)
        self.assertGreater(t["filter_roi"], t["base_roi"])
        self.assertGreaterEqual(t["n"], 30)

    def test_audit_uses_windows_for_window_books(self) -> None:
        path = self.tmp / "pfair_live.sqlite"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE config (id INTEGER PRIMARY KEY, enabled INTEGER, budget REAL, started_at TEXT)")
        conn.execute("CREATE TABLE positions (token_id TEXT PRIMARY KEY, start_ts INTEGER, frame TEXT, side TEXT, role TEXT, price REAL, shares REAL, stake REAL, fee REAL, mark REAL, opened_at TEXT, status TEXT, closed_at TEXT, close_reason TEXT, pnl REAL)")
        conn.execute("INSERT INTO config VALUES (1, 0, 35.0, '2026-12-18T00:00:00+00:00')")
        now = int(time.time()) - 100
        # Одно окно (start_ts=100, frame=1h) из двух ног: main +2, hedge -1 => PnL окна +1
        conn.execute("INSERT INTO positions VALUES ('a', 100, '1h', 'up', 'main', 0.5, 5, 2.5, 0, 0.7, '2026-12-18T00:00:00+00:00', 'closed', '2026-12-18T01:00:00+00:00', 'ok', 2.0)")
        conn.execute("INSERT INTO positions VALUES ('b', 100, '1h', 'down', 'hedge', 0.4, 5, 2.0, 0, 0.3, '2026-12-18T00:00:00+00:00', 'closed', '2026-12-18T01:00:00+00:00', 'stop', -1.0)")
        conn.commit()
        conn.close()
        res = agent_tools.audit_strategies(only=["pfair-live"])
        row = res["rows"][0]
        self.assertEqual(row["n"], 1)  # окно, не 2 ноги
        self.assertAlmostEqual(row["pnl"], 1.0)
        self.assertEqual(row["unit"], "окон")
        self.assertEqual(row["verdict"], "YELLOW")

    def test_live_diagnostics_detects_duplicate_and_compares_same_windows(self) -> None:
        live = self.tmp / "pfair_live.sqlite"
        conn = sqlite3.connect(live)
        conn.execute("CREATE TABLE config (id INTEGER PRIMARY KEY, enabled INTEGER, budget REAL, started_at TEXT, wallet_balance REAL, last_error TEXT)")
        conn.execute("CREATE TABLE positions (token_id TEXT PRIMARY KEY, start_ts INTEGER, frame TEXT, side TEXT, role TEXT, price REAL, shares REAL, stake REAL, fee REAL, mark REAL, opened_at TEXT, status TEXT, closed_at TEXT, close_reason TEXT, pnl REAL)")
        conn.execute("CREATE TABLE live_orders (id INTEGER PRIMARY KEY, order_id TEXT, start_ts INTEGER, frame TEXT, token_id TEXT, side TEXT, limit_px REAL, shares REAL, filled_shares REAL, role TEXT, placed_at REAL, status TEXT, reason TEXT)")
        conn.execute("CREATE TABLE clob_fills (fill_key TEXT PRIMARY KEY, order_id TEXT, token_id TEXT, shares REAL, price REAL, stake REAL, fee REAL, created_at TEXT)")
        conn.execute("CREATE TABLE events_log (id INTEGER PRIMARY KEY, created_at TEXT, frame TEXT, start_ts INTEGER, kind TEXT, detail TEXT)")
        conn.execute("INSERT INTO config VALUES (1, 0, 35.0, '2026-12-18T00:00:00+00:00', 41.3, '')")
        now = time.time()
        # Два филла на один токен (дубль hedge)
        conn.execute("INSERT INTO live_orders VALUES (1,'o1',100,'1h','tok-up','up',0.17,5.88,5.88,'hedge',?, 'filled','')", (now - 50,))
        conn.execute("INSERT INTO live_orders VALUES (2,'o2',100,'1h','tok-up','up',0.16,6.25,6.25,'hedge',?, 'filled','')", (now - 40,))
        conn.execute("INSERT INTO live_orders VALUES (3,'o3',100,'1h','tok-dn','down',0.77,5.0,5.0,'entry',?, 'filled','')", (now - 60,))
        conn.execute("INSERT INTO live_orders VALUES (4,'o4',200,'1h','tok-x','up',0.2,5.0,0.0,'entry',?, 'cancelled','снят биржей / истёк')", (now - 30,))
        conn.execute("INSERT INTO live_orders VALUES (5,'o5',300,'1h','tok-y','up',0.2,5.0,0.0,'entry',?, 'cancelled','высокий пинг (CLOB 280 мс > 250 мс)')", (now - 20,))
        conn.execute("INSERT INTO events_log VALUES (1, '2026-12-18T01:00:00+00:00', '1h', 100, 'stop_err', 'invalid tick size (0.001), minimum for the market is 0.01')")
        conn.execute("INSERT INTO events_log VALUES (2, '2026-12-18T01:00:00+00:00', '1h', 100, 'repair', 'снят двойной филл up 5.00 шар.')")
        conn.execute("INSERT INTO positions VALUES ('tok-dn', 100, '1h', 'down', 'main', 0.77, 5, 3.85, 0, 0.7, '2026-12-18T00:00:00+00:00', 'closed', '2026-12-18T01:00:00+00:00', 'окно закрылось в нашу сторону', 1.15)")
        conn.execute("INSERT INTO positions VALUES ('tok-up', 100, '1h', 'up', 'hedge', 0.165, 12.13, 2.0, 0, 0.3, '2026-12-18T00:00:00+00:00', 'closed', '2026-12-18T01:00:00+00:00', 'окно закрылось против нас', -2.0)")
        conn.commit()
        conn.close()

        paper = self.tmp / "pfair.sqlite"
        conn = sqlite3.connect(paper)
        conn.execute("CREATE TABLE positions (token_id TEXT PRIMARY KEY, start_ts INTEGER, frame TEXT, side TEXT, role TEXT, price REAL, shares REAL, stake REAL, fee REAL, mark REAL, opened_at TEXT, status TEXT, closed_at TEXT, close_reason TEXT, pnl REAL)")
        conn.execute("INSERT INTO positions VALUES ('p1', 100, '1h', 'up', 'main', 0.5, 5, 2.5, 0, 0.5, 'x', 'closed', '2026-12-18T01:00:00+00:00', 'on-chain MERGE', 0.2)")
        conn.execute("INSERT INTO positions VALUES ('p2', 100, '1h', 'down', 'hedge', 0.4, 5, 2.0, 0, 0.4, 'x', 'closed', '2026-12-18T01:00:00+00:00', 'on-chain MERGE', 0.1)")
        conn.commit()
        conn.close()

        d = agent_tools.live_book_diagnostics("pfair")
        self.assertEqual(d["config"]["enabled"], 0)
        self.assertEqual(len(d["duplicate_filled_orders"]), 1)
        self.assertEqual(d["duplicate_filled_orders"][0]["orders"], 2)
        self.assertEqual(d["ping_cancel_orders"], 1)
        self.assertEqual(d["stop_errors"][0]["n"], 1)
        self.assertEqual(d["events"]["repair"]["n"], 1)
        cmp = d["paper_compare_same_windows"]
        self.assertEqual(cmp["n_common_windows"], 1)
        self.assertAlmostEqual(cmp["live_pnl_same_windows"], -0.85)
        self.assertAlmostEqual(cmp["paper_pnl_same_windows"], 0.3)
        # бумага с обеими ногами, реал тоже с обеими (main+hedge)
        self.assertEqual(cmp["live_paired_windows"], 1)

    def test_freshness_flags_stale_frames(self) -> None:
        path = self.tmp / "polyhistory-1h.sqlite"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE windows (start_ts INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO windows VALUES (?)", (int(time.time()) - 100000,))
        conn.commit()
        conn.close()
        data = agent_tools.freshness()
        row = next(f for f in data["frames"] if f["key"] == "1h")
        self.assertTrue(row["stale"])
        self.assertIn("1h (", ", ".join(data["stale_frames"]))

    def test_tools_are_read_only(self) -> None:
        # В TOOL_SCHEMAS нет инструментов для ордеров; правки и консоль — через подтверждение
        names = {t["function"]["name"] for t in agent_tools.TOOL_SCHEMAS}
        self.assertEqual(names, {
            "audit_strategies", "journal_analysis", "live_problems", "freshness",
            "loss_autopsy", "copy_audit", "read_doc", "run_command", "write_file", "edit_file",
        })
        self.assertIn("ордера ты не ставишь", agent_bot.system_prompt().lower())
        self.assertIn("только с разрешения", agent_bot.system_prompt().lower())

    def test_read_doc_allows_code_blocks_secrets(self) -> None:
        self.assertIn("error", agent_tools.read_doc("../.env"))
        self.assertIn("error", agent_tools.read_doc(".env"))
        self.assertIn("error", agent_tools.read_doc("data/polyhistory.sqlite"))
        self.assertNotIn("error", agent_tools.read_doc("app/agent_bot.py"))
        self.assertNotIn("error", agent_tools.read_doc("rules.md"))
        self.assertIn("error", agent_tools.read_doc("app/does_not_exist.py"))
        # чтение кусками
        whole = agent_tools.read_doc("rules.md")
        first = agent_tools.read_doc("rules.md", limit=1500)
        self.assertTrue(first["truncated"])
        self.assertEqual(len(first["text"]), 1500)
        second = agent_tools.read_doc("rules.md", start=1500, limit=1500)
        self.assertEqual(first["text"] + second["text"], whole["text"][:3000])
        self.assertIn("start=3000", second["hint"])

    def test_command_classification(self) -> None:
        auto, _ = agent_tools.classify_command("grep -RIn COUNTRY app/weather_engine.py | head -20")
        self.assertTrue(auto)
        auto, _ = agent_tools.classify_command("git log --oneline -3")
        self.assertTrue(auto)
        auto, _ = agent_tools.classify_command("docker logs poly-app-1 --tail 20")
        self.assertTrue(auto)
        auto, _ = agent_tools.classify_command("cd /opt/poly && git log --oneline -3")
        self.assertFalse(auto)  # составная команда — с подтверждением
        for cmd in (
            "pytest tests -q",
            "git commit -m x",
            "git push origin master",
            "python -m pytest tests -q 2>&1 | tail -5",
            "sed -i 's/a/b/' app/x.py",
            "echo x > app/x.py",
            "docker compose up -d app",
            "find . -name '*.py' -delete",
            "cat .env",
        ):
            auto, why = agent_tools.classify_command(cmd)
            self.assertFalse(auto, f"должна требовать подтверждения: {cmd} ({why})")

    def test_approval_gate_for_command_and_edit(self) -> None:
        # Простая читающая команда — без подтверждения
        self.assertIsNone(agent_tools.tool_requires_approval("run_command", {"command": "ls app"}))
        # Непростая — запрос на подтверждение
        req = agent_tools.tool_requires_approval("run_command", {"command": "pytest tests -q", "purpose": "проверка"})
        self.assertEqual(req.get("kind"), "command")
        # .env запрещён
        bad = agent_tools.tool_requires_approval("run_command", {"command": "cat /opt/poly/.env"})
        self.assertIn("error", bad)
        # Без approved=True правка не выполняется
        res = agent_tools.dispatch_tool("edit_file", {"path": "README.md", "old_string": "a", "new_string": "b"})
        self.assertIn("error", res)
        # Вне воркспейса — запрет
        bad_edit = agent_tools.tool_requires_approval("write_file", {"path": "../../tmp/x.py", "content": "x"})
        self.assertIn("error", bad_edit)
        bad_env = agent_tools.tool_requires_approval("write_file", {"path": ".env", "content": "x"})
        self.assertIn("error", bad_env)
        bad_db = agent_tools.tool_requires_approval("edit_file", {"path": "data/x.sqlite", "old_string": "a", "new_string": "b"})
        self.assertIn("error", bad_db)


class _FakeResponse:
    def __init__(self, payload: dict, status: int = 200) -> None:
        self._payload = payload
        self.status_code = status

    def json(self) -> dict:
        return self._payload


class _FakeHttp:
    def __init__(self, replies: list[dict]) -> None:
        self.replies = list(replies)
        self.calls: list[dict] = []

    async def post(self, url: str, headers=None, json=None):  # noqa: A002
        self.calls.append({"url": url, "headers": headers, "json": json})
        return _FakeResponse({"choices": [{"message": self.replies.pop(0)}]})


class TestAgentLoop(unittest.TestCase):
    def test_tool_call_round_trip(self) -> None:
        replies = [
            {"role": "assistant", "content": "", "tool_calls": [
                {"id": "call1", "type": "function",
                 "function": {"name": "audit_strategies", "arguments": json.dumps({})}}
            ]},
            {"role": "assistant", "content": "Готово: цифры из аудита."},
        ]
        http = _FakeHttp(replies)
        with mock.patch.object(agent_tools, "dispatch_tool", return_value={"rows": [{"key": "pfair", "verdict": "YELLOW"}]}) as disp:
            text = asyncio.run(agent_bot.run_agent_turn(http, "k", "deepseek/deepseek-v4.1-flash-1214", [], "сводка"))
        self.assertEqual(text, "Готово: цифры из аудита.")
        self.assertEqual(disp.call_count, 1)
        self.assertEqual(len(http.calls), 2)
        second = http.calls[1]["json"]["messages"]
        self.assertEqual(second[-1]["role"], "tool")
        self.assertEqual(second[-1]["tool_call_id"], "call1")
        self.assertEqual(http.calls[0]["json"]["model"], "deepseek/deepseek-v4.1-flash-1214")
        self.assertTrue(http.calls[0]["json"]["tools"])

    def test_approval_flow_denied_and_allowed(self) -> None:
        def run(decision: bool, args: dict):
            replies = [
                {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "call1", "type": "function",
                     "function": {"name": "run_command", "arguments": json.dumps(args)}}
                ]},
                {"role": "assistant", "content": "Готово."},
            ]
            http = _FakeHttp(replies)
            asked: list[tuple] = []

            async def approver(request, token):
                asked.append((request, token))
                return decision

            with mock.patch.object(agent_tools, "dispatch_tool", return_value={"ok": True}) as disp:
                asyncio.run(agent_bot.run_agent_turn(http, "k", "m", [], "сделай", approver=approver))
            return http, asked, disp

        # Отклонено: инструмент не вызван с approved=True, модель видит отказ
        http, asked, disp = run(False, {"command": "pytest tests -q"})
        self.assertEqual(len(asked), 1)
        self.assertEqual(asked[0][0]["kind"], "command")
        self.assertFalse(disp.called)
        tool_msg = http.calls[1]["json"]["messages"][-1]["content"]
        self.assertIn("НЕ выполнено", tool_msg)
        # Разрешено: вызов с approved=True
        http, asked, disp = run(True, {"command": "pytest tests -q"})
        self.assertEqual(len(asked), 1)
        disp.assert_called_once()
        self.assertTrue(disp.call_args.kwargs.get("approved"))

    def test_read_only_command_needs_no_approval(self) -> None:
        replies = [
            {"role": "assistant", "content": "", "tool_calls": [
                {"id": "c1", "type": "function", "function": {"name": "run_command", "arguments": '{"command": "ls app"}'}}
            ]},
            {"role": "assistant", "content": "Список получен."},
        ]
        http = _FakeHttp(replies)
        called = []

        async def approver(request, token):
            called.append(request)
            return False

        with mock.patch.object(agent_tools, "dispatch_tool", return_value={"stdout": "agent_bot.py"}) as disp:
            text = asyncio.run(agent_bot.run_agent_turn(http, "k", "m", [], "список", approver=approver))
        self.assertEqual(text, "Список получен.")
        self.assertEqual(called, [])
        disp.assert_called_once()

    def test_approval_callback_resolution(self) -> None:
        bot = agent_bot.AgentBot("token", "key", {123}, "m")
        with mock.patch.object(bot, "_send", new=mock.AsyncMock()) as send:

            async def scenario():
                future = asyncio.get_running_loop().create_future()
                token = "run_command:abc123"
                bot.pending_approvals[token] = {"chat": 123, "approval": {}, "expires": time.time() + 60, "decision": None}
                bot._approval_waiters[token] = future
                await bot.on_callback(123, f"ap:yes:{token}", None)
                self.assertEqual(bot.pending_approvals[token]["decision"], "yes")
                self.assertTrue(future.done() and future.result() is True)
                # повторный callback игнорируется
                await bot.on_callback(123, f"ap:no:{token}", None)
                self.assertEqual(bot.pending_approvals[token]["decision"], "yes")
                # чужой чат игнорируется
                token2 = "run_command:def456"
                bot.pending_approvals[token2] = {"chat": 123, "approval": {}, "expires": time.time() + 60, "decision": None}
                await bot.on_callback(999, f"ap:no:{token2}", None)
                self.assertIsNone(bot.pending_approvals[token2]["decision"])
                # нет такого токена — молча
                await bot.on_callback(123, "ap:yes:nonexistent", None)

            asyncio.run(scenario())
            self.assertGreaterEqual(send.await_count, 1)

    def test_no_final_answer_after_round_limit(self) -> None:
        tool_reply = {"role": "assistant", "content": "", "tool_calls": [
            {"id": "c", "type": "function", "function": {"name": "freshness", "arguments": "{}"}}
        ]}
        http = _FakeHttp([tool_reply] * 3)
        with mock.patch.dict(os.environ, {"AGENT_MAX_ROUNDS": "2"}), \
                mock.patch.object(agent_tools, "dispatch_tool", return_value={"ok": True}):
            text = asyncio.run(agent_bot.run_agent_turn(http, "k", "m", [], "вопрос"))
        self.assertIn("не дала финальный ответ", text)

    def test_only_user_id_admitted_and_chunking(self) -> None:
        bot = agent_bot.AgentBot("token", "key", {123}, "m")
        with mock.patch.object(bot, "_send", new=mock.AsyncMock()) as send:
            self.assertTrue(asyncio.run(bot._admit(123)))
            self.assertFalse(asyncio.run(bot._admit(999)))
            send.assert_not_awaited()
        parts = agent_bot.chunk_text("a" * 9000)
        self.assertTrue(all(len(p) <= 3900 for p in parts))
        self.assertEqual("".join(parts), "a" * 9000)

    def test_credentials_use_user_id_only(self) -> None:
        env = {"AGENT_BOT_KEY": "123:abc", "AGENT_BOT_OPENROUTER_KEY": "sk-x", "USER_ID": "123", "AGENT_MODEL": ""}
        with mock.patch.dict(os.environ, env, clear=False):
            os.environ.pop("AGENT_MODEL", None)
            token, key, allowed, model = agent_bot.credentials()
        self.assertEqual(allowed, {123})
        self.assertEqual(model, "deepseek/deepseek-v4.1-flash-1214")

    def test_command_names_and_help(self) -> None:
        self.assertEqual(agent_bot.command_name("/pause@QPolyAgentBot 3"), "pause")
        self.assertIsNone(agent_bot.command_name("просто вопрос"))
        self.assertIn("/audit", agent_bot.HELP_TEXT)
        self.assertIn("только с вашего подтверждения", agent_bot.HELP_TEXT)


if __name__ == "__main__":
    unittest.main()
