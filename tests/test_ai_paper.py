"""Бумажная ИИ-стратегия: разбор, слепая оценка, край, резолв, 2/3-1/3."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import ai_paper as ap


class FakeResp:
    def __init__(self, status_code: int, payload=None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text if text else (json.dumps(payload) if isinstance(payload, (dict, list)) else "")

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


def _event(eid, slug, end, *markets):
    return {"id": str(eid), "slug": slug, "title": f"Event {eid}", "endDate": end, "markets": list(markets)}


def _market(cid, question, end, *, fee=0.01, neg=False, outcomes=("Yes", "No"), tokens=None, desc="rule text"):
    return {
        "conditionId": cid,
        "question": question,
        "slug": "slug-" + cid,
        "description": desc,
        "outcomes": json.dumps(list(outcomes)),
        "clobTokenIds": json.dumps(tokens or [f"yt-{cid}", f"nt-{cid}"]),
        "endDate": end,
        "closed": False, "active": True, "archived": False,
        "liquidityNum": 5000, "volumeNum": 10000,
        "negRisk": neg, "feeSchedule": {"rate": fee},
    }


class FakeHttp:
    def __init__(self, events=None, quotes=None, winners=None, news_xml="", llm_replies=None):
        self.events = events or []
        self.quotes = quotes or {}
        self.winners = winners or {}
        self.news_xml = news_xml
        self.llm_replies = list(llm_replies or [])
        self.llm_calls = []

    def get(self, url, params=None, timeout=None, follow_redirects=False):
        if url.endswith("/events"):
            tag = (params or {}).get("tag_slug")
            if tag == ap.SCAN_TAGS[0]:
                return FakeResp(200, self.events, "")
            return FakeResp(200, [], "")
        if url == ap.BING_NEWS_URL:
            return FakeResp(200, None, self.news_xml)
        if "/markets/" in url:
            cid = url.rsplit("/", 1)[-1]
            win = self.winners.get(cid)
            if win is None:
                return FakeResp(200, {"tokens": [{"outcome": "Yes", "winner": False}, {"outcome": "No", "winner": False}]})
            return FakeResp(200, {"tokens": [{"outcome": "Yes", "winner": win == "Yes"}, {"outcome": "No", "winner": win == "No"}]})
        return FakeResp(404, None, "")

    def post(self, url, json=None, headers=None, timeout=None):
        if url.endswith("/prices"):
            return FakeResp(200, self.quotes)
        if url.endswith("/chat/completions"):
            self.llm_calls.append(json)
            reply = self.llm_replies.pop(0) if self.llm_replies else "{}"
            if isinstance(reply, Exception):
                raise reply
            finish = "stop"
            if isinstance(reply, dict):
                finish = reply.get("finish_reason", "stop")
                reply = reply.get("content", "")
            return FakeResp(200, {"choices": [{"message": {"content": reply}, "finish_reason": finish}]})
        return FakeResp(404, None, "")


class TestLogic(unittest.TestCase):
    def test_edge_and_choice(self):
        # p=0.70, ask=0.60, fee 0.01: 0.70 / (0.60*1.004) - 1 = 0.162...
        e = ap.side_edge(0.70, 0.60, 0.01)
        self.assertAlmostEqual(e, 0.70 / (0.60 * (1 + 0.01 * 0.40)) - 1, places=9)
        # комиссия уменьшает край
        self.assertLess(ap.side_edge(0.70, 0.60, 0.01), ap.side_edge(0.70, 0.60, 0.0))
        side, edge, p = ap.choose_side(0.75, 0.60, 0.45, 0.0)
        self.assertEqual(side, "Yes")
        self.assertAlmostEqual(edge, 0.25, places=9)
        side2, edge2, p2 = ap.choose_side(0.20, 0.30, 0.75, 0.0)
        self.assertEqual(side2, "No")
        self.assertAlmostEqual(edge2, 0.80 / 0.75 - 1, places=9)

    def test_stake_minimums(self):
        # 100 * 2% = 2$, но 5 шаров по 0.50 = 2.50$
        self.assertEqual(ap.stake_for(100.0, 100.0, 0.50), 2.5)
        self.assertIsNone(ap.stake_for(10.0, 1.0, 0.50))
        self.assertEqual(ap.stake_for(10.0, 100.0, 0.16), 1.0)   # 2% = 0.2, но минимум 1$
        self.assertEqual(ap.stake_for(10.0, 100.0, 0.90), 4.5)   # 5 шаров по 0.90 = 4.50
        self.assertEqual(ap.stake_for(500.0, 500.0, 0.30), 10.0)  # уже 2% больше минимума 5 шаров

    def test_rss_parse(self):
        xml = """<?xml version="1.0"?><rss><channel>
        <item><title>Headline one - Reuters</title><link>http://www.bing.com/news/apiclick.aspx?url=https%3a%2f%2fexample.com%2fa&amp;x=1</link>
        <description>snippet</description><pubDate>Sun, 20 Dec 2026 14:18:00 GMT</pubDate></item>
        </channel></rss>"""
        news = ap.parse_bing_rss(xml)
        self.assertEqual(len(news), 1)
        self.assertEqual(news[0]["title"], "Headline one")
        self.assertEqual(news[0]["publisher"], "Reuters")
        self.assertEqual(news[0]["url"], "https://example.com/a")
        self.assertIsNotNone(news[0]["published_ts"])

    def test_prompt_has_no_price(self):
        market = {"question": "Will X happen?", "title": "X", "description": "Resolves Yes if X.",
                  "resolution_source": "", "end_ts": 1_800_000_000}
        news = [{"title": "X happened", "publisher": "Reuters", "published_ts": 1_799_000_000, "snippet": "yes"}]
        msgs = ap.build_messages(market, news, 1_799_500_000)
        text = "\n".join(m["content"] for m in msgs)
        self.assertIn("Resolves Yes if X", text)
        self.assertIn("X happened", text)
        for leak in ("bestBid", "bestAsk", "yes_ask", "no_ask"):
            self.assertNotIn(leak, text)


class TestRunOnce(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = ap.connect(Path(self.tmp.name) / "ai_paper.sqlite")
        ap.init_db(self.conn)
        self.now = 1_800_000_000.0

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def _events(self):
        end = "2027-01-20T00:00:00Z"   # 1_800_881_600 -> через ~24 дня
        return [_event(7, "ev-7", end, _market("0x1", "Will A happen?", end))]

    def test_paper_bet_flow_and_resolve(self):
        http = FakeHttp(
            events=self._events(),
            quotes={
                "yt-0x1": {"BUY": 0.59, "SELL": 0.61},
                "nt-0x1": {"BUY": 0.39, "SELL": 0.41},
            },
            winners={"0x1": "Yes"},
            llm_replies=[
                json.dumps({"p_yes": 0.80, "confidence": "medium", "rationale": "base rate", "used_news": []}),
            ],
        )
        res = ap.run_once(self.conn, http, now=self.now, api_key="test-key", model="m", do_resolve=True)
        self.assertEqual(res["assessed"], 1)
        self.assertEqual(res["bets"], 1)
        self.assertEqual(res["llm_ok"], 1)
        bet = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["side"], "Yes")
        self.assertAlmostEqual(bet["entry_px"], 0.61)
        self.assertEqual(bet["status"], "open")

        # Вторая ставка по тому же рынку не открывается (condition_id уже в paper_bets)
        res2 = ap.run_once(self.conn, http, now=self.now + 3600, api_key="test-key", model="m", do_resolve=False)
        self.assertEqual(res2["bets"], 0)
        self.assertEqual(self.conn.execute("select count(*) from paper_bets").fetchone()[0], 1)

        # Резолв: победил Yes
        res3 = ap.run_once(self.conn, http, now=self.now + 7200, api_key="test-key", model="m", do_resolve=True)
        self.assertEqual(res3["resolved"], 1)
        bet = self.conn.execute("select * from paper_bets").fetchone()
        self.assertEqual(bet["status"], "closed")
        self.assertEqual(bet["outcome"], "Yes")
        self.assertGreater(bet["pnl"], 0.0)
        cash = self.conn.execute("select cash from paper_account where id = 1").fetchone()[0]
        self.assertGreater(cash, ap.START_CASH)

    def test_no_bet_without_llm_or_low_confidence(self):
        http = FakeHttp(
            events=self._events(),
            quotes={"yt-0x1": {"BUY": 0.59, "SELL": 0.61}, "nt-0x1": {"BUY": 0.39, "SELL": 0.41}},
            llm_replies=[ap.LLMError("нет ключа")],
        )
        res = ap.run_once(self.conn, http, now=self.now, api_key="", model="m")
        self.assertEqual(res["bets"], 0)
        self.assertEqual(res["llm_errors"], 1)
        self.assertEqual(self.conn.execute("select count(*) from paper_bets").fetchone()[0], 0)

        http2 = FakeHttp(
            events=self._events(),
            quotes={"yt-0x1": {"BUY": 0.59, "SELL": 0.61}, "nt-0x1": {"BUY": 0.39, "SELL": 0.41}},
            llm_replies=[json.dumps({"p_yes": 0.99, "confidence": "low", "rationale": "guess", "used_news": []})],
        )
        res2 = ap.run_once(self.conn, http2, now=self.now, api_key="k", model="m")
        self.assertEqual(res2["bets"], 0)
        row = self.conn.execute("select decision from assessments order by id desc limit 1").fetchone()
        self.assertEqual(row["decision"], "skip_low_confidence")

    def test_skip_low_edge_and_negrisk_filter(self):
        http = FakeHttp(
            events=self._events(),
            quotes={"yt-0x1": {"BUY": 0.69, "SELL": 0.70}, "nt-0x1": {"BUY": 0.29, "SELL": 0.31}},
            llm_replies=[json.dumps({"p_yes": 0.72, "confidence": "high", "rationale": "ok", "used_news": []})],
        )
        res = ap.run_once(self.conn, http, now=self.now, api_key="k", model="m")
        self.assertEqual(res["bets"], 0)
        # p 0.72 против ask 0.70 даёт меньше 5 центов после комиссии
        row = self.conn.execute("select decision, edge_yes, edge_no from assessments order by id desc limit 1").fetchone()
        self.assertEqual(row["decision"], "skip_low_edge")

        # negRisk рынок не оценивается
        end = "2027-01-20T00:00:00Z"
        ev = [_event(8, "ev-8", end, _market("0x2", "Will B happen?", end, neg=True))]
        http2 = FakeHttp(events=ev, quotes={"yt-0x2": {"BUY": 0.2, "SELL": 0.25}, "nt-0x2": {"BUY": 0.75, "SELL": 0.8}})
        res2 = ap.run_once(self.conn, http2, now=self.now, api_key="k", model="m")
        self.assertEqual(res2["eligible"], 0)
        self.assertEqual(res2["assessed"], 0)

    def test_llm_empty_length_response_retries_with_more_tokens(self):
        # Первый ответ обрезан по max_tokens (finish_reason=length, reasoning съел бюджет) -> повтор с большим лимитом.
        ev = self._events()
        http = FakeHttp(
            events=ev,
            quotes={"yt-0x1": {"BUY": 0.59, "SELL": 0.61}, "nt-0x1": {"BUY": 0.39, "SELL": 0.41}},
            llm_replies=[
                {"content": "", "finish_reason": "length"},
                json.dumps({"p_yes": 0.80, "confidence": "medium", "rationale": "ok", "used_news": []}),
            ],
        )
        msgs = [{"role": "user", "content": "q"}]
        out = ap.llm_assess(http, "k", "m", msgs, base="https://openrouter.ai/api/v1")
        self.assertEqual(out["p_yes"], 0.8)
        self.assertEqual([c["max_tokens"] for c in http.llm_calls], [ap.LLM_MAX_TOKENS, ap.LLM_MAX_TOKENS_RETRY])

    def test_llm_empty_without_length_fails_once(self):
        http = FakeHttp(llm_replies=[{"content": "", "finish_reason": "stop"}])
        with self.assertRaises(ap.LLMError):
            ap.llm_assess(http, "k", "m", [{"role": "user", "content": "q"}])
        self.assertEqual(len(http.llm_calls), 1)

    def test_decision_goes_to_large_edge_side(self):
        http = FakeHttp(
            events=self._events(),
            quotes={"yt-0x1": {"BUY": 0.39, "SELL": 0.41}, "nt-0x1": {"BUY": 0.59, "SELL": 0.61}},
            llm_replies=[json.dumps({"p_yes": 0.15, "confidence": "medium", "rationale": "No", "used_news": []})],
        )
        res = ap.run_once(self.conn, http, now=self.now, api_key="k", model="m")
        self.assertEqual(res["bets"], 1)
        bet = self.conn.execute("select side, entry_px from paper_bets").fetchone()
        self.assertEqual(bet["side"], "No")
        self.assertAlmostEqual(bet["entry_px"], 0.61)


class TestEvaluation(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = ap.connect(Path(self.tmp.name) / "ai_paper.sqlite")
        ap.init_db(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def test_events_are_unit_and_confirmation_needs_30(self):
        # 2 закрытые ставки из одного события считаются одним наблюдением
        with self.conn:
            self.conn.execute(
                "insert into paper_bets(condition_id, event_id, title, side, trigger, entry_px, p_ai_entry, stake, shares, pnl, opened_at, status, closed_at, outcome)"
                " values ('c1', 'ev1', 'T', 'Yes', 't', 0.5, 0.6, 1.0, 2.0, 1.0, '2026-01-01', 'closed', '2026-01-01', 'Yes')"
            )
            self.conn.execute(
                "insert into paper_bets(condition_id, event_id, title, side, trigger, entry_px, p_ai_entry, stake, shares, pnl, opened_at, status, closed_at, outcome)"
                " values ('c2', 'ev1', 'T', 'Yes', 't', 0.5, 0.6, 1.0, 2.0, 1.0, '2026-01-01', 'closed', '2026-01-02', 'Yes')"
            )
        ev = ap.evaluate(self.conn)
        self.assertEqual(ev["bets"]["total_bets"], 2)
        self.assertEqual(ev["bets"]["total_events"], 1)
        self.assertFalse(ev["bets"]["confirmed"])
        self.assertEqual(ev["bets"]["status"], "ЭКСПЕРИМЕНТАЛЬНАЯ")

    def test_confirmation_and_calibration(self):
        with self.conn:
            for i in range(90):
                event_id = f"ev{i}"
                win = True
                self.conn.execute(
                    "insert into markets(condition_id, event_id, event_slug, slug, title, question, yes_token, no_token, outcome, first_seen_ts, last_seen_ts)"
                    " values (?, ?, ?, ?, 'T', 'Q', 'y', 'n', ?, 1, 1)",
                    (f"c{i}", event_id, event_id, event_id, "Yes" if win else "No"),
                )
                self.conn.execute(
                    "insert into snapshots(condition_id, ts, yes_bid, yes_ask, no_bid, no_ask, mid_yes, spread, hours_left, liquidity, created_at)"
                    " values (?, ?, 0.48, 0.52, 0.48, 0.52, 0.5, 0.04, 10, 5000, '2026-01-01')",
                    (f"c{i}", 1000 + i),
                )
                self.conn.execute(
                    "insert into assessments(condition_id, ts, stage, model, p_yes, confidence, decision, created_at)"
                    " values (?, ?, 'blind', 'm', ?, 'medium', 'bet_yes', '2026-01-01')",
                    (f"c{i}", 1000 + i, 0.75 if win else 0.25),
                )
                pnl = 1.0 if win else -1.0
                self.conn.execute(
                    "insert into paper_bets(condition_id, event_id, title, side, trigger, entry_px, p_ai_entry, stake, shares, pnl, opened_at, status, closed_at, outcome)"
                    " values (?, ?, 'T', 'Yes', 't', 0.5, 0.7, 1.0, 2.0, ?, '2026-01-01', 'closed', ?, ?)",
                    (f"c{i}", event_id, pnl, f"2026-01-{1 + i // 2:02d}", "Yes" if win else "No"),
                )
        ev = ap.evaluate(self.conn)
        self.assertEqual(ev["bets"]["total_events"], 90)
        # тестовая треть = 30 событий; все выигрышные — подтверждение
        self.assertTrue(ev["bets"]["confirmed"])
        self.assertEqual(ev["bets"]["test"]["n"], 30)
        self.assertGreater(ev["calibration"]["n"], 0)
        # ИИ (0.75/0.25) точнее рынка 0.5
        self.assertLess(ev["calibration"]["brier_ai"], ev["calibration"]["brier_market"])


if __name__ == "__main__":
    unittest.main()
