"""Только синтетические стаканы и временные SQLite. Не требуют доступа к CLOB."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import patch

from app import maker_replay as replay
from app import momoney_feeds as feeds


def test_depth_is_not_carried_to_another_level():
    feed = feeds.ClobMarketFeed()
    with patch.object(feeds, "RECORD_MAKER_DEPTH", True):
        book = {"event_type": "book", "asset_id": "up",
                "bids": [["0.45", "20"], ["0.47", "12"]], "asks": [{"price": ".48", "size": "6"}]}
        feed._apply(feeds.parse_clob(json.dumps(book)), 10.)
        q = feed.quote("up", 10.)
        assert (q["bid_size"], q["ask_size"], q["quote_at"]) == (12, 6, 10.)
        change = {"asset_id": "up", "side": "SELL", "price": ".49", "size": "8",
                  "best_ask": ".49", "best_bid": ".46"}
        feed._apply(feeds.parse_clob(json.dumps({"event_type": "price_change", "price_changes": [change]})), 11.)
        q = feed.quote("up", 11.)
        assert q["ask_size"] == 8 and q["bid_size"] is None
        feed._apply(feeds.parse_clob('{"event_type":"last_trade_price","asset_id":"up","price":".50"}'), 12.)
        assert feed.quote("up", 12.)["quote_at"] == 11.


def test_risk_requires_prior_windows_and_positive_floor():
    risk = replay.Risk()
    for _ in range(29):
        risk.observe(.10)
    assert not risk.allows()
    risk.observe(.10)
    assert risk.allows()
    risk.observe(-3.1)
    assert not risk.allows()


def _sample(conn, n, *, depth=20):
    conn.executescript(feeds.tick_sql())
    conn.execute("create table ws_windows(frame text, start_ts integer, price_to_beat real, outcome text)")
    for i in range(n):
        st = 86400 * (1 + i)
        for offset, fr in enumerate(replay.FRAMES):
            conn.execute("insert into ws_windows values (?,?,100,'up')", (fr, st))
            # Развести рынки во времени, чтобы не задеть лимит одновременных ног.
            for sec in range(12):
                ts = st + offset * 40 + sec + 20
                if sec < 7:
                    prices = (.49, .51, .49, .51)
                elif sec < 10:
                    prices = (.43, .44, .55, .57)
                else:
                    prices = (.55, .57, .43, .44)
                q = dict(zip(("up_bid", "up_ask", "down_bid", "down_ask"), prices))
                q.update({k + "_size": depth for k in list(q)})
                q.update(up_at=ts, down_at=ts)
                feeds.insert_maker_depth(conn, fr, st, ts, q, 100., 100.)
            for ts in (st + 900, st + 3420):
                q.update(up_at=ts, down_at=ts)
                feeds.insert_maker_depth(conn, fr, st, ts, q, 100., 100.)


def test_partial_hours_excluded_for_all_frames_before_split():
    with closing(sqlite3.connect(":memory:")) as c:
        _sample(c, 7)
        # Старт в середине часа на одном рынке, обрыв в конце на другом.
        c.execute("delete from ws_maker_depth where start_ts=86400 and frame='1h' and ts<start_ts+854")
        c.execute("delete from ws_maker_depth where start_ts=2*86400 and frame='sol-1h' and ts>=start_ts+3420")
        # Последняя строка есть, но слишком старая котировка для прогона.
        c.execute("update ws_maker_depth set up_at=ts-10 where start_ts=3*86400 and frame='xrp-1h' and ts>=start_ts+3420")
        # Страйк в первые минуты может ещё не быть известен.
        c.execute("update ws_maker_depth set strike=null where start_ts=4*86400 and ts<=start_ts+180")
        end = 7 * 86400 + 3599
        assert [st for st, _ in replay._hours(c, end)] == [4*86400, 5*86400, 6*86400]
        for name in ("pfair", "momoney"):
            result = replay.compare(c, name, end=end)
            assert result["hours"] == 3
            assert result["cut"] == 6 * 86400


def test_no_invented_depth_or_future_strike():
    with closing(sqlite3.connect(":memory:")) as c:
        assert replay.compare(c, "pfair") is None
        _sample(c, 6, depth=1.)
        result = replay.compare(c, "momoney")
        assert result["runs"][0]["equity"] == [35., 35.]
        c.execute("update ws_maker_depth set up_ask_size=10,down_ask_size=10,strike=null")
        assert replay.compare(c, "pfair") is None


def test_train_only_history_separate_market_method_and_bank():
    with closing(sqlite3.connect(":memory:")) as c:
        _sample(c, 54)
        # У SOL нет достаточного объёма для лимитки. Обучение BTC сюда не переносится.
        c.execute("update ws_maker_depth set up_ask_size=1,down_ask_size=1 where frame='sol-1h'")
        for name in ("pfair", "momoney"):
            r = replay.compare(c, name)
            assert r["cut"] == 37 * 86400
            for run in r["runs"].values():
                case = run["results"]["1h", "maker"]
                assert not replay.meets_threshold(r, ("1h", "maker"))
                assert case["prior"].n == 36
                assert case["filter"]["train"]["n"] == 6
                assert case["filter"]["test"]["n"] == 18
                assert case["base"]["test"]["pnl"] > 0
                assert run["results"]["1h", "snipe"]["prior"].n == 0
                assert run["results"]["sol-1h", "maker"]["prior"].n == 0
                for i, mode in enumerate(("base", "filter")):
                    total = sum(x[mode][part]["pnl"] for x in run["results"].values()
                                for part in ("train", "test"))
                    assert abs(35 + total - run["equity"][i]) < 1e-7
