import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from app import maker_capture as capture


def test_capture_isolation_and_single_writer(tmp_path):
    path = tmp_path / "momoney.sqlite"
    with closing(sqlite3.connect(path)) as db, closing(sqlite3.connect(path)) as other:
        capture.claim(db, 100)
        with pytest.raises(SystemExit):
            capture.claim(other, 101)
        tables = {r[0] for r in db.execute("select name from sqlite_master where type='table'")}
        assert {"capture_control", "ws_maker_depth", "ws_windows", "ws_ticks"} <= tables
        assert tables.isdisjoint({"config", "positions", "live_orders", "clob_fills"})
        capture.claim(other, 101 + capture.LEASE)


def test_final_outcome_is_immutable_and_does_not_backfill_strike():
    with closing(sqlite3.connect(":memory:")) as db:
        capture.claim(db, 100)
        active = dict(start_ts=0, outcome="pending", price_to_beat=100)
        capture.save_window(db, "1h", active)
        capture.feeds.insert_maker_depth(db, "1h", 0, 100, {}, 101, None)
        capture.save_window(db, "1h", dict(start_ts=0, outcome="up", final_price=101))
        capture.save_window(db, "1h", dict(active, outcome="down"))
        assert db.execute("select price_to_beat,final_price,outcome from ws_windows").fetchone() == (100, 101, "up")
        assert db.execute("select strike from ws_maker_depth").fetchone()[0] is None


def test_only_fresh_in_window_quotes_are_recorded():
    event = dict(start_ts=3600, up_token="a", down_token="b")
    book = dict(bid=.48, ask=.52, quote_at=3601., ask_size=10.)
    feed = SimpleNamespace(is_fresh=lambda coin, max_age: coin == "sol", mid_for=lambda coin: 100)
    hub = SimpleNamespace(clob=SimpleNamespace(connected=True, quote=lambda token, now: book),
                          kraken=feed, bitstamp=feed, binance=feed)
    q, spot = capture.snapshot(hub, "sol-1h", event, 3602.)
    assert q["up_bid_size"] is None and q["down_ask_size"] == 10 and spot == 100
    assert capture.snapshot(hub, "sol-1h", event, 3600.) is None
    assert capture.snapshot(hub, "sol-1h", event, 3605.) is None
    assert capture.snapshot(hub, "1h", event, 3602.) is None
    book["quote_at"] = 7200.
    assert capture.snapshot(hub, "sol-1h", event, 7200.) is None
