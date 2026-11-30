"""Live Market Data Engine unit tests (offline, no network)."""
import asyncio
import json
from contextlib import asynccontextmanager
from decimal import Decimal
from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp import WSMsgType

from polymarket_mcp import market_data
from polymarket_mcp.market_data import FeedState, LiveMarketDataEngine, SpotPoint


def test_parse_binance_trade():
    raw = '{"e":"trade","s":"BTCUSDT","T":1794049800341,"p":"76008.14000000","q":"0.1","U":123,"u":124}'
    pt = LiveMarketDataEngine.parse_binance_trade(raw)
    assert pt is not None
    assert pt.source == "binance"
    assert pt.price == Decimal("76008.14")
    assert pt.timestamp_ms == 1794049800341
    assert pt.sequence == 124


def test_binance_trade_uses_trade_id_for_ordering():
    raw = '{"e":"trade","s":"BTCUSDT","T":1794049800341,"p":"76008.14","t":125}'
    pt = LiveMarketDataEngine.parse_binance_trade(raw)
    assert pt is not None
    assert pt.sequence == 125


def test_parse_coinbase_ticker():
    raw = '{"type":"ticker","sequence":138962385025,"product_id":"BTC-USD","price":"75925.13","time":"2026-11-07T11:08:48.962783Z","trade_id":1116755995}'
    pt = LiveMarketDataEngine.parse_coinbase_ticker(raw)
    assert pt is not None
    assert pt.source == "coinbase"
    assert pt.price == Decimal("75925.13")
    assert pt.sequence == 138962385025
    assert pt.timestamp_ms > 0


def test_parse_rejects_garbage():
    assert LiveMarketDataEngine.parse_binance_trade('{"e":"depthUpdate"}') is None
    assert LiveMarketDataEngine.parse_binance_trade('not json') is None
    assert LiveMarketDataEngine.parse_coinbase_ticker('{"type":"subscriptions"}') is None


@pytest.mark.parametrize(("parser", "raw"), [
    (LiveMarketDataEngine.parse_binance_trade, "[]"),
    (LiveMarketDataEngine.parse_binance_trade, '{"e":"trade","s":"BTCUSDT","T":null,"p":"100"}'),
    (LiveMarketDataEngine.parse_coinbase_ticker, "[]"),
    (LiveMarketDataEngine.parse_coinbase_ticker, '{"type":"ticker","timestamp":1e999,"price":"100"}'),
])
def test_parse_rejects_invalid_shapes_and_timestamps(parser, raw):
    assert parser(raw) is None


def _now_ms() -> int:
    import time

    return int(time.time() * 1000)


def test_ingest_marks_age_and_gap_and_outlier():
    now = _now_ms()
    feed = FeedState("binance", "BTC/USDT")
    p1 = feed.ingest(SpotPoint("binance", "BTC/USDT", Decimal(100), now))
    assert p1.age_ms >= 0 and p1.is_stale is False
    # gap: second point 5000ms later (event time jumps forward)
    p2 = feed.ingest(SpotPoint("binance", "BTC/USDT", Decimal(100), now + 5000))
    assert p2.is_gap is True
    # outlier: +2% move
    feed2 = FeedState("binance", "BTC/USDT")
    feed2.ingest(SpotPoint("binance", "BTC/USDT", Decimal(100), now))
    p3 = feed2.ingest(SpotPoint("binance", "BTC/USDT", Decimal(102), now + 1))
    assert p3.is_outlier is True
    # non-positive price
    p4 = feed2.ingest(SpotPoint("binance", "BTC/USDT", Decimal(0), now + 2))
    assert p4.is_outlier is True


def test_seq_regression_counts_as_gap(monkeypatch):
    monkeypatch.setattr(market_data, "_now_ms", lambda: 1001)
    feed = FeedState("coinbase", "BTC/USD")
    feed.ingest(SpotPoint("coinbase", "BTC/USD", Decimal(100), 1000, sequence=10))
    p = feed.ingest(SpotPoint("coinbase", "BTC/USD", Decimal(100), 1001, sequence=9))
    assert p.is_gap is True


def test_snapshot_structure():
    feed = FeedState("binance", "BTC/USDT")
    feed.ingest(SpotPoint("binance", "BTC/USDT", Decimal(100), 1000))
    snap = feed.snapshot()
    assert snap["connected"] is True
    assert snap["last_price"] == "100"


@pytest.fixture
def ingest_ticks(monkeypatch):
    now = 20_000
    elapsed = 0
    feed = FeedState("coinbase", "BTC/USD")
    monkeypatch.setattr(market_data, "_now_ms", lambda: now)
    monkeypatch.setattr(market_data, "time", SimpleNamespace(monotonic_ns=lambda: elapsed * 1_000_000))

    def tick(price, sequence, *, advance=1, age=0, wall_adjust=0):
        nonlocal now, elapsed
        now += advance + wall_adjust
        elapsed += advance
        return feed.ingest(SpotPoint(feed.source, feed.symbol, Decimal(price), now - age, sequence=sequence))

    return feed, tick


def test_three_consistent_outliers_reanchor(ingest_ticks):
    feed, tick = ingest_ticks
    assert not tick("100", 1).is_outlier
    assert tick("110", 2).is_outlier
    assert tick("110.5", 3).is_outlier
    assert feed.last_price == Decimal(100)
    assert not tick("109.5", 4).is_outlier
    assert feed.last_price == Decimal("109.5")
    assert not tick("110", 5).is_outlier


def test_outliers_must_cluster_and_an_inlier_clears_the_run(ingest_ticks):
    feed, tick = ingest_ticks
    tick("100", 1)
    assert tick("110", 2).is_outlier
    assert tick("111", 3).is_outlier
    assert tick("112", 4).is_outlier  # close to 111, but not to 110
    assert tick("112", 5).is_outlier
    assert not tick("100", 6).is_outlier
    assert tick("112", 7).is_outlier
    assert tick("112", 8).is_outlier
    assert feed.last_price == Decimal(100)
    assert not tick("112", 9).is_outlier


def test_outlier_reanchors_after_five_seconds_without_trusted_price(ingest_ticks):
    feed, tick = ingest_ticks
    tick("100", 1)
    assert tick("110", 2, advance=4_999).is_outlier
    assert feed.last_price == Decimal(100)
    assert not tick("90", 3).is_outlier  # independent of cluster consistency
    assert feed.last_price == Decimal(90)


def test_wall_clock_jump_does_not_expire_the_anchor(ingest_ticks):
    feed, tick = ingest_ticks
    tick("100", 1)
    assert tick("110", 2, wall_adjust=9_000).is_outlier
    assert feed.last_price == Decimal(100)
    assert not tick("110", 3, advance=4_999).is_outlier


@pytest.mark.parametrize(("price", "sequence", "age", "advance", "flag"), [
    ("100.8", 50, 5_001, 1, "is_stale"),
    ("NaN", 50, 0, 1, "is_outlier"),
    ("Infinity", 50, 0, 1, "is_outlier"),
    ("0", 50, 0, 1, "is_outlier"),
    ("100.8", 1, 0, 1, "is_gap"),
    ("100.8", 2, 0, 1, "is_gap"),
    ("100.8", 50, 2, 1, "is_gap"),
    ("100.8", 50, -5_001, 1, "note"),
    ("0", 50, 0, 5_000, "is_outlier"),
])
def test_rejected_points_preserve_anchor_and_ordering_watermarks(ingest_ticks, price, sequence, age, advance, flag):
    feed, tick = ingest_ticks
    tick("100", 1)
    candidate = tick("110", 2)
    rejected = tick(price, sequence, age=age, advance=advance)
    assert getattr(rejected, flag)
    assert feed.last_price == Decimal(100)
    assert feed.last_event_ms == candidate.timestamp_ms
    assert feed.last_sequence == 2
    later = tick("100", 3)
    assert later.is_gap == (advance > 2_000)
    assert feed.last_sequence == 3


def test_ineligible_ticks_neither_advance_nor_clear_the_cluster(ingest_ticks):
    _, tick = ingest_ticks
    tick("100", 1)
    assert tick("110", 2).is_outlier
    tick("110", 50, age=5_001)  # stale candidate does not count
    assert tick("110", 3).is_outlier
    tick("100", 1)  # regressed inlier does not clear the cluster
    assert not tick("110", 4).is_outlier


@pytest.mark.parametrize("source", ["binance", "coinbase"])
def test_socket_eof_backs_off_and_clears_pending_outliers(monkeypatch, source):
    engine = LiveMarketDataEngine("BTCUSDT", "BTC-USD")
    feed = getattr(engine, source)
    now = 20_000
    pauses = []
    monkeypatch.setattr(market_data, "_now_ms", lambda: now)

    def websocket_rows(rows):
        for sequence, price in rows:
            if source == "binance":
                raw = {"e": "trade", "s": "BTCUSDT", "p": price, "T": now + sequence, "u": sequence}
            else:
                raw = {"type": "ticker", "product_id": "BTC-USD", "price": price,
                       "timestamp": now + sequence, "sequence": sequence}
            yield SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(raw))

    connections = iter([[(1, "100"), (2, "110"), (3, "110")], [(4, "110")]])

    class Socket:
        def __init__(self, rows):
            self.rows = rows

        async def send_str(self, _payload):
            pass

        async def __aiter__(self):
            for msg in websocket_rows(self.rows):
                yield msg

    @asynccontextmanager
    async def connect(*_args, **_kwargs):
        try:
            rows = next(connections)
        except StopIteration:
            pytest.fail("WebSocket loop reconnected without waiting for backoff")
        yield Socket(rows)

    @asynccontextmanager
    async def session():
        yield SimpleNamespace(ws_connect=connect)

    async def sleep(delay):
        pauses.append(delay)
        if len(pauses) == 2:
            engine._running = False

    monkeypatch.setattr(aiohttp, "ClientSession", session)
    monkeypatch.setattr(market_data, "asyncio", SimpleNamespace(CancelledError=asyncio.CancelledError, sleep=sleep))
    monkeypatch.setattr(engine, "_backoff", lambda _attempt: 1.25)
    engine._running = True
    asyncio.run(getattr(engine, f"_loop_{source}")())
    assert pauses == [1.25, 1.25]
    assert feed.reconnections == 2
    assert feed.last_price == Decimal(100)
    assert feed.points[-1].is_outlier
    assert source not in engine._ws


@pytest.mark.parametrize("source", ["binance", "coinbase"])
def test_backoff_counts_failed_handshakes_and_resets_on_accepted_trade(monkeypatch, source):
    engine = LiveMarketDataEngine("BTCUSDT", "BTC-USD")
    now = 20_000
    attempts = []
    monkeypatch.setattr(market_data, "_now_ms", lambda: now)

    def trade(price, timestamp, seq):
        if source == "binance":
            payload = {"e": "trade", "s": "BTCUSDT", "p": price, "T": timestamp, "u": seq}
        else:
            payload = {"type": "ticker", "product_id": "BTC-USD", "price": price,
                       "timestamp": timestamp, "sequence": seq}
        return SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(payload))

    connections = iter([
        None, None, [trade("100", 1, 1)], [trade("100", now, 2)],
        [trade("100", now, 2)], None,
    ])

    class Socket:
        def __init__(self, messages):
            self.messages = messages

        async def send_str(self, _payload):
            pass

        async def __aiter__(self):
            for message in self.messages:
                yield message

    @asynccontextmanager
    async def connect(*_args, **_kwargs):
        messages = next(connections)
        if messages is None:
            raise OSError("test connect failure")
        yield Socket(messages)

    @asynccontextmanager
    async def session():
        yield SimpleNamespace(ws_connect=connect)

    async def sleep(attempt):
        attempts.append(attempt)
        if len(attempts) == 6:
            engine._running = False

    monkeypatch.setattr(aiohttp, "ClientSession", session)
    monkeypatch.setattr(market_data, "asyncio", SimpleNamespace(CancelledError=asyncio.CancelledError, sleep=sleep))
    monkeypatch.setattr(engine, "_backoff", lambda attempt: attempt)
    engine._running = True
    asyncio.run(getattr(engine, f"_loop_{source}")())
    assert attempts == [1, 2, 3, 1, 2, 3]
    assert getattr(engine, source).reconnections == 3


def test_reconnect_backoff_stays_capped_after_many_reconnects():
    assert 0 <= LiveMarketDataEngine._backoff(1_024) <= 30