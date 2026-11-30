"""PTB feed unit tests (offline, no network/credentials needed)."""
import asyncio
import json
import os
import tempfile
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from polymarket_mcp.config import Settings
from polymarket_mcp.ptb import (
    PtbFeed,
    PtbPoint,
    PtbRecord,
    PtbStore,
    boundaries,
    canonical_ptb_point,
    current_window_start,
    parse_twap_payload,
    settlement_outcome,
    window_slug,
)


@pytest.fixture(autouse=True)
def _isolate_ptb_file_and_config(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("POLY_PTB_FILE", str(tmp_path / "ptb.jsonl"))
    monkeypatch.delenv("POLY_PTB_MAX_OFFSET_S", raising=False)


def test_window_math():
    assert current_window_start(1794029100) == 1794029100
    assert current_window_start(1794029100 + 299) == 1794029100
    assert current_window_start(1794029100 + 300) == 1794029400
    assert window_slug(1794029100) == "btc-updown-5m-1794029100"
    cur, nxt, c, n = boundaries(1794029100 + 7)
    assert (c, n) == (1794029100, 1794029400)
    assert cur == "btc-updown-5m-1794029100" and nxt == "btc-updown-5m-1794029400"


def test_parse_twap_payload_variations():
    p1 = parse_twap_payload({"timestamp": "2026-11-07T08:35:00.000Z", "full_accuracy_value": "75891.4170031904", "data": [], "batch": []})
    assert p1 == [{"value": "75891.4170031904", "timestamp": "2026-11-07T08:35:00.000Z"}]
    p2 = parse_twap_payload({"data": [{"value": "75900", "timestamp": "2026-11-07T08:35:01Z"}]})
    assert p2[0]["value"] == "75900"


def test_canonical_ptb_point_requires_whole_second_at_boundary():
    t0 = datetime(2026, 11, 7, 5, 25, tzinfo=UTC)
    late = PtbPoint(Decimal(101), t0.replace(second=1), "1794029101000")
    fractional = PtbPoint(Decimal(102), t0.replace(microsecond=1000), "1794029100001")
    exact = PtbPoint(Decimal(100), t0, "1794029100000")
    assert canonical_ptb_point([late, fractional], 1794029100) is None
    assert canonical_ptb_point([late, fractional, exact], 1794029100) is exact
    assert canonical_ptb_point([], 1794029100) is None


def test_opening_offset_valid_uses_configured_tolerance(monkeypatch):
    from polymarket_mcp import ptb

    late = datetime(2026, 11, 7, 5, 25, 1, tzinfo=UTC)
    assert not ptb.opening_offset_valid(late, 1794029100)
    monkeypatch.setenv("POLY_PTB_MAX_OFFSET_S", "1")
    assert ptb.opening_offset_valid(late, 1794029100)
    assert not ptb.opening_offset_valid(late.replace(microsecond=1), 1794029100)
    monkeypatch.setenv("POLY_PTB_MAX_OFFSET_S", "31")
    assert not ptb.opening_offset_valid(late.replace(second=0), 1794029100)


def test_store_roundtrip_and_jsonl(tmp_path):
    path = str(tmp_path / "ptb.jsonl")
    store = PtbStore(path)
    rec = PtbRecord(
        t_start=1794029100, slug="btc-updown-5m-1794029100", ptb=Decimal("75891.4170031904"),
        point_timestamp=datetime(2026, 11, 7, 5, 25, tzinfo=UTC),
        source="polybolt:price.crypto.twap", received_at=1794029101.0,
        reconstructed_from_snapshot=True, status="captured",
        close_ptb=Decimal("75900.5"), close_ts="2026-11-07T05:30:00+00:00",
    )
    store.put(rec)
    assert os.stat(path).st_mode & 0o777 == 0o600
    store2 = PtbStore(path)
    store2.load()
    loaded = store2.get(1794029100)
    assert loaded.ptb == Decimal("75891.4170031904")
    assert loaded.reconstructed_from_snapshot is True
    assert loaded.close_ptb == Decimal("75900.5")
    assert loaded.close_ts == "2026-11-07T05:30:00+00:00"


def test_handle_text_snapshot_vs_update():
    """Snapshot points within 30s of window are reconstructed; far ones are not.

    The snapshot here has its payload timestamp exactly at the window start
    (payload.timestamp is a single int-ms, not per-point), which is the
    offset-0 case. A snapshot point 312s after window start must be ignored.
    """
    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))

    feed.store = PtbStore(os.path.join(tempfile.mkdtemp(), "ptb.jsonl"))

    async def go():
        raw = json.dumps({
            "v": 1, "channel": "price.crypto.twap", "seq": 1, "ts": 1794029100000,
            "snapshot": True,
            # payload.timestamp is int-ms; data[].timestamp is also int-ms (both
            # need epoch-ms parsing — see parse_rfc3339 fix for int-ms).
            "payload": {"timestamp": 1794029100000, "full_accuracy_value": "75891.4170031904",
                        "data": [{"value": "75891.4170031904", "timestamp": 1794029100000}],
                        "batch": []},
        })
        await feed._handle_text(raw)

    asyncio.new_event_loop().run_until_complete(go())
    got = feed.store.get(1794029100)
    assert got is not None and got.ptb == Decimal("75891.4170031904")
    assert got.reconstructed_from_snapshot is True
    assert got.point_timestamp.isoformat() == "2026-11-07T05:25:00+00:00"


def _twap_msg(ts_ms, value, *, snapshot=False):
    return json.dumps({
        "v": 1, "channel": "price.crypto.twap", "seq": 1, "ts": ts_ms,
        "snapshot": snapshot,
        "payload": {"timestamp": ts_ms, "full_accuracy_value": str(value),
                    "data": [{"value": str(value), "timestamp": ts_ms}], "batch": []},
    })


@pytest.mark.parametrize("snapshot", [False, True])
@pytest.mark.parametrize("max_offset, offset_ms, accepted", [
    (None, 0, True), (None, 1, False), (None, 1000, False),
    ("2", 2000, True), ("2", 1500, False), ("2", 3000, False),
    ("30", 30000, True), ("30", 31000, False),
    ("31", 0, False), ("-1", 0, False), ("", 0, False), ("2.0", 0, False),
])
def test_opening_offset_policy(monkeypatch, snapshot, max_offset, offset_ms, accepted):
    if max_offset is not None:
        monkeypatch.setenv("POLY_PTB_MAX_OFFSET_S", max_offset)
    feed = PtbFeed(Settings())
    start = 1794029100

    asyncio.run(feed._handle_text(_twap_msg(start * 1000 + offset_ms, "61000", snapshot=snapshot)))

    assert (feed.captured(start) is not None) is accepted
    assert feed.opening_valid(start) is accepted


def test_processes_all_message_points_in_timestamp_order(monkeypatch):
    monkeypatch.setenv("POLY_PTB_MAX_OFFSET_S", "30")
    feed = PtbFeed(Settings())
    start = 1794029100
    raw = json.dumps({
        "channel": "price.crypto.twap", "snapshot": True,
        "payload": {
            "full_accuracy_value": "61002", "timestamp": (start + 302) * 1000,
            "data": [{"value": "61001", "timestamp": (start + 1) * 1000}],
            "batch": [{"timestamp": (start + 300) * 1000, "points": [
                {"value": "61200", "timestamp": (start + 300) * 1000},
                {"value": "61000", "timestamp": start * 1000},
            ]}],
        },
    })

    asyncio.run(feed._handle_text(raw))

    first = feed.captured(start)
    assert first.ptb == Decimal(61000)
    assert first.close_ptb == Decimal(61200)
    assert feed.captured(start + 300).ptb == Decimal(61200)
    assert [p["value"] for p in feed.last_points()] == ["61000", "61001", "61200", "61002"]


@pytest.mark.parametrize("opening, close, valid_open, valid_close", [
    ("1794029100000", "1794029399000", True, False),
    ("1794029100000", "1794029400001", True, False),
    ("1794029100000", "bad timestamp", True, False),
    ("1794029101000", "1794029399000", False, False),
    ("1794029100001", "1794029399000", False, False),
    ("2026-11-07T05:25:00.0000001Z", "2026-11-07T05:30:00.0000001Z", False, False),
    ("1794029100000", "1794029400000", True, True),
])
def test_load_revalidates_legacy_open_and_close(opening, close, valid_open, valid_close):
    start = 1794029100
    with open(os.environ["POLY_PTB_FILE"], "w", encoding="utf-8") as f:
        f.write(json.dumps({
            "t_start": start, "slug": window_slug(start), "status": "captured",
            "point_timestamp": opening, "ptb": "61000", "close_ts": close, "close_ptb": "62000",
        }) + "\n")

    feed = PtbFeed(Settings())

    rec = feed.captured(start)
    assert rec is not None
    assert rec.status == ("captured" if valid_open else "UNAVAILABLE")
    assert rec.ptb == (Decimal(61000) if valid_open else None)
    assert feed.opening_valid(start) is valid_open
    assert rec.close_ptb == (Decimal(62000) if valid_close else None)
    assert rec.close_ts == (close if valid_close else None)
    assert settlement_outcome(rec) == ("Up" if valid_open and valid_close else None)
    if not valid_open:
        asyncio.run(feed._handle_text(_twap_msg(start * 1000, "61500")))
        assert feed.opening_valid(start)
        assert feed.captured(start).ptb == Decimal(61500)


@pytest.mark.parametrize("relative", [False, True])
def test_custom_persistence_path_keeps_existing_parent_permissions(tmp_path, monkeypatch, relative):
    parent = tmp_path / "shared"
    parent.mkdir()
    parent.chmod(0o750)
    path = parent / "configured.jsonl"
    if relative:
        monkeypatch.chdir(parent)
    monkeypatch.setenv("POLY_PTB_FILE", path.name if relative else str(path))
    start = 1794029100
    feed = PtbFeed(Settings())

    asyncio.run(feed._handle_text(_twap_msg(start * 1000, "61000")))

    assert parent.stat().st_mode & 0o777 == 0o750
    assert path.stat().st_mode & 0o777 == 0o600
    assert PtbFeed(Settings()).opening_valid(start)


def test_twap_freshness_uses_data_timestamp_not_controls_or_replays(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from polymarket_mcp import ptb

    start = 1794029100
    monkeypatch.setattr(ptb, "time", SimpleNamespace(time=lambda: start + 5))
    feed = PtbFeed(Settings())
    feed.store = PtbStore(str(tmp_path / "ptb.jsonl"))

    async def check():
        await feed._handle_text(json.dumps({"op": "pong"}))
        assert feed.last_twap_at == 0
        await feed._handle_text(_twap_msg((start + 1) * 1000, "61000"))
        assert feed.last_twap_at == start + 1
        await feed._handle_text(_twap_msg(start * 1000, "61000", snapshot=True))
        await feed._handle_text(_twap_msg((start + 4) * 1000, "NaN"))
        await feed._handle_text(_twap_msg((start + 10) * 1000, "61000"))
        assert feed.last_twap_at == start + 1

    asyncio.run(check())


def test_no_close_until_exact_boundary_and_no_overwrite(tmp_path):
    feed = PtbFeed(Settings())
    feed.store = PtbStore(str(tmp_path / "ptb-close-gap.jsonl"))
    t0 = 1794029100

    async def go():
        await feed._handle_text(_twap_msg(t0 * 1000, "61000"))
        await feed._handle_text(_twap_msg((t0 + 295) * 1000, "61100"))
        await feed._handle_text(_twap_msg((t0 + 300) * 1000 - 1, "61200"))
        await feed._handle_text(_twap_msg((t0 + 300) * 1000 + 1, "61300"))
        rec = feed.store.get(t0)
        assert rec.close_ptb is None
        assert settlement_outcome(rec) is None
        await feed._handle_text(_twap_msg((t0 + 300) * 1000, "60990"))
        await feed._handle_text(_twap_msg((t0 + 300) * 1000, "62000", snapshot=True))

    asyncio.run(go())
    first = feed.store.get(t0)
    second = feed.store.get(t0 + 300)
    assert first.ptb == Decimal(61000)
    assert first.close_ptb == Decimal(60990)
    assert first.close_ts == "2026-11-07T05:30:00+00:00"
    assert settlement_outcome(first) == "Down"
    assert second.ptb == Decimal(60990)
    assert second.close_ptb is None
    assert settlement_outcome(second) is None


def test_get_ptb_tool_exposes_close_and_outcome():
    from types import SimpleNamespace
    from unittest.mock import patch

    from polymarket_mcp.server import get_ptb

    rec = PtbRecord(
        t_start=1794029100, slug=window_slug(1794029100), ptb=Decimal(61420),
        point_timestamp=datetime(2026, 11, 7, 5, 25, tzinfo=UTC),
        source="test", received_at=1794029101.0,
        reconstructed_from_snapshot=False, status="captured",
        close_ptb=Decimal(61512), close_ts="2026-11-07T05:30:00+00:00",
    )
    feed = SimpleNamespace(store=SimpleNamespace(get=lambda t: rec))
    with patch("polymarket_mcp.ptb.get_feed", lambda: feed):
        out = asyncio.new_event_loop().run_until_complete(get_ptb(1794029100))
    assert out["ptb"] == "61420"
    assert out["close"] == "61512"
    assert out["outcome"] == "Up"


def test_snapshot_far_point_is_unavailable():
    """A snapshot point 312s after window start must NOT be captured."""
    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))

    feed.store = PtbStore(os.path.join(tempfile.mkdtemp(), "ptb2.jsonl"))

    async def go():
        far_ts_ms = (1794051692) * 1000  # 312s after window 1794051600
        raw = json.dumps({
            "v": 1, "channel": "price.crypto.twap", "seq": 1, "ts": far_ts_ms,
            "snapshot": True,
            "payload": {"timestamp": far_ts_ms, "full_accuracy_value": "75919.0",
                        "data": [{"value": "75919.0", "timestamp": far_ts_ms}], "batch": []},
        })
        await feed._handle_text(raw)

    asyncio.new_event_loop().run_until_complete(go())
    assert feed.store.get(1794051600) is None


def test_live_update_captures_exact_boundary():
    """Live (non-snapshot) point exactly at t_start is captured."""
    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))

    feed.store = PtbStore(os.path.join(tempfile.mkdtemp(), "ptb3.jsonl"))

    async def go():
        raw = json.dumps({
            "v": 1, "channel": "price.crypto.twap", "seq": 2, "ts": 1794051600000,
            "payload": {"timestamp": 1794051600000, "full_accuracy_value": "76042.67207536352",
                        "data": [], "batch": []},
        })
        await feed._handle_text(raw)

    asyncio.new_event_loop().run_until_complete(go())
    got = feed.store.get(1794051600)
    assert got is not None and got.ptb == Decimal("76042.67207536352")
    assert got.reconstructed_from_snapshot is False


def test_abnormal_backoff_stays_capped_after_many_empty_connections(monkeypatch):
    from polymarket_mcp import ptb

    monkeypatch.setattr(ptb.random, "uniform", lambda low, high: high)
    assert ptb.next_backoff(ConnectionError(), 0) == 1
    assert ptb.next_backoff(ConnectionError(), 4) == 16
    assert ptb.next_backoff(ConnectionError(), 2000) == 30


@pytest.mark.parametrize("terminal_code", [4001, 4008])
def test_eof_retries_with_backoff_reset_only_after_valid_twap(monkeypatch, terminal_code):
    from aiohttp import WSMsgType

    from polymarket_mcp import ptb

    start = 1794029100
    monkeypatch.setattr(ptb, "time", SimpleNamespace(time=lambda: start + 5))
    feed = PtbFeed(Settings())
    sockets = [
        (1006, []),
        (1000, [json.dumps({"op": "authed"}), _twap_msg(start * 1000, "NaN"),
                _twap_msg((start + 6) * 1000, "61000")]),
        (1000, [_twap_msg((start + 2) * 1000, "61000")]),
        (terminal_code, []),
    ]
    attempts = []

    class FakeWebSocket:
        def __init__(self, code, messages):
            self.close_code = code
            self.messages = messages

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def send_json(self, _payload):
            pass

        async def __aiter__(self):
            for raw in self.messages:
                yield SimpleNamespace(type=WSMsgType.TEXT, data=raw)

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            if not sockets:
                pytest.fail("terminal close must not reconnect")
            return FakeWebSocket(*sockets.pop(0))

    def backoff(exc, attempt):
        assert isinstance(exc, ConnectionError)
        attempts.append(attempt)
        return 0

    monkeypatch.setattr("aiohttp.ClientSession", FakeSession)
    monkeypatch.setattr(ptb, "next_backoff", backoff)

    async def run_and_try_restart():
        await feed.run()
        feed.start()
        assert feed._task is None

    asyncio.run(run_and_try_restart())

    assert attempts == [0, 1, 0]
    assert not feed._running
    assert feed.last_twap_at == 0
    assert feed.auth_failed is (terminal_code == 4001)
    assert feed.last_error == f"ws_close_{terminal_code}"


def test_start_is_idempotent_and_stop_cancels_watchdog(monkeypatch):
    feed = PtbFeed(Settings())

    async def check():
        started = asyncio.Event()
        cancelled = asyncio.Event()
        connections = []

        class FakeSession:
            async def __aenter__(self):
                connections.append(self)
                await asyncio.Future()  # keep the real feed loop pending, offline

            async def __aexit__(self, *_args):
                return False

        async def watchdog():
            started.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        monkeypatch.setattr("aiohttp.ClientSession", FakeSession)
        monkeypatch.setattr(feed, "stall_watchdog", watchdog)
        feed.start()
        feed.start()
        await asyncio.wait_for(started.wait(), 1)
        await feed.stop()

        assert len(connections) == 1
        assert cancelled.is_set()
        assert not feed._running

    asyncio.run(check())


def test_auth_invalid_stops_feed_without_reconnect(monkeypatch):
    from aiohttp import WSMsgType

    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))
    connections = []

    class FakeWebSocket:
        async def __aenter__(self):
            connections.append(self)
            return self

        async def __aexit__(self, *_args):
            return False

        async def send_json(self, _payload):
            return None

        def __aiter__(self):
            return self

        async def __anext__(self):
            if hasattr(self, "sent_error"):
                raise StopAsyncIteration
            self.sent_error = True
            return SimpleNamespace(
                type=WSMsgType.TEXT,
                data=json.dumps({"op": "error", "rid": "a1", "code": "auth_invalid"}),
            )

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return FakeWebSocket()

    async def fail_if_sleep_called(_delay):
        pytest.fail("auth failure must not enter reconnect backoff")

    monkeypatch.setattr("aiohttp.ClientSession", FakeSession)
    monkeypatch.setattr(asyncio, "sleep", fail_if_sleep_called)

    async def run_and_try_restart():
        await feed.run()
        assert feed._task is None
        feed.start()
        assert feed._task is None

    asyncio.run(run_and_try_restart())

    assert len(connections) == 1
    assert feed._running is False
    assert feed.auth_failed is True
    assert feed.last_error == "auth_invalid"


def test_ptb_status_exposes_auth_failure():
    from polymarket_mcp.server import ptb_status

    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))
    feed.auth_failed = True
    feed.last_error = "auth_invalid"

    with patch("polymarket_mcp.ptb.get_feed", return_value=feed):
        status = asyncio.run(ptb_status())

    assert status["auth_failed"] is True
    assert status["last_error"] == "auth_invalid"


def test_error_handling_auth_failed_does_not_loop_blindly():
    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))
    async def go():
        raw = json.dumps({"op": "error", "channel": "price.crypto.twap", "rid": "a1", "code": "auth_failed", "message": "bad creds"})
        with pytest.raises(PermissionError):
            await feed._handle_text(raw)
    asyncio.new_event_loop().run_until_complete(go())


def test_error_handling_auth_invalid_code_is_also_hard_failure():
    """PolyBolt live wire uses code 'auth_invalid' (not only 'auth_failed').

    Reproduced: when POLY_API_* are empty the server replies auth_invalid,
    then subscribe replies auth_required. Both must be fatal for this
    connection, otherwise the feed silently loops and ptb_status stays stale.
    """
    feed = PtbFeed(Settings(private_key="0x" + "11" * 32, wallet="0x6Cd089333445c89b55B7693c6009DCc229613738"))
    async def go():
        raw = json.dumps({"op": "error", "rid": "a1", "code": "auth_invalid"})
        with pytest.raises(PermissionError):
            await feed._handle_text(raw)
    asyncio.new_event_loop().run_until_complete(go())
