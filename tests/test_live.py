"""Live-book durability (offline, no network/keys).

Covers: book snapshot authority, out-of-order drops, dropped-counter
invalidation, availability thresholds, stale detection, ring buffer bounds,
and per-asset isolation (the rollover invariant).
"""
import asyncio
from types import SimpleNamespace as NS

import pytest

from polymarket_mcp.live import AssetStream, LiveBookManager


def _book(price, ts_ms):
    return NS(
        bids=[NS(price=price, size=100)],
        asks=[NS(price=0.99, size=100)],
        hash="h",
        min_order_size=5,
        tick_size=0.01,
        neg_risk=False,
        last_trade_price=None,
        timestamp=ts_ms,
    )


def _evt(ts, price=0.61):
    return NS(type="book", payload=_book(price, ts))


class _Handle:
    dropped = 0


async def _run(coro_fn):
    return await coro_fn()


def _manager_with(handle_dropped: int = 0):
    m = LiveBookManager()
    h = _Handle()
    h.dropped = handle_dropped
    st = AssetStream(asset_id="A1")
    m._streams["A1"] = st
    return m, h, st


def test_ws_book_without_tick_keeps_authoritative_rest_tick():
    from types import SimpleNamespace

    stream = AssetStream(asset_id="1")
    stream.apply_book(SimpleNamespace(tick_size="0.001"), 1, "clob_rest_snapshot")
    stream.apply_book(SimpleNamespace(), 2, "clob_ws")
    assert stream.snapshot_dict(now_ms=2)["tick_size"] == "0.001"


def test_book_applies():
    _m, _h, st = _manager_with()
    st.apply_book(_book(0.60, 1000), local_now_ms=1000)
    assert st.book and st.book["bids"][0]["price"] == "0.6"


def test_out_of_order_drop():
    m, h, st = _manager_with()
    st.apply_book(_book(0.60, 1000), 1000)
    m._on_event("A1", _evt(900), h)
    n1 = st.out_of_order_drops
    m._on_event("A1", _evt(800), h)  # older than last applied (900)
    assert st.out_of_order_drops == n1 + 1


def test_dropped_counter_invalidates():
    m, h, st = _manager_with()
    st.apply_book(_book(0.60, 1000), 1000)
    m._on_event("A1", _evt(1001), h)
    h.dropped = 7
    m._on_event("A1", _evt(1002), h)
    assert st.invalidated >= 1


def test_availability_thresholds():
    m = LiveBookManager()
    for age_ms, expected in [(1500, "live"), (4000, "aging"), (16000, "stale")]:
        x = AssetStream(asset_id=f"A{age_ms}")
        x.last_event_at_ms = 1000
        assert x.availability(1000 + age_ms, m.cfg) == expected


def test_is_stale_via_no_event():
    m = LiveBookManager()
    x = AssetStream(asset_id="D")
    x.last_event_at_ms = 1000
    assert x.is_stale(10000, m.cfg) is True   # age 9000 > no_event 8000
    assert x.is_stale(3000, m.cfg) is False   # age 2000


def test_ring_buffer_bounded():
    fake = AssetStream(asset_id="RING")
    for i in range(250):
        fake.ring.append(i)
    assert len(fake.ring) == 200 and fake.ring[0] == 50


def test_per_asset_isolation_rollover():
    cur = AssetStream(asset_id="CUR")
    nxt = AssetStream(asset_id="NEXT")
    cur.apply_book(_book(0.70, 2000), 2000)
    nxt.apply_book(_book(0.30, 2000), 2000)
    assert cur.book["bids"][0]["price"] == "0.7"
    assert nxt.book["bids"][0]["price"] == "0.3"


def test_boundaries_slug_math():
    from polymarket_mcp.live import boundaries, slug_for_window

    cur_slug, nxt_slug, cur_start, nxt_start = boundaries(1794021600 + 100)
    assert cur_slug == "btc-updown-5m-1794021600"
    assert nxt_slug == "btc-updown-5m-1794021900"
    assert nxt_start - cur_start == 300
    assert slug_for_window(1794021600) == "btc-updown-5m-1794021600"


def _levels(prices, size=100):
    return [NS(price=p, size=size) for p in prices]


def test_best_bid_ask_are_last_entries():
    """Docs: bids ascending (best LAST), asks descending (best LAST)."""
    from polymarket_mcp.live import AssetStream

    st = AssetStream(asset_id="B")
    book = NS(bids=_levels([0.01, 0.20, 0.33]), asks=_levels([0.99, 0.50, 0.35]),
              hash="h", min_order_size=5, tick_size="0.01", neg_risk=False,
              last_trade_price=None, timestamp=2000)
    st.apply_book(book, local_now_ms=2000)
    snap = st.snapshot_dict(now_ms=2000)
    assert snap["best_bid"] == "0.33", "best bid must be last (highest) bid"
    assert snap["best_ask"] == "0.35", "best ask must be last (lowest) ask"


def _change(price, size, side, asset_id="A1", h="h"):
    return NS(asset_id=asset_id, price=price, size=size, side=side, hash=h,
              best_bid=None, best_ask=None)


def test_price_change_deltas_update_live_book():
    """price_change is the real-time update; book alone is only a snapshot."""
    m, h, st = _manager_with()
    st.apply_book(_book(0.60, 1000), local_now_ms=1000)
    payload = NS(timestamp=1100, price_changes=(
        _change(0.99, 0, "SELL", h="h1"),
        _change(0.98, 50, "SELL", h="h2"),
        _change(0.62, 30, "BUY", h="h3")))
    m._on_event("A1", NS(type="price_change", payload=payload), h)
    asks = {row["price"]: row["size"] for row in st.book["asks"]}
    bids = {row["price"]: row["size"] for row in st.book["bids"]}
    assert "0.99" not in asks
    assert asks["0.98"] == "50"
    assert bids["0.62"] == "30"
    assert st.book["hash"] == "h3"
    assert st.book_received_at_ms == st.last_event_at_ms
    snap = st.snapshot_dict(now_ms=st.last_event_at_ms)
    assert snap["best_bid"] == "0.62"
    assert snap["best_ask"] == "0.98"


def test_freshness_uses_book_receipt_not_event_traffic():
    """Deltas kept last_event_at_ms fresh while the book itself was old."""
    _m, _h, st = _manager_with()
    st.apply_book(_book(0.60, 1000), local_now_ms=1000)
    st.last_event_at_ms = 9000
    snap = st.snapshot_dict(now_ms=9000)
    assert snap["book_received_at_ms"] == 1000
    assert snap["book_age_ms"] == 8000
    assert snap["availability"] == "aging"
    assert st.snapshot_dict(now_ms=20000)["availability"] == "stale"


def test_live_top_of_book_reports_book_receipt_and_fresh_book_levels(monkeypatch):
    from polymarket_mcp import live as livemod
    from polymarket_mcp.server import get_live_top_of_book

    m = LiveBookManager()
    st = AssetStream(asset_id="A1")
    st.apply_book(_book(0.60, 2000), local_now_ms=2000)
    st.last_event_at_ms = 9000
    st.best_bid_ask = {"best_bid": "0.10", "best_ask": "0.11",
                       "spread": "0.01", "timestamp": 1000}
    m._streams["A1"] = st
    monkeypatch.setattr(livemod, "get_manager", lambda: m)
    out = asyncio.run(get_live_top_of_book("A1"))
    assert out["received_at_ms"] == 2000
    assert out["bid"] == "0.6"
    assert out["ask"] == "0.99"


def test_live_top_of_book_bootstraps_cold_subscription_from_rest(monkeypatch):
    from polymarket_mcp import live as livemod
    from polymarket_mcp.server import get_live_top_of_book

    m = LiveBookManager()
    st = AssetStream(asset_id="A1")

    async def subscribe(asset_id):
        m._streams[asset_id] = st
        return st

    async def rest_fallback(state):
        state.apply_book(_book(0.60, 2000), local_now_ms=2000, source="clob_rest_snapshot")

    monkeypatch.setattr(m, "subscribe", subscribe)
    monkeypatch.setattr(m, "_rest_fallback", rest_fallback)
    monkeypatch.setattr(livemod, "get_manager", lambda: m)

    out = asyncio.run(get_live_top_of_book("A1"))

    assert out["bid"] == "0.6"
    assert out["ask"] == "0.99"
    assert out["tick_size"] == "0.01"
    assert out["source"] == "clob_rest_snapshot"


@pytest.mark.parametrize("missing", ["tick_size", "asks"])
def test_live_top_of_book_refreshes_partial_ws_book_from_rest(monkeypatch, missing):
    from polymarket_mcp import live as livemod
    from polymarket_mcp.server import get_live_top_of_book

    m = LiveBookManager()
    st = AssetStream(asset_id="A1")
    st.apply_book(_book(0.60, 2000), local_now_ms=2000)
    if missing == "tick_size":
        st.book["tick_size"] = st.tick_size = None
    else:
        st.book["asks"] = []

    fallback_calls = []

    async def rest_fallback(state):
        fallback_calls.append(state.asset_id)
        state.apply_book(_book(0.60, 2000), local_now_ms=2000, source="clob_rest_snapshot")

    m._streams["A1"] = st
    monkeypatch.setattr(m, "_rest_fallback", rest_fallback)
    monkeypatch.setattr(livemod, "get_manager", lambda: m)

    out = asyncio.run(get_live_top_of_book("A1"))

    assert fallback_calls == ["A1"]
    assert out["ask"] == "0.99"
    assert out["tick_size"] == "0.01"
    assert out["source"] == "clob_rest_snapshot"


def test_midpoint_matches_book():
    """get_live_book midpoint should agree with REST midpoint logic."""
    from decimal import Decimal

    from polymarket_mcp.live import AssetStream

    st = AssetStream(asset_id="M")
    book = NS(bids=_levels([0.01, 0.33]), asks=_levels([0.99, 0.35]),
              hash="h", min_order_size=5, tick_size="0.01", neg_risk=False,
              last_trade_price=None, timestamp=2000)
    st.apply_book(book, local_now_ms=2000)
    snap = st.snapshot_dict(now_ms=2000)
    mid = (Decimal(str(snap["best_bid"])) + Decimal(str(snap["best_ask"]))) / 2
    assert mid == Decimal("0.34")  # (0.33+0.35)/2


class _StreamHandle:
    dropped = 0

    def __init__(self):
        self.events = asyncio.Queue()
        self.close_started = asyncio.Event()
        self.closed = asyncio.Event()
        self.close_gate = None
        self.close_calls = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        event = await self.events.get()
        if event is None:
            raise StopAsyncIteration
        if isinstance(event, Exception):
            raise event
        return event

    async def close(self):
        self.close_calls += 1
        self.close_started.set()
        if self.close_gate is not None:
            await self.close_gate.wait()
        self.closed.set()


class _StreamClient:
    def __init__(self):
        self.handles = {}

    async def subscribe(self, spec):
        handle = _StreamHandle()
        self.handles.setdefault(spec.asset_ids[0], []).append(handle)
        return handle


async def _until(predicate):
    async with asyncio.timeout(1):
        while not predicate():
            await asyncio.sleep(0.001)


def test_watchdog_times_out_stalled_rest_without_blocking_other_assets():
    async def case():
        slow_started = asyncio.Event()
        slow_timed_out = asyncio.Event()
        attempts = {}
        loop = asyncio.get_running_loop()

        class Client(_StreamClient):
            async def get_order_book(self, *, asset_id):
                attempts.setdefault(asset_id, []).append(loop.time())
                if asset_id == "slow":
                    slow_started.set()
                    try:
                        await asyncio.Future()
                    finally:
                        slow_timed_out.set()
                await slow_started.wait()
                return _book(0.61, 1000)

        m = LiveBookManager({"no_event_ms": 0, "watchdog_tick_s": 0.001,
                             "fallback_timeout_s": 0.05, "fallback_cooldown_s": 0.15})
        m._client = Client()
        try:
            await m.subscribe("slow")
            fast = await m.subscribe("fast")
            await _until(lambda: "fast" in attempts and fast.book_source == "clob_rest_snapshot")
            assert not slow_timed_out.is_set(), "fast must complete while slow is pending"
            await _until(slow_timed_out.is_set)
            assert len(attempts["slow"]) == 1
            await _until(lambda: all(len(attempts[aid]) >= 2 for aid in ("slow", "fast")))
            for first, second, *_ in attempts.values():
                assert second - first >= 0.15
        finally:
            await m.close()

    asyncio.run(case())


def test_watchdog_expires_only_valid_windows_after_the_grace_boundary(monkeypatch):
    from polymarket_mcp import live as livemod

    async def case():
        now_ms = 1_260_000
        monkeypatch.setattr(livemod, "_now_ms", lambda: now_ms)
        m = LiveBookManager({"watchdog_tick_s": 0.001})
        m._client = _StreamClient()
        try:
            await m.subscribe("known", window_start=900)
            await m.subscribe("unknown")
            await m.subscribe("unaligned", window_start=899)
            await m.subscribe("negative", window_start=-300)
            handle, = m._client.handles["known"]
            await asyncio.sleep(0.01)
            assert m.get_state("known") is not None  # exactly start + 360s
            now_ms += 1
            await _until(handle.closed.is_set)
            assert m.get_state("known") is None
            assert set(m.status_snapshot()["assets"]) == {"unknown", "unaligned", "negative"}
            assert m._client.handles["known"] == [handle]
        finally:
            await m.close()

    asyncio.run(case())


@pytest.mark.parametrize("end", [None, RuntimeError("reader failed")], ids=["eof", "error"])
def test_dead_reader_invalidates_releases_and_resubscribes_after_cooldown(end):
    async def case():
        loop = asyncio.get_running_loop()
        attempts = []

        class Client(_StreamClient):
            async def subscribe(self, spec):
                attempts.append(loop.time())
                return await super().subscribe(spec)

        m = LiveBookManager({"watchdog_tick_s": 0.002, "fallback_cooldown_s": 0.05})
        m._client = Client()
        try:
            st = await m.subscribe("A1")
            first, = m._client.handles["A1"]
            first.events.put_nowait(_evt(1000))
            await _until(lambda: st.book is not None)
            ended_at = loop.time()
            first.events.put_nowait(end)
            await _until(first.closed.is_set)
            assert st.book is None
            assert st.availability() == "stale"
            assert st.reconnections == 1
            assert len(attempts) == 1
            await _until(lambda: len(attempts) == 2)
            assert attempts[1] - ended_at >= 0.05
            assert m.get_state("A1") is st
            second = m._client.handles["A1"][1]
            second.events.put_nowait(_evt(1001, price=0.63))
            await _until(lambda: st.book is not None)
            assert st.snapshot_dict()["best_bid"] == "0.63"
        finally:
            await m.close()
        assert first.close_calls == second.close_calls == 1

    asyncio.run(case())


def test_subscribe_timeout_leaves_no_orphan_subscription():
    async def case():
        class Client(_StreamClient):
            async def subscribe(self, spec):
                await asyncio.Future()

        m = LiveBookManager({"subscribe_timeout_s": 0.01})
        m._client = Client()
        finished, _ = await asyncio.wait({asyncio.create_task(m.subscribe("A1"))}, timeout=0.1)
        await m.close()
        assert finished, "subscribe must time out before the outer deadline"
        task, = finished
        with pytest.raises(TimeoutError):
            task.result()
        assert not m.status_snapshot()["assets"]

    asyncio.run(case())


def test_invalid_asset_fails_subscription_without_leaving_pending_state():
    from polymarket.errors import UserInputError

    async def case():
        m = LiveBookManager()
        m._client = _StreamClient()
        try:
            with pytest.raises(UserInputError):
                await asyncio.wait_for(m.subscribe(""), 0.1)
            assert m.get_state("") is None
        finally:
            await m.close()

    asyncio.run(case())


def test_unsubscribe_cancels_explicit_rest_fallback_without_publishing():
    async def case():
        entered = asyncio.Event()
        gate = asyncio.Event()
        cancelled = asyncio.Event()

        class Client(_StreamClient):
            async def get_order_book(self, *, asset_id):
                entered.set()
                try:
                    await gate.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                return _book(0.61, 1000)

        m = LiveBookManager()
        m._client = Client()
        st = await m.subscribe("A1")
        refreshing = asyncio.create_task(m._rest_fallback(st))
        try:
            await _until(entered.is_set)
            await m.unsubscribe("A1")
            assert cancelled.is_set()
            assert st.book is None
        finally:
            gate.set()
            await asyncio.gather(refreshing, return_exceptions=True)
            await m.close()

    asyncio.run(case())


def test_concurrent_subscribers_share_one_handle():
    async def case():
        entered = asyncio.Event()
        gate = asyncio.Event()

        class Client(_StreamClient):
            async def subscribe(self, spec):
                entered.set()
                await gate.wait()
                return await super().subscribe(spec)

        m = LiveBookManager()
        m._client = Client()
        first = asyncio.create_task(m.subscribe("A1"))
        await _until(entered.is_set)
        second = asyncio.create_task(m.subscribe("A1", window_start=900))
        await asyncio.sleep(0)
        gate.set()
        try:
            st, other = await asyncio.wait_for(asyncio.gather(first, second), 1)
            assert st is other
            assert len(m._client.handles["A1"]) == 1
            assert st.window_start == 900
        finally:
            await m.close()

    asyncio.run(case())


@pytest.mark.parametrize("shutdown", ["unsubscribe", "close"])
def test_shutdown_releases_handle_returned_by_cancelled_subscribe(shutdown):
    async def case():
        entered = asyncio.Event()
        gate = asyncio.Event()
        cancelled = asyncio.Event()
        handle = _StreamHandle()

        class Client(_StreamClient):
            async def subscribe(self, spec):
                entered.set()
                try:
                    await gate.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                return handle

        m = LiveBookManager()
        m._client = Client()
        subscribing = asyncio.create_task(m.subscribe("A1"))
        await _until(entered.is_set)
        teardown = m.close() if shutdown == "close" else m.unsubscribe("A1")
        try:
            await asyncio.wait_for(teardown, 1)
            assert cancelled.is_set()
            assert handle.closed.is_set()
            assert handle.close_calls == 1
            assert m.get_state("A1") is None
        finally:
            gate.set()
            await asyncio.gather(subscribing, return_exceptions=True)
            await m.close()

    asyncio.run(case())


@pytest.mark.parametrize("shutdown", ["unsubscribe", "close"])
def test_shutdown_joins_in_progress_reader_release_without_resubscribing(shutdown):
    async def case():
        m = LiveBookManager({"watchdog_tick_s": 0.001, "fallback_cooldown_s": 0})
        m._client = _StreamClient()
        await m.subscribe("A1")
        first, = m._client.handles["A1"]
        first.close_gate = asyncio.Event()
        release_started = asyncio.create_task(first.close_started.wait())
        first.events.put_nowait(None)
        stopping = None
        try:
            await asyncio.wait_for(release_started, 1)
            teardown = m.close() if shutdown == "close" else m.unsubscribe("A1")
            stopping = asyncio.create_task(teardown)
            await _until(lambda: m.get_state("A1") is None)
            assert not stopping.done(), "teardown must await handle release"
            first.close_gate.set()
            await asyncio.wait_for(stopping, 1)
            assert first.closed.is_set()
            assert first.close_calls == 1
            assert m._client.handles["A1"] == [first]
        finally:
            first.close_gate.set()
            if stopping is not None:
                await stopping
            await m.close()

    asyncio.run(case())
