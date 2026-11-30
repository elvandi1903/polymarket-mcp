"""Price-to-Beat (PTB) feed for Polymarket BTC 5-minute Up/Down markets.

Purpose: capture and validate Chainlink 60-second TWAP price-to-beat for each
``btc-updown-5m-{t_start}`` window over the OFFICIAL PolyBolt WebSocket
(``wss://ws-live-v2.polymarket.com/ws``).

Facts (from the live AsyncAPI contract at ``https://ws-live-v2.polymarket.com/asyncapi.json``
and experimental logs; never invented):

* PTB and final price both come from Chainlink TWAP feeds (since 07 Aug 2026).
  All 5-minute markets use a 60-second lookback (since 14 Aug 2026).
* Polymarket resolution: Up if finalPrice >= priceToBeat, Down otherwise.
* RTDS (``wss://ws-live-data.polymarket.com``) is LEGACY for price. This module
  does NOT use it.
* There is no official REST endpoint for crypto PTB. The endpoint
  ``/api/equity/price-to-beat/{slug}`` is for equity only.
* Contract checksum (AsyncAPI v1.3.0):
    - Non-secret subscriber frames:
      ``{"op":"subscribe","rid":"s1","subscriptions":[{"channel":"price.crypto.twap",
      "filter":{"symbol":"btcusd","window_seconds":60}}]}``
    - Authentication is REQUIRED for ``price.crypto.twap``:
      ``{"op":"auth","rid":"a1","auth":{"apiKey","secret","passphrase"}}``
      server replies ``{"op":"authed","channel":"*","rid":"a1","ok":true,
      "member":true}`` or ``{"op":"error",...,"code":"auth_failed"}``.
      Auth failures on subscribe return ``auth_required``.
    - Envelope: ``v, channel, seq (per connection+channel, resets per
      reconnect), ts (ms), snapshot (boolean), payload``.
    - Payload (``PriceCryptoTwapPayload``): ``data`` (array of ``TwapPoint``),
      ``batch`` (array of ``BatchPoint``), ``full_accuracy_value`` (string),
      ``timestamp`` (RFC3339 string).
    - ``TwapPoint``: ``value`` (string), ``timestamp`` (RFC3339 string).
    - ``BatchPoint``: ``timestamp`` (string), ``points`` (array of TwapPoint).
    - Limits: 64 subscriptions/connection; 20 subscribe/unsubscribe per second;
      one frame max 64 KB; 8 auth frames/connection. Violation → error + close 4008.
    - Server ping every 25 seconds. Two missed pongs → close 4002.
    - Close codes: 4001 auth failure (do not blindly retry; fix credentials);
      4002 slow consumer (exponential backoff + jitter); 4003 server draining
      (reconnect with 0–10s random delay); 4008 policy violation (fix request);
      1006 abnormal (exponential backoff full jitter, start 1s, max 30s).
    - HTTP 429/503 during handshake: honour Retry-After + jitter.
    - After reconnect: re-auth, re-subscribe, and re-seed from the new snapshot.
    - Only ``window_seconds=60`` produces data. Symbol is lowercase. Chainlink
      is the only source.

Unverified points (must be tested, not assumed):

* U1. Exact field names/types in the ``price.crypto.twap`` wire format
  (``value`` string? ``full_accuracy_value`` string? ``timestamp`` RFC3339?)
  — to be confirmed by logging the first 10 raw messages.
* U2. Which TWAP point becomes PTB: exact start is the default; an explicit
  ``POLY_PTB_MAX_OFFSET_S`` may admit later whole seconds up to offset 30.
* U3. Slug lookup via Gamma API (only visible in third-party repos, not
  official docs). Test it; if it fails, report it.

MCP integration design:
* The PTB feed lives INSIDE the MCP server process (singleton lazy started by
  the ``start_ptb_feed`` MCP tool, not a separate binary).
* Read-only: tools ``start_ptb_feed``, ``stop_ptb_feed``, ``ptb_status``,
  ``get_ptb``, ``wait_for_ptb``, ``list_ptb``. No order/logic is modified.
* Persistence: JSONL to ``~/.config/polymarket-mcp/ptb.jsonl`` (0600).
  Configurable via ``POLY_PTB_FILE``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import re
import time
from collections import deque
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from .config import Settings

# --------------------------------------------------------------------------
# Constants and error taxonomy (verified)
WS_URL = "wss://ws-live-v2.polymarket.com/ws"
POLYBOLT_AUTH_CHANNEL = "*"
SNAPSHOT_WINDOW_SECONDS = 120  # from contract: "last 2 minutes"
STALL_SECONDS = 45             # from the user's stall spec
SNAPSHOT_SECONDS = 120         # contract: snapshot covers last 2 minutes
MAX_OPENING_OFFSET_S = 30
DEFAULT_PTB_FILE = "~/.config/polymarket-mcp/ptb.jsonl"
MIN_PING_INTERVAL = 10.0       # lease control; actual control is server ping

CLOSE_CODES = {
    4001: "auth failed: fix credentials, do not blindly retry",
    4002: "slow consumer: exponential backoff + jitter",
    4003: "server draining: reconnect with random 0-10s delay",
    4008: "policy violation: fix request, do not reconnect blindly",
    1006: "abnormal closure: exponential backoff full jitter 1s -> 30s",
}


class PtbError(RuntimeError):
    pass


def next_backoff(error: Exception, attempt: int) -> float:
    """Randomized backoff for reconnect depending on exception type."""
    if isinstance(error, TimeoutError):
        return random.uniform(0, 10.0)
    return random.uniform(0, min(30.0, 2.0 ** min(attempt, 5)))


# --------------------------------------------------------------------------
# Market window math
def current_window_start(now: float | None = None) -> int:
    """t_start for the 5-minute window containing `now` (epoch seconds)."""
    now = time.time() if now is None else now
    return int(now // 300) * 300


def window_slug(t_start: int) -> str:
    return f"btc-updown-5m-{t_start}"


def boundaries(now: float | None = None) -> tuple[str, str, int, int]:
    """(current_slug, next_slug, current_t_start, next_t_start) for BTC 5m."""
    now = time.time() if now is None else now
    cur = current_window_start(now)
    nxt = cur + 300
    return window_slug(cur), window_slug(nxt), cur, nxt


# --------------------------------------------------------------------------
# Twap point parsing (PARTIAL: U1/U2 are being experimentally verified)
def parse_rfc3339(s: str) -> datetime:
    """Parse PolyBolt timestamp (RFC3339 string OR epoch-ms integer string).

    Real PolyBolt ``price.crypto.twap`` payloads carry integer-ms epochs in
    ``payload.timestamp`` and in ``data[].timestamp`` (confirmed live), even
    though AsyncAPI 1.3.0 documents RFC3339 strings. Accept both so the feed
    never silently drops records.
    """
    s = str(s).strip()
    if s.isdigit():
        ms = int(s)
        if ms > 10_000_000_000:  # milliseconds
            return datetime.fromtimestamp(ms / 1000.0, tz=UTC)
        return datetime.fromtimestamp(float(ms), tz=UTC)
    fraction = re.search(r"[Tt ][0-9:]+[.,]([0-9]+)", s)
    if fraction and fraction[1][6:].strip("0"):
        raise ValueError("timestamp precision exceeds microseconds")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return dt.astimezone(UTC)


def parse_twap_payload(payload: dict) -> list[dict]:
    """Normalise full-accuracy, data and batch points in precedence order."""
    out: list[dict] = []
    ts = payload.get("timestamp")
    if ts and payload.get("full_accuracy_value") is not None:
        out.append({"value": str(payload["full_accuracy_value"]), "timestamp": str(ts)})

    def add_points(points):
        for point in points:
            if isinstance(point, dict) and "value" in point and "timestamp" in point:
                out.append({"value": str(point["value"]), "timestamp": str(point["timestamp"])})

    add_points(payload.get("data") or [])
    for batch in payload.get("batch") or []:
        if isinstance(batch, dict):
            add_points(batch.get("points") or [])
    return out


@dataclass
class PtbPoint:
    value: Decimal
    timestamp: datetime
    raw_ts: str

    def __post_init__(self):
        if not isinstance(self.value, Decimal):
            self.value = Decimal(str(self.value))


def _configured_max_opening_offset() -> int | None:
    raw = os.environ.get("POLY_PTB_MAX_OFFSET_S", "0").strip()
    if not re.fullmatch(r"[0-9]+", raw):
        return None
    try:
        offset = int(raw)
    except ValueError:
        return None
    return offset if offset <= MAX_OPENING_OFFSET_S else None


def _positive_price(value: Decimal | None) -> bool:
    return value is not None and value.is_finite() and value > 0


def _valid_opening_timestamp(
    timestamp: datetime | None, t_start: int, max_offset: int | None,
) -> bool:
    if max_offset is None or timestamp is None or timestamp.tzinfo is None or t_start % 300:
        return False
    return timestamp.microsecond == 0 and 0 <= timestamp.timestamp() - t_start <= max_offset


def opening_offset_valid(timestamp: datetime | None, t_start: int) -> bool:
    """Check an opening timestamp against the current environment policy."""
    return _valid_opening_timestamp(timestamp, t_start, _configured_max_opening_offset())


def canonical_ptb_point(points: list[PtbPoint], t_start: int) -> PtbPoint | None:
    """Return the earliest point eligible under the configured opening policy."""
    max_offset = _configured_max_opening_offset()
    return min(
        (p for p in points if _positive_price(p.value)
         and _valid_opening_timestamp(p.timestamp, t_start, max_offset)),
        key=lambda p: p.timestamp,
        default=None,
    )


def settlement_outcome(record: PtbRecord | None) -> str | None:
    """Official rule: UP when window TWAP close >= its opening PTB, else DOWN.

    Returns None until both points exist; never guesses from spot prices.
    """
    if record is None or record.status != "captured":
        return None
    if record.ptb is None or record.close_ptb is None:
        return None
    return "Up" if record.close_ptb >= record.ptb else "Down"


# --------------------------------------------------------------------------
# Store
@dataclass
class PtbRecord:
    t_start: int
    slug: str
    ptb: Decimal | None
    point_timestamp: datetime | None
    source: str
    received_at: float
    reconstructed_from_snapshot: bool
    status: str  # "captured" | "UNAVAILABLE"
    note: str = ""
    close_ptb: Decimal | None = None
    close_ts: str | None = None


class PtbStore:
    """In-memory + JSONL persistence. No state lost after restart."""

    def __init__(self, file_path: str | None = None) -> None:
        if file_path is None:
            file_path = os.environ.get("POLY_PTB_FILE") or DEFAULT_PTB_FILE
        self.path = os.path.expanduser(file_path)
        self.max_opening_offset = _configured_max_opening_offset()
        self._data: dict[int, PtbRecord] = {}
        self._events: dict[int, asyncio.Event] = {}

    def opening_valid(self, t_start: int) -> bool:
        record = self.get(t_start)
        return (record is not None and record.status == "captured" and _positive_price(record.ptb)
                and _valid_opening_timestamp(record.point_timestamp, t_start, self.max_opening_offset))

    def load(self) -> None:
        def price(raw: Any) -> Decimal | None:
            try:
                parsed = Decimal(str(raw))
            except InvalidOperation:
                return None
            return parsed if _positive_price(parsed) else None

        def timestamp(raw: Any) -> datetime | None:
            try:
                return parse_rfc3339(raw)
            except (ValueError, TypeError, OverflowError, OSError):
                return None

        if not os.path.exists(self.path):
            return
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                t_start = int(rec["t_start"])
                close_ts = timestamp(rec.get("close_ts"))
                close = price(rec.get("close_ptb"))
                if close_ts is None or close_ts.microsecond or close_ts.timestamp() != t_start + 300:
                    close = None
                record = PtbRecord(
                    t_start=t_start,
                    slug=rec["slug"],
                    ptb=price(rec.get("ptb")),
                    point_timestamp=timestamp(rec.get("point_timestamp")),
                    source=rec.get("source", "polybolt"),
                    received_at=float(rec.get("received_at", 0.0)),
                    reconstructed_from_snapshot=bool(rec.get("reconstructed_from_snapshot", False)),
                    status=rec.get("status", "UNAVAILABLE"),
                    note=rec.get("note", ""),
                    close_ptb=close,
                    close_ts=rec["close_ts"] if close is not None else None,
                )
                self._data[t_start] = record
                if not self.opening_valid(t_start):
                    if record.status == "captured":
                        record.note = "invalid_opening"
                    record.status = "UNAVAILABLE"
                    record.ptb = None

    def put(self, record: PtbRecord) -> None:
        self._data[record.t_start] = record
        os.makedirs(os.path.dirname(self.path) or ".", mode=0o700, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        try:
            line = json.dumps(
                {
                    "t_start": record.t_start,
                    "slug": record.slug,
                    "ptb": str(record.ptb) if record.ptb is not None else None,
                    "point_timestamp": record.point_timestamp.isoformat()
                    if record.point_timestamp else None,
                    "source": record.source,
                    "received_at": record.received_at,
                    "reconstructed_from_snapshot": record.reconstructed_from_snapshot,
                    "status": record.status,
                    "note": record.note,
                    "close_ptb": str(record.close_ptb) if record.close_ptb is not None else None,
                    "close_ts": record.close_ts,
                },
                separators=(",", ":"),
            ) + "\n"
            os.write(fd, line.encode("utf-8"))
        finally:
            os.close(fd)
        ev = self._events.get(record.t_start)
        if ev:
            ev.set()

    def get(self, t_start: int) -> PtbRecord | None:
        return self._data.get(t_start)

    def event_for(self, t_start: int) -> asyncio.Event:
        ev = self._events.get(t_start)
        if ev is None:
            ev = asyncio.Event()
            if t_start in self._data:
                ev.set()
            self._events[t_start] = ev
        return ev

    def list(self) -> list[PtbRecord]:
        return [self._data[k] for k in sorted(self._data)]


# --------------------------------------------------------------------------
# Feed
class PtbFeed:
    """One connection, one subscription (btcusd)."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.store = PtbStore()
        self.store.load()
        self.log = logging.getLogger("polymarket_mcp.ptb.feed")
        self._task: asyncio.Task | None = None
        self._watchdog_task: asyncio.Task | None = None
        self._ws: Any = None
        self._last_msg_at: float = 0.0
        self.last_twap_at: float = 0.0
        self._dropped: int = 0
        self._seq_gaps: int = 0
        self._connected_at: float = 0.0
        self._running = False
        self.auth_failed = False
        self.last_error: str | None = None
        self._pending_points: deque[PtbPoint] = deque(maxlen=600)

    def captured(self, t_start: int) -> PtbRecord | None:
        return self.store.get(t_start)

    def opening_valid(self, t_start: int) -> bool:
        """Whether the stored opening is eligible under this feed's policy."""
        return self.store.opening_valid(t_start)

    async def run(self) -> None:
        from aiohttp import ClientSession, WSMsgType
        from aiohttp import WSServerHandshakeError as WSHandshakeError

        if self.auth_failed or self.last_error == "ws_close_4008":
            return
        self._running = True
        attempt = 0
        try:
            while self._running:
                try:
                    async with ClientSession() as session, session.ws_connect(WS_URL, heartbeat=25) as ws:
                        self._ws = ws
                        self._connected_at = time.time()
                        self._last_msg_at = time.time()
                        # Authenticate and subscribe anew on each connection.
                        await ws.send_json({
                            "op": "auth", "rid": "a1",
                            "auth": {
                                "apiKey": self.settings.api_key,
                                "secret": self.settings.api_secret,
                                "passphrase": self.settings.api_passphrase,
                            },
                        })
                        await ws.send_json({
                            "op": "subscribe", "rid": "s1",
                            "subscriptions": [{
                                "channel": "price.crypto.twap",
                                "filter": {"symbol": "btcusd", "window_seconds": 60},
                            }],
                        })
                        close_code = None
                        async for msg in ws:
                            if msg.type == WSMsgType.TEXT:
                                await self._handle_text(msg.data)
                            elif msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING,
                                              WSMsgType.CLOSED, WSMsgType.ERROR):
                                if msg.type == WSMsgType.CLOSE or isinstance(msg.data, int):
                                    close_code = msg.data
                                break
                        # aiohttp's iterator normally ends without yielding CLOSE.
                        close_code = close_code or ws.close_code
                        if close_code in (4001, 4008):
                            self.auth_failed = close_code == 4001
                            self.last_error = f"ws_close_{close_code}"
                            raise PermissionError(self.last_error)
                        raise ConnectionError(f"WebSocket EOF (close code {close_code})")
                except asyncio.CancelledError:
                    raise
                except PermissionError:
                    if self.last_error is None:
                        self.auth_failed = True
                        self.last_error = "permission_error"
                    self.log.error("ptb feed stopped: %s", self.last_error)
                    break
                except Exception as exc:
                    if self.last_twap_at:
                        attempt = 0
                    if isinstance(exc, WSHandshakeError):
                        exc = ConnectionError(str(exc))
                    delay = next_backoff(exc, attempt)
                    attempt += 1
                    self.log.warning("ptb feed reconnect in %.1fs: %s", delay, exc)
                finally:
                    self._ws = None
                    self.last_twap_at = 0.0
                await asyncio.sleep(delay)
        finally:
            self._running = False
            if self._watchdog_task is not None:
                self._watchdog_task.cancel()

    async def _handle_text(self, raw: str) -> None:
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            self._dropped += 1
            return
        if obj.get("op") in ("subscribed", "pong", "authed"):
            self._last_msg_at = time.time()
            return
        if obj.get("op") == "error":
            code = obj.get("code")
            if code in ("auth_failed", "auth_invalid", "auth_required"):
                self.auth_failed = True
                self.last_error = str(code)
                self.log.error("auth failed; fix credentials (no blind retry)")
                # PolyBolt live wire uses code "auth_invalid" for bad creds
                # (verified against live connection). auth_required follows.
                # Hard-fail this connection instead of silently looping.
                raise PermissionError(f"polybolt {code}")
            return
        if obj.get("channel") == "price.crypto.twap":
            now = time.time()
            self._last_msg_at = now
            payload = obj.get("payload") or {}
            snapshot = bool(obj.get("snapshot"))
            points = []
            for p in parse_twap_payload(payload):
                try:
                    pt = PtbPoint(
                        value=Decimal(p["value"]),
                        timestamp=parse_rfc3339(p["timestamp"]),
                        raw_ts=p["timestamp"],
                    )
                except (InvalidOperation, ValueError, TypeError, OverflowError, OSError):
                    self._dropped += 1
                    continue
                if not _positive_price(pt.value) or pt.timestamp.timestamp() > now:
                    self._dropped += 1
                    continue
                points.append(pt)
            for pt in sorted(points, key=lambda point: point.timestamp):
                self.last_twap_at = max(self.last_twap_at, pt.timestamp.timestamp())
                self._pending_points.append(pt)
                self._maybe_capture(pt, snapshot=snapshot, received_at=now)

    def _maybe_capture(self, pt: PtbPoint, *, snapshot: bool, received_at: float) -> None:
        epoch = pt.timestamp.timestamp()
        window = current_window_start(epoch)
        if not pt.timestamp.microsecond and epoch == window:
            previous = self.store.get(window - 300)
            if previous is not None and previous.close_ptb is None:
                self.store.put(replace(previous, close_ptb=pt.value, close_ts=pt.timestamp.isoformat()))

        if not _valid_opening_timestamp(pt.timestamp, window, self.store.max_opening_offset):
            return
        if self.opening_valid(window):
            return
        existing = self.store.get(window)
        self.store.put(PtbRecord(
            t_start=window,
            slug=window_slug(window),
            ptb=pt.value,
            point_timestamp=pt.timestamp,
            source="polybolt:price.crypto.twap",
            received_at=received_at,
            reconstructed_from_snapshot=snapshot,
            status="captured",
            close_ptb=existing.close_ptb if existing is not None else None,
            close_ts=existing.close_ts if existing is not None else None,
        ))

    def dropped_count(self) -> int:
        return self._dropped

    def last_points(self, n: int = 10) -> list[dict]:
        """Last n live TWAP points seen by the feed (official Chainlink stream)."""
        pts = list(self._pending_points)[-n:]
        return [
            {"value": str(p.value), "timestamp": p.timestamp.isoformat(), "raw_ts": p.raw_ts}
            for p in pts
        ]

    def seq_gaps(self) -> int:
        return self._seq_gaps

    async def stall_watchdog(self) -> None:
        """Force reconnect if no data for STALL_SECONDS."""
        while self._running:
            await asyncio.sleep(10)
            if time.time() - self._last_msg_at > STALL_SECONDS:
                self.log.warning("stall >%ss, forcing reconnect", STALL_SECONDS)
                if self._ws:
                    await self._ws.close()

    def start(self) -> None:
        if (self.auth_failed or self.last_error == "ws_close_4008" or self._running
                or (self._task is not None and not self._task.done())):
            return
        self._task = asyncio.create_task(self.run(), name="ptb-feed")
        self._watchdog_task = asyncio.create_task(self.stall_watchdog(), name="ptb-stall-watchdog")

    async def stop(self) -> None:
        self._running = False
        tasks = tuple(task for task in (self._task, self._watchdog_task) if task is not None)
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._task = self._watchdog_task = None


# --------------------------------------------------------------------------
# Module-level singleton
_FEED: PtbFeed | None = None


def get_feed(settings: Settings | None = None) -> PtbFeed:
    global _FEED
    if _FEED is None:
        _FEED = PtbFeed(settings or Settings.from_env())
    return _FEED


async def start_ptb_feed(settings: Settings | None = None) -> PtbFeed:
    feed = get_feed(settings)
    feed.start()
    return feed


async def stop_ptb_feed() -> None:
    global _FEED
    if _FEED is not None:
        await _FEED.stop()
        _FEED = None
