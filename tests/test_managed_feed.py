import asyncio
import json
from decimal import Decimal
import time
from types import SimpleNamespace

import pytest
from websockets.protocol import State

from pmkt.streaming.managed_feed import ManagedBookFeed
from pmkt.exchanges._ws_book import encode_message
from pmkt.exchanges.polymarket.ws import AsyncMarketWebSocketClient


class Auth:
    def headers_for_get(self, path):
        return {}


class Socket:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.sent = []
        self.closed = False
        self.respond = True
        self.probes = 0

    async def send(self, value):
        self.sent.append(value)
        if value == "PING" and self.respond:
            self.queue.put_nowait("PONG")

    async def ping(self):
        self.probes += 1
        if not self.respond:
            raise TimeoutError()
        done = asyncio.get_running_loop().create_future()
        done.set_result(None)
        return done

    async def close(self):
        self.closed = True
        self.queue.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self):
        value = await self.queue.get()
        if value is None:
            raise StopAsyncIteration
        return value

    def put(self, value):
        self.queue.put_nowait(json.dumps(value))


class Connections:
    def __init__(self):
        self.sockets = []
        self.fail = False

    async def __call__(self, *args):
        if self.fail:
            raise OSError("synthetic failure")
        socket = Socket()
        self.sockets.append(socket)
        return socket


async def until(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.002)

    await asyncio.wait_for(wait(), 3)


def snapshot(venue, instrument="a", seq=1):
    if venue == "polymarket":
        return {
            "event_type": "book",
            "asset_id": instrument,
            "market": "condition",
            "timestamp": "1700000000000",
            "hash": "h1",
            "bids": [{"price": "0.1234567890123456789", "size": "0.10"}],
            "asks": [{"price": "0.8", "size": "2.34567890123456789"}],
        }
    return {
        "type": "orderbook_snapshot",
        "sid": 7,
        "seq": seq,
        "msg": {
            "market_ticker": instrument,
            "market_id": "market",
            "ts": 1700000000,
            "yes_dollars_fp": [["0.1234567890123456789", "0.10"]],
            "no_dollars_fp": [["0.8", "2.34567890123456789"]],
        },
    }


def delta(venue, instrument="a", seq=2):
    if venue == "polymarket":
        return {
            "event_type": "price_change",
            "market": "condition",
            "price_changes": [
                {
                    "asset_id": instrument,
                    "side": "BUY",
                    "price": "0.1234567890123456789",
                    "size": "0.30",
                    "previous_hash": "h1",
                    "hash": "h2",
                }
            ],
        }
    return {
        "type": "orderbook_delta",
        "sid": 7,
        "seq": seq,
        "msg": {
            "market_ticker": instrument,
            "side": "yes",
            "price_dollars": "0.1234567890123456789",
            "delta_fp": "0.20",
        },
    }


def ack(socket):
    command = next(json.loads(s) for s in socket.sent if s.startswith("{"))
    socket.put(
        {
            "type": "subscribed",
            "id": command["id"],
            "msg": {"channel": "orderbook_delta", "sid": 7},
        }
    )


def feed(venue, connections, instruments=("a",), **kwargs):
    return ManagedBookFeed(
        instruments,
        venue=venue,
        connect_factory=connections,
        auth=Auth(),
        **{"probe_interval": 0.02, "liveness_timeout": 0.2, "snapshot_timeout": 0.3,
           "retry_backoff": 0.01, **kwargs},
    )


@pytest.fixture
def advance_clock(monkeypatch):
    import pmkt.streaming.managed_feed as managed

    offset = 0.0

    def advance(seconds):
        nonlocal offset
        offset += seconds

    monkeypatch.setattr(managed, "time", SimpleNamespace(
        monotonic=lambda: time.monotonic() + offset,
        monotonic_ns=lambda: time.monotonic_ns() + round(offset * 1e9),
    ))
    return advance


def synthetic_feed(venue, instruments=("a", "b")):
    f = ManagedBookFeed(instruments, venue=venue, auth=Auth())
    shard = f._shards[0]
    shard.restart = False
    shard.client = SimpleNamespace(
        is_connected=True,
        _last_inbound=None,
        _heartbeat_error=None,
    )
    shard.health.mark_connected(now_monotonic_ns=time.monotonic_ns())
    shard.native.connected(shard.generation, time.monotonic_ns(), command_id=1)
    if venue == "kalshi":
        ingest(f, shard, {"type": "subscribed", "id": 1,
                          "msg": {"channel": "orderbook_delta", "sid": 7}})
    return f, shard


def ingest(feed, shard, message):
    feed._ingest_raw(shard, encode_message(message).encode())


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_raw_ingest_leaves_unrelated_books_uninitialized(venue):
    f, shard = synthetic_feed(venue)
    ingest(f, shard, snapshot(venue))
    ingest(f, shard, delta(venue))
    assert f.book("a").bids[0][1] == Decimal("0.30")
    assert f.health("b").reason == "no_initial_snapshot"


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_reads_stay_detached_across_updates_and_instruments(venue):
    feed, shard = synthetic_feed(venue)
    ingest(feed, shard, snapshot(venue, "a", seq=1))
    ingest(feed, shard, snapshot(venue, "b", seq=2))
    original = feed.book("a")
    sibling = feed.book("b")
    ingest(feed, shard, delta(venue, "a", seq=3))
    changed = feed.book("a")
    assert feed.book("a") is changed
    assert feed.book("b") is sibling
    price = Decimal("0.1234567890123456789")
    assert changed.bids == ((price, Decimal("0.30")),)
    assert original.bids == sibling.bids == ((price, Decimal("0.10")),)
    assert changed.asks == original.asks == sibling.asks


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_ingest_does_not_schedule_unused_supervisor_health(venue, monkeypatch):
    f, shard = synthetic_feed(venue)
    calls = []
    monkeypatch.setattr(shard.health, "record_message", lambda **kwargs: calls.append("message"))
    monkeypatch.setattr(shard.health, "record_book", lambda **kwargs: calls.append("book"))
    ingest(f, shard, snapshot(venue))
    ingest(f, shard, delta(venue))
    assert calls == []
    health = f.health("a")
    assert health.usable and health.reason is None
    assert health.reconnect_count == health.error_count == 0
    assert f.book("a").bids[0][1] == Decimal("0.30")


async def ready(f, connections, venue):
    await until(lambda: connections.sockets and connections.sockets[-1].sent)
    socket = connections.sockets[-1]
    if venue == "kalshi":
        ack(socket)
    socket.put(snapshot(venue))
    await until(lambda: f.book("a") is not None)
    return socket


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_exact_quiet_books_and_shutdown(venue):
    connections = Connections()
    f = feed(venue, connections)
    assert f.book("a") is None
    async with f:
        socket = await ready(f, connections, venue)
        original = f.book("a")
        socket.put(delta(venue))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        changed = f.book("a")
        assert original.bids == ((Decimal("0.1234567890123456789"), Decimal("0.10")),)
        assert changed.asks == ((Decimal("0.8"), Decimal("2.34567890123456789")),)
        await asyncio.sleep(0.35)
        assert f.book("a") == changed
        h = f.health("a")
        assert h.usable and h.book_update_age_seconds > f.liveness_timeout
        assert h.liveness_age_seconds < f.liveness_timeout
        assert len(connections.sockets) == 1
        with pytest.raises(KeyError):
            f.book("unknown")
    assert socket.closed and f.book("a") is None
    assert f.health("a").connection_state == "closed"
    assert all(s.task.done() for s in f._shards)
    await f.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_disconnect_failed_recovery_and_generation_snapshot_barrier(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        old = await ready(f, connections, venue)
        generation = f.book("a").generation
        connections.fail = True
        await old.close()
        assert f.book("a") is None
        await until(lambda: f.health("a").reconnect_count >= 2)
        assert f.book("a") is None
        connections.fail = False
        await until(
            lambda: len(connections.sockets) == 2 and connections.sockets[-1].sent
        )
        new = connections.sockets[-1]
        old.put(snapshot(venue))
        await asyncio.sleep(0.02)
        assert f.book("a") is None
        if venue == "kalshi":
            ack(new)
        new.put(snapshot(venue))
        await until(lambda: f.book("a") is not None)
        assert f.book("a").generation > generation


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_stalled_transport_and_silent_snapshot_recovery(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        socket = await ready(f, connections, venue)
        socket.respond = False
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is None
        # New sockets respond to heartbeats, but never deliver replacement books.
        if venue == "kalshi":
            await until(lambda: len(connections.sockets) == 2 and connections.sockets[-1].sent)
            ack(connections.sockets[-1])
        await until(lambda: f.health("a").reason == "snapshot_timeout")
        assert f.book("a") is None
        assert f.health("a").reconnect_count == 1
        assert f.health("a").connection_state == "connected"


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
@pytest.mark.parametrize(
    "failure", ["delta_before_snapshot", "malformed", "integrity", "decode"]
)
async def test_integrity_failures_require_new_snapshot(venue, failure):
    connections = Connections()
    async with feed(venue, connections) as f:
        if failure == "delta_before_snapshot":
            await until(lambda: connections.sockets and connections.sockets[-1].sent)
            socket = connections.sockets[-1]
            if venue == "kalshi":
                ack(socket)
        else:
            socket = await ready(f, connections, venue)
        message = delta(venue)
        if failure == "decode":
            socket.queue.put_nowait("{broken")
        else:
            if failure == "malformed":
                if venue == "polymarket":
                    message["price_changes"][0]["size"] = "NaN"
                else:
                    message["msg"]["delta_fp"] = "NaN"
            if failure == "integrity":
                if venue == "polymarket":
                    message["price_changes"][0]["previous_hash"] = "wrong"
                else:
                    message["seq"] = 5
            socket.put(message)
        shard_fault = failure == "decode" or (venue == "kalshi" and failure == "integrity")
        if shard_fault:
            await until(lambda: f.health("a").reconnect_count > 0)
            assert f.book("a") is None
            assert socket.closed
        else:
            await until(lambda: f.health("a").reason == "book_integrity_failed")
            assert f.book("a") is None
            assert not socket.closed
            assert f.health("a").reconnect_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_shards_have_independent_connections_and_books(venue):
    connections = Connections()
    async with feed(venue, connections, ("a", "b", "a"), shard_size=1) as f:
        await until(
            lambda: (
                len(connections.sockets) == 2
                and all(s.sent for s in connections.sockets)
            )
        )
        for socket in connections.sockets:
            command = json.loads(socket.sent[0])
            instrument = (
                command["assets_ids"][0]
                if venue == "polymarket"
                else command["params"]["market_tickers"][0]
            )
            if venue == "kalshi":
                ack(socket)
            socket.put(snapshot(venue, instrument))
        await until(lambda: f.book("a") and f.book("b"))
        await connections.sockets[0].close()
        assert f.book("a") is None
        assert f.book("b") is not None


@pytest.mark.asyncio
async def test_kalshi_interleaved_sequence_gap_invalidates_siblings():
    connections = Connections()
    async with feed("kalshi", connections, ("a", "b")) as f:
        socket = await ready(f, connections, "kalshi")
        socket.put(snapshot("kalshi", "b", seq=2))
        socket.put(delta("kalshi", "a", seq=3))
        await until(lambda: f.book("b") and f.book("a").bids[0][1] == Decimal("0.30"))
        socket.put(delta("kalshi", "b", seq=5))
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is f.book("b") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["ack", "boolean_id", "sid", "ticker"])
async def test_kalshi_rejects_wrong_subscription_identity(bad):
    connections = Connections()
    async with feed("kalshi", connections) as f:
        await until(lambda: connections.sockets and connections.sockets[-1].sent)
        socket = connections.sockets[-1]
        if bad in {"ack", "boolean_id"}:
            socket.put(
                {
                    "type": "subscribed",
                    "id": True if bad == "boolean_id" else 99,
                    "msg": {"sid": 7, "channel": "orderbook_delta"},
                }
            )
        else:
            ack(socket)
            message = snapshot("kalshi", "wrong" if bad == "ticker" else "a")
            if bad == "sid":
                message["sid"] = 99
            socket.put(message)
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is None


@pytest.mark.asyncio
async def test_polymarket_top_of_book_does_not_initialize_depth():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        await until(lambda: connections.sockets and connections.sockets[-1].sent)
        socket = connections.sockets[-1]
        socket.put(snapshot("polymarket", "foreign"))
        socket.put(
            {
                "event_type": "best_bid_ask",
                "asset_id": "a",
                "best_bid": "0.4",
                "best_ask": "0.6",
            }
        )
        await asyncio.sleep(0.04)
        assert f.book("a") is None


@pytest.mark.asyncio
async def test_close_cancels_silent_connection_setup():
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def connect(*args):
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    f = feed("polymarket", connect)
    await f.start()
    await entered.wait()
    await f.close()
    assert cancelled.is_set()
    assert f.book("a") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
@pytest.mark.parametrize("stage", ["connect", "subscribe"])
async def test_close_at_setup_completion_preserves_cancellation(venue, stage):
    sockets, closers = [], []

    async def connect(*args):
        socket = Socket()
        sockets.append(socket)
        if stage == "connect":
            closers.append(asyncio.create_task(f.close()))
        else:
            original_send = socket.send

            async def send(value):
                await original_send(value)
                if value.startswith("{"):
                    closers.append(asyncio.create_task(f.close()))

            socket.send = send
        return socket

    f = feed(venue, connect)
    await f.start()
    await until(lambda: closers)
    done, _ = await asyncio.wait({closers[0]}, timeout=3)
    assert done, "shutdown lost cancellation at setup completion"
    await closers[0]
    assert len(sockets) == 1 and sockets[0].closed
    assert f._shards[0].task.done()
    assert f._shards[0].generation == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_reader_latches_expired_liveness_before_monitor_wakes(venue, advance_clock):
    connections = Connections()
    async with feed(venue, connections) as f:
        socket = await ready(f, connections, venue)
        advance_clock(1)
        assert f.book("a") is None
        assert f.health("a").reason == "liveness_expired"
        # Late liveness evidence from this connection cannot restore cleared depth.
        socket.put(snapshot(venue))
        assert f.book("a") is None
        await until(lambda: socket.closed)


@pytest.mark.asyncio
async def test_queued_polymarket_delta_does_not_extend_socket_liveness(monkeypatch):
    from pmkt.streaming import managed_feed

    now = 1
    monkeypatch.setattr(managed_feed, "time", SimpleNamespace(monotonic_ns=lambda: now * 10**9))
    connections = Connections()
    f = feed("polymarket", connections, probe_interval=2, liveness_timeout=10)
    shard = f._shards[0]
    async with AsyncMarketWebSocketClient(
        ["a"], connect_factory=connections, heartbeat_clock=lambda: now,
    ) as client:
        shard.client = client
        shard.restart = False
        shard.health.mark_connected(now_monotonic_ns=now * 10**9)
        shard.native.connected(shard.generation, now * 10**9)
        socket = connections.sockets[0]
        frames = client._iter_raw_frames()
        try:
            socket.put(snapshot("polymarket"))
            f._ingest_raw(shard, await asyncio.wait_for(anext(frames), 3))
            now = 2
            socket.put(delta("polymarket"))
            await until(lambda: client.heartbeat_diagnostics()["receive_queue_frames"] == 1)
            now = 9
            assert f.health("a").usable
            f._ingest_raw(shard, await anext(frames))
            assert f.book("a").bids[0][1] == Decimal("0.30")
            assert f.health("a").liveness_age_seconds == 7

            now = 13
            health = f.health("a")
            assert health.reason == "liveness_expired"
            assert not health.usable
            assert f.book("a") is None
        finally:
            await frames.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_native_json_numbers_keep_precision(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        await until(lambda: connections.sockets and connections.sockets[-1].sent)
        socket = connections.sockets[-1]
        if venue == "kalshi":
            ack(socket)
        wire = json.dumps(snapshot(venue)).replace(
            '"0.1234567890123456789"', "0.1234567890123456789"
        )
        wire = wire.replace('"2.34567890123456789"', "2.34567890123456789")
        socket.queue.put_nowait(wire)
        await until(lambda: f.book("a"))
        assert f.book("a").bids[0][0] == Decimal("0.1234567890123456789")
        assert f.book("a").asks[0][1] == Decimal("2.34567890123456789")


@pytest.mark.asyncio
async def test_polymarket_malformed_delta_envelope_invalidates_book():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")
        socket.put({"event_type": "price_change", "price_changes": ["broken"]})
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is None


def poly_change(price, size, side="BUY", instrument="a"):
    return {
        "event_type": "price_change", "timestamp": "1700000001000",
        "price_changes": [{"asset_id": instrument, "price": price, "size": size,
                           "side": side, "best_bid": "0.8", "best_ask": "0.9"}],
    }


def recovery_commands(socket, venue):
    commands = [json.loads(s) for s in socket.sent if s.startswith("{")]
    return [c for c in commands if c.get("operation") == "subscribe" or
            c.get("params", {}).get("action") == "get_snapshot"]


@pytest.mark.asyncio
@pytest.mark.parametrize("price", ["0.8", "0.85"])
async def test_polymarket_transient_cross_withholds_only_affected_instrument(price):
    connections = Connections()
    async with feed("polymarket", connections, ("a", "b")) as f:
        socket = await ready(f, connections, "polymarket")
        socket.put(snapshot("polymarket", "b"))
        await until(lambda: f.book("b"))
        sibling = f.book("b")
        socket.put(poly_change(price, "1"))
        await until(lambda: f.book("a") is None)
        assert f.health("a").reason == "crossed_book"
        assert f.book("b") == sibling
        socket.put({"event_type": "best_bid_ask", "asset_id": "a",
                    "best_bid": "0.8", "best_ask": "0.9"})
        await asyncio.sleep(0.03)
        assert f.book("a") is None
        # A different timestamp/hash is normal; hints alone never repair depth.
        socket.put(poly_change("0.8", "0", "SELL"))
        await until(lambda: f.book("a"))
        assert f.book("a").bids[0] == (Decimal(price), Decimal(1))
        assert f.book("b") == sibling
        assert f.health("a").generation == sibling.generation
        assert not recovery_commands(socket, "polymarket")
        assert len(connections.sockets) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_missing_snapshot_is_local_and_late_snapshot_recovers(venue):
    connections = Connections()
    async with feed(venue, connections, ("a", "b")) as f:
        socket = await ready(f, connections, venue)
        healthy = f.book("a")
        assert f.health("b").reason == "no_initial_snapshot"
        await until(lambda: f.health("b").reason == "snapshot_timeout")
        await until(lambda: recovery_commands(socket, venue))
        await asyncio.sleep(0.35)  # Also exceed the targeted recovery deadline.
        assert f.book("a") == healthy
        assert f.book("b") is None
        assert f.health("b").reason == "snapshot_timeout"
        assert len(recovery_commands(socket, venue)) == 1
        assert len(connections.sockets) == 1
        socket.put(snapshot(venue, "b", seq=2))
        await until(lambda: f.book("b"))
        assert f.book("a") == healthy
        assert f.health("b").reason is None


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_local_malformed_depth_requests_only_affected_snapshot(venue):
    connections = Connections()
    async with feed(venue, connections, ("a", "b")) as f:
        socket = await ready(f, connections, venue)
        socket.put(snapshot(venue, "b", seq=2))
        await until(lambda: f.book("b"))
        sibling = f.book("b")
        bad = delta(venue, seq=3)
        if venue == "polymarket":
            bad["price_changes"][0]["size"] = "NaN"
        else:
            bad["msg"]["delta_fp"] = "NaN"
        socket.put(bad)
        await until(lambda: recovery_commands(socket, venue))
        command = recovery_commands(socket, venue)[0]
        assert (command["assets_ids"] if venue == "polymarket" else
                command["params"]["market_tickers"]) == ["a"]
        assert f.book("a") is None
        assert f.book("b") == sibling
        socket.put(delta(venue, seq=4))
        await asyncio.sleep(0.03)
        assert f.book("a") is None  # Deltas cannot bypass the snapshot barrier.
        socket.put(snapshot(venue, seq=5))
        await until(lambda: f.book("a"))
        assert f.book("b") == sibling
        assert len(connections.sockets) == 1


@pytest.mark.asyncio
async def test_cross_grace_expires_without_traffic_and_late_delta_cannot_repair():
    connections = Connections()
    async with feed("polymarket", connections, ("a", "b")) as f:
        socket = await ready(f, connections, "polymarket")
        socket.put(snapshot("polymarket", "b"))
        await until(lambda: f.book("b"))
        sibling = f.book("b")
        socket.put(poly_change("0.8", "1"))
        await until(lambda: f.health("a").reason == "crossed_book")
        await until(lambda: recovery_commands(socket, "polymarket"))
        socket.put(poly_change("0.8", "0", "SELL"))
        await until(lambda: f.health("a").reason == "recovery_timeout")
        assert f.book("a") is None
        assert f.book("b") == sibling
        assert len(recovery_commands(socket, "polymarket")) == 1
        socket.put(snapshot("polymarket"))
        await until(lambda: f.book("a"))
        assert f.book("b") == sibling


@pytest.mark.asyncio
async def test_cross_grace_deadline_is_not_renewed_and_late_correction_needs_snapshot(advance_clock):
    connections = Connections()
    async with feed("polymarket", connections, liveness_timeout=5) as f:
        await ready(f, connections, "polymarket")
        shard = f._shards[0]
        ingest(f, shard, poly_change("0.8", "1"))
        assert f.health("a").reason == "crossed_book"
        advance_clock(0.15)
        ingest(f, shard, poly_change("0.8", "2"))
        advance_clock(0.11)
        ingest(f, shard, poly_change("0.8", "0", "SELL"))
        assert f.book("a") is None
        assert f.health("a").reason == "book_integrity_failed"


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_silent_recovery_retries_after_cooldown_without_reconnecting(venue, advance_clock):
    connections = Connections()
    async with feed(venue, connections, ("a", "b"), liveness_timeout=120) as f:
        socket = await ready(f, connections, venue)
        healthy = f.book("a")
        await until(lambda: recovery_commands(socket, venue))
        await asyncio.sleep(0.06)
        advance_clock(0.31)
        assert f.book("b") is None
        assert f.health("b").reason == "snapshot_timeout"
        advance_clock(29)
        await asyncio.sleep(0.06)
        assert len(recovery_commands(socket, venue)) == 1
        advance_clock(1.1)
        await until(lambda: len(recovery_commands(socket, venue)) == 2)
        socket.put(snapshot(venue, "b", seq=2))
        await until(lambda: f.book("b"))
        assert f.book("a") == healthy
        assert len(connections.sockets) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_pending_recovery_does_not_block_siblings_and_close_cancels_it(venue):
    connections = Connections()
    entered, cancelled = asyncio.Event(), asyncio.Event()
    f = feed(venue, connections, ("a", "b"))

    async def blocked(shard, instruments):
        assert instruments == ["b"]
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    f._request_snapshots = blocked
    async with f:
        socket = await ready(f, connections, venue)
        await entered.wait()
        socket.put(delta(venue, seq=2))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        socket.put(snapshot(venue, "b", seq=3))
        await asyncio.sleep(0.03)
        assert f.book("b") is None  # Cannot publish during a subscription operation.
    assert cancelled.is_set()
    assert socket.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_recovery_send_failure_still_invalidates_shard(venue):
    connections = Connections()
    async with feed(venue, connections, ("a", "b")) as f:
        socket = await ready(f, connections, venue)

        async def fail(shard, instruments):
            raise OSError("synthetic transport failure")

        f._request_snapshots = fail
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is None
        assert socket.closed


@pytest.mark.asyncio
async def test_kalshi_sequence_gap_during_local_recovery_invalidates_siblings():
    connections = Connections()
    async with feed("kalshi", connections, ("a", "b")) as f:
        socket = await ready(f, connections, "kalshi")
        socket.put(snapshot("kalshi", "b", seq=2))
        await until(lambda: f.book("b"))
        message = delta("kalshi", seq=3)
        message["msg"]["delta_fp"] = "NaN"
        socket.put(message)
        await until(lambda: recovery_commands(socket, "kalshi"))
        assert f.book("b") is not None
        socket.put(delta("kalshi", "b", seq=5))
        await until(lambda: f.health("b").reconnect_count > 0)
        assert f.book("a") is f.book("b") is None


@pytest.mark.asyncio
async def test_kalshi_missing_subscription_ack_is_a_shard_fault():
    connections = Connections()
    async with feed("kalshi", connections, ("a", "b")) as f:
        await until(lambda: connections.sockets and connections.sockets[0].sent)
        await until(lambda: f.health("a").reconnect_count > 0)
        assert f.book("a") is f.book("b") is None
        assert f.health("a").last_error == "subscription_ack_timeout"
        assert connections.sockets[0].closed


@pytest.mark.asyncio
async def test_resolution_during_recovery_send_is_not_erased():
    connections = Connections()
    entered, release = asyncio.Event(), asyncio.Event()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")

        async def blocked(shard, instruments):
            entered.set()
            await release.wait()

        f._request_snapshots = blocked
        message = delta("polymarket")
        message["price_changes"][0]["size"] = "NaN"
        socket.put(message)
        await entered.wait()
        socket.put({"event_type": "market_resolved", "asset_id": "a"})
        await until(lambda: f.health("a").reason == "market_resolved")
        release.set()
        await asyncio.sleep(0.4)
        assert f.book("a") is None
        assert f.health("a").reason == "market_resolved"


@pytest.mark.asyncio
async def test_polymarket_batched_books_and_deltas_with_unrelated_announcements():
    # Public market traffic includes multi-token snapshots, absolute-size deltas
    # without previous hashes, and announcements outside the subscription.
    connections = Connections()
    async with feed("polymarket", connections, ("a", "b")) as f:
        await until(lambda: connections.sockets and connections.sockets[-1].sent)
        socket = connections.sockets[-1]
        socket.put([snapshot("polymarket", "a"), snapshot("polymarket", "b")])
        await until(lambda: f.book("a") and f.book("b"))
        original = {i: f.book(i) for i in f.instruments}
        socket.put({
            "event_type": "price_change", "market": "condition",
            "timestamp": "1700000001000",
            "price_changes": [
                {"asset_id": "a", "side": "BUY", "price": "0.1234567890123456789",
                 "size": "0", "hash": "a2"},
                {"asset_id": "a", "side": "BUY", "price": "0.12",
                 "size": "1.23456789", "hash": "a2"},
                {"asset_id": "b", "side": "SELL", "price": "0.8",
                 "size": "9.87654321", "hash": "b2"},
            ],
        })
        await until(lambda: f.book("b").source_timestamp == "1700000001000")
        changed = {i: f.book(i) for i in f.instruments}
        assert changed["a"].bids == ((Decimal("0.12"), Decimal("1.23456789")),)
        assert changed["a"].asks == original["a"].asks
        assert changed["b"].asks == ((Decimal("0.8"), Decimal("9.87654321")),)
        assert changed["b"].bids == original["b"].bids
        assert all(changed[i].generation == original[i].generation for i in f.instruments)
        socket.put([
            {"event_type": "new_market", "market": "unrelated", "assets_ids": ["foreign"]},
            {"event_type": "best_bid_ask", "asset_id": "a",
             "best_bid": "0.13", "best_ask": "0.7", "timestamp": "1700000002000"},
            {"event_type": "last_trade_price", "asset_id": "b", "price": "0.6"},
        ])
        # A subsequent delta acts as a processing barrier for the whole frame.
        socket.put({
            "event_type": "price_change", "market": "unrelated",
            "price_changes": [{"asset_id": "foreign", "side": "BUY", "price": "0.2", "size": "1"}],
        })
        await until(lambda: f._shards[0].client.last_frame_sequence == 4)
        assert {i: f.book(i) for i in f.instruments} == changed
        with pytest.raises(KeyError):
            f.book("foreign")
        assert f.health("a").reconnect_count == 0


@pytest.mark.asyncio
async def test_kalshi_startup_burst_drains_without_monopolizing_the_loop():
    tickers = tuple(f"KX-{n}" for n in range(200))
    connections = Connections()
    async with feed("kalshi", connections, tickers) as f:
        await until(lambda: connections.sockets and connections.sockets[0].sent)
        socket = connections.sockets[0]
        ack(socket)
        for seq, ticker in enumerate(tickers, 1):
            socket.put(snapshot("kalshi", ticker, seq))

        # A ready shard must drain multiple buffered frames per scheduling turn,
        # while other work still gets to run before all 200 books are published.
        saw_partial_burst = False
        for _ in tickers:
            await asyncio.sleep(0)
            if f.book(tickers[-1]) is not None:
                break
            saw_partial_burst |= f.book(tickers[0]) is not None
        assert saw_partial_burst
        assert all(f.health(ticker).usable for ticker in tickers)
        assert len(connections.sockets) == 1


@pytest.mark.asyncio
async def test_kalshi_socket_close_during_receive_reports_disconnected():
    drop = asyncio.Event()
    torn_down = asyncio.Event()

    class DroppedSocket(Socket):
        async def __anext__(self):
            await drop.wait()
            self.closed = True
            raise OSError("connection lost")

        async def close(self):
            await super().close()
            torn_down.set()

    socket = DroppedSocket()
    async with feed("kalshi", lambda *args: socket, retry_backoff=3) as f:
        await until(lambda: f.health("a").connection_state == "connected")
        drop.set()
        await asyncio.wait_for(torn_down.wait(), 1)
        assert f.health("a").last_error == "disconnected"


@pytest.mark.asyncio
async def test_kalshi_pending_probe_does_not_block_deltas():
    connections = Connections()
    async with feed("kalshi", connections) as f:
        socket = await ready(f, connections, "kalshi")
        probing = asyncio.Event()
        pong = asyncio.get_running_loop().create_future()

        async def ping():
            probing.set()
            return pong

        socket.ping = ping
        await probing.wait()
        socket.put(delta("kalshi"))
        # The pong stays pending: book processing must be independent of probes.
        for _ in range(10):
            await asyncio.sleep(0)
        assert f.book("a").bids[0][1] == Decimal("0.30")
        pong.set_result(None)


@pytest.mark.asyncio
async def test_kalshi_late_probe_cannot_refresh_expired_liveness(advance_clock):
    connections = Connections()
    async with feed("kalshi", connections) as f:
        await ready(f, connections, "kalshi")
        shard = f._shards[0]
        probed = asyncio.Event()

        async def late_probe(**kwargs):
            # Model a clock advance while awaiting the probe, without a reader.
            advance_clock(f.liveness_timeout + 1)
            probed.set()
            return True

        shard.client.probe_liveness = late_probe
        await probed.wait()
        assert f.book("a") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_replacement_snapshot_does_not_inherit_old_market_identity(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        old = await ready(f, connections, venue)
        await old.close()
        await until(lambda: len(connections.sockets) == 2 and connections.sockets[-1].sent)
        socket = connections.sockets[-1]
        message = snapshot(venue)
        if venue == "kalshi":
            ack(socket)
            del message["msg"]["market_id"]
        else:
            del message["market"]
        socket.put(message)
        await until(lambda: f.book("a") is not None)
        assert not f.book("a").market_id


@pytest.mark.asyncio
async def test_polymarket_metadata_event_preserves_depth_timestamp():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")
        original = f.book("a")
        socket.put({
            "event_type": "tick_size_change", "asset_id": "a",
            "new_tick_size": "0.01", "timestamp": "1700000001000",
        })
        await until(lambda: f.health("a").metadata_revision == 1)
        assert f.book("a").source_timestamp == original.source_timestamp
        assert f.book("a").received_monotonic == original.received_monotonic
        assert original.metadata_revision == 0
        assert f.book("a").metadata_revision == f.health("a").metadata_revision == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("new_tick", ["0.1", None, "bad"])
async def test_metadata_revision_signals_addressed_tick_events_only(new_tick):
    connections = Connections()
    async with feed("polymarket", connections, ("a", "b")) as f:
        socket = await ready(f, connections, "polymarket")
        aligned = snapshot("polymarket")
        aligned.update(bids=[{"price": "0.40", "size": "2"}],
                       asks=[{"price": "0.60", "size": "3"}], tick_size="0.01")
        socket.put(aligned)
        socket.put(snapshot("polymarket", "b"))
        await until(lambda: f.book("b") is not None)
        original = f.book("a")
        request_start = (original.generation, original.metadata_revision)
        for revision in (1, 2):
            socket.put({"event_type": "tick_size_change", "asset_id": "a",
                        "market": "condition", "old_tick_size": "0.01",
                        "new_tick_size": new_tick})
            await until(lambda: f.health("a").metadata_revision == revision)
            changed = f.book("a")
            assert changed.generation == original.generation
            assert changed.metadata_revision == revision
            assert changed.bids == original.bids and changed.asks == original.asks
            assert changed.source_timestamp == original.source_timestamp
            assert changed.received_monotonic == original.received_monotonic
            assert f.health("b").metadata_revision == 0
            assert (changed.generation, changed.metadata_revision) != request_start
        socket.put({"event_type": "tick_size_change", "asset_id": "unowned",
                    "new_tick_size": "0.001"})
        socket.put(snapshot("polymarket"))
        socket.put(delta("polymarket"))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        assert f.book("a").metadata_revision == 2


@pytest.mark.asyncio
async def test_metadata_revision_survives_unavailable_local_recovery_until_new_generation():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")
        shard = f._shards[0]
        generation = f.health("a").generation
        ingest(f, shard, poly_change("0.3", "malformed"))
        assert f.book("a") is None
        ingest(f, shard, {"event_type": "tick_size_change", "asset_id": "a",
                          "new_tick_size": "0.1"})
        assert f.book("a") is None
        assert f.health("a").metadata_revision == 1
        ingest(f, shard, poly_change("0.3", "malformed"))
        assert f.health("a").metadata_revision == 1
        ingest(f, shard, snapshot("polymarket"))
        assert f.book("a").metadata_revision == 1
        f._invalidate(shard, "synthetic_disconnect")
        assert f.health("a").generation == generation
        assert f.health("a").metadata_revision == 1
        socket.queue.put_nowait(None)
        await until(lambda: f.health("a").generation > generation)
        assert f.health("a").metadata_revision == 0
        # Generation advances before connect/subscribe finishes. Do not send
        # the replacement snapshot to the previous, closed socket.
        await until(lambda: connections.sockets[-1] is not socket and connections.sockets[-1].sent)
        await ready(f, connections, "polymarket")
        assert f.book("a").metadata_revision == 0


@pytest.mark.asyncio
async def test_metadata_revision_is_visible_before_snapshot_and_cannot_clear_identity_conflict():
    connections = Connections()
    async with feed("polymarket", connections, ("a", "b")) as f:
        await ready(f, connections, "polymarket")
        shard = f._shards[0]
        ingest(f, shard, {"event_type": "tick_size_change", "asset_id": "b",
                          "new_tick_size": "0.1"})
        assert f.book("b") is None
        assert f.health("b").metadata_revision == 1
        ingest(f, shard, snapshot("polymarket", "b"))
        assert f.book("b").metadata_revision == 1
        ingest(f, shard, {"event_type": "tick_size_change", "asset_id": "a",
                          "market": "foreign", "new_tick_size": "0.1"})
        assert f.book("a") is None
        assert f.health("a").metadata_revision == 1
        ingest(f, shard, {"event_type": "tick_size_change", "asset_id": "a",
                          "market": "condition", "new_tick_size": "0.1"})
        assert f.book("a") is None
        assert f.health("a").metadata_revision == 2
        ingest(f, shard, snapshot("polymarket"))
        assert f.book("a").metadata_revision == 2


@pytest.mark.asyncio
async def test_metadata_revision_keeps_kalshi_and_legacy_construction_defaults():
    from dataclasses import astuple

    from pmkt.streaming.managed_feed import PublicBook, PublicBookHealth

    connections = Connections()
    async with feed("kalshi", connections) as f:
        socket = await ready(f, connections, "kalshi")
        socket.put(delta("kalshi"))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        book, health = f.book("a"), f.health("a")
        assert book.metadata_revision == health.metadata_revision == 0
        assert PublicBook(*astuple(book)[:-1]) == book
        assert PublicBookHealth(*astuple(health)[:-1]) == health


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_modern_socket_closing_state_invalidates_immediately(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        socket = await ready(f, connections, venue)
        # Modern websockets exposes state instead of the legacy closed property.
        del socket.closed
        socket.state = State.CLOSING
        assert f.book("a") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_concurrent_close_waits_for_socket_cleanup(venue):
    connections = Connections()
    f = feed(venue, connections)
    await f.start()
    socket = await ready(f, connections, venue)
    closing, release = asyncio.Event(), asyncio.Event()
    original_close = socket.close

    async def slow_close():
        closing.set()
        await release.wait()
        await original_close()

    socket.close = slow_close
    first = asyncio.create_task(f.close())
    await closing.wait()
    second = asyncio.create_task(f.close())
    try:
        for _ in range(10):
            await asyncio.sleep(0)
        assert not second.done()
    finally:
        release.set()
        await asyncio.gather(first, second)
    assert socket.closed


def test_kalshi_feed_without_read_auth_is_refused_at_construction():
    with pytest.raises(ValueError, match="read-auth provider"):
        ManagedBookFeed(["a"], venue="kalshi")


@pytest.mark.asyncio
async def test_resolution_is_terminal_across_later_snapshots():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")
        socket.put({"event_type": "market_resolved", "asset_id": "a", "market": "condition"})
        await until(lambda: f.health("a").reason == "market_resolved")
        later = snapshot("polymarket")
        later["hash"] = "h9"
        socket.put(later)
        socket.put(delta("polymarket"))  # processing barrier for the snapshot
        await asyncio.sleep(0.05)
        assert f.book("a") is None and f.health("a").reason == "market_resolved"


@pytest.mark.asyncio
async def test_market_scoped_resolution_reaches_an_instrument_under_recovery():
    connections = Connections()
    entered, release = asyncio.Event(), asyncio.Event()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")

        async def blocked(shard, instruments):
            entered.set()
            await release.wait()

        f._request_snapshots = blocked
        bad = delta("polymarket")
        bad["price_changes"][0]["size"] = "NaN"
        socket.put(bad)
        await entered.wait()  # the book was reset for recovery and lost its market id
        socket.put({"event_type": "market_resolved", "market": "condition"})
        await until(lambda: f.health("a").reason == "market_resolved")
        release.set()
        socket.put(snapshot("polymarket"))
        await asyncio.sleep(0.05)
        assert f.book("a") is None and f.health("a").reason == "market_resolved"


@pytest.mark.asyncio
async def test_a_different_condition_never_merges_into_existing_depth():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        socket = await ready(f, connections, "polymarket")
        foreign = delta("polymarket")
        foreign["market"] = "other-condition"
        foreign["price_changes"][0]["price"] = "0.5"
        socket.put(foreign)
        await until(lambda: f.book("a") is None)
        assert f.health("a").reason == "market_identity_changed"
        await until(lambda: recovery_commands(socket, "polymarket"))
        clean = snapshot("polymarket")
        clean["market"] = "other-condition"
        clean["hash"] = "h5"
        socket.put(clean)
        await asyncio.sleep(0.05)
        assert f.book("a") is None
        assert f.health("a").reason == "market_identity_changed"
        socket.put(snapshot("polymarket"))
        await until(lambda: f.book("a") is not None)
        book = f.book("a")
        assert book.market_id == "condition"
        assert (Decimal("0.5"), Decimal("0.30")) not in book.bids  # no mixed ladder


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
@pytest.mark.parametrize("transition", ["none", "timeout", "reconnect"])
@pytest.mark.parametrize("malformed_repair", [False, True])
async def test_identity_conflict_requires_established_market_snapshot(
    venue, transition, malformed_repair
):
    connections = Connections()
    async with feed(venue, connections) as f:
        await ready(f, connections, venue)
        shard = f._shards[0]
        known = f.book("a").market_id
        foreign = snapshot(venue, seq=2)
        payload = foreign if venue == "polymarket" else foreign["msg"]
        key = "market" if venue == "polymarket" else "market_id"
        payload[key] = "foreign"
        ingest(f, shard, foreign)
        foreign["seq"] = 3
        ingest(f, shard, foreign)
        assert f.book("a") is None
        if transition == "timeout":
            await until(lambda: f.health("a").reason == "recovery_timeout")
        elif transition == "reconnect":
            await connections.sockets[-1].close()
            await until(lambda: len(connections.sockets) == 2 and connections.sockets[-1].sent)
            await until(lambda: f.health("a").connection_state == "connected")
            if venue == "kalshi":
                ack(connections.sockets[-1])
                await until(lambda: shard.sid == 7)
        seq = 4
        if malformed_repair:
            malformed = snapshot(venue, seq=seq)
            if venue == "polymarket":
                malformed["bids"][0]["price"] = "bad"
            else:
                malformed["msg"]["yes_dollars_fp"][0][0] = "bad"
            ingest(f, shard, malformed)
            assert f.book("a") is None
            seq += 1
        anonymous = snapshot(venue, seq=seq)
        del (anonymous if venue == "polymarket" else anonymous["msg"])[key]
        ingest(f, shard, anonymous)
        assert f.book("a") is None
        ingest(f, shard, snapshot(venue, seq=seq + 1))
        assert f.book("a").market_id == known


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_anonymous_snapshot_without_identity_conflict_remains_supported(venue):
    connections = Connections()
    async with feed(venue, connections) as f:
        await ready(f, connections, venue)
        original = f.book("a")
        anonymous = snapshot(venue, seq=2)
        payload = anonymous if venue == "polymarket" else anonymous["msg"]
        del payload["market" if venue == "polymarket" else "market_id"]
        ingest(f, f._shards[0], anonymous)
        assert f.book("a").market_id == original.market_id
        assert f.book("a").bids == original.bids


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
@pytest.mark.parametrize("send_fails", [False, True])
async def test_identity_repair_cannot_bypass_outstanding_recovery_send(venue, send_fails):
    connections = Connections()
    entered, release = asyncio.Event(), asyncio.Event()
    async with feed(venue, connections) as f:
        await ready(f, connections, venue)
        shard = f._shards[0]
        known = f.book("a").market_id

        async def blocked(shard, instruments):
            entered.set()
            await release.wait()
            if send_fails:
                raise OSError("synthetic recovery send failure")

        f._request_snapshots = blocked
        bad = delta(venue, seq=2)
        if venue == "polymarket":
            bad["price_changes"][0]["size"] = "NaN"
        else:
            bad["msg"]["delta_fp"] = "NaN"
        ingest(f, shard, bad)
        await asyncio.wait_for(entered.wait(), 1)
        ingest(f, shard, snapshot(venue, seq=3))
        assert f.book("a") is None
        foreign = snapshot(venue, seq=4)
        payload = foreign if venue == "polymarket" else foreign["msg"]
        payload["market" if venue == "polymarket" else "market_id"] = "foreign"
        ingest(f, shard, foreign)
        ingest(f, shard, snapshot(venue, seq=5))
        assert not release.is_set()
        assert f.book("a") is None
        release.set()
        if send_fails:
            await until(lambda: f.health("a").reconnect_count > 0)
            assert f.book("a") is None
        else:
            await until(lambda: f.book("a") is not None)
            assert f.book("a").market_id == known
            assert f.book("a").bids == ((Decimal("0.1234567890123456789"), Decimal("0.10")),)
    assert all(socket.closed for socket in connections.sockets)


@pytest.mark.asyncio
async def test_original_market_resolution_after_identity_conflict_is_terminal():
    connections = Connections()
    async with feed("polymarket", connections) as f:
        await ready(f, connections, "polymarket")
        shard = f._shards[0]
        foreign = delta("polymarket")
        foreign["market"] = "foreign"
        ingest(f, shard, foreign)
        ingest(f, shard, {"event_type": "market_resolved", "market": "condition"})
        assert f.health("a").reason == "market_resolved"
        for market in ("foreign", "condition"):
            later = snapshot("polymarket")
            later["market"] = market
            ingest(f, shard, later)
            assert f.book("a") is None
            assert f.health("a").reason == "market_resolved"
        f._invalidate(shard, "disconnected")
        assert f.book("a") is None and f.health("a").reason == "disconnected"


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_recovery_snapshot_received_during_the_send_is_kept(venue):
    connections = Connections()
    entered, release = asyncio.Event(), asyncio.Event()
    async with feed(venue, connections, ("a", "b")) as f:
        socket = await ready(f, connections, venue)
        socket.put(snapshot(venue, "b", seq=2))
        await until(lambda: f.book("b"))

        async def slow_send(shard, instruments):
            entered.set()
            await release.wait()

        f._request_snapshots = slow_send
        bad = delta(venue, "b", seq=3)
        if venue == "polymarket":
            bad["price_changes"][0]["size"] = "NaN"
        else:
            bad["msg"]["delta_fp"] = "NaN"
        socket.put(bad)
        await entered.wait()
        socket.put(snapshot(venue, "b", seq=4))  # the venue answers before the send returns
        socket.put(delta(venue, "a", seq=5))  # processing barrier
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        assert f.book("b") is None  # not published while the send is outstanding
        release.set()
        await until(lambda: f.book("b") is not None)
        assert f.health("b").reconnect_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
@pytest.mark.parametrize("replace_snapshot", [False, True])
async def test_recovery_answer_tracks_latest_integrity_during_send(venue, replace_snapshot, advance_clock):
    connections = Connections()
    entered, release = asyncio.Event(), asyncio.Event()
    requests = []
    async with feed(venue, connections, liveness_timeout=120) as f:
        await ready(f, connections, venue)
        shard = f._shards[0]

        async def slow_send(shard, instruments):
            requests.append(instruments)
            entered.set()
            await release.wait()

        f._request_snapshots = slow_send
        bad = delta(venue, seq=2)
        if venue == "polymarket":
            bad["price_changes"][0]["size"] = "NaN"
        else:
            bad["msg"]["delta_fp"] = "NaN"
        ingest(f, shard, bad)
        await asyncio.wait_for(entered.wait(), 3)
        ingest(f, shard, snapshot(venue, seq=3))
        assert f.book("a") is None
        bad["seq"] = 4
        ingest(f, shard, bad)
        assert f.book("a") is None
        if replace_snapshot:
            ingest(f, shard, snapshot(venue, seq=5))
            assert f.book("a") is None
        release.set()
        if replace_snapshot:
            await until(lambda: f.book("a") is not None)
            assert len(requests) == 1
        else:
            await asyncio.sleep(0.06)
            assert f.book("a") is None
            advance_clock(0.31)
            assert f.health("a").reason == "recovery_timeout"
            advance_clock(31)
            await until(lambda: len(requests) == 2)
            ingest(f, shard, snapshot(venue, seq=5))
            await until(lambda: f.book("a") is not None)
        assert f.health("a").reconnect_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_close_during_session_teardown_still_closes_the_socket(venue):
    connections = Connections()
    f = feed(venue, connections)
    await f.start()
    socket = await ready(f, connections, venue)
    closing, release = asyncio.Event(), asyncio.Event()
    original_close = socket.close

    async def slow_close():
        closing.set()
        await release.wait()
        await original_close()

    socket.close = slow_close
    socket.queue.put_nowait("{not json")  # decode failure: the session starts tearing down
    await closing.wait()
    closer = asyncio.create_task(f.close())
    for _ in range(10):
        await asyncio.sleep(0)
    release.set()
    await asyncio.wait_for(closer, 3)
    assert socket.closed



@pytest.mark.asyncio
async def test_managed_retry_preset_remains_unlimited_with_capped_delay(monkeypatch):
    import pmkt.streaming.managed_feed as module
    calls = []

    class Budget:
        def __init__(self, max_reconnects, **kwargs):
            calls.append((max_reconnects, kwargs))
        async def run(self, operation):
            raise asyncio.CancelledError()

    monkeypatch.setattr(module, "WebSocketRetryBudget", Budget)
    f = ManagedBookFeed(["a"], venue="polymarket")
    with pytest.raises(asyncio.CancelledError):
        await f._run(object())
    assert calls[0][0] is None
    assert calls[0][1]["max_backoff"] == 30.0
    assert calls[0][1]["backoff"] == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_frame_sink_keeps_every_frame_with_its_generation(venue):
    connections, frames = Connections(), []
    async with feed(venue, connections, frame_sink=lambda *frame: frames.append(frame)) as f:
        old = await ready(f, connections, venue)
        generation = f.book("a").generation
        old.put(delta(venue))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        await old.close()
        await until(lambda: len(connections.sockets) == 2 and connections.sockets[-1].sent)
        await ready(f, connections, venue)
    received = [json.loads(frame) for *_, frame in frames if frame not in ("PONG", b"PONG")]
    expected = [snapshot(venue), delta(venue), snapshot(venue)]
    assert [m for m in received if m.get("type") != "subscribed"] == expected
    generations = [g for _, g, _, frame in frames if json.loads(frame) in expected]
    assert generations[:2] == [generation, generation] and generations[2] > generation
    stamps = [ns for _, _, ns, _ in frames]
    assert all(isinstance(shard, str) for shard, *_ in frames) and stamps == sorted(stamps)


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_a_failing_frame_sink_never_affects_the_books(venue):
    def broken(*_):
        raise OSError("disk full")

    connections = Connections()
    async with feed(venue, connections, frame_sink=broken) as f:
        socket = await ready(f, connections, venue)
        socket.put(delta(venue))
        await until(lambda: f.book("a").bids[0][1] == Decimal("0.30"))
        assert f.frame_sink_errors >= 2 and len(connections.sockets) == 1 and f.health("a").usable
