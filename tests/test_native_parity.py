"""Native regressions at the live public book and wire boundaries."""

import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from pmkt.streaming import managed_feed
from test_managed_feed import Auth, delta, ingest, poly_change, snapshot, until


class Clock:
    ns = 1_000_000_000

    def monotonic_ns(self):
        return self.ns

    def monotonic(self):
        return self.ns / 1_000_000_000


class Replay:
    """Drive a managed feed on a deterministic clock without a socket."""

    def __init__(self, venue, ids, monkeypatch, *, sid=7):
        self.clock = Clock()
        monkeypatch.setattr(managed_feed, "time", self.clock)
        self.feed = managed_feed.ManagedBookFeed(ids, venue=venue, auth=Auth())
        self.shard = shard = self.feed._shards[0]
        shard.generation = 1
        shard.client = SimpleNamespace(
            is_connected=True,
            _last_inbound=None,
            _heartbeat_error=None,
        )
        shard.restart = False
        shard.health.mark_connected(now_monotonic_ns=self.clock.ns)
        shard.native.connected(1, self.clock.ns, command_id=1)
        if venue == "kalshi":
            self.send({
                "type": "subscribed", "id": 1,
                "msg": {"sid": sid, "channel": "orderbook_delta"},
            })

    def send(self, message):
        ingest(self.feed, self.shard, message)


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_wire_text_reaches_native_unchanged(venue):
    from websockets.asyncio.client import connect
    from websockets.asyncio.server import serve

    wire = json.dumps(snapshot(venue), indent=2).replace(
        '"0.1234567890123456789"', "0.1234567890123456789"
    )

    async def publish(ws):
        command = json.loads(await ws.recv())
        if venue == "kalshi":
            await ws.send(
                json.dumps(
                    {
                        "type": "subscribed",
                        "id": command["id"],
                        "msg": {"channel": "orderbook_delta", "sid": 7},
                    }
                )
            )
        await ws.send(wire)
        await ws.wait_closed()

    async with serve(publish, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        feed = managed_feed.ManagedBookFeed(
            ["a"],
            venue=venue,
            auth=Auth(),
            connect_factory=lambda *args: connect(url, proxy=None),
        )
        frames = []
        ingest = feed._ingest_raw

        def receive(shard, frame):
            frames.append(frame)
            ingest(shard, frame)

        feed._ingest_raw = receive
        async with feed:
            await until(lambda: feed.book("a") is not None)
            assert frames[-1] == wire.encode()
            assert feed.book("a").bids[0][0] == Decimal("0.1234567890123456789")


def test_polymarket_frames_and_detached_cache(monkeypatch):
    replay = Replay("polymarket", ["a", "b"], monkeypatch)
    replay.send([snapshot("polymarket"), snapshot("polymarket", "b")])
    native = replay.feed
    original = native.book("a")
    sibling = native.book("b")
    assert native.book("a") is original
    with_timestamp = dict(snapshot("polymarket", "a"), timestamp=Decimal("123.456"))
    replay.send(with_timestamp)
    assert replay.feed.book("a").source_timestamp == Decimal("123.456")
    replay.send(delta("polymarket"))
    changed = native.book("a")
    assert changed.bids[0][1] == Decimal("0.30")
    assert native.book("b") is sibling
    # Multiple updates can share a monotonic coordinate.
    replay.send(poly_change("0.1234567890123456789", "0"))
    assert replay.feed.book("a").bids == ()
    replay.send(
        {"event_type": "tick_size_change", "asset_id": "a", "new_tick_size": "0.01"}
    )
    assert replay.feed.book("a").metadata_revision == 1
    replay.send(poly_change("0.8", "1"))
    assert replay.feed.health("a").reason == "crossed_book"
    replay.clock.ns += 249_000_000
    replay.send(poly_change("0.8", "0", "SELL"))
    assert replay.feed.book("a").asks == ()
    assert original.bids[0][1] == Decimal("0.10")


def test_identity_resolution_and_invalid_grace_evidence(monkeypatch):
    pair = Replay("polymarket", ["a"], monkeypatch)
    pair.send(snapshot("polymarket"))
    pair.send(poly_change("0.8", "1"))
    pair.send(poly_change("0.8", "bad"))
    assert pair.feed.health("a").book_update_age_seconds == 0
    pair.send(dict(snapshot("polymarket"), market="foreign"))
    pair.send(dict(snapshot("polymarket"), bids=[{"price": "bad", "size": "2"}]))
    assert pair.feed.health("a").reason == "market_identity_changed"
    pair.send(snapshot("polymarket"))
    assert pair.feed.book("a") is not None
    pair.send({"event_type": "market_resolved", "market": "condition"})
    pair.send(snapshot("polymarket"))
    assert pair.feed.health("a").reason == "market_resolved"


@pytest.mark.parametrize("tick_before_book", [False, True])
def test_managed_polymarket_tick_market_conflict_invalidates_book(monkeypatch, tick_before_book):
    replay = Replay("polymarket", ["a"], monkeypatch)
    book = dict(snapshot("polymarket"), tick_size="0.01")
    wrong_tick = {
        "event_type": "tick_size_change", "asset_id": "a", "market": "foreign",
        "new_tick_size": "0.001",
    }
    if tick_before_book:
        replay.send(wrong_tick)
        replay.send(book)
    else:
        replay.send(book)
        assert replay.feed.health("a").usable
        replay.send(wrong_tick)

    assert not replay.feed.health("a").usable
    assert replay.feed.health("a").reason == "market_identity_changed"
    assert replay.feed.book("a") is None


@pytest.mark.asyncio
async def test_same_snapshot_send_barrier(monkeypatch):
    replay = Replay("polymarket", ["a"], monkeypatch)
    replay.send(snapshot("polymarket"))
    replay.send(poly_change("0.8", "1"))
    replay.clock.ns += 250_000_000
    assert replay.feed.health("a").reason == "book_integrity_failed"
    release, entered = asyncio.Event(), asyncio.Event()

    async def request(shard, instruments):
        assert instruments == ["a"]
        entered.set()
        await release.wait()

    replay.feed._request_snapshots = request
    task = asyncio.create_task(replay.feed._recover(replay.shard))
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        replay.send(snapshot("polymarket"))
        assert replay.feed.book("a") is None
        release.set()
        await until(lambda: replay.feed.book("a") is not None)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_kalshi_price_basis_and_sequence(monkeypatch):
    replay = Replay("kalshi", ["a"], monkeypatch)
    s = snapshot("kalshi")
    s["msg"].update(yes_dollars_fp=[["0.40", "2"]], no_dollars_fp=[["0.40", "3"]])
    replay.send(s)
    locked, health = replay.feed.book("a"), replay.feed.health("a")
    assert health.usable and locked.bids[0][0] == locked.asks[0][0] == Decimal("0.4")
    d = delta("kalshi")
    d["msg"].update(side="no", price_dollars="0.40", delta_fp="-3")
    replay.send(d)
    assert replay.feed.book("a").asks == ()
    s.update(seq=3)
    s["msg"]["no_dollars_fp"] = [["0.39", "3"]]
    replay.send(s)
    assert "crossed_book" in replay.feed.health("a").quality_flags
    d["seq"] = 5
    with pytest.raises(ConnectionError, match="subscription_sequence_gap"):
        replay.send(d)
    assert replay.feed.health("a").reason == "subscription_sequence_gap"
    assert replay.feed.book("a") is None
