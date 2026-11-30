from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from collections import deque
from copy import deepcopy
from typing import Any

import pytest

from pmkt import _native
from pmkt.exchanges.polymarket.ws import (
    AsyncMarketWebSocketClient,
    MarketBookState,
    MarketStreamSnapshot,
    application_heartbeat_token,
    apply_market_message,
    collect_market_snapshots,
    decode_market_messages,
    market_operation_payload,
    market_subscription_payload,
)


@pytest.mark.parametrize(
    "failure", ["time", "traffic", "hash", "cross", "uninitialized"]
)
def test_complementary_recovery_has_strict_bounds(failure):
    books = _native.RecordingBooks("polymarket", ["A", "untouched"])
    if failure != "uninitialized":
        books.apply(json.dumps({
            "event_type": "book", "asset_id": "A", "market": "m",
            "bids": [["0.17", "10"]], "asks": [["0.18", "10"], ["0.19", "10"]],
        }), 1)
    change = {
        "asset_id": "A", "side": "BUY",
        "price": "0.20" if failure == "cross" else "0.18",
        "size": "20", "best_bid": "0.18", "best_ask": "0.19", "hash": "paired",
    }
    message = {
        "event_type": "price_change",
        "timestamp": "1789240000000",
        "price_changes": [change],
    }
    assert [view["instrument"] for view in books.apply(json.dumps(message), 2)] == ["A"]
    if failure in {"cross", "uninitialized"}:
        assert books.next_deadline_ns() is None
        assert books.recovery_due(2, 0) == (failure == "cross")
        return
    # A slow synchronous commit before the first decision consumes no grace.
    now = 12_000_000_000
    assert not books.recovery_due(2, now)
    assert books.next_deadline_ns() == now + 250_000_000
    if failure == "hash":
        change["hash"] = "different"
        books.apply(json.dumps(message), 3)
        assert books.recovery_due(3, now + 1)
    elif failure == "time":
        assert books.complementary_due(3, now + 250_000_000)
    else:
        for sequence in range(3, 18):
            assert books.apply('{"event_type":"trade"}', sequence) == []
            assert not books.recovery_due(sequence, now + 1)
        assert books.complementary_due(18, now + 1)


@pytest.mark.parametrize("event_key", ["event_type", "type"])
def test_complementary_recovery_tracks_touched_books(event_key):
    books = _native.RecordingBooks("polymarket", ["A", "untouched"])
    books.apply(json.dumps({
        "event_type": "book", "asset_id": "A",
        "bids": [["0.17", "10"]], "asks": [["0.18", "10"], ["0.19", "10"]],
    }), 1)
    updates = books.apply(json.dumps({
        event_key: "price_change", "timestamp": "1789240000000",
        "price_changes": [{
            "asset_id": "A", "side": "BUY", "price": "0.18", "size": "20",
            "best_bid": "0.18", "best_ask": "0.19", "hash": "paired",
        }],
    }), 2)
    assert [update["instrument"] for update in updates] == ["A"]
    assert not books.recovery_due(2, 0)
    assert books.next_deadline_ns() == 250_000_000
    assert books.apply('{"event_type":"last_trade_price"}', 3) == []


class FakeWebSocket:
    def __init__(self, messages: list[Any] | None = None) -> None:
        self.messages = deque(messages or [])
        self.sent: list[str] = []
        self.closed = False

    async def send(self, payload: str) -> None:
        self.sent.append(payload)

    async def close(self) -> None:
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.messages:
            raise StopAsyncIteration
        item = self.messages.popleft()
        if isinstance(item, BaseException):
            raise item
        return item


class SlowFailingPingWebSocket(FakeWebSocket):
    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error

    async def send(self, payload: str) -> None:
        if payload == "PING":
            raise self.error
        await super().send(payload)

    async def __anext__(self):
        await asyncio.sleep(0.05)
        raise StopAsyncIteration


def decoded_payload(raw: str) -> dict[str, Any]:
    payload = json.loads(raw)
    assert isinstance(payload, dict)
    return payload


async def no_sleep(_: float) -> None:
    return None


@pytest.mark.asyncio
async def test_outbound_ping_arms_but_does_not_renew_silence_deadline() -> None:
    now = [100.0]
    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: FakeWebSocket(),
        heartbeat_interval=None,
        heartbeat_clock=lambda: now[0],
    )
    await client.connect()
    await client.ping()
    now[0] += 30
    await client.ping()
    assert client._pending_ping_since == 100.0
    with pytest.raises(asyncio.TimeoutError):
        client._check_pong_deadline()
    await client.close()
    assert client._heartbeat_task is None


@pytest.mark.asyncio
async def test_missing_client_pong_does_not_expire_while_data_arrives() -> None:
    class BusySocket(FakeWebSocket):
        def __init__(self) -> None:
            super().__init__()
            self.n = 0

        async def __anext__(self):
            self.n += 1
            if self.n > 25:
                raise StopAsyncIteration
            await asyncio.sleep(0.002)
            return '{"event_type":"last_trade_price","asset_id":"a"}'

    ws = BusySocket()

    async def connect_factory(_):
        return ws

    client = AsyncMarketWebSocketClient(["a"], connect_factory=connect_factory,
        heartbeat_interval=0.01, pong_timeout_seconds=0.02)
    seen = []
    async with client:
        async for message in client.iter_messages(reconnect=False):
            seen.append(message)
    assert len(seen) == 25
    assert client._heartbeat_error is None
    assert client._heartbeat_task is None


@pytest.mark.asyncio
async def test_queued_pong_survives_reader_stall_past_deadline() -> None:
    class StallSocket(FakeWebSocket):
        def __init__(self) -> None:
            super().__init__()
            self.responses: asyncio.Queue[Any] = asyncio.Queue()
            self.responses.put_nowait(
                json.dumps({"event_type": "last_trade_price", "asset_id": "a"})
            )

        async def send(self, payload: str) -> None:
            await super().send(payload)
            if payload == "PING":
                self.responses.put_nowait("PONG")

        async def __anext__(self):
            return await self.responses.get()

    ws = StallSocket()

    async def connect_factory(_: str) -> StallSocket:
        return ws

    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=connect_factory,
        heartbeat_interval=0.01,
        pong_timeout_seconds=0.02,
    )
    async with client:
        agen = client.iter_messages(reconnect=False)
        first = await agen.__anext__()
        assert first["event_type"] == "last_trade_price"
        await asyncio.sleep(0.08)
        assert client._heartbeat_error is None
        assert ws.closed is False
        await ws.responses.put(
            json.dumps({"event_type": "book", "asset_id": "a", "bids": [], "asks": []})
        )
        second = await asyncio.wait_for(agen.__anext__(), timeout=1)
        assert second["event_type"] == "book"
        await agen.aclose()
    assert client._heartbeat_task is None


@pytest.mark.asyncio
async def test_pong_keeps_quiet_connection_alive_without_book_initialization() -> None:
    class ResponsiveSocket(FakeWebSocket):
        def __init__(self) -> None:
            super().__init__()
            self.deliveries: asyncio.Queue[str] = asyncio.Queue()
            self.first_receive_waiting = asyncio.Event()
            self.second_receive_waiting = asyncio.Event()
            self.first_ping_sent = asyncio.Event()
            self.second_ping_sent = asyncio.Event()
            self.receive_cancelled = asyncio.Event()
            self.receive_calls = 0
            self.ping_count = 0

        async def send(self, payload: str) -> None:
            await super().send(payload)
            if payload != "PING":
                return
            self.ping_count += 1
            if self.ping_count == 1:
                self.first_ping_sent.set()
            elif self.ping_count == 2:
                self.second_ping_sent.set()

        async def __anext__(self):
            self.receive_calls += 1
            if self.receive_calls == 1:
                self.first_receive_waiting.set()
            elif self.receive_calls == 2:
                self.second_receive_waiting.set()
            try:
                return await self.deliveries.get()
            except asyncio.CancelledError:
                self.receive_cancelled.set()
                raise

    ws = ResponsiveSocket()
    now = [100.0]
    heartbeat_waits: asyncio.Queue[tuple[float, asyncio.Event]] = asyncio.Queue()

    async def connect_factory(_):
        return ws

    async def controlled_heartbeat_sleep(delay: float) -> None:
        released = asyncio.Event()
        await heartbeat_waits.put((delay, released))
        await released.wait()

    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=connect_factory,
        heartbeat_interval=10.0,
        pong_timeout_seconds=20.0,
        heartbeat_clock=lambda: now[0],
        sleep=controlled_heartbeat_sleep,
    )
    state = MarketBookState("a")
    async with client:
        task = asyncio.create_task(client.iter_messages(reconnect=False).__anext__())

        first_delay, release_first_heartbeat = await asyncio.wait_for(
            heartbeat_waits.get(), timeout=1
        )
        await asyncio.wait_for(ws.first_receive_waiting.wait(), timeout=1)
        assert first_delay == 10.0

        now[0] = 110.0
        release_first_heartbeat.set()
        await asyncio.wait_for(ws.first_ping_sent.wait(), timeout=1)
        second_delay, release_second_heartbeat = await asyncio.wait_for(
            heartbeat_waits.get(), timeout=1
        )
        assert second_delay == 10.0
        assert client._pending_ping_since == 110.0

        await ws.deliveries.put("PONG")
        await asyncio.wait_for(ws.second_receive_waiting.wait(), timeout=1)
        assert client._pending_ping_since is None
        assert client.last_frame_sequence == 0

        now[0] = 135.0
        release_second_heartbeat.set()
        await asyncio.wait_for(ws.second_ping_sent.wait(), timeout=1)
        assert not task.done()
        assert client._heartbeat_error is None
        assert not state.initial_snapshot_received
        assert not state.book_integrity_valid
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not ws.receive_cancelled.is_set()
    assert ws.receive_cancelled.is_set()
    assert ws.closed
    assert client._heartbeat_task is None


@pytest.mark.parametrize("bids,asks", [([], []), ([], [["0.6", "5"]]), ([["0.4", "8"]], [])])
def test_initialized_one_sided_polymarket_book_is_intact_but_not_quote_valid(bids, asks):
    state = MarketBookState("a")
    state.apply_book({"asset_id": "a", "bids": bids, "asks": asks})
    assert state.book_integrity_valid
    assert not state.valid_state
    state.mark_reconnect()
    assert not state.book_integrity_valid


@pytest.mark.parametrize("bad", [[["bad", 3]], [[0.4, -1]], [[0.4, float("nan")]], [[True, 1]], "bad"])
def test_malformed_polymarket_ladders_invalidate_integrity(bad):
    state = MarketBookState("a")
    state.apply_book({"asset_id": "a", "bids": bad, "asks": []})
    assert not state.book_integrity_valid
    assert not state.valid_state


def test_market_payloads_use_asset_ids_and_custom_features() -> None:
    assert market_subscription_payload(["a1", "a1", "a2"]) == {
        "assets_ids": ["a1", "a2"],
        "type": "market",
        "custom_feature_enabled": True,
    }
    assert market_operation_payload("subscribe", "a3", custom_feature_enabled=True) == {
        "assets_ids": ["a3"],
        "operation": "subscribe",
        "custom_feature_enabled": True,
    }
    assert market_operation_payload("unsubscribe", ["a3"]) == {
        "assets_ids": ["a3"],
        "operation": "unsubscribe",
    }


def test_market_payload_rejects_malformed_polymarket_asset_ids() -> None:
    with pytest.raises(ValueError, match="too long"):
        market_subscription_payload(["1" * 152])
    with pytest.raises(ValueError, match="serialized list"):
        market_subscription_payload(['["token-yes", "token-no"]'])


def test_polymarket_apply_uses_custom_snapshot_projection() -> None:
    class CustomBook(MarketBookState):
        def snapshot(self, *, event_type=None):
            return super().snapshot(event_type=f"custom_{event_type}")

    book = CustomBook("instrument")
    assert book.apply_book({"bids": [], "asks": []}).event_type == "custom_book"


def test_polymarket_reconnect_clears_stale_book_levels() -> None:
    state = MarketBookState("asset-a")
    state.apply_book(
        {
            "asset_id": "asset-a",
            "market": "market-a",
            "bids": [{"price": "0.40", "size": "10"}],
            "asks": [{"price": "0.60", "size": "12"}],
        }
    )

    assert state.apply_tick_size_change({"new_tick_size": "0.005"}).tick_size == 0.005
    bids, asks = state.bids, state.asks
    state.mark_reconnect()

    assert state.bids is bids and state.asks is asks
    assert state.bids == {}
    assert state.asks == {}
    assert state.best_bid is None
    assert state.best_ask is None
    assert state.valid_state is False

    snapshot = state.apply_last_trade({"asset_id": "asset-a", "price": "0.50"})
    assert snapshot.best_bid is None
    assert snapshot.best_ask is None
    assert snapshot.valid_state is False
    assert snapshot.tick_size is None
    assert state.apply_tick_size_change({"new_tick_size": "0.0025"}).tick_size == 0.0025


def test_polymarket_delta_uses_exposed_ladders_until_snapshot_replaces_them() -> None:
    state = MarketBookState("a")
    message = {"bids": [["0.400", "2.000"]], "asks": [["0.600", "3.00"]]}
    original = state.apply_book(message)
    bids = state.bids
    asks = {Decimal("0.35"): Decimal("5.00")}
    state.asks = asks

    # An alias can change depth between messages. An equal absolute update
    # retains the stored key and quantity spelling.
    bids[Decimal("0.500")] = Decimal("7.000")
    snapshot = state.apply_price_change({"side": "BUY", "price": "0.4", "size": "2"}, {})
    assert state.bids is bids and state.asks is asks
    assert [(str(p), str(q)) for p, q in bids.items()] == [
        ("0.400", "2.000"), ("0.500", "7.000"),
    ]
    assert (snapshot.best_bid, snapshot.best_bid_size) == (0.5, 7.0)
    assert (snapshot.best_ask, snapshot.best_ask_size) == (0.35, 5.0)
    assert snapshot.quality_flags == ("crossed_book", "negative_spread")
    assert not snapshot.book_integrity_valid
    assert (original.best_bid, original.best_ask, original.valid_state) == (0.4, 0.6, True)

    state.apply_book(message)
    assert state.bids is not bids and state.asks is not asks
    bids.clear()
    asks.clear()
    current = state.snapshot()
    assert (current.bid_depth, current.ask_depth) == (1, 1)


def test_polymarket_price_change_hash_mismatch_invalid_until_book() -> None:
    state = MarketBookState("asset-a")
    state.apply_book(
        {
            "asset_id": "asset-a",
            "market": "market-a",
            "bids": [{"price": "0.40", "size": "10"}],
            "asks": [{"price": "0.60", "size": "12"}],
            "hash": "book-hash",
        }
    )

    mismatch = state.apply_price_change(
        {
            "asset_id": "asset-a",
            "side": "BUY",
            "price": "0.41",
            "size": "4",
            "previous_hash": "unexpected-hash",
            "hash": "delta-hash",
        },
        {"event_type": "price_change", "market": "market-a"},
    )

    assert mismatch.valid_state is False
    assert "hash_mismatch" in mismatch.quality_flags

    recovered = state.apply_book(
        {
            "asset_id": "asset-a",
            "market": "market-a",
            "bids": [{"price": "0.42", "size": "10"}],
            "asks": [{"price": "0.62", "size": "12"}],
            "hash": "fresh-book",
        }
    )

    assert recovered.valid_state is True
    assert "hash_mismatch" not in recovered.quality_flags


@pytest.mark.asyncio
async def test_client_sends_initial_dynamic_and_ping_payloads() -> None:
    fake = FakeWebSocket()

    async def connect_factory(url: str) -> FakeWebSocket:
        assert url == "wss://example/ws/market"
        return fake

    async with AsyncMarketWebSocketClient(
        ["asset-a"],
        ws_url="wss://example/ws/market",
        heartbeat_interval=None,
        connect_factory=connect_factory,
    ) as client:
        await client.subscribe(["asset-b"])
        await client.unsubscribe(["asset-a"])
        await client.ping()

    sent = [decoded_payload(raw) if raw != "PING" else raw for raw in fake.sent]
    assert sent == [
        {
            "assets_ids": ["asset-a"],
            "type": "market",
            "custom_feature_enabled": True,
        },
        {
            "assets_ids": ["asset-b"],
            "operation": "subscribe",
            "custom_feature_enabled": True,
        },
        {
            "assets_ids": ["asset-a"],
            "operation": "unsubscribe",
        },
        "PING",
    ]
    assert fake.closed is True


@pytest.mark.asyncio
async def test_default_connector_disables_protocol_keepalive(monkeypatch) -> None:
    import pmkt.exchanges.polymarket.ws as ws_module

    fake = FakeWebSocket()
    seen: dict[str, Any] = {}

    def connect(url: str, **kwargs: Any) -> FakeWebSocket:
        seen.update(url=url, **kwargs)
        return fake

    monkeypatch.setattr(ws_module.websockets, "connect", connect)
    async with ws_module.AsyncMarketWebSocketClient(
        ["asset-a"],
        ws_url="wss://example/ws/market",
        heartbeat_interval=None,
    ):
        pass

    assert seen == {
        "url": "wss://example/ws/market",
        "ping_interval": None,
        **ws_module.WS_TRANSPORT_LIMITS,
    }


@pytest.mark.asyncio
async def test_heartbeat_sends_text_ping() -> None:
    fake = FakeWebSocket()
    async with AsyncMarketWebSocketClient(
        ["asset-a"],
        heartbeat_interval=0.01,
        connect_factory=lambda _: fake,
    ):

        async def wait_for_ping():
            while "PING" not in fake.sent:
                await asyncio.sleep(0.001)

        await asyncio.wait_for(wait_for_ping(), timeout=2)

    assert "PING" in fake.sent


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        pytest.param(OSError("ping failed"), id="transport-error"),
        pytest.param(ValueError("unexpected ping failure"), id="unexpected-error"),
    ],
)
async def test_iter_messages_surfaces_heartbeat_send_failure(error: Exception) -> None:
    fake = SlowFailingPingWebSocket(error)

    async def connect_factory(_: str) -> SlowFailingPingWebSocket:
        return fake

    async def fast_sleep(_: float) -> None:
        await asyncio.sleep(0)

    async with AsyncMarketWebSocketClient(
        ["asset-a"],
        heartbeat_interval=0.01,
        connect_factory=connect_factory,
        sleep=fast_sleep,
    ) as client:
        with pytest.raises(type(error), match=str(error)):
            await client.iter_messages(reconnect=False).__anext__()

    assert fake.closed is True


@pytest.mark.asyncio
async def test_iter_messages_decodes_json_and_skips_heartbeats() -> None:
    messages = [
        "PONG",
        json.dumps({"event_type": "book", "asset_id": "a1", "bids": [], "asks": []}),
        "not-json",
        [{"event_type": "best_bid_ask", "asset_id": "a1", "best_bid": "0.4"}],
    ]
    fake = FakeWebSocket(messages)

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
    ) as client:
        seen = [message async for message in client.iter_messages(reconnect=False)]

    assert [message["event_type"] for message in seen] == ["book", "best_bid_ask"]


@pytest.mark.parametrize(
    ("raw", "token"),
    [
        ("PING", "PING"),
        ("pong", "PONG"),
        (" PING\n", "PING"),
        (b"PONG", "PONG"),
        ('{"event_type":"book"}', None),
    ],
)
def test_application_heartbeat_token_normalizes_control_frames(
    raw: Any, token: str | None
) -> None:
    assert application_heartbeat_token(raw) == token


@pytest.mark.asyncio
async def test_iter_messages_answers_venue_ping_immediately() -> None:
    fake = FakeWebSocket(
        [
            "PING",
            " ping\n",
            b"PING",
            json.dumps(
                {"event_type": "book", "asset_id": "a1", "bids": [], "asks": []}
            ),
        ]
    )

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
    ) as client:
        seen = [message async for message in client.iter_messages(reconnect=False)]

    assert [message["event_type"] for message in seen] == ["book"]
    assert fake.sent.count("PONG") == 3


@pytest.mark.asyncio
async def test_iter_messages_clears_pong_deadline_for_padded_pong() -> None:
    now = [100.0]
    fake = FakeWebSocket([" PONG\n"])

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    client = AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        heartbeat_clock=lambda: now[0],
        connect_factory=connect_factory,
    )
    await client.connect()
    client._pending_ping_since = 100.0
    now[0] += 19
    async for _ in client.iter_messages(reconnect=False):
        break
    assert client._pending_ping_since is None
    client._check_pong_deadline()
    await client.close()


@pytest.mark.asyncio
async def test_iter_messages_reconnects_and_resubscribes_after_disconnect() -> None:
    first = FakeWebSocket([OSError("connection dropped")])
    second = FakeWebSocket(
        [json.dumps({"event_type": "book", "asset_id": "a1", "bids": [], "asks": []})]
    )
    sockets = deque([first, second])
    sleeps: list[float] = []

    async def connect_factory(_: str) -> FakeWebSocket:
        return sockets.popleft()

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
        sleep=record_sleep,
    ) as client:
        message = await client.iter_messages(
            max_reconnects=1,
            reconnect_backoff=0.25,
        ).__anext__()

    assert message["event_type"] == "book"
    assert sleeps == [0.25]
    assert first.closed is True
    assert [decoded_payload(raw) for raw in first.sent] == [
        {
            "assets_ids": ["a1"],
            "type": "market",
            "custom_feature_enabled": True,
        }
    ]
    assert [decoded_payload(raw) for raw in second.sent] == [
        {
            "assets_ids": ["a1"],
            "type": "market",
            "custom_feature_enabled": True,
        }
    ]


@pytest.mark.asyncio
async def test_iter_messages_reconnects_after_clean_remote_close() -> None:
    first = FakeWebSocket()
    second = FakeWebSocket(
        [json.dumps({"event_type": "book", "asset_id": "a1", "bids": [], "asks": []})]
    )
    sockets = deque([first, second])
    reconnects = 0

    async def connect_factory(_: str) -> FakeWebSocket:
        return sockets.popleft()

    def mark_reconnect() -> None:
        nonlocal reconnects
        reconnects += 1

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
        sleep=no_sleep,
    ) as client:
        message = await client.iter_messages(
            max_reconnects=1,
            on_reconnect=mark_reconnect,
        ).__anext__()

    assert message["event_type"] == "book"
    assert reconnects == 1
    assert first.closed is True


@pytest.mark.asyncio
async def test_clean_remote_close_fails_when_reconnect_budget_is_exhausted() -> None:
    fake = FakeWebSocket()

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
    ) as client:
        with pytest.raises(ConnectionError, match="reconnect budget"):
            await client.iter_messages(
                max_reconnects=0,
                fail_on_clean_close_exhausted=True,
            ).__anext__()


@pytest.mark.asyncio
async def test_iter_messages_reconnects_after_windows_resume_reading_race(
    monkeypatch,
) -> None:
    import pmkt.exchanges.polymarket.ws as ws_module

    monkeypatch.setattr(ws_module, "is_transport_teardown_race", lambda _: True)
    first = FakeWebSocket(
        [AttributeError("'NoneType' object has no attribute 'resume_reading'")]
    )
    second = FakeWebSocket(
        [json.dumps({"event_type": "book", "asset_id": "a1", "bids": [], "asks": []})]
    )
    sockets = deque([first, second])

    async def connect_factory(_: str) -> FakeWebSocket:
        return sockets.popleft()

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
        sleep=no_sleep,
    ) as client:
        message = await client.iter_messages(max_reconnects=1).__anext__()

    assert message["event_type"] == "book"
    assert first.closed is True


@pytest.mark.asyncio
async def test_iter_messages_surfaces_unrelated_attribute_error() -> None:
    fake = FakeWebSocket([AttributeError("application bug")])

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    async with AsyncMarketWebSocketClient(
        ["a1"],
        heartbeat_interval=None,
        connect_factory=connect_factory,
        sleep=no_sleep,
    ) as client:
        with pytest.raises(AttributeError, match="application bug"):
            await client.iter_messages(max_reconnects=1).__anext__()


@pytest.mark.asyncio
async def test_collect_market_snapshots_applies_book_and_price_changes() -> None:
    messages = [
        json.dumps(
            {
                "event_type": "book",
                "asset_id": "a1",
                "market": "0xabc",
                "bids": [{"price": "0.48", "size": "30"}],
                "asks": [{"price": "0.52", "size": "20"}],
                "timestamp": "1766789469000",
                "tick_size": "0.005",
            }
        ),
        json.dumps(
            {
                "event_type": "price_change",
                "market": "0xabc",
                "timestamp": "1766789470000",
                "price_changes": [
                    {
                        "asset_id": "a1",
                        "price": "0.49",
                        "size": "10",
                        "side": "BUY",
                        "best_bid": "0.49",
                        "best_ask": "0.52",
                    },
                    {
                        "asset_id": "a1",
                        "price": "0.52",
                        "size": "0",
                        "side": "SELL",
                        "best_bid": "0.49",
                        "best_ask": "0.53",
                    },
                ],
            }
        ),
        json.dumps(
            {
                "event_type": "last_trade_price",
                "asset_id": "a1",
                "market": "0xabc",
                "price": "0.50",
                "size": "5",
                "side": "BUY",
                "timestamp": "1766789471000",
            }
        ),
        json.dumps({"event_type": "tick_size_change", "asset_id": "a1",
                    "new_tick_size": "0.0025", "timestamp": "1766789472000"}),
        '{"event_type":"tick_size_change","asset_id":"a1","new_tick_size":1.00000000000000001}',
    ]
    fake = FakeWebSocket(messages)

    async def connect_factory(_: str) -> FakeWebSocket:
        return fake

    snapshots = await collect_market_snapshots(
        ["a1"],
        max_updates=4,
        timeout_seconds=1,
        heartbeat_interval=None,
        reconnect_attempts=0,
        connect_factory=connect_factory,
    )

    assert len(snapshots) == 4
    assert snapshots[0]["event_type"] == "book"
    assert snapshots[0]["best_bid"] == 0.48
    assert snapshots[0]["best_ask"] == 0.52
    assert snapshots[0]["valid_state"] is True
    assert snapshots[0]["quality_flags"] == []
    assert snapshots[1]["best_bid"] == 0.49
    assert snapshots[1]["best_ask"] is None
    assert "empty_ask" in snapshots[1]["quality_flags"]
    assert snapshots[0]["tick_size"] == 0.005
    assert snapshots[2]["event_type"] == "tick_size_change"
    assert snapshots[2]["tick_size"] == 0.0025
    assert snapshots[2]["timestamp"] == snapshots[1]["timestamp"]
    assert snapshots[2]["tick_observation"]["source_timestamp"] == "1766789472000"
    assert snapshots[3]["tick_size"] is None
    assert snapshots[3]["tick_observation"]["status"] == "invalid"
    assert json.loads(json.dumps(snapshots[3]))["tick_observation"]["raw_value"] == "1.00000000000000001"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wire_timestamp", "seconds", "utc"),
    [
        ("1766789469000.5", 1766789469.0005, "2025-12-26T22:51:09.000500+00:00"),
        ("1.7667894690005e12", 1766789469.0005, "2025-12-26T22:51:09.000500+00:00"),
        ("1766789469000", 1766789469.0, "2025-12-26T22:51:09+00:00"),
        ('"1766789469000"', 1766789469.0, "2025-12-26T22:51:09+00:00"),
        ('"1766789469000.5"', 1766789469.0005, "2025-12-26T22:51:09.000500+00:00"),
        ("true", None, None),
        ("NaN", None, None),
        ("Infinity", None, None),
        ("-Infinity", None, None),
        ("1e1000", None, None),
        ("1" + "0" * 400, None, None),
        ("253402300800000", None, None),
    ],
)
async def test_collect_market_snapshots_normalizes_polymarket_book_epoch(wire_timestamp, seconds, utc):
    book = (
        '{"event_type":"book","asset_id":"a1","market":"m",'
        '"bids":[[0.4,10]],"asks":[[0.6,10]],'
        f'"timestamp":{wire_timestamp}}}'
    )
    [snapshot] = await collect_market_snapshots(
        ["a1"], max_updates=1, heartbeat_interval=None, reconnect_attempts=0,
        connect_factory=lambda _: FakeWebSocket([book]),
    )
    assert snapshot["best_bid"] == 0.4
    assert snapshot["timestamp_seconds"] == seconds
    assert snapshot["datetime_utc"] == utc


@pytest.mark.asyncio
@pytest.mark.parametrize("tick_before_book", [False, True])
async def test_collect_market_snapshots_ignores_conflicting_tick_market(tick_before_book):
    book = {
        "event_type": "book", "asset_id": "a1", "market": "m",
        "bids": [["0.4", "10"]], "asks": [["0.6", "10"]],
    }
    wrong_tick = {
        "event_type": "tick_size_change", "asset_id": "a1", "market": "other",
        "new_tick_size": "0.001",
    }
    messages = (
        [wrong_tick, book] if tick_before_book
        else [{**book, "tick_size": "0.01"}, wrong_tick, book]
    )
    snapshots = await collect_market_snapshots(
        ["a1"], max_updates=len(messages), heartbeat_interval=None, reconnect_attempts=0,
        connect_factory=lambda _: FakeWebSocket([json.dumps(message) for message in messages]),
    )
    assert [snapshot["event_type"] for snapshot in snapshots] == ["book"] * (len(messages) - 1)
    assert all(snapshot["market"] == "m" for snapshot in snapshots)
    assert all(snapshot["valid_state"] and snapshot["book_integrity_valid"] for snapshot in snapshots)
    expected_tick = None if tick_before_book else 0.01
    assert all(snapshot["tick_size"] == expected_tick for snapshot in snapshots)
    if tick_before_book:
        assert snapshots[0]["tick_observation"] is None


def test_apply_market_message_never_carries_tick_to_a_different_market():
    states = {"a1": MarketBookState("a1")}
    book = {
        "event_type": "book", "asset_id": "a1", "market": "m",
        "bids": [["0.4", "10"]], "asks": [["0.6", "10"]],
    }
    apply_market_message(states, book)
    [tick] = apply_market_message(states, {
        "event_type": "tick_size_change", "asset_id": "a1", "market": "m",
        "new_tick_size": "0.001",
    })
    assert tick.tick_size == 0.001

    [next_book] = apply_market_message(states, {**book, "market": "other"})
    assert next_book.market == "other" and next_book.book_integrity_valid
    assert next_book.tick_size is None and next_book.tick_observation is None


def test_apply_market_message_never_carries_minimum_order_size_to_a_different_market():
    states = {"a1": MarketBookState("a1")}
    base = {
        "event_type": "book", "asset_id": "a1",
        "bids": [["0.4", "10"]], "asks": [["0.6", "10"]],
    }
    [first] = apply_market_message(states, {
        **base, "market": "first", "timestamp": "1000",
        "tick_size": "0.01", "min_order_size": "5",
    })
    assert first.minimum_order_size == 5.0
    assert first.minimum_order_size_observation is not None
    assert first.minimum_order_size_observation.status == "valid"
    assert first.minimum_order_size_observation.source_timestamp == "1000"

    [same_market] = apply_market_message(states, {
        **base, "market": "first", "timestamp": "1500",
    })
    assert same_market.minimum_order_size == 5.0
    assert same_market.minimum_order_size_observation is not None
    assert same_market.minimum_order_size_observation.source_timestamp == "1000"

    [rebound] = apply_market_message(states, {
        **base, "market": "other", "timestamp": "2000",
    })
    assert rebound.market == "other" and rebound.valid_state and rebound.book_integrity_valid
    assert rebound.tick_size is None and rebound.tick_observation is None
    assert rebound.minimum_order_size is None
    assert rebound.minimum_order_size_observation is None

    [recovered] = apply_market_message(states, {
        **base, "market": "other", "timestamp": "2500", "min_order_size": "2",
    })
    assert recovered.minimum_order_size == 2.0
    assert recovered.minimum_order_size_observation is not None
    assert recovered.minimum_order_size_observation.status == "valid"
    assert recovered.minimum_order_size_observation.source_timestamp == "2500"

    [retained] = apply_market_message(states, {
        **base, "market": "other", "timestamp": "3000",
    })
    assert retained.minimum_order_size == 2.0
    assert retained.minimum_order_size_observation is not None
    assert retained.minimum_order_size_observation.source_timestamp == "2500"

    [replaced] = apply_market_message(states, {
        **base, "market": "third", "timestamp": "3500", "min_order_size": "7",
    })
    assert replaced.minimum_order_size == 7.0
    assert replaced.minimum_order_size_observation is not None
    assert replaced.minimum_order_size_observation.source_timestamp == "3500"

    [nulled] = apply_market_message(states, {
        **base, "market": "fourth", "timestamp": "4000", "min_order_size": None,
    })
    assert nulled.market == "fourth" and nulled.minimum_order_size is None
    assert (
        nulled.minimum_order_size_observation is None
        or nulled.minimum_order_size_observation.status != "valid"
    )


@pytest.mark.asyncio
async def test_collect_market_snapshots_never_carries_minimum_order_size_to_a_different_market():
    base = {
        "event_type": "book", "asset_id": "a1",
        "bids": [["0.4", "10"]], "asks": [["0.6", "10"]],
    }
    messages = [
        {
            **base, "market": "first", "timestamp": "1000",
            "tick_size": "0.01", "min_order_size": "5",
        },
        {**base, "market": "other", "timestamp": "2000"},
    ]
    snapshots = await collect_market_snapshots(
        ["a1"], max_updates=2, heartbeat_interval=None, reconnect_attempts=0,
        connect_factory=lambda _: FakeWebSocket([json.dumps(m) for m in messages]),
    )
    assert snapshots[0]["minimum_order_size"] == 5.0
    second = snapshots[1]
    assert second["market"] == "other" and second["valid_state"] and second["book_integrity_valid"]
    assert second["tick_size"] is None and second["tick_observation"] is None
    assert second["minimum_order_size"] is None
    assert second["minimum_order_size_observation"] is None


def test_apply_market_message_keeps_independent_asset_state() -> None:
    states = {"a1": MarketBookState("a1"), "a2": MarketBookState("a2")}
    snapshots = apply_market_message(
        states,
        {
            "event_type": "price_change",
            "market": "0xabc",
            "timestamp": "1000",
            "price_changes": [
                {"asset_id": "a1", "price": "0.2", "size": "4", "side": "BUY"},
                {"asset_id": "a2", "price": "0.8", "size": "5", "side": "SELL"},
            ],
        },
    )

    assert [snapshot.asset_id for snapshot in snapshots] == ["a1", "a2"]
    assert states["a1"].best_bid == Decimal("0.2")
    assert states["a1"].best_ask is None
    assert states["a2"].best_bid is None
    assert states["a2"].best_ask == Decimal("0.8")


def test_apply_market_message_does_not_allocate_unowned_asset_state() -> None:
    states = {"owned": MarketBookState("owned")}

    snapshots = apply_market_message(
        states,
        {
            "event_type": "price_change",
            "market": "0xabc",
            "price_changes": [
                {
                    "asset_id": "owned",
                    "price": "0.2",
                    "size": "4",
                    "side": "BUY",
                },
                {
                    "asset_id": "peer",
                    "price": "0.8",
                    "size": "5",
                    "side": "SELL",
                },
            ],
        },
        allowed_asset_ids={"owned"},
    )

    assert [snapshot.asset_id for snapshot in snapshots] == ["owned"]
    assert set(states) == {"owned"}


def test_apply_market_message_observes_tick_without_refreshing_the_ladder() -> None:
    states = {asset: MarketBookState(asset) for asset in ("a1", "a2")}

    for asset, tick in (("a1", "0.005"), ("a2", "0.0025")):
        original = apply_market_message(states, {
            "event_type": "book",
            "asset_id": asset,
            "market": "0xabc",
            "timestamp": "1000",
            "hash": "h1",
            "tick_size": tick,
            "min_order_size": "5",
            "bids": [["0.40", "10"], ["0.50", "5"]],
            "asks": [["0.60", "4"]],
        })[0]
        assert original.tick_size == float(tick)
        assert original.minimum_order_size == 5
        assert original.tick_observation.status == "valid"
        assert original.tick_observation.source_timestamp == "1000"
        assert original.tick_observation.received_monotonic_ns == states[asset].last_received_at_monotonic_ns

    zero_size = apply_market_message(
        states,
        {
            "event_type": "price_change",
            "market": "0xabc",
            "timestamp": "1100",
            "price_changes": [
                {"asset_id": "a1", "price": "0.50", "size": "0", "side": "BUY"}
            ],
        },
    )[0]
    before_tick = deepcopy(states["a1"])
    sibling = deepcopy(states["a2"])
    tick = {
        "event_type": "tick_size_change",
        "asset_id": "a1",
        "market": "0xabc",
        "new_tick_size": "0.01",
        "timestamp": "1200",
        "hash": "ignored",
    }
    assert apply_market_message(
        states, {**tick, "asset_id": "unsubscribed"}, allowed_asset_ids=states.keys(),
    ) == []
    assert set(states) == {"a1", "a2"}
    assert states["a1"] == before_tick
    [changed] = apply_market_message(states, tick, allowed_asset_ids=states.keys())

    assert zero_size.best_bid == pytest.approx(0.4)
    assert zero_size.bid_depth == 1
    assert changed.event_type == "tick_size_change"
    assert changed.tick_size == 0.01
    assert changed.valid_state and changed.book_integrity_valid
    assert changed.tick_observation.status == "valid"
    assert changed.tick_observation.source_timestamp == "1200"
    assert changed.timestamp == zero_size.timestamp == "1100"
    assert changed.last_book_hash == zero_size.last_book_hash == "h1"
    assert states["a1"].last_received_at_monotonic_ns == before_tick.last_received_at_monotonic_ns
    assert states["a1"].bids == before_tick.bids
    assert states["a1"].asks == before_tick.asks
    assert states["a2"] == sibling

    states["a1"].mark_reconnect()
    [reconnected] = apply_market_message(states, {
        "event_type": "book",
        "asset_id": "a1",
        "market": "0xabc",
        "bids": [["0.40", "10"]],
        "asks": [["0.60", "4"]],
    })
    assert reconnected.reconnect_count == 1
    assert reconnected.valid_state and reconnected.book_integrity_valid
    assert reconnected.tick_size is None and reconnected.tick_observation is None
    assert reconnected.minimum_order_size is None and reconnected.minimum_order_size_observation is None


@pytest.mark.parametrize("field", [{}, *({"new_tick_size": v} for v in (
    None, "-0.01", "0", "2", "NaN", "Infinity", "oops", {"invalid": "tick"},
))])
def test_polymarket_invalid_tick_has_separate_evidence_and_can_refresh(field) -> None:
    state = MarketBookState("a")
    depth = {"bids": [["0.4", "2"]], "asks": [["0.6", "3"]]}
    state.apply_book({**depth, "tick_size": "0.005"})
    changed = state.apply_tick_size_change({"timestamp": "2000", **field})
    assert changed.tick_size is None
    assert changed.tick_observation.status == ("invalid" if field else "missing")
    assert changed.tick_observation.raw_value == field.get("new_tick_size")
    assert changed.tick_observation.source_timestamp == "2000"
    assert changed.valid_state and changed.book_integrity_valid and not changed.quality_flags

    state.mark_reconnect()
    omitted = state.apply_book(depth)
    assert omitted.tick_size is None and omitted.tick_observation is None
    assert omitted.valid_state and omitted.book_integrity_valid
    refreshed = state.apply_book({**depth, "tick_size": "0.0025"})
    assert refreshed.tick_size == 0.0025 and refreshed.tick_observation.status == "valid"
    malformed = state.apply_book({**depth, "tick_size": "2"})
    assert malformed.tick_size is None and malformed.tick_observation.status == "invalid"
    assert malformed.valid_state and malformed.book_integrity_valid


def test_market_price_change_before_book_is_invalid() -> None:
    states = {"a1": MarketBookState("a1")}

    snapshot = apply_market_message(
        states,
        {
            "event_type": "price_change",
            "market": "0xabc",
            "price_changes": [
                {"asset_id": "a1", "price": "0.2", "size": "4", "side": "BUY"}
            ],
        },
    )[0]

    assert snapshot.valid_state is False
    assert "delta_before_snapshot" in snapshot.quality_flags
    assert "no_initial_snapshot" in snapshot.quality_flags


def test_market_crossed_book_sets_quality_flag() -> None:
    states = {"a1": MarketBookState("a1")}

    snapshot = apply_market_message(
        states,
        {
            "event_type": "book",
            "asset_id": "a1",
            "market": "0xabc",
            "bids": [["0.70", "10"]],
            "asks": [["0.60", "5"]],
        },
    )[0]

    assert snapshot.valid_state is False
    assert "crossed_book" in snapshot.quality_flags
    assert "negative_spread" in snapshot.quality_flags


@pytest.mark.parametrize(
    "message",
    [
        {
            "event_type": "last_trade_price",
            "asset_id": "a1",
            "market": "0xabc",
            "price": "0.51",
            "size": "2",
        },
        {"event_type": "new_market", "asset_id": "a1", "market": "0xabc"},
        {"event_type": "market_resolved", "market": "0xabc"},
    ],
)
def test_observation_only_messages_do_not_mutate_or_create_book_state(
    message: dict[str, object],
) -> None:
    states = {"a1": MarketBookState("a1")}
    apply_market_message(
        states,
        {
            "event_type": "book",
            "asset_id": "a1",
            "market": "0xabc",
            "bids": [["0.40", "10"]],
            "asks": [["0.60", "5"]],
        },
    )
    before = deepcopy(states["a1"])

    assert apply_market_message(states, message) == []
    assert states["a1"] == before

    empty_states: dict[str, MarketBookState] = {}
    assert apply_market_message(empty_states, message) == []
    assert empty_states == {}


def test_market_snapshot_malformed_timestamp_returns_none() -> None:
    snapshot = MarketStreamSnapshot(asset_id="a1", timestamp=[])

    assert snapshot.timestamp_seconds is None
    assert snapshot.datetime_utc is None
    assert snapshot.as_dict()["datetime_utc"] is None


def test_decode_market_messages_handles_dict_list_bytes_and_control_frames() -> None:
    assert decode_market_messages("PING") == []
    assert decode_market_messages(b"PONG") == []
    assert decode_market_messages({"event_type": "book"}) == [{"event_type": "book"}]
    assert decode_market_messages('[{"event_type":"book"}]') == [{"event_type": "book"}]
    assert decode_market_messages(b'[{"event_type":"price_change"}, "bad"]') == [
        {"event_type": "price_change"}
    ]
    assert decode_market_messages("bad-json") == []


@pytest.mark.asyncio
async def test_silent_socket_expires_even_when_sends_succeed() -> None:
    class SilentSocket(FakeWebSocket):
        async def __anext__(self):
            await asyncio.Future()

    ws = SilentSocket()
    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: ws,
        heartbeat_interval=0.01,
        pong_timeout_seconds=0.1,
    )
    async with client:
        with pytest.raises(asyncio.TimeoutError, match="heartbeat silence"):
            await asyncio.wait_for(client.iter_messages(reconnect=False).__anext__(), 2)
    assert ws.closed
    assert client._receive_task is None
    assert client._heartbeat_task is None


@pytest.mark.asyncio
async def test_bounded_receiver_backpressure_is_not_remote_silence() -> None:
    from pmkt.exchanges.ws_transport import WebSocketTransportSettings

    class BusySocket(FakeWebSocket):
        async def __anext__(self):
            return '{"event_type":"last_trade_price","asset_id":"a"}'

    ws = BusySocket()
    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: ws,
        heartbeat_interval=0.01,
        pong_timeout_seconds=0.04,
        transport_settings=WebSocketTransportSettings(max_queue_frames=2),
    )
    async with client:
        iterator = client.iter_messages(reconnect=False)
        await iterator.__anext__()
        await asyncio.sleep(0.12)
        assert client._frames.qsize() == 2
        assert client._receive_blocked
        assert client._heartbeat_error is None
        assert not ws.closed
        await iterator.aclose()
    assert client._receive_task is None


@pytest.mark.asyncio
async def test_event_loop_stall_grants_receiver_time_to_drain_pong() -> None:
    import time

    class ReplySocket(FakeWebSocket):
        def __init__(self):
            super().__init__()
            self.responses = asyncio.Queue()

        async def send(self, payload):
            await super().send(payload)
            if payload == "PING":
                self.responses.put_nowait("PONG")

        async def __anext__(self):
            return await self.responses.get()

    ws = ReplySocket()
    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: ws,
        heartbeat_interval=0.01,
        pong_timeout_seconds=0.05,
    )
    async with client:
        waiter = asyncio.create_task(client.iter_messages(reconnect=False).__anext__())
        await asyncio.sleep(0.02)
        await client.ping()
        time.sleep(0.12)
        await asyncio.sleep(0.12)
        assert not ws.closed
        assert client._heartbeat_error is None
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


@pytest.mark.asyncio
async def test_heartbeat_send_preserves_concurrent_outer_cancellation():
    parent = None

    class CancellingSocket(FakeWebSocket):
        async def send(self, payload):
            if payload == "PING":
                parent.cancel()

    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: CancellingSocket(),
        heartbeat_interval=None,
    )
    async with client:
        parent = asyncio.create_task(client.ping())
        with pytest.raises(asyncio.CancelledError):
            await parent


@pytest.mark.asyncio
async def test_heartbeat_send_timeout_cancels_blocked_send():
    stopped = asyncio.Event()

    class BlockedSocket(FakeWebSocket):
        async def send(self, payload):
            if payload == "PING":
                try:
                    await asyncio.Future()
                finally:
                    stopped.set()

    client = AsyncMarketWebSocketClient(
        ["a"],
        connect_factory=lambda _: BlockedSocket(),
        heartbeat_interval=None,
        pong_timeout_seconds=0.03,
    )
    async with client:
        with pytest.raises(asyncio.TimeoutError, match="send deadline"):
            await client.ping()
    assert stopped.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_at", ["waiting", "ready"])
@pytest.mark.parametrize("next_action", ["resume", "reconnect"])
async def test_cancelled_frame_handoff_preserves_order_until_reconnect(
    monkeypatch, cancel_at, next_action
):
    class ControlledSocket(FakeWebSocket):
        def __init__(self):
            super().__init__()
            self.incoming = asyncio.Queue()

        async def __anext__(self):
            return await self.incoming.get()

    sockets = deque([ControlledSocket(), ControlledSocket()])
    first_socket, second_socket = sockets
    client = AsyncMarketWebSocketClient(
        ["a"], connect_factory=lambda _: sockets.popleft(), heartbeat_interval=None
    )
    original_wait = asyncio.wait
    waiting = asyncio.Event()
    read_task = None

    async def cancel_at_ready_handoff(futures, **kwargs):
        if asyncio.current_task() is not read_task:
            return await original_wait(futures, **kwargs)
        waiting.set()
        result = await original_wait(futures, **kwargs)
        if cancel_at == "ready":
            # Force cancellation after readiness but before the consumer can
            # deliver a frame. No wall-clock timing or copied client code.
            read_task.cancel()
            await asyncio.sleep(0)
        return result

    monkeypatch.setattr(asyncio, "wait", cancel_at_ready_handoff)
    async with client:
        interrupted = client.iter_messages(reconnect=False)
        read_task = asyncio.create_task(interrupted.__anext__())
        await asyncio.wait_for(waiting.wait(), timeout=1)
        receiver = client._receive_task
        if cancel_at == "waiting":
            read_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await read_task
        for marker in ("A", "B"):
            first_socket.incoming.put_nowait(json.dumps({"marker": marker}))
        if cancel_at == "ready":
            with pytest.raises(asyncio.CancelledError):
                await read_task
        assert client.is_connected
        assert client._receive_task is receiver
        assert not receiver.done()
        assert client.last_frame_sequence == 0
        await interrupted.aclose()

        if next_action == "reconnect":
            await client.reconnect()
            assert first_socket.closed
            assert receiver.done()
            second_socket.incoming.put_nowait(json.dumps({"marker": "C"}))
            expected = ("C",)
        else:
            expected = ("A", "B")
        resumed = client.iter_messages(reconnect=False)
        for marker in expected:
            message = await asyncio.wait_for(resumed.__anext__(), timeout=1)
            assert message["marker"] == marker
        await resumed.aclose()
    assert client._receive_task is None
    assert client._heartbeat_task is None
