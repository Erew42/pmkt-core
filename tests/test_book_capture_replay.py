from __future__ import annotations

import errno
import gzip
import hashlib
import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from threading import Event

import pytest
from typer.testing import CliRunner

from pmkt import _native
from pmkt.cli.app import app
from pmkt.streaming import BookFrameObservation, NonblockingCaptureSink, RawCaptureReplay, ReplayGap
from pmkt.streaming.raw_capture import ChunkWriter
from pmkt.streaming.raw_reader import ChunkGap, ManagedRawFrame, RawCaptureError, inspect_session, read_session
from test_managed_feed import Connections, ack, delta, feed, snapshot, until


def _inspect(path):
    result = CliRunner().invoke(app, ["inspect-raw-capture", str(path)])
    return result.exit_code, result.output


def _seed(writer, venue, *, command=19, yes=True):
    if venue == "polymarket":
        value = {"type": "market", "assets_ids": ["a", "b"]}
    else:
        value = {"id": command, "cmd": "subscribe", "params": {
            "channels": ["orderbook_delta"], "market_tickers": ["a", "b"], "use_yes_price": yes,
        }}
        if command is None:
            del value["id"]
    writer.write("subscription", json.dumps(value), 1, "sent")


def _ack(command):
    return {"type": "subscribed", "id": command, "msg": {"channel": "orderbook_delta", "sid": 7}}


@pytest.mark.parametrize("damage", ["hash", "truncated_gzip", "orphan"])
def test_python_inspector_exit_statuses_and_replay_invalidation(tmp_path, monkeypatch, damage):
    def native_called(*args):
        pytest.fail("the inspector should only use the Python verifier")

    monkeypatch.setattr(_native, "inspect_raw_capture", native_called, raising=False)
    writer = ChunkWriter(tmp_path, "id", "polymarket", "p", gzip_level=6)
    _seed(writer, "polymarket")
    writer.write("text", json.dumps(snapshot("polymarket")), 1)
    writer.seal()
    writer.write("text", json.dumps(delta("polymarket")), 1)
    writer.seal()
    chunk = tmp_path / "chunk_000002.jsonl.gz"
    manifest = chunk.with_name(chunk.name + ".manifest.json")
    if damage == "orphan":
        manifest.unlink()
        (tmp_path / "chunk_000003.jsonl.gz.part").write_bytes(b"not sealed")
        status, output = _inspect(tmp_path)
        assert status == 3
        assert json.loads(output)["incomplete_files"] == [chunk.name, "chunk_000003.jsonl.gz.part"]
    elif damage == "hash":
        value = json.loads(manifest.read_text())
        manifest.write_text(json.dumps({**value, "sha256": "0" * 64}))
    else:
        data = chunk.read_bytes()[:-7]
        chunk.write_bytes(data)
        value = json.loads(manifest.read_text())
        manifest.write_text(json.dumps({**value, "sha256": hashlib.sha256(data).hexdigest(),
                                        "size_bytes": len(data)}))
    replay = RawCaptureReplay(tmp_path)
    steps = iter(replay)
    next(steps)
    next(steps)
    assert replay.book("0", "a") is not None
    if damage == "orphan":
        assert list(steps) == [ReplayGap("incomplete_session")]
    else:
        status, output = _inspect(tmp_path)
        assert status == 1
        assert ("sha256 mismatch" if damage == "hash" else "cannot read compressed envelopes") in output
        with pytest.raises(RawCaptureError):
            list(steps)
    assert replay.book("0", "a") is None


def test_polymarket_batches_missing_chunk_and_mixed_generations(tmp_path):
    venue = "polymarket"
    writer = ChunkWriter(tmp_path, "id", venue, "p")
    _seed(writer, venue)
    batch = json.dumps([snapshot(venue), delta(venue)], indent=2)
    writer.write("text", batch, 1)
    writer.seal()
    writer.write("text", "[]", 1)
    writer.seal()
    writer.write("text", json.dumps(delta(venue)), 1)
    writer.write("text", json.dumps(snapshot(venue)), 1)
    writer.write("text", json.dumps(delta(venue)), 2)
    writer.write("text", json.dumps(snapshot(venue, "b")), 2)
    writer.seal()
    for path in tmp_path.glob("chunk_000002.*"):
        path.unlink()
    replay = RawCaptureReplay(tmp_path)
    steps = iter(replay)
    next(steps)
    assert next(steps).payload_raw == batch
    assert replay.book("0", "a")[0][0][1] == Decimal("0.30")
    assert isinstance(next(steps), ChunkGap)
    assert replay.book("0", "a") is None
    next(steps)
    assert replay.book("0", "a") is None
    next(steps)
    assert replay.book("0", "a")[0][0][1] == Decimal("0.10")
    next(steps)
    assert replay.book("0", "a") is None
    next(steps)
    assert replay.book("0", "b") is not None
    assert list(steps) == []


def test_kalshi_requires_the_recorded_ack_and_recovers_after_sequence_break(tmp_path):
    venue = "kalshi"
    writer = ChunkWriter(tmp_path, "id", venue, "k")
    _seed(writer, venue, command=19)
    writer.write("text", json.dumps(_ack(1)), 1)
    writer.write("text", json.dumps(_ack(19)), 1)
    writer.write("text", json.dumps(snapshot(venue)), 1)
    command = {"id": 39, "cmd": "subscribe", "params": {
        "channels": ["orderbook_delta"], "market_tickers": ["a", "b"], "use_yes_price": True,
    }}
    writer.write("subscription", json.dumps(command), 2, "sent")
    writer.write("text", json.dumps(_ack(39)), 2)
    writer.write("text", json.dumps(snapshot(venue)), 2)
    writer.write("text", json.dumps(delta(venue, seq=4)), 2)
    writer.write("text", json.dumps(delta(venue, seq=5)), 2)
    writer.write("text", json.dumps(snapshot(venue, seq=6)), 2)
    writer.seal()
    replay = RawCaptureReplay(tmp_path)
    books = [replay.book("0", "a") for item in replay if getattr(item, "frame_type", None) == "text"]
    assert [book is not None for book in books] == [False, False, False, False, True, False, False, True]


def _record(writer, *messages, generation=1):
    for message in messages:
        sent = "cmd" in message or "assets_ids" in message
        writer.write("subscription" if sent else "text", json.dumps(message), generation, "sent" if sent else "received")


def _usable(session):
    """Usable books after every step, also asked for before they join. Any gap fails the test."""
    replay, steps = RawCaptureReplay(session), []
    for item in replay:
        assert not isinstance(item, ReplayGap), item
        steps.append("".join(i for i in "abc" if replay.book("0", i) is not None))
    return steps


def _update(action, *tickers, command=20, sid=7):
    return {"id": command, "cmd": "update_subscription",
            "params": {"sids": [sid], "market_tickers": list(tickers), "action": action}}


def test_kalshi_market_joins_a_running_subscription(tmp_path):
    venue = "kalshi"
    writer = ChunkWriter(tmp_path, "id", venue, "k")
    _seed(writer, venue)
    _record(
        writer, _ack(19), snapshot(venue, "a", 1), snapshot(venue, "b", 2),
        _update("add_markets", "c"),
        {"type": "ok", "id": 20, "sid": 7, "seq": 3, "msg": {"market_tickers": ["a", "b", "c"]}},
        snapshot(venue, "c", 4),
        _update("add_markets", "c", command=21, sid=8),
        {"type": "ok", "id": 21, "sid": 8, "seq": 1, "msg": {"market_tickers": ["a", "b", "c"]}},
        delta(venue, "a", 5),
    )
    writer.seal()
    assert _usable(tmp_path) == ["", "", "a", "ab", "ab", "ab", "abc", "abc", "abc", "abc"]


def test_replay_rejects_added_kalshi_markets_on_another_price_basis(tmp_path):
    venue = "kalshi"
    writer = ChunkWriter(tmp_path, "id", venue, "k")
    _seed(writer, venue)
    update = _update("add_markets", "c")
    update["params"]["use_yes_price"] = False
    _record(
        writer, _ack(19), snapshot(venue, "a", 1), snapshot(venue, "b", 2), update,
        {"type": "ok", "id": 20, "sid": 7, "seq": 3, "msg": {"market_tickers": ["a", "b", "c"]}},
        snapshot(venue, "c", 4),
    )
    writer.seal()
    replay = RawCaptureReplay(tmp_path)
    assert ReplayGap("unsupported_kalshi_price_mode", "0") in list(replay)
    assert [replay.book("0", i) for i in "abc"] == [None, None, None]


def test_replay_rejects_a_market_removed_from_a_running_subscription(tmp_path):
    writer = ChunkWriter(tmp_path, "id", "kalshi", "k")
    _seed(writer, "kalshi")
    _record(writer, _ack(19), snapshot("kalshi"), _update("delete_markets", "a"))
    writer.seal()
    with pytest.raises(RawCaptureError, match="delete_markets"):
        list(RawCaptureReplay(tmp_path))


def test_polymarket_subscription_sent_in_parts_keeps_earlier_books(tmp_path):
    venue = "polymarket"
    writer = ChunkWriter(tmp_path, "id", venue, "p")
    _record(
        writer, {"type": "market", "assets_ids": ["a"]}, snapshot(venue, "a"),
        {"operation": "subscribe", "assets_ids": ["b"]}, delta(venue, "a"), snapshot(venue, "b"),
        {"operation": "subscribe", "assets_ids": ["c"]}, snapshot(venue, "c"),
    )
    writer.seal()
    assert _usable(tmp_path) == ["", "a", "a", "a", "ab", "ab", "abc"]


@pytest.mark.parametrize("recorder", [{}, {"recorder": "pmkt-capture-record 0.1.0"}])
def test_only_the_rust_recorder_has_judged_silence_already(tmp_path, recorder):
    venue = "polymarket"
    (tmp_path / "PROVENANCE.json").write_text(json.dumps(
        {"capture_format": "managed_book.v1", "venue": venue, "recording_id": "id", **recorder}
    ))
    writer = ChunkWriter(tmp_path, "id", venue, "managed_book")
    # No PONG arrives, but the socket is alive.
    messages = [{"type": "market", "assets_ids": ["a"]}, *[snapshot(venue, "a")] * 3]
    for second, message in zip((0, 1, 20, 40), messages):
        sent = "assets_ids" in message
        writer.write(
            "subscription" if sent else "text", json.dumps(message), 1, "sent" if sent else "received",
            shard_id="0", recv_ts_ns=second * 10**9, recv_mono_ns=second * 10**9,
        )
    writer.seal()
    replay = RawCaptureReplay(tmp_path)
    usable = [replay.book("0", "a") is not None for item in replay if not isinstance(item, ReplayGap)]
    assert usable == [False, True, True, bool(recorder)]


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_reconnect_with_a_new_market_list_starts_from_its_own_books(tmp_path, venue):
    writer = ChunkWriter(tmp_path, "id", venue, "x")
    _seed(writer, venue)
    _record(writer, *([_ack(19)] if venue == "kalshi" else []), snapshot(venue, "a", 1), snapshot(venue, "b", 2))
    if venue == "kalshi":
        _record(writer, {"id": 30, "cmd": "subscribe", "params": {
            "channels": ["orderbook_delta"], "market_tickers": ["b", "c"], "use_yes_price": True,
        }}, _ack(30), generation=2)
    else:
        _record(writer, {"type": "market", "assets_ids": ["b", "c"]}, generation=2)
    _record(writer, snapshot(venue, "b", 1), snapshot(venue, "c", 2), generation=2)
    writer.seal()
    assert _usable(tmp_path)[-5:] == (["ab", "", "", "b", "bc"] if venue == "kalshi" else ["a", "ab", "", "b", "bc"])


@pytest.mark.parametrize(("command", "yes", "gap"), [
    (19, False, "unsupported_kalshi_price_mode"),
    (None, True, "missing_kalshi_command_id"),
])
def test_replay_exposes_insufficient_kalshi_subscription_evidence(tmp_path, command, yes, gap):
    writer = ChunkWriter(tmp_path, "id", "kalshi", "k")
    _seed(writer, "kalshi", command=command, yes=yes)
    writer.write("text", json.dumps(_ack(19)), 1)
    writer.write("text", json.dumps(snapshot("kalshi")), 1)
    writer.seal()
    replay = RawCaptureReplay(tmp_path)
    assert ReplayGap(gap, "0") in list(replay)
    assert replay.book("0", "a") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
async def test_live_feed_records_shards_exact_clocks_and_quiet_books(tmp_path, venue):
    path = tmp_path / "capture"
    sink = NonblockingCaptureSink(path, venue=venue)
    connections = Connections()
    observed = []

    def observe(item: BookFrameObservation):
        observed.append(item)
        sink(item)

    try:
        async with feed(venue, connections, instruments=("a", "b"), shard_size=1,
                        frame_observer=observe, liveness_timeout=0.1) as live:
            await until(lambda: len(connections.sockets) == 2 and all(s.sent for s in connections.sockets))
            for shard_id, instrument in enumerate(("a", "b")):
                sock = connections.sockets[shard_id]
                if venue == "kalshi":
                    ack(sock)
                sock.put(snapshot(venue, instrument))
            await until(lambda: all(live.book(i) is not None for i in ("a", "b")))
            await until(lambda: any(o.kind == "heartbeat" for o in observed))
            assert live.frame_sink_errors == 0
    finally:
        await sink.close()
    raw = list(read_session(path))
    assert [(r.shard_id, r.recv_ts_ns, r.received_monotonic_ns) for r in raw] == [
        (o.shard_id, o.recv_ts_ns, o.recv_mono_ns) for o in observed
    ]
    assert all(isinstance(r, ManagedRawFrame) for r in raw)
    assert {r.recording_id for r in raw} == {sink.recording_id}
    if venue == "kalshi":
        for r in raw:
            if r.frame_type == "connected":
                command = json.loads(connections.sockets[int(r.shard_id)].sent[0])
                actual = json.loads(r.payload_raw)
                assert actual["command_id"] == command["id"]
                assert actual["use_yes_price"] is command["params"]["use_yes_price"] is True
    replay = RawCaptureReplay(path)
    seen = []
    for item in replay:
        if getattr(item, "frame_type", None) in {"heartbeat", "text"}:
            seen.append((replay.book("0", "a"), replay.book("1", "b")))
    assert any(all(pair) for pair in seen)
    assert replay.book("0", "a") is replay.book("1", "b") is None
    assert _inspect(path)[0] == 0


@pytest.mark.asyncio
async def test_queue_overflow_keeps_the_live_book_and_persists_a_tail_gap(tmp_path, monkeypatch):
    entered, release = Event(), Event()
    original = ChunkWriter.write

    def slow_write(writer, *args, **kwargs):
        entered.set()
        if not release.wait(5):
            raise TimeoutError("test did not release the writer")
        return original(writer, *args, **kwargs)

    monkeypatch.setattr(ChunkWriter, "write", slow_write)
    path = tmp_path / "capture"
    sink = NonblockingCaptureSink(path, venue="polymarket", queue_size=1)
    connections = Connections()
    try:
        async with feed("polymarket", connections, frame_observer=sink, liveness_timeout=2) as live:
            await until(lambda: entered.is_set() and connections.sockets and connections.sockets[0].sent)
            connections.sockets[0].put(snapshot("polymarket"))
            await until(lambda: live.book("a") is not None)
            assert sink.queue_drops > 0 and live.frame_sink_errors == 0
            assert len(connections.sockets) == 1
    finally:
        release.set()
        await sink.close()
    state = json.loads((path / "FINAL.json").read_text())
    assert state["errors"] == 0
    assert state["dropped_frames_total"] == state["queue_drops"] == sink.queue_drops
    gaps = [frame for frame in read_session(path) if frame.frame_type == "queue_gap"]
    assert sum(json.loads(frame.payload_raw)["dropped_frames"] for frame in gaps) == sink.queue_drops
    assert gaps[-1].local_frame_seq == inspect_session(path)["frame_count"]
    assert _inspect(path)[0] == 3


@pytest.mark.asyncio
async def test_enospc_keeps_trading_and_leaves_prior_seals_and_partial_file(tmp_path, monkeypatch):
    original = ChunkWriter.write

    def failed_write(writer, kind, payload, *args, **kwargs):
        original(writer, kind, payload, *args, **kwargs)
        if kind == "text" and "price_change" in payload:
            raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(ChunkWriter, "write", failed_write)
    path = tmp_path / "capture"
    sink = NonblockingCaptureSink(path, venue="polymarket", chunk_seconds=0.03)
    connections = Connections()
    try:
        async with feed("polymarket", connections, frame_observer=sink, probe_interval=0.4,
                        liveness_timeout=2) as live:
            await until(lambda: connections.sockets and connections.sockets[0].sent)
            sock = connections.sockets[0]
            sock.put(snapshot("polymarket"))
            await until(lambda: any("book" in frame.payload_raw and frame.frame_type == "text"
                                    for frame in read_session(path)))
            sock.put(delta("polymarket"))
            await until(lambda: sink.last_error and live.book("a").bids[0][1] == Decimal("0.30"))
            assert len(connections.sockets) == 1 and live.frame_sink_errors == 0
    finally:
        await sink.close()
    state = json.loads((path / "FINAL.json").read_text())
    assert state["partial"] and state["errors"] == 1 and "disk full" in state["last_error"]
    assert state["dropped_frames_total"] == sink.dropped_frames_total >= 1
    status, output = _inspect(path)
    assert status == 3
    assert "CAPTURE_OPEN.part" in json.loads(output)["incomplete_files"]
    assert list(path.glob("chunk_*.pmktpack.part"))


@pytest.mark.asyncio
async def test_managed_final_inventory_flags_a_missing_suffix(tmp_path):
    path = tmp_path / "capture"
    sink = NonblockingCaptureSink(path, venue="polymarket", chunk_seconds=0.01)
    kind, wire = "frame", b"[]"
    try:
        sink(BookFrameObservation("polymarket", "0", 1, 1, 1, kind, wire))
        await until(lambda: (path / "chunk_000001.pmktpack.manifest.json").exists())
        sink(BookFrameObservation("polymarket", "0", 1, 2, 2, kind, wire))
    finally:
        await sink.close()
    assert _inspect(path)[0] == 0
    for file in path.glob("chunk_000002.*"):
        file.unlink()
    assert _inspect(path)[0] == 3
    assert inspect_session(path)["incomplete_files"] == ["FINAL.json"]
    assert list(RawCaptureReplay(path))[-1] == ReplayGap("incomplete_session")


def test_crashed_worker_session_is_inspectable_without_a_final_file(tmp_path):
    path = tmp_path / "crashed"
    code = """
import os, sys, time
from pathlib import Path
from pmkt.streaming import BookFrameObservation, NonblockingCaptureSink
path = Path(sys.argv[1])
sink = NonblockingCaptureSink(path, venue='polymarket', chunk_seconds=0.01)
sink(BookFrameObservation('polymarket', '0', 1, time.time_ns(), time.monotonic_ns(), 'frame', b'[]'))
deadline = time.monotonic() + 5
while not list(path.glob('*.manifest.json')):
    if time.monotonic() > deadline:
        raise RuntimeError(sink.last_error)
    time.sleep(0.01)
os._exit(12)
"""
    assert subprocess.run([sys.executable, "-c", code, str(path)], timeout=8).returncode == 12
    assert not (path / "FINAL.json").exists()
    assert _inspect(path)[0] == 3
    assert "CAPTURE_OPEN.part" in inspect_session(path)["incomplete_files"]


def _legacy_file(path, frames, *, truncated=False):
    data = b"".join(
        b'{"t":%d,"m":%d,"s":"0","g":%d,"f":%s}\n' %
        (1700000000000000000 + mono, mono, generation, raw)
        for mono, generation, raw in frames
    )
    compressed = gzip.compress(data)
    path.write_bytes(compressed[:-7] if truncated else compressed)


def test_legacy_replay_preserves_numeric_tokens_and_invalidates_duplicate_and_unclean_hours(tmp_path):
    (tmp_path / "subscriptions.json").write_text(json.dumps({
        "venue": "kalshi", "run_id": "mtp", "shards": {"0": ["a"]},
    }))
    wire_ack = json.dumps(_ack(1)).encode()
    wire_snapshot = json.dumps(snapshot("kalshi")).encode().replace(b'"0.1234567890123456789"',
                                                                   b"0.1234567890123456789")
    wire_delta = json.dumps(delta("kalshi")).encode()
    _legacy_file(tmp_path / "20231114T22Z.jsonl.gz", [(1, 1, wire_ack), (2, 1, wire_snapshot)])
    _legacy_file(tmp_path / "20231114T22Z-1700000000000000009.jsonl.gz", [(3, 1, wire_delta)])
    _legacy_file(tmp_path / "20231114T23Z-1700000000000000010.unclean.jsonl.gz",
                 [(4, 1, wire_ack), (5, 1, wire_snapshot)], truncated=True)
    replay = RawCaptureReplay(tmp_path)
    results = []
    for item in replay:
        book = replay.book("0", "a")
        results.append((item, book and book[0][0][0]))
    assert results[1][0].payload_raw.encode() == wire_snapshot
    assert results[1][0].recv_ts_ns == 1700000000000000002
    assert results[1][1] == Decimal("0.1234567890123456789")
    assert results[2] == (ReplayGap("duplicate_legacy_hour"), None)
    assert results[3][1] is None  # The second tape has no ack, even though its generation matches.
    assert (ReplayGap("unsealed_legacy_file"), None) in results
    assert results[-2][1] == Decimal("0.1234567890123456789")
    assert results[-1] == (ReplayGap("unclean_legacy_tail"), None)


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_replay_reads_original_sample_bytes_in_a_verified_seal(tmp_path, venue):
    sample = Path(__file__).parent / "fixtures" / "raw_capture" / f"{venue}_00.jsonl.gz"
    compressed = sample.read_bytes()
    rows = [json.loads(line) for line in gzip.decompress(compressed).splitlines()]
    chunk = tmp_path / "chunk_000001.jsonl.gz"
    chunk.write_bytes(compressed)
    chunk.with_name(chunk.name + ".manifest.json").write_text(json.dumps({
        "schema": f"{venue}.public_raw_chunk.v1", "venue": venue,
        "recording_id": rows[0]["recording_id"], "filename": chunk.name,
        "size_bytes": len(compressed), "sha256": hashlib.sha256(compressed).hexdigest(),
        "first_frame_seq": 1, "last_frame_seq": len(rows), "frame_count": len(rows),
        "previous_chunk_sha256": None,
    }))
    items = list(RawCaptureReplay(tmp_path))
    assert [frame.payload_raw for frame in items] == [row["payload_raw"] for row in rows]
    assert inspect_session(tmp_path)["frame_count"] == len(rows)


@pytest.mark.asyncio
async def test_replay_advances_quiet_shard_clock_and_keeps_snapshot_request_barrier(tmp_path):
    session = tmp_path / "session"
    sink = NonblockingCaptureSink(session, venue="polymarket")
    try:
        sink(BookFrameObservation("polymarket", "0", 1, 10, 10, "connected",
                                  {"instruments": ["a"], "liveness_ns": 100, "snapshot_ns": 50}))
        sink(BookFrameObservation("polymarket", "1", 1, 10, 10, "connected",
                                  {"instruments": ["b"], "liveness_ns": 100, "snapshot_ns": 50}))
        sink(BookFrameObservation("polymarket", "0", 1, 20, 20, "frame", json.dumps(snapshot("polymarket", "a")).encode()))
        sink(BookFrameObservation("polymarket", "0", 1, 25, 25, "snapshot_request", {"instruments": ["a"]}))
        sink(BookFrameObservation("polymarket", "0", 1, 30, 30, "queue_gap", {"dropped": 1}))
        sink(BookFrameObservation("polymarket", "0", 1, 40, 40, "frame", json.dumps(snapshot("polymarket", "a")).encode()))
        sink(BookFrameObservation("polymarket", "0", 1, 45, 45, "snapshot_requested", {"instruments": ["a"]}))
        sink(BookFrameObservation("polymarket", "1", 1, 200, 200, "frame", json.dumps(snapshot("polymarket", "b")).encode()))
    finally:
        await sink.close()
    replay = RawCaptureReplay(session)
    books_a = []
    for item in replay:
        books_a.append((getattr(item, "frame_type", type(item).__name__), replay.book("0", "a") is not None))
    # Initial snapshot at t=20 is usable; after snapshot_request + queue_gap + snapshot (t=40),
    # barrier withholds 'a' until snapshot_requested (t=45); at t=200 quiet shard 0 expires (>100ns).
    text_books = [entry for entry in books_a if entry[0] == "text"]
    assert text_books == [("text", True), ("text", False), ("text", False)]
    assert ("snapshot_requested", True) in books_a


def test_replay_ignores_kalshi_side_channel_error(tmp_path):
    writer = ChunkWriter(tmp_path, "id", "kalshi", "k")
    _seed(writer, "kalshi", command=1)
    writer.write("subscription", json.dumps({
        "id": 2, "cmd": "subscribe", "params": {"channels": ["trade"], "market_tickers": ["a"]},
    }), 1, "sent")
    writer.write("text", json.dumps(_ack(1)), 1)
    writer.write("text", json.dumps(snapshot("kalshi")), 1)
    writer.write("text", json.dumps({"type": "error", "id": 2, "msg": {"code": 9, "msg": "denied"}}), 1)
    writer.seal()
    replay = RawCaptureReplay(tmp_path)
    for _ in replay:
        pass
    assert replay.book("0", "a") is not None


@pytest.mark.asyncio
async def test_managed_missing_or_truncated_final_and_duplicate_envelope_keys(tmp_path):
    managed = tmp_path / "managed"
    sink = NonblockingCaptureSink(managed, venue="polymarket")
    try:
        sink(BookFrameObservation("polymarket", "0", 1, 10, 10, "connected",
                                  {"instruments": ["a"], "liveness_ns": 100, "snapshot_ns": 50}))
    finally:
        await sink.close()
    assert _inspect(managed)[0] == 0
    (managed / "FINAL.json").write_text("{broken", encoding="utf-8")
    assert _inspect(managed)[0] == 3
    (managed / "FINAL.json").unlink()
    assert _inspect(managed)[0] == 3
    # Even when PROVENANCE.json is also absent, verified ManagedRawFrame envelopes require valid FINAL.json.
    (managed / "PROVENANCE.json").unlink()
    assert _inspect(managed)[0] == 3
    assert ReplayGap("incomplete_session") in list(RawCaptureReplay(managed))
    (managed / "FINAL.json").write_text("{broken", encoding="utf-8")
    assert _inspect(managed)[0] == 3
    assert ReplayGap("incomplete_session") in list(RawCaptureReplay(managed))

    dup = tmp_path / "dup"
    dup.mkdir()
    raw_line = (
        b'{"schema":"polymarket.public_raw_frame.v1","venue":"polymarket","recording_id":"id",'
        b'"connection_generation":1,"local_frame_seq":17,"local_frame_seq":1,'
        b'"received_utc":"2026-01-01T00:00:00Z","received_monotonic_ns":1,'
        b'"frame_type":"text","direction":"received","payload_raw":"{}"}\n'
    )
    compressed = gzip.compress(raw_line)
    chunk = dup / "chunk_000001.jsonl.gz"
    chunk.write_bytes(compressed)
    chunk.with_name(chunk.name + ".manifest.json").write_text(json.dumps({
        "schema": "polymarket.public_raw_chunk.v1", "venue": "polymarket", "recording_id": "id",
        "filename": chunk.name, "size_bytes": len(compressed),
        "sha256": hashlib.sha256(compressed).hexdigest(),
        "first_frame_seq": 1, "last_frame_seq": 1, "frame_count": 1, "previous_chunk_sha256": None,
    }))
    assert _inspect(dup)[0] == 1
