"""Cross-format contract checks for default compact and explicit gzip capture."""

import base64
import gzip
import io
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from pmkt.streaming.raw_capture import ChunkWriter
from pmkt.streaming.raw_reader import (
    RawCaptureError,
    list_session_chunks,
    read_chunk,
    read_session,
)


@pytest.mark.parametrize("venue", ["polymarket", "kalshi"])
def test_both_encodings_preserve_fixture_messages_and_clocks(tmp_path, venue):
    fixture = Path(__file__).parent / "fixtures/raw_capture" / f"{venue}_00.jsonl.gz"
    with gzip.open(fixture, "rt") as source:
        original = [json.loads(line) for line in source]
    sessions = []
    for level in (None, 6):
        root = tmp_path / str(level)
        root.mkdir()
        writer = ChunkWriter(root, "run", venue, "managed_book", gzip_level=level)
        for i, row in enumerate(original):
            writer.write(
                row["frame_type"], row["payload_raw"], row["connection_generation"],
                row["direction"], recv_ts_ns=1_700_000_000_999_999_990 + i,
                recv_mono_ns=row["received_monotonic_ns"], shard_id="shard-1",
            )
            if i == 19:
                writer.flush()
            if i == 103:
                writer.seal()
        writer.write("queue_gap", '{"dropped_frames":2}', 4, "local",
                     recv_ts_ns=1_700_000_000_000_000_003, recv_mono_ns=8)
        writer.seal()
        found = list_session_chunks(root)
        assert not found.incomplete and len(found.chunks) == 2
        expected_suffix = ".pmktpack" if level is None else ".jsonl.gz"
        assert all(chunk.path.name.endswith(expected_suffix) for chunk in found.chunks)
        sessions.append(list(read_session(root)))
    compact, legacy = sessions
    assert compact == legacy
    assert [f.payload_raw for f in compact[:-1]] == [row["payload_raw"] for row in original]
    assert compact[-1].shard_id is None
    for frame in compact:
        seconds, nanos = divmod(frame.recv_ts_ns, 10**9)
        utc = datetime.fromtimestamp(seconds, timezone.utc)
        assert frame.received_utc == f"{utc:%Y-%m-%dT%H:%M:%S}.{nanos:09d}+00:00"


def test_corrupt_compact_chunk_fails_before_first_yield_and_at_trailer(tmp_path):
    writer = ChunkWriter(tmp_path, "id", "kalshi", "example")
    writer.write("text", "payload", 1)
    manifest = writer.seal()
    path = tmp_path / manifest["filename"]
    path.write_bytes(path.read_bytes()[:-1])
    with pytest.raises(RawCaptureError, match="size_bytes"):
        next(read_chunk(path))
    with pytest.raises(RawCaptureError, match="cannot read compressed envelopes"):
        list(read_chunk(path, verify=False))


def test_conflicting_encodings_cannot_publish_the_same_index(tmp_path):
    for level in (6, None):
        w = ChunkWriter(tmp_path, "id", "kalshi", "example", gzip_level=level)
        w.write("text", "payload", 1)
        w.seal()
    with pytest.raises(RawCaptureError, match="duplicate published chunk"):
        list_session_chunks(tmp_path)


def test_compact_writer_defers_calendar_formatting_until_seal(tmp_path, monkeypatch):
    from pmkt.streaming import raw_capture as capture

    writer = ChunkWriter(tmp_path, "id", "kalshi", "example")
    times = iter((1_709_164_800_000_000_123, 1_709_164_799_123_456_789))
    with monkeypatch.context() as patch:
        patch.setattr(capture.time, "time_ns", lambda: next(times))
        patch.setattr(capture, "utc", lambda: pytest.fail("formatted local time on write"))
        patch.setattr(capture, "_utc_from_ns", lambda _: pytest.fail("formatted observed time on write"))
        writer.write("text", "one", 1)
        writer.write("text", "two", 1, recv_ts_ns=1_709_164_800_000_000_001, shard_id="k")
        writer.flush()
        writer.write("text", "three", 2, recv_ts_ns=0)
        writer.write("text", "four", 2)
    manifest = writer.seal()
    assert manifest["encoding"] == "pmktpack.v2"
    assert manifest["start_utc"] == "2024-02-29T00:00:00+00:00"
    assert manifest["end_utc"] == "2024-02-28T23:59:59.123456+00:00"
    frames = list(read_session(tmp_path))
    assert [f.received_utc for f in frames] == [
        manifest["start_utc"],
        "2024-02-29T00:00:00.000000001+00:00",
        "1970-01-01T00:00:00.000000000+00:00",
        manifest["end_utc"],
    ]
    assert frames[1].recv_ts_ns == 1_709_164_800_000_000_001
    assert not hasattr(frames[2], "recv_ts_ns")


def test_v1_chunk_with_both_clock_layouts_still_reads():
    from pmkt import _native

    # Produced by the v1 writer at f24e0e9 with two synthetic observations.
    data = base64.b64decode(
        "UE1LVFBLAAECAAAADwAAACi1L/0kAhEAAAAAAaEt+gIAAAAPAAAAKLUv/SQCEQAAGAItVhA6eQAAAFwAAAAo"
        "tS/9JHl9AgDUAwZrYWxzaGkDcnVuGTIwMjYtMDItMDFUMDA6KwR0ZXh0CHJlY2VpdmVkAQIAIzE5NzAtMDEu"
        "MDEyMwICczEGAEPQgbsw4HxWtil3tXVjCSgCTwIAAAAPAAAAKLUv/SQCEQAABATTlwA+CAAAABUAAAAotS/9"
        "JAhBAABQT05HUE9OR9aNsdsAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAA"
        "DQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAA"
        "DQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAA"
        "DQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FEAAAAADQAAACi1L/0kAAEAAJnp2FECAAAA"
        "DwAAACi1L/0kAhEAAPYBX0nGLQAAAAA="
    )
    first, second = [json.loads(row) for row in _native.PackedReader(io.BytesIO(data))]
    assert first["received_utc"] == "2026-02-01T00:00:00+00:00"
    assert "recv_ts_ns" not in first
    assert second["received_utc"] == "1970-01-01T00:00:00.000000123+00:00"
    assert (second["shard_id"], second["recv_ts_ns"]) == ("s1", 123)
