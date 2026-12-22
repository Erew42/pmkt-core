"""Streaming reads of sealed public raw WebSocket captures (no venue I/O).

Layout written by ``raw_capture.ChunkWriter``: one session directory per
process holds compact or gzip JSONL chunks, each with a sibling
``.manifest.json``. The writer seals a chunk in this order: close the compressed
stream, hash the compressed ``.part`` file, rename it to its final name, then
write the manifest atomically through a ``.tmp`` file. So a chunk without a
manifest is a crash between rename and manifest, and is never read here.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, BinaryIO

from pmkt import _native


class RawCaptureError(ValueError):
    """A capture cannot be decoded or fails a declared integrity check."""


@dataclass(frozen=True)
class RawFrame:
    schema: str
    venue: str
    recording_id: str
    connection_generation: int
    local_frame_seq: int
    received_utc: str
    received_monotonic_ns: int
    frame_type: str
    direction: str
    payload_raw: str


@dataclass(frozen=True)
class ManagedRawFrame(RawFrame):
    shard_id: str | None
    recv_ts_ns: int


@dataclass(frozen=True)
class SealedChunk:
    path: Path
    manifest: dict[str, Any]


@dataclass(frozen=True)
class SessionChunks:
    chunks: tuple[SealedChunk, ...]
    incomplete: tuple[Path, ...]


@dataclass(frozen=True)
class VenueMessage:
    frame: RawFrame
    value: Any
    text: str
    batch_index: int | None = None
    parsed: bool = True


@dataclass(frozen=True)
class ChunkGap:
    """Chunks ``first_missing..last_missing`` are absent from the session.

    read_session yields this in-band, before the frames of ``next_chunk``.
    It is not a recorded envelope. Book state from before the gap is unreliable:
    reset it and wait for fresh baselines. ``previous_last_frame_seq`` is None
    when the gap is a missing prefix that starts at chunk 1.
    """

    first_missing: int
    last_missing: int
    next_chunk: Path
    previous_last_frame_seq: int | None
    next_first_frame_seq: int

    @property
    def missing_frame_count(self) -> int:
        # Sequences are session-wide and consecutive, so this count is exact
        # for recorded frames (frames dropped during a disk pause never got one).
        return self.next_first_frame_seq - (self.previous_last_frame_seq or 0) - 1


# The writer numbers chunks from 1 with ``{index:06d}``, so a long session
# goes from chunk_999999 to chunk_1000000. Hence "6 or more digits" here, and
# the canonical-name check in _sealed_chunk rejects extra zero padding.
_CHUNK_NAME = re.compile(r"chunk_([0-9]{6,})\.(jsonl\.gz|pmktpack)\Z")
_MANAGED_CAPTURE_FORMAT = "managed_book.v1"
_LOSS_EVENTS = {"queue_gap", "seq_gap", "disk_pause_gap"}


@lru_cache(maxsize=1)
def _utc_second(seconds: int) -> str:
    # Thousands of adjacent observations share this calendar conversion.
    return f"{datetime.fromtimestamp(seconds, timezone.utc):%Y-%m-%dT%H:%M:%S}"


def _utc_from_ns(value: int) -> str:
    seconds, nanos = divmod(value, 10**9)
    return f"{_utc_second(seconds)}.{nanos:09d}+00:00"


def _chunk_index(chunk: SealedChunk) -> int:
    return int(chunk.path.name.split("_")[1].split(".")[0])


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key: {key!r}")
        obj[key] = value
    return obj


def _object(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_reject_duplicate_keys)
    # RecursionError: pathologically nested JSON (never written by our writer).
    except (OSError, UnicodeError, ValueError, RecursionError) as exc:
        raise RawCaptureError(f"{path}: cannot read JSON object: {exc}") from exc
    if not isinstance(value, dict):
        raise RawCaptureError(f"{path}: expected a JSON object")
    return value


def _field(obj: dict[str, Any], key: str, kind: type, source: Path) -> Any:
    value: Any = obj.get(key)
    # Exact type match: isinstance would accept True/False as an int field.
    if type(value) is not kind:
        raise RawCaptureError(f"{source}: {key} must be {kind.__name__}")
    if isinstance(value, int) and not 0 <= value < 2**64:
        raise RawCaptureError(f"{source}: {key} outside unsigned 64-bit range")
    return value


def _sealed_chunk(path: Path) -> SealedChunk:
    match = _CHUNK_NAME.fullmatch(path.name)
    if (
        match is None
        or int(match[1]) < 1
        or path.name != f"chunk_{int(match[1]):06d}.{match[2]}"
    ):
        raise RawCaptureError(f"{path}: expected a published chunk filename")
    manifest_path = path.with_name(path.name + ".manifest.json")
    manifest = _object(manifest_path)
    for key in ("schema", "venue", "recording_id", "filename", "sha256"):
        _field(manifest, key, str, manifest_path)
    for key in ("size_bytes", "frame_count", "first_frame_seq", "last_frame_seq"):
        _field(manifest, key, int, manifest_path)
    # The key must be present. Its value is null only on a session's first
    # chunk, and otherwise names the previous chunk's compressed SHA-256.
    # read_session checks the actual link.
    if "previous_chunk_sha256" not in manifest or (
        manifest["previous_chunk_sha256"] is not None
        and not isinstance(manifest["previous_chunk_sha256"], str)
    ):
        raise RawCaptureError(f"{manifest_path}: invalid previous_chunk_sha256")
    if manifest["venue"] not in {"kalshi", "polymarket"} or manifest["schema"] != (
        f"{manifest['venue']}.public_raw_chunk.v1"
    ):
        raise RawCaptureError(f"{manifest_path}: unsupported schema or venue")
    if manifest["filename"] != path.name:
        raise RawCaptureError(f"{manifest_path}: filename does not match {path.name}")
    return SealedChunk(path, manifest)


def _managed_final_valid(root: Path, chunks: list[SealedChunk] | tuple[SealedChunk, ...]) -> bool:
    final_path = root / "FINAL.json"
    if not final_path.is_file():
        return False
    try:
        final = _object(final_path)
    except RawCaptureError:
        return False
    return (
        final.get("capture_format") == _MANAGED_CAPTURE_FORMAT
        and final.get("partial") is False
        and final.get("closed_chunk_count") == (_chunk_index(chunks[-1]) if chunks else 0)
        and final.get("final_chunk_sha256") == (chunks[-1].manifest["sha256"] if chunks else None)
    )


def list_session_chunks(session: str | Path) -> SessionChunks:
    """List published pairs in numeric order, separately reporting incomplete files.

    Includes orphan manifests and any .part/.tmp file as incomplete evidence.
    Metadata is kept in memory, never the chunk contents. Unknown manifest keys
    are retained in the plain dict but have no effect on verification.
    """
    root = Path(session)
    try:
        files = {path.name: path for path in root.iterdir() if path.is_file()}
    except OSError as exc:
        raise RawCaptureError(f"{root}: cannot list session: {exc}") from exc
    chunks, incomplete = [], []
    for name, path in files.items():
        if _CHUNK_NAME.fullmatch(name):
            if name + ".manifest.json" in files:
                chunks.append(_sealed_chunk(path))
            else:
                incomplete.append(path)
        elif name.endswith((".part", ".tmp")):
            incomplete.append(path)
        elif name.endswith(".manifest.json"):
            chunk_name = name.removesuffix(".manifest.json")
            if _CHUNK_NAME.fullmatch(chunk_name) and chunk_name not in files:
                incomplete.append(path)
    # Sort numerically: as strings, chunk_1000000 would sort before chunk_999999.
    chunks.sort(key=_chunk_index)
    for previous, current in zip(chunks, chunks[1:]):
        if _chunk_index(previous) == _chunk_index(current):
            raise RawCaptureError(f"{root}: duplicate published chunk index {_chunk_index(current)}")
    managed_session = False
    if prov_path := files.get("PROVENANCE.json"):
        try:
            managed_session = _object(prov_path).get("capture_format") == _MANAGED_CAPTURE_FORMAT
        except RawCaptureError:
            managed_session = False
    if final_path := files.get("FINAL.json"):
        # Standalone state files remain advisory. The managed writer publishes
        # a final seal inventory before removing its durable open marker.
        try:
            final = _object(final_path)
        except RawCaptureError:
            final = {}
        is_managed_final = managed_session or final.get("capture_format") == _MANAGED_CAPTURE_FORMAT
        if is_managed_final and not _managed_final_valid(root, chunks):
            incomplete.append(final_path)
    elif managed_session:
        incomplete.append(root / "FINAL.json")
    return SessionChunks(tuple(chunks), tuple(sorted(incomplete)))


def load_session_metadata(session: str | Path) -> dict[str, dict[str, Any]]:
    """Load required PROVENANCE.json and optional FINAL.json/READY.json by filename.

    Return whole objects, including legacy disclaimer and other unknown fields.
    State files are observations, never evidence of sealing or completeness.
    """
    root = Path(session)
    result = {"PROVENANCE.json": _object(root / "PROVENANCE.json")}
    for name in ("FINAL.json", "READY.json"):
        if (root / name).exists():
            result[name] = _object(root / name)
    return result


def _frame(value: Any, path: Path) -> RawFrame:
    if not isinstance(value, dict):
        raise RawCaptureError(f"{path}: envelope must be a JSON object")
    frame = RawFrame(
        schema=_field(value, "schema", str, path),
        venue=_field(value, "venue", str, path),
        recording_id=_field(value, "recording_id", str, path),
        connection_generation=_field(value, "connection_generation", int, path),
        local_frame_seq=_field(value, "local_frame_seq", int, path),
        received_utc=_field(value, "received_utc", str, path),
        received_monotonic_ns=_field(value, "received_monotonic_ns", int, path),
        frame_type=_field(value, "frame_type", str, path),
        direction=_field(value, "direction", str, path),
        payload_raw=_field(value, "payload_raw", str, path),
    )
    if "recv_ts_ns" in value or "shard_id" in value:
        shard_id = value.get("shard_id")
        if shard_id is None:
            if frame.direction != "local" or frame.frame_type != "queue_gap":
                raise RawCaptureError(f"{path}: missing shard_id")
        elif not isinstance(shard_id, str) or not shard_id:
            raise RawCaptureError(f"{path}: invalid shard_id")
        return ManagedRawFrame(**vars(frame), shard_id=shard_id,
                               recv_ts_ns=_field(value, "recv_ts_ns", int, path))
    return frame


def read_chunk(path: str | Path, *, verify: bool = True) -> Iterator[RawFrame]:
    """Read a published pair; exhaust the iterator to complete verification.

    Compressed size/SHA-256 are checked before yielding; counts and endpoints
    are checked at EOF. verify=False skips integrity/identity checks, but still
    requires a manifest and decodable, typed envelopes. Files must be immutable.
    """
    yield from _read_chunk(_sealed_chunk(Path(path)), verify=verify)


@contextmanager
def _envelopes(file: BinaryIO, path: Path) -> Iterator[Iterator[str]]:
    if path.suffix == ".pmktpack":
        yield _native.PackedReader(file)
    else:
        with gzip.open(file, "rt", encoding="utf-8") as source:
            yield source


def _read_chunk(chunk: SealedChunk, *, verify: bool) -> Iterator[RawFrame]:
    path, manifest = chunk.path, chunk.manifest
    count = 0
    first = last = None
    try:
        with path.open("rb") as compressed:
            # Hash the whole compressed file before decompressing anything, so
            # a corrupt or altered chunk yields no frames at all. This reads the
            # file twice. Seeking back assumes the file does not change in
            # between, which is the documented immutability requirement.
            if verify:
                digest, size = hashlib.sha256(), 0
                while block := compressed.read(1024 * 1024):
                    digest.update(block)
                    size += len(block)
                for key, actual in (
                    ("size_bytes", size),
                    ("sha256", digest.hexdigest()),
                ):
                    if actual != manifest[key]:
                        raise RawCaptureError(f"{path}: {key} mismatch")
                compressed.seek(0)
            with _envelopes(compressed, path) as source:
                decoder = json.JSONDecoder(object_pairs_hook=_reject_duplicate_keys)
                for line_number, line in enumerate(source, 1):
                    try:
                        frame = _frame(decoder.decode(line), path)
                    except (ValueError, TypeError, RecursionError) as exc:
                        raise RawCaptureError(
                            f"{path}: line {line_number}: {exc}"
                        ) from exc
                    if verify:
                        for key, actual in (
                            ("venue", frame.venue),
                            ("recording_id", frame.recording_id),
                        ):
                            if actual != manifest[key]:
                                raise RawCaptureError(
                                    f"{path}: line {line_number}: {key} mismatch"
                                )
                        if frame.schema != f"{manifest['venue']}.public_raw_frame.v1":
                            raise RawCaptureError(
                                f"{path}: line {line_number}: schema mismatch"
                            )
                        if last is not None and frame.local_frame_seq != last + 1:
                            raise RawCaptureError(
                                f"{path}: line {line_number}: local_frame_seq is not consecutive"
                            )
                    # Endpoints and the count are tracked even when verify is
                    # off, but only compared with the manifest after EOF.
                    if first is None:
                        first = frame.local_frame_seq
                    last = frame.local_frame_seq
                    count += 1
                    yield frame
    # Compact decoding errors and gzip.BadGzipFile are OSErrors. A truncated stream raises EOFError and
    # bad deflate data raises zlib.error. Invalid UTF-8 surfaces as
    # UnicodeError while lines are iterated, outside the per-line try above.
    except (OSError, EOFError, UnicodeError, zlib.error) as exc:
        raise RawCaptureError(
            f"{path}: cannot read compressed envelopes: {exc}"
        ) from exc
    if verify:
        for key, observed in (
            ("frame_count", count),
            ("first_frame_seq", first),
            ("last_frame_seq", last),
        ):
            if observed != manifest[key]:
                raise RawCaptureError(
                    f"{path}: {key} mismatch (expected {manifest[key]}, got {observed})"
                )


def read_session(
    session: str | Path, *, verify: bool = True
) -> Iterator[RawFrame | ChunkGap]:
    """Stream existing chunks, yielding a ChunkGap where chunk numbers are absent.

    Adjacent chunks must link hashes and sequences. Across absent chunk numbers
    the link cannot be verified, but the next chunk must name a predecessor and
    its sequence must advance by at least one frame per missing chunk. A
    session cannot change venue or recording_id. Incomplete artefacts are only
    reported by list_session_chunks. ChunkGap is yielded even with verify=False,
    since it describes the data rather than checking it.
    """
    yield from _read_session_chunks(list_session_chunks(session).chunks, verify=verify)


def _read_session_chunks(
    chunks: Iterable[SealedChunk], *, verify: bool
) -> Iterator[RawFrame | ChunkGap]:
    # Chunk numbers start at 1, so starting previous_index at 0 makes a missing
    # chunk_000001 (an archived prefix) count as a gap like any other.
    previous: SealedChunk | None = None
    previous_index = 0
    for chunk in chunks:
        index = _chunk_index(chunk)
        manifest = chunk.manifest
        missing = index != previous_index + 1
        if verify:
            # Identity and forward progress are checked against the last chunk
            # that was present, even across a gap. The exact hash and sequence
            # links below are checked only between adjacent chunk numbers.
            if previous is not None:
                for key in ("venue", "recording_id"):
                    if manifest[key] != previous.manifest[key]:
                        raise RawCaptureError(f"{chunk.path}: session {key} mismatch")
                expected_seq = previous.manifest["last_frame_seq"] + 1
                if manifest["first_frame_seq"] < expected_seq:
                    raise RawCaptureError(
                        f"{chunk.path}: overlapping or reversed local_frame_seq"
                    )
            else:
                expected_seq = 1
            if missing:
                # Only chunk 1 has no predecessor, and every sealed chunk holds
                # at least one frame. So after a gap the chunk must still name a
                # predecessor, and its sequence must have advanced by at least
                # one frame per missing chunk.
                if manifest["previous_chunk_sha256"] is None:
                    raise RawCaptureError(
                        f"{chunk.path}: previous_chunk_sha256 is null after chunk 1"
                    )
                if manifest["first_frame_seq"] < expected_seq + (
                    index - previous_index - 1
                ):
                    raise RawCaptureError(
                        f"{chunk.path}: local_frame_seq too low for missing chunks"
                    )
            else:
                expected_hash = previous.manifest["sha256"] if previous else None
                if manifest["previous_chunk_sha256"] != expected_hash:
                    raise RawCaptureError(
                        f"{chunk.path}: previous_chunk_sha256 mismatch"
                    )
                if manifest["first_frame_seq"] != expected_seq:
                    raise RawCaptureError(
                        f"{chunk.path}: local_frame_seq discontinuity between chunks"
                    )
        if missing:
            # In-band, so a consumer cannot miss it the way a filtered warning
            # can be missed. It comes after the manifest checks, before any frame.
            yield ChunkGap(
                first_missing=previous_index + 1,
                last_missing=index - 1,
                next_chunk=chunk.path,
                previous_last_frame_seq=(
                    previous.manifest["last_frame_seq"] if previous else None
                ),
                next_first_frame_seq=manifest["first_frame_seq"],
            )
        yield from _read_chunk(chunk, verify=verify)
        previous, previous_index = chunk, index


def inspect_session(session: str | Path) -> dict[str, Any]:
    """Verify sealed chunks, preserving the public CLI report and error type."""
    discovery = list_session_chunks(session)
    first = last = None
    count = 0
    kinds: Counter[str] = Counter()
    directions: Counter[str] = Counter()
    local: Counter[str] = Counter()
    generations: set[int] = set()
    gaps: list[dict[str, Any]] = []
    saw_managed = False
    for item in _read_session_chunks(discovery.chunks, verify=True):
        if isinstance(item, ChunkGap):
            gaps.append({
                "first_missing": item.first_missing, "last_missing": item.last_missing,
                "next_chunk": item.next_chunk.name, "missing_frame_count": item.missing_frame_count,
            })
            continue
        if isinstance(item, ManagedRawFrame):
            saw_managed = True
        if first is None:
            first = item
        last = item
        count += 1
        kinds[item.frame_type] += 1
        directions[item.direction] += 1
        generations.add(item.connection_generation)
        if item.direction == "local":
            local[item.frame_type] += 1
    compressed_bytes = sum(c.manifest["size_bytes"] for c in discovery.chunks)
    if compressed_bytes >= 2**64:
        raise RawCaptureError("session byte count overflow")
    incomplete_files = [p.name for p in discovery.incomplete]
    if saw_managed and not _managed_final_valid(Path(session), discovery.chunks) and "FINAL.json" not in incomplete_files:
        incomplete_files = sorted([*incomplete_files, "FINAL.json"])
    return {
        "session": str(Path(session)), "verified_present_chunks": True,
        "sealed_chunk_count": len(discovery.chunks), "compressed_bytes": compressed_bytes,
        "frame_count": count, "venue": first.venue if first else None,
        "recording_id": first.recording_id if first else None,
        "first_received_utc": first.received_utc if first else None,
        "last_received_utc": last.received_utc if last else None,
        "connection_generations": sorted(generations),
        "frame_type_counts": dict(kinds), "direction_counts": dict(directions),
        "local_event_counts": dict(local),
        "incomplete_files": incomplete_files,
        "chunk_gaps": gaps,
        "missing_chunk_count": sum(g["last_missing"] - g["first_missing"] + 1 for g in gaps),
        "missing_recorded_frame_count": sum(g["missing_frame_count"] for g in gaps),
    }


inspect_raw_capture = inspect_session


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"invalid JSON constant: {value}")


def iter_venue_messages(
    frames: Iterable[RawFrame | ChunkGap],
) -> Iterator[VenueMessage | RawFrame | ChunkGap]:
    """Decode received text; pass every other frame and ChunkGap through unchanged.

    Non-JSON text becomes VenueMessage(parsed=False, value=None). Valid JSON
    scalars (including null) are parsed=True. Lists yield one message per element
    with its zero-based position and exact source substring, without reserializing.
    Empty lists yield no messages; the original frame remains in the input stream.
    """
    decoder = json.JSONDecoder(parse_constant=_reject_json_constant)
    for frame in frames:
        if (
            isinstance(frame, ChunkGap)
            or frame.frame_type != "text"
            or frame.direction != "received"
        ):
            yield frame
            continue
        text = frame.payload_raw
        try:
            value = decoder.decode(text)
        # Deeply nested text exhausts the recursive decoder. Keep it unparsed,
        # like any other non-JSON text, so replay continues with the next frame.
        except (ValueError, RecursionError):
            yield VenueMessage(frame, None, text, parsed=False)
            continue
        if not isinstance(value, list):
            yield VenueMessage(frame, value, text)
            continue
        # Find each element's exact source text without reserializing. The
        # whole text already parsed as a list, so the first "[" is its opening
        # bracket. For each element: skip JSON whitespace (exactly these four
        # characters), let raw_decode return where the element ends, then step
        # over the following separator, which is "," or the closing "]".
        offset = text.index("[") + 1
        for index, element in enumerate(value):
            while text[offset] in " \t\r\n":
                offset += 1
            _, end = decoder.raw_decode(text, offset)
            yield VenueMessage(frame, element, text[offset:end], batch_index=index)
            offset = end
            while text[offset] in " \t\r\n":
                offset += 1
            offset += 1  # comma or closing bracket
