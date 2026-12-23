"""Stream recorded public book observations through the live shard kernel."""

from __future__ import annotations

import base64
import gzip
import json
import re
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from pmkt import _native
from pmkt.streaming.raw_reader import (
    ChunkGap,
    ManagedRawFrame,
    RawCaptureError,
    RawFrame,
    _LOSS_EVENTS,
    _MANAGED_CAPTURE_FORMAT,
    _field,
    _managed_final_valid,
    _object,
    _read_session_chunks,
    _utc_from_ns,
    list_session_chunks,
)

_Venue = Literal["polymarket", "kalshi"]
_Ladder = tuple[tuple[Decimal, Decimal], ...]
_MAX_NS = 2**64 - 1
_HOURLY = re.compile(r"(\d{8}T\d{2}Z)(?:-\d+(\.unclean)?)?\.jsonl\.gz(\.part)?\Z")
_LEGACY_PAYLOAD = re.compile(rb',\s*"f"\s*:\s*')


@dataclass(frozen=True)
class ReplayGap:
    """Evidence of a replay discontinuity. A null shard ID affects all shards."""

    reason: str
    shard_id: str | None = None


@dataclass
class _Shard:
    # In the order of their subscription.
    instruments: dict[str, None] = field(default_factory=dict)
    generation: int = -1
    kernel_generation: int = -1
    now_ns: int = 0
    liveness_ns: int | None = None
    snapshot_ns: int | None = None
    subscribed: bool = False
    command_id: int | None = None
    ack: bytes | None = None
    other_channels: dict[int, list[str]] = field(default_factory=dict)
    in_flight_requests: set[str] = field(default_factory=set)
    feed: _native.ShardFeed | None = None

    def invalidate(self, reason: str) -> None:
        if self.feed is not None and self.feed.transport() is not None:
            self.feed.disconnected(self.kernel_generation, reason)

    def disconnect(self, reason: str) -> None:
        self.invalidate(reason)
        self.subscribed = False
        self.command_id = None
        self.ack = None
        self.other_channels.clear()
        self.in_flight_requests.clear()


def _venue(value: object, path: Path) -> _Venue:
    if value == "polymarket":
        return "polymarket"
    if value == "kalshi":
        return "kalshi"
    raise RawCaptureError(f"{path}: unsupported venue {value!r}")


def _instruments(value: Any, path: Path) -> list[str]:
    if not isinstance(value, list) or not value or any(
        not isinstance(item, str) or not item for item in value
    ) or len(set(value)) != len(value):
        raise RawCaptureError(f"{path}: invalid subscription instruments")
    return value


def _command_id(value: Any, path: Path) -> int:
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise RawCaptureError(f"{path}: invalid Kalshi subscription command ID")
    return value


class RawCaptureReplay:
    """Single-pass replay of a sealed session or a legacy MT-P venue directory.

    Advance the iterator in receipt order and sample ``book`` after any step.
    A step is one input frame (a whole batch), a ChunkGap, or a ReplayGap.
    Books describe the recorded timeline at that step. Exhaust the iterator
    to finish verification and discover incomplete evidence at the tail.
    """

    def __init__(self, session: str | Path) -> None:
        self.session = Path(session)
        self._shards: dict[str, _Shard] = {}
        self._venue: _Venue
        self._legacy = False
        self._managed = False
        # pmkt-capture-record ends a silent socket itself and records that.
        self._judges_silence = True
        self._started = False
        self._now_ns: int = 0

    def book(self, shard_id: str, instrument: str) -> tuple[_Ladder, _Ladder] | None:
        """Return exact-decimal bids and asks on the YES basis, when usable."""
        shard = self._shards.get(shard_id)
        if (
            shard is None
            or shard.feed is None
            or not shard.subscribed
            or instrument not in shard.instruments
            or instrument in shard.in_flight_requests
        ):
            return None
        observed = shard.feed.read_book(instrument, max(shard.now_ns, self._now_ns))
        return None if observed is None else (observed["bids"], observed["asks"])

    def __iter__(self) -> Iterator[RawFrame | ChunkGap | ReplayGap]:
        if self._started:
            raise RuntimeError("replay is single-pass")
        self._started = True
        try:
            for item in self._items():
                if isinstance(item, ChunkGap):
                    self._gap("missing_chunks")
                    yield item
                elif isinstance(item, ReplayGap):
                    if self._legacy:
                        for shard in self._shards.values():
                            shard.disconnect(item.reason)
                            shard.generation = -1
                    else:
                        self._gap(item.reason)
                    yield item
                else:
                    gap = self._apply(item)
                    yield item
                    if gap is not None:
                        yield gap
        except (RawCaptureError, OSError):
            self._gap("invalid_capture")
            raise

    def _items(self) -> Iterator[RawFrame | ChunkGap | ReplayGap]:
        root = self.session
        if (legacy := root / "subscriptions.json").is_file():
            self._legacy = True
            data = _object(legacy)
            self._venue = _venue(data.get("venue"), legacy)
            recording_id = _field(data, "run_id", str, legacy)
            subscriptions = _field(data, "shards", dict, legacy)
            self._shards.update({
                shard_id: _Shard(dict.fromkeys(_instruments(ids, legacy)), liveness_ns=_MAX_NS, snapshot_ns=_MAX_NS)
                for shard_id, ids in subscriptions.items()
            })
            yield from _legacy_frames(root, self._venue, recording_id)
            return
        discovery = list_session_chunks(root)
        if discovery.chunks:
            first = discovery.chunks[0].manifest
            self._venue = _venue(first["venue"], root)
            path = root / "PROVENANCE.json"
            if path.is_file():
                provenance = _object(path)
                self._managed = provenance.get("capture_format") == _MANAGED_CAPTURE_FORMAT
                self._judges_silence = "recorder" not in provenance
                for key in ("venue", "recording_id"):
                    if key in provenance and provenance[key] != first[key]:
                        raise RawCaptureError(f"{path}: {key} mismatch")
                if "instruments" in provenance:
                    self._shards["0"] = _Shard(dict.fromkeys(_instruments(provenance["instruments"], path)))
            saw_managed = self._managed
            for item in _read_session_chunks(discovery.chunks, verify=True):
                if isinstance(item, ManagedRawFrame):
                    saw_managed = True
                yield item
        else:
            saw_managed = self._managed
        if discovery.incomplete or (saw_managed and not _managed_final_valid(root, discovery.chunks)):
            yield ReplayGap("incomplete_session")

    def _gap(self, reason: str, shard_id: str | None = None) -> ReplayGap:
        if shard_id is None:
            for shard in self._shards.values():
                shard.invalidate(reason)
        else:
            self._shards[shard_id].invalidate(reason)
        return ReplayGap(reason, shard_id)

    def _payload(self, text: str) -> dict[str, Any]:
        try:
            value = json.loads(text)
        except (ValueError, RecursionError) as exc:
            raise RawCaptureError(f"{self.session}: invalid recorded command: {exc}") from exc
        if not isinstance(value, dict):
            raise RawCaptureError(f"{self.session}: recorded command must be an object")
        return value

    def _subscribe(self, shard: _Shard, frame: RawFrame) -> str | None:
        data = self._payload(frame.payload_raw)
        if frame.frame_type in {"connecting", "connected"}:
            self._add_instruments(shard, data.get("instruments"))
            liveness_ns = _field(data, "liveness_ns", int, self.session)
            snapshot_ns = _field(data, "snapshot_ns", int, self.session)
            if not liveness_ns or not snapshot_ns or (shard.feed is not None and (
                shard.liveness_ns != liveness_ns or shard.snapshot_ns != snapshot_ns
            )):
                raise RawCaptureError(f"{self.session}: invalid or changed shard timeouts")
            shard.liveness_ns, shard.snapshot_ns = liveness_ns, snapshot_ns
            if frame.frame_type == "connecting":
                return None
        elif self._venue == "polymarket":
            self._add_instruments(shard, data.get("assets_ids"))
            if shard.subscribed and data.get("operation") == "subscribe":
                return None
        if self._venue == "kalshi":
            if frame.frame_type == "subscription":
                params = _field(data, "params", dict, self.session)
                if data.get("cmd") == "update_subscription":
                    if params.get("action") != "add_markets":
                        raise RawCaptureError(
                            f"{self.session}: unsupported subscription update {params.get('action')!r}"
                        )
                    self._add_instruments(shard, params.get("market_tickers"))
                    if params.get("use_yes_price", True) is True:
                        return None
                    shard.disconnect("unsupported_kalshi_price_mode")
                    return "unsupported_kalshi_price_mode"
                command_id = data.get("id")
                channels = _field(params, "channels", list, self.session)
                if "orderbook_delta" not in channels:
                    if command_id is not None:
                        shard.other_channels[_command_id(command_id, self.session)] = channels
                    return None
                self._add_instruments(shard, params.get("market_tickers"))
                use_yes_price = params.get("use_yes_price", True)
            else:
                command_id = data.get("command_id")
                use_yes_price = data.get("use_yes_price")
            if use_yes_price is not True:
                shard.disconnect("unsupported_kalshi_price_mode")
                return "unsupported_kalshi_price_mode"
            if command_id is None:
                shard.disconnect("missing_kalshi_command_id")
                return "missing_kalshi_command_id"
            shard.command_id = _command_id(command_id, self.session)
            shard.ack = None
        shard.subscribed = True
        shard.invalidate("subscription_changed")
        return None

    def _add_instruments(self, shard: _Shard, value: object) -> None:
        """Follow a growing market list. A market missing after a reconnect gets no new baseline."""
        added = [item for item in _instruments(value, self.session) if item not in shard.instruments]
        if added:
            shard.instruments.update(dict.fromkeys(added))
            if shard.feed is not None:
                shard.feed.add_instruments(added)

    def _apply(self, frame: RawFrame) -> ReplayGap | None:
        shard_id = frame.shard_id if isinstance(frame, ManagedRawFrame) else "0"
        kind = frame.frame_type
        if shard_id is None:
            return self._gap(kind)
        managed = self._managed or (isinstance(frame, ManagedRawFrame) and not self._legacy)
        shard = self._shards.get(shard_id)
        if shard is None:
            if self._legacy:
                raise RawCaptureError(f"{self.session}: unknown legacy shard {shard_id!r}")
            shard = self._shards[shard_id] = _Shard(liveness_ns=None if self._judges_silence else _MAX_NS)
        generation, now = frame.connection_generation, frame.received_monotonic_ns
        if generation < shard.generation:
            return self._gap("stale_generation", shard_id)
        if generation != shard.generation:
            shard.disconnect("generation_changed")
            shard.generation = generation
            if self._legacy or (not managed and self._venue == "polymarket" and shard.instruments):
                shard.subscribed = True
                # The historical MT-P client created a fresh connection client
                # per generation and sent orderbook_delta with command 1, YES mode.
                shard.command_id = 1 if self._venue == "kalshi" else None
        shard.now_ns = now
        self._now_ns = max(self._now_ns, now)
        if (kind in {"connecting", "connected"} and frame.direction == "local") or (
            kind == "subscription" and frame.direction == "sent"
        ):
            if reason := self._subscribe(shard, frame):
                return self._gap(reason, shard_id)
            if shard.subscribed and (shard.feed is None or shard.feed.transport() is None):
                self._connect(shard_id, shard, now, managed)
            return None
        if kind in _LOSS_EVENTS and frame.direction == "local":
            return self._gap(kind, shard_id)
        if kind in {"disconnected", "transport_error", "ws_close"}:
            shard.disconnect(kind)
            return None
        if not shard.subscribed or not shard.instruments:
            return None
        try:
            if shard.feed is None or shard.feed.transport() is None:
                self._connect(shard_id, shard, now, managed)
            feed = shard.feed
            assert feed is not None
            generation = shard.kernel_generation
            if kind == "heartbeat":
                evidence = _field(self._payload(frame.payload_raw), "evidence_ns", int, self.session)
                feed.heartbeat(generation, evidence)
            elif kind in {"ws_ping", "ws_pong", "app_ping", "app_pong"}:
                if frame.direction in {"received", "received_control_base64"}:
                    feed.heartbeat(generation, now)
            elif kind == "snapshot_request":
                req_payload = self._payload(frame.payload_raw)
                req_ids = (
                    _instruments(req_payload.get("instruments"), self.session)
                    if "instruments" in req_payload
                    else []
                )
                begun = feed.begin_requests(generation, now)
                shard.in_flight_requests.update(req_ids or begun)
            elif kind == "snapshot_requested":
                ids = _instruments(self._payload(frame.payload_raw).get("instruments"), self.session)
                shard.in_flight_requests.difference_update(ids)
                feed.finish_requests(generation, ids, now)
            elif frame.direction == "received" and kind in {"text", "binary_base64"}:
                wire = (base64.b64decode(frame.payload_raw, validate=True)
                        if kind == "binary_base64" else frame.payload_raw.encode("utf-8"))
                self._ingest(shard_id, shard, feed, wire)
        except RawCaptureError:
            raise
        except ValueError as exc:
            reason = str(exc)
            if reason != "subscription_sequence_gap":
                shard.disconnect(reason)
            return self._gap(reason, shard_id)
        return None

    def _connect(self, shard_id: str, shard: _Shard, now: int, managed: bool) -> None:
        if shard.feed is None:
            liveness_ns = shard.liveness_ns or (25 if self._venue == "polymarket" else 60) * 10**9
            shard.feed = _native.ShardFeed(
                self._venue, shard_id, list(shard.instruments), liveness_ns=liveness_ns,
                snapshot_ns=shard.snapshot_ns, polymarket_socket_liveness=managed and self._venue == "polymarket",
            )
        # A recorded loss can require another kernel epoch in the same socket
        # generation. Keep the kernel and its terminal market evidence.
        shard.kernel_generation += 1
        shard.feed.connected(shard.kernel_generation, now, command_id=shard.command_id)
        if shard.ack is not None:
            shard.feed.ingest(shard_id, shard.kernel_generation, shard.ack, now, detach=False)

    def _ingest(self, shard_id: str, shard: _Shard, feed: _native.ShardFeed, wire: bytes) -> None:
        ack = None
        if (
            self._venue == "kalshi"
            and (b'"subscribed"' in wire or b'"error"' in wire)
            and wire.lstrip().startswith(b"{")
        ):
            try:
                candidate = json.loads(wire)
            except (ValueError, RecursionError):
                candidate = {}
            if isinstance(candidate, dict):
                msg_type = candidate.get("type")
                command = candidate.get("id")
                if msg_type == "subscribed":
                    ack = wire
                    msg = candidate.get("msg")
                    if type(command) is int and isinstance(msg, dict) and (
                        msg.get("channel") in shard.other_channels.get(command, [])
                    ):
                        return
                elif msg_type == "error" and type(command) is int and command in shard.other_channels:
                    return
        feed.ingest(shard_id, shard.kernel_generation, wire, shard.now_ns, detach=False)
        if ack is not None:
            shard.ack = ack


def _legacy_row(line: bytes, path: Path) -> tuple[int, int, str, int, str]:
    # MT-P emits this fixed envelope with raw JSON last. Keep the source slice
    # intact so neither large numbers nor decimal price tokens pass through float.
    marker = _LEGACY_PAYLOAD.search(line)
    if marker is None or not line.endswith(b"}\n"):
        raise RawCaptureError(f"{path}: invalid legacy frame envelope")
    try:
        data = json.loads(line[:marker.start()] + b"}")
        raw = line[marker.end():-2].decode("utf-8")
        if raw.startswith('"'):
            raw = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise RawCaptureError(f"{path}: invalid legacy frame: {exc}") from exc
    return (_field(data, "t", int, path), _field(data, "m", int, path),
            _field(data, "s", str, path), _field(data, "g", int, path), raw)


def _legacy_lines(path: Path, unclean: bool) -> Iterator[tuple[int, int, str, int, str]]:
    try:
        with gzip.open(path, "rb") as source:
            for line in source:
                if unclean and not line.endswith(b"\n"):
                    break
                yield _legacy_row(line, path)
    except (OSError, EOFError, zlib.error) as exc:
        if not unclean:
            raise RawCaptureError(f"{path}: cannot read legacy gzip: {exc}") from exc


def _legacy_frames(root: Path, venue: _Venue, recording_id: str) -> Iterator[ManagedRawFrame | ReplayGap]:
    files = []
    for path in root.iterdir():
        if match := _HOURLY.fullmatch(path.name):
            try:
                hour = datetime.strptime(match[1], "%Y%m%dT%HZ")
            except ValueError as exc:
                raise RawCaptureError(f"{path}: invalid legacy hour") from exc
            unclean = bool(match[2] or match[3])
            first = next(_legacy_lines(path, unclean), None)
            files.append((hour, first[0] if first else 0, path.name, path, unclean))
    previous = None
    seq = 0
    for hour, _, _, path, unclean in sorted(files):
        if previous == hour:
            yield ReplayGap("duplicate_legacy_hour")
        elif previous is not None and (hour - previous).total_seconds() > 3600:
            yield ReplayGap("missing_legacy_hour")
        if unclean:
            yield ReplayGap("unsealed_legacy_file")
        for wall, mono, shard, generation, wire in _legacy_lines(path, unclean):
            seq += 1
            yield ManagedRawFrame(
                f"{venue}.public_raw_frame.v1", venue, recording_id, generation, seq,
                _utc_from_ns(wall), mono, "text", "received", wire, shard, wall,
            )
        if unclean:
            yield ReplayGap("unclean_legacy_tail")
        previous = hour
