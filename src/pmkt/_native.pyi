from collections.abc import Sequence
from decimal import Decimal
from typing import BinaryIO, Literal, TypedDict, final, overload

from pmkt.exchanges.kalshi.ws import KalshiOrderBookState
from pmkt.exchanges.polymarket.ws import MarketBookState

class _Snapshot(TypedDict):
    venue: Literal["polymarket", "kalshi"]
    instrument: str
    shard_id: str
    generation: int
    quality_flags: list[str]
    metadata_revision: int

class _Book(_Snapshot):
    market_id: str | None
    bids: list[tuple[str, str]]
    asks: list[tuple[str, str]]
    received_monotonic_ns: int
    source_timestamp_json: str | None
    source_timestamp_milliseconds: bool
    tick_size: str | None
    minimum_order_size: str | None

class _Health(_Snapshot):
    connection_state: Literal["initialized", "connected", "disconnected", "closed"]
    usable: bool
    reason: str | None
    liveness_age_ns: int | None
    book_update_age_ns: int | None
    reconnect_count: int
    error_count: int
    last_error: str | None

class _Observation(TypedDict):
    book: _Book | None
    health: _Health

class _ManagedBookRead(TypedDict):
    market_id: str | None
    generation: int
    bids: tuple[tuple[Decimal, Decimal], ...]
    asks: tuple[tuple[Decimal, Decimal], ...]
    received_monotonic_ns: int
    source_timestamp_json: str | None
    quality_flags: list[str]
    metadata_revision: int

@final
class ShardFeed:
    def __init__(
        self, venue: Literal["polymarket", "kalshi"], shard_id: str,
        instruments: Sequence[str], *, liveness_ns: int | None = None,
        snapshot_ns: int | None = None, polymarket_socket_liveness: bool = False,
    ) -> None: ...
    def add_instruments(self, instruments: Sequence[str]) -> None: ...
    def connected(self, generation: int, now_ns: int, *, command_id: int | None = None) -> None: ...
    def disconnected(self, generation: int, reason: str) -> None: ...
    def heartbeat(self, generation: int, now_ns: int) -> None: ...
    def begin_requests(self, generation: int, now_ns: int) -> list[str]: ...
    def finish_requests(self, generation: int, ids: Sequence[str], now_ns: int) -> None: ...
    def poll_books(self, now_ns: int) -> None: ...
    def resolved(self, id: str) -> bool: ...
    def transport(self) -> tuple[int, int | None] | None: ...
    def poll_transport(self, now_ns: int) -> str | None: ...
    @overload
    def ingest(self, shard_id: str, generation: int, frame: bytes, now_ns: int, *, detach: Literal[True] = True) -> list[_Observation]: ...
    @overload
    def ingest(self, shard_id: str, generation: int, frame: bytes, now_ns: int, *, detach: Literal[False]) -> list[str]: ...
    def health(self, instrument: str, now_ns: int) -> _Health: ...
    def read_book(self, instrument: str, now_ns: int) -> _ManagedBookRead | None: ...
    def observation(self, instrument: str, now_ns: int) -> _Observation: ...
    def close(self) -> None: ...


def book_integrity(initialized: bool, quality_flags: Sequence[str]) -> bool: ...
_ConstraintReading = tuple[float | None, Literal["valid", "invalid", "missing"]]
def update_market_book(
    state: MarketBookState, event_type: str, message: dict[str, object], change: dict[str, object] | None = None,
) -> tuple[_ConstraintReading | None, _ConstraintReading | None]: ...
def update_kalshi_book(
    state: KalshiOrderBookState, event_type: str, body: dict[str, object], sid: int | None, seq: int | None,
) -> tuple[Decimal | None, Decimal | None]: ...

@final
class PackedWriter:
    def __init__(self, file: BinaryIO) -> None: ...
    def push(
        self, venue: str, recording_id: str, connection_generation: int,
        local_frame_seq: int, received_ns: int, received_monotonic_ns: int,
        frame_type: str, direction: str, payload_raw: str,
        supplied: bool, shard_id: str | None,
    ) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...

@final
class PackedReader:
    def __init__(self, file: BinaryIO) -> None: ...
    def __iter__(self) -> PackedReader: ...
    def __next__(self) -> str: ...
