# Public raw WebSocket capture

`pmkt record-raw-ws` and `pmkt.streaming.capture_raw_ws` preserve public
Polymarket or Kalshi WebSocket messages for later replay. One process owns one
connection and its reconnects, for one fixed market list. The session contains
the wire messages and collector observations. `RawCaptureReplay` uses those
messages to rebuild book state.

New recordings use the native compact writer by default. Both storage formats
carry the same v1 envelope fields, original payload strings, clocks, ordering,
gap records and session hash chain. Earlier gzip recordings remain readable
without migration. For consumers that only understand gzip, pass
`--gzip-level 6` or `gzip_level=6` to select the previous writer.

Upgrade readers and include `*.pmktpack` and their manifests in any external
archive filters before switching writers. Older readers can overlook compact
files. The Python reader, replay, inspection and benchmark commands and the Rust
converter recognize both extensions. A chunk index can appear only once.
To roll back, start a new session with an explicit gzip level. Retain a
compact-capable reader for already written files.

Disclaimer fields live in `PROVENANCE.json`. Earlier sessions can also carry them
in chunk manifests and state files. Readers must ignore unknown metadata keys.

## Inputs and runtime

Install `pmkt[streaming]`. The recorder requires `websockets>=15` for its asyncio
connection/control-frame hooks and explicit proxy setting. On POSIX, optionally
install `pmkt[streaming,uvloop]` to use uvloop automatically. Without uvloop it
uses asyncio. Both paths support Python 3.10–3.12; the 3.10 runner cancels pending
tasks and shuts down asynchronous generators and the default executor explicitly.
The optional uvloop extra excludes Windows.

Capture requires POSIX signal handling in the main thread and directory fsync.
Importing the module and showing CLI help remain portable; capture rejects
unsupported platforms before creating output. SIGTERM/SIGINT request a partial
stop and seal the active chunk when possible. The CLI exits nonzero for a partial
result. A deadline or an already-passed deadline exits successfully; neither
proves uninterrupted coverage or readiness.

All recorder tuning defaults are named constants in
[`raw_capture.py`](../src/pmkt/streaming/raw_capture.py). Optional CLI tuning
options default to omission: only supplied values reach `capture_raw_ws`, so the
library selects the defaults. These include `--chunk-seconds`, `--gzip-level`,
`--lag-warn-ms`, `--low-free`, `--critical-free` and
`--gap-reconnect-min-interval`.

Supply an absolute `--runs-root` and an absolute `--root` exactly two levels
below it: `RUNS/RUN/INSTANCE`. Neither the path nor any ancestor may be a symlink;
`..` is rejected. RUN and INSTANCE must match
`[A-Za-z0-9][A-Za-z0-9_-]{0,95}`. The runs root is supplied explicitly, rather
than inferred from the installed module directory. The path checks run once at
startup and do not guard against concurrent changes, so only the recording user
may be able to write under the runs root. Every process start creates
a new session directory, including after a crash:

```text
RUNS/RUN/INSTANCE/YYYYmmddTHHMMSSZ_<8 random hex digits>/
    PROVENANCE.json
    READY.json
    live_state.json
    chunk_000001.pmktpack
    chunk_000001.pmktpack.manifest.json
    FINAL.json
```

A market-list JSON contains `venue`, `name` (the same name pattern), `ws_url`,
`instruments` and optionally `source` (market-list provenance). Instruments must
be a nonempty list of unique, nonempty, unpadded strings: Polymarket token IDs or
Kalshi native tickers, without `:YES`. Accepted URLs are:

- Polymarket: `wss://ws-subscriptions-clob.polymarket.com/ws/market`.
- Kalshi: `wss://external-api-ws.kalshi.com/trade-api/ws/v2` or
  `wss://api.elections.kalshi.com/trade-api/ws/v2`.

Core imposes no instrument-count cap. Checked on 2026-11-07: Polymarket's
[market-channel documentation](https://docs.polymarket.com/developers/CLOB/websocket/market-channel)
now redirects to its real-time data guide; its
[May 28, 2025 changelog](https://docs.polymarket.com/changelog/predictions)
states that the former market-channel token subscription limit was removed.
Kalshi's [WebSocket connection reference](https://docs.kalshi.com/websockets/websocket-connection)
and [WebSocket quick start](https://docs.kalshi.com/getting_started/quick_start_websockets)
do not document a numeric per-connection instrument limit. Kalshi's
[AsyncAPI specification](https://docs.kalshi.com/asyncapi.yaml) defines error 26
for exceeding a per-subscription market limit, without specifying the bound;
its `market_tickers` arrays have no `maxItems`. No numeric warning threshold is
justified by these sources. Venue rejections, if any, remain recorded as raw
messages.

Polymarket uses no auth and subscribes with `assets_ids`, `type=market` and
`custom_feature_enabled=true`. Kalshi requires an injected
`ReadAuthHeaderProvider`; the CLI reuses `--header-provider MODULE:ATTRIBUTE`
(a provider object or a zero-argument factory). Every connection calls
`headers_for_read(provider, 'GET', '/trade-api/ws/v2')` for fresh headers. Core
does not load keys, credential files or scope-check endpoints. Headers are not
persisted. Kalshi uses core's `kalshi_public_subscription_payload` for three
separate subscriptions, IDs 1/2/3: `orderbook_delta` with `use_yes_price=true`,
`trade`, `market_lifecycle_v2`. Server acknowledgements/errors remain raw text.

## Frame envelopes

Both formats expose one envelope per received message, control
frame, sent subscription/heartbeat or local diagnostic. TEXT payloads are the
exact strings delivered by websockets, including whitespace, escapes and JSON
batches. Binary messages and received WebSocket control payloads are base64.
Message reassembly belongs to websockets; these are not TCP packets or an archive
of fragmented wire bytes.

Fields, in serialization order:

| Field | Meaning |
| --- | --- |
| `schema` | `polymarket.public_raw_frame.v1` or `kalshi.public_raw_frame.v1`. |
| `venue` | `polymarket` or `kalshi`. |
| `recording_id` | A UUID for this process session; never shared across restarts. |
| `connection_generation` | Increments for each connection attempt in the session. |
| `local_frame_seq` | Session-wide sequence starting at 1 for stored envelopes, including sent/local ones. |
| `received_utc` | Collector receive/observation time, ISO 8601 UTC with `+00:00`; not network arrival or exchange time. |
| `received_monotonic_ns` | Collector monotonic clock at the same envelope creation; local to the host/boot, not network arrival or exchange time. |
| `frame_type` | The kind listed below. |
| `direction` | `received`, `sent`, `local` or `received_control_base64`. |
| `payload_raw` | Exact TEXT string, base64 payload, or a local diagnostic string. |

New compact chunks use [pmktpack.v2](../crates/pmkt-capture-pack/README.md).
The native writer stores repeated fields in compressed columns. For known
message layouts it stores just enough information to regenerate the original
payload string. Any spelling outside those layouts is stored verbatim.
The reader streams UTF-8 JSONL into the usual frame validation. Escaping of
the surrounding JSON can differ. The decoded `payload_raw` stays exact.

The compact writer stores integer wall-clock nanoseconds as deltas alongside
independent monotonic deltas. It formats the first and last observations when
sealing the manifest. Replay reconstructs the original UTC spelling per frame.
Local observations retain the previous ISO microsecond precision and omit zero
fractions. Explicitly supplied times retain all nine fractional digits, including
zeros. Clock steps backward are preserved.

Explicit gzip levels 1 through 9 select the original JSONL format. Level 6 matches
the previous default. These chunks use ASCII escaping, compact separators,
a trailing newline and gzip `mtime=0`. Changing the storage encoding changes
the compressed bytes, size and digest.

`frame_type` values are `text`, `app_ping`, `app_pong`, `binary_base64`,
`ws_ping`, `ws_pong`, `ws_close`, `subscription`, `transport_error`, `seq_gap`
and `disk_pause_gap`. Application PING/PONG strings are Polymarket heartbeats;
received WebSocket control frames use `direction=received_control_base64`.
Binary data messages retain `direction=received`.

Timestamps are **collector receive/observation times, not network arrival or
exchange times**. TEXT/binary stamps are taken when the writer processes the
delivered message, after `recv()`; sent/local stamps describe the local action.
Scheduling, buffering, serialization and system clock error affect them. Sequences and hash
chains prove local ordering, not global exchange ordering or network completeness.

## Chunks and manifests

Chunks rotate at the library's `CHUNK_SECONDS` interval (`--chunk-seconds`),
without a reconnect. A session may have no chunks if nothing was stored. The
active chunk ends in `.pmktpack.part` or `.jsonl.gz.part`. The writer finishes
and fsyncs it, hashes its exact stored bytes, removes the `.part` suffix by
renaming the file, then atomically publishes and fsyncs
the `.manifest.json` sidecar. Only a sealed chunk **with its manifest** is a
published pair. A missing manifest, `.part` or `.tmp` is incomplete evidence;
do not treat it as a sealed chunk. A crashed `.part` may lack its final block or trailer.

The following fields appear in chunk manifests.

- `encoding` in new manifests is `pmktpack.v2` or `jsonl.gz`. Older gzip manifests may omit this field.
- `schema`: `<venue>.public_raw_chunk.v1`; `venue`, `instance`, `recording_id`,
  `filename`, `sha256`, `md5`, `size_bytes` (hashes/sizes of compressed bytes).
- `frame_count`, `first_frame_seq`, `last_frame_seq`, sorted
  `connection_generations`, `start_utc`, `end_utc` (first/last envelope collector
  receive/observation times, not network arrival or exchange times).
- `previous_chunk_sha256` (null for the first), `requires_prior_chunks`
  (whether a predecessor exists), `standalone=false`,
  `continuity="local_sequence_only; reconnects_and_network_gaps_possible"`,
  `dependencies="prior_chunk_chain_contains_earlier_generation_baselines"`,
  and `seal_reason` (`rotation` or the terminal reason).

Preserve the whole session chain: even a first chunk is not a claim of complete
baselines, and later chunks can depend on earlier snapshots. The chain lives in
memory, so removing an already archived predecessor does not break subsequent
seals. A new process starts a new recording ID, sequence and hash chain; order
session directory names chronologically. There is no cross-session chain.

## Reading sealed chunks

`pmkt.streaming.raw_reader` reads existing sessions without installing the
streaming extra. `list_session_chunks(session)` returns
`SessionChunks`: numerically ordered `SealedChunk` pairs (path and manifest dict)
and an `incomplete` tuple of paths. Unpaired chunks, orphan manifests, `.part`
and `.tmp` files are reported there and never decoded as sealed chunks. Other
session files are ignored. `load_session_metadata(session)` returns plain dicts
keyed by filename: required `PROVENANCE.json`, plus `FINAL.json` and `READY.json`
when present. Unknown metadata/manifest fields, including legacy disclaimers,
are retained without interpretation; unknown envelope fields are ignored.

`read_chunk(path, verify=True)` streams frozen `RawFrame` envelopes, with
`ManagedRawFrame` used for the managed fields described below. It checks
compressed SHA-256 and byte size before yielding, then frame count, first/last
sequence, consecutive sequences within the chunk, and envelope schema, venue
and recording identity against the manifest. Exhaust the iterator for all
checks: counts and endpoints are only known at EOF. `RawCaptureError` describes
malformed captures, unreadable files and verification mismatches. MD5,
manifest time bounds, generation summaries and disclaimer assertions are not
verified. Files must remain immutable throughout a read.

`read_session(session, verify=True)` reads the discovered pairs in chunk order,
checking identity, `previous_chunk_sha256` and sequence continuity between
adjacent chunks. Missing chunk numbers (including an archived prefix) yield a
`ChunkGap` in the stream **before** the next chunk's frames, then reading
resumes. `ChunkGap` is not a recorded envelope. It gives the missing chunk range
(`first_missing`, `last_missing`), `next_chunk`, the sequences on either side
(`previous_last_frame_seq` is null for a missing prefix) and
`missing_frame_count`, which is exact for recorded frames. Book state from
before a gap is unreliable: reset it and wait for fresh baselines.
The hash/sequence link across absent chunks cannot be verified. The next
available chunk must still name a predecessor hash, and its first sequence must
advance by at least one frame per missing chunk, since sealed chunks are never
empty. Adjacent bad links raise `RawCaptureError`.
A missing tail cannot be inferred from available chunks; inspect incomplete
paths and session metadata separately. `verify=False` skips integrity and chain
checks, while still requiring published pairs and typed envelopes and still
yielding `ChunkGap`.
Only discovery metadata and the current frame are retained, never a whole
session's frames.

`iter_venue_messages(frames)` yields `VenueMessage` for received `text` frames:
`frame` retains provenance, `value` is parsed JSON, `text` is the exact payload
for a single value, and `batch_index` is null. A JSON list yields one message per
element, with its zero-based index and exact element text (excluding surrounding
list separators/whitespace), never reserialized JSON. Scalars/null are also
parsed values; empty lists yield nothing. Non-JSON text yields `parsed=False`,
`value=None` and the original text. Every other envelope passes through as a
`RawFrame`, so diagnostics, sent subscriptions and control frames remain visible.
`ChunkGap` items also pass through unchanged.
For example (with an existing `session` path):

```python
from pmkt.streaming.raw_reader import (ChunkGap, VenueMessage,
    iter_venue_messages, list_session_chunks, load_session_metadata,
    read_session)
metadata = load_session_metadata(session)
chunks = list_session_chunks(session)
print("Incomplete evidence:", chunks.incomplete)
for item in iter_venue_messages(read_session(session)):
    if isinstance(item, ChunkGap):
        print("Missing chunks:", item.first_missing, item.last_missing,
              "frames lost:", item.missing_frame_count)
    elif isinstance(item, VenueMessage):
        print(item.frame.connection_generation, item.batch_index, item.value)
    else:
        print("Control/diagnostic:", item.frame_type, item.payload_raw)
```

Verification establishes local artifact integrity and ordering. The clocks
describe collector observation and the hashes cover the stored evidence.
`inspect_session(session)` and `pmkt inspect-raw-capture SESSION` exhaust the
same Python verifier and report counts, generations, recorded gaps and
incomplete files. The CLI exits `0` for clean verification, `1` for invalid or
empty evidence, and `3` for verified evidence with gaps or incomplete files.

## Managed-feed capture and book replay

`pmkt.streaming.NonblockingCaptureSink(session, venue=...)` uses the sealed
chunk writer from a worker thread and supports Windows and POSIX. Pass it as
`ManagedBookFeed(frame_observer=...)`, use one new directory per feed, and
`await sink.close()` after closing the feed. `queue_size` bounds queued
observations and `chunk_seconds` controls rotation. The default `gzip_level=None`
selects compact capture. An integer level selects gzip JSONL. `ChunkWriter` is also available as a synchronous building block
for a caller that owns its own storage thread.

The managed recording uses one UUID and one ordered chunk chain across all
shards in the feed. Its v1 envelopes append `shard_id` and `recv_ts_ns`. The
integer wall clock and `received_monotonic_ns` are provided by the observer at
observation time. `received_utc` is formatted from the wall clock with nine
fractional digits. UTF-8 bytes offered to the kernel are stored as `text`, and
other bytes are encoded as `binary_base64`. `connecting` and `connected` local
events carry shard instruments and native timeouts. `connected` also stores
the actual Kalshi subscription command ID and `use_yes_price` value. The
acknowledgement itself stays in the raw received data. `disconnected`,
`heartbeat`, `snapshot_request`, `snapshot_requested`, and `seq_gap` describe
the operations and liveness evidence applied by the managed feed. The managed
observer records at the feed boundary, where WebSocket-level control frames
are represented by the liveness evidence delivered by the client.

`CAPTURE_OPEN.part` is published before any frames and remains visible until
the writer drains successfully and publishes `FINAL.json`. Queue loss is
recorded in receipt order as a local `queue_gap` with a null shard, generation
`0`, and a `dropped_frames` count. Its clocks come from the next accepted
observation or, for a tail gap, the last dropped observation. Storage errors
stop that writer, preserve any `.part` or orphan chunk, and keep the open
marker. `FINAL.json` includes sealed chunk count, final chunk hash, saved
observations, queue drops, total drops, and error status. It also lets inspection
flag a missing sealed suffix. The open marker holds the last persisted status
and remains usable if the disk rejects the final status write. A process crash
can discard queued observations, so their exact count may be unavailable.
Readers should inspect the session once its writer has stopped.

The Rust program [`pmkt-capture-record`](../crates/pmkt-capture-record/README.md)
writes the same managed layout for many connections of one venue. `shard_id` is
the connection's number as text. It records the `subscription` messages it
sends instead of `connecting` and `connected` events. Together they are the
list of recorded markets. It stores the heartbeats it sends (`app_ping`) and
receives (`app_pong`, `ws_ping`, `ws_pong`) and the venue's close frame
(`ws_close`, empty if the frame has no code). Every ended socket leaves a local
`disconnected` event whose payload is the reason. A Kalshi
sequence gap is stored as `seq_gap` just before it. It has no `queue_gap`,
because it stops reading instead of dropping messages. In `PROVENANCE.json`,
`recorder` names the program, and `settings` holds the address, the `tuning`
and the caller's own settings under `selection`. `FINAL.json` adds `reason`: the caller's stop reason,
`signal`, `control_closed`, `unreadable_command`, `low_disk_space`,
`storage_error`, `writer_stopped` or `internal_error`. `partial` is false when
every received message is in a sealed chunk and no error occurred. After a stop
for low disk space the messages that arrived during the stop can be missing.
`dropped_frames_total` counts them, and `partial` is then true.

`pmkt record-market` controls that program. Three properties of its recordings
matter for research:

- For Polymarket, only connection 0 asks for `new_market`, `market_resolved` and
  `best_bid_ask` messages. Other markets' resolutions are therefore not in the
  recording. Closing times and results are in the venues' market data
  afterwards. The best prices follow from the book.
- A closed market stays subscribed until the next daily recording. After a
  reconnect Polymarket sends no book for it.
- Daily recordings overlap by at least 10 minutes and can both hold a message.

`pmkt.streaming.RawCaptureReplay(session)` is a single-pass iterator over
sealed `RawFrame` values, `ChunkGap` values, and `ReplayGap` diagnostics. It
feeds original received bytes to the live `ShardFeed` kernel in receipt order,
with a book state per shard. A Polymarket array is ingested in element order
before the iterator yields the frame. Call `replay.book(shard_id, instrument)`
after a step for `(bids, asks)` as exact-decimal ladders, or `None` when a book
is unavailable or the recording has not subscribed to it yet. Standalone captures use shard ID `"0"` and load instruments
from provenance or the observed subscription. For Kalshi, the replay uses the
recorded book subscription command and requires its matching acknowledgement.
Archives without a command ID emit `missing_kalshi_command_id` and retain the
raw frames for inspection.
Markets can join a running subscription through a recorded Polymarket
`operation: "subscribe"` message or a Kalshi `add_markets` command. Existing
books keep their state. Kalshi's reply to that command shares the sequence of
the book messages and is checked with them. A new generation can use a different
market list.
The live kernel supports the YES price basis. An explicit different basis
yields `unsupported_kalshi_price_mode` and leaves those books unavailable.

Missing chunks, recorded losses and sequence errors clear existing book state.
So does silence without a heartbeat, for 25 seconds on Polymarket and 60 on
Kalshi. A recording whose provenance names a `recorder` is exempt, because that
program ends silent sockets itself and records `disconnected`.
A new generation requires new baselines and its own Kalshi acknowledgement.
Within the same generation, replay can reuse an already verified matching
acknowledgement to accept a fresh baseline after a gap. A corrupt chunk raises
`RawCaptureError` and invalidates the previously available books. Consume
through EOF to check counts and see the evidence of an incomplete tail.

Pass the legacy MT-P venue directory to the same API. The read-only adapter
loads `subscriptions.json` and hourly gzip JSONL envelopes `{t,m,s,g,f}`. It
preserves numeric tokens in the original `f` payload and uses the legacy
Kalshi client's known first command ID, `1`, in YES mode, with an observed
matching ack still required. Historical files lack probe evidence, so books
are observations of recorded state. Duplicate or missing hours cause a gap.
For `.part` and renamed `.unclean` files, replay reads complete rows and
invalidates state at both boundaries.

## Session files and failure semantics

`PROVENANCE.json` is written once and contains `venue`, `instance`, `url`,
`instrument_count`, `instruments`, `market_list` (the input's optional `source`),
`kalshi_channels` (null for Polymarket), `end_utc` (requested deadline),
`started_utc`, `recording_id`, `pid`, `source_hashes` (input list and recorder
module path mapped to SHA-256, MD5 and byte size), `event_loop` (`asyncio` or
`uvloop <version>`), `encoding`, `gzip_level` (null for compact), `lag_warn_ms`, and the disclaimer fields.
Only this object contains `raw_only=true`, `recording_v1=false`,
`reconstruction_pending=true`, `network_losslessness_proven=false`, and
`timestamp_semantics="collector_receive_not_network_arrival"` in new sessions.
Its `started_utc` and requested `end_utc` describe the collector session, not
exchange events.

`live_state.json` and `READY.json` contain the same state, atomically replaced
about every five seconds and at connection/final transitions, without heartbeat
fsync. They are observations, not durable commit markers. Keys are
`recording_id`, `venue`, `instance`, `session`, `updated_utc`, `connected`,
`ready`, `connection_generation`, `book_count_current_generation`,
`expected_book_count`, `subscribed_channels`, `frame_count`, `sealed_chunks`,
`disk`, `free_bytes`, `paused`, `dropped_frames_total`, `last_error`, the counters
and lag fields below. `updated_utc` is the collector's state-write time.
Readiness requires an initial book for **every requested instrument in the
current generation**, plus a connection.
At finalization `connected` and `ready` become false; prior readiness is reported
by `ready_generations`. Readiness does not validate a reconstructed book.

`FINAL.json` adds `reason`, `partial`, `final_chunk_sha256`, `closed_chunk_count`,
`active_partial_filename`, `end_utc` (collector's actual finalization time) and
`source_hashes`.
Reasons are `deadline`, `signal_or_control_storage_error`, `partial_<exception>`
or `partial_seal_<exception>`. Only `deadline` sets `partial=false`. A signal
remains partial even when its active chunk seals successfully. Fatal errors
retain `.part` where possible; a storage failure may prevent even FINAL from
being written. Existing sealed pairs remain evidence. An already-passed deadline
returns `end_already_passed` without creating a session.

Counters: `errors`, `reconnects`, `seq_gaps`, `gap_reconnects`,
`ready_generations`, `lag_warnings`, plus `dropped_frames_total`. Reconnects use
exponential backoff (1–30 seconds, ±20% jitter), reset on readiness or a stable
60-second connection. Receive silence triggers reconnection after 25 seconds
for Polymarket or 60 for Kalshi; control traffic extends liveness. Polymarket
sends an application ping every ten seconds. The receive coroutine yields every
128 buffered messages; a separate supervisor wakes every second. The supervisor
period is injectable for deterministic offline tests.

A Kalshi orderbook sequence jump on one subscription SID writes a local
`seq_gap` with `{"sid": ..., "expected": ..., "got": ...}`. It reconnects for
fresh snapshots at most once per `gap_reconnect_min_interval` seconds (library
default `GAP_RECONNECT_MIN_INTERVAL`, CLI `--gap-reconnect-min-interval`). Gaps
within that interval are recorded and logged, and leave a reconnect pending.
The next supervisor wake after the interval expires reconnects even without
another gap or incoming frame. Any replacement connection clears that pending
reconnect because it establishes fresh baselines. The disk thresholds are
`low_free` (`LOW_FREE`, CLI `--low-free`) and `critical_free` (`CRITICAL_FREE`, CLI
`--critical-free`), both in bytes, with `0 <= critical_free <= low_free`.
Below the low threshold, disk state is `low`: warning only, recording continues.
Below the critical threshold it is `critical`: writes pause and count dropped
frames.
On recovery a local `disk_pause_gap` records `{"dropped_frames": N}`, then the
recorder reconnects for fresh baselines. This is an explicit loss interval.
Normal ticks flush to the page cache, fsync is offloaded about every ten seconds,
and sealing fsyncs synchronously. These are not power-loss guarantees.

## Sampled lag

At each supervisor wake, sample only the latest received TEXT frame since the
previous wake, using its wall-clock `time.time_ns()` observation. Extract the
first Polymarket `"timestamp":"<milliseconds>"` or Kalshi numeric
`"sending_ts_ms":<milliseconds>` with the existing lightweight regex. No JSON
decode is added to the hot path. Timestamp-free frames consume the sample slot;
silence produces no exchange-lag sample. Negative lag remains visible as clock
skew. These diagnostic regex samples do not validate venue timestamp semantics.

The state files and FINAL contain `exchange_lag_ms_last`,
`exchange_lag_ms_p50_60s`, `exchange_lag_ms_max_60s`, `loop_lag_ms_max_60s`, and
`lag_samples_60s`. Exchange lag is observed wall time minus the extracted venue
time. Loop lag is nonnegative actual minus intended supervisor wake, in ms.
Samples expire after 60 seconds; absent metrics are null and sample count is zero.
After at least ten exchange samples, a median strictly above `--lag-warn-ms`
(library default `LAG_WARN_MS`) emits a warning, at most once per minute. A
non-null median at or below the threshold emits one recovery; silence alone is
not recovery.
`lag_warnings` counts warnings. Minute summaries include the median/max exchange
lag and max loop lag.

## Logging

The module uses the standard `logging` logger named
`pmkt.streaming.raw_capture`. Event names are log messages; structured context
(instance, generation, counters, lag or error fields) is available as attributes
on each `LogRecord` through `extra`. Standard record timestamps describe log
emission. The CLI configures INFO logging to stderr when no handlers are already
configured; library callers control their own logging. Journal JSON formatting
belongs to downstream deployment tooling. The separate WebSocket client logger
remains capped at INFO to prevent DEBUG handshake logs from emitting signed
headers, and echoed header values remain redacted from transport errors.

## Contract ownership

These versioned JSON artifact schemas are not tabular registry schemas.
`data.registry` and `schema_lifecycle.json` cover registered table versions, so
no table registration, column migration or lifecycle catalog entry is added.
This document owns the exact artifact contract; the data dictionary and glossary
link here for the raw artifact contract. Changes to retained
field names, ordering or semantics require a deliberate compatibility decision.

Deployment, upload/archive verification, market-list construction and credential
loading belong to downstream operator workflows. Use `inspect-raw-capture` to
verify sealed raw chunks and `dataset validate-manifest` to validate local dataset manifests.
