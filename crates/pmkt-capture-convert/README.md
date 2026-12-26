# pmkt-capture-convert

Standalone Rust batch converter that reads verified `pmkt` raw WebSocket capture sessions (`.pmktpack`, `.jsonl.gz` or `.jsonl.zst` plus `.manifest.json` hash chains) and emits 4 kinds of Zstandard-compressed Parquet tables:

- `book_updates.parquet` — Polymarket `price_change` (`size_abs`) and Kalshi `orderbook_delta` (`size_delta`).
- `book_snapshots.parquet` — 1 row per snapshot with `side1_present`/`side2_present` and nested `List<Struct<price, size>>` ladders (Polymarket `bids`/`asks`, Kalshi `yes`/`no`).
- `trades.parquet` — Polymarket `last_trade_price` and Kalshi `trade` (retaining `taker_side`, `taker_outcome_side`, and `taker_book_side`).
- `events_other.parquet` — control frames, capture gaps (`chunk_gap`, `seq_gap`, `queue_gap`, `disk_pause_gap`), lifecycle/metadata events, and any fail-closed `precision_fallback` / `parse_fallback` payloads.

A session is written in parts of 60 chunks (`--part-chunks`), about an hour of recording: `<OUT_DIR>/part-000001/`, `part-000061/` and so on, named after the part's first chunk. Read a whole table with `part-*/book_updates.parquet`; the parts sort in receipt order. Up to four parts are converted at a time, and memory depends on that number, not on the length of the recording. Standalone files (`-i`) give one set of tables directly in `<OUT_DIR>`.

All 4 tables are always emitted (schema-only Parquet files when a table has 0 rows) with rows in receipt order, and output directories must be fresh or empty so each output directory represents one consistent generation. Prices and sizes are stored as Parquet `Decimal(18, 6)` backed by physical `INT64` (exact to 6 fractional digits; values exceeding 6 fractional digits fail closed into `events_other` rather than rounding).

This crate is intentionally excluded from the root Python/maturin Cargo workspace so `pmkt-engine`, `pmkt-py`, and Python wheels/sdists do not depend on Arrow or Parquet.

## Reading the tables

The tables hold what the venue sent. They do not say whether a book was still valid at a given moment.

The converter checks and counts the recorder's local heartbeats (`frame_type = "heartbeat"`, `direction = "local"`) but omits them from `events_other`. They count toward both `stats.frames_read` and `stats.local_heartbeats_skipped` in `conversion_summary.json`. Missing `local_frame_seq` numbers in the tables alone do not indicate lost frames.

- **Kalshi `no` side:** `side` / `side2_levels` keep the price as received. pmkt recorders subscribe with `use_yes_price=true`, so `no` levels are already **YES-price asks**: best ask = `min(side2 price)`, not `1 - max(side2 price)`. The mode is in the `connected` or `subscription` payloads of `events_other` when the recorder wrote them.
- **Rebuilding a book:** process rows of one `shard_id` in `(local_frame_seq, batch_index, item_idx)` order. Start from a snapshot and drop the book when `conn_epoch` changes. Also drop it at a `chunk_gap`, `queue_gap`, `disk_pause_gap` or `seq_gap` row in `events_other`, until the next snapshot. A book ends at `disconnected` or at its `market_resolved` row. `pmkt.streaming.RawCaptureReplay` applies the exact rules on the raw session.
- **Polymarket `best_bid` / `best_ask`:** quotes the venue attached to the change. Within a burst they can be a few rows ahead of the rebuilt depth.
- **`events_other.market_id`:** the token or ticker when the message names one, otherwise the Polymarket condition ID. `new_market` and `market_resolved` list their tokens in `payload_raw.assets_ids`.
- **`verified`** covers the chunks that are present. Check `incomplete_files` and `stats.chunk_gaps` in `conversion_summary.json` for missing ones.

## Converting only some markets

`--markets <FILE>` takes one Polymarket condition ID or Kalshi market ticker per line. Messages about any other market are left out. Messages that name no single market stay: connection and subscription messages, gaps, Kalshi event news and unreadable payloads. `conversion_summary.json` stores the list under `options.markets`, the listed markets without any message under `markets_without_data`, and the number of messages left out under `stats.unselected_messages`. Each table's metadata has the number of listed markets as `pmkt.selected_markets`.

## Usage

```bash
# Run unit and fixture integration tests
cargo test --manifest-path crates/pmkt-capture-convert/Cargo.toml --locked

# Convert a verified raw capture session directory
cargo run --release --manifest-path crates/pmkt-capture-convert/Cargo.toml -- \
  --session <SESSION_DIR> --out <OUT_DIR> [--markets <FILE>]

# Convert standalone raw capture file(s) without manifests
cargo run --release --manifest-path crates/pmkt-capture-convert/Cargo.toml -- \
  -i tests/fixtures/raw_capture/polymarket_00.jsonl.gz -o <OUT_DIR>
```
