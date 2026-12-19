# pmkt-capture-convert

Standalone Rust batch converter that reads verified `pmkt` raw WebSocket capture sessions (`.jsonl.gz` or `.jsonl.zst` plus `.manifest.json` hash chains) and emits 4 Zstandard-compressed Parquet tables:

- `book_updates.parquet` — Polymarket `price_change` (`size_abs`) and Kalshi `orderbook_delta` (`size_delta`), sorted per row group by `(market_id, conn_epoch, local_frame_seq, batch_index, item_idx)`.
- `book_snapshots.parquet` — 1 row per snapshot with `side1_present`/`side2_present` and nested `List<Struct<price, size>>` ladders (Polymarket `bids`/`asks`, Kalshi native `yes`/`no`).
- `trades.parquet` — Polymarket `last_trade_price` and Kalshi `trade` (retaining `taker_side`, `taker_outcome_side`, and `taker_book_side`).
- `events_other.parquet` — control frames, capture gaps (`chunk_gap`, `seq_gap`, `queue_gap`, `disk_pause_gap`), lifecycle/metadata events, and any fail-closed `precision_fallback` / `parse_fallback` payloads.

All 4 tables are always emitted (schema-only Parquet files when a table has 0 rows), and output directories must be fresh or empty so each output directory represents one consistent generation. Prices and sizes are stored as Parquet `Decimal(18, 6)` backed by physical `INT64` (exact to 6 fractional digits; values exceeding 6 fractional digits fail closed into `events_other` rather than rounding).

This crate is intentionally excluded from the root Python/maturin Cargo workspace so `pmkt-engine`, `pmkt-py`, and Python wheels/sdists do not depend on Arrow or Parquet.

## Usage

```bash
# Run unit and fixture integration tests
cargo test --manifest-path crates/pmkt-capture-convert/Cargo.toml --locked

# Convert a verified raw capture session directory
cargo run --release --manifest-path crates/pmkt-capture-convert/Cargo.toml -- \
  --session <SESSION_DIR> --out <OUT_DIR>

# Convert standalone raw capture file(s) without manifests
cargo run --release --manifest-path crates/pmkt-capture-convert/Cargo.toml -- \
  -i tests/fixtures/raw_capture/polymarket_00.jsonl.gz -o <OUT_DIR>
```
