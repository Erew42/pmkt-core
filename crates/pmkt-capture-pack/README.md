# Compact public capture chunks

`ChunkWriter` packs a stream of public WebSocket observations into one independently
decodable chunk. `ChunkReader` implements `Read` and emits UTF-8 JSONL with the
same envelope fields, sequence, clock values, direction and **exact payload
string**. JSON escaping around the payload may differ. The writer derives the v1
schema from the venue. It preserves the optional managed timestamp and nullable
shard together. Storage, rotation, manifests and network I/O belong to the caller.

## What gets smaller

The encoder recognizes exact spellings of Polymarket price changes and
best-bid/ask quotes, and Kalshi book deltas. It checks separators, numeric
spelling, derived values and the complete suffix before committing. A second
price change only becomes a mirror when all complementary fields match. A quote
can refer to either asset after a pair defines its market. Identifier hints
always check the full key. Timestamps, sizes and prices use integers throughout.
An unfamiliar field, layout, precision, timestamp or asset keeps the original
payload verbatim. This is a byte codec and makes no decision about book validity.

## Format version 2

* A chunk starts with the eight bytes `PMKTPK 00 02` (six ASCII bytes, zero,
  version). Each block stores the 17 columns in the order defined in
  [lib.rs](src/lib.rs). Each column has little-endian u32 uncompressed and
  compressed lengths followed by one checksummed zstd frame. A zero first
  length terminates the chunk. A missing terminator or extra bytes are errors.
* Clock and sequence deltas use wrapping subtraction, zigzag and unsigned
  base-128 encoding. Each block consumes all its columns. Dictionaries and
  delta bases persist across flushes and reset on chunk creation.
* Each observation stores one wall-clock delta in nanoseconds, separate from
  its monotonic delta. The reader regenerates `received_utc` from the wall
  clock. Local observations (tag 0) use microsecond precision and omit a zero
  fraction. Supplied timestamps use nine digits. Tags 1 and 2 also expose
  `recv_ts_ns` with a null or named shard respectively. Tag 3 carries a
  supplied clock without adding managed fields to an ordinary envelope.
* The reader also accepts version 1 (`PMKTPK 00 01`), which stored UTC strings
  in metadata and advanced the wall column only on managed frames. The first
  eight bytes distinguish versions. Readers predating version 2 need an upgrade.
* The writer flushes at 8 MiB of column data plus at most the last frame.
  Payloads are limited to 32 MiB to accommodate the recorder's 16 MiB binary
  messages after base64. Individual metadata strings are limited to 64 KiB.
  Identifiers over 256 bytes use the verbatim path. The decoder rejects blocks
  over 48 MiB before allocating their column contents. Rotate chunks to limit
  cumulative dictionary growth.
* Finish the writer before publishing. Discard output following a failed write.
  Read to EOF for structural checks. Verify the manifest hash first for artifact
  identity and integrity, including block order and completeness.

## Verification

Run from the repository root with a stable Rust toolchain.

```sh
cargo test --manifest-path crates/pmkt-capture-pack/Cargo.toml --release --locked
cargo test --manifest-path crates/pmkt-capture-pack/Cargo.toml --release --locked -- --ignored --nocapture
```

The optional throughput probe uses generated venue-shaped messages, one writer
and an in-memory destination. Compare repeated runs of the same build profile
on the same machine. Its elapsed time excludes input generation, network reads,
disk I/O and decoding. Its compression ratio is specific to the repetitive input.
