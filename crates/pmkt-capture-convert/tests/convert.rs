use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use flate2::Compression;
use flate2::write::GzEncoder;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::reader::{FileReader, SerializedFileReader};
use pmkt_capture_convert::decimal::{
    ParseError, parse_decimal_str_micro, parse_iso_utc_ns, parse_kalshi_ts_fallback_ms,
};
use pmkt_capture_convert::reader::sha256_file;
use pmkt_capture_convert::{ConvertOptions, convert_files, convert_session};
use tempfile::TempDir;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn read_parquet_meta(path: &Path) -> SerializedFileReader<File> {
    let f = File::open(path).expect("open parquet");
    SerializedFileReader::new(f).expect("read parquet metadata")
}

fn read_batches(path: &Path) -> Vec<RecordBatch> {
    let f = File::open(path).expect("open parquet");
    ParquetRecordBatchReaderBuilder::try_new(f)
        .expect("parquet reader builder")
        .build()
        .expect("build reader")
        .map(|b| b.expect("read batch"))
        .collect()
}

#[test]
fn decimal_and_timestamp_parsers_are_exact_and_fail_closed() {
    assert_eq!(parse_decimal_str_micro("0.9420"), Ok(942_000));
    assert_eq!(parse_decimal_str_micro("0.985"), Ok(985_000));
    assert_eq!(parse_decimal_str_micro("-9.27"), Ok(-9_270_000));
    assert_eq!(parse_decimal_str_micro("1.000000"), Ok(1_000_000));
    assert_eq!(parse_decimal_str_micro("0.12345600"), Ok(123_456));
    assert_eq!(parse_decimal_str_micro("1e-4"), Ok(100));
    assert_eq!(parse_decimal_str_micro("2.5E-3"), Ok(2_500));
    assert_eq!(parse_decimal_str_micro("1.5e2"), Ok(150_000_000));
    assert_eq!(parse_decimal_str_micro("0.0e-20"), Ok(0));
    assert_eq!(
        parse_decimal_str_micro("999999999999.999999"),
        Ok(999_999_999_999_999_999)
    );
    // Exact Decimal(18, 6) ceiling enforced (>= 10^12 fails OutOfRange).
    assert_eq!(
        parse_decimal_str_micro("1000000000000"),
        Err(ParseError::OutOfRange)
    );
    // >6 non-zero fractional digits fail with PrecisionExceeded (not OutOfRange/Invalid).
    assert_eq!(
        parse_decimal_str_micro("0.1234567"),
        Err(ParseError::PrecisionExceeded)
    );
    assert_eq!(
        parse_decimal_str_micro("1e-7"),
        Err(ParseError::PrecisionExceeded)
    );
    assert_eq!(
        parse_decimal_str_micro("1.00000000000000001"),
        Err(ParseError::PrecisionExceeded)
    );
    assert_eq!(parse_decimal_str_micro("NaN"), Err(ParseError::Invalid));
    assert_eq!(parse_decimal_str_micro(""), Err(ParseError::Invalid));
    assert_eq!(parse_decimal_str_micro("1e"), Err(ParseError::Invalid));

    let ns = parse_iso_utc_ns("2026-11-03T02:34:37.109000+00:00").expect("valid utc");
    assert_eq!(ns % 1_000_000_000, 109_000_000);
    assert_eq!(
        ns,
        parse_iso_utc_ns("2026-11-03T04:34:37.109+02").expect("+HH")
    );
    assert_eq!(
        ns,
        parse_iso_utc_ns("2026-11-03T04:34:37.109+0200").expect("+HHMM")
    );
    assert!(parse_iso_utc_ns("2024-02-29T00:00:00Z").is_ok());
    assert_eq!(
        parse_iso_utc_ns("2026-02-29T00:00:00Z"),
        Err(ParseError::OutOfRange)
    );
    assert_eq!(
        parse_iso_utc_ns("2026-11-03T02:34:37"),
        Err(ParseError::Invalid)
    );
    // Non-ASCII timezone must return Err without panicking on char boundary.
    assert_eq!(
        parse_iso_utc_ns("2026-11-03T02:34:37+é0:00"),
        Err(ParseError::Invalid)
    );

    assert_eq!(
        parse_kalshi_ts_fallback_ms(Some(&serde_json::json!(1_793_673_277))),
        Some(1_793_673_277_000)
    );
    assert_eq!(
        parse_kalshi_ts_fallback_ms(Some(&serde_json::json!(1_793_673_277_445i64))),
        Some(1_793_673_277_445)
    );
    assert_eq!(
        parse_kalshi_ts_fallback_ms(Some(&serde_json::json!("2026-11-03T02:34:37.109Z"))),
        Some(ns / 1_000_000)
    );
}

#[test]
fn converts_real_fixtures_with_delta_encoding_and_kalshi_trade_fields() {
    let fixtures = repo_root().join("tests/fixtures/raw_capture");

    // 1. Polymarket fixture into a non-existent dir (atomic directory staging)
    let pm_parent = TempDir::new().unwrap();
    let pm_out = pm_parent.path().join("pm_out");
    let pm_summary = convert_files(
        &[fixtures.join("polymarket_00.jsonl.gz")],
        &pm_out,
        &ConvertOptions::default(),
    )
    .expect("convert polymarket fixture");

    assert_eq!(pm_summary.venue.as_deref(), Some("polymarket"));
    assert_eq!(pm_summary.stats.frames_read, 205);
    assert_eq!(pm_summary.stats.precision_fallbacks, 0);
    assert_eq!(pm_summary.stats.parse_fallbacks, 0);
    assert_eq!(pm_summary.stats.unknown_field_rows, 0);
    assert_eq!(pm_summary.stats.book_updates, 350);
    assert_eq!(pm_summary.stats.book_snapshots, 1);
    assert_eq!(pm_summary.stats.trades, 1);
    assert_eq!(pm_summary.stats.events_other, 28);

    // Confirm reusing a non-empty output directory is refused cleanly!
    let reuse_err = convert_files(
        &[fixtures.join("polymarket_00.jsonl.gz")],
        &pm_out,
        &ConvertOptions::default(),
    )
    .expect_err("non-empty output dir must be rejected");
    assert!(reuse_err.to_string().contains("not empty"), "{reuse_err}");

    // Confirm Decimal(18,6) is stored physically as INT64 and DELTA_BINARY_PACKED is active!
    let reader = read_parquet_meta(&pm_out.join("book_updates.parquet"));
    let schema = reader.metadata().file_metadata().schema_descr();
    for col_name in ["price", "size_abs", "size_delta"] {
        let col = schema
            .columns()
            .iter()
            .find(|c| c.name() == col_name)
            .unwrap_or_else(|| panic!("missing column {col_name}"));
        assert_eq!(col.physical_type(), PhysicalType::INT64);
        assert_eq!(
            format!("{:?}", col.logical_type()),
            "Some(Decimal { scale: 6, precision: 18 })"
        );
    }
    let rg = reader.metadata().row_group(0);
    for col_name in ["local_frame_seq", "recv_utc_ns", "recv_mono_ns"] {
        let idx = schema
            .columns()
            .iter()
            .position(|c| c.name() == col_name)
            .unwrap();
        let encodings = rg.column(idx).encodings();
        assert!(
            encodings.contains(&Encoding::DELTA_BINARY_PACKED),
            "{col_name} expected DELTA_BINARY_PACKED, got {encodings:?}"
        );
        assert!(
            !encodings.contains(&Encoding::RLE_DICTIONARY),
            "{col_name} must not fall back to RLE_DICTIONARY, got {encodings:?}"
        );
    }

    // 2. Kalshi fixture: ALL 4 tables written (even 0-row book_snapshots.parquet),
    //    trades retain taker_outcome_side + taker_book_side, lifecycle has NULL exchange_ts_ms!
    let kx_out = TempDir::new().unwrap();
    let kx_summary = convert_files(
        &[fixtures.join("kalshi_00.jsonl.gz")],
        kx_out.path(),
        &ConvertOptions::default(),
    )
    .expect("convert kalshi fixture");

    assert_eq!(kx_summary.venue.as_deref(), Some("kalshi"));
    assert_eq!(kx_summary.stats.frames_read, 203);
    assert_eq!(kx_summary.stats.precision_fallbacks, 0);
    assert_eq!(kx_summary.stats.parse_fallbacks, 0);
    assert_eq!(kx_summary.stats.unknown_field_rows, 0);
    assert_eq!(kx_summary.stats.book_updates, 189);
    assert_eq!(kx_summary.stats.book_snapshots, 0);
    assert_eq!(kx_summary.stats.trades, 1);
    assert_eq!(kx_summary.stats.events_other, 13);
    assert!(kx_out.path().join("book_updates.parquet").is_file());
    assert!(kx_out.path().join("book_snapshots.parquet").is_file());
    assert!(kx_out.path().join("trades.parquet").is_file());
    assert!(kx_out.path().join("events_other.parquet").is_file());

    let snap_meta = read_parquet_meta(&kx_out.path().join("book_snapshots.parquet"));
    assert_eq!(snap_meta.metadata().file_metadata().num_rows(), 0);

    let trade_batches = read_batches(&kx_out.path().join("trades.parquet"));
    assert_eq!(trade_batches.len(), 1);
    let tb = &trade_batches[0];
    let tos = tb
        .column_by_name("taker_outcome_side")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let tbs = tb
        .column_by_name("taker_book_side")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(tos.value(0), "yes");
    assert_eq!(tbs.value(0), "bid");

    // Verify Kalshi lifecycle rows do NOT fabricate exchange_ts_ms from sending_ts_ms.
    let other_batches = read_batches(&kx_out.path().join("events_other.parquet"));
    let ob = &other_batches[0];
    let kinds = ob
        .column_by_name("kind")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ex_ts = ob
        .column_by_name("exchange_ts_ms")
        .unwrap()
        .as_primitive::<Int64Type>();
    let send_ts = ob
        .column_by_name("sending_ts_ms")
        .unwrap()
        .as_primitive::<Int64Type>();
    let mut saw_lifecycle = false;
    for row in 0..ob.num_rows() {
        if kinds.value(row) == "market_lifecycle_v2" {
            saw_lifecycle = true;
            assert!(
                ex_ts.is_null(row),
                "lifecycle row must not copy sending_ts_ms into exchange_ts_ms"
            );
            assert!(send_ts.is_valid(row));
        }
    }
    assert!(saw_lifecycle);
}

#[allow(clippy::too_many_arguments)]
fn write_chunk(
    dir: &Path,
    index: u64,
    venue: &str,
    rec_id: &str,
    lines: &[String],
    first_seq: i64,
    prev_sha: Option<&str>,
    use_zstd: bool,
) -> String {
    let ext = if use_zstd { "zst" } else { "gz" };
    let filename = format!("chunk_{index:06}.jsonl.{ext}");
    let path = dir.join(&filename);
    if use_zstd {
        let mut enc = zstd::stream::write::Encoder::new(File::create(&path).unwrap(), 3).unwrap();
        for l in lines {
            writeln!(enc, "{l}").unwrap();
        }
        enc.finish().unwrap();
    } else {
        let mut enc = GzEncoder::new(File::create(&path).unwrap(), Compression::default());
        for l in lines {
            writeln!(enc, "{l}").unwrap();
        }
        enc.finish().unwrap();
    }
    let (sha, size) = sha256_file(&path).unwrap();
    let last_seq = first_seq + lines.len() as i64 - 1;
    let manifest = serde_json::json!({
        "schema": format!("{venue}.public_raw_chunk.v1"),
        "venue": venue,
        "recording_id": rec_id,
        "filename": filename,
        "sha256": sha,
        "size_bytes": size,
        "frame_count": lines.len(),
        "first_frame_seq": first_seq,
        "last_frame_seq": last_seq,
        "previous_chunk_sha256": prev_sha,
    });
    fs::write(
        dir.join(format!("{filename}.manifest.json")),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    sha
}

fn make_frame(venue: &str, rec_id: &str, seq: i64, frame_type: &str, payload: &str) -> String {
    serde_json::json!({
        "schema": format!("{venue}.public_raw_frame.v1"),
        "venue": venue,
        "recording_id": rec_id,
        "connection_generation": 1,
        "local_frame_seq": seq,
        "received_utc": "2026-11-03T02:34:37.109000+00:00",
        "received_monotonic_ns": 1_000_000u64 + (seq as u64) * 1000,
        "frame_type": frame_type,
        "direction": "received",
        "payload_raw": payload,
    })
    .to_string()
}

#[test]
fn verified_session_checks_hash_chain_gap_sort_key_keep_hashes_and_cleanup() {
    let sess = TempDir::new().unwrap();
    let rec = "rec-test-1";
    let local_frame = |seq, kind| {
        make_frame("polymarket", rec, seq, kind, "").replace("\"received\"", "\"local\"")
    };

    let book_payload = serde_json::json!({
        "event_type": "book",
        "market": "0xabc",
        "asset_id": "111",
        "timestamp": "1793673340000",
        "bids": [],
        "asks": [
            {"price": "0.55", "size": "1.0"},
            {"price": "0.55", "size": "12.345678"}
        ],
        "tick_size": "not-a-number",
        "hash": "deadbeef",
        "version": 7
    })
    .to_string();
    let batch_payload = serde_json::json!([
        {
            "event_type": "price_change",
            "market": "0xabc",
            "timestamp": "1793673340100",
            "outer_new_field": "hello",
            "price_changes": [
                {"asset_id": "111", "price": "0.54", "size": "50.25", "side": "BUY", "best_bid": "bad", "hash": "1234"},
                {"asset_id": "111", "price": "0.1234567", "size": "10", "side": "BUY"}
            ]
        },
        {
            "event_type": "price_change",
            "market": "0xabc",
            "timestamp": "1793673340150",
            "price_changes": []
        },
        {
            "event_type": "last_trade_price",
            "market": "0xabc",
            "asset_id": "111",
            "price": "0.55",
            "size": "5",
            "side": "BUY",
            "timestamp": "1793673340200"
        }
    ])
    .to_string();

    let sha1 = write_chunk(
        sess.path(),
        1,
        "polymarket",
        rec,
        &[
            make_frame("polymarket", rec, 1, "text", &book_payload),
            make_frame("polymarket", rec, 2, "text", &batch_payload),
        ],
        1,
        None,
        false,
    );

    let trade_payload = serde_json::json!({
        "event_type": "last_trade_price",
        "market": "0xabc",
        "asset_id": "111",
        "price": "0.56",
        "size": "2.5",
        "side": "SELL",
        "timestamp": "1793673340300"
    })
    .to_string();
    let sha2 = write_chunk(
        sess.path(),
        2,
        "polymarket",
        rec,
        &[
            make_frame("polymarket", rec, 3, "text", &trade_payload),
            local_frame(4, "heartbeat"),
            local_frame(5, "connected"),
        ],
        3,
        Some(&sha1),
        true,
    );

    // Chunk 4 (zstd): intentional gap (chunk 3 missing, sequence jumped to 10)
    let sha4 = write_chunk(
        sess.path(),
        4,
        "polymarket",
        rec,
        &[
            make_frame("polymarket", rec, 10, "app_pong", "PONG"),
            local_frame(11, "heartbeat"),
            make_frame("polymarket", rec, 12, "heartbeat", ""),
        ],
        10,
        Some("0000000000000000000000000000000000000000000000000000000000000000"),
        true,
    );

    fs::write(sess.path().join("chunk_000005.jsonl.gz.part"), b"partial").unwrap();

    let out = TempDir::new().unwrap();
    let opts = ConvertOptions {
        keep_hashes: true,
        ..ConvertOptions::default()
    };
    let summary = convert_session(sess.path(), out.path(), &opts).expect("verified conversion");

    let mut published: Vec<_> = fs::read_dir(out.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    published.sort();
    assert_eq!(published, ["conversion_summary.json", "part-000001"]);
    assert!(summary.verified);
    assert_eq!(summary.chunks_processed, 3);
    assert_eq!(summary.incomplete_files, vec!["chunk_000005.jsonl.gz.part"]);
    assert_eq!(summary.stats.frames_read, 8);
    assert_eq!(summary.stats.local_heartbeats_skipped, 2);
    assert_eq!(summary.stats.book_snapshots, 1); // malformed tick_size kept the snapshot intact!
    assert_eq!(summary.stats.book_updates, 1); // malformed best_bid kept the depth update intact!
    assert_eq!(summary.stats.trades, 2);
    assert_eq!(summary.stats.precision_fallbacks, 1);
    assert_eq!(summary.stats.chunk_gaps, 1);
    assert_eq!(summary.stats.unknown_field_rows, 2); // version: 7 + outer_new_field (hash not counted as drift!)
    assert_eq!(summary.stats.events_other, 6);
    assert_eq!(summary.chunk_sha256s, [sha1, sha2.clone(), sha4]);

    // Verify chunk_gap row sorts strictly before frame 10 and has NULL receive clock.
    let other_batches = read_batches(&out.path().join("part-000001/events_other.parquet"));
    let ob = &other_batches[0];
    let kinds = ob
        .column_by_name("kind")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let seqs = ob
        .column_by_name("local_frame_seq")
        .unwrap()
        .as_primitive::<Int64Type>();
    let batch_idx = ob
        .column_by_name("batch_index")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let recv_utc = ob
        .column_by_name("recv_utc_ns")
        .unwrap()
        .as_primitive::<Int64Type>();
    assert_eq!(seqs.values().as_ref(), &[2, 2, 5, 9, 10, 12]);
    let gap_row = 3;
    assert_eq!(kinds.value(2), "connected");
    assert_eq!(kinds.value(gap_row), "chunk_gap");
    assert_eq!(kinds.value(4), "app_pong");
    assert_eq!(kinds.value(5), "heartbeat"); // Received, not local.
    assert_eq!(batch_idx.value(gap_row), -1);
    assert!(recv_utc.is_null(gap_row));

    // Fill the gap with a misnumbered heartbeat. Its sequence error must precede
    // the now-invalid predecessor hash on chunk 4.
    write_chunk(
        sess.path(),
        3,
        "polymarket",
        rec,
        &[local_frame(7, "heartbeat")],
        6,
        Some(&sha2),
        true,
    );
    let failed = out.path().join("failed");
    let one_chunk_parts = ConvertOptions {
        part_chunks: 1,
        ..opts.clone()
    };
    let err = convert_session(sess.path(), &failed, &one_chunk_parts).unwrap_err();
    assert!(
        err.to_string()
            .contains("expected local_frame_seq 6, got 7"),
        "{err}"
    );
    assert!(!failed.exists());

    // Tamper with chunk 2 after flushing chunk 1 (row_group_rows = 1) and verify
    // zero .parquet or .parquet.tmp files are left behind on failure!
    let mut bad = fs::read(sess.path().join("chunk_000002.jsonl.zst")).unwrap();
    bad[0] ^= 0xff;
    fs::write(sess.path().join("chunk_000002.jsonl.zst"), bad).unwrap();
    let out2 = TempDir::new().unwrap();
    let fail_opts = ConvertOptions {
        row_group_rows: 1,
        part_chunks: 1,
        ..ConvertOptions::default()
    };
    let err = convert_session(sess.path(), out2.path(), &fail_opts)
        .expect_err("tampered chunk must fail sha256 verification");
    assert!(err.to_string().contains("sha256 mismatch"), "{err}");
    let leftovers: Vec<_> = fs::read_dir(out2.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(
        leftovers.is_empty(),
        "expected clean output dir on failure, found {leftovers:?}"
    );
}

#[test]
fn managed_session_final_json_and_duplicate_keys_match_raw_reader() {
    let sess = TempDir::new().unwrap();
    let rec = "rec-managed";
    let f1 = make_frame("kalshi", rec, 1, "ws_pong", "");
    let sha1 = write_chunk(sess.path(), 1, "kalshi", rec, &[f1], 1, None, false);

    // Managed PROVENANCE.json with missing FINAL.json -> FINAL.json reported incomplete!
    fs::write(
        sess.path().join("PROVENANCE.json"),
        serde_json::to_vec(&serde_json::json!({
            "capture_format": "managed_book.v1",
            "venue": "kalshi"
        }))
        .unwrap(),
    )
    .unwrap();

    let out1 = TempDir::new().unwrap();
    let s1 = convert_session(sess.path(), out1.path(), &ConvertOptions::default()).unwrap();
    assert_eq!(s1.incomplete_files, vec!["FINAL.json"]);

    // Managed FINAL.json declaring missing tail (closed_chunk_count = 3, only 1 on disk)
    fs::write(
        sess.path().join("FINAL.json"),
        serde_json::to_vec(&serde_json::json!({
            "capture_format": "managed_book.v1",
            "partial": false,
            "closed_chunk_count": 3,
            "final_chunk_sha256": sha1
        }))
        .unwrap(),
    )
    .unwrap();
    let out2 = TempDir::new().unwrap();
    let s2 = convert_session(sess.path(), out2.path(), &ConvertOptions::default()).unwrap();
    assert_eq!(s2.incomplete_files, vec!["FINAL.json"]);

    // Complete managed FINAL.json -> incomplete_files is empty!
    fs::write(
        sess.path().join("FINAL.json"),
        serde_json::to_vec(&serde_json::json!({
            "capture_format": "managed_book.v1",
            "partial": false,
            "closed_chunk_count": 1,
            "final_chunk_sha256": sha1
        }))
        .unwrap(),
    )
    .unwrap();
    let out3 = TempDir::new().unwrap();
    let s3 = convert_session(sess.path(), out3.path(), &ConvertOptions::default()).unwrap();
    assert!(s3.incomplete_files.is_empty());

    // Duplicate key in manifest must be rejected!
    let mpath = sess.path().join("chunk_000001.jsonl.gz.manifest.json");
    let raw = fs::read_to_string(&mpath).unwrap();
    let dup = raw.replacen("\"venue\":", "\"venue\":\"kalshi\",\"venue\":", 1);
    fs::write(&mpath, dup).unwrap();
    let out4 = TempDir::new().unwrap();
    let err = convert_session(sess.path(), out4.path(), &ConvertOptions::default())
        .expect_err("duplicate manifest key must fail");
    assert!(format!("{err:#}").contains("duplicate JSON key"), "{err:#}");
}

#[test]
fn rejects_duplicate_chunk_index_and_missing_previous_hash_key() {
    let dup_dir = TempDir::new().unwrap();
    let f1 = make_frame("kalshi", "rec-d", 1, "ws_pong", "");
    write_chunk(
        dup_dir.path(),
        1,
        "kalshi",
        "rec-d",
        std::slice::from_ref(&f1),
        1,
        None,
        false,
    );
    write_chunk(
        dup_dir.path(),
        1,
        "kalshi",
        "rec-d",
        std::slice::from_ref(&f1),
        1,
        None,
        true,
    );
    let out = TempDir::new().unwrap();
    let err = convert_session(dup_dir.path(), out.path(), &ConvertOptions::default())
        .expect_err("duplicate chunk index must fail");
    assert!(
        err.to_string().contains("duplicate published chunk index"),
        "{err}"
    );

    let miss_dir = TempDir::new().unwrap();
    write_chunk(miss_dir.path(), 1, "kalshi", "rec-m", &[f1], 1, None, false);
    let mpath = miss_dir.path().join("chunk_000001.jsonl.gz.manifest.json");
    let mut val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&mpath).unwrap()).unwrap();
    val.as_object_mut().unwrap().remove("previous_chunk_sha256");
    fs::write(&mpath, serde_json::to_vec(&val).unwrap()).unwrap();
    let out2 = TempDir::new().unwrap();
    let err2 = convert_session(miss_dir.path(), out2.path(), &ConvertOptions::default())
        .expect_err("manifest missing previous_chunk_sha256 key must fail");
    assert!(err2.to_string().contains("previous_chunk_sha256"), "{err2}");
}

#[test]
fn fallback_classification_arbitrary_precision_negative_trade_and_snapshot_rg_size() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("edge.jsonl");
    let mut lines = Vec::new();
    // 1. JSON float literal with >6 decimals (only caught with serde_json/arbitrary_precision!)
    let json_float_prec = r#"{"event_type":"price_change","market":"0x1","timestamp":"1793673340000","price_changes":[{"asset_id":"a1","price":"0.5","size":1.00000000000000001,"side":"BUY"}]}"#;
    lines.push(make_frame("polymarket", "r", 1, "text", json_float_prec));
    // 2. Out-of-range price ("45") -> parse_fallback (NOT precision_fallback!)
    let cent_price = r#"{"event_type":"price_change","market":"0x1","timestamp":"1793673340001","price_changes":[{"asset_id":"a1","price":"45","size":"10","side":"BUY"}]}"#;
    lines.push(make_frame("polymarket", "r", 2, "text", cent_price));
    // 3. Size >= 10^12 (exceeds Decimal(18,6)) -> parse_fallback!
    let huge_size = r#"{"event_type":"price_change","market":"0x1","timestamp":"1793673340002","price_changes":[{"asset_id":"a1","price":"0.5","size":"1000000000000","side":"BUY"}]}"#;
    lines.push(make_frame("polymarket", "r", 3, "text", huge_size));
    // 4. Negative trade size -> parse_fallback!
    let neg_trade = r#"{"event_type":"last_trade_price","market":"0x1","asset_id":"a1","price":"0.5","size":"-5","side":"BUY","timestamp":"1793673340003"}"#;
    lines.push(make_frame("polymarket", "r", 4, "text", neg_trade));
    // 5. 25 snapshots with row_group_rows=100 -> snapshot RG cap = 10 -> 3 row groups [10, 10, 5]
    let snap = r#"{"event_type":"book","market":"0x1","asset_id":"a1","timestamp":"1793673340004","bids":[{"price":"0.49","size":"10"}],"asks":[{"price":"0.51","size":"10"}]}"#;
    for i in 0..25 {
        lines.push(make_frame("polymarket", "r", 5 + i, "text", snap));
    }
    fs::write(&path, lines.join("\n") + "\n").unwrap();

    let out = TempDir::new().unwrap();
    let opts = ConvertOptions {
        row_group_rows: 100,
        ..ConvertOptions::default()
    };
    let summary = convert_files(&[path], out.path(), &opts).unwrap();
    assert_eq!(summary.stats.precision_fallbacks, 1); // ONLY the 1.00000000000000001 float!
    assert_eq!(summary.stats.parse_fallbacks, 3); // "45", "1000000000000", "-5"
    assert_eq!(summary.stats.book_snapshots, 25);
    assert_eq!(summary.stats.book_updates, 0);
    assert_eq!(summary.stats.trades, 0);

    let snap_meta = read_parquet_meta(&out.path().join("book_snapshots.parquet"));
    assert_eq!(snap_meta.metadata().num_row_groups(), 3);
    assert_eq!(snap_meta.metadata().row_group(0).num_rows(), 10);
    assert_eq!(snap_meta.metadata().row_group(1).num_rows(), 10);
    assert_eq!(snap_meta.metadata().row_group(2).num_rows(), 5);
}

#[test]
fn verified_compact_capture_preserves_shard_and_observation_time() {
    use pmkt_capture_pack::{ChunkWriter, Frame, Receipt};
    let dir = TempDir::new().unwrap();
    let name = "chunk_000001.pmktpack";
    let path = dir.path().join(name);
    let mut writer = ChunkWriter::new(File::create(&path).unwrap()).unwrap();
    let frame = Frame {
        venue: "polymarket",
        recording_id: "rec",
        connection_generation: 1,
        local_frame_seq: 1,
        received_monotonic_ns: 7,
        frame_type: "text",
        direction: "received",
        payload_raw: r#"{"event_type":"book","asset_id":"111","market":"0xabc","timestamp":"1793673340000","bids":[],"asks":[]}"#,
        receipt: Receipt::Managed {
            shard_id: Some("p07"),
            recv_ts_ns: 1793673277109000007,
        },
    };
    writer.push(frame).unwrap();
    writer.flush_block().unwrap();
    writer
        .push(Frame {
            local_frame_seq: 2,
            frame_type: "queue_gap",
            direction: "local",
            payload_raw: r#"{"dropped_frames":2}"#,
            receipt: Receipt::Managed {
                shard_id: None,
                recv_ts_ns: 1793673277109000007,
            },
            ..frame
        })
        .unwrap();
    writer.finish().unwrap();
    let (sha, size) = sha256_file(&path).unwrap();
    let manifest = serde_json::json!({
        "schema":"polymarket.public_raw_chunk.v1","venue":"polymarket","recording_id":"rec",
        "filename":name,"encoding":"pmktpack.v2","sha256":sha,"size_bytes":size,
        "frame_count":2,"first_frame_seq":1,"last_frame_seq":2,"previous_chunk_sha256":null
    });
    fs::write(
        dir.path().join(format!("{name}.manifest.json")),
        manifest.to_string(),
    )
    .unwrap();
    let out = TempDir::new().unwrap();
    let summary = convert_session(dir.path(), out.path(), &ConvertOptions::default()).unwrap();
    assert!(summary.verified);
    assert_eq!(summary.stats.frames_read, 2);
    assert_eq!(summary.stats.book_snapshots, 1);
    assert_eq!(summary.stats.events_other, 1);
    let batches = read_batches(&out.path().join("part-000001/book_snapshots.parquet"));
    let batch = &batches[0];
    let shard = batch
        .column_by_name("shard_id")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(shard.value(0), "p07");
    let time = batch
        .column_by_name("recv_utc_ns")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(time.value(0), 1793673277109000007);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"!")
        .unwrap();
    let damaged = TempDir::new().unwrap();
    assert!(convert_session(dir.path(), damaged.path(), &ConvertOptions::default()).is_err());
}

fn strings(batches: &[RecordBatch], column: &str) -> Vec<String> {
    let cells = batches.iter().flat_map(|b| {
        let column = b.column_by_name(column).unwrap().as_string::<i32>();
        column.iter().map(|v| v.unwrap_or("-").to_owned())
    });
    cells.collect()
}

fn markets(names: &[&str]) -> Option<BTreeSet<String>> {
    Some(names.iter().map(|n| (*n).to_owned()).collect())
}

#[test]
fn parts_hold_the_same_rows_in_the_same_order_as_one_conversion() {
    let sess = TempDir::new().unwrap();
    let change = |seq: i64| {
        let payload = serde_json::json!({
            "event_type": "price_change", "market": "0xabc", "timestamp": "1793673340100",
            "price_changes": [{"asset_id": format!("{seq}"), "price": "0.5", "size": "1", "side": "BUY"}]
        });
        make_frame("polymarket", "rec", seq, "text", &payload.to_string())
    };
    let mut previous = None;
    // Chunk 3 is missing, so the second part has to start with the gap.
    for (index, first_seq) in [(1, 1), (2, 3), (4, 7), (5, 9)] {
        let lines = [change(first_seq), change(first_seq + 1)];
        let sha = write_chunk(
            sess.path(),
            index,
            "polymarket",
            "rec",
            &lines,
            first_seq,
            previous.as_deref(),
            true,
        );
        previous = Some(sha);
    }

    let out = TempDir::new().unwrap();
    let convert = |name: &str, part_chunks| {
        let opts = ConvertOptions {
            part_chunks,
            ..ConvertOptions::default()
        };
        let summary = convert_session(sess.path(), &out.path().join(name), &opts).unwrap();
        let mut parts: Vec<_> = fs::read_dir(out.path().join(name))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_dir())
            .collect();
        parts.sort();
        let read = |table: &str| -> Vec<Vec<RecordBatch>> {
            let paths = parts.iter().map(|p| p.join(table));
            paths.map(|p| read_batches(&p)).collect()
        };
        let names: Vec<_> = parts
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap().to_owned())
            .collect();
        (
            summary,
            names,
            read("book_updates.parquet"),
            read("events_other.parquet"),
        )
    };
    let (one, one_names, one_updates, _) = convert("one", 60);
    let (many, many_names, many_updates, many_events) = convert("many", 2);

    assert_eq!(one_names, ["part-000001"]);
    assert_eq!(many_names, ["part-000001", "part-000004"]);
    let ids = |parts: &[Vec<RecordBatch>]| strings(&parts.concat(), "market_id");
    assert_eq!(
        ids(&many_updates),
        ["1", "2", "3", "4", "7", "8", "9", "10"]
    );
    assert_eq!(ids(&many_updates), ids(&one_updates));
    assert_eq!(strings(&many_events[1], "kind"), ["chunk_gap"]);
    assert_eq!(many.chunk_sha256s, one.chunk_sha256s);
    assert_eq!(many.stats.book_updates, one.stats.book_updates);
    assert_eq!(many.output_files_bytes.len(), 8);
}

#[test]
fn selected_polymarket_markets_keep_their_messages_and_everything_without_a_market() {
    let dir = TempDir::new().unwrap();
    let book = |market: &str, asset: &str| {
        serde_json::json!({
            "event_type": "book", "market": market, "asset_id": asset, "timestamp": "1793673340000",
            "bids": [{"price": "0.4", "size": "1"}], "asks": []
        })
    };
    let change = |market: &str, asset: &str| {
        serde_json::json!({
            "market": market, "timestamp": "1793673340100", "event_type": "price_change",
            "price_changes": [{"asset_id": asset, "price": "0.5", "size": "1", "side": "BUY"}]
        })
    };
    let news = serde_json::json!({
        "event_type": "new_market", "market": "0xother", "question": "Is \"market\":\"0xmine\" text?"
    });
    // One opening message holds the books of several markets.
    let opening = serde_json::json!([
        book("0xother", "3"),
        book("0xmine", "1"),
        book("0xmine", "2")
    ]);
    let payloads = [
        opening.to_string(),
        change("0xother", "3").to_string(),
        change("0xmine", "1").to_string(),
        news.to_string(),
        "PONG".to_owned(),
        r#"{"event_type":"notice"}"#.to_owned(),
        r#"{"market":"0xother""#.to_owned(),
    ];
    let lines: Vec<_> = (1..)
        .zip(&payloads)
        .map(|(seq, p)| make_frame("polymarket", "rec", seq, "text", p))
        .collect();
    write_chunk(dir.path(), 1, "polymarket", "rec", &lines, 1, None, true);

    let out = TempDir::new().unwrap();
    let opts = ConvertOptions {
        markets: markets(&["0xmine", "0xtypo"]),
        ..ConvertOptions::default()
    };
    let summary = convert_session(dir.path(), out.path(), &opts).unwrap();

    let read = |table: &str| read_batches(&out.path().join("part-000001").join(table));
    let snapshots = read("book_snapshots.parquet");
    assert_eq!(strings(&snapshots, "market_id"), ["1", "2"]);
    let positions = snapshots[0].column_by_name("batch_index").unwrap();
    let positions = positions.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(positions.values().as_ref(), &[1, 2]);
    assert_eq!(
        strings(&read("book_updates.parquet"), "parent_market_id"),
        ["0xmine"]
    );
    assert_eq!(
        strings(&read("events_other.parquet"), "kind"),
        ["app_pong", "notice", "parse_fallback"]
    );
    assert_eq!(summary.stats.frames_read, 7);
    assert_eq!(summary.stats.unselected_messages, 3);
    assert_eq!(summary.markets_without_data, ["0xtypo"]);
}

#[test]
fn selected_kalshi_markets_keep_event_and_subscription_messages() {
    let dir = TempDir::new().unwrap();
    let delta = |ticker: &str| {
        serde_json::json!({
            "type": "orderbook_delta", "sid": 2, "seq": 5,
            "msg": {"market_ticker": ticker, "price_dollars": "0.5000", "delta_fp": "1.00", "side": "yes"}
        })
    };
    let payloads = [
        delta("KXA-1"),
        delta("KXB-1"),
        serde_json::json!({"type": "market_lifecycle_v2", "sid": 1, "seq": 1, "msg": {"market_ticker": "KXB-1"}}),
        serde_json::json!({"type": "event_finalized", "sid": 1, "seq": 2, "msg": {"event_ticker": "KXB"}}),
        serde_json::json!({"type": "ok", "id": 1, "sid": 2, "seq": 6, "msg": {"market_tickers": ["KXB-1"]}}),
    ];
    let path = dir.path().join("raw.jsonl");
    let lines: Vec<_> = (1..)
        .zip(&payloads)
        .map(|(seq, p)| make_frame("kalshi", "rec", seq, "text", &p.to_string()))
        .collect();
    fs::write(&path, lines.join("\n")).unwrap();

    let out = TempDir::new().unwrap();
    let opts = ConvertOptions {
        markets: markets(&["KXA-1"]),
        ..ConvertOptions::default()
    };
    let summary = convert_files(&[path], out.path(), &opts).unwrap();

    let read = |table: &str| read_batches(&out.path().join(table));
    assert_eq!(
        strings(&read("book_updates.parquet"), "market_id"),
        ["KXA-1"]
    );
    assert_eq!(
        strings(&read("events_other.parquet"), "kind"),
        ["event_finalized", "ok"]
    );
    assert_eq!(summary.stats.unselected_messages, 2);
    assert!(summary.markets_without_data.is_empty());
}
