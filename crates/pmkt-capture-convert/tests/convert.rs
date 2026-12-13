use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::write::GzEncoder;
use parquet::basic::Type as PhysicalType;
use parquet::file::reader::{FileReader, SerializedFileReader};
use pmkt_capture_convert::decimal::{
    parse_decimal_str_micro, parse_iso_utc_ns, parse_kalshi_ts_fallback_ms,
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
    // >6 non-zero fractional digits must fail closed, never round.
    assert!(parse_decimal_str_micro("0.1234567").is_err());
    assert!(parse_decimal_str_micro("1e-7").is_err());
    assert!(parse_decimal_str_micro("NaN").is_err());
    assert!(parse_decimal_str_micro("").is_err());
    assert!(parse_decimal_str_micro("1e").is_err());

    let ns = parse_iso_utc_ns("2026-11-03T02:34:37.109000+00:00").expect("valid utc");
    assert_eq!(ns % 1_000_000_000, 109_000_000);
    // Offset forms from data_dictionary.md (+HH, +HHMM, +HH:MM)
    let ns_short = parse_iso_utc_ns("2026-11-03T04:34:37.109+02").expect("+HH offset");
    assert_eq!(ns, ns_short);
    let ns_hhmm = parse_iso_utc_ns("2026-11-03T04:34:37.109+0200").expect("+HHMM offset");
    assert_eq!(ns, ns_hhmm);
    // Leap year vs invalid calendar dates
    assert!(parse_iso_utc_ns("2024-02-29T00:00:00Z").is_ok());
    assert!(parse_iso_utc_ns("2026-02-29T00:00:00Z").is_err());
    assert!(parse_iso_utc_ns("2026-04-31T00:00:00Z").is_err());
    assert!(parse_iso_utc_ns("2026-11-03T02:34:37").is_err()); // naive rejected

    // Kalshi ts fallback converts Unix seconds (10 digits) to ms, preserves ms, parses ISO.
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
fn converts_real_polymarket_and_kalshi_fixtures() {
    let fixtures = repo_root().join("tests/fixtures/raw_capture");

    // 1. Polymarket fixture
    let pm_out = TempDir::new().unwrap();
    let pm_summary = convert_files(
        &[fixtures.join("polymarket_00.jsonl.gz")],
        pm_out.path(),
        &ConvertOptions::default(),
    )
    .expect("convert polymarket fixture");

    assert_eq!(pm_summary.stats.frames_read, 205);
    assert_eq!(pm_summary.stats.precision_fallbacks, 0);
    assert_eq!(pm_summary.stats.parse_fallbacks, 0);
    assert_eq!(pm_summary.stats.unknown_field_rows, 0);
    assert_eq!(pm_summary.stats.book_updates, 350);
    assert_eq!(pm_summary.stats.book_snapshots, 1);
    assert_eq!(pm_summary.stats.trades, 1);
    assert_eq!(pm_summary.stats.events_other, 28);
    assert!(pm_out.path().join("book_updates.parquet").is_file());
    assert!(pm_out.path().join("book_snapshots.parquet").is_file());
    assert!(pm_out.path().join("trades.parquet").is_file());
    assert!(pm_out.path().join("events_other.parquet").is_file());
    assert!(pm_out.path().join("conversion_summary.json").is_file());

    // Confirm Decimal(18,6) is stored physically as INT64 in Parquet!
    let reader = read_parquet_meta(&pm_out.path().join("book_updates.parquet"));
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
    // Confirm exchange_clock column is present
    assert!(
        schema
            .columns()
            .iter()
            .any(|c| c.name() == "exchange_clock")
    );

    // 2. Kalshi fixture
    let kx_out = TempDir::new().unwrap();
    let kx_summary = convert_files(
        &[fixtures.join("kalshi_00.jsonl.gz")],
        kx_out.path(),
        &ConvertOptions::default(),
    )
    .expect("convert kalshi fixture");

    assert_eq!(kx_summary.stats.frames_read, 203);
    assert_eq!(kx_summary.stats.precision_fallbacks, 0);
    assert_eq!(kx_summary.stats.parse_fallbacks, 0);
    assert_eq!(kx_summary.stats.unknown_field_rows, 0);
    assert_eq!(kx_summary.stats.book_updates, 189);
    assert_eq!(kx_summary.stats.book_snapshots, 0);
    assert_eq!(kx_summary.stats.trades, 1);
    assert_eq!(kx_summary.stats.events_other, 13); // 12 lifecycle + 1 ws_pong
    assert!(kx_out.path().join("book_updates.parquet").is_file());
    assert!(!kx_out.path().join("book_snapshots.parquet").exists());
    assert!(kx_out.path().join("trades.parquet").is_file());
    assert!(kx_out.path().join("events_other.parquet").is_file());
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
fn verified_session_checks_hash_chain_handles_zstd_gaps_and_cleans_tmp_on_failure() {
    let sess = TempDir::new().unwrap();
    let rec = "rec-test-1";

    let book_payload = serde_json::json!({
        "event_type": "book",
        "market": "0xabc",
        "asset_id": "111",
        "timestamp": "1793673340000",
        "bids": [],
        "asks": [{"price": "0.55", "size": "12.345678"}],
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
                {"asset_id": "111", "price": "0.54", "size": "50.25", "side": "BUY", "hash": "1234"},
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
        &[make_frame("polymarket", rec, 3, "text", &trade_payload)],
        3,
        Some(&sha1),
        true,
    );

    // Chunk 4 (zstd): intentional gap (chunk 3 missing, sequence jumped to 10)
    let _sha4 = write_chunk(
        sess.path(),
        4,
        "polymarket",
        rec,
        &[make_frame("polymarket", rec, 10, "app_pong", "PONG")],
        10,
        Some("0000000000000000000000000000000000000000000000000000000000000000"),
        true,
    );

    fs::write(sess.path().join("chunk_000005.jsonl.gz.part"), b"partial").unwrap();

    let out = TempDir::new().unwrap();
    let summary = convert_session(sess.path(), out.path(), &ConvertOptions::default())
        .expect("verified session conversion");

    assert!(summary.verified);
    assert_eq!(summary.chunks_processed, 3);
    assert_eq!(summary.incomplete_files, vec!["chunk_000005.jsonl.gz.part"]);
    assert_eq!(summary.stats.frames_read, 4);
    assert_eq!(summary.stats.book_snapshots, 1);
    assert_eq!(summary.stats.book_updates, 1);
    assert_eq!(summary.stats.trades, 2);
    assert_eq!(summary.stats.precision_fallbacks, 1);
    assert_eq!(summary.stats.chunk_gaps, 1);
    // Both `version: 7` on book AND `outer_new_field: "hello"` on price_change flagged!
    assert_eq!(summary.stats.unknown_field_rows, 2);
    // precision_fallback + empty_price_change + chunk_gap + app_pong
    assert_eq!(summary.stats.events_other, 4);
    assert_eq!(summary.chunk_sha256s[0], sha1);
    assert_eq!(summary.chunk_sha256s[1], sha2);

    // Tamper with chunk 2 after flushing chunk 1 (row_group_rows = 1) and verify
    // zero .parquet or .parquet.tmp files are left behind on failure!
    let mut bad = fs::read(sess.path().join("chunk_000002.jsonl.zst")).unwrap();
    bad[0] ^= 0xff;
    fs::write(sess.path().join("chunk_000002.jsonl.zst"), bad).unwrap();
    let out2 = TempDir::new().unwrap();
    let opts = ConvertOptions {
        row_group_rows: 1,
        ..ConvertOptions::default()
    };
    let err = convert_session(sess.path(), out2.path(), &opts)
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
fn rejects_duplicate_chunk_index_and_missing_previous_hash_key() {
    // 1. Duplicate chunk index (.gz and .zst both claiming chunk_000001)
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

    // 2. Manifest omitting `previous_chunk_sha256` key completely must fail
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
fn kalshi_snapshot_allows_missing_side_rejects_cent_integers_and_bad_side() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("kalshi_edge.jsonl");
    let snap = serde_json::json!({
        "type": "orderbook_snapshot",
        "sid": 1,
        "seq": 1,
        "msg": {
            "market_ticker": "KXTEST-1",
            "clock": 424242,
            "yes_dollars_fp": [["0.4500", "10.50"]]
        }
    })
    .to_string();
    let bad_delta = serde_json::json!({
        "type": "orderbook_delta",
        "sid": 1,
        "seq": 2,
        "msg": {
            "market_ticker": "KXTEST-1",
            "price": 94,
            "delta": 5,
            "side": "yes"
        }
    })
    .to_string();
    let bad_side = serde_json::json!({
        "type": "orderbook_delta",
        "sid": 1,
        "seq": 3,
        "msg": {
            "market_ticker": "KXTEST-1",
            "price_dollars": "0.5000",
            "delta_fp": "1.00",
            "side": "bogus"
        }
    })
    .to_string();
    fs::write(
        &path,
        format!(
            "{}\n{}\n{}\n",
            make_frame("kalshi", "rec-k", 1, "text", &snap),
            make_frame("kalshi", "rec-k", 2, "text", &bad_delta),
            make_frame("kalshi", "rec-k", 3, "text", &bad_side),
        ),
    )
    .unwrap();

    let out = TempDir::new().unwrap();
    let summary = convert_files(&[path], out.path(), &ConvertOptions::default()).unwrap();
    assert_eq!(summary.stats.book_snapshots, 1);
    assert_eq!(summary.stats.book_updates, 0);
    assert_eq!(summary.stats.precision_fallbacks, 1);
    assert_eq!(summary.stats.parse_fallbacks, 1);
    assert_eq!(summary.stats.events_other, 2);
}
