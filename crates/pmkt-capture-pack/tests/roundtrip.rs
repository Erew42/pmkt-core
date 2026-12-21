use pmkt_capture_pack::{ChunkReader, ChunkWriter, Frame, Receipt};
use serde_json::{Value, json};
use std::io::Read;
fn frame(payload: &str, seq: u64) -> Frame<'_> {
    Frame {
        venue: "polymarket",
        recording_id: "run",
        connection_generation: 1,
        local_frame_seq: seq,
        received_monotonic_ns: seq,
        frame_type: "text",
        direction: "received",
        payload_raw: payload,
        receipt: Receipt::Managed {
            shard_id: Some("p14"),
            recv_ts_ns: seq,
        },
    }
}
fn expected_frame(f: Frame<'_>) -> Value {
    let mut row = json!({
        "schema":format!("{}.public_raw_frame.v1", f.venue),
        "venue":f.venue, "recording_id":f.recording_id, "connection_generation":f.connection_generation,
        "local_frame_seq":f.local_frame_seq, "received_monotonic_ns":f.received_monotonic_ns,
        "frame_type":f.frame_type, "direction":f.direction, "payload_raw":f.payload_raw,
    });
    row["received_utc"] = match f.receipt {
        Receipt::Local(0) => json!("1970-01-01T00:00:00+00:00"),
        Receipt::Managed {
            shard_id,
            recv_ts_ns,
        } => {
            row["shard_id"] = json!(shard_id);
            row["recv_ts_ns"] = json!(recv_ts_ns);
            if recv_ts_ns == u64::MAX {
                json!("2554-07-21T23:34:33.709551615+00:00")
            } else {
                json!(format!("1970-01-01T00:00:00.{recv_ts_ns:09}+00:00"))
            }
        }
        _ => panic!("unexpected fixture clock"),
    };
    row
}
fn read(bytes: &[u8]) -> anyhow::Result<Vec<Value>> {
    let mut text = String::new();
    ChunkReader::new(bytes)?.read_to_string(&mut text)?;
    Ok(text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect())
}
#[test]
fn separate_chunks_decode_without_history() {
    for receive in [12, 9] {
        let mut writer = ChunkWriter::new(Vec::new()).unwrap();
        let obs = frame("PONG", receive);
        writer.push(obs).unwrap();
        let expected = expected_frame(obs);
        assert_eq!(read(&writer.finish().unwrap()).unwrap(), [expected]);
    }
}

const PAIR: &str = r#"{"market":"a","price_changes":[{"asset_id":"y","price":"0.05","size":"40.00","side":"BUY","hash":"","best_bid":"0.05","best_ask":"0.06","epoch":"e","seq":1},{"asset_id":"n","price":"0.95","size":"40.00","side":"SELL","hash":"","best_bid":"0.94","best_ask":"0.95","epoch":"e","seq":1}],"timestamp":"1700000000123","event_type":"price_change"}"#;
const QUOTE: &str = r#"{"market":"a","asset_id":"y","best_bid":"0.05","best_ask":"0.06","spread":"0.01","timestamp":"1700000000123","event_type":"best_bid_ask"}"#;
const DELTA: &str = concat!(
    r#"{"type":"orderbook_delta","sid":1,"seq":1,"msg":{"market_ticker":"T","market_id":"M","clock":130,"price_dollars":"0.2500","delta_fp":"-2.00","side":"yes","ts":"2024-02-29T00:00:00.12Z","ts_ms":1709164800120},"sending_ts_ms":1709164800124}"#,
    "\n"
);

fn compare(messages: &[&str]) {
    let mut w = ChunkWriter::new(Vec::new()).unwrap();
    let mut expected = vec![];
    for (i, &payload) in messages.iter().enumerate() {
        let mut f = frame(payload, i as u64 + 1);
        if payload.starts_with("{\"type\"") {
            f.venue = "kalshi";
        }
        if i % 3 == 0 {
            f.receipt = Receipt::Local(0);
        }
        if i % 3 == 1 {
            f.receipt = Receipt::Managed {
                shard_id: None,
                recv_ts_ns: u64::MAX,
            };
        }
        f.received_monotonic_ns = if i % 2 == 0 { u64::MAX } else { 0 };
        f.connection_generation = i as u64 / 4;
        expected.push(expected_frame(f));
        w.push(f).unwrap();
        if i % 2 == 1 {
            w.flush_block().unwrap();
        }
    }
    assert_eq!(read(&w.finish().unwrap()).unwrap(), expected);
}

#[test]
fn quote_styles_epochs_complements_and_delta_clocks_survive_flushes() {
    let other = QUOTE.replace("\"y\"", "\"n\"");
    let next = PAIR.replace("\"e\"", "\"e2\"").replace("\"y\"", "\"z\"");
    compare(&[
        QUOTE,
        PAIR,
        QUOTE,
        &other,
        &QUOTE.replace(",", ", "),
        &other.replace(",", ", "),
        &PAIR.replace("\"seq\":1", "\"seq\":2"),
        DELTA,
        &DELTA.replace("\"seq\":1", "\"seq\":2"),
        &next,
        PAIR,
        &QUOTE.replace("\"y\"", "\"z\""),
        QUOTE,
        &DELTA.replace("\"seq\":1", "\"seq\":18446744073709551615"),
        DELTA,
    ]);
}

#[test]
fn lexical_variants_and_incomplete_messages_are_kept_verbatim() {
    let mut data = vec![
        String::from(" [ \"\u{1f600}\" ] \n\0"),
        String::new(),
        "PING".into(),
        PAIR.into(),
        QUOTE.replace("0.01", "0.02"),
        QUOTE.replace("0.05", "0.050"),
        QUOTE.replace("0.06", "1.1"),
        PAIR.replace("40.00", "00.40"),
        PAIR.replace("40.00", "0.00000000000000000000000"),
        PAIR.replace("40.00", "18446744073709551616"),
        PAIR.replace("0.05", "0.00001"),
        PAIR.replace("0.05", "0.5e-1"),
        PAIR.replace("\"y\"", "\"other\""),
        PAIR.replace("\"y\"", &format!("\"{}\"", "x".repeat(257))),
        DELTA.replace("29T", "28T"),
        DELTA.replace("0.2500", "0.25"),
        DELTA.trim().into(),
        DELTA.replace("\"sid\":1", "\"sid\":256"),
        DELTA.replace("1709164800120", "253402300800000"),
    ];
    for s in [PAIR, QUOTE, DELTA] {
        data.extend((0..s.len()).map(|i| s[..i].to_owned()));
    }
    compare(&data.iter().map(String::as_str).collect::<Vec<_>>());
}

#[test]
fn corrupt_truncated_and_unrecognized_streams_are_errors() {
    let mut w = ChunkWriter::new(Vec::new()).unwrap();
    w.push(frame(PAIR, 1)).unwrap();
    let good = w.finish().unwrap();
    for len in 0..good.len() {
        assert!(read(&good[..len]).is_err(), "len {len}");
    }
    for at in [0, 7, 10, 14, 18, good.len() - 5] {
        let mut bad = good.clone();
        bad[at] ^= 0xff;
        assert!(read(&bad).is_err(), "byte {at}");
    }
    let mut extra = good;
    extra.push(0);
    assert!(read(&extra).is_err());
    compare(&[]);
}

#[test]
fn failed_write_cannot_be_sealed() {
    let mut bytes = [0; 12];
    let mut w = ChunkWriter::new(bytes.as_mut_slice()).unwrap();
    w.push(frame("PONG", 1)).unwrap();
    assert!(w.flush_block().is_err());
    assert!(w.push(frame("PONG", 2)).is_err());
    assert!(w.finish().is_err());
}

#[test]
fn large_raw_frame_triggers_a_block_and_retains_dictionary() {
    let large = " ".repeat(8 << 20);
    let mut w = ChunkWriter::new(Vec::new()).unwrap();
    for (i, p) in [PAIR, large.as_str(), QUOTE].into_iter().enumerate() {
        w.push(frame(p, i as u64 + 1)).unwrap();
    }
    let decoded = read(&w.finish().unwrap()).unwrap();
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[1]["payload_raw"], large);
    assert_eq!(decoded[2]["payload_raw"], QUOTE);
}

// A size check catches a disabled fast path even when every raw payload still round-trips.
#[test]
fn varying_quotes_and_changes_fit_a_compact_chunk() {
    let mut w = ChunkWriter::new(Vec::new()).unwrap();
    for n in 1..=10000 {
        let p = match n % 3 {
            1 => PAIR,
            2 => QUOTE,
            _ => DELTA,
        }
        .replace("1700000000123", &n.to_string())
        .replace("\"seq\":1", &format!("\"seq\":{n}"));
        let mut f = frame(&p, n);
        if n % 3 == 0 {
            f.venue = "kalshi";
        }
        w.push(f).unwrap();
    }
    let data = w.finish().unwrap();
    assert!(data.len() < 20000, "{} bytes", data.len());
    assert_eq!(read(&data).unwrap().len(), 10000);
}

#[test]
#[ignore = "manual packing and compression throughput probe"]
fn throughput() {
    use std::time::Instant;
    let input: Vec<_> = (0..10000)
        .map(|i| {
            match i % 4 {
                0 => PAIR,
                1 => QUOTE,
                _ => DELTA,
            }
            .replace("1700000000123", &(1700000000000u64 + i).to_string())
            .replace("\"seq\":1", &format!("\"seq\":{i}"))
        })
        .collect();
    let start = Instant::now();
    let mut w = ChunkWriter::new(Vec::new()).unwrap();
    let n = 1_000_000;
    for (i, p) in input.iter().cycle().take(n).enumerate() {
        let mut f = frame(p, i as u64 + 1);
        if i % 4 >= 2 {
            f.venue = "kalshi";
        }
        w.push(f).unwrap();
    }
    let bytes = w.finish().unwrap().len();
    eprintln!(
        "{n} frames, {bytes} bytes, {:.3} s",
        start.elapsed().as_secs_f64()
    );
}
