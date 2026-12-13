//! Wire decoder routing raw capture frames into the 4 canonical Parquet tables.

use serde::Serialize;
use serde_json::{Map, Value, value::RawValue};

use crate::decimal::{
    MICRO_SCALE, ParseError, parse_exchange_ts_ms, parse_kalshi_ts_fallback_ms, parse_micro_exact,
    parse_probability_micro_exact,
};
use crate::reader::{ChunkGap, RawFrame, Venue};

#[derive(Clone, Debug)]
pub struct Origin {
    pub venue: u8,
    pub recording_id: String,
    pub shard_id: Option<String>,
    pub conn_epoch: u32,
    pub local_frame_seq: i64,
    pub batch_index: Option<i32>,
    pub item_idx: u32,
    pub recv_utc_ns: i64,
    pub recv_mono_ns: u64,
}

impl Origin {
    fn from_frame(frame: &RawFrame, batch_index: Option<i32>, item_idx: u32) -> Self {
        Self {
            venue: frame.venue.as_u8(),
            recording_id: frame.recording_id.clone(),
            shard_id: frame.shard_id.clone(),
            conn_epoch: frame.connection_generation,
            local_frame_seq: frame.local_frame_seq,
            batch_index,
            item_idx,
            recv_utc_ns: frame.recv_utc_ns,
            recv_mono_ns: frame.recv_mono_ns,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PriceLevel {
    pub price_micro: i64,
    pub size_micro: i64,
}

#[derive(Clone, Debug)]
pub struct BookUpdateRow {
    pub origin: Origin,
    pub market_id: String,
    pub parent_market_id: Option<String>,
    /// Native venue side: Polymarket BUY=1, SELL=2; Kalshi yes=1, no=2.
    pub side: u8,
    pub price_micro: i64,
    /// Polymarket new absolute size at this level (NULL for Kalshi).
    pub size_abs_micro: Option<i64>,
    /// Kalshi signed relative delta at this level (NULL for Polymarket).
    pub size_delta_micro: Option<i64>,
    pub best_bid_micro: Option<i64>,
    pub best_ask_micro: Option<i64>,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub exchange_ts_ms: Option<i64>,
    pub sending_ts_ms: Option<i64>,
    pub exchange_clock: Option<i64>,
    pub extra: Option<String>,
}

#[derive(Clone, Debug)]
pub struct BookSnapshotRow {
    pub origin: Origin,
    pub market_id: String,
    pub parent_market_id: Option<String>,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub exchange_ts_ms: Option<i64>,
    pub sending_ts_ms: Option<i64>,
    pub exchange_clock: Option<i64>,
    pub tick_size_micro: Option<i64>,
    pub last_trade_price_micro: Option<i64>,
    pub side1_present: bool,
    pub side2_present: bool,
    /// Polymarket bids / Kalshi native yes bids.
    pub side1_levels: Vec<PriceLevel>,
    /// Polymarket asks / Kalshi native no bids.
    pub side2_levels: Vec<PriceLevel>,
    pub extra: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TradeRow {
    pub origin: Origin,
    pub market_id: String,
    pub parent_market_id: Option<String>,
    /// Native taker/trade side: Polymarket BUY=1, SELL=2; Kalshi yes=1, no=2; unknown=0.
    pub side: u8,
    pub price_micro: i64,
    pub size_micro: i64,
    pub fee_rate_bps_micro: Option<i64>,
    pub is_block_trade: Option<bool>,
    pub trade_id: Option<String>,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub exchange_ts_ms: Option<i64>,
    pub sending_ts_ms: Option<i64>,
    pub extra: Option<String>,
}

#[derive(Clone, Debug)]
pub struct OtherEventRow {
    pub origin: Origin,
    pub kind: String,
    pub direction: String,
    pub market_id: Option<String>,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub exchange_ts_ms: Option<i64>,
    pub payload_raw: String,
}

#[derive(Clone, Debug)]
pub enum DecodedRow {
    BookUpdate(BookUpdateRow),
    BookSnapshot(BookSnapshotRow),
    Trade(TradeRow),
    Other(OtherEventRow),
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct DecodeStats {
    pub frames_read: u64,
    pub book_updates: u64,
    pub book_snapshots: u64,
    pub trades: u64,
    pub events_other: u64,
    pub chunk_gaps: u64,
    pub precision_fallbacks: u64,
    pub parse_fallbacks: u64,
    pub unknown_field_rows: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct DecodeConfig {
    pub keep_hashes: bool,
}

fn text_field(obj: &Map<String, Value>, key: &str) -> Option<String> {
    match obj.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn first<'a>(obj: &'a Map<String, Value>, names: &[&str]) -> Option<&'a Value> {
    names.iter().find_map(|k| obj.get(*k))
}

fn collect_unknown_map(
    obj: &Map<String, Value>,
    known: &[&str],
    ignored: &[&str],
) -> Map<String, Value> {
    let mut rest = Map::new();
    for (k, v) in obj {
        if known.contains(&k.as_str()) || ignored.contains(&k.as_str()) {
            continue;
        }
        rest.insert(k.clone(), v.clone());
    }
    rest
}

fn finalize_extra(
    mut inner: Map<String, Value>,
    outer: &Map<String, Value>,
    stats: &mut DecodeStats,
) -> Option<String> {
    for (k, v) in outer {
        inner
            .entry(format!("_envelope.{k}"))
            .or_insert_with(|| v.clone());
    }
    if inner.is_empty() {
        None
    } else {
        stats.unknown_field_rows += 1;
        serde_json::to_string(&Value::Object(inner)).ok()
    }
}

fn parse_levels(
    value: Option<&Value>,
    allow_missing: bool,
) -> Result<(bool, Vec<PriceLevel>), ParseError> {
    let Some(val) = value else {
        return if allow_missing {
            Ok((false, Vec::new()))
        } else {
            Err(ParseError::Invalid)
        };
    };
    if val.is_null() {
        return if allow_missing {
            Ok((false, Vec::new()))
        } else {
            Err(ParseError::Invalid)
        };
    }
    let Some(arr) = val.as_array() else {
        return Err(ParseError::Invalid);
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let (p_val, s_val) = if let Some(pair) = item.as_array().filter(|a| a.len() == 2) {
            (pair.first(), pair.get(1))
        } else if let Some(m) = item.as_object() {
            (
                first(m, &["price", "price_dollars"]),
                first(m, &["size", "count", "count_fp"]),
            )
        } else {
            return Err(ParseError::Invalid);
        };
        let Some(price_micro) = parse_probability_micro_exact(p_val)? else {
            return Err(ParseError::Invalid);
        };
        let Some(size_micro) = parse_micro_exact(s_val)? else {
            return Err(ParseError::Invalid);
        };
        if size_micro < 0 {
            return Err(ParseError::OutOfRange);
        }
        if size_micro > 0 {
            out.push(PriceLevel {
                price_micro,
                size_micro,
            });
        }
    }
    Ok((true, out))
}

fn pm_side(s: Option<&str>) -> u8 {
    match s.unwrap_or("").to_ascii_uppercase().as_str() {
        "BUY" | "BID" | "BIDS" => 1,
        "SELL" | "ASK" | "ASKS" => 2,
        _ => 0,
    }
}

fn kalshi_side(s: Option<&str>) -> u8 {
    match s.unwrap_or("").to_ascii_lowercase().as_str() {
        "yes" => 1,
        "no" => 2,
        _ => 0,
    }
}

pub fn chunk_gap_row(venue: Venue, recording_id: &str, gap: &ChunkGap) -> DecodedRow {
    DecodedRow::Other(OtherEventRow {
        origin: Origin {
            venue: venue.as_u8(),
            recording_id: recording_id.to_owned(),
            shard_id: None,
            conn_epoch: 0,
            local_frame_seq: gap.next_first_frame_seq,
            batch_index: None,
            item_idx: 0,
            recv_utc_ns: 0,
            recv_mono_ns: 0,
        },
        kind: "chunk_gap".to_owned(),
        direction: "local".to_owned(),
        market_id: None,
        sid: None,
        seq: None,
        exchange_ts_ms: None,
        payload_raw: serde_json::to_string(gap).unwrap_or_default(),
    })
}

pub fn decode_frame(
    frame: &RawFrame,
    cfg: DecodeConfig,
    stats: &mut DecodeStats,
    out: &mut Vec<DecodedRow>,
) {
    stats.frames_read += 1;

    if frame.frame_type != "text" || frame.direction != "received" {
        stats.events_other += 1;
        out.push(DecodedRow::Other(OtherEventRow {
            origin: Origin::from_frame(frame, None, 0),
            kind: frame.frame_type.clone(),
            direction: frame.direction.clone(),
            market_id: None,
            sid: None,
            seq: None,
            exchange_ts_ms: None,
            payload_raw: frame.payload_raw.clone(),
        }));
        return;
    }

    let trimmed = frame.payload_raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("PING")
        || trimmed.eq_ignore_ascii_case("PONG")
    {
        stats.events_other += 1;
        out.push(DecodedRow::Other(OtherEventRow {
            origin: Origin::from_frame(frame, None, 0),
            kind: if trimmed.eq_ignore_ascii_case("PING") {
                "app_ping"
            } else if trimmed.eq_ignore_ascii_case("PONG") {
                "app_pong"
            } else {
                "empty_text"
            }
            .to_owned(),
            direction: frame.direction.clone(),
            market_id: None,
            sid: None,
            seq: None,
            exchange_ts_ms: None,
            payload_raw: frame.payload_raw.clone(),
        }));
        return;
    }

    if trimmed.starts_with('[') {
        match serde_json::from_str::<Vec<&RawValue>>(trimmed) {
            Ok(elements) => {
                if elements.is_empty() {
                    stats.events_other += 1;
                    out.push(DecodedRow::Other(OtherEventRow {
                        origin: Origin::from_frame(frame, None, 0),
                        kind: "empty_batch".to_owned(),
                        direction: frame.direction.clone(),
                        market_id: None,
                        sid: None,
                        seq: None,
                        exchange_ts_ms: None,
                        payload_raw: frame.payload_raw.clone(),
                    }));
                    return;
                }
                for (pos, raw_elem) in elements.into_iter().enumerate() {
                    let elem_text = raw_elem.get();
                    match serde_json::from_str::<Value>(elem_text) {
                        Ok(val) => {
                            decode_value(frame, Some(pos as i32), elem_text, &val, cfg, stats, out)
                        }
                        Err(_) => {
                            stats.parse_fallbacks += 1;
                            stats.events_other += 1;
                            out.push(DecodedRow::Other(OtherEventRow {
                                origin: Origin::from_frame(frame, Some(pos as i32), 0),
                                kind: "parse_fallback".to_owned(),
                                direction: frame.direction.clone(),
                                market_id: None,
                                sid: None,
                                seq: None,
                                exchange_ts_ms: None,
                                payload_raw: elem_text.to_owned(),
                            }));
                        }
                    }
                }
            }
            Err(_) => {
                stats.parse_fallbacks += 1;
                stats.events_other += 1;
                out.push(DecodedRow::Other(OtherEventRow {
                    origin: Origin::from_frame(frame, None, 0),
                    kind: "parse_fallback".to_owned(),
                    direction: frame.direction.clone(),
                    market_id: None,
                    sid: None,
                    seq: None,
                    exchange_ts_ms: None,
                    payload_raw: frame.payload_raw.clone(),
                }));
            }
        }
        return;
    }

    match serde_json::from_str::<Value>(trimmed) {
        Ok(val) => decode_value(frame, None, &frame.payload_raw, &val, cfg, stats, out),
        Err(_) => {
            stats.parse_fallbacks += 1;
            stats.events_other += 1;
            out.push(DecodedRow::Other(OtherEventRow {
                origin: Origin::from_frame(frame, None, 0),
                kind: "parse_fallback".to_owned(),
                direction: frame.direction.clone(),
                market_id: None,
                sid: None,
                seq: None,
                exchange_ts_ms: None,
                payload_raw: frame.payload_raw.clone(),
            }));
        }
    }
}

fn decode_value(
    frame: &RawFrame,
    batch_index: Option<i32>,
    raw_text: &str,
    val: &Value,
    cfg: DecodeConfig,
    stats: &mut DecodeStats,
    out: &mut Vec<DecodedRow>,
) {
    let Some(obj) = val.as_object() else {
        stats.parse_fallbacks += 1;
        stats.events_other += 1;
        out.push(DecodedRow::Other(OtherEventRow {
            origin: Origin::from_frame(frame, batch_index, 0),
            kind: "non_object_json".to_owned(),
            direction: frame.direction.clone(),
            market_id: None,
            sid: None,
            seq: None,
            exchange_ts_ms: None,
            payload_raw: raw_text.to_owned(),
        }));
        return;
    };

    match frame.venue {
        Venue::Polymarket => decode_polymarket(frame, batch_index, raw_text, obj, cfg, stats, out),
        Venue::Kalshi => decode_kalshi(frame, batch_index, raw_text, obj, stats, out),
    }
}

#[allow(clippy::too_many_arguments)]
fn push_fallback(
    frame: &RawFrame,
    batch_index: Option<i32>,
    item_idx: u32,
    kind: &str,
    market_id: Option<String>,
    sid: Option<i64>,
    seq: Option<i64>,
    exchange_ts_ms: Option<i64>,
    payload: String,
    is_precision: bool,
    stats: &mut DecodeStats,
    out: &mut Vec<DecodedRow>,
) {
    if is_precision {
        stats.precision_fallbacks += 1;
    } else {
        stats.parse_fallbacks += 1;
    }
    stats.events_other += 1;
    out.push(DecodedRow::Other(OtherEventRow {
        origin: Origin::from_frame(frame, batch_index, item_idx),
        kind: kind.to_owned(),
        direction: frame.direction.clone(),
        market_id,
        sid,
        seq,
        exchange_ts_ms,
        payload_raw: payload,
    }));
}

fn decode_polymarket(
    frame: &RawFrame,
    batch_index: Option<i32>,
    raw_text: &str,
    obj: &Map<String, Value>,
    cfg: DecodeConfig,
    stats: &mut DecodeStats,
    out: &mut Vec<DecodedRow>,
) {
    let kind = obj
        .get("event_type")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| obj.get("type").and_then(Value::as_str))
        .unwrap_or("unknown");
    let parent_market = text_field(obj, "market");
    let ex_ts = parse_exchange_ts_ms(obj.get("timestamp"));
    let empty_map = Map::new();

    match kind {
        "price_change" => {
            let Some(changes) = obj.get("price_changes").and_then(Value::as_array) else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    text_field(obj, "asset_id").or(parent_market),
                    None,
                    None,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            if changes.is_empty() {
                stats.events_other += 1;
                out.push(DecodedRow::Other(OtherEventRow {
                    origin: Origin::from_frame(frame, batch_index, 0),
                    kind: "empty_price_change".to_owned(),
                    direction: frame.direction.clone(),
                    market_id: text_field(obj, "asset_id").or(parent_market),
                    sid: None,
                    seq: None,
                    exchange_ts_ms: ex_ts,
                    payload_raw: raw_text.to_owned(),
                }));
                return;
            }
            let outer_unknown = collect_unknown_map(
                obj,
                &["event_type", "type", "market", "timestamp", "price_changes"],
                &[],
            );
            let ignored: &[&str] = if cfg.keep_hashes { &[] } else { &["hash"] };
            for (idx, item) in changes.iter().enumerate() {
                let Some(pc) = item.as_object() else {
                    push_fallback(
                        frame,
                        batch_index,
                        idx as u32,
                        "parse_fallback",
                        parent_market.clone(),
                        None,
                        None,
                        ex_ts,
                        item.to_string(),
                        false,
                        stats,
                        out,
                    );
                    continue;
                };
                let Some(asset_id) = text_field(pc, "asset_id") else {
                    push_fallback(
                        frame,
                        batch_index,
                        idx as u32,
                        "parse_fallback",
                        parent_market.clone(),
                        None,
                        None,
                        ex_ts,
                        item.to_string(),
                        false,
                        stats,
                        out,
                    );
                    continue;
                };
                let side = pm_side(pc.get("side").and_then(Value::as_str));
                if side == 0 {
                    push_fallback(
                        frame,
                        batch_index,
                        idx as u32,
                        "parse_fallback",
                        Some(asset_id),
                        None,
                        None,
                        ex_ts,
                        item.to_string(),
                        false,
                        stats,
                        out,
                    );
                    continue;
                }
                let p_res = parse_probability_micro_exact(pc.get("price"));
                let s_res = parse_micro_exact(pc.get("size"));
                let bb_res = parse_probability_micro_exact(pc.get("best_bid"));
                let ba_res = parse_probability_micro_exact(pc.get("best_ask"));
                match (p_res, s_res, bb_res, ba_res) {
                    (Ok(Some(price_micro)), Ok(Some(size_abs)), Ok(best_bid), Ok(best_ask))
                        if size_abs >= 0 =>
                    {
                        let item_ts = ex_ts.or_else(|| parse_exchange_ts_ms(pc.get("timestamp")));
                        let inner_unknown = collect_unknown_map(
                            pc,
                            &[
                                "asset_id",
                                "price",
                                "size",
                                "side",
                                "best_bid",
                                "best_ask",
                                "timestamp",
                            ],
                            ignored,
                        );
                        let extra = finalize_extra(inner_unknown, &outer_unknown, stats);
                        stats.book_updates += 1;
                        out.push(DecodedRow::BookUpdate(BookUpdateRow {
                            origin: Origin::from_frame(frame, batch_index, idx as u32),
                            market_id: asset_id,
                            parent_market_id: parent_market.clone(),
                            side,
                            price_micro,
                            size_abs_micro: Some(size_abs),
                            size_delta_micro: None,
                            best_bid_micro: best_bid,
                            best_ask_micro: best_ask,
                            sid: None,
                            seq: None,
                            exchange_ts_ms: item_ts,
                            sending_ts_ms: None,
                            exchange_clock: None,
                            extra,
                        }));
                    }
                    _ => {
                        push_fallback(
                            frame,
                            batch_index,
                            idx as u32,
                            "precision_fallback",
                            Some(asset_id),
                            None,
                            None,
                            ex_ts,
                            item.to_string(),
                            true,
                            stats,
                            out,
                        );
                    }
                }
            }
        }
        "book" => {
            let Some(asset_id) = text_field(obj, "asset_id") else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    parent_market,
                    None,
                    None,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            let bids_res = parse_levels(obj.get("bids"), false);
            let asks_res = parse_levels(obj.get("asks"), false);
            let tick_res = parse_probability_micro_exact(obj.get("tick_size"));
            let ltp_res = parse_probability_micro_exact(obj.get("last_trade_price"));
            match (bids_res, asks_res, tick_res, ltp_res) {
                (
                    Ok((side1_present, side1_levels)),
                    Ok((side2_present, side2_levels)),
                    Ok(tick_size_micro),
                    Ok(last_trade_price_micro),
                ) => {
                    let ignored: &[&str] = if cfg.keep_hashes { &[] } else { &["hash"] };
                    let inner_unknown = collect_unknown_map(
                        obj,
                        &[
                            "event_type",
                            "type",
                            "market",
                            "asset_id",
                            "timestamp",
                            "bids",
                            "asks",
                            "tick_size",
                            "last_trade_price",
                        ],
                        ignored,
                    );
                    let extra = finalize_extra(inner_unknown, &empty_map, stats);
                    stats.book_snapshots += 1;
                    out.push(DecodedRow::BookSnapshot(BookSnapshotRow {
                        origin: Origin::from_frame(frame, batch_index, 0),
                        market_id: asset_id,
                        parent_market_id: parent_market,
                        sid: None,
                        seq: None,
                        exchange_ts_ms: ex_ts,
                        sending_ts_ms: None,
                        exchange_clock: None,
                        tick_size_micro,
                        last_trade_price_micro,
                        side1_present,
                        side2_present,
                        side1_levels,
                        side2_levels,
                        extra,
                    }));
                }
                _ => {
                    push_fallback(
                        frame,
                        batch_index,
                        0,
                        "precision_fallback",
                        Some(asset_id),
                        None,
                        None,
                        ex_ts,
                        raw_text.to_owned(),
                        true,
                        stats,
                        out,
                    );
                }
            }
        }
        "last_trade_price" => {
            let Some(asset_id) = text_field(obj, "asset_id") else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    parent_market,
                    None,
                    None,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            let p_res = parse_probability_micro_exact(obj.get("price"));
            let s_res = parse_micro_exact(obj.get("size"));
            let fee_res = parse_micro_exact(obj.get("fee_rate_bps"));
            match (p_res, s_res, fee_res) {
                (Ok(Some(price_micro)), Ok(Some(size_micro)), Ok(fee_rate_bps_micro)) => {
                    let inner_unknown = collect_unknown_map(
                        obj,
                        &[
                            "event_type",
                            "type",
                            "market",
                            "asset_id",
                            "price",
                            "size",
                            "side",
                            "fee_rate_bps",
                            "timestamp",
                            "transaction_hash",
                        ],
                        &[],
                    );
                    let extra = finalize_extra(inner_unknown, &empty_map, stats);
                    stats.trades += 1;
                    out.push(DecodedRow::Trade(TradeRow {
                        origin: Origin::from_frame(frame, batch_index, 0),
                        market_id: asset_id,
                        parent_market_id: parent_market,
                        side: pm_side(obj.get("side").and_then(Value::as_str)),
                        price_micro,
                        size_micro,
                        fee_rate_bps_micro,
                        is_block_trade: None,
                        trade_id: text_field(obj, "transaction_hash"),
                        sid: None,
                        seq: None,
                        exchange_ts_ms: ex_ts,
                        sending_ts_ms: None,
                        extra,
                    }));
                }
                _ => {
                    push_fallback(
                        frame,
                        batch_index,
                        0,
                        "precision_fallback",
                        Some(asset_id),
                        None,
                        None,
                        ex_ts,
                        raw_text.to_owned(),
                        true,
                        stats,
                        out,
                    );
                }
            }
        }
        other => {
            stats.events_other += 1;
            out.push(DecodedRow::Other(OtherEventRow {
                origin: Origin::from_frame(frame, batch_index, 0),
                kind: other.to_owned(),
                direction: frame.direction.clone(),
                market_id: text_field(obj, "asset_id").or(parent_market),
                sid: None,
                seq: None,
                exchange_ts_ms: ex_ts,
                payload_raw: raw_text.to_owned(),
            }));
        }
    }
}

fn decode_kalshi(
    frame: &RawFrame,
    batch_index: Option<i32>,
    raw_text: &str,
    obj: &Map<String, Value>,
    stats: &mut DecodeStats,
    out: &mut Vec<DecodedRow>,
) {
    let kind = obj.get("type").and_then(Value::as_str).unwrap_or("unknown");
    let sid = obj.get("sid").and_then(Value::as_i64);
    let seq = obj.get("seq").and_then(Value::as_i64);
    let sending_ts_ms = obj.get("sending_ts_ms").and_then(Value::as_i64);
    let has_msg = obj.get("msg").and_then(Value::as_object).is_some();
    let body = obj.get("msg").and_then(Value::as_object).unwrap_or(obj);
    let outer_unknown = if has_msg {
        collect_unknown_map(obj, &["type", "sid", "seq", "sending_ts_ms", "msg"], &[])
    } else {
        Map::new()
    };

    let ticker = text_field(body, "market_ticker");
    let parent_market = text_field(body, "market_id");
    let exchange_clock = body.get("clock").and_then(Value::as_i64);
    let ex_ts = parse_exchange_ts_ms(body.get("ts_ms"))
        .or_else(|| parse_kalshi_ts_fallback_ms(body.get("ts")))
        .or(sending_ts_ms);

    match kind {
        "orderbook_delta" => {
            let Some(market_id) = ticker else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    parent_market,
                    sid,
                    seq,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            let side = kalshi_side(body.get("side").and_then(Value::as_str));
            if side == 0 {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    Some(market_id),
                    sid,
                    seq,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            }
            let p_res = parse_probability_micro_exact(first(body, &["price_dollars", "price"]));
            let d_res = parse_micro_exact(first(body, &["delta_fp", "delta", "size_delta"]));
            match (p_res, d_res) {
                (Ok(Some(price_micro)), Ok(Some(size_delta_micro))) => {
                    let inner_unknown = collect_unknown_map(
                        body,
                        &[
                            "type",
                            "sid",
                            "seq",
                            "sending_ts_ms",
                            "market_ticker",
                            "market_id",
                            "price_dollars",
                            "price",
                            "delta_fp",
                            "delta",
                            "size_delta",
                            "side",
                            "ts",
                            "ts_ms",
                            "clock",
                        ],
                        &[],
                    );
                    let extra = finalize_extra(inner_unknown, &outer_unknown, stats);
                    stats.book_updates += 1;
                    out.push(DecodedRow::BookUpdate(BookUpdateRow {
                        origin: Origin::from_frame(frame, batch_index, 0),
                        market_id,
                        parent_market_id: parent_market,
                        side,
                        price_micro,
                        size_abs_micro: None,
                        size_delta_micro: Some(size_delta_micro),
                        best_bid_micro: None,
                        best_ask_micro: None,
                        sid,
                        seq,
                        exchange_ts_ms: ex_ts,
                        sending_ts_ms,
                        exchange_clock,
                        extra,
                    }));
                }
                _ => {
                    push_fallback(
                        frame,
                        batch_index,
                        0,
                        "precision_fallback",
                        Some(market_id),
                        sid,
                        seq,
                        ex_ts,
                        raw_text.to_owned(),
                        true,
                        stats,
                        out,
                    );
                }
            }
        }
        "orderbook_snapshot" => {
            let Some(market_id) = ticker else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    parent_market,
                    sid,
                    seq,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            // Kalshi snapshots may omit an empty side (allow_missing = true).
            let yes_res =
                parse_levels(first(body, &["yes_dollars_fp", "yes_dollars", "yes"]), true);
            let no_res = parse_levels(first(body, &["no_dollars_fp", "no_dollars", "no"]), true);
            match (yes_res, no_res) {
                (Ok((side1_present, side1_levels)), Ok((side2_present, side2_levels))) => {
                    let inner_unknown = collect_unknown_map(
                        body,
                        &[
                            "type",
                            "sid",
                            "seq",
                            "sending_ts_ms",
                            "market_ticker",
                            "market_id",
                            "yes_dollars_fp",
                            "yes_dollars",
                            "yes",
                            "no_dollars_fp",
                            "no_dollars",
                            "no",
                            "ts",
                            "ts_ms",
                            "clock",
                        ],
                        &[],
                    );
                    let extra = finalize_extra(inner_unknown, &outer_unknown, stats);
                    stats.book_snapshots += 1;
                    out.push(DecodedRow::BookSnapshot(BookSnapshotRow {
                        origin: Origin::from_frame(frame, batch_index, 0),
                        market_id,
                        parent_market_id: parent_market,
                        sid,
                        seq,
                        exchange_ts_ms: ex_ts,
                        sending_ts_ms,
                        exchange_clock,
                        tick_size_micro: None,
                        last_trade_price_micro: None,
                        side1_present,
                        side2_present,
                        side1_levels,
                        side2_levels,
                        extra,
                    }));
                }
                _ => {
                    push_fallback(
                        frame,
                        batch_index,
                        0,
                        "precision_fallback",
                        Some(market_id),
                        sid,
                        seq,
                        ex_ts,
                        raw_text.to_owned(),
                        true,
                        stats,
                        out,
                    );
                }
            }
        }
        "trade" => {
            let Some(market_id) = ticker else {
                push_fallback(
                    frame,
                    batch_index,
                    0,
                    "parse_fallback",
                    parent_market,
                    sid,
                    seq,
                    ex_ts,
                    raw_text.to_owned(),
                    false,
                    stats,
                    out,
                );
                return;
            };
            let p_res =
                parse_probability_micro_exact(first(body, &["yes_price_dollars", "yes_price"]));
            let s_res = parse_micro_exact(first(body, &["count_fp", "count"]));
            match (p_res, s_res) {
                (Ok(Some(price_micro)), Ok(Some(size_micro))) => {
                    let mut inner_unknown = collect_unknown_map(
                        body,
                        &[
                            "type",
                            "sid",
                            "seq",
                            "sending_ts_ms",
                            "market_ticker",
                            "market_id",
                            "trade_id",
                            "yes_price_dollars",
                            "yes_price",
                            "no_price_dollars",
                            "no_price",
                            "count_fp",
                            "count",
                            "taker_side",
                            "taker_outcome_side",
                            "taker_book_side",
                            "is_block_trade",
                            "ts",
                            "ts_ms",
                        ],
                        &[],
                    );
                    // Preserve discordant no_price if it doesn't equal 1 - yes_price.
                    if let Some(no_val) = first(body, &["no_price_dollars", "no_price"])
                        && parse_probability_micro_exact(Some(no_val))
                            != Ok(Some(MICRO_SCALE - price_micro))
                    {
                        inner_unknown.insert("no_price_discordant".to_owned(), no_val.clone());
                    }
                    let extra = finalize_extra(inner_unknown, &outer_unknown, stats);
                    stats.trades += 1;
                    out.push(DecodedRow::Trade(TradeRow {
                        origin: Origin::from_frame(frame, batch_index, 0),
                        market_id,
                        parent_market_id: parent_market,
                        side: kalshi_side(body.get("taker_side").and_then(Value::as_str)),
                        price_micro,
                        size_micro,
                        fee_rate_bps_micro: None,
                        is_block_trade: body.get("is_block_trade").and_then(Value::as_bool),
                        trade_id: text_field(body, "trade_id"),
                        sid,
                        seq,
                        exchange_ts_ms: ex_ts,
                        sending_ts_ms,
                        extra,
                    }));
                }
                _ => {
                    push_fallback(
                        frame,
                        batch_index,
                        0,
                        "precision_fallback",
                        Some(market_id),
                        sid,
                        seq,
                        ex_ts,
                        raw_text.to_owned(),
                        true,
                        stats,
                        out,
                    );
                }
            }
        }
        other => {
            stats.events_other += 1;
            out.push(DecodedRow::Other(OtherEventRow {
                origin: Origin::from_frame(frame, batch_index, 0),
                kind: other.to_owned(),
                direction: frame.direction.clone(),
                market_id: ticker.or_else(|| text_field(body, "event_ticker")),
                sid,
                seq,
                exchange_ts_ms: ex_ts,
                payload_raw: raw_text.to_owned(),
            }));
        }
    }
}
