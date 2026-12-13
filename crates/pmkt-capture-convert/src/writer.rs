//! 4-table Zstd Parquet writer with Decimal(18,6) on physical INT64 and atomic publish.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use arrow_array::builder::{
    BooleanBuilder, Decimal128Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
    StructBuilder, UInt8Builder, UInt32Builder, UInt64Builder,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;

use crate::decode::{BookSnapshotRow, BookUpdateRow, DecodedRow, Origin, OtherEventRow, TradeRow};

pub const CONVERTER_VERSION: &str = "pmkt-capture-convert/0.1.0";
pub const DECIMAL_TYPE: DataType = DataType::Decimal128(18, 6);
const MAX_SNAPSHOT_ROW_GROUP_ROWS: usize = 5_000;
const MAX_OTHER_BUFFER_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct WriterConfig {
    pub zstd_level: i32,
    pub row_group_rows: usize,
    pub sort_book_updates: bool,
    pub metadata: BTreeMap<String, String>,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            zstd_level: 3,
            row_group_rows: 250_000,
            sort_book_updates: true,
            metadata: BTreeMap::new(),
        }
    }
}

fn origin_fields(nullable_clocks: bool) -> Vec<Field> {
    vec![
        Field::new("venue", DataType::UInt8, false),
        Field::new("recording_id", DataType::Utf8, false),
        Field::new("shard_id", DataType::Utf8, true),
        Field::new("conn_epoch", DataType::UInt32, false),
        Field::new("local_frame_seq", DataType::Int64, false),
        Field::new("batch_index", DataType::Int32, true),
        Field::new("item_idx", DataType::UInt32, false),
        Field::new("recv_utc_ns", DataType::Int64, nullable_clocks),
        Field::new("recv_mono_ns", DataType::UInt64, nullable_clocks),
    ]
}

fn level_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("price", DECIMAL_TYPE, false),
        Field::new("size", DECIMAL_TYPE, false),
    ])
}

fn level_list_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(level_struct_fields()),
        false,
    )))
}

pub fn book_updates_schema() -> Arc<Schema> {
    let mut fields = origin_fields(false);
    fields.extend([
        Field::new("market_id", DataType::Utf8, false),
        Field::new("parent_market_id", DataType::Utf8, true),
        Field::new("side", DataType::UInt8, false),
        Field::new("price", DECIMAL_TYPE, false),
        Field::new("size_abs", DECIMAL_TYPE, true),
        Field::new("size_delta", DECIMAL_TYPE, true),
        Field::new("best_bid", DECIMAL_TYPE, true),
        Field::new("best_ask", DECIMAL_TYPE, true),
        Field::new("sid", DataType::Int64, true),
        Field::new("seq", DataType::Int64, true),
        Field::new("exchange_ts_ms", DataType::Int64, true),
        Field::new("sending_ts_ms", DataType::Int64, true),
        Field::new("exchange_clock", DataType::Int64, true),
        Field::new("extra", DataType::Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn book_snapshots_schema() -> Arc<Schema> {
    let mut fields = origin_fields(false);
    fields.extend([
        Field::new("market_id", DataType::Utf8, false),
        Field::new("parent_market_id", DataType::Utf8, true),
        Field::new("sid", DataType::Int64, true),
        Field::new("seq", DataType::Int64, true),
        Field::new("exchange_ts_ms", DataType::Int64, true),
        Field::new("sending_ts_ms", DataType::Int64, true),
        Field::new("exchange_clock", DataType::Int64, true),
        Field::new("tick_size", DECIMAL_TYPE, true),
        Field::new("last_trade_price", DECIMAL_TYPE, true),
        Field::new("side1_present", DataType::Boolean, false),
        Field::new("side2_present", DataType::Boolean, false),
        Field::new("side1_levels", level_list_type(), false),
        Field::new("side2_levels", level_list_type(), false),
        Field::new("extra", DataType::Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn trades_schema() -> Arc<Schema> {
    let mut fields = origin_fields(false);
    fields.extend([
        Field::new("market_id", DataType::Utf8, false),
        Field::new("parent_market_id", DataType::Utf8, true),
        Field::new("side", DataType::UInt8, false),
        Field::new("taker_outcome_side", DataType::Utf8, true),
        Field::new("taker_book_side", DataType::Utf8, true),
        Field::new("price", DECIMAL_TYPE, false),
        Field::new("size", DECIMAL_TYPE, false),
        Field::new("fee_rate_bps", DECIMAL_TYPE, true),
        Field::new("is_block_trade", DataType::Boolean, true),
        Field::new("trade_id", DataType::Utf8, true),
        Field::new("sid", DataType::Int64, true),
        Field::new("seq", DataType::Int64, true),
        Field::new("exchange_ts_ms", DataType::Int64, true),
        Field::new("sending_ts_ms", DataType::Int64, true),
        Field::new("extra", DataType::Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn events_other_schema() -> Arc<Schema> {
    let mut fields = origin_fields(true);
    fields.extend([
        Field::new("kind", DataType::Utf8, false),
        Field::new("direction", DataType::Utf8, false),
        Field::new("market_id", DataType::Utf8, true),
        Field::new("sid", DataType::Int64, true),
        Field::new("seq", DataType::Int64, true),
        Field::new("exchange_ts_ms", DataType::Int64, true),
        Field::new("sending_ts_ms", DataType::Int64, true),
        Field::new("payload_raw", DataType::Utf8, false),
    ]);
    Arc::new(Schema::new(fields))
}

struct OriginBuilders {
    venue: UInt8Builder,
    recording_id: StringBuilder,
    shard_id: StringBuilder,
    conn_epoch: UInt32Builder,
    local_frame_seq: Int64Builder,
    batch_index: Int32Builder,
    item_idx: UInt32Builder,
    recv_utc_ns: Int64Builder,
    recv_mono_ns: UInt64Builder,
}

impl OriginBuilders {
    fn with_capacity(n: usize) -> Self {
        Self {
            venue: UInt8Builder::with_capacity(n),
            recording_id: StringBuilder::with_capacity(n, n * 36),
            shard_id: StringBuilder::with_capacity(n, n * 8),
            conn_epoch: UInt32Builder::with_capacity(n),
            local_frame_seq: Int64Builder::with_capacity(n),
            batch_index: Int32Builder::with_capacity(n),
            item_idx: UInt32Builder::with_capacity(n),
            recv_utc_ns: Int64Builder::with_capacity(n),
            recv_mono_ns: UInt64Builder::with_capacity(n),
        }
    }

    fn append(&mut self, o: &Origin) {
        self.venue.append_value(o.venue);
        self.recording_id.append_value(&o.recording_id);
        self.shard_id.append_option(o.shard_id.as_deref());
        self.conn_epoch.append_value(o.conn_epoch);
        self.local_frame_seq.append_value(o.local_frame_seq);
        self.batch_index.append_option(o.batch_index);
        self.item_idx.append_value(o.item_idx);
        self.recv_utc_ns.append_value(o.recv_utc_ns);
        self.recv_mono_ns.append_value(o.recv_mono_ns);
    }

    fn append_other(&mut self, r: &OtherEventRow) {
        self.venue.append_value(r.venue);
        self.recording_id.append_value(&r.recording_id);
        self.shard_id.append_option(r.shard_id.as_deref());
        self.conn_epoch.append_value(r.conn_epoch);
        self.local_frame_seq.append_value(r.local_frame_seq);
        self.batch_index.append_option(r.batch_index);
        self.item_idx.append_value(r.item_idx);
        self.recv_utc_ns.append_option(r.recv_utc_ns);
        self.recv_mono_ns.append_option(r.recv_mono_ns);
    }

    fn finish(mut self) -> Vec<Arc<dyn arrow_array::Array>> {
        vec![
            Arc::new(self.venue.finish()),
            Arc::new(self.recording_id.finish()),
            Arc::new(self.shard_id.finish()),
            Arc::new(self.conn_epoch.finish()),
            Arc::new(self.local_frame_seq.finish()),
            Arc::new(self.batch_index.finish()),
            Arc::new(self.item_idx.finish()),
            Arc::new(self.recv_utc_ns.finish()),
            Arc::new(self.recv_mono_ns.finish()),
        ]
    }
}

/// Writes to `<table_name>.parquet.tmp` and cleans up automatically if dropped uncommitted.
struct AtomicParquetWriter {
    table_name: &'static str,
    tmp_path: PathBuf,
    final_path: PathBuf,
    writer: Option<ArrowWriter<File>>,
    committed: bool,
}

impl Drop for AtomicParquetWriter {
    fn drop(&mut self) {
        let _ = self.writer.take();
        if !self.committed {
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

impl AtomicParquetWriter {
    fn open(
        out_dir: &Path,
        table_name: &'static str,
        schema: Arc<Schema>,
        cfg: &WriterConfig,
        max_row_group_rows: usize,
        delta_cols: &[&str],
        sort_order: &str,
    ) -> Result<Self> {
        let final_path = out_dir.join(format!("{table_name}.parquet"));
        let tmp_path = out_dir.join(format!("{table_name}.parquet.tmp"));
        let mut kv = vec![
            KeyValue::new(
                "pmkt.converter_version".to_owned(),
                CONVERTER_VERSION.to_owned(),
            ),
            KeyValue::new("pmkt.table".to_owned(), table_name.to_owned()),
            KeyValue::new("pmkt.sort_order".to_owned(), sort_order.to_owned()),
        ];
        for (k, v) in &cfg.metadata {
            kv.push(KeyValue::new(k.clone(), v.clone()));
        }
        let mut props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(cfg.zstd_level)?))
            .set_dictionary_page_size_limit(4 * 1024 * 1024)
            .set_max_row_group_size(max_row_group_rows.max(1))
            .set_key_value_metadata(Some(kv));
        // Disable dictionary encoding on monotonic/delta columns so DELTA_BINARY_PACKED takes effect.
        for col in ["local_frame_seq", "recv_utc_ns", "recv_mono_ns"]
            .into_iter()
            .chain(delta_cols.iter().copied())
        {
            let path = ColumnPath::from(col);
            props = props
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
        }
        let file =
            File::create(&tmp_path).with_context(|| format!("create {}", tmp_path.display()))?;
        let writer = ArrowWriter::try_new(file, schema, Some(props.build()))?;
        Ok(Self {
            table_name,
            tmp_path,
            final_path,
            writer: Some(writer),
            committed: false,
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.writer.as_mut().expect("writer open").write(batch)?;
        Ok(())
    }

    fn seal_tmp(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            let file = writer.into_inner()?;
            file.sync_all()?;
        }
        Ok(())
    }

    fn publish(mut self) -> Result<(&'static str, u64)> {
        fs::rename(&self.tmp_path, &self.final_path).with_context(|| {
            format!(
                "rename {} -> {}",
                self.tmp_path.display(),
                self.final_path.display()
            )
        })?;
        self.committed = true;
        let bytes = fs::metadata(&self.final_path)?.len();
        Ok((self.table_name, bytes))
    }
}

pub struct TableWriterSet {
    cfg: WriterConfig,
    snapshot_row_group_rows: usize,
    updates_schema: Arc<Schema>,
    snapshots_schema: Arc<Schema>,
    trades_schema: Arc<Schema>,
    other_schema: Arc<Schema>,
    updates_buf: Vec<BookUpdateRow>,
    snapshots_buf: Vec<BookSnapshotRow>,
    trades_buf: Vec<TradeRow>,
    other_buf: Vec<OtherEventRow>,
    other_payload_bytes: usize,
    updates_writer: AtomicParquetWriter,
    snapshots_writer: AtomicParquetWriter,
    trades_writer: AtomicParquetWriter,
    other_writer: AtomicParquetWriter,
}

impl TableWriterSet {
    /// Open all 4 table writers upfront so every conversion emits a consistent 4-table generation
    /// (including schema-only 0-row Parquet files for empty tables).
    pub fn new(stage_dir: PathBuf, cfg: WriterConfig) -> Result<Self> {
        fs::create_dir_all(&stage_dir)
            .with_context(|| format!("create staging dir {}", stage_dir.display()))?;
        let updates_schema = book_updates_schema();
        let snapshots_schema = book_snapshots_schema();
        let trades_schema = trades_schema();
        let other_schema = events_other_schema();

        let rg_rows = cfg.row_group_rows.max(1);
        let snapshot_row_group_rows = (rg_rows / 10)
            .clamp(1, MAX_SNAPSHOT_ROW_GROUP_ROWS)
            .min(rg_rows);
        let updates_sort = if cfg.sort_book_updates {
            "per_row_group:market_id,conn_epoch,local_frame_seq,batch_index,item_idx"
        } else {
            "receipt_order"
        };

        let updates_writer = AtomicParquetWriter::open(
            &stage_dir,
            "book_updates",
            updates_schema.clone(),
            &cfg,
            rg_rows,
            &["seq", "exchange_ts_ms", "sending_ts_ms", "exchange_clock"],
            updates_sort,
        )?;
        let snapshots_writer = AtomicParquetWriter::open(
            &stage_dir,
            "book_snapshots",
            snapshots_schema.clone(),
            &cfg,
            snapshot_row_group_rows,
            &["seq", "exchange_ts_ms", "sending_ts_ms", "exchange_clock"],
            "receipt_order",
        )?;
        let trades_writer = AtomicParquetWriter::open(
            &stage_dir,
            "trades",
            trades_schema.clone(),
            &cfg,
            rg_rows,
            &["seq", "exchange_ts_ms", "sending_ts_ms"],
            "receipt_order",
        )?;
        let other_writer = AtomicParquetWriter::open(
            &stage_dir,
            "events_other",
            other_schema.clone(),
            &cfg,
            rg_rows,
            &["seq", "exchange_ts_ms", "sending_ts_ms"],
            "receipt_order",
        )?;

        Ok(Self {
            cfg,
            snapshot_row_group_rows,
            updates_schema,
            snapshots_schema,
            trades_schema,
            other_schema,
            updates_buf: Vec::new(),
            snapshots_buf: Vec::new(),
            trades_buf: Vec::new(),
            other_buf: Vec::new(),
            other_payload_bytes: 0,
            updates_writer,
            snapshots_writer,
            trades_writer,
            other_writer,
        })
    }

    pub fn push(&mut self, row: DecodedRow) -> Result<()> {
        let cap = self.cfg.row_group_rows.max(1);
        match row {
            DecodedRow::BookUpdate(r) => {
                self.updates_buf.push(r);
                if self.updates_buf.len() >= cap {
                    self.flush_updates()?;
                }
            }
            DecodedRow::BookSnapshot(r) => {
                self.snapshots_buf.push(r);
                if self.snapshots_buf.len() >= self.snapshot_row_group_rows {
                    self.flush_snapshots()?;
                }
            }
            DecodedRow::Trade(r) => {
                self.trades_buf.push(r);
                if self.trades_buf.len() >= cap {
                    self.flush_trades()?;
                }
            }
            DecodedRow::Other(r) => {
                self.other_payload_bytes += r.payload_raw.len();
                self.other_buf.push(r);
                if self.other_buf.len() >= cap || self.other_payload_bytes >= MAX_OTHER_BUFFER_BYTES
                {
                    self.flush_other()?;
                }
            }
        }
        Ok(())
    }

    fn flush_updates(&mut self) -> Result<()> {
        if self.updates_buf.is_empty() {
            return Ok(());
        }
        if self.cfg.sort_book_updates {
            self.updates_buf.sort_by(|a, b| {
                a.market_id
                    .cmp(&b.market_id)
                    .then_with(|| a.origin.conn_epoch.cmp(&b.origin.conn_epoch))
                    .then_with(|| a.origin.local_frame_seq.cmp(&b.origin.local_frame_seq))
                    .then_with(|| a.origin.batch_index.cmp(&b.origin.batch_index))
                    .then_with(|| a.origin.item_idx.cmp(&b.origin.item_idx))
            });
        }
        let n = self.updates_buf.len();
        let mut orig = OriginBuilders::with_capacity(n);
        let mut market_id = StringBuilder::with_capacity(n, n * 32);
        let mut parent_id = StringBuilder::with_capacity(n, n * 32);
        let mut side = UInt8Builder::with_capacity(n);
        let mut price = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut size_abs = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut size_delta = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut best_bid = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut best_ask = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut sid = Int64Builder::with_capacity(n);
        let mut seq = Int64Builder::with_capacity(n);
        let mut ex_ts = Int64Builder::with_capacity(n);
        let mut send_ts = Int64Builder::with_capacity(n);
        let mut ex_clock = Int64Builder::with_capacity(n);
        let mut extra = StringBuilder::with_capacity(n, 1024);

        for r in self.updates_buf.drain(..) {
            orig.append(&r.origin);
            market_id.append_value(&r.market_id);
            parent_id.append_option(r.parent_market_id.as_deref());
            side.append_value(r.side);
            price.append_value(r.price_micro as i128);
            size_abs.append_option(r.size_abs_micro.map(|v| v as i128));
            size_delta.append_option(r.size_delta_micro.map(|v| v as i128));
            best_bid.append_option(r.best_bid_micro.map(|v| v as i128));
            best_ask.append_option(r.best_ask_micro.map(|v| v as i128));
            sid.append_option(r.sid);
            seq.append_option(r.seq);
            ex_ts.append_option(r.exchange_ts_ms);
            send_ts.append_option(r.sending_ts_ms);
            ex_clock.append_option(r.exchange_clock);
            extra.append_option(r.extra.as_deref());
        }

        let mut cols = orig.finish();
        cols.extend::<Vec<Arc<dyn arrow_array::Array>>>(vec![
            Arc::new(market_id.finish()),
            Arc::new(parent_id.finish()),
            Arc::new(side.finish()),
            Arc::new(price.finish()),
            Arc::new(size_abs.finish()),
            Arc::new(size_delta.finish()),
            Arc::new(best_bid.finish()),
            Arc::new(best_ask.finish()),
            Arc::new(sid.finish()),
            Arc::new(seq.finish()),
            Arc::new(ex_ts.finish()),
            Arc::new(send_ts.finish()),
            Arc::new(ex_clock.finish()),
            Arc::new(extra.finish()),
        ]);
        let batch = RecordBatch::try_new(self.updates_schema.clone(), cols)?;
        self.updates_writer.write(&batch)
    }

    fn flush_snapshots(&mut self) -> Result<()> {
        if self.snapshots_buf.is_empty() {
            return Ok(());
        }
        let n = self.snapshots_buf.len();
        let mut orig = OriginBuilders::with_capacity(n);
        let mut market_id = StringBuilder::with_capacity(n, n * 32);
        let mut parent_id = StringBuilder::with_capacity(n, n * 32);
        let mut sid = Int64Builder::with_capacity(n);
        let mut seq = Int64Builder::with_capacity(n);
        let mut ex_ts = Int64Builder::with_capacity(n);
        let mut send_ts = Int64Builder::with_capacity(n);
        let mut ex_clock = Int64Builder::with_capacity(n);
        let mut tick_size = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut ltp = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut s1_present = BooleanBuilder::with_capacity(n);
        let mut s2_present = BooleanBuilder::with_capacity(n);
        let new_level_list = || {
            let struct_builder = StructBuilder::new(
                level_struct_fields(),
                vec![
                    Box::new(Decimal128Builder::new().with_data_type(DECIMAL_TYPE)),
                    Box::new(Decimal128Builder::new().with_data_type(DECIMAL_TYPE)),
                ],
            );
            ListBuilder::new(struct_builder).with_field(Arc::new(Field::new(
                "item",
                DataType::Struct(level_struct_fields()),
                false,
            )))
        };
        let mut s1_levels = new_level_list();
        let mut s2_levels = new_level_list();
        let mut extra = StringBuilder::with_capacity(n, 1024);

        for r in self.snapshots_buf.drain(..) {
            orig.append(&r.origin);
            market_id.append_value(&r.market_id);
            parent_id.append_option(r.parent_market_id.as_deref());
            sid.append_option(r.sid);
            seq.append_option(r.seq);
            ex_ts.append_option(r.exchange_ts_ms);
            send_ts.append_option(r.sending_ts_ms);
            ex_clock.append_option(r.exchange_clock);
            tick_size.append_option(r.tick_size_micro.map(|v| v as i128));
            ltp.append_option(r.last_trade_price_micro.map(|v| v as i128));
            s1_present.append_value(r.side1_present);
            s2_present.append_value(r.side2_present);

            {
                let sb = s1_levels.values();
                for lvl in &r.side1_levels {
                    sb.field_builder::<Decimal128Builder>(0)
                        .expect("price builder")
                        .append_value(lvl.price_micro as i128);
                    sb.field_builder::<Decimal128Builder>(1)
                        .expect("size builder")
                        .append_value(lvl.size_micro as i128);
                    sb.append(true);
                }
                s1_levels.append(true);
            }
            {
                let sb = s2_levels.values();
                for lvl in &r.side2_levels {
                    sb.field_builder::<Decimal128Builder>(0)
                        .expect("price builder")
                        .append_value(lvl.price_micro as i128);
                    sb.field_builder::<Decimal128Builder>(1)
                        .expect("size builder")
                        .append_value(lvl.size_micro as i128);
                    sb.append(true);
                }
                s2_levels.append(true);
            }
            extra.append_option(r.extra.as_deref());
        }

        let mut cols = orig.finish();
        cols.extend::<Vec<Arc<dyn arrow_array::Array>>>(vec![
            Arc::new(market_id.finish()),
            Arc::new(parent_id.finish()),
            Arc::new(sid.finish()),
            Arc::new(seq.finish()),
            Arc::new(ex_ts.finish()),
            Arc::new(send_ts.finish()),
            Arc::new(ex_clock.finish()),
            Arc::new(tick_size.finish()),
            Arc::new(ltp.finish()),
            Arc::new(s1_present.finish()),
            Arc::new(s2_present.finish()),
            Arc::new(s1_levels.finish()),
            Arc::new(s2_levels.finish()),
            Arc::new(extra.finish()),
        ]);
        let batch = RecordBatch::try_new(self.snapshots_schema.clone(), cols)?;
        self.snapshots_writer.write(&batch)
    }

    fn flush_trades(&mut self) -> Result<()> {
        if self.trades_buf.is_empty() {
            return Ok(());
        }
        let n = self.trades_buf.len();
        let mut orig = OriginBuilders::with_capacity(n);
        let mut market_id = StringBuilder::with_capacity(n, n * 32);
        let mut parent_id = StringBuilder::with_capacity(n, n * 32);
        let mut side = UInt8Builder::with_capacity(n);
        let mut taker_outcome_side = StringBuilder::with_capacity(n, n * 4);
        let mut taker_book_side = StringBuilder::with_capacity(n, n * 4);
        let mut price = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut size = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut fee = Decimal128Builder::with_capacity(n).with_data_type(DECIMAL_TYPE);
        let mut block = BooleanBuilder::with_capacity(n);
        let mut trade_id = StringBuilder::with_capacity(n, n * 36);
        let mut sid = Int64Builder::with_capacity(n);
        let mut seq = Int64Builder::with_capacity(n);
        let mut ex_ts = Int64Builder::with_capacity(n);
        let mut send_ts = Int64Builder::with_capacity(n);
        let mut extra = StringBuilder::with_capacity(n, 1024);

        for r in self.trades_buf.drain(..) {
            orig.append(&r.origin);
            market_id.append_value(&r.market_id);
            parent_id.append_option(r.parent_market_id.as_deref());
            side.append_value(r.side);
            taker_outcome_side.append_option(r.taker_outcome_side.as_deref());
            taker_book_side.append_option(r.taker_book_side.as_deref());
            price.append_value(r.price_micro as i128);
            size.append_value(r.size_micro as i128);
            fee.append_option(r.fee_rate_bps_micro.map(|v| v as i128));
            block.append_option(r.is_block_trade);
            trade_id.append_option(r.trade_id.as_deref());
            sid.append_option(r.sid);
            seq.append_option(r.seq);
            ex_ts.append_option(r.exchange_ts_ms);
            send_ts.append_option(r.sending_ts_ms);
            extra.append_option(r.extra.as_deref());
        }

        let mut cols = orig.finish();
        cols.extend::<Vec<Arc<dyn arrow_array::Array>>>(vec![
            Arc::new(market_id.finish()),
            Arc::new(parent_id.finish()),
            Arc::new(side.finish()),
            Arc::new(taker_outcome_side.finish()),
            Arc::new(taker_book_side.finish()),
            Arc::new(price.finish()),
            Arc::new(size.finish()),
            Arc::new(fee.finish()),
            Arc::new(block.finish()),
            Arc::new(trade_id.finish()),
            Arc::new(sid.finish()),
            Arc::new(seq.finish()),
            Arc::new(ex_ts.finish()),
            Arc::new(send_ts.finish()),
            Arc::new(extra.finish()),
        ]);
        let batch = RecordBatch::try_new(self.trades_schema.clone(), cols)?;
        self.trades_writer.write(&batch)
    }

    fn flush_other(&mut self) -> Result<()> {
        if self.other_buf.is_empty() {
            return Ok(());
        }
        let n = self.other_buf.len();
        let mut orig = OriginBuilders::with_capacity(n);
        let mut kind = StringBuilder::with_capacity(n, n * 16);
        let mut direction = StringBuilder::with_capacity(n, n * 10);
        let mut market_id = StringBuilder::with_capacity(n, n * 32);
        let mut sid = Int64Builder::with_capacity(n);
        let mut seq = Int64Builder::with_capacity(n);
        let mut ex_ts = Int64Builder::with_capacity(n);
        let mut send_ts = Int64Builder::with_capacity(n);
        let mut payload = StringBuilder::with_capacity(n, self.other_payload_bytes.max(n * 32));

        for r in self.other_buf.drain(..) {
            orig.append_other(&r);
            kind.append_value(&r.kind);
            direction.append_value(&r.direction);
            market_id.append_option(r.market_id.as_deref());
            sid.append_option(r.sid);
            seq.append_option(r.seq);
            ex_ts.append_option(r.exchange_ts_ms);
            send_ts.append_option(r.sending_ts_ms);
            payload.append_value(&r.payload_raw);
        }
        self.other_payload_bytes = 0;

        let mut cols = orig.finish();
        cols.extend::<Vec<Arc<dyn arrow_array::Array>>>(vec![
            Arc::new(kind.finish()),
            Arc::new(direction.finish()),
            Arc::new(market_id.finish()),
            Arc::new(sid.finish()),
            Arc::new(seq.finish()),
            Arc::new(ex_ts.finish()),
            Arc::new(send_ts.finish()),
            Arc::new(payload.finish()),
        ]);
        let batch = RecordBatch::try_new(self.other_schema.clone(), cols)?;
        self.other_writer.write(&batch)
    }

    pub fn finish(mut self) -> Result<BTreeMap<String, u64>> {
        self.flush_updates()?;
        self.flush_snapshots()?;
        self.flush_trades()?;
        self.flush_other()?;

        let mut active = [
            self.updates_writer,
            self.snapshots_writer,
            self.trades_writer,
            self.other_writer,
        ];

        // Phase 1: seal & fsync every .tmp file before publishing any final .parquet file.
        for w in &mut active {
            w.seal_tmp()?;
        }

        // Phase 2: publish all 4 sealed tables.
        let mut files = BTreeMap::new();
        for w in active {
            let (name, bytes) = w.publish()?;
            files.insert(format!("{name}.parquet"), bytes);
        }
        Ok(files)
    }
}
