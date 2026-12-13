//! Verified batch converter from pmkt raw WebSocket captures to 4-table Zstd Parquet.

pub mod decimal;
pub mod decode;
pub mod reader;
pub mod writer;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::decode::{DecodeConfig, DecodeStats, DecodedRow, chunk_gap_row, decode_frame};
use crate::reader::{StreamItem, Venue, list_session_chunks, stream_raw_file, stream_session};
use crate::writer::{CONVERTER_VERSION, TableWriterSet, WriterConfig};

#[derive(Clone, Debug)]
pub struct ConvertOptions {
    pub verify: bool,
    pub keep_hashes: bool,
    pub sort_book_updates: bool,
    pub zstd_level: i32,
    pub row_group_rows: usize,
    pub write_summary: bool,
}

impl Default for ConvertOptions {
    fn default() -> Self {
        Self {
            verify: true,
            keep_hashes: false,
            sort_book_updates: true,
            zstd_level: 3,
            row_group_rows: 250_000,
            write_summary: true,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversionSummary {
    pub converter_version: String,
    pub source_mode: String,
    pub verified: bool,
    pub chunks_processed: usize,
    pub incomplete_files: Vec<String>,
    pub chunk_sha256s: Vec<String>,
    pub stats: DecodeStats,
    pub output_files_bytes: BTreeMap<String, u64>,
    pub elapsed_seconds: f64,
}

fn write_summary_atomic(out_dir: &Path, summary: &ConversionSummary) -> Result<()> {
    let tmp = out_dir.join("conversion_summary.json.tmp");
    let dst = out_dir.join("conversion_summary.json");
    let bytes = serde_json::to_vec_pretty(summary)?;
    let mut f = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
    f.write_all(&bytes)?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, &dst)?;
    Ok(())
}

/// Convert a verified raw capture session directory into 4 Parquet tables under `out_dir`.
pub fn convert_session(
    session_dir: &Path,
    out_dir: &Path,
    opts: &ConvertOptions,
) -> Result<ConversionSummary> {
    let t0 = Instant::now();
    let inventory = list_session_chunks(session_dir)?;
    if inventory.chunks.is_empty() {
        bail!("{}: no published chunk pairs found", session_dir.display());
    }
    let venue = Venue::from_str_strict(&inventory.chunks[0].manifest.venue)?;
    let recording_id = inventory.chunks[0].manifest.recording_id.clone();

    let mut metadata = BTreeMap::new();
    metadata.insert("pmkt.venue".to_owned(), venue.as_str().to_owned());
    metadata.insert("pmkt.recording_id".to_owned(), recording_id.clone());
    metadata.insert("pmkt.verified".to_owned(), opts.verify.to_string());
    metadata.insert(
        "pmkt.chunk_count".to_owned(),
        inventory.chunks.len().to_string(),
    );

    let mut writers = TableWriterSet::new(
        out_dir.to_path_buf(),
        WriterConfig {
            zstd_level: opts.zstd_level,
            row_group_rows: opts.row_group_rows,
            sort_book_updates: opts.sort_book_updates,
            metadata,
        },
    )?;

    let decode_cfg = DecodeConfig {
        keep_hashes: opts.keep_hashes,
    };
    let mut stats = DecodeStats::default();
    let mut scratch: Vec<DecodedRow> = Vec::with_capacity(64);

    let chunk_sha256s = stream_session(&inventory, opts.verify, |item| {
        match item {
            StreamItem::Frame(frame) => {
                decode_frame(&frame, decode_cfg, &mut stats, &mut scratch);
                for row in scratch.drain(..) {
                    writers.push(row)?;
                }
            }
            StreamItem::Gap(gap) => {
                stats.chunk_gaps += 1;
                stats.events_other += 1;
                writers.push(chunk_gap_row(venue, &recording_id, &gap))?;
            }
        }
        Ok(())
    })?;

    let output_files_bytes = writers.finish()?;
    let summary = ConversionSummary {
        converter_version: CONVERTER_VERSION.to_owned(),
        source_mode: "session".to_owned(),
        verified: opts.verify,
        chunks_processed: inventory.chunks.len(),
        incomplete_files: inventory
            .incomplete
            .iter()
            .filter_map(|p| p.file_name().and_then(|s| s.to_str()).map(str::to_owned))
            .collect(),
        chunk_sha256s,
        stats,
        output_files_bytes,
        elapsed_seconds: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
    };
    if opts.write_summary {
        write_summary_atomic(out_dir, &summary)?;
    }
    Ok(summary)
}

/// Convert one or more standalone `.jsonl` / `.jsonl.gz` / `.jsonl.zst` files (no manifest required).
pub fn convert_files(
    inputs: &[PathBuf],
    out_dir: &Path,
    opts: &ConvertOptions,
) -> Result<ConversionSummary> {
    if inputs.is_empty() {
        bail!("at least one input file is required");
    }
    let t0 = Instant::now();
    let mut metadata = BTreeMap::new();
    metadata.insert("pmkt.verified".to_owned(), "false".to_owned());
    metadata.insert("pmkt.file_count".to_owned(), inputs.len().to_string());

    let mut writers = TableWriterSet::new(
        out_dir.to_path_buf(),
        WriterConfig {
            zstd_level: opts.zstd_level,
            row_group_rows: opts.row_group_rows,
            sort_book_updates: opts.sort_book_updates,
            metadata,
        },
    )?;

    let decode_cfg = DecodeConfig {
        keep_hashes: opts.keep_hashes,
    };
    let mut stats = DecodeStats::default();
    let mut scratch: Vec<DecodedRow> = Vec::with_capacity(64);

    for path in inputs {
        stream_raw_file(path, |frame| {
            decode_frame(&frame, decode_cfg, &mut stats, &mut scratch);
            for row in scratch.drain(..) {
                writers.push(row)?;
            }
            Ok(())
        })?;
    }

    let output_files_bytes = writers.finish()?;
    let summary = ConversionSummary {
        converter_version: CONVERTER_VERSION.to_owned(),
        source_mode: "files".to_owned(),
        verified: false,
        chunks_processed: inputs.len(),
        incomplete_files: Vec::new(),
        chunk_sha256s: Vec::new(),
        stats,
        output_files_bytes,
        elapsed_seconds: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
    };
    if opts.write_summary {
        write_summary_atomic(out_dir, &summary)?;
    }
    Ok(summary)
}
