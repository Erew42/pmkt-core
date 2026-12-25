//! Verified batch converter from pmkt raw WebSocket captures to 4-table Zstd Parquet.

pub mod decimal;
pub mod decode;
pub mod reader;
pub mod writer;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::decode::{DecodeConfig, DecodeStats, chunk_gap_row, decode_frame};
use crate::reader::{
    StreamItem, Venue, list_session_chunks, managed_final_valid_on_disk, stream_raw_file,
};
use crate::writer::{CONVERTER_VERSION, TableWriterSet, WriterConfig};

static STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Serialize)]
pub struct ConvertOptions {
    pub verify: bool,
    pub keep_hashes: bool,
    pub zstd_level: i32,
    pub row_group_rows: usize,
    /// Chunks of a session per output part. The recorder seals one chunk a minute.
    pub part_chunks: usize,
    /// Keep only these markets: Polymarket condition IDs or Kalshi market tickers.
    pub markets: Option<BTreeSet<String>>,
    pub write_summary: bool,
}

impl Default for ConvertOptions {
    fn default() -> Self {
        Self {
            verify: true,
            keep_hashes: false,
            zstd_level: 3,
            row_group_rows: 250_000,
            part_chunks: 60,
            markets: None,
            write_summary: true,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ConversionSummary {
    pub converter_version: String,
    pub source_mode: String,
    pub venue: Option<String>,
    pub recording_id: Option<String>,
    pub inputs: Vec<String>,
    pub options: ConvertOptions,
    pub verified: bool,
    pub chunks_processed: usize,
    pub incomplete_files: Vec<String>,
    pub chunk_sha256s: Vec<String>,
    pub stats: DecodeStats,
    /// Requested markets for which the recording holds no message.
    pub markets_without_data: Vec<String>,
    pub output_files_bytes: BTreeMap<String, u64>,
    pub elapsed_seconds: f64,
}

/// Ensures `out_dir` is a single consistent generation: refuses non-empty directories,
/// stages all files into a fresh directory (or `.tmp` inside an empty target), and cleans
/// up automatically if dropped before `commit()`.
struct StagedOutput {
    out_dir: PathBuf,
    stage_dir: PathBuf,
    rename_dir: bool,
    committed: bool,
}

impl Drop for StagedOutput {
    fn drop(&mut self) {
        if !self.committed {
            if self.rename_dir {
                let _ = fs::remove_dir_all(&self.stage_dir);
            } else if let Ok(entries) = fs::read_dir(&self.stage_dir) {
                // Target directory was verified empty before writing; remove any partial outputs.
                for path in entries.flatten().map(|e| e.path()) {
                    let _ = if path.is_dir() {
                        fs::remove_dir_all(path)
                    } else {
                        fs::remove_file(path)
                    };
                }
            }
        }
    }
}

impl StagedOutput {
    fn prepare(out_dir: &Path) -> Result<Self> {
        if out_dir.exists() {
            if !out_dir.is_dir() {
                bail!(
                    "{}: output path exists and is not a directory",
                    out_dir.display()
                );
            }
            if fs::read_dir(out_dir)?.next().is_some() {
                bail!(
                    "{}: output directory is not empty; provide a fresh or empty directory",
                    out_dir.display()
                );
            }
            return Ok(Self {
                out_dir: out_dir.to_path_buf(),
                stage_dir: out_dir.to_path_buf(),
                rename_dir: false,
                committed: false,
            });
        }
        let parent = out_dir.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)
            .with_context(|| format!("create parent dir {}", parent.display()))?;
        let name = out_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("out");
        let seq = STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let stage_dir = parent.join(format!(".{name}.staging-{}-{seq}", std::process::id()));
        fs::create_dir(&stage_dir)
            .with_context(|| format!("create staging dir {}", stage_dir.display()))?;
        Ok(Self {
            out_dir: out_dir.to_path_buf(),
            stage_dir,
            rename_dir: true,
            committed: false,
        })
    }

    fn path(&self) -> &Path {
        &self.stage_dir
    }

    fn commit(mut self) -> Result<()> {
        if self.rename_dir {
            fs::rename(&self.stage_dir, &self.out_dir).with_context(|| {
                format!(
                    "publish staging dir {} -> {}",
                    self.stage_dir.display(),
                    self.out_dir.display()
                )
            })?;
        }
        self.committed = true;
        Ok(())
    }
}

fn write_summary_atomic(dir: &Path, summary: &ConversionSummary) -> Result<()> {
    let tmp = dir.join("conversion_summary.json.tmp");
    let dst = dir.join("conversion_summary.json");
    let bytes = serde_json::to_vec_pretty(summary)?;
    let mut f = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
    f.write_all(&bytes)?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, &dst)?;
    Ok(())
}

fn writer_config(opts: &ConvertOptions, mut metadata: BTreeMap<String, String>) -> WriterConfig {
    metadata.insert("pmkt.keep_hashes".to_owned(), opts.keep_hashes.to_string());
    if let Some(markets) = &opts.markets {
        metadata.insert(
            "pmkt.selected_markets".to_owned(),
            markets.len().to_string(),
        );
    }
    WriterConfig {
        zstd_level: opts.zstd_level,
        row_group_rows: opts.row_group_rows,
        metadata,
    }
}

fn markets_without_data(opts: &ConvertOptions, stats: &DecodeStats) -> Vec<String> {
    let requested = opts.markets.iter().flatten();
    requested
        .filter(|m| !stats.selected_seen.contains(*m))
        .cloned()
        .collect()
}

/// Convert a verified raw capture session directory into Parquet tables under `out_dir`, one
/// `part-NNNNNN` directory with all 4 tables per `part_chunks` chunks. NNNNNN is the index of
/// the part's first chunk, so the parts sort in receipt order.
pub fn convert_session(
    session_dir: &Path,
    out_dir: &Path,
    opts: &ConvertOptions,
) -> Result<ConversionSummary> {
    let t0 = Instant::now();
    let staged = StagedOutput::prepare(out_dir)?;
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
    let writer_cfg = writer_config(opts, metadata);
    let decode_cfg = DecodeConfig {
        keep_hashes: opts.keep_hashes,
        markets: opts.markets.as_ref(),
    };

    let positions: Vec<usize> = (0..inventory.chunks.len()).collect();
    let parts: Vec<&[usize]> = positions.chunks(opts.part_chunks.max(1)).collect();
    // Rows go straight from the decoder to the part's writer, so memory depends on the number
    // of workers and not on the length of the recording or of a chunk.
    let convert_part = |part: &[usize]| -> Result<_> {
        let name = format!("part-{:06}", inventory.chunks[part[0]].index);
        let mut writers = TableWriterSet::new(staged.path().join(&name), writer_cfg.clone())?;
        let mut rows = Vec::new();
        let mut stats = DecodeStats::default();
        let mut managed = false;
        let mut shas = Vec::with_capacity(part.len());
        for &position in part {
            shas.push(inventory.stream_chunk(position, opts.verify, |item| {
                match item {
                    StreamItem::Frame(frame) => {
                        managed |= frame.is_managed;
                        decode_frame(&frame, decode_cfg, &mut stats, &mut rows);
                    }
                    StreamItem::Gap(gap) => {
                        stats.chunk_gaps += 1;
                        stats.events_other += 1;
                        rows.push(chunk_gap_row(venue, &recording_id, &gap));
                    }
                }
                rows.drain(..).try_for_each(|row| writers.push(row))
            })?);
        }
        let files: Vec<_> = writers
            .finish()?
            .into_iter()
            .map(|(file, bytes)| (format!("{name}/{file}"), bytes))
            .collect();
        Ok((shas, stats, managed, files))
    };

    // Parts start in order and a started part always finishes, so the error returned below is
    // the first one in receipt order. After an error no further part starts.
    let workers = thread::available_parallelism().map_or(1, |n| n.get().min(4));
    let next = AtomicUsize::new(0);
    let finished = Mutex::new(BTreeMap::new());
    thread::scope(|scope| {
        for _ in 0..workers.min(parts.len()) {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(part) = parts.get(i) else { return };
                    let result = convert_part(part);
                    if result.is_err() {
                        next.store(parts.len(), Ordering::Relaxed);
                    }
                    finished.lock().expect("part list").insert(i, result);
                }
            });
        }
    });

    let mut chunk_sha256s = Vec::with_capacity(inventory.chunks.len());
    let mut stats = DecodeStats::default();
    let mut saw_managed = false;
    let mut output_files_bytes = BTreeMap::new();
    for result in finished.into_inner().expect("part list").into_values() {
        let (shas, part_stats, managed, files) = result?;
        chunk_sha256s.extend(shas);
        stats.merge(part_stats);
        saw_managed |= managed;
        output_files_bytes.extend(files);
    }

    let mut incomplete_files: Vec<String> = inventory
        .incomplete
        .iter()
        .filter_map(|p| p.file_name().and_then(|s| s.to_str()).map(str::to_owned))
        .collect();
    if saw_managed
        && !managed_final_valid_on_disk(session_dir, &inventory.chunks)
        && !incomplete_files.iter().any(|name| name == "FINAL.json")
    {
        incomplete_files.push("FINAL.json".to_owned());
        incomplete_files.sort();
    }

    let summary = ConversionSummary {
        converter_version: CONVERTER_VERSION.to_owned(),
        source_mode: "session".to_owned(),
        venue: Some(venue.as_str().to_owned()),
        recording_id: Some(recording_id),
        inputs: vec![session_dir.display().to_string()],
        options: opts.clone(),
        verified: opts.verify,
        chunks_processed: inventory.chunks.len(),
        incomplete_files,
        chunk_sha256s,
        markets_without_data: markets_without_data(opts, &stats),
        stats,
        output_files_bytes,
        elapsed_seconds: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
    };
    if opts.write_summary {
        write_summary_atomic(staged.path(), &summary)?;
    }
    staged.commit()?;
    Ok(summary)
}

/// Convert one or more standalone compact or `.jsonl` / `.jsonl.gz` / `.jsonl.zst` files (no manifest required).
pub fn convert_files(
    inputs: &[PathBuf],
    out_dir: &Path,
    opts: &ConvertOptions,
) -> Result<ConversionSummary> {
    if inputs.is_empty() {
        bail!("at least one input file is required");
    }
    let t0 = Instant::now();
    let staged = StagedOutput::prepare(out_dir)?;
    let mut metadata = BTreeMap::new();
    metadata.insert("pmkt.verified".to_owned(), "false".to_owned());
    metadata.insert("pmkt.file_count".to_owned(), inputs.len().to_string());

    let mut writers =
        TableWriterSet::new(staged.path().to_path_buf(), writer_config(opts, metadata))?;

    let decode_cfg = DecodeConfig {
        keep_hashes: opts.keep_hashes,
        markets: opts.markets.as_ref(),
    };
    let mut stats = DecodeStats::default();
    let mut rows = Vec::new();
    let mut observed_venue: Option<Venue> = None;
    let mut observed_recording: Option<String> = None;
    let mut mixed_venue = false;
    let mut mixed_recording = false;

    for path in inputs {
        stream_raw_file(path, |frame| {
            match observed_venue {
                None => observed_venue = Some(frame.venue),
                Some(v) if v != frame.venue => mixed_venue = true,
                _ => {}
            }
            match &observed_recording {
                None => observed_recording = Some(frame.recording_id.clone()),
                Some(r) if r != &frame.recording_id => mixed_recording = true,
                _ => {}
            }
            decode_frame(&frame, decode_cfg, &mut stats, &mut rows);
            rows.drain(..).try_for_each(|row| writers.push(row))
        })?;
    }

    let output_files_bytes = writers.finish()?;
    let summary = ConversionSummary {
        converter_version: CONVERTER_VERSION.to_owned(),
        source_mode: "files".to_owned(),
        venue: if mixed_venue {
            None
        } else {
            observed_venue.map(|v| v.as_str().to_owned())
        },
        recording_id: if mixed_recording {
            None
        } else {
            observed_recording
        },
        inputs: inputs.iter().map(|p| p.display().to_string()).collect(),
        options: opts.clone(),
        verified: false,
        chunks_processed: inputs.len(),
        incomplete_files: Vec::new(),
        chunk_sha256s: Vec::new(),
        markets_without_data: markets_without_data(opts, &stats),
        stats,
        output_files_bytes,
        elapsed_seconds: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
    };
    if opts.write_summary {
        write_summary_atomic(staged.path(), &summary)?;
    }
    staged.commit()?;
    Ok(summary)
}
