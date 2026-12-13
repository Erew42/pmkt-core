//! Verified reader for pmkt raw WebSocket capture sessions and standalone chunk files.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use flate2::read::MultiGzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::decimal::parse_iso_utc_ns;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Venue {
    Polymarket = 1,
    Kalshi = 2,
}

impl Venue {
    pub fn from_str_strict(s: &str) -> Result<Self> {
        match s {
            "polymarket" => Ok(Self::Polymarket),
            "kalshi" => Ok(Self::Kalshi),
            other => bail!("unsupported venue {other:?}"),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Polymarket => "polymarket",
            Self::Kalshi => "kalshi",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ChunkManifest {
    pub schema: String,
    pub venue: String,
    pub recording_id: String,
    pub filename: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub frame_count: u64,
    pub first_frame_seq: i64,
    pub last_frame_seq: i64,
    pub previous_chunk_sha256: Option<String>,
}

#[derive(Clone, Debug)]
pub struct SealedChunk {
    pub index: u64,
    pub path: PathBuf,
    pub manifest: ChunkManifest,
}

#[derive(Clone, Debug)]
pub struct SessionInventory {
    pub chunks: Vec<SealedChunk>,
    pub incomplete: Vec<PathBuf>,
}

#[derive(Clone, Debug, Deserialize)]
struct RawFrameJson {
    schema: String,
    venue: String,
    recording_id: String,
    connection_generation: u32,
    local_frame_seq: i64,
    received_utc: String,
    received_monotonic_ns: u64,
    frame_type: String,
    direction: String,
    payload_raw: String,
    #[serde(default)]
    shard_id: Option<String>,
    #[serde(default)]
    recv_ts_ns: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct RawFrame {
    pub venue: Venue,
    pub recording_id: String,
    pub shard_id: Option<String>,
    pub connection_generation: u32,
    pub local_frame_seq: i64,
    pub recv_utc_ns: i64,
    pub recv_mono_ns: u64,
    pub frame_type: String,
    pub direction: String,
    pub payload_raw: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ChunkGap {
    pub first_missing: u64,
    pub last_missing: u64,
    pub next_chunk: String,
    pub previous_last_frame_seq: Option<i64>,
    pub next_first_frame_seq: i64,
    pub missing_frame_count: i64,
}

#[derive(Clone, Debug)]
pub enum StreamItem {
    Frame(RawFrame),
    Gap(ChunkGap),
}

fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Match `chunk_<6+ digits>.jsonl.gz` or `chunk_<6+ digits>.jsonl.zst` with canonical zero-padding.
pub fn parse_chunk_index(filename: &str) -> Option<u64> {
    let rest = filename.strip_prefix("chunk_")?;
    let digits = rest
        .strip_suffix(".jsonl.gz")
        .or_else(|| rest.strip_suffix(".jsonl.zst"))?;
    if digits.len() < 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let idx: u64 = digits.parse().ok()?;
    if idx < 1 {
        return None;
    }
    let expected_gz = format!("chunk_{idx:06}.jsonl.gz");
    let expected_zst = format!("chunk_{idx:06}.jsonl.zst");
    if filename == expected_gz || filename == expected_zst {
        Some(idx)
    } else {
        None
    }
}

pub fn sha256_file(path: &Path) -> Result<(String, u64)> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    sha256_reader(&mut file)
}

fn sha256_reader(reader: &mut impl Read) -> Result<(String, u64)> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok((hex, total))
}

fn req_str<'a>(
    obj: &'a serde_json::Map<String, serde_json::Value>,
    key: &str,
    path: &Path,
) -> Result<&'a str> {
    obj.get(key)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be a string", path.display()))
}

fn req_u64(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    path: &Path,
) -> Result<u64> {
    obj.get(key)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be a non-negative integer", path.display()))
}

fn req_i64(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    path: &Path,
) -> Result<i64> {
    obj.get(key)
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be an integer", path.display()))
}

fn read_manifest(chunk_path: &Path, manifest_path: &Path) -> Result<ChunkManifest> {
    let text = fs::read_to_string(manifest_path)
        .with_context(|| format!("read manifest {}", manifest_path.display()))?;
    let val: serde_json::Value = serde_json::from_str(&text)
        .with_context(|| format!("parse manifest {}", manifest_path.display()))?;
    let obj = val.as_object().ok_or_else(|| {
        anyhow::anyhow!(
            "{}: manifest must be a JSON object",
            manifest_path.display()
        )
    })?;

    let schema = req_str(obj, "schema", manifest_path)?.to_owned();
    let venue_str = req_str(obj, "venue", manifest_path)?.to_owned();
    let recording_id = req_str(obj, "recording_id", manifest_path)?.to_owned();
    let filename = req_str(obj, "filename", manifest_path)?.to_owned();
    let sha256 = req_str(obj, "sha256", manifest_path)?.to_owned();
    let size_bytes = req_u64(obj, "size_bytes", manifest_path)?;
    let frame_count = req_u64(obj, "frame_count", manifest_path)?;
    let first_frame_seq = req_i64(obj, "first_frame_seq", manifest_path)?;
    let last_frame_seq = req_i64(obj, "last_frame_seq", manifest_path)?;

    // Require explicit `previous_chunk_sha256` key (matching raw_reader.py).
    let prev_val = obj.get("previous_chunk_sha256").ok_or_else(|| {
        anyhow::anyhow!(
            "{}: missing required key previous_chunk_sha256",
            manifest_path.display()
        )
    })?;
    let previous_chunk_sha256 = match prev_val {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => {
            if !is_valid_sha256_hex(s) {
                bail!(
                    "{}: invalid previous_chunk_sha256 digest {s:?}",
                    manifest_path.display()
                );
            }
            Some(s.clone())
        }
        _ => bail!(
            "{}: previous_chunk_sha256 must be string or null",
            manifest_path.display()
        ),
    };

    let venue = Venue::from_str_strict(&venue_str)?;
    let expected_schema = format!("{}.public_raw_chunk.v1", venue.as_str());
    if schema != expected_schema {
        bail!(
            "{}: unexpected manifest schema {:?}",
            manifest_path.display(),
            schema
        );
    }
    if recording_id.is_empty() {
        bail!(
            "{}: recording_id must be non-empty",
            manifest_path.display()
        );
    }
    if size_bytes == 0 || !is_valid_sha256_hex(&sha256) {
        bail!(
            "{}: invalid size_bytes or sha256 digest",
            manifest_path.display()
        );
    }
    let expected_name = chunk_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    if filename != expected_name {
        bail!(
            "{}: manifest filename {:?} does not match {:?}",
            manifest_path.display(),
            filename,
            expected_name
        );
    }
    if frame_count == 0
        || first_frame_seq < 1
        || last_frame_seq < first_frame_seq
        || (last_frame_seq - first_frame_seq + 1) as u64 != frame_count
    {
        bail!(
            "{}: invalid frame sequence range [{}, {}] for count {}",
            manifest_path.display(),
            first_frame_seq,
            last_frame_seq,
            frame_count
        );
    }
    Ok(ChunkManifest {
        schema,
        venue: venue_str,
        recording_id,
        filename,
        sha256,
        size_bytes,
        frame_count,
        first_frame_seq,
        last_frame_seq,
        previous_chunk_sha256,
    })
}

/// Discover published chunk pairs and incomplete artifacts in a session directory,
/// mirroring `pmkt.streaming.raw_reader.list_session_chunks`.
pub fn list_session_chunks(session_dir: &Path) -> Result<SessionInventory> {
    let mut files: BTreeMap<String, PathBuf> = BTreeMap::new();
    for entry in fs::read_dir(session_dir)
        .with_context(|| format!("list session {}", session_dir.display()))?
    {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && let Some(name) = entry.file_name().to_str()
        {
            files.insert(name.to_owned(), entry.path());
        }
    }

    let mut chunks = Vec::new();
    let mut incomplete = Vec::new();
    let mut seen_indices = HashSet::new();

    for (name, path) in &files {
        if let Some(index) = parse_chunk_index(name) {
            let manifest_name = format!("{name}.manifest.json");
            if let Some(manifest_path) = files.get(&manifest_name) {
                if !seen_indices.insert(index) {
                    bail!(
                        "{}: duplicate published chunk index {index} (e.g. both .gz and .zst)",
                        session_dir.display()
                    );
                }
                let manifest = read_manifest(path, manifest_path)?;
                chunks.push(SealedChunk {
                    index,
                    path: path.clone(),
                    manifest,
                });
            } else {
                incomplete.push(path.clone());
            }
        } else if name.ends_with(".part") || name.ends_with(".tmp") {
            incomplete.push(path.clone());
        } else if let Some(chunk_name) = name.strip_suffix(".manifest.json")
            && parse_chunk_index(chunk_name).is_some()
            && !files.contains_key(chunk_name)
        {
            incomplete.push(path.clone());
        }
    }

    chunks.sort_by_key(|c| c.index);
    incomplete.sort();
    Ok(SessionInventory { chunks, incomplete })
}

fn wrap_chunk_reader(file: File, path: &Path) -> Result<Box<dyn BufRead>> {
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if name.ends_with(".zst") {
        let dec = zstd::stream::read::Decoder::new(file)
            .with_context(|| format!("init zstd decoder for {}", path.display()))?;
        Ok(Box::new(BufReader::with_capacity(256 * 1024, dec)))
    } else if name.ends_with(".gz") {
        let dec = MultiGzDecoder::new(file);
        Ok(Box::new(BufReader::with_capacity(256 * 1024, dec)))
    } else {
        Ok(Box::new(BufReader::with_capacity(256 * 1024, file)))
    }
}

fn parse_frame_line(line: &str, path: &Path) -> Result<(RawFrame, String)> {
    let raw: RawFrameJson = serde_json::from_str(line)
        .with_context(|| format!("{}: invalid raw frame JSON envelope", path.display()))?;
    let venue = Venue::from_str_strict(&raw.venue)?;
    let expected_schema = format!("{}.public_raw_frame.v1", venue.as_str());
    if raw.schema != expected_schema {
        bail!(
            "{}: unexpected frame schema {:?} (expected {:?})",
            path.display(),
            raw.schema,
            expected_schema
        );
    }
    if raw.recording_id.is_empty() {
        bail!("{}: empty recording_id in frame envelope", path.display());
    }
    if let Some(ref sid) = raw.shard_id
        && sid.is_empty()
    {
        bail!("{}: empty shard_id in frame envelope", path.display());
    }
    let recv_utc_ns = match raw.recv_ts_ns {
        Some(ns) => ns,
        None => parse_iso_utc_ns(&raw.received_utc).map_err(|_| {
            anyhow::anyhow!(
                "{}: invalid received_utc {:?}",
                path.display(),
                raw.received_utc
            )
        })?,
    };
    Ok((
        RawFrame {
            venue,
            recording_id: raw.recording_id,
            shard_id: raw.shard_id,
            connection_generation: raw.connection_generation,
            local_frame_seq: raw.local_frame_seq,
            recv_utc_ns,
            recv_mono_ns: raw.received_monotonic_ns,
            frame_type: raw.frame_type,
            direction: raw.direction,
            payload_raw: raw.payload_raw,
        },
        raw.schema,
    ))
}

/// Stream a single standalone raw JSONL(.gz/.zst) file without requiring a manifest sidecar.
pub fn stream_raw_file(
    path: &Path,
    mut on_frame: impl FnMut(RawFrame) -> Result<()>,
) -> Result<u64> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut reader = wrap_chunk_reader(file, path)?;
    let mut line = String::new();
    let mut count = 0u64;
    while reader.read_line(&mut line)? > 0 {
        let (frame, _) = parse_frame_line(&line, path)?;
        on_frame(frame)?;
        count += 1;
        line.clear();
    }
    Ok(count)
}

/// Stream a verified session directory in chunk order, mirroring `raw_reader.read_session`.
pub fn stream_session(
    inventory: &SessionInventory,
    verify: bool,
    mut on_item: impl FnMut(StreamItem) -> Result<()>,
) -> Result<Vec<String>> {
    let mut verified_hashes = Vec::with_capacity(inventory.chunks.len());
    let mut expected_venue: Option<Venue> = None;
    let mut expected_recording: Option<String> = None;
    let mut prev_index: u64 = 0;
    let mut prev_hash: Option<String> = None;
    let mut prev_last_seq: Option<i64> = None;

    for chunk in &inventory.chunks {
        let m = &chunk.manifest;
        let venue = Venue::from_str_strict(&m.venue)?;

        if let Some(v) = expected_venue {
            if v != venue {
                bail!(
                    "{}: venue mismatch across session chunks",
                    chunk.path.display()
                );
            }
        } else {
            expected_venue = Some(venue);
        }
        if let Some(ref rec) = expected_recording {
            if rec != &m.recording_id {
                bail!(
                    "{}: recording_id mismatch across session chunks",
                    chunk.path.display()
                );
            }
        } else {
            expected_recording = Some(m.recording_id.clone());
        }

        if chunk.index <= prev_index {
            bail!(
                "{}: out-of-order or duplicate chunk index {}",
                chunk.path.display(),
                chunk.index
            );
        }

        if chunk.index > prev_index + 1 {
            let first_missing = prev_index + 1;
            let last_missing = chunk.index - 1;
            let missing_chunks = (last_missing - first_missing + 1) as i64;
            let prev_end = prev_last_seq.unwrap_or(0);
            if verify {
                if m.previous_chunk_sha256.is_none() {
                    bail!(
                        "{}: missing predecessor hash after chunk gap",
                        chunk.path.display()
                    );
                }
                if m.first_frame_seq < prev_end + missing_chunks + 1 {
                    bail!(
                        "{}: sequence did not advance enough across missing chunks",
                        chunk.path.display()
                    );
                }
            }
            on_item(StreamItem::Gap(ChunkGap {
                first_missing,
                last_missing,
                next_chunk: m.filename.clone(),
                previous_last_frame_seq: prev_last_seq,
                next_first_frame_seq: m.first_frame_seq,
                missing_frame_count: m.first_frame_seq - prev_end - 1,
            }))?;
        } else if verify {
            if chunk.index == 1 {
                if m.previous_chunk_sha256.is_some() {
                    bail!(
                        "{}: first chunk must have null previous_chunk_sha256",
                        chunk.path.display()
                    );
                }
                if m.first_frame_seq != 1 {
                    bail!(
                        "{}: first chunk must start at sequence 1 (got {})",
                        chunk.path.display(),
                        m.first_frame_seq
                    );
                }
            } else {
                if m.previous_chunk_sha256 != prev_hash {
                    bail!(
                        "{}: previous_chunk_sha256 mismatch (expected {:?}, got {:?})",
                        chunk.path.display(),
                        prev_hash,
                        m.previous_chunk_sha256
                    );
                }
                if let Some(prev_end) = prev_last_seq
                    && m.first_frame_seq != prev_end + 1
                {
                    bail!(
                        "{}: non-contiguous first_frame_seq {} after {}",
                        chunk.path.display(),
                        m.first_frame_seq,
                        prev_end
                    );
                }
            }
        }

        // Open once, hash then rewind on the same descriptor (matching raw_reader.py).
        let mut file =
            File::open(&chunk.path).with_context(|| format!("open {}", chunk.path.display()))?;
        if verify {
            let (actual_sha, actual_size) = sha256_reader(&mut file)?;
            if actual_size != m.size_bytes {
                bail!(
                    "{}: size mismatch (manifest {}, actual {})",
                    chunk.path.display(),
                    m.size_bytes,
                    actual_size
                );
            }
            if actual_sha != m.sha256 {
                bail!(
                    "{}: sha256 mismatch (manifest {}, actual {})",
                    chunk.path.display(),
                    m.sha256,
                    actual_sha
                );
            }
            file.seek(SeekFrom::Start(0))?;
        }

        let mut reader = wrap_chunk_reader(file, &chunk.path)?;
        let mut line = String::new();
        let mut count = 0u64;
        let mut expected_seq = m.first_frame_seq;
        while reader.read_line(&mut line)? > 0 {
            let (frame, _) = parse_frame_line(&line, &chunk.path)?;
            if verify {
                if frame.venue != venue || frame.recording_id != m.recording_id {
                    bail!(
                        "{}: frame identity disagrees with chunk manifest",
                        chunk.path.display()
                    );
                }
                if frame.local_frame_seq != expected_seq {
                    bail!(
                        "{}: expected local_frame_seq {}, got {}",
                        chunk.path.display(),
                        expected_seq,
                        frame.local_frame_seq
                    );
                }
            }
            on_item(StreamItem::Frame(frame))?;
            count += 1;
            expected_seq += 1;
            line.clear();
        }

        if verify && (count != m.frame_count || expected_seq - 1 != m.last_frame_seq) {
            bail!(
                "{}: manifest frame_count/last_frame_seq mismatch (read {}, last {})",
                chunk.path.display(),
                count,
                expected_seq - 1
            );
        }

        verified_hashes.push(m.sha256.clone());
        prev_index = chunk.index;
        prev_hash = Some(m.sha256.clone());
        prev_last_seq = Some(m.last_frame_seq);
    }

    Ok(verified_hashes)
}
