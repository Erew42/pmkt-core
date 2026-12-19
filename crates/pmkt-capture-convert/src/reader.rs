//! Verified reader for pmkt raw WebSocket capture sessions and standalone chunk files.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use flate2::read::MultiGzDecoder;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::decimal::parse_iso_utc_ns;

const MANAGED_CAPTURE_FORMAT: &str = "managed_book.v1";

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

#[derive(Clone, Debug)]
pub struct RawFrame {
    pub venue: Venue,
    pub recording_id: String,
    pub is_managed: bool,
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

/// Strict JSON value deserializer rejecting duplicate object keys at any nesting level,
/// matching `raw_reader._reject_duplicate_keys`.
struct UniqueJsonValue;

impl<'de> DeserializeSeed<'de> for UniqueJsonValue {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> std::result::Result<Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct UniqueVisitor;

        impl<'de> Visitor<'de> for UniqueVisitor {
            type Value = Value;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<Value, E> {
                Ok(Value::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<Value, E> {
                Ok(Value::from(v))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<Value, E> {
                Ok(Value::from(v))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Value, E> {
                serde_json::Number::from_f64(v)
                    .map(Value::Number)
                    .ok_or_else(|| de::Error::custom("non-finite float in JSON"))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Value, E> {
                Ok(Value::String(v.to_owned()))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<Value, E> {
                Ok(Value::String(v))
            }

            fn visit_unit<E>(self) -> std::result::Result<Value, E> {
                Ok(Value::Null)
            }

            fn visit_none<E>(self) -> std::result::Result<Value, E> {
                Ok(Value::Null)
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut vec = Vec::new();
                while let Some(elem) = seq.next_element_seed(UniqueJsonValue)? {
                    vec.push(elem);
                }
                Ok(Value::Array(vec))
            }

            fn visit_map<A>(self, mut access: A) -> std::result::Result<Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut map = Map::new();
                while let Some(key) = access.next_key::<String>()? {
                    // Preserve serde_json/arbitrary_precision internal number marker.
                    if map.is_empty() && key == "$serde_json::private::Number" {
                        let raw_num: String = access.next_value()?;
                        let num: serde_json::Number =
                            serde_json::from_str(&raw_num).map_err(de::Error::custom)?;
                        return Ok(Value::Number(num));
                    }
                    if map.contains_key(&key) {
                        return Err(de::Error::custom(format!("duplicate JSON key: {key:?}")));
                    }
                    let val = access.next_value_seed(UniqueJsonValue)?;
                    map.insert(key, val);
                }
                Ok(Value::Object(map))
            }
        }

        deserializer.deserialize_any(UniqueVisitor)
    }
}

fn parse_unique_json_object(text: &str, path: &Path) -> Result<Map<String, Value>> {
    let mut de = serde_json::Deserializer::from_str(text);
    let val = UniqueJsonValue
        .deserialize(&mut de)
        .with_context(|| format!("{}: invalid JSON object", path.display()))?;
    de.end()
        .with_context(|| format!("{}: trailing data after JSON object", path.display()))?;
    match val {
        Value::Object(map) => Ok(map),
        _ => bail!("{}: expected a JSON object", path.display()),
    }
}

fn read_json_object(path: &Path) -> Result<Map<String, Value>> {
    let text = fs::read_to_string(path).with_context(|| format!("read JSON {}", path.display()))?;
    parse_unique_json_object(&text, path)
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

fn req_str<'a>(obj: &'a Map<String, Value>, key: &str, path: &Path) -> Result<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be a string", path.display()))
}

fn req_u64(obj: &Map<String, Value>, key: &str, path: &Path) -> Result<u64> {
    obj.get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be a non-negative integer", path.display()))
}

fn req_i64(obj: &Map<String, Value>, key: &str, path: &Path) -> Result<i64> {
    obj.get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| anyhow::anyhow!("{}: {key} must be an integer", path.display()))
}

fn read_manifest(chunk_path: &Path, manifest_path: &Path) -> Result<ChunkManifest> {
    let obj = read_json_object(manifest_path)?;

    let schema = req_str(&obj, "schema", manifest_path)?.to_owned();
    let venue_str = req_str(&obj, "venue", manifest_path)?.to_owned();
    let recording_id = req_str(&obj, "recording_id", manifest_path)?.to_owned();
    let filename = req_str(&obj, "filename", manifest_path)?.to_owned();
    let sha256 = req_str(&obj, "sha256", manifest_path)?.to_owned();
    let size_bytes = req_u64(&obj, "size_bytes", manifest_path)?;
    let frame_count = req_u64(&obj, "frame_count", manifest_path)?;
    let first_frame_seq = req_i64(&obj, "first_frame_seq", manifest_path)?;
    let last_frame_seq = req_i64(&obj, "last_frame_seq", manifest_path)?;

    let prev_val = obj.get("previous_chunk_sha256").ok_or_else(|| {
        anyhow::anyhow!(
            "{}: missing required key previous_chunk_sha256",
            manifest_path.display()
        )
    })?;
    let previous_chunk_sha256 = match prev_val {
        Value::Null => None,
        Value::String(s) => {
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
    let span = last_frame_seq
        .checked_sub(first_frame_seq)
        .and_then(|d| d.checked_add(1));
    if frame_count == 0
        || first_frame_seq < 1
        || last_frame_seq < first_frame_seq
        || span.and_then(|s| u64::try_from(s).ok()) != Some(frame_count)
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

fn managed_final_valid(final_obj: &Map<String, Value>, chunks: &[SealedChunk]) -> bool {
    let expected_count = chunks.last().map(|c| c.index).unwrap_or(0);
    let expected_sha = chunks.last().map(|c| c.manifest.sha256.as_str());
    let actual_sha = match final_obj.get("final_chunk_sha256") {
        Some(Value::String(s)) => Some(s.as_str()),
        Some(Value::Null) => None,
        _ => return false,
    };
    final_obj.get("capture_format").and_then(Value::as_str) == Some(MANAGED_CAPTURE_FORMAT)
        && final_obj.get("partial").and_then(Value::as_bool) == Some(false)
        && final_obj.get("closed_chunk_count").and_then(Value::as_u64) == Some(expected_count)
        && actual_sha == expected_sha
}

/// Check whether `session_dir/FINAL.json` exists and is a valid complete managed final seal.
pub fn managed_final_valid_on_disk(session_dir: &Path, chunks: &[SealedChunk]) -> bool {
    let final_path = session_dir.join("FINAL.json");
    if !final_path.is_file() {
        return false;
    }
    read_json_object(&final_path)
        .map(|obj| managed_final_valid(&obj, chunks))
        .unwrap_or(false)
}

/// Discover published chunk pairs and incomplete artifacts in a session directory,
/// mirroring `pmkt.streaming.raw_reader.list_session_chunks` including managed `FINAL.json` checks.
pub fn list_session_chunks(session_dir: &Path) -> Result<SessionInventory> {
    let mut files: BTreeMap<String, PathBuf> = BTreeMap::new();
    for entry in fs::read_dir(session_dir)
        .with_context(|| format!("list session {}", session_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.is_file()
            && let Some(name) = entry.file_name().to_str()
        {
            files.insert(name.to_owned(), path);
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

    // Mirror raw_reader.py managed-session PROVENANCE.json / FINAL.json completeness check.
    let managed_session = files
        .get("PROVENANCE.json")
        .and_then(|p| read_json_object(p).ok())
        .and_then(|o| {
            o.get("capture_format")
                .and_then(Value::as_str)
                .map(|s| s == MANAGED_CAPTURE_FORMAT)
        })
        .unwrap_or(false);

    if let Some(final_path) = files.get("FINAL.json") {
        let parsed = read_json_object(final_path).ok();
        let is_managed_final = managed_session
            || parsed
                .as_ref()
                .and_then(|o| o.get("capture_format").and_then(Value::as_str))
                == Some(MANAGED_CAPTURE_FORMAT);
        if is_managed_final {
            let valid = parsed
                .as_ref()
                .map(|o| managed_final_valid(o, &chunks))
                .unwrap_or(false);
            if !valid {
                incomplete.push(final_path.clone());
            }
        }
    } else if managed_session {
        incomplete.push(session_dir.join("FINAL.json"));
    }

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

fn parse_frame_line(line: &str, path: &Path) -> Result<RawFrame> {
    let obj = parse_unique_json_object(line, path)?;
    let schema = req_str(&obj, "schema", path)?;
    let venue_str = req_str(&obj, "venue", path)?;
    let recording_id = req_str(&obj, "recording_id", path)?.to_owned();
    let conn_gen_u64 = req_u64(&obj, "connection_generation", path)?;
    let connection_generation = u32::try_from(conn_gen_u64).map_err(|_| {
        anyhow::anyhow!(
            "{}: connection_generation outside u32 range",
            path.display()
        )
    })?;
    let local_frame_seq = req_i64(&obj, "local_frame_seq", path)?;
    let received_utc = req_str(&obj, "received_utc", path)?;
    let received_monotonic_ns = req_u64(&obj, "received_monotonic_ns", path)?;
    let frame_type = req_str(&obj, "frame_type", path)?.to_owned();
    let direction = req_str(&obj, "direction", path)?.to_owned();
    let payload_raw = req_str(&obj, "payload_raw", path)?.to_owned();

    let venue = Venue::from_str_strict(venue_str)?;
    let expected_schema = format!("{}.public_raw_frame.v1", venue.as_str());
    if schema != expected_schema {
        bail!(
            "{}: unexpected frame schema {:?} (expected {:?})",
            path.display(),
            schema,
            expected_schema
        );
    }
    if recording_id.is_empty() {
        bail!("{}: empty recording_id in frame envelope", path.display());
    }

    // Mirror raw_reader.py:266-274 managed-frame validation.
    let (is_managed, shard_id, recv_utc_ns) =
        if obj.contains_key("recv_ts_ns") || obj.contains_key("shard_id") {
            let shard_id = match obj.get("shard_id") {
                None | Some(Value::Null) => {
                    if direction != "local" || frame_type != "queue_gap" {
                        bail!("{}: missing shard_id on managed frame", path.display());
                    }
                    None
                }
                Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                _ => bail!("{}: invalid shard_id on managed frame", path.display()),
            };
            let recv_ts_ns = req_i64(&obj, "recv_ts_ns", path)?;
            (true, shard_id, recv_ts_ns)
        } else {
            let ns = parse_iso_utc_ns(received_utc).map_err(|_| {
                anyhow::anyhow!(
                    "{}: invalid received_utc {:?}",
                    path.display(),
                    received_utc
                )
            })?;
            (false, None, ns)
        };

    Ok(RawFrame {
        venue,
        recording_id,
        is_managed,
        shard_id,
        connection_generation,
        local_frame_seq,
        recv_utc_ns,
        recv_mono_ns: received_monotonic_ns,
        frame_type,
        direction,
        payload_raw,
    })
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
        let frame = parse_frame_line(&line, path)?;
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
            let missing_chunks = i64::try_from(last_missing - first_missing + 1).map_err(|_| {
                anyhow::anyhow!("{}: chunk gap span overflow", chunk.path.display())
            })?;
            let prev_end = prev_last_seq.unwrap_or(0);
            let min_first_seq = prev_end
                .checked_add(missing_chunks)
                .and_then(|s| s.checked_add(1))
                .ok_or_else(|| {
                    anyhow::anyhow!("{}: sequence arithmetic overflow", chunk.path.display())
                })?;
            if verify {
                if m.previous_chunk_sha256.is_none() {
                    bail!(
                        "{}: missing predecessor hash after chunk gap",
                        chunk.path.display()
                    );
                }
                if m.first_frame_seq < min_first_seq {
                    bail!(
                        "{}: sequence did not advance enough across missing chunks",
                        chunk.path.display()
                    );
                }
            }
            let missing_frame_count = m
                .first_frame_seq
                .checked_sub(prev_end)
                .and_then(|d| d.checked_sub(1))
                .ok_or_else(|| {
                    anyhow::anyhow!("{}: missing_frame_count overflow", chunk.path.display())
                })?;
            on_item(StreamItem::Gap(ChunkGap {
                first_missing,
                last_missing,
                next_chunk: m.filename.clone(),
                previous_last_frame_seq: prev_last_seq,
                next_first_frame_seq: m.first_frame_seq,
                missing_frame_count,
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
                if let Some(prev_end) = prev_last_seq {
                    let expected_next = prev_end.checked_add(1).ok_or_else(|| {
                        anyhow::anyhow!("{}: sequence overflow", chunk.path.display())
                    })?;
                    if m.first_frame_seq != expected_next {
                        bail!(
                            "{}: non-contiguous first_frame_seq {} after {}",
                            chunk.path.display(),
                            m.first_frame_seq,
                            prev_end
                        );
                    }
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
            let frame = parse_frame_line(&line, &chunk.path)?;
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
            expected_seq = expected_seq.checked_add(1).ok_or_else(|| {
                anyhow::anyhow!("{}: local_frame_seq overflow", chunk.path.display())
            })?;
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
