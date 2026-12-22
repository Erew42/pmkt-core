//! The writer thread: compact chunks, their manifests and the session files
//! described in docs/raw_capture_contract.md.
use crate::queue::{Batch, Kind, Progress, clock};
use crate::venue::Venue;
use anyhow::{Context, Result};
use md5::Md5;
use pmkt_capture_pack::{ChunkWriter, Frame, Receipt, utc};
use rustix::time::ClockId;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const FORMAT: &str = "managed_book.v1";
const ENCODING: &str = "pmktpack.v2";
const MARKER: &str = "CAPTURE_OPEN.part";

pub struct Plan {
    pub session: PathBuf,
    pub venue: Venue,
    pub recording_id: String,
    pub settings: Value,
    pub chunk: Duration,
    pub min_free_bytes: u64,
}

struct Hashed {
    file: File,
    sha256: Sha256,
    md5: Md5,
    size: u64,
}

impl Write for Hashed {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.file.write(data)?;
        self.sha256.update(&data[..written]);
        self.md5.update(&data[..written]);
        self.size += written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct Chunk {
    pack: ChunkWriter<Hashed>,
    opened: Instant,
    first_seq: u64,
    start_ns: u64,
    end_ns: u64,
    generations: BTreeSet<u32>,
}

struct Session {
    plan: Plan,
    progress: Arc<Progress>,
    /// The directory is this recording's own.
    created: bool,
    /// Number of the last message written. The first one is 1.
    seq: u64,
    sealed: u32,
    previous_sha256: Option<String>,
    chunk: Option<Chunk>,
    shards: HashMap<u32, String>,
    checked: Instant,
}

/// Writes until the queue closes. Tells the recorder through `halted` when it
/// has to stop earlier, and returns the content of FINAL.json through `done`.
pub fn run(
    plan: Plan,
    mut batches: mpsc::UnboundedReceiver<Batch>,
    progress: Arc<Progress>,
    halted: oneshot::Sender<()>,
    done: oneshot::Sender<Value>,
) {
    let mut session = Session {
        plan,
        progress,
        created: false,
        seq: 0,
        sealed: 0,
        previous_sha256: None,
        chunk: None,
        shards: HashMap::new(),
        checked: Instant::now(),
    };
    let mut error = session
        .record(&mut batches)
        .err()
        .map(|error| format!("{error:#}"));
    if error.is_some() {
        let _ = session.progress.reason.set("storage_error".into());
    }
    let _ = halted.send(());
    // What still arrives is not saved. Its number is only known at the end.
    while let Some(batch) = batches.blocking_recv() {
        session.progress.release(batch.size());
    }
    let mut summary = session.state(error.as_deref(), false);
    if session.created
        && let Err(failure) = session.finish(&summary)
    {
        error.get_or_insert(format!("{failure:#}"));
        summary = session.state(error.as_deref(), false);
    }
    let _ = done.send(summary);
}

impl Session {
    fn record(&mut self, batches: &mut mpsc::UnboundedReceiver<Batch>) -> Result<()> {
        self.open().context("cannot create the session")?;
        while let Some(batch) = batches.blocking_recv() {
            let written = self.write(&batch);
            self.progress.release(batch.size());
            written.context("cannot write")?;
            if (self.chunk.as_ref()).is_some_and(|c| c.opened.elapsed() >= self.plan.chunk) {
                self.seal("rotation").context("cannot seal")?;
            }
            if self.checked.elapsed() >= Duration::from_secs(1) && !self.enough_space()? {
                break;
            }
        }
        let reason = self.progress.reason.get().cloned();
        self.seal(reason.as_deref().unwrap_or("closed"))
            .context("cannot seal")
    }

    fn open(&mut self) -> Result<()> {
        if let Some(parent) = self.plan.session.parent() {
            fs::create_dir_all(parent)?;
        }
        // One directory per recording, never a second writer in it.
        fs::create_dir(&self.plan.session)?;
        self.created = true;
        self.publish(MARKER, &self.state(None, true))?;
        let provenance = json!({
            "capture_format": FORMAT,
            "encoding": ENCODING,
            "gzip_level": null,
            "recorder": concat!(env!("CARGO_PKG_NAME"), " ", env!("CARGO_PKG_VERSION")),
            "recording_id": self.plan.recording_id,
            "settings": self.plan.settings,
            "started_utc": utc(clock(ClockId::Realtime)),
            "venue": self.plan.venue,
        });
        self.publish("PROVENANCE.json", &provenance)?;
        self.enough_space()?;
        Ok(())
    }

    fn enough_space(&mut self) -> Result<bool> {
        self.checked = Instant::now();
        let disk = rustix::fs::statvfs(&self.plan.session)?;
        let free = disk.f_bavail * disk.f_frsize;
        self.progress.free_bytes.store(free, Relaxed);
        let enough = free >= self.plan.min_free_bytes;
        if !enough {
            let _ = self.progress.reason.set("low_disk_space".into());
        }
        Ok(enough)
    }

    fn write(&mut self, batch: &Batch) -> Result<()> {
        for (record, payload) in batch.iter() {
            let encoded;
            let payload = match record.kind {
                Kind::Binary | Kind::WsPing | Kind::WsPong | Kind::WsClose => {
                    encoded = data_encoding::BASE64.encode(payload);
                    &encoded
                }
                _ => str::from_utf8(payload)?,
            };
            let seq = self.seq + 1;
            let chunk = match &mut self.chunk {
                Some(chunk) => chunk,
                empty => empty.insert(Chunk {
                    pack: create(&part(&self.plan.session, self.sealed + 1))?,
                    opened: Instant::now(),
                    first_seq: seq,
                    start_ns: record.wall_ns,
                    end_ns: 0,
                    generations: BTreeSet::new(),
                }),
            };
            let shard = (self.shards.entry(record.connection))
                .or_insert_with(|| record.connection.to_string());
            let (frame_type, direction) = record.kind.labels();
            chunk.pack.push(Frame {
                venue: self.plan.venue.as_str(),
                recording_id: &self.plan.recording_id,
                connection_generation: record.generation.into(),
                local_frame_seq: seq,
                receipt: Receipt::Managed {
                    shard_id: Some(shard),
                    recv_ts_ns: record.wall_ns,
                },
                received_monotonic_ns: record.monotonic_ns,
                frame_type,
                direction,
                payload_raw: payload,
            })?;
            chunk.end_ns = record.wall_ns;
            chunk.generations.insert(record.generation);
            self.seq = seq;
        }
        Ok(())
    }

    /// Finish the file, then rename it, then publish its manifest. Readers
    /// treat a file without a manifest as incomplete.
    fn seal(&mut self, reason: &str) -> Result<()> {
        let Some(chunk) = self.chunk.take() else {
            return Ok(());
        };
        let out = chunk.pack.finish()?;
        out.file.sync_all()?;
        let part = part(&self.plan.session, self.sealed + 1);
        let path = part.with_extension("");
        fs::rename(&part, &path)?;
        let filename = path.file_name().unwrap_or_default().to_string_lossy();
        let sha256 = hex(&out.sha256.finalize());
        let manifest = json!({
            "schema": format!("{}.public_raw_chunk.v1", self.plan.venue.as_str()),
            "venue": self.plan.venue,
            "instance": env!("CARGO_PKG_NAME"),
            "recording_id": self.plan.recording_id,
            "filename": filename,
            "encoding": ENCODING,
            "sha256": sha256,
            "md5": hex(&out.md5.finalize()),
            "size_bytes": out.size,
            "frame_count": self.seq - chunk.first_seq + 1,
            "first_frame_seq": chunk.first_seq,
            "last_frame_seq": self.seq,
            "connection_generations": chunk.generations,
            "start_utc": utc(chunk.start_ns),
            "end_utc": utc(chunk.end_ns),
            "previous_chunk_sha256": self.previous_sha256,
            "requires_prior_chunks": self.previous_sha256.is_some(),
            "standalone": false,
            "continuity": "local_sequence_only; reconnects_and_network_gaps_possible",
            "dependencies": "prior_chunk_chain_contains_earlier_generation_baselines",
            "seal_reason": reason,
        });
        self.publish(&format!("{filename}.manifest.json"), &manifest)?;
        self.previous_sha256 = Some(sha256);
        self.sealed += 1;
        self.progress.saved.store(self.seq, Relaxed);
        self.publish(MARKER, &self.state(None, true))
    }

    /// FINAL.json first, so a crash in between still shows an open recording.
    fn finish(&self, summary: &Value) -> Result<()> {
        self.publish("FINAL.json", summary)
            .context("cannot write FINAL.json")?;
        fs::remove_file(self.plan.session.join(MARKER)).context("cannot remove the open marker")
    }

    fn state(&self, error: Option<&str>, open: bool) -> Value {
        let received = self.progress.received.load(Relaxed);
        let saved = self.progress.saved.load(Relaxed);
        json!({
            "capture_format": FORMAT,
            "recording_id": self.plan.recording_id,
            "venue": self.plan.venue,
            "partial": open || error.is_some() || received != saved,
            "reason": self.progress.reason.get(),
            "closed_chunk_count": self.sealed,
            "final_chunk_sha256": self.previous_sha256,
            "saved_observations": saved,
            "dropped_frames_total": received - saved,
            "errors": u8::from(error.is_some()),
            "last_error": error,
        })
    }

    fn publish(&self, name: &str, value: &Value) -> Result<()> {
        let path = self.plan.session.join(name);
        let temporary = self.plan.session.join(format!("{name}.tmp"));
        let mut file = File::create(&temporary)?;
        serde_json::to_writer_pretty(&mut file, value)?;
        file.sync_all()?;
        fs::rename(&temporary, &path)?;
        Ok(File::open(&self.plan.session)?.sync_all()?)
    }
}

fn part(session: &Path, number: u32) -> PathBuf {
    session.join(format!("chunk_{number:06}.pmktpack.part"))
}

fn create(path: &Path) -> Result<ChunkWriter<Hashed>> {
    ChunkWriter::new(Hashed {
        file: File::create_new(path)?,
        sha256: Sha256::new(),
        md5: Md5::new(),
        size: 0,
    })
}

fn hex(digest: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(digest)
}
