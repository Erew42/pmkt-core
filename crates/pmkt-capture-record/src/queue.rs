//! Hands received messages to the writer thread in order. Nothing is dropped:
//! once the writer is too far behind, connections wait before reading more.
use rustix::time::{ClockId, clock_gettime};
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use tokio::sync::{Notify, mpsc};

const BATCH: usize = 256 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Text,
    Binary,
    AppPing,
    AppPong,
    WsPing,
    WsPong,
    WsClose,
    Subscription,
    SeqGap,
    Disconnected,
}

impl Kind {
    /// `frame_type` and `direction` of the raw capture contract.
    pub fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Text => ("text", "received"),
            Self::Binary => ("binary_base64", "received"),
            Self::AppPing => ("app_ping", "sent"),
            Self::AppPong => ("app_pong", "received"),
            Self::WsPing => ("ws_ping", "received_control_base64"),
            Self::WsPong => ("ws_pong", "received_control_base64"),
            Self::WsClose => ("ws_close", "received_control_base64"),
            Self::Subscription => ("subscription", "sent"),
            Self::SeqGap => ("seq_gap", "local"),
            Self::Disconnected => ("disconnected", "local"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Record {
    pub connection: u32,
    pub generation: u32,
    pub kind: Kind,
    pub wall_ns: u64,
    pub monotonic_ns: u64,
    end: usize,
}

#[derive(Default)]
pub struct Batch {
    records: Vec<Record>,
    payloads: Vec<u8>,
}

impl Batch {
    pub fn iter(&self) -> impl Iterator<Item = (&Record, &[u8])> {
        let mut start = 0;
        self.records.iter().map(move |record| {
            let payload = &self.payloads[start..record.end];
            start = record.end;
            (record, payload)
        })
    }
    pub fn size(&self) -> usize {
        self.payloads.len() + self.records.len() * size_of::<Record>()
    }
}

/// Progress shared by the two threads.
#[derive(Default)]
pub struct Progress {
    pub received: AtomicU64,
    /// Messages in sealed files.
    pub saved: AtomicU64,
    pub free_bytes: AtomicU64,
    /// Why the recording ends. The first reason stays.
    pub reason: OnceLock<String>,
    waiting: AtomicUsize,
    room: Notify,
}

impl Progress {
    pub fn waiting_bytes(&self) -> usize {
        self.waiting.load(Relaxed)
    }
    /// Called by the writer once it no longer needs a batch.
    pub fn release(&self, bytes: usize) {
        self.waiting.fetch_sub(bytes, Relaxed);
        self.room.notify_waiters();
    }
}

pub struct Queue {
    batch: RefCell<Batch>,
    writer: RefCell<Option<mpsc::UnboundedSender<Batch>>>,
    limit: usize,
    pub progress: Arc<Progress>,
}

impl Queue {
    pub fn new(limit: usize, progress: Arc<Progress>) -> (Self, mpsc::UnboundedReceiver<Batch>) {
        let (writer, batches) = mpsc::unbounded_channel();
        let queue = Self {
            batch: RefCell::default(),
            writer: RefCell::new(Some(writer)),
            limit,
            progress,
        };
        (queue, batches)
    }

    /// Stamp and keep one message. Returns its receive time.
    pub fn put(&self, connection: u32, generation: u32, kind: Kind, payload: &[u8]) -> u64 {
        let wall_ns = clock(ClockId::Realtime);
        let mut batch = self.batch.borrow_mut();
        batch.payloads.extend_from_slice(payload);
        let end = batch.payloads.len();
        batch.records.push(Record {
            connection,
            generation,
            kind,
            wall_ns,
            monotonic_ns: clock(ClockId::Monotonic),
            end,
        });
        self.progress.received.fetch_add(1, Relaxed);
        if batch.size() >= BATCH {
            drop(batch);
            self.hand_over();
        }
        wall_ns
    }

    /// Also called every second, so quiet markets reach the disk and files rotate.
    pub fn hand_over(&self) {
        let next = Batch {
            records: Vec::with_capacity(1024),
            payloads: Vec::with_capacity(BATCH),
        };
        let batch = self.batch.replace(next);
        if let Some(writer) = &*self.writer.borrow() {
            self.progress.waiting.fetch_add(batch.size(), Relaxed);
            // The writer outlives this queue unless it panicked. Then the
            // recorder ends and reports the difference between received and saved.
            let _ = writer.send(batch);
        }
    }

    pub fn close(&self) {
        self.hand_over();
        self.writer.take();
    }

    pub fn is_full(&self) -> bool {
        self.progress.waiting_bytes() >= self.limit
    }

    pub async fn room(&self) {
        loop {
            // Registered before the check, so a release in between is not missed.
            let released = self.progress.room.notified();
            if !self.is_full() {
                return;
            }
            released.await;
        }
    }
}

pub fn clock(id: ClockId) -> u64 {
    let now = clock_gettime(id);
    now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64
}
