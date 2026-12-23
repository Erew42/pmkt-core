//! The receiving thread: follows commands, keeps the connections and reports.
use crate::connection::Connection;
use crate::queue::Queue;
use crate::venue::Venue;
use anyhow::{Context as _, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{atomic::Ordering::Relaxed, mpsc::SyncSender};
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{interval, timeout};

const LOADING_AT_ONCE: usize = 4;

/// First line on stdin.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub venue: Venue,
    pub url: String,
    /// Directory to create for this recording.
    pub session: PathBuf,
    pub recording_id: String,
    /// Kept in PROVENANCE.json as given, such as the market selection.
    #[serde(default)]
    pub settings: Value,
    #[serde(default)]
    pub tuning: Tuning,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tuning {
    /// Reading in small batches costs far less than waking for every message.
    /// Receive times can be late by this much.
    pub read_pause_ms: u64,
    pub queue_mb: usize,
    pub min_free_mb: u64,
    pub chunk_ms: u64,
    pub status_ms: u64,
    pub stop_ms: u64,
    /// Default: 25 s for Polymarket, 60 s for Kalshi.
    pub silence_ms: Option<u64>,
    /// Loading ends when no missing book arrived for this long. Closed markets never
    /// get one, and only a few connections load at a time, so it delays the others.
    /// Between the books of 41 Polymarket connections it was at most 0.3 s.
    pub book_wait_ms: u64,
    /// Polymarket tokens per subscription message.
    pub part_size: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            read_pause_ms: 10,
            queue_mb: 512,
            min_free_mb: 2048,
            chunk_ms: 60_000,
            status_ms: 5_000,
            stop_ms: 30_000,
            silence_ms: None,
            book_wait_ms: 1_000,
            part_size: 500,
        }
    }
}

impl Tuning {
    pub fn silence(&self, venue: Venue) -> Duration {
        Duration::from_millis(self.silence_ms.unwrap_or(match venue {
            Venue::Kalshi => 60_000,
            Venue::Polymarket => 25_000,
        }))
    }
    pub fn book_wait(&self) -> Duration {
        Duration::from_millis(self.book_wait_ms)
    }
}

impl Config {
    pub fn check(&self) -> Result<()> {
        if !self.venue.allows(&self.url) {
            bail!("{} is not an address of {}", self.url, self.venue.as_str());
        }
        if self.tuning.part_size == 0 || self.tuning.status_ms == 0 {
            bail!("part_size and status_ms must be positive");
        }
        Ok(())
    }
}

/// Every further line on stdin. Closing stdin stops the recording.
#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    /// Add markets to a connection. An unknown number opens a new one.
    Markets {
        connection: u32,
        markets: Vec<String>,
        #[serde(default)]
        announcements: bool,
    },
    /// Answers a login event with headers for one handshake.
    Login {
        connection: u32,
        headers: HashMap<String, String>,
    },
    Stop {
        reason: String,
    },
}

/// Lines for the controlling process. A stuck reader must not hold up the
/// recording, so lines that do not fit are counted instead.
pub struct Events {
    lines: SyncSender<String>,
    lost: Cell<u64>,
}

impl Events {
    pub fn new(lines: SyncSender<String>) -> Self {
        let lost = Cell::new(0);
        Self { lines, lost }
    }
    pub fn send(&self, event: Value) {
        if self.lines.try_send(event.to_string()).is_err() {
            self.lost.set(self.lost.get() + 1);
        }
    }
    pub fn announce(&self, connection: u32, message: &str) {
        self.send(json!({"event": "announcement", "connection": connection, "message": message}));
    }
}

pub struct Context {
    pub config: Config,
    pub queue: Queue,
    pub events: Events,
    pub loading: Semaphore,
    logins: RefCell<HashMap<u32, oneshot::Sender<HashMap<String, String>>>>,
    late_ms: RefCell<Vec<i64>>,
}

impl Context {
    pub fn new(config: Config, queue: Queue, events: Events) -> Rc<Self> {
        Rc::new(Self {
            config,
            queue,
            events,
            loading: Semaphore::new(LOADING_AT_ONCE),
            logins: RefCell::default(),
            late_ms: RefCell::default(),
        })
    }

    pub async fn login(
        &self,
        connection: u32,
        patience: Duration,
    ) -> Result<HashMap<String, String>> {
        let (answer, headers) = oneshot::channel();
        self.logins.borrow_mut().insert(connection, answer);
        self.events
            .send(json!({"event": "login", "connection": connection}));
        (timeout(patience, headers).await)
            .context("no login received")?
            .context("login replaced")
    }

    pub fn late(&self, received_ns: u64, sent_ms: i64) {
        let received_ms = (received_ns / 1_000_000) as i64;
        self.late_ms.borrow_mut().push(received_ms - sent_ms);
    }

    fn report(&self, connections: &BTreeMap<u32, Rc<Connection>>) {
        for connection in connections.values() {
            if let Some(markets) = connection.new_missing() {
                self.events.send(json!({
                    "event": "missing_books", "connection": connection.id, "markets": markets,
                }));
            }
        }
        let mut late = self.late_ms.take();
        late.sort_unstable();
        let at = |share: f64| late.get(((late.len() as f64 - 1.0) * share) as usize);
        let progress = &self.queue.progress;
        let status: Vec<_> = connections.values().map(|c| c.status()).collect();
        self.events.send(json!({
            "event": "status",
            "received": progress.received.load(Relaxed),
            "saved": progress.saved.load(Relaxed),
            "waiting_bytes": progress.waiting_bytes(),
            "free_bytes": progress.free_bytes.load(Relaxed),
            "late_ms": {"samples": late.len(), "p50": at(0.5), "p99": at(0.99), "max": late.last()},
            "events_lost": self.events.lost.get(),
            "connections": status,
        }));
    }
}

/// Records until told to stop, then waits for the writer. Returns its summary,
/// or an incomplete one if it does not finish in time.
pub async fn record(
    context: &Rc<Context>,
    mut commands: mpsc::UnboundedReceiver<Result<Command>>,
    mut halted: oneshot::Receiver<()>,
    done: oneshot::Receiver<Value>,
) -> Result<Value> {
    let mut connections = BTreeMap::new();
    let mut tasks = JoinSet::new();
    let mut hand_over = interval(Duration::from_secs(1));
    let mut report = interval(Duration::from_millis(context.config.tuning.status_ms));
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let reason = loop {
        tokio::select! {
            command = commands.recv() => match command {
                Some(Ok(Command::Markets { connection: id, markets, announcements })) => {
                    let connection = connections.entry(id).or_insert_with(|| {
                        let new = Rc::new(Connection::new(id, announcements));
                        tasks.spawn_local(new.clone().run(context.clone()));
                        new
                    });
                    connection.add(markets);
                }
                Some(Ok(Command::Login { connection, headers })) => {
                    if let Some(answer) = context.logins.borrow_mut().remove(&connection) {
                        let _ = answer.send(headers);
                    }
                }
                Some(Ok(Command::Stop { reason })) => break reason,
                Some(Err(error)) => {
                    eprintln!("{error:#}");
                    break "unreadable_command".into();
                }
                None => break "control_closed".into(),
            },
            _ = &mut halted => break "writer_stopped".into(),
            // Connections never return, so this is a panic. Its message is on stderr.
            Some(_) = tasks.join_next() => break "internal_error".into(),
            _ = terminate.recv() => break "signal".into(),
            _ = interrupt.recv() => break "signal".into(),
            _ = hand_over.tick() => context.queue.hand_over(),
            _ = report.tick() => context.report(&connections),
        }
    };
    let progress = &context.queue.progress;
    let _ = progress.reason.set(reason);
    tasks.shutdown().await;
    context.queue.close();
    context.report(&connections);
    let stop = Duration::from_millis(context.config.tuning.stop_ms);
    let (received, saved) = match timeout(stop, done).await {
        Ok(Ok(summary)) => return Ok(summary),
        _ => (
            progress.received.load(Relaxed),
            progress.saved.load(Relaxed),
        ),
    };
    Ok(json!({
        "recording_id": context.config.recording_id,
        "venue": context.config.venue,
        "partial": true,
        "reason": progress.reason.get(),
        "saved_observations": saved,
        "dropped_frames_total": received - saved,
        "errors": 1,
        "last_error": "the disk did not finish writing in time",
    }))
}
