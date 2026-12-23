//! One connection and its markets: waiting, connecting, loading, live.
use crate::queue::Kind;
use crate::recorder::Context;
use crate::venue::{Gap, Link, Venue};
use anyhow::{Context as _, Result, bail};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::Serialize;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio::time::{MissedTickBehavior, sleep, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async_tls_with_config};

/// Limit for a login, a handshake and a send.
const PATIENCE: Duration = Duration::from_secs(15);
const PING: Duration = Duration::from_secs(10);
/// Pause between parts of a subscription, and between checks for new markets.
const STEP: Duration = Duration::from_millis(250);
const LONGEST_WAIT: u64 = 30;
/// A connection that lasted this long starts over with the shortest wait.
const STABLE: Duration = Duration::from_secs(60);
const LARGEST_MESSAGE: usize = 16 << 20;
/// Taken from the system at once. The TLS library alone asks for 4 KB each time.
const SYSTEM_READ: usize = 64 << 10;
/// The WebSocket library clears this much memory before every read, and most
/// reads return one small message.
const MESSAGE_READ: usize = 4 << 10;
/// Lateness is measured on one message in this many.
const LAG_SAMPLE: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Waiting,
    Connecting,
    Loading,
    Live,
}

pub struct Connection {
    pub id: u32,
    announcements: bool,
    /// Only grows. Each socket subscribes to all of it.
    markets: RefCell<Vec<String>>,
    /// Markets without an opening book on the current socket.
    missing: RefCell<HashSet<String>>,
    missing_changed: Cell<bool>,
    state: Cell<State>,
    generation: Cell<u32>,
    messages: Cell<u64>,
    gaps: Cell<u32>,
    last_error: RefCell<Option<String>>,
}

#[derive(Serialize)]
pub struct Status {
    connection: u32,
    state: State,
    generation: u32,
    markets: usize,
    missing_books: usize,
    messages: u64,
    gaps: u32,
    last_error: Option<String>,
}

impl Connection {
    pub fn new(id: u32, announcements: bool) -> Self {
        Self {
            id,
            announcements,
            markets: RefCell::default(),
            missing: RefCell::default(),
            missing_changed: Cell::new(false),
            state: Cell::new(State::Waiting),
            generation: Cell::new(0),
            messages: Cell::new(0),
            gaps: Cell::new(0),
            last_error: RefCell::default(),
        }
    }

    pub fn add(&self, markets: Vec<String>) {
        self.missing.borrow_mut().extend(markets.iter().cloned());
        self.missing_changed.set(true);
        self.markets.borrow_mut().extend(markets);
    }

    pub fn status(&self) -> Status {
        Status {
            connection: self.id,
            state: self.state.get(),
            generation: self.generation.get(),
            markets: self.markets.borrow().len(),
            missing_books: self.missing.borrow().len(),
            messages: self.messages.get(),
            gaps: self.gaps.get(),
            last_error: self.last_error.borrow().clone(),
        }
    }

    /// Markets without an opening book, if that changed since the last call.
    pub fn new_missing(&self) -> Option<Vec<String>> {
        if self.state.get() != State::Live || !self.missing_changed.replace(false) {
            return None;
        }
        let mut missing: Vec<_> = self.missing.borrow().iter().cloned().collect();
        missing.sort();
        Some(missing)
    }

    /// Runs until the recorder drops it. Any doubt about a socket ends that
    /// socket, and the next one starts from fresh books.
    pub async fn run(self: Rc<Self>, context: Rc<Context>) {
        let mut wait = 0;
        loop {
            self.state.set(State::Waiting);
            sleep(Duration::from_secs(wait)).await;
            self.generation.set(self.generation.get() + 1);
            let started = Instant::now();
            let Err(error) = self.session(&context).await;
            if let Some(gap) = error.downcast_ref::<Gap>() {
                self.gaps.set(self.gaps.get() + 1);
                let gap = serde_json::to_vec(gap).unwrap_or_default();
                self.put(&context, Kind::SeqGap, &gap);
            }
            let reason = format!("{error:#}");
            self.put(&context, Kind::Disconnected, reason.as_bytes());
            eprintln!("connection {}: {reason}", self.id);
            self.last_error.replace(Some(reason));
            wait = if started.elapsed() >= STABLE {
                1
            } else {
                (wait * 2).clamp(1, LONGEST_WAIT)
            };
        }
    }

    fn put(&self, context: &Context, kind: Kind, payload: &[u8]) -> u64 {
        (context.queue).put(self.id, self.generation.get(), kind, payload)
    }

    async fn session(&self, context: &Context) -> Result<Infallible> {
        // Opening books are the heaviest phase, so only a few load at a time.
        let mut loading = Some(context.loading.acquire().await?);
        self.state.set(State::Connecting);
        let request = self.request(context).await?;
        let mut socket = (timeout(PATIENCE, connect(request)).await)
            .context("connecting took too long")?
            .context("cannot connect")?;

        self.state.set(State::Loading);
        let venue = context.config.venue;
        let tuning = &context.config.tuning;
        let silence = tuning.silence(venue);
        let mut link = Link::new(venue, self.announcements);
        (self.missing).replace(self.markets.borrow().iter().cloned().collect());
        let (mut last_message, mut last_book) = (Instant::now(), Instant::now());
        let mut last_ping = Instant::now();
        let mut step = tokio::time::interval(STEP);
        step.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                first = socket.next() => {
                    let mut next = Some(first);
                    while let Some(message) = next {
                        let message = message.context("closed without a reason")?;
                        if self.receive(context, &mut link, message.context("connection lost")?)? {
                            last_book = Instant::now();
                        }
                        next = if context.queue.is_full() {
                            None
                        } else {
                            socket.next().now_or_never()
                        };
                    }
                    context.queue.room().await;
                    last_message = Instant::now();
                }
                _ = step.tick() => {
                    if last_message.elapsed() > silence {
                        bail!("silent for {} s", silence.as_secs());
                    }
                    if venue == Venue::Polymarket && last_ping.elapsed() >= PING {
                        last_ping = Instant::now();
                        self.put(context, Kind::AppPing, b"PING");
                        send(&mut socket, "PING".into()).await?;
                    }
                    let due = link.subscribe(&self.markets.borrow(), tuning.part_size);
                    for message in due {
                        self.put(context, Kind::Subscription, message.as_bytes());
                        send(&mut socket, message).await?;
                        last_book = Instant::now();
                    }
                    if loading.is_some()
                        && link.sent() == self.markets.borrow().len()
                        && (self.missing.borrow().is_empty()
                            || last_book.elapsed() >= tuning.book_wait())
                    {
                        loading = None;
                        self.missing_changed.set(true);
                        self.state.set(State::Live);
                    }
                }
            }
        }
    }

    /// Record one message. Returns whether it completed a missing book.
    fn receive(&self, context: &Context, link: &mut Link, message: Message) -> Result<bool> {
        let text = match message {
            Message::Text(text) => text,
            Message::Binary(data) => {
                self.put(context, Kind::Binary, &data);
                return Ok(false);
            }
            Message::Ping(data) => {
                self.put(context, Kind::WsPing, &data);
                return Ok(false);
            }
            Message::Pong(data) => {
                self.put(context, Kind::WsPong, &data);
                return Ok(false);
            }
            Message::Close(frame) => {
                let Some(frame) = frame else {
                    self.put(context, Kind::WsClose, &[]);
                    bail!("closed by the venue without a code");
                };
                let (code, reason) = (u16::from(frame.code), frame.reason);
                let payload = [&code.to_be_bytes()[..], reason.as_bytes()].concat();
                self.put(context, Kind::WsClose, &payload);
                bail!("closed by the venue: {code} {reason}");
            }
            Message::Frame(_) => return Ok(false),
        };
        if context.config.venue == Venue::Polymarket && text == "PONG" {
            self.put(context, Kind::AppPong, text.as_bytes());
            return Ok(false);
        }
        let received_ns = self.put(context, Kind::Text, text.as_bytes());
        self.messages.set(self.messages.get() + 1);
        let sample =
            self.state.get() == State::Live && self.messages.get().is_multiple_of(LAG_SAMPLE);
        let mut missing = self.missing.borrow_mut();
        let seen = link.read(&text, !missing.is_empty(), sample)?;
        if seen.announcement {
            context.events.announce(self.id, &text);
        }
        if let (true, Some(sent_ms)) = (sample, seen.sent_ms) {
            context.late(received_ns, sent_ms);
        }
        let before = missing.len();
        for book in &seen.books {
            missing.remove(book);
        }
        let found = missing.len() < before;
        self.missing_changed
            .set(self.missing_changed.get() || found);
        Ok(found)
    }

    async fn request(&self, context: &Context) -> Result<Request> {
        let mut request = context.config.url.as_str().into_client_request()?;
        if context.config.venue == Venue::Kalshi {
            let headers = context.login(self.id, PATIENCE).await?;
            add_login(&mut request, headers).context("unusable login")?;
        }
        Ok(request)
    }
}

async fn connect(
    request: Request,
) -> Result<WebSocketStream<MaybeTlsStream<BufReader<TcpStream>>>> {
    let host = request.uri().host().context("the address has no host")?;
    let port = request.uri().port_u16().unwrap_or(443);
    let stream = TcpStream::connect((host, port)).await?;
    stream.set_nodelay(true)?;
    let stream = BufReader::with_capacity(SYSTEM_READ, stream);
    let config = WebSocketConfig::default()
        .read_buffer_size(MESSAGE_READ)
        .max_message_size(Some(LARGEST_MESSAGE))
        .max_frame_size(Some(LARGEST_MESSAGE));
    let (socket, _) = client_async_tls_with_config(request, stream, Some(config), None).await?;
    Ok(socket)
}

fn add_login(request: &mut Request, headers: HashMap<String, String>) -> Result<()> {
    for (name, value) in headers {
        let mut value = HeaderValue::from_str(&value)?;
        value.set_sensitive(true);
        request
            .headers_mut()
            .insert(name.parse::<HeaderName>()?, value);
    }
    Ok(())
}

async fn send<S>(socket: &mut S, text: String) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    (timeout(PATIENCE, socket.send(Message::text(text))).await)
        .context("sending took too long")?
        .context("cannot send")
}
