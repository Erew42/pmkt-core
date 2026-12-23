//! Runs the program against venues on this machine and reads its files back.
use pmkt_capture_pack::ChunkReader;
use pmkt_capture_record::queue::{Progress, Queue};
use pmkt_capture_record::recorder::{Command as Control, Context, Events, record};
use pmkt_capture_record::writer::{self, Plan};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::{Message, WebSocket, accept_hdr};

const LOGIN: &str = "signature-that-must-stay-secret";

/// One accepted connection of a venue. Keeps what it sent.
struct Peer {
    socket: WebSocket<TcpStream>,
    login: Option<String>,
    log: Arc<Mutex<Vec<String>>>,
}

impl Peer {
    fn send(&mut self, message: Value) {
        self.send_text(message.to_string());
    }
    fn send_text(&mut self, text: String) {
        self.log.lock().unwrap().push(text.clone());
        let _ = self.socket.send(Message::text(text));
    }
    /// The next command or subscription.
    fn next(&mut self) -> Option<Value> {
        loop {
            match self.socket.read().ok()? {
                Message::Text(text) if text == "PING" => {}
                Message::Text(text) => return serde_json::from_str(&text).ok(),
                _ => {}
            }
        }
    }
    fn stay(&mut self) {
        while self.next().is_some() {}
    }
}

type Logs = Arc<Mutex<Vec<Arc<Mutex<Vec<String>>>>>>;

/// Serves each connection on its own thread. The number counts connections.
fn venue(serve: impl Fn(usize, &mut Peer) + Send + Sync + 'static) -> (String, Logs) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let logs = Logs::default();
    let (serve, kept) = (Arc::new(serve), logs.clone());
    thread::spawn(move || {
        for (number, stream) in listener.incoming().enumerate() {
            let (serve, log) = (serve.clone(), Arc::default());
            kept.lock().unwrap().push(Arc::clone(&log));
            thread::spawn(move || {
                let mut login = None;
                #[allow(clippy::result_large_err)]
                let read = |request: &Request, response: Response| {
                    let value = request.headers().get("signature");
                    login = value.map(|v| v.to_str().unwrap().to_owned());
                    Ok(response)
                };
                let Ok(socket) = accept_hdr(stream.unwrap(), read) else {
                    return;
                };
                serve(number, &mut Peer { socket, login, log });
            });
        }
    });
    (url, logs)
}

struct Recorder {
    child: Child,
    input: ChildStdin,
    events: mpsc::Receiver<Value>,
    seen: Vec<Value>,
    home: TempDir,
}

struct Outcome {
    summary: Value,
    code: i32,
    /// Events and error output, to look for things that must not be there.
    printed: String,
    session: PathBuf,
    _home: TempDir,
}

impl Recorder {
    fn start(venue: &str, url: &str, tuning: Value) -> Self {
        Self::start_in(TempDir::new().unwrap(), venue, url, tuning)
    }
    fn start_in(home: TempDir, venue: &str, url: &str, tuning: Value) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pmkt-capture-record"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (sender, events) = mpsc::channel();
        let output = BufReader::new(child.stdout.take().unwrap());
        thread::spawn(move || {
            for line in output.lines() {
                let _ = sender.send(serde_json::from_str(&line.unwrap()).unwrap());
            }
        });
        let input = child.stdin.take().unwrap();
        let mut recorder = Self {
            child,
            input,
            events,
            seen: vec![],
            home,
        };
        let mut settings = json!({"status_ms": 50, "min_free_mb": 1, "book_wait_ms": 400});
        for (name, value) in tuning.as_object().unwrap() {
            settings[name] = value.clone();
        }
        recorder.write(json!({
            "venue": venue, "url": url, "session": recorder.session(), "recording_id": "test",
            "settings": {"categories": ["Politics"]}, "tuning": settings,
        }));
        recorder
    }
    fn session(&self) -> PathBuf {
        self.home.path().join("runs/one")
    }
    fn write(&mut self, line: Value) {
        writeln!(self.input, "{line}").unwrap();
    }
    fn markets(&mut self, connection: u32, markets: &[&str], announcements: bool) {
        self.write(
            json!({"command": "markets", "connection": connection, "markets": markets,
                          "announcements": announcements}),
        );
    }
    /// Answers logins until an event fits.
    fn wait(&mut self, what: &str, fits: impl Fn(&Value) -> bool) -> Value {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let Ok(event) = self.events.recv_timeout(left) else {
                panic!(
                    "no {what}. Last events: {:#?}",
                    self.seen.iter().rev().take(3).collect::<Vec<_>>()
                );
            };
            self.seen.push(event.clone());
            if event["event"] == "login" {
                self.write(
                    json!({"command": "login", "connection": event["connection"],
                                  "headers": {"signature": LOGIN}}),
                );
            }
            if fits(&event) {
                return event;
            }
        }
    }
    fn wait_live(&mut self, count: usize) -> Value {
        self.wait("live connections", |event| {
            let all = event["connections"].as_array();
            all.is_some_and(|all| all.len() == count && all.iter().all(|c| c["state"] == "live"))
        })
    }
    fn wait_received(&mut self, messages: u64) {
        self.wait("messages", |event| {
            event["received"].as_u64() >= Some(messages)
        });
    }
    fn stop(mut self) -> Outcome {
        self.write(json!({"command": "stop", "reason": "end_time"}));
        self.finish()
    }
    fn finish(mut self) -> Outcome {
        let mut summary = self.wait("summary", |event| event["event"] == "final");
        summary.as_object_mut().unwrap().remove("event");
        let mut printed = format!("{:?}", self.seen);
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut printed)
            .unwrap();
        let code = self.child.wait().unwrap().code().unwrap();
        Outcome {
            summary,
            code,
            printed,
            session: self.session(),
            _home: self.home,
        }
    }
}

impl Outcome {
    fn complete(&self) -> Vec<Value> {
        assert_eq!(
            (self.code, &self.summary["partial"]),
            (0, &json!(false)),
            "{:#}",
            self.summary
        );
        assert_eq!(self.summary["dropped_frames_total"], 0);
        let frames = read(&self.session);
        assert_eq!(self.summary["saved_observations"], frames.len());
        frames
    }
}

fn load(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Every message of the sealed files, after checking the whole chain.
fn read(session: &Path) -> Vec<Value> {
    let (mut frames, mut previous) = (Vec::<Value>::new(), Value::Null);
    for number in 1.. {
        let path = session.join(format!("chunk_{number:06}.pmktpack"));
        let manifest = session.join(format!("chunk_{number:06}.pmktpack.manifest.json"));
        if !manifest.exists() {
            break;
        }
        let (manifest, bytes) = (load(&manifest), std::fs::read(&path).unwrap());
        let sha256 = data_encoding::HEXLOWER.encode(&Sha256::digest(&bytes));
        assert_eq!(manifest["sha256"], sha256);
        assert_eq!(manifest["size_bytes"], bytes.len());
        assert_eq!(manifest["previous_chunk_sha256"], previous);
        assert_eq!(manifest["first_frame_seq"], frames.len() + 1);
        let before = frames.len();
        for line in BufReader::new(ChunkReader::new(&bytes[..]).unwrap()).lines() {
            frames.push(serde_json::from_str(&line.unwrap()).unwrap());
            assert_eq!(frames.last().unwrap()["local_frame_seq"], frames.len());
        }
        assert_eq!(manifest["frame_count"], frames.len() - before);
        assert_eq!(manifest["last_frame_seq"], frames.len());
        assert_eq!(manifest["start_utc"], frames[before]["received_utc"]);
        assert_eq!(manifest["end_utc"], frames.last().unwrap()["received_utc"]);
        previous = sha256.into();
    }
    frames
}

/// Received texts per connection and generation, in order.
fn texts(frames: &[Value]) -> BTreeMap<(String, u64), Vec<String>> {
    let mut texts = BTreeMap::<_, Vec<String>>::new();
    for frame in frames.iter().filter(|f| f["frame_type"] == "text") {
        let shard = frame["shard_id"].as_str().unwrap().to_owned();
        let key = (shard, frame["connection_generation"].as_u64().unwrap());
        texts
            .entry(key)
            .or_default()
            .push(frame["payload_raw"].as_str().unwrap().into());
    }
    texts
}

fn kinds(frames: &[Value], shard: &str) -> Vec<String> {
    (frames.iter())
        .filter(|f| f["shard_id"] == shard)
        .map(|f| f["frame_type"].as_str().unwrap().into())
        .collect()
}

/// A Kalshi connection that answers commands. `sid` = position of the channel.
struct Kalshi<'a> {
    peer: &'a mut Peer,
    seq: BTreeMap<u64, u64>,
    channels: Vec<String>,
}

impl<'a> Kalshi<'a> {
    fn new(peer: &'a mut Peer) -> Self {
        assert_eq!(peer.login.as_deref(), Some(LOGIN));
        Self {
            peer,
            seq: BTreeMap::new(),
            channels: vec![],
        }
    }
    fn numbered(&mut self, kind: &str, sid: u64, msg: Value) {
        let seq = self.seq.entry(sid).or_default();
        *seq += 1;
        let message = json!({"type": kind, "sid": sid, "seq": seq, "msg": msg});
        self.peer.send(message);
    }
    fn books(&mut self, sid: u64, command: &Value) {
        for ticker in command["params"]["market_tickers"].as_array().unwrap() {
            self.numbered("orderbook_snapshot", sid, json!({"market_ticker": ticker}));
        }
    }
    /// Handles one command and returns its tickers.
    fn command(&mut self) -> Option<Value> {
        let command = self.peer.next()?;
        if command["cmd"] == "subscribe" {
            let channel = command["params"]["channels"][0]
                .as_str()
                .unwrap()
                .to_owned();
            self.channels.push(channel.clone());
            let sid = self.channels.len() as u64;
            self.peer
                .send(json!({"type": "subscribed", "id": command["id"],
                                  "msg": {"channel": channel, "sid": sid}}));
            if channel == "orderbook_delta" {
                self.books(sid, &command);
            }
        } else {
            let sid = command["params"]["sids"][0].as_u64().unwrap();
            self.numbered("ok", sid, json!({"id": command["id"]}));
            if self.channels[sid as usize - 1] == "orderbook_delta" {
                self.books(sid, &command);
            }
        }
        Some(command["params"]["market_tickers"].clone())
    }
}

#[test]
fn kalshi_gap_reconnects_one_connection_and_everything_received_is_saved() {
    let failed = Mutex::new(false);
    let (url, logs) = venue(move |_, peer| {
        let mut kalshi = Kalshi::new(peer);
        let mut markets = kalshi.command().unwrap();
        while markets.is_null() || kalshi.channels.last().unwrap() != "trade" {
            markets = kalshi.command().unwrap();
        }
        for n in 0..50 {
            kalshi.numbered(
                "orderbook_delta",
                1,
                json!({"n": n, "text": "\u{e9} \"quoted\"\n"}),
            );
        }
        if markets == json!(["C"]) && !std::mem::replace(&mut *failed.lock().unwrap(), true) {
            *kalshi.seq.get_mut(&1).unwrap() += 2;
            kalshi.numbered("orderbook_delta", 1, json!({"n": "after the gap"}));
        }
        while kalshi.command().is_some() {}
    });
    let mut recorder = Recorder::start("kalshi", &url, json!({"chunk_ms": 300}));
    recorder.markets(0, &["A", "B"], false);
    recorder.markets(1, &["C"], false);
    recorder.wait("reconnect", |e| e["connections"][1]["generation"] == 2);
    recorder.wait_live(2);
    recorder.wait("a sealed file", |e| e["saved"].as_u64() > Some(0));
    recorder.markets(0, &["D"], false);
    recorder.wait("the added book", |e| {
        let first = &e["connections"][0];
        first["markets"] == 3 && first["missing_books"] == 0
    });
    let outcome = recorder.stop();
    let frames = outcome.complete();
    assert_eq!(outcome.summary["reason"], "end_time");
    assert!(outcome.summary["closed_chunk_count"].as_u64() > Some(1));

    // Same bytes in the same order as each server connection sent them.
    let mut sent: Vec<_> = (logs.lock().unwrap().iter())
        .map(|log| log.lock().unwrap().clone())
        .collect();
    let recorded = texts(&frames);
    let keys: Vec<_> = recorded.keys().map(|(s, g)| (s.as_str(), *g)).collect();
    assert_eq!(keys, [("0", 1), ("1", 1), ("1", 2)]);
    let mut received: Vec<_> = recorded.into_values().collect();
    sent.sort();
    received.sort();
    assert_eq!(sent, received);

    let gap: Vec<_> = frames
        .iter()
        .filter(|f| f["direction"] == "local")
        .collect();
    assert_eq!(gap.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(gap[0]["payload_raw"].as_str().unwrap()).unwrap(),
        json!({"sid": 1, "expected": 52, "got": 54})
    );
    assert_eq!(
        (&gap[0]["frame_type"], &gap[0]["shard_id"]),
        (&json!("seq_gap"), &json!("1"))
    );
    assert_eq!(gap[1]["frame_type"], "disconnected");

    // The login reaches the venue and nothing else.
    assert!(!outcome.printed.contains(LOGIN));
    for file in std::fs::read_dir(&outcome.session).unwrap() {
        let path = file.unwrap().path();
        let mut content = std::fs::read(&path).unwrap();
        if path.extension().is_some_and(|e| e == "pmktpack") {
            content = format!("{frames:?}").into_bytes();
        }
        assert!(
            !String::from_utf8_lossy(&content).contains(LOGIN),
            "{path:?}"
        );
    }
    let provenance = load(&outcome.session.join("PROVENANCE.json"));
    assert_eq!(
        provenance["settings"]["selection"],
        json!({"categories": ["Politics"]})
    );
    assert_eq!(load(&outcome.session.join("FINAL.json")), outcome.summary);
    assert!(!outcome.session.join("CAPTURE_OPEN.part").exists());
}

#[test]
fn gap_while_loading_reconnects() {
    let (url, _) = venue(|number, peer| {
        let mut kalshi = Kalshi::new(peer);
        kalshi.command();
        if number == 0 {
            kalshi.numbered("orderbook_snapshot", 1, json!({"market_ticker": "A"}));
            kalshi.seq.insert(1, 9);
            kalshi.numbered("orderbook_delta", 1, json!({}));
        }
        while kalshi.command().is_some() {}
    });
    let mut recorder = Recorder::start("kalshi", &url, json!({"book_wait_ms": 60_000}));
    recorder.markets(0, &["A"], false);
    let live = recorder.wait_live(1);
    assert_eq!(live["connections"][0]["generation"], 2);
    assert_eq!(live["connections"][0]["gaps"], 1);
    recorder.stop().complete();
}

#[test]
fn polymarket_loads_in_parts_and_reports_the_missing_book() {
    let announcement = r#"{"event_type":"new_market","market":"0xnew","tags":[]}"#;
    let (url, logs) = venue(move |_, peer| {
        while let Some(message) = peer.next() {
            let books: Vec<_> = (message["assets_ids"].as_array().unwrap().iter())
                .filter(|id| **id != "t7")
                .map(|id| json!({"event_type": "book", "asset_id": id}))
                .collect();
            peer.send(books.into());
            peer.send_text(announcement.into());
        }
    });
    let tokens: Vec<_> = (0..1201).map(|n| format!("t{n}")).collect();
    let mut recorder = Recorder::start("polymarket", &url, json!({}));
    recorder.write(
        json!({"command": "markets", "connection": 4, "markets": tokens, "announcements": true}),
    );
    let event = recorder.wait("announcement", |e| e["event"] == "announcement");
    assert_eq!(
        (&event["message"], &event["connection"]),
        (&json!(announcement), &json!(4))
    );
    let missing = recorder.wait("missing books", |e| e["event"] == "missing_books");
    assert_eq!(
        missing,
        json!({"event": "missing_books", "connection": 4, "markets": ["t7"]})
    );
    let live = recorder.wait_live(1);
    assert_eq!(live["connections"][0]["missing_books"], 1);
    recorder.markets(4, &["later"], false);
    recorder.wait("the added market", |e| {
        let first = &e["connections"][0];
        first["markets"] == 1202 && first["missing_books"] == 1
    });
    let frames = recorder.stop().complete();
    let parts: Vec<_> = (frames.iter())
        .filter(|f| f["frame_type"] == "subscription")
        .map(|f| serde_json::from_str::<Value>(f["payload_raw"].as_str().unwrap()).unwrap())
        .map(|m| (m["assets_ids"].as_array().unwrap().len(), m["type"].clone()))
        .collect();
    let null = Value::Null;
    let expected = [
        (500, json!("market")),
        (500, null.clone()),
        (201, null.clone()),
        (1, null),
    ];
    assert_eq!(parts, expected);
    assert_eq!(
        texts(&frames)[&("4".into(), 1)],
        *logs.lock().unwrap()[0].lock().unwrap()
    );
}

#[test]
fn refused_silent_and_closed_connections_are_replaced() {
    let (url, _) = venue(|number, peer| {
        peer.next();
        match number {
            0 => peer.socket.close(None).unwrap(),
            1 => peer.stay(),
            _ => loop {
                peer.send(json!({"event_type": "book", "asset_id": "a"}));
                thread::sleep(Duration::from_millis(100));
            },
        }
        peer.stay();
    });
    let mut recorder = Recorder::start("polymarket", &url, json!({"silence_ms": 500}));
    recorder.markets(0, &["a"], false);
    recorder.wait("the third connection", |e| {
        e["connections"][0]["generation"] == 3
    });
    recorder.wait_live(1);
    let frames = recorder.stop().complete();
    let ends: Vec<_> = (frames.iter())
        .filter(|f| f["frame_type"] == "disconnected")
        .map(|f| f["payload_raw"].as_str().unwrap())
        .collect();
    assert_eq!(
        ends,
        ["closed by the venue without a code", "silent for 0 s"]
    );
    let close = frames.iter().find(|f| f["frame_type"] == "ws_close");
    assert_eq!(close.unwrap()["payload_raw"], "");
    assert_eq!(
        kinds(&frames, "0")[..6],
        [
            "subscription",
            "ws_close",
            "disconnected",
            "subscription",
            "disconnected",
            "subscription"
        ]
    );
}

#[test]
fn stop_while_loading_and_stop_signal_seal_everything() {
    for signal in [false, true] {
        let (url, _) = venue(|_, peer| {
            peer.next();
            peer.send(json!({"event_type": "book", "asset_id": "a"}));
            peer.stay();
        });
        let mut recorder = Recorder::start("polymarket", &url, json!({"book_wait_ms": 60_000}));
        recorder.markets(0, &["a", "never"], false);
        recorder.wait_received(2);
        let status = recorder.wait("status", |e| e["event"] == "status");
        assert_eq!(status["connections"][0]["state"], "loading");
        let outcome = if signal {
            let id = recorder.child.id().to_string();
            assert!(Command::new("kill").arg(id).status().unwrap().success());
            recorder.finish()
        } else {
            recorder.stop()
        };
        let expected = if signal { "signal" } else { "end_time" };
        assert_eq!(outcome.summary["reason"], expected);
        assert_eq!(texts(&outcome.complete())[&("0".into(), 1)].len(), 1);
    }
}

#[test]
fn write_error_keeps_sealed_files_and_counts_the_rest() {
    let (url, _) = venue(|_, peer| {
        peer.next();
        loop {
            peer.send(json!({"event_type": "book", "asset_id": "a"}));
            thread::sleep(Duration::from_millis(5));
        }
    });
    let mut recorder = Recorder::start("polymarket", &url, json!({"chunk_ms": 900}));
    recorder.markets(0, &["a"], false);
    recorder.wait_received(2);
    // Creating the second file fails because its name is taken.
    std::fs::create_dir(recorder.session().join("chunk_000002.pmktpack.part")).unwrap();
    let outcome = recorder.finish();
    let summary = &outcome.summary;
    assert_eq!(
        (outcome.code, &summary["partial"]),
        (3, &json!(true)),
        "{summary:#}"
    );
    assert_eq!(summary["reason"], "storage_error");
    assert!(
        summary["last_error"]
            .as_str()
            .unwrap()
            .contains("File exists")
    );
    assert_eq!(summary["saved_observations"], read(&outcome.session).len());
    assert!(summary["dropped_frames_total"].as_u64() > Some(0));
    assert_eq!(load(&outcome.session.join("FINAL.json")), *summary);
}

#[test]
fn low_disk_space_and_a_closed_control_pipe_end_the_recording() {
    let serve = |_: usize, peer: &mut Peer| {
        peer.next();
        peer.send(json!({"event_type": "book", "asset_id": "a"}));
        peer.stay();
    };
    let (url, _) = venue(serve);
    let mut recorder = Recorder::start("polymarket", &url, json!({"min_free_mb": 1u64 << 40}));
    recorder.markets(0, &["a"], false);
    let outcome = recorder.finish();
    assert_eq!(outcome.summary["reason"], "low_disk_space");
    read(&outcome.session);

    let mut recorder = Recorder::start("polymarket", &url, json!({}));
    recorder.markets(0, &["a"], false);
    recorder.wait_live(1);
    // Replacing the pipe closes the old one, as if the controlling process died.
    let mut other = Command::new("true").stdin(Stdio::piped()).spawn().unwrap();
    recorder.input = other.stdin.take().unwrap();
    other.wait().unwrap();
    let outcome = recorder.finish();
    assert_eq!(outcome.summary["reason"], "control_closed");
    outcome.complete();
}

#[test]
fn an_existing_recording_is_never_touched() {
    let home = TempDir::new().unwrap();
    let session = home.path().join("runs/one");
    std::fs::create_dir_all(&session).unwrap();
    std::fs::write(session.join("FINAL.json"), "the first recording").unwrap();
    let recorder = Recorder::start_in(home, "polymarket", "ws://127.0.0.1:1", json!({}));
    let outcome = recorder.finish();
    assert_eq!(
        (outcome.code, &outcome.summary["reason"]),
        (3, &json!("storage_error"))
    );
    let files: Vec<_> = (std::fs::read_dir(&session).unwrap())
        .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
        .collect();
    assert_eq!(files, ["the first recording"]);
}

/// A disk that hangs is a writer that does not take messages.
#[test]
fn hanging_disk_pauses_reading_and_loses_nothing_once_it_recovers() {
    for recovers in [true, false] {
        let (url, logs) = venue(|_, peer| {
            peer.next();
            for n in 0..400 {
                peer.send(json!({"event_type": "book", "asset_id": "a", "n": n, "fill": "x".repeat(10_000)}));
            }
            peer.stay();
        });
        let home = TempDir::new().unwrap();
        let session = home.path().join("one");
        let config = json!({"venue": "polymarket", "url": url, "session": session, "recording_id": "test",
                            "tuning": {"queue_mb": 1, "stop_ms": 500}});
        let progress = Arc::new(Progress::default());
        let (queue, batches) = Queue::new(1 << 20, progress.clone());
        let (lines, _printed) = mpsc::sync_channel(1024);
        let context = Context::new(
            serde_json::from_value(config).unwrap(),
            queue,
            Events::new(lines),
        );
        let (commands, incoming) = tokio::sync::mpsc::unbounded_channel();
        let (halted_sender, halted) = tokio::sync::oneshot::channel();
        let (done_sender, done) = tokio::sync::oneshot::channel();
        let markets = vec!["a".into()];
        let _ = commands.send(Ok(Control::Markets {
            connection: 0,
            markets,
            announcements: false,
        }));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let watched = progress.clone();
        let test = async {
            let disk = tokio::task::spawn_local(async move {
                let full = async {
                    while watched.waiting_bytes() < 1 << 20 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                };
                tokio::time::timeout(Duration::from_secs(20), full)
                    .await
                    .expect("the queue never filled");
                // Time to read on, if the full queue did not stop it.
                tokio::time::sleep(Duration::from_millis(300)).await;
                let waiting = watched.waiting_bytes();
                assert!(
                    (1 << 20..(1 << 20) + (512 << 10)).contains(&waiting),
                    "{waiting}"
                );
                if recovers {
                    let plan = Plan {
                        session,
                        venue: pmkt_capture_record::venue::Venue::Polymarket,
                        recording_id: "test".into(),
                        settings: Value::Null,
                        chunk: Duration::from_secs(60),
                        min_free_bytes: 1,
                    };
                    let progress = watched.clone();
                    thread::spawn(move || {
                        writer::run(plan, batches, progress, halted_sender, done_sender)
                    });
                    while watched.received.load(std::sync::atomic::Ordering::Relaxed) < 401 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } else {
                    // Held to the end, so the queue stays full.
                    std::mem::forget((batches, halted_sender, done_sender));
                }
                let _ = commands.send(Ok(Control::Stop {
                    reason: "end_time".into(),
                }));
                Instant::now()
            });
            let summary = record(&context, incoming, halted, done).await.unwrap();
            (summary, disk.await.unwrap().elapsed())
        };
        let (summary, stopping) = tokio::task::LocalSet::new().block_on(&runtime, test);
        if recovers {
            assert_eq!(summary["partial"], false, "{summary:#}");
            let frames = read(&home.path().join("one"));
            assert_eq!(
                texts(&frames)[&("0".into(), 1)],
                *logs.lock().unwrap()[0].lock().unwrap()
            );
        } else {
            assert!(stopping < Duration::from_secs(3), "{stopping:?}");
            assert_eq!(
                (&summary["partial"], &summary["saved_observations"]),
                (&json!(true), &json!(0))
            );
            assert!(
                summary["dropped_frames_total"].as_u64() > Some(100),
                "{summary:#}"
            );
        }
    }
}
