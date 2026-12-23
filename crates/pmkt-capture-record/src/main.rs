use anyhow::{Context as _, Result, anyhow};
use pmkt_capture_record::queue::{Progress, Queue};
use pmkt_capture_record::recorder::{Command, Config, Context, Events, record};
use pmkt_capture_record::writer::{self, Plan};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::{Arc, mpsc as std_mpsc};
use std::thread;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::LocalSet;

/// Events that may wait for a slow reader before further ones are lost.
const EVENTS: usize = 1024;
/// Exit code of a recording that ended with messages missing or an error.
const INCOMPLETE: i32 = 3;

fn main() -> Result<()> {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    let config: Config = serde_json::from_str(&line).context("unreadable settings")?;
    config.check()?;

    let (lines, printing) = print_events();
    let tuning = &config.tuning;
    let plan = Plan {
        session: config.session.clone(),
        venue: config.venue,
        recording_id: config.recording_id.clone(),
        settings: json!({"url": config.url, "tuning": tuning, "selection": config.settings}),
        chunk: Duration::from_millis(tuning.chunk_ms),
        min_free_bytes: tuning.min_free_mb << 20,
    };
    let pause = Duration::from_millis(tuning.read_pause_ms);
    let progress = Arc::new(Progress::default());
    let (queue, batches) = Queue::new(tuning.queue_mb << 20, progress.clone());
    let (halted_sender, halted) = oneshot::channel();
    let (done_sender, done) = oneshot::channel();
    thread::Builder::new()
        .name("writer".into())
        .spawn(move || writer::run(plan, batches, progress, halted_sender, done_sender))?;

    let commands = read_commands();
    let context = Context::new(config, queue, Events::new(lines));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .on_thread_park(move || thread::sleep(pause))
        .enable_all()
        .build()?;
    let mut summary =
        LocalSet::new().block_on(&runtime, record(&context, commands, halted, done))?;
    let complete = summary["partial"] == Value::Bool(false);
    summary["event"] = "final".into();
    context.events.send(summary);
    drop(context);
    // A controlling process that stopped reading must not keep this one alive.
    let _ = printing.recv_timeout(Duration::from_secs(5));
    std::process::exit(if complete { 0 } else { INCOMPLETE });
}

fn read_commands() -> mpsc::UnboundedReceiver<Result<Command>> {
    let (sender, commands) = mpsc::unbounded_channel();
    thread::spawn(move || {
        for line in std::io::stdin().lines() {
            // The parser's message can quote a login, so it is not repeated.
            let command = line
                .ok()
                .and_then(|line| serde_json::from_str(&line).ok())
                .ok_or_else(|| anyhow!("unreadable command"));
            if sender.send(command).is_err() {
                return;
            }
        }
    });
    commands
}

/// The receiver ends once every line is printed.
fn print_events() -> (std_mpsc::SyncSender<String>, std_mpsc::Receiver<()>) {
    let (lines, incoming) = std_mpsc::sync_channel::<String>(EVENTS);
    let (printed, printing) = std_mpsc::channel();
    thread::spawn(move || {
        let _printed: std_mpsc::Sender<()> = printed;
        let mut out = std::io::stdout();
        for line in incoming {
            if writeln!(out, "{line}").and_then(|()| out.flush()).is_err() {
                return;
            }
        }
    });
    (lines, printing)
}
