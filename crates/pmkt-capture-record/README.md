# pmkt-capture-record

Records every public message of one venue, Polymarket or Kalshi, over many connections into one
session directory. Linux only. It writes the managed session format of
[docs/raw_capture_contract.md](../../docs/raw_capture_contract.md), so `RawCaptureReplay`, the raw reader and
`pmkt-capture-convert` read its files.

The program does not choose markets, sign logins or interpret prices. A controlling process does that and talks to
it with one JSON object per line.

## Settings and commands (stdin)

The first line holds the settings:

```json
{"venue": "kalshi", "url": "wss://...", "session": "/data/run/kalshi", "recording_id": "<uuid>",
 "settings": {"any": "object"}, "tuning": {"read_pause_ms": 10}}
```

`session` must not exist yet. `settings` is kept in `PROVENANCE.json` as `settings.selection`. `tuning` is optional, and
[recorder.rs](src/recorder.rs) lists its fields and defaults. The program only connects to the known addresses of
the venue, or to `ws://127.0.0.1:PORT` for tests.

| Command | Meaning |
|---|---|
| `{"command": "markets", "connection": 0, "markets": ["..."], "announcements": true}` | Add markets to a connection. A new number opens a new connection. `announcements` applies when it opens. Give each market once |
| `{"command": "login", "connection": 0, "headers": {"...": "..."}}` | Answer to a `login` event |
| `{"command": "stop", "reason": "end_time"}` | Save everything and end |

Closing stdin or sending SIGTERM or SIGINT also ends the recording cleanly. An unreadable line does too, and the
line is not printed because it may contain a login.

## Events (stdout)

| Event | Meaning |
|---|---|
| `login` | Kalshi needs fresh handshake headers for `connection` within 15 s |
| `announcement` | A venue message about new or changed markets, unchanged in `message` |
| `missing_books` | The complete list of a live connection's markets without an opening book. Sent again when it changes. After a reconnect to Polymarket it includes the markets that closed meanwhile |
| `status` | Counts, waiting bytes, free disk space, lateness and the state of each connection |
| `final` | The content of `FINAL.json`. Last line |

Events never hold up the recording. If the reader is too slow, further events are dropped and counted in
`events_lost`. Diagnostics go to stderr. The exit code is 0 for a complete recording, 3 for one with unsaved
messages or a storage error, and 1 if the settings are unusable and nothing was recorded.

## Behaviour

- One thread reads all connections and stamps each message. A second one compresses, writes and seals the files.
- Messages are never dropped. When 512 MB wait for the disk, the program stops reading until there is room. The venue
  may then close the connections, which is visible in the recording.
- `received` counts messages as they are stamped and `saved` counts those in sealed files. A clean end has both equal.
- A connection waits, connects, loads its opening books and is then live. A Kalshi sequence gap, an error reply,
  silence or a closed socket ends the socket. The next one gets a new generation and starts from fresh books. At most
  four connections load at once.
- With less free disk space than `min_free_mb`, it seals the current file and ends. Messages that arrive meanwhile
  are not saved. After a write error it also ends and keeps the unfinished `.part` file. Both times it reports how
  many messages were not saved.
- A stop takes at most `stop_ms`, even if the disk hangs.

## Checks

```bash
cargo test --manifest-path crates/pmkt-capture-record/Cargo.toml --locked
```
