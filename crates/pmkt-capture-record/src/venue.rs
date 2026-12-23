//! The messages both venues expect and send. No I/O.
use anyhow::{Context, Result, bail};
use memchr::memmem;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Venue {
    Kalshi,
    Polymarket,
}

impl Venue {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Kalshi => "kalshi",
            Self::Polymarket => "polymarket",
        }
    }

    /// The Kalshi login must never reach another server. Loopback serves the tests.
    pub fn allows(self, url: &str) -> bool {
        let known: &[&str] = match self {
            Self::Kalshi => &[
                "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
                "wss://api.elections.kalshi.com/trade-api/ws/v2",
            ],
            Self::Polymarket => &["wss://ws-subscriptions-clob.polymarket.com/ws/market"],
        };
        known.contains(&url)
            || url
                .strip_prefix("ws://127.0.0.1:")
                .is_some_and(|port| port.bytes().all(|b| b.is_ascii_digit()))
    }
}

/// A Kalshi message number that does not follow the previous one.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Gap {
    sid: u64,
    expected: u64,
    got: u64,
}

impl fmt::Display for Gap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "sequence gap on subscription {}: expected {}, got {}",
            self.sid, self.expected, self.got
        )
    }
}
impl std::error::Error for Gap {}

/// What a message tells the recorder beyond its bytes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Seen {
    pub books: Vec<String>,
    pub announcement: bool,
    pub sent_ms: Option<i64>,
}

#[derive(Deserialize)]
struct KalshiMessage<'a> {
    #[serde(borrow, rename = "type")]
    kind: Cow<'a, str>,
    sid: Option<u64>,
    seq: Option<u64>,
    sending_ts_ms: Option<i64>,
    #[serde(borrow)]
    msg: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Subscribed<'a> {
    #[serde(borrow)]
    channel: Cow<'a, str>,
    sid: u64,
}

#[derive(Deserialize)]
struct Snapshot {
    market_ticker: String,
}

#[derive(Deserialize)]
struct PolymarketEvent<'a> {
    #[serde(borrow)]
    event_type: Cow<'a, str>,
    asset_id: Option<String>,
}

/// The subscriptions of one open socket.
pub struct Link {
    venue: Venue,
    announcements: bool,
    /// How many markets of the connection's list are subscribed.
    sent: usize,
    command: u64,
    sids: HashMap<String, u64>,
    last_seq: HashMap<u64, u64>,
}

const BOOKS: &str = "orderbook_delta";
const TRADES: &str = "trade";

impl Link {
    pub fn new(venue: Venue, announcements: bool) -> Self {
        Self {
            venue,
            announcements,
            sent: 0,
            command: 0,
            sids: HashMap::new(),
            last_seq: HashMap::new(),
        }
    }

    pub fn sent(&self) -> usize {
        self.sent
    }

    /// The next messages that bring the subscriptions in line with `markets`,
    /// which only ever grows. Empty when nothing is due yet.
    pub fn subscribe(&mut self, markets: &[String], part: usize) -> Vec<String> {
        let messages = match self.venue {
            Venue::Kalshi => self.subscribe_kalshi(markets),
            Venue::Polymarket => self.subscribe_polymarket(markets, part),
        };
        messages.iter().map(Value::to_string).collect()
    }

    // Polymarket leaves out most opening books when one message asks for many.
    fn subscribe_polymarket(&mut self, markets: &[String], part: usize) -> Vec<Value> {
        let next = &markets[self.sent..markets.len().min(self.sent + part)];
        if next.is_empty() {
            return vec![];
        }
        let mut message = if self.sent == 0 {
            json!({"assets_ids": next, "type": "market"})
        } else {
            json!({"assets_ids": next, "operation": "subscribe"})
        };
        if self.announcements {
            message["custom_feature_enabled"] = true.into();
        }
        self.sent += next.len();
        vec![message]
    }

    fn subscribe_kalshi(&mut self, markets: &[String]) -> Vec<Value> {
        let mut messages = vec![];
        if self.announcements && self.command == 0 {
            messages.push(self.command("subscribe", json!({"channels": ["market_lifecycle_v2"]})));
        }
        let next = &markets[self.sent..];
        if next.is_empty() {
            return messages;
        }
        if self.sent == 0 {
            let books = json!({"channels": [BOOKS], "market_tickers": next, "use_yes_price": true});
            messages.push(self.command("subscribe", books));
            let trades = json!({"channels": [TRADES], "market_tickers": next});
            messages.push(self.command("subscribe", trades));
        } else if let (Some(&books), Some(&trades)) = (self.sids.get(BOOKS), self.sids.get(TRADES))
        {
            for sid in [books, trades] {
                let update =
                    json!({"sids": [sid], "market_tickers": next, "action": "add_markets"});
                messages.push(self.command("update_subscription", update));
            }
        } else {
            // Kalshi has not numbered the subscriptions yet.
            return messages;
        }
        self.sent = markets.len();
        messages
    }

    fn command(&mut self, cmd: &str, params: Value) -> Value {
        self.command += 1;
        json!({"id": self.command, "cmd": cmd, "params": params})
    }

    /// `books` and `lag` say which optional details the caller needs. An error
    /// means the connection can no longer be trusted.
    pub fn read(&mut self, text: &str, books: bool, lag: bool) -> Result<Seen> {
        match self.venue {
            Venue::Kalshi => self.read_kalshi(text, lag),
            Venue::Polymarket => self.read_polymarket(text, books, lag),
        }
    }

    fn read_kalshi(&mut self, text: &str, lag: bool) -> Result<Seen> {
        if !lag && let Some((sid, seq)) = book_change(text) {
            self.count(sid, seq)?;
            return Ok(Seen::default());
        }
        let message: KalshiMessage = serde_json::from_str(text).context("unreadable message")?;
        if let (Some(sid), Some(seq)) = (message.sid, message.seq) {
            self.count(sid, seq)?;
        }
        let body = message.msg.map_or("null", RawValue::get);
        let mut seen = Seen {
            sent_ms: message.sending_ts_ms,
            ..Seen::default()
        };
        match &*message.kind {
            BOOKS | TRADES | "ok" => {}
            "orderbook_snapshot" => {
                let snapshot: Snapshot = serde_json::from_str(body).context("unreadable book")?;
                seen.books.push(snapshot.market_ticker);
            }
            "subscribed" => {
                let reply: Subscribed = serde_json::from_str(body).context("unreadable reply")?;
                self.sids.insert(reply.channel.into_owned(), reply.sid);
            }
            "error" => bail!("Kalshi reported {}", shorten(body)),
            _ => seen.announcement = true,
        }
        Ok(seen)
    }

    /// Books, trades, announcements and "ok" replies share one count per subscription.
    fn count(&mut self, sid: u64, got: u64) -> Result<(), Gap> {
        match self.last_seq.insert(sid, got).map(|last| last + 1) {
            Some(expected) if got != expected => Err(Gap { sid, expected, got }),
            _ => Ok(()),
        }
    }

    fn read_polymarket(&mut self, text: &str, books: bool, lag: bool) -> Result<Seen> {
        let mut seen = Seen::default();
        let has = |value: &str| memmem::find(text.as_bytes(), value.as_bytes()).is_some();
        seen.announcement = self.announcements && has("\"new_market\"");
        if (books || lag) && has("\"book\"") {
            let events: Vec<PolymarketEvent> = if text.starts_with('[') {
                serde_json::from_str(text)
            } else {
                serde_json::from_str(text).map(|event| vec![event])
            }
            .context("unreadable book")?;
            let books = events.into_iter().filter(|e| e.event_type == "book");
            seen.books.extend(books.filter_map(|e| e.asset_id));
        } else if lag {
            // An opening book carries the time of its last change, not of sending.
            seen.sent_ms = timestamp(text);
        }
        Ok(seen)
    }
}

/// Subscription and number of a Kalshi book change. Nearly every message is one,
/// and reading the rest of it would cost the most.
fn book_change(text: &str) -> Option<(u64, u64)> {
    let rest = text.strip_prefix("{\"type\":\"orderbook_delta\",\"sid\":")?;
    let (sid, rest) = rest.split_once(",\"seq\":")?;
    let (seq, _) = rest.split_once(",\"msg\":{")?;
    Some((sid.parse().ok()?, seq.parse().ok()?))
}

fn timestamp(text: &str) -> Option<i64> {
    let key = "\"timestamp\":\"";
    let digits = &text[memmem::find(text.as_bytes(), key.as_bytes())? + key.len()..];
    digits.split('"').next()?.parse().ok()
}

fn shorten(text: &str) -> String {
    text.chars().take(200).collect()
}
