//! Lossless storage for public WebSocket frame envelopes.
//!
//! Only the byte spellings reproduced by the renderer are packed. Other
//! layouts, including new venue fields, use the verbatim payload column.
//! A chunk owns its dictionaries. Blocks within it share them in file order.
use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;
use std::collections::HashMap;
use std::io::{self, Read, Write};

const MAGIC_V1: &[u8; 8] = b"PMKTPK\0\x01";
const MAGIC: &[u8; 8] = b"PMKTPK\0\x02";
const MAX_ID: usize = 256;
const YEAR_10000_MS: u64 = 253_402_300_800_000;
const BLOCK_TARGET: usize = 8 << 20;
// Allow one final frame past the target, including a base64-encoded 16 MiB binary message.
const MAX_PAYLOAD: usize = 32 << 20;
const MAX_FIELD: usize = 64 << 10;
const MAX_BLOCK: usize = 48 << 20;

/// The collector clock and the envelope layout it came from. A supplied
/// timestamp may also occur on a plain frame with no managed-feed fields.
#[derive(Debug, Clone, Copy)]
pub enum Receipt<'a> {
    Local(u64),
    Supplied(u64),
    Managed {
        shard_id: Option<&'a str>,
        recv_ts_ns: u64,
    },
}

/// Wall and monotonic clocks are independent. Both are in nanoseconds.
#[derive(Debug, Clone, Copy)]
pub struct Frame<'a> {
    pub venue: &'a str,
    pub recording_id: &'a str,
    pub connection_generation: u64,
    pub local_frame_seq: u64,
    pub receipt: Receipt<'a>,
    pub received_monotonic_ns: u64,
    pub frame_type: &'a str,
    pub direction: &'a str,
    pub payload_raw: &'a str,
}

#[derive(Serialize)]
struct Managed<'a> {
    shard_id: Option<&'a str>,
    recv_ts_ns: u64,
}

#[derive(Serialize)]
struct Envelope<'a> {
    schema: String,
    venue: &'a str,
    recording_id: &'a str,
    connection_generation: u64,
    local_frame_seq: u64,
    received_utc: &'a str,
    received_monotonic_ns: u64,
    frame_type: &'a str,
    direction: &'a str,
    payload_raw: &'a str,
    #[serde(flatten)]
    managed: Option<Managed<'a>>,
}

const COLS: usize = 17;
const WALL: usize = 16;
const KIND: usize = 0;
const RECV: usize = 1;
const META: usize = 2;
const RAWLEN: usize = 3;
const RAW: usize = 4;
const MARKET: usize = 5;
const TS: usize = 6;
const COUNT: usize = 7;
const FLAGS: usize = 8;
const PRICE: usize = 9;
const SIZE: usize = 10;
const DECIMALS: usize = 11;
const BEST: usize = 12;
const SEQ: usize = 13;
const CLOCK: usize = 14;
const DEFS: usize = 15;
const SELL: u8 = 1;
const SECOND: u8 = 2;
const SAME_BEST: u8 = 4;
const NEXT_SEQ: u8 = 8;
const MIRROR: u8 = 0x80;

fn put(v: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        v.push(x as u8 | 0x80);
        x >>= 7;
    }
    v.push(x as u8);
}
fn puti(v: &mut Vec<u8>, x: i64) {
    put(v, ((x << 1) ^ (x >> 63)) as u64);
}
fn bytes(v: &mut Vec<u8>, b: &[u8]) {
    put(v, b.len() as u64);
    v.extend_from_slice(b);
}

#[derive(Clone, Copy, PartialEq, Debug)]
struct Num {
    m: u64,
    d: u8,
}
struct Scan<'a> {
    p: &'a [u8],
    i: usize,
}
impl<'a> Scan<'a> {
    #[inline(always)]
    fn lit(&mut self, s: &[u8]) -> Option<()> {
        if self.p[self.i..].starts_with(s) {
            self.i += s.len();
            Some(())
        } else {
            None
        }
    }
    #[inline(always)]
    fn text(&mut self) -> Option<&'a [u8]> {
        let n = memchr::memchr(b'"', &self.p[self.i..])?;
        if n > MAX_ID {
            return None;
        }
        let s = &self.p[self.i..self.i + n];
        self.i += n + 1;
        Some(s)
    }
    #[inline]
    fn int(&mut self) -> Option<u64> {
        let p = &self.p[self.i..];
        let digit = p.first()?.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        let mut x = digit as u64;
        self.i += 1;
        if digit == 0 {
            return Some(0);
        } // The next delimiter rejects a leading zero.
        for &c in &p[1..] {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                break;
            }
            x = x.checked_mul(10)?.checked_add(d as u64)?;
            self.i += 1;
        }
        Some(x)
    }
    /// Decimal string up to its closing quote.
    #[inline]
    fn num(&mut self) -> Option<Num> {
        let m = self.int()?;
        let mut n = Num { m, d: 0 };
        if self.p.get(self.i) == Some(&b'.') {
            self.i += 1;
            while let Some(c) = self.p.get(self.i).filter(|c| c.is_ascii_digit()) {
                n.m = n.m.checked_mul(10)?.checked_add((c - b'0') as u64)?;
                n.d += 1;
                if n.d > 19 {
                    return None;
                }
                self.i += 1;
            }
            if n.d == 0 {
                return None;
            }
        }
        self.lit(b"\"")?;
        Some(n)
    }
    // price() emits 0, 1 or 0. followed by 1..4 digits with no trailing zero.
    #[inline]
    fn price(&mut self) -> Option<u16> {
        let p = &self.p[self.i..];
        match p {
            [b'0', b'"', ..] => {
                self.i += 2;
                Some(0)
            }
            [b'1', b'"', ..] => {
                self.i += 2;
                Some(10_000)
            }
            [b'0', b'.', ..] => {
                let mut value = 0u16;
                for (j, scale) in [1000, 100, 10, 1].into_iter().enumerate() {
                    let digit = p.get(2 + j)?.wrapping_sub(b'0');
                    if digit > 9 {
                        return None;
                    }
                    value += digit as u16 * scale;
                    if p.get(3 + j) == Some(&b'"') {
                        self.i += 4 + j;
                        return (digit != 0).then_some(value);
                    }
                }
                None
            }
            _ => None,
        }
    }
    fn end(&self, suffix: &[u8]) -> Option<()> {
        (self.p[self.i..] == *suffix).then_some(())
    }
}
fn int(o: &mut Vec<u8>, mut x: u64) {
    let mut b = [0u8; 20];
    let mut i = 20;
    loop {
        i -= 1;
        b[i] = b'0' + (x % 10) as u8;
        x /= 10;
        if x == 0 {
            break;
        }
    }
    o.extend_from_slice(&b[i..]);
}
fn digits(o: &mut Vec<u8>, x: u64, width: usize) {
    let at = o.len();
    o.resize(at + width, b'0');
    let mut x = x;
    for i in (at..at + width).rev() {
        o[i] = b'0' + (x % 10) as u8;
        x /= 10;
    }
}
fn num(o: &mut Vec<u8>, n: Num) {
    let k = 10u64.pow(n.d as u32);
    int(o, n.m / k);
    if n.d > 0 {
        o.push(b'.');
        digits(o, n.m % k, n.d as usize);
    }
}
fn price(o: &mut Vec<u8>, p: u16) {
    int(o, (p / 10_000) as u64);
    if !p.is_multiple_of(10_000) {
        o.push(b'.');
        digits(o, (p % 10_000) as u64, 4);
        while o.last() == Some(&b'0') {
            o.pop();
        }
    }
}

#[derive(Clone, Default)]
struct Market {
    name: Vec<u8>,
    a: [Vec<u8>; 2],
    epoch: Vec<u8>,
    seq: u64,
    best: [(u16, u16); 2],
}
#[derive(Clone, Copy, PartialEq)]
struct Change {
    second: bool,
    price: u16,
    size: Num,
    sell: bool,
    best: (u16, u16),
    seq: u64,
}
impl Change {
    fn mirror(&self) -> Change {
        Change {
            second: !self.second,
            price: 10_000 - self.price,
            sell: !self.sell,
            best: (10_000 - self.best.1, 10_000 - self.best.0),
            ..*self
        }
    }
}

fn render_bba(o: &mut Vec<u8>, m: &Market, t: u64, side: usize, spaced: bool, bid: u16, ask: u16) {
    o.extend_from_slice(b"{\"market\":\"");
    o.extend_from_slice(&m.name);
    o.extend_from_slice(if spaced {
        b"\", \"asset_id\":\""
    } else {
        b"\",\"asset_id\":\""
    });
    o.extend_from_slice(&m.a[side]);
    o.extend_from_slice(if spaced {
        b"\", \"best_bid\":\""
    } else {
        b"\",\"best_bid\":\""
    });
    price(o, bid);
    o.extend_from_slice(if spaced {
        b"\", \"best_ask\":\""
    } else {
        b"\",\"best_ask\":\""
    });
    price(o, ask);
    o.extend_from_slice(if spaced {
        b"\", \"spread\":\""
    } else {
        b"\",\"spread\":\""
    });
    price(o, ask.saturating_sub(bid));
    o.extend_from_slice(if spaced {
        b"\", \"timestamp\":\""
    } else {
        b"\",\"timestamp\":\""
    });
    int(o, t);
    o.extend_from_slice(if spaced {
        b"\", \"event_type\":\"best_bid_ask\"}"
    } else {
        b"\",\"event_type\":\"best_bid_ask\"}"
    });
}
fn render_pm(o: &mut Vec<u8>, m: &Market, ch: &[Change], ts: u64) {
    o.extend_from_slice(b"{\"market\":\"");
    o.extend_from_slice(&m.name);
    o.extend_from_slice(b"\",\"price_changes\":[");
    for (i, c) in ch.iter().enumerate() {
        if i > 0 {
            o.push(b',');
        }
        o.extend_from_slice(b"{\"asset_id\":\"");
        o.extend_from_slice(&m.a[c.second as usize]);
        o.extend_from_slice(b"\",\"price\":\"");
        price(o, c.price);
        o.extend_from_slice(b"\",\"size\":\"");
        num(o, c.size);
        o.extend_from_slice(if c.sell {
            b"\",\"side\":\"SELL\",\"hash\":\"\",\"best_bid\":\""
        } else {
            b"\",\"side\":\"BUY\",\"hash\":\"\",\"best_bid\":\""
        });
        price(o, c.best.0);
        o.extend_from_slice(b"\",\"best_ask\":\"");
        price(o, c.best.1);
        o.extend_from_slice(b"\",\"epoch\":\"");
        o.extend_from_slice(&m.epoch);
        o.extend_from_slice(b"\",\"seq\":");
        int(o, c.seq);
        o.push(b'}');
    }
    o.extend_from_slice(b"],\"timestamp\":\"");
    int(o, ts);
    o.extend_from_slice(b"\",\"event_type\":\"price_change\"}");
}
struct Delta {
    sid: u64,
    seq: u64,
    clock: u64,
    price: u16,
    neg: bool,
    size: Num,
    yes: bool,
    ts: u64,
    sent: u64,
}
// Gregorian date from Unix days, using 400-year eras beginning in March.
fn calendar_second(o: &mut Vec<u8>, s: u64) {
    let z = (s / 86400) as i64 + 719468;
    let t = s % 86400;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    digits(o, y as u64, 4);
    o.push(b'-');
    digits(o, m as u64, 2);
    o.push(b'-');
    digits(o, d as u64, 2);
    o.push(b'T');
    digits(o, t / 3600, 2);
    o.push(b':');
    digits(o, t / 60 % 60, 2);
    o.push(b':');
    digits(o, t % 60, 2);
}

// Match the original standalone datetime.isoformat() spelling (including
// whole seconds) and the nine fixed decimal places on supplied timestamps.
fn receipt_utc(o: &mut Vec<u8>, ns: u64, local: bool) {
    o.clear();
    calendar_second(o, ns / 1_000_000_000);
    let fraction = ns % 1_000_000_000;
    if !local {
        o.push(b'.');
        digits(o, fraction, 9);
    } else if fraction >= 1000 {
        o.push(b'.');
        digits(o, fraction / 1000, 6);
    }
    o.extend_from_slice(b"+00:00");
}

fn civil(o: &mut Vec<u8>, ms: u64) {
    calendar_second(o, ms / 1000);
    let mut f = ms % 1000;
    if f > 0 {
        let mut w = 3;
        while f.is_multiple_of(10) {
            f /= 10;
            w -= 1;
        }
        o.push(b'.');
        digits(o, f, w);
    }
    o.push(b'Z');
}
fn render_k(o: &mut Vec<u8>, m: &Market, d: &Delta) {
    o.extend_from_slice(b"{\"type\":\"orderbook_delta\",\"sid\":");
    int(o, d.sid);
    o.extend_from_slice(b",\"seq\":");
    int(o, d.seq);
    o.extend_from_slice(b",\"msg\":{\"market_ticker\":\"");
    o.extend_from_slice(&m.name);
    o.extend_from_slice(b"\",\"market_id\":\"");
    o.extend_from_slice(&m.epoch);
    o.extend_from_slice(b"\",\"clock\":");
    int(o, d.clock);
    o.extend_from_slice(b",\"price_dollars\":\"");
    num(
        o,
        Num {
            m: d.price as u64,
            d: 4,
        },
    );
    o.extend_from_slice(if d.neg {
        b"\",\"delta_fp\":\"-"
    } else {
        b"\",\"delta_fp\":\""
    });
    num(o, d.size);
    o.extend_from_slice(if d.yes {
        b"\",\"side\":\"yes\",\"ts\":\""
    } else {
        b"\",\"side\":\"no\",\"ts\":\""
    });
    civil(o, d.ts);
    o.extend_from_slice(b"\",\"ts_ms\":");
    int(o, d.ts);
    o.extend_from_slice(b"},\"sending_ts_ms\":");
    int(o, d.sent);
    o.extend_from_slice(b"}\n");
}

#[derive(Default)]
struct State {
    markets: Vec<Market>,
    ts: u64,
    recv: u64,
    clock: u64,
    sids: HashMap<u64, u64>,
    wall: u64,
    sequence: u64,
}

// Index hints only. Collisions and misses go through the full dictionary.
struct Recent(Box<[u32; 4096]>);
impl Default for Recent {
    fn default() -> Self {
        Self(Box::new([u32::MAX; 4096]))
    }
}
impl Recent {
    // Mix up to eight bytes to select one of 4096 slots. Callers verify the full IDs.
    fn slot(&mut self, key: &[u8]) -> &mut u32 {
        let prefix = key.first_chunk::<8>().map_or(0, |b| u64::from_le_bytes(*b));
        &mut self.0[(prefix.wrapping_mul(0x9e3779b97f4a7c15) >> 52) as usize]
    }
}

#[derive(Default)]
struct Packer {
    pm_hint: Recent,
    k_hint: Recent,
    stamp_ms: Option<u64>,
    c: [Vec<u8>; COLS],
    s: State,
    ids: HashMap<Vec<u8>, u32>,
    scratch: Vec<u8>,
    ch: Vec<Change>,
    key: Vec<u8>,
    last_pm: HashMap<Vec<u8>, usize>,
}
impl Packer {
    fn add(&mut self, frame: Frame<'_>) {
        let p = frame.payload_raw.as_bytes();
        let recv_ns = frame.received_monotonic_ns;
        let meta = &mut self.c[META];
        for field in [
            frame.venue,
            frame.recording_id,
            frame.frame_type,
            frame.direction,
        ] {
            bytes(meta, field.as_bytes());
        }
        put(meta, frame.connection_generation);
        puti(
            meta,
            frame.local_frame_seq.wrapping_sub(self.s.sequence) as i64,
        );
        self.s.sequence = frame.local_frame_seq;
        let (tag, wall, shard) = match frame.receipt {
            Receipt::Local(ns) => (0, ns, None),
            Receipt::Managed {
                shard_id: None,
                recv_ts_ns,
            } => (1, recv_ts_ns, None),
            Receipt::Managed {
                shard_id,
                recv_ts_ns,
            } => (2, recv_ts_ns, shard_id),
            Receipt::Supplied(ns) => (3, ns, None),
        };
        meta.push(tag);
        if let Some(shard) = shard {
            bytes(meta, shard.as_bytes());
        }
        puti(&mut self.c[WALL], wall.wrapping_sub(self.s.wall) as i64);
        self.s.wall = wall;
        puti(&mut self.c[RECV], recv_ns.wrapping_sub(self.s.recv) as i64);
        self.s.recv = recv_ns;
        let k = if p.starts_with(b"{\"market\"") {
            self.pm(p)
        } else if p.starts_with(b"{\"type\":\"orderbook_delta\"") {
            self.kalshi(p)
        } else {
            None
        };
        match k {
            Some(k) => self.c[KIND].push(k),
            None => {
                self.c[KIND].push(0);
                put(&mut self.c[RAWLEN], p.len() as u64);
                self.c[RAW].extend_from_slice(p);
            }
        }
    }
    fn market(&mut self, name: &[u8], epoch: &[u8], a: Option<(&[u8], &[u8])>) -> Option<u32> {
        self.key.clear();
        self.key.extend_from_slice(name);
        self.key.extend_from_slice(epoch);
        if let Some(&i) = self.ids.get(&self.key) {
            let m = &self.s.markets[i as usize];
            // The lookup key concatenates two variable-length fields.
            if m.name != name || m.epoch != epoch {
                return None;
            }
            return Some(i);
        }
        let (x, y) = a?;
        let i = u32::try_from(self.s.markets.len()).ok()?;
        self.s.markets.push(Market {
            name: name.into(),
            a: [x.into(), y.into()],
            epoch: epoch.into(),
            ..Default::default()
        });
        self.ids.insert(self.key.clone(), i);
        Some(i)
    }
    fn define(&mut self, i: u32, known: usize) {
        if i as usize == known {
            let m = &self.s.markets[i as usize];
            for b in [&m.name, &m.a[0], &m.a[1], &m.epoch] {
                bytes(&mut self.c[DEFS], b);
            }
        }
    }
    #[inline]
    fn latest_pm(&mut self, name: &[u8]) -> Option<usize> {
        let slot = self.pm_hint.slot(name);
        if let Some(m) = self.s.markets.get(*slot as usize)
            && m.name == name
        {
            return Some(*slot as usize);
        }
        let i = *self.last_pm.get(name)?;
        *slot = i as u32;
        Some(i)
    }
    fn bba(&mut self, name: &[u8], mut s: Scan<'_>) -> Option<u8> {
        let i = self.latest_pm(name)?;
        let m = &self.s.markets[i];
        let spaced = s.p.get(s.i + 1) == Some(&b' ');
        s.lit(if spaced {
            b", \"asset_id\":\""
        } else {
            b",\"asset_id\":\""
        })?;
        let asset = s.text()?;
        let side = (asset != m.a[0]) as usize;
        if side == 1 && asset != m.a[1] {
            return None;
        }
        s.lit(if spaced {
            b", \"best_bid\":\""
        } else {
            b",\"best_bid\":\""
        })?;
        let bid = s.price()?;
        s.lit(if spaced {
            b", \"best_ask\":\""
        } else {
            b",\"best_ask\":\""
        })?;
        let ask = s.price()?;
        s.lit(if spaced {
            b", \"spread\":\""
        } else {
            b",\"spread\":\""
        })?;
        if s.price()? != ask.saturating_sub(bid) {
            return None;
        }
        s.lit(if spaced {
            b", \"timestamp\":\""
        } else {
            b",\"timestamp\":\""
        })?;
        let t = s.int()?;
        s.end(if spaced {
            b"\", \"event_type\":\"best_bid_ask\"}"
        } else {
            b"\",\"event_type\":\"best_bid_ask\"}"
        })?;
        put(&mut self.c[MARKET], i as u64);
        puti(&mut self.c[TS], t.wrapping_sub(self.s.ts) as i64);
        self.s.ts = t;
        self.c[BEST].extend_from_slice(&bid.to_le_bytes());
        self.c[BEST].extend_from_slice(&ask.to_le_bytes());
        Some(3 + side as u8 + 2 * spaced as u8)
    }
    // Check separators, IDs, numeric spellings and the full suffix before committing.
    // Unknown layouts follow add()'s verbatim path without updating the stream state.
    fn pm(&mut self, p: &[u8]) -> Option<u8> {
        let mut s = Scan { p, i: 0 };
        s.lit(b"{\"market\":\"")?;
        let name = s.text()?;
        if s.lit(b",\"price_changes\":[").is_none() {
            return self.bba(name, s);
        }
        self.ch.clear();
        let mut a: [&[u8]; 2] = [b"", b""];
        let mut epoch = None;
        loop {
            s.lit(b"{\"asset_id\":\"")?;
            let id = s.text()?;
            if id.is_empty() || self.ch.len() == 255 {
                return None;
            }
            let second = if a[0] == id || a[0].is_empty() {
                a[0] = id;
                false
            } else if a[1] == id || a[1].is_empty() {
                a[1] = id;
                true
            } else {
                return None;
            };
            s.lit(b",\"price\":\"")?;
            let price = s.price()?;
            s.lit(b",\"size\":\"")?;
            let size = s.num()?;
            s.lit(b",\"side\":\"")?;
            let sell = s.lit(b"SELL\"").is_some();
            if !sell {
                s.lit(b"BUY\"")?;
            }
            s.lit(b",\"hash\":\"\",\"best_bid\":\"")?;
            let bb = s.price()?;
            s.lit(b",\"best_ask\":\"")?;
            let ba = s.price()?;
            s.lit(b",\"epoch\":\"")?;
            let cur = s.text()?;
            if *epoch.get_or_insert(cur) != cur {
                return None;
            }
            s.lit(b",\"seq\":")?;
            let seq = s.int()?;
            s.lit(b"}")?;
            self.ch.push(Change {
                second,
                price,
                size,
                sell,
                best: (bb, ba),
                seq,
            });
            if s.lit(b",").is_none() {
                s.lit(b"],\"timestamp\":\"")?;
                break;
            }
        }
        let ts = s.int()?;
        s.end(b"\",\"event_type\":\"price_change\"}")?;
        let known = self.s.markets.len();
        let epoch = epoch?;
        let i = match self.latest_pm(name) {
            Some(i) if self.s.markets[i].epoch == epoch => i as u32,
            _ => self.market(name, epoch, (!a[1].is_empty()).then_some((a[0], a[1])))?,
        };
        let ids = &self.s.markets[i as usize].a;
        let flip = ids[0] != a[0];
        if (flip && ids[1] != a[0]) || (!a[1].is_empty() && ids[(!flip) as usize] != a[1]) {
            return None;
        }
        if flip {
            for c in &mut self.ch {
                c.second = !c.second;
            }
        }
        self.define(i, known);
        // Looking up an older epoch must not change how subsequent quotes resolve.
        if known == i as usize {
            self.last_pm.insert(name.to_vec(), i as usize);
            *self.pm_hint.slot(name) = i;
        }
        let c = &mut self.c;
        let m = &mut self.s.markets[i as usize];
        put(&mut c[MARKET], i as u64);
        puti(&mut c[TS], ts.wrapping_sub(self.s.ts) as i64);
        self.s.ts = ts;
        c[COUNT].push(self.ch.len() as u8);
        let mut prev: Option<Change> = None;
        for x in &self.ch {
            if let Some(q) = prev {
                let q = q.mirror();
                if q == *x {
                    c[FLAGS].push(MIRROR);
                    m.best[x.second as usize] = x.best;
                    prev = None;
                    continue;
                }
            }
            let mut f = 0;
            if x.sell {
                f |= SELL;
            }
            if x.second {
                f |= SECOND;
            }
            if m.best[x.second as usize] == x.best {
                f |= SAME_BEST
            } else {
                c[BEST].extend_from_slice(&x.best.0.to_le_bytes());
                c[BEST].extend_from_slice(&x.best.1.to_le_bytes());
                m.best[x.second as usize] = x.best;
            }
            if Some(x.seq) == m.seq.checked_add(1) {
                f |= NEXT_SEQ
            } else {
                puti(&mut c[SEQ], x.seq.wrapping_sub(m.seq) as i64);
            }
            m.seq = x.seq;
            c[FLAGS].push(f);
            c[PRICE].extend_from_slice(&x.price.to_le_bytes());
            put(&mut c[SIZE], x.size.m);
            c[DECIMALS].push(x.size.d);
            prev = Some(*x);
        }
        Some(1)
    }
    fn kalshi(&mut self, p: &[u8]) -> Option<u8> {
        let mut s = Scan { p, i: 0 };
        s.lit(b"{\"type\":\"orderbook_delta\",\"sid\":")?;
        let sid = s.int()?;
        s.lit(b",\"seq\":")?;
        let seq = s.int()?;
        s.lit(b",\"msg\":{\"market_ticker\":\"")?;
        let name = s.text()?;
        s.lit(b",\"market_id\":\"")?;
        let id = s.text()?;
        s.lit(b",\"clock\":")?;
        let clock = s.int()?;
        s.lit(b",\"price_dollars\":\"")?;
        let n = s.num()?;
        if n.d != 4 || n.m > 10_000 {
            return None;
        }
        let price = n.m as u16;
        s.lit(b",\"delta_fp\":\"")?;
        let neg = s.lit(b"-").is_some();
        let size = s.num()?;
        s.lit(b",\"side\":\"")?;
        let yes = s.lit(b"yes\"").is_some();
        if !yes {
            s.lit(b"no\"")?;
        }
        s.lit(b",\"ts\":\"")?;
        let stamp = s.text()?;
        s.lit(b",\"ts_ms\":")?;
        let ts = s.int()?;
        s.lit(b"},\"sending_ts_ms\":")?;
        let sent = s.int()?;
        if sid > 255 || ts >= YEAR_10000_MS {
            return None;
        }
        s.end(b"}\n")?;
        if self.stamp_ms != Some(ts) {
            self.scratch.clear();
            civil(&mut self.scratch, ts);
            self.stamp_ms = Some(ts);
        }
        if self.scratch != stamp {
            return None;
        }
        let known = self.s.markets.len();
        // Market IDs often share prefixes. The tail of the market ID spreads these hints better.
        let key = &id[id.len().saturating_sub(8)..];
        let hint = *self.k_hint.slot(key);
        let i = match self.s.markets.get(hint as usize) {
            Some(m) if m.name == name && m.epoch == id => hint,
            _ => {
                let i = self.market(name, id, Some((b"", b"")))?;
                if !self.s.markets[i as usize].a[0].is_empty() {
                    return None;
                }
                *self.k_hint.slot(key) = i;
                i
            }
        };
        self.define(i, known);
        let c = &mut self.c;
        let last = self.s.sids.entry(sid).or_default();
        let mut f = 0;
        if neg {
            f |= SELL
        }
        if yes {
            f |= SECOND
        }
        if Some(seq) == last.checked_add(1) {
            f |= NEXT_SEQ
        } else {
            puti(&mut c[SEQ], seq.wrapping_sub(*last) as i64)
        }
        *last = seq;
        put(&mut c[MARKET], i as u64);
        c[COUNT].push(sid as u8);
        c[FLAGS].push(f);
        c[PRICE].extend_from_slice(&price.to_le_bytes());
        put(&mut c[SIZE], size.m);
        c[DECIMALS].push(size.d);
        puti(&mut c[TS], ts.wrapping_sub(self.s.ts) as i64);
        self.s.ts = ts;
        puti(&mut c[BEST], sent.wrapping_sub(ts) as i64);
        puti(&mut c[CLOCK], clock.wrapping_sub(self.s.clock) as i64);
        self.s.clock = clock;
        Some(2)
    }
}

/// Writes one independent, versioned chunk. A failed operation invalidates the writer.
pub struct ChunkWriter<W> {
    out: Option<W>,
    packer: Packer,
    compressor: zstd::bulk::Compressor<'static>,
}

impl<W: Write> ChunkWriter<W> {
    pub fn new(mut out: W) -> Result<Self> {
        let mut compressor = zstd::bulk::Compressor::new(3)?;
        compressor.set_parameter(zstd::zstd_safe::CParameter::ChecksumFlag(true))?;
        out.write_all(MAGIC)?;
        Ok(Self {
            out: Some(out),
            packer: Packer::default(),
            compressor,
        })
    }

    /// Keep a full envelope in observation order. Flush after crossing the block target.
    pub fn push(&mut self, frame: Frame<'_>) -> Result<()> {
        ensure!(self.out.is_some(), "failed chunk writer");
        let fields = [
            frame.venue,
            frame.recording_id,
            frame.frame_type,
            frame.direction,
            match frame.receipt {
                Receipt::Managed {
                    shard_id: Some(shard),
                    ..
                } => shard,
                _ => "",
            },
        ];
        if frame.payload_raw.len() > MAX_PAYLOAD || fields.iter().any(|f| f.len() > MAX_FIELD) {
            self.out = None;
            bail!("frame exceeds compact format limits");
        }
        self.packer.add(frame);
        if self.packer.c.iter().map(Vec::len).sum::<usize>() >= BLOCK_TARGET {
            self.flush_block()?;
        }
        Ok(())
    }

    /// Compression boundary only. The caller chooses when to synchronize its file.
    pub fn flush_block(&mut self) -> Result<()> {
        let mut out = self.out.take().context("failed chunk writer")?;
        if !self.packer.c[KIND].is_empty() {
            for column in &mut self.packer.c {
                let compressed = self.compressor.compress(column)?;
                out.write_all(&u32::try_from(column.len())?.to_le_bytes())?;
                out.write_all(&u32::try_from(compressed.len())?.to_le_bytes())?;
                out.write_all(&compressed)?;
                column.clear();
            }
        }
        out.flush()?;
        self.out = Some(out);
        Ok(())
    }

    /// The empty kind column marks clean termination. EOF alone is incomplete.
    pub fn finish(mut self) -> Result<W> {
        self.flush_block()?;
        let mut out = self.out.context("failed chunk writer")?;
        out.write_all(&0u32.to_le_bytes())?;
        out.flush()?;
        Ok(out)
    }
}

#[derive(Default)]
struct Column {
    data: Vec<u8>,
    pos: usize,
}
impl Column {
    fn take(&mut self, len: usize) -> Result<&[u8]> {
        let (bytes, _) = self.data[self.pos..]
            .split_at_checked(len)
            .context("short column")?;
        self.pos += len;
        Ok(bytes)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn price(&mut self) -> Result<u16> {
        let p = u16::from_le_bytes(self.take(2)?.try_into()?);
        ensure!(p <= 10_000, "invalid price");
        Ok(p)
    }
    fn get(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            ensure!(shift < 63 || b <= 1, "varint overflow");
            value |= u64::from(b & 127) << shift;
            if b < 128 {
                ensure!(shift == 0 || b != 0, "overlong varint");
                return Ok(value);
            }
        }
        bail!("invalid varint")
    }
    // Deltas are modular so that clocks can step back and u64 endpoints round-trip.
    fn delta(&mut self, base: u64) -> Result<u64> {
        let x = self.get()?;
        Ok(base.wrapping_add((x >> 1) ^ (0u64.wrapping_sub(x & 1))))
    }
    fn sequence(&mut self, last: u64, flags: u8) -> Result<u64> {
        if flags & NEXT_SEQ != 0 {
            last.checked_add(1).context("sequence overflow")
        } else {
            self.delta(last)
        }
    }
    fn bytes(&mut self, limit: usize) -> Result<&[u8]> {
        let n = usize::try_from(self.get()?)?;
        ensure!(n <= limit, "oversized field");
        self.take(n)
    }
    fn id(&mut self) -> Result<Vec<u8>> {
        Ok(self.bytes(MAX_ID)?.to_owned())
    }
    // Save ranges so all strings can borrow the same column after advancing it.
    fn field(&mut self) -> Result<std::ops::Range<usize>> {
        let n = self.bytes(MAX_FIELD)?.len();
        Ok(self.pos - n..self.pos)
    }
}

type Columns = [Column; COLS];

fn size(c: &mut Columns) -> Result<Num> {
    let d = c[DECIMALS].byte()?;
    ensure!(d <= 19, "invalid decimal scale");
    Ok(Num {
        m: c[SIZE].get()?,
        d,
    })
}

fn changes(c: &mut Columns, m: &mut Market, ch: &mut Vec<Change>) -> Result<()> {
    let n = c[COUNT].byte()?;
    ensure!(n > 0, "empty change group");
    ch.clear();
    let mut can_mirror = false;
    for _ in 0..n {
        let flags = c[FLAGS].byte()?;
        let x = if flags == MIRROR {
            ensure!(can_mirror, "unpaired mirror");
            ch.last().context("missing mirror source")?.mirror()
        } else {
            ensure!(
                flags & !(SECOND | SELL | SAME_BEST | NEXT_SEQ) == 0,
                "invalid change flags"
            );
            let second = flags & SECOND != 0;
            let best = if flags & SAME_BEST != 0 {
                m.best[second as usize]
            } else {
                (c[BEST].price()?, c[BEST].price()?)
            };
            Change {
                second,
                price: c[PRICE].price()?,
                size: size(c)?,
                sell: flags & SELL != 0,
                best,
                seq: c[SEQ].sequence(m.seq, flags)?,
            }
        };
        m.best[x.second as usize] = x.best;
        m.seq = x.seq;
        can_mirror = flags != MIRROR;
        ch.push(x);
    }
    Ok(())
}

impl State {
    fn payload(&mut self, c: &mut Columns, out: &mut Vec<u8>, ch: &mut Vec<Change>) -> Result<()> {
        out.clear();
        let kind = c[KIND].byte()?;
        if kind == 0 {
            let len = usize::try_from(c[RAWLEN].get()?)?;
            ensure!(len <= MAX_PAYLOAD, "oversized payload");
            out.extend_from_slice(c[RAW].take(len)?);
            return Ok(());
        }
        ensure!(kind <= 6, "unknown frame kind");
        let i = usize::try_from(c[MARKET].get()?)?;
        if i == self.markets.len() && kind <= 2 {
            let defs = &mut c[DEFS];
            let m = Market {
                name: defs.id()?,
                a: [defs.id()?, defs.id()?],
                epoch: defs.id()?,
                ..Default::default()
            };
            ensure!(m.a[0].is_empty() == m.a[1].is_empty(), "incomplete market");
            self.markets.push(m);
        }
        let m = self.markets.get_mut(i).context("unknown market")?;
        ensure!(m.a[0].is_empty() == (kind == 2), "wrong market type");
        self.ts = c[TS].delta(self.ts)?;
        match kind {
            1 => {
                changes(c, m, ch)?;
                render_pm(out, m, ch, self.ts);
            }
            2 => {
                let sid = u64::from(c[COUNT].byte()?);
                let flags = c[FLAGS].byte()?;
                ensure!(
                    flags & !(SELL | SECOND | NEXT_SEQ) == 0 && self.ts < YEAR_10000_MS,
                    "invalid delta"
                );
                let last = self.sids.entry(sid).or_default();
                *last = c[SEQ].sequence(*last, flags)?;
                self.clock = c[CLOCK].delta(self.clock)?;
                let delta = Delta {
                    sid,
                    seq: *last,
                    clock: self.clock,
                    price: c[PRICE].price()?,
                    neg: flags & SELL != 0,
                    size: size(c)?,
                    yes: flags & SECOND != 0,
                    ts: self.ts,
                    sent: c[BEST].delta(self.ts)?,
                };
                render_k(out, m, &delta);
            }
            _ => render_bba(
                out,
                m,
                self.ts,
                usize::from((kind - 3) % 2),
                kind >= 5,
                c[BEST].price()?,
                c[BEST].price()?,
            ),
        }
        Ok(())
    }
}

fn read_length(r: &mut impl Read) -> Result<usize> {
    let mut b = [0; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b) as usize)
}

/// Streaming adapter for consumers of JSONL frame envelopes. Construction
/// validates the version. Read to EOF to validate the final block and trailer.
pub struct ChunkReader<R> {
    input: R,
    v1: bool,
    utc: Vec<u8>,
    state: State,
    columns: Columns,
    payload: Vec<u8>,
    changes: Vec<Change>,
    line: Vec<u8>,
    offset: usize,
    done: bool,
    decompressor: zstd::bulk::Decompressor<'static>,
}

impl<R: Read> ChunkReader<R> {
    pub fn new(mut input: R) -> Result<Self> {
        let mut magic = [0; 8];
        input.read_exact(&mut magic)?;
        let v1 = &magic == MAGIC_V1;
        ensure!(v1 || &magic == MAGIC, "unknown compact capture version");
        Ok(Self {
            input,
            v1,
            utc: Vec::new(),
            state: State::default(),
            columns: Default::default(),
            payload: vec![],
            changes: vec![],
            line: vec![],
            offset: 0,
            done: false,
            decompressor: zstd::bulk::Decompressor::new()?,
        })
    }

    fn next_block(&mut self) -> Result<bool> {
        let mut total = 0;
        for (i, col) in self.columns.iter_mut().enumerate() {
            ensure!(col.pos == col.data.len(), "unused data in column {i}");
            let len = read_length(&mut self.input)?;
            if i == KIND && len == 0 {
                ensure!(
                    self.columns.iter().all(|c| c.pos == c.data.len()),
                    "trailing column data"
                );
                ensure!(self.input.read(&mut [0])? == 0, "trailing chunk data");
                self.done = true;
                return Ok(false);
            }
            ensure!(len <= MAX_BLOCK - total, "oversized block");
            total += len;
            let zlen = read_length(&mut self.input)?;
            ensure!(
                zlen > 0 && zlen <= zstd::zstd_safe::compress_bound(len),
                "invalid column length"
            );
            let mut compressed = vec![0; zlen];
            self.input.read_exact(&mut compressed)?;
            ensure!(
                zstd::zstd_safe::find_frame_compressed_size(&compressed).ok() == Some(zlen),
                "invalid compressed frame"
            );
            col.data = self.decompressor.decompress(&compressed, len)?;
            ensure!(col.data.len() == len, "column length mismatch");
            col.pos = 0;
        }
        Ok(true)
    }

    fn next_line(&mut self) -> Result<bool> {
        if self.columns[KIND].pos == self.columns[KIND].data.len() && !self.next_block()? {
            return Ok(false);
        }
        let c = &mut self.columns;
        let s = &mut self.state;
        s.payload(c, &mut self.payload, &mut self.changes)?;
        s.recv = c[RECV].delta(s.recv)?;
        let meta = &mut c[META];
        let venue = meta.field()?;
        let recording_id = meta.field()?;
        let legacy_utc = self.v1.then(|| meta.field()).transpose()?;
        let frame_type = meta.field()?;
        let direction = meta.field()?;
        let generation = meta.get()?;
        s.sequence = meta.delta(s.sequence)?;
        let tag = meta.byte()?;
        ensure!(
            tag <= 2 || (!self.v1 && tag == 3),
            "invalid observation type"
        );
        let shard = (tag == 2).then(|| meta.field()).transpose()?;
        // v1 stored a literal UTC string for every observation and only
        // advanced the wall column for managed observations.
        if !self.v1 || tag != 0 {
            s.wall = c[WALL].delta(s.wall)?;
        }
        let text = |range: std::ops::Range<usize>| std::str::from_utf8(&c[META].data[range]);
        let received_utc = match legacy_utc {
            Some(range) => text(range)?,
            None => {
                receipt_utc(&mut self.utc, s.wall, tag == 0);
                std::str::from_utf8(&self.utc)?
            }
        };
        let managed = if matches!(tag, 1 | 2) {
            Some(Managed {
                shard_id: shard.map(text).transpose()?,
                recv_ts_ns: s.wall,
            })
        } else {
            None
        };
        let venue = text(venue)?;
        let envelope = Envelope {
            schema: format!("{venue}.public_raw_frame.v1"),
            venue,
            recording_id: text(recording_id)?,
            received_utc,
            frame_type: text(frame_type)?,
            direction: text(direction)?,
            connection_generation: generation,
            received_monotonic_ns: s.recv,
            local_frame_seq: s.sequence,
            payload_raw: std::str::from_utf8(&self.payload)?,
            managed,
        };
        self.line.clear();
        serde_json::to_writer(&mut self.line, &envelope)?;
        self.line.push(b'\n');
        self.offset = 0;
        Ok(true)
    }
}

impl<R: Read> Read for ChunkReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.done {
            return Ok(0);
        }
        if self.offset == self.line.len() {
            match self.next_line() {
                Ok(true) => {}
                Ok(false) => return Ok(0),
                Err(err) => {
                    self.done = true;
                    return Err(io::Error::new(io::ErrorKind::InvalidData, err));
                }
            }
        }
        let n = buf.len().min(self.line.len() - self.offset);
        buf[..n].copy_from_slice(&self.line[self.offset..self.offset + n]);
        self.offset += n;
        Ok(n)
    }
}
