//! Exact decimal parsing to micro-units (scale 6) and UTC timestamp parsing.

use std::fmt;

use serde_json::Value;

pub const MICRO_SCALE: i64 = 1_000_000;
/// Maximum exact unscaled magnitude for Arrow/Parquet `Decimal(18, 6)` (`10^18 - 1`).
pub const MAX_DECIMAL18_SCALED: i128 = 999_999_999_999_999_999;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParseError {
    Invalid,
    PrecisionExceeded,
    OutOfRange,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid => f.write_str("invalid numeric or timestamp syntax"),
            Self::PrecisionExceeded => f.write_str("decimal exceeds 6 fractional digits"),
            Self::OutOfRange => f.write_str("value outside allowed range"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Fail-closed parser into exact micro-units (`value * 10^6`) fitting `Decimal(18, 6)`.
///
/// Returns:
/// - `Ok(None)` when the JSON value is absent, `null`, or `""`.
/// - `Ok(Some(micro))` when the value has at most 6 non-zero fractional digits
///   and `|micro| <= 10^18 - 1` (exact `Decimal(18, 6)` on physical `INT64`).
/// - `Err(ParseError::PrecisionExceeded)` when >6 non-zero fractional digits exist.
/// - `Err(ParseError::OutOfRange)` when magnitude exceeds `Decimal(18, 6)`.
/// - `Err(ParseError::Invalid)` for non-numeric or malformed input.
pub fn parse_micro_exact(value: Option<&Value>) -> Result<Option<i64>, ParseError> {
    let Some(val) = value else {
        return Ok(None);
    };
    let text = match val {
        Value::Null => return Ok(None),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            trimmed
        }
        // With `serde_json/arbitrary_precision`, `Number::as_str()` returns the exact wire token.
        Value::Number(n) => n.as_str(),
        _ => return Err(ParseError::Invalid),
    };
    parse_decimal_str_micro(text).map(Some)
}

/// Fail-closed probability parser (`0 <= price <= 1`, exact to 6 fractional digits).
pub fn parse_probability_micro_exact(value: Option<&Value>) -> Result<Option<i64>, ParseError> {
    match parse_micro_exact(value)? {
        None => Ok(None),
        Some(v) if (0..=MICRO_SCALE).contains(&v) => Ok(Some(v)),
        Some(_) => Err(ParseError::OutOfRange),
    }
}

/// Exact decimal string (including optional scientific notation `e`/`E`) -> `value * 10^6`.
pub fn parse_decimal_str_micro(text: &str) -> Result<i64, ParseError> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Err(ParseError::Invalid);
    }
    let mut i = 0usize;
    let neg = match bytes[0] {
        b'-' => {
            i = 1;
            true
        }
        b'+' => {
            i = 1;
            false
        }
        _ => false,
    };
    if i >= bytes.len() {
        return Err(ParseError::Invalid);
    }

    let mut coeff: i128 = 0;
    let mut saw_digit = false;
    let mut frac_digits: i32 = 0;
    let mut in_frac = false;
    let mut overflowed_coeff = false;

    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_digit() {
            saw_digit = true;
            let d = (c - b'0') as i128;
            if coeff != 0 || d != 0 {
                if let Some(next) = coeff.checked_mul(10).and_then(|x| x.checked_add(d)) {
                    coeff = next;
                } else {
                    // Distinguish >6 fractional digits from integer overflow after reading exponent.
                    overflowed_coeff = true;
                }
            }
            if in_frac {
                frac_digits = frac_digits.checked_add(1).ok_or(ParseError::OutOfRange)?;
            }
            i += 1;
        } else if c == b'.' && !in_frac {
            in_frac = true;
            i += 1;
        } else if c == b'e' || c == b'E' {
            i += 1;
            break;
        } else {
            return Err(ParseError::Invalid);
        }
    }
    if !saw_digit {
        return Err(ParseError::Invalid);
    }

    let mut exp: i32 = 0;
    if i < bytes.len() {
        let exp_str = &text[i..];
        if exp_str.is_empty() || !exp_str.is_ascii() {
            return Err(ParseError::Invalid);
        }
        exp = exp_str.parse::<i32>().map_err(|_| ParseError::Invalid)?;
    } else if text.ends_with('e') || text.ends_with('E') {
        return Err(ParseError::Invalid);
    }

    if overflowed_coeff {
        // Very long fractional literal like 1.000...001 -> precision exceeded if negative net shift.
        let shift = exp.saturating_sub(frac_digits).saturating_add(6);
        return if shift < 0 {
            Err(ParseError::PrecisionExceeded)
        } else {
            Err(ParseError::OutOfRange)
        };
    }

    if coeff == 0 {
        return Ok(0);
    }

    let shift = exp
        .checked_sub(frac_digits)
        .and_then(|x| x.checked_add(6))
        .ok_or(ParseError::OutOfRange)?;

    let scaled: i128 = if shift >= 0 {
        if shift > 18 {
            return Err(ParseError::OutOfRange);
        }
        let mut val = coeff;
        for _ in 0..shift {
            val = val.checked_mul(10).ok_or(ParseError::OutOfRange)?;
        }
        val
    } else {
        let div_steps = shift.checked_neg().ok_or(ParseError::OutOfRange)?;
        let mut val = coeff;
        for _ in 0..div_steps {
            if val % 10 != 0 {
                return Err(ParseError::PrecisionExceeded);
            }
            val /= 10;
        }
        val
    };

    if scaled > MAX_DECIMAL18_SCALED {
        return Err(ParseError::OutOfRange);
    }

    let signed = if neg {
        scaled.checked_neg().ok_or(ParseError::OutOfRange)?
    } else {
        scaled
    };
    i64::try_from(signed).map_err(|_| ParseError::OutOfRange)
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parse an explicit-offset ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SS[.f...](Z|+HH|+HHMM|+HH:MM)`)
/// into Unix epoch nanoseconds, matching `pmkt.data.time.parse_utc_timestamp`.
pub fn parse_iso_utc_ns(text: &str) -> Result<i64, ParseError> {
    if !text.is_ascii() {
        return Err(ParseError::Invalid);
    }
    let b = text.as_bytes();
    if b.len() < 20 {
        return Err(ParseError::Invalid);
    }
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b'T' && b[10] != b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(ParseError::Invalid);
    }
    let parse_n = |start: usize, len: usize| -> Result<i64, ParseError> {
        let mut acc = 0i64;
        for &c in &b[start..start + len] {
            if !c.is_ascii_digit() {
                return Err(ParseError::Invalid);
            }
            acc = acc * 10 + (c - b'0') as i64;
        }
        Ok(acc)
    };
    let year = parse_n(0, 4)?;
    let month = parse_n(5, 2)?;
    let day = parse_n(8, 2)?;
    let hour = parse_n(11, 2)?;
    let minute = parse_n(14, 2)?;
    let second = parse_n(17, 2)?;
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return Err(ParseError::OutOfRange);
    }

    let mut pos = 19usize;
    let mut frac_ns = 0i64;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let mut mul = 100_000_000i64;
        let mut saw_frac = false;
        while pos < b.len() && b[pos].is_ascii_digit() {
            saw_frac = true;
            if mul > 0 {
                frac_ns += ((b[pos] - b'0') as i64) * mul;
                mul /= 10;
            }
            pos += 1;
        }
        if !saw_frac {
            return Err(ParseError::Invalid);
        }
    }

    let tz = &text[pos..];
    let offset_secs: i64 = if tz == "Z" || tz == "z" {
        0
    } else if tz.starts_with('+') || tz.starts_with('-') {
        let sign = if tz.starts_with('-') { -1 } else { 1 };
        let rest = &tz[1..];
        let (th, tm) = if rest.len() == 2 {
            (rest.parse::<i64>().map_err(|_| ParseError::Invalid)?, 0i64)
        } else if rest.len() == 4 {
            (
                rest[0..2].parse::<i64>().map_err(|_| ParseError::Invalid)?,
                rest[2..4].parse::<i64>().map_err(|_| ParseError::Invalid)?,
            )
        } else if rest.len() == 5 && rest.as_bytes()[2] == b':' {
            (
                rest[0..2].parse::<i64>().map_err(|_| ParseError::Invalid)?,
                rest[3..5].parse::<i64>().map_err(|_| ParseError::Invalid)?,
            )
        } else {
            return Err(ParseError::Invalid);
        };
        if th > 23 || tm > 59 {
            return Err(ParseError::OutOfRange);
        }
        sign * (th * 3600 + tm * 60)
    } else {
        return Err(ParseError::Invalid);
    };

    // Howard Hinnant civil-to-days formula.
    let y_adj = year - if month <= 2 { 1 } else { 0 };
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    let secs = days
        .checked_mul(86_400)
        .and_then(|s| s.checked_add(hour * 3600 + minute * 60 + second - offset_secs))
        .ok_or(ParseError::OutOfRange)?;
    secs.checked_mul(1_000_000_000)
        .and_then(|ns| ns.checked_add(frac_ns))
        .ok_or(ParseError::OutOfRange)
}

/// Parse an exchange millisecond timestamp (integer ms, numeric string ms, or ISO-8601 UTC string).
pub fn parse_exchange_ts_ms(value: Option<&Value>) -> Option<i64> {
    let val = value?;
    match val {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(ms) = trimmed.parse::<i64>() {
                return Some(ms);
            }
            parse_iso_utc_ns(trimmed).ok().map(|ns| ns / 1_000_000)
        }
        _ => None,
    }
}

/// Parse a Kalshi `ts` fallback field which may be an ISO-8601 UTC string (on book deltas)
/// or a Unix-seconds integer (on trades, e.g. `1793673277`), returning milliseconds.
pub fn parse_kalshi_ts_fallback_ms(value: Option<&Value>) -> Option<i64> {
    let val = value?;
    match val {
        Value::Number(n) => {
            let raw = n.as_i64()?;
            if raw.abs() < 100_000_000_000 {
                raw.checked_mul(1_000)
            } else {
                Some(raw)
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(raw) = trimmed.parse::<i64>() {
                return if raw.abs() < 100_000_000_000 {
                    raw.checked_mul(1_000)
                } else {
                    Some(raw)
                };
            }
            parse_iso_utc_ns(trimmed).ok().map(|ns| ns / 1_000_000)
        }
        _ => None,
    }
}
