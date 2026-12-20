//! Time as Unix milliseconds (UTC), clocks, and civil-date arithmetic.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// An instant as milliseconds since 1970-01-01T00:00:00Z.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct UnixMillis(pub i64);

impl UnixMillis {
    /// Add milliseconds, saturating at the numeric bounds.
    pub fn plus_millis(self, ms: i64) -> Self {
        Self(self.0.saturating_add(ms))
    }

    /// Format as RFC 3339 in UTC with millisecond precision, e.g.
    /// `2026-12-18T08:00:00.000Z`.
    pub fn to_rfc3339(self) -> String {
        let secs = self.0.div_euclid(1000);
        let ms = self.0.rem_euclid(1000);
        let days = secs.div_euclid(86_400);
        let sod = secs.rem_euclid(86_400);
        let (y, m, d) = civil_from_days(days);
        format!(
            "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{ms:03}Z",
            sod / 3600,
            (sod % 3600) / 60,
            sod % 60
        )
    }
}

impl fmt::Display for UnixMillis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

/// A source of the current time. Production code uses [`SystemClock`];
/// tests use [`ManualClock`] to control time.
pub trait Clock: Send + Sync {
    /// The current instant.
    fn now(&self) -> UnixMillis;
}

/// The operating system's wall clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> UnixMillis {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        UnixMillis(ms)
    }
}

/// A clock that only moves when told to. Clones share the same time.
#[derive(Debug, Clone, Default)]
pub struct ManualClock(Arc<AtomicI64>);

impl ManualClock {
    /// A clock set to `start`.
    pub fn new(start: UnixMillis) -> Self {
        Self(Arc::new(AtomicI64::new(start.0)))
    }

    /// Set the current time.
    pub fn set(&self, t: UnixMillis) {
        self.0.store(t.0, Ordering::SeqCst);
    }

    /// Move the clock forward by `ms` milliseconds.
    pub fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> UnixMillis {
        UnixMillis(self.0.load(Ordering::SeqCst))
    }
}

/// Days since 1970-01-01 for a proleptic Gregorian date.
///
/// Returns `None` if `month` is not 1–12, `day` is not 1–31, or the result
/// does not fit in an `i64`. Days past the end of a month roll over (e.g.
/// February 30 is March 1 or 2); callers that need strict dates check that.
///
/// Standard era-based arithmetic: a 400-year era has 146 097 days, and
/// shifting the year to start in March puts the leap day last.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let m = i64::from(month);
    let d = i64::from(day);
    let y = if m <= 2 { year.checked_sub(1)? } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400); // [0, 399]
    let mp = (m + 9) % 12; // March = 0
    let doy = (153 * mp + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era.checked_mul(146_097)?
        .checked_add(doe)?
        .checked_sub(719_468)
}

/// Proleptic Gregorian `(year, month, day)` for days since 1970-01-01.
///
/// `days` is clamped to ±2^50 (far beyond any `UnixMillis`), so the
/// arithmetic cannot overflow.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    const LIMIT: i64 = 1 << 50;
    let z = days.clamp(-LIMIT, LIMIT) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097); // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = yoe + era * 400 + i64::from(m <= 2);
    // Both values are within u32 range by construction.
    (y, m as u32, d as u32)
}

/// A calendar date or an instant read from a timestamp string (RF-102).
///
/// Used for `start_date` in a pipeline: a bare date is midnight in the
/// schedule's timezone, decided where the timezone is known; an RFC 3339
/// date-time carries its own offset and is an exact instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedTimestamp {
    /// `YYYY-MM-DD`.
    Date {
        /// Year.
        year: i64,
        /// Month, 1–12.
        month: u32,
        /// Day of month, 1–31.
        day: u32,
    },
    /// A date with a time and an explicit `Z` or `±HH:MM` offset.
    Instant(UnixMillis),
}

impl fmt::Display for ParsedTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Date { year, month, day } => {
                write!(f, "date:{year:04}-{month:02}-{day:02}")
            }
            Self::Instant(t) => write!(f, "{t}"),
        }
    }
}

/// Parse `YYYY-MM-DD`, or an RFC 3339 date-time with seconds and an explicit
/// `Z` or `±HH:MM` offset. A date-time without an offset is refused: it is
/// ambiguous across a clock change. Fractions beyond milliseconds are
/// truncated. Nothing else is accepted.
pub fn parse_timestamp(s: &str) -> Option<ParsedTimestamp> {
    let b = s.as_bytes();
    if b.len() < 10 {
        return None;
    }
    let num = |from: usize, len: usize| -> Option<i64> {
        let part = b.get(from..from + len)?;
        if !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        part.iter().try_fold(0i64, |acc, d| {
            acc.checked_mul(10)?.checked_add(i64::from(d - b'0'))
        })
    };
    let year = num(0, 4)?;
    if b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let month = u32::try_from(num(5, 2)?).ok()?;
    let day = u32::try_from(num(8, 2)?).ok()?;
    let days = days_from_civil(year, month, day)?;
    if civil_from_days(days) != (year, month, day) {
        return None;
    }
    if b.len() == 10 {
        return Some(ParsedTimestamp::Date { year, month, day });
    }
    if b[10] != b'T' || b.len() < 19 {
        return None;
    }
    let hour = num(11, 2)?;
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let minute = num(14, 2)?;
    let second = num(17, 2)?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut at = 19;
    let mut millis = 0i64;
    if b.get(at) == Some(&b'.') {
        at += 1;
        let start = at;
        while b.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        let digits = at - start;
        if digits == 0 {
            return None;
        }
        // Milliseconds: the first three digits, padded.
        let mut value = 0i64;
        for i in 0..3 {
            let d = if i < digits { b[start + i] - b'0' } else { 0 };
            value = value * 10 + i64::from(d);
        }
        millis = value;
    }
    let offset = match b.get(at) {
        Some(b'Z') | Some(b'z') if at + 1 == b.len() => 0i64,
        Some(sign @ (b'+' | b'-')) if at + 6 == b.len() => {
            let hour = num(at + 1, 2)?;
            let minute = num(at + 4, 2)?;
            if b[at + 3] != b':' || hour > 23 || minute > 59 {
                return None;
            }
            let value = hour * 3600 + minute * 60;
            if *sign == b'+' { value } else { -value }
        }
        _ => return None,
    };
    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + minute * 60 + second)?
        .checked_sub(offset)?;
    Some(ParsedTimestamp::Instant(UnixMillis(
        secs.checked_mul(1000)?.checked_add(millis)?,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_round_trip_over_a_wide_range() {
        for days in (-800_000..800_000).step_by(37) {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), Some(days), "{y}-{m}-{d}");
        }
        assert_eq!(days_from_civil(1970, 1, 1), Some(0));
        assert_eq!(days_from_civil(2000, 3, 1), Some(11_017));
        assert_eq!(days_from_civil(2000, 0, 1), None);
        assert_eq!(days_from_civil(2000, 13, 1), None);
        assert_eq!(days_from_civil(2000, 1, 0), None);
        assert_eq!(days_from_civil(i64::MAX, 6, 1), None);
        assert_eq!(days_from_civil(i64::MIN, 1, 1), None);
        let _ = civil_from_days(i64::MAX);
        let _ = civil_from_days(i64::MIN);
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(
            days_from_civil(2024, 2, 29).map(|d| d + 1),
            days_from_civil(2024, 3, 1)
        );
    }

    #[test]
    fn rfc3339_formatting() {
        assert_eq!(UnixMillis(0).to_rfc3339(), "1970-01-01T00:00:00.000Z");
        assert_eq!(UnixMillis(-1).to_rfc3339(), "1969-12-31T23:59:59.999Z");
        assert_eq!(
            UnixMillis(1_766_044_800_123).to_rfc3339(),
            "2025-12-18T08:00:00.123Z"
        );
    }

    #[test]
    fn manual_clock_is_shared_between_clones() {
        let c = ManualClock::new(UnixMillis(10));
        let c2 = c.clone();
        c.advance(5);
        assert_eq!(c2.now(), UnixMillis(15));
        c2.set(UnixMillis(1));
        assert_eq!(c.now(), UnixMillis(1));
    }

    #[test]
    fn timestamp_parsing() {
        assert_eq!(
            parse_timestamp("2026-12-18").map(|t| t.to_string()),
            Some("date:2026-12-18".to_owned())
        );
        assert_eq!(
            parse_timestamp("2026-12-18T01:02:03Z"),
            Some(ParsedTimestamp::Instant(UnixMillis(1_797_555_723_000)))
        );
        assert_eq!(
            parse_timestamp("2026-12-18T08:02:03.5+07:00"),
            Some(ParsedTimestamp::Instant(UnixMillis(1_797_555_723_500)))
        );
        assert_eq!(
            parse_timestamp("2026-12-17T20:02:03-05:00"),
            Some(ParsedTimestamp::Instant(UnixMillis(1_797_555_723_000)))
        );
        for bad in [
            "",
            "2026-12-18T01:02:03",
            "2026-12-18 01:02:03Z",
            "2026-02-30",
            "2026-13-01",
            "2026-1-1",
            "2026-12-18T24:00:00Z",
            "2026-12-18T01:60:00Z",
            "2026-12-18T01:02:60Z",
            "2026-12-18T01:02:03+24:00",
            "2026-12-18T01:02:03+07",
            "2026-12-18T01:02:03.Z",
            "2026-12-18T01:02:03Z ",
            "2026-12-18T01:02:03+0700",
        ] {
            assert_eq!(parse_timestamp(bad), None, "{bad:?}");
        }
        assert_eq!(
            parse_timestamp("2024-02-29").map(|t| t.to_string()),
            Some("date:2024-02-29".to_owned())
        );
        assert_eq!(parse_timestamp("2025-02-29"), None);
    }
}
