//! Timezones from the system tz database (RF-006).
//!
//! Reads TZif files (RFC 8536, versions 1 to 4) including the POSIX TZ rule
//! in the footer, which gives offsets past the last listed transition.
//! Leap-second records are skipped: RustFlow uses Unix time, which has no
//! leap seconds. See `specs/RF-006-cron-and-manual-runs.md`.

use std::fmt;
use std::path::PathBuf;

use rustflow_core::{UnixMillis, civil_from_days, days_from_civil};

/// Largest TZif file read (real files are a few kilobytes).
const MAX_FILE_BYTES: u64 = 256 * 1024;
/// Largest UTC offset accepted, in seconds (real zones stay within ±15 h).
const MAX_OFFSET: i32 = 26 * 3600;
/// Largest rule time of day in a POSIX TZ footer, in seconds (RFC 8536).
const MAX_RULE_TIME: i32 = 167 * 3600;
const DAY: i64 = 86_400;

/// Why a timezone could not be loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TzError {
    /// The name is not a syntactically valid tz database name.
    InvalidName(String),
    /// No zone with this name exists in the tz database.
    NotFound(String),
    /// The zone file exists but could not be read.
    Io {
        /// Zone name.
        name: String,
        /// What went wrong.
        message: String,
    },
    /// The zone data is malformed.
    Invalid {
        /// Zone name.
        name: String,
        /// What is wrong.
        message: String,
    },
}

impl fmt::Display for TzError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName(n) => write!(f, "`{n}` is not a valid timezone name"),
            Self::NotFound(n) => write!(f, "unknown timezone `{n}`"),
            Self::Io { name, message } => write!(f, "reading timezone `{name}`: {message}"),
            Self::Invalid { name, message } => {
                write!(f, "timezone data for `{name}` is invalid: {message}")
            }
        }
    }
}

impl std::error::Error for TzError {}

/// A wall-clock time to the minute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalTime {
    /// Year.
    pub year: i64,
    /// Month, 1–12.
    pub month: u32,
    /// Day of month, 1–31.
    pub day: u32,
    /// Hour, 0–23.
    pub hour: u32,
    /// Minute, 0–59.
    pub minute: u32,
}

/// The instants a wall-clock time stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalResult {
    /// Exactly one instant.
    Single(UnixMillis),
    /// Two instants, earlier first (clocks were set back).
    Ambiguous(UnixMillis, UnixMillis),
    /// None: the time was skipped (clocks were set forward) or is not a
    /// real date.
    Nonexistent,
}

/// A loaded timezone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeZone {
    name: String,
    /// Transition instants, Unix seconds, strictly ascending.
    transitions: Vec<i64>,
    /// Type index of each transition.
    transition_types: Vec<u8>,
    /// UTC offset of each local time type, seconds east.
    offsets: Vec<i32>,
    /// Rule for instants after the last transition.
    rule: Option<PosixRule>,
}

impl TimeZone {
    /// UTC.
    pub fn utc() -> Self {
        Self {
            name: "UTC".to_owned(),
            transitions: Vec::new(),
            transition_types: Vec::new(),
            offsets: vec![0],
            rule: None,
        }
    }

    /// Load a zone by name from `$TZDIR` or `/usr/share/zoneinfo`. `UTC`
    /// needs no file. The name is checked before any file is opened.
    pub fn load(name: &str) -> Result<Self, TzError> {
        if name == "UTC" {
            return Ok(Self::utc());
        }
        if !rustflow_dag::valid_timezone_name(name) {
            return Err(TzError::InvalidName(name.to_owned()));
        }
        let dir = std::env::var_os("TZDIR")
            .filter(|d| !d.is_empty())
            .map_or_else(|| PathBuf::from("/usr/share/zoneinfo"), PathBuf::from);
        let path = dir.join(name);
        let io = |e: std::io::Error| match e.kind() {
            std::io::ErrorKind::NotFound => TzError::NotFound(name.to_owned()),
            _ => TzError::Io {
                name: name.to_owned(),
                message: e.to_string(),
            },
        };
        let meta = std::fs::metadata(&path).map_err(io)?;
        if !meta.is_file() {
            return Err(TzError::NotFound(name.to_owned()));
        }
        if meta.len() > MAX_FILE_BYTES {
            return Err(invalid(name, "file is too large"));
        }
        let data = std::fs::read(&path).map_err(io)?;
        Self::from_tzif(name, &data)
    }

    /// Parse TZif data.
    pub fn from_tzif(name: &str, data: &[u8]) -> Result<Self, TzError> {
        parse_tzif(name, data).map_err(|m| invalid(name, &m))
    }

    /// The zone's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// UTC offset at an instant, seconds east of UTC.
    pub fn offset_at(&self, t: UnixMillis) -> i32 {
        self.offset_at_secs(t.0.div_euclid(1000))
    }

    pub(crate) fn offset_at_secs(&self, secs: i64) -> i32 {
        let base = self.offsets.first().copied().unwrap_or(0);
        if self.transitions.is_empty() {
            return self.rule.as_ref().map_or(base, |r| r.offset_at(secs));
        }
        let idx = self.transitions.partition_point(|&x| x <= secs);
        if idx == 0 {
            return base;
        }
        if idx == self.transitions.len()
            && let Some(rule) = &self.rule
        {
            return rule.offset_at(secs);
        }
        let ty = self.transition_types.get(idx - 1).copied().unwrap_or(0);
        self.offsets.get(usize::from(ty)).copied().unwrap_or(base)
    }

    /// The wall-clock time at an instant, to the minute.
    pub fn to_local(&self, t: UnixMillis) -> LocalTime {
        let secs = t.0.div_euclid(1000);
        let local = secs.saturating_add(i64::from(self.offset_at_secs(secs)));
        let (year, month, day) = civil_from_days(local.div_euclid(DAY));
        let sod = local.rem_euclid(DAY);
        LocalTime {
            year,
            month,
            day,
            hour: (sod / 3600) as u32,
            minute: ((sod % 3600) / 60) as u32,
        }
    }

    /// The instants a wall-clock time stands for.
    pub fn resolve(&self, l: LocalTime) -> LocalResult {
        if l.hour > 23 || l.minute > 59 {
            return LocalResult::Nonexistent;
        }
        // `days_from_civil` only bounds the day to 1..=31, so a round trip
        // rejects dates such as February 30.
        let Some(days) = days_from_civil(l.year, l.month, l.day)
            .filter(|&d| civil_from_days(d) == (l.year, l.month, l.day))
        else {
            return LocalResult::Nonexistent;
        };
        let Some(local) = days
            .checked_mul(DAY)
            .and_then(|s| s.checked_add(i64::from(l.hour * 3600 + l.minute * 60)))
        else {
            return LocalResult::Nonexistent;
        };
        self.resolve_local_secs(local)
    }

    /// Resolve a wall-clock time given as seconds since 1970-01-01T00:00
    /// local time.
    pub(crate) fn resolve_local_secs(&self, local: i64) -> LocalResult {
        // Any offset in effect near `local` is the offset at one of these
        // instants unless two transitions fall within a day of each other.
        let mut found: Vec<i64> = Vec::with_capacity(3);
        for probe in [local.checked_sub(DAY), Some(local), local.checked_add(DAY)] {
            let Some(probe) = probe else { continue };
            let off = i64::from(self.offset_at_secs(probe));
            let Some(u) = local.checked_sub(off) else {
                continue;
            };
            if i64::from(self.offset_at_secs(u)) == off && !found.contains(&u) {
                found.push(u);
            }
        }
        // Instants that do not fit in milliseconds have no answer.
        let mut found: Vec<UnixMillis> = found
            .into_iter()
            .filter_map(|u| u.checked_mul(1000).map(UnixMillis))
            .collect();
        found.sort_unstable();
        match found.as_slice() {
            [] => LocalResult::Nonexistent,
            [one] => LocalResult::Single(*one),
            [first, .., last] => LocalResult::Ambiguous(*first, *last),
        }
    }
}

fn invalid(name: &str, message: &str) -> TzError {
    TzError::Invalid {
        name: name.to_owned(),
        message: message.to_owned(),
    }
}

// ------------------------------------------------------------------ TZif

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.data.len())
            .ok_or_else(|| "data is truncated".to_owned())?;
        let out = &self.data[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u32(&mut self) -> Result<u32, String> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn i32(&mut self) -> Result<i32, String> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn i64(&mut self) -> Result<i64, String> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(i64::from_be_bytes(a))
    }
}

struct Header {
    version: u8,
    isutcnt: usize,
    isstdcnt: usize,
    leapcnt: usize,
    timecnt: usize,
    typecnt: usize,
    charcnt: usize,
}

fn header(r: &mut Reader<'_>) -> Result<Header, String> {
    if r.take(4)? != b"TZif" {
        return Err("not a TZif file (bad magic)".to_owned());
    }
    let version = r.take(1)?[0];
    if !matches!(version, 0 | b'2' | b'3' | b'4') {
        return Err(format!("unsupported TZif version byte {version}"));
    }
    r.take(15)?;
    let mut counts = [0usize; 6];
    for c in &mut counts {
        *c = usize::try_from(r.u32()?).map_err(|_| "count is too large".to_owned())?;
    }
    let [isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt] = counts;
    if typecnt == 0 || charcnt == 0 {
        return Err("no local time types".to_owned());
    }
    if typecnt > 256 {
        return Err("more than 256 local time types".to_owned());
    }
    if (isutcnt != 0 && isutcnt != typecnt) || (isstdcnt != 0 && isstdcnt != typecnt) {
        return Err("indicator counts do not match the type count".to_owned());
    }
    Ok(Header {
        version,
        isutcnt,
        isstdcnt,
        leapcnt,
        timecnt,
        typecnt,
        charcnt,
    })
}

struct Block {
    transitions: Vec<i64>,
    types: Vec<u8>,
    offsets: Vec<i32>,
}

fn block(r: &mut Reader<'_>, h: &Header, wide: bool) -> Result<Block, String> {
    let time_size = if wide { 8 } else { 4 };
    // Check the whole block fits before allocating anything.
    let size = h
        .timecnt
        .checked_mul(time_size + 1)
        .and_then(|n| n.checked_add(h.typecnt.checked_mul(6)?))
        .and_then(|n| n.checked_add(h.charcnt))
        .and_then(|n| n.checked_add(h.leapcnt.checked_mul(time_size + 4)?))
        .and_then(|n| n.checked_add(h.isstdcnt))
        .and_then(|n| n.checked_add(h.isutcnt))
        .ok_or_else(|| "counts are too large".to_owned())?;
    if r.data.len().saturating_sub(r.pos) < size {
        return Err("data is truncated".to_owned());
    }
    let mut transitions = Vec::with_capacity(h.timecnt);
    for _ in 0..h.timecnt {
        transitions.push(if wide { r.i64()? } else { i64::from(r.i32()?) });
    }
    if transitions.windows(2).any(|w| w[0] >= w[1]) {
        return Err("transition times are not in ascending order".to_owned());
    }
    let types = r.take(h.timecnt)?.to_vec();
    if types.iter().any(|&t| usize::from(t) >= h.typecnt) {
        return Err("a transition refers to a missing local time type".to_owned());
    }
    let mut offsets = Vec::with_capacity(h.typecnt);
    for _ in 0..h.typecnt {
        let off = r.i32()?;
        let rest = r.take(2)?;
        if !(-MAX_OFFSET..=MAX_OFFSET).contains(&off) {
            return Err(format!("UTC offset {off} s is out of range"));
        }
        if rest[0] > 1 {
            return Err("DST flag is not 0 or 1".to_owned());
        }
        if usize::from(rest[1]) >= h.charcnt {
            return Err("abbreviation index is out of range".to_owned());
        }
        offsets.push(off);
    }
    // Abbreviations, leap-second records and indicators are not needed.
    r.take(h.charcnt)?;
    r.take(h.leapcnt * (time_size + 4))?;
    for b in r.take(h.isstdcnt + h.isutcnt)? {
        if *b > 1 {
            return Err("indicator is not 0 or 1".to_owned());
        }
    }
    Ok(Block {
        transitions,
        types,
        offsets,
    })
}

fn parse_tzif(name: &str, data: &[u8]) -> Result<TimeZone, String> {
    let mut r = Reader { data, pos: 0 };
    let h1 = header(&mut r)?;
    let v1 = block(&mut r, &h1, false)?;
    let (b, rule) = if h1.version == 0 {
        (v1, None)
    } else {
        let h2 = header(&mut r)?;
        let b = block(&mut r, &h2, true)?;
        let rest = &data[r.pos..];
        let footer = rest
            .strip_prefix(b"\n")
            .and_then(|f| f.iter().position(|&c| c == b'\n').map(|end| &f[..end]))
            .ok_or_else(|| "footer is missing or not newline-terminated".to_owned())?;
        let footer = std::str::from_utf8(footer).map_err(|_| "footer is not ASCII".to_owned())?;
        let rule = if footer.is_empty() {
            None
        } else {
            Some(PosixRule::parse(footer).map_err(|e| format!("footer `{footer}`: {e}"))?)
        };
        (b, rule)
    };
    Ok(TimeZone {
        name: name.to_owned(),
        transitions: b.transitions,
        transition_types: b.types,
        offsets: b.offsets,
        rule,
    })
}

// ------------------------------------------------------- POSIX TZ rules

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DateRule {
    /// `Mm.w.d`: day `d` (0 = Sunday) of week `w` (5 = last) of month `m`.
    Month { month: u32, week: u32, weekday: u32 },
    /// `Jn`: day 1–365, February 29 never counted.
    Julian1(i64),
    /// `n`: day 0–365, February 29 counted in leap years.
    Julian0(i64),
}

impl DateRule {
    /// Days since 1970-01-01 of the rule's date in `year`.
    fn day(self, year: i64) -> Option<i64> {
        let jan1 = days_from_civil(year, 1, 1)?;
        match self {
            Self::Julian0(n) => Some(jan1 + n),
            Self::Julian1(n) => {
                let leap = days_from_civil(year, 3, 1)? - jan1 == 60;
                Some(jan1 + n - 1 + i64::from(leap && n >= 60))
            }
            Self::Month {
                month,
                week,
                weekday,
            } => {
                let first = days_from_civil(year, month, 1)?;
                let next = if month == 12 {
                    days_from_civil(year + 1, 1, 1)?
                } else {
                    days_from_civil(year, month + 1, 1)?
                };
                let first_wd = (first + 4).rem_euclid(7);
                let mut day =
                    first + (i64::from(weekday) - first_wd).rem_euclid(7) + 7 * i64::from(week - 1);
                while day >= next {
                    day -= 7;
                }
                Some(day)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DstRule {
    offset: i32,
    start: DateRule,
    start_time: i32,
    end: DateRule,
    end_time: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PosixRule {
    std_offset: i32,
    dst: Option<DstRule>,
}

impl PosixRule {
    fn parse(text: &str) -> Result<Self, String> {
        let mut p = Posix {
            s: text.as_bytes(),
            i: 0,
        };
        p.name()?;
        // POSIX offsets count hours west of UTC.
        let std_offset = -p.offset(24)?;
        if p.done() {
            return Ok(Self {
                std_offset,
                dst: None,
            });
        }
        p.name()?;
        let dst_offset = if p
            .peek()
            .is_some_and(|c| c.is_ascii_digit() || c == b'+' || c == b'-')
        {
            -p.offset(24)?
        } else {
            std_offset + 3600
        };
        if !p.eat(b',') {
            return Err("daylight saving time needs start and end rules".to_owned());
        }
        let (start, start_time) = p.date_rule()?;
        if !p.eat(b',') {
            return Err("missing end rule".to_owned());
        }
        let (end, end_time) = p.date_rule()?;
        if !p.done() {
            return Err("unexpected text after the end rule".to_owned());
        }
        Ok(Self {
            std_offset,
            dst: Some(DstRule {
                offset: dst_offset,
                start,
                start_time,
                end,
                end_time,
            }),
        })
    }

    fn offset_at(&self, secs: i64) -> i32 {
        let Some(dst) = self.dst else {
            return self.std_offset;
        };
        // UTC instant of each year's start and end.
        let at = |year: i64| -> Option<(i64, i64)> {
            let start = dst
                .start
                .day(year)?
                .checked_mul(DAY)?
                .checked_add(i64::from(dst.start_time) - i64::from(self.std_offset))?;
            let end = dst
                .end
                .day(year)?
                .checked_mul(DAY)?
                .checked_add(i64::from(dst.end_time) - i64::from(dst.offset))?;
            Some((start, end))
        };
        let year = civil_from_days(
            secs.saturating_add(i64::from(self.std_offset))
                .div_euclid(DAY),
        )
        .0;
        for y in [year - 1, year, year + 1] {
            let Some((start, end)) = at(y) else {
                continue;
            };
            let end = if start <= end {
                end
            } else {
                // Southern hemisphere: DST runs into the next year.
                match at(y + 1) {
                    Some((_, e)) => e,
                    None => continue,
                }
            };
            if start <= secs && secs < end {
                return dst.offset;
            }
        }
        self.std_offset
    }
}

struct Posix<'a> {
    s: &'a [u8],
    i: usize,
}

impl Posix<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn done(&self) -> bool {
        self.i == self.s.len()
    }

    fn eat(&mut self, c: u8) -> bool {
        if self.peek() == Some(c) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn name(&mut self) -> Result<(), String> {
        let start = self.i;
        if self.eat(b'<') {
            while self
                .peek()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'+' || c == b'-')
            {
                self.i += 1;
            }
            let len = self.i - start - 1;
            if !self.eat(b'>') {
                return Err("unterminated `<` in zone abbreviation".to_owned());
            }
            if len < 3 {
                return Err("zone abbreviation is shorter than 3 characters".to_owned());
            }
        } else {
            while self.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
                self.i += 1;
            }
            if self.i - start < 3 {
                return Err("zone abbreviation is shorter than 3 letters".to_owned());
            }
        }
        Ok(())
    }

    fn number(&mut self, max_digits: usize) -> Result<i32, String> {
        let start = self.i;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) && self.i - start < max_digits {
            self.i += 1;
        }
        if self.i == start || self.peek().is_some_and(|c| c.is_ascii_digit()) {
            return Err("expected a number".to_owned());
        }
        let digits = std::str::from_utf8(&self.s[start..self.i]).map_err(|e| e.to_string())?;
        digits.parse().map_err(|_| "expected a number".to_owned())
    }

    /// `[+-]hh[:mm[:ss]]` with hours at most `max_hours`, in seconds.
    fn offset(&mut self, max_hours: i32) -> Result<i32, String> {
        let sign = if self.eat(b'-') {
            -1
        } else {
            self.eat(b'+');
            1
        };
        let h = self.number(3)?;
        if h > max_hours {
            return Err(format!("hours {h} out of range (0-{max_hours})"));
        }
        let mut secs = h * 3600;
        for unit in [60, 1] {
            if !self.eat(b':') {
                break;
            }
            let v = self.number(2)?;
            if v > 59 {
                return Err("minutes or seconds above 59".to_owned());
            }
            secs += v * unit;
        }
        Ok(sign * secs)
    }

    fn date_rule(&mut self) -> Result<(DateRule, i32), String> {
        let rule = if self.eat(b'M') {
            let month = self.number(2)?;
            if !self.eat(b'.') {
                return Err("expected `.` in Mm.w.d rule".to_owned());
            }
            let week = self.number(1)?;
            if !self.eat(b'.') {
                return Err("expected `.` in Mm.w.d rule".to_owned());
            }
            let weekday = self.number(1)?;
            if !(1..=12).contains(&month) || !(1..=5).contains(&week) || weekday > 6 {
                return Err("Mm.w.d rule out of range".to_owned());
            }
            DateRule::Month {
                month: month as u32,
                week: week as u32,
                weekday: weekday as u32,
            }
        } else if self.eat(b'J') {
            let n = self.number(3)?;
            if !(1..=365).contains(&n) {
                return Err("Jn day out of range (1-365)".to_owned());
            }
            DateRule::Julian1(i64::from(n))
        } else {
            let n = self.number(3)?;
            if n > 365 {
                return Err("day out of range (0-365)".to_owned());
            }
            DateRule::Julian0(i64::from(n))
        };
        let time = if self.eat(b'/') {
            let t = self.offset(167)?;
            if t.abs() > MAX_RULE_TIME {
                return Err("rule time out of range".to_owned());
            }
            t
        } else {
            2 * 3600
        };
        Ok((rule, time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posix_offsets_count_west() {
        let r = PosixRule::parse("EST5EDT,M3.2.0,M11.1.0").ok();
        assert_eq!(r.map(|r| r.std_offset), Some(-5 * 3600));
        let r = PosixRule::parse("<+0545>-5:45").ok();
        assert_eq!(r.map(|r| r.std_offset), Some(5 * 3600 + 45 * 60));
    }

    #[test]
    fn last_week_rule_stays_in_the_month() {
        // Last Sunday of October 2026 is the 25th.
        let r = DateRule::Month {
            month: 10,
            week: 5,
            weekday: 0,
        };
        assert_eq!(r.day(2026), days_from_civil(2026, 10, 25));
    }
}
