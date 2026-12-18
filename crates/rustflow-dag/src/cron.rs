//! Cron expressions (RF-006).
//!
//! Five fields: minute, hour, day of month, month, day of week. See
//! `specs/RF-006-cron-and-manual-runs.md` for the accepted syntax. This module
//! only answers "which wall-clock times of a given date match"; converting
//! wall-clock times to instants (timezones, DST) is the scheduler's job.

use std::fmt;

/// Why a cron expression was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronError(String);

impl fmt::Display for CronError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CronError {}

/// A parsed cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpr {
    /// Matching times of day as (hour, minute), ascending.
    times: Vec<(u8, u8)>,
    /// Bit `d` set when day of month `d` (1–31) matches.
    days: u32,
    /// Bit `m` set when month `m` (1–12) matches.
    months: u16,
    /// Bit `w` set when weekday `w` (0 = Sunday … 6) matches.
    weekdays: u8,
    /// Day of month written exactly `*`.
    days_any: bool,
    /// Day of week written exactly `*`.
    weekdays_any: bool,
}

const MONTH_NAMES: &[&str] = &[
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const DAY_NAMES: &[&str] = &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

/// Longest day of each month (February counts its leap day).
const MONTH_MAX_DAYS: [u32; 12] = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

struct Field {
    name: &'static str,
    min: u32,
    max: u32,
    /// Largest value `*` and `a/n` reach. Day of week accepts 7 for Sunday
    /// only when written, so `*/2` and `1/2` stop at 6.
    open_max: u32,
    /// Names for `min`, `min + 1`, …
    names: &'static [&'static str],
    names_start: u32,
}

const MINUTE: Field = Field {
    name: "minute",
    min: 0,
    max: 59,
    open_max: 59,
    names: &[],
    names_start: 0,
};
const HOUR: Field = Field {
    name: "hour",
    min: 0,
    max: 23,
    open_max: 23,
    names: &[],
    names_start: 0,
};
const DAY: Field = Field {
    name: "day of month",
    min: 1,
    max: 31,
    open_max: 31,
    names: &[],
    names_start: 0,
};
const MONTH: Field = Field {
    name: "month",
    min: 1,
    max: 12,
    open_max: 12,
    names: MONTH_NAMES,
    names_start: 1,
};
const WEEKDAY: Field = Field {
    name: "day of week",
    min: 0,
    max: 7,
    open_max: 6,
    names: DAY_NAMES,
    names_start: 0,
};

fn err(message: impl Into<String>) -> CronError {
    CronError(message.into())
}

impl Field {
    fn value(&self, s: &str) -> Result<u32, CronError> {
        if let Some(i) = self.names.iter().position(|n| n.eq_ignore_ascii_case(s)) {
            return Ok(self.names_start + i as u32);
        }
        if s.is_empty() || s.len() > 3 || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err(format!("`{s}` is not a valid {} value", self.name)));
        }
        let n: u32 = s
            .parse()
            .map_err(|_| err(format!("`{s}` is not a valid {} value", self.name)))?;
        if n < self.min || n > self.max {
            return Err(err(format!(
                "{} {n} is out of range ({}-{})",
                self.name, self.min, self.max
            )));
        }
        Ok(n)
    }

    /// Parse a field into a bit set over `min..=max`.
    fn parse(&self, text: &str) -> Result<u64, CronError> {
        let mut bits = 0u64;
        for item in text.split(',') {
            if item.is_empty() {
                return Err(err(format!("empty item in the {} field", self.name)));
            }
            let (range, step) = match item.split_once('/') {
                Some((r, s)) => {
                    if !s.bytes().all(|b| b.is_ascii_digit()) || s.is_empty() || s.len() > 3 {
                        return Err(err(format!("`{s}` is not a valid step in `{item}`")));
                    }
                    let n: u32 = s
                        .parse()
                        .map_err(|_| err(format!("`{s}` is not a valid step in `{item}`")))?;
                    if n == 0 {
                        return Err(err(format!("step must be at least 1 in `{item}`")));
                    }
                    (r, Some(n))
                }
                None => (item, None),
            };
            let (lo, hi) = if range == "*" {
                (self.min, self.open_max)
            } else if let Some((a, b)) = range.split_once('-') {
                let (a, b) = (self.value(a)?, self.value(b)?);
                if a > b {
                    return Err(err(format!(
                        "range `{range}` in the {} field runs backwards",
                        self.name
                    )));
                }
                (a, b)
            } else {
                let a = self.value(range)?;
                // `a/n` means from a to the maximum.
                (
                    a,
                    if step.is_some() {
                        self.open_max.max(a)
                    } else {
                        a
                    },
                )
            };
            let step = step.unwrap_or(1);
            let mut v = lo;
            while v <= hi {
                bits |= 1 << v;
                v += step;
            }
        }
        Ok(bits)
    }
}

impl CronExpr {
    /// Parse a cron expression or one of the `@` macros.
    pub fn parse(text: &str) -> Result<Self, CronError> {
        let text = text.trim();
        let expanded = if let Some(name) = text.strip_prefix('@') {
            match name.to_ascii_lowercase().as_str() {
                "yearly" | "annually" => "0 0 1 1 *",
                "monthly" => "0 0 1 * *",
                "weekly" => "0 0 * * 0",
                "daily" | "midnight" => "0 0 * * *",
                "hourly" => "0 * * * *",
                _ => {
                    return Err(err(format!(
                        "unknown macro `{text}`; expected @yearly, @annually, @monthly, \
                         @weekly, @daily, @midnight or @hourly"
                    )));
                }
            }
        } else {
            text
        };
        let fields: Vec<&str> = expanded.split_whitespace().collect();
        let [minute, hour, day, month, weekday] = fields.as_slice() else {
            return Err(err(format!(
                "expected 5 fields (minute hour day-of-month month day-of-week), found {}",
                fields.len()
            )));
        };
        let minutes = MINUTE.parse(minute)?;
        let hours = HOUR.parse(hour)?;
        let days = DAY.parse(day)? as u32;
        let months = MONTH.parse(month)? as u16;
        let weekday_bits = WEEKDAY.parse(weekday)?;
        // 7 is another name for Sunday.
        let weekdays = ((weekday_bits | (weekday_bits >> 7)) & 0x7f) as u8;

        let mut times = Vec::new();
        for h in 0..24u8 {
            if hours & (1 << h) != 0 {
                for m in 0..60u8 {
                    if minutes & (1 << m) != 0 {
                        times.push((h, m));
                    }
                }
            }
        }
        let expr = Self {
            times,
            days,
            months,
            weekdays,
            days_any: *day == "*",
            weekdays_any: *weekday == "*",
        };
        if !expr.can_match() {
            return Err(err(format!(
                "`{text}` never matches a real date (no listed month has the listed days)"
            )));
        }
        Ok(expr)
    }

    /// Whether some real date matches. Only a restricted day of month with an
    /// unrestricted day of week can rule every date out.
    fn can_match(&self) -> bool {
        if self.days_any || !self.weekdays_any {
            return true;
        }
        (1..=12u32).any(|m| {
            self.months & (1 << m) != 0
                && (1..=MONTH_MAX_DAYS[(m - 1) as usize]).any(|d| self.days & (1 << d) != 0)
        })
    }

    /// Matching times of day as `(hour, minute)`, ascending.
    pub fn times(&self) -> &[(u8, u8)] {
        &self.times
    }

    /// Whether the date matches: `month` 1–12, `day` 1–31, `weekday` 0 (Sunday)
    /// to 6. When both day fields are restricted, either may match.
    pub fn matches_date(&self, month: u32, day: u32, weekday: u32) -> bool {
        if month > 12 || day > 31 || weekday > 6 || self.months & (1 << month) == 0 {
            return false;
        }
        let day_ok = self.days & (1 << day) != 0;
        let weekday_ok = self.weekdays & (1 << weekday) != 0;
        match (self.days_any, self.weekdays_any) {
            (true, true) => true,
            (true, false) => weekday_ok,
            (false, true) => day_ok,
            (false, false) => day_ok || weekday_ok,
        }
    }
}

/// Whether `name` is syntactically a tz database name such as
/// `Asia/Bangkok`: `/`-separated components of letters, digits, `_`, `+` and
/// `-`, none empty, none `.` or `..`, no leading or trailing `/`. This guards
/// the file lookup; whether the zone exists is checked when it is loaded.
pub fn valid_timezone_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.split('/').all(|part| {
            !part.is_empty()
                && !part.starts_with('-')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'+' | b'-'))
        })
}
