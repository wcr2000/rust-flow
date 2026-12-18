//! Fire times of a cron expression in a timezone (RF-006).
//!
//! DST policy: a wall-clock time that does not exist (clocks set forward) is
//! skipped; a wall-clock time that happens twice (clocks set back) fires
//! once, at the earlier instant. Resolving each local time to its earliest
//! instant keeps fire times strictly increasing in wall-clock order, so the
//! first match found by a forward scan is the next fire time.

use rustflow_core::{UnixMillis, civil_from_days};
use rustflow_dag::cron::CronExpr;

use crate::tz::{LocalResult, TimeZone};

const DAY: i64 = 86_400;
/// How far a search looks for the next or previous fire time: long enough
/// for a February 29 schedule (eight years, as 2100 is not a leap year).
const SEARCH_DAYS: i64 = 8 * 366 + 1;

/// A cron expression read in a timezone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    cron: CronExpr,
    tz: TimeZone,
}

impl Schedule {
    /// A schedule from a parsed expression and a loaded zone.
    pub fn new(cron: CronExpr, tz: TimeZone) -> Self {
        Self { cron, tz }
    }

    /// The zone the expression is read in.
    pub fn timezone(&self) -> &TimeZone {
        &self.tz
    }

    /// The first fire time strictly after `t`, if one exists within eight
    /// years.
    pub fn next_after(&self, t: UnixMillis) -> Option<UnixMillis> {
        let secs = t.0.div_euclid(1000);
        let off = i64::from(self.tz.offset_at_secs(secs));
        // A later fire can have an earlier wall-clock time only while the
        // offset is below the current one (after clocks are set back).
        let lowest = [3600, 2 * 3600, DAY]
            .iter()
            .map(|d| i64::from(self.tz.offset_at_secs(secs.saturating_add(*d))))
            .min()
            .unwrap_or(off);
        let from = secs
            .saturating_add(off)
            .saturating_sub((off - lowest).max(0));
        let first_day = from.div_euclid(DAY);
        let first_sod = from.rem_euclid(DAY);
        for day in first_day..first_day.saturating_add(SEARCH_DAYS) {
            if !self.matches_day(day) {
                continue;
            }
            let times = self.cron.times();
            let skip = if day == first_day {
                times.partition_point(|&(h, m)| sod(h, m) < first_sod)
            } else {
                0
            };
            for &(h, m) in &times[skip..] {
                if let Some(u) = self.earliest(day * DAY + sod(h, m))
                    && u.0.div_euclid(1000) > secs
                {
                    return Some(u);
                }
            }
        }
        None
    }

    /// The last fire time at or before `t`, if one exists within eight years.
    pub fn prev_at_or_before(&self, t: UnixMillis) -> Option<UnixMillis> {
        // Fire times are whole minutes, so compare in whole seconds.
        let secs = t.0.div_euclid(1000);
        let off = i64::from(self.tz.offset_at_secs(secs));
        // An earlier fire can have a later wall-clock time only if the offset
        // was above the current one (before clocks were set back).
        let highest = [3600, 2 * 3600, DAY]
            .iter()
            .map(|d| i64::from(self.tz.offset_at_secs(secs.saturating_sub(*d))))
            .max()
            .unwrap_or(off);
        let to = secs
            .saturating_add(off)
            .saturating_add((highest - off).max(0));
        let last_day = to.div_euclid(DAY);
        let last_sod = to.rem_euclid(DAY);
        let mut day = last_day;
        while day > last_day.saturating_sub(SEARCH_DAYS) {
            if self.matches_day(day) {
                let times = self.cron.times();
                let take = if day == last_day {
                    times.partition_point(|&(h, m)| sod(h, m) <= last_sod)
                } else {
                    times.len()
                };
                for &(h, m) in times[..take].iter().rev() {
                    if let Some(u) = self.earliest(day * DAY + sod(h, m))
                        && u.0.div_euclid(1000) <= secs
                    {
                        return Some(u);
                    }
                }
            }
            day -= 1;
        }
        None
    }

    fn matches_day(&self, day: i64) -> bool {
        let (_, month, dom) = civil_from_days(day);
        let weekday = (day + 4).rem_euclid(7) as u32;
        self.cron.matches_date(month, dom, weekday)
    }

    fn earliest(&self, local: i64) -> Option<UnixMillis> {
        match self.tz.resolve_local_secs(local) {
            LocalResult::Single(u) | LocalResult::Ambiguous(u, _) => Some(u),
            LocalResult::Nonexistent => None,
        }
    }
}

fn sod(h: u8, m: u8) -> i64 {
    i64::from(h) * 3600 + i64::from(m) * 60
}

/// Run key of the scheduled run that fires at `t`, e.g.
/// `schedule:2026-12-18T01:00:00.000Z`.
pub fn schedule_run_key(t: UnixMillis) -> String {
    format!("schedule:{}", t.to_rfc3339())
}
