# ADR-003 — Cron schedules, timezones and logical intervals

Status: accepted for P0 (RF-006)

## Context

Pipelines declare a cron expression and an optional IANA timezone. The
office pilot runs jobs on local business time (for example `Asia/Bangkok`),
but other teams use zones with daylight saving time. The PRD asks for a UTC
default, an explicit and documented DST policy, no silent duplicate runs,
catchup off by default with missed intervals reported, and pause/resume.

## Decision

- **Five-field cron with the usual extensions** (lists, ranges, steps, month
  and weekday names, a few `@` macros). Constructs that vary between cron
  implementations (`L`, `W`, `#`, `?`, seconds, years) are rejected rather
  than guessed at. When both day fields are restricted, either may match, as
  in POSIX cron.
- **Wall-clock matching, then one instant per local time.** Nonexistent local
  times are skipped; ambiguous ones fire once at the earlier instant. This is
  the policy proposed in the architecture document. It never runs a job twice
  for one wall-clock time, and the price is a missed fire on the
  spring-forward day for times in the gap.
- **Interval-end semantics.** A run created at fire time `T` covers
  `[previous fire, T)`. The run key is the UTC instant `T`, which is unique
  even when two wall-clock times map near each other.
- **Own TZif reader.** The system tz database is read directly (RFC 8536,
  with the POSIX TZ footer rule). This avoids a large dependency and bundled
  tz data that would go stale with the binary; the system's tzdata package is
  updated by the operating system.
- **Durable cursor with compare-and-set.** Runs are created first, keyed by
  interval, and the cursor advances after. A crash in between is repaired by
  the run key; two evaluators cannot both advance the cursor.
- **Start at registration.** A new schedule does not run intervals from before
  it existed. Pause never replays the paused period.

## Alternatives considered

- *Run nonexistent times at the next valid minute* (shift forward): fewer
  missed fires, but the run's time no longer matches the expression, and a
  two-hour gap could stack several jobs at one minute.
- *Fire ambiguous times twice*: matches a naive clock but duplicates work,
  which the PRD forbids.
- *A tz crate with bundled data*: simpler code, but adds a large dependency
  and freezes tz data at build time.
- *Create the latest interval at registration*: surprises users with an
  immediate run.

## Consequences

- Operators need a tzdata package on the host (standard on Linux and macOS).
  A missing zone is reported when the schedule is registered.
- Behavior differences from Airflow (interval semantics, DST handling) are
  expected and will be measured against the pinned baseline in RF-102.
