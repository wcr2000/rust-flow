# RF-102 — Backfill, catchup, logical date and data interval

Status: part implemented — `start_date`, `run_immediately` and one run per
logical date; explicit backfill is still pending (issue #36 stays open).
Upstream reference: Apache Airflow 3.4.1 (upstream/BASELINE.md) for a later
behavior comparison only; the rules below are RustFlow's own explicit,
versioned interval rules (method B, specification-based).
Design record: `docs/adr/ADR-009-start-dates-and-logical-intervals.md`.
Builds on: RF-006 (cron, DST policy, cursor, catchup), RF-003 (run store).

## Terms

- **Fire time** `T`: an instant at which the cron expression matches in the
  schedule's timezone (same rules as RF-006: nonexistent local times are
  skipped, ambiguous ones fire once at the earlier instant).
- **Logical date**: the fire time `T` of a scheduled or backfilled run; it is
  stored as `logical_end`.
- **Data interval**: `[logical_start, logical_end)` = `[previous fire, T)`.
  `logical_start` is the previous fire time, or `start_date` when the first
  interval begins there.
- **Logical key**: `(workflow, logical_start)` — the start of the data
  interval identifies a historical interval of the workflow.

## Pipeline fields

| Key | Type | Default | Meaning |
|---|---|---|---|
| `start_date` | string | none | earliest instant a data interval may start at. `YYYY-MM-DD`, or an RFC 3339 timestamp with `Z` or an offset |
| `run_immediately` | boolean | `false` | with a `schedule`, also create the interval containing registration at once |

Both require `schedule`; without it they are rejected (`has no effect
without schedule`). A `start_date` that is not a real date or timestamp is a
schema diagnostic. A bare date is midnight in the schedule's timezone (the
timezone is checked when the schedule is registered). A timestamp with an
offset is taken as written.

## `start_date` semantics

- **Resolution**: an instant with offset is used as written; a bare date is
  00:00 local in the schedule's timezone. If that local midnight does not
  exist (clock set forward), the first instant after the gap is used; if it
  is ambiguous (clock set back), the earlier instant is used.
- **Bound on intervals**: an interval is part of the schedule only when its
  start is at or after the resolved `start_date`. With `start_date` resolved
  to `S`, the first fire time that can produce a run is the first fire time
  strictly after `S` if `S` itself is a fire time (interval `[S, next)`), or
  the second fire time at or after `S` when `S` is between fire times
  (the first fire time at or after `S` only closes an interval that started
  before `S`).
  - hourly `0 * * * *`, `start_date` 2026-12-18T00:00:00Z → first run ends
    01:00 for interval `[00:00, 01:00)`;
  - hourly, `start_date` 2026-12-18T00:15:00Z → first run ends 02:00 for
    interval `[01:00, 02:00)`.
- **Cursor at registration**: a new schedule's cursor is the first fire time
  at or after `S` (instead of registration time). Fire times earlier than
  the effective cursor are never run.
- **Evaluation**: the cursor used for evaluation is the greater of the stored
  cursor and the first fire time at or after `S`. Intervals before `S` are
  not missed intervals: they are skipped silently (`missed` stays empty) and
  `catchup: true` does not replay them.
- **Re-registering** replaces `start_date` and keeps the stored cursor:
  moving `start_date` later skips the intervals in between without counting
  them missed; moving it earlier does not retroactively run skipped
  intervals.
- **`catchup`** works as in RF-006 over the fire times after the effective
  cursor: `false` creates only the latest due interval and reports the
  earlier ones as missed (`catchup_off`); `true` creates every due interval
  oldest first, at most 100 per evaluation.
- **Future `start_date`**: nothing runs until the first interval that starts
  at or after it has ended.

## `run_immediately`

- At registration of a schedule with `run_immediately: true`, one run is
  created for the interval containing registration time `now`:
  `logical_start` = last fire time at or before `now` (the interval start),
  `logical_end` = next fire time after it; run key
  `schedule:<logical_end RFC 3339>`; trigger `schedule`; snapshot = the
  pipeline text being registered.
- It runs only when the schedule is active (a paused schedule creates
  nothing) and the interval is allowed by `start_date` (its start must be at
  or after the first fire time at or after `S`). A future `start_date`
  therefore suppresses it.
- The cursor is not moved. The evaluation at `logical_end` finds the run
  already present (same run key and logical key) and creates nothing, then
  continues normally.
- Registering again with `run_immediately` while the same interval is
  current creates nothing new.

## One run per logical date

- Migration 8 adds `schedule.start_date` and a unique index
  `run_by_logical_date ON run (workflow, logical_start) WHERE logical_start
  IS NOT NULL`.
- Creating a run whose `(workflow, logical_start)` is already held by any
  run — whatever trigger created it — returns `CreatedRun::Existing` with
  that run's id and creates nothing. Runs without a logical date (manual
  runs) are unrestricted.
- A schedule evaluation that finds the interval taken treats it as existing,
  creates nothing for it and still moves the cursor past it.

## Explicit backfill (pending)

Not implemented in this unit; tracked in issue #36. The intended contract,
to be specified and tested before implementation:

- an explicit, bounded request (CLI and API) naming a workflow and a closed
  range `from`..`to` of fire times, with a dry-run mode that reports what
  would be created without writing;
- the same fire-time, DST, `start_date` and logical-key rules as above;
- one run per logical key, oldest first, with a fixed maximum number of runs
  created per request; a report of created, existing, skipped and truncated
  counts;
- no bypass of execution concurrency limits (RF-115).

## Storage

Migration 8 rebuilds `schedule` with `start_date INTEGER NULL` (NULL means
registration time) and adds the unique logical-date index on `run`.
`Store::upsert_schedule` sets `start_date` and uses `cursor` only for a new
schedule; re-registering keeps the stored cursor.

## Failure cases

- `start_date`/`run_immediately` without `schedule` → schema diagnostic.
- `start_date` malformed, not a real date, or a timestamp without offset →
  schema diagnostic `InvalidValue`.
- Schedule in an unknown timezone → registration error `Timezone` (as RF-006).
- An existing run holding the logical date → `Existing`, not an error.
- Moving `start_date` later/earlier → no duplicate runs, no replayed
  intervals, no missed report for skipped ones.
- `run_immediately` before a future `start_date` or on a paused schedule →
  no run.

## Acceptance (issue #36)

- [x] `start_date` as the earliest interval start, with date-only timezone
      resolution and DST-gap handling
- [x] `run_immediately` creates the current interval once
- [x] unique historical keys: one run per `(workflow, logical_start)` across
      triggers
- [x] `start_date` + catchup on/off behaves as specified, including
      re-registration
- [x] tests: `rustflow-core` timestamp parsing, `rf102_schema.rs`,
      `rf102_schedule_store.rs`, `rf102_intervals.rs`
- [ ] explicit backfill with dry-run and bounded creation (pending)

## Not in this ticket

Backfill CLI/API details beyond the contract above, pools and concurrency
limits (RF-115), run history retention (RF-118), dataset-triggered intervals
(RF-121).
