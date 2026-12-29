# RF-102 — Backfill, catchup, logical date and data interval

Status: implemented — `start_date`, `run_immediately`, one run per logical
date and explicit backfill with dry-run and bounded creation.
Upstream reference: Apache Airflow 3.4.1 (upstream/BASELINE.md) for a later
behavior comparison only; the rules below are RustFlow's own explicit,
versioned interval rules (method B, specification-based).
Design records: `docs/adr/ADR-009-start-dates-and-logical-intervals.md`
(part 1) and `docs/adr/ADR-010-explicit-backfill.md` (part 2).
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

## Explicit backfill

An explicit backfill creates the scheduled runs of a closed range of fire
times on request. It uses the schedule stored at registration: its cron
expression, timezone, stored pipeline snapshot and `start_date`.

### Request

- **workflow**: a workflow with a registered schedule. Without one the
  request fails (`NotFound`).
- **`from`**, **`to`**: the closed range of fire times. Each is `YYYY-MM-DD`
  (midnight in the schedule's timezone, resolved as for `start_date`) or an
  RFC 3339 timestamp with an offset. A fire time `T` is in range when
  `from <= T <= to`.
- **`max_runs`**: 1 to 100, default 100 — the most runs one request creates
  (`MAX_BACKFILL_RUNS`).
- **`dry_run`**: report what would be created without writing anything.

A request is refused (`InvalidBackfill`) when `from` is after `to`, when
`to` is after the current time `now` (a run is never created for an interval
that has not ended), when `from` or `to` is not a valid date or timestamp,
or when `max_runs` is outside 1..=100.

### Plan

Fire times in range are taken oldest first with the RF-006 DST rules.
For each fire time `T`:

- **Interval**: `logical_end` is `T`; `logical_start` is the last fire time
  strictly before `T` (if none is found within the search window, the
  resolved `start_date` when set, else the schedule's registration time).
- **Skipped**: when `start_date` is set and `logical_start` is before it,
  the interval is not part of the schedule: the fire time is counted
  `skipped` and never run. This is the same bound as live evaluation.
- **Existing**: when the run key `schedule:<T RFC 3339>` is already held by
  a scheduled run of the workflow, or `(workflow, logical_start)` is held
  by any run, the fire time is counted `existing` and creates nothing. A run
  key held by a run with another trigger is a conflict and the request fails
  without creating anything.
- **Create**: otherwise a run is created with trigger `schedule`, the stored
  snapshot, run key `schedule:<T RFC 3339>` and that logical interval.
- **Limit**: at most `max_runs` runs are created (in a dry run: planned).
  Once that many are planned, the remaining eligible fire times in range are
  counted as `truncated` — counted up to 100 000, with `truncated_at_least`
  set when counting stopped there — and nothing more is created by this
  request. Fire times that are `existing` or `skipped` do not count toward
  the limit, so requesting the same range again continues where the last
  request stopped.
- A **paused** schedule can still be backfilled: an explicit request is
  allowed where automatic evaluation is not, and the schedule stays paused.

### Creation, cursor and report

- All runs of one request are created in a single transaction, oldest
  first; any failure creates none.
- The schedule's cursor moves forward to the newest fire time the request
  handled (created or existing) when that is later than the stored cursor;
  it never moves back and never moves to a truncated or skipped fire time.
  Nothing is recorded as missed. A later evaluation therefore finds no
  backfilled interval missing: it finds those runs by run key and logical
  key, creates nothing for them and continues from the moved cursor.
- Backfilled runs are ordinary scheduled runs. Admission (`max_active_runs`,
  RF-115) and the pool and concurrency limits at claim time decide when
  their tasks execute, so a backfill cannot bypass execution concurrency
  limits; its runs queue behind whatever is already active.
- A dry run reads the store and writes nothing: no run, no cursor move.
- The report carries the workflow name, the resolved `from` and `to`,
  `dry_run`, `max_runs`, and:
  - `created`: the runs created (a dry run: the runs that would be
    created), oldest first, each with `run_id` (`null` in a dry run),
    `run_key`, `logical_start` and `logical_end`;
  - `existing`, `skipped` and `truncated` counts, plus `truncated_at_least`.

### Surface

- **CLI**: `rustflow backfill WORKFLOW --from TIMESTAMP --to TIMESTAMP
  [--max-runs N] [--dry-run] [--state-dir DIR]`. Prints one line per run
  (`created run <run_id> <run_key> logical <start>..<end>`; with `--dry-run`
  `would create run <run_key> logical <start>..<end>`) and a summary line
  `backfill <workflow> <from>..<to>: created N, existing N, skipped N,
  truncated N` (`would create N` in a dry run; ` (at least)` after the
  truncated count when counting stopped at the limit). Exit 0 on success,
  including a dry run; 1 when the request fails.
- **API**: `POST /api/v1/workflows/{name}/backfill` with a JSON object
  `{"from": "...", "to": "...", "max_runs": N, "dry_run": bool}`; `max_runs`
  and `dry_run` are optional and unknown fields are refused with 400. 200
  with the report as JSON (`workflow`, `from`, `to`, `dry_run`, `max_runs`,
  `created`, `existing`, `skipped`, `truncated`, `truncated_at_least`); 404 when the
  workflow has no registered schedule; 422 `invalid_backfill` for a refused
  range or limit; 409 `conflict` for a run key held by another trigger.

## Storage

Migration 8 rebuilds `schedule` with `start_date INTEGER NULL` (NULL means
registration time) and adds the unique logical-date index on `run`.
`Store::upsert_schedule` sets `start_date` and uses `cursor` only for a new
schedule; re-registering keeps the stored cursor.
`Store::create_backfill_runs` creates a request's runs and moves the cursor
forward in one transaction; `Store::run_by_logical_start` reads the run, if
any, holding a logical key. No schema change is needed for explicit
backfill (PostgreSQL schema is the same).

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
- Backfill of a workflow without a schedule → `NotFound`.
- Backfill with `from` after `to`, `to` after `now`, a malformed bound or
  `max_runs` outside 1..=100 → `InvalidBackfill`, nothing created.
- Backfill whose range covers only intervals before `start_date` → all
  `skipped`, no run, cursor unchanged.
- Backfill with a run key held by another trigger → `Conflict`, nothing
  created.
- Backfill over existing intervals → `existing`, no duplicate run, no error.
- Backfill beyond `max_runs` → `truncated` count, later request continues;
  dry run → nothing written.

## Tests

- `crates/rustflow-dag/tests/rf102_schema.rs`
- `crates/rustflow-scheduler/tests/rf102_backfill.rs`
- `crates/rustflow-scheduler/tests/rf102_intervals.rs`
- `crates/rustflow-storage/tests/rf102_backfill_store.rs`
- `crates/rustflow-storage/tests/rf102_schedule_store.rs`
- `crates/rustflow-api/tests/rf102_backfill_api.rs`
- `crates/rustflow-cli/tests/rf102_backfill_cli.rs`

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
- [x] explicit backfill with dry-run and bounded creation: `backfill.rs`,
      `rf102_backfill.rs`, `rf102_backfill_store.rs`, `rf102_backfill_cli.rs`,
      `rf102_backfill_api.rs`

## Not in this ticket

Pools and concurrency limits themselves (RF-115), run history retention
(RF-118), dataset-triggered intervals (RF-121), and scheduling a backfill to
run at a later time (a backfill only creates runs now).
