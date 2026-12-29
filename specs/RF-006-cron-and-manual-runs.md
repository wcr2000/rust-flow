# RF-006 — Cron schedules and manual runs

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD and
architecture documents and from the POSIX `crontab` and RFC 8536 (TZif)
specifications; Airflow code was not consulted. A comparison against the
pinned Airflow baseline is future work (RF-102).
Design record: `docs/adr/ADR-003-cron-and-intervals.md`.
Builds on: RF-001 (schema), RF-003 (store, run keys), RF-005 (tick).

## Pipeline fields

| Key | Type | Default | Meaning |
|---|---|---|---|
| `schedule` | cron string | none (manual only) | when to start runs (RF-001 key; syntax below) |
| `timezone` | IANA name | `UTC` | zone the cron fields are read in (RF-001 key) |
| `catchup` | boolean | `false` | run every missed interval, not only the latest |

`timezone` and `catchup` without `schedule` are rejected (they would have no
effect). The timezone name is checked for syntax when the pipeline is
decoded and for existence when the schedule is registered.

## Cron syntax

Five fields separated by spaces: minute (0–59), hour (0–23), day of month
(1–31), month (1–12 or `JAN`–`DEC`), day of week (0–7 or `SUN`–`SAT`; 0 and
7 are Sunday). Names are case-insensitive.

Each field is a comma-separated list of items. An item is `*`, a value `a`,
a range `a-b` (a ≤ b), or any of those followed by `/n` (every n-th value,
n ≥ 1, starting at the first value of the item; `a/n` means `a-max/n`).
In the day-of-week field, `*` and `a/n` stop at 6, so `*/2` is 0,2,4,6 and
`1/2` is 1,3,5; 7 means Sunday only when written, as in `5-7`.

Macros: `@yearly` / `@annually` (`0 0 1 1 *`), `@monthly` (`0 0 1 * *`),
`@weekly` (`0 0 * * 0`), `@daily` / `@midnight` (`0 0 * * *`), `@hourly`
(`0 * * * *`).

Day matching: a field written exactly `*` is unrestricted. If both
day-of-month and day-of-week are restricted, a day matches when **either**
matches; otherwise every restricted field must match.

Rejected: seconds or year fields, `L`, `W`, `#`, `?`, `@reboot`, values out of
range, empty items, and expressions that can never match a real date (for
example `0 0 30 2 *`). Errors are reported as RF-001 diagnostics at
`schedule`.

## Fire times and DST policy

A schedule fires at every local wall-clock minute that matches the cron
fields in its timezone. Each local time is converted to one UTC instant:

- **Nonexistent local time** (clocks jump forward): the time is **skipped**.
  `30 2 * * *` in `America/New_York` does not fire on the spring-forward day.
- **Ambiguous local time** (clocks fall back): the time fires **once**, at the
  **earlier** instant (the first occurrence). The repeated hour does not fire
  again, so `*/15 * * * *` gives four fires, not eight, for 01:00–01:59 on the
  fall-back day.

Fire times are UTC instants in milliseconds. Two local times never produce
the same instant twice, and the run key is derived from the instant, so a
schedule can never create two runs for one interval.

Timezone data is read from the system tz database (TZif files, RFC 8536,
versions 1–4, including the POSIX TZ rule in the footer for times past the
last listed transition) in `$TZDIR` or `/usr/share/zoneinfo`. `UTC` is built
in and needs no file. Leap-second records are ignored.

## Intervals and run keys

For consecutive fire times `P < T`, the run started at `T` covers the logical
interval `[P, T)` and is created once the scheduler's clock reaches `T`. Its
run key is `schedule:` followed by `T` in RFC 3339 UTC, for example
`schedule:2026-12-18T01:00:00.000Z`.

A newly registered schedule starts at its registration time: the first run is
for the first fire time after registration (its interval may start before
registration). Nothing is run for times before the schedule existed.

## Evaluating schedules

`evaluate_schedules(store, now)` handles each registered schedule that is not
paused. With `cursor` the last fire time already handled:

- fire times in `(cursor, now]` are due;
- **catchup off (default):** only the latest due fire time gets a run; the
  others are **missed**. Their count and the first and last missed fire times
  are stored on the schedule and returned in the report;
- **catchup on:** every due fire time gets a run, oldest first, at most 100
  per evaluation; the rest are created by later evaluations;
- the runs are created and the cursor advances to the last fire time
  handled **in one transaction**, which first checks that the schedule is
  still not paused and still has the cursor this evaluation read. If it is
  paused or another evaluator moved the cursor meanwhile, nothing is created
  and nothing is reported: the other evaluator handled it.

So two evaluators never create the same run, and no run is created for a
schedule paused after an evaluator read it. If a run key is already used by a
scheduled run (for example one created from an older version of the
pipeline), the existing run counts as the run for that interval. A key used
by a run with another trigger is a conflict: nothing in that evaluation is
kept and the schedule is reported as skipped.

Missing intervals are only counted up to 100 000 per evaluation; above that
the report says "at least".

## Pause and resume

`pause_schedule(store, workflow, now)` first evaluates the schedule once, so
runs that were already due at `now` are created as usual, then marks it
paused. With catchup on, fire times still due after that one evaluation
(more than 100 were due) are recorded as missed with the reason
`catchup_limit`. A schedule that cannot be evaluated, for example because its
timezone is no longer installed, is paused without creating runs, because
pausing is how an operator stops a broken schedule. It returns `false` when the schedule was already paused and
`NotFound` when there is no schedule. Runs already created continue, and
manual runs are still accepted.

`resume_schedule(store, workflow, now)` returns `ResumeOutcome::NotPaused`
when the schedule was not paused, and otherwise `ResumeOutcome::Resumed`
with the missed batch, if any. It moves the cursor to the resume time: fire
times that fell while the schedule was paused are never run, even with
catchup on, and are reported as missed with the reason `paused`. The next
run is for the first fire time after resuming. A schedule that cannot be
evaluated is resumed without a missed report.

## Registering a schedule

`register_schedule(store, pipeline, now)` validates the pipeline, loads its
timezone and stores the pipeline text as the schedule's current version.
Registering again with a changed pipeline updates the cron expression,
timezone, catchup flag and version, and keeps the cursor and the paused flag.
A pipeline without `schedule` removes the schedule.

## Manual runs

`create_manual_run(store, pipeline, token, now)` creates a run with trigger
`manual` and run key `manual:<token>`. A token has 1–128 characters from
`A–Z a–z 0–9 . _ : -`. Sending the same token again with the same pipeline
returns the existing run; with a different pipeline it is refused. Without a
token, a unique one is generated. Manual runs have no logical interval.

## Storage

Migration 2 adds a `schedule` table: workflow (primary key), version, cron,
timezone, catchup, paused, cursor, total missed and the last missed batch
(count, at-least flag, first, last, reason: `catchup_off`, `catchup_limit`
or `paused`), created and updated times. Checks keep the missed batch wholly
present or wholly absent with first ≤ last, and a foreign key on
(workflow, version) keeps the version within the schedule's workflow.

## Tests

- `crates/rustflow-dag/tests/rf006_cron.rs`
- `crates/rustflow-scheduler/tests/rf006_schedule.rs`
- `crates/rustflow-scheduler/tests/rf006_tz.rs`
- `crates/rustflow-storage/tests/rf006_schedule_store.rs`

## Acceptance (from the PRD and issue #6)

- UTC default; explicit IANA timezone.
- Documented DST policy; no silent duplicate schedule.
- Manual runs take an idempotency token.
- Pause/resume prevents new schedules.
- Catchup off by default; missed intervals reported.

## Not in this ticket

Backfill and replay of historical intervals (RF-102), sub-minute schedules,
schedules shared across workflows, timers that call `evaluate_schedules`
(the runner, RF-007), and HTTP/CLI controls for pause, resume and manual
runs (RF-007).
