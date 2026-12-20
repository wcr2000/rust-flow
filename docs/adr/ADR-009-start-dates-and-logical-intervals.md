# ADR-009 — Start dates, logical dates and one run per interval

Status: accepted (RF-102 part 1; explicit backfill to follow)

## Context

RF-006 runs a schedule from registration time and creates one run per fire
time, keyed `schedule:<instant>`; data intervals are `[previous fire, fire)`.
RF-102 (PRD P1) asks for backfill, catchup and logical date/data interval
semantics with pinned DST fixtures, unique historical keys, dry-run and
bounded parallelism. Deferred items from triaged upstream tickets #15 and #16
(`start_date`, `run_immediately`, uniqueness of historical intervals, logical
date → data interval) land here. The work is split into a first unit
(`start_date`, `run_immediately`, uniqueness) and a second (explicit
backfill).

## Decision

- **`start_date` bounds the start of data intervals.** An interval is part of
  the schedule only when its start is at or after the resolved start date.
  This matches Airflow's interval-end convention (a run's logical date is the
  end of its data interval) with explicit rules for unaligned dates: the
  first eligible fire time is the first one whose previous fire is at or
  after `start_date`. Date-only values mean local midnight in the schedule's
  timezone; a midnight in a DST gap resolves to the first instant after the
  gap, an ambiguous midnight to the earlier instant. Timestamps with an
  offset are used as written.
- **The cursor of a new schedule starts at the first fire time at or after
  `start_date`.** Evaluation clamps the stored cursor the same way, so
  intervals before the start date are never missed intervals and are not
  replayed with `catchup: true`. Re-registering replaces the start date and
  keeps the cursor: moving it later skips silently, moving it earlier does
  not recreate skipped intervals.
- **`run_immediately`** creates one run for the interval containing
  registration (previous fire → next fire) at registration. It does nothing
  on a paused schedule or before a future start date, and it does not move
  the cursor; the later evaluation finds the run key and logical key and
  creates nothing. This gives an operator an instant run without changing
  interval arithmetic.
- **One run per logical key `(workflow, logical_start)`.** A unique partial
  index (logical_start not null) enforces it in the database, and run
  creation returns the existing run for any trigger. The data-interval start
  identifies a historical interval; the run key alone is not enough because
  two triggers could compute different keys for the same interval. Runs
  without a logical date (manual runs) are exempt and keep their own
  idempotency tokens.
- **Explicit backfill is a separate unit.** It must reuse these fire-time,
  DST, start-date and uniqueness rules, offer dry-run, create at most a
  bounded number of runs per request, and never bypass execution concurrency
  limits. Its CLI/API surface will be specified before implementation;
  until then issue #36 is not closed.

## Consequences

- Two schedules whose intervals share a start time cannot both create runs
  for the same workflow; in practice a workflow has one schedule.
- The unique index covers existing rows; migration 8 fails loudly if a
  database already holds two runs with the same `(workflow, logical_start)`.
- Intervals before a start date are deliberately silent on first evaluation
  even with catchup on, which differs from a plain outage and must be
  documented for operators (spec section "start_date semantics").
- The upstream comparison remains future work; no upstream code, tests or
  text were consulted for this decision (provenance method B).
