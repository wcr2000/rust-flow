# ADR-010 — Explicit backfill: request surface, dry run and bounded creation

Status: accepted (RF-102 part 2)
Tickets: #36 (RF-102)
Builds on: `docs/adr/ADR-009-start-dates-and-logical-intervals.md`

## Context

ADR-009 settled `start_date`, `run_immediately` and one run per logical key
and deferred explicit backfill to its own unit: it had to reuse the
fire-time, DST, start-date and uniqueness rules, offer a dry run, create at
most a bounded number of runs per request, and never bypass execution
concurrency limits. This record decides the request surface and the state
effects the operator sees.

## Decisions

1. **One request names a workflow and a closed range of fire times.** The
   workflow must have a registered schedule; the request reuses the stored
   cron expression, timezone, pipeline snapshot and `start_date` rather than
   the currently loaded pipeline text, so a backfill creates the same runs
   the schedule itself would have created for those intervals. `from` and
   `to` accept the same timestamp grammar as `start_date` (a bare date is
   local midnight in the schedule's timezone); a fire time `T` is in range
   when `from <= T <= to`.
2. **A range that ends after now is refused.** A scheduled run exists for a
   finished data interval; creating it before its interval ends would let a
   task read incomplete data and would take the logical key away from the
   scheduler that should create it. Operators backfill the past; live
   evaluation owns the present and future.
3. **Intervals before `start_date` are skipped, not created.** The start
   date is a bound on the schedule itself (ADR-009); a backfill cannot
   reach behind it. Skipped fire times are reported so the operator sees
   why a requested range produced fewer runs.
4. **Existing logical keys are reported, never duplicated.** A fire time
   whose run key belongs to a scheduled run, or whose `(workflow,
   logical_start)` is held by any run, counts as `existing`. A run key held
   by a run with another trigger is a conflict: the request fails without
   creating anything, because silently treating it as existing would hide
   that a manual run occupies a scheduler key.
5. **`max_runs` (1..=100, default 100) bounds runs created per request, not
   fire times examined.** Existing and skipped fire times do not use up the
   limit, so repeating the same request continues where the last one
   stopped. Fire times left behind once the limit is reached are reported
   as a `truncated` count (bounded at 100 000, with `truncated_at_least`),
   which makes the bound visible instead of silently dropping work. The
   default equals the scheduler's catch-up bound per evaluation, so one
   request creates no more than one evaluation can.
6. **Dry run reads and reports, and writes nothing.** It uses the same plan
   code and reports the runs that would be created (with `run_id: null`),
   the same counts, and the same refusals — including a conflicting run
   key — as a real request, so an operator can trust it as a preview.
7. **Runs are created in one transaction, oldest first, with no cursor
   rollback.** Either all runs of a request are created or none are. The
   schedule's cursor then moves forward to the newest fire time the request
   handled (created or existing) when that is later than the stored cursor;
   it never moves back, never moves to a skipped or truncated fire time,
   and nothing is recorded as missed. Without that move, a backfill of an
   interval that is due but not yet evaluated would be reported as missed
   by the next evaluation with `catchup: false`; with it, the evaluation
   finds the runs by key and continues normally.
8. **A paused schedule can still be backfilled.** Pause stops automatic
   evaluation; an explicit operator request is a deliberate exception and
   leaves the schedule paused.
9. **Backfill does not touch execution concurrency.** Backfilled runs are
   ordinary scheduled runs: `max_active_runs` admission (RF-115) and pool
   and per-task concurrency limits at claim time decide when their tasks
   run. A backfill therefore queues behind active runs and cannot raise the
   level of parallelism; a burst of backfilled runs is limited at execution,
   not by refusing history.
10. **Surface.** CLI: `rustflow backfill WORKFLOW --from T --to T
    [--max-runs N] [--dry-run] [--state-dir DIR]`. API: `POST
    /api/v1/workflows/{name}/backfill` with a JSON object; 200 with the
    report, 404 without a schedule, 422 `invalid_backfill` for a refused
    range or limit, 409 for a conflicting run key. Both print/return the
    same report fields.

## Consequences

- An operator can replay a chosen historical range, preview it first, and
  finish a large range in bounded steps that each report their truncation;
  no new schema migration is needed.
- The logical-date unique index and run keys keep backfill, live
  evaluation and `run_immediately` from creating duplicates of one interval
  whichever runs first.
- Backfilled runs of an active schedule are admitted under the same limits
  as any scheduled run, so a large backfill shows up as a long queue, not
  as more concurrency.
- No upstream code, tests or text were consulted for this decision
  (provenance method B); the behavior comparison with the pinned upstream
  version remains future work.
