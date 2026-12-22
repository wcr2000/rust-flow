# ADR-027 — Run-level timeout

Status: accepted (RF-003 extension)
Date: 2026-12-23
Tickets: RF-003 (PRD P0); upstream triage 2026-12-22 deferred item #10
(apache/airflow#79494, metadata only)
Builds on: `docs/adr/ADR-002-sqlite-state-and-claims.md`,
`docs/adr/ADR-004-local-process-execution.md`

## Context

RF-001 and RF-004 limit each task attempt: `timeout_seconds` makes the runner
send SIGTERM to the process group, then SIGKILL after the grace period, and
the attempt ends `timed_out` (retried like a failure). That bounds one task,
not a run. A pipeline whose tasks each finish inside their own limit can
still run for hours, and stopping it early means someone calls
`rustflow cancel` or `POST /api/v1/runs/{id}/cancel` by hand.

A wall-clock limit on the whole run is what an operator asks for first ("fail
the nightly run if it is still going at 06:00"). An open upstream bug report
says its run timeout is not enforced for paused or finished runs and can
fail runs that already finished (apache/airflow#79494, triage 2026-12-22,
deferred item #10); that is a reminder of the edge cases this feature has to
get right. Only the issue's title and URL were recorded; no Airflow source,
docs or tests were consulted.

## Decisions

1. **`run_timeout_seconds` is a top-level pipeline key.** Optional integer,
   at least 1; absent means no limit. It is not a `defaults` key: it limits
   the run, not any one task. It is kept in the pipeline version snapshot
   like every other field, so a run is timed by the pipeline text it was
   created from.

2. **The clock starts when the run starts.** The limit is counted from
   `run.started_at`, the moment the run is admitted out of `queued`
   (RF-115), not from creation: a run waiting behind `max_active_runs` has
   not used any of its budget. Only a `running` run is checked. A run in
   `needs_review` is waiting for an operator and is not timed out, and a
   terminal run is never touched.

3. **A fired timeout is durable and happens once.** On the first scheduler
   tick where `now - started_at >= run_timeout_seconds * 1000` (integer
   milliseconds, compared in `i128` so a large limit cannot overflow), the
   scheduler records it in the store: it sets the run's existing durable
   `cancel_requested` flag and appends one `run_timeout` event whose detail
   is `run timeout <N>s exceeded`. No schema migration is needed:
   `event.kind` is free text. It does not write a `cancel_requested` event,
   so the reason stays distinguishable, and `Store::request_timeout`
   refuses (returns `false`, changes nothing) unless the run is `running`
   and has no cancel request yet. Because the flag is what every part of the
   engine already reads, a fired timeout survives a restart and is honoured
   by whichever scheduler ticks next. `Store::timed_out` answers "did the
   timeout fire" from that event.

4. **Waiting work is canceled; the run ends `failed`.** A timeout is treated
   like an operator cancel request from the next step on: `pending`,
   `ready`, `retry_wait`, `needs_review` and `mapped` tasks become
   `canceled`, a running task is left for its runner to stop through the
   usual cancel path, and no new work is admitted. The difference is the
   final state: a run whose timeout fired ends `failed`, not `canceled`,
   even when the task that was running finishes successfully after the
   limit. A run an operator canceled first stays `canceled`.

5. **The API and CLI say why.** `GET /api/v1/runs/{id}` and the response of
   `POST /api/v1/runs/{id}/cancel` gain `cancel_reason`: `"timeout"` when
   the timeout fired, `"request"` when an operator asked, `null` when no
   cancel was requested. The runs list keeps its existing shape (no
   `cancel_reason`). `rustflow status RUN_ID` prints `(timed out)` where it
   printed `(cancel requested)`.

6. **Out of scope.** Stopping a task process from the scheduler (the runner
   owns signals, ADR-004), a grace period before a timeout cancels waiting
   tasks, pausing the clock in `needs_review`, per-task timeouts (RF-001 and
   RF-004 already have `timeout_seconds`), a per-run override at trigger
   time, and a workflow-level default in `defaults`.

## Consequences

- A pipeline can bound its own run: `run_timeout_seconds: 3600` makes a run
  that is still `running` an hour after admission cancel its waiting tasks
  and end `failed`, with one `run_timeout` event in its history.
- No schema change: the store stays on schema version 19, and existing runs
  and pipelines are unaffected.
- The timeout is only as prompt as the scheduler tick: it fires on the first
  tick after the limit, and a task already running stops when the runner
  that owns it observes `cancel_requested`, not at the instant of the limit.
  A pipeline that should stop per attempt still needs `timeout_seconds` on
  the task.
- Tests: `crates/rustflow-dag/tests/rf003_run_timeout.rs` (schema accept and
  reject), `crates/rustflow-scheduler/tests/rf003_run_timeout.rs` (fire,
  once, ends `failed` even when the running task succeeds, queued runs do
  not use the clock, no field means no timeout, an earlier operator cancel
  stays `canceled`), `crates/rustflow-storage/tests/rf003_store.rs`
  (`request_timeout` / `timed_out`), `crates/rustflow-api/tests/rf007_api.rs`
  (`cancel_reason`) and `crates/rustflow-cli/tests/rf007_cli.rs`
  (`status` says `(timed out)`).
