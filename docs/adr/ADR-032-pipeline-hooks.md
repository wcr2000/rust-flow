# ADR-032 — Pipeline hooks: `on_success`, `on_failure` and `on_finish`

Status: accepted (RF-112 part 2)
Date: 2026-12-23
Tickets: RF-112 (PRD P1, pilot track issue #24)
Builds on: `specs/RF-112-trigger-rules.md`, `specs/RF-005-retry-and-recovery.md`,
`specs/RF-111-outputs-and-params.md`

## Context

Issue #24 proposed pipeline hooks as the recommended alternative to a pair
of notification tasks: a notification branch made of tasks leaves one
`skipped` task row per run, and the hook itself is not part of the DAG —
it reports what the run ended as, it does not gate anything downstream.
RF-112 shipped trigger rules, `skipped` and `allow_failure` without the
hooks; the spec status says so. This ADR settles what a hook is, when it
fires, how it is recorded and what input it gets, so the schema and the
runtime can ship as separate slices.

## Decisions

1. **Three top-level keys, one hook each.** `on_success`, `on_failure` and
   `on_finish` sit beside `tasks` (never inside it), each a mapping with
   `command` (required argv, the task rules) and the optional shared
   settings `timeout_seconds`, `max_attempts`, `retry_delay_seconds`,
   `idempotent`, `env`. They decode into `HookSpec`. A hook has no
   `depends_on`, `trigger_rule`, `allow_failure`, `map`, `produces`,
   `pool`, `runtime`, container fields, sensor or `max_concurrency`: those
   only make sense inside the DAG, and unknown keys are reported as
   `unknown-field` at the hook's path. Pipeline-level `defaults` do not
   apply to hooks; unset settings mean no timeout, one attempt, no retry
   delay and `idempotent: false`, the task defaults.

2. **Placeholders in a hook are `${params.NAME}` and `${run.FIELD}` only.**
   `params` and `run` are known when the hook starts and do not depend on
   a DAG position. `${output.TASK}` and `${map.…}` are refused at validate
   time with `invalid-value` naming the hook, and an undeclared parameter
   is refused as it is on a task. The env value references (`from_env`,
   `secret`, `variable`, `k8s_secret`) keep the task rules; a hook is a
   process run, so a `k8s_secret` reference is refused at run time by the
   same check a process task hits.

3. **When a hook fires is decided from the run's outcome, once.** The run
   outcome is aggregated over the pipeline's tasks only (RF-112: `skipped`
   and `allow_failure` count as success). A run that ends `succeeded` fires
   `on_success`; a run that ends `failed` fires `on_failure`; a run that
   ends `canceled` fires neither. `on_finish` fires for `succeeded` and
   `failed` runs. At most one attempt sequence of each hook runs per run,
   and `on_finish` starts after the outcome hook's last attempt ends (also
   when that hook failed); without an outcome hook it starts at once. The
   run outcome is recorded first and is never changed by a hook.

4. **A fired hook is recorded like a task, under a reserved ID.** Storage
   reuses `task_instance` and `attempt` with task IDs `@on_success`,
   `@on_failure`, `@on_finish`. `@` is not allowed in a pipeline task ID
   (`is_identifier`), so a hook can never collide with a task, and no name
   is reserved away from pipeline authors. Hook rows get the same retry,
   backoff, lease, fencing, attempt numbering and log capture as a task
   attempt. They are excluded from the run outcome, from
   `max_active_runs` and from the unserved-worker count, and a hook that
   does not fire creates no row. A hook that ends `failed` or
   `needs_review` is visible as such (its row, its log, and a
   `rustflow status` line per hook) and never fails or retries the run.
   No schema migration is needed: the tables and states already fit.

5. **The run summary reaches the hook as a JSON file whose path is in the
   environment.** The worker writes the summary once when the hook first
   becomes due, into the run's state directory, and sets
   `RUSTFLOW_RUN_SUMMARY` to its path for every attempt of every hook of
   that run (beside the existing `RUSTFLOW_RUN_ID`, `RUSTFLOW_TASK_ID` and
   `RUSTFLOW_ATTEMPT`; `RUSTFLOW_TASK_ID` is the hook's `@` ID). The
   summary has `run_id`, `key`, `pipeline`, `state`, `trigger`,
   `logical_start`, `logical_end`, and `tasks`: an array of
   `{id, state, attempts}` for every task of the run, ordered by ID. It
   carries no params, environment, secrets or connection values. The file
   is written by the worker from store reads, never by the task, and a
   retry sees the same file.

6. **Why not express hooks as tasks with trigger rules.** A task pair has
   to be wired into the DAG, shows a `skipped` row for the branch that did
   not run, and is evaluated while the run is still `running`; a hook must
   run after the run's outcome is final and carry that outcome with its
   task list. Keeping hooks out of `tasks` also keeps them out of plans,
   parameter validation and map expansion.

## Consequences

- A pipeline can declare its notification branch as three one-line
  commands instead of two tasks, with no skipped rows in a run.
- Validation now accepts the three hook keys; until the execution slice
  lands they are parsed and snapshot-stored but never run, so an operator
  relying on a hook must wait for that slice. The spec marks the part.
- Hook rows live beside task rows under reserved IDs, so `task_instance`
  readers that list every row of a run (status, export, retention) must
  split them into `hooks` rather than `tasks`; the dashboard, API and CLI
  slices carry that split.
- A hook cannot wait for or read a task's output; use a task when the
  report needs task output. A hook failure is bounded by its own
  `max_attempts`, not by the run's.
- No new dependency, no schema migration, no network change.
