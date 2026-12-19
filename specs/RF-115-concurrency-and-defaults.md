# RF-115 — Run and task concurrency limits, pipeline-level defaults

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #27); no Airflow code was consulted.
Builds on: RF-003 (claims), RF-005 (retry policy), RF-006 (schedules).

## Pipeline fields

| Key | Where | Type | Default | Meaning |
|---|---|---|---|---|
| `max_active_runs` | top level | integer 1–1000 | no limit | most runs of this pipeline that are `running` or `needs_review` at once |
| `defaults` | top level | mapping | none | task settings applied to every task that does not set them |
| `max_concurrency` | task | integer 1–10000 | no limit | most `running` attempts of this task across all runs of the pipeline, mapped copies (RF-117) included |

`defaults` accepts `timeout_seconds`, `max_attempts`, `retry_delay_seconds`
and `idempotent`, with the same types and ranges as the task fields. A task's
own value always wins. Unknown keys in `defaults` are errors, like anywhere
else in the schema.

```yaml
version: 1
name: hourly_export
schedule: "0 * * * *"
max_active_runs: 1          # never overlap with the previous run
defaults:
  max_attempts: 3
  retry_delay_seconds: 30
  timeout_seconds: 600
tasks:
  export:
    command: ["export-partitions"]
    max_concurrency: 4      # at most 4 running across all runs
  report:
    command: ["report"]
    depends_on: [export]
    max_attempts: 1         # overrides the default
```

## Run admission

A new run starts in `queued` with every task `pending`, as before. The
scheduler tick *admits* a queued run, moving it to `running`, only when:

1. its cancellation was not requested;
2. fewer than `max_active_runs` runs of the same pipeline are `running` or
   `needs_review` (a run waiting for an operator still counts, because it
   may have done part of its work); and
3. no older queued run of the same pipeline (by creation time, then
   insertion order) is waiting, so runs start in the order they were
   created.

Checks 2 and 3 apply only when `max_active_runs` is set. All three checks
and the state change happen in one write transaction, so two schedulers
cannot both admit past the limit. A run that is not admitted keeps its tasks
`pending`; nothing about it is skipped or dropped. Scheduled runs and manual
runs follow the same rule. A canceled queued run goes to `canceled` without
being admitted.

The limit used is the one in the run's own snapshot.

A queued run leaves `queued` only by admission or to `canceled`; the run
state that tick derives from task states never moves a run out of `queued`.
If a cancel is requested between the tick reading the run and admitting it,
admission reports `CancelRequested`, the run's tasks are left `pending`, and
the next tick cancels them.

Every queued run now goes through admission, with or without a limit. The
`run_state` event for queued → running carries the detail `admitted` (or
`admitted (max_active_runs N)`), and in the tick report this change comes
before the task changes of the same run.

The tick report lists each queued run that was not admitted with its
reason: `AtLimit { active, limit }` or `BehindOlderRun`.

### Runs started from the command line

`rustflow run` executes only its own run, so its ticks admit only that run
(`tick_scoped`); they never start another queued run they would not execute.
While its run waits, it prints once to stderr, and again when the reason
changes:

```
run <id> is waiting to start: 1 run(s) of the pipeline are active (max_active_runs 1)
```

If it is interrupted (SIGINT/SIGTERM) before its run was admitted, it
requests cancellation of the run, so a run that never started does not hold
up later runs of the pipeline.

### A run whose snapshot cannot be read

A queued run whose snapshot cannot be loaded is skipped by every tick (as
before) and is never admitted. Because admission is first in first out, it
also holds up newer runs of the same pipeline when a limit is set. Cancel it
(`rustflow cancel <run>`); queued runs with a requested cancel do not hold
up others.

## Task concurrency

`max_concurrency` is checked inside the claim transaction (RF-003): if that
many task instances of the same task ID (or its mapped copies `id[n]`) are
`running` in any run of the same pipeline, the claim fails with
`LimitReached` and the task stays `ready`. The runner treats this like a
lost race and tries again on a later step. The count uses `running`
attempts, which claim and finish keep in step with `running` task
instances, so it uses the `attempt_by_state` index and does not slow down
as history grows.

## Errors

| Case | Result |
|---|---|
| `max_active_runs: 0`, `max_concurrency: 0` or out of range | `invalid_value` diagnostic at the field's path |
| wrong type in `defaults` | `invalid_type` at `defaults.<key>` |
| unknown key in `defaults` | `unknown_field` at `defaults.<key>` |

## Tests

- `crates/rustflow-dag/tests/rf115_defaults.rs`: defaults applied and
  overridden, diagnostics and bounds.
- `crates/rustflow-scheduler/tests/rf115_limits.rs`: a queued run waits
  behind the limit and starts after the active run ends; the waiting reason
  is reported; first-in-first-out admission; scheduled and manual runs under
  one limit; cancel of a waiting run, and a canceled run not holding up
  later ones; `CancelRequested` from admission; `needs_review` counting as
  active; the limit is per pipeline; scoped ticks admit only their run; the
  task limit holds across runs and under two store connections.
- `crates/rustflow-cli/tests/rf115_cli.rs`: `rustflow run` reports waiting
  and cancels its unstarted run when interrupted.
- Unit test in the storage crate: `base_task_id`.

Not covered by a test: two schedulers admitting in the same instant (the
admission transaction is `BEGIN IMMEDIATE`, as for claims).
