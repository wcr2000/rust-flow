# RF-112 — Trigger rules, the `skipped` state and failures that do not fail the run

Status: implemented (pipeline hooks from issue #24 are not part of this
change; trigger rules cover the notification use case)
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #24); no Airflow code was consulted.
Builds on: RF-003 (states), RF-005 (tick, failure propagation).

## Task fields

| Key | Type | Default | Meaning |
|---|---|---|---|
| `trigger_rule` | string | `all_success` | when the task runs, given how its upstream tasks ended |
| `allow_failure` | boolean | `false` | if the task ends `failed`, the run does not fail because of it |

## Upstream outcome classes

| Class | Task states |
|---|---|
| succeeded | `succeeded` |
| failed | `failed`, `upstream_failed` |
| canceled | `canceled` |
| skipped | `skipped` |
| waiting | every non-terminal state (`pending`, `ready`, `running`, `retry_wait`, `needs_review`, `mapped`) |

## Rules

Each rule is checked top to bottom; the first line that applies decides.
"Early" lines may decide while some upstream task is still waiting; every
other line needs all upstream tasks ended. Early lines are only those whose
answer no later outcome can change, so the decision never depends on the
order in which upstream tasks finish.

| Rule | Decision |
|---|---|
| `all_success` | any failed → `upstream_failed` (early); any waiting → wait; any canceled → `canceled`; any skipped → `skipped`; else → `ready` |
| `all_done` | any waiting → wait; else → `ready` |
| `none_failed` | any failed → `upstream_failed` (early); any waiting → wait; any canceled → `canceled`; else → `ready` (skipped is fine) |
| `one_failed` | any failed → `ready` (early); any waiting → wait; any canceled → `canceled`; else → `skipped` |
| `all_failed` | any waiting → wait; any canceled → `canceled`; all failed → `ready`; else → `skipped` |
| `one_success` | any succeeded → `ready` (early); any waiting → wait; any canceled → `canceled`; any failed → `upstream_failed`; else → `skipped` |

A task with no upstream tasks is always `ready`, whatever its rule.

`skipped` is terminal. A skipped upstream task skips an `all_success`
dependent and is fine for `none_failed`, so skipping spreads only as far as
the rules say.

Compared with RF-005, one detail changes for `all_success`: a canceled
dependency now cancels its dependents only once every other dependency has
ended (before, it did so at once). A run cancel is unaffected, because it
cancels every waiting task of the run directly.

## Run outcome

The run state is aggregated as in RF-003, with two additions:

- `skipped` counts as a success;
- a `failed` task with `allow_failure: true` counts as a success.

A task that never ran because an upstream task failed is `upstream_failed`
and still fails the run. A notification task that runs on failure
(`one_failed`) and succeeds does not turn a failed run green: the failed
task still fails it.

`allow_failure` does not change what dependents see: the task is still
`failed` for their rules. To keep going after a task that may fail, give
the dependent `all_done`, and mark the task `allow_failure` so the run can
still succeed.

## Example

```yaml
version: 1
name: export_with_alerts
tasks:
  export:
    command: ["export"]
  notify_ok:
    command: ["notify", "ok"]
    depends_on: [export]          # all_success (default)
  notify_failed:
    command: ["notify", "failed"]
    depends_on: [export]
    trigger_rule: one_failed      # runs only when export failed
  cleanup:
    command: ["cleanup"]
    depends_on: [export]
    trigger_rule: all_done        # always runs
    allow_failure: true           # a failed cleanup does not fail the run
```

When `export` succeeds: `notify_ok` and `cleanup` run, `notify_failed` is
`skipped`, and the run succeeds. When `export` fails: `notify_failed` and
`cleanup` run, `notify_ok` is `upstream_failed`, and the run fails.

## Storage

Migration 4 adds `skipped` and `mapped` (RF-117) to the task state check and
`dataset` (RF-121) to the run trigger check. SQLite cannot alter a check, so
the migration rebuilds `run` and `task_instance`, keeping every row and its
rowid, with foreign keys switched off for the migration (SQLite's documented
procedure) and `PRAGMA foreign_key_check` run before commit. It also adds an
index on `task_instance(state)`. Only references into the rebuilt tables
(from `task_instance` and `attempt`) are checked; a broken one aborts the
migration with the table and rowid named, and nothing is changed.

The copy holds the database's write lock for as long as it takes (seconds
per million task instances). While migrations run, a store waits up to ten
minutes for the lock instead of the usual five seconds. **Stop every
RustFlow process using the database (servers, workers, `rustflow run`)
before starting a version that upgrades it to schema 4**, and take a
backup first: older binaries refuse a version-4 database only when they
open it, not while they are running.

## Errors

| Case | Result |
|---|---|
| unknown `trigger_rule` name | `invalid_value` at `tasks.<id>.trigger_rule`, listing the rules |
| `trigger_rule` not a string, `allow_failure` not a boolean | `invalid_type` |

## Tests

- `crates/rustflow-scheduler/tests/rf112_rules.rs`: the decision table for
  every rule against every pair of ended upstream states; a property test
  that every early decision equals the decision after any completion of the
  waiting tasks; notification pipelines on success and failure; skip
  propagation through a chain; `allow_failure` with `all_done`; a diamond
  finishing in both orders.
- `crates/rustflow-dag/tests/rf112_schema.rs`: defaults and diagnostics.
- `crates/rustflow-core/tests/rf003_state.rs`: updated transition table.
- Storage unit test: migration 4 on a version-3 database with data.
