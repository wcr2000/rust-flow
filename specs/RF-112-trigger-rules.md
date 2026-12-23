# RF-112 — Trigger rules, the `skipped` state and failures that do not fail the run

Status: implemented — trigger rules, `skipped` and `allow_failure`, and
pipeline hooks (`on_success`, `on_failure`, `on_finish`: schema, record,
process, and the `hooks` split in `rustflow status`, the API, export and
retention; ADR-032)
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

## Pipeline hooks (part 2)

Notification branches can be declared as hooks instead of tasks:
`on_success`, `on_failure` and `on_finish` are top-level pipeline keys, each
one command that runs once when a run ends (`docs/adr/ADR-032-pipeline-hooks.md`).

| Key | Type | Required | Default | Meaning |
|---|---|---|---|---|
| `command` | list of strings (argv) | yes | — | program and arguments, the task command rules |
| `timeout_seconds` | integer | no | no limit | per-attempt timeout, ≥ 1 |
| `max_attempts` | integer | no | 1 | attempts including the first, 1–100 |
| `retry_delay_seconds` | integer | no | 0 | base retry delay, 0–86400 |
| `idempotent` | boolean | no | `false` | whether a second execution is harmless |
| `env` | mapping | no | `{}` | the task env rules (`from_env`, `secret`, `variable`, `k8s_secret`; literal values) |

A hook has no `depends_on`, `trigger_rule`, `allow_failure`, `map`,
`produces`, `pool`, `runtime`, container fields, `sensor` or
`max_concurrency`; `defaults` do not apply to hooks.

```yaml
version: 1
name: export_with_alerts
tasks:
  export:
    command: ["export"]
on_success:
  command: ["notify", "ok", "${run.id}"]
on_failure:
  command: ["notify", "failed", "${run.id}"]
  retry_delay_seconds: 10
on_finish:
  command: ["audit", "--summary", "${params.batch}"]
params:
  batch: { type: integer, default: 500 }
```

Placeholders in a hook are `${params.NAME}` and `${run.FIELD}` only;
`${output.…}` and `${map.…}` are refused. When the run ends `succeeded`
the hook that fires is `on_success`, then `on_finish`; when it ends
`failed`, `on_failure`, then `on_finish`; a `canceled` run fires neither.
The run outcome is final before a hook starts and a failed hook changes
nothing about it. A hook that fires is recorded once per run as a
task-like row (`@on_success`, `@on_failure`, `@on_finish`) with attempts,
retry and logs; a hook that does not fire has no row. Each attempt gets
`RUSTFLOW_RUN_SUMMARY`, the path of a JSON file with the run id, key,
pipeline name, state, trigger, logical interval and every task's id,
state and attempts — no params, env or secrets.

Execution ships in slices: slice 1 records the
hooks a run fires — the outcome hook and `@on_finish` become task-like rows
(`hook` events) once the run's outcome is final, `@on_finish` waits
`pending` until the outcome hook has ended, a canceled run records none, a
hook retry starts when its delay has passed, and a hook row never changes
the run's outcome. Slice 2 starts the rows as processes: a runner claims
a ready hook row like a task and runs the hook's command with the hook's
timeout, retry settings and env, `${params.NAME}` and `${run.FIELD}`
resolved, no output file, and `RUSTFLOW_RUN_SUMMARY` — the path of a JSON
file the worker writes once per run into its private directory with
`run_id`, `key`, `pipeline`, `state`, `trigger`, `logical_start`,
`logical_end` and `tasks` (`id`, `state`, `attempts` for every task of the
run, ordered by ID; hook rows left out, and no params, env or secrets).
The same file serves every attempt and both hooks of the run.

Slice 3 splits hook rows from task rows wherever a run's rows are listed:

- `rustflow status RUN` prints the task lines as before, hook rows left
  out, then one line per hook row: `hook @on_success succeeded attempts
  1/1` (the same state and attempt columns as a task line).
- `GET /runs/{id}/tasks` answers `tasks` with the pipeline's tasks only and
  `hooks` with the run's hook rows, each a task object with its
  `attempt_history`, both arrays in task ID order (`@on_failure`,
  `@on_finish`, `@on_success`). An empty `hooks` array when no hook fired.
- `rustflow export` writes `run.json` with the same `tasks` / `hooks`
  split and writes a hook attempt's log under `logs/<hook ID>/`.
- `prune-history` counts hook rows as `hook instances` in its report,
  apart from `task instances`; a hook row is deleted with its run like any
  other row.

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
| a hook is not a mapping, or has no `command` | `invalid_type` / `missing_field` at `on_success`, `on_failure` or `on_finish` |
| a hook names a DAG-only field (`depends_on`, `trigger_rule`, …) | `unknown_field` at `<hook>.<field>`, listing the hook fields |
| a hook command is empty, or a hook setting is out of range or ill-typed | `invalid_value` / `invalid_type` at `<hook>.<field>` |
| a hook uses `${output.…}` or `${map.…}`, or an undeclared `${params.…}` | `invalid_value` at the command element or env key |

## Tests

- `crates/rustflow-scheduler/tests/rf112_rules.rs`: the decision table for
  every rule against every pair of ended upstream states; a property test
  that every early decision equals the decision after any completion of the
  waiting tasks; notification pipelines on success and failure; skip
  propagation through a chain; `allow_failure` with `all_done`; a diamond
  finishing in both orders.
- `crates/rustflow-dag/tests/rf112_schema.rs`: defaults and diagnostics.
- `crates/rustflow-dag/tests/rf112_hooks_schema.rs`: absent hooks; every
  hook setting parsing; hook diagnostics at the hook path (DAG-only fields,
  empty command, bad numbers and booleans, bad env); hook placeholders
  (`${params.…}` and `${run.…}` accepted, `${output.…}`, `${map.…}` and
  undeclared parameters refused).
- `crates/rustflow-core/tests/rf003_state.rs`: updated transition table.
- `crates/rustflow-scheduler/tests/rf112_hooks.rs`: a succeeded run records
  `@on_success` then `@on_finish`; a failed run `@on_failure`; `@on_finish`
  waits for the outcome hook; a hook that fails never changes the run; a
  hook retry starts after its delay; `@on_finish` alone starts at once; a
  canceled run records none; no hook, no row; a row is recorded once.
- `crates/rustflow-scheduler/tests/rf112_hooks_run.rs`: a succeeded run
  runs `@on_success` then `@on_finish` as processes, each with the run
  summary file; a failed run runs `@on_failure` and `@on_finish` and its
  summary says `failed`; `@on_finish` starts after the outcome hook has
  ended; a hook retry is started and sees the same summary file.
- `crates/rustflow-api/tests/rf112_hooks_api.rs`: `GET /runs/{id}/tasks`
  and the export JSON put hook rows under `hooks` and the tasks under
  `tasks`, each hook with its `attempt_history`; an empty `hooks` array
  when no hook fired.
- `crates/rustflow-cli/tests/rf112_hooks_cli.rs`: `rustflow status` prints
  one `hook` line per hook row after the task lines; `rustflow export`
  writes the hook's log under `logs/<hook ID>/`; `prune-history` reports
  `hook instances` apart from `task instances`.
- `crates/rustflow-storage/tests/rf118_history.rs`: hook rows are counted
  as `hooks`, not as `task_instances`.
- Storage unit test: migration 4 on a version-3 database with data.
