# RF-103 — Task outputs passed between tasks (XCom-like)

Status: implemented — the contract ships in
`specs/RF-111-outputs-and-params.md` (task outputs, RF-111; run
parameters, RF-119). This spec owns the PRD RF-103 row and states how
each clause of its gate is met.
Upstream reference: none. Behavior comes from the RustFlow PRD (RF-103
row) and issues #23 and #31; no Airflow code, docs or tests were
consulted. RustFlow is Rust-only, so the Python SDK and importer parts of
the row do not apply.
Builds on: RF-004 (executor), RF-005 (results), RF-007 (runner, API, CLI),
RF-008 (redaction).

## PRD row

| ID | Feature | Gate |
|---|---|---|
| RF-103 | XCom-like small task outputs | bounded size, per-attempt, readable by declared downstream tasks only. (Python SDK/importer dropped 2026-12-19: RustFlow is Rust-only, see #34) |

## Gate, clause by clause

### Bounded size

A task writes its output to the file named by `RUSTFLOW_OUTPUT_FILE`. At
most 65,536 bytes (`MAX_OUTPUT_BYTES`) are read; a larger file is refused
and the attempt fails (the reason in its error and system log), so RF-005
retries it when attempts remain. The value must be one JSON value and is
stored as compact JSON; the compact form is checked against the same
limit after redaction. Outputs are for small values (keys, counts, paths):
bulk data belongs in storage, with its location as the output.
Where: `crates/rustflow-core/src/lib.rs` (`MAX_OUTPUT_BYTES`),
`crates/rustflow-scheduler/src/runner.rs` (`read_output`).
Tests: `an_oversized_output_is_refused` (`rf111_outputs.rs`).

### Per-attempt

`RUSTFLOW_OUTPUT_FILE` is a path in a directory private to the runner
(mode 0700), named per attempt (`RUSTFLOW_ATTEMPT`) and removed after the
attempt. Only the attempt that succeeds stores an output, keyed by run and
task and referencing the attempt that wrote it, so a retried task never
shows a stale value from a failed attempt.
Where: `crates/rustflow-scheduler/src/runner.rs`; `task_output` table
(migration 5, SQLite and PostgreSQL), `Store::output`
(`crates/rustflow-storage/src/lib.rs`).
Tests: `only_the_succeeding_attempt_keeps_its_output`,
`bad_outputs_fail_the_attempt_and_retry`,
`shutdown_keeps_the_output_of_a_finished_process` (`rf111_outputs.rs`).

### Readable by declared downstream tasks only

Tasks read an output through placeholders: `${output.TASK}` or
`${output.TASK.a.b}` in a task's `command` elements and literal `env`
values (RF-111). Loading the pipeline refuses a placeholder that names a
task outside that task's own `depends_on` (`invalid_value` at the
element's path); the same rule covers `map.over` in a mapped task.
At run time the value is read from `task_output` for the run and that
upstream task: a path that does not exist stops the attempt before the
process starts, and an upstream with no output renders as the empty
string.
Where: `crates/rustflow-dag/src/template.rs`,
`crates/rustflow-dag/src/schema.rs` (`check_placeholders`).
Tests: `placeholders_are_checked_against_params_and_upstream`
(`rf111_schema.rs`), `outputs_flow_downstream_with_params_and_run_fields`,
`a_missing_output_path_stops_the_task_before_it_starts`,
`an_upstream_without_output_renders_empty`,
`dotted_task_ids_are_read_by_the_longest_dependency` (`rf111_outputs.rs`).

The HTTP endpoint `GET /api/v1/runs/{id}/tasks/{task}/output` is an
operator read of the same stored value: an authenticated token whose
project allowlist covers the run (`check_run_project`), like the other run
reads (RF-105). The declared-downstream rule is the task-to-task contract;
it is not a per-task restriction on the API.
Where: `crates/rustflow-api/src/handlers.rs` (`task_output`).
Tests: `the_output_endpoint_returns_the_stored_value` (`rf111_api.rs`).

## Failure cases

| Case | Result | Test |
|---|---|---|
| Output file larger than 65,536 bytes | attempt `failed`; reason in its error and system log | `an_oversized_output_is_refused` |
| Output is not one valid JSON value (also: duplicate keys, nesting deeper than 64 levels) | attempt `failed` | `bad_outputs_fail_the_attempt_and_retry` |
| The output path is a FIFO, device, directory or a symlink to one | refused without being opened | `a_fifo_at_the_output_path_is_refused_without_blocking` |
| A placeholder names a task outside `depends_on` | pipeline rejected at load, `invalid_value` | `placeholders_are_checked_against_params_and_upstream` |
| A placeholder path into the output does not exist | attempt fails before the process starts | `a_missing_output_path_stops_the_task_before_it_starts` |
| The upstream task has no output (it reported none, or did not succeed under a rule such as `all_done`) | renders as the empty string | `an_upstream_without_output_renders_empty` |
| A secret was written into the output, also with JSON escapes | stored value redacted, JSON stays valid | `redaction_keeps_outputs_valid_and_finds_escaped_secrets`, `secrets_are_redacted_from_outputs` |

Untested path: the runner's private output directory failing to be
created (tasks then run without `RUSTFLOW_OUTPUT_FILE` and the attempt's
system log says why) has no dedicated test.

## Tests

The contract this row maps to lives in `specs/RF-111-outputs-and-params.md`; its tests are:

- `crates/rustflow-scheduler/tests/rf111_outputs.rs`
- `crates/rustflow-dag/tests/rf111_schema.rs`
- `crates/rustflow-api/tests/rf111_api.rs`

## Acceptance

- [x] Bounded size: 65,536-byte limit, refused above it, compact JSON
      stored, bulk data kept outside the output.
- [x] Per-attempt: a path named per attempt, only the succeeding attempt
      stores its output.
- [x] Readable by declared downstream tasks only: placeholders checked
      against the task's own `depends_on` at load; the API read is gated
      by token authentication and the project allowlist.
- [x] Python SDK and importer dropped (Rust-only scope, #34); no part of
      this row depends on running Python operators.
