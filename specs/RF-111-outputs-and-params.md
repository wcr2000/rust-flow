# RF-111 / RF-119 — Task outputs and run parameters

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issues #23 and #31); no Airflow code was consulted. RustFlow is
Rust-only, so the Python-argument parts of those issues do not apply.
Builds on: RF-004 (executor), RF-005 (results), RF-007 (runner, API, CLI),
RF-008 (redaction).

## Placeholders

Task `command` elements and literal `env` values may contain placeholders.
Only `${` directly followed by `params.`, `run.` or `output.` (or
`map.` in a mapped task, RF-117) starts one, so shell syntax such as `${HOME}` or `${VAR%%-*}` passes through unchanged
(a dot is not allowed in shell variable names).

| Placeholder | Value |
|---|---|
| `${params.NAME}` | the run's value of a declared parameter |
| `${run.id}`, `${run.key}`, `${run.trigger}` | the run's ID, run key and trigger (`manual`, `schedule`, or `dataset` from RF-121) |
| `${run.logical_start}`, `${run.logical_end}` | the scheduled interval, in Unix milliseconds; empty for manual and dataset runs |
| `${output.TASK}` | the whole output of upstream task `TASK` |
| `${output.TASK.a.b.0}` | a field of it: object keys, or array indices as numbers |

Values are written as text: strings as they are, numbers and booleans as
written, `null` (or no output) as the empty string, arrays and objects as
compact JSON. `$${params.` (likewise `$${run.`, `$${output.`) writes the
text literally (so `$$${params.x}` is `$${params.x}`, not `$` and the
value). There are no expressions, no nesting and no recursion: a
substituted value is never scanned again. A value containing NUL stops the
task before it starts.

Task IDs may contain dots. `${output.a.b.k}` reads from the longest
dependency ID that the reference starts with, by whole segments: with
`depends_on: [a, a.b]` it is field `k` of `a.b`. Path segments are 1 or
more characters of `[A-Za-z0-9_-]`; keys with other characters cannot be
addressed (read the whole output instead).

**Parameters and outputs in shell scripts.** A placeholder inside a
`sh -c` script becomes part of the script, and parameter values come from
whoever starts the run. Pass values through `env` and quote them in the
script instead:

```yaml
command: [sh, -c, 'process --date "$DATE"']
env:
  DATE: "${params.date}"
```

or restrict the parameter with `allowed`.

Checked when the pipeline is loaded (`invalid_value` at the element's path):
the placeholder parses; `params.NAME` is declared; `output.TASK` names a
task in this task's own `depends_on`.

Checked when the task starts: a path into an output that does not exist
fails the attempt before the process starts (`SpawnFailed`, message in the
attempt's system log). An upstream task with no output (it reported none,
or did not succeed and the task runs under a rule such as `all_done`)
renders as the empty string.

## Task outputs (RF-111)

Every task process gets these environment variables. Pipeline `env` keys
starting with `RUSTFLOW_` are refused (`invalid_value`).

| Variable | Value |
|---|---|
| `RUSTFLOW_OUTPUT_FILE` | path of a file the task may write its output to |
| `RUSTFLOW_RUN_ID` | the run's ID |
| `RUSTFLOW_TASK_ID` | the task's ID |
| `RUSTFLOW_ATTEMPT` | the attempt number, from 1 |

The file is in a directory private to the runner (mode 0700), named per
attempt, and removed after the attempt. If that directory cannot be
created, tasks still run, without `RUSTFLOW_OUTPUT_FILE`, and the attempt's
system log says why. If the process exits 0 (also when the runner is
shutting down and the process had already finished) and the path holds a
file that is not empty (whitespace only counts as empty):

1. anything other than a regular file at the path (a FIFO, device,
   directory, or a symlink to one) is refused without being opened;
2. at most 65,536 bytes are read; more is refused;
3. the text must be UTF-8 and one JSON value (RFC 8259, at most 64 nested
   arrays/objects, no duplicate keys);
4. every string in it, keys included, is redacted with the attempt's
   secrets and patterns (RF-008) in its decoded form, so redaction never
   breaks the JSON and secrets written with escapes are still found;
   numbers and booleans are left as they are;
5. it is stored as compact JSON in `task_output`, in the same transaction
   that records the success, keyed by run and task.

A refused output makes the attempt `failed` (exit code 0, the reason in its
error and system log), and RF-005 retries it if attempts remain. Only the
attempt that succeeds stores an output, so a retried task never shows a
stale value. Outputs are metadata for passing small values (keys, counts,
paths); bulk data belongs in storage, with its location as the output.

API: `GET /api/v1/runs/{id}/tasks/{task}/output` returns
`{"run_id","task_id","attempt_id","value","created_at"}`, or `"value": null`
when the task has no output.

## Run parameters (RF-119)

```yaml
params:
  date:   { type: string,  default: "today" }
  batch:  { type: integer, default: 500, min: 1, max: 10000 }
  mode:   { type: string,  default: full, allowed: [full, incremental] }
  dry:    { type: boolean, default: false }
```

| Key | Meaning |
|---|---|
| `type` | `string`, `integer` (64-bit), `number` or `boolean` (required) |
| `default` | value used when a run does not give one; scheduled runs always use defaults (required) |
| `allowed` | non-empty list; if given, the only values accepted |
| `min`, `max` | bounds, for `integer` and `number` only |

At most 64 parameters; names are 1–64 characters of `[A-Za-z0-9_-]`, not
starting with `-`. The
default must satisfy `allowed`, `min` and `max`.

A manual run may give values:

- API: `POST /api/v1/workflows/{name}/runs` with body
  `{"params": {"batch": 100}}` (`"params": null` means the defaults).
  JSON types must match: `integer` takes an integral number (`100`,
  `100.0`, `1e2`), `number` any finite number; strings may not contain NUL.
  Numbers are compared in canonical form, so `1.50` equals a default of
  `1.5`. An unknown or ill-typed
  parameter, or a value outside its bounds, is `422 invalid_params`. Any
  other top-level body field is `400`.
- CLI: `rustflow run FILE --param batch=100 --param mode=incremental`.
  The text is read by the declared type (`true`/`false` for booleans).

The run stores every parameter's value as a JSON object sorted by name
(`run.params`), or nothing when every value equals its default, so a run
started without parameters and one started with exactly the defaults are
the same for idempotency. Reusing an idempotency key with different
parameters is a `409` conflict. The API shows `params` on runs (`null` for
defaults).

## Upgrading

Pipelines that set `env` keys starting with `RUSTFLOW_`, or whose commands
contain the literal text `${params.`, `${run.` or `${output.`, no longer
load. That includes the stored snapshots of runs created before the
upgrade, so finish or cancel such runs first.

## Storage

Migration 5 adds `run.params` (TEXT, NULL = defaults) and the
`task_output` table (one row per task instance, value 1–65,536 bytes,
referencing its attempt and task instance).

## Tests

- `crates/rustflow-dag/tests/rf111_schema.rs`: parameter declarations and
  their errors; placeholder checks; shell syntax untouched; reserved names.
- `crates/rustflow-scheduler/tests/rf111_outputs.rs`: end to end through
  the runner: output stored and read downstream with paths, parameters and
  run fields rendered, bad and oversized outputs fail the attempt, only the
  succeeding attempt's output is kept, a missing path stops the task before
  it starts, secrets are redacted in outputs; parameter checks from JSON and
  text, normalization to defaults, and key reuse with other parameters.
- `crates/rustflow-api/tests/rf111_api.rs`: run creation with params,
  errors, `params` on runs, the output endpoint.
- `crates/rustflow-cli/tests/rf007_args.rs`: `--param` parsing.
- Unit tests: JSON parser (`rustflow-core`), template parser
  (`rustflow-dag`).
