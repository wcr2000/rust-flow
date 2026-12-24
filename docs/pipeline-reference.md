# Pipeline YAML reference

Reference for RustFlow pipeline files (schema version 1), from
`crates/rustflow-dag/src/schema.rs`, `template.rs` and the specs under
`specs/` named in each row.

A pipeline is one YAML file. It names a set of tasks and the dependencies
between them. Each task runs a command: an argv list (program first, then
arguments), never a shell string. A task runs as a process on a worker
(`runtime: process`, the default) or in a container (`runtime: container`).

Check a file before you use it:

```
rustflow validate FILE...
```

It prints `ok: FILE: NAME (N tasks)` or every diagnostic (path, message,
kind), and exits 1 if any file is invalid. It touches no state (RF-007).

## Examples

Minimal:

```yaml
version: 1
name: hello
tasks:
  greet:
    command: [echo, "hello"]
```

Fuller, using most keys:

```yaml
version: 1
name: nightly_orders
schedule: "30 2 * * MON-FRI"        # 02:30 local time on weekdays
timezone: Asia/Bangkok
catchup: false
max_active_runs: 1                  # never overlap with the previous run

defaults:                           # applied to every task that does not set them
  timeout_seconds: 600
  max_attempts: 3
  retry_delay_seconds: 30
  idempotent: true

params:
  date:  { type: string,  default: "today" }
  batch: { type: integer, default: 500, min: 1, max: 10000 }
  mode:  { type: string,  default: full, allowed: [full, incremental] }
  ratio: { type: number,  default: 0.5, min: 0, max: 1 }
  dry:   { type: boolean, default: false }

trigger:                            # also start a run when this dataset is updated
  datasets: [warehouse/customers]
  mode: any

tasks:
  list_files:                       # writes {"files": [...]} to $RUSTFLOW_OUTPUT_FILE
    command: [/opt/etl/list-files, --date, "${params.date}", --mode, "${params.mode}"]
    env:
      API_URL: "https://api.example.com"
      API_TOKEN: { from_env: EXAMPLE_API_TOKEN }
      RUN_REF: "${run.id}/${run.trigger}"

  process:                          # one copy per element of list_files' "files"
    depends_on: [list_files]
    map:
      over: list_files
      path: files
      max_copies: 500
    max_concurrency: 8
    pool: big
    command: [/opt/etl/process-file, "${map.item}", --index, "${map.index}", --batch, "${params.batch}"]

  load:
    depends_on: [process]
    command: [/opt/etl/load, "${output.process}"]   # JSON list of the copies' outputs
    produces: [warehouse/orders]
    idempotent: false
    max_attempts: 1

  train:
    depends_on: [load]
    runtime: container
    image: registry.example.com/train:2.3
    resources: { cpu: "4", memory: 16Gi }
    node_selector: { example.com/node-class: large }
    labels: { team: data }
    annotations: { example.com/owner: "data-team" }
    timeout_seconds: 7200
    command: [train, --since, "${run.logical_start}", --until, "${run.logical_end}"]

  notify_failed:
    depends_on: [load, train]
    trigger_rule: one_failed
    command: [/opt/etl/notify, failed, "${run.key}"]

  cleanup:
    depends_on: [load, train]
    trigger_rule: all_done
    allow_failure: true
    command: [sh, -c, '/opt/etl/cleanup --date "$DATE"']
    env:
      DATE: "${params.date}"        # pass values to a shell script through env
```

## YAML rules

From RF-001:

- Exactly one document; at most 1 MiB and 64 levels of nesting.
- Plain scalars follow the YAML 1.2 core schema. `yes`, `no`, `on` and `off`
  are strings, not booleans. Numbers stay numbers, so `command: [sleep, 5]`
  is an `invalid-type` error: quote argv entries that look like numbers.
- Anchors and aliases are rejected. Unknown and duplicate keys are errors.
- Identifiers (pipeline `name`, task IDs, `depends_on` entries, `map.over`)
  are 1 to 128 characters of `A-Z a-z 0-9 _ - .`, starting with a letter,
  digit or `_`.

Validation collects every problem at once. Besides the field rules below it
rejects dependency cycles and tasks that depend on themselves (RF-002).

## Top-level keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `version` | integer | yes | — | must be `1` | schema version; other integers are `unsupported-version` | RF-001 |
| `name` | string | yes | — | identifier | pipeline name | RF-001 |
| `project` | string | no | `default` | 1–64 characters of `[A-Za-z0-9_-]` | project label; a token's `projects` allowlist is checked against it | RF-105 |
| `schedule` | string | no | none (manual runs only) | cron syntax below | when to start runs | RF-006 |
| `timezone` | string | no | `UTC` | IANA name; only with `schedule` | zone the cron fields are read in | RF-006 |
| `catchup` | boolean | no | `false` | only with `schedule` | run every missed interval, not only the latest | RF-006 |
| `run_immediately` | boolean | no | `false` | only with `schedule` | also create the interval containing registration at once | RF-102 |
| `bundle` | string | no | none (runs on any runner) | 1–64 characters of `[A-Za-z0-9._-]` | task bundle label; only a runner with `--bundle` of the same label starts it | RF-113 |
| `start_date` | string | no | none (registration) | `YYYY-MM-DD` or an RFC 3339 timestamp with `Z` or an offset; only with `schedule` | earliest instant a data interval may start at | RF-102 |
| `max_active_runs` | integer | no | no limit | 1–1000 | most runs of this pipeline `running` or `needs_review` at once | RF-115 |
| `run_timeout_seconds` | integer | no | no limit | ≥ 1 | wall-time limit for a whole run, counted from when it starts; past it the run cancels waiting tasks and ends `failed` | RF-003 |
| `defaults` | mapping | no | none | keys below | task settings for every task that does not set them | RF-115 |
| `params` | mapping | no | none | at most 64 entries | run parameters, by name | RF-119 (in RF-111 spec) |
| `tasks` | mapping | yes | — | at least one task; keys are task IDs | the tasks | RF-001 |
| `trigger` | mapping | no | none | keys below | start runs when datasets are updated | RF-121 |
| `on_success` | mapping | no | none | keys below | hook command run once when a run ends `succeeded` | RF-112 |
| `on_failure` | mapping | no | none | keys below | hook command run once when a run ends `failed` | RF-112 |
| `on_finish` | mapping | no | none | keys below | hook command run once when a run ends, succeeded or failed | RF-112 |

## `params` entries

Each key under `params` is a parameter name: 1 to 64 characters of
`[A-Za-z0-9_-]`. RF-111 also says a name must not start with `-`; `validate`
does not enforce that, but such a name cannot be used in a placeholder, so
avoid it. Its value is a mapping:

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `type` | string | yes | — | `string`, `integer` (64-bit), `number`, `boolean` | the parameter's type | RF-119 |
| `default` | the declared type | yes | — | must satisfy `allowed`, `min`, `max` | value when a run gives none; scheduled and dataset runs always use defaults | RF-119 |
| `allowed` | list of the declared type | no | any value | non-empty | the only values accepted | RF-119 |
| `min` | the declared type | no | none | `integer` and `number` only | smallest value accepted | RF-119 |
| `max` | the declared type | no | none | `integer` and `number` only | largest value accepted | RF-119 |

A `string` value may not contain NUL. A manual run gives values with
`rustflow run FILE --param batch=100` or the API body
`{"params": {"batch": 100}}`; an unknown, ill-typed or out-of-range value
is refused (RF-111, RF-119).

## `defaults` keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `timeout_seconds` | integer | no | none | ≥ 1 | default for the task key | RF-115 |
| `max_attempts` | integer | no | none | 1–100 | default for the task key | RF-115 |
| `retry_delay_seconds` | integer | no | none | 0–86400 | default for the task key | RF-115 |
| `idempotent` | boolean | no | none | — | default for the task key | RF-115 |

A task's own value always wins over `defaults`.

## Task keys

Every key under `tasks` is a task ID (identifier rules). Its value is a
mapping:

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `command` | list of strings | yes | — | at least one element; program non-empty; no NUL | argv, never interpreted by a shell; placeholders allowed | RF-001, RF-111 |
| `depends_on` | list of task IDs | no | `[]` | tasks of this pipeline; no repeats | upstream tasks | RF-001 |
| `timeout_seconds` | integer | no | no timeout | ≥ 1 | wall-time limit per attempt | RF-001 |
| `max_attempts` | integer | no | `1` | 1–100 | attempts including the first | RF-001, RF-005 |
| `retry_delay_seconds` | integer | no | `10` | 0–86400 | base delay before the first retry | RF-005 |
| `idempotent` | boolean | no | `false` | — | running twice is harmless; allows retry after an unknown outcome | RF-005 |
| `env` | mapping | no | none | names `[A-Za-z_][A-Za-z0-9_]*`, not `RUSTFLOW_…`; values below | environment variables for the task | RF-001, RF-111 |
| `max_concurrency` | integer | no | no limit | 1–10000 | most running attempts of this task across all runs, mapped copies included | RF-115 |
| `trigger_rule` | string | no | `all_success` | one of the six rules below | when the task runs, given its upstream outcomes | RF-112 |
| `allow_failure` | boolean | no | `false` | — | a failure of this task does not fail the run | RF-112 |
| `map` | mapping | no | none | keys below | run one copy per element of an upstream list | RF-117 |
| `produces` | list of dataset names | no | `[]` | at most 16; no repeats; not on a mapped task | datasets this task updates when it succeeds | RF-121 |
| `pool` | string | no | `default` | 1–64 characters of `[A-Za-z0-9_-]` | worker pool that runs the task | RF-113 |
| `runtime` | string | no | `process` | `process` or `container` | how the task runs | RF-120 |
| `image` | string | with `container` | — | 1–512 printable ASCII characters, no spaces, not starting with `-` | image to run (container only) | RF-120 |
| `resources` | mapping | no | none | keys below | `memory` limit for a process task; `cpu` and `memory` limits for a container | RF-120, RF-113 |
| `node_selector` | mapping | no | none | label keys and label values; ≤ 64 entries | Kubernetes node selector (container only) | RF-120 |
| `labels` | mapping | no | none | label keys and label values; ≤ 64 entries | labels on the container or pod (container only) | RF-120 |
| `annotations` | mapping | no | none | label keys; string values ≤ 4096 characters, no NUL; ≤ 64 entries | Kubernetes pod annotations (container only) | RF-120 |
| `sensor` | mapping | no | none | keys below | wait for a condition by running `command` as a probe on a fixed interval | RF-104 |

`image`, `node_selector`, `labels` and `annotations` are refused unless
`runtime: container`. `resources` on a process task accepts `memory` only
(ADR-033); `cpu` needs `runtime: container`. Label keys are an optional DNS prefix
and `/`, then 1 to 63 characters of `[A-Za-z0-9._-]` starting and ending
with a letter or digit; keys starting with `rustflow.` are refused. Label
values are empty or 1 to 63 characters of the same set, starting and ending
with a letter or digit.

### `env` values

| Form | Example | Meaning | Spec |
|---|---|---|---|
| literal string | `API_URL: "https://api.example.com"` | the text as written, after placeholder substitution; treated as non-secret | RF-001, RF-111 |
| `{from_env: NAME}` | `API_TOKEN: { from_env: EXAMPLE_API_TOKEN }` | read from the runner's own environment when the task starts | RF-001, RF-007 |
| `{secret: "provider:name#field"}` | `DB_PASSWORD: { secret: "file:db/creds#password" }` | resolved by the worker through a secret provider when the task starts; `#field` is optional | RF-116 |
| `{variable: NAME}` | `ENDPOINT: { variable: api_endpoint }` | value of the stored variable `NAME`, read when the task starts | RF-116 |
| `{k8s_secret: "name#key"}` | `DB_PASSWORD: { k8s_secret: "db-creds#password" }` | Kubernetes only: the pod spec carries `valueFrom.secretKeyRef`, the kubelet injects the value (ADR-019) | RF-120 |

A reference mapping holds exactly one of `from_env`, `secret`, `variable` or
`k8s_secret`. `from_env`'s `NAME` follows the same name rule. Write secrets
with `from_env`, `secret` or (on Kubernetes) `k8s_secret`, never as literals
(for container tasks on Kubernetes a plain value still ends up in the pod
spec, RF-120). If the `from_env` variable is not set, the attempt fails without
starting a process and the retry policy applies (RF-007). Its value is
redacted in logs and outputs when it is at least 4 bytes long (RF-008).
`from_env: RUSTFLOW_DATABASE_URL` always fails the task (RF-101).
Placeholders are substituted only in literal values, not in references.

`{secret: ...}` names a provider (`env`, `file` or `command`, configured on
the worker, never in the pipeline), a secret name and an optional `#field`
of a JSON object. Providers are read from the environment of the process
that runs tasks (`serve`, `worker`, `run`): `env` is built in (the worker's
own environment); `file` reads a UTF-8 file of at most 64 KiB under
`RUSTFLOW_SECRETS_DIR`, by relative path only; `command` runs
`RUSTFLOW_SECRET_COMMAND` with the secret name as its only argument (no
shell, 30 s limit, 64 KiB output cap, trailing line breaks removed, stderr
discarded). An invalid `RUSTFLOW_SECRETS_DIR` or `RUSTFLOW_SECRET_COMMAND`
refuses to start the process. Without `#field` the resolved text is the
value; with `#field` it must be a JSON object and the named member's string
value is used. Any failure fails the attempt before a process starts, with
a message naming the task variable and `provider:name`, never a value; the
retry policy applies. Resolution happens in the worker only, per attempt,
after the claim and before start: resolved secret values of at least 4
bytes (and the whole text a `#field` was picked from) are redacted from logs
and outputs (RF-008), and nothing resolved enters the snapshot, store, API
or exports. `{variable: NAME}` reads a stored non-secret variable at task
start (set with `rustflow variable set NAME VALUE` or `PUT
/api/v1/variables/NAME`). A missing variable fails the attempt before a
process starts, with a message naming the variable, and the retry policy
applies; values are not redacted. A change takes effect for attempts that
start after it is committed. A variable records when a task last resolved
it (`last_used_at`, an RFC 3339 time or `null`; ADR-023), shown by
`GET /api/v1/variables` and `rustflow variable list` as `last used <time>`
or `never used`; the write is coarse and best effort.

### `map` keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `over` | task ID | yes | — | must be in this task's `depends_on`; may itself be mapped | upstream task whose output holds the list; for a mapped task, the list of its copies' outputs | RF-117 |
| `path` | string | no | the whole output | dotted path of `[A-Za-z0-9_-]` segments (array indices as numbers) | where the list is inside that output | RF-117 |
| `max_copies` | integer | no | `1024` | 1–10000 | most copies; a longer list fails the task | RF-117 |

### `resources` keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `cpu` | string or number | no | none | `"2"`, `"0.5"`, `"500m"`; at most 3 decimals; 10m to 1000 cores | CPU limit (container only), also the Kubernetes request | RF-120 |
| `memory` | string or number | no | none | bytes, or a number with `Ki Mi Gi Ti k M G T`; 6Mi to 16Ti | memory limit: per attempt on a process task (cgroup, ADR-033) or on the container, also the Kubernetes request | RF-120, RF-113 |

Separate requests and limits are not supported (RF-120). A process task's
`resources.memory` is enforced per attempt by the worker on Linux in a
cgroup v2 (ADR-033); a worker that cannot create or write that cgroup
refuses the attempt before the task starts.

### `sensor` keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `poke_interval_seconds` | integer | no | `30` | 1–3600 | time between the end of one poke and the start of the next | RF-104 |
| `timeout_seconds` | integer | yes | — | 1–604800 (7 days) | most time from the first poke's start until the task fails | RF-104 |

A sensor runs its `command` as a probe: exit 0 is ready; a nonzero exit or the
per-poke `timeout_seconds` is not ready and the task waits
`poke_interval_seconds` before the next poke. `max_attempts`,
`retry_delay_seconds` and `runtime: container` are refused with `sensor`
(settings inherited from `defaults` are ignored for a sensor), and
`poke_interval_seconds` may not exceed `timeout_seconds`. Between pokes the
task is `retry_wait` and holds no worker slot; a poke that is not ready and
ends at or after the first poke's start plus `timeout_seconds` fails the
task with `sensor timed out after <N>s`.

## `trigger` keys

| Key | Type | Required | Default | Limits | Meaning | Spec |
|---|---|---|---|---|---|---|
| `datasets` | list of dataset names | yes | — | 1 to 32; no repeats; none produced by this pipeline's own tasks | datasets to wait for | RF-121 |
| `mode` | string | no | `all` | `all` or `any` | wait for every listed dataset, or any one | RF-121 |

A dataset name is 1 to 200 characters of `[A-Za-z0-9_.:/-]`, starting with
a letter, digit or `_` (for example `warehouse/orders`). It is only a
label: RustFlow never reads the data it stands for.

## Placeholders

Placeholders are substituted in two places only: the elements of `command`
and literal `env` values. Anywhere else (for example `image`, labels,
dataset names) the text is taken as written. Only `${` directly followed by
`params.`, `run.`, `output.` or `map.` starts a placeholder, so shell syntax
such as `${HOME}` or `${VAR%%-*}` passes through unchanged.

| Placeholder | Value | Spec |
|---|---|---|
| `${params.NAME}` | the run's value of a declared parameter | RF-111, RF-119 |
| `${run.id}` | the run's ID | RF-111 |
| `${run.key}` | the run key, for example `schedule:2026-12-18T01:00:00.000Z` | RF-111, RF-006 |
| `${run.trigger}` | `manual`, `schedule` or `dataset` | RF-111, RF-121 |
| `${run.logical_start}`, `${run.logical_end}` | the scheduled interval in Unix milliseconds; empty for manual and dataset runs | RF-111, RF-121 |
| `${output.TASK}` | the whole output of upstream task `TASK` | RF-111 |
| `${output.TASK.a.b.0}` | a field of it: object keys, or array indices as numbers | RF-111 |
| `${map.index}` | the copy's index, from 0 (mapped task only) | RF-117 |
| `${map.item}` | the copy's list element (mapped task only) | RF-117 |
| `${map.item.a.b}` | a field of an object element (mapped task only) | RF-117 |

Rendering: strings as they are, numbers and booleans as written, `null` or
no output as the empty string, arrays and objects as compact JSON. For a
mapped upstream task, `${output.TASK}` is the list of its copies' outputs
in index order, with `null` for a copy that has none. A mapped task can
itself be mapped over: `map.over` reads that same list (RF-117, ADR-018).

Escaping: `$${params.` (likewise `$${run.`, `$${output.`, `$${map.`) writes
the text literally, so `$${params.x}` becomes `${params.x}`. There are no
expressions, no nesting and no recursion; a substituted value is never
scanned again.

Checked by `validate` (as `invalid-value` at the element's path): the
placeholder parses; `params.NAME` is declared; `output.TASK` names a task
in this task's own `depends_on`; `${map.…}` appears only in a task with
`map`. Task IDs may contain dots: `${output.a.b.k}` reads from the longest
`depends_on` ID that the reference starts with by whole segments. Path
segments are `[A-Za-z0-9_-]`; keys with other characters cannot be
addressed (read the whole output instead).

Checked when the task starts: a path that does not exist in an output (or
in a mapped element) fails the attempt before the process starts. An
upstream task with no output renders as the empty string. A value
containing NUL stops the task before it starts.

A placeholder inside a `sh -c` script becomes part of the script, and
parameter values come from whoever starts the run. Pass values through
`env` and quote them in the script (as `cleanup` does in the example), or
restrict the parameter with `allowed` (RF-111).

## Task outputs and environment

Every task process gets these variables (RF-111, RF-117). Pipeline `env`
names starting with `RUSTFLOW_` are refused.

| Variable | Value |
|---|---|
| `RUSTFLOW_OUTPUT_FILE` | path of a file the task may write its output to |
| `RUSTFLOW_RUN_ID` | the run's ID |
| `RUSTFLOW_TASK_ID` | the task's ID |
| `RUSTFLOW_ATTEMPT` | the attempt number, from 1 |
| `RUSTFLOW_MAP_INDEX` | the copy's index (mapped copies only) |

A process task also gets `PATH`, `HOME`, `LANG`, `LC_ALL`, `TMPDIR`, `TZ`,
`USER` and `LOGNAME` from RustFlow's environment where set, overlaid with
the task's `env` (RF-004). A container gets only its `env` and the
`RUSTFLOW_*` variables (RF-120).

Output rules (RF-111). The output is read only if the process exits 0 and
the file is not empty (whitespace only counts as empty):

1. only a regular file is read: a FIFO, device, directory or any symbolic
   link is refused without being opened;
2. at most 65,536 bytes (64 KiB); more is refused;
3. UTF-8, one JSON value (RFC 8259), at most 64 nested arrays/objects, no
   duplicate keys;
4. every string in it is redacted with the attempt's secrets (RF-008);
5. it is stored as compact JSON with the success.

A refused output makes the attempt `failed` and the retry policy applies.
Only the attempt that succeeds stores an output. Outputs are for small
values (keys, counts, paths); put bulk data in storage and output its
location. On Kubernetes the output goes through the termination message,
so it is limited to 4 KiB (RF-120).

## Running, retries and failures

### Trigger rules (RF-112)

| Rule | The task runs when |
|---|---|
| `all_success` | every upstream task succeeded (default); a failure makes it `upstream_failed`, a skip `skipped` |
| `all_done` | every upstream task ended, whatever the outcome |
| `none_failed` | no upstream task failed; succeeded and skipped are fine |
| `one_failed` | at least one upstream task failed (or is `upstream_failed`); otherwise `skipped` |
| `all_failed` | every upstream task failed; otherwise `skipped` |
| `one_success` | at least one upstream task succeeded; otherwise `upstream_failed` if one failed, else `skipped` |

A task with no upstream tasks is always ready. Some rules decide early,
while upstream tasks are still running: a failure decides `all_success`,
`none_failed` and `one_failed`, a success decides `one_success`. Otherwise,
once every upstream task has ended, a canceled one cancels the dependent
under every rule except `all_done`. The full decision table is in RF-112.

`allow_failure: true` means that if the task ends `failed`, the run is not
failed because of it. Dependents still see it as `failed`; to keep going,
give them `all_done`. A task that never ran because an upstream task failed
(`upstream_failed`) still fails the run, and a successful `one_failed`
notification task does not turn a failed run green. On a mapped task,
`allow_failure` also covers its copies (RF-117).

### Retries and `idempotent` (RF-005)

A nonzero exit, a signal not sent by RustFlow, a start failure or a timeout
fails the attempt; the task goes to `retry_wait` while attempts remain
(attempt number below `max_attempts`), otherwise `failed`.

The retry after attempt `n` waits `retry_delay_seconds × 2^(n−1)`, capped at
19.2 hours, plus a deterministic jitter of 0–25 %, so never more than 24
hours. A base of 0 retries immediately.

An unknown outcome (lease expired, or exit status unreadable, for example
after a worker crash or a stop at the end of a drain) is retried only if
the task is `idempotent`. Otherwise the task waits in `needs_review` for an
operator. RustFlow does not promise exactly-once side effects.

### Timeouts (RF-001, RF-004)

`timeout_seconds` limits each attempt's wall time from start. When it
passes, the process group gets SIGTERM, then SIGKILL after the grace period
(5 s); the attempt is `timed_out` and retried like a failure.
Without `timeout_seconds` there is no limit.

`run_timeout_seconds` (RF-003, ADR-027) limits the whole run, counted from
the moment it starts (not from creation, so a run waiting in `queued` behind
`max_active_runs` does not use it). On the first scheduler tick past the
limit, the run's waiting tasks are canceled and the run ends `failed`, not
`canceled`; a run an operator canceled first stays `canceled`. A task already
running stops when its runner observes the cancel request, so keep
`timeout_seconds` on tasks that must bound one attempt. `rustflow status
RUN_ID` then shows `(timed out)`, and `GET /api/v1/runs/{id}` reports
`"cancel_reason":"timeout"`. A run in `needs_review` is not timed out.

## Schedules (RF-006)

`schedule` takes five fields separated by spaces:

| Field | Values |
|---|---|
| minute | 0–59 |
| hour | 0–23 |
| day of month | 1–31 |
| month | 1–12 or `JAN`–`DEC` |
| day of week | 0–7 or `SUN`–`SAT` (0 and 7 are Sunday) |

Each field is a comma-separated list of `*`, `a`, `a-b`, or any of those
followed by `/n`. Names are case-insensitive. In the day-of-week field `*`
and `a/n` stop at 6. If both day fields are restricted, a day matches when
either matches. Macros: `@yearly`, `@annually`, `@monthly`, `@weekly`,
`@daily`, `@midnight`, `@hourly`.

Not supported: seconds or year fields, `L`, `W`, `#`, `?`, `@reboot`,
sub-minute schedules, and expressions that never match a real date (such
as `0 0 30 2 *`).

`timezone` is an IANA name such as `Asia/Bangkok`; the default is `UTC`.
`validate` checks only its spelling; whether the zone exists in the tz
database is checked when `serve` registers the schedule. `timezone` and
`catchup` without `schedule` are errors.

DST: a local time that does not exist (clocks jump forward) is skipped; an
ambiguous local time (clocks fall back) fires once, at the earlier instant.
A schedule never creates two runs for one interval.

A run started at fire time `T` covers `[P, T)` from the previous fire time
`P`. A new schedule starts from its registration time; nothing runs for
earlier times.

`catchup: false` (default): when several fire times are due, only the
latest gets a run and the others are reported as missed. `catchup: true`:
every due fire time gets a run, oldest first, at most 100 per evaluation.
Fire times that fall while the pipeline is paused are never run, even with
catchup.

`max_active_runs` (RF-115): a new run waits in `queued` while that many
runs of the pipeline are `running` or `needs_review`, and queued runs start
in the order they were created. Every queued run goes through this
admission, however it was started. Backfill of historical intervals is not part of RF-006.

## Dataset triggers (RF-121)

A task with `produces` records one event per dataset when it becomes
`succeeded` (not when it fails, is skipped or canceled, or is marked
succeeded by an operator). A pipeline with `trigger` gets a run when,
since its last triggered run, every listed dataset (`mode: all`) or at
least one (`mode: any`) has a new event. Several events that arrive together start
one run. Events from before the trigger was registered never start a run.

Only `serve` starts dataset-triggered runs; they use parameter defaults and
have no logical interval. A pipeline may have both `schedule` and
`trigger`. A pipeline cannot wait for a dataset its own tasks produce, but
cycles across pipelines are not detected. Events cannot be created by hand
or from outside RustFlow yet.

## Pools (RF-113)

A task's `pool` (default `default`) chooses which runners start it: a
runner given `--pool NAME` starts only tasks of those pools; without
`--pool` it starts every pool. A task whose pool no running worker serves
stays `ready`, with no warning.

## Versioned task bundles (RF-113, ADR-020)

A pipeline's `bundle` names the deployment its task programs come from.
A runner given `--bundle LABEL` (on `serve` or `worker`) starts only
pipelines with that label; a pipeline without `bundle` runs on any runner; a
runner without `--bundle` starts only pipelines without one. The label is
kept in the pipeline version the run was created from, so a run's tasks
always go to a runner of that bundle. `rustflow run` ignores it. The label
is not a content hash.

## Container tasks (RF-120)

With `runtime: container`, `command` is the container's full command (it
replaces the image's entrypoint); `env`, placeholders, timeouts, retries
and `pool` work as for any task. The runner needs `--container-backend`
(`docker`, `podman` or `kubernetes`); without one a container task fails
at once. `node_selector` and `annotations` are ignored by local engines.
On Kubernetes an `env` value may be `{k8s_secret: "secret-name#key"}`
(ADR-019): the pod spec carries `valueFrom.secretKeyRef` and the kubelet
injects the value; other tasks and the local engines refuse it at start.
Not supported: Kubernetes Jobs, init containers, volumes, per-task service
accounts, image pull secrets, GPU resources and tolerations. See RF-120 for
lifecycle, exit codes, secrets handling and output transport.

## Pipeline hooks (RF-112, ADR-032)

`on_success`, `on_failure` and `on_finish` sit at the top level beside
`tasks`, each one command with these keys: `command` (required, argv),
`timeout_seconds`, `max_attempts`, `retry_delay_seconds`, `idempotent`,
`env` (the task env rules). DAG-only fields (`depends_on`, `trigger_rule`,
`allow_failure`, `map`, `produces`, `pool`, `runtime`, container keys,
`sensor`, `max_concurrency`) are unknown fields there, and `defaults` does
not apply to hooks. A hook is not a task: it is outside the plan and has
no skipped row.

Placeholders in a hook are `${params.NAME}` and `${run.FIELD}` only;
`${output.…}` and `${map.…}` are refused. A `succeeded` run fires
`on_success` then `on_finish`; a `failed` run fires `on_failure` then
`on_finish`; a `canceled` run fires neither; a failed hook never changes
the run's outcome.

When a run's outcome is final the scheduler records the hook it fires as a
task-like row (`@on_success`, `@on_failure`, `@on_finish`; a `hook` event),
starts `@on_finish` only after the outcome hook has ended, records nothing
for a `canceled` run, and starts a hook retry when its delay has passed. A
runner claims a ready hook row like a task and runs the hook's command as a
process: the hook's own timeout, retry settings and env, `${params.NAME}`
and `${run.FIELD}` resolved, no output file, and `RUSTFLOW_RUN_SUMMARY` —
the path of a JSON file the worker writes once per run: `run_id`, `key`,
`pipeline`, `state`, `trigger`, `logical_start`, `logical_end` and `tasks`
(`id`, `state`, `attempts` of every task of the run, ordered by ID; hooks
left out, and no params, env or secrets). The same file serves every
attempt and both hooks of the run.

Hook rows are listed apart from task rows: `rustflow status RUN` prints a
`hook @on_success <state> attempts n/m` line for each hook row after the
task lines; `GET /api/v1/runs/{id}/tasks` and `rustflow export`'s
`run.json` put the pipeline's tasks under `tasks` and the hook rows under
`hooks` (the same task objects, in task ID order; empty when no hook
fired); `rustflow export` writes a hook attempt's log under
`logs/<hook ID>/`; `prune-history` reports `hook instances` apart from
`task instances`.
