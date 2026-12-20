# RF-104 — Sensors: waiting for a condition without busy looping

Status: implemented — the pipeline schema accepts `sensor:` and its
diagnostics, and the scheduler polls a sensor's probe on its interval, waits
in `retry_wait` between pokes, fails the task at its wait bound and stores
the derived attempt bound at run creation. The branching
half of the PRD row (trigger rules, `skipped`, `allow_failure`) shipped in
RF-112.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #57); no Airflow code, docs or tests were consulted.
Design record: `docs/adr/ADR-011-sensors.md`.
Builds on: RF-004 (executor), RF-005 (attempts, retries, leases),
RF-112 (trigger rules), RF-115 (concurrency).

## Task field

| Key | Type | Default | Meaning |
|---|---|---|---|
| `sensor` | mapping | none | the task waits for a condition by running `command` repeatedly |
| `sensor.poke_interval_seconds` | integer | 30 | time between the end of one poke and the next poke starting, 1 to 3600 |
| `sensor.timeout_seconds` | integer | none (required) | most time from the first poke's start until the task fails, 1 to 604800 (7 days) |

A sensor task is an ordinary command task with `sensor` added: the probe is
its `command` (argv, no shell), so placeholders, `env`, `params`, `pool`,
`depends_on`, `trigger_rule`, `allow_failure`, `produces`, `map` and
`timeout_seconds` (the limit for **one** poke) work as for any other task.

```yaml
version: 1
name: daily_load
schedule: "0 3 * * *"
timezone: Asia/Bangkok
tasks:
  wait_for_extract:
    command: [/opt/etl/check-extract, --date, "${run.logical_start}"]
    sensor:
      poke_interval_seconds: 30
      timeout_seconds: 3600
  load:
    command: [/opt/etl/load]
    depends_on: [wait_for_extract]
```

## Semantics

- **A poke is an attempt.** The runner claims a ready sensor task and runs
  `command` like any other attempt, with the same environment, placeholders,
  output file and per-poke `timeout_seconds`.
- **Ready**: the probe exits 0. The attempt succeeds and the task is
  `succeeded`; an output file and `produces` datasets are handled as usual.
- **Not ready**: the probe exits with a nonzero code, or the per-poke
  `timeout_seconds` passes. The attempt is recorded as `failed` (with its
  exit code) or `timed_out`; the task becomes `retry_wait` with `eligible_at`
  = end of that poke + `poke_interval_seconds`, and no error text. Not ready
  is an answer, not a failure: it does not fail the task, the run, or a
  `trigger_rule`, and it does not use up `max_attempts`.
- **Wait bound**: `deadline` = start of the task's first poke (the earliest
  `attempt.started_at` of this task instance, so it survives restarts and
  other workers) + `sensor.timeout_seconds`.
  - When a not-ready poke ends **before** the deadline, `eligible_at` is the
    earlier of (end + poke interval) and the deadline, so the last poke starts
    no later than the deadline.
  - When a not-ready poke ends **at or after** the deadline, the task becomes
    `failed` and the attempt's error is
    `sensor timed out after <N>s` (the exit code is kept). Dependents follow
    their trigger rules; `allow_failure` applies as usual.
- **No busy loop, no held slot**: between pokes the task is `retry_wait` with
  an `eligible_at` in the future. No worker holds it, no process runs, and
  the scheduler only makes it `ready` again when the interval has passed.
  Each poke is a separate process start, so the poll rate is at most one poke
  per interval (the minimum interval is one second).
- **`max_attempts` and `retry_delay_seconds` do not apply.** A sensor's
  attempt bound is derived at run creation: `ceil(timeout_seconds /
  poke_interval_seconds) + 1`, enough for every poke the deadline allows.
  Both keys are rejected on a sensor task itself; if `defaults` sets them,
  they are ignored for the sensor task.
- **Cancel** works as for any waiting task: a run cancel turns a
  `retry_wait` sensor into `canceled`.
- **Lost lease**: a poke whose lease expired follows the ordinary rule
  (RF-005): `needs_review`, or `retry_wait` at the next poke interval when
  the task is `idempotent: true` (and the deadline then applies).
- **Real failures are failures**: a probe that cannot start (`SpawnFailed`),
  is killed by a signal, or reports a refused output ends the task `failed`
  at once; the probe is not polled again.
- **Run outcome** is unchanged: a failed sensor fails its run unless
  `allow_failure: true`.

## Errors

| Case | Result |
|---|---|
| `sensor` not a mapping | `invalid_type` at `tasks.<id>.sensor` |
| `sensor.timeout_seconds` missing | `missing_field` at `tasks.<id>.sensor.timeout_seconds` |
| `poke_interval_seconds` outside 1..=3600, `timeout_seconds` outside 1..=604800 | `invalid_value` |
| `poke_interval_seconds` greater than `timeout_seconds` | `invalid_value`: the first poke would always time out |
| `max_attempts` or `retry_delay_seconds` on a sensor task | `invalid_value`: a sensor polls, it does not retry |
| `sensor` with `runtime: container` | `invalid_value`: a sensor runs its probe as a process on a worker |
| unknown key inside `sensor` | `unknown_field`; duplicate key `duplicate_key` |

## Tests

- `crates/rustflow-dag/tests/rf104_schema.rs`: defaults, every diagnostic
  above, and that a sensor keeps the ordinary fields (`timeout_seconds`,
  `idempotent`, `trigger_rule`, `map`).
- `crates/rustflow-scheduler/tests/rf104_sensor.rs`: decision table for a
  not-ready poke, the deadline, success, cancel, lost lease, spawn failure;
  the derived attempt bound; end-to-end pokes with a real probe process that
  becomes ready on the third poke, and one that times out.
