# RF-113 — Standing workers, pools, draining and native Rust tasks

Status: implemented (on several hosts with the PostgreSQL store, RF-101);
the worker registry ships per `docs/adr/ADR-016-worker-registry.md`;
versioned task bundles and the registry's bundle label ship per
`docs/adr/ADR-020-versioned-task-bundles.md` and
`docs/adr/ADR-021-worker-registry-bundle-label.md`; unserved requirements
are reported per `docs/adr/ADR-024-unserved-requirements.md`; a process
task's `resources.memory` is parsed, snapshotted and enforced per
`docs/adr/ADR-033-per-task-memory-limit.md`.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #25); no Airflow code was consulted.
Builds on: RF-003 (claims, fences, leases), RF-004 (executor), RF-005
(lease recovery, unknown outcomes), RF-007 (`serve`).

## Why

Where an orchestrator starts a container or pod for every task, a task of a
few seconds can spend longer starting than running. RustFlow runs tasks as
processes on standing workers: starting a native binary takes milliseconds.
Tasks that need their own image or node go to the container mode (RF-120).

## Processes

| Process | Does |
|---|---|
| `rustflow serve` | loads pipelines, evaluates schedules and dataset triggers, ticks (moves tasks to `ready`, finishes runs, recovers expired leases), serves the API; by default also runs tasks |
| `rustflow serve --no-execute` | all of the above except running tasks |
| `rustflow worker` | runs `ready` tasks of every run in the state directory; no tick, no schedules, no API |

```
rustflow serve --pipelines dags --no-execute --state-dir /var/lib/rustflow
rustflow worker --parallel 16 --state-dir /var/lib/rustflow
rustflow worker --pool big --parallel 2 --state-dir /var/lib/rustflow
rustflow worker --bundle v1.2.3 --parallel 16 --state-dir /var/lib/rustflow
```

With the SQLite store all processes must be on one host and share the state
directory. With the PostgreSQL store (`RUSTFLOW_DATABASE_URL`, RF-101) they
can run on any hosts that reach the database, each with its own state
directory. Claims go through the fenced claim path (RF-003): two runners
never start the same attempt, whichever process they are in.

A worker starts tasks only after `serve` has made them `ready`; without a
running `serve`, a worker waits, and a worker started before `serve` has
created the store waits for it. A worker records its claims and results
under its own ID in the event log. If a worker dies, its leases expire and
`serve` recovers the attempts (RF-005: retried if the task is `idempotent`,
otherwise `needs_review`).

## States

Worker process:

```mermaid
stateDiagram-v2
    [*] --> waiting: state directory or store not ready
    waiting --> serving: store opens
    serving --> draining: SIGTERM / SIGINT (serve: drain after a signal)
    draining --> stopped: running tasks finished, or --drain-seconds elapsed
    draining --> [*]: second signal exits at once
    stopped --> [*]
```

Task attempt inside a worker (task states in RF-003, outcomes in RF-005):

```mermaid
stateDiagram-v2
    [*] --> ready: serve promoted the task
    ready --> running: fenced claim, lease renewed
    running --> succeeded: exit 0 (output recorded, RF-111)
    running --> retry_wait: non-zero exit or timeout, attempts left
    retry_wait --> ready: backoff elapsed
    running --> failed: last attempt failed
    running --> needs_review: lease lost or stopped with unknown outcome, not idempotent
    running --> canceled: cancel requested
    succeeded --> [*]
    failed --> [*]
    canceled --> [*]
    needs_review --> ready: operator retries
    needs_review --> [*]
```

## Pools

A task may name a pool:

| Key | Where | Type | Default |
|---|---|---|---|
| `pool` | task | 1–64 characters of `[A-Za-z0-9_-]` | `default` |

A runner given `--pool NAME` (repeatable, on `serve` or `worker`) starts only
tasks of those pools; without `--pool` it starts tasks of every pool. A
task whose pool no running worker serves stays `ready` until one starts.

```yaml
tasks:
  extract:
    command: [/opt/tasks/extract]          # pool "default"
  train:
    pool: big
    command: [/opt/tasks/train]
    depends_on: [extract]
```

`--parallel N` is the number of task slots per runner (RF-007 default).

## Versioned task bundles

A pipeline may name the bundle of task programs it runs from (ADR-020):

| Key | Where | Type | Default |
|---|---|---|---|
| `bundle` | pipeline | 1–64 characters of `[A-Za-z0-9._-]` | none |

A runner given `--bundle LABEL` (on `serve` or `worker`) serves one bundle:

- a pipeline with `bundle: L` runs only on a runner started with `--bundle L`;
- a pipeline without `bundle` runs on any runner, with or without a label;
- a runner without `--bundle` runs only pipelines without `bundle`.

A task must match both its pool and its bundle; a task whose bundle no
running runner serves stays `ready`, like a pool no worker serves.

```yaml
bundle: v1.2.3
tasks:
  extract:
    command: [/opt/tasks/extract]
```

The label is stored in the pipeline version the run was created from, so
every task of a run goes to a runner of that bundle even if the pipeline
file changes later. The label is not a content hash: deploying a new
program under the same label is the operator's risk. `rustflow run` runs a
pipeline in place and ignores `bundle`.

## Draining

On SIGTERM or SIGINT a runner stops claiming, lets running tasks go on for
up to `--drain-seconds` (worker default 60, `serve` default 0), keeps
renewing their leases and recording their output and results, then stops
whatever still runs. A stopped task ends with an unknown outcome (RF-005):
retried if `idempotent`, otherwise `needs_review`. Results the store could
not take at that moment (for example while other processes stop too) are
retried for up to ten seconds; a worker that still could not record them
exits with code 1, and their leases expire and are recovered by `serve`.

A second signal exits at once, as before, without stopping running task
processes: they run on unwatched, and once their leases expire `serve`
retries an `idempotent` one while the first may still be running. Prefer
waiting for the drain, and keep tasks that must never run twice
non-idempotent.

`serve --no-execute` cannot be combined with `--pool`, `--bundle`, `--parallel` or
`--drain-seconds`.

On Kubernetes, set the pod's termination grace period longer than
`--drain-seconds`, and use a PodDisruptionBudget so voluntary evictions do
not stop running tasks.

## Worker registry

Every runner that starts tasks (`serve` unless it is `--no-execute`, and
`worker`) records itself in the store's `worker` table (ADR-016, ADR-021):
its runner ID, the pools it serves, the bundle label it serves, its slots,
when it first registered and when it was last heard. It writes the row on its first step, refreshes it
at most every 5 seconds, keeps it fresh while it drains, and removes it
when it stops normally. `rustflow run` and `serve --no-execute` never
register. A failed registry write never fails a step; it is tried again on
the next step.

| Key (API) | Type | Meaning |
|---|---|---|
| `worker_id` | string | the runner's ID, also recorded on its claims |
| `pools` | list of strings | pools it serves; empty means every pool |
| `bundle` | string or null | bundle label it serves (`--bundle`, ADR-021); null when it has none |
| `slots` | number | `--parallel` of the runner |
| `started_at` | RFC 3339 | first registration |
| `last_seen_at` | RFC 3339 | last heartbeat |
| `stale` | boolean | nothing heard for more than 15 seconds (three missed heartbeats) |

`GET /api/v1/workers` lists them ordered by `worker_id` (any valid token;
`GET` only, no query parameters). `rustflow workers [--state-dir DIR]`
prints one line per worker:

```
worker-4711-9f3a pools big bundle v1.2.3 slots=8 started=2026-12-21T10:00:00Z last_seen=2026-12-21T10:00:05Z
```

`bundle L` appears between the pools and `slots=` only when the worker has a
label; a worker started without `--bundle` prints no `bundle` segment and
shows `"bundle":null` in the API. `stale` is appended to the line of a
worker that is no longer heard. A
worker that crashes leaves its row behind and it reads `stale` after 15
seconds; the row is removed only when that worker stops normally. Stale
rows are not pruned.

## Unserved requirements

A task stays `ready` while no live worker serves both its pool and its
bundle (ADR-020). To show that case without joining the registry and the
ready tasks by hand, RustFlow compares the requirements of ready tasks in
open runs with the live workers in the registry (ADR-024):

- a worker is live when its row is not `stale` at the time of the read; a
  stale row serves nothing;
- a worker with no pools serves every pool, and a worker with a bundle
  label still serves pipelines that name no bundle (ADR-020);
- a task whose pool and bundle no live worker serves is *unserved*; ready
  tasks with the same pool and bundle are counted together, and a mapped
  copy (`task[0]`) needs what its base task needs.

`GET /api/v1/workers/unserved` (any valid token; `GET` only, no query
parameters) lists the unserved requirements, ordered by pool and then
bundle with no bundle first:

| Key (API) | Type | Meaning |
|---|---|---|
| `pool` | string | the pool the tasks need |
| `bundle` | string or null | the bundle label their pipeline names, or null |
| `ready_tasks` | number | how many ready tasks wait on it |

```json
{"unserved":[{"pool":"big","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":2}]}
```

`rustflow workers` prints one `warning:` line per unserved requirement
after the worker lines, or after `no workers registered` when the registry
is empty:

```
no workers registered
warning: 1 ready task needs pool big, no live worker serves it
warning: 2 ready tasks need pool default bundle v1, no live worker serves it
```

The answer is a read of the moment, like the registry itself. `rustflow
run` runs a pipeline in place and never registers, so tasks it is running
can appear here while no standing worker exists.

## Native Rust tasks

A task is any executable. The `rustflow-task` crate saves boilerplate for
tasks written in Rust: `TaskContext::from_env()` reads `RUSTFLOW_RUN_ID`,
`RUSTFLOW_TASK_ID`, `RUSTFLOW_ATTEMPT`, `RUSTFLOW_MAP_INDEX` and
`RUSTFLOW_OUTPUT_FILE`; `write_output` reports a JSON output (RF-111, at most
64 KiB); `rustflow_task::run(|ctx| …)` turns the body's result into an exit
code and output. See `crates/rustflow-task/examples/count_args.rs`.

An in-process mode (tasks compiled into the worker) was considered and is
not provided: it would save only the process start, which is already cheap
for a native binary, and would give up crash and memory isolation.

## Per-task memory limit

A process task may name a memory limit (ADR-033):

| Key | Where | Type | Default |
|---|---|---|---|
| `resources.memory` | task | bytes, or a number with `Ki Mi Gi Ti k M G T`; 6 MiB to 16 TiB | none |

The quantity rules are the container ones (RF-120). `resources.cpu` is
refused on a process task: a process has no CPU limit in RustFlow; use
`runtime: container`. The limit is kept as `TaskSpec::memory_bytes` in the
decoded pipeline; nothing is migrated.

The worker runs the attempt in a per-attempt cgroup v2 (ADR-033): before
the process starts, the executor creates a child cgroup under the cgroup the
worker is in (`/proc/self/cgroup`, the `0::` entry), writes `memory.max` as
the task's bytes and `memory.swap.max` as `0`, then moves the task's process
group leader into it and removes the cgroup when the attempt ends.

A worker that cannot create or write that cgroup (not Linux, no delegation
— `memory` missing from `cgroup.controllers` or `cgroup.subtree_control` of
the worker's cgroup — a read-only cgroup file system) fails the attempt
before starting the process with a message naming the task and
`resources.memory`: it never runs the task unlimited. If the leader cannot
be moved into the cgroup the attempt fails and the process is stopped at
once. A task over its limit is killed by the kernel (SIGKILL, recorded as
signal 9 / exit code 137), the attempt fails and the retry policy applies;
other tasks on the host are unaffected.

The host configures cgroup delegation for the worker; RustFlow does not
enable a controller for it (ADR-033 decision 6).

## Failure cases

| Case | What happens |
|---|---|
| task crashes or is killed (OOM) | the attempt fails with its signal or exit code (RF-004); retry policy applies |
| task names `resources.memory`, host cannot enforce it | attempt fails before the process starts, naming the task and `resources.memory`; the task writes nothing; retry policy applies (ADR-033) |
| task names `resources.memory`, the leader cannot be moved into the cgroup | attempt fails and the process is stopped at once; retry policy applies (ADR-033) |
| task exceeds `resources.memory` | the kernel kills it in its cgroup (SIGKILL, signal 9); attempt fails, retry policy applies, other tasks unaffected (ADR-033) |
| worker stopped with enough drain time | running tasks finish and are recorded; nothing is stopped |
| worker stopped, drain too short | remaining tasks are stopped: retried if `idempotent`, else `needs_review` |
| worker crashes | leases expire; `serve` recovers them as above |
| no worker serves a pool | its tasks stay `ready`; `rustflow workers` and `GET /api/v1/workers/unserved` report them as unserved (ADR-024) |
| no runner serves a task's bundle | its tasks stay `ready`; reported as unserved like an unserved pool (ADR-024) |
| `serve` stopped while workers run | workers finish what they started; nothing new becomes `ready` until `serve` is back |
| worker crashes, is killed or loses the store | its row stays and reads `stale` after 15 seconds; its leases expire and `serve` recovers them as above |
| worker stops normally | shutdown removes its row; the registry no longer lists it |
| a registry write fails | the step goes on and the write is tried again on the next step; tasks are unaffected |

## Tests

- `crates/rustflow-dag/tests/rf113_bundle.rs`
- `crates/rustflow-dag/tests/rf113_memory.rs`
- `crates/rustflow-executor/tests/rf113_memory_limit.rs`
- `crates/rustflow-scheduler/tests/rf113_bundle.rs`
- `crates/rustflow-scheduler/tests/rf113_memory_limit.rs`
- `crates/rustflow-scheduler/tests/rf113_pools.rs`
- `crates/rustflow-scheduler/tests/rf113_unserved.rs`
- `crates/rustflow-scheduler/tests/rf113_worker_registry.rs`
- `crates/rustflow-storage/tests/rf113_workers_store.rs`
- `crates/rustflow-task/tests/rf113_task.rs`
- `crates/rustflow-api/tests/rf113_workers_api.rs`
- `crates/rustflow-cli/tests/rf113_cli.rs`

## Not in this change

- Per-task CPU limits and worker-wide memory budgets stay out of scope:
  route heavy tasks to a pool on a bigger host or to containers (RF-120).
- A cgroup that still holds a process when the attempt ends: `cgroup.kill`
  stops it, and a cgroup the kernel refuses to remove is left behind (the
  worker logs nothing about it).
- Versioned task bundles recorded on the run; deploy task binaries so that a
  path keeps meaning the same program while runs use it. (The label, its
  routing and the registry's `bundle` column shipped per ADR-020 and
  ADR-021; the label is not a content hash, and nothing warns yet when no
  runner serves the label a task wants.)
- No warning when a task waits for a pool no worker serves (for example a
  misspelled pool name); `status` shows it as `ready`.
- With tick and claims in separate processes, each dependency adds up to two
  poll intervals (about 0.4 s) between one task ending and the next
  starting; the benchmark measures it.
