# ADR-033 — Per-task memory limit for process tasks

Status: accepted (RF-113)
Date: 2026-12-24
Tickets: RF-113 (PRD P1, pilot track issue #25)
Builds on: `specs/RF-113-worker-pool.md`, `specs/RF-120-container-tasks.md`

## Context

RF-113 runs short tasks as processes on standing workers. Issue #25 asked
for a memory limit per task inside a shared worker (cgroups v2 per task on
Linux); the rest of that proposal shipped and the limit stayed deferred:
`specs/RF-113-worker-pool.md` lists it under "Not in this change". Heavy or
untrusted tasks can go to `runtime: container` with `resources.memory`
(RF-120), but a process task has no bound. One runaway allocation can take
the worker host down and with it every other task the worker runs. A
pipeline author could not state the bound next to the task, and a worker
could not enforce it.

## Decisions

1. **`resources.memory` is accepted on a process task.** The quantity rules
   are the container ones (RF-120: bytes or a number with `Ki Mi Gi Ti k M
   G T`, 6 MiB to 16 TiB, `parse_memory`). `resources` keeps its place
   among the task fields; on a process task only `memory` is accepted.
   `resources.cpu` stays container-only and is refused with `invalid-value`
   at `resources.cpu` naming `runtime: container` and the missing process
   CPU limit; other `resources` keys are `unknown-field`. A process task
   with `resources: {}` has no limit.
2. **The limit is `TaskSpec::memory_bytes: Option<u64>`.** The written form
   (`512Mi`) is not kept for a process task: nothing displays it.
   Persistence is unchanged — the schema decodes from the same pipeline
   version snapshot, so there is no migration and no new column.
3. **The limit is enforced per attempt in a cgroup v2 on Linux.** The
   worker is expected to create a child cgroup for each attempt under the
   cgroup it was delegated (the host's `/sys/fs/cgroup` tree, named after
   the attempt), set `memory.max` to the task's bytes and `memory.swap.max`
   to `0` so swap cannot evade the limit, start the process in its own
   process group as today, move its pid into the cgroup, and remove the
   cgroup once the attempt ended and no process remains in it. The files
   are written with `std::fs`: no dependency, no daemon, no setuid helper.
   This ADR is the contract; the runtime slice lands separately (the
   ADR-032 precedent: schema first, then execution). Until it lands the
   field is parsed and snapshotted, and a worker runs the task without a
   limit.
4. **Fail closed where the limit cannot be enforced.** On a host that is
   not Linux, or where the cgroup cannot be created or written (no
   delegation, a read-only cgroup file system, no `memory` controller in
   `cgroup.controllers`), the attempt fails before the process starts with
   a message naming the task and `resources.memory`. It is not run
   unlimited. The retry policy applies, so an operator can move the task to
   a pool whose hosts have delegation, or to a container task.
5. **A task over the limit is killed by the kernel inside its cgroup.** The
   attempt ends failed with that signal (SIGKILL; RF-004 records the signal
   and exit code 137), the retry policy applies, and the other tasks on the
   host are unaffected. The task's process group is cleaned up as today and
   nothing in the cgroup is left running. A failed allocation the task
   handles and exits from normally is not affected.
6. **Unchanged:** container tasks keep `resources.memory` and
   `resources.cpu` per RF-120; hooks do not accept `resources` (they are
   not tasks, ADR-032); a sensor task decodes `resources.memory` like any
   process task and the runtime slice applies it to its probe. Worker-wide
   memory budgets, per-task CPU quotas, swap accounting and cgroup setup by
   RustFlow itself are out of scope; a worker host configures delegation.

## Consequences

- A pipeline author bounds a process task's memory next to the task; a
  worker either enforces it or refuses the attempt.
- A worker host without cgroup v2 delegation cannot run a process task that
  names `resources.memory`. The failure message says so and the spec lists
  it among the failure cases; containers are the fallback.
- The schema change is original and small; the runtime slice needs
  scheduler-to-executor plumbing (`ProcessSpec`) and Linux tests. On a CI
  host without writable cgroups the refusal path is the testable one.
- No schema migration, no new dependency, no network or API change.
