# RF-004 — Local subprocess executor

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD and
architecture documents; Airflow code was not consulted.
Design: [ADR-004](../docs/adr/ADR-004-local-process-execution.md).

## Input (`ProcessSpec`)

- `argv`: program and arguments, at least one element, executed directly.
- `env`: resolved variables for the task. The child environment is the
  allow-list (`PATH`, `HOME`, `LANG`, `LC_ALL`, `TMPDIR`, `TZ`, `USER`,
  `LOGNAME`, each only if set in RustFlow's environment) overlaid with `env`.
- `cwd`: optional working directory.
- `timeout`: optional limit on wall time from spawn.
- `grace`: time between `SIGTERM` and `SIGKILL` (default 5 s).
- `max_output_bytes`: cap per stream (default 1 MiB).
- `drain_timeout`: how long to wait for the output pipes to close after the
  process group is gone (default 2 s).

A duration too large to add to the current time means "never". A token that
is already canceled returns `Canceled` without starting anything.

## Result (`ProcessOutcome`)

- `end`: one of
  - `Exited(code)` — the process exited by itself;
  - `Signaled(signal)` — it was killed by a signal it did not get from us;
  - `TimedOut` — the timeout passed and the executor stopped it;
  - `Canceled` — the caller canceled it;
  - `SpawnFailed(message)` — it could not be started (e.g. program not found),
    or its output readers could not be started, in which case it was killed;
  - `WaitFailed(message)` — it started but its exit status could not be read,
    or the task thread panicked (for example inside the caller's sink); in
    the panic case the group is killed and the leader reaped first.
- `duration`, and per stream the bytes seen, bytes kept, whether it was
  truncated, and whether the output is complete (pipes closed in time).

`success()` is true only for `Exited(0)`.

## Output chunks

Each chunk carries the stream (`stdout` or `stderr`), a sequence number
(increasing across both streams in the order chunks are delivered), the byte
offset within its stream, the time it was read, and up to 8 KiB of raw bytes.
When a stream passes its cap, the cut is made exactly at the cap and one
`Truncated` chunk follows; later bytes are read and discarded. The caller's
sink is called on the supervising thread, in order; a slow sink slows the
reader through a bounded channel and, in turn, the child (pipe back-pressure),
but memory stays bounded.

## Stopping

On timeout or cancel the group (and the leader) gets `SIGTERM`, then `SIGKILL`
after `grace` if the leader is still running. Exit is checked before the
deadline, so a task that exits before its timeout is reported as exited. After
the leader exits for any reason the group gets `SIGKILL`, so background
children do not survive the task. A stream whose reader hit a read error, or
that was still open when `drain_timeout` passed, is reported as not complete.

## Parallelism

`Executor::new(n)` allows at most `n` processes at once (`0` is treated as 1). `try_spawn`
returns `None` when full; `spawn` waits for a free slot. Each returns a handle
whose `join()` gives the outcome; the slot is released when the process and
its output are finished.

## Launcher (added in RF-007)

`Executor::with_launcher(argv)` starts every process as `argv` followed by
the task's argv. The launcher must clear the signal mask and `exec` the
task's program, so the process keeps the launcher's PID and process group
and everything above (stopping, timeouts, output) applies unchanged.
`exec_task` is that step for a launcher written in Rust. The reason: a
program that waits for signals with `sigwait` blocks them in every thread,
the Rust standard library does not reset the mask when spawning, and a
blocked mask survives `exec`, so without a launcher such a program's tasks
would ignore `SIGTERM` and be stopped only by `SIGKILL`.

With a launcher the program is looked up first (as a path when it contains
`/`, relative to `cwd`; otherwise in the task's `PATH`, or the default
`/bin:/usr/bin`, with empty or relative `PATH` entries taken relative to
`cwd`), so a missing or non-executable program is still a spawn failure
with the same message as a direct spawn. The check looks at the execute
bits, not at who owns the file; if `exec` fails later anyway, the launcher
prints the error on standard error and exits with status 127. If the
launcher itself cannot be started (for example, the binary was replaced
while it ran), the spawn failure says so and names the launcher.

## Tests

- `crates/rustflow-executor/tests/rf004_executor.rs`

## Acceptance (from the PRD and issue #4)

- Direct subprocess, no implicit shell.
- Bounded parallelism.
- Exit status captured.
- Timeout enforced.
- Process cleanup (process group) tested.
- Structured stdout/stderr capture with bounded buffers.
- Supported OS scope documented (Linux and macOS; see ADR-004).

## Not in this ticket

Deciding retries from outcomes (RF-005), storing logs and redaction (RF-008),
containers and resource limits (P1).
