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

## Result (`ProcessOutcome`)

- `end`: one of
  - `Exited(code)` — the process exited by itself;
  - `Signaled(signal)` — it was killed by a signal it did not get from us;
  - `TimedOut` — the timeout passed and the executor stopped it;
  - `Canceled` — the caller canceled it;
  - `SpawnFailed(message)` — it could not be started (e.g. program not found);
  - `WaitFailed(message)` — it started but its exit status could not be read,
    or the task thread panicked (for example inside the caller's sink).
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

On timeout or cancel the group gets `SIGTERM`, then `SIGKILL` after `grace` if
the leader is still running. After the leader exits for any reason the group
gets `SIGKILL`, so background children do not survive the task.

## Parallelism

`Executor::new(n)` allows at most `n` processes at once (n ≥ 1). `try_spawn`
returns `None` when full; `spawn` waits for a free slot. Each returns a handle
whose `join()` gives the outcome; the slot is released when the process and
its output are finished.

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
