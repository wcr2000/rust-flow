# ADR-004 — Local process execution and isolation

Status: accepted for P0 (RF-004)

## Context

P0 runs trusted pipelines on one machine. A task is an argv list from the
pipeline file. The executor must start it without a shell, cap how many run at
once, stop it on timeout or cancel, leave no stray child processes behind, and
capture its output without unbounded memory. Hard isolation (containers,
resource limits, network control) is P1+ per the architecture document.

## Decision

- **Direct exec.** `std::process::Command` with the argv as given: no shell, no
  word splitting, no globbing. A pipeline that wants a shell names one
  explicitly (`["sh", "-c", "..."]`), which keeps it visible in review.
- **Clean environment.** The child gets `env_clear()`, then a small allow-list
  copied from RustFlow's own environment if set (`PATH`, `HOME`, `LANG`,
  `LC_ALL`, `TMPDIR`, `TZ`, `USER`, `LOGNAME`), then the task's resolved `env`.
  Nothing else leaks in (for example API tokens in the server's environment).
  Values are never written to logs or `Debug` output.
- **Own process group.** Each task starts as the leader of a new process group
  (`process_group(0)`). Signals go to the whole group with `killpg`, so
  children of the task are stopped with it.
- **Stopping.** On timeout or cancel: `SIGTERM` to the group, wait a grace
  period (default 5 s), then `SIGKILL` to the group. After the leader exits for
  any reason, the executor sends `SIGKILL` to the group once more so that
  background children left behind do not outlive the task or hold its output
  pipes open.
- **No polling of the clock for exit.** A waiter thread blocks in `wait()`; the
  supervising loop waits on a channel with a short timeout to notice deadlines
  and cancel requests.
- **Output.** stdin is `/dev/null`. stdout and stderr are pipes, each read by
  its own thread in chunks of at most 8 KiB. Chunks go through a bounded
  channel to the caller's sink with stream, sequence number, byte offset and
  time. Each stream has a byte cap; past it, output is still read (so the
  child never blocks on a full pipe) but dropped, and one truncation marker is
  emitted. After the task ends, the executor waits a bounded time for the
  pipes to close; if a process that escaped the group still holds them, the
  output is marked incomplete and the executor returns anyway.
- **Parallelism.** `Executor` holds a fixed number of slots. `try_spawn`
  returns `None` when all are busy; `spawn` blocks until one frees. Each task
  runs on its own supervising thread, so there is no async runtime.
- **Signals API.** `nix` (MIT) with only the `signal` feature, because `killpg`
  has no std equivalent and RustFlow forbids `unsafe` code.

## Supported OS scope

Linux and macOS (any Unix with process groups). The crate does not build on
Windows; Windows support would need Job Objects and is not planned for P0.
CI tests run on Linux.

## Consequences and limits

- A process that calls `setsid()` or `setpgid()` leaves the group and is not
  stopped by group signals. Containment of hostile tasks needs P1 sandboxing.
- The final group `SIGKILL` happens just after the leader is reaped. The
  process group ID could in theory be reused in that instant only if the PID
  space wrapped around and the new process became a group leader; this is
  accepted.
- No CPU, memory or file descriptor limits in P0.

## Alternatives considered

- **Shell by default:** rejected; quoting and injection risks, and it hides
  the real argv.
- **tokio::process:** works, but brings an async runtime the local mode does
  not otherwise need.
- **`libc` directly:** needs `unsafe`, which the workspace forbids.
