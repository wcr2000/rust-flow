# ADR-011 — Sensors: polling a probe with a bounded wait

Status: accepted (RF-104)
Date: 2026-12-20
Tickets: #57 (RF-104)
Builds on: `docs/adr/ADR-004-local-process-execution.md`,
`docs/adr/ADR-005-log-retention-and-redaction.md`

## Context

PRD row RF-104 asks for sensors and branching with versioned semantics,
timeout/retry and no busy looping. The branching half (trigger rules,
`skipped`, `allow_failure`) was settled in RF-112 and needs nothing more. A
sensor is still missing: a pipeline that depends on a file, a table or
another team's export has no way to wait for it. RustFlow tasks are commands
on Rust-only workers, so a sensor cannot be a special Python operator; it has
to reuse an ordinary task, the existing states and the existing retry
machinery.

## Decisions

1. **A sensor is a command task with a `sensor` block.** The probe is the
   task's `command`; there is no second command field. `sensor` adds only the
   two keys a poll loop needs: `poke_interval_seconds` (default 30, 1 to
   3600) and `timeout_seconds` (required, 1 to 604800). Everything else about
   the task — placeholders, `env`, params, pool, `depends_on`, `trigger_rule`,
   `allow_failure`, `produces`, `map`, concurrency — behaves as for any task,
   and the task-level `timeout_seconds` keeps its meaning as the limit for one
   poke.
2. **Each poke is an attempt, and the attempt table is the poll history.**
   The probe runs through the ordinary claim and executor path, so per-poke
   timeouts, cancellation, fencing, redaction and logs are the existing ones.
   A poke that exits 0 succeeds the task. No separate "poke" record is
   introduced; the attempts of a sensor are its pokes.
3. **Not ready is an answer, not a failure.** A probe that exits with a
   nonzero code or exceeds its per-poke timeout leaves the task `retry_wait`
   with `eligible_at` = end of the poke + `poke_interval_seconds` and no error
   text. It does not fail the task or the run and does not consume
   `max_attempts`. A probe that cannot start, is killed by a signal or
   reports a refused output is a real failure and ends the task at once.
4. **Between pokes the task holds nothing.** `retry_wait` with a future
   `eligible_at` frees the worker slot and runs no process; the tick makes
   the task `ready` only when the interval has passed. This is what keeps a
   sensor from busy looping and from blocking a worker for the length of its
   wait. It reuses the `retry_wait` state instead of adding a state, which
   keeps every storage check, aggregate and dashboard unchanged and needs no
   migration.
5. **The wait bound is time-based and durable.** The deadline is the start
   of the task's first poke (the earliest `attempt.started_at` of that task
   instance) plus `sensor.timeout_seconds`. It needs no new column and
   survives a restart, a different worker or a leader change. A not-ready
   poke that ends at or after the deadline fails the task with
   `sensor timed out after <N>s`; before it, the next poke is scheduled at
   the earlier of the interval and the deadline, so the bound is checked in
   time and the last poke cannot start after it.
6. **`max_attempts` and `retry_delay_seconds` are rejected on a sensor task.**
   Polling replaces retrying; letting both exist would make two bounds
   compete. The stored attempt bound is derived at run creation as
   `ceil(timeout_seconds / poke_interval_seconds) + 1`, the most pokes the
   deadline allows, so the claim bound never blocks a poke the time bound
   allows. Values inherited from `defaults` are ignored for a sensor.
7. **A sensor runs its probe as a process on a worker.** `runtime: container`
   with `sensor` is rejected: a fresh container per poke would make the poll
   cost dominate the wait, and container sensors can be added later with the
   same semantics if a pilot needs them.
8. **A lost poke follows the ordinary RF-005 rule.** `needs_review` unless
   the task is `idempotent: true`, which re-polls at the next interval and
   keeps the deadline. A run cancel cancels a waiting sensor as it cancels any
   `retry_wait` task. Run outcome and `allow_failure` are unchanged.

## Consequences

- A pipeline can wait for an external condition with no new state, no
  migration and no new command or API surface: an operator sees the sensor as
  `retry_wait` between pokes and reads the attempts as the poll history.
- Long waits cost one process start per interval, the minimum interval being
  one second; a configured interval is the contract, so a slower probe
  stretches the effective interval to probe time + interval.
- The dashboard and metrics show a waiting sensor as `retry_wait`; they do
  not distinguish it from a failing task's retry delay, which the spec states
  plainly so nobody reads it as an error.
- Deferrable, event-driven sensors (waking on a notification instead of a
  fixed interval) and container sensors are out of scope here and would be
  their own ADR.
- No upstream code, tests or text were consulted for this decision
  (provenance method B); the behavior comparison with the pinned upstream
  version remains future work.
