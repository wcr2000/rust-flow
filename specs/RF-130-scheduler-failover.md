# RF-130 — Scheduler failover

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(pilot hardening); no Airflow code was consulted.
Builds on: RF-003 (store, write lock), RF-007 (`serve`), RF-101
(PostgreSQL store), RF-113 (workers).

## Why

With one `serve`, a crash or a node drain stops schedules, dataset
triggers and run progress until it is back. Running a second `serve` on
the same store should make that a pause of seconds, not an outage.

## Behavior

Start two or more `serve` processes on one store (PostgreSQL shared by
several hosts, or one SQLite state directory on one host):

```
# host 1 and host 2, same RUSTFLOW_DATABASE_URL and pipelines
rustflow serve --pipelines dags --bind 0.0.0.0:8080 --allow-remote
```

Every `serve` on a store must load **the same pipeline files** (deploy
them together, for example from one image or one Git revision). Each
`serve` registers its pipelines' schedules and dataset triggers when it
starts, whether it leads or not, so a host with an older or missing file
changes or removes what the leader schedules from.

- One of them **leads**: it evaluates schedules and dataset triggers,
  ticks runs (moves tasks to `ready`, finishes runs, recovers expired
  leases) and prunes old logs and history. It prints
  `scheduling: this serve (ID) leads`.
- The others are on **standby**: they serve the API and dashboard and run
  tasks (unless `--no-execute`), but schedule nothing. Each prints
  `standby: ID schedules; this serve takes over if it stops`.
- The leader holds a lease in the store for 15 seconds and renews it
  every 5. A standby tries every 2 seconds and takes the lease once it has
  run out. So a crashed leader is replaced within about 17 seconds.
- A leader that stops normally (SIGTERM, `kubectl delete`) gives the lease
  up first, before draining its tasks, and a standby takes over within
  about 2 seconds while the old process finishes its running tasks.
- A leader acts only while its lease is surely valid by its own monotonic
  clock: the lease's length counted from before the claim was sent, less 3
  seconds. It renews between the parts of its work (retention, schedules,
  dataset triggers, ticking), so a long turn or a stalled process stops
  scheduling instead of acting on a lease that may have run out. A renewal
  that fails (database unreachable) also stops scheduling at once; it
  resumes if it gets the lease back.
- Restarting the only `serve` after a crash: the new process stands by
  until the crashed one's lease runs out (at most 15 seconds).
- Retention works in batches (500 attempts' output, 200 runs per turn), so
  no single turn outlasts the lease.

IDs are `serve-HOST-PID-RANDOM`, also used as the `serve`'s worker ID for
the tasks it runs, so they are unique across hosts even when every
container's process is PID 1. The lease lives in the `leader` table
(schema version 8, both engines).

## Safety does not depend on the lease

Every scheduling write was already a compare-and-set under the store's
write lock: schedule cursors move only from the expected value, run keys
are unique per pipeline, dataset cursors move forward only, claims are
fenced. Two processes scheduling at the same moment (a stalled leader
whose lease ran out, or clocks that disagree) do duplicate work, never a
duplicate run or a lost update. The lease keeps that from being normal.

Lease times are wall-clock milliseconds from the host that writes them, so
hosts must keep their clocks in sync (NTP). For the scheduler lease a skew
of a few seconds only shortens or lengthens a takeover. Task attempt leases
(RF-003, 30 seconds, renewed every 10) are also written by one host and
checked by the leader on another: a skew of more than about 20 seconds
would mark live tasks lost (retried if `idempotent`, else
`needs_review`).

An older `serve` without this lease (before schema version 8 it cannot
open the database, but one already running when the database is upgraded
keeps going) schedules alongside the new leader until it is stopped; that
is safe for the same reason.

## Tests

- `crates/rustflow-storage/tests/rf130_leader.rs`: one holder at a time,
  renewal keeps the start time, takeover after expiry, the old holder
  cannot renew, release by the holder only, independent roles (SQLite and,
  with `RUSTFLOW_TEST_POSTGRES_URL`, PostgreSQL).
- `crates/rustflow-cli/tests/rf130_cli.rs`, with real `serve` processes on
  one state directory:
  - the second reports standby, a run created through the standby's API
    finishes, and after SIGTERM to the leader the standby leads and
    finishes another run;
  - a hung leader (SIGSTOP): the standby does not tick (a new run stays
    queued), takes over after the lease runs out, finishes the run, and the
    resumed old leader stands by;
  - a leader stopped while a task runs hands over within seconds and keeps
    running its task until it finishes.

## Not covered

- Fencing of the leader's in-flight writes by lease generation: not needed
  given the compare-and-set writes above.
- Leader status in the API and metrics: with RF-131 (metrics).
