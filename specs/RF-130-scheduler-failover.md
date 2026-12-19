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
  up after recording its stopped tasks, and a standby takes over within
  about 2 seconds.
- A leader that cannot renew its lease (database unreachable) stops
  scheduling at once and says so; it resumes if it gets the lease back.

IDs are `serve-HOST-PID-RANDOM`. The lease lives in the `leader` table
(schema version 8, both engines).

## Safety does not depend on the lease

Every scheduling write was already a compare-and-set under the store's
write lock: schedule cursors move only from the expected value, run keys
are unique per pipeline, dataset cursors move forward only, claims are
fenced. Two processes scheduling at the same moment (a stalled leader
whose lease ran out, or clocks that disagree) do duplicate work, never a
duplicate run or a lost update. The lease keeps that from being normal.

Lease times are wall-clock milliseconds from the host that writes them, so
hosts should keep their clocks in sync (NTP); a skew of a few seconds only
shortens or lengthens a takeover.

## Tests

- `crates/rustflow-storage/tests/rf130_leader.rs`: one holder at a time,
  renewal keeps the start time, takeover after expiry, the old holder
  cannot renew, release by the holder only, independent roles (SQLite and,
  with `RUSTFLOW_TEST_POSTGRES_URL`, PostgreSQL).
- `crates/rustflow-cli/tests/rf130_cli.rs`: two real `serve` processes on
  one state directory; the second reports standby, a run created through
  the standby's API finishes, and after SIGTERM to the leader the standby
  leads within seconds and finishes another run.

## Not covered

- Fencing of the leader's in-flight writes by lease generation: not needed
  given the compare-and-set writes above.
- Leader status in the API and metrics: with RF-131 (metrics).
