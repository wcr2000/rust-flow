# RF-107 — High availability and database failover

Status: implemented — the lease and fencing parts ship in RF-130
(scheduler leader lease), RF-101 (shared store, reconnect, timeouts) and
RF-003 / RF-005 (claims, fences, attempt leases); the worker
connection-loss, database outage and leader connection-loss takeover
trials ship in `crates/rustflow-cli/tests/rf107_db_failure.rs`; the
operations guide states the database's RPO-0 requirement in
`docs/operations.md` "High availability". Design record
`docs/adr/ADR-037-ha-and-database-failover.md`.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(PRD RF-107 row, gate "fencing/lease and database failure trials; no
duplicate committed state"); no Airflow code, docs, issues or tests were
consulted.
Builds on: RF-101 (PostgreSQL store, connections), RF-130 (leader lease),
RF-005 (attempt leases, `idempotent`, `needs_review`), RF-003 / ADR-002
(claims and fences), RF-007 (API errors), RF-131 (`/api/v1/health/ready`).
Design record: `docs/adr/ADR-037-ha-and-database-failover.md`.

## Why

A pilot on more than one host needs to know what happens when a process
dies, hangs or loses the database, and whether a database failover can
duplicate or lose committed work. RF-107's gate names two parts: a lease
with fencing, and database failure trials. This specification records
which parts ship elsewhere and defines the trials that remain.

## What already ships

| Part | Where | Behavior |
|---|---|---|
| Scheduler failover | RF-130 | Several `serve` processes on one store; one holds a 15 s lease (renewed every 5 s) and schedules; a crashed leader is replaced in about 17 s, a stopped one in about 2 s; compare-and-set writes and unique run keys make a brief double leader harmless |
| Claims and fences | ADR-002, RF-003 | A claim increments the task's `fence` and inserts an attempt with a lease in one transaction; a result is accepted only from the current fence |
| Attempt leases | RF-005 | 30 s lease renewed every 10 s; a lost attempt is retried only when the task is `idempotent: true`, otherwise the task waits in `needs_review` |
| Store connections | RF-101 | One connection per `Store`; a broken connection fails the statement and the next statement outside a transaction reconnects; a transaction never continues on a new connection; socket 330 s, `statement_timeout` 300 s, `lock_timeout` 60 s |
| API during an outage | RF-007, RF-131 | `503 unavailable` `the store is not available`; `GET /api/v1/health/ready` answers 503 |

## Database failure behavior

- A statement that meets a broken connection fails with a database error;
  the caller treats it as a database failure (`StoreError::is_database_failure`)
  and stops that turn instead of skipping rows.
- `serve` and `worker` loops log `step failed, retrying: ...` and keep
  running; they do not exit.
- A leading `serve` that cannot renew its lease logs `cannot renew the
  scheduler lease, pausing scheduling: ...` and stops scheduling at once.
  It leads again only by winning the lease after the database returns.
- A failed `COMMIT` may or may not have committed (RF-101). Retrying the
  same claim or result is safe: the fence or the run key rejects a second
  one, or finds the first already there.
- A worker whose database connection is down while its task runs keeps the
  task's process running, renews nothing, and records the result when the
  connection returns; if it stops first, `flush_results` waits up to ten
  seconds and then leaves the attempt to lease expiry.

## Database failover requirement (RPO 0)

RustFlow assumes the database never loses a committed transaction
(ADR-037 decision 2). A failover that rolls back committed transactions
can re-grant a claim while the previous worker still runs the task, or
forget a run key; RustFlow cannot detect it. Use synchronous replication
or a managed failover that loses no committed transaction. An asynchronous
replica is a backup target: restoring it is acceptable only for workloads
whose tasks are `idempotent` and whose runs may repeat.

## Failure cases

| Case | What happens |
|---|---|
| the database connection drops during a tick | the turn stops with a database error, the loop logs `step failed, retrying: ...`; nothing from that turn is scheduled twice |
| the database is down while the API serves | requests answer `503 unavailable`; `GET /api/v1/health/ready` 503 |
| the leader's connection is lost longer than the 15 s lease | a standby takes over; when the old leader reconnects it stands by until it wins the lease again |
| a `COMMIT` fails with the connection already gone | the retry is safe: the fence or the run key rejects the duplicate or finds the committed row |
| the database fails over and loses committed transactions | outside RustFlow's control; a claim may be re-granted and a task run twice, or a run key forgotten; only safe for `idempotent` tasks (ADR-037 decision 2) |
| a worker cannot reach the database while a task runs | the task keeps running locally; the result is recorded on reconnect, or the attempt expires as `lost` and follows RF-005 |
| the database schema is newer than the build | refused with `SchemaTooNew`; the process does not serve |

## Not in this change

- Replicating, promoting or backing up the database from RustFlow, or a
  lease in a separate system (etcd, Consul, a shared file).
- Fencing the leader's in-flight writes by lease generation.
- Automatic retry of `needs_review` tasks, or any exactly-once promise for
  external side effects.
- Multi-region deployment or automatic failback.

## Acceptance

- [x] `crates/rustflow-cli/tests/rf107_db_failure.rs` (PostgreSQL, like the
  RF-101 and RF-130 PostgreSQL tests): terminating the backend of a
  running `worker` or `serve` (`pg_terminate_backend`) in the middle of a
  run leaves one committed result per task, the loop reconnects and the
  run finishes.
- [x] With the database stopped or unreachable during a tick, `serve` keeps
  running (does not exit), the API answers `503 unavailable` and
  `GET /api/v1/health/ready` 503, and after the database returns the
  scheduled run exists once — no duplicate run for the same schedule
  interval. (`rf107_db_failure.rs` closes a TCP relay in front of the
  database and runs a `* * * * *` schedule through the outage; SQLite
  cannot have its connections cut from outside, so the trial needs
  PostgreSQL.)
- [x] After a leader's database connection is lost for longer than the
  lease and another `serve` takes over, the old leader stands by when it
  reconnects and does not schedule. (`rf107_db_failure.rs` gives each
  `serve` its own TCP relay, closes the leader's, ends its connections,
  waits for the standby to log `leads`, then restores the relay: the old
  leader logs `standby: <holder> schedules`, readiness answers 200 again
  after the API's own connection reconnects, never logs `leads` again,
  and the next schedule interval is one run.)
- [x] `docs/operations.md` "High availability" states the RPO-0
  requirement, that the database's HA is the operator's, and the duplicate
  risk of a failover that loses commits — reviewed in the PR that lands it.
