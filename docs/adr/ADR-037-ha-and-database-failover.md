# ADR-037 — High availability and database failover scope

Status: accepted
Date: 2026-12-25
Tickets: RF-107 (PRD P1, gate "fencing/lease and database failure trials;
no duplicate committed state")
Builds on: `docs/adr/ADR-002-sqlite-state-and-claims.md`,
`docs/adr/ADR-016-worker-registry.md`, `specs/RF-101-postgres-store.md`,
`specs/RF-130-scheduler-failover.md`, `specs/RF-005-retry-and-recovery.md`

## Context

RF-107 asks for HA/failover: a lease and fencing, database failure trials,
and no duplicate committed state. Most of the mechanism already ships and
is specified elsewhere:

- several `serve` processes on one store, one leading by a 15-second lease
  (RF-130); compare-and-set scheduling writes and unique run keys make a
  brief double leader harmless;
- claims fenced by a per-task `fence` counter, a result accepted only from
  the current fence (ADR-002, RF-003);
- attempt leases of 30 seconds renewed every 10; a lost attempt is retried
  only when the task is `idempotent: true`, otherwise the task waits in
  `needs_review` (RF-005);
- one connection per `Store`: a broken connection fails the statement, the
  next statement outside a transaction reconnects, a transaction never
  continues on a new connection, and socket, statement and lock timeouts
  bound a stalled connection (RF-101);
- the API answers `503 unavailable` (`the store is not available`) and
  `GET /api/v1/health/ready` answers 503 when the store fails (RF-007,
  RF-131).

What is missing is the decision record for the parts RustFlow does not
build, and trials that put those claims under a real database failure.

## Decisions

1. **HA is process-level on one database; the database's HA is the
   operator's.** RustFlow runs several `serve` and `worker` processes
   against one store. It does not replicate, promote, proxy or back up the
   database, keeps no lease in a separate system (etcd, Consul, a file on a
   shared disk), and has no quorum. PostgreSQL HA (a managed service, a
   synchronous standby with promotion, Patroni) is chosen and operated
   outside RustFlow.

2. **RustFlow assumes the database never loses a committed transaction
   (RPO 0).** A failover that drops committed transactions can roll back a
   claim's fence while its worker still runs the task, or forget a run key,
   and RustFlow cannot tell that happened: the next claim or run insert
   looks new. A database whose failover may lose commits is acceptable only
   for workloads whose tasks are `idempotent` and whose runs may repeat.
   Asynchronous replication is a backup target, not an HA target.

3. **Scheduler failover stays the leader lease (RF-130).** No new
   mechanism and no fencing of the leader's in-flight writes by lease
   generation: the compare-and-set writes already make a stalled leader
   harmless. After a database outage a process leads again only by winning
   the lease.

4. **Worker failover stays attempt leases (RF-003, RF-005).** A worker that
   dies or loses the database has its running attempts expire as `lost`;
   `idempotent` tasks are retried within their attempts, the rest wait in
   `needs_review` for a person. RustFlow does not promise exactly-once
   external side effects.

5. **A database failure is a pause, not an exit.** `serve` and `worker`
   loops log `step failed, retrying: ...` and keep going; a leader that
   cannot renew its lease logs `cannot renew the scheduler lease, pausing
   scheduling: ...` and stops scheduling at once; the API answers 503
   while the store is unreachable. When the database returns the loops
   resume, the lease decides who schedules, and a failed `COMMIT` whose
   outcome is unknown is safe to retry because every claim and result is
   fenced.

6. **The rest of RF-107 is trials and documentation, not code.** The
   acceptance in `specs/RF-107-ha-failover.md` lists database-failure
   trials against PostgreSQL and an operations section; code changes are
   made only if a trial fails.

## Consequences

- Operators run PostgreSQL with synchronous replication or a managed
  failover for RPO 0; a single PostgreSQL server with backups is not HA.
- Host clocks must stay in sync (NTP), as RF-130 already requires.
- The trials run in the PostgreSQL CI job (`RUSTFLOW_TEST_POSTGRES_URL`),
  like the RF-101 and RF-130 PostgreSQL tests; SQLite cannot have a
  connection dropped from outside the process.
- A failover that loses commits is documented as unsafe for non-idempotent
  tasks, not prevented.
