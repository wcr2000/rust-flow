# ADR-002: SQLite state, transactions and claims (local mode)

Status: accepted for P0 (local single-node mode)
Date: 2026-12-18
Tickets: RF-003, RF-005

## Context

RustFlow P0 runs scheduler, API and executor in one process on one host and
must keep run state across restarts (PRD RF-003, architecture "Persistent
model"). PostgreSQL and separate workers are P1 (RF-101).

## Decision

- **Engine:** SQLite through `rusqlite` with the `bundled` feature, so the
  binary does not depend on the host's SQLite version. Journal mode WAL,
  `synchronous=FULL`, `foreign_keys=ON`, `busy_timeout` 5 s.
- **Access pattern:** synchronous calls, one `Store` (one connection) per
  thread. No async runtime is needed for local mode.
- **Migrations:** an ordered list compiled into the binary. Each migration runs
  in its own `BEGIN IMMEDIATE` transaction together with the row that records
  it in `schema_migrations`, so a crash leaves the database either before or
  after a migration, never half way. A database whose version is newer than the
  binary knows is refused before anything, including the journal mode, is
  written to it.
- **Writes that must not race** (create run, claim, finish attempt, state
  changes) run in `BEGIN IMMEDIATE` transactions. SQLite allows one writer at a
  time, so check-then-write inside one transaction is serialised across
  connections and processes.
- **Run key:** `(run.workflow, run.run_key)` is `UNIQUE`. Creating a run with
  a key the workflow already used returns the existing run instead of a second
  one; the same key with a different snapshot, trigger or logical interval is
  a conflict.
- **State columns** carry `CHECK` constraints listing the known states, so a
  bad value is refused when written, not found later when read.
- **Claims and fencing:** each task instance has a monotonically increasing
  `fence`. A claim requires the task to be `ready`, increments `attempts` and
  `fence`, inserts an `attempt` row with a lease expiry and moves the task to
  `running`, all in one transaction, committed before any process is spawned.
  A result is accepted only if the attempt is still `running` and its fence
  equals the task's current fence; otherwise it is recorded as a stale event
  and changes nothing.
- **Time:** stored as Unix milliseconds (UTC) in `INTEGER` columns. Lease
  checks use the scheduler host's clock, which in local mode is also the
  database host.
- **Attempt IDs** use `AUTOINCREMENT`, so an ID is never reused, even after
  retention deletes old rows.

## Alternatives considered

- `sqlx`: async-first and needs a runtime; compile-time query checking needs a
  database at build time. Not needed for single-process local mode.
- Embedded key-value stores (sled, redb): no SQL, harder to inspect and back up
  for operators; would not share a model with the planned PostgreSQL backend.
- System SQLite: smaller binary but behaviour depends on the host version.

## Consequences

- One writer at a time is enough for local mode but caps write throughput;
  measured numbers belong in a benchmark report, not here.
- Backups: copy the database with SQLite's online backup or while RustFlow is
  stopped; a plain file copy of a WAL database while running is not safe.
- PostgreSQL (RF-101) needs its own claim strategy (row locks) and ADR-007.
  Update (RF-101): the PostgreSQL store kept this ADR's model instead. An
  immediate transaction takes one transaction-level advisory lock, so
  writes are serialized as on SQLite and the claim logic is shared; see
  `specs/RF-101-postgres-store.md`.
