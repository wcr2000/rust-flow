# RF-101 — PostgreSQL store

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #25, workers on several hosts); no Airflow code was consulted.
Builds on: RF-003 (store, claims, fences), RF-113 (workers).

## Why

The SQLite store (ADR-002) keeps every RustFlow process on one host, next
to one file. A pilot that runs `serve` and workers on several hosts or
pods, or that wants the metadata in a managed database with backups, needs
a shared database. PostgreSQL is the common choice for that.

## Using it

Set `RUSTFLOW_DATABASE_URL` for every RustFlow process:

```
export RUSTFLOW_DATABASE_URL='postgres://rustflow:PASSWORD@db.internal:5432/rustflow'
rustflow serve --pipelines dags --no-execute --state-dir /var/lib/rustflow
rustflow worker --parallel 16 --state-dir /var/lib/rustflow   # on any host
rustflow status
```

- With the variable set, the store is that database and the state
  directory holds no `rustflow.db`. Without it, nothing changes: the store
  is `rustflow.db` in the state directory.
- The address is read from the environment, never from a flag, so the
  password does not show in the process list. Error messages may name the
  host and port but never show the password, and a task can never read the
  variable (`from_env: RUSTFLOW_DATABASE_URL` fails the task without
  starting it). Percent-encode special characters in the password
  (`@` as `%40`, `/` as `%2F`).
- The first process to connect creates the schema; later versions migrate
  it the same way (below). The database user needs `CREATE` on its schema
  the first time and on each upgrade, and `SELECT, INSERT, UPDATE, DELETE`
  afterwards.
- Options in the address: `sslmode` (`disable`, `allow`, `prefer`),
  `host=/socket/dir` (Unix socket), `application_name`, `connect_timeout`
  (seconds, default 10) and `options` (server settings, for example
  `options=-c%20search_path%3Drustflow` to keep RustFlow's tables in their
  own schema).
- Authentication: SCRAM-SHA-256 (PostgreSQL's default; the server's
  signature is verified) or MD5. A server that asks for the password in
  plain text is refused over TCP, since without TLS it could be read on the
  way; it is accepted only over a Unix socket.
- **No TLS yet.** `sslmode=require` and stronger are refused with a clear
  error rather than silently connecting without encryption. Until TLS is
  added, keep the database on a private network, or put a TLS-terminating
  proxy on the RustFlow host (for example a PgBouncer or stunnel sidecar
  that speaks TLS to the server). Planned with the hardening work.

## Same behavior on both engines

The store's SQL is written once. Each statement goes through a small layer
(`crates/rustflow-storage/src/db.rs`) that runs it on SQLite as written and
on PostgreSQL after a fixed translation: `?N` and `?` become `$N`,
`instr(` becomes `strpos(`, `char(10)` becomes `chr(10)`, and the SQLite
planner hint `INDEXED BY name` is dropped. Statements that need a newly
generated key use `INSERT ... RETURNING`, which both engines support.
Values map the same way on both (booleans are 0 and 1).

**Writes are serialized as in SQLite.** Every store write that must not
race (claims, results, lease renewals and expiry, schedule moves) runs in
an "immediate" transaction. On SQLite that is `BEGIN IMMEDIATE` (one
writer at a time). On PostgreSQL it is `BEGIN ISOLATION LEVEL READ
COMMITTED` followed by a transaction-level advisory lock that one
transaction at a time can hold; the lock's key includes the schema, so
stores in different schemas of one database do not wait for each other.
Read committed matters: each statement sees what the previous lock holder
committed, whatever the server's default isolation level. So the compare-and-set logic of claims, fences and leases
(RF-003) behaves exactly as on SQLite, and generated ids (events, dataset
events) are assigned in commit order, which the dataset-trigger cursor
(RF-121) relies on. Reads run without the lock. One global write lock is
ample for the pilot's load (thousands of task transitions a day, each a
short transaction); finer locking is possible later without changing the
store's interface.

**Text sorts byte by byte** (`COLLATE "C"` on PostgreSQL), as in SQLite,
so listings come back in the same order on both.

## Schema and migrations

PostgreSQL gets its own migration list (`src/pg_schema.rs`) next to the
SQLite one:

- The first entry, the baseline, creates the whole schema at version 7 and
  records versions 1 to 7 in `schema_migrations`, with the same names as
  the SQLite migrations.
- Every later SQLite migration gets a PostgreSQL entry with the same
  version. A unit test fails if the PostgreSQL list does not reach
  `LATEST_SCHEMA_VERSION`.
- Each migration runs in an immediate transaction (under the write lock)
  and re-checks the version inside it, so processes starting together
  migrate once.
- A database written by a newer RustFlow is refused
  (`StoreError::SchemaTooNew`), as with SQLite.

Differences from the SQLite tables, none visible to the store's SQL:
integers are `BIGINT`, generated keys are identity columns, text columns
sort as `"C"`, byte limits use `octet_length`, and `run` has an explicit
`rowid` identity column (SQLite has one implicitly; listings order by it).

## Connections

Each `Store` holds one connection. `serve` opens a few (scheduler, API);
each worker one. When a connection breaks (database restart, network
loss), the statement fails with a database error, and the next statement
outside a transaction reconnects. A transaction whose connection broke
fails and is rolled back by the server; it is never continued on a new
connection. If a `COMMIT` itself fails because the connection broke, the
transaction may or may not have committed; the store's fences make a
retried claim or result safe either way.

Limits, so that a dropped network or a stalled process cannot hold the
write lock or block a process indefinitely:

| Setting | Value | Effect |
|---|---|---|
| socket read/write timeout | 330 s | the statement fails and the connection is opened again |
| `statement_timeout` | 300 s (600 s while migrating) | the server ends a statement that runs longer |
| `lock_timeout` | 60 s (600 s while migrating) | waiting for the write lock fails, like SQLite's busy timeout |
| `idle_in_transaction_session_timeout` | 60 s | the server ends a transaction left idle, releasing the lock |
| `tcp_keepalives_*` | 30 s idle, 10 s interval, 3 probes | the server notices a vanished client |

The connection also sets `bytea_output=hex` and `client_encoding=UTF8`.
PostgreSQL text cannot hold a NUL character; one in a stored text value
(for example an error message) is stored as U+FFFD.

## Client

`crates/rustflow-pg` is a small synchronous PostgreSQL client written for
RustFlow (extended query protocol, SCRAM-SHA-256/MD5/password, TCP or Unix
socket), with no dependencies beyond `rustflow-core`. It keeps RustFlow
free of an async runtime and of C libraries. Its hashing (SHA-256, HMAC,
PBKDF2, MD5) is tested against the published test vectors.

## Tests

- `Store::open_for_tests()` (feature `test-support`) returns a fresh store:
  a new PostgreSQL schema when `RUSTFLOW_TEST_POSTGRES_URL` is set, else an
  in-memory SQLite database. The store, scheduler and API test suites use
  it, so the same tests cover both engines.
- `crates/rustflow-cli/tests/rf101_cli.rs` runs the binary against
  PostgreSQL: a run stored only in the database and read from another state
  directory, `serve --no-execute` and a worker with separate state
  directories finishing a run together, and an unreachable database or
  unsupported `sslmode` failing without showing the password.
- `crates/rustflow-pg/tests/rf101_client.rs` covers the client against a
  real server.
- CI runs these suites in a job with a PostgreSQL 17 service; the main job
  runs everything on SQLite.

## Not covered

- TLS to the database (above).
- Connection pooling inside a process (one connection per store is enough
  for the pilot; PgBouncer works in front if needed).
- Moving an existing SQLite store's history into PostgreSQL. A pilot
  starts empty; `rustflow export` keeps old runs readable.
- Scheduler failover (several `serve` processes on one database) is part of
  the hardening work; until then run one `serve` per database.
