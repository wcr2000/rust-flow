# RF-132 — Schema status and upgrades

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(pilot hardening); no Airflow code was consulted.
Builds on: RF-003 (migrations), RF-101 (PostgreSQL store).

## Why

Every RustFlow process upgrades the store's schema when it opens it
(migrations run under the write lock and check the version again, so
processes starting together migrate once). Operators still want to see
where a store stands and to upgrade it as a separate step, for example a
Kubernetes Job that runs before a rolling update, so a failed migration
stops the rollout instead of crash-looping every pod.

## Commands

```
rustflow db status  [--state-dir DIR]
rustflow db upgrade [--state-dir DIR]
```

Both use the same store as every other command: `RUSTFLOW_DATABASE_URL`
if set, else `rustflow.db` in the state directory.

`db status` reads the store without migrating, creating or changing
anything. A SQLite file is opened read-only; when no other process has it
open (no `-wal` or `-shm` file next to it) it is opened as immutable, so
not even those files are created. It prints:

- `store: PLACE` (the file, or `PostgreSQL (RUSTFLOW_DATABASE_URL)`, never
  the address itself), with `(not created yet)` when there is no store
  (no file, an empty file, or a database without RustFlow's tables);
- `schema: version N (up to date)`, or that it is older than this build
  and how to upgrade it, or that it is newer than this build;
- when up to date, which `serve` holds the scheduler lease (RF-130).

It exits 0, or 1 when the store is newer than this build.

`db upgrade` creates the store or applies the pending migrations and exits,
printing `schema: now at version N (was A)`, `now at version N (was
empty)` or `already at version N` (another process may have done part of
the work in between; the message reports what it found and what is there
now). A store newer than this build is refused (exit 1)
and left unchanged.

`serve`, `worker` and the other commands keep upgrading on open, so
running `db upgrade` first is optional.

## Tests

`crates/rustflow-cli/tests/rf132_cli.rs`: parsing; a new store (status
creates nothing, upgrade creates it, status then up to date with no
leader and leaves the directory and file byte for byte as they were); an
older store reported without change and then upgraded; a newer store
refused by both and left alone; an empty file treated as no store; the
lease holder shown. `rf101_cli.rs` runs status
and upgrade against PostgreSQL.
