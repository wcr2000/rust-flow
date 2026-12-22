# ADR-023 — Variables record when a task last resolved them

Status: accepted (RF-116 part 4, issue #80)
Date: 2026-12-22
Tickets: #80 (RF-116 part 4)
Builds on: `docs/adr/ADR-012-secrets-and-variables.md`,
`specs/RF-116-secrets-and-variables.md`

## Context

RF-116 stores variables with `updated_at`, which moves on every write and
never on use, and `variable_audit`, which logs changes only. An operator
cleaning up stale values cannot tell one nobody reads from one every run
depends on. Issue #80 (observing the upstream request for a last-used
timestamp on variables, apache/airflow#79219, open, metadata only) asks
for that answer in RustFlow. RustFlow has no connections table — secrets
come from providers (RF-116 part 2) — so only variables are in scope.

## Decisions

1. **Nullable `last_used_at` column, migration 18.** SQLite adds
   `ALTER TABLE variable ADD COLUMN last_used_at INTEGER` and PostgreSQL
   `ALTER TABLE variable ADD COLUMN last_used_at BIGINT`;
   `LATEST_SCHEMA_VERSION` becomes 18. `VariableRecord.last_used_at:
   Option<UnixMillis>`; `NULL` until the first recorded use, never a
   made-up time.

2. **Recorded by the worker when a task resolves the value.** The runner's
   variable resolution (after the claim, before the process starts) calls
   `Store::record_variable_use(name, now)` for each name that resolved to a
   value; a missing variable records nothing. `set_variable` leaves the
   column alone and a delete removes the row, so a re-created name starts
   unused.

3. **Coarse write.** `record_variable_use` issues one `UPDATE` that matches
   only a row whose `last_used_at` is `NULL` or at least
   `VARIABLE_USE_GRANULARITY_MS` (60 s) old, and never moves the instant
   backwards. The resolution hot path therefore adds at most one store
   write per variable per minute, not one per attempt.

4. **Best effort, no audit row.** A failed write is ignored: the attempt
   still starts with the value it read (same rule as the worker registry
   heartbeat). `variable_audit` stays a change log — a recorded use adds
   no row.

5. **Read surface.** `GET /api/v1/variables` and
   `GET /api/v1/variables/<name>` return `"last_used_at"` after
   `"updated_at"`: an RFC 3339 time or `null`. `rustflow variable list`
   prints `NAME=VALUE (updated <time>, last used <time>)`, or `never used`:

   ```
   api_endpoint=https://api.example.com (updated 2026-12-22T01:00:00Z, last used 2026-12-22T03:15:00Z)
   stale_name=old (updated 2026-11-01T00:00:00Z, never used)
   ```

6. **Out of scope.** A "stale" warning or retention rule, a last-used
   column on anything else (connections do not exist), an index or a
   query filter on `last_used_at`, and any change to variable resolution
   or redaction.

## Consequences

- An operator can tell a variable no task reads from one that is in use,
  from the API or the CLI.
- Every task that reads a variable whose recorded use is older than a
  minute costs one small `UPDATE`; reads inside the same minute cost none.
- Migration 18 only adds a nullable column. The schema-upgrade test that
  undoes the newest migration
  (`an_older_store_is_reported_without_change_then_upgraded` in
  `rf132_cli.rs`) now undoes it with
  `ALTER TABLE variable DROP COLUMN last_used_at`; the tests that revert
  to schema 1/2 already drop the `variable` table.
- A worker binary built before this change keeps working against a
  migrated store: its `SELECT` does not name `last_used_at`, so it neither
  reads nor records uses.
