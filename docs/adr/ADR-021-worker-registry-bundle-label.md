# ADR-021 — Worker registry records the runner's bundle label

Status: accepted (RF-113 worker registry bundle)
Date: 2026-12-22
Tickets: #25 (RF-113)
Builds on: `docs/adr/ADR-016-worker-registry.md`,
`docs/adr/ADR-020-versioned-task-bundles.md`, `specs/RF-113-worker-pool.md`

## Context

ADR-020 gave a pipeline an optional `bundle` label and made a runner serve at
most one label (`--bundle`), and left the registry without it: the `worker`
table recorded pools, slots and heartbeat times only. So `GET /api/v1/workers`
and `rustflow workers` could not answer which labels are up — the first
question when a task sticks in `ready` because no runner serves its bundle
(one of the spec's failure cases). This is the next part named in ADR-020's
consequences.

## Decisions

1. **Nullable `bundle` column, migration 17.** SQLite adds
   `ALTER TABLE worker ADD COLUMN bundle TEXT` and PostgreSQL the same with
   `TEXT COLLATE "C"`; `LATEST_SCHEMA_VERSION` becomes 17.
   `WorkerRecord.bundle: Option<String>`; `NULL` means the runner was started
   without `--bundle` and so serves only pipelines that name no bundle.

2. **The heartbeat carries the label.** `Store::register_worker` takes the
   runner's label (`RunnerConfig.bundle` as `Option<&str>`) beside its pools
   and slots. A refresh replaces `bundle` with the value of that call, as it
   does `pools` and `slots`, so the row always says what the running process
   serves; an empty label is stored as `NULL`. Registration itself is
   unchanged: `rustflow run` and `serve --no-execute` never register.

3. **Read surface.** `GET /api/v1/workers` returns `"bundle"` after `"pools"`:
   a string, or `null` when the worker has no label. `rustflow workers` prints
   `bundle L` between the pools and `slots=` when the worker has a label, and
   nothing when it has none:

   ```
   worker-4711-9f3a pools big bundle v1.2.3 slots=8 started=2026-12-21T10:00:00Z last_seen=2026-12-21T10:00:05Z
   ```

4. **Out of scope.** A warning when no runner serves a bundle a task wants, a
   summary of which labels are up, a content hash of the deployment directory
   (ADR-020 decision 5), and any change to routing (claims still filter on the
   label).

## Consequences

- An operator can see which workers serve which label from the API or the CLI,
  so a task waiting for an unserved bundle can be told from one waiting for a
  worker that is not there.
- Workers without `--bundle` read `"bundle":null` in the API and keep the same
  CLI line as before.
- Migration 17 only adds a nullable column. The schema-upgrade test that
  undoes the newest migration (`an_older_store_is_reported_without_change_then_upgraded`
  in `rf132_cli.rs`) now undoes it with `ALTER TABLE worker DROP COLUMN bundle`;
  the tests that revert to schema 1/2 already drop the `worker` table.
- A worker binary built before this change that registers against a migrated
  store keeps working: its `INSERT` does not name `bundle`, so the column
  stays `NULL` until that worker is upgraded.
