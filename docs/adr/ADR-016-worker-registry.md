# ADR-016 — Standing-worker registry

Status: accepted (RF-113 worker registry)
Date: 2026-12-21
Tickets: #25 (RF-113)
Builds on: `docs/adr/ADR-002-sqlite-state-and-claims.md`,
`docs/adr/ADR-004-local-process-execution.md`, `specs/RF-113-worker-pool.md`

## Context

RF-113 added standing workers (`rustflow worker`, and `serve` unless it is
`--no-execute`) that claim ready tasks by pool, and deferred "a worker
registry in the API (which workers are up, their pools)". With several
hosts on a PostgreSQL store an operator can see runs, tasks and the
scheduler leader, but cannot answer which worker processes are up, which
pools each one serves, how many slots it has, or whether a worker that was
listed an hour ago has died. `/metrics` counts tasks, not worker identity,
and the leader table names only `serve` processes.

The smallest thing that answers those questions is a table written by the
runner itself, one read-only listing endpoint and one CLI command. The
registry is a diagnostic view: it never decides which worker claims a task
(pools in the task and `--pool` on the runner still do that) and a failure
to write it never changes task state.

## Decisions

1. **`worker` table, migration 15.** SQLite and PostgreSQL both add
   `worker (worker_id, pools, slots, started_at, last_seen_at)` with
   `worker_id` the primary key, `slots` `CHECK (slots >= 1)`, and an index
   on `last_seen_at`; `LATEST_SCHEMA_VERSION` becomes 15. On PostgreSQL the
   text columns are `COLLATE "C"` and timestamps are `BIGINT` Unix
   milliseconds, following the other migrations (RF-101). `pools` is the
   runner's pool list joined by commas (pool names are `[A-Za-z0-9_-]`, so a
   comma cannot occur in one); empty means every pool. One row per
   `worker_id`: registering again updates `pools`, `slots` and
   `last_seen_at` and keeps `started_at` from the first registration.
2. **The runner writes its own row (heartbeat).** Every runner that runs
   tasks writes its row on its first `Runner::step` and refreshes it at most
   every 5 seconds (`WORKER_HEARTBEAT_MS`), before it does anything else in
   the step. The ID is the one the runner already records on claims:
   `worker-<pid>-<random>` for `rustflow worker`, `serve-<host>-<pid>-<random>`
   for `serve`. A runner with `only_run` (`rustflow run`) never registers,
   and a runner that was already draining at its first step
   (`serve --no-execute`) never registers. A registered runner keeps its row
   fresh while it drains, and `Runner::shutdown` removes the row and forgets
   the registration. A registry write that fails is retried on the next step
   and never fails the step.
3. **Staleness is derived, not stored.** A row is stale when
   `now - last_seen_at > 15 seconds` (`WORKER_STALE_AFTER_MS`, three missed
   heartbeats). A worker that crashes or is killed leaves its row behind and
   readers show it as stale; nothing deletes the row for it, and a removed
   row reappears when the same `worker_id` registers again. Rows of workers
   that never come back stay in the table; pruning old stale rows is not in
   this change.
4. **Read surface.** `GET /api/v1/workers` (any valid token, viewer and
   above; `GET` only; no query parameters) returns `200` with
   `{"workers":[{"worker_id","pools":[...],"slots","started_at",
   "last_seen_at","stale"}]}`, ordered by `worker_id`, an empty list when
   none is registered; another method is `405 method_not_allowed` with
   `Allow: GET`, a query parameter is `400 invalid_request`, and a missing
   or invalid token is `401 unauthorized`.
   `rustflow workers [--state-dir DIR]` reads the same rows from the store
   and prints one line per worker:
   `ID POOLS slots=N started=RFC3339 last_seen=RFC3339[ stale]`, where
   `POOLS` is `pools a,b` or `every pool`. With no workers registered it
   prints `no workers registered` on standard output. It exits `0` when it
   listed the store,
   `1` when the store cannot be read and `2` on a usage error.
5. **Out of scope.** Routing or balancing tasks by the registry (claims stay
   driven by task `pool` and the runner's `--pool`), fencing or killing a
   worker from its row, per-worker load or heartbeats in `/metrics`,
   deleting rows through the API or CLI, pruning stale rows, worker
   authentication or identity beyond the generated `worker_id`, and
   registry rows for container backends or Kubernetes pods.

## Consequences

- An operator can see which workers are up, which pools each serves, its
  slots, when it started and how long ago it was heard, from the API or the
  CLI, without reading the database.
- `serve` processes that run tasks register too (under their leader-lease
  holder ID), so the listing shows every process that executes tasks; a
  `serve --no-execute` process is not listed.
- A crashed worker's row stays and reads `stale` after 15 seconds; the
  table grows by one row per `worker_id` that ever registered and has no
  pruning yet.
- Migration 15 only adds a table. The schema-upgrade tests that undo the
  newest migration now drop `worker` (`rf132_cli.rs`), and the two tests
  that revert to schema 1/2 add `DROP TABLE worker` to their batch
  (`rf006_schedule_store.rs`, `rf007_logs.rs`).
