# Changelog

All notable changes to RustFlow are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0.0,
a minor version may change the pipeline format, the API or the store.

## [Unreleased]

## [0.1.1] - 2026-12-29

Patch release. Release notes: [docs/releases/v0.1.1.md](docs/releases/v0.1.1.md).

### Fixed

- The `command` secret provider waits briefly for a helper file that is
  open for writing (`ETXTBSY`, "Text file busy") and retries the start
  instead of failing the attempt before it starts (RF-116; RSI-002).

## [0.1.0] - 2026-12-29

First pilot release. Release notes: [docs/releases/v0.1.0.md](docs/releases/v0.1.0.md).

### Pipelines

- YAML pipeline format, schema version 1: tasks as argv commands,
  dependencies, timeouts, retries with backoff, `idempotent`, environment
  values and `from_env` secrets, with precise validation diagnostics
  (RF-001, RF-002, RF-005; #9, #18).
- Cron schedules with IANA time zones, a DST policy, catchup, pause and
  resume; manual runs with idempotency keys (RF-006; #19).
- Task outputs passed between tasks as JSON, typed run parameters and
  `${...}` placeholders (RF-111, RF-119; #39).
- Trigger rules, a `skipped` state and tasks allowed to fail (RF-112; #38).
- Run and task concurrency limits and pipeline-level `defaults`
  (RF-115; #37).
- Dynamic task mapping over an upstream task's output (RF-117; #40).
- Runs started when another pipeline updates a dataset (RF-121; #42).
- Tasks in containers (Docker, Podman) or Kubernetes pods (RF-120; #44).

### Running

- SQLite store with fenced claims and durable runs (RF-003; #10).
- Local process executor: no shell, clean environment, timeouts, cancel,
  process-group kill, output cap (RF-004; #11).
- Standing workers with pools and draining, and the `rustflow-task` crate for
  tasks written in Rust (RF-113; #43).
- PostgreSQL store for `serve` and workers on many hosts, selected with
  `RUSTFLOW_DATABASE_URL` (RF-101; #46).
- Scheduler failover between `serve` processes through a lease in the store
  (RF-130; #47).
- `rustflow db status` and `rustflow db upgrade` (RF-132; #49).

### Interfaces

- CLI: `validate`, `run`, `serve`, `worker`, `status`, `cancel`, `logs`,
  `export`, `prune-logs`, `prune-history`, `db` (RF-007; #20).
- Versioned HTTP API with bearer-token auth, loopback-only by default
  (RF-007; #20).
- Stored task logs with best-effort redaction and retention, run export,
  graph endpoints and a dashboard at `/ui/` (RF-008; #21).
- Run history retention (RF-118; #41).
- Prometheus `/metrics`, liveness and readiness checks, JSON logs with
  `RUSTFLOW_LOG_FORMAT=json` (RF-131; #48).

### Deployment and documentation

- TLS ends at a reverse proxy or ingress (ADR-008; #48).
- Container image, Kubernetes manifests, systemd units and a side-by-side
  trial kit for running next to Airflow (RF-140; #50).
- Getting started guide, pipeline YAML reference, operations guide and
  example pipelines (RF-150; #51).
- Benchmark tooling against Airflow; no results published yet (#35).
- Release binaries for Linux (x86_64, aarch64) and macOS (aarch64), with
  third-party notices and a CycloneDX SBOM, built in CI (RF-160).


### Added

- Per-pool autoscaling signals (RF-202, ADR-036): `GET /metrics` gains
  `rustflow_ready_tasks{pool}`, `rustflow_pool_slots{pool}` and
  `rustflow_unserved_tasks{pool,bundle}` next to the existing series, so an
  operator or a platform HPA can size one pool; RustFlow starts and stops
  no workers itself and carries no cluster credentials, and scale-down is
  safe only through the drain path (the `--parallel`, pool and replica
  limits are in `docs/operations.md`).
- Project permissions for workflows and runs (RF-105 part 8, ADR-035): the
  v1 pipeline schema accepts an optional top-level `project` (1 to 64
  characters of `A-Za-z0-9_-`, absent means `default`, stored on the
  workflow version), and a named token may carry an optional `projects`
  allowlist (`POST /api/v1/tokens` with `{"projects": [...]}`, or `rustflow
  token create --project NAME` once per name). A token whose allowlist
  excludes a workflow's project gets `403 forbidden` (`this token's
  projects do not allow PROJECT`) on the workflow and run routes;
  `GET /api/v1/workflows` and `GET /api/v1/runs` list only allowed
  projects, and `POST /api/v1/datasets/events` is refused for a restricted
  token. Variables, workers, tokens, the audit trail and `/metrics` stay
  global. Schema migration 24 adds `workflow_version.project` and
  `api_token.projects`.
- Token scopes (RF-105 part 7, ADR-034): a named token may carry an optional
  `scopes` allowlist of API groups (`workflows`, `runs`, `variables`,
  `datasets`, `workers`, `tokens`, `metrics`) set at creation (`POST
  /api/v1/tokens` with `{"scopes": [...]}`, or `rustflow token create
  --scope NAME` once per name); a scoped token may call only those groups
  and never more than its role allows (`403 forbidden` naming the group
  otherwise), an unscoped token keeps full role access, and rotation, role
  change and rename keep the scopes. Schema migration 23 adds
  `api_token.scopes`.
- Per-task memory limit for process tasks (RF-113, ADR-033): a process task
  may set `resources.memory` (the same quantity rules as a container task);
  the worker enforces it per attempt in its own cgroup v2 on Linux
  (`memory.max`, swap at 0), an attempt whose limit cannot be set up fails
  before the process starts instead of running unlimited, and a task over
  the limit is killed by the kernel (failed, exit code 137) without
  touching the other tasks on the host.
- Pipeline hooks (RF-112 part 2, ADR-032): a pipeline's top-level
  `on_success`, `on_failure` and `on_finish` each name one hook `command`
  (with the optional `timeout_seconds`, `max_attempts`,
  `retry_delay_seconds`, `idempotent` and `env` settings) that runs after
  the run's outcome is final: `on_success` on a `succeeded` run,
  `on_failure` on a `failed` run, `on_finish` on either, none on a
  `canceled` run. Placeholders in a hook are `${params.NAME}` and
  `${run.FIELD}` only. A fired hook is recorded like a task under the
  reserved ID `@on_success`, `@on_failure` or `@on_finish` (excluded from
  the run outcome and `max_active_runs`), gets the run summary as a JSON
  file at `RUSTFLOW_RUN_SUMMARY`, and never fails or retries the run. No
  schema migration.
- In-place rename for named API tokens (RF-105 part 6, ADR-031):
  `PATCH /api/v1/tokens/<name>` with `{"name":"NEW"}` or
  `rustflow token rename NAME NEW_NAME` changes a token's name while its
  value, role, expiry and creation time stay, so the same value
  authenticates under the new name; the old name is freed for a new token,
  renaming to the name it already has writes nothing, a revoked token or a
  name already held is refused with `409 conflict`, and each rename
  records one `renamed` audit row under the new name. The `PATCH` body
  takes `role` or `name`, not both. Schema migration 22 widens the
  `token_audit` action check on SQLite and PostgreSQL.
- A dataset-triggered run records the events that started it (RF-121,
  ADR-030): `rustflow status RUN_ID` prints a `dataset event <id> <dataset>
  <time>` line for each, and `GET /api/v1/runs/{id}` (and the cancel
  response) and `rustflow export` carry `dataset_events`
  (`[{event_id, dataset, at}]`, oldest first, empty for a run no dataset
  started). The record is a snapshot, so pruning the events leaves it;
  history retention deletes it with the run. Schema migration 21 adds
  `run_dataset_event` on SQLite and PostgreSQL.
- In-place role change for named API tokens (RF-105 part 5, ADR-029):
  `PATCH /api/v1/tokens/<name>` with `{"role":"admin|operator|viewer"}` or
  `rustflow token role NAME --role ROLE` replaces a token's role under the
  same name, keeping its value, expiry and creation time; the existing
  value carries the new role from its next request. Setting the role it
  already has writes nothing, a revoked token is refused with `409
  conflict`, and each change records one `role_changed` audit row with
  the new role and the unchanged expiry. Schema migration 20 widens the
  `token_audit` action check on SQLite and PostgreSQL.
- Dashboard datasets view (RF-121, ADR-028): the dashboard has a Datasets
  page (`#/datasets`) listing every dataset with its event count, the time
  and source of its latest event, and every dataset-triggered pipeline with
  what it waits for, whether it is paused and the datasets updated since its
  last run. No API or schema change.
- Run-level wall-clock timeout (RF-003, ADR-027): a pipeline's top-level
  `run_timeout_seconds` (integer, at least 1) bounds a whole run from the
  moment it starts. On the first scheduler tick past the limit its waiting
  tasks are canceled and the run ends `failed`, with one `run_timeout` event;
  `rustflow status RUN_ID` shows `(timed out)` and `GET /api/v1/runs/{id}`
  (and the cancel response) carries `cancel_reason` (`"timeout"` or
  `"request"`). No schema change.
- Named API tokens with roles (`viewer`, `operator`, `admin`) and
  immediate revocation (RF-105 part 1): admin-only `/api/v1/tokens`
  endpoints and `rustflow token list|create|revoke`. Only a SHA-256 hash
  is stored and the value is shown once; the bootstrap API token keeps
  working as an admin (ADR-013).
- Optional expiry on named API tokens (RF-105 part 2, ADR-014):
  `expires_at` on `POST /api/v1/tokens` and `--expires-at` on `rustflow
  token create`, shown by `GET /api/v1/tokens` and `rustflow token list`
  as `expires_at` / `expires=`. An expired token gets `401 unauthorized`
  on its next request without a restart; schema migration 13 adds the
  nullable `api_token.expires_at` column on SQLite and PostgreSQL.
- Token-management audit trail (RF-105 part 3, ADR-015): every named
  token creation and first revocation is recorded with its actor (`api`
  or `cli`), role and expiry at the time, never its value or hash, and
  read oldest first through the admin-only `GET /api/v1/audit/tokens`
  endpoint or `rustflow token audit [NAME] [--limit N]`; schema
  migration 14 adds the `token_audit` table on SQLite and PostgreSQL.
- In-place token rotation (RF-105 part 4, ADR-026): the admin-only
  `POST /api/v1/tokens/<name>/rotate` endpoint or `rustflow token rotate
  NAME [--expires-at RFC3339]` replaces a named token's value and expiry
  under the same name and role, prints the new value once, and records a
  `rotated` audit row; the old value is `401` on its next request. A
  revoked token cannot be rotated; an expired one can. Schema migration 19
  widens `token_audit.action` to `created`, `revoked` and `rotated` on
  SQLite and PostgreSQL.
- Dataset events from outside RustFlow (RF-121, ADR-017):
  `POST /api/v1/datasets/events` (operator or admin) and `rustflow dataset
  update NAME` record an event with no producing pipeline, run or task, so
  an external loader can feed a `trigger: { datasets: [...] }` pipeline
  without a wrapper pipeline; schema migration 16 makes the producer
  columns of `dataset_event` nullable on SQLite and PostgreSQL.
- Mapping over a mapped task (RF-117, ADR-018): `map.over` may name a
  mapped task; the outer task expands over the list of its copies' outputs
  in index order, the same value `${output.TASK}` gives downstream tasks.
  No schema or storage change.
- Kubernetes Secret references for container tasks (RF-120, ADR-019): an
  `env` value may be `{k8s_secret: "secret-name#key"}`; the pod spec carries
  `valueFrom.secretKeyRef` so the kubelet injects the value and the worker
  never holds it. Refused, before the task starts, on process tasks and on
  the `docker` and `podman` backends. No schema or storage change.
- Versioned task bundles (RF-113, ADR-020): a pipeline's `bundle` label names
  the deployment its task programs come from; `rustflow worker --bundle LABEL`
  and `rustflow serve --bundle LABEL` start a runner that runs only pipelines
  with that label, pipelines without `bundle` run on any runner, and a runner
  without `--bundle` runs only unversioned pipelines. The label is part of the
  immutable pipeline version a run was created from. No schema or storage change.

- Worker registry bundle label (RF-113, ADR-021): the runner heartbeat writes
  the `--bundle` label a worker serves into the nullable `worker.bundle`
  column (schema migration 17 on SQLite and PostgreSQL); a refresh replaces
  it and an empty label is stored as `null`. `GET /api/v1/workers` returns
  `"bundle"` (a string or `null`) and `rustflow workers` prints `bundle L`
  between the pools and `slots=` when the worker has a label.

- Variable last-used time (RF-116 part 4, ADR-023): the runner records when
  a task last resolved a variable in the nullable `variable.last_used_at`
  column (schema migration 18 on SQLite and PostgreSQL), at most once per
  variable per minute and best effort, without adding a `variable_audit`
  row. `GET /api/v1/variables` and `GET /api/v1/variables/<name>` carry
  `"last_used_at"` (a time or `null`), and `rustflow variable list` prints
  `last used <time>` or `never used`.

- Unserved requirements (RF-113, ADR-024): `GET /api/v1/workers/unserved`
  (any valid token) lists the pool and bundle that ready tasks in open runs
  need and no live (non-stale) worker serves, with `ready_tasks` counted
  per pool and bundle; `rustflow workers` prints a `warning:` line per
  unserved requirement after the worker lines. No schema change.

- Log sink (RF-106, ADR-025): with `RUSTFLOW_LOG_SINK=udp://HOST:PORT`
  set, `serve` and `worker` also send every line they print as one syslog
  (RFC 5424) UDP datagram — warning severity for a line that reports a
  problem, informational otherwise, with the printed text as the message.
  A bad value is a usage error at startup; a sink that is down drops
  datagrams without affecting the command. No schema change and no new
  dependency.

[Unreleased]: https://github.com/wcr2000/rust-flow/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/wcr2000/rust-flow/releases/tag/v0.1.1
[0.1.0]: https://github.com/wcr2000/rust-flow/releases/tag/v0.1.0
