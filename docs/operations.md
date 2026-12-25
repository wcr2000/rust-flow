# Operations guide

How to run RustFlow beyond a laptop: the processes, the store, security,
monitoring, upgrades and housekeeping. Deployment files for Kubernetes and a
single host are in [`deploy/`](../deploy/README.md).

## Processes

| Process | What it does |
|---|---|
| `rustflow serve --pipelines DIR` | Loads the pipeline files in `DIR` at start, runs cron schedules and dataset triggers, serves the API, `/metrics` and the dashboard, and runs tasks unless `--no-execute` is given. |
| `rustflow worker` | Claims ready tasks from the store and runs them. Serves no HTTP. |

`serve` reads the pipeline directory once, when it starts: restart it after
you add or change a file. Files that fail validation are reported and
skipped; the rest load.

Useful `serve` options:

- `--bind IP:PORT` (default `127.0.0.1:8080`); a non-loopback address also
  needs `--allow-remote`.
- `--parallel N`: task slots in this process (default: the number of CPUs,
  at most 16; at most 256).
- `--pool NAME` (repeatable): run only tasks of these worker pools.
  Without it, the process runs tasks of every pool, so when some pools need
  special workers (for example container tasks on a `heavy` pool), start
  the other runners with `--pool default`.
- `--drain-seconds N`: on SIGTERM or SIGINT, let running tasks finish for up
  to `N` seconds before stopping them (default 0 for `serve`, 60 for
  `worker`).
- `--log-retention-days N`, `--history-retention-days N`: see
  [Housekeeping](#housekeeping).
- `--token-file FILE`: where the API token comes from (see
  [Access](#access)).

Workers take `--parallel`, `--pool` and `--drain-seconds` too. A task
without `pool` is in `default`. Tasks with `runtime: container` also need
`--container-backend docker|podman|kubernetes` on the process that runs them
(for Kubernetes, `--kube-namespace NS` picks the namespace; it defaults to
`default`). A runner without a container backend fails a container task it
claims, so keep container tasks in their own pool. With `--no-execute`,
`serve` refuses the options that only matter for running tasks (`--pool`,
`--bundle`, `--parallel`, `--drain-seconds` and the container options).

A pipeline may name a `bundle` (ADR-020): it then runs only on a runner
started with `--bundle` of the same label, and every task of each of its
runs goes to a runner of that bundle. Pipelines without `bundle` run on any
runner, with or without `--bundle`; a runner without `--bundle` runs only
pipelines without one. `rustflow run` ignores `bundle`.

A process task may name `resources.memory` (RF-113, ADR-033): the worker
runs the attempt in its own cgroup v2 with `memory.max` set to that value
and `memory.swap.max` `0`. The worker host has to delegate a cgroup v2
subtree to the worker with the `memory` controller enabled for children
(for systemd, `Delegate=yes`); without it the attempt fails before the task
starts with a message naming the task and `resources.memory` — the task is
never run unlimited. A task over its limit is killed by the kernel
(signal 9) and retries per its retry policy; other tasks are unaffected.

## The store

All state (runs, tasks, attempts, logs, schedules, leases) lives in one
store.

- **SQLite** (default): `rustflow.db` in the state directory
  (`--state-dir`, else `$RUSTFLOW_HOME`, else `./.rustflow`). Every process
  must be on the same host and use the same directory.
- **PostgreSQL**: set `RUSTFLOW_DATABASE_URL=postgres://USER:PASSWORD@HOST:PORT/DB`
  for every process. Then `serve` and workers can run on many hosts. The URL
  is read from the environment only, never from a flag, so it does not show
  in process lists. The client does not use TLS: reach the database over a
  private network or through a local TLS proxy. Authentication is
  SCRAM-SHA-256 or MD5; plain-text passwords over TCP are refused.
  Specification: `specs/RF-101-postgres-store.md`.

The state directory is still used with PostgreSQL for the generated API
token, unless the token comes from the environment or `--token-file`.

### Backups

- SQLite: use SQLite's online backup (`sqlite3 rustflow.db ".backup FILE"`)
  or, with every RustFlow process stopped, copy `rustflow.db` together with
  any `rustflow.db-wal` and `rustflow.db-shm` beside it. A plain copy while
  RustFlow runs is not safe (ADR-002).
- PostgreSQL: your usual `pg_dump` or physical backups.

## High availability

Run two or more `serve` processes on the same store (PostgreSQL for
several hosts, or one SQLite state directory on one host). One holds a lease
and schedules; the others answer the API and stand by. Standby processes
still run tasks unless started with `--no-execute`. The lease lasts 15
seconds and is renewed every 5. A leader that stops normally hands over in
about 2 seconds; one that crashes or hangs is replaced within about 17.
Even if two processes briefly both act as leader, the store does not let
them create the same run twice. Workers can run anywhere and in any number.
When a worker disappears, its running attempts end as `lost` once their
lease expires: a task marked `idempotent: true` is retried if it has
attempts left, any other task waits in `needs_review` for a person (RF-005).
A `serve` that loses its database connection stops scheduling at once and
leads again only by winning the lease after the database returns.

### The database

RustFlow assumes the database never loses a committed transaction
(recovery point objective, RPO 0). It does not replicate, promote, proxy or
back up the database: PostgreSQL high availability (a managed service, or a
synchronous standby with promotion) is chosen and operated on your side.
Asynchronous replication is a backup target, not an HA target — a failover
that loses committed transactions can re-grant a claim while its worker
still runs the task, or forget a run key, and RustFlow cannot detect that.
Use a database whose failover may lose commits only for workloads whose
tasks are `idempotent` and whose runs may repeat.

While the database is unreachable, `serve` and `worker` keep running and
retry; the API answers `503 unavailable` and `GET /api/v1/health/ready`
answers 503. When it returns, the loops resume and the lease decides which
`serve` schedules.

Details: `specs/RF-130-scheduler-failover.md` (the lease),
`specs/RF-107-ha-failover.md` and
`docs/adr/ADR-037-ha-and-database-failover.md` (database failures and
RPO 0).

## Access

- Every API endpoint and `/metrics` need `Authorization: Bearer TOKEN`; the
  dashboard asks for the same token. The health checks do not.
- The token comes from `--token-file FILE`, else `RUSTFLOW_API_TOKEN`, else
  `STATE_DIR/api-token`, which `serve` creates (mode 0600) on first start.
  It must be at least 32 characters.
- Named API tokens carry one coarse role (RF-105 part 1, ADR-013):
  `viewer` reads API resources and `/metrics`; `operator` also creates and
  changes runs, schedules, variables and datasets; `admin` also manages
  tokens. The bootstrap token above always acts as `admin`, is not stored
  in the `api_token` table and cannot be listed or revoked. There are no
  user accounts or per-project permissions yet; put the API behind your
  SSO proxy if you need more.
- Manage named tokens with `rustflow token` or the admin endpoints
  `GET /api/v1/tokens`, `POST /api/v1/tokens`,
  `POST /api/v1/tokens/<name>/rotate`, `PATCH /api/v1/tokens/<name>` and
  `DELETE /api/v1/tokens/<name>`. Only the SHA-256 hash of a token value
  is stored: the value is shown once when it is created and cannot be read
  back. Revocation takes effect on the next request without a restart, and
  a revoked token's name and value cannot be reused. A valid token whose
  role is too low gets `403 forbidden`; a missing, malformed, revoked or
  expired token gets `401 unauthorized`.
- A token can be created with an optional expiry (RF-105 part 2,
  ADR-014): `--expires-at RFC3339` on `rustflow token create`, or
  `expires_at` in the `POST /api/v1/tokens` body. The instant must be in
  the future and carries an explicit `Z` or `±HH:MM` offset; the token
  authenticates while `now < expires_at` and is `401 unauthorized` from
  the expiry instant on, with no restart. There is no default expiry and
  no way to edit one: rotate the token to replace its value and expiry
  together (ADR-026).
  `GET /api/v1/tokens` and `rustflow token list` show `expires_at` /
  `expires=`, including after it has passed, and an expired token can
  still be revoked.
- A named token can be rotated in place (RF-105 part 4, ADR-026):
  `rustflow token rotate NAME [--expires-at RFC3339]` or the admin-only
  `POST /api/v1/tokens/<name>/rotate` (optional `{"expires_at":"RFC3339"}`
  body). Rotation replaces the value and the expiry under the same name
  and role, keeps `created_at`, and prints the new value once; the old
  value is `401 unauthorized` on its next request, with no grace period.
  An omitted or null expiry leaves the rotated token without one, a given
  expiry must be in the future, an expired token can be rotated and a
  revoked one is refused with `409 conflict`.
- A named token's role can be changed in place (RF-105 part 5, ADR-029):
  `rustflow token role NAME --role ROLE` or the admin-only
  `PATCH /api/v1/tokens/<name>` with `{"role":"admin|operator|viewer"}`.
  The name, value, expiry and creation time stay and the existing value
  carries the new role from its next request; setting the role it already
  has is a no-op, a revoked token is refused with `409 conflict`, and an
  expired token can still change role.
- A named token can be renamed in place (RF-105 part 6, ADR-031):
  `rustflow token rename NAME NEW_NAME` or the admin-only `PATCH
  /api/v1/tokens/<name>` with `{"name":"NEW"}`. The value, role, expiry and
  creation time stay and the same value authenticates under the new name;
  the old name is freed for a new token, renaming to the name it already
  has is a no-op, and a revoked token or a name already held is refused
  with `409 conflict`. Before 22 the audit check does not allow `renamed`.
- Token creations, rotations, role changes, renames and first revocations
  are recorded in an
  append-only audit trail (RF-105 part 3, ADR-015): `GET
  /api/v1/audit/tokens` (admin only, optional `name` and `limit`) or
  `rustflow token audit [NAME] [--limit N]`. Each event carries the name,
  `created`, `rotated`, `role_changed`, `renamed` or `revoked`, the time,
  the role, the expiry at
  that time and the actor (`api` or `cli`); never the value or its hash.
  Revoking a token twice records one event, and tokens that existed
  before migration 14 get events from their next change on.
- The CLI commands (`status`, `cancel`, `logs`, `export`, `prune-logs`,
  `prune-history`, `backfill`, `variable`, `dataset`, `token`, `workers`, `db`) read and write the store
  directly and need no token. Whoever can read the state directory, or holds the PostgreSQL
  credentials, has full access: protect those like the token (ADR-006).
- TLS ends at a reverse proxy or ingress in front of RustFlow (ADR-008).
  `serve` listens on loopback by default; `--allow-remote` is for when the
  proxy is on another host or pod.
- Secrets that tasks need come from the environment of the process that
  runs them, with `env: { NAME: { from_env: VAR } }` in the pipeline, or
  from a secret provider with `env: { NAME: { secret: "provider:name" } }`
  (RF-116): `env` reads another variable of the worker process, `file`
  reads a file under `RUSTFLOW_SECRETS_DIR`, and `command` runs
  `RUSTFLOW_SECRET_COMMAND` (the secret name as its only argument, 30 s
  limit, 64 KiB output cap). Those two variables belong in the service
  configuration of `serve`, `worker` and `run` and are validated at start;
  resolved secret values of at least 4 bytes are added to the attempt's
  redaction set before the task starts. Task output is redacted best-effort
  before it is stored (RF-008). For container tasks on Kubernetes, these
  values are written into the pod spec, so anyone who can read pods in that
  namespace can read them (RF-120).
- Non-secret configuration values are stored as variables and read at task
  start with `env: { NAME: { variable: my_value } }` (RF-116). Manage them
  with `rustflow variable` or the `/api/v1/variables` endpoints; values are
  not secret and are not redacted, and every set or delete is recorded in
  the store's `variable_audit` table with its actor (`api`, `cli`). A missing
  variable fails the attempt before it starts and retries per RF-005. Each
  variable also records when a task last resolved it (RF-116 part 4,
  ADR-023): `GET /api/v1/variables` returns `last_used_at` (a time or
  `null`) and `rustflow variable list` prints `last used <time>` or
  `never used`. Recording a use is best effort (at most one write per
  variable per minute), never fails the attempt and adds no audit row.

```sh
rustflow variable set api_endpoint https://api.example.com
rustflow variable list
rustflow variable delete api_endpoint
```

- A run can have a wall-time limit (RF-003, ADR-027): `run_timeout_seconds`
  on the pipeline makes a run that is still `running` that long after it
  started cancel its waiting tasks and end `failed`. `rustflow status
  RUN_ID` shows `(timed out)` and `GET /api/v1/runs/{id}` reports
  `"cancel_reason": "timeout"`; a run in `needs_review` is not timed out.
- Datasets can also be updated from outside RustFlow (RF-121, ADR-017): a
  system that is not a RustFlow task posts
  `POST /api/v1/datasets/events` with `{"dataset": "warehouse/orders"}`
  (operator or admin token) or runs `rustflow dataset update
  warehouse/orders`. The event has no producing pipeline, run or task, and
  `serve` starts any dataset-triggered pipeline that is waiting for it on
  its next pass; nothing else has to exist for the dataset name.
- The dashboard's **Datasets** page (`#/datasets`, RF-121, ADR-028) lists
  every dataset with its event count, the time and source of its latest
  event, and every dataset-triggered pipeline with what it waits for,
  whether it is paused and the datasets updated since its last run.
- A dataset-triggered run records the events that started it (RF-121,
  ADR-030): `rustflow status RUN_ID` prints a `dataset event <id> <dataset>
  <time>` line for each, and `GET /api/v1/runs/{id}` and `rustflow export`
  carry `dataset_events` (`[{event_id, dataset, at}]`, oldest first).
  Pruning the events leaves that record; history retention deletes it with
  the run.
- Pipeline hooks (RF-112, ADR-032) are listed apart from the task rows:
  `rustflow status RUN_ID` prints one `hook @on_success <state> attempts
  n/m` line per hook row after the task lines, `GET
  /api/v1/runs/{id}/tasks` and `rustflow export`'s `run.json` put hook
  rows in `hooks` (export writes their logs under `logs/<hook ID>/`), and
  `prune-history` reports them as `hook instances`.

```sh
rustflow dataset update warehouse/orders
```

```sh
rustflow token create ci-deploy --role operator   # prints the value once
rustflow token create ci-nightly --role operator --expires-at 2027-01-01T00:00:00Z
rustflow token list
rustflow token rotate ci-deploy --expires-at 2027-06-01T00:00:00Z  # new value, printed once
rustflow token role ci-nightly --role admin
rustflow token rename ci-nightly ci-ops              # same value, new name
rustflow token audit ci-deploy --limit 10
rustflow token revoke ci-deploy
```

## Monitoring

- `GET /api/v1/workers`: the standing workers that registered themselves, with
  their pools, bundle label (ADR-021), slots, start and last heartbeat, and
  `stale` when nothing was heard for more than 15 seconds (RF-113, ADR-016);
  `rustflow workers` prints the same rows from the state directory. A worker that crashes keeps its row
  and turns stale; there is no pruning yet.
- `GET /api/v1/workers/unserved`: the pool and bundle that ready tasks in
  open runs need and no live (non-stale) worker serves, with `ready_tasks`
  per pool and bundle (RF-113, ADR-024). `rustflow workers` prints one
  `warning:` line per unserved requirement after the worker lines.
- `GET /api/v1/health/live`: the process answers.
- `GET /api/v1/health/ready`: the store answers and its schema is the one
  this build expects. Use it as the readiness check.
- `GET /metrics`: Prometheus text format, from `serve`. It covers runs, task
  instances and attempts by state, the age of the oldest ready task, the
  per-pool scaling signals ([Scaling workers](#scaling-workers)), the
  scheduler leader and lease, schedules, dataset triggers, and the `serve`
  process's memory and CPU (on Linux; these two come from `/proc`). Every series: `specs/RF-131-metrics-and-logs.md`.
  Workers have no HTTP port; take their CPU and memory from your host or
  container metrics.

Signs worth an alert:

- `rustflow_store_up` is 0.
- No `rustflow_scheduler_leader` series is 1 for more than a minute.
- `rustflow_ready_oldest_age_seconds` keeps growing: tasks are ready but no
  worker takes them (no worker for that pool, or all slots busy).
- `rustflow_unserved_tasks` is above 0 for a pool: ready tasks wait on a
  pool and bundle no live worker serves.
- `rustflow_runs{state="failed"}` rises.

## Scaling workers

RustFlow does not start or stop workers (ADR-036): the platform that owns
the processes — a Kubernetes `Deployment` scaled by an `HPA`, systemd units
or an operator script — decides how many run, and RustFlow exports the
signals it scales on. Workers are safe to duplicate: claims and leases
already fence them.

`GET /metrics` exports, per pool (RF-202):

- `rustflow_ready_tasks{pool}`: ready tasks in open runs, by the pool
  their task spec names. A pool with no ready task has no sample.
- `rustflow_pool_slots{pool}`: task slots (`--parallel`) of live, non-stale
  workers that serve the pool. A worker started without `--pool` serves
  every pool and counts under `pool=""`, so a pool's capacity is
  `rustflow_pool_slots{pool}` plus `rustflow_pool_slots{""}`.
- `rustflow_unserved_tasks{pool,bundle}`: ready tasks no live worker
  serves, the same rows as `GET /api/v1/workers/unserved` (`bundle=""`
  when the pipeline names no bundle). Alert on it being above 0.

A worker is stale after 15 seconds without a heartbeat; it counts no slots
and serves nothing.

Scale down only through the drain path (ADR-036). On SIGTERM or SIGINT a
worker stops claiming, lets running tasks finish for up to `--drain-seconds`
and records their results (RF-113). Make the platform wait at least that
long before it kills the process:

- Kubernetes: `terminationGracePeriodSeconds` longer than the worker's
  `--drain-seconds`; the `HPA` `scaleDown` stabilization window at least
  that long; and a `PodDisruptionBudget` per pool so an eviction does not
  stop a pool's last worker while it drains.
- systemd: `TimeoutStopSec` longer than `--drain-seconds`.

A worker killed before its drain ends leaves its running attempts to lease
expiry (RF-005): an `idempotent` task is retried, the rest end
`needs_review`.

Cost controls are limits you set, not quotas RustFlow enforces (ADR-036):

- Set `--parallel` from the host's CPU cores for CPU-bound tasks.
- For tasks with `resources.memory` (ADR-033), keep `--parallel` times the
  largest task memory below host memory: each task's cgroup limits that
  task, and the tasks share the host.
- Keep heavy or container tasks on their own pool (RF-113, RF-120) so a
  light pool stays small.
- Cap each pool's maximum replicas in the platform, not in RustFlow.

## Logs

`serve` and `worker` write one line per event to standard output and
standard error. With `RUSTFLOW_LOG_FORMAT=json` each line is a JSON object
with the keys `ts`, `level`, `pid` and `msg`, for a log collector. What tasks print is
not in these logs; it is stored per attempt and read with
`rustflow logs RUN_ID`, the API or the dashboard.

To ship those lines to a collector, set `RUSTFLOW_LOG_SINK=udp://HOST:PORT`:
every line `serve` or `worker` prints is also sent as one syslog (RFC 5424)
UDP datagram, severity `warning` for a line that reports a problem and
`informational` otherwise, with the printed text as the message. A bad value
stops the command at startup with a usage error; sending is best effort —
a sink that is down drops datagrams and never slows the command. Task output
is not sent. Details: `specs/RF-106-log-sink.md` and
`docs/adr/ADR-025-log-sink.md`.

## Upgrades

`serve`, `worker` and `run` upgrade the store's schema when they open it.
To see where a store stands, or to upgrade it as a separate step before rolling out a new
version:

```sh
rustflow db status
rustflow db upgrade
```

Take a backup first. An older binary refuses a store whose schema is newer
than it knows, so rolling back past a schema change means restoring the
backup. Details: `specs/RF-132-schema-upgrades.md`.

## Housekeeping

- `serve --log-retention-days N` removes the stored output of attempts whose
  run finished more than `N` days ago, at start and then hourly.
  `rustflow prune-logs --older-than-days N` does it once.
- `serve --history-retention-days N` deletes finished runs older than `N`
  days (the newest run of each pipeline is kept), at start and then hourly.
  `rustflow prune-history --older-than-days N [--dry-run]` does it once. A
  run key (idempotency key) is reserved only while its run exists, so keep
  this longer than any client may retry a request.
- `rustflow export RUN_ID --out DIR` writes a run's record and output to
  files, for keeping outside the store.

Without the retention options, everything is kept.

## Backfill

`rustflow backfill WORKFLOW --from TIMESTAMP --to TIMESTAMP [--max-runs N]
[--dry-run]` creates the scheduled runs of a past, closed range of fire
times (`from` and `to` are fire times; a date means midnight in the
schedule's time zone, or an RFC 3339 timestamp is taken as written). At most
`--max-runs` runs (1 to 100, default 100) are created per request, oldest
first, and a repeat request continues where the limit stopped; `--dry-run`
prints the plan without writing anything. Intervals before `start_date` are
skipped, intervals that already have a run are reported as existing, and the
schedule's cursor moves forward to the newest handled fire time (never
back). `POST /api/v1/workflows/{name}/backfill` with
`{"from": "...", "to": "...", "max_runs": N, "dry_run": false}` does the
same over HTTP. Backfilled runs are ordinary scheduled runs under the usual
concurrency limits, and a paused schedule can still be backfilled. Details:
`specs/RF-102-backfill-and-intervals.md` and
`docs/adr/ADR-010-explicit-backfill.md`.

## Day-to-day commands

```sh
rustflow status --workflow daily_etl --limit 20
rustflow status RUN_ID
rustflow logs RUN_ID --task load --attempt 2
rustflow cancel RUN_ID
rustflow workers
```

Exit codes: 0 success, 1 the operation did not succeed (for example a
failed run), 2 usage or configuration error. A second SIGINT or SIGTERM
during shutdown exits at once with 128 plus the signal number.
