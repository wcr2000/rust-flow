# ADR-036 — Autoscaling signals, safe scale-down and cost controls

Status: accepted
Date: 2026-12-25
Tickets: RF-202 (PRD P2, gate "backlog/worker metrics, safe scale down/drain, cost controls")
Builds on: `docs/adr/ADR-016-worker-registry.md`,
`docs/adr/ADR-020-versioned-task-bundles.md`,
`docs/adr/ADR-021-worker-registry-bundle-label.md`,
`docs/adr/ADR-024-unserved-requirements.md`,
`docs/adr/ADR-033-per-task-memory-limit.md`

## Context

Workers are standing processes that poll the store: `rustflow worker` (or
`serve`) claims `ready` tasks, and any number of them can run against one
store (RF-113, RF-101). Nothing starts or stops them. An operator sets
`--parallel`, `--pool` and `--bundle` per process and scales by starting
more or fewer processes.

The store already holds what a scaling decision needs: which tasks are
`ready`, the pool their task spec names, and the worker registry with the
pools, bundle label, slots and last heartbeat of every runner. The API
exposes the registry (`GET /api/v1/workers`) and the ready tasks no live
worker serves (`GET /api/v1/workers/unserved`, ADR-024).

`GET /metrics` (RF-131) exports totals only: `rustflow_ready_oldest_age_seconds`
is one series over every pool and no series counts ready tasks or slots
per pool, so an operator cannot size one pool from `/metrics` today.

Draining already makes scale-down safe: on SIGTERM or SIGINT a runner
stops claiming, lets running tasks go on for up to `--drain-seconds`,
renews their leases and records their results (RF-113). A hard kill leaves
the attempt to expire as `lost`, retried only when the task is
`idempotent` (RF-005).

## Decisions

1. **RustFlow does not start or stop workers.** There is no in-process
   autoscaler, no Kubernetes API client, and no provider credentials in a
   runner or in the repository. Scaling stays with the platform that owns
   the processes: a Kubernetes `Deployment`/`HPA`, systemd units, or an
   operator script. A worker is stateless beyond its registry row and safe
   to duplicate; the store's claims and leases already fence duplicates
   (RF-003, RF-101).

2. **`GET /metrics` gains per-pool gauges** next to the existing series,
   computed on each scrape with the same snapshot walk
   `/api/v1/workers/unserved` already does:

   | Series | Labels | Meaning |
   |---|---|---|
   | `rustflow_ready_tasks` | `pool` | `ready` tasks in open runs by the pool their task spec names; a mapped copy counts under its base task's pool; a run whose snapshot does not load is skipped |
   | `rustflow_pool_slots` | `pool` | sum of `slots` (`--parallel`) over non-stale registry rows that serve the pool; a worker with no pool allow-list counts under `pool=""` (it serves every pool), so a pool's capacity is `pool_slots{pool}` plus `pool_slots{""}` |
   | `rustflow_unserved_tasks` | `pool`, `bundle` | ready tasks no live worker serves, the rows of ADR-024 (`bundle=""` when the run has no bundle label) |

   The existing `rustflow_ready_oldest_age_seconds` keeps its name and
   unlabelled form, and no existing series changes. A pool with ready
   tasks and no slots anywhere shows `pool_slots == 0` and
   `unserved_tasks > 0`. Bundle filtering is not part of the slots series;
   the unserved series names the bundle.

3. **The scaling knob is the pool, not the process.** Operators scale a
   pool by changing the number of workers started with `--pool NAME` (or
   the matching Deployment's `replicas`). Workers started without `--pool`
   serve every pool and appear under `pool=""`.

4. **Scale-down is only safe through the drain path.** Every autoscaling
   policy must let the drain finish: on Kubernetes the pod's
   `terminationGracePeriodSeconds` is longer than `--drain-seconds` and
   the `HPA` `scaleDown` stabilization window is at least as long; with
   systemd, `TimeoutStopSec` is longer than `--drain-seconds`. A platform
   that kills a worker outright loses its running attempts to lease
   expiry (RF-005): an `idempotent` task is retried, the rest end
   `needs_review`.

5. **Cost controls are documented limits, not enforced budgets.**
   `docs/operations.md` states: set `--parallel` from the host's CPU
   cores; for tasks with `resources.memory` (ADR-033) keep `--parallel`
   times the largest task memory below host memory, because the cgroup
   enforces each task but tasks share the host; keep heavy or container
   tasks on their own pool (RF-113) so a light pool stays small; cap each
   pool's maximum replicas in the platform.

6. **The unserved rows stay an API as well as a series.** Alerts can use
   `rustflow_unserved_tasks > 0`, and operations can still read the exact
   pools and bundles from `GET /api/v1/workers/unserved`. The series is
   derived from the same function, not from a second reader.

## Consequences

- One scrape of `/metrics` now walks the snapshots of open runs, the same
  work the unserved endpoint does; for a pilot-scale store that is
  acceptable and bounded by open runs times their ready tasks. If it ever
  matters, a later migration can copy the pool onto `task_instance`; this
  ADR does not do that.
- An operator can alert on a pool whose oldest ready task was waiting too
  long, or that has unserved tasks, without parsing API JSON.
- The platform owns process lifecycle, so RustFlow carries no cluster
  credentials and the store stays the single source of truth.
- Scale-down can still lose non-idempotent work when the platform kills a
  worker without waiting for the drain; the recipes state the grace period
  rule.
- Nothing here measures cost in money or enforces quotas; it gives the
  signals and the limits to set them by hand.
