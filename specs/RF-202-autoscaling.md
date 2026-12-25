# RF-202 — Autoscaling signals, safe scale-down and cost controls

Status: implemented — `GET /metrics` exports the three per-pool series
(`rustflow_ready_tasks`, `rustflow_pool_slots`, `rustflow_unserved_tasks`)
from the same walk as `GET /api/v1/workers/unserved`; design record
`docs/adr/ADR-036-autoscaling-signals.md`
Upstream reference: none. Behavior comes from RustFlow's own requirements
(PRD RF-202 row, gate "backlog/worker metrics, safe scale down/drain, cost
controls"); no Airflow code, docs, issues or tests were consulted.
Builds on: RF-113 (pools, worker registry, draining, unserved
requirements), RF-131 (`/metrics`), RF-105 (token for `/metrics`), RF-101
(PostgreSQL store), RF-005 (lost attempts and `idempotent`), RF-120
(container tasks).
Design record: `docs/adr/ADR-036-autoscaling-signals.md`.

## Why

RustFlow never starts or stops a worker (ADR-036 decision 1): a worker is
a standing process that polls the store, and the platform (Kubernetes,
systemd, an operator) owns its lifecycle. What the platform needs from
RustFlow is the backlog and capacity of each worker pool as series it can
scale on, and a scale-down that does not lose work. This specification
defines those series, the drain rules a scaling policy has to respect, and
the documented limits that keep a pool from over-committing a host.

## Metrics

`GET /metrics` (same token rule as RF-131, same scrape) adds three gauges
from the same function that answers `GET /api/v1/workers/unserved`
(ADR-024), so the API and the series cannot disagree:

| Series | Labels | Value |
|---|---|---|
| `rustflow_ready_tasks` | `pool` | `ready` tasks in open runs by the pool their task spec names; a mapped copy (`task[0]`) counts under its base task's pool; a run whose stored snapshot does not load is skipped |
| `rustflow_pool_slots` | `pool` | sum of `slots` (`--parallel`) over registry rows that are not stale at the scrape time and serve the pool; a worker whose allow-list is empty (every pool) counts under `pool=""` |
| `rustflow_unserved_tasks` | `pool`, `bundle` | ready tasks no live worker serves, one sample per row of ADR-024; `bundle=""` when the run has no bundle label |

- A pool with no ready task and no worker has no `rustflow_ready_tasks`
  sample; a `pool=""` slots sample appears only while a worker without
  `--pool` is live (it can serve any pool).
- No existing series changes: `rustflow_ready_oldest_age_seconds` stays
  unlabelled; the new series are added beside it.
- The scrape reads the store once per series group, not once per pool.

## Scale-down

A scaling policy scales down only through the drain path:

- Kubernetes: `terminationGracePeriodSeconds` longer than the worker's
  `--drain-seconds`; the `HPA` `scaleDown` stabilization window at least
  that long; a `PodDisruptionBudget` per pool so an eviction does not stop
  a pool's last worker while it drains.
- systemd: `TimeoutStopSec` longer than `--drain-seconds`.
- A worker that is killed without a drain leaves its running attempts to
  lease expiry (RF-005): an `idempotent` task is retried, the rest end
  `needs_review`.

## Cost controls

`docs/operations.md` documents, next to the existing worker options:

- `--parallel` from the host's CPU cores for CPU-bound tasks; for tasks
  with `resources.memory` (ADR-033) keep `--parallel` times the largest
  task memory below host memory;
- heavy or container tasks on their own pool (RF-113, RF-120) so a light
  pool stays small;
- a maximum replica count per pool in the platform, not in RustFlow.

RustFlow enforces no quota and measures no money (ADR-036 decision 5).

## Failure cases

| Case | What happens |
|---|---|
| a pool has ready tasks and no live worker | `rustflow_ready_tasks{pool}` > 0, `rustflow_pool_slots{pool}` absent or 0, `rustflow_unserved_tasks{pool,bundle}` > 0 |
| a worker crashes or loses the store | its registry row reads `stale` after 15 seconds and no longer counts in `rustflow_pool_slots`; its tasks are reported unserved until another worker serves them |
| a worker scales down with a long enough grace period | it drains within `--drain-seconds`; running tasks finish and are recorded |
| the platform kills a worker before the drain ends | running attempts expire as `lost`; `idempotent` ones are retried, the rest `needs_review` |
| a run's stored snapshot does not load | that run is skipped by all three series, as it already is by the unserved endpoint |
| the store is unavailable during a scrape | the scrape fails as it does today (`rustflow_store_up` 0); no partial per-pool samples |

## Not in this change

- Starting, stopping or recommending a number of workers from inside
  RustFlow, or any Kubernetes or cloud API client.
- Per-pool age series, bundle-aware slots, money or quota enforcement,
  and copying `pool` onto `task_instance`.
- Changing the existing `/metrics` series or `GET /api/v1/workers/unserved`.

## Acceptance

- [x] `GET /metrics` exports `rustflow_ready_tasks{pool}`,
  `rustflow_pool_slots{pool}` and `rustflow_unserved_tasks{pool,bundle}`
  with the meanings above; a pool-less worker counts under `pool=""`; a
  stale worker is not counted; the existing series are unchanged —
  `crates/rustflow-api/tests/rf202_scaling_metrics.rs`.
- [x] The three series and `/api/v1/workers/unserved` agree on the same
  store state (same pool, bundle and counts) —
  `crates/rustflow-api/tests/rf202_scaling_metrics.rs`.
- [x] `docs/operations.md` states the scale-down rules (Kubernetes grace
  period, HPA scale-down window, PodDisruptionBudget; systemd
  `TimeoutStopSec`) and the `--parallel` and pool cost controls — reviewed
  in the PR that lands this.
- [x] `GET /metrics` stays behind the same token rule as today and a
  scrape with no ready tasks and no workers adds no per-pool sample.
