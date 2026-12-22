# RF-003 — Run persistence and state transitions

Status: implemented (run-level timeout added by ADR-027)
Upstream reference: none. Behavior comes from the RustFlow PRD and
architecture documents; Airflow code was not consulted.
Design: [ADR-002](../docs/adr/ADR-002-sqlite-state-and-claims.md),
[ADR-027](../docs/adr/ADR-027-run-timeout.md).

## State model (`rustflow-core`)

Task states: `pending`, `ready`, `running`, `retry_wait`, `succeeded`,
`failed`, `upstream_failed`, `canceled`, `needs_review`, and since
RF-112/RF-117 `skipped` and `mapped`.

| From | Allowed next states |
|---|---|
| pending | ready, upstream_failed, canceled, skipped (RF-112), mapped (RF-117) |
| mapped | succeeded, failed, upstream_failed, canceled, skipped (RF-117) |
| ready | running, canceled |
| running | succeeded, failed, retry_wait, canceled, needs_review |
| retry_wait | ready, canceled |
| needs_review | ready, succeeded, failed, canceled (operator decision) |
| succeeded, failed, upstream_failed, canceled, skipped | none (terminal) |

Run states: `queued`, `running`, `succeeded`, `failed`, `canceled`,
`needs_review`.

| From | Allowed next states |
|---|---|
| queued | running, canceled |
| running | succeeded, failed, canceled, needs_review |
| needs_review | running, succeeded, failed, canceled |
| succeeded, failed, canceled | none (terminal) |

Attempt states: `running`, `succeeded`, `failed`, `timed_out`, `canceled`,
`lost`. Only `running` is non-final.

When an attempt ends, its task leaves `running` for a state that fits how the
attempt ended:

| Attempt ended | Task may become |
|---|---|
| succeeded | succeeded |
| failed, timed_out | failed, retry_wait |
| canceled | canceled |
| lost | retry_wait, needs_review, failed |

Run aggregation (`aggregate_run`) from task states, in this order:
1. any `ready`, `running` or `retry_wait` → `running`;
2. any `needs_review` → `needs_review`;
3. any `pending` or `mapped` → `running` (the scheduler still has to
   promote it, or its mapped copies decide; a copy in `needs_review` makes
   the run `needs_review`);
4. any `failed` or `upstream_failed` → `failed`;
5. any `canceled` → `canceled`;
6. otherwise (all succeeded or skipped, or no tasks) → `succeeded`.

The scheduler passes a failed task marked `allow_failure` (RF-112) to the
aggregation as succeeded.

## Storage (`rustflow-storage`)

- **Migrations:** versioned, ordered, each applied in one transaction with
  its `schema_migrations` row. Re-opening an up-to-date database applies
  nothing. A database with a newer version than the binary supports is
  refused with `SchemaTooNew` and left unchanged.
- **Snapshot:** a run stores the exact pipeline text it was created from
  (`workflow_version.snapshot`). Identical text for the same workflow reuses
  one version row; changing the pipeline later never changes an existing run.
- **Run key:** unique per workflow. The caller builds it from the schedule
  identity and logical interval, or from a manual idempotency token.
  `create_run` with a key the workflow already used returns `Existing(run_id)`
  when snapshot, trigger and logical interval all match, and `Conflict` when
  any differs. A new run starts `queued` with every task `pending`.
- **Transitions:** `transition_task` and `transition_run` are compare-and-set:
  they fail with `Conflict` if the current state is not the expected one and
  with `InvalidTransition` if the table above forbids the change. A task
  enters `running` only through `claim` and leaves it only through
  `finish_attempt`; `transition_task` refuses either. Every accepted change
  appends an `event` row.
- **Claim:** `claim` succeeds only for a `ready` task with attempts left. It
  increments `attempts` and `fence`, inserts a `running` attempt with a lease
  expiry and moves the task to `running`, atomically. Two concurrent claims
  on the same task, from different
  connections, produce exactly one attempt. A `ready` task with no attempts
  left fails with `AttemptsExhausted`; any other state is a `Conflict`.
- **Finish:** `finish_attempt` takes the attempt ID and fence. It is accepted
  only if the attempt is `running` and the fence matches the task's fence;
  otherwise it returns `Stale`, records a `stale_result` event and changes no
  state. The task outcome must fit the attempt outcome (table above). A `lost`
  finish also increments the task fence, as a second guard next to the
  attempt no longer being `running`.
- **Heartbeat:** extends the lease only while the attempt is `running`, its
  fence matches and the task is `running`.
- **Restart:** closing and re-opening the database file keeps runs, snapshots,
  task states, attempt IDs, fences and events. Attempt IDs are never reused.
- **Cancel request:** `request_cancel` sets a durable flag on a non-terminal
  run; acting on it is RF-004/RF-005 work.

## Run timeout (ADR-027)

A pipeline may set a top-level `run_timeout_seconds` (integer, at least 1;
absent means no limit). It bounds the wall time of a whole run, counted
from `run.started_at` — the moment the run is admitted out of `queued`, so
a run waiting behind `max_active_runs` does not use its budget. Only a
`running` run is checked: a run in `needs_review` waits for an operator and a
terminal run is never touched.

- **Firing:** on the first tick where `now - started_at >=
  run_timeout_seconds * 1000`, the scheduler calls
  `Store::request_timeout(run_id, now, detail)`. It sets the run's
  `cancel_requested` flag and appends one `run_timeout` event with detail
  `run timeout <N>s exceeded`, atomically. It returns `false` and changes
  nothing unless the run is `running` and has no cancel request yet;
  `NotFound` for an unknown run. No `cancel_requested` event is written, so
  the two reasons stay distinct. `Store::timed_out(run_id)` reports whether
  that event exists. The flag is durable, so the timeout fires once and
  survives a restart.
- **Effect:** from then on the run is handled like an operator cancel
  request: `pending`, `ready`, `retry_wait`, `needs_review` and `mapped`
  tasks become `canceled`, a running task is left for its runner to stop,
  and no new work is admitted.
- **Final state:** a run whose timeout fired ends `failed`, not `canceled`,
  even if the task that was running finishes successfully after the limit.
  A run an operator canceled before its limit stays `canceled`.
- **API / CLI:** `GET /api/v1/runs/{id}` and the cancel response carry
  `cancel_reason` (`"timeout"`, `"request"` or null); `rustflow status
  RUN_ID` prints `(timed out)` instead of `(cancel requested)`.
- **Acceptance:** schema accept/reject (`crates/rustflow-dag/tests/
  rf003_run_timeout.rs`), store (`crates/rustflow-storage/tests/
  rf003_store.rs`), scheduler (`crates/rustflow-scheduler/tests/
  rf003_run_timeout.rs`), API (`crates/rustflow-api/tests/rf007_api.rs`),
  CLI (`crates/rustflow-cli/tests/rf007_cli.rs`).
- **Not in this ticket:** stopping a process from the scheduler, a grace
  period, pausing the clock in `needs_review`, a per-run override at trigger
  time, a `defaults` entry.

## Acceptance (from the PRD and issue #3)

- SQLite migrations, versioned and transactional.
- Unique run key per workflow, schedule identity and logical interval.
- Restart retains config snapshot, task state and attempt IDs.
- Conflicting claims are rejected.
- A run past its `run_timeout_seconds` cancels its waiting tasks and ends
  `failed` (ADR-027).

## Known limitations

The store checks task and attempt states but not the run's: claims and
finishes still work on tasks of a terminal or cancel-requested run, and a
second `request_cancel` adds a second event. The scheduler (RF-005) decides
what to do with those; the API (RF-007) refuses them.

## Not in this ticket

Deciding retries, backoff and lease reconciliation (RF-005), schedules
(RF-006), log storage (RF-008), PostgreSQL (RF-101).
