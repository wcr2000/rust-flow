# RF-003 — Run persistence and state transitions

Status: specified, implementation in progress
Upstream reference: none. Behavior comes from the RustFlow PRD and
architecture documents; Airflow code was not consulted.
Design: [ADR-002](../docs/adr/ADR-002-sqlite-state-and-claims.md).

## State model (`rustflow-core`)

Task states: `pending`, `ready`, `running`, `retry_wait`, `succeeded`,
`failed`, `upstream_failed`, `canceled`, `needs_review`.

| From | Allowed next states |
|---|---|
| pending | ready, upstream_failed, canceled |
| ready | running, canceled |
| running | succeeded, failed, retry_wait, canceled, needs_review |
| retry_wait | ready, canceled |
| needs_review | ready, succeeded, failed, canceled (operator decision) |
| succeeded, failed, upstream_failed, canceled | none (terminal) |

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

Run aggregation (`aggregate_run`) from task states, in this order:
1. any `ready`, `running` or `retry_wait` → `running`;
2. any `needs_review` → `needs_review`;
3. any `pending` → `running` (the scheduler still has to promote it);
4. any `failed` or `upstream_failed` → `failed`;
5. any `canceled` → `canceled`;
6. otherwise (all succeeded, or no tasks) → `succeeded`.

## Storage (`rustflow-storage`)

- **Migrations:** versioned, ordered, each applied in one transaction with
  its `schema_migrations` row. Re-opening an up-to-date database applies
  nothing. A database with a newer version than the binary supports is
  refused with `SchemaTooNew` and left unchanged.
- **Snapshot:** a run stores the exact pipeline text it was created from
  (`workflow_version.snapshot`). Identical text for the same workflow reuses
  one version row; changing the pipeline later never changes an existing run.
- **Run key:** unique. `create_run` with a key that exists returns
  `Existing(run_id)` when the snapshot matches and `Conflict` when it differs.
  A new run starts `queued` with every task `pending`.
- **Transitions:** `transition_task` and `transition_run` are compare-and-set:
  they fail with `Conflict` if the current state is not the expected one and
  with `InvalidTransition` if the table above forbids the change. Every
  accepted change appends an `event` row.
- **Claim:** `claim` succeeds only for a `ready` task with attempts left. It
  increments `attempts` and `fence`, inserts a `running` attempt with a lease
  expiry and moves the task to `running`, atomically. Any other state is a
  `Conflict`; two concurrent claims on the same task, from different
  connections, produce exactly one attempt.
- **Finish:** `finish_attempt` takes the attempt ID and fence. It is accepted
  only if the attempt is `running` and the fence matches the task's fence;
  otherwise it returns `Stale`, records a `stale_result` event and changes no
  state. A `lost` finish also increments the task fence, so a late result from
  the lost process is rejected.
- **Restart:** closing and re-opening the database file keeps runs, snapshots,
  task states, attempt IDs, fences and events. Attempt IDs are never reused.
- **Cancel request:** `request_cancel` sets a durable flag on a non-terminal
  run; acting on it is RF-004/RF-005 work.

## Acceptance (from the PRD and issue #3)

- SQLite migrations, versioned and transactional.
- Unique run key per workflow, schedule identity and logical interval.
- Restart retains config snapshot, task state and attempt IDs.
- Conflicting claims are rejected.

## Not in this ticket

Deciding retries, backoff and lease reconciliation (RF-005), schedules
(RF-006), log storage (RF-008), PostgreSQL (RF-101).
