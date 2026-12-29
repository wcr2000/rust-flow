# RF-005 — Retries, failure propagation and lease recovery

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD and
architecture documents; Airflow code was not consulted.
Builds on: RF-003 (store, claims, fences), RF-004 (process outcomes).

## Pipeline fields (added to the RF-001 task schema)

| Key | Type | Default | Meaning |
|---|---|---|---|
| `max_attempts` | integer 1–100 | 1 | attempts including the first (RF-001) |
| `retry_delay_seconds` | integer 0–86400 | 10 | base delay before the first retry |
| `idempotent` | boolean | `false` | running the task twice is harmless |

## Deciding the result of an attempt

| How the attempt ended | Attempt state | Task becomes |
|---|---|---|
| exit code 0 | `succeeded` | `succeeded` |
| nonzero exit code | `failed` (exit code kept) | `retry_wait` if attempts remain, else `failed` |
| killed by a signal it did not get from RustFlow | `failed` | same as nonzero exit |
| could not be started | `failed` | same as nonzero exit |
| timed out | `timed_out` | same as nonzero exit |
| canceled | `canceled` | `canceled` |
| outcome unknown: lease expired, or exit status unreadable | `lost` | idempotent: `retry_wait` if attempts remain, else `failed`; otherwise `needs_review` |

"Attempts remain" means the attempt number is below the task's
`max_attempts`. Attempts are never added beyond that bound.

An unknown outcome means the process may have finished its external work
(written a file, called an API) without RustFlow seeing the result. RustFlow
does not promise exactly-once side effects. A task not marked `idempotent`
is therefore never retried automatically after an unknown outcome; it waits in
`needs_review` for an operator, who can move it to `ready` (run again, if
attempts remain), `succeeded` or `failed`.

## Backoff

For the retry after attempt `n` (n ≥ 1) with base delay `b`:

- delay = `b × 2^(n−1)`, capped at 19.2 hours (80 % of 24 hours);
- plus jitter of 0–25 % of that delay, derived deterministically from the run
  ID, task ID and `n` (FNV-1a hash), so the same inputs always give the same
  time and concurrent retries spread out, also at the cap;
- the total therefore never exceeds 24 hours. A base of 0 retries
  immediately.

The task's `eligible_at` is set to `now + delay`; it becomes `ready` at the
first scheduler tick at or after that time.

## Scheduler tick

`tick(store, now)` is idempotent and safe to repeat. It:

1. **Reconciles leases.** Every `running` attempt whose lease expired before
   `now` (server clock) is finished as `lost` and decided by the table above.
   Finishing it advances the task's fence (RF-003), so a result that arrives
   later from the old process is recorded as `stale_result` and changes
   nothing. The expiry is checked again inside the write transaction
   (`Store::expire_attempt`): if the runner recorded a result or renewed the
   lease in the meantime, nothing is written.
2. For every run that is not terminal (`queued`, `running`, `needs_review`):
   1. if cancellation was requested, moves `pending`, `ready`, `retry_wait`
      and `needs_review` tasks to `canceled` (running attempts are stopped by
      the runner, which records `canceled`);
   2. moves `retry_wait` tasks whose `eligible_at` has passed to `ready`;
   3. resolves `pending` tasks by their trigger rule (RF-112; the default
      `all_success`), repeated until nothing changes. For `all_success`: any
      dependency `failed` or `upstream_failed` → `upstream_failed`; once
      every dependency has ended, any `canceled` → `canceled`, any `skipped`
      → `skipped`, all `succeeded` → `ready`; otherwise it stays `pending` (a
      dependency in `needs_review` holds its dependents). Since RF-112 a
      canceled dependency cancels its dependents only once the other
      dependencies have ended, so the outcome does not depend on the order
      in which they finish;
   4. sets the run state from the task states (RF-003 aggregation). Since
      RF-115 a run leaves `queued` only by admission or to `canceled`.

A compare-and-set conflict (another writer changed the row first) skips that
row; the next tick sees the new state.

A run that cannot be processed (its snapshot cannot be read or parsed, or a
row of it cannot be read) is skipped, listed once in the report's
`skipped_runs` with the reason, and the tick goes on with the other runs. Only
a database error (for example the file is locked or unreadable) stops the
tick.

## Recording a result

`record_result(store, attempt_id, fence, end, now)` looks up the attempt, the
task's `max_attempts` and the task's policy in the run's snapshot, decides the
outcome by the table above and applies it with the fence. A result for an
attempt that is no longer current returns `Stale` and changes nothing. If the
snapshot cannot be read, the result is still recorded, with the stored
`max_attempts`, the default delay and `idempotent: false`.

## Tests

- `crates/rustflow-dag/tests/rf005_schema.rs`
- `crates/rustflow-scheduler/tests/rf005_retry.rs`

## Acceptance (from the PRD and issue #5)

- Bounded attempts with backoff.
- Nonzero exit triggers retry.
- Final failure propagates `upstream_failed` downstream.
- Crash reconciles leases with fencing.
- Unknown external effect is flagged (`needs_review`).

## Not in this ticket

The loop that claims ready tasks, runs them and sends heartbeats (RF-007
`rustflow run` / `serve`), manual rerun of terminal tasks, trigger rules other
than all-success (P1), and schedules (RF-006).

## Known limitations

- Reconciliation trusts the database clock passed in as `now`; a wrong
  server clock delays or hastens lease expiry.
- After a crash, an old process may still be running outside RustFlow's
  control until its lease expires; it is not killed by reconciliation (its
  later result is rejected by the fence).
