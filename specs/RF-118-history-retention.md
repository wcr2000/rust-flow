# RF-118 — Run history retention

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #30); no Airflow code was consulted.
Builds on: RF-003 (store), RF-008 (log retention), RF-111 (outputs).

## Why

RF-008 removes old captured output but keeps the rows that describe each run.
Runs, task instances, attempts, events and outputs then grow without bound,
and a metadata database with months of history makes queries and backups
slower. RF-118 deletes whole old runs.

## What is deleted

A run is deleted, together with everything that belongs to it, when all of
these hold:

1. its state is `succeeded`, `failed` or `canceled` (finished);
2. it has an end time strictly before the cutoff (`now - N days`); a run
   that ended exactly at the cutoff is kept;
3. it is neither the newest run of its pipeline nor the newest finished
   run of its pipeline (newest by creation time, ties broken by insertion
   order). These are always kept so `status` and the dashboard can still
   show how each pipeline last went, whatever their age, even while a newer
   run is queued, running or waiting for review.

Runs that are `queued`, `running` or `needs_review` are never deleted:
a run that needs review still waits on a person.

Deleting a run removes, in this order, its stored output chunks, task
outputs, attempts, events, task instances and the run row. Pipeline
versions (`workflow_version`) and schedules are kept: schedules point at
versions, and versions are small.

Schedules advance by their own cursor (RF-006), so deleting old runs never
makes a schedule run an old fire time again.

A run key (RF-003, `run --key`, the API's `Idempotency-Key`) stays reserved
only while its run exists. Once a run is deleted, a request with the same
key creates a new run. Keep `--history-retention-days` longer than the
longest time a client may retry a request.

## Consistency and locking

Each run is deleted in its own short `IMMEDIATE` transaction that checks
the three conditions again before deleting. So:

- the write lock is held only for one run at a time, and the scheduler and
  workers interleave freely;
- an interruption (crash, signal, power loss) leaves only whole runs, never
  half of one, and foreign keys stay satisfied;
- running the cleanup again deletes nothing more.

A dry run reads in deferred transactions and never takes the write lock.

Migration 6 adds `run_by_end`, an index on the end time of finished runs.
Each call works out the runs to keep once, from the list of pipelines, and
then reads candidates in end-time order from that index, so a batch does
not scan the whole history.

`Store::prune_history(ended_before, dry_run, max_runs)` handles at most
`max_runs` runs per call, oldest end time first, and returns a
`HistoryReport` with the count per table. With `dry_run` nothing is
deleted and the report says what would be.

## Commands

```
rustflow prune-history --older-than-days N [--dry-run] [--state-dir DIR]
rustflow serve ... --history-retention-days N
```

`N` is 1 to 36500, like the RF-008 options.

`prune-history` deletes in batches of 200 runs until a batch finds nothing
left, then prints one line:

```
deleted 12 runs, 48 task instances, 51 attempts, 310 events, 9 outputs, 77 output chunks, 0 dataset events
```

With `--dry-run` the line starts `would delete` and nothing changes.

The last count is dataset events (RF-121) deleted by the same cleanup:
events older than the cutoff that every dataset trigger has already used,
keeping the newest event of each dataset.

`serve --history-retention-days N` cleans up at start and then hourly. When
a cleanup finds a full batch, it does one more batch on each pass of the
serve loop until the backlog is gone, so a large first cleanup never holds
up the scheduler for long. It prints the same line (with the totals) when a
cleanup finishes, if it deleted anything or it was the first one.

`--history-retention-days` and `--log-retention-days` are independent. A
common setup keeps output for a short time and run history for longer:

```
rustflow serve --pipelines dags --log-retention-days 14 --history-retention-days 90
```

## Tests

- `crates/rustflow-storage/tests/rf118_history.rs`
- `crates/rustflow-cli/tests/rf118_cli.rs`

## Not in this change

- Export before deletion: run `rustflow export RUN_ID` first for any run
  you want to keep a copy of. An automatic export option may follow.
- If a cleanup stops on an error, what it had already deleted is printed
  before the error, and the rest is picked up by the next cleanup.
- Space is not returned to the file system by SQLite until a `VACUUM`;
  the freed pages are reused for new rows.
