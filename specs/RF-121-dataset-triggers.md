# RF-121 — Dataset-triggered runs

Status: implemented — the dashboard view of datasets ships per
`docs/adr/ADR-028-dashboard-datasets-view.md` and the run's record of the
dataset events that started it per `docs/adr/ADR-030-run-dataset-events.md`.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #33); no Airflow code was consulted.
Builds on: RF-003 (store), RF-005 (results), RF-006 (schedules and pause),
RF-118 (retention).
Design records: `docs/adr/ADR-017-external-dataset-events.md` (external
dataset events), `docs/adr/ADR-028-dashboard-datasets-view.md` (dashboard
view), `docs/adr/ADR-030-run-dataset-events.md` (the events that started a
run).

## Why

Some pipelines should run when another pipeline has produced new data, not
on a clock. A schedule that guesses when the upstream data is ready either
runs too early or wastes time waiting.

## Pipeline fields

| Key | Where | Type | Default | Meaning |
|---|---|---|---|---|
| `produces` | task | list of dataset names, at most 16 | none | datasets this task updates when it succeeds |
| `trigger` | top level | mapping | none | start a run when datasets are updated |
| `trigger.datasets` | top level | list of dataset names, 1 to 32 | required | datasets to wait for |
| `trigger.mode` | top level | `all` or `any` | `all` | wait for every dataset, or for any one |

A dataset name is 1 to 200 characters of `[A-Za-z0-9_.:/-]`, starting with a
letter, digit or `_`, for example `warehouse/orders`, `s3://bucket/daily` or
`db.schema.table`. A name is only a label: RustFlow never reads or checks the
data it stands for.

```yaml
# producer
version: 1
name: load_orders
schedule: "0 * * * *"
tasks:
  load:
    command: [/opt/etl/load-orders]
    produces: [warehouse/orders]
---
# consumer
version: 1
name: orders_report
trigger:
  datasets: [warehouse/orders, warehouse/customers]
  mode: all
tasks:
  build:
    command: [/opt/etl/build-report]
```

Rules checked when the pipeline loads:

- names must be valid and not repeated within one list;
- a pipeline cannot wait for a dataset one of its own tasks produces (it
  would start itself forever);
- a mapped task (RF-117) cannot produce datasets yet; let a task that
  depends on it produce them.

A pipeline may have both `schedule` and `trigger`; each starts runs on its
own. Cycles across pipelines (A produces what B waits for and B produces what
A waits for) are not detected; they run as long as each run succeeds.

## Events

When an attempt ends and its task becomes `succeeded`, one dataset event per
name in the task's `produces` is stored in the same transaction as the
success: the dataset, the producing pipeline, run and task, and the time.
Event IDs increase. Nothing is recorded when the task fails, is skipped, is
canceled, or is marked succeeded by an operator after review; an operator
who wants the consumers to run can start them by hand.

Producing runs started by `rustflow run`, `serve`, a schedule or the API all
record events. Consumers are only started by `serve`.

### Events from outside RustFlow

A dataset can also be updated by something that is not a RustFlow task:

- `POST /api/v1/datasets/events` (operator or admin) with body
  `{"dataset": "warehouse/orders"}` records one event and answers `201`
  `{"event_id": 12, "dataset": "warehouse/orders", "workflow": null, "run_id": null, "task_id": null, "at": "2026-12-21T14:00:00Z"}`.
- `rustflow dataset update warehouse/orders` records one from the state
  directory (or the PostgreSQL store) and prints
  `dataset warehouse/orders updated (event 12)`.

An external event is an ordinary event otherwise: `serve` uses it on its
next pass, it counts for `all` and `any`, it appears in
`GET /api/v1/datasets` with `workflow`, `run_id` and `task_id` null, and
retention holds it like a task event. The name must be a valid dataset name
(see above): an invalid name is `400` from the API and exit `1` from the
CLI, and records nothing. Nothing records which client sent the event, and
no pipeline has to exist for the dataset.

## Triggering

`serve` registers the trigger of every pipeline it loads, next to its
schedule. Registering again keeps the trigger's cursor and paused flag;
a pipeline that no longer has `trigger` is unregistered. If the datasets or
the mode change, the cursor moves to the newest event ID, as for a new
trigger, so events from before the trigger waited for them never start a
run. A trigger whose pipeline `serve` did not load (its file was removed or
failed to load) is kept but starts no runs, and `serve` says so at start;
its cursor survives until the file is fixed.

Each trigger has a cursor: the highest event ID it has already used. A new
trigger starts at the newest event ID that exists, so events from before it
was registered never start a run.

On every pass of the serve loop, for each trigger that is not paused:

- `all`: if every listed dataset has at least one event after the cursor,
- `any`: if at least one listed dataset has,

one run is created, with trigger `dataset`, run key `dataset:<N>` where N is
the highest such event ID, and the cursor moves to N. If that key already
names a dataset run of the pipeline (made from another version of it), that
run stands for these events and the cursor still moves. A trigger that
cannot be evaluated is reported once by `serve`, not on every pass. Creating the run and
moving the cursor happen in one transaction that first checks the cursor is
still the one read, so a restart, a second `serve` or a repeated evaluation
never creates a second run for the same events. Several events that arrive
together are used by one run.

With `all`, an event that arrives before the others waits; once every
dataset has a new event, all of them are used by the one run.

The run uses the pipeline version registered with the trigger, its
parameter defaults (RF-119), and no logical interval.

## Pause

`POST /api/v1/workflows/{name}/pause` and `resume` pause and resume the
dataset trigger together with the schedule, whichever the pipeline has.
A trigger added to a pipeline whose schedule is paused starts paused, and a
schedule added to a pipeline whose trigger is paused starts paused.
While paused, events are still recorded and kept; after `resume`, the next
evaluation starts one run for all of them if they meet the condition.

## API

`GET /api/v1/datasets` lists every dataset that has events, with its event
count and latest event, and every trigger with its datasets, mode, paused
flag, cursor and `updated`: the listed datasets that have events the trigger
has not used yet. `POST /api/v1/datasets/events` records an external event
(see Events from outside RustFlow). `GET /api/v1/workflows` and
`/workflows/{name}` show `trigger` (`{datasets, mode}` or null). See the
RF-007 API table.

## Retention

`prune-history` and `serve --history-retention-days` (RF-118) also delete
dataset events created before the cutoff that every trigger waiting for
their dataset has already used (event ID at or below that trigger's
cursor), always keeping the newest event of each dataset. A paused or idle
trigger holds back only the events of its own datasets. The count is
printed as `dataset events`.

## The events that started a run

A dataset-triggered run records the events it was started for (ADR-030):
every event of the trigger's datasets whose event ID is above the cursor
the trigger had before this run and at or below the run's N (its run key
`dataset:<N>`). The rows are written in the same transaction that creates
the run and moves the cursor, so they exist for every new run and for none
of the runs that already stood under that key. A manual, scheduled or
backfill run records no dataset events.

`rustflow status RUN_ID` prints one line per recorded event after the run
line:

```
  dataset event 1 warehouse/orders 2026-12-23T04:00:00+07:00
```

`GET /api/v1/runs/{id}` (and the cancel response, which returns the same
shape) and `rustflow export`'s `run.json` carry `dataset_events`: an array
of `{event_id, dataset, at}`, oldest first, empty for a run no dataset
started. `GET /api/v1/runs` (the list) is unchanged.

The record is a snapshot of the event's dataset name and time, so pruning
the event with `prune_dataset_events` leaves it intact. History retention
(`prune-history`) deletes the record with its run; the `dataset events`
count in its report still counts only `dataset_event` rows. A run created
before migration 21 has no record and its `dataset_events` is empty.

## Storage

Migration 7 adds `dataset_event` (no foreign key to `run`, so a run can be
deleted by retention while its events are still needed) and
`dataset_consumer` (one row per pipeline with a trigger). Migration 16 makes
`dataset_event.workflow`, `run_id` and `task_id` nullable with a constraint
that all three are null or all three are set, so an event with no producer
(migration 16, ADR-017) fits beside task events. Migration 21 adds
`run_dataset_event` (`run_id`, `event_id`, `dataset`, `created_at`;
primary key `run_id` and `event_id`) on SQLite and PostgreSQL.

## Dashboard

The dashboard has a **Datasets** page at `#/datasets` (ADR-028) that reads
`GET /api/v1/datasets` with the same bearer token and text-only rendering as
the other views:

- one table of every dataset with its event count, the time of its latest
  event and where that event came from (`external` when no workflow
  produced it; otherwise the workflow, the task when known and the run when
  known);
- one table of the dataset-triggered pipelines with what each waits for
  (`all of: a, b` or `any of: a, b`), whether it is paused and the datasets
  updated since its last run;
- a **Refresh** button reloads the page; nothing polls.

## Tests

- `crates/rustflow-dag/tests/rf121_schema.rs`
- `crates/rustflow-scheduler/tests/rf121_datasets.rs`
- `crates/rustflow-storage/tests/rf121_dataset_events.rs`
- `crates/rustflow-api/tests/rf121_api.rs`
- `crates/rustflow-cli/tests/rf121_cli.rs`

## Not in this change
- No event payload: a dataset event is a name and a time only.
- No event list on `GET /api/v1/runs`: only the run detail and the export
  carry `dataset_events`.
