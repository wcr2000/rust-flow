# ADR-030 — The dataset events that started a run

Status: accepted (RF-121 extension)
Date: 2026-12-23
Tickets: #33 (RF-121)
Builds on: `specs/RF-121-dataset-triggers.md`,
`docs/adr/ADR-017-external-dataset-events.md`

## Context

A dataset-triggered run already says a dataset started it: its trigger is
`dataset` and its run key is `dataset:<N>`, where N is the highest event ID
the run used (RF-121). That names the batch but does not answer which events
it was started for. An operator reading a run sees only the highest event
ID, and the events themselves can be pruned by `prune_dataset_events` as
soon as every trigger waiting for them has used them, while the run, its
log and its export are still kept. `specs/RF-121-dataset-triggers.md` listed
"a run does not record which events started it beyond its run key" as not
part of the change.

## Decisions

1. **A new table records the events of a dataset run.** Migration 21 adds
   `run_dataset_event (run_id, event_id, dataset, created_at)`, primary key
   `(run_id, event_id)`, on SQLite and PostgreSQL. `created_at` is the
   event's time, copied when the row is written.

2. **Written in the transaction that creates the run.**
   `Store::create_dataset_run` inserts one row for every event of the
   trigger's datasets whose event ID is above the cursor it read and at or
   below the new cursor N, so the rows and the run commit or roll back
   together. A run that already existed under run key `dataset:<N>` (the
   run-key-already-used case) records nothing new: it was recorded when it
   was created and still stands for these events. A manual, scheduled or
   backfill run records no dataset events.

3. **A snapshot, not a reference.** The row copies the dataset name and the
   event time and has no foreign key to `dataset_event`, so pruning the
   events leaves the record of what started the run intact. History
   retention (`prune_history`) deletes the rows with their run, in the same
   per-run transaction that deletes the run's other rows; the `dataset
   events` count in its report still counts only `dataset_event` rows.

4. **Read from the run detail.** `GET /api/v1/runs/{id}` (and the cancel
   response, which returns the same shape) and `rustflow export`'s
   `run.json` gain `dataset_events`: an array of `{event_id, dataset, at}`,
   oldest first, empty for a run no dataset started. `GET /api/v1/runs` (the
   list) is unchanged: it never carried per-run detail and stays one query.

5. **Shown by `rustflow status RUN_ID`.** After the run line it prints one
   `dataset event <event_id> <dataset> <time>` line per recorded event, and
   nothing for a run that recorded none.

## Consequences

- An operator can see which dataset events started a run, and an exported
  run still says so after the events are pruned.
- A run created before migration 21 has no record; the events it used may
  already be pruned, so its `dataset_events` is `[]`.
- The insert runs inside the run-creation transaction and reads events
  through the existing `dataset_event_by_name` index on `(dataset, event_id)`.
