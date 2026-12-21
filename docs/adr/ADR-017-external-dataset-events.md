# ADR-017 — Dataset events from outside RustFlow

Status: accepted (RF-121 external dataset events)
Date: 2026-12-21
Tickets: #33 (RF-121), #34 (P1 pilot track)
Builds on: `specs/RF-121-dataset-triggers.md`, `docs/adr/ADR-002-sqlite-state-and-claims.md`

## Context

RF-121 starts a pipeline when another RustFlow task updates a dataset, and
deliberately left one case out: a dataset updated by something that is not a
RustFlow task, such as an external loader, a partner system or a cron job on
another host. Today the only way to start a dataset-triggered pipeline from
outside is to create a RustFlow pipeline that does nothing but produce the
dataset. The README lists this under "Not done yet".

A dataset name is only a label; RustFlow never reads or checks the data it
stands for. So an update from outside is the same event as one from a task,
with no producing pipeline, run or task.

## Decisions

1. **`dataset_event` rows may have no producer, migration 16.**
   `dataset_event.workflow`, `run_id` and `task_id` become nullable on SQLite
   and PostgreSQL, with a constraint that all three are null or all three are
   set: a row still names its producer whenever it has one. SQLite cannot
   drop `NOT NULL`, so migration 16 rebuilds the table keeping every row and
   `event_id`; PostgreSQL drops the three `NOT NULL`s and adds the check
   constraint. `LATEST_SCHEMA_VERSION` becomes 16. No index or column is
   added and no other table changes.

2. **One storage method records an external event.**
   `Store::record_external_dataset_event(dataset, now)` validates the name
   (the RF-121 rule: 1 to 200 characters of `[A-Za-z0-9_.:/-]`, starting
   with a letter, digit or `_`), inserts one row with the three origin
   columns null and returns the stored `DatasetEvent` with its new
   `event_id`. The validation function moves to `rustflow-core`
   (`is_dataset_name`, `MAX_DATASET_NAME_LEN`) and `rustflow-dag` re-exports
   it, so the pipeline schema, the store, the API and the CLI share one
   definition instead of copies.

3. **API: `POST /api/v1/datasets/events`, operator or admin.**
   The body is a JSON object whose only field is `dataset` (a string). The
   answer is `201` with
   `{"event_id": N, "dataset": "NAME", "workflow": null, "run_id": null, "task_id": null, "at": "RFC 3339"}`.
   Missing, non-string or invalid `dataset`, an unknown field, a non-object
   body or malformed JSON is `400 invalid_request` and records nothing. A
   viewer token is `403 forbidden`; another method on the path is `405`
   with `Allow: POST`. `GET /api/v1/datasets` reports an external event as
   the dataset's `last` with `workflow`, `run_id` and `task_id` as `null`.

4. **CLI: `rustflow dataset update NAME`.**
   Records one external event from the state directory (or the PostgreSQL
   store) and prints `dataset NAME updated (event N)` on standard output. An
   invalid name or a store error exits `1` and records nothing; a missing or
   extra argument exits `2`. The command never starts a run by itself: like
   every dataset event it is used by `serve` on its next pass.

5. **An external event is an ordinary event.** It takes the next
   `event_id`, counts for `all` and `any` exactly like a task event, is
   held back by retention like any event of its dataset, and neither
   introduces a new trigger kind nor a new run key. Nothing records which
   client posted it; the API audit trail (ADR-015) is about tokens, not
   datasets.

## Consequences

- A pipeline triggered by `trigger: {datasets: [...]}` can be fed by
  external systems without a wrapper pipeline, matching the RF-121
  contract that dataset names are labels.
- `DatasetEvent` fields `workflow`, `run_id` and `task_id` are
  `Option<String>`; code that printed them must handle `null`.
- Retained history keeps rows with a null producer; nothing needs to join
  them to `run`.
- Not in this change: per-event payloads, a listing of only external events,
  authentication or deduplication of external senders, and any change to the
  dashboard.
