# ADR-028 — Dashboard view of datasets

Status: accepted (RF-121 dashboard view)
Date: 2026-12-23
Tickets: #33 (RF-121), #8 (RF-008)
Builds on: `specs/RF-121-dataset-triggers.md`,
`specs/RF-008-logs-and-dashboard.md`, `docs/adr/ADR-017-external-dataset-events.md`

## Context

`GET /api/v1/datasets` (RF-121) already answers which datasets exist, how
many events each has, the latest event and every dataset-triggered pipeline
with the datasets updated since its last run. The dashboard had no view of
that answer: an operator had to call the API with the token by hand, and
`specs/RF-121-dataset-triggers.md` listed a dashboard view as not part of
that change.

## Decisions

1. **A Datasets page at `#/datasets`.** The dashboard's navigation gains a
   Datasets link. The page reads `GET /api/v1/datasets` with the same bearer
   token and rendering rules as the other views: text only, no HTML from the
   API, no remote resources, a **Refresh** button and no polling.
2. **Two tables, the API's own shape.** The first lists every dataset with
   its event count, the time of its latest event and where that event came
   from (`external` when no workflow produced it; otherwise the workflow,
   the task when known and the run when known). The second lists each
   dataset-triggered pipeline with what it waits for (`all of: …` or
   `any of: …`), whether it is paused, and the datasets updated since its
   last run.
3. **Two pure helpers in `logic.mjs`.** `datasetSource(last)` and
   `triggerWait(trigger)` build the two text cells; the page and the node
   tests share them, as with the graph layout and the log paths.
4. **No API change and no store change.** The view consumes the existing
   endpoint; a field it needs would be an API change with its own ADR.

## Consequences

- An operator sees datasets, their latest producer and the waiting triggers
  without a token in a terminal.
- A dataset with no events is not listed by the endpoint and so not by the
  page; creating its first event is still a task `produces` entry,
  `rustflow dataset update` or `POST /api/v1/datasets/events`.
- The page is a read of the moment: it shows what the API answers when it
  opens or when **Refresh** is pressed.
