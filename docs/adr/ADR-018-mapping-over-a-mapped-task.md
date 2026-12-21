# ADR-018 — Mapping over a mapped task

Status: accepted (RF-117 nested mapping)
Date: 2026-12-22
Tickets: #29 (RF-117), #34 (P1 pilot track)
Builds on: `specs/RF-117-dynamic-mapping.md`, `specs/RF-112-trigger-rules.md`

## Context

RF-117 shipped dynamic task mapping with one restriction: `map.over` had
to name a task without `map` of its own. The README listed "mapping over a
mapped task" as not done, and `validate` reported it as an invalid value.
A pipeline that first fans out over groups and then over the items each
group produces could not nest the two mappings.

A mapped task already has a well-defined value to the tasks that read it:
`${output.TASK}` is the list of its copies' outputs in index order, with
`null` where a copy reported none, and `null` for the task's own output
row. The restriction was a validation rule, not a limit of the store: no
table, column or state depends on `map.over` being unmapped.

## Decisions

1. **`map.over` may name a mapped task.** The validation diagnostic that
   refused it is removed; the rule that `map.over` must be in the task's
   `depends_on` stays, and no other pipeline-schema or placeholder rule
   changes.

2. **One definition of a task's effective output, shared by expansion and
   the runner.** A new scheduler helper `effective_output(store, run_id,
   task_id)` returns the task's stored output when it has one, otherwise
   for a task with copies the array of its copies' outputs in index order
   (parsed JSON, `null` where a copy has none or its stored text does not
   parse), otherwise missing. The expansion check (`map_list`) and the
   runner's placeholder values (`${output.TASK}` and each copy's
   `${map.item}` list) both read it, so the outer mapping expands over
   exactly the list downstream placeholders already showed. The unreadable
   and missing messages of `map_list` stay as they were.

3. **Expansion timing and outcomes follow the existing rules.** The outer
   task stays `pending` until the inner mapped task is `succeeded` (all of
   its copies succeeded); it then expands in the same tick, one copy per
   inner copy, bounded by its own `max_copies`. Its copies' `${map.item}`
   is the matching inner copy's output (`null` written as the empty
   string), and `map.path` is read in the effective list (for example
   `path: 0.items` reads a field of the first copy's output). A skipped
   inner task skips the outer task; an inner task that failed or is
   `upstream_failed` leaves the outer task `upstream_failed` and creates no
   outer copies. `${map.index}` and `${map.item}` inside inner copies keep
   their RF-117 meaning.

4. **No storage or schema change.** No migration, no new task rows beyond
   the copies the expansion already creates, and copy IDs stay flat
   (`inner[0]`, `outer[0]`). Each mapped task keeps its own `max_copies`
   and `max_concurrency`, and the RF-121 rule that a mapped task cannot
   produce datasets stays.

5. **Out of scope.** Mapping over an individual copy ID (`inner[0]`) as if
   it were a task, nested copy IDs with brackets inside brackets, and any
   limit on nesting depth (the DAG stays acyclic through `depends_on`).

## Consequences

- A pipeline can nest fan-out as deep as its `depends_on` chain allows;
  each level expands in the tick its inner task succeeds, so a two-level
  fan-out needs no extra tick between the levels.
- The list a mapped task expands over and the value `${output.TASK}`
  renders for its dependents can no longer drift apart: both come from
  `effective_output`.
- A failed inner copy fails the inner mapped task and leaves the outer
  task `upstream_failed` with no copies, which is visible in the events
  and the dashboard as it is for any upstream failure.
- `specs/RF-117-dynamic-mapping.md`, `docs/pipeline-reference.md`, the
  README's "Not done yet" list and the changelog are updated; the schema
  and scheduler tests cover a two-level fan-out, a failed inner copy, an
  empty inner list and `map.path` into the copy list.
