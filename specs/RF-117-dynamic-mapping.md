# RF-117 — Dynamic task mapping

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #29); no Airflow code was consulted.
Builds on: RF-111 (outputs, placeholders), RF-112 (trigger rules, the
`skipped` and `mapped` states), RF-115 (`max_concurrency`).

## Pipeline field

```yaml
tasks:
  list_files:
    command: [sh, -c, 'list-files --json > "$RUSTFLOW_OUTPUT_FILE"']  # {"files": ["a", "b"]}
  process:
    depends_on: [list_files]
    map:
      over: list_files       # upstream task whose output holds the list
      path: files            # optional: where the list is in that output
      max_copies: 500        # optional, default 1024, at most 10000
    max_concurrency: 8       # RF-115: at most 8 copies running at once
    command: [process-file, "${map.item}"]
  combine:
    depends_on: [process]
    trigger_rule: all_done
    command: [combine, "${output.process}"]   # list of copy outputs, in order
```

`map.over` must be in the task's `depends_on` and must not itself be a
mapped task (mapping over a mapped task is not supported yet). `map.path` is a dotted path
of `[A-Za-z0-9_-]` segments (array indices as numbers).

## Expansion

When the mapped task's trigger rule makes it ready, the scheduler reads the
list instead, in the same tick:

| The list | The task becomes |
|---|---|
| an array of n elements, 1 ≤ n ≤ `max_copies` | `mapped`, with copies `id[0]` … `id[n-1]` created `ready` |
| an empty array | `skipped` |
| missing output, missing path, not an array, or more than `max_copies` elements | `failed`, with the reason in the event log |
| the task it maps over was `skipped` (its own rule) | `skipped` |
| the task it maps over `failed` or is `upstream_failed` (the mapped task's rule, such as `all_done`, let it run) | `upstream_failed` |

Copies are created, and the task changes state, in one write transaction,
so a crash or a second scheduler never leaves part of the copies or
creates them twice. Copies have no dependencies of their own and use the
task's settings (`max_attempts`, retry delay, timeout, `idempotent`); each
copy is retried on its own. `max_concurrency` counts running copies of the
task across all runs of the pipeline.

## Inside a copy

| Placeholder | Value |
|---|---|
| `${map.index}` | the copy's index, from 0 |
| `${map.item}` | its list element, written as text (RF-111 rules) |
| `${map.item.a.b}` | a field of an object element |

The process also gets `RUSTFLOW_MAP_INDEX`. `${map.…}` placeholders are
only allowed in a task with `map` (checked when the pipeline loads); a path
missing in an element stops that copy before it starts.

## When the mapped task ends

Once every copy has ended, the task leaves `mapped`:

| Copies | The task becomes |
|---|---|
| any `failed` or `upstream_failed` | `failed` |
| else any `canceled` | `canceled` |
| else (all `succeeded`) | `succeeded` |

Downstream tasks see the mapped task's state through their trigger rules,
as for any task. `${output.process}` in a downstream task is the list of
the copies' outputs in index order, with `null` for a copy that has none.
`allow_failure` on the mapped task also covers its copies.

A run cancel cancels copies that have not started and the `mapped` task;
running copies are stopped by the runner as usual. Copies appear as their
own task instances in the store, the API and the dashboard (one row each);
their IDs contain brackets, which API paths accept (for example
`POST /api/v1/runs/{id}/tasks/process[3]/retry` for a copy that needs
review). A copy in `needs_review` makes the run `needs_review`: for run
aggregation a `mapped` task counts like a `pending` one, and its copies
carry the real state. `GET /api/v1/runs/{id}/tasks/process/output` returns
`null` for the mapped task itself; read its copies' outputs, or use
`${output.process}` in a downstream task.

The runner starts ready copies in index order. When a claim hits the
task's `max_concurrency`, the runner does not try the task's other copies
again until its next step, and it parses the listed output once per run.

## Tests

- `crates/rustflow-scheduler/tests/rf117_mapping.rs`: fan-out and fan-in
  through the runner with items, indices and ordered outputs; empty list;
  over the limit; not a list and missing path; a skipped or failed listing
  task; a copy needing review; a failed copy fails the task
  while `all_done` fan-in still runs with `null` for it; per-copy retries;
  the concurrency cap across copies; cancel while mapped; expansion is
  all-or-nothing and happens once.
- `crates/rustflow-dag/tests/rf117_schema.rs`: field checks.
