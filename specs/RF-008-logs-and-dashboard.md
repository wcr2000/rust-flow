# RF-008 — Log redaction, retention, export and dashboard

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD (RF-008 row,
"accessible own dashboard, no telemetry by default") and the architecture
document (redact known secrets best-effort, avoid logging env, configurable
retention and export, original dashboard with workflow list, graph,
timeline, logs, explicit cancel, failure reason, no plaintext secrets).
Airflow code, its UI and its screenshots were not consulted.
Design record: `docs/adr/ADR-005-log-retention-and-redaction.md`.
Builds on: RF-001 (pipelines and `from_env` variables), RF-004 (output
capture), RF-007 (stored logs, CLI, HTTP API).

## Tests

- `crates/rustflow-api/tests/rf008_api.rs`
- `crates/rustflow-cli/tests/rf008_args.rs`
- `crates/rustflow-cli/tests/rf008_cli.rs`
- `crates/rustflow-observability/tests/rf008_redaction.rs`
- `crates/rustflow-scheduler/tests/rf008_runner_redaction.rs`
- `crates/rustflow-storage/tests/rf008_retention.rs`

## Acceptance (from issue #8)

- Original UI (no Airflow branding or layout) shows the workflow (DAG)
  list, the graph with task states, attempts, timing, failure reasons and
  paged logs.
- Secrets are redacted best-effort.
- Log retention and local export are configurable.

## Redaction

Output is redacted before it is stored, so neither the store, the CLI, the
API, the dashboard nor an export ever holds the original bytes. Redaction is
best-effort: it catches the cases below and nothing else.

What is replaced by `[REDACTED]`:

1. **Known values.** The resolved value of every `from_env` variable of the
   task (RF-001 marks literal values as non-secret, so they are not known
   values). Values shorter than 4 bytes are not used, because replacing
   them would wreck ordinary output; this is a documented gap. Longer values
   are matched first, so a value that contains another is replaced whole.
2. **Bearer credentials.** After the word `Bearer` (any case) and one or
   more spaces or tabs, a run of at least 8 characters from `A-Z a-z 0-9 . _ ~ + /
   = -`.
3. **Passwords in URLs.** In `scheme://user:password@host`, the password:
   from the `:` after the user to the last `@` before the next `/`, `?`,
   `#`, `\`, whitespace or the end of the line, as URL parsers read it (so a
   password may contain `@`).
4. **Sensitive assignments.** A key that contains, in any case, one of
   `password`, `passwd`, `secret`, `token`, `api_key`, `apikey`,
   `access_key`, `private_key` or `credential`, written as `KEY=value`,
   `KEY: value`, `"KEY": "value"` or `'KEY': 'value'`, also with
   backslash-escaped quotes (`\"KEY\":\"value\"`, JSON inside a JSON
   string), and with spaces or tabs around the separator. The key runs over
   `A-Z a-z 0-9 _ . -`. A quoted value ends at its closing quote, skipping
   backslash escapes (an escaped-quoted value ends at the next escaped
   quote; an inner `\"`, written `\\\"`, does not end it); a value whose
   quote never closes runs to the end of the line (`\n`; a `\r` does not
   end it, and a backslash right before the `\n` does not take it in). An
   unquoted value ends at whitespace, `"`, `'`, `,`, `;` or `&`. An empty
   value is left alone.

Every rule looks at the original bytes; where the parts they would replace
overlap, the merged part is replaced once. So a known value that happens to
be part of a key (for example `secret` in `client_secret=`) never hides the
assignment from rule 4, and overlapping known values leave nothing between
them.

How it is applied:

- Each stream of each attempt is redacted line by line. Bytes are held
  until their line ends (`\n`), the stream reaches its cap or the attempt
  ends, and then stored. So a partial line appears in the logs only when it
  is complete, and a stdout line can be stored after a stderr line that was
  captured later.
- A line longer than 64 KiB is redacted and stored in pieces. The last
  bytes of each piece (one less than the longest known value) are held back
  and joined to the next piece, so a known value split across the boundary
  is still caught, as is a known value overlapping it that is already
  complete in the buffer. A value overlapping it that is not yet complete,
  and the patterns, can be missed at the boundary (documented gap). The
  hold is capped at 32 KiB, so a known value longer than that can be missed
  across a boundary (documented gap).
- Output that never ends a line (a progress bar that rewrites itself with
  `\r`) is shown only when 64 KiB have built up or the attempt ends.
- `system` messages written by RustFlow (spawn failures, output limits) go
  through the same rules.
- Redaction works on bytes; the patterns are ASCII, so output that is not
  UTF-8 is still redacted where those ASCII forms appear.
- Values encoded in another form (base64, URL-encoded, split by the
  program) are not caught.

Environment values are never written to logs or `Debug` output by RustFlow
itself (RF-004 already shows variable names only).

## Retention

- `serve --log-retention-days N` (1 to 36500) removes the stored output of
  attempts whose run finished more than `N` days ago, at start and then
  once an hour. Without the option, output is kept.
- `prune-logs --older-than-days N [--state-dir DIR]` does the same once and
  prints `removed output of K attempts (C chunks)`.
- Only runs in a terminal state (`succeeded`, `failed`, `canceled`) are
  touched, by their `ended_at`. A run that needs review keeps its output.
- For each pruned attempt, all of its chunks are deleted in one transaction
  and a single `system` chunk takes their place, numbered after the last
  removed one, reading `output removed by log retention at TIME` (RFC 3339,
  UTC). An attempt whose only chunk is a `system` chunk (that marker, or
  a single message from RustFlow itself) is not looked at again. `serve`
  replaces at most 500 attempts' output per loop turn until none is left
  (RF-130), so a large first cleanup never holds up scheduling.
  Run, task and attempt records are kept.
- The store has no migration for this; the marker is an ordinary chunk.

## Export

`export RUN_ID --out DIR [--state-dir DIR]` writes one run to the local
filesystem:

- `DIR/run-RUN_ID/run.json`: the run (as `GET /runs/{id}`), with `tasks`
  (as `GET /runs/{id}/tasks`, attempts included) and `graph` (as
  `GET /runs/{id}/graph`).
- `DIR/run-RUN_ID/logs/TASK/attempt-N.log`: the stored output of each
  attempt in capture order, all streams, bytes as stored (already
  redacted).
- `DIR` is created if missing (mode `0700`); `run-RUN_ID` must not exist,
  so an export never overwrites. Directories are `0700`, files `0600`.
- Prints the path of `run-RUN_ID`. Exit 1 if the run does not exist or the
  directory exists.
- Every task ID is checked before anything is created. If writing fails
  part way, the export removes the `run-RUN_ID` directory it created, so a
  retry can start again (a `DIR` it created stays).

## HTTP API additions

| Endpoint | Response |
|---|---|
| `GET /api/v1/workflows/{name}` | 200 `{name, tasks, schedule, timezone, paused, graph:[{task_id, depends_on:[…]}]}` for a loaded pipeline; 404 otherwise |
| `GET /api/v1/runs/{id}/graph` | 200 `{run_id, workflow, graph:[{task_id, depends_on:[…]}]}` from the run's stored snapshot; 404 if the run does not exist |

Both need the token. Graph entries are in task-id order and `depends_on` is
sorted.

## Dashboard

`serve` also serves a dashboard from the same address:

- `GET /ui` and `GET /ui/` return the page, `GET /ui/app.mjs`,
  `/ui/logic.mjs` and `/ui/app.css` its scripts and style. These five paths
  hold no data and need no token; any other method is 405. All other paths
  keep the RF-007 rules (so `/` is still a typed 404). `serve` prints
  `dashboard at http://ADDR/ui/` after `listening on ADDR`.
- Asset responses send `Content-Security-Policy: default-src 'none';
  script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self';
  base-uri 'none'; form-action 'none'; frame-ancestors 'none'`,
  `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
  `Referrer-Policy: no-referrer` and `Cache-Control: no-store`.
- The page asks for the API token and keeps it in the tab's
  `sessionStorage` only. Every data call uses the bearer header; a 401
  returns to the token form.
- Views:
  - **Workflows**: every loaded workflow with its task count, schedule,
    paused state and latest run, and the most recent runs.
  - **Workflow**: its graph and its runs.
  - **Datasets** (`#/datasets`, RF-121, ADR-028): every dataset with its
    event count, the time and source of its latest event, and each
    dataset-triggered pipeline with what it waits for, its paused state and
    the datasets updated since its last run, with a **Refresh** button.
  - **Run**: summary (state, trigger, times, duration), the graph with each
    task's state, a task table with attempts (number, state, start, end,
    duration, exit code, error), and a **Cancel run** button that asks for
    confirmation.
  - **Logs** of a selected attempt, 200 chunks at a time with a **Load
    more** button using `after`; `stderr` and `system` lines are marked.
- The graph is drawn as SVG by the page's own layered layout: a task's
  column is one more than its deepest dependency, rows follow task-id
  order. States are shown as text and colour, never colour alone.
- Data is inserted as text only (no HTML from the API is interpreted).
- The design is RustFlow's own; no third-party UI code, fonts, icons or
  remote requests. No telemetry.

## Not in scope

Log shipping to external sinks, metrics, search across logs, per-user
access (RF-105, RF-106), live push updates (the page reloads data when a
view opens or on **Refresh**), editing pipelines from the UI.
