# RF-007 — Command-line interface and versioned HTTP API

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD (RF-007 row,
non-functional security notes) and the architecture document (API proposal,
threat model); Airflow code and its API were not consulted. An Airflow REST
API adapter is P2 work.
Design record: `docs/adr/ADR-006-api-and-auth.md`.
Builds on: RF-001/002 (pipelines), RF-003 (store), RF-004 (executor),
RF-005 (tick, retries), RF-006 (schedules, manual runs).

## Acceptance (from issue #7)

| # | Criterion | Where it is tested |
|---|---|---|
| A1 | CLI: `validate`, `serve`, `run`, `status`, `cancel`, `logs` | `crates/rustflow-cli/tests/rf007_cli.rs`, `rf007_args.rs` |
| A2 | API versioned under `/api/v1` with typed errors | `crates/rustflow-api/tests/rf007_api.rs` |
| A3 | Safe loopback binding by default | `rf007_api.rs` (bind rules), `rf007_cli.rs` (`serve` refuses a public address) |
| A4 | Mutations require authentication | `rf007_api.rs` (every mutating route), `rf007_cli.rs` (over a real socket) |

Supporting behavior is tested in `crates/rustflow-scheduler/tests/rf007_runner.rs`
(the loop that executes runs), `rf007_resolve.rs` (operator decisions on
`needs_review` tasks) and `crates/rustflow-storage/tests/rf007_logs.rs`
(stored output).

## State directory

All commands that touch state take `--state-dir DIR`; the default is
`$RUSTFLOW_HOME` if set, otherwise `./.rustflow`. The directory is created
with mode `0700` if missing. It holds `rustflow.db` (the RF-003 store) and,
when `serve` generates one, `api-token`. An existing directory is used as it
is; RustFlow does not change its permissions.

## Commands

Exit codes: `0` success, `1` the operation ran but did not succeed (invalid
pipeline, failed or canceled run, run not found, refused change), `2` usage
error or refused configuration (unknown command or option, missing or
malformed argument, unsafe bind address, missing or weak API token).
Messages go to standard error; results go to standard output.
`rustflow --version` and `rustflow help` / `--help` print and exit `0`.

| Command | Behavior |
|---|---|
| `validate FILE...` | Load and plan each pipeline (RF-001/002). Prints `ok: FILE: NAME (N tasks)` or every diagnostic. Exit 1 if any file is invalid or unreadable. Touches no state. |
| `run FILE [--key TOKEN] [--parallel N]` | Create a manual run of the pipeline (RF-006 run key `manual:TOKEN`; generated when omitted) and execute it in the foreground until it reaches a terminal state or `needs_review`. Prints the run ID first, then task changes. Exit 0 only if the run succeeded. Only tasks of this run are started. |
| `serve --pipelines DIR [--bind ADDR] [--allow-remote] [--token-file FILE] [--parallel N]` | Load every `*.yaml` / `*.yml` file directly in `DIR` (not subdirectories), register schedules (RF-006), start the API and the runner. Invalid files are reported and skipped; two files with the same pipeline name are an error for the second one. Prints `listening on ADDR` once the socket is bound. Runs until `SIGINT` or `SIGTERM`. |
| `status [RUN_ID] [--workflow NAME] [--limit N]` | Without a run ID: the most recent runs (default 20), newest first, one per line. With one: the run, then each task with state and attempt count. Exit 1 if the run does not exist. |
| `cancel RUN_ID` | Durably request cancellation (RF-005). A runner stops the run's processes on its next step. Exit 1 if the run does not exist or is already finished. |
| `logs RUN_ID [--task TASK] [--attempt N]` | Write the stored output of the latest attempt of each task (or of the given task and attempt) to standard output, in the order it was captured, each block headed by `== TASK attempt N ==`. Bytes are written as stored. Exit 1 if the run, task or attempt does not exist. |
| `variable list|set NAME VALUE|delete NAME` | Stored non-secret variables read by `{variable: NAME}` at task start (RF-116): `list` prints `NAME=VALUE (updated RFC3339)` per variable, `set` creates or replaces one, `delete` removes one. Exit 1 if the name is invalid, the store is missing, or `delete` names no variable. |
| `dataset update NAME` | Record an external dataset event (RF-121, ADR-017): prints `dataset NAME updated (event N)`. Exit 1 for an invalid name or a store error, 2 on a usage error. |

`--parallel N` (1–256, default: the number of CPUs, at most 16) caps how many
task processes run at once. `--limit` is 1–1000.

`status`, `cancel` and `logs` read and write the store directly, so they work
whether or not a server is running and need no token; access is controlled by
the state directory's file permissions.

### Stopping

`run` and `serve` handle `SIGINT` and `SIGTERM`: the API stops accepting
connections, every running task is stopped (RF-004: `SIGTERM` to its process
group, `SIGKILL` after the grace period), and each such attempt is recorded
as ended with an unknown outcome, so the RF-005 policy decides: retry if the
task is `idempotent`, otherwise `needs_review`. Then the process exits with
code 1 (`run`) or 0 (`serve`). A process killed without a chance to do this
leaves leases that expire and are recovered by the next tick (RF-005).
A second `SIGINT` or `SIGTERM` while stopping exits at once with status 130
or 143, without waiting for task processes; their attempts are recovered in
the same way.

`run` and `serve` wait for these signals with `sigwait`, which needs them
blocked; task processes are therefore started through the binary itself
(`rustflow __exec-task PROGRAM ARGS...`, RF-004 "Launcher"), which clears
the mask before `exec`, so tasks receive the `SIGTERM` that stops them.

## Runner

The runner executes runs stored by RF-003. One step, at time `now`:

1. Store captured output received since the last step (see Logs).
2. For each finished process: store its remaining output, then record the
   result (RF-005 `record_result`) with the attempt's fence.
3. For each running process: if its run has `cancel_requested`, cancel it;
   renew its lease when a third of the lease has passed; if the renewal is
   refused (the attempt is no longer current, for example its lease expired
   and it was recorded as lost), cancel the process, because its result
   would be rejected anyway.
4. One scheduler tick (RF-005).
5. Claim `ready` tasks, oldest run first, then by task ID, while fewer
   processes run than the parallel limit, and start them. A run filter (used
   by `run`) restricts which runs are claimed from.

`serve` evaluates schedules (RF-006) before each step and steps every 200 ms;
`run` steps every 50 ms. The lease is 30 s (`DEFAULT_LEASE`).

A store failure during a step is reported as the step's error and loses
nothing: output and results that could not be written are kept in memory, in
order, and written by the next step that can (a result only after its
output). Running processes are still supervised (step 3) when writing output
failed. `run` gives up after 600 failed steps in a row (about 30 s), stopping
its tasks. A process stopped because its run was canceled is recorded as
canceled, also when the runner shuts down before collecting it.

Starting a task: the process spec is built from the task in the run's stored
snapshot: argv as written, timeout from `timeout_seconds`, environment from
`env` (literal values as written; `from_env` values read from the runner's
own environment at start). A `from_env` variable that is not set makes the
attempt fail without starting a process (spawn failure, message names the
variable, never a value); the retry policy then applies. The working
directory is the runner's own. Any spawn failure is also written to the
attempt's log as a `system` chunk.

## Logs

Captured output is stored per attempt in table `log_chunk` (migration 3) as
chunks of at most 8 KiB in capture order, with `seq` counting from 0 per
attempt, the stream (`stdout`, `stderr` or `system`) and the capture time.
When a stream passes the RF-004 cap (1 MiB), a `system` chunk records it. A
`system` chunk also records why an attempt failed to start. Chunks split on
byte counts, not characters: a multi-byte character split across two chunks
shows as replacement characters in the API's `text`, while `logs` on the CLI
writes the stored bytes and is unaffected. Retention and redaction are
specified in RF-008 (`specs/RF-008-logs-and-dashboard.md`).

## HTTP API

Base path `/api/v1`. HTTP/1.1, one request per connection (`Connection:
close`). JSON responses with `Content-Type: application/json`. Times are
RFC 3339 UTC strings with milliseconds.

### Limits

Request head at most 16 KiB; request body at most 1 MiB (`Content-Length`
only; `Transfer-Encoding` is refused with 400). Only run creation reads a
request body (`{"params": {...}}`, RF-119); other endpoints ignore one. Reading a request (head and
body) must finish within 10 s of accepting the connection, however slowly
the bytes arrive; otherwise the connection is closed without a response. At
most 64 connections are handled at once; more get 503, written without
blocking the accept loop. After a response the server waits at most 1 s
for the client to close. No client can delay the server's stop.

### Authentication

Every endpoint except `GET /api/v1/health/live` and
`GET /api/v1/health/ready` requires `Authorization: Bearer TOKEN`. Reads
are protected too, because run state and logs can contain sensitive data.
The comparison takes the same time for any token of the same length. A
missing, malformed or wrong token gets 401 with `WWW-Authenticate: Bearer`.
Authentication is checked before routing, so an unknown path without a
token is 401, not 404.

The token comes from, in order: `--token-file FILE` (contents, surrounding
whitespace removed), the `RUSTFLOW_API_TOKEN` environment variable (when
set, even to an empty value, which is then refused), or
`STATE_DIR/api-token` (surrounding whitespace removed), which is created
with 32 random bytes from
`/dev/urandom` (hex) and mode `0600` when missing. A token shorter than 32
characters, or one with characters outside printable ASCII, is refused and
the server does not start. The server prints where the token came from,
never the token.

This bootstrap token acts as an `admin` for the named API tokens added by
RF-105 part 1 (`GET|POST /api/v1/tokens`, `DELETE /api/v1/tokens/<name>`,
`rustflow token`); those tokens carry a role and can be revoked while the
server runs. See `specs/RF-105-auth-and-roles.md` and
`docs/adr/ADR-013-auth-roles-and-tokens.md`. The bootstrap token itself is
not stored in the token table and cannot be listed or revoked.

### Binding

`--bind` takes `IP:PORT` (no host names); the default is `127.0.0.1:8080`.
An address that is not loopback (`127.0.0.0/8`, `::1`) is refused with exit
2 unless `--allow-remote` is given; the PRD's P0 scope is a trusted local
operator, and remote use needs TLS and other controls that P0 does not have.

### Errors

Every error response has this body, with the HTTP status and a stable code:

```json
{"error": {"code": "not_found", "message": "run abc does not exist", "request_id": "…"}}
```

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | malformed request line, header, path segment, query value or idempotency key; `Transfer-Encoding` |
| 401 | `unauthorized` | missing or wrong token |
| 404 | `not_found` | unknown path, or the run, task, attempt, workflow or schedule does not exist |
| 405 | `method_not_allowed` | known path, wrong method (with `Allow`) |
| 409 | `conflict` | state does not allow the change, or an idempotency key reused for another pipeline |
| 413 | `payload_too_large` | head or body over the limit |
| 422 | `invalid_pipeline` | the stored pipeline does not validate |
| 500 | `internal` | anything else; the message does not include internal details |
| 503 | `unavailable` | store not reachable, or too many connections |

Every response carries `X-Request-Id`: the request's own header if it is 1–64
characters of `[A-Za-z0-9._-]`, otherwise a generated one.

Path segments and query values may contain only `[A-Za-z0-9._:-]`; anything
else (including percent-encoding) is 400.

### Endpoints

| Method and path | Response |
|---|---|
| `GET /health/live` | 200 `{"status":"ok"}` |
| `GET /health/ready` | 200 `{"status":"ok"}` if the store answers, else 503 |
| `GET /workflows` | 200 `{"workflows":[{name, tasks, schedule, timezone, trigger, paused}]}` for every loaded pipeline, by name; `trigger` is `{datasets, mode}` or null (RF-121) |
| `POST /workflows/{name}/runs` | Manual run (RF-006). `Idempotency-Key` header is the token; without one a token is generated. 201 with the run when created, 200 when the key already named a run of the same pipeline. 409 if the key was used with another pipeline, 422 if the pipeline is invalid. A key is reserved only while its run exists (RF-118 history retention may delete old runs) |
| `POST /workflows/{name}/pause` | 200 `{"workflow", "paused": true, "changed"}`; pauses the schedule and the dataset trigger (RF-121), whichever exist; 404 if the workflow has neither |
| `POST /workflows/{name}/resume` | 200 `{"workflow", "paused": false, "changed", "missed"}` (missed fire times while paused, or null) |
| `GET /datasets` | 200 `{"datasets":[{name, events, last:{event_id, workflow, run_id, task_id, at}}], "triggers":[{workflow, datasets, mode, paused, cursor, updated}]}`; `updated` lists the trigger's datasets with events it has not used yet (RF-121) |
| `POST /datasets/events` | Body `{"dataset": "NAME"}` (operator or admin); records an external dataset event and returns 201 `{event_id, dataset, workflow: null, run_id: null, task_id: null, at}`; 400 for an invalid name, a missing field or an unknown field (RF-121, ADR-017) |
| `GET /variables` | 200 `{"variables":[{name, value, updated_at}]}` for every stored variable, by name (RF-116) |
| `GET /variables/{name}` | 200 `{name, value, updated_at}`; 404 if no variable has that name (RF-116) |
| `PUT /variables/{name}` | Body `{"value": "…"}`; sets or replaces the variable and returns `{name, value, updated_at}`; 400 for an invalid name or value (RF-116) |
| `DELETE /variables/{name}` | 200 `{"name", "deleted": true}`; 404 if no variable has that name (RF-116) |
| `GET /runs?workflow=NAME&limit=N` | 200 `{"runs":[…]}`, newest first; limit 1–1000, default 50 |
| `GET /runs/{id}` | 200 run: `run_id, workflow, run_key, trigger, state, cancel_requested, cancel_reason, logical_start, logical_end, created_at, started_at, ended_at, params, dataset_events`; `cancel_reason` is `"timeout"`, `"request"` or null (RF-003, ADR-027); `dataset_events` is `[{event_id, dataset, at}]`, oldest first, the dataset events that started the run or `[]` (RF-121, ADR-030) |
| `GET /runs/{id}/tasks` | 200 `{"tasks":[{task_id, state, attempts, max_attempts, eligible_at, attempt_history:[…]}]}` |
| `POST /runs/{id}/cancel` | 202 run (same fields as `GET /runs/{id}`, so `cancel_reason` is `"request"` or `"timeout"`); 409 if the run is finished |
| `POST /runs/{id}/tasks/{task}/retry` | Operator decision on a `needs_review` task: back to `ready`. 409 if the task is not in `needs_review` or has no attempts left |
| `POST /runs/{id}/tasks/{task}/mark-succeeded` | `needs_review` → `succeeded`; 409 otherwise |
| `POST /runs/{id}/tasks/{task}/mark-failed` | `needs_review` → `failed`; 409 otherwise |
| `GET /attempts/{id}/logs?after=SEQ&limit=N` | 200 `{"attempt_id", "chunks":[{seq, stream, at, text}], "next"}`: chunks with `seq > after` (all when omitted), limit 1–1000, default 200; `text` is the bytes as UTF-8 with invalid sequences replaced; `next` is the last `seq` returned or null |

Successful mutations return the changed resource or a small status object;
the three task decisions return the task. An operator decision is recorded
as a task state event with the API as actor.

## Operator decisions on `needs_review`

`retry` moves the task to `ready` only while `attempts < max_attempts`; the
RF-005 bound on attempts holds for operator actions too. `mark-succeeded`
and `mark-failed` record the outcome the operator verified outside RustFlow.
The run then follows from its tasks on the next tick. Decisions are a
compare-and-set on the task state, so two operators cannot both apply one;
for `retry` the attempt count is checked in the same transaction.

## Not in scope

TLS, users and per-project permissions (RF-105 part 2; named tokens with
coarse roles are specified in `specs/RF-105-auth-and-roles.md`), token
rotation without restart, CORS, pagination cursors beyond `after` for logs,
uploading pipelines over the API, log redaction, retention and the
dashboard (RF-008), metrics (RF-106).
