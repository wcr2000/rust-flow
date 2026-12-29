# RF-116 — Secrets and variables resolved at task start

Status: implemented — parts 1–4 ship: the schema accepts `{secret: ...}`
and `{variable: ...}`, the `env`, `file` and `command` providers resolve
secret references in the worker at task start, resolved secrets are
redacted from logs, stored variables have a table with change audit,
API, CLI and task-start resolution, and a variable records when a task
last resolved it (ADR-023).
Upstream reference: none for parts 1–3. Part 4 came from issue #80, which
observed the upstream request for a last-used timestamp on variables
(apache/airflow#79219, open, metadata only). No Airflow code, docs, tests
or long text were consulted; behavior comes from issue #80.
Design record: `docs/adr/ADR-012-secrets-and-variables.md`;
part 4: `docs/adr/ADR-023-variable-last-used.md`.
Builds on: RF-001 (schema), RF-004 (executor), RF-005 (retries, leases),
RF-007 (runner, API, CLI), RF-008 (redaction), RF-101 (store address).

## Task fields

`env` values keep their existing forms and gain two references:

| Form | Example | Meaning | Spec |
|---|---|---|---|
| literal string | `API_URL: "https://api.example.com"` | text as written, after placeholder substitution; non-secret | RF-001, RF-111 |
| `{from_env: NAME}` | `{ from_env: HOST_VAR }` | read from the runner's environment at task start | RF-001, RF-007 |
| `{secret: "REF"}` | `{ secret: "file:db/creds#password" }` | resolved by the worker through a secret provider at task start | RF-116 |
| `{variable: NAME}` | `{ variable: api_endpoint }` | value of the stored variable `NAME`, read at task start | RF-116 |

A reference mapping holds **exactly one** of `from_env`, `secret`,
`variable`; combining them or giving none is a diagnostic. `secret` and
`variable` values are resolved as written: placeholders (`${params.x}`,
`${run.id}`, …) are not substituted inside a reference. RF-120 adds a fourth
form, `{k8s_secret: "secret-name#key"}` (ADR-019), accepted only for
`runtime: container` tasks on the Kubernetes backend.

## Secret references

A secret reference has the form `provider:name` or `provider:name#field`.

- **provider**: 1–32 characters of `a-z`, `0-9`, `_`, `-`, starting with a
  lowercase letter.
- **name**: 1–256 characters of `A-Z`, `a-z`, `0-9`, `_`, `-`, `.`, `/`
  (paths such as `prod/db/password` are allowed).
- **field** (optional): after `#`, 1–64 characters of `A-Z`, `a-z`, `0-9`,
  `_`, `-`, `.`.

The schema checks only this grammar; names are not looked up at validate or
schedule time. Three providers ship with RustFlow:

| Provider | Configured by (server config only) | `name` means |
|---|---|---|
| `env` | nothing (built in) | a variable of the worker's own process environment |
| `file` | `RUSTFLOW_SECRETS_DIR` (directory) | a file under that directory, relative path |
| `command` | `RUSTFLOW_SECRET_COMMAND` (executable path) | the single argument passed to that helper |

- Provider configuration is part of the server configuration of the process
  that runs the task (`serve`, `worker`, `run`); it never appears in a
  pipeline. `RUSTFLOW_SECRETS_DIR` must be an existing directory and
  `RUSTFLOW_SECRET_COMMAND` an existing executable, or the process refuses to
  start.
- **Value rule (all providers)**: without `#field` the resolved text is the
  value; with `#field` the resolved text must be a JSON object and the named
  member's string value is used. A missing member, a non-string member or
  invalid JSON fails the attempt.
- `file`: the file's bytes as UTF-8, verbatim (no trimming), at most 64 KiB.
  A name that escapes `RUSTFLOW_SECRETS_DIR` (`..`, absolute path, or a link
  leading outside it) fails the attempt.
- `command`: the helper runs with the secret name as its only argument and
  no shell; its stdout is the value with trailing line breaks removed. A
  helper file that is open for writing (`ETXTBSY`, "Text file busy") is
  retried for up to about 240 ms before the start fails, so a helper being
  replaced is not a task failure. A nonzero exit, a signal, a timeout (30 s)
  or more than 64 KiB of output fails the attempt. The helper's stderr is
  not stored.
- `env`: reads `NAME` from the worker environment. `env:RUSTFLOW_DATABASE_URL`
  always fails the attempt, as `from_env` does (RF-101).
- **Unknown provider**: fails the attempt with a message naming the provider.

## Resolution at task start

- Only the worker resolves references, in the attempt that runs the task,
  after the claim and before the process starts. The scheduler, the API,
  `validate`, run creation and the pipeline snapshot never resolve a value,
  so no secret value enters the store, the snapshot, events, API responses
  or logs.
- **Failure**: no provider, missing name/file/variable, provider error or a
  bad field fails the attempt without starting a process; the message names
  the task variable and the reference (provider:name), never a value. The
  retry policy (RF-005) applies.
- **Redaction**: every resolved secret value of at least 4 bytes is added to
  that attempt's redaction set (RF-008) before the process starts, and so
  are resolved `env` secret values and the whole resolved text of `#field`
  secrets. Values shorter than 4 bytes are not redacted (RF-008 rule).
- **Container tasks**: the resolved value is passed in the task environment
  as for process tasks; on Kubernetes it can still appear in the pod spec
  (RF-120 note unchanged).
- Values are not cached between attempts; each attempt resolves again.

## Variables

Non-secret configuration values kept in the store and changed without
editing pipelines.

- **Store**: migration 11 (SQLite and PostgreSQL) adds `variable (name
  PRIMARY KEY, value NOT NULL, updated_at)` with names 1–64 characters of
  `A-Z`, `a-z`, `0-9`, `_` or `-` (`MAX_VARIABLE_NAME_LEN`), and
  `variable_audit (id, name, changed_at, actor, old_value, new_value)` —
  one row per set or delete. Values are at most 4 KiB of UTF-8 and must not
  contain NUL. Migration 18 adds the nullable `variable.last_used_at`
  (SQLite and PostgreSQL).
- **API / CLI**: `GET /api/v1/variables`, `GET|PUT|DELETE
  /api/v1/variables/<name>` (authenticated, RF-007; `PUT` takes
  `{"value": "…"}`; 400 for an invalid name or value, 404 when not set),
  and `rustflow variable list|set NAME VALUE|delete NAME`. A variable
  object is `name`, `value`, `updated_at`, `last_used_at` (an RFC 3339
  time or `null`); `rustflow variable list` prints
  `NAME=VALUE (updated <time>, last used <time>)`, or `never used` in place
  of `last used <time>`.
- **Last use**: `last_used_at` is when a task last resolved the variable;
  `null` until the first recorded use, never a made-up time. The worker
  records it in the attempt, after the read and before the process starts,
  for each name that resolved to a value (a missing variable records
  nothing); `set` does not change it and a delete removes it, so a
  re-created name starts unused. The write happens only when the stored
  instant is absent or at least 60 seconds old
  (`VARIABLE_USE_GRANULARITY_MS`), so a busy variable does not add one
  store write per attempt; an instant later than the read time is left
  alone. Recording a use is best effort: a store that refuses the write
  never fails the attempt. `variable_audit` stays a change log — recording
  a use adds no row.
- **Resolution**: `{variable: NAME}` reads the stored value at task start;
  a missing variable fails the attempt without starting the process and the
  retry policy applies. Values are not redacted (they are non-secret).
- A change takes effect for attempts that start after it is committed;
  running attempts keep the value they resolved.

## Failure cases

| Case | Result |
|---|---|
| reference mapping with none or more than one of the three keys | schema diagnostic (`MissingField` / `InvalidValue` at the mapping path) |
| malformed `secret` reference or variable name | schema diagnostic at the reference key |
| `secret` / `variable` value not a string | schema diagnostic (`InvalidType`) |
| unknown field in a reference mapping | schema diagnostic (`UnknownField`) |
| unknown provider, missing env var or file, bad `#field`, directory escape, oversized file or helper failure | attempt fails before start, message names the task variable and the reference (provider:name), never a value |
| variable not set | attempt fails before start, message names the variable, retry policy applies |
| the store refuses the last-used write | the attempt still starts with the value it read; `last_used_at` keeps its earlier value or stays `null`, and the next attempt records the use |

## Tests

- `crates/rustflow-dag/tests/rf116_schema.rs`
- `crates/rustflow-scheduler/tests/rf116_secrets.rs`
- `crates/rustflow-scheduler/tests/rf116_variables.rs`
- `crates/rustflow-storage/tests/rf116_variables_store.rs`
- `crates/rustflow-api/tests/rf116_variables_api.rs`
- `crates/rustflow-cli/tests/rf116_cli.rs`

## Acceptance

Part 1 (earlier change):
- [x] schema accepts `{secret: "provider:name"}`, `{secret:
  "provider:name#field"}` and `{variable: NAME}` alongside `{from_env: NAME}`
- [x] diagnostics for grammar violations, wrong types, unknown keys and
  none/multiple keys in one mapping
- [x] existing `from_env` behavior and limits unchanged; the empty-map
  diagnostic now points at the reference mapping
- [x] a task using a secret or variable reference fails before starting
  (no silent skip, no value echoed)

Part 2 (this change):
- [x] `env`, `file` and `command` providers configured from the process
  environment only (`RUSTFLOW_SECRETS_DIR`, `RUSTFLOW_SECRET_COMMAND`);
  an invalid setting refuses to start `serve`, `worker` and `run`
- [x] a secret reference resolves in the worker after the claim and before
  the process starts, again on every attempt; a failure starts no process,
  names the task variable and reference (never a value), and follows the
  retry policy
- [x] `#field` picks a string member of a JSON object; value rule, `env`
  database-address refusal and the `file`/`command` limits as specified
- [x] every resolved secret value of at least 4 bytes, and the whole text a
  `#field` was picked from, joins the attempt's redaction set before start;
  values never enter the store, snapshot, logs or exports; `{variable: ...}`
  still fails before start

Part 3 (this change):
- [x] `variable` and `variable_audit` tables (migration 11, SQLite and
  PostgreSQL); names 1–64 of `[A-Za-z0-9_-]`, values up to 4 KiB without
  NUL; every set or delete records an audit row with its actor (`api`,
  `cli`)
- [x] `GET /api/v1/variables`, `GET|PUT|DELETE /api/v1/variables/<name>`
  (authenticated; invalid name or value is 400, missing is 404) and
  `rustflow variable list|set NAME VALUE|delete NAME`
- [x] `{variable: NAME}` resolves from the store at task start, again on
  every attempt; a missing variable fails the attempt before start, names
  the variable, starts no process and follows the retry policy; values are
  not redacted
- [x] a change takes effect for attempts that start after it is committed

Part 4 (this change):
- [x] migration 18 adds the nullable `variable.last_used_at` column (SQLite
  and PostgreSQL); a variable never read by a task shows `null`
- [x] a task that resolves `{variable: NAME}` records the use at attempt
  start, at most one write per variable per 60 s; a missing variable records
  nothing
- [x] recording a use adds no `variable_audit` row and never fails the
  attempt: a store that refuses the write still starts the task with the
  value it read
- [x] `GET /api/v1/variables` and `GET /api/v1/variables/<name>` carry
  `last_used_at`; `rustflow variable list` shows `last used <time>` or
  `never used`; a set keeps the recorded use
