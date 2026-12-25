# RF-105 — Auth, RBAC and named API tokens

Status: part implemented — parts 1–7 ship: named API tokens with the roles
`admin`, `operator` and `viewer`, admin-only token endpoints, an optional
expiry per token (`docs/adr/ADR-014-token-expiry.md`), an append-only
audit trail of token creations, rotations, role changes, renames and first
revocations (`docs/adr/ADR-015-token-audit-trail.md`), rotation of a named
token in place (`docs/adr/ADR-026-token-rotation.md`), changing a named
token's role in place (`docs/adr/ADR-029-token-role-change.md`), renaming
a named token in place (`docs/adr/ADR-031-token-rename.md`),
`rustflow token` and revocation without a restart, and token scopes
(`docs/adr/ADR-034-token-scopes.md`). Project permissions (part 8) are
specified below per `docs/adr/ADR-035-project-permissions.md`: the
schema `project` key, migration 24, the project stored on the workflow
version and carried by its runs, the token `projects` allowlist on the
store, API and CLI, the project checks and listing filter on every
`/api/v1/workflows...` route (`GET /workflows`, get, trigger, pause,
resume, backfill), on the `/api/v1/runs/<id>...` routes (get, graph, tasks,
task output, cancel, retry, mark-succeeded, mark-failed),
`GET /api/v1/attempts/<id>/logs` and the `GET /api/v1/runs` filter ship;
user accounts and SSO are out of scope (ADR-035).
Upstream reference: none. Behavior comes from RustFlow's own requirements
(PRD row RF-105, P1 pilot track issue #34); no Airflow code, docs, issues
or tests were consulted.
Design records: `docs/adr/ADR-013-auth-roles-and-tokens.md` (part 1),
`docs/adr/ADR-014-token-expiry.md` (part 2, expiry),
`docs/adr/ADR-015-token-audit-trail.md` (part 3, audit trail),
`docs/adr/ADR-026-token-rotation.md` (part 4, rotation),
`docs/adr/ADR-029-token-role-change.md` (part 5, role change),
`docs/adr/ADR-031-token-rename.md` (part 6, rename),
`docs/adr/ADR-034-token-scopes.md` (part 7, scopes),
`docs/adr/ADR-035-project-permissions.md` (part 8, project permissions).
Builds on: RF-007 (versioned API and bootstrap token), RF-008 (store,
dashboard and logs), RF-101 (PostgreSQL store), RF-116 (stored variables,
secret providers and redaction), RF-131 (`/metrics`).

The `auth` part of the PRD row overlaps RF-116 and RF-008: secrets are
resolved at task start and redacted from logs, and variable changes are
audited (RF-116). This specification covers API authentication, role
boundaries, token revocation, token expiry and the token-management audit
trail.

## Bootstrap token (unchanged)

The token configured with `--token-file`, `RUSTFLOW_API_TOKEN` or the
generated `STATE_DIR/api-token` (RF-007) keeps working exactly as before
and acts as an `admin`. It is not stored in the `api_token` table, so it
cannot be listed in `GET /api/v1/tokens` and cannot be revoked through the
API or CLI; change it with the existing configuration or restart rules
(ADR-006). Its comparison stays constant-time (`Token::matches`).

## Named tokens

- **Creation** is an admin action through `POST /api/v1/tokens` or
  `rustflow token create NAME --role ROLE [--expires-at RFC3339]`. The
  server or CLI generates 32 random bytes from `/dev/urandom` and gives
  the 64 lowercase hex characters as the token value.
- **Name**: 1–64 characters of `A-Z`, `a-z`, `0-9`, `_` or `-`
  (`MAX_TOKEN_NAME_LEN`). Names are unique across all rows, including
  revoked ones.
- **Value**: at least 32 characters of printable ASCII `0x21..=0x7e`
  without spaces (`MIN_TOKEN_VALUE_LEN`), the same rule as the bootstrap
  token. Values are unique across all rows, including revoked ones.
- **Storage**: only `hash_token(value)` — the lowercase hex SHA-256 of
  the UTF-8 value — is stored, in `token_hash`. The value is shown once
  (the `201` response or the CLI's second output line) and can never be
  read back from the store, the API or `rustflow token list`.
- **Record**: `name`, `role`, `created_at`, `expires_at` (null when the
  token does not expire), `revoked_at` (null while active). Revoked and
  expired rows are kept so their name and value stay reserved; listing
  includes them with `expires_at` and `revoked_at` as stored.

## Roles

Roles are ordered `viewer < operator < admin`; a token may do what its
role or any higher role allows. The bootstrap token is always `admin`.

| Role | Allowed | Refused with `403 forbidden` |
|---|---|---|
| `viewer` | every `GET` endpoint except the audit trail, and `/metrics` | every mutating endpoint, all `/api/v1/tokens` endpoints, `GET /api/v1/audit/tokens` |
| `operator` | viewer actions plus every mutation except token management (runs, schedules, backfill, task decisions, variables, datasets) | `GET|POST /api/v1/tokens`, `DELETE /api/v1/tokens/<name>`, `GET /api/v1/audit/tokens` |
| `admin` | everything, including token management and the audit trail | — |

Authentication runs before routing, as in RF-007: a missing, malformed,
unknown, expired or revoked bearer token is `401 unauthorized` with
`WWW-Authenticate: Bearer`, whatever the path or method. A valid token
whose role is too low is `403 forbidden`; the action is not performed.
`GET /api/v1/health/live` and `GET /api/v1/health/ready` stay unauthenticated
and the dashboard assets stay as in RF-008.

## Token expiry (part 2)

- **Optional.** `expires_at` is set when the token is created and never
  changes afterwards; absent or `null` means the token does not expire,
  which is what every token created before this change has. There is no
  default expiry and no way to extend or shorten one through the API or
  CLI: issue a new named token and revoke the old one.
- **Input.** The API takes `expires_at` as an RFC 3339 timestamp with
  seconds and an explicit `Z` or `±HH:MM` offset (`2027-01-01T00:00:00Z`);
  a date without a time, a time without an offset or any other text is
  `400 invalid_request`. The CLI takes `--expires-at` in the same form
  (exit code `2` otherwise). The instant must be strictly after the
  creation time; a past or equal instant is `400 invalid_request` through
  the API and exit code `1` through the CLI, and no token is stored.
- **Enforcement.** Authentication looks up the bearer by hash with
  `revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now)`,
  using the request's clock, on every request. A token is valid while
  `now < expires_at` and expired from `now == expires_at` on; an expired
  token gets the ordinary `401 unauthorized` with `WWW-Authenticate:
  Bearer`, on its next request and without a restart. Authentication runs
  before the role check, so an expired `admin` token is `401`, never
  `403`.
- **Visibility and revocation.** `GET /api/v1/tokens` and `rustflow token
  list` show the stored `expires_at` even after it has passed; nothing
  rewrites the row when a token expires. An expired token can still be
  revoked (the first `revoked_at` is set as usual), its name and value
  stay reserved, and there is no cleanup job that deletes expired rows.


## Token-management audit trail (part 3)

- **Append-only table.** Migration 14 adds `token_audit (id, name,
  action, at, actor, role, expires_at)` on SQLite and PostgreSQL, with
  `action` `created` or `revoked` (widened by migrations 19 and 20 to
  `rotated` and `role_changed`), an index on `(name, id)`, and no
  foreign key. Rows are only ever inserted; nothing updates or deletes
  them through the API or CLI.
- **What is recorded.** Creating a named token inserts one `created` row
  in the same transaction, with the creation time, the actor (`api` for
  the HTTP API, `cli` for the CLI), and the role and expiry the token was
  created with. Rotating inserts one `rotated` row in the same transaction
  (part 4) and changing the role inserts one `role_changed` row
  (part 5). Revoking inserts one `revoked` row only when the token
  was not revoked before, with the first revocation time, the actor and
  the token's role and expiry at that moment. Revoking an already
  revoked token writes nothing; a refused creation (duplicate name, bad
  name, past expiry) writes nothing. The token value and its hash are
  never part of an audit row. Events start with the first change after
  the upgrade; tokens that exist before it have no creation row.
- **Reading.** `GET /api/v1/audit/tokens` (admin only) returns events
  oldest first, optionally filtered by `name` and bounded by `limit`
  (default 50, `1..=1000`). `rustflow token audit [NAME] [--limit N]`
  prints the same rows from the store. The actor names the interface,
  not the individual admin credential; authentication attempts are not
  audited.

## Token rotation (part 4)

- **What rotation does.** Rotating a named token replaces its value with a
  freshly generated one and replaces its expiry in the same row, under the
  same name: the name, the role and `created_at` do not change. The new
  value is generated and printed exactly like creation (32 random bytes,
  64 lowercase hex characters, only its SHA-256 hash stored) and is shown
  only in the rotation response. The old value stops authenticating on its
  very next request; nothing keeps it, so there is nothing to clean up.
- **Expiry.** `expires_at` is replaced, not carried over: a rotation
  without an expiry (no field, `null`, or an empty body) leaves the
  rotated token without expiry, and a given expiry must be in the future.
  Rotating an expired (but not revoked) token is allowed — it is the
  renewal path and gives the token a fresh value and lifetime.
- **Revocation stays terminal.** A revoked token cannot be rotated
  (`409 conflict` / CLI exit 1); its name stays reserved (ADR-013), so a
  revoked name is replaced by creating a differently named token.
- **Refused rotations change nothing.** Unknown name, revoked token, bad
  expiry, bad name or value, or a value another token already holds: no
  hash, expiry or audit row is written and the old value keeps working.
- **Audit.** A rotation inserts one `rotated` row in the same transaction
  as the hash update, with the rotation time, the actor (`api` or `cli`)
  and the token's unchanged role and new expiry. The value and its hash
  are never part of it.
- **Out of scope for rotation.** Changing the role or the name, bulk
  rotation, keeping a grace period in which the old value still works,
  and rotating the bootstrap token (ADR-006, ADR-026).

## Token role change (part 5)

- **What a role change does.** Changing the role of a named token replaces
  its role in the same row under the same name: the name, the value, its
  hash, the expiry and `created_at` do not change. The token's existing
  value is checked against the new role on its next request.
- **Same role is a no-op.** Setting the role the token already has
  succeeds (`200` / CLI exit 0), writes nothing and records no audit row.
- **Revocation stays terminal.** A revoked token's role cannot be changed
  (`409 conflict` / CLI exit 1) and its name stays reserved (ADR-013). An
  expired token can change role — expiry only stops authentication — and
  stays expired.
- **Refused role changes change nothing.** Unknown name, revoked token,
  bad body, unknown field, unknown role or a bad name: no role, expiry or
  audit row is written and the token keeps the role it had.
- **Audit.** A role change inserts one `role_changed` row in the same
  transaction as the role update, with the change time, the actor (`api`
  or `cli`), the role the token has from then on and its unchanged
  expiry. The value and its hash are never part of it.
- **Out of scope for role changes.** Editing the expiry
  in place (rotate instead, ADR-026), the bootstrap token (always
  `admin`, ADR-006) and bulk role changes.

## Token rename (part 6)

- **What a rename does.** Renaming a named token changes its name in the
  same row: the value, its hash, the role, the expiry and `created_at` do
  not change, so callers keep working with the value they already hold
  and it authenticates under the new name. The new name follows the
  creation rules (1–64 characters of `[A-Za-z0-9_-]`).
- **Same name is a no-op.** Renaming a token to the name it already has
  succeeds (`200` / CLI exit 0), writes nothing and records no audit row.
- **The old name is freed.** After a rename no token has the old name and
  a new token may take it later; the renamed token keeps its value. Audit
  rows recorded before the rename stay under the old name (ADR-031).
- **Refusals change nothing.** Unknown token (`404` / CLI exit 1), a new
  name already held by a live or revoked token (`409 conflict` / CLI exit
  1), a revoked token (`409 conflict` / CLI exit 1, its name stays
  reserved) and an invalid new name (`400` / CLI exit 1) write no row.
- **Audit.** A rename inserts one `renamed` row in the same transaction
  as the name update, under the new name, with the time, the actor (`api`
  or `cli`), the role and the unchanged expiry. The value and its hash
  are never part of it.
- **Out of scope for renames.** Renaming the bootstrap token (it is not in
  the token table, ADR-006), aliases or more than one name per token,
  and bulk renames.

## Token scopes (part 7)

- **What a scope is.** An optional allowlist on a named token over the
  API's resource groups (ADR-034). The set is `workflows`, `runs`,
  `variables`, `datasets`, `workers`, `tokens` and `metrics`. A token
  without scopes (absent or `null`; every token created before migration
  23) keeps its role's full access. A token with scopes may call only the
  groups it lists and never more than its role allows: the role check
  runs first and scopes only narrow it.
- **Groups.** `workflows` covers `/api/v1/workflows` and
  `/api/v1/workflows/<name>...` (list, get, trigger a run, pause, resume,
  backfill); `runs` covers `/api/v1/runs...` and `GET
  /api/v1/attempts/<id>/logs`; `variables`, `datasets` and `workers`
  cover their `/api/v1/<name>...` routes; `tokens` covers
  `/api/v1/tokens...` and `GET /api/v1/audit/tokens`; `metrics` covers
  `GET /metrics`. Health checks and dashboard assets need no token and
  take no scope.
- **Order of checks.** Authentication (`401`), then the role check
  (`403`, the message of the role that is needed), then the group check
  (`403 forbidden` with the message "this token's scopes do not allow
  GROUP" naming the group).
  The action is not performed on a refusal. The group check runs before
  the handler's method and query validation, so a scoped token outside its
  group gets `403` where the same role unscoped would get `405` or `400`.
  A path that matches no group or route is `404` as today.
- **Fixed at creation.** `POST /api/v1/tokens` takes an optional `scopes`
  array of distinct names from the set; `rustflow token create` takes
  `--scope NAME` once per name. Absent or `null` (API) or no `--scope`
  (CLI) means unscoped. An empty array, an unknown name, a duplicate name
  or a non-string element is `400 invalid_request` naming `scopes` (CLI
  exit 2); no token is stored and no audit row is written. Names are
  stored and returned sorted by name.
- **Visibility.** `GET /api/v1/tokens` returns `"scopes": null` for an
  unscoped token and the sorted array otherwise; the creation and `PATCH`
  responses carry the same field (never a value or hash).
  `rustflow token list` prints ` scopes=A,B` after `role=ROLE` only when
  scoped; `rustflow token create` prints `token NAME created (role ROLE,
  scopes A,B)`, with `, expires RFC3339` appended when an expiry was
  given.
- **Other operations keep scopes.** Rotation replaces the value and
  expiry and keeps the scopes; a role change keeps them and can only
  lower the ceiling (effective access is role and scopes); a rename keeps
  them. Changing a token's scopes is not offered: issue a new token and
  revoke the old one.
- **Storage.** Migration 23 adds the nullable column `scopes TEXT` to
  `api_token` on SQLite and PostgreSQL (`NULL` when unscoped; otherwise
  the sorted names joined with commas); `LATEST_SCHEMA_VERSION = 23`. The
  bootstrap token is always unscoped admin and cannot be scoped. The
  token audit trail does not record scopes yet (role and expiry only).

## Project permissions (part 8)

- **What a project is.** An optional label on a pipeline (`project:` in
  the YAML, ADR-035): 1–64 characters of `A-Z`, `a-z`, `0-9`, `_` or `-`
  (`MAX_PROJECT_NAME_LEN`), absent means `default`. Only the label
  exists: no `project` table, no create or delete call, and workflow names
  stay unique across projects. The label is stored on the workflow
  version, so a run keeps the project of the version it ran; editing the
  YAML to another project is a new version (RF-001).
- **Allowlist on a token.** A named token may carry `projects`, a list of
  distinct project names fixed at creation like `scopes`: `POST
  /api/v1/tokens` takes an optional `projects` array and `rustflow token
  create` takes `--project NAME` once per name. Absent or `null` (API) or
  no `--project` (CLI) means every project; every token created before
  migration 24 and the bootstrap token are unrestricted. An empty array, a
  duplicate, a non-string element or a name outside the rule is `400
  invalid_request` naming `projects` (CLI exit 2); no token is stored and
  no audit row is written.
- **Order of checks.** Authentication (`401`), role (`403`) and scope
  (`403`) as in part 7, then the project. The first three run before the
  handler's method and query validation; the project check runs where the
  handler has resolved the record a route names.
- **Routes that name a record.** `/api/v1/workflows/<name>...` (trigger,
  pause, resume, backfill) resolves the loaded pipeline; pause, resume and
  backfill fall back to the newest stored version's project when the
  pipeline is not loaded, and an unknown name keeps its old answer.
  `/api/v1/runs/<id>...` (get, cancel, tasks, retry, mark-succeeded,
  mark-failed) and `GET /api/v1/attempts/<id>/logs` resolve the run and its
  version's project. An unknown name or id is `404` as today; a known
  record outside the allowlist is `403 forbidden` with the message `this
  token's projects do not allow PROJECT`, and nothing is performed.
- **Listing routes filter.** `GET /api/v1/workflows` returns only the
  workflows in the allowed projects (possibly an empty list), each item
  carrying `"project"` after `"name"`; `GET /api/v1/runs` without a
  workflow filter returns only runs of allowed projects, while
  `?workflow=NAME` naming a workflow outside the allowlist is `403
  forbidden` naming its project. `GET /api/v1/datasets` returns only the
  triggers of allowed projects and the events those produced or that were
  recorded externally (event `workflow` null); `POST
  /api/v1/datasets/events` is `403 forbidden` for a project-restricted
  token, because one event can start workflows in any project.
- **Global resources.** Variables, worker endpoints, token management, the
  audit trail, the dashboard and `/metrics` are not project-scoped: a
  `variables` scope still reaches every variable. Per-project variables,
  datasets and per-object permissions are later work.
- **Visibility and other operations.** Token responses (`GET
  /api/v1/tokens`, creation, `PATCH`, rotation) carry `"projects": null`
  when unrestricted or the sorted array otherwise; `rustflow token list`
  prints ` projects=A,B` after the scopes segment only when set, and
  `token create` prints `, projects A,B` after any scopes segment and
  before any expiry segment. Rotation, role change, rename and scopes keep
  the projects; changing them means issuing a new token and revoking the
  old one.
- **Storage.** Migration 24 adds `project TEXT NOT NULL DEFAULT 'default'`
  to `workflow_version` and the nullable column `projects TEXT` to
  `api_token` on SQLite and PostgreSQL (`NULL` when unrestricted; otherwise
  the sorted names joined with commas); `LATEST_SCHEMA_VERSION = 24`. The
  bootstrap token stays unrestricted. The token audit trail does not
  record projects yet (role and expiry only, as with scopes).
  `Store::datasets_in_projects(projects)` is the filtered reader behind
  `GET /api/v1/datasets` for a restricted token: it counts and picks the
  latest event over the events produced by a run of an allowed project's
  version plus the external events (no producing run), and lists no dataset
  with none left.

## HTTP surface

The token endpoints and the audit endpoint require an `admin` token (the bootstrap token or an
`admin` named token). Request bodies are JSON objects; unknown fields are
rejected, as on the RF-116 variable endpoints.

| Request | Body | Success | Errors |
|---|---|---|---|
| `GET /api/v1/tokens` | — | `200 {"tokens":[{"name","role","scopes","projects","created_at","expires_at","revoked_at"}]}` sorted by name; `scopes` is `null` or the sorted array (part 7); `projects` is `null` or the sorted array (part 8); `expires_at` and `revoked_at` are `null` while unset/active; never a value or hash | `403` non-admin |
| `POST /api/v1/tokens` | `{"name":"NAME","role":"admin|operator|viewer","expires_at":"RFC3339","scopes":["runs"],"projects":["billing"]}` — `expires_at` optional, `null` or absent means no expiry; `scopes` optional, absent or `null` means unscoped; `projects` optional, absent or `null` means every project | `201 {"name","role","scopes","projects","token","created_at","expires_at"}` — the only response that carries the value | `400 invalid_request` malformed JSON, missing/unknown field, wrong type, invalid name, unknown role, bad or non-future `expires_at`, empty/unknown/duplicate/non-string `scopes`, empty/duplicate/non-string/invalid-name `projects`; `409 conflict` name already exists |
| `DELETE /api/v1/tokens/<name>` | — | `200 {"name","revoked":true,"revoked_at"}`; revoking an already revoked or expired token keeps the first `revoked_at` | `400` invalid name, query string; `404 not_found` no such name; `403` non-admin |
| `PATCH /api/v1/tokens/<name>` | `{"role":"admin|operator|viewer"}` or `{"name":"NEW"}` — exactly one of them | `200 {"name","role","scopes","projects","created_at","expires_at","revoked_at"}` — the record that results; a role change keeps name, `created_at` and `expires_at`; a rename keeps role, `created_at` and `expires_at`; `scopes` and `projects` are kept and carried; never a value or hash | `400 invalid_request` malformed JSON or non-object, missing/both/unknown field, wrong type, unknown role, invalid name, query string; `404 not_found` no such name; `409 conflict` token revoked, or the new name already exists; `403` non-admin |
| `POST /api/v1/tokens/<name>/rotate` | optional; empty body or `{}` means the rotated token has no expiry; otherwise `{"expires_at":"RFC3339"}` or `null` | `200 {"name","role","scopes","projects","token","created_at","expires_at","rotated_at"}` — the only response that carries the new value; name, role, scopes, projects and `created_at` are unchanged | `400 invalid_request` malformed JSON or non-object, unknown field, wrong type, bad name, bad or non-future `expires_at`; `404 not_found` no such name; `409 conflict` token revoked or value already held; `403` non-admin; `400` query string |
| `GET /api/v1/audit/tokens[?name=NAME&limit=N]` | — | `200 {"events":[{"id","name","action","at","actor","role","expires_at"}]}` oldest first (ascending `id`), at most `limit` (default 50); empty list when nothing matches; never a value or hash | `400 invalid_request` unknown parameter, repeated parameter, `limit` not an integer from 1 to 1000, invalid token name; `403` non-admin; `405 method_not_allowed` with `Allow: GET` |

Wrong methods return `405 method_not_allowed` with `Allow` (`GET, POST`
for the collection, `DELETE, PATCH` for one token, `POST` for rotation, `GET` for the audit trail). A revoked or expired token
is `401` on its very next request; no restart is needed and the check is
a lookup by hash on every request. Revocation and rotation take effect at
the commit that changes the row; a request already authenticated before
that commit may still complete.

## CLI surface

`rustflow token list|create NAME --role ROLE [--expires-at RFC3339] [--scope NAME]... [--project NAME]...|rotate NAME [--expires-at RFC3339]|role NAME --role ROLE|rename NAME NEW_NAME|revoke NAME|audit [NAME] [--limit N] [--state-dir DIR]`
reads and updates the store directly, like `rustflow variable`, so it
needs no API token and is subject to the state-directory protection
(ADR-006).

| Action | Output | Exit codes |
|---|---|---|
| `token list` | one line per token: `NAME role=ROLE[ scopes=A,B][ projects=A,B] created=RFC3339 expires=RFC3339|no revoked=no` or `revoked=RFC3339`; the `scopes` segment appears only on a scoped token (part 7) and the `projects` segment only on a project-restricted one (part 8); never a value or hash | `0`; `1` when the store does not exist |
| `token create NAME --role ROLE [--expires-at RFC3339] [--scope NAME]... [--project NAME]...` | `token NAME created (role ROLE)` with `, scopes A,B` when `--scope` was given, `, projects A,B` when `--project` was given and `, expires RFC3339` when an expiry was given, then the value on its own line, printed once | `0`; `1` duplicate name or `--expires-at` not in the future (store says invalid); `2` missing/unknown `--role`, missing name, `--expires-at` not an RFC 3339 timestamp with an offset, unknown or repeated `--scope`, repeated or invalid `--project`, extra arguments |
| `token revoke NAME` | `token NAME revoked (revoked at RFC3339)`; revoking an already revoked or expired token succeeds and reports the first time | `0`; `1` unknown name; `2` usage error |
| `token rotate NAME [--expires-at RFC3339]` | `token NAME rotated (role ROLE)` with `, expires RFC3339` when an expiry was given, then the new value on its own line, printed once | `0`; `1` unknown name, revoked token, `--expires-at` not in the future (store says invalid or conflict); `2` missing name, `--expires-at` not an RFC 3339 timestamp with an offset, extra arguments |
| `token role NAME --role ROLE` | `token NAME role set to ROLE`; setting the role it already has prints the same line and records nothing | `0`; `1` unknown name, revoked token; `2` missing name, missing or unknown `--role`, extra arguments |
| `token rename NAME NEW_NAME` | `token NAME renamed to NEW_NAME`; renaming to the name it already has prints `token NAME unchanged` and records nothing | `0`; `1` unknown name, revoked token, new name already exists or is invalid; `2` missing name or new name, extra arguments, `--expires-at` or `--limit` on rename |
| `token audit [NAME] [--limit N]` | one line per event, oldest first: `RFC3339 created|rotated|role_changed|renamed|revoked NAME role=ROLE by=ACTOR expires=RFC3339|no`; never a value or hash; no output when nothing matches | `0`; `1` when the store does not exist; `2` usage error, including `--limit` outside 1–1000 or more than one NAME |

## Store migration

Migration 12 on SQLite and PostgreSQL created
`api_token (name TEXT PRIMARY KEY, role TEXT NOT NULL CHECK (role IN
('admin','operator','viewer')), token_hash TEXT NOT NULL UNIQUE,
created_at INTEGER NOT NULL, revoked_at INTEGER)`. Migration 13 adds the
nullable column `expires_at` (`INTEGER` on SQLite, `BIGINT` on
PostgreSQL). Migration 14 creates `token_audit (id INTEGER PRIMARY KEY
AUTOINCREMENT, name TEXT NOT NULL, action TEXT NOT NULL CHECK (action IN
('created','revoked')), at INTEGER NOT NULL, actor TEXT NOT NULL, role
TEXT NOT NULL CHECK (role IN ('admin','operator','viewer')), expires_at
INTEGER)` with index `token_audit_by_name (name, id)`;
`LATEST_SCHEMA_VERSION = 14`. On PostgreSQL the text columns use
`COLLATE "C"`, timestamps are `BIGINT` Unix milliseconds and `id` is an
identity column, matching the other migrations (RF-101). SQLite and
PostgreSQL migrations share the version number and behavior; `rustflow db
upgrade` applies them and `db status` reports a store at an older version
as older.

Migration 19 (RF-105 part 4) extends the audit check to `created`,
`revoked` and `rotated`: SQLite rebuilds `token_audit` (SQLite cannot
change a `CHECK` in place) keeping every row and its `id`, drops the old
table, renames and recreates `token_audit_by_name`; PostgreSQL drops
`token_audit_action_check` and adds it back with the three actions. Both
keep the version 19 row. Migration 20 (RF-105 part 5) extends the audit
check to `created`, `revoked`, `rotated` and `role_changed` with the same
SQLite rebuild (rows and ids kept) and PostgreSQL constraint replacement;
`LATEST_SCHEMA_VERSION = 20`. Migration 22 (RF-105 part 6) extends the
audit check to `created`, `revoked`, `rotated`, `role_changed` and
`renamed` with the same SQLite rebuild and PostgreSQL constraint
replacement; `LATEST_SCHEMA_VERSION = 22`. Migrations 15–18 and 21 belong
to other features (worker registry and bundles, dataset events, variable
last-used, run dataset events). Migration 23 (RF-105 part 7) adds the
nullable column `scopes` (`TEXT`; `NULL` when unscoped, otherwise the
sorted scope names joined with commas) to `api_token` on SQLite and
PostgreSQL; `LATEST_SCHEMA_VERSION = 23`. Migration 24 (RF-105 part 8) adds
`project TEXT NOT NULL DEFAULT 'default'` to `workflow_version` and the
nullable column `projects` (`TEXT`; `NULL` when unrestricted on projects,
otherwise the sorted project names joined with commas) to `api_token` on
both stores; `LATEST_SCHEMA_VERSION = 24`.

## Failure cases

| Case | Result |
|---|---|
| missing, malformed or unknown Authorization header | `401 unauthorized`, `WWW-Authenticate: Bearer`; no change |
| revoked named token on any request | `401 unauthorized`; no change |
| expired named token on any request, including token management | `401 unauthorized`, `WWW-Authenticate: Bearer`; no change |
| valid `viewer` or `operator` token on an endpoint above its role | `403 forbidden`; no change |
| non-admin token on any `/api/v1/tokens` endpoint | `403 forbidden`; no change |
| valid token whose scopes omit the route's group | `403 forbidden` naming the group (`this token's scopes do not allow GROUP`); no change |
| scoped token outside its group on a wrong method or bad query | `403` from the scope check before `405`/`400`; no change |
| `scopes` not an array, empty, a non-string element, an unknown name or a repeated name on create | `400 invalid_request` naming `scopes`; CLI exit 2; no token stored, no audit row |
| unscoped token (no `scopes`, `null`, or no `--scope`) | the role alone decides, as before |
| malformed JSON, non-object, unknown field, missing `name`/`role`, wrong type | `400 invalid_request`; no token created |
| invalid token name (empty, over 64 chars, other characters) | `400 invalid_request` via API; `1` via CLI (store says invalid) |
| unknown role string | `400 invalid_request` (`CLI` usage error, exit 2) |
| `expires_at` not an RFC 3339 timestamp with an offset (date only, no offset, other text, non-string) | `400 invalid_request`; CLI exit 2; no token created |
| `expires_at` in the past or equal to the creation time | `400 invalid_request`; CLI exit 1; no token created |
| duplicate name on create | `409 conflict` via API; CLI exit 1; existing token unchanged |
| duplicate value | impossible through the API/CLI (random 32 bytes, unique column); store returns `Conflict` and rows are unchanged |
| unknown name on revoke | API `404 not_found`; CLI exit 1; nothing changes |
| revoke an already revoked token | `200` / CLI exit 0; first `revoked_at` unchanged |
| revoke an expired token | `200` / CLI exit 0; `revoked_at` is set at the first revoke |
| token value lost after creation | cannot be recovered; create a differently named token and revoke the old one |
| non-admin token on `GET /api/v1/audit/tokens` | `403 forbidden`; no change |
| malformed audit query (unknown or repeated parameter, `limit` outside 1–1000 or non-integer, invalid name) | `400 invalid_request`; empty list unchanged |
| non-GET method on `/api/v1/audit/tokens` | `405 method_not_allowed` with `Allow: GET`; no change |
| audit trail of tokens that predate migration 14 | no events until their first change after the upgrade; the row still shows `created_at` |
| repeated revocation of a token | `200` / CLI exit 0; first `revoked_at` kept and no second `revoked` event |
| rotate an expired (not revoked) token | `200` / CLI exit 0; new value, new expiry, role and `created_at` unchanged; old value is `401` |
| rotate with no expiry (empty body, `{}`, `null`, or CLI without `--expires-at`) | `200` / CLI exit 0; the rotated token has no expiry |
| unknown name on rotate | API `404 not_found`; CLI exit 1; nothing changes |
| rotate a revoked token | API `409 conflict`; CLI exit 1; nothing changes and no audit row is added |
| bad body, unknown field, wrong type, bad or non-future `expires_at`, bad name on rotate | API `400 invalid_request`; CLI exit 1 for a past expiry, exit 2 for a malformed one; old value keeps working and no audit row is added |
| rotate with a value another token already holds | `409 conflict`; nothing changes (the API and CLI generate random values, so this is a store guarantee) |
| change the role of a token | `200` / CLI exit 0; the existing value carries the new role from its next request; name, value, expiry and `created_at` unchanged; one `role_changed` audit row with the new role |
| change the role to the one the token already has | `200` / CLI exit 0; nothing written and no audit row |
| unknown name on role change | API `404 not_found`; CLI exit 1; nothing changes |
| role change on a revoked token | API `409 conflict`; CLI exit 1; the role is unchanged and no audit row is added |
| role change on an expired token | `200` / CLI exit 0; the role changes and the token stays expired |
| bad body, unknown field, missing `role`, wrong type, unknown role or bad name on role change | API `400 invalid_request`; CLI exit 2 for a missing or unknown `--role`, exit 1 for a revoked token; the role is unchanged and no audit row is added |
| non-admin token on `PATCH /api/v1/tokens/<name>` | `403 forbidden`; no change |
| rename a token | `200` / CLI exit 0; the record keeps value, role, expiry and `created_at` under the new name; the old name is gone and the same value authenticates under the new one; one `renamed` audit row under the new name |
| rename a token to the name it already has | `200` / CLI exit 0 (`token NAME unchanged`); nothing written and no audit row |
| unknown name on rename | API `404 not_found`; CLI exit 1; nothing changes |
| rename to a name held by a live or revoked token | API `409 conflict`; CLI exit 1; both tokens unchanged and no audit row |
| rename a revoked token | API `409 conflict`; CLI exit 1; name stays reserved and no audit row |
| invalid new name, non-object, both `role` and `name`, neither, unknown field, wrong type on `PATCH` | API `400 invalid_request`; CLI exit 1 for an invalid new name, exit 2 for missing/extra arguments; nothing changes |
| rename with `--expires-at` or `--limit` | CLI exit 2; nothing changes |
| non-DELETE/PATCH method on `/api/v1/tokens/<name>` | `405 method_not_allowed` with `Allow: DELETE, PATCH`; no change |
| pipeline `project` not a string, empty, over 64 characters or another character | schema diagnostic at `project`; the pipeline does not load and no version is stored (RF-001) |
| pipeline without `project`; versions stored before migration 24 | project `default` |
| `projects` not an array, empty, a non-string element, a duplicate name or a name outside the rule on create | `400 invalid_request` naming `projects`; CLI exit 2; no token stored, no audit row |
| unrestricted token (no `projects`, `null`, or no `--project`) | every project, as before |
| token whose `projects` allowlist omits a named workflow's project (trigger run, pause, resume, backfill) | `403 forbidden` (`this token's projects do not allow PROJECT`); nothing performed |
| token whose `projects` allowlist omits the project of a run, task or attempt (get run, cancel, tasks, retry, mark-succeeded, mark-failed, attempt logs) | `403 forbidden` naming the project; no change |
| `GET /api/v1/runs?workflow=NAME` where NAME's project is outside the allowlist | `403 forbidden` naming the project; no list |
| restricted token lists workflows or runs | `200` with only its projects' rows (possibly empty); the workflow item carries `project` |
| restricted token lists datasets | `200` with only its projects' triggers and their events plus external events (event `workflow` null) |
| restricted token posts `POST /api/v1/datasets/events` | `403 forbidden`; no event recorded |
| restricted token names an unknown workflow, run or attempt | `404 not_found` as today (resolution before the project check) |
| store unavailable during authentication | `503` (fail closed, as elsewhere in RF-007); never falls back to any token |

## Not in scope (later work)

- User accounts, passwords, sessions and SSO (ADR-035: named tokens stay
  the only identity; an SSO front end belongs at the proxy beside TLS).
- Per-project variables or datasets, per-object permissions inside a
  project, and project names on `token_audit` rows; workflows keep
  globally unique names and a project bounds workflows, their runs and
  dataset triggers only.
- Editing an expiry after creation (other than by rotating a token, which
  replaces value and expiry together), editing a token's scopes after
  creation (issue a new token and revoke the old one, ADR-034),
  a grace period in which a rotated token's old value still works, or
  multiple tokens for one identity beyond separate names.
- Recording scopes in `token_audit` rows, per-object scopes (a
  `variables` scope reaches every variable) and scopes on the bootstrap
  token.
- Auditing authentication attempts, individual requests or which admin
  credential made a change (the audit actor is `api` or `cli`), retention
  or cleanup of `token_audit` rows and expired tokens, and editing or
  deleting audit rows.
- Revoking the bootstrap token without changing server configuration and
  restarting (ADR-006); it is outside the token table.
- Rate limiting, IP allow-lists and TLS inside RustFlow (ADR-008, proxy).

## Acceptance

From PRD row RF-105 ("test role boundaries", "session/token revocation"):

- [x] Named API tokens can be created with roles `admin`, `operator` and
  `viewer`; only their SHA-256 hash is stored and the value is shown once
  — `crates/rustflow-storage/tests/rf105_tokens_store.rs`,
  `crates/rustflow-api/tests/rf105_tokens_api.rs`,
  `crates/rustflow-cli/tests/rf105_cli.rs`.
- [x] Role boundaries hold: viewer reads only, operator mutates non-token
  resources, admin manages tokens; too-low roles get `403` without side
  effects — `rf105_tokens_api.rs`.
- [x] Revocation takes effect on the next request without a restart and is
  idempotent, keeping the first time; revoked names and values stay
  reserved — `rf105_tokens_store.rs`, `rf105_tokens_api.rs`,
  `rf105_cli.rs`.
- [x] The bootstrap token keeps working as an admin and is neither listed
  nor revoked through the token table — `rf105_tokens_api.rs`,
  `rf105_tokens_store.rs`.
- [x] SQLite and PostgreSQL migrations add the same table and version 12 —
  `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-storage/tests/rf101_postgres.rs`.
- [x] CLI `token list|create|revoke` output never repeats a value, and
  usage/argument errors exit 2 while operation failures exit 1 —
  `rf105_cli.rs`.
- [x] An optional expiry can be set at creation (`expires_at` on
  `POST /api/v1/tokens`, `--expires-at` on `rustflow token create`),
  listed, and enforced as `401 unauthorized` from the expiry instant on,
  including for an `admin` token; bad or non-future values are refused and
  nothing is stored; an expired token can still be revoked —
  `rf105_tokens_store.rs`, `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] SQLite and PostgreSQL migration 13 add the same nullable
  `expires_at` column and bump the version to 13 —
  `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] Token creations and first revocations are recorded in an
  append-only audit table with their actor, role and expiry, never the
  value or hash; repeated revocations and refused creations add no row —
  `crates/rustflow-storage/tests/rf105_tokens_store.rs`,
  `crates/rustflow-api/tests/rf105_tokens_api.rs`,
  `crates/rustflow-cli/tests/rf105_cli.rs`.
- [x] `GET /api/v1/audit/tokens` and `rustflow token audit` are admin-only
  and read the trail oldest first with optional `name` and `limit`; bad
  queries and wrong methods are refused — `rf105_tokens_api.rs`,
  `rf105_cli.rs`.
- [x] SQLite and PostgreSQL migration 14 add the same `token_audit` table
  and bump the version to 14 — `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] An admin can rotate a named token in place: the new value works, the
  old one is `401` on the next request, name, role and `created_at` stay,
  the expiry is replaced (absent means none), an expired token can be
  rotated and a revoked one is refused with `409` — `rf105_tokens_store.rs`,
  `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] A rotation records one `rotated` audit row with the actor, the role
  and the new expiry, never a value or hash; refused rotations add none —
  `rf105_tokens_store.rs`, `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] SQLite and PostgreSQL migration 19 allow the `rotated` audit action
  and bump the version to 19 — `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] An admin can change a named token's role in place: the same value
  carries the new role from the next request, name, value, expiry and
  `created_at` stay, setting the role it already has writes nothing, an
  expired token can change role and a revoked one is refused with `409` —
  `rf105_tokens_store.rs`, `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] A role change records one `role_changed` audit row with the actor,
  the new role and the unchanged expiry, never a value or hash; refused
  changes add none — `rf105_tokens_store.rs`, `rf105_tokens_api.rs`,
  `rf105_cli.rs`.
- [x] SQLite and PostgreSQL migration 20 allow the `role_changed` audit
  action and bump the version to 20 — `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] An admin can rename a named token in place: the record and the same
  value carry the new name with role, expiry and `created_at` unchanged,
  the old name is freed for a new token, renaming to the name it already
  has writes nothing, and a revoked token or taken name is refused with
  `409` — `rf105_tokens_store.rs`, `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] A rename records one `renamed` audit row under the new name with the
  actor, role and unchanged expiry, never a value or hash; refused and
  no-op renames add none — `rf105_tokens_store.rs`, `rf105_tokens_api.rs`,
  `rf105_cli.rs`.
- [x] SQLite and PostgreSQL migration 22 allow the `renamed` audit action
  and bump the version to 22 — `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] A named token can be created with scopes (`workflows`, `runs`,
  `variables`, `datasets`, `workers`, `tokens`, `metrics`); a token
  without them keeps its role's access; an empty, unknown, repeated or
  non-string scope is refused and stores nothing —
  `rf105_tokens_store.rs`, `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] A scoped token is refused `403` naming the group outside its
  scopes, after the role check; a scope never exceeds the role;
  `/metrics` needs the `metrics` scope — `rf105_tokens_api.rs`.
- [x] SQLite and PostgreSQL migration 23 add nullable
  `api_token.scopes` and bump the version to 23 —
  `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
- [x] Rotation, role change and rename keep scopes; `GET
  /api/v1/tokens`, creation, `PATCH`, rotation and `rustflow token
  list` show them — `rf105_tokens_store.rs`, `rf105_tokens_api.rs`,
  `rf105_cli.rs`.
- [x] A pipeline document may set `project: NAME` (1–64 characters of
  `A-Za-z0-9_-`, absent means `default`); the project is stored on the
  workflow version and carried by every run of it, an invalid value is a
  schema diagnostic naming `project` and loads nothing, and rows stored
  before migration 24 read `default` — `rf105_project_schema.rs`,
  `rf105_tokens_store.rs`, `rf105_tokens_api.rs`.
- [x] A named token can be created with a `projects` allowlist (API
  `projects` array, CLI `--project NAME` repeatable); an empty, repeated,
  non-string or invalid name is refused naming `projects` (CLI exit 2) and
  stores nothing; a token without it reaches every project; token
  responses and `token list`/`token create` show the sorted list; rotation,
  role change, rename and scopes keep it — `rf105_tokens_store.rs`,
  `rf105_tokens_api.rs`, `rf105_cli.rs`.
- [x] A token whose `projects` allowlist omits a workflow's project gets
  `403 forbidden` naming the project on every route that names that
  workflow or its runs, tasks or attempt logs, and starts, pauses, resumes,
  backfills, cancels or decides nothing outside; `GET /api/v1/workflows`
  and `GET /api/v1/runs` list only allowed projects, `?workflow=NAME`
  outside is `403`, unknown names stay `404`, and the order is `401`, role
  `403`, scope `403`, project `403` — `rf105_tokens_api.rs`.
- [x] A project-restricted token cannot post `POST /api/v1/datasets/events`
  (`403 forbidden`), and `GET /api/v1/datasets` lists only its projects'
  triggers and events plus external events; an unrestricted token is
  unchanged — `rf105_tokens_api.rs`.
- [x] SQLite and PostgreSQL migration 24 add
  `workflow_version.project` (`TEXT NOT NULL DEFAULT 'default'`) and
  nullable `api_token.projects` and bump the version to 24 —
  `crates/rustflow-storage/src/{migrations,pg_schema}.rs`,
  `crates/rustflow-cli/tests/rf132_cli.rs`.
