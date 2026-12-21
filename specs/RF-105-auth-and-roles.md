# RF-105 — Auth, RBAC and named API tokens

Status: implemented — parts 1–2 ship: named API tokens with the roles
`admin`, `operator` and `viewer`, admin-only token endpoints, an optional
expiry per token (`docs/adr/ADR-014-token-expiry.md`), `rustflow token`
and revocation without a restart. Users, per-project permissions,
rotation, scopes and a token-management audit trail remain deferred
("Not in scope", below).
Upstream reference: none. Behavior comes from RustFlow's own requirements
(PRD row RF-105, P1 pilot track issue #34); no Airflow code, docs, issues
or tests were consulted.
Design records: `docs/adr/ADR-013-auth-roles-and-tokens.md` (part 1),
`docs/adr/ADR-014-token-expiry.md` (part 2, expiry).
Builds on: RF-007 (versioned API and bootstrap token), RF-008 (store,
dashboard and logs), RF-101 (PostgreSQL store), RF-116 (stored variables,
secret providers and redaction), RF-131 (`/metrics`).

The `auth` part of the PRD row overlaps RF-116 and RF-008: secrets are
resolved at task start and redacted from logs, and variable changes are
audited (RF-116). This specification covers API authentication, role
boundaries, token revocation and token expiry.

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
| `viewer` | every `GET` endpoint and `/metrics` | every mutating endpoint, all `/api/v1/tokens` endpoints |
| `operator` | viewer actions plus every mutation except token management (runs, schedules, backfill, task decisions, variables, datasets) | `GET|POST /api/v1/tokens`, `DELETE /api/v1/tokens/<name>` |
| `admin` | everything, including token management | — |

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

## HTTP surface

All three endpoints require an `admin` token (the bootstrap token or an
`admin` named token). Request bodies are JSON objects; unknown fields are
rejected, as on the RF-116 variable endpoints.

| Request | Body | Success | Errors |
|---|---|---|---|
| `GET /api/v1/tokens` | — | `200 {"tokens":[{"name","role","created_at","expires_at","revoked_at"}]}` sorted by name; `expires_at` and `revoked_at` are `null` while unset/active; never a value or hash | `403` non-admin |
| `POST /api/v1/tokens` | `{"name":"NAME","role":"admin|operator|viewer","expires_at":"RFC3339"}` — `expires_at` optional, `null` or absent means no expiry | `201 {"name","role","token","created_at","expires_at"}` — the only response that carries the value | `400 invalid_request` malformed JSON, missing/unknown field, wrong type, invalid name, unknown role, bad or non-future `expires_at`; `409 conflict` name already exists |
| `DELETE /api/v1/tokens/<name>` | — | `200 {"name","revoked":true,"revoked_at"}`; revoking an already revoked or expired token keeps the first `revoked_at` | `400` invalid name, query string; `404 not_found` no such name; `403` non-admin |

Wrong methods return `405 method_not_allowed` with `Allow` (`GET, POST`
for the collection, `DELETE` for one token). A revoked or expired token
is `401` on its very next request; no restart is needed and the check is
a lookup by hash on every request. Revocation takes effect at the commit
that sets `revoked_at`; a request already authenticated before that
commit may still complete.

## CLI surface

`rustflow token list|create NAME --role ROLE [--expires-at RFC3339]|revoke NAME [--state-dir DIR]`
reads and updates the store directly, like `rustflow variable`, so it
needs no API token and is subject to the state-directory protection
(ADR-006).

| Action | Output | Exit codes |
|---|---|---|
| `token list` | one line per token: `NAME role=ROLE created=RFC3339 expires=RFC3339|no revoked=no` or `revoked=RFC3339`; never a value or hash | `0`; `1` when the store does not exist |
| `token create NAME --role ROLE [--expires-at RFC3339]` | `token NAME created (role ROLE)` with `, expires RFC3339` when an expiry was given, then the value on its own line, printed once | `0`; `1` duplicate name or `--expires-at` not in the future (store says invalid); `2` missing/unknown `--role`, missing name, `--expires-at` not an RFC 3339 timestamp with an offset, extra arguments |
| `token revoke NAME` | `token NAME revoked (revoked at RFC3339)`; revoking an already revoked or expired token succeeds and reports the first time | `0`; `1` unknown name; `2` usage error |

## Store migration

Migration 12 on SQLite and PostgreSQL created
`api_token (name TEXT PRIMARY KEY, role TEXT NOT NULL CHECK (role IN
('admin','operator','viewer')), token_hash TEXT NOT NULL UNIQUE,
created_at INTEGER NOT NULL, revoked_at INTEGER)`. Migration 13 adds the
nullable column `expires_at` (`INTEGER` on SQLite, `BIGINT` on
PostgreSQL); `LATEST_SCHEMA_VERSION = 13`. On PostgreSQL the text columns
use `COLLATE "C"` and timestamps are `BIGINT` Unix milliseconds, matching
the other migrations (RF-101). SQLite and PostgreSQL migrations share the
version number and behavior; `rustflow db upgrade` applies them and `db
status` reports a store at version 12 as older.

## Failure cases

| Case | Result |
|---|---|
| missing, malformed or unknown Authorization header | `401 unauthorized`, `WWW-Authenticate: Bearer`; no change |
| revoked named token on any request | `401 unauthorized`; no change |
| expired named token on any request, including token management | `401 unauthorized`, `WWW-Authenticate: Bearer`; no change |
| valid `viewer` or `operator` token on an endpoint above its role | `403 forbidden`; no change |
| non-admin token on any `/api/v1/tokens` endpoint | `403 forbidden`; no change |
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
| store unavailable during authentication | `503` (fail closed, as elsewhere in RF-007); never falls back to any token |

## Not in scope (later work)

- User accounts, SSO and per-project (or per-workflow) permissions; the
  three roles are global.
- Rotation or renewal of an existing token, editing an expiry after
  creation, scopes, or multiple tokens for one identity beyond separate
  names.
- An audit table for token creation and revocation: the record carries
  `created_at`, `expires_at` and `revoked_at`, but no actor or history
  beyond the first revocation time, and no cleanup of expired rows.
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
- [ ] Users and per-project permissions — still deferred.
- [ ] Rotation, scopes and an audit trail for token management — still
  deferred.
