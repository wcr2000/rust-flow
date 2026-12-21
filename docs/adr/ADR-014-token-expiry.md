# ADR-014 — Optional expiry for named API tokens

Status: accepted (RF-105 part 2, first slice)
Date: 2026-12-21
Tickets: #34 (P1 pilot track)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-006-api-and-auth.md`

## Context

ADR-013 added named API tokens with three roles and immediate revocation,
and deferred token expiry, rotation, scopes and a token-management audit
trail to RF-105 part 2. A named token that is never revoked stays valid
until an admin remembers to revoke it: a token pasted into a CI job or a
pilot integration outlives the work it was issued for. Revocation is the
only way to end a token's life today, and it needs someone to act.

The smallest step that lets a team bound the lifetime of a token without
adding user accounts, rotation or an audit log is an optional expiry set
when the token is created.

## Decisions

1. **Expiry is one optional column on the token row.** Migration 13 on
   SQLite and PostgreSQL adds a nullable `api_token.expires_at` (Unix
   milliseconds, `BIGINT` on PostgreSQL) and `LATEST_SCHEMA_VERSION`
   becomes 13. `NULL` means the token does not expire, so every token
   created before this migration keeps working unchanged. There is no
   default expiry.
2. **Expiry is chosen at creation and never changes later.** The API
   accepts `expires_at` on `POST /api/v1/tokens` (an RFC 3339 timestamp
   with an explicit `Z` or `±HH:MM` offset, or `null`/absent for none);
   the CLI accepts `--expires-at RFC3339`. An instant at or before the
   creation time is `400 invalid_request` through the API and exit code
   `1` through the CLI (the store reports it invalid) and nothing is
   stored; a malformed value (date only, no offset, other text, a
   non-string) is `400 invalid_request` or CLI exit code `2`. Changing or
   extending an expiry is not offered: a token that needs a different
   lifetime is replaced by creating a new named token and revoking the
   old one (rotation stays deferred).
3. **Expiry is a credential check, checked on every request.** The bearer
   lookup becomes `revoked_at IS NULL AND (expires_at IS NULL OR
   expires_at > now)` with the request's clock, so an expired token gets
   the same `401 unauthorized` with `WWW-Authenticate: Bearer` as an
   unknown or revoked one, on its next request and without a restart. A
   token is valid while `now < expires_at`; at `now == expires_at` it has
   expired. The role check runs after authentication, so an expired admin
   token is `401`, never `403`.
4. **Expiry is visible, and expiry does not delete or rewrite the row.**
   `GET /api/v1/tokens` items carry `expires_at` (null when none) and
   `rustflow token list` prints `expires=RFC3339` or `expires=no`. An
   expired token keeps its name and value reserved exactly as a revoked
   one does and can still be revoked: `DELETE /api/v1/tokens/<name>` and
   `rustflow token revoke NAME` set the first `revoked_at` as before.
   There is no cleanup job; expired rows stay for listing and audit.

## Consequences

- A pilot team can issue a token with a bounded lifetime without adding
  renewal machinery; when it expires the integration fails closed (`401`)
  and an admin issues a replacement under a new name.
- The migration is an `ALTER TABLE ... ADD COLUMN`, which SQLite applies
  in place and PostgreSQL parses the same way; the schema-upgrade tests
  that undo the newest migration now drop this column instead of a table.
- Listing shows the expiry as stored, including a time already past; the
  reader compares it with the clock. Nothing rewrites `expires_at` when
  the token expires, so the row alone does not say whether a token is
  still valid.
- Still deferred to RF-105 part 2: user accounts, SSO and per-project
  permissions; rotation, renewal or scopes; an audit table for token
  creation and revocation; revoking the bootstrap token without changing
  the server configuration.
