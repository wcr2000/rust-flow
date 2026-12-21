# ADR-015 — Token-management audit trail

Status: accepted (RF-105 part 3)
Date: 2026-12-21
Tickets: #34 (P1 pilot track)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-014-token-expiry.md`

## Context

ADR-013 added named API tokens with roles and immediate revocation and
deferred an audit trail; ADR-014 added an optional expiry and deferred
the same thing. The `api_token` row records `created_at`, `expires_at`
and the first `revoked_at`, so it shows what a token looks like now but
not who created or revoked it, how the role or expiry looked at the time,
or whether a revocation was repeated. A pilot team that shares an admin
token cannot answer "who issued and who cancelled this credential" from
the store.

The smallest audit record is an append-only table written in the same
transaction as each change, with a read-only admin endpoint and CLI
command. It does not add user accounts, rotation or scopes.

## Decisions

1. **Append-only `token_audit` table.** Migration 14 on SQLite and
   PostgreSQL creates `token_audit (id, name, action, at, actor, role,
   expires_at)`, with `action` constrained to `created` or `revoked`,
   `role` constrained to `admin`, `operator` or `viewer`, and an index on
   `(name, id)`. On PostgreSQL the text columns use `COLLATE "C"` and
   timestamps are `BIGINT` Unix milliseconds, matching the other
   migrations (RF-101). `LATEST_SCHEMA_VERSION` becomes 14. The table has
   no foreign key: the history outlives rows as they are kept today and
   stays readable by name.
2. **Written in the same transaction as the change.** Creating a named
   token inserts one `created` row with the creation time, the store's
   actor (`api` for the HTTP API, `cli` for the CLI), the role and the
   expiry the token was created with. Revoking inserts one `revoked` row
   only when the token was not revoked before, with the first revocation
   time, the actor, and the token's role and expiry at that moment.
   Revoking again changes nothing and adds no row; a refused creation
   (duplicate name, bad name, past expiry) adds no row. The token value
   and its hash are never part of an audit row.
3. **Read surface is admin-only and ordered by event.** `GET
   /api/v1/audit/tokens` requires an `admin` token and accepts optional
   `name` and `limit` query parameters (default 50, `1..=1000`). It
   returns `200 {"events":[{"id","name","action","at","actor","role",
   "expires_at"}]}` with the oldest event first (ascending `id`), and an
   empty list when nothing matches. Non-admin roles get `403 forbidden`;
   a malformed query (unknown parameter, `limit` out of range or not an
   integer, invalid token name) is `400 invalid_request`; any method but
   `GET` is `405 method_not_allowed` with `Allow: GET`.
   `rustflow token audit [NAME] [--limit N]` reads the same rows directly
   from the store, oldest first, one line per event:
   `RFC3339 ACTION NAME role=ROLE by=ACTOR expires=RFC3339|no`. It exits
   `1` when the store does not exist and `2` on a usage error.
4. **Out of scope.** Auditing authentication attempts or individual
   requests, identifying which admin token made a change (the actor
   names the interface, `api` or `cli`, not the calling credential),
   retention or cleanup of `token_audit` rows, editing or deleting audit
   rows through the API or CLI, and rotation, scopes or user accounts.

## Consequences

- An admin can see the creation and first revocation of every named
  token, including role and expiry at that time, without reading the
  database directly; the table only grows with token changes.
- Existing tokens and rows are untouched: the migration only adds a
  table, and events start with the first change after the upgrade.
- The schema-upgrade tests that undo the newest migration now drop
  `token_audit` instead of a column (`rf132_cli.rs`), and the two tests
  that revert to schema 1/2 add `DROP TABLE token_audit` to their batch.
- The actor is the interface, not a user: a team sharing an admin token
  learns when and through which interface a change happened, not who
  was behind it. That gap closes only with user accounts, which stay
  deferred in RF-105.
