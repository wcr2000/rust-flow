# ADR-031 — Rename a named token in place

Status: accepted (RF-105 part 6)
Date: 2026-12-23
Tickets: RF-105 (PRD P1, pilot track issue #34)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-014-token-expiry.md`,
`docs/adr/ADR-015-token-audit-trail.md`,
`docs/adr/ADR-026-token-rotation.md`,
`docs/adr/ADR-029-token-role-change.md`

## Context

Named API tokens now have a role, an optional expiry, in-place rotation
of value and expiry (ADR-026) and in-place role changes (ADR-029), but
the name itself was fixed at creation and ADR-029 D5 left renaming out of
scope. The name is what every admin surface (list, revoke, rotate, role
change, audit query) and every operator's notes address the token by; a
token created for a person, team or short-lived project keeps the wrong
name after that label changes, and fixing it meant issuing a differently
named token, handing a new value to every caller and revoking the old
one. That churns a working secret for a bookkeeping change and splits one
token's history across two names.

## Decisions

1. **A rename changes the `name` of the same token row.** `PATCH
   /api/v1/tokens/<name>` (admin only) with the body `{"name":"NEW"}`, or
   `rustflow token rename NAME NEW_NAME`. The value, its hash, the role,
   the expiry, `created_at` and `revoked_at` do not change, so callers
   keep the value they already hold and it authenticates under the new
   name on every request as before. The new name follows the creation
   rules (1–64 characters of `[A-Za-z0-9_-]`).

2. **A rename is audited as `renamed` under the new name.** One row is
   inserted in the same transaction as the name update, with the new
   name in `token_audit.name`, the time, the actor (`api` or `cli`), the
   role the token has and its unchanged expiry — never the value or the
   hash (ADR-015). Rows recorded before the rename stay under the old
   name: `token audit OLD` shows the history up to the rename and
   `token audit NEW` starts with the `renamed` row. Setting the name the
   token already has is a no-op: it returns the record (`200` / CLI exit
   0, printing `token NAME unchanged`), writes nothing and records no
   row. Migration 22 widens the `token_audit.action` check to `created`,
   `revoked`, `rotated`, `role_changed` and `renamed`: SQLite rebuilds
   the table keeping rows and ids, PostgreSQL drops and re-adds
   `token_audit_action_check`; `LATEST_SCHEMA_VERSION = 22`.

3. **A rename frees the old name.** After the row is updated no token has
   the old name, and a new token may later be created with it (with its
   own value and role). The renamed token keeps its value under the new
   name; the unique value hash is untouched, so the two tokens can never
   share a value. History under a reused old name is ordered by `id` and
   `at`: the older token's rows stop at its `renamed` event, the new
   token's rows start at its `created` event.

4. **Revocation stays terminal; taken names are refused.** A revoked
   token cannot be renamed (`409 conflict` / CLI exit 1) and its name
   stays reserved (ADR-013 D4). A new name already held by a live or
   revoked token is `409 conflict` / CLI exit 1. An unknown token is
   `404 not_found` / CLI exit 1 (the old name is checked first). Refused
   and no-op renames write nothing and add no audit row.

5. **Only an admin renames, and the body carries `role` or `name`, not
   both.** The endpoint sits under the same admin gate as the other
   `/api/v1/tokens` routes (ADR-013 D5): `viewer` and `operator` get
   `403 forbidden`. The `PATCH` body is a JSON object with exactly one
   key, `role` (ADR-029) or `name`: both keys, neither, an unknown field,
   a non-string value (including `null`), an empty/over-long/invalid
   name, malformed JSON or a non-object is `400 invalid_request` and
   changes nothing. An invalid name in the path is `400`, a query string
   is refused, and other methods on `/api/v1/tokens/<name>` still answer
   `405 method_not_allowed` with `Allow: DELETE, PATCH`.

6. **Out of scope.** Renaming the bootstrap token (it is outside the
   token table, ADR-006), aliases or several names for one token, bulk
   renames, renaming through `create`/`rotate`, and any change to a
   token's value, role or expiry as part of a rename (rotate or change
   role separately).

## Consequences

- A team relabels a token with one admin call or one CLI command while
  every caller keeps the value it already has; the old name becomes free
  for a different token, and the audit trail shows when, by which
  interface, and under which name the token continued.
- The schema version becomes 22. `rustflow db upgrade` (or `serve`'s
  startup upgrade) is required before a `renamed` row can be stored; a
  store on 21 reports as older, and every existing audit row survives the
  SQLite rebuild with its id.
- A `renamed` row names the token's new name; the name it had before is
  the one on the previous row for that token (its `created` row or an
  earlier `renamed`), so a reader tracing a token follows the chain of
  names oldest first.
- After a reuse of an old name, the audit rows for that name are the
  history of two tokens in creation order; this is accepted because the
  name is a mutable label and the role/expiry/actor on each row stay
  truthful.
- As with revocation and role changes, an admin request already
  authenticated before the rename commits may still complete.
- Tests: `crates/rustflow-storage/tests/rf105_tokens_store.rs`,
  `crates/rustflow-api/tests/rf105_tokens_api.rs`,
  `crates/rustflow-cli/tests/rf105_cli.rs`;
  `crates/rustflow-storage/src/pg_schema.rs` holds the PostgreSQL parity
  for migration 22 and `crates/rustflow-cli/tests/rf132_cli.rs` reverses
  it.
