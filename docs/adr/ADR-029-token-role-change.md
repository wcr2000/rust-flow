# ADR-029 — Change the role of a named token in place

Status: accepted (RF-105 part 5)
Date: 2026-12-23
Tickets: RF-105 (PRD P1, pilot track issue #34)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-014-token-expiry.md`,
`docs/adr/ADR-015-token-audit-trail.md`,
`docs/adr/ADR-026-token-rotation.md`

## Context

Parts 1–4 gave RustFlow named API tokens with a role fixed at creation,
an optional expiry, in-place rotation of value and expiry, immediate
revocation and an append-only audit trail. ADR-026 D1 kept the role out
of rotation ("Changing the role is not part of rotation: that is a new
named token"), so promoting a CI token from `operator` to `admin`, or
demoting a shared token after a job ends, still meant creating a
differently named token, copying the new value into every caller and
revoking the old one. That loses the name callers already hold, leaves
two audit rows for one role decision, and makes a demotion more work
than the role it protects against.

## Decisions

1. **A role change replaces the role of the same named token.**
   `PATCH /api/v1/tokens/<name>` (admin only) with the body
   `{"role":"admin|operator|viewer"}`, or
   `rustflow token role NAME --role ROLE`. The name, the value, its hash,
   the expiry and `created_at` do not change; the token's existing value
   is checked against the new role on its very next request. Changing the
   role is separate from rotation (ADR-026): rotation replaces the secret
   and the expiry, a role change touches neither.

2. **A role change is audited as `role_changed`.** One row is inserted in
   the same transaction as the role update, carrying the time, the actor
   (`api` or `cli`), the role the token has from then on and its unchanged
   expiry — never the value or the hash (ADR-015). Setting the role the
   token already has is a no-op: it returns the record (`200` / exit 0),
   writes nothing and records no row. Migration 20 widens the
   `token_audit.action` check to `created`, `revoked`, `rotated`,
   `role_changed`: SQLite rebuilds the table keeping rows and ids,
   PostgreSQL drops and re-adds `token_audit_action_check`.

3. **Revocation stays terminal; expiry does not block a role change.** A
   revoked token's role cannot be changed (`409 conflict`, CLI exit 1) and
   the refused change writes nothing; the name stays reserved (ADR-013
   D4). An expired token can change role — expiry only stops
   authentication (ADR-014) — and stays expired, because a role change
   does not extend or replace the expiry.

4. **Only an admin changes a role, and only the role is in the body.** The
   endpoint sits under the same admin gate as the other `/api/v1/tokens`
   routes (ADR-013 D5): `viewer` and `operator` get `403 forbidden`. The
   body is a JSON object with exactly `role`: an unknown field, a
   non-string or unknown role, a missing `role` or a non-object is `400
   invalid_request` and changes nothing. An invalid name in the path is
   `400`, a query string is refused, an unknown name is `404 not_found`,
   and other methods on `/api/v1/tokens/<name>` answer `405
   method_not_allowed` with `Allow: DELETE, PATCH`.

5. **Out of scope.** Renaming a token, changing the role of the bootstrap
   token (it is always `admin`, ADR-013 D3), per-project roles, scopes,
   editing the expiry in place (rotate instead, ADR-026), and bulk role
   changes.

## Consequences

- A team promotes or demotes a token with one admin call while every
  caller keeps the name and the value it already has; the audit trail
  shows when, by which interface, and which role the token has from then
  on.
- The schema version becomes 20. `rustflow db upgrade` (or `serve`'s
  startup upgrade) is required before a `role_changed` row can be stored;
  a store on 19 reports as older, and every existing audit row survives
  the SQLite rebuild with its id.
- A `role_changed` row carries the new role; the role before the change is
  the one on the previous row for that token (the `created` row or an
  earlier `role_changed`), so the history stays readable oldest first.
- A demotion is only as strong as the next request: a request already
  authenticated before the commit may still complete, as with revocation
  and rotation.
- Tests: `crates/rustflow-storage/tests/rf105_tokens_store.rs`,
  `crates/rustflow-api/tests/rf105_tokens_api.rs`,
  `crates/rustflow-cli/tests/rf105_cli.rs`; the migration reversal in
  `crates/rustflow-cli/tests/rf132_cli.rs` and the PostgreSQL parity in
  `crates/rustflow-storage/src/pg_schema.rs` cover migration 20.
