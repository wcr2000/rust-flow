# ADR-026 — Rotate a named token in place

Status: accepted (RF-105 part 4)
Date: 2026-12-22
Tickets: RF-105 (PRD P1, pilot track issue #34)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-014-token-expiry.md`,
`docs/adr/ADR-015-token-audit-trail.md`

## Context

Parts 1–3 gave RustFlow named API tokens with a role, an optional expiry,
revocation without a restart and an append-only audit trail
(ADR-013, ADR-014, ADR-015). RF-105 deferred rotation: "a token that needs
a different lifetime is replaced by creating a new named token and
revoking the old one".

That two-step replacement changes the name, needs a new role decision and
leaves two audit rows (`created`, then `revoked`) for what a team does on
a schedule — a CI token that expires every quarter. A rotation keeps the
name and role a deployment already refers to and the audit trail a
`rotated` event, while the old secret stops working immediately.

## Decisions

1. **Rotation replaces the value and the expiry of the same named token.**
   `POST /api/v1/tokens/<name>/rotate` (admin only) or
   `rustflow token rotate NAME [--expires-at RFC3339]`. A new value is
   generated like creation (32 random bytes, 64 lowercase hex characters)
   and only its SHA-256 hash is stored in place of the old one; the value
   is shown once, in the rotation response or on stdout. The name, the
   role and `created_at` do not change. Changing the role is not part of
   rotation: that is a new named token.

2. **The old value stops working on the next request.** The hash is
   replaced in the row; bearer authentication looks up by hash on every
   request (ADR-013 D3), so nothing else is needed and there is no grace
   period and no secret to clean up. A request already authenticated
   before the commit that rotates the token may still complete, as with
   revocation.

3. **The expiry is replaced, not carried over.** A rotation without an
   expiry (no field, `null`, an empty body, or the CLI without
   `--expires-at`) gives the rotated token no expiry; a given expiry must
   be in the future, the same rule as creation (ADR-014). Carrying the old
   expiry forward would make rotating a token that is about to expire
   useless, and a nullable field with "keep" semantics has no clear
   default in an optional body.

4. **An expired token can be rotated; a revoked one cannot.** Rotating an
   expired token is the renewal path: it gets a new value and a new
   lifetime. Revocation stays terminal (ADR-013 D2): a revoked name is
   reserved and cannot come back through rotation; the API answers `409
   conflict` and the CLI exits 1. A revoked name is replaced by creating a
   differently named token.

5. **Rotation is audited as `rotated`.** One row is inserted in the same
   transaction as the hash update, carrying the time, the actor (`api` or
   `cli`), the unchanged role and the new expiry — never the value or the
   hash (ADR-015). Refused rotations (unknown name, revoked token, bad or
   non-future expiry, bad name or value, a value another row holds) write
   nothing and leave the old value in place. Migration 19 widens the
   `token_audit.action` check to `created`, `revoked`, `rotated`: SQLite
   rebuilds the table keeping rows and ids, PostgreSQL drops and re-adds
   `token_audit_action_check`.

6. **Out of scope.** Users, per-project permissions, scopes, changing a
   token's role or name, bulk rotation, a grace period for the old value,
   rotating the bootstrap token (it is outside `api_token`, ADR-013), and
   retention or cleanup of audit rows.

## Consequences

- A team renews a token with one admin call and keeps the same name and
  role; the old secret is dead at the next request and the audit trail
  shows when, by which interface and with which expiry the rotation
  happened.
- The schema version becomes 19. `rustflow db upgrade` (or `serve`'s
  startup upgrade) is required before the `rotated` action can be stored;
  a store on 18 reports as older, and every existing audit row survives
  the SQLite rebuild with its id.
- A token value printed by `rotate` cannot be recovered; losing it means
  rotating again. The CLI prints it once, exactly like `create`.
- Tests: `crates/rustflow-storage/tests/rf105_tokens_store.rs`,
  `crates/rustflow-api/tests/rf105_tokens_api.rs`,
  `crates/rustflow-cli/tests/rf105_cli.rs`; the migration reversal in
  `crates/rustflow-cli/tests/rf132_cli.rs` and the PostgreSQL parity in
  `crates/rustflow-storage/src/pg_schema.rs` cover migration 19.
