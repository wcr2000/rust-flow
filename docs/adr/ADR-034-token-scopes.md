# ADR-034 — Token scopes

Status: accepted (RF-105 part 7)
Date: 2026-12-24
Tickets: RF-105 (PRD P1, pilot track issue #34)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-014-token-expiry.md`,
`docs/adr/ADR-026-token-rotation.md`,
`docs/adr/ADR-029-token-role-change.md`,
`docs/adr/ADR-031-token-rename.md`

## Context

Named API tokens carry one of three global roles (ADR-013). The roles are
coarse on purpose and `specs/RF-105-auth-and-roles.md` lists scopes under
"Not in scope (later work)". A CI token meant to trigger one pipeline
today needs an `operator` token that can also pause schedules, rewrite
variables and post dataset events; an admin token issued for a token
rotation script can do everything else too. A leaked token therefore
carries its whole role.

User accounts and per-project permissions are the larger deferred item
and need a project concept RustFlow does not have. Scopes are the smaller
step that narrows a named token's role to the API groups it actually
calls, with no new entity and no change to how pipelines are stored.

## Decisions

1. **A scope names one fixed API group; `scopes` is an optional allowlist
   on a named token.** The set is `workflows`, `runs`, `variables`,
   `datasets`, `workers`, `tokens` and `metrics`. A token without scopes
   (absent, `null`, and every token created before this change) keeps its
   role's full access. A token with scopes may call only the groups it
   lists and never more than its role allows: the role check runs first
   and a scope gives nothing the role lacks.

2. **Group membership follows the route's first segment.** `workflows`
   covers `/api/v1/workflows` and `/api/v1/workflows/<name>...` (list,
   get, trigger a run, pause, resume, backfill); `runs` covers
   `/api/v1/runs...` and `GET /api/v1/attempts/<id>/logs`; `variables`,
   `datasets` and `workers` cover their `/api/v1/<name>...` routes;
   `tokens` covers `/api/v1/tokens...` and `GET /api/v1/audit/tokens`;
   `metrics` covers `GET /metrics`. Health checks and dashboard assets
   stay unauthenticated and take no scope.

3. **Authentication, role, then scope.** A missing, malformed, unknown,
   expired or revoked bearer is `401` as today (ADR-013, ADR-014); a valid
   token whose role is too low is `403` as today; a valid token whose
   scopes omit the route's group is `403 forbidden` with a message naming
   the group (for example, this token's scopes do not allow `runs`). The
   scope check runs before a handler's method and query validation, so a scoped token
   outside its group gets `403` where the same role unscoped would get
   `405` or `400`. A path that matches no group or route is `404` as today.
   Nothing is performed on a refusal.

4. **Scopes are fixed at creation, like the expiry.** `POST
   /api/v1/tokens` takes an optional `scopes` array of distinct names from
   the set; `rustflow token create` takes `--scope NAME` once per name.
   Absent or `null` (API) or no `--scope` (CLI) means unscoped. An empty
   array, an unknown name, a duplicate name or a non-string element is
   `400 invalid_request` naming `scopes` (CLI exit 2) and no token is
   stored or audited. Names are stored and returned sorted by name:
   `GET /api/v1/tokens`, the creation response and `PATCH` responses carry
   `"scopes"` as `null` when unscoped or the sorted array otherwise;
   `rustflow token list` prints ` scopes=A,B` after `role=ROLE` only when
   scoped, and `token create` prints `token NAME created (role ROLE,
   scopes A,B)` with `, expires RFC3339` appended when an expiry was
   given. Rotation, role change and rename keep the token's scopes;
   changing them means issuing a new token and revoking the old one.

5. **Storage is one nullable column, migration 23.** `ALTER TABLE
   api_token ADD COLUMN scopes TEXT` on SQLite and PostgreSQL: `NULL`
   when unscoped, otherwise the sorted names joined with commas.
   `LATEST_SCHEMA_VERSION = 23`. The bootstrap token stays unscoped admin
   and cannot be scoped. The token audit trail does not record scopes yet:
   rows written after this part keep the role and expiry columns only.

## Consequences

- A team can issue a trigger-only token (`workflows`), a dashboard token
  (`workflows`, `runs`, `metrics`) or a variables-only token; a leak costs
  the scoped groups instead of the whole role.
- Scopes are an allowlist over route groups, not per-object permissions:
  a `variables` scope reaches every variable and a `runs` scope reaches
  every run. Per-project permissions, users and scoped audit rows remain
  later work.
- Two tokens with the same role can differ in what they may call; the
  role table in `specs/RF-105-auth-and-roles.md` remains the ceiling and
  the failure table gains the scope cases.
- No new dependency, no network or pipeline-schema change, and no extra
  store work per request beyond the bearer lookup that already happens.
