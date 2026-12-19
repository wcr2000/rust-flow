# ADR-007: Upstream sync operating decisions

Status: accepted (maintainer delegated the four open questions to the agent)
Date: 2026-12-19
Tickets: none (upstream sync operations; closes the open questions in `upstream/reports/weekly-2026-12-18.md`)

## Context

The first full sync of `apache/airflow` (2026-12-18) collected 73,791 events
and left four decisions with the maintainer: the `rules-v1` classifier
fallback, the absence of any schedule, `rights_status: pending` on 25,464
events, and the private security report living in the repository. The
maintainer delegated the calls ("คุณก็ไปตัดสินสิ"); this ADR records them.

## Decisions

### D1 — Keep `rules-v1` as is; no bulk re-triage

- The 653 `classified` events are a **candidate pool, not a work queue**.
  Work starts only when a maintainer picks an item.
- The 328 events whose category is `unknown` stay `unknown` and `untriaged`.
  The classifier does not guess a category for them; a human sets one before
  any specification is written.
- The 23,669 `deferred` events are an archive. They are not bulk-triaged.
- A classifier change ships as a new version (`rules-v2`), is applied with
  `--skip-fetch`, and the before/after counts go in the next weekly report.
  The ledger JSONL is never edited by hand.

### D2 — Manual, ad hoc cadence; no scheduler and no paid automation

- No GitHub Actions schedule and no paid model calls in the sync. Reasons:
  each run rewrites ~43 MB of committed ledger (repo growth), the Actions
  `GITHUB_TOKEN` cannot read `apache/airflow` within the unauthenticated rate
  limit, and a scheduled writer would need a PAT stored as a secret.
- Run the collector on demand (a triage/planning session, or at most weekly).
  The collector stays read-only; opening upstream-derived issues (cap 5/day)
  belongs to a triage session, never to an unattended schedule.
- Before any schedule is activated: move the ledger out of git, add a scoped
  read-only PAT secret, and pick an interval. That needs a new ADR.

Runbook (paths outside the repo are the local cache):

```sh
python3 scripts/upstream_sync.py \
  --db <cache>/upstream_sync/db.sqlite \
  --out-dir upstream/events \
  --cursor-file upstream/cursors.json \
  --stats-file <cache>/upstream_sync/stats.json
# re-classify and re-export only (no API calls):
python3 scripts/upstream_sync.py --skip-fetch --db ... --out-dir upstream/events \
  --cursor-file upstream/cursors.json --stats-file <cache>/upstream_sync/stats.json
```

### D3 — `pending` is the archive default; the rights gate is at spec time

- All 25,464 applicable/deferred events keep `rights_status: pending` on
  purpose. `pending` does not block reading metadata, triage or discussion;
  it blocks writing a spec or implementation from the event.
- The default route for any parity item is **method B, specification-based**
  (`docs/sop/LICENSE_POLICY.md`): the spec states behaviour, contracts and
  edge cases with upstream references; the implementation is written from the
  spec without copying upstream code, tests or long quoted text. Method C
  (licensed port) is an exception that needs its own review.
- Rights review is per feature, not per event: the record lives in
  `legal/provenance/<RF-id>.yaml` and lists the upstream refs the spec cites.
  Events are not individually re-labelled.
- Tickets #12, #13, #14, #15 and #16 (opened 2026-12-18) cite upstream PRs and
  issues only as behaviour references; method B applies when they become specs.

### D4 — `security-private.md` stays in the private repo; public visibility is gated

- `upstream/reports/security-private.md` remains tracked in this private
  repository, readable by collaborators only. Its content is never copied
  into public issues, PRs or release notes; the weekly report carries the
  public-safe summary.
- Before the repository is made public, mirrored, or transferred to a
  public host: remove `upstream/reports/security-private.md` from the tree
  and from git history (or move it to a separate private repo), and keep only
  the public-safe summary. Advisory metadata itself comes from public GitHub
  advisories; the synthesized report is the artifact to gate.
- Making the repo public without that scrub is a release blocker.

## Consequences

- The weekly report's "Blockers" and "Next actions" items 3 and 4 are answered
  by D2 and D3; later reports link this ADR instead of re-listing them.
- No ledger, cursor or report file changes because of this ADR.
- Repo visibility and merge/release approvals remain human actions
  (`AGENTS.md` rule 1).
