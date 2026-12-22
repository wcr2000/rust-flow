# ADR-022: Upstream watch cadence (tiered, outside-git cache)

Status: accepted (maintainer authorized 2026-12-22 in Discord)
Date: 2026-12-22
Tickets: none (upstream sync operations; amends ADR-007 D2)

## Context

ADR-007 D2 kept Apache Airflow upstream synchronization on a manual,
on-demand cadence: the full collector rewrites a ~43 MB committed ledger
(`upstream/events/*.jsonl`), a scheduled GitHub Actions run cannot read
`apache/airflow` at the needed rate without a stored PAT, and a schedule
would write repository history on every poll. The committed ledger holds
73,791 events; the 2026-12-18 sync produced 653 `classified` candidates,
from which a triage session opened five tickets and closed all five as
not-applicable or deferred. Poll frequency was not the bottleneck — triage
and implementation capacity is.

The maintainer asked for frequent upstream awareness (new Airflow releases
and security advisories, recent merged PRs and issues) without the
repo-growth and rate-limit costs that D2 rejected. This ADR splits the one
heavy manual run into three bounded, lightweight tiers that read upstream
into a local cache outside git and never write the ledger on a schedule.

## Decisions

### D1 — Tier 1: release and security advisory watch, every 6 hours (no LLM when unchanged)

- A read-only monitor runs every 6 h on the Hermes host (mywin), not in
  GitHub Actions. It calls only the GitHub releases endpoint
  (`repos/apache/airflow/releases`, first page) and the public advisories
  endpoint filtered to `ecosystem=pip&affects=apache-airflow`.
- It prints one deterministic signature line (latest stable release tag and
  published date, first six releases, advisories with `updated_at`), keeps
  the detailed snapshot in `%LOCALAPPDATA%/hermes/cache/rustflow-upstream/`
  (outside the repository) and never commits to git.
- The Hermes cron wakes an agent only when the signature changes. Unchanged
  ticks are silent no-change ticks with zero model calls.
- The agent reports, in Thai: a new stable Airflow release (tag, date,
  core-scope release-note highlights) and/or newly changed advisories
  (GHSA id, severity, date only; no exploit details). It states that moving
  `upstream/BASELINE.md` remains a maintainer decision plus an ADR.
- Budget: at most 4 GitHub API requests per run (~16/day), 1 page each for
  releases and advisories. Token: read-only `GITHUB_TOKEN` from the local
  `.env` on the Hermes host; never stored in the repo, logs, or Actions.

### D2 — Tier 2: daily issue/PR delta, script-only (no model)

- Once per day (08:30 local) a deterministic Hermes `no_agent` script runs
  `GET /repos/apache/airflow/issues?state=all&sort=updated&direction=desc&since=<cursor-2h>`
  (issue and PR objects share this endpoint), paginated up to 10 pages of 100.
- It reuses the repo's `rules-v1` classifier
  (`scripts/upstream_sync.py: classify`) so candidate selection stays
  identical to the ledger. A candidate is an event classified `applicable`
  with `status=classified`, a known category and priority `p0`/`p1`/`p2`;
  open issues must also have been created in the last 7 days (a bot comment
  on an old issue is not fresh signal). Unmerged PRs, provider-only changes,
  docs/tests, dependency bumps and archived backlog stay excluded.
- Candidates are appended to a local queue
  (`.../cache/rustflow-upstream/candidates_queue.jsonl`). The script prints
  a short Thai digest ONLY when the queue gained entries (empty stdout means
  Hermes delivers nothing). Security-related items are counted but never
  detailed in the digest.
- Cursor and seen-key state live in the local cache. The ledger
  (`upstream/events/`), cursors and reports in the repo are not touched.

### D3 — Tier 3: weekly triage session, bounded writes

- One agent session per week (Monday 10:00 local) processes at most 12
  untriaged queue entries, oldest first. It is read-only on the repository.
- For each candidate it verifies the upstream merge SHA via the API where
  applicable, compares against `origin/main` specs/docs, and assigns one of
  `not-applicable`, `deferred` (owned by a later RF phase) or `actionable`.
- `actionable` items may open at most 2 new issues in `ferrunox/rustflow` per
  run, labelled `upstream` (plus `category:bug` for bug fixes when the label
  exists), with the upstream URL, verified SHA and a method-B note
  (specification-based original implementation, ADR-007 D3). Duplicates of
  existing upstream-labelled issues are skipped. Security items are never
  opened publicly.
- Processed keys are recorded in the local cache; a per-date triage note is
  written under `.../cache/rustflow-upstream/triage/`. Reports are not
  committed to git in this version; moving triage notes into
  `upstream/reports/` stays a manual maintainer action.
- The weekly reply reports counts per verdict, opened issue URLs, remaining
  queue, and upstream release lag (latest stable tag vs pinned baseline). If
  the queue is empty the run is silent.

### D4 — Guardrails and boundaries

- The full collector (`scripts/upstream_sync.py`) and any ledger export stay
  on-demand manual, exactly as ADR-007 D2 requires; no scheduled job runs it
  or commits `upstream/events/`.
- No schedule may write the repository, `upstream/BASELINE.md`, the ledger
  cursors, or security details. The only automated repo write is the weekly
  triage's capped issue creation.
- Total scheduled upstream traffic is bounded to about 4 release/advisory
  watch requests per 6 h plus at most 10 issue-list pages per day, using one
  read-only token from the local `.env`.
- A classifier change still ships as a new rules version (`rules-v2`) and is
  applied manually; the lightweight scripts call the current classifier.
- ADR-007 D1, D3 and D4 remain in force. D2 is amended only for these three
  tiers; the prohibition on scheduling the full ledger collector stands.

## Consequences

- New stable Airflow releases and security advisories surface within 6 h
  instead of waiting for an ad-hoc sync; recent core bug/feature changes
  surface daily.
- The 43 MB ledger no longer churns in git; no GitHub Actions schedule or
  repository secret is added.
- Weekly triage cost is bounded (at most 12 candidates and 2 issues opened);
  implementation loop capacity stays the limiting factor for parity.
- Local caches on the Hermes host are disposable; deleting them resets the
  Tier-2 cursor to the last 24 h and rebuilds the release snapshot on the
  next watch tick.
