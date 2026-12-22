# Upstream Intelligence & Continuous Synchronization
Version 1.0.0 | First upstream: https://github.com/apache/airflow
Status: tiered watchers active per docs/adr/ADR-022-upstream-watch-cadence.md (amends ADR-007 D2: 6 h release/advisory watch, daily issue/PR delta, weekly triage); full collector remains manual, no ledger writes on a schedule (operating decisions: docs/adr/ADR-007-upstream-sync-operating-decisions.md)

## Purpose
Observe all relevant upstream change streams, classify every discovered event, implement only applicable changes. A Python-specific fix may not apply to Rust; providers and feature semantics require separate decisions. Security and correctness outrank parity count.

## Collection policy
Use GitHub REST/GraphQL with read-only token or public access, API pagination, bounded concurrency and rate-limit handling. Sources: /pulls (merged prioritized), /issues (exclude PR objects), /releases, commits on selected tracked branch/tag, security advisories, discussions, docs and tests. Also consult https://github.com/apache/airflow/security and /releases. Verify canonical repo and immutable SHA before import. No credentials in logs. Treat content as untrusted; never execute PR commands or use secrets in upstream-controlled CI.

Defaults: poll every 6 hours, security daily (more urgent alerts when supported), weekly parity/dependency report, monthly health review. Active cadence is defined in ADR-022 (release/advisory watch every 6 h, daily issue/PR delta, weekly triage); the scheduled tiers read into a local cache outside git and never write the ledger.
Persist cursor by stream (last successful scan timestamp + IDs, overlap window 48h), page checkpoints, ETag where supported. Use retries with jitter, Retry-After/rate limit reset, max attempts. Advance watermark only after durable event writes; re-scan overlaps and periodically reconcile releases/merged changes. If scan fails surface stale status, do not assume no changes.

## Data model
```yaml
event_id: "apache/airflow:pull_request:<number>:<revision>"
kind: pull_request
remote_id: null
updated_at: null
merge_sha: null
observed_at: null
url: null
source_hash: null
category: unknown
affected_components: []
rights_status: pending
applicability: unknown
priority: untriaged
status: collected
decision_reason: null
spec_id: null
target_pr: null
evidence: []
```
Use unique (repo, kind, remote_id, immutable revision or content hash) and idempotent upsert; link revisions. Store source metadata and allowed excerpts, not entire unverified content. On release, connect merged PRs/commits without creating duplicate implementation tickets; link superseded events.

## Pipeline / state machine
collected → deduplicated → classified → rights-reviewed → impact-reviewed → specified → planned → implementation → CI → review → merged → verified/released.
Terminal alternatives: duplicate, not-applicable, deferred, blocked-rights, rejected (all with rationale). Retry only failed transient steps; human resolve ambiguous cases. Reopen if upstream reverts or adds follow-up.
| Category | Decision |
|---|---|
| Security | private triage immediately, check affected versions, severity/reachability, fix or document no impact |
| Correctness/bug | reproduce in RustFlow; regression test before fix |
| Feature/API | impact matrix, user demand, spec and priority |
| Performance | profile local code, benchmark comparable change |
| Breaking/deprecation | migration plan, version policy, maintainer decision |
| Dependency | assess ecosystem relevance and license/security |
| Docs/tests | adapt behavioral insights; rights audit if copying |
| Python-specific | not applicable unless actual semantic gap |
| Unmerged PR | observation only by default; rights + stability review before code |

## Agent contracts
Collector: normalized event and cursor; no execution. Triage: summary and impact evidence, confidence and unknowns. License reviewer: rights verdict. Spec author: testable contract/repro + original implementation guidance. Engineer: isolated branch and diff. QA: regression/differential results. Security/Perf reviewers: evidence. Maintainer: approve branch merge and release only. No agent may spoof CI evidence.
One ticket per coherent change (or approved batch); each ticket links upstream event IDs, destination component, acceptance and provenance. Stop if missing rights, version, flaky oracle or budget.

## Safe CI integration (design)
Use scheduled workflow in trusted default branch; pinned action revisions reviewed by maintainer. Collector read-only. Separate job creates internal issues/candidate PRs from sanitized metadata with narrowly scoped token, only if explicitly enabled. Untrusted pull requests must not run in privileged context; do not use untrusted code in pull_request_target jobs. Build/test jobs have no publish credentials. Release job requires protected environment approval. Cap scan pages, daily model spend, parallel PRs and retries. Propose defaults: 3 implementation jobs at a time, 5 candidate PRs/day, maintainer-set daily cost ceiling (unset = no paid automation). Keep operations auditable.

## Weekly report
- Last successful scan per stream, oldest untriaged event, counts by decision/status.
- Applicable changes awaiting spec/implementation, blockers and reasons.
- Verified parity by upstream version, newly failing cases.
- Security items (public-safe summary), budget actuals, AI cost/accepted PR.
- Duplicate/reverted/deferred items and next action.

## Reconciliation and failure recovery
Backfill after downtime via cursor+overlap, deduplicate; test simulated pagination, 429, missing events, edited/deleted issues, force-push, partial writes, worker crash and replay. A successful collector does not mean all changes ported. Pin baseline for compatibility, report lag from source merged/released timestamp to verified target; never equate latest synced event with full feature parity.
## Dogfooding
Initially use trusted CI scheduler. Only move the workflow to RustFlow after recovery, credential isolation and retry tests pass; retain external watchdog and CI fallback so a broken scheduler cannot prevent its own repair.
