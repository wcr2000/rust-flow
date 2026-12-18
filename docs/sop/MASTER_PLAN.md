# Master Plan — From Pilot to Open Source Lab
Version 1.0.0 | Owner: Watchara Noisriphan (@wcr2000)
All phases below are proposed, not time or revenue guarantees.

## Strategy
Start with one reliable workflow engine; reuse research, provenance, CI, benchmark and upstream automation across future permissively licensed projects. Choose a broad GitHub Organization name if multiple products are planned; founder account wcr2000 as owner/maintainer. No organization or repository has been created by this package. Verify names, package availability, branding, owner account recovery and 2FA before public launch. Initially a single monorepo, later shared tooling as it stabilizes.

## Milestones
| Phase | Deliverables | Exit gate | Rough planning horizon |
|---|---|---|---|
| 0 Discovery | workload interviews, upstream pinned version, license gate, competitor/baseline measurements, repo decisions | maintainer approves P0, budget and target users | 1–2 weeks |
| 1 Engine | DAG schema/validation, transactional scheduler/local executor, CLI, SQLite, logs | deterministic DAG and retries pass; crash/restart no silent loss | 2–4 weeks |
| 2 Usable MVP | cron, timezone policy, API, distinct dashboard, persisted outputs, basic security | representative pipeline parity + recovery + migration docs | 3–5 weeks |
| 3 Pilot | PostgreSQL/worker prototype, limited Python bridge, catchup/backfill/sensor subset | 3 representative pilot workloads, reconciliation, migration rollback, published benchmark | 4–8+ weeks |
| 4 Production readiness | auth/RBAC, secret handling, isolation, HA fencing, ops runbooks, independent security review | threat model controls tested, fault drills, support ownership | evidence-driven |
| 5 Public ecosystem | releases, docs, community, upstream sync CI, sponsors | traceable release, reproducible results, maintainer capacity | continuous |
| 6 Expansion | score next candidate, validate demand, reuse tooling | no outstanding critical maintenance blockers and approved capacity | not scheduled |

Durations are rough estimates for planning, not commitments. Distributed correctness and Airflow compatibility may take substantially longer. Keep P0 small; support no feature before tests.

## Backlog order
P0 RF-001–008 as in PRD: schema → DAG graph → storage/state → execution → retries/recovery → cron → API/CLI → logs/dashboard. After core correctness, benchmark early. P1 distributed, import, historical interval semantics, security. P2 provider compatibility, migration widening, autoscaling and advanced triggers. Each epic becomes small PRs with acceptance, provenance and rollback.

## Pilot migration
1. Inventory DAGs/operators/sensors/XCom, schedules/timezones/logical dates, connections/secrets, retries, pools, backfill, provider dependencies and business criticality.
2. Classify supported/partial/unsupported; select low-risk ETL scripts. Preserve Python business logic in isolated runtime. Convert orchestrator metadata explicitly; never execute arbitrary DAG imports in trusted control plane.
3. Shadow run on read-only sources and separate sinks; compare business results and logical intervals; check idempotency and cost. Do not double-write production.
4. Run fault drills and backfill in staging; map secrets without copying plaintext; validate alerting and operational ownership.
5. Approve switch: pause old scheduler, drain unfinished work, reconcile run keys/intervals, activate new schedule. Keep old deployment and backup until agreed observation window.
6. Rollback: stop new submissions, reconcile in-flight external side effects, restore old schedule from last completed interval and recover safe backup. Never assume replay of external writes is safe.

## Capacity & spending
Maintain backlog WIP limits (initial 3 implementation tasks); record model tokens/cost, CI minutes, human review time, hardware spend. Set monthly AI/infra ceiling with founder before paid automation. Prefer local tests and cached fixtures; no cloud resource creation without authorization. Quarterly review real cost per accepted PR, incident burden and retention.

## Governance and release
Branch main protected where available; required independent verification and human approval. Use stable releases, compatibility statement and support window. Publish signed artifacts/checksums/SBOM, reproduce installation and migration. Adopt contribution/DCO, conduct, security and governance docs. If solo maintainer, defer high-risk release until external review available. Use GitHub Teams/roles only as needed; no need for separate repos immediately.
## Adoption and funding
Share transparent build-in-public reports, reproducible benchmarks, docs and migration guide; invite 3 pilot users for feedback. Community feedback before expanding. Sponsorship, corporate grants, managed hosting, paid support/migrations/training are optional; never lock previously promised core features to force Enterprise. Check grant eligibility and actual demand before projecting revenue.
## Expansion gate
Require tested releases, documented support scope, resolved critical/high risks, acceptable upstream backlog, active maintainer capacity, actual pilot adoption and reusable shared tooling. Then score candidates under PROJECT_SCORING. AI speed alone does not justify more repos.
## First sprint checklist
- [ ] Choose provisional org/repo identity; verify name and rights before publication.
- [ ] Pin Airflow stable baseline/version and get licensed fixtures.
- [ ] Collect 3 representative DAGs (sanitized) and resource baseline.
- [ ] Approve PRD + architecture ADR + workload acceptance.
- [ ] Initialize local workspace only when authorized; create license/provenance policy and CI.
- [ ] Implement RF-001/002 with tests first.
- [ ] Record actual progress and next blockers.
