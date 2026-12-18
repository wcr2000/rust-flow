# Project Scoring & Discovery
Version 1.0.0 | Owner: Lab product maintainer

## Discover
Search https://github.com/trending, https://github.com/topics, GitHub API, https://landscape.cncf.io/, https://ossinsight.io/, https://ecosyste.ms/, https://scorecard.dev/. Foundations: Apache (https://github.com/apache), CNCF, Linux Foundation, Eclipse, OpenJS, LF AI & Data, FINOS, NumFOCUS, PSF. Include independent repos. Deduplicate forks/mirrors; prefer maintained upstream.
Record per candidate: canonical repo, license/file exceptions, snapshot date (UTC), latest stable tag + SHA, primary language, stars/forks/contributors, releases/commits in 90 days, open issues/PRs, adoption evidence, pain issues with links, stack requirements, rival Rust alternatives and user interviews. Never infer adoption from stars alone.

## Weighted score (0–100)
Score each 0–10; score = sum(weight × rating / 10).
| Criterion | Weight | 0 / 5 / 10 anchors |
|---|---:|---|
| Adoption | 20 | no proof / active community / verified widespread use |
| CPU/RAM pain | 20 | no issue / repeat reports / reproduced material pain |
| Infrastructure complexity | 15 | simple / multiple components / measurable deployment friction |
| Licensing fit | 15 | blocked / review needed / verified permissive scope |
| Compatibility feasibility | 10 | impractical / limited subset / feasible contracts + tests |
| Monetization | 10 | unclear / support interest / validated paying need |
| Competitive opportunity | 10 | solved by alternatives / niche gap / clear underserved need |

Unknown = null, not zero; with missing criteria calculate lower/upper bounds by substituting 0/10, mark provisional; no priority decision without sufficient evidence. Each score requires source and rationale; two reviewers resolve material disagreement. License, safety, capacity and user demand are hard gates independent of numeric score.

## Decision
80–100 priority; 65–79 investigate; 50–64 backlog; below 50 reject. Thresholds proposed, recalibrate with pilot. High score does not imply market demand. Validate with at least 3 representative user/workload conversations (proposed). Run baseline benchmark before committing a rewrite; compare existing alternatives and tuning upstream.

## Research candidates — not verified scores or current license assertions
| Reference | Problem to investigate | Proposed track |
|---|---|---|
| apache/airflow | orchestration footprint | RustFlow pilot |
| apache/jmeter | load testing | RustMeter |
| celery/celery | task queue overhead | RustQueue |
| jenkinsci/jenkins | CI overhead/plugin migration | RustCI |
| mlflow/mlflow | lifecycle/tracking | RustML |
| apache/kafka | streaming overhead; existing Rust rivals | RustStream |
| apache/superset | BI deployment; distinct UI | RustBI |
| apache/skywalking | observability | RustTrace |
| keycloak/keycloak | identity; high security bar | RustIdentity |
| prometheus/prometheus | monitoring resource use | RustMetrics |
| opensearch-project/OpenSearch | search overhead and ecosystem | Research only |

Study Apache DataFusion/Ballista, Apache Iggy, Quickwit, Astral uv/Ruff and uutils as alternatives or design lessons; do not assume full replacement. Names provisional; verify rights and registry availability before publication.

## Record template
```yaml
repo: null
observed_at: null
release: null
commit_sha: null
metrics: {stars: null, forks: null, active_installations: null}
sources: []
problem_evidence: []
alternatives: []
license_gate: pending
ratings: {adoption: null, resource_pain: null, complexity: null, licensing: null, compatibility: null, monetization: null, opportunity: null}
score: null
decision: research
risks: []
reviewer: null
```
Store catalog in research/project-catalog.json and per-project scorecards in research/. Re-evaluate quarterly, after major release or when evidence changes. Do not start a second project until MASTER_PLAN gate passes.
