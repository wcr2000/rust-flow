# Upstream baseline

| Field | Value |
|---|---|
| Upstream repository | https://github.com/apache/airflow |
| Release | Apache Airflow 3.4.1 (latest stable when pinned) |
| Release date | 2026-12-11 (per the official release notes) |
| Git tag | `3.4.1` (annotated tag object `6d7e0137e4db43f3fd66cf311c984460f838e261`) |
| Commit SHA | `d598b0dce41b5718769a4162c76da183246ab84b` |
| Pinned on | 2026-12-18 |
| License (repository level) | Apache-2.0, to be re-verified per file at the SHA before any import |

## Evidence

- Tag and commit read with `git ls-remote --tags https://github.com/apache/airflow.git`
  on 2026-12-18 (`refs/tags/3.4.1` and `refs/tags/3.4.1^{}`).
- Release notes: https://airflow.apache.org/docs/apache-airflow/3.4.1/release_notes.html
  (the "stable" release notes listed 3.4.1, dated 2026-12-11, as the newest release).

## Rules

- Behavior comparisons and fixtures reference this SHA, not a branch.
- Moving the baseline requires a maintainer decision and an ADR, plus a
  review of upstream changes between the old and new SHA (see
  [docs/sop/UPSTREAM_SYNC.md](../docs/sop/UPSTREAM_SYNC.md)).
- A repository-level license does not prove the rights of every file. Before
  importing any material, follow [docs/sop/LICENSE_POLICY.md](../docs/sop/LICENSE_POLICY.md).
