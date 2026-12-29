# ADR-040 — Recursive self-improvement loop alongside the upstream parity workflow

Status: accepted
Date: 2026-12-29
Tickets: process record (no RF id) — maintainer request 2026-12-29
Builds on: `docs/sop/BENCHMARK_PROTOCOL.md`, `docs/sop/UPSTREAM_SYNC.md`,
`docs/adr/ADR-007-upstream-sync-operating-decisions.md`,
`docs/adr/ADR-022-upstream-watch-cadence.md`, `docs/adr/ADR-038-rf201-scope-providers-and-api-adapter.md`

## Context

RustFlow's work loop today is upstream-driven: the collector and triage feed
`specs/`, the specs feed implementation, and the hourly loop takes one unit,
merges behind the gates and (when a user-visible change lands) ships a
release. Nothing in that loop asks whether the engine, its tests, its
benchmarks, its documentation or the agent workflow itself is getting
better. Work is chosen by what Apache Airflow changed. With the spec queue
empty (33 specs: 32 implemented, RF-201 part implemented, 0 unchecked
acceptance boxes on 2026-12-29), the loop also needs a second source of
work that is not invented scope.

The maintainer asked (2026-12-29) for a Recursive Self-Improvement loop in
the shape of the supplied RSI protocol: observe, evaluate against a
baseline, identify, prioritize, hypothesize, implement in isolation,
validate, compare, select, learn, repeat — with persistent state files and
an iteration report, under the existing human-oversight rules.

## Decisions

1. Adopt the protocol as `docs/sop/RSI_PROTOCOL.md`. Its state lives in
   `docs/rsi/` (`RSI_STATE.md`, `RSI_BACKLOG.md`, `RSI_EXPERIMENTS.md`,
   `RSI_BENCHMARKS.md`, `RSI_MEMORY.md`, `RSI_CHANGELOG.md`). It binds
   `rustflow-hourly-loop` and any run the maintainer authorizes.
2. Two loops, one gate set. Upstream parity keeps P1 priority (issue #33).
   RSI candidates compete in the same backlog and the same gates
   (`AGENTS.md`, `LICENSE_POLICY.md`, ADRs); one run performs one unit —
   either a parity unit or an RSI unit.
3. A candidate is accepted only when (a) every mandatory gate passes (fmt,
   clippy, test, cargo-deny; `BENCHMARK_PROTOCOL.md` for any performance
   claim), (b) at least one metric defined in `RSI_BENCHMARKS.md` improves,
   or a named defect is removed with a test that failed before the change,
   (c) no unacceptable regression is introduced, (d) the result is
   reproducible from the recorded commands and commit, and (e) rollback is
   the revert of the merge (or the previous tag).
4. Evaluation criteria are protected. Workflows, the `AGENTS.md` gates,
   `LICENSE_POLICY.md`, `BENCHMARK_PROTOCOL.md`, `RSI_PROTOCOL.md` and
   existing test expectations are never edited so a candidate can pass;
   changing a criterion needs its own ADR and maintainer approval
   (`AGENTS.md` rule 6).
5. Human oversight is unchanged. The agent merges only its own gate-green
   PR and ships at most one release per run under the standing
   authorization; repository visibility, credentials and billing, protected
   policies and production deployment stay with the maintainer.
   Experiments run in isolated branches or worktrees.
6. Budgets: one unit per run, the loop's 100-iteration cap, one release per
   run. The loop stops when a budget is spent or no candidate demonstrates a
   measurable gain, and says so.
7. State files travel with the change: an accepted unit updates
   `RSI_STATE.md`, `RSI_EXPERIMENTS.md`, `RSI_BENCHMARKS.md` (if a metric
   moved), `RSI_CHANGELOG.md` and `RSI_MEMORY.md` in the same PR. A rejected
   experiment worth remembering is recorded in a docs-only PR. Every
   iteration report carries the protocol's report fields.

## Consequences

- Each run reports not only the merged change but the metric it moved (or
  that none moved), the decision and the lesson; the loop can choose work
  from measurements when the upstream queue is empty.
- Overhead is a small docs update per unit; the backlog (`RSI_BACKLOG.md`)
  needs manual seeding at first and is then maintained by the loop.
- Risk: an agent rewarding itself with cosmetic metric changes. Mitigated by
  fixed metric definitions with reproduce commands in `RSI_BENCHMARKS.md`,
  protected criteria (decision 4), the no-cherry-picking rule
  (`AGENTS.md` rule 6) and maintainer review of releases and of this
  protocol.
- Internal benchmark numbers stay internal until published per
  `BENCHMARK_PROTOCOL.md`; RSI metrics are engineering signals, not
  marketing numbers.
