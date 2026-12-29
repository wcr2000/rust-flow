# RSI State
Last updated: 2026-12-29 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-000 — protocol adopted, baseline recorded, no improvement claimed yet |
| Last accepted change | — (RSI-000 is the adoption itself) |
| Next iteration | RSI-001 — take the top-ranked item from `RSI_BACKLOG.md` |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (commit `ff1a820`, 2026-12-29)
- Release: `v0.1.0`, published, 9 assets
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 39 files (38 before this iteration), highest `ADR-040` (this iteration)
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 4 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-21), none published yet

## Open questions for the maintainer
- Whether kind-profile benchmark numbers (issue #24) get published under `BENCHMARK_PROTOCOL.md`; the loop only measures until then.

## Where things live
- Baseline metrics and how to reproduce them: `RSI_BENCHMARKS.md`
- Ranked candidates: `RSI_BACKLOG.md`
- Experiments, one row each: `RSI_EXPERIMENTS.md`
- Validated lessons: `RSI_MEMORY.md`
- Accepted and rejected iterations: `RSI_CHANGELOG.md`
