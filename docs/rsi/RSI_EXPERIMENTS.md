# RSI Experiments
One row per hypothesis, written before the code and completed after the
measurement. Columns: metric is the one from `RSI_BENCHMARKS.md`; result is
`accepted`, `rejected` or `open`. A rejected row keeps its numbers.

| ID | Iteration | Candidate | Hypothesis (measurable) | Baseline | Candidate | Decision | Evidence |
|---|---|---|---|---|---|---|---|
| E-000 | RSI-000 | Adopt RSI protocol and record the baseline | n/a — initialization; no system change claimed | baseline recorded below in `RSI_BENCHMARKS.md` | unchanged | accepted (process only) | `docs/adr/ADR-040-recursive-self-improvement-loop.md` |

## Next experiment (to be filled by RSI-001 before any code)
- Candidate: B01 — publication-ready benchmark numbers from the 2026-12-21 result set
- Hypothesis: publishing one single-host benchmark summary raises
  `benchmarks_published_sets` from 0 to 1 with no change to other metrics
- Expected result: accepted if the numbers reproduce from the recorded runs
  and match `BENCHMARK_PROTOCOL.md` disclosure rules
- Rollback: revert the docs commit
