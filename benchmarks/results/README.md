# Results

Runs land here as `<date>/<commit>/<profile>/` with the operator's manifest and report, and the raw
files per `<workload>/<engine>/repeat-NN/` (`window.json`, `runs.jsonl`, `attempts.csv`,
`effects.jsonl`, `samples.csv`, `summary.json`, driver log). See [../README.md](../README.md). Engine
state databases and Airflow scheduler logs are not committed (size). Smoke output from CI is not
stored here.

| Run | Scope | Status |
|---|---|---|
| [2026-12-19/fdd5f17e8f71](2026-12-19/fdd5f17e8f71/README.md) | single host + kind, B01/B02; reduced repeats, non-dedicated host | internal; criterion 3 not met, not published |
| [2026-12-20/efec0c2](2026-12-20/efec0c2/README.md) | single host, RustFlow B02 only (10 cold + 10 warm) | internal; criterion 4 re-measure after the serve-sleep fix |
| [2026-12-20/17ed61a](2026-12-20/17ed61a/README.md) | single host B02 (3 engines) + kind B02 RustFlow; bug 9 fix | internal; criterion 4 satisfied on single host, not published |
| [2026-12-21/63319a5](2026-12-21/63319a5/README.md) | single host + kind, B01/B02; reduced repeats, shared host | internal; criterion 3 not met (AF-K w5 did not drain), not published |
| [2026-12-30/816ad82d](2026-12-30/816ad82d/README.md) | AF-K `w5_cron_fleet` diagnostic kind repeat (sampler: pod phases, events, scheduler log) | internal, diagnostic only; stall is harness-side (ADR-041), criterion 3 not met |
