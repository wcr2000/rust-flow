# Results

Runs land here as `<date>/<commit>/<profile>/` with the operator's manifest and report, and the raw
files per `<workload>/<engine>/repeat-NN/` (`window.json`, `runs.jsonl`, `attempts.csv`,
`effects.jsonl`, `samples.csv`, `summary.json`, driver log). See [../README.md](../README.md). Engine
state databases and Airflow scheduler logs are not committed (size). Smoke output from CI is not
stored here.

| Run | Scope | Status |
|---|---|---|
| [2026-12-19/fdd5f17e8f71](2026-12-19/fdd5f17e8f71/README.md) | single host + kind, B01/B02; reduced repeats, non-dedicated host | internal; criterion 3 not met, not published |
