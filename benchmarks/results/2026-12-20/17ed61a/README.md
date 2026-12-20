# Benchmark results, 2026-12-20, commit `17ed61a` (bug 9: seed a finished run for the warm state check)

Second follow-up to the 2026-12-19 run, on the branch `fix/warm-state-seed` (benchmarks only, no Rust
source change on top of `8208f9a`):

- **Harness:** before the warm restarts, `idle_start.py` runs one empty seed workflow to completion
  (`b02-seed` pipeline on RustFlow, the `bench_seed` DAG on Airflow), snapshots that run's state
  before and after every restart, and the warm gate now **fails when no seeded run exists**
  (`warm_state_seeded`). A warm restart row therefore proves a finished run survived, not that two
  empty states matched.
- **Kind config:** RF-K state moved from an `emptyDir` to a 1 GiB `rustflow-state`
  `PersistentVolumeClaim` (the claim is namespaced, so cold repeats still start clean).

| | |
|---|---|
| Commit measured | `17ed61a` on `fix/warm-state-seed`, on top of `32a8e1f` (main after PR #60) |
| RustFlow image | `rustflow-bench/rustflow:dev` id `016d3058ba38` — the PR #60 trial build; `17ed61a` touches `benchmarks/` only, so the Rust source is the same |
| Airflow image | `rustflow-bench/airflow:3.1.7` id `aba1fa186116`, rebuilt with `benchmarks/fixtures/airflow/dags/bench_seed.py` baked in; the previous image stays tagged `:3.1.7-20261219` (id `1470b3a3e8f2`) |
| Host | Same shared WSL2 Ubuntu 24.04 VM (Ryzen 7 5800X, 16 vCPU, 12 GiB cap) as the earlier runs. No other Docker containers were running when either run started |
| Scope | Single-host B02 (10 cold + 10 warm), engines `rustflow`, `airflow-local`, `airflow-celery`; kind B02 (2 cold + 3 warm), engine `rustflow-k8s` only. No workload or B01 re-run |
| Commands | `python3 benchmarks/scripts/idle_start.py --profile single-host --engines rustflow,airflow-local,airflow-celery --modes b02 --cold 10 --warm 10 --out bug9-sh` and `--profile kind --engines rustflow-k8s --modes b02 --cold 2 --warm 3 --kind-interval 15 --out bug9-kind-rf` |

Raw files: `single-host/raw/B02/{rustflow,airflow-local,airflow-celery}/{cold.csv,warm.csv,summary.json}`,
`kind/raw/B02/rustflow-k8s/{cold.csv,warm.csv,summary.json}`.

## B02, single-host

| Metric | rustflow | airflow-local | airflow-celery |
|---|---|---|---|
| Cold start to ready, p50 (min–max) | **731.06 ms** (708.79–823.83), 10/10 | 25,615.73 ms (24,130.42–30,494.95), 10/10 | 25,979.30 ms (25,331.79–29,952.25), 10/10 |
| Warm restart to ready, p50 (min–max) | **907.94 ms** (860.13–954.06), 10/10 | 9,958.67 ms (9,648.39–11,728.10), 10/10 | 11,874.57 ms (11,363.01–13,920.40), 10/10 |
| — stop, p50 | 607.57 ms (570.93–638.52) | not measured | not measured |
| — start-to-ready, p50 | 289.80 ms (271.43–315.62) | not measured | not measured |
| Seed run (finished before the restarts) | `run_e74df5bf717f293a40ba`, succeeded, 1,152.76 ms | `b02-seed-1797785083695`, success, 3,479.90 ms | `b02-seed-1797785539854`, success, 20,658.94 ms |
| State before == after, all restarts | yes, 10/10 | yes, 10/10 | yes, 10/10 |
| Correctness gate (`pass`, `warm_state_seeded`) | pass, true | pass, true | pass, true |

The state snapshot on every warm row now carries `seed_run: {id, state}` beside the workflow/DAG
list; for example rustflow before and after are both
`{"workflows": ["b02-seed"], "seed_run": {"id": "run_e74df5bf717f293a40ba", "state": "succeeded"}}`.

The rustflow numbers sit within run-to-run noise of the 2026-12-20 `efec0c2` run (cold 710.69 →
731.06, warm 957.25 → 907.94, stop 651.28 → 607.57, start-to-ready 305.67 → 289.80 ms): the only
change on the path is one extra empty pipeline in the pipelines directory. Airflow single-host
numbers are from the fixed teardown (bug 1), so they are not comparable with the 2026-12-19 values.

## B02, kind (RF-K, reduced repeats)

| Metric | `17ed61a` (PVC state, seeded) |
|---|---|
| Cold start to ready | 6,529.64 / 6,292.97 ms (2/2) |
| Warm restart to ready | 1,804.05 / 1,928.62 / 1,891.39 ms (3/3) |
| Seed run | `run_bb7cb7a959f881622a0b`, succeeded, 1,203.63 ms |
| State before == after, all restarts | yes, 3/3 — `workflows: ["b02-seed"]`, `seed_run.state: succeeded` on both sides |
| Correctness gate | pass, `warm_state_seeded` true |

On kind a warm restart is a rolling update, so `stop_ms` / `start_to_ready_ms` stay `null` (no single
container death to time). Before this change the seed run would have been lost with the pod's
`emptyDir`; the same 3 restarts now keep it on the claim. The other kind engines (AF-K, AF-M) were not
re-run on this commit.

## Still open

- AF-K / AF-M kind profiles, B01 and the workloads were not re-run on this commit; criterion 3 on the
  2026-12-19 set still fails, so per PLAN.md nothing here is published.
- No clean-machine rerun.

These are internal, reduced-scope numbers.
