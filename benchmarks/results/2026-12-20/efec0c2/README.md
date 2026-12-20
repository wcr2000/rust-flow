# Benchmark results, 2026-12-20, commit `efec0c2`

Targeted B02 re-measurement for criterion 4 (idle and start) on the single-host profile, after two
changes on the same branch:

- **Product:** the `serve` loop sleeps in 10 ms slices and returns as soon as the stop flag is set, so
  a SIGTERM no longer waits out the 200 ms step interval (commit `cf32a07`).
- **Harness:** `idle_start.py` records the old container's death from `docker events` and reports a warm
  restart as `elapsed_ms` plus `stop_ms` and `start_to_ready_ms`, polls readiness every 0.05 s on
  single-host, and covers both in unit tests (commit `efec0c2`). This closes bug 8 of the 2026-12-19
  run.

| | |
|---|---|
| Commit measured | `efec0c2` on `fix/serve-prompt-stop`, on top of `7260d42` |
| Image | `rustflow-bench/rustflow:trial` id `016d3058ba38`, built from that tree, retagged `:dev` for the run; the 2026-12-19 image stays tagged `:dev-20261219` (id `a179225e75d1`) |
| Host | Same host and profile as the 2026-12-19 run: WSL2 Ubuntu 24.04 VM, Ryzen 7 5800X, 16 vCPU, 12 GiB RAM cap; other host containers were running (disclosed deviation as before) |
| Scope | Single-host RustFlow B02 only, 10 cold + 10 warm. No other workload, engine or profile was re-run |
| Command | `python3 benchmarks/scripts/idle_start.py --profile single-host --engines rustflow --modes b02 --cold 10 --warm 10 --out <dir>` |

Raw files: `single-host/raw/B02/rustflow/{cold.csv,warm.csv,summary.json}`.

## B02, single-host RustFlow

| Metric | 2026-12-19 (`fdd5f17`) | 2026-12-20 (`efec0c2`) |
|---|---|---|
| Cold start to ready, p50 (min–max) | 864 ms (852–886), 10/10 | **710.69 ms (676.93–774.25), 10/10** |
| Warm restart to ready, p50 (min–max) | 1,106 ms (1,050–1,156), 10/10 | **957.25 ms (918.12–1,000.40), 10/10** |
| — stop (restart issued → old container died), p50 | not measured | 651.28 ms (612.45–691.63) |
| — start-to-ready (death → validated ready), p50 | not measured | 305.67 ms (285.87–321.39) |
| API state before == after restart | yes | yes, all 10 |
| Correctness gate | pass | pass |

p95 of the warm total is 1,000.40 ms, i.e. the slowest of the 10 warm restarts sits exactly on the
1 s line; the median has ~45 ms of headroom. Cold and warm include the `docker compose` CLI call
(0.3–0.5 s per invocation), which is host tooling, not the RustFlow process.

## Where the warm time goes

Probes on the same host before and after the product change (in-container `kill -TERM` + `wait`,
so no docker CLI or daemon time):

| Image | SIGTERM → process exit |
|---|---|
| `:dev-20261219` (before) | 3, 145, 202 ms |
| `016d3058ba38` (after) | 46, 55, 55 ms |

Measured from `docker events` + the process's own log line, the process wakes within 2–30 ms of the
daemon's `kill` event **on both images** — the old 200 ms sleep showed up after "shutting down" as
process exit latency, not as wake latency. What remains after the fix is ~40 ms in the API accept
loop's 50 ms poll (`POLL` in `rustflow-api/src/server.rs`) while `serve` joins the API thread.

`stop_ms` (651 ms p50) is dominated by the daemon side of a stop: the compose CLI call plus
`disconnect` / `unmount` / `die` events, which take ~330–450 ms after the process itself has exited.

## Still open

- Bug 9 of the 2026-12-19 README: the warm "state retained" check still compares an empty workflow
  list, and RF-K state is an emptyDir. Needs a finished run before the restart and a PVC on kind.
- No clean-machine rerun, and no other workload re-run on this commit.
- These are internal, reduced-scope numbers: criterion 3 still fails on the 2026-12-19 set, so per
  PLAN.md nothing here is published.
