# Benchmarks

Reproducible comparison of RustFlow and Apache Airflow 3.1.7 (see [PLAN.md](PLAN.md) for why it
is not yet the baseline in [upstream/BASELINE.md](../upstream/BASELINE.md)), following
[BENCHMARK_PROTOCOL](../docs/sop/BENCHMARK_PROTOCOL.md). What is compared, on what hardware and what
counts as a win: [PLAN.md](PLAN.md).

> **No benchmark results exist yet.** The suite and its CI smoke job are in place; nothing in this
> folder is a measured result until `results/` holds a run with its manifest and raw files.

## Layout

```text
config/workloads.json          single source of truth for every workload (graphs, durations, retries, rates)
payload/                       the task body both engines run: a std-only Rust binary (rf-bench-payload)
                               that records one effect line per call
payload/bench_spec.py          harness: expands workloads.json into engine-neutral pipelines
fixtures/airflow/dags/         Airflow DAG file built from bench_spec (original code)
scripts/gen_rustflow.py        writes RustFlow YAML pipelines from bench_spec
scripts/driver.py              triggers runs (serial, random arrivals, or engine cron) through each engine's API
scripts/collect.py             exports attempt timings from each engine's own state into one CSV schema
scripts/sample_resources.py    CPU/memory sampler (cgroup v2, docker, or kubectl top)
scripts/summarize.py           metrics, correctness gate, one row in the protocol's data schema
scripts/criterion3_gate.py     criterion 3 of PLAN.md scored from a round's summary.json files
scripts/round_overlay.py       folds a re-run of repeats into a copy of the round they replace
scripts/rerun_plan.py          the run_suite.sh re-run command read from a round's recorded parameters
scripts/fetch_airflow_chart.py the pinned Airflow Helm chart a kind round needs, digest-verified for the host
scripts/node_preflight.py      read-only READY / NOT READY check of a benchmark host before a kind re-run
scripts/round_summary.py       publication summary of a round from its recorded files, gated on criterion 3
scripts/repeat_plan.py         repeats a round is missing to reach the protocol repeat minimum, with the recorded window time
scripts/run_suite.sh           cold repeats with rotating engine order, for one workload
scripts/idle_start.py          B01 (idle 10 min) and B02 (cold start, warm restart) for every setup
scripts/env_manifest.sh        records host, tools, commit and image IDs
scripts/check_airflow_dags.py  checks the Airflow DAGs match workloads.json (needs Airflow installed)
config/rustflow/               RustFlow image, single-host compose, kind manifest
config/airflow/                Airflow image, single-host compose (Local / Celery), kind + Helm values,
                               vendored metrics-server for kind resource sampling
tests/                         unit tests for the tooling
results/                       raw runs: results/<date>/<commit>/<profile>/... (see results/README.md)
```

## Running

Requirements: Linux with cgroup v2, Docker with compose v2, Python 3.10+ for the harness scripts
(driver, collectors, summary; they run on the benchmark host, not in RustFlow). The kind profile also
needs kind, kubectl and helm. RustFlow itself and the payload are Rust; the RustFlow image contains no
Python.

```sh
# single host: RustFlow vs Airflow LocalExecutor vs Airflow CeleryExecutor
benchmarks/scripts/run_suite.sh --profile single-host \
    --engines rustflow,airflow-local,airflow-celery \
    --workload w4_short_tasks_load --rate 30 --repeats 5

# one w1 duration only
benchmarks/scripts/run_suite.sh --engines rustflow,airflow-local \
    --workload w1_sequential --pipelines w1_seq_d3s --repeats 5

# kind: Airflow KubernetesExecutor vs Airflow multi-executor vs RustFlow
benchmarks/scripts/run_suite.sh --profile kind \
    --engines rustflow-k8s,airflow-k8s,airflow-multi --workload w5_cron_fleet --repeats 5

# B01 idle + B02 cold/warm start (Airflow login from AIRFLOW_BENCH_USER / AIRFLOW_BENCH_PASSWORD)
benchmarks/scripts/idle_start.py --profile single-host \
    --engines rustflow,airflow-local,airflow-celery --out /path/to/results/idle_single
benchmarks/scripts/idle_start.py --profile kind \
    --engines rustflow-k8s,airflow-k8s,airflow-multi --kind-interval 15 --out /path/to/results/idle_kind
```

`idle_start.py` reports percentiles with its own rounding (`round(q * (n - 1))`), not the nearest-rank
percentile `summarize.py` uses; with 600 idle samples or 10 starts the difference is at most one sample.

The kind profile needs the Airflow Helm chart `run_suite.sh` pins (`AIRFLOW_CHART_VERSION`, default
`1.22.0`), and the benchmark host's own fetch from archive.apache.org resets or times out before the
first measurement (RSI-020). Pre-fetch it where the host can reach archive.apache.org and copy it to
the benchmark host:
`python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir>` reads the pinned version from
`run_suite.sh`, takes that version's `urls` entry and `digest` from the Helm repo index
(`https://airflow.apache.org/index.yaml`, or `--index-file` for an index on disk), downloads the
tarball, verifies its sha256 equals the recorded digest (an already-verified tarball is reused, a
version the index does not hold or a file that does not match the digest is refused by name) and
prints the `AIRFLOW_CHART_TGZ=<path>` line to pass on the host, e.g.
`AIRFLOW_CHART_TGZ=/mnt/d/rfbench/charts/airflow-1.22.0.tgz benchmarks/scripts/run_suite.sh --profile
kind ...`. `--check` writes nothing and exits 1 until the verified tarball is in `--out-dir`.

Each repeat folder keeps `window.json`, `runs.jsonl`, `attempts.csv`, `effects.jsonl`,
`samples.csv`, `summary.json` and the driver log. `results.csv` beside the repeats uses the protocol's
data schema; unknown values are `null`.

Every workload generates for both engines. A workload whose `rustflow` flag in
`config/workloads.json` is not `supported` is recorded as N/A for RustFlow and run on Airflow only;
w2 mapped (RF-117) and w6 (RF-112) are now generated for RustFlow too — a measured sweep with them
has not been run yet.

`attempts.csv` also carries Airflow task instances that never started: their `start_ms`/`end_ms` are
empty and their `state` is the recorded one (`queued`, `scheduled`, `running`, or empty for `none`),
so a non-drained window does not export as all-success. `summary.json` counts them in
`correctness.tasks_not_started` and leaves them out of every latency metric.

A cron window measures the runs due at or before `window.end_ms` (RSI-012). A drain-first Airflow
close (ADR-041) keeps the DAGs unpaused while the in-flight runs drain, so the cron schedule keeps
creating DagRuns after the close and the pause then freezes them `running`; `collect.py` exports them
inside its ±330 s margin and `summary.json` reports them as `post_window_runs` / `post_window_attempts`.
They stay out of `run_states`, the correctness gate and every latency metric, and an effect their own
attempt consumed is not counted as a duplicate.

Criterion 3 of [PLAN.md](PLAN.md) is scored from a round directory instead of by reading the report
tables (RSI-013). `benchmarks/scripts/criterion3_gate.py results/<date>/<commit>` reads every measured
repeat's `summary.json` (`<profile>/raw/measured*/<workload>/<engine>/repeat-NN/`), prints the cells
(repeats passing / repeats run), the failing repeats with their failing correctness counters, the
lost-or-duplicated counter total and whether the `w3_retry_timeout` run states agree across the
engines of each profile; `--json` prints the same as a dict and `--check` exits 1 when the gate is
not met. On the committed 2026-12-21 round it reports NOT MET with the three kind `w5_cron_fleet` /
`airflow-k8s` repeats and on 2026-12-19 NOT MET with one — the verdicts both round READMEs record.
A round is scored as a whole (RSI-014): the verdict is NOT MET unless the directory covers both
profiles (`single-host`, `kind`) and every setup of PLAN.md's "Setups compared" table (`rustflow`,
`airflow-local`, `airflow-celery`; `airflow-k8s`, `airflow-multi`, `rustflow-k8s`) and each profile
has a `w3_retry_timeout` comparison, so a partial directory (one profile only, only a re-run cell, or
no w3) can never read MET; `--json` carries the same as `coverage`.

A re-run of one cell replaces repeats inside the round they were measured in (RSI-015):
`benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir>` copies the round, replaces only
the repeat directories the re-run directory holds (a repeat the round does not have, an existing
`out-dir` and a re-run with no measured repeat are refused with nothing written), writes
`out-dir/overlay.json` naming the base round, the re-run directory, every replaced repeat and
`sources` (the re-run path each replaced repeat came from), and prints the criterion 3 verdict of
the copy (`--json`, `--check`). A repeat may be given in the round layout
(`<profile>/raw/measured*/<workload>/<engine>/repeat-NN`) or directly in the layout `run_suite.sh`
writes on the host (`<workload>/<engine>/repeat-NN`, RSI-016): the latter is mapped onto the round
repeat with the same workload, engine and repeat number, and refused by name when the round has no
such repeat or more than one. The base round is never modified; the copy's `README.md` gains a generated
`## Re-run overlay` record (created when the round has no README) naming the base round, the
re-run directory, each replaced repeat with its source, `overlay.json` and the criterion 3
verdict read on the copy at overlay time, because the round's own tables describe it as first
measured (RSI-019); the copy's `overlay.json` carries the same `criterion_3` verdict.

A re-run repeat is folded in only when it records the cell it replaces (RSI-018): the overlay
compares the re-run repeat's `window.json` with the round repeat's — workload, kind, `minutes`,
`rate_per_minute`, pipeline set and repeat number — and refuses by name, with nothing written, a
re-run that records a different window (e.g. `minutes` 30.0 where the round recorded 2.0), a
different pipeline set or cell kind, a repeat under another repeat number, or no `window.json`
on either side.

The re-run command itself is read from the round it replaces (RSI-017):
`benchmarks/scripts/rerun_plan.py <round> <selector> [<selector> ...]` takes round repeat
directories or a cell prefix (`kind/raw/measured/w5_cron_fleet/airflow-k8s`) and prints one
`run_suite.sh` command per `(profile, workload, engine)` cell carrying the recorded `--pipelines`,
`--repeats`, and the recorded `--minutes` (windowed), `--rate` (poisson) or `--runs` (serial, from
`runs_triggered` over the recorded pipelines) — `driver.py` would otherwise fall back to the
workload spec (`observe_minutes` 30 for w5, while the 2026-12-21 kind w5 repeats recorded
`minutes: 2.0`) and `run_suite.sh` would default `--results` into `benchmarks/results/<date>/<commit>`.
`--results` is printed as the literal placeholder `<rerun-dir>`, and a cell is refused by name when
its repeats are not numbered from 0 (run_suite.sh numbers repeats 0..N-1), when its repeats disagree
on a recorded parameter, when a repeat has no `window.json`, or when a serial cell's `--runs` cannot
be read from the record (`--json` prints the plan as JSON). A kind cell that installs the Airflow
chart (`airflow-k8s`, `airflow-multi`) needs the chart tarball `run_suite.sh` pins on the host
(RSI-021): pass `--chart-tgz <host path>` (e.g. `/mnt/d/rfbench/charts/airflow-1.22.0.tgz`,
pre-fetched by `fetch_airflow_chart.py`) and the printed command starts with
`AIRFLOW_CHART_TGZ=<path>`; a tarball whose file name is not the pinned `airflow-<version>.tgz` is
refused by name, and without `--chart-tgz` the plan prints the pre-fetch step beside the command.
The printed follow-up is `round_overlay.py <round> <rerun-dir> <out-dir> --check`.

Before a kind re-run, `benchmarks/scripts/node_preflight.py --checkout <harness> --chart <host tarball>`
answers read-only whether that host checkout can run the printed command (RSI-023): it checks that
`driver.py`/`summarize.py` carry the RSI-011 drain fix and `post_window`, that `rerun_plan.py`,
`criterion3_gate.py`, `round_overlay.py` and `fetch_airflow_chart.py` exist, that `run_suite.sh` and
`env_manifest.sh` are executable, that `docker`, `kind`, `helm` and `kubectl` are on `PATH`, that the two
images `rustflow-bench/rustflow:dev` and `rustflow-bench/airflow:3.1.7` exist (the printed command uses
`--no-build`) and that the pinned Airflow chart tarball is staged for an `airflow-k8s`/`airflow-multi`
cell. It prints `READY` (exit 0) or `NOT READY` with the fix for each gap (exit 1); `--json` prints the
checks as a dict, and nothing on the host is changed.

The publication summary a round feeds is generated from its own records (RSI-024):
`benchmarks/scripts/round_summary.py <round>` renders the `BENCHMARK_PROTOCOL.md` publication template
— per-profile versions, hardware and images from `manifest-*.json`, a measured-values line per cell
(`profile / workload / engine`: median and IQR across repeats of the per-repeat p50/p95/p99 with the
pooled `n`, inclusive linear quartiles; a metric the repeats did not measure prints `unmeasured`,
never 0), the correctness result and the criterion 3 gate verdict — and refuses with exit 2 (exit 1
with `--check`) when criterion 3 of PLAN.md is not met, writing nothing. `--json` prints the dict,
`--out FILE` writes it, and `--caveat TEXT` (repeatable) carries the caveats the round README records
in prose. The committed 2026-12-21 round reads `criterion 3 is NOT MET: 3 repeat(s) failed the
correctness gate`; the round directory is never modified.

An overlaid copy carries the re-run's own environment with it (RSI-025). `round_overlay.py`
copies the repeat directories only, so the re-run's `manifest-<profile>.json` records (written by
`run_suite.sh` at its results root) are recorded in `overlay.json` under `rerun_manifests` and
named in the copy's generated README record, while the copy keeps the round's own manifest for the
repeats the round measured. `round_summary.py` reads `overlay.json` when present and states the
overlay in the summary (`Overlay: N repeat(s) re-run from <dir> (<profile> n) — overlay.json`),
printing per profile the re-run manifest's collected time, repo, host, tools, images and chart
beside the round's (`- re-run manifest (N overlaid repeat(s)): ...`, `- re-run host: ...`). A
re-run that holds no manifest is recorded as `not recorded` — the round's manifest is never
presented as the environment of the overlaid repeats — and an unreadable `overlay.json` is
reported as such, never ignored.

The summary also carries the resource evidence the protocol template asks for (RSI-026):
`round_summary.py` reads each repeat's `summary.json` `resources` and prints per cell
`- resources (repeats N): peak MiB ..., core mem MiB p50 ..., total mem MiB p50 ..., CPU-s ...`
— the across-repeat median [min-max] of the per-repeat whole-deployment peak (`total_peak_mib`),
the core deployment's memory (`total_mem_mib.p50` less the per-task `task-pods` component the
kind profile sums per-task pods into), the sampled total memory p50 and the window CPU seconds
(`total_cpu_seconds`); the 2026-12-21 README table's own definitions (`peak` = median of
per-repeat whole-deployment peak MiB [min-max], `CPU-s` = median of per-repeat window
CPU-seconds) read 15.0 [8.2-15.7] and 0.78 for single-host `w1_sequential` / `rustflow` and
the generated lines reproduce them. A cell whose repeats recorded no sample (the three kind
`rustflow-k8s` cells) reads `- resources: unmeasured`, never 0, and is named in the caveats;
the raw-data line also names the repeat logs (`driver.log`, `summary.log`).

The summary closes the protocol template's fifth bullet ("Reproduction commands and reviewer",
RSI-027): its `## Reproduction and reviewer` section prints, per cell, the `run_suite.sh`
command `rerun_plan.py` derives from the cell's recorded `window.json`/`summary.json` (a cell the
record cannot reproduce is named with the reason, never given a guessed command), notes for a
kind chart cell that `AIRFLOW_CHART_TGZ=` comes only from `rerun_plan.py --chart-tgz <host path>`,
and prints a reviewer line — `not recorded` until `round_summary.py <round> --reviewer NAME`
names the maintainer who reviewed the round.

The measured-values lines carry the protocol's third across-repeat statistic (RSI-028):
`BENCHMARK_PROTOCOL.md` Run sequence step 5 asks to "Calculate median, IQR and min/max across
repeats", so `_metric_line()` appends `; across-repeat min-max: p50 <min>-<max>, p95 ..., p99 ...`
to every metric line whose record holds a min and max (the per-repeat percentile's own min and max,
already in the `--json` record); a percentile no repeat measured adds no bound and a metric whose
repeats measured nothing keeps `unmeasured`. On the 2026-12-21 copy 217 metric lines gain the
min-max (e.g. single-host `w1_sequential` / `rustflow` `first_task_ms` p50 `22.00-101.00` beside
median [IQR] `70.00 [47.00]`), every other rendered line unchanged.

The summary carries the rest of the template's fourth bullet — cold vs warm start (RSI-029): its
`## Cold and warm start (B02)` section reads each engine's recorded B02 sweep summary
(`<profile>/raw/B02/<engine>/summary.json`) and prints one line per profile/engine pair: cold
ok/rows and elapsed p50 [min-max] ms (n starts), warm ok/rows, state retained, elapsed, stop and
start-to-ready p50 [min-max] ms (the last two only where the engine recorded them), and the B02
correctness verdict. On the 2026-12-21 copy the six lines equal the round README's B02 table
(single host `rustflow`: cold 10/10 ok `708.54` [683.49-737.64] ms, warm 10/10 ok state retained
10/10 `938.89`, stop `639.86`, start-to-ready `296.58` ms); a round with no B02 file reads
`not recorded in this round — no <profile>/raw/B02/<engine>/summary.json` (never zeros).

The template's third bullet's unsupported cases are the `na.txt` notes `run_suite.sh` writes where
the driver refused a cell as not supported (RSI-030): `round_summary.py` reads every non-empty
`<profile>/raw/measured*/<workload>/<engine>/repeat-NN/na.txt` and prints under `## Correctness`
`- unsupported cases (N/A): N recorded` with one line per file equal to its recorded note (the
2026-12-21 round: `kind/w2_fanout_mapped/rustflow-k8s/repeat-00` and
`kind/w6_notify_branches/rustflow-k8s/repeat-00`; an empty file is not a record), and
`- unsupported cases (N/A): none recorded` for a round with none.

The round's idle baseline (B01) is the remaining recorded half of the template's fourth
bullet (RSI-031): the `## Idle baseline (B01)` section reads each engine's recorded idle
summary (`<profile>/raw/B01/<engine>/summary.json`) and prints one line per profile/engine
pair — idle seconds at the sampling interval (samples), core RSS and total memory p50
[min-max] MiB (n), startup and start-to-ready ms, health checks ok/checked, the last
per-component samples and the B01 correctness verdict. On the 2026-12-21 copy the six lines
equal the round README's B01 table (single host `rustflow`: 600 samples at 1 s, core RSS
p50 `6.19` [6.19-6.19] MiB, total `9.30` [9.04-9.77] MiB, health 10/10 ok); a round with no
B01 file reads `not recorded in this round — no <profile>/raw/B01/<engine>/summary.json`
(never zeros).

The first template bullet's workload is the cell's recorded measurement scope (RSI-032): every
measured cell block opens with `- workload: <arrival kind>; pipelines <ids>; window N min; rate
R/min; runs N per pipeline` — the kind, pipelines, window minutes and arrival rate (where the
window was timed) and the runs per pipeline (where it was run-counted) recorded in the cell's
`window.json`/`summary.json`, read through `rerun_plan.plan()` (the same derivation the re-run
command uses). A pipeline set of more than 4 reads `pipelines 20 (w4_p01_d3s … w4_p20_d3s)`, so
on the 2026-12-21 copy kind `w1_sequential`/`airflow-k8s` reads `- workload: serial; pipelines
w1_seq_d100ms; 1 run per pipeline` while single-host `w1_sequential`/`rustflow` reads `- workload:
serial; pipelines w1_seq_d100ms, w1_seq_d1s; 2 runs per pipeline`; a cell the record cannot
describe reads `- workload: not recorded — <reason>` and `--json` carries `workload_scope` per
cell.

The template's task runtime effects are the counters each repeat recorded beside its latency
(RSI-033): under `## Correctness` every cell gets one line summing its repeats' `summary.json`
`attempts`, `effects`, `failed_attempts` (with the recorded `failures_expected_by_design` flag),
the runs the driver triggered and saw, and the run states — on the 2026-12-21 copy
`single-host/w1_sequential/rustflow: attempts 400, effects 400, failed attempts 0; runs triggered
20, seen 20; run states succeeded 20` and `kind/w5_cron_fleet/airflow-k8s: attempts 210, effects
210, failed attempts 0; runs triggered 0, seen 120; run states running 113, success 7`, equal to
the round README's correctness tables. A cell whose repeats recorded none of those fields reads
`not recorded — no repeat recorded attempts, effects, runs or run states in its summary.json`
(never zeros), a cell covered by only some of its repeats says `(recorded in N of M repeats)`, and
`--json` carries `effects` per cell.

The cron window drain each cron repeat recorded is rendered too (RSI-034): the driver closes a
window by draining the runs in flight and writes `drain` (`drained`, `waited_ms`, `still_pending`)
into the repeat's `window.json` (ADR-041). Under `## Correctness` every cell whose repeats recorded
one gets a line — on the 2026-12-21 round `single-host/w5_cron_fleet/rustflow: 3/3 repeats drained;
waited ms p50 1002.00 [1002.00-1002.00]; still pending 0` and `kind/w5_cron_fleet/airflow-k8s: 0/3
repeats drained; waited ms p50 3600761.00 [3600394.00-3602086.00]; still pending 113` — a partial
record says `(recorded in N of M repeats)`, a round whose repeats recorded none reads `- cron window
drain: not recorded in this round — ...`, cells that recorded none (every non-cron workload) are not
printed, and `--json` carries `drain` per cell.

The first template bullet's hardware record also carries the host limits `env_manifest.sh` records
(RSI-035): every profile manifest's `host.cpu_governor` (power setting), `host.cgroup`
(container/cgroup) and `host.fs_of_tmp` (`/tmp` filesystem) print as one `- host limits:` line
after the `- host:` line — on the 2026-12-21 copy `- host limits: power governor cat:
/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor: No such file or directory; cgroup cgroup2fs;
tmp fs /dev/sdf ext4 1055762868 17636620 984422776 2% /` for single-host (638 -> 640 lines, the two
profile lines added). A `df -T` value keeps its data row (the header line is dropped); a manifest that
recorded none of the three prints no line, and a field it did not record is omitted, never invented.

The window-scoped runs each repeat recorded beside its counters are rendered too (RSI-036):
`summarize.py` writes `pre_window_runs` into every repeat's `summary.json` (cron catch-up runs
booked before the window opened — counted for correctness, excluded from latency) and, since
RSI-012, `post_window_runs`/`post_window_attempts` (runs created after the window closed).
Under `## Correctness`, after the effects lines, `_window_scope_lines()` names every cell whose
repeats recorded a pre-window run as `<cell> N (<per> per repeat, recorded in N of M repeats)`
and counts the rest `; 0 in the other N recorded cell(s)` — on the 2026-12-21 copy one line names
the four Airflow `w5_cron_fleet` cells at 60 (20 per repeat) with `0 in the other 34 recorded
cell(s)`, which is why those cells' `attempts` exceed their `runs seen`; a post-window line
prints only where a repeat recorded a nonzero post-window count (absent from the 2026-12-21
records, which predate RSI-012), and a round whose repeats recorded neither prints no line.
`--json` cell `effects` carries `pre_window_runs`, `pre_window_recorded`, `post_window_runs`,
`post_window_attempts` and `post_window_recorded`.

The same template bullet's durability item is recorded and rendered too (RSI-037): `env_manifest.sh`
writes a `durability` block into every profile manifest (`rustflow_store`, `rustflow_auth`,
`airflow_metadata_db`, `airflow_auth` — the settings this tree's config sets: SQLite in `/state`
opened WAL + `synchronous=FULL`, the `--token-file` API token, `postgres:17` container
`rfbench-postgres` on single-host or the chart's bundled postgresql on kind, Airflow
username/password at `/auth/token`), and `round_summary.py` prints it as one `- durability:
RustFlow state ...; RustFlow auth ...; Airflow metadata DB ...; Airflow auth ...` line per manifest
after `- airflow chart:`. A manifest without the block (the committed 2026-12-21 manifests predate
it) prints no line and the 2026-12-21 MET copy stays 641 lines; `--json` `versions` carries
`durability` per profile; an overlay re-run manifest carries the block through
`round_overlay.py`'s `MANIFEST_KEEP`.

The protocol's repeat minimum is rendered too (RSI-038): `BENCHMARK_PROTOCOL.md` "Run sequence"
step 3 (and `PLAN.md` Procedure step 3) asks for at least 5 independent repeats per
scenario/config, 10 preferred, and `round_summary.py` prints a `## Repeat counts vs the protocol
minimum` block right after the scope — one count line (`N of M cell(s) below the minimum of 5;
K at 5-9; J at 10 or more`) and one line per below-minimum cell with its scored repeat count
(`kind/w1_sequential/airflow-k8s: 1 repeat — below the protocol minimum 5 (preferred 10)`); when
every cell meets the minimum the block prints `every one of N cell(s) meets the protocol minimum
of 5 repeat(s)` and no cell lines; `--json` carries `repeat_minimum` (`minimum`, `preferred`,
`cells`, `below`, `at_minimum`, `at_preferred`). The block records the counts only — criterion 3's
verdict is untouched — and the committed 2026-12-21 round holds 27 of its 38 cells below the
minimum (13 at 1 repeat, 14 at 3, 11 at 5).

The repeat gap is costed too (RSI-039): `benchmarks/scripts/repeat_plan.py <round> [--target N]
[--json] [--check]` plans the repeats a round is missing to reach the protocol's repeat minimum
(default target 5; `--target 10` for the preferred) from the round's own records — per below-target
cell the missing repeat count, the cell's recorded median `window.json` window (`end_ms` -
`start_ms`) over its recorded repeats and the extra window time those repeats would take, plus
totals (missing repeats, recorded window time, extra window time and the window time at the
target) and a note that setup/teardown/warm-up are not recorded and that `round_overlay.py`
replaces existing repeat numbers only (a round at the target is run whole). On the 2026-12-21
round the plan reads 27 of 38 cells below 5, 80 repeats missing, 9,176.9 s recorded measurement
window and 9,417.1 s (2.62 h) extra -> 18,594.0 s (5.16 h) at 5 per cell (270 missing,
+28,032.7 s at the preferred 10); `--check` exits 1 while any cell is below the target and 0
when every cell meets it; `--json` prints the record; a round with no measured repeat or a
target below 1 is refused rc 2. 6 new `RepeatPlanTests`.

## Rules

- No result is published without its manifest, raw files and a passing correctness gate.
- CI smoke output (`.github/workflows/bench.yml`) comes from shared runners and is never a result.
- Workload parameters are generic and round; no fixture comes from a real deployment.
- Benchmark credentials in the configs (admin/admin, fixed JWT secret) are for local benchmark
  containers only.
