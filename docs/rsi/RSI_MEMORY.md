# RSI Memory — validated lessons
Reusable facts proven by an iteration or by a real failure in this repo. One
rule per bullet: the rule, then why / evidence. Add only what was verified.

- **A schema change needs both stores in the same PR.** SQLite and PostgreSQL
  migrations are checked for parity by CI; a change lands in one file and the
  other only when CI says so, one round trip at a time. Evidence:
  `docs/sop/` schema checklist; storage migration parity tests.
- **Repo files are CRLF.** `cargo fmt --all` rewrites touched `.rs` files as
  LF and a fresh `write_file` writes LF — convert back to CRLF and check
  `git diff --stat` before committing, or the diff becomes a whole-file
  rewrite. Evidence: `git diff --stat` on any formatted file.
- **Actions failure in under 10 s with no steps is an account block, not a
  code failure.** Read the check-run annotations first; the free org
  allowance ($12/month) repeats on the 1st 00:00 UTC. Do not treat it as a
  test failure or touch billing. Evidence: run annotations on any
  `failure` check with `steps: 0`.
- **A check-run id is the Actions job id.** Fetch its log with `curl -L` (not
  Python `urllib`, which gets 403 after the redirect) and grep `FAILED`,
  `panicked at`, `error[E`, `error:`. Evidence: job log retrieval.
- **A kind-profile benchmark round disables Docker Desktop on the node.**
  Arm the self-restoring scheduled task and the stop → `.wslconfig` → restore
  chain before the first destructive call. Evidence:
  `docs/adr/ADR-039-benchmark-afk-w5-drain.md` and `benchmarks/`.
- **A release is published only after its artifact checksums verify.** Build
  the release as a draft, upload all assets, confirm 9 uploaded, then flip
  `draft: false`; read it back. A half-uploaded published release is worse
  than a draft. Evidence: `docs/releases/v0.1.0.md`, release `v0.1.0`.
- **When the spec queue is empty, work comes from PRD rows and the RSI
  backlog — never from inventing unchecked boxes.** `specs_open_boxes` = 0
  since 2026-12-26; the gap is filled by `RSI_BACKLOG.md` and maintainer
  scope decisions. Evidence: `RSI_BENCHMARKS.md` baseline.
- **Measure a start/stop phase where it happens.** Host-side timing through a
  wrapper CLI carries ~130 ms startup / ~350 ms daemon teardown and will
  credit or discredit a fix wrongly; time inside the container and repeat.
  Evidence: `benchmarks/` protocol notes.
- **Reproduce an `RSI_BENCHMARKS.md` recipe verbatim before scripting it.**
  `grep -l '^Status: part implemented'` is a prefix match (`RF-201` has a
  trailing description), and `ls`/`grep` recipes count untracked files on disk
  while `git ls-files` ones count only tracked files — a script that answers
  differently from the hand command is a silent baseline drift. Evidence:
  RSI-001, `scripts/rsi_metrics.py` vs the baseline table at `4491e00`.
- **A publication claim is a protocol gate, not a summary task.** All four
  `benchmarks/results/` sets are marked internal and criterion 3 of
  `benchmarks/PLAN.md` is unmet (reduced repeats, shared host, 3 kind w5
  repeats did not drain), so no benchmark number can be published from the
  existing data; it needs a dedicated-host rerun and the maintainer's answer.
  Evidence: `benchmarks/results/README.md`; B01 evaluation in
  `RSI_EXPERIMENTS.md`.
- **A freshly written executable can fail `exec` with `ETXTBSY` while any process holds
  it open for writing.** The `command` secret helper is spawned right after a script is
  written while sibling tests fork children that inherit the write fd, so `Command::new`
  can return `Text file busy (os error 26)` and fail the attempt before start. Retry
  `ErrorKind::ExecutableFileBusy` for a bounded time (25 × 10 ms) instead. Evidence:
  RSI-002, `spawn_helper` in `crates/rustflow-scheduler/src/secrets.rs`, regression test
  `a_secret_helper_open_for_writing_is_retried_until_it_starts`, 2 CI failures on
  2026-12-29 (PR #40 and `main`).
- **A red `test on PostgreSQL` is not always the `rf104_sensor.rs:547` flake.**
  Read the job log for the failing test name: on PR #40 (Python-only change)
  `rf116_secrets.rs:381` failed with `the secret helper could not be started:
  Text file busy (os error 26)` and the rerun passed — an `ETXTBSY` spawn race,
  tracked as backlog B09. Evidence: job log of check-run 162257579459.
- **Assert a scheduler wait on the stored `now`, not a wall-clock floor.** The sensor
  `eligible_at` is `min(ended + interval, first_started + timeout)`: a poke that ends late in
  the wait is due at the deadline, so the gap to the next poke can be shorter than the
  interval by design (`869 ms` for a 1 s interval, 2 s bound). Check the invariant against
  the attempt `started_at`/`ended_at` the scheduler wrote (`started_at >= due`) and add a
  pure test for the capped sample plus a tight-loop rejection. Evidence: RSI-003,
  `next_poke_due`/`assert_no_tight_loop` in `crates/rustflow-scheduler/tests/rf104_sensor.rs`.
- **Release prep is one script plus filled markers, not a hand checklist.**
  `scripts/release_bump.py VERSION --kind minor|patch` rewrites `Cargo.toml`,
  `Cargo.lock` (workspace members only), both Kubernetes `newTag` lines,
  `CHANGELOG.md`, the notes skeleton, `README.md` and (minor) `SECURITY.md`;
  the prose stays as `TODO(release-bump)` and `--check` fails while a marker or a
  `status: pending` provenance record remains. Evidence: RSI-004, PR #44,
  `python3 scripts/release_bump.py 0.1.1 --check` → `10/10 checks passed`.
- **Assert the evidence a stop leaves, not the clock.** A `took < N s` bound around a spawned binary
  measures the CI host's process start under parallel load (`rf007_cli_signals.rs:99` failed at 4.07 s for a
  1 s timeout on PR #43). Make the task write a marker from its `TERM` trap and assert the marker — a stop that
  skipped to SIGKILL never runs the trap — and keep a generous bound only as a hang guard. Evidence: RSI-005,
  PR #45, `a_timed_out_task_is_stopped_by_sigterm_without_waiting_for_the_grace_period`.
- **Check every version after the baseline, then compare the migrated schemas.** A migration-list test that
  asserts only ascending versions plus `last == LATEST_SCHEMA_VERSION` stays green when an intermediate
  PostgreSQL entry is deleted; `column "..." of relation "..." does not exist` then appears later in the
  PostgreSQL CI job. Compare the lists version by version and, in the job with a server, compare the live
  schemas (table to columns) with only the documented `run.rowid` removed. Evidence: RSI-006, PR #49,
  `pg_schema::tests::postgres_and_sqlite_schemas_hold_the_same_tables_and_columns`.
- **A spec's test citation is a claim a script can check.** `scripts/spec_test_trace.py` collects every `crates/<crate>/tests/<file>.rs` path and backticked snake_case test name in `specs/RF-*.md`, verifies the file exists with a test in it and the name exists verbatim in code, and `--check` fails when an `implemented` spec cites no test (`part implemented` specs such as `RF-201` are exempt). Only 18 of 32 specs cited a test file before RSI-007; the 13 implemented ones that cited none were found by the check itself. Evidence: RSI-007, `scripts/spec_test_trace.py --check` (18 -> 31 of 32).
- **A duration budget needs a committed median baseline and a sample floor.** Record the median
  wall time per `<workflow>|<event>` from an Actions runs snapshot in
  `docs/rsi/ci_duration_baseline.json`, skip cancelled/in-flight runs, and enforce only groups
  recorded from at least 5 runs — tag-only workflows (`Build binaries|push`, n=2) would otherwise
  fire on normal runner spread. `scripts/ci_duration_report.py --check` exits 1 only above +20%
  of the baseline median. Evidence: RSI-008, 8 groups / 3 enforced at `c5c310a`.
- **A budget needs an exported counter and a hard ceiling, not only a median.** One loop run's cost is
  its model round-trips (`api_call_count` in the Hermes session store), not tool calls — one turn can
  call several tools. `scripts/loop_iteration_report.py --check` fails on a >20% median growth or on
  any run at the 100-iteration cap (baseline `cap_hits` 0 makes one run at 100 a failure even with a
  flat median). The snapshot is local and never committed; the baseline is. Evidence: RSI-009,
  `docs/rsi/loop_iteration_baseline.json`, 137 runs, median 56.0 iterations.
- **Budget the input the loop pays for on every iteration, not only its run count.** The schedule
  prompt is re-sent on each model round-trip, so its size is a per-run multiplier; the cron output
  header `**Prompt Characters:**` records it, and the prompt body splits into one block per invoked
  skill plus the loop instructions. `scripts/loop_prompt_report.py --check` fails when the latest
  prompt of a job is >20% above `docs/rsi/loop_prompt_baseline.json` (the metric is the latest run,
  not the median: the prompt is a step function). Evidence: RSI-010, 50 runs, latest 89,483 chars
  (rustflow-dev 50,554, github-pr-workflow 28,887, loop instructions 10,018), +62% in five days.
- **An engine's pause is not one behaviour: drain before pausing on Airflow.** Airflow's pause also
  freezes scheduling for task instances that are already queued, so a drain that runs after the pause
  waits on runs the scheduler will never start (19 ready task instances stayed `scheduled` for 900 s on
  kind, ADR-041). Snapshot the in-flight run set when the window closes and wait for that set — an
  unpaused cron schedule keeps creating DagRuns — then pause; RustFlow's pause only stops new runs, so
  its order stays pause-then-drain. Evidence: RSI-011, `close_cron_window` in
  `benchmarks/scripts/driver.py`, `CronDrainOrderTests`.
- **A cron window is the set of runs due at or before it closed.** A drain-first Airflow close keeps
  the DAGs unpaused, so the cron schedule creates DagRuns after `end_ms` (1-minute `w5` DAGs) and the
  pause freezes them `running`; `collect.py` exports them inside its ±330 s margin and a summarizer that
  counts every exported attempt fails a drained window (`correctness.pass False`, `dispatch_ms` polluted).
  Scope the reading side to `run_due_ms <= end_ms`, report the excluded rows (`post_window_runs` /
  `post_window_attempts`), and subtract the effects their own attempts consumed before calling anything
  a duplicate. Evidence: RSI-012, `post_window` in `benchmarks/scripts/summarize.py`,
  `SummarizePostWindowTests`.
- **A win criterion kept only in a report table is re-judged by hand every round — make it a command.**
  Criterion 3 of `benchmarks/PLAN.md` is now `benchmarks/scripts/criterion3_gate.py <round-dir> --check`:
  it reads the `summary.json` every measured repeat already has (`correctness.pass` and its counters,
  `run_states`) and must be proved against the recorded rounds before it is trusted on the next one
  (2026-12-21: 3 failing `kind/w5_cron_fleet/airflow-k8s` repeats of 110; 2026-12-19: 1 of 104, under
  the older `measured_kind` layout — read both layouts). Evidence: RSI-013, `Criterion3GateTests`.
- **A checker that scores only what it finds is fail-open.** `criterion3_gate.py` read `criterion 3: MET` on
  a single-host-only copy of the 2026-12-21 round (79 repeats), a kind-only copy (28) and a copy without the
  `w3_retry_timeout` cell (64) until RSI-014 added `PLAN_SETUPS` + `coverage()`: the verdict requires both
  profiles, the six setups of `benchmarks/PLAN.md` and a w3 comparison in each profile. Encode the expected
  coverage in the checker and prove it by flipping a partial copy of a real round to NOT MET with a named
  reason; a partial directory must never produce a MET. Evidence: RSI-014, `Criterion3GateTests`.
- **A fail-closed checker pushes the assembly step upstream — make that step a checked command too.**
  Once `criterion3_gate.py` read NOT MET on any partial round (RSI-014), a kind-only re-run directory
  could never pass and the repeats had to be folded into a copy of the round by hand (1,096 files).
  `benchmarks/scripts/round_overlay.py` copies the round, replaces only the repeats the re-run holds,
  refuses an unknown repeat path / existing out dir / empty re-run with nothing written, and leaves
  `overlay.json` naming what was replaced. Evidence: RSI-015, `RoundOverlayTests`.
- **A checker that reads only its own tree's layout rejects what the producing script writes.**
  `run_suite.sh` writes repeats at `<results>/<workload>/<engine>/repeat-NN` but `round_overlay.py`
  read repeats only through `criterion3_gate.repeats()` (7-part `<profile>/raw/measured*/...` path),
  so the benchmark host's re-run directory was refused as `no measured repeat under the re-run
  directory`. Accept the producer's layout by key (workload, engine, repeat) against the unique round
  repeat and refuse an unknown or ambiguous one by name. Evidence: RSI-016, `host_repeat_dirs` /
  `resolve` in `benchmarks/scripts/round_overlay.py`, `RoundOverlayTests`.
- **A hand-copied re-run command drifts from the record it must reproduce.** The B12 handoff named
  `run_suite.sh --profile kind --engines airflow-k8s --workload w5_cron_fleet --repeats 3`, with no
  `--minutes` (driver defaults to the spec's `observe_minutes` 30, while the 2026-12-21 kind w5
  repeats recorded `minutes: 2.0`) and no `--results` (run_suite.sh defaults into
  `benchmarks/results/<date>/<commit>`). Read the re-run parameters from the round's own
  `window.json`/`summary.json` (`benchmarks/scripts/rerun_plan.py <round> <selector>`), print the
  output path as a literal placeholder, and refuse a cell the record cannot reproduce (not numbered
  from 0, repeats disagreeing, no `window.json`, unreadable `--runs`). Evidence: RSI-017,
  `RerunPlanTests`.
- **A re-run is only a replacement when its recorded window equals the round's.** The overlay folds repeats in on path alone, so a re-run recorded under another window (the handoff command's 30-minute default vs the round's 2.0, a smaller pipeline set, another cell kind) would replace the round repeat silently and the copy would read as a cell-for-cell comparison it is not. Compare the recorded `window.json` fields before copying and refuse the mismatch or a missing record by name. Evidence: RSI-018, `check_record()` in `benchmarks/scripts/round_overlay.py`, `RoundOverlayTests`.
- **A copy has to say what it replaced.** `round_overlay.py` copies the round verbatim, so the overlaid copy's `README.md` still described the round as first measured (`the three w5_cron_fleet airflow-k8s repeats failed to drain`, `kind 28/31 pass`) and `overlay.json` held no verdict — a reader could not tell the copy was a re-run. Score the copy at overlay time and record it: a generated `## Re-run overlay` section in the copy's `README.md` (base round, re-run directory, each replaced repeat with its source, `overlay.json`, the criterion 3 verdict with its reasons; created when the round has no README), keeping the round's original text above it verbatim and the base round untouched, and the same `criterion_3` verdict in `overlay.json`. Evidence: RSI-019, `readme_record` / `write_readme_record` in `benchmarks/scripts/round_overlay.py`, `RoundOverlayTests`.
- **An infrastructure step the next round cannot run without belongs in the repo as a checked command.**
  The kind round pins its Airflow Helm chart in `run_suite.sh` (`AIRFLOW_CHART_VERSION`, 1.22.0), the
  benchmark host cannot fetch it from archive.apache.org (resets/times out in under 5 minutes), and the
  pre-fetch was a hand procedure across the 157 KB Helm repo index. `benchmarks/scripts/fetch_airflow_chart.py
  --out-dir <dir>` reads the version from the pin, takes `urls`/`digest` from the index (`--index-file`
  offline), downloads to a temp file and keeps it only when the sha256 equals the digest, reuses a
  verified tarball, refuses a tampered existing file / unknown version / unreadable index by name and
  prints the `AIRFLOW_CHART_TGZ=` line (`--check` exits 1 until present). Evidence: RSI-020,
  `FetchAirflowChartTests`.
- **A printed command is only a hand-off when it carries every input the host cannot fetch itself.** `rerun_plan.py` printed a kind Airflow-chart re-run without `AIRFLOW_CHART_TGZ=`, so the node would make `helm` fetch the pinned chart from archive.apache.org — the stall `fetch_airflow_chart.py` pre-fetches around. When an earlier unit makes an input pre-fetched, the command another unit prints must name that input (`--chart-tgz <host path>`), prefix the env var, read the pinned version from the repo's own pin and refuse a wrong-version input by name. Evidence: RSI-021, `--chart-tgz` in `benchmarks/scripts/rerun_plan.py`, `RerunPlanTests`.
- **A re-run handoff is not ready until the harness on the benchmark host is at the commit that carries the fix.** The B12 command was handed off while the `RFBench` node's three harness copies were all older than the RSI-011 drain fix, and its git checkout's `origin` is a stale local bundle, so `git fetch` there never reached GitHub: the run would have died on `rerun_plan.py` and, with the old `driver.py`, stalled the same three repeats. Before handing a node run off, read the node's own harness state (`git -C <checkout> log -1`, `git remote -v`, grep for the fix in `driver.py`/`summarize.py`, `ls benchmarks/scripts`); the node reaches the public repo anonymously, so `git fetch https://github.com/wcr2000/rust-flow.git main` works there without a token. Evidence: RSI-022, B23.
- **A handoff readiness claim is a check script, not a recon.** The RSI-022 finding took six hand commands over ssh and still did not say whether the rest of the prerequisites held; `benchmarks/scripts/node_preflight.py` turns the list (drain fix markers, tooling files, exec bits, kind tools, images, pinned chart) into 17 read-only checks that read NOT READY with the fix per gap and READY after the refresh. On 2026-12-31 the node failed only the 6 harness checks — chart, exec bits, tools and both images already held. Evidence: RSI-023, `NodePreflightTests`.
- **A publication summary is generated from the record and gated, not hand-read.** The BENCHMARK_PROTOCOL "Publication template" was assembled by reading 110 `summary.json` files and the round README, and nothing stopped a publishable-looking summary for a round that fails criterion 3. `benchmarks/scripts/round_summary.py` runs the criterion 3 gate first and refuses a NOT MET round (rc 2, `--check` rc 1, nothing written), then builds the summary from the recorded files only: across-repeat median [IQR] of the per-repeat p50/p95/p99 with pooled n (inclusive linear quartiles), versions/hardware/images from `manifest-*.json`, correctness and w3 verdicts; a metric nothing measured is null and prints `unmeasured`, never 0, and the caveats the README states in prose are passed in (`--caveat`). Evidence: RSI-024, `RoundSummaryTests`.
- **A folded-in re-run brings its environment with it: record the re-run's manifest and say so in the summary.** `round_overlay.py` copies only repeat directories, so the re-run's `manifest-<profile>.json` was dropped, and `round_summary.py` never read `overlay.json`: a MET copy whose three kind w5 repeats came from a dedicated-host re-run would have been published under the 2026-12-21 host's manifest, silently. Record the re-run's manifest in `overlay.json` (`rerun_manifests`) and the copy's README record without adding a second `manifest-*.json` to the copy (the summary picks the first by name), and print the overlay and the re-run manifest beside the round's; a re-run with no manifest must read `not recorded`, never reuse the round's. Evidence: RSI-025, `RoundOverlayTests`, `RoundSummaryTests`.
- **A summary that reads only `metrics_ms` silently drops co-recorded evidence: read every recorded block the protocol template names, and state the unmeasured ones.** Every repeat's `summary.json` carries `resources` (per-component `mem_mib`, `total_mem_mib`, `total_peak_mib`, `total_cpu_seconds`) beside `metrics_ms`, yet the publication summary never read them, so the protocol's "Core vs total memory" bullet would have shipped as a latency-only table; the kind profile's coarse `task-pods` component is how core and total differ (`total_mem_mib.p50` less `task-pods`), and the 3 kind `rustflow-k8s` cells record `components {}` with nulls - print `unmeasured` plus a caveat, never 0. Reproduce the round README's own definitions (median [min-max] of per-repeat peak, median CPU-s) and assert them against committed data in the tests. Evidence: RSI-026, `RoundSummaryTests`.
- **Before calling a protocol template covered, walk its bullets one at a time against the renderer.** "Core vs total memory" was one bullet; the next one ("Reproduction commands and reviewer.") was still missing after three summary units, and the command it asks for already existed in `rerun_plan.py` — derive it from the record instead of asking the author to retype it, say `not derived — <reason>` when the record cannot reproduce the cell, and keep the RSI-021 chart note beside the derived kind chart command so the printed line is not mistaken for the whole host command. Evidence: RSI-027, `RoundSummaryTests`.

- **Report every statistic the protocol names, not only the ones the first renderer needed.** `BENCHMARK_PROTOCOL.md` Run sequence step 5 asks for "median, IQR and min/max across repeats"; the summary printed median [IQR] while `_quartiles()` already carried `min`/`max` in its JSON record, so the rendered publication summary silently dropped a statistic the protocol requires and the record held. Append it beside the median [IQR] (keeping the existing line text so no existing assertion changes), leave a percentile with no measured repeat out of the bounds, and assert the rendered min-max against the committed per-repeat values. Evidence: RSI-028, `RoundSummaryTests`.
- **A protocol bullet with two halves can be half-closed: re-read the bullet after closing one half, and read the recorded aggregate instead of recomputing it.** Bullet 4 ("Core vs total memory, task runtime effects, cold vs warm") looked covered after the resources slice (RSI-026) but the round's B02 sweep was never read; its `summary.json` already holds the aggregate distributions (`cold_elapsed_ms`, `warm_elapsed_ms`, `warm_stop_ms`, `warm_start_to_ready_ms` with `p50`/`min`/`max`/`n`), the ok and state-retained counts and a correctness verdict. Read those fields: the README B02 table quotes the recorded p50 (708.54) and a median recomputed from the raw rows gives a different number (710.56).
- **The cells a round could not measure are part of its record: render the recorded N/A notes and never fold them into "none measured".** `run_suite.sh` leaves a `na.txt` note beside the repeat directory when the driver refuses a cell (the 2026-12-21 round has two kind `rustflow-k8s` cells: `w2_fanout_mapped`, `w6_notify_branches`), and those directories hold no `summary.json`, so every summary built from `summary.json` files alone silently omits them. Read the notes the harness itself wrote (`<profile>/raw/measured*/<workload>/<engine>/repeat-NN/na.txt`), print them verbatim under Correctness with their repeat, treat an empty file as no record, and say `none recorded` when none exists — an unsupported case is a result the publication template asks for, not a gap to hide. Evidence: RSI-030, `RoundSummaryTests`.

- **Every recorded evidence block beside the measured tree belongs in the publication summary: the sweep summaries are not only the per-cell repeats.** `BENCHMARK_PROTOCOL.md` bullet 4 ("Core vs total memory, task runtime effects, cold vs warm") is fed by the round's B01 idle summaries (`<profile>/raw/B01/<engine>/summary.json`) and B02 cold/warm sweeps, not by `metrics_ms`; RSI-029 closed B02 and the B01 idle sweep stayed unread for several units even though the round README's B01 table quotes it. Read the sibling `raw/B0*/` directories when walking the template, print the recorded distributions as recorded (p50 [min-max], n) and write `not recorded` for a missing file instead of zeros.

- **A workload id is not a measurement scope: print the recorded scope beside the numbers, read through the same derivation the re-run command uses.** Two cells of the 2026-12-21 round named `w1_sequential` measured different pipelines (kind `airflow-k8s` one pipeline `w1_seq_d100ms`, single-host `rustflow` two), and the publication summary named both by the workload id alone — the scope is already recorded in each cell's `window.json` (`kind`, `pipelines`, `minutes`, `rate_per_minute`) and the repeat's `summary.json` `runs_triggered`, and `rerun_plan.plan()` already derives exactly those fields, so read them through that call instead of re-parsing the tree; compact a long pipeline set to `N (<first> … <last>)` so a 20-pipeline workload stays one line, and write `not recorded — <reason>` (never a default or a zero) for a cell the record cannot describe. Adding a line between two existing render lines breaks every test that asserts their adjacency (`heading\n- raw:`) — grep the tests for the string you are about to sandwich and update that one expectation explicitly in the same commit.


- **Evidence a protocol bullet names can sit in the repeat's own counters, not only in its metrics: render the recorded counts beside the numbers, never recompute them.** Bullet 4's "task runtime effects" are the `attempts`, `effects`, `failed_attempts`, `runs_triggered`, `runs_seen` and `run_states` counters `summarize.py` already writes into each repeat's `summary.json`, and the round README's correctness tables quote them per workload, yet the publication summary of the 2026-12-21 round reported only latencies, resources and scope (592 lines, 0 per-cell attempt or effect counts). Sum the counters over a cell's repeats, keep the recorded `failures_expected_by_design` flag as a note on the failed attempts (never inferred from a zero), say `(recorded in N of M repeats)` when only some repeats recorded the fields, and `not recorded` (never zeros) when none did.

- **The property criterion 3 fails on is not a latency or a count of runs: render the recorded outcome of the step that actually failed.** Criterion 3 hinges on the cron windows draining (three 2026-12-21 kind `w5_cron_fleet`/`airflow-k8s` repeats failed because they did not, ADR-041), the round README's w5 details quote the recorded drain, and the driver writes `window.json` `drain` (`drained`, `waited_ms`, `still_pending`) for every cron repeat — 18 repeats of the 6 w5 cells — yet the publication summary reported only attempts, effects, run states and latency and never whether a window drained. Read the record the driver wrote (`window.json` beside the repeat's `summary.json`, not only the summary block) and print one line per cell that recorded one, saying `not recorded` for a round with none and `(recorded in N of M repeats)` for a partial record; omit cells that recorded none silently (non-cron cells never record a drain) so the section stays readable, unlike the per-cell effects lines. Evidence: RSI-034, `RoundSummaryTests`.

- **A manifest field the summary never prints is a recorded fact the publication silently drops: diff the keys `env_manifest.sh` writes against what the summary's `_manifest_lines()` renders.** `env_manifest.sh` records `host.cpu_governor`, `host.cgroup` and `host.fs_of_tmp` beside the CPU and memory, `BENCHMARK_PROTOCOL.md` names storage/fs, container/cgroup limits and power settings as recorded facts, and the 2026-12-21 MET copy summary printed none of the three (`grep -c 'cpu_governor\|cgroup\|fs_of_tmp' benchmarks/scripts/round_summary.py` 0). Print a recorded value as recorded on one line (`df -T` keeps its data row; a `cat` error string stays as recorded — it says the power governor was not readable on that host), omit an unrecorded field and print no line at all for a manifest that recorded none. Evidence: RSI-035, `RoundSummaryTests`.
- **A counter the record keeps beside `attempts` is what explains a cell's attempts/runs gap: render the window-scoped runs too.** Every repeat's `summary.json` records `pre_window_runs` (cron catch-up runs booked before the window opened — counted for correctness, excluded from latency) and, since RSI-012, `post_window_runs`/`post_window_attempts`; the Airflow `w5_cron_fleet` cells' effects line read `attempts 360, effects 360; runs triggered 0, seen 120` with no hint that 60 attempts were pre-window (`grep -c 'pre_window\|post_window' benchmarks/scripts/round_summary.py` 0). Print one pre-window line naming the cells that booked runs plus `0 in the other N recorded cell(s)` (the RustFlow w5 cells' recorded 0 is the comparison) and a post-window line only where a repeat recorded a nonzero count; read ints only (a bool is not a count). Evidence: RSI-036, `RoundSummaryTests`.
- **A protocol item no manifest records cannot be rendered from a round: record it at the source, then render it.** `BENCHMARK_PROTOCOL.md` asks to freeze "auth/durability/log retention" and publish "durability", and the 2026-12-21 manifests carried no store or auth fact at all — a summary can only print what the manifest recorded, and a manifest cannot be re-recorded after its round, so the writer (`env_manifest.sh`) gains the `durability` block before the dedicated-host round runs and `round_summary.py` prints one `- durability:` line per manifest (no line when the manifest predates the block). Any field added to the manifest also has to go into both `MANIFEST_KEEP` tuples (`round_summary.py`, `round_overlay.py`) and `manifest()`'s filter, or the record is dropped before it is printed.

- **A protocol procedure step is part of the measured scope: compare the round's repeat counts against it before the summary reads as publishable.** `BENCHMARK_PROTOCOL.md` "Run sequence" step 3 and `PLAN.md` Procedure step 3 require at least 5 independent repeats per scenario/config (10 preferred), the 2026-12-21 round holds 38 cells with 13 at 1 repeat, 14 at 3 and 11 at 5 (27 of 38 below the minimum, none at 10), and `round_summary.py` compared nothing against it while a 3-repeat fixture reads criterion 3 MET. Count the scored `repeats` the cells already carry (never a default), print one count line plus one line per below-minimum cell with its count and the minimum/preferred numbers, and keep the criterion 3 verdict untouched: recording the shortfall is not a gate change, whereas failing a round on repeat count would be a criterion change needing an ADR + maintainer approval (rule 6). When a new block is inserted at the top of the rendered summary, anchor its tests on relative `text.index()` order against the section that follows instead of line numbers. Evidence: RSI-038, `RoundSummaryTests`.

- **A shortfall a protocol step names is only half the answer: cost the gap from the record so the decision has a number.** `BENCHMARK_PROTOCOL.md` asks for at least 5 repeats per cell; RSI-038 counted 27 of 38 cells below it, and the B40 choice (full round vs published caveat) had no cost figure until `repeat_plan.py` read each repeat's `window.json` `end_ms` - `start_ms` (per-cell median x missing repeats = 9,417.1 s) — and said plainly what the record does not hold (setup/teardown/warm-up) and what the tool cannot do (`round_overlay.py` replaces existing repeat numbers only, it cannot add one).

- **When the ladder's remaining rows are all someone else's action, publish the state where that actor reads it and stop — do not add another rendering slice.** After RSI-024..RSI-039 every protocol bullet and every recorded round field was already rendered; a 40th `round_summary.py` field would be padding. The two open rows were the `RFBench` node refresh (main session) and the B40 repeat-scope decision (maintainer), and the issue tracking the measurements (#24) had had no checkpoint since RSI-023, so the useful unit was a comment there naming the missing measurement (`criterion3_gate.py` NOT MET, 3 kind w5 repeats), the host, the derived node command and the costed shortfall (`repeat_plan.py`: 80 repeats / 9,417.1 s / 2.62 h extra at 5 per cell).
