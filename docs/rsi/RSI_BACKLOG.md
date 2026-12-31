# RSI Backlog
Ranked improvement opportunities. Re-rank on every iteration; each item names
the metric it would move (see `RSI_BENCHMARKS.md`) and one line of evidence.
Scores: impact / feasibility / cost (higher is cheaper) / risk (higher is safer), 1-5 each.
Ranking note (RSI-014): re-ranked before coding — the seeded backlog is drained (B02..B14 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
Re-reading RSI-013's gate for the B12 flow showed it fails open: it scores only the repeats present in the
directory it is given, so a partial directory reads `criterion 3: MET` — the committed 2026-12-21 round
with the `kind` profile removed reads MET (79 repeats, no AF-K/RF-K cell), a kind-only copy reads MET (28
repeats), and a copy without the `w3_retry_timeout` cell reads MET with only a note although criterion 3
requires the w3 outcomes to match Airflow's. New row **B15** is that defect and ships as RSI-014: the
verdict requires the round to cover the two profiles and six setups of `benchmarks/PLAN.md` and a w3
comparison in every profile. Re-rank again at the start of RSI-015.
Ranking note (RSI-013): re-ranked before coding — the seeded backlog is drained (B02..B11 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder moves to the validation track:
criterion 3 of `benchmarks/PLAN.md` was still judged by hand from the round README tables, although
every fact it needs is in the `summary.json` `summarize.py` writes per repeat (2026-12-21: 110
repeats, 3 failing; 2026-12-19: 104 repeats, 1 failing). New row **B14** is that gap and ships as
RSI-013 with `benchmarks/scripts/criterion3_gate.py`. Re-rank again at the start of RSI-014.
Ranking note (RSI-012): re-ranked before coding — the seeded backlog is drained (B02..B11 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder moves to the validation track.
RSI-011's drain-first close leaves post-window DagRuns in `attempts.csv` (collect margin ±330 s) that
`summarize.py` counted in correctness and latency, so a drained kind window would still read
`correctness.pass: false`; new row **B13** is that defect and ships as RSI-012 with the window scope in
`summarize.py`. Re-rank again at the start of RSI-013.
Ranking note (RSI-011): re-ranked before coding — the seeded backlog is drained (B02..B11 done, B01
blocked on the dedicated-host round) and parity has no open item, so the ladder moves to the
validation track: ADR-041 decision 3, the `driver.py` cron drain for Airflow (drain the runs that
existed at window close while the DAGs are still unpaused, then pause), ships with bench tooling
tests. Once that lands, the next validation slice is the three `w5_cron_fleet` `airflow-k8s` kind
repeats on the `desktop-vqjkhuo` node — a main-session job this loop must not start (B12, blocked
on the node). Re-rank again at the start of RSI-012.
Ranking note (RSI-010): re-ranked before coding — **B11** first (loop prompt size): it is the only
unblocked seeded row left (B01 stays blocked on the dedicated-host round) and its data source exists
outside the repo — the cron output headers under `cron/output/a923e41d7b43/` record
`**Prompt Characters:**` per fire: 50 runs (2026-12-25 .. 2026-12-30) span 55,086 -> 89,483 chars
(+62%), split rustflow-dev 50,554 / github-pr-workflow 28,887 / loop instructions 10,018. Re-rank
again at the start of RSI-011: the seeded backlog is drained except B01, so the next unit comes from
the validation track (ladder step 3).
Ranking note (RSI-009): re-ranked before coding — **B08** first: it is the only unblocked seeded row
(B01 stays blocked), and its data source does exist — the loop's Hermes session store records
`api_call_count` (model round-trips, what the iteration counter counts) and `tool_call_count` per cron
run: 137 `rustflow-hourly-loop` runs (2026-12-19 .. 2026-12-30), median 56 round-trips, max 98, 9 runs
at >= 100 tool calls — which RSI-008 had assumed did not exist anywhere. A new row **B11** (loop prompt
size) was added from the same measurement. B01 stays blocked. Re-rank again at the start of RSI-010.
Ranking note (RSI-008): re-ranked before coding — **B06** first (CI duration budget): its data
source exists (74 completed workflow runs via `GET /actions/runs`) and the unit is stdlib Python that
can be unit-tested on this host, whereas B08 (loop iteration efficiency) has no recorded per-run
iteration data anywhere in the tree. B01 stays blocked. Re-rank again at the start of RSI-009.
Ranking note (RSI-007): re-ranked before coding — **B07** first (static spec-to-test
traceability check; 18 of 32 specs cite a test file, and the check needs no token or run
history); **B06** (CI duration budget) is second because it needs live workflow-run history
and a token the repo/CI do not have. B01 stays blocked. Re-rank again at the start of
RSI-008.
Ranking note (RSI-006): re-ranked before coding — **B05** first (test-only guard for a
failure mode the PostgreSQL job already pays for one column at a time); B06/B07 after it,
B01 stays blocked. Re-rank again at the start of RSI-007.
Ranking note (RSI-003): re-ranked before coding — **B02** first (the only unblocked candidate with an
observed CI failure: `next poke started 869 ms after the last ended` at `rf104_sensor.rs:547`); B01
stays blocked; **B04** (release bump script) is next. Re-rank again at the start of RSI-004.
Ranking note (RSI-002): re-ranked before coding — **B09** went first because it hit twice in ~20
CI runs on 2026-12-29, lives in the production `command` secret-provider spawn path, and has a
deterministic regression test; **B02** (the RSI-001 nominee) is next. B01 stays blocked. Re-rank
again at the start of RSI-003.
Ranking note (RSI-005): re-ranked before coding — **B10** first (the only unblocked candidate with a
recorded CI failure, `took 4.07378683s` at `rf007_cli_signals.rs:99`, and test-only); **B05**
(migration parity guard) is next, then B06/B07. B01 stays blocked. Re-rank again at the start of RSI-006.
Ranking note (RSI-004): re-ranked before coding — **B04** first (release prep recurs on every
user-visible merge and the invariant is already pinned by `rf160_release.rs`); **B10** (the
`rf007_cli_signals.rs:99` 4 s bound) is next; B01 stays blocked. Re-rank again at the start of
RSI-005.

Ranking note (RSI-015): re-ranked before coding — the seeded backlog is drained (B02..B15 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
RSI-014 makes the gate fail closed on an incomplete round, so the B12 kind-only re-run directory reads
NOT MET by construction (`round does not cover the single-host profile`) and the repeats must be
assembled into a copy of `benchmarks/results/2026-12-21/63319a5` by hand: 1,096 files / 8.8 MB copied
plus 3 repeat directories swapped, with nothing in the tree recording which repeats came from the
re-run. New row **B16** is that gap and ships as RSI-015: `benchmarks/scripts/round_overlay.py`
overlays only repeats the round already holds, writes `overlay.json` and prints the gate verdict.
Re-rank again at the start of RSI-016.
Ranking note (RSI-016): re-ranked before coding — the seeded backlog is drained (B02..B16 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
Walking the B12 flow after RSI-015: `run_suite.sh` writes its repeats at `<results>/<workload>/<engine>/repeat-NN`
(the layout the 2026-12-30 diagnostic repeat shows as `run/w5_cron_fleet/airflow-k8s/repeat-00`), while
`round_overlay.py` reads repeats through `criterion3_gate.repeats()`, which needs the 7-part round path
`<profile>/raw/measured*/<workload>/<engine>/repeat-NN`; the three 2026-12-21 kind w5 repeats copied into
a run_suite-layout directory are refused with `no measured repeat under the re-run directory` (rc 2). New
row **B17** is that gap and ships as RSI-016: the overlay maps a run_suite-layout repeat onto the round
repeat with the same workload, engine and repeat number when that is unique, and refuses an unknown or
ambiguous one by name. Re-rank again at the start of RSI-017.
Ranking note (RSI-017): re-ranked before coding — the seeded backlog is drained (B02..B17 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
Walking the B12 re-run command the handoff names after RSI-016 (`run_suite.sh --profile kind --engines
airflow-k8s --workload w5_cron_fleet --repeats 3`): it drops the window length the round recorded —
`driver.py` falls back to the spec's `observe_minutes` 30 for w5 when `--minutes` is not given, while
all three 2026-12-21 kind w5 repeats record `window.json` `minutes: 2.0` — and it carries no
`--results`, so `run_suite.sh` would default to `benchmarks/results/<date>/<commit>` on the node; a
30-minute window would also not compare cell for cell with the round it replaces. New row **B18** is
that gap and ships as RSI-017: `benchmarks/scripts/rerun_plan.py` derives the re-run command from the
round's own `window.json`/`summary.json` and refuses a cell it cannot reproduce as recorded. Re-rank
again at the start of RSI-018.
Ranking note (RSI-018): re-ranked before coding — the seeded backlog is drained (B02..B18 done, B01 blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track. Walking the B12 flow after RSI-017 (rerun_plan -> run on the node -> `round_overlay.py --check`): the overlay folds any re-run repeat into the round on path alone — a re-run repeat whose `window.json` records a different window (`minutes` 30.0 instead of 2.0), pipeline set or cell kind replaces the round repeat silently, so the copy would read as a cell-for-cell replacement it is not (probe: mutated `repeat-00` accepted, 3 repeats replaced). New row **B19** is that defect and ships as RSI-018. Re-rank again at the start of RSI-019.
Ranking note (RSI-019): re-ranked before coding — the seeded backlog is drained (B02..B19 done, B01
blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0
unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
Walking the B12 finish after RSI-018 (`rerun_plan.py` -> run on the node -> copy back ->
`round_overlay.py --check`): the overlay copies the round verbatim, so the copy's `README.md` still
describes the round as first measured (the 2026-12-21 copy reads `the three w5_cron_fleet
airflow-k8s repeats failed to drain` and `kind 28/31 pass` even when the re-run repeats pass) and
`overlay.json` records no verdict, so the round README has to be edited by hand to record what the
re-run replaced (stated in `benchmarks/README.md`). New row **B20** is that gap and ships as RSI-019:
`benchmarks/scripts/round_overlay.py` writes a generated re-run record into the copy's `README.md`
and the criterion 3 verdict into `overlay.json`. Re-rank again at the start of RSI-020.
Ranking note (RSI-020): re-ranked before coding — the seeded backlog is drained (B02..B20 done, B01 blocked on the dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track. Walking the B12 command the round hands to the operator (`rerun_plan.py` -> run on the node): the three kind repeats need the Airflow Helm chart `run_suite.sh` pins (`AIRFLOW_CHART_VERSION`, default `1.22.0`), and the benchmark host's own fetch of that chart from archive.apache.org resets or times out in under 5 minutes before any measurement, so the chart has to be pre-fetched on the workstation and copied to the node — a 4-step hand procedure (find the `urls` entry of `airflow` 1.22.0 in the 157,063-byte `https://airflow.apache.org/index.yaml`, download it, compare its sha256 with the entry's `digest`, copy it to the node). New row **B21** is that gap and ships as RSI-020: `benchmarks/scripts/fetch_airflow_chart.py` reads the pinned version from `run_suite.sh`, downloads and digest-verifies the tarball and prints the `AIRFLOW_CHART_TGZ=` line. Re-rank again at the start of RSI-021.
| ID | Opportunity | Metric it moves | Evidence | Impact | Feas | Cost | Risk | State |
|---|---|---|---|---|---|---|---|---|
| B01 | Publication-ready benchmark numbers for the pilot claim (single-host profile rows, `benchmarks/results/` → published summary) | `benchmarks_published_sets` 0 → 1 | `benchmarks/results/README.md`; issue #24 benchmark measurements still open | 5 | 4 | 3 | 3 | blocked — criterion 3 of `benchmarks/PLAN.md` unmet (reduced repeats, shared host, 3 kind w5 repeats did not drain); needs a dedicated-host round + maintainer answer, see E-001 evaluation |
| B02 | Remove the wall-clock flake in `crates/rustflow-scheduler/tests/rf104_sensor.rs:547` (`gap >= 900 ms` sleep check) — drive it from the injected clock | CI failure rate (flaky reruns per 20 runs) | test comment in the file; repeated unexplained PostgreSQL job failures | 4 | 4 | 3 | 4 | done — RSI-003, accepted (E-003): the gap check uses the scheduler's own bound `min(prev ended + interval, first start + timeout)`; the deadline-capped poke legitimately waits less than the interval |
| B03 | Derive `RSI_BENCHMARKS.md` numbers automatically (`scripts/rsi_metrics.py` printing a stable block) so Evaluate is one command and cannot drift | manual steps per Evaluate: 12 → 1 | every run re-derives the same numbers by hand | 3 | 5 | 4 | 4 | done — RSI-001, accepted (E-001) |
| B04 | Release bump automation: one script for the 5-file version bump + lock refresh + notes copy instead of a hand checklist | release prep steps per release; human error in bump PR | "Automatic releases" procedure, 5 files touched each time | 3 | 4 | 3 | 4 | done — RSI-004, accepted (E-004): `scripts/release_bump.py` bumps the 8 release files in one command and `--check` re-asserts the RF-160 invariants + provenance gate; 16 tests |
| B05 | Guard test that SQLite and PostgreSQL migrations stay in parity (drive both migration lists and compare schema objects) | guard tests; migration regressions caught before CI | `references/schema-change-checklist.md` pitfall: parity is caught by CI one file at a time | 4 | 3 | 2 | 3 | done — RSI-006, accepted (E-006): `pg_schema.rs` checks the two migration lists version by version and compares the live SQLite and PostgreSQL schemas table by table and column by column in the PostgreSQL job |
| B06 | CI duration budget: record median job wall time per workflow and fail the report when it regresses > 20% | `ci_median_seconds` per workflow | run history; no current baseline is recorded | 3 | 4 | 3 | 4 | done — RSI-008, accepted (E-008): `scripts/ci_duration_report.py` computes the median wall time per `<workflow>|<event>` from an Actions runs snapshot, `docs/rsi/ci_duration_baseline.json` records the baseline at `c5c310a` (3 enforced groups), and `--check` exits 1 on a >20% median regression |
| B07 | Test-to-spec traceability check: every `specs/RF-*.md` cites at least one existing test name that exists verbatim under `crates/*/tests/` | spec files with a verified test citation / 33 | provenance audit found cited test names drifting | 3 | 4 | 4 | 4 | done — RSI-007, accepted (E-007): `scripts/spec_test_trace.py` verifies every cited test file and cited test name and `--check` fails on an `implemented` spec with no citation; the 13 specs that cited no test file now name theirs (PR #50) |
| B08 | Loop token/iteration efficiency: report iteration count per run and cut it (runs repeatedly hit the 100 cap) | median tool iterations per merged unit | loop reports; prompt's own cap note | 3 | 3 | 2 | 4 | done — RSI-009, accepted (E-009): `scripts/loop_iteration_report.py` records the median model round-trips per loop job (`docs/rsi/loop_iteration_baseline.json`, 137 runs, median 56.0, cap_hits 0) and `--check` exits 1 on a >20% median growth or any finished run at the 100-iteration cap |
| B09 | Remove the `Text file busy (os error 26)` flake when `rf116_secrets.rs` spawns its helper script (`the secret helper could not be started`) | CI failure rate (flaky reruns per 20 runs) | 2026-12-29 `test on PostgreSQL` on PR #40 failed at `crates/rustflow-scheduler/tests/rf116_secrets.rs:381` with `Text file busy (os error 26)` on a Python-only change; rerun passed | 4 | 4 | 3 | 4 | done — RSI-002, accepted (E-002): bounded `ETXTBSY` retry in `resolve_command` + regression test |
| B10 | Wall-clock bound in `crates/rustflow-cli/tests/rf007_cli_signals.rs:99` (`took < 4 s` for a 1 s timeout CLI run): failed with `took 4.07378683s` on a docs-only PR #43 commit `e88e663` (`fmt, clippy, test`) | CI failure rate (flaky reruns per 20 runs) | job log of check-run 162408579564: the CLI run took 4.07 s under parallel test load; the test measured process start plus the run | 3 | 4 | 4 | 4 | done — RSI-005, accepted (E-005): the task writes a marker from its TERM trap and the test asserts the marker (a SIGKILL-only stop leaves none); the wall clock is only a 60 s hang guard |
| B11 | Loop prompt size: every fire of the loop loads an 89,483-character prompt (both skills plus the loop instructions) and the prompt is re-sent with every iteration | prompt characters per run | `cron/output/a923e41d7b43` headers: the latest two runs record `**Prompt Characters:** 89483`, older runs 55-63k | 3 | 3 | 3 | 4 | done — RSI-010, accepted (E-010): `scripts/loop_prompt_report.py` parses the cron output files (header characters plus the per-skill/loop-instruction split), `docs/rsi/loop_prompt_baseline.json` records the baseline at `1210ae9` (latest 89,483 chars, 50 runs), and `--check` exits 1 when a job's latest prompt is >20% above the baseline |
| B12 | Validation: re-run the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node after the driver drain fix, so criterion 3 of `benchmarks/PLAN.md` can be decided | criterion 3 met -> `benchmarks_published_sets` 0 -> 1 | three `63319a5` repeats non-drained (harness-side, ADR-041); driver fix landed in RSI-011; B01 publication stays blocked behind this | 5 | 2 | 1 | 2 | blocked on the node — takes that node's Docker Desktop and CI runner down and is a main-session job (this loop may only prepare scripts and package results) |
| B13 | Validation: a drain-first Airflow cron window counts the post-window DagRuns the unpaused schedule creates (RSI-011 leaves them inside `collect.py`'s ±330 s margin), so a drained window still reads `correctness.pass: false` | correctness gate of the B12 kind repeats | `benchmarks/scripts/driver.py` `close_cron_window` drains with the DAGs unpaused; `collect.py` `dr.run_after BETWEEN since - 330 s AND until + 330 s`; repro fixture: `runs_seen 4`, `run_states {'running': 2, 'success': 2}`, `pass False`, `dispatch_ms n 21` | 5 | 4 | 4 | 4 | done — RSI-012, accepted (E-012): `summarize.py` `post_window` keeps only runs due at or before `end_ms`, reports `post_window_runs`/`post_window_attempts` and subtracts their consumed effects from `duplicate_effects`; 5 bench tooling tests |
| B14 | Validation: criterion 3 of `benchmarks/PLAN.md` is judged by hand from the round README tables at the end of every round (and would be for the B12 kind repeats), although every fact it needs is in the per-repeat `summary.json` | a machine verdict for criterion 3 (1 command per round instead of a hand reading of the tables) | 2026-12-21: 110 repeats, 3 failing (`kind/w5_cron_fleet/airflow-k8s/repeat-00..02`); 2026-12-19: 104 repeats, 1 failing (same cell, `measured_kind` layout); both recorded in prose only | 4 | 5 | 4 | 4 | done — RSI-013, accepted (E-013): `benchmarks/scripts/criterion3_gate.py` scores cells, failures, lost-or-duplicated counters and w3 run-state agreement from a round directory (`--json`, `--check`), reproduces both recorded verdicts, 7 bench tooling tests |
| B15 | Validation: `criterion3_gate.py` reads `criterion 3: MET` on a partial round directory (a copy missing the `kind` profile, only the three B12 kind repeats, or one without the `w3_retry_timeout` cell) because it scores only the repeats present | a partial directory cannot produce a MET verdict | single-host-only copy of 2026-12-21 (`63319a5`): `criterion 3: MET`, 79 repeats, 1 profile; kind-only copy: `MET`, 28 repeats; single-host without `w3_retry_timeout`: `MET`, 64 repeats, note only | 5 | 5 | 5 | 4 | done — RSI-014, accepted (E-014): `criterion3_gate.py` `PLAN_SETUPS` + `coverage()` require both profiles, the six setups of PLAN.md and a `w3_retry_timeout` comparison in every profile before criterion 3 can read MET; the four partial copies of 2026-12-21 that read MET before read NOT MET with a named missing profile/setup/w3 cell, both committed rounds still read NOT MET with coverage complete, 3 new bench tooling tests |
| B16 | Validation: after RSI-014 a kind-only re-run directory can never read MET, so the B12 kind repeats have to be folded into a copy of the round they replace by hand (copy 1,096 files / 8.8 MB, swap 3 repeat directories, nothing records which repeats came from the re-run) | one command scores a re-run inside the round it replaces, with a recorded overlay | RSI-014 makes a kind-only re-run read NOT MET (`round does not cover the single-host profile`); the 2026-12-21 round is 1,096 files / 8.8 MB with 3 repeats of 9 files in the `kind/w5_cron_fleet/airflow-k8s` cell | 3 | 5 | 5 | 4 | done — RSI-015, accepted (E-015): `benchmarks/scripts/round_overlay.py` copies the round, replaces only the repeats the re-run directory holds (refusing an unknown repeat, an existing out dir, an empty re-run with nothing written), writes `overlay.json` and prints the criterion 3 verdict of the copy; 5 bench tooling tests |

| B17 | Validation: `round_overlay.py` (RSI-015) reads repeats only in the round layout, so the `run_suite.sh` output the `RFBench` node writes (`<results>/<workload>/<engine>/repeat-NN`) is refused as `no measured repeat under the re-run directory` and the B12 re-run still has to be hand-placed into `kind/raw/measured/...` before the overlay takes it | one command overlays the node's re-run directory onto the round it replaces | the 3 kind w5 repeats of 2026-12-21 in a run_suite-layout directory -> `refused: no measured repeat under the re-run directory`, rc 2; the diagnostic repeat on the node was `run/w5_cron_fleet/airflow-k8s/repeat-00` | 3 | 5 | 5 | 4 | done — RSI-016, accepted (E-016): a 2026-12-21 kind w5 re-run in the run_suite layout overlays in one command `round_overlay.py` resolves a `<workload>/<engine>/repeat-NN` re-run repeat onto the unique round repeat with that workload/engine/repeat, refuses an unknown or ambiguous one by name, and records `sources` in `overlay.json`; 3 new bench tooling tests, `benchmarks/tests` 153 |
| B18 | Validation: the B12 re-run command in the handoff drops the round's recorded window parameters (`driver.py` falls back to `observe_minutes` 30 for w5 with no `--minutes`, the 2026-12-21 kind w5 repeats record `minutes: 2.0`; no `--results`, so `run_suite.sh` would write into `benchmarks/results/<date>/<commit>`) | a re-run reproduces the round cell it replaces, derived from the round | 2026-12-21 kind w5 repeats `window.json`: `minutes: 2.0`, 20 pipelines; `driver.py` `--minutes` help "override duration/observe minutes", default `w["observe_minutes"]` = 30 for `w5_cron_fleet` | 4 | 5 | 5 | 4 | done — RSI-017, accepted (E-017): `benchmarks/scripts/rerun_plan.py <round> <selector>` reads the re-run command from the round's `window.json`/`summary.json` (profile, engine, workload, pipelines, repeats, `--minutes`/`--rate`/`--runs`) and refuses by name a cell not numbered from 0, repeats disagreeing on a parameter, or a repeat without `window.json`; B12 command for 2026-12-21 kind w5: `--repeats 3 --minutes 2`; 5 new bench tooling tests |
| B19 | Validation: `round_overlay.py` (RSI-015/RSI-016) folds a re-run repeat into the round repeat it replaces on path alone, so a re-run whose recorded window differs (the handoff command's 30-minute default, a smaller pipeline set, another cell kind, another repeat number) replaces the round repeat silently and the copy reads as a cell-for-cell replacement it is not | a re-run is folded in only when its recorded window equals the round repeat's | probe on the 2026-12-21 round: `repeat-00/window.json` edited to `minutes: 30.0` and 5 pipelines -> `replaced: …/repeat-00, …/repeat-01, …/repeat-02`, `overlay.json` written, rc 1 only because the other two repeats still fail | 4 | 5 | 5 | 4 | done — RSI-018, accepted (E-018): `round_overlay.py` `check_record()` compares the re-run repeat's `window.json` (`workload`, `kind`, `minutes`, `rate_per_minute`, pipeline set, `repeat`) with the round repeat's before `copytree` and refuses a mismatch or a missing `window.json` on either side by name; the three unchanged 2026-12-21 kind w5 copies still overlay; 6 new `RoundOverlayTests`, `benchmarks/tests` 165 |
| B20 | Validation: `round_overlay.py` (RSI-015..RSI-018) copies the round verbatim, so the overlaid copy's `README.md` still says the round as first measured (the 2026-12-21 copy reads `the three w5_cron_fleet airflow-k8s repeats failed to drain` and `kind 28/31 pass` even after the re-run repeats pass) and `overlay.json` records no criterion 3 verdict, so the round README still has to be edited by hand to record what the re-run replaced (stated in `benchmarks/README.md`) | the copy records what was replaced and the verdict at overlay time | probe on the committed 2026-12-21 round: overlay of its three kind w5 repeats leaves the copy's `README.md` byte-identical to the base (`cmp` exit 0) and `overlay.json` keys `['base', 'overlay', 'replaced', 'sources']` | 3 | 5 | 5 | 4 | done — RSI-019, accepted (E-019): `round_overlay.py` computes the criterion 3 verdict of the copy, records it in `overlay.json` (`criterion_3`) and appends a generated `## Re-run overlay` record to the copy's `README.md` (created when the round has none) naming the base round, the re-run directory, each replaced repeat with its source, `overlay.json` and the verdict; the base round is untouched; 7 new `RoundOverlayTests`, `benchmarks/tests` 172 |
| B21 | Validation: the kind round the B12 re-run needs pins the Airflow Helm chart in `run_suite.sh` (`AIRFLOW_CHART_VERSION` 1.22.0) and the benchmark host's own fetch of it from archive.apache.org resets/times out before the first measurement, so the chart is pre-fetched by hand (find the `urls:` entry in the 157,063-byte `index.yaml`, download, sha256 vs `digest`, copy to the node) | one command pre-fetches and digest-verifies the pinned chart for the host (`AIRFLOW_CHART_TGZ=`) | live index 2026-12-31: `airflow` 1.22.0 url `https://archive.apache.org/dist/airflow/helm-chart/1.22.0/airflow-1.22.0.tgz`, digest `1f7d1dfe…`, tarball 291,304 bytes; the node could not fetch the chart (benchmark handoff note 2026-12-30) | 3 | 5 | 5 | 4 | done — RSI-020, accepted (E-020): `benchmarks/scripts/fetch_airflow_chart.py` reads the pin from `run_suite.sh`, takes `urls`/`digest` from the Helm repo index (`--index-file` or URL), downloads to a temp file and keeps it only when the sha256 equals the digest, reuses an already-verified tarball, refuses by name an unknown version, an existing file that does not match the digest and an unreadable index, and prints the `AIRFLOW_CHART_TGZ=` line (`--check` exits 1 until present); 9 new `FetchAirflowChartTests`, `benchmarks/tests` 181 |
