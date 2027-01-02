# RSI Experiments
One row per hypothesis, written before the code and completed after the
measurement. Columns: metric is the one from `RSI_BENCHMARKS.md`; result is
`accepted`, `rejected` or `open`. A rejected row keeps its numbers.

| ID | Iteration | Candidate | Hypothesis (measurable) | Baseline | Candidate | Decision | Evidence |
|---|---|---|---|---|---|---|---|
| E-000 | RSI-000 | Adopt RSI protocol and record the baseline | n/a — initialization; no system change claimed | baseline recorded below in `RSI_BENCHMARKS.md` | unchanged | accepted (process only) | `docs/adr/ADR-040-recursive-self-improvement-loop.md` |
| E-001 | RSI-001 | B03 — `scripts/rsi_metrics.py` prints every repository-side RSI metric in one command (taken after B01 was found blocked, see below) | one command reproduces the `RSI_BENCHMARKS.md` baseline table exactly at the bound commit, so Evaluate is one step and cannot drift; all frozen metrics unchanged | 12 hand-run commands per Evaluate (11 metric commands + `git rev-parse --short HEAD`) | 1 command `python3 scripts/rsi_metrics.py`; 12 new unit tests | accepted | output at `4491e00`: `rust_loc 60528`, `test_fns 829`, `test_files 104`, `crates 10`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 39`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 4` — identical to the hand-run baseline; `python3 -m unittest discover -s benchmarks/tests -p test_rsi_metrics.py` → `Ran 12 tests ... OK`; `bench.yml` runs that file on the PR (`benchmarks/**` path filter) |
| E-002 | RSI-002 | B09 — the `command` secret provider retries a helper spawn that fails with `ETXTBSY` (`Text file busy`, os error 26) for a bounded time instead of failing the attempt | a helper that stays open for writing for a short time starts once the file is released: the new regression test `a_secret_helper_open_for_writing_is_retried_until_it_starts` fails before the change (`the secret helper could not be started: Text file busy`) and passes after; all frozen metrics unchanged apart from `rust_loc`/`test_fns` growing by the fix and its test | `rf116_secrets.rs:381` failed twice in ~20 CI runs on 2026-12-29 with `Text file busy (os error 26)` (PR #40 `test on PostgreSQL`, and `main` after merge; both reruns passed) | spawn retried up to 25 times / 10 ms step on `ErrorKind::ExecutableFileBusy`, then the original error; 1 new regression test | accepted | PR #41: `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny` all `success` on 28a61c7; `cargo fmt --all -- --check` exit 0 locally; `python3 scripts/rsi_metrics.py`: `rust_loc 60583` (+55), `test_fns 830` (+1), all other frozen metrics unchanged; spec `RF-116-secrets-and-variables.md` documents the retry |
| E-003 | RSI-003 | B02 — the `rf104_sensor.rs` end-to-end poke-gap assertion derives its bound from the stored clock (`min(prev ended + interval, first start + timeout)`, the `eligible_at` `decide_sensor` stores) instead of a fixed 900 ms wall-clock threshold | the checker accepts the observed slow-host timing (first poke started at T0 and ended at T0+1 131, next started at the T0+2 000 deadline — an 869 ms gap that the old `gap >= 900` rule rejected) and still rejects a tight loop (next start 10 ms after the last end); the end-to-end test asserts the same stored-clock bound; frozen metrics unchanged apart from `rust_loc`/`test_fns` growing by the checker and its tests | `rf104_sensor.rs:547` failed on CI with `next poke started 869 ms after the last ended` — the wait bound caps `eligible_at` at the deadline, so the last gap is legitimately shorter than the interval | gap check calls a pure `next_poke_due` helper (interval capped at the deadline) + `assert_no_tight_loop`; 2 new pure tests (slow-host sample accepted, tight-loop sample rejected); no product code changed | accepted | PR #43: `cargo fmt --all -- --check` exit 0 locally; `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny` all `success` on `1e4f148`; `python3 scripts/rsi_metrics.py`: `rust_loc 60667` (+84), `test_fns 832` (+2), all other frozen metrics unchanged; the observed 869 ms sample passes the derived bound, the tight-loop sample still panics |
| E-004 | RSI-004 | B04 — `scripts/release_bump.py` prepares a release bump from one command: workspace version in `Cargo.toml`, every workspace member in `Cargo.lock`, both Kubernetes `newTag` lines, the `CHANGELOG.md` section, the `docs/releases/vX.Y.Z.md` notes skeleton with versioned install commands, the `README.md` status line, and on a minor bump a `SECURITY.md` supported-versions row; `--check` re-asserts the RF-160 invariants plus the provenance gate and refuses leftover placeholders | one command replaces the 7-file hand edit (5 files in the 0.1.1 bump PR) and `--check` catches every drift the RF-160 test enforces, so a bump PR is verifiable on this host where `cargo test` cannot compile; all frozen metrics unchanged | 7 files edited by hand per bump PR (`bb29955`), release prep steps spread over the "Automatic releases" checklist; no local check short of CI | 1 command `python3 scripts/release_bump.py VERSION --kind minor\|patch` + `--check`; new unit tests | accepted | PR #44: `python3 -m unittest discover -s benchmarks/tests` → `Ran 63 tests ... OK (skipped=3)` (16 new in `test_release_bump.py`); `python3 scripts/release_bump.py 0.1.1 --check` → `10/10 checks passed` on the merged 0.1.1 tree; scratch bump on a copy of the real tree to `0.1.2 --kind patch` updated 9 files, `--check` failed only on `no leftover release markers` and passed `10/10` after filling; CI on `2e6ede3`: `tooling unit tests`, `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny` all `success`; `python3 scripts/rsi_metrics.py`: all frozen metrics unchanged (`rust_loc 60667`, `test_fns 832`) |
| E-005 | RSI-005 | B10 — the CLI test in `crates/rustflow-cli/tests/rf007_cli_signals.rs` proves a timed-out task received `SIGTERM` from a marker the task's `TERM` trap writes, instead of a 4 s wall-clock bound around the whole `rustflow run` | the marker file is the evidence: a stop that skipped to the `SIGKILL` after the 5 s grace period never lets the trap run, while a 1 s timeout plus a slow parallel-test start (the observed 4.07 s run) still writes it, so the assertion stops depending on process start time; frozen metrics unchanged apart from `rust_loc`/`test_fns` | `rf007_cli_signals.rs:99` `took < 4 s` failed with `took 4.07378683s` on docs-only PR #43 commit `e88e663` (`fmt, clippy, test`, job log of check-run 162408579564) | `sh -c` task whose `TERM` trap writes `term` to a marker path and exits; the test asserts the marker (SIGTERM delivered) and keeps only a 60 s hang guard | accepted | PR #45: `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny` all `success` on `e4785c8` — job 162574133497 log: `test a_timed_out_task_is_stopped_by_sigterm_without_waiting_for_the_grace_period ... ok` (1.1 s); `cargo fmt --all -- --check` exit 0 locally; `python3 scripts/rsi_metrics.py`: `rust_loc 60683` (+16), `test_fns 832` unchanged, all other frozen metrics unchanged; the assertion is the marker file, so a stop that went straight to SIGKILL leaves no marker and fails |
| E-006 | RSI-006 | B05 — a guard in `crates/rustflow-storage/src/pg_schema.rs`: the PostgreSQL migration list must carry one entry for every SQLite migration after the baseline at the same version (the existing test only compares the last version), and the live SQLite and PostgreSQL schemas must hold the same tables and columns apart from the documented `run.rowid` | the version guard reports nothing missing on today's lists and reports a removed intermediate PostgreSQL entry (e.g. 10); the live schema comparison returns the same table-to-column map on both engines once `run.rowid` is removed, and fails on the job with a PostgreSQL server if any migration drifts; frozen metrics unchanged apart from `rust_loc`/`test_fns` growing by the guard and its tests | `postgres_migrations_reach_the_latest_version` asserts only ascending versions and `last == LATEST_SCHEMA_VERSION`, so deleting an intermediate PostgreSQL entry (e.g. 23, which adds `api_token.scopes`) leaves it green; the gap surfaces later as `column "scopes" of relation "api_token" does not exist` in the `test on PostgreSQL` job (pitfall in the schema-change checklist) | 3 new tests: a missing-version helper (two pure cases), the real list parity, and the live schema comparison which runs only when `RUSTFLOW_TEST_POSTGRES_URL` is set | accepted | PR #49: on `e3d9819` the `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests` and `Airflow 3.1.7 imports the benchmark DAGs` checks are `success` (the benchmark `single-host smoke` job was still running); the PostgreSQL job log prints `pg_schema::tests::postgres_and_sqlite_schemas_hold_the_same_tables_and_columns ... ok` plus the two list tests; the first CI round failed to compile with E0282 at `pg_schema.rs:355` (fixed by annotating the map type); `python3 scripts/rsi_metrics.py`: `rust_loc 60806` (+123), `test_fns 835` (+3), all other frozen metrics unchanged; `crates/rustflow-storage/src/migrations.rs` (`versions_are_contiguous_and_latest_... [truncated]
| E-007 | RSI-007 | B07 — `scripts/spec_test_trace.py` extracts every test citation a spec makes (a `crates/<crate>/tests/<file>.rs` path and a backticked snake_case test-name identifier), verifies the file exists and holds a test and the name occurs verbatim under `crates/*/tests/` or `crates/*/src/`, and `--check` fails when an `implemented` spec cites no test at all | every `Status: implemented` spec cites at least one existing test file, every cited test file exists with a test in it and every cited test name exists verbatim, so the traceability ratio reaches all implemented specs (baseline 18 of 32 specs, 45 path citations, 0 missing) and a later rename or removal fails the check; all frozen metrics unchanged | 18 of 32 specs cite a test file path (14 cite none, all implemented except `RF-201`); no local check verifies a citation, so the provenance audit had to compare names by hand | `specs_with_test_citation` 31 of 32 (all 31 implemented specs; `RF-201` is `part implemented` and records scope only), `citations_missing` 0, `names_missing` 0, 5 new unit tests in `benchmarks/tests/test_spec_test_trace.py` | accepted | PR #50 (`6b4d587`): `python3 scripts/spec_test_trace.py --check` exits 1 before the backfill (`specs_cited 18`, `specs_uncited_implemented 13`) and 0 after it (`specs_total 32`, `specs_cited 31`, `specs_uncited_implemented 0`, `specs_uncited_part 1`, `test_citations 98`, `citations_missing 0`, `cited_names 51`, `names_missing 0`); `python3 -m unittest discover -s benchmarks/tests` -> `Ran 68 tests ... OK (skipped=3)` (63 before, +5); `cargo fmt --all -- --check` exit 0 locally; `python3 scripts/rsi_metrics.py`: `rust_loc 60806`, `test_fns 835`, all other frozen metrics unchanged |
| E-011 | RSI-011 | V01 — ADR-041 decision 3: the `driver.py` cron drain for Airflow (snapshot the pending DagRuns at window close, drain them with the DAGs still unpaused, then pause) | an Airflow-like engine that freezes queued runs while paused drains `drained: false` / `still_pending: 1` with the pause-first order and `drained: true` / `still_pending: 0` / `targets: 1` with the fix; a DagRun created after the window close does not hold the drain open; RustFlow still pauses before its first poll; frozen metrics unchanged (no `.rs` file touched) | pause-then-drain: the 2026-12-30 diagnostic repeat waited 900.4 s with `still_pending: 49` and 19 ready task instances never queued; the 8 new tests error against the pre-change driver (`Ran 43 tests ... FAILED (errors=8, skipped=3)`) | `close_cron_window(e, ["p"], 5, "airflow")` on the frozen engine -> `{'drained': True, 'waited_ms': 0, 'still_pending': 0, 'targets': 1}`, the same engine paused first -> `{'drained': False, 'still_pending': 1}`; `unittest discover -s benchmarks/tests` -> `Ran 130 tests ... OK (skipped=3)` | accepted | PR #54 CI on `a9797ab`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`) |
| E-012 | RSI-012 | V01 — a cron window is scoped to the runs due at or before it closed: `summarize.py` excludes the post-window DagRuns a drain-first Airflow close leaves behind (RSI-011), reports them as `post_window_runs` / `post_window_attempts`, and subtracts the effects their own attempts consumed from `duplicate_effects` | on a 2-run cron fixture (in-window runs finished; two post-window DagRuns frozen `running` by the pause: one finished task plus two scheduled tasks, and one scheduled task) `correctness.pass` is `false` before the change (`attempts 44`, `runs_seen 4`, `run_states {'running': 2, 'success': 2}`, `tasks_not_started 3`, `dispatch_ms n 21`) and `true` after it (`attempts 40`, `runs_seen 2`, `post_window_runs 2`, `post_window_attempts 4`, `tasks_not_started 0`, `duplicate_effects 0`, `dispatch_ms n 20`, `first_task_ms n 1`); an unfinished in-window run still fails and a run due at `end_ms` stays in; frozen metrics unchanged | `summarize.py` counted every exported attempt: `run_states` held `running`, correctness required all runs terminal, `tasks_not_started 3`, and a post-window started task added a `dispatch_ms` sample (n 21); the 5 new tests against the pre-change `summarize.py` give `Ran 48 tests ... FAILED (failures=1, errors=4, skipped=3)` | post-window rows out of `run_states`, correctness, unstarted/failed counts and every latency metric, reported as `post_window_runs` / `post_window_attempts`, their effects not duplicates; `benchmarks/tests` 135 tests (3 skipped, +5) | accepted | PR #55 CI on `59f1b74`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); `cargo fmt --all -- --check` exit 0 locally |
| E-013 | RSI-013 | V01 — `benchmarks/scripts/criterion3_gate.py` scores criterion 3 of `benchmarks/PLAN.md` from the `summary.json` files a results round directory holds (cells, failing repeats, lost-or-duplicated counters, w3 run-state agreement across engines; `--json`, `--check`) | on the committed rounds the gate reproduces the verdicts the READMEs record — 2026-12-21: NOT MET, exactly 3 failures (`kind` `w5_cron_fleet` `airflow-k8s` `repeat-00..02`), 110 repeats, w3 match on both profiles; 2026-12-19: NOT MET, exactly 1 failure (`kind` `w5_cron_fleet` `airflow-k8s` `repeat-00`), 104 repeats, w3 match (reads the `measured_kind` layout) — a synthetic complete round is MET, and a failing repeat, a lost/duplicated counter with `pass: true`, w3 mismatch / uncompared / not-failed and an empty directory each flip it to NOT MET with a reason; frozen metrics unchanged | criterion 3 was judged by hand from the round README tables every time (2026-12-21: 110 repeats, 3 failing; 2026-12-19: 104 repeats, 1 failing); no command produced the verdict | `2026-12-21`: `repeats 110`, 3 failures (`run_states running 38/35/40`), `w3 match` ×2, `lost_or_duplicated 0`, NOT MET; `2026-12-19`: `repeats 104`, 1 failure (`running 3`), NOT MET; `--check` exit 1; `benchmarks/tests` 142 tests (3 skipped, +7 in `Criterion3GateTests`) | accepted | PR #56 CI on `40e0f93`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); `python3 -m unittest discover -s benchmarks/tests` -> `Ran 142 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`) |
| E-014 | RSI-014 | V01 — `benchmarks/scripts/criterion3_gate.py` fails closed on an incomplete round (`PLAN_SETUPS` + `coverage()` in `benchmarks/scripts/criterion3_gate.py`: a round is NOT MET unless it covers both profiles and the six setups of PLAN.md and each profile has a `w3_retry_timeout` repeat; `--json` gains `coverage`, the render a `coverage:` line; 3 new `Criterion3GateTests` (fixture now a complete round)) | a partial round directory — the committed 2026-12-21 round with the `kind` profile removed, a kind-only copy, or a copy without the `w3_retry_timeout` cell — reads `criterion 3: MET` (exit 0) before the change and NOT MET with a named missing profile / setup / w3 cell after it, while both committed rounds still read NOT MET with their recorded failures and the synthetic complete round still reads MET; frozen metrics unchanged | the gate scores only the repeats present in the directory it is given: single-host-only copy of 2026-12-21 (`63319a5`) → `criterion 3: MET`, 79 repeats, 1 profile, no AF-K/RF-K cell; kind-only copy → `MET`, 28 repeats; single-host copy without `w3_retry_timeout` → `MET`, 64 repeats, a note only although criterion 3 requires the w3 outcomes to match Airflow's | partial 2026-12-21 copies before -> after: single-host only (79 repeats) `criterion 3: MET` rc 0 -> `NOT MET — round does not cover the kind profile` rc 1; kind only (28 repeats) `MET` -> `NOT MET — round does not cover the single-host profile`; kind `w5` 3 repeats `NOT MET` (3 failed) -> NOT MET with missing setups + no w3; single-host without `w3_retry_timeout` (64 repeats) `MET` -> `NOT MET — … single-host has no w3_retry_timeout repeat to compare`; committed 2026-12-21 still NOT MET (3 failures, `coverage complete`, 110 repeats) and 2026-12-19 NOT MET (1 failure, complete, 104); synthetic complete round MET; `benchmarks/tests` 145 tests (3 skipped, +3); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`) | accepted | new tests error against the pre-change g... [truncated]
| E-015 | RSI-015 | V01 — `benchmarks/scripts/round_overlay.py` folds a re-run of existing repeats (the B12 `w5_cron_fleet` / `airflow-k8s` kind repeats) into a copy of the round they replace and scores the copy with `criterion3_gate.evaluate()`; refuses a re-run repeat the round does not hold, an existing output directory, and an overlay holding no measured repeat; writes `overlay.json` | the B12 re-run can be scored by one command: a kind-only re-run directory reads NOT MET (`round does not cover the single-host profile`), the overlaid copy reads the round's own verdict with exactly the overlaid repeat directories changed (their `summary.json` bytes equal the re-run's) and the base directory untouched, and an unknown repeat path or an existing output directory is refused with nothing written | assembling the re-run is a hand copy of the round (1,096 files, 8.8 MB) plus swapping 3 repeat directories (9 files each), with no record in the tree of which repeats came from the re-run; `benchmarks/tests` 145 tests (3 skipped), `test_bench.py` 58 | one command `round_overlay.py <round> <rerun> <out>` prints the replaced repeats and the gate verdict and writes `overlay.json`; 5 new tests in `RoundOverlayTests`; frozen metrics unchanged | accepted (a checked assembly step for the B12 re-run with tests; no product code) | `benchmarks/scripts/round_overlay.py`; 5 tests in `RoundOverlayTests`; probe on the committed round: `round_overlay.py benchmarks/results/2026-12-21/63319a5 <kind-only rerun> <out>` -> 3 repeats replaced (`kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00..02`), copy 110 repeats / 2 profiles / coverage complete / `NOT MET — 3 repeat(s) failed the correctness gate` (the copies were identical, so the verdict equals the base round's), a second run refuses `output directory already exists` rc 2; synthetic fixture: base NOT MET -> copy MET with only the two re-run repeats changed; `benchmarks/tests` 150 tests (3 skipped), `test_bench.py` 63 |
| E-016 | RSI-016 | V01 — `benchmarks/scripts/round_overlay.py` accepts a re-run directory in the `run_suite.sh` layout (`<workload>/<engine>/repeat-NN`, what the `RFBench` node writes) by mapping each such repeat onto the round repeat with the same workload, engine and repeat number; unknown and ambiguous repeats are refused | the node's w5 re-run directory overlays the 2026-12-21 round in one command: the three `w5_cron_fleet` / `airflow-k8s` repeats are replaced, the copy reads the round's verdict with `coverage: complete`, and a run_suite-layout repeat the round does not hold or one that matches more than one round repeat is refused with nothing written (the round layout keeps working) | a copy of the three 2026-12-21 kind w5 repeats in the run_suite layout -> `refused: no measured repeat under the re-run directory`, rc 2 (`criterion3_gate.repeats` needs the 7-part `<profile>/raw/measured*/...` path); `benchmarks/tests` 150 tests (3 skipped), `test_bench.py` 63 | one command, 3 repeats replaced, `sources` names the re-run path of each replaced round repeat; 3 new tests in `RoundOverlayTests`; frozen metrics unchanged | accepted (one command overlays the node's re-run directory; no product code) | `benchmarks/scripts/round_overlay.py`; `benchmarks/tests/test_bench.py`; `benchmarks/README.md`; probe on the committed 2026-12-21 round: its 3 kind w5 repeats copied into the run_suite layout -> `refused: no measured repeat under the re-run directory` rc 2 before the change, after it `3 repeat(s) replaced`, `sources` = `w5_cron_fleet/airflow-k8s/repeat-00..02`, copy 110 repeats / 2 profiles / coverage complete / `NOT MET — 3 repeat(s) failed the correctness gate`, base untouched; `benchmarks/tests` 153 tests (3 skipped, +3), `test_bench.py` 66; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`) |

## B01 evaluation (2026-12-29, RSI-001)
- B01 ("publication-ready benchmark summary") was evaluated first and **left blocked, not
  implemented**: `benchmarks/results/README.md` marks every set internal — criterion 3 of
  `benchmarks/PLAN.md` is not met (reduced repeats on a shared WSL2 host; 2026-12-21 kind
  `airflow-k8s` `w5_cron_fleet` 3 repeats did not drain), and `PLAN.md` says nothing is published
  until it is. Meeting it needs a dedicated-host measurement round (the kind profile takes the
  node's Docker Desktop out, see ADR-039) plus the maintainer's answer to the open question in
  `RSI_STATE.md` — neither fits a loop run. Backlog row B01 is now `blocked`.

## RSI-003 re-rank (2026-12-29, before any code)
- **B02** is ranked first for this run: the only unblocked candidate with an
  observed CI failure (`next poke started 869 ms after the last ended` at
  `rf104_sensor.rs:547`); B01 stays blocked, B04 (release bump script) is next.
- Candidate: B02 — the end-to-end poke-gap assertion in
  `crates/rustflow-scheduler/tests/rf104_sensor.rs` must use the bound the
  scheduler actually enforces (`eligible_at = min(ended + interval, first
  start + timeout)`) instead of a fixed 900 ms wall-clock gap.
- Hypothesis: the observed slow-host sample passes the derived bound while a
  tight loop still fails it; the end-to-end test cannot fail on a slow host.
- Expected result: accepted if the two new pure tests pass, the end-to-end
  tests are unchanged in what they assert (no tight loop, bound still enforced)
  and PR CI is green.
- Rollback: revert the test change commit.

## RSI-002 re-rank (2026-12-29, before any code)
- **B09** is ranked first for this run: it hit twice in ~20 CI runs on 2026-12-29
  (`test on PostgreSQL` on PR #40 and on `main` after merge), sits in the production
  `command` secret-provider spawn path (a transient `ETXTBSY` fails the attempt before
  start), and has a deterministic regression test (hold the helper open for writing).
- **B02** (the RSI-001 nominee) stays second: it is a test-only wall-clock assertion in
  `rf104_sensor.rs:547`; its defect needs a slow CI host to observe.
- Candidate: B09 — `crates/rustflow-scheduler/src/secrets.rs` `resolve_command` retries
  `ETXTBSY` spawn failures for a bounded time
- Hypothesis: a helper that is open for writing for ≤ 250 ms starts once the file is
  released, so the intermittent `rf116_secrets.rs` failures stop and a regression test
  fails before the change and passes after
- Expected result: accepted if the regression test is red before, green after, and the PR CI is green
- Rollback: revert the fix + test commit

## RSI-004 re-rank (2026-12-29, before any code)
- **B04** is ranked first for this run: release prep is the only unblocked candidate whose
  cost recurs on every user-visible merge (the 0.1.1 bump PR `bb29955` edited 7 files by
  hand) and the invariant is already pinned by `rf160_release.rs`, so the script can be
  tested with plain Python unit tests where the Rust release test cannot compile on Windows.
- B10 (`rf007_cli_signals.rs:99` 4 s bound) is second: it is a test-only wall-clock bound
  whose defect needs a loaded CI host to observe, and it hit once. B01 stays blocked.
- Candidate: B04 — `scripts/release_bump.py` (`VERSION --kind minor|patch [--date]
  [--root]`, plus `--check`).
- Hypothesis: one bump run rewrites all version-carrying files identically to the 0.1.1
  bump PR and `--check` passes after the prose markers are filled, fails before; the
  script refuses a non-increasing version, an already-bumped version and a stale tag.
- Expected result: accepted if the new unit tests pass, `python3 -m unittest discover -s
  benchmarks/tests` is green on Windows, and PR CI is green.
- Rollback: revert the script + test commit (no product code touched).

## RSI-005 re-rank (2026-12-29, before any code)
- **B10** is ranked first for this run: it is the only unblocked candidate with a recorded
  CI failure (`took 4.07378683s` at `rf007_cli_signals.rs:99`, docs-only PR #43) and it is
  test-only, so it cannot change product behaviour. B01 stays blocked; B05 (migration parity),
  B06 (CI duration budget) and B07 (test-to-spec traceability) come after it.
- Candidate: B10 — replace the 4 s wall-clock bound around `rustflow run` with a `TERM` trap
  marker written by the timed-out task itself, keeping only a hang guard.
- Hypothesis: the marker proves `SIGTERM` delivery independently of how long the binary takes
  to start, so a run that took 4.07 s under parallel load still passes; a runner that killed
  the task without `SIGTERM` writes no marker and the test fails.
- Expected result: accepted if the rewritten test passes on PR CI (`fmt, clippy, test`,
  `test on PostgreSQL`) and the frozen metrics move only by this test's lines.
- Rollback: revert the test change commit (no product code touched).

## RSI-006 re-rank (2026-12-30, before any code)
- **B05** is ranked first for this run: it is the only unblocked candidate whose failure mode the
  project has already paid for (a missing PostgreSQL entry is caught one column at a time by the
  `test on PostgreSQL` job), it is test-only, and the guard can read the storage crate's own
  migration lists. B06 (CI duration budget) needs recorded run history and B07 (spec-to-test
  traceability) needs a spec-to-test extractor; both come after. B01 stays blocked (criterion 3 of
  `benchmarks/PLAN.md` unmet; the dedicated-host round is a main-session job).
- Note carried in from the merged AF-K diagnostic PR #47: `benchmark_result_sets` is now 5 and
  `adrs` 40 (ADR-041). The maintainer answer recorded in `RSI_STATE.md` 2026-12-30: benchmark numbers
  MAY be published per `docs/sop/BENCHMARK_PROTOCOL.md` once criterion 3 passes on a dedicated-host
  round.
- Candidate: B05 — `crates/rustflow-storage/src/pg_schema.rs` tests: a missing-version guard over the
  two migration lists and a live schema comparison that runs in the PostgreSQL CI job.
- Hypothesis: with the new guard a PostgreSQL entry removed from the middle of `PG_MIGRATIONS` is
  reported before any runtime error, and the migrated SQLite and PostgreSQL schemas compare equal
  table-by-table and column-by-column after removing the documented `run.rowid` difference.
- Expected result: accepted if `cargo fmt --all -- --check` is clean locally, PR CI is green on all
  six checks (the PostgreSQL job exercises the live comparison), and `rust_loc`/`test_fns` grow only
  by the new tests.
- Rollback: revert the test change commit (no product code touched).

## RSI-007 re-rank (2026-12-30, before any code)
- **B07** is ranked first for this run, ahead of B06 (CI duration budget): B06 needs live workflow-run
  history and a token, which the repository and CI do not have, so its "fail the report" check could
  only ever be run by hand and its baseline drifts with GitHub runner load. B07 is a static check of
  files already in the tree, it fixes a measured gap (only 18 of 32 specs cite a test file; the
  provenance audit compared names by hand), and it is verifiable on this host with plain Python unit
  tests where the Rust crates cannot compile. B01 stays blocked (criterion 3 of `benchmarks/PLAN.md`
  unmet; the dedicated-host round is a main-session job).
- Candidate: B07 — `scripts/spec_test_trace.py` plus a backfill of the `## Tests` citations in the
  13 implemented specs that name no test file.
- Hypothesis: a cited test path that is removed or renamed, and a cited test name that no longer
  exists, both fail `--check`; after the backfill every implemented spec cites at least one existing
  test file and `--check` exits 0; the frozen metrics are unchanged (no `.rs` file is touched).
- Expected result: accepted if the new unit tests pass locally, `python3 scripts/spec_test_trace.py
  --check` passes on the tree, and PR CI is green.
- Rollback: revert the script, tests and spec citations (no product code touched).

## RSI-008 re-rank (2026-12-30, before any code)
- **B06** is ranked first for this run: B05, B07, B02, B04, B09, B10 and B03 are done; the only
  other unblocked candidate is B08 (loop iteration efficiency), which needs per-run iteration
  counts that no file records. B06's data source exists: the public repo's `GET /actions/runs`
  returns 74 completed runs and the loop holds a read token at run time (never committed or
  printed). B01 stays blocked (criterion 3 of `benchmarks/PLAN.md` unmet; the dedicated-host round
  is a main-session job).
- Candidate: B06 — `scripts/ci_duration_report.py` computes the median wall time
  (`run_started_at` -> `updated_at`) per (workflow, event) from an Actions runs API snapshot,
  records a committed baseline `docs/rsi/ci_duration_baseline.json`, and `--check` exits 1 when an
  enforced group's median is more than 20% slower than its baseline.
- Hypothesis: with the baseline recorded at `c5c310a` (CI `pull_request` median 212.0 s over 28
  successful runs), a snapshot whose CI wall times grow past 254 s fails `--check` and prints the
  regressed group; groups with fewer than 5 baseline samples are recorded but not enforced;
  `--check` on the recorded snapshot itself exits 0.
- Expected result: accepted if the unit tests pass locally, `--check` on the recorded snapshot
  exits 0 and on a +21% fixture exits 1, and PR CI is green.
- Rollback: revert the script, tests, baseline JSON and docs (no product code touched).

## RSI-008 — 2026-12-30 — B06 CI duration budget (tooling + docs)
- Problem: no CI duration baseline existed anywhere in the tree (`ci_median_seconds` had no recorded value), so a workflow creeping slower could not be detected from the repo; the 74-run snapshot at `c5c310a` spans `CI|pull_request` medians across n=30 runs with a 42 s .. 347 s range and nothing recorded it. B06 was ranked first: B08 (loop iteration efficiency) has no per-run iteration data anywhere in the tree, and B01 stays blocked.
- Change: `scripts/ci_duration_report.py` (stdlib; `--input` one or more Actions runs API pages, `--record`, `--baseline`, `--check`, `--json`), `benchmarks/tests/test_ci_duration_report.py` (12 tests), `docs/rsi/ci_duration_baseline.json` recorded from the 74-run snapshot at `c5c310a` on 2026-12-30, `docs/rsi/RSI_EXPERIMENTS.md` (E-008 re-rank in `0922374` before the code), `RSI_BACKLOG/STATE/BENCHMARKS/MEMORY` updated.
- Baseline metric: no recorded `ci_median_seconds`; snapshot of 74 completed runs at `c5c310a`: `CI|pull_request` median 212.0 s (n=30), `CI|push` 223.0 s (n=14), `Benchmark tooling|pull_request` 573.5 s (n=12), `Build binaries|push` 690.5 s (n=2, tag builds only); no check could fail.
- Candidate metric: baseline JSON holds 8 groups, 3 enforced (>= 5 samples: `CI|pull_request`, `CI|push`, `Benchmark tooling|pull_request`); `--check` on the recorded snapshot exits 0, a 121 s median against a 100 s baseline (n=6) exits 1, and 120 s passes (threshold is strictly >20%). Frozen metrics unchanged (no `.rs` file touched: `rust_loc 60806`, `test_fns 835`); `benchmarks/tests` runs 80 tests (3 skipped, +12).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 80 tests ... OK (skipped=3)`; `python3 scripts/ci_duration_report.py --input <74-run page> --check` exit 0; `cargo fmt --all -- --check` exit 0 locally; PR #51 CI on `efaa34e`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a committed baseline makes the metric reproducible, and `--check` fails only on a >20% median regression of an enforced group; low-sample workflows such as `Build binaries` are recorded but not enforced).
- Lesson: a duration budget needs a committed median baseline and an explicit sample floor — a mean over a handful of tag builds or a group with 1-2 runs would fire on normal runner spread; record every group, enforce only those with at least 5 runs.
- Next: RSI-009 — B08 loop iteration efficiency (re-rank first); B01 stays blocked.

## RSI-009 re-rank (2026-12-30, before any code)
- **B08** is the only unblocked candidate left in the seeded backlog; B01 stays blocked (criterion 3 of `benchmarks/PLAN.md` unmet, the dedicated-host round is a main-session job). RSI-008 deferred B08 because no file in the tree records per-run iteration counts — true of the repository, but the loop's own Hermes session store keeps one row per cron run with `api_call_count` (model round-trips, what the runtime's iteration counter counts) and `tool_call_count`: 137 `rustflow-hourly-loop` runs from 2026-12-19 to 2026-12-30, median 56 round-trips, max 98, and 9 runs at >= 100 tool calls (one assistant turn can call several tools, so tool calls >= round-trips). No baseline records any of it, so a run that burns iterations cannot be seen from the repo.
- Candidate: B08 — `scripts/loop_iteration_report.py` reads a JSON snapshot of those run rows (exported from the session store, never committed), records a committed baseline `docs/rsi/loop_iteration_baseline.json`, and `--check` exits 1 when a job's median iterations grow more than 20% over the baseline median or when any finished run reaches the 100-iteration cap.
- Hypothesis: with the baseline recorded from the 137-run snapshot at `7a82476` (median 56 iterations, 0 runs at the cap of 100), `--check` on the recorded snapshot exits 0, a fixture whose median is 68 against a 56 baseline (n=5) exits 1, and a single run at 100 iterations exits 1 even when the median is unchanged; the frozen metrics do not move (no `.rs` file is touched).
- Expected result: accepted if the new unit tests pass locally, `--check` on the recorded snapshot exits 0 and on the two regression fixtures exits 1, and PR CI is green.
- Rollback: revert the script, tests, baseline JSON and docs (no product code touched).

## RSI-009 — 2026-12-30 — B08 loop iteration budget (tooling + docs)
- Problem: the loop's 100-iteration cap was only visible in the prompt of each run; no file recorded what a run costs, so a run that burned model round-trips could not be compared with earlier ones. The 137-run snapshot at `7a82476` spans 8..98 model round-trips per run (median 56.0, p90 70) and 9 runs at >= 100 tool calls. B08 was the only unblocked backlog row left (B01 blocked).
- Change: `scripts/loop_iteration_report.py` (stdlib; `--input` one or more snapshot files, `--record`, `--baseline`, `--check`, `--json`), `benchmarks/tests/test_loop_iteration_report.py` (17 tests), `docs/rsi/loop_iteration_baseline.json` recorded from the 137-run snapshot at `7a82476` on 2026-12-30, E-009 re-rank in `6c1a4a3` before the code, `RSI_BACKLOG/STATE/BENCHMARKS/MEMORY/CHANGELOG` updated.
- Baseline metric: no recorded `loop_iterations_median`; 137 finished `rustflow-hourly-loop` runs (2026-12-19 .. 2026-12-30): median 56.0 iterations (p90 70, max 98, min 8), 0 runs at the 100-iteration cap; no check could fail.
- Candidate metric: `docs/rsi/loop_iteration_baseline.json` holds 1 job (enforced, 137 samples): median 56.0, max 98, cap_hits 0; `--check` on the recorded snapshot exits 0, on the same snapshot scaled by 1.25 (+25% median, 9 cap hits) exits 1, on a fixture at exactly +20% (60 vs 50) exits 0; frozen metrics unchanged (no `.rs` file touched: `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`); `benchmarks/tests` runs 97 tests (3 skipped, +17).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 97 tests ... OK (skipped=3)`; `python3 scripts/loop_iteration_report.py --input <137-run snapshot> --check` exit 0; `python3 scripts/loop_iteration_report.py --input <+25% snapshot> --check` exit 1; `cargo fmt --all -- --check` exit 0 locally; PR #52 CI on `594c598`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a committed median baseline per loop job plus a check that fails on a >20% median growth or on any finished run at the 100-iteration cap; no product code touched).
- Lesson: a budget is only enforceable when its counter is exported to a snapshot the repo can read; use the model round-trip count (`api_call_count`) as iterations — tool calls over-count because one turn can call several tools in parallel — and treat the cap as a hard rule, not a percentage (baseline cap_hits 0, so one run at 100 fails even when the median is flat).
- Next: RSI-010 — B11 loop prompt size (re-rank first); B01 stays blocked.

## RSI-010 re-rank (2026-12-30, before any code)
- **B11** is the only unblocked candidate left in the backlog: B01 stays blocked (criterion 3 of
  `benchmarks/PLAN.md` unmet, the dedicated-host round is a main-session job) and every other seeded
  row is done (B02, B03, B04, B05, B06, B07, B08, B09, B10). B11's data source exists outside the repo:
  each loop fire writes a cron output file under `cron/output/a923e41d7b43/` whose header carries
  `**Prompt Characters:**` — 50 runs from 2026-12-25 to 2026-12-30 span 55,086 -> 89,483 characters
  (+62%), and the prompt is re-sent with every model round-trip (RSI-009 baseline median 56 per run),
  so one run re-reads about 5.0M characters of prompt before any tool output.
- Candidate: B11 — `scripts/loop_prompt_report.py` parses the cron output files (the header counts plus
  a section split of the prompt body: one entry per invoked skill and the loop instructions), records a
  committed baseline `docs/rsi/loop_prompt_baseline.json`, and `--check` exits 1 when the latest prompt
  of a job is more than 20% above the baseline character count.
- Hypothesis: with the baseline recorded from the 50-file snapshot at 1210ae9 (`rustflow-hourly-loop`
  latest 89,483 characters: rustflow-dev skill 50,554, github-pr-workflow skill 28,887, loop
  instructions 10,020), `--check` on the recorded snapshot exits 0 and a snapshot scaled by 1.21 exits
  1; a synthetic baseline of 100 characters passes at 120 and fails at 121 (the threshold is strictly
  >20%); the frozen metrics do not move (no `.rs` file is touched).
- Expected result: accepted if the new unit tests pass locally, `--check` on the recorded snapshot
  exits 0 and on the +21% fixture exits 1, and PR CI is green.
- Rollback: revert the script, tests, baseline JSON and docs (no product code touched).

## RSI-010 — 2026-12-30 — B11 loop prompt size (tooling + docs)
- Problem: every fire of the loop loads the full skills text plus the loop instructions and re-sends that prompt on every model round-trip; nothing in the tree recorded how large it is. The 50-file cron output snapshot at 1210ae9 spans 55,086 -> 89,483 characters (+62% in five days, the conventions sections grew after the repo went public) and the latest prompt is 89,483 chars against an RSI-009 median of 56 round-trips per run. B11 was the only unblocked backlog row (B01 blocked).
- Change: `scripts/loop_prompt_report.py` (stdlib; `--input` file or directory, `--record`, `--baseline`, `--check`, `--json`), `benchmarks/tests/test_loop_prompt_report.py` (25 tests), `docs/rsi/loop_prompt_baseline.json` recorded from the 50-file snapshot, E-010 re-rank (`b3839ab`) before the code, RSI docs updated. No `.rs` file touched, no release (tooling + docs only).
- Baseline metric: no recorded `loop_prompt_chars`; 50 `rustflow-hourly-loop` runs (2026-12-25 .. 2026-12-30): latest 89,483 chars, median 60,038.0, min 55,086, max 89,483; latest split rustflow-dev 50,554 / github-pr-workflow 28,887 / loop instructions 10,018; no check could fail.
- Candidate metric: baseline JSON 1 job enforced (50 samples); `--check` on the recorded snapshot exits 0, on a 5-file fixture at 108,000 chars (+20.7%) exits 1; unit boundary: 120 chars against a 100 baseline passes and 121 fails; frozen metrics unchanged (no `.rs` file touched: `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`); `benchmarks/tests` runs 122 tests (3 skipped, +25).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 122 tests ... OK (skipped=3)`; `python3 scripts/loop_prompt_report.py --input <cron output dir> --check` exit 0; `cargo fmt --all -- --check` exit 0 locally; PR #53 CI on `6eeaa4c`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a committed latest-prompt baseline per loop job plus a check that fails on a >20% growth; the section split names the block that holds most of the prompt without budgeting it separately).
- Lesson: the prompt is a step function re-sent every iteration, so budget the latest run rather than a median; split the body into its skill and instruction blocks so growth is attributable, and keep the snapshot (cron output files with session transcripts) out of the repo like the iteration snapshot.
- Next: RSI-011 — re-rank first; the seeded backlog is drained except B01 (blocked on the dedicated-host round), so the next unit is a validation-track slice.

## RSI-011 re-rank (2026-12-30, before any code)
- The seeded backlog is drained: B02..B11 are done and B01 stays blocked on the dedicated-host round
  (criterion 3 of `benchmarks/PLAN.md` unmet; the round is a main-session job this loop only prepares
  for). Parity (ladder step 2) is empty: 31 specs `implemented`, 1 `part implemented` (`RF-201`), no
  unticked acceptance box. The ladder moves to step 3, the validation track.
- **ADR-041 decision 3** names the next bounded slice for the AF-K `w5_cron_fleet` `airflow-k8s` drain:
  `benchmarks/scripts/driver.py` pauses every DAG in the cron `finally:` block and only then calls
  `wait_drained`, but an Airflow pause also freezes scheduling of task instances that are already
  queued. In the 2026-12-30 diagnostic repeat (`benchmarks/results/2026-12-30/816ad82d/w5-afk-drain-diag.md`)
  19 task instances were ready before the pause and never got a queue time, 65 successors never
  started, and `still_pending` stayed 49 after 900.4 s. Until the driver drains first, a re-run of the
  three `63319a5` kind repeats cannot pass criterion 3 whatever the engine does.
- Candidate: in `driver.py`, for `engine == airflow` and `kind == cron` only, snapshot the pending runs
  when the window closes, drain those targets while the DAGs are still unpaused (DagRuns created after
  the window are ignored, so the unpaused cron schedule cannot hold the drain open), then pause and
  record `drain.targets`. RustFlow keeps pause-before-drain (its pause stops new runs only). New
  `close_cron_window` helper + `wait_drained(targets=...)`, covered by bench tooling tests.
- Hypothesis: with the current order a fake Airflow engine that freezes queued runs while paused gives
  `drained: false` and `still_pending: 1`; with the fix the same engine gives `drained: true`,
  `still_pending: 0`, `targets: 1` and is paused only after the drain; a DagRun that appears after the
  snapshot does not hold the drain open; RustFlow still pauses before its first drain poll. Frozen
  metrics do not move (no `.rs` file is touched).
- Expected result: accepted if the new bench tooling tests pass locally, `python3 -m unittest discover
  -s benchmarks/tests` stays green, and PR CI is green. The real gate (criterion 3) still needs the
  three kind repeats on the node, which this loop must not start.
- Rollback: revert `benchmarks/scripts/driver.py` and its tests (no product code touched).

## RSI-011 — 2026-12-30 — V01 ADR-041 decision 3: Airflow cron drain order (bench tooling + docs)
- Problem: `driver.py` paused every DAG in the cron `finally:` block and only then called `wait_drained`, but an Airflow pause also freezes scheduling of task instances that are already queued (ADR-041). The 2026-12-30 diagnostic repeat (`benchmarks/results/2026-12-30/816ad82d/w5-afk-drain-diag.md`) left 19 ready task instances in `scheduled` with no queue time, 65 successors never started, and `still_pending: 49` after 900.4 s, so the three `63319a5` `w5_cron_fleet` `airflow-k8s` kind repeats could not drain and criterion 3 of `benchmarks/PLAN.md` cannot pass on a re-run until the driver drains first. The seeded backlog is drained and parity has no open item, so the ladder's validation track (step 3) was the queue.
- Change: `benchmarks/scripts/driver.py` — new `run_ref(run)` and `close_cron_window(engine, names, timeout_s, engine_name)`; `wait_drained(..., targets=None)` waits only for the `(pipeline, run)` refs that were pending when the window closed; `Airflow.pending_runs` tags each row with its `pipeline`; `main()`'s cron branch calls `close_cron_window` (Airflow: snapshot -> drain unpaused -> pause; RustFlow: pause -> drain) and records `drain.targets`. `benchmarks/tests/test_bench.py` — `CronDrainOrderTests`, 8 tests. `benchmarks/PLAN.md` updated; no `.rs` file touched, no release (tooling + docs only).
- Baseline metric: pause-then-drain; the frozen-engine probe gives `{'drained': False, 'waited_ms': 0, 'still_pending': 1}` (and with a real timeout the drain burns the whole `--run-timeout`); the 8 new tests fail against the pre-change driver; `benchmarks/tests` 122 tests.
- Candidate metric: drain-then-pause for Airflow only; the same probe gives `{'drained': True, 'waited_ms': 0, 'still_pending': 0, 'targets': 1}` with `paused: True` afterwards; a DagRun created after the window close (`after-2`, `after-3`) does not hold the drain open; RustFlow's call order stays `[("pause", True), "poll"]`; `benchmarks/tests` 130 tests (3 skipped, +8); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 130 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #54 CI on `a9797ab`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (ADR-041 decision 3 implemented with bench tooling tests that fail before the change; RustFlow's pause semantics untouched; no product code).
- Lesson: an engine's "pause" is not one behaviour — Airflow's pause stops scheduling for queued task instances too, so a drain that runs after the pause waits on runs the scheduler will never start. Snapshot the in-flight set at the moment the window closes and wait for that set (a still-running cron schedule keeps creating runs), rather than asking the engine "is anything pending" after you told it to stop.
- Next: RSI-012 — re-rank first; the remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start.
## RSI-012 re-rank (2026-12-30, before any code)
- The seeded backlog is drained (B02..B11 done, B01 blocked on the dedicated-host round),
  parity has no open item (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes) and
  B12 (the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node) is blocked on
  that node — a main-session job this loop must not start. Ladder step 3 (validation track):
  read RSI-011's own result through the chain it feeds.
- **Defect found (evidence)**: RSI-011 drains Airflow cron windows with the DAGs still unpaused
  and pauses afterwards (`driver.py` `close_cron_window`). While the targets drain, the cron
  schedule keeps ticking: the 20 `w5` DAGs fire every minute (`w5_m01` `* * * * *`), so
  post-window DagRuns are created and then frozen `running` by the pause. `collect.py` exports
  every DagRun with `dr.run_after BETWEEN start - 330 s AND end + 330 s` (`MARGIN_MS`), so those
  post-window DagRuns are in `attempts.csv`, and `summarize.py` counts them as runs of the window:
  `run_states` includes `running`, `all(s in OK_STATES ...)` is false and `correctness.pass`
  is false; their started tasks also add latency samples. Reproduced with a 2-run fixture
  (in-window runs finished, one post-window run frozen `running` with 1 finished and 2 scheduled
  tasks, one more post-window run scheduled): `attempts 44`, `runs_seen 4`,
  `run_states {'running': 2, 'success': 2}`, `correctness.pass False`,
  `tasks_not_started 3`, `dispatch_ms n 21` (1 sample from outside the window). The skill note
  "collect.py drops them by dr.run_after" holds only for DagRuns due more than 330 s after the
  close; a drain that takes seconds leaves two or more 1-minute ticks inside the margin. A
  single-host Airflow w5 repeat can also finish a post-window task before the pause, whose
  effect would then read as a duplicate. So the RSI-011 fix alone would still fail the B12
  re-run for a second, harness-side reason.
- Candidate: in `summarize.py`, a cron window measures the runs due at or before `end_ms`
  (and after `start_ms` for latency, catch-up runs counted for correctness as today). Runs due
  after `end_ms` are exported by `collect.py` but are not part of the window: exclude them from
  `run_states`, correctness, `tasks_not_started`, failed counts and every latency distribution,
  report them as `post_window_runs`/`post_window_attempts`, and subtract the effects their own
  attempts consumed from `duplicate_effects` so a post-window task that finished before the
  pause is not called a duplicate. Effects are matched and consumed against every attempt
  before the filter, so attribution stays time-proximity based as it is today.
- Hypothesis: on the post-window fixture above, before the change `correctness.pass` is False
  (`run_states` holds `running`, `tasks_not_started 3`, `dispatch_ms n 21`); after it
  `correctness.pass` is True, `runs_seen 2`, `attempts 40`, `correctness.tasks_not_started 0`,
  `post_window_runs 2`, `post_window_attempts 4`, `duplicate_effects 0`, `dispatch_ms n 20`,
  `first_task_ms n 1`; an in-window unfinished run still fails correctness (guard), and a
  run due exactly at `end_ms` is still counted. Frozen metrics unchanged (Python and
  Markdown only; no `.rs` file is touched).
- Expected result: accepted if the new bench tooling tests pass, `python3 -m unittest discover
  -s benchmarks/tests` stays green, `cargo fmt --all -- --check` exits 0 and PR CI is green.
  The real gate (criterion 3) still needs the three kind repeats on the node (B12).
- Rollback: revert `benchmarks/scripts/summarize.py`, its tests and the README note (no product
  code touched).

## RSI-012 — 2026-12-30 — V01 a cron window keeps only the runs due at or before it closed (bench tooling + docs)
- Problem: RSI-011 drains an Airflow cron window with the DAGs still unpaused and pauses afterwards, so while the targets drain the cron schedule keeps creating DagRuns (the `w5` DAGs fire every minute) and the pause freezes them `running`. `collect.py` exports every DagRun with `dr.run_after` inside `start - 330 s .. end + 330 s` (`MARGIN_MS`), so those post-window runs are in `attempts.csv`, and `summarize.py` counted them in `run_states`, correctness and the latency distributions: on the repro fixture a drained window read `correctness.pass False`, `tasks_not_started 3`, `dispatch_ms n 21`. The skill note that "collect.py drops them by dr.run_after" holds only for runs due more than 330 s after the close, so a drain of seconds leaves one or more 1-minute ticks inside the margin — the B12 re-run would have failed the gate for this second harness-side reason whatever the engine did. Seeded backlog drained, parity empty, B12 blocked on the node, so the ladder's validation track (step 3) was the queue.
- Change: `benchmarks/scripts/summarize.py` — new `post_window(x, win)` (a cron window measures the runs due at or before `end_ms`); effects are matched against every exported attempt first, post-window rows are then excluded from `run_states`, correctness, unstarted/failed counts and every latency metric and reported as `post_window_runs` / `post_window_attempts`; an effect a post-window attempt consumed is subtracted from `duplicate_effects`. `benchmarks/tests/test_bench.py` `SummarizePostWindowTests` (5 tests); `benchmarks/README.md` window-scope note; no `.rs` file touched, no release (tooling + docs only).
- Baseline metric: repro fixture (40 in-window rows, 4 post-window rows, 41 effects): `attempts 44`, `runs_seen 4`, `run_states {'running': 2, 'success': 2}`, `correctness.pass False`, `tasks_not_started 3`, `dispatch_ms n 21`, `first_task_ms n 2`; the 5 new tests against the pre-change `summarize.py`: `Ran 48 tests ... FAILED (failures=1, errors=4, skipped=3)` (the fixture test fails on `correctness.pass`; the four others read the new `post_window_*` fields); `benchmarks/tests` 130 tests.
- Candidate metric: same fixture after the change: `attempts 40`, `runs_seen 2`, `post_window_runs 2`, `post_window_attempts 4`, `correctness.pass True`, `tasks_not_started 0`, `duplicate_effects 0`, `dispatch_ms n 20`, `first_task_ms n 1`; guards hold (unfinished in-window run -> `pass False`, `tasks_not_started 1`; run due at `end_ms` counted; serial window not filtered); `benchmarks/tests` 135 tests (3 skipped, +5); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 135 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #55 CI on `59f1b74`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a named defect removed with regression tests that fail before the change; no product code).
- Lesson: a window is a set of runs, not everything the collector exported around it — when a fix changes what the engine does around the window boundary (draining unpaused), re-read the collector and the summarizer as part of the same chain, because the margin that once only caught catch-up runs now also catches the extra runs the fix creates.
- Next: RSI-013 — re-rank first; the remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start.

## RSI-013 re-rank (2026-12-30, before any code)
- The seeded backlog is drained (B02..B11 done, B01 blocked on the dedicated-host round), parity
  has no open item (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes), and B12 (the
  three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node) is blocked on that node
  — a main-session job this loop must not start. Ladder step 3 (validation track): the slice that
  decides what B12 has to prove.
- **Gap (evidence)**: criterion 3 of `benchmarks/PLAN.md` ("every repeat passes the correctness
  gate; w3 outcomes match Airflow's; no lost or duplicated runs") is judged by hand from the
  round README tables every time a round ends, and the last two rounds were scored that way:
  2026-12-21 `63319a5` has 110 measured repeats (79 single-host, 31 kind) with 3 failing
  (`kind/w5_cron_fleet/airflow-k8s/repeat-00..02`); 2026-12-19 `fdd5f17e8f71` has 104 measured
  repeats (79 single-host, 25 kind, under `measured_kind`) with 1 failing
  (`kind/w5_cron_fleet/airflow-k8s/repeat-00`). When the B12 repeats finally run on the node, the
  same hand reading decides whether the gate is met — and a repeat can only be read out of the
  committed `summary.json` files `summarize.py` already writes (`correctness.pass`,
  `duplicate_effects`, `runs_not_finished`, `runs_missing_in_engine`, `bad_hash`,
  `successful_attempts_without_effect`, `run_states`).
- Candidate: new `benchmarks/scripts/criterion3_gate.py <round-dir>` that reads every measured
  repeat under a round directory (`<profile>/raw/measured*/<workload>/<engine>/repeat-NN/summary.json`),
  reports the cells (repeat passes / repeats run), the failures with their failing correctness
  fields, the lost-or-duplicated counter total, and whether the w3 run state maps agree across the
  engines of each profile (with Airflow present to compare against); `--json` for a dict and
  `--check` exiting 1 when criterion 3 is not met. No run history, no token, no new measurement.
- Hypothesis: on the committed rounds the gate reproduces the recorded verdicts — 2026-12-21:
  NOT MET, exactly 3 failures (`kind` `w5_cron_fleet` `airflow-k8s` `repeat-00..02`), 110 repeats,
  w3 agrees; 2026-12-19: NOT MET, exactly 1 failure (`kind` `w5_cron_fleet` `airflow-k8s`
  `repeat-00`), 104 repeats, w3 agrees (proves the `measured_kind` layout is read). On a synthetic
  complete round (all repeats pass, w3 `failed` on every engine) the gate is MET with 0 failures;
  each guard flips it to NOT MET with a reason — a repeat with `pass: false`, a lost/duplicated
  counter above 0 even when `pass: true`, w3 run states that differ between RustFlow and Airflow,
  and w3 with no Airflow engine to compare against. Frozen metrics unchanged (Python and
  Markdown only; no `.rs` file is touched).
- Expected result: accepted if the new bench tooling tests pass, `python3 -m unittest discover
  -s benchmarks/tests` stays green, `cargo fmt --all -- --check` exits 0 and PR CI is green.
  Criterion 3 itself still needs the three kind repeats on the node (B12); the gate only scores
  the tree it is given.
- Rollback: revert `benchmarks/scripts/criterion3_gate.py`, its tests and the README note (no
  product code touched).

## RSI-013 — 2026-12-30 — V01 criterion 3 scored from a results round directory (bench tooling + docs)
- Problem: criterion 3 of `benchmarks/PLAN.md` was read by hand out of the round README tables every time a round ended, and the two committed rounds were scored that way: 2026-12-21 (`63319a5`) 110 measured repeats with 3 failing (`kind/w5_cron_fleet/airflow-k8s/repeat-00..02`), 2026-12-19 (`fdd5f17e8f71`) 104 measured repeats with 1 failing (same cell, under the `measured_kind` layout). After the B12 kind repeats run on the `RFBench` node the same hand reading would decide whether the gate is met, although every fact the criterion needs is already in the `summary.json` `summarize.py` writes per repeat (`correctness.pass` and its counters, `run_states`). Seed backlog drained, parity empty, B12 blocked on the node, so the ladder's validation track (step 3) was the queue.
- Change: `benchmarks/scripts/criterion3_gate.py` (new, stdlib only) — `repeats()` walks `<profile>/raw/measured*/<workload>/<engine>/repeat-NN/summary.json`; `evaluate()` builds the cells (repeats passing / repeats run), names each failing repeat with its failing correctness counters or run states, sums the lost-or-duplicated counters (`bad_hash`, `successful_attempts_without_effect`, `duplicate_effects`, `runs_not_finished`, `runs_missing_in_engine`), compares the `w3_retry_timeout` run state maps across the engines of each profile (verdict `match` / `mismatch` / `not-failed` / `uncompared` when no Airflow engine is present), and reports `criterion_3.met` with reasons; `--json` prints the dict and `--check` exits 1 when not met. `benchmarks/tests/test_bench.py` `Criterion3GateTests` (7 tests); `benchmarks/README.md` layout line and note; no `.rs` file touched, no release (tooling + docs only).
- Baseline metric: no command produced the verdict; the recorded numbers were 2026-12-21 110 repeats / 3 failing and 2026-12-19 104 repeats / 1 failing; `benchmarks/tests` 135 tests (3 skipped), `test_bench.py` 48.
- Candidate metric: `python3 benchmarks/scripts/criterion3_gate.py benchmarks/results/2026-12-21/63319a5` -> `NOT MET — 3 repeat(s) failed the correctness gate`, `repeats 110`, `failures` exactly `kind / w5_cron_fleet / airflow-k8s / repeat-00..02` (`run_states running 38`, `running 35`, `running 40`), `w3_retry_timeout` `match` on `kind` and `single-host`, `lost or duplicated runs: 0`; `.../2026-12-19/fdd5f17e8f71` -> NOT MET, `repeats 104`, one failure (`running 3`), w3 `match` (so the `measured_kind` layout is read); `--check` on 2026-12-21 exits 1; the synthetic passing round is `MET` with 0 failures and the guard fixtures (failing repeat, `duplicate_effects 1` with `pass: true`, w3 mismatch / uncompared / not-failed, empty directory) each read NOT MET with their reason; `benchmarks/tests` 142 tests (3 skipped, +7); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 142 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #56 CI on `40e0f93`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a new verification helper with tests that reproduce the two recorded round verdicts; no product code).
- Lesson: a win criterion that lives only in a report table is re-judged by hand at every round — encode it as a command over the files the harness already writes, and prove the command against the rounds whose verdicts are already recorded (including the older directory layout) before trusting it on the next one.
- Next: RSI-014 — re-rank first; the remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start; score the re-run with `criterion3_gate.py <round> --check`. B01 stays blocked behind criterion 3.

## RSI-015 re-rank (2026-12-30, before any code)
- Re-ranked before coding — the seeded backlog is drained (B02..B15 done, B01 blocked on the
  dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked
  boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
  RSI-014 closed the gate on an incomplete round, which exposed the next step of the B12 flow: the
  three kind `w5_cron_fleet` / `airflow-k8s` repeats come back in a fresh kind-only directory, and
  that directory now reads NOT MET by construction (single-host profile missing), so the operator
  has to assemble them into a copy of `benchmarks/results/2026-12-21/63319a5` by hand — a copy of
  1,096 files / 8.8 MB plus swapping 3 repeat directories with no record of which repeats changed.
  New row **B16** is that gap and ships as RSI-015: `benchmarks/scripts/round_overlay.py` replaces
  only the repeats the re-run holds, refuses anything else, writes `overlay.json` and scores the
  copy with the RSI-013/RSI-014 gate. Re-rank again at the start of RSI-016.
- Baseline: `python3 benchmarks/scripts/criterion3_gate.py <kind-only copy of the 3 w5 repeats>`
  -> `criterion 3: NOT MET — round does not cover the single-host profile; kind has no cell for
  airflow-multi; kind has no cell for rustflow-k8s; kind has no w3_retry_timeout repeat to compare;
  3 repeat(s) failed the correctness gate`; the committed 2026-12-21 round still -> NOT MET with
  3 failures, 110 repeats, coverage complete.

## RSI-016 re-rank (2026-12-30, before any code)
- Re-ranked before coding — the seeded backlog is drained (B02..B16 done, B01 blocked on the
  dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked
  boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
  Walking the B12 flow end to end after RSI-015 found the next break: `run_suite.sh` writes its
  repeats at `<results>/<workload>/<engine>/repeat-NN` (the layout the README and the 2026-12-30
  diagnostic repeat, `run/w5_cron_fleet/airflow-k8s/repeat-00`, show), while `round_overlay.py` reads
  repeats through `criterion3_gate.repeats()`, which needs the 7-part round path
  `<profile>/raw/measured*/<workload>/<engine>/repeat-NN`. Probe — the three 2026-12-21 kind w5
  repeats copied into a run_suite-layout directory and passed to `round_overlay.py` ->
  `refused: no measured repeat under the re-run directory`, rc 2. So the node's re-run output still
  has to be hand-placed into the round layout before the overlay accepts it. New row **B17** is that
  gap and ships as RSI-016: the overlay resolves a run_suite-layout repeat onto the round repeat
  with the same workload, engine and repeat number when that is unique and refuses an unknown or
  ambiguous one by name. Re-rank again at the start of RSI-017.
- Baseline: `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5
  <run_suite-layout copy of the 3 w5 repeats> <out>` -> `refused: no measured repeat under the
  re-run directory`, rc 2, nothing written; `benchmarks/tests` 150 tests (3 skipped), `test_bench.py`
  63.

## RSI-016 — 2026-12-31 — V01 a run_suite-layout re-run directory overlays the round it replaces (bench tooling + docs)
- Problem: after RSI-015 the B12 re-run still had a manual step. `run_suite.sh` writes its repeats at
  `<results>/<workload>/<engine>/repeat-NN` (the README's results layout; the 2026-12-30 diagnostic
  repeat on the node is `run/w5_cron_fleet/airflow-k8s/repeat-00`), while `round_overlay.py` reads
  repeats through `criterion3_gate.repeats()`, which needs the 7-part round path
  `<profile>/raw/measured*/<workload>/<engine>/repeat-NN`. Probe: the three 2026-12-21 kind
  `w5_cron_fleet` / `airflow-k8s` repeats copied into a run_suite-layout directory ->
  `refused: no measured repeat under the re-run directory`, rc 2, so the node's output had to be
  hand-placed into the round layout first. Seeded backlog drained, parity empty, B12 blocked on the
  `RFBench` node -> validation track (ladder step 3).
- Change: `benchmarks/scripts/round_overlay.py` — `host_repeat_dirs()` reads repeats at
  `<workload>/<engine>/repeat-NN/summary.json`; `resolve()` pairs each re-run repeat with the round
  repeat it replaces (round-layout repeats as they are; a run_suite-layout repeat mapped onto the
  unique round repeat with the same workload, engine and repeat number; an unknown repeat, a repeat
  matching more than one round repeat and two re-run repeats claiming the same round repeat are
  refused with nothing written); `overlay.json` gains `sources` (replaced round path -> re-run path).
  `benchmarks/tests/test_bench.py` `RoundOverlayTests`: `write_host_repeat` + 3 new tests (a
  run_suite-layout re-run maps and the copy reads MET, an unknown repeat is refused, an ambiguous one
  is refused naming both candidates); `benchmarks/README.md` note. No `.rs` file touched.
- Baseline metric: `round_overlay.py benchmarks/results/2026-12-21/63319a5 <run_suite-layout copy of
  the 3 kind w5 repeats> <out>` -> `refused: no measured repeat under the re-run directory`, rc 2,
  nothing written; `benchmarks/tests` 150 tests (3 skipped), `test_bench.py` 63; the 3 new tests
  against the pre-change script -> `FAILED (failures=2, errors=1)`.
- Candidate metric: same probe -> `replaced: kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00..02`,
  `overlay: 3 repeat(s) ...`, `overlay.json` `sources` = each `w5_cron_fleet/airflow-k8s/repeat-NN`,
  copy `2 profile(s)`, `38 cell(s)`, `110 repeat(s)`, `coverage: complete`,
  `criterion 3: NOT MET — 3 repeat(s) failed the correctness gate` (the copied repeats are the base
  round's own bytes), base round untouched (`git status` clean under `benchmarks/results/`); round
  layout keeps working (RSI-015 tests unchanged); `benchmarks/tests` 153 tests (3 skipped, +3),
  `test_bench.py` 66; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`,
  `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 153 tests ... OK (skipped=3)`;
  `cargo fmt --all -- --check` exit 0 locally; PR CI is the authority on merge.
- Decision: accepted (one command overlays the node's re-run directory onto the round it replaces,
  with tests that fail before the change; no product code, no release).
- Lesson: a checker that reads only the layout its own tree uses rejects the output of the tool that
  produces the data — walk the producing script's `--results` path before declaring the flow one
  command; accept the producer's layout by key (workload, engine, repeat) and refuse ambiguity by
  name rather than guessing a profile.
- Next: RSI-017 — re-rank first; the remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: run them (`run_suite.sh --profile kind --engines airflow-k8s --workload w5_cron_fleet
  --repeats 3`), then `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5
  <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.
## RSI-017 re-rank (2026-12-31, before any code)
- Re-ranked before coding — the seeded backlog is drained (B02..B17 done, B01 blocked on the
  dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked
  boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
  Walking the B12 re-run command the handoff names after RSI-016 (`run_suite.sh --profile kind
  --engines airflow-k8s --workload w5_cron_fleet --repeats 3`) showed it drops the window length the
  round recorded: `driver.py` falls back to the spec's `observe_minutes` 30 for w5 when `--minutes`
  is not given, while all three 2026-12-21 kind w5 repeats record `window.json` `minutes: 2.0`; it
  carries no `--results` either, so `run_suite.sh` would default to `benchmarks/results/<date>/<commit>`
  on the node. New row **B18** is that gap and ships as RSI-017: `benchmarks/scripts/rerun_plan.py
  <round> <selector>` reads the re-run command for a set of round repeats from the round's own
  `window.json`/`summary.json` — profile, engine, workload, recorded pipelines, repeat count and the
  recorded `--minutes`/`--rate`/`--runs` — prints `--results <rerun-dir>` as a literal placeholder,
  and refuses by name a cell whose repeats are not numbered from 0, whose repeats disagree on a
  recorded parameter, or that has no `window.json`. Re-rank again at the start of RSI-018.
- Hypothesis (E-017): `python3 benchmarks/scripts/rerun_plan.py benchmarks/results/2026-12-21/63319a5
  kind/raw/measured/w5_cron_fleet/airflow-k8s` prints one command with `--profile kind --engines
  airflow-k8s --workload w5_cron_fleet`, the 20 recorded `--pipelines`, `--repeats 3 --minutes 2`,
  no `--rate`/`--runs` and `--results <rerun-dir>`; a serial fixture cell with 2 pipelines and
  `runs_triggered 4` prints `--runs 2`, a poisson cell with `rate_per_minute 30`/`minutes 1` prints
  `--rate 30 --minutes 1`; a cell holding only repeat-02 is refused naming it and the 3 repeats
  needed; repeats disagreeing on `minutes` are refused naming the field. Expected metric: re-run
  parameters per B12 command 5 hand-copied -> 1 derived from the round (0 wrong); `benchmarks/tests`
  153 -> 158 tests; frozen metrics unchanged.
## RSI-017 — 2026-12-31 — V01 the re-run command is read from the round it replaces (bench tooling + docs)
- Problem: the B12 finish after RSI-016 was still hand-copied. The handoff named
  `run_suite.sh --profile kind --engines airflow-k8s --workload w5_cron_fleet --repeats 3`, which
  drops two parameters the round it replaces recorded: no `--minutes`, so `driver.py` falls back to
  the workload spec's `observe_minutes` 30 for `w5_cron_fleet` while all three 2026-12-21 kind w5
  repeats recorded `window.json` `minutes: 2.0` (a 30-minute window neither compares cell for cell
  with the round nor fits the ~2 h the node can be spared), and no `--results`, so `run_suite.sh`
  would write into `benchmarks/results/<date>/<commit>` on the node. Seeded backlog drained, parity
  empty, B12 blocked on the `RFBench` node -> validation track (ladder step 3).
- Change: `benchmarks/scripts/rerun_plan.py` — `select()` (round repeat dir or cell prefix against
  `criterion3_gate.repeats`), `_cell()` (repeat numbers must be 0..N-1; `window.json` `minutes`,
  `rate_per_minute`, `pipelines`; serial `--runs` = `runs_triggered` // pipelines from
  `summary.json`; all repeats of a cell must agree on each parameter or the cell is refused with the
  disagreeing field and repeat named; a repeat with no `window.json` or an unreadable `--runs` is
  refused), `command()` (`bash benchmarks/scripts/run_suite.sh --no-build --profile … --engines …
  --workload … --pipelines … --repeats N [--rate|--minutes|--runs] --results <rerun-dir>`, the
  literal placeholder so a copy cannot write into the round), `plan()`, `main()` (`--json`, rc 2
  `refused:` on stderr). `benchmarks/tests/test_bench.py` `RerunPlanTests` (6 tests: the committed
  2026-12-21 kind w5 cell, serial + poisson fixture cells, a cell not numbered from 0, repeats
  disagreeing on `minutes`, a serial cell with no recorded run count, the CLI print/`--json`/unknown
  selector/refusal); `benchmarks/README.md` script table + re-run paragraph. No `.rs` file touched.
- Baseline metric: the handoff command has no `--minutes` (driver default `observe_minutes` 30 vs
  the record's 2.0) and no `--results`; `benchmarks/scripts/rerun_plan.py` absent (`import rerun_plan`
  -> ModuleNotFoundError, so the 6 new tests cannot run before the change); `benchmarks/tests`
  153 tests (3 skipped), `test_bench.py` 66.
- Candidate metric: `python3 benchmarks/scripts/rerun_plan.py benchmarks/results/2026-12-21/63319a5
  kind/raw/measured/w5_cron_fleet/airflow-k8s` -> one command `--profile kind --engines airflow-k8s
  --workload w5_cron_fleet --pipelines <20 recorded> --repeats 3 --minutes 2 --results <rerun-dir>`
  plus the `round_overlay.py <round> <rerun-dir> <out-dir> --check` follow-up, rc 0; a serial fixture
  cell (2 pipelines, `runs_triggered 4`) -> `--repeats 2 --runs 2`; a poisson cell (`rate_per_minute
  30`, `minutes 1`) -> `--repeats 1 --rate 30 --minutes 1`; repeat-02 alone -> refused `round repeats
  are [2] … run 3 repeat(s)`, rc 2; `benchmarks/tests` 159 tests (3 skipped, +6), `test_bench.py` 72;
  frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 159 tests ... OK (skipped=3)`;
  `cargo fmt --all -- --check` exit 0 locally; PR CI is the authority on merge.
- Decision: accepted (the B12 re-run command is derived from the round's recorded parameters with
  tests for the derivation and every refusal; no product code, no release).
- Lesson: a re-run command copied into a handoff drifts from the record it has to reproduce — read
  the parameters (window minutes, rate, runs, pipeline set) from the round's own `window.json` /
  `summary.json` and print the placeholder for the output path so the command cannot write into the
  round or the repo tree; refuse a cell the record cannot reproduce rather than filling defaults.
- Next: RSI-018 — re-rank first; the remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: derive the node command with `python3 benchmarks/scripts/rerun_plan.py
  benchmarks/results/2026-12-21/63319a5 kind/raw/measured/w5_cron_fleet/airflow-k8s`, run it on the
  node with a fresh `--results` dir, copy the directory back, then `round_overlay.py` + `--check`.
  B01 stays blocked behind criterion 3.
| E-018 | RSI-018 | V01 — `benchmarks/scripts/round_overlay.py` compares the `window.json` record of each re-run repeat with the round repeat it replaces (workload, kind, minutes, rate_per_minute, pipelines, repeat) and refuses, before anything is written, a re-run that does not reproduce the cell it replaces or records no `window.json` | the B12 flow's own faithful re-run (the three 2026-12-21 kind `w5_cron_fleet`/`airflow-k8s` repeats copied unchanged into a `run_suite.sh` layout directory) still overlays in one command (3 repeats replaced, `sources` recorded, copy reads NOT MET with the same 3 failures), while a re-run repeat recording `minutes` 30.0 and 5 pipelines — the handoff command's driver default the round does not record — is refused by name with nothing written; frozen metrics unchanged (no `.rs` file touched) | probe on the committed 2026-12-21 round: a re-run directory whose `repeat-00/window.json` records `minutes: 30.0` and 5 pipelines is accepted — `replaced: …/repeat-00, …/repeat-01, …/repeat-02`, `overlay.json` written, rc 1 only because the other two repeats still fail; `benchmarks/tests` 159 tests (3 skipped) | `check_record()` refuses a repeat whose recorded `window.json` differs from the round's or is missing, before `copytree`: the mutated probe reads `refused: re-run repeat does not reproduce the round repeat it replaces: w5_cron_fleet/airflow-k8s/repeat-00 -> kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00: minutes 2.0 -> 30.0; pipelines …`, rc 2, no output directory; the unchanged copies of the three 2026-12-21 kind w5 repeats overlay in one command (3 replaced, copy NOT MET with the same 3 failures); `benchmarks/tests` 165 tests (3 skipped, +6) | accepted | the 6 new `RoundOverlayTests` fail against the pre-change `round_overlay.py` (`Ran 14 tests ... FAILED (failures=6)`); `python3 -m unittest discover -s benchmarks/tests` -> `Ran 165 tests in 6.445s OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; frozen metrics unch... [truncated]
## RSI-019 re-rank (2026-12-31, before any code)
- Re-ranked before coding — the seeded backlog is drained (B02..B19 done, B01 blocked on the
  dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked
  boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
  Walking the B12 finish after RSI-018 (`rerun_plan.py` -> run on the node -> copy the directory
  back -> `round_overlay.py --check`): the overlay copies the round verbatim, so the copy's
  `README.md` still describes the round as first measured — the copy of 2026-12-21 reads `the three
  w5_cron_fleet airflow-k8s repeats failed to drain` and `kind 28/31 pass` even when the re-run
  repeats pass — and the copy records no criterion 3 verdict at overlay time beyond stdout
  (`overlay.json` holds `base`, `overlay`, `replaced`, `sources` and no verdict; the README itself
  says the round's `README.md` still has to record what the re-run replaced). New row **B20** is
  that gap and ships as RSI-019: `round_overlay.py` writes a generated re-run record into the
  copy's `README.md` and the verdict into `overlay.json`. Re-rank again at the start of RSI-020.
- Hypothesis (E-019): after the change the overlaid copy of the committed 2026-12-21 round carries
  a generated `## Re-run overlay` section in its `README.md` naming the base round, the re-run
  directory, the replaced repeats with their sources, `overlay.json` and the criterion 3 verdict at
  overlay time, with the original README text above it unchanged and the base round's README
  untouched; the copy's `overlay.json` records the same `criterion_3` verdict; a round with no
  `README.md` gets one holding the section; the 6 new `RoundOverlayTests` fail against the
  pre-change script. Expected metric: records of what the re-run replaced inside the copy 0 files
  -> 2 (`README.md` + `overlay.json`); `benchmarks/tests` 165 -> 171 tests; frozen metrics
  unchanged (no `.rs` file touched).
## RSI-019 — 2026-12-31 — V01 the overlaid copy records what the re-run replaced (bench tooling + docs)
- Problem: the B12 finish after RSI-018 (`rerun_plan.py` -> run on the node -> copy the directory
  back -> `round_overlay.py --check`) left the copy of the round describing the round as first
  measured: `round_overlay.py` copies the round verbatim, so the overlaid copy of 2026-12-21 still
  read `the three w5_cron_fleet airflow-k8s repeats failed to drain` and `kind 28/31 pass` even
  when the re-run repeats passed, and `overlay.json` held only `base`, `overlay`, `replaced`,
  `sources` with no criterion 3 verdict — a reader of the copy could not tell it was a re-run
  (`benchmarks/README.md` said the round's `README.md` still has to record what the re-run
  replaced). Seeded backlog drained, parity empty, B12 blocked on the `RFBench` node -> validation
  track (ladder step 3).
- Change: `benchmarks/scripts/round_overlay.py` — `README_MARK`, `readme_record()` (a generated
  `## Re-run overlay` section: base round, re-run directory, each replaced repeat with its source,
  `overlay.json` path, criterion 3 verdict at overlay time with its reasons, and a line that the
  round's own text above is as first measured), `write_readme_record()` (append to the copy's
  `README.md` preserving its line endings, or create `# Re-run overlay copy` when the round has
  none), `overlay()` scores the copy with `criterion3_gate.evaluate()` and records the verdict as
  `criterion_3` in the manifest written to `overlay.json` before the README record;
  `benchmarks/tests/test_bench.py` `RoundOverlayTests` +7 tests (README record content and the
  base round untouched, README created when absent, NOT MET with its reason, `criterion_3` in the
  manifest and `overlay.json`, host-layout source line, CRLF preserved, positive probe on the
  committed 2026-12-21 round); `benchmarks/README.md` overlay paragraph. No `.rs` file touched.
- Baseline metric: overlay of the committed 2026-12-21 round leaves the copy's `README.md`
  byte-identical to the base (`cmp` exit 0) and `overlay.json` keys `['base', 'overlay',
  'replaced', 'sources']` (no verdict); the 7 new tests fail against the pre-change script
  (`Ran 85 tests ... FAILED (failures=2, errors=5, skipped=3)`).
- Candidate metric: the copy's README gains a generated `## Re-run overlay` section (base round,
  re-run directory, 3 replaced repeats with sources, `overlay.json`, `Criterion 3 at overlay time:
  **NOT MET** — 3 repeat(s) failed the correctness gate`), the original 236 lines above it are
  byte-identical and the base round's README is untouched; `overlay.json` gains
  `criterion_3` = `{'met': False, 'reasons': ['3 repeat(s) failed the correctness gate']}`;
  `benchmarks/tests` 172 tests (3 skipped, +7), `RoundOverlayTests` 21; frozen metrics unchanged
  (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 172 tests in 8.135s OK
  (skipped=3)`; `python3 -m unittest discover -s benchmarks/tests -p test_bench.py -k
  RoundOverlayTests` -> `Ran 21 tests ... OK`; `cargo fmt --all -- --check` exit 0 locally; PR CI
  is the authority on merge.
- Decision: accepted (the overlaid copy records what the re-run replaced and the verdict it was
  scored under, with tests for the record, the created README, CRLF and the refusal path; no
  product code, no release).
- Lesson: a copy has to say what it replaced — score it at overlay time and write the verdict and
  the replaced repeats into the copy's own README (keeping the round's original text above it) and
  into `overlay.json`, so a reader never trusts the round's pre-re-run tables for the copy.
- Next: RSI-020 — re-rank first; the remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: `rerun_plan.py` -> run on the node with a fresh `--results` dir -> copy the dir back ->
  `round_overlay.py <round> <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.
| E-019 | RSI-019 | V01 — `benchmarks/scripts/round_overlay.py` records the overlay in the copy: a generated `## Re-run overlay` section appended to the copy's `README.md` (created when the round has none) naming the base round, the re-run directory, each replaced repeat with its source, `overlay.json` and the criterion 3 verdict at overlay time, and the same `criterion_3` verdict in `overlay.json` | the overlaid copy of the committed 2026-12-21 round carries the record (original 236 README lines byte-identical above it, base untouched, `criterion 3 at overlay time: NOT MET — 3 repeat(s) failed the correctness gate`), `overlay.json` records `criterion_3`, a round with no README gets one, CRLF line endings are preserved, and the 7 new `RoundOverlayTests` fail against the pre-change script; frozen metrics unchanged (no `.rs` file touched) | probe on the committed 2026-12-21 round: the copy's `README.md` is byte-identical to the base (`cmp` exit 0) and `overlay.json` keys `['base', 'overlay', 'replaced', 'sources']` with no verdict; the 7 new tests error/fail against the pre-change script (`Ran 85 tests ... FAILED (failures=2, errors=5, skipped=3)`); `benchmarks/tests` 165 tests (3 skipped) | `readme_record()` / `write_readme_record()` + `overlay()` recording the verdict: the copy's README gains the `## Re-run overlay` record (3 replaced repeats with sources, `**NOT MET** — 3 repeat(s) failed the correctness gate`), `overlay.json` gains `criterion_3` = `{'met': False, 'reasons': ['3 repeat(s) failed the correctness gate']}`, base README untouched; `benchmarks/tests` 172 tests (3 skipped, +7), `RoundOverlayTests` 21 | accepted | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 172 tests in 8.135s OK (skipped=3)`; `-k RoundOverlayTests` -> `Ran 21 tests ... OK`; `cargo fmt --all -- --check` exit 0 locally; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`); PR CI on the head commit recorded in `RSI_CHANGELOG.md` |

## RSI-020 re-rank (2026-12-31, before any code)
- Re-ranked before coding — the seeded backlog is drained (B02..B20 done, B01 blocked on the
  dedicated-host round), parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked
  boxes) and B12 is blocked on the `RFBench` node, so the ladder stays on the validation track.
  Walking the B12 command the round hands to the operator (`rerun_plan.py` -> run on the node): the
  three kind repeats need the Airflow Helm chart the round pins in `benchmarks/scripts/run_suite.sh`
  (`AIRFLOW_CHART_VERSION`, default `1.22.0`), and the node's own fetch of that chart from
  archive.apache.org resets or times out in under 5 minutes, before any measurement — so the chart
  has to be pre-fetched on the workstation, copied to the node and passed as `AIRFLOW_CHART_TGZ=`.
  That pre-flight is a hand procedure today: find the `urls:` entry of `airflow` 1.22.0 inside the
  157,063-byte `https://airflow.apache.org/index.yaml`, download the tarball, compute its sha256,
  compare it with the entry's `digest`, then copy it to the node. New row **B21** is that gap and
  ships as RSI-020: `benchmarks/scripts/fetch_airflow_chart.py` reads the pinned version from
  `run_suite.sh`, resolves its `urls`/`digest` in the Helm repo index, downloads and verifies the
  tarball and prints the `AIRFLOW_CHART_TGZ=` line. Re-rank again at the start of RSI-021.
- Hypothesis (E-020): after the change `python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir
  <dir>` takes the chart version from `run_suite.sh`'s `AIRFLOW_CHART_VERSION` (1.22.0), reads the
  `urls` entry and `digest` of that version out of the Helm repo index (fetched, or `--index-file`),
  downloads the tarball, verifies its sha256 equals the recorded digest and prints
  `AIRFLOW_CHART_TGZ=<path>`; a version the index does not hold, a tarball whose sha256 differs
  from the digest (leaving nothing on disk) and an unreadable index are refused by name; an
  already-verified tarball is reused without a download and an existing file that does not match
  the digest is refused with both digests named; `--check` exits 1 when the verified tarball is not
  in place and 0 when it is; the new `FetchAirflowChartTests` fail against the pre-change tree.
  Expected metric: manual steps for the kind round's chart pre-flight 4 -> 1 command;
  `benchmarks/tests` 172 -> 183 tests; frozen metrics unchanged (no `.rs` file touched).

## RSI-020 — 2026-12-31 — V01 the kind round's pinned Airflow chart is pre-fetched and digest-verified (bench tooling + docs)
- Problem: the B12 command the round hands to the operator (`rerun_plan.py` -> run on the node) needs
  the Airflow Helm chart `run_suite.sh` pins (`AIRFLOW_CHART_VERSION`, default `1.22.0`), and the
  benchmark host's own fetch of that chart from archive.apache.org resets or times out in under 5
  minutes before any measurement, so the chart has to be pre-fetched on the workstation and copied to
  the node. That pre-flight was a hand procedure — find the `urls` entry of `airflow` 1.22.0 in the
  157,063-byte `https://airflow.apache.org/index.yaml`, download it, compute its sha256, compare it
  with the entry's `digest`, copy it to the node — and no script did it. Seeded backlog drained,
  parity empty, B12 blocked on the `RFBench` node -> validation track (ladder step 3).
- Change: `benchmarks/scripts/fetch_airflow_chart.py` — `pinned_version()` (reads the
  `AIRFLOW_CHART_VERSION` default out of `run_suite.sh`), `read_index()` (`--index-file` or the index
  URL), `entries()` (stdlib read of the Helm repo index's `version`/`digest`/`urls` for chart
  `airflow`, skipping deeper annotation blocks and other charts), `pick()` (exact version, else
  refused naming the newest 8 the index holds), `download()` (writes a temp file, keeps it only when
  its sha256 equals the index digest, otherwise refused with nothing left behind), `chart_file()`,
  `resolve()`, `main()` (`--out-dir`, `--version`, `--index-file`, `--index-url`, `--run-suite`,
  `--check`, `--json`); `benchmarks/tests/test_bench.py` `FetchAirflowChartTests` +9 tests;
  `benchmarks/README.md` script line + kind pre-fetch paragraph. No `.rs` file touched.
- Baseline metric: no helper in the tree (`benchmarks/scripts/` has no chart fetcher), the pre-flight
  is 4 hand steps, `benchmarks/tests` 172 tests.
- Candidate metric: one command — on this host against the live index: `fetch_airflow_chart.py
  --out-dir <dir>` printed `chart: airflow 1.22.0 (downloaded)`, url
  `https://archive.apache.org/dist/airflow/helm-chart/1.22.0/airflow-1.22.0.tgz`, `sha256: verified
  (1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6)` and the `AIRFLOW_CHART_TGZ=<path>`
  line (tarball 291,304 bytes); a second run read `(present)`, rc 0, without downloading; `--check`
  rc 0 with the verified tarball; `--version 9.9.9` refused rc 2 (`newest versions held: …`);
  `benchmarks/tests` 181 tests (3 skipped, +9), `FetchAirflowChartTests` 9; frozen metrics unchanged
  (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 181 tests in 7.895s OK
  (skipped=3)`; `-k FetchAirflowChartTests` -> `Ran 9 tests in 0.071s OK`; `cargo fmt --all --
  --check` exit 0 locally (no `.rs` change); PR CI is the authority on merge.
- Decision: accepted (the pinned chart is resolved from the repo's own pin and the Helm index,
  digest-verified, and one command prints the host variable; tests cover the download, the digest
  mismatch, the reuse, the tampered existing file, `--check` and the refusals; no product code, no
  release).
- Lesson: an infrastructure step the next round cannot run without (the host cannot fetch the chart)
  belongs in the repo as a checked command — resolve the version from the pin `run_suite.sh` already
  carries, take the digest from the index, verify before the file is used, and leave nothing on disk
  when a claim fails. Evidence: RSI-020, `FetchAirflowChartTests`.
- Next: RSI-021 — re-rank first; the only remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: `fetch_airflow_chart.py --out-dir <dir>` (copy the chart to the node, `AIRFLOW_CHART_TGZ=`),
  `rerun_plan.py` -> run on the node with a fresh `--results` dir -> copy the dir back ->
  `round_overlay.py <round> <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.
| E-020 | RSI-020 | V01 — `benchmarks/scripts/fetch_airflow_chart.py` resolves the Airflow Helm chart version `run_suite.sh` pins in the Helm repo index, downloads the tarball, verifies its sha256 against the index `digest` and prints the `AIRFLOW_CHART_TGZ=<path>` line (`--check` writes nothing and exits 1 until the verified tarball is in `<out-dir>`) | live probe from this host: index 157,063 bytes (HTTP 200), tarball 291,304 bytes, sha256 `1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6` equals the index digest, second run `(present)` rc 0, `--check` rc 0, `--version 9.9.9` refused rc 2; the new `FetchAirflowChartTests` error against the pre-change tree (`ModuleNotFoundError: No module named 'fetch_airflow_chart'`), `benchmarks/tests` 172 tests before | before: no helper in `benchmarks/scripts/`, pre-flight 4 hand steps; after: one command prints `AIRFLOW_CHART_TGZ=<path>` (`--check` rc 0 present / rc 1 absent), a digest mismatch is refused rc 2 with nothing on disk, an existing tampered tarball is refused naming both digests, an unreadable index or a version the index lacks is refused by name; `benchmarks/tests` 181 tests (3 skipped, +9), `FetchAirflowChartTests` 9 | accepted | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 181 tests in 7.895s OK (skipped=3)`; `-k FetchAirflowChartTests` -> `Ran 9 tests in 0.071s OK`; no `.rs` change (`cargo fmt --all -- --check` exit 0); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`); PR CI on the head commit recorded in `RSI_CHANGELOG.md` |
| E-021 | RSI-021 | V01 — `benchmarks/scripts/rerun_plan.py` prints the kind Airflow-chart re-run command with the pre-fetched chart: `--chart-tgz <host path>` prefixes the command with `AIRFLOW_CHART_TGZ=<path>` for an `airflow-k8s`/`airflow-multi` kind cell, names the chart version `run_suite.sh` pins (`1.22.0`), refuses a tarball whose name is not the pinned chart, and without `--chart-tgz` prints the pre-fetch step that supplies it (`--json` carries `chart_version`/`chart_tgz`) | before: the 2026-12-21 kind w5 plan prints `bash benchmarks/scripts/run_suite.sh --no-build ...` with no chart mention (`grep -c AIRFLOW_CHART` on the plan output 0, no `chart` key in the `--json` plan), so the node fetches the chart from archive.apache.org at run time — the under-5-minute stall RSI-020 pre-fetches around; `benchmarks/tests` 181 tests | before: 0 of the printed commands carry `AIRFLOW_CHART_TGZ=`; after: the kind w5 `airflow-k8s` plan with `--chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz` prints `AIRFLOW_CHART_TGZ=/mnt/d/rfbench/charts/airflow-1.22.0.tgz bash benchmarks/scripts/run_suite.sh --no-build --profile kind ...` and the plan JSON carries `chart_version` `1.22.0` and `chart_tgz`; an `airflow-1.20.0.tgz` tarball is refused by name; a kind `rustflow-k8s` cell and a single-host cell never carry the prefix; without `--chart-tgz` the output names `fetch_airflow_chart.py` and `--chart-tgz`; `benchmarks/tests` 186 tests (3 skipped, +5) | accepted | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 186 tests in 8.227s OK (skipped=3)`; `-k RerunPlanTests` -> `Ran 11 tests in 0.329s OK`; live probe on the 2026-12-21 round: no `--chart-tgz` -> hint line `# chart: this cell installs Airflow chart 1.22.0 (airflow-1.22.0.tgz) ... --chart-tgz`, `--chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz` -> `AIRFLOW_CHART_TGZ=/mnt/d/rfbench/charts/airflow-1.22.0.tgz bash benchmarks/scripts/run_suite.sh --no-build --profile kind ...`, JSON `chart_version 1.22.0` / `char... [truncated]
| E-022 | RSI-022 | V01 validation — read-only readiness recon of the `RFBench` node for the B12 kind re-run (no code change) | the node can run the RSI-021 handoff command as printed: a harness copy there has the RSI-011 drain fix and the RSI-013..021 tooling | not measured before; the node checkout was assumed to be at main | three harness copies on the node, all pre-RSI-011 (`close_cron_window` 0, `post_window` 0) and none carrying `rerun_plan.py`/`fetch_airflow_chart.py`; the git checkout `bed8b18` has `origin` = the stale bundle `/mnt/d/rfbench/rf-main.bundle` (main `816ad82`); the node does reach GitHub anonymously (ls-remote main `2d623a6`, rc 0) and the staged chart `airflow-1.22.0.tgz` sha256 equals the pinned digest | accepted (observation only — no repo change, the defect is recorded as B23) | ssh `pasu_pc@100.116.216.80` -> `wsl -d RFBench -e bash -s`: `git -C /opt/rfbench/rustflow log -1` -> `bed8b18` on branch `fix/rfbench-kind-chart-fetch`, worktree clean; `git remote -v` -> `/mnt/d/rfbench/rf-main.bundle`; grep counts 0 for `close_cron_window` (driver.py) and `post_window` (summarize.py) in rustflow, rf-main and rustflow-old-63319a5e; `ls benchmarks/scripts` has no rerun_plan.py/fetch_airflow_chart.py; `git ls-remote https://github.com/wcr2000/rust-flow.git refs/heads/main` -> `2d623a686003ca56f323da1d370b50ef4d07eba1` rc 0; `curl -s -o /dev/null -w '%{http_code}' https://api.github.com/repos/wcr2000/rust-flow` -> 200; `certutil -hashfile D:\rfbench\charts\airflow-1.22.0.tgz SHA256` -> `1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6`; no repo file changed (`git status -sb` clean, `python3 scripts/rsi_metrics.py` unchanged) |
| E-023 | RSI-023 | V01 — `benchmarks/scripts/node_preflight.py` answers read-only whether a benchmark-host checkout can run a printed kind re-run: the harness carries the RSI-011 drain fix (`driver.py` `close_cron_window`, `summarize.py` `post_window`) and the RSI-013..021 tooling, the pinned Airflow chart tarball is staged, the shell scripts are executable, the images `rustflow-bench/rustflow:dev` and `rustflow-bench/airflow:3.1.7` exist and `docker`/`kind`/`helm`/`kubectl` are on `PATH`; exit 0 READY / 1 NOT READY with the fix for each gap (`--json`) | one read-only command reproduces the RSI-022 finding on the `RFBench` node's current checkout (NOT READY naming the stale `driver.py`/`summarize.py` and the missing tooling), reads READY on a checkout that has the fix and the chart, and each single missing piece (stale drain fix, missing tool, non-executable `env_manifest.sh`, missing image, wrong-version chart) refused by name; frozen metrics unchanged (no `.rs` file touched) | no command answers "can this node run the B12 re-run as printed": the RSI-022 recon needed six hand checks over ssh, and the RSI-021 handoff command died on the node's stale checkout; `benchmarks/tests` 186 tests (3 skipped) | one script with 17 checks (`--json`, exit 0/1) + 10 `NodePreflightTests`; `benchmarks/tests` 196 tests (3 skipped, +10) | accepted | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 196 tests in 8.975s OK (skipped=3)`; `-k NodePreflightTests` -> `Ran 10 tests in 0.251s OK`; local probe on this checkout: 11 harness/chart/tool checks pass where applicable and the 6 failures are `docker`/`kind`/`helm` and the two images (no Docker/WSL here); real read-only probe on the `RFBench` node over ssh (script piped to `/tmp/rf-preflight`, removed in the same command): `NOT READY: 6 of 17 checks failed — /opt/rfbench/rustflow cannot run the airflow-k8s kind re-run as printed`, naming `driver.py` (no `close_cron_window`), `summarize.py` (no `post_window`) and the missing ... [truncated]
| E-024 | RSI-024 | V01 — `benchmarks/scripts/round_summary.py` renders the BENCHMARK_PROTOCOL "Publication template" summary of a results round from its recorded `summary.json`/`manifest-*.json` only when criterion 3 of `benchmarks/PLAN.md` is MET: per-cell across-repeat median [IQR] of the per-repeat p50/p95/p99 with pooled n, versions/hardware, correctness, caveats and raw links; refuses a round the gate scores NOT MET | the committed 2026-12-21 round is refused with the gate reasons (rc 2, nothing written), a MET round prints one line per metric per cell from the records (a metric nothing measured prints `unmeasured`, never 0), and the across-repeat statistics are exact on a 3-repeat fixture (p50 median 110.00 [10.00], pooled n 30) | before: the publication summary is hand-read from 110 `summary.json` files and the round README, and nothing refuses to emit a publishable summary for a round that fails criterion 3 (`grep -rln publish benchmarks/scripts` 0); `benchmarks/tests` 196 tests (3 skipped) | after: one command with 9 `RoundSummaryTests`, `benchmarks/tests` 205 tests (3 skipped); real probe on the committed 2026-12-21 round: `refused: … — criterion 3 is NOT MET: 3 repeat(s) failed the correctness gate` rc 2 (`--check` rc 1) with `--out` nothing written; on a temp copy of that round with its three failing repeats flipped to pass (fixture only, not committed): rc 0, 38 cells, 110 repeats, 453 lines, versions from both manifests, `coverage complete` | accepted | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 205 tests in 9.152s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 9 tests OK`; `spec_test_trace.py --check` rc 0; no `.rs` change (`cargo fmt --all -- --check` unchanged); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`); PR #67 CI 6/6 `success` on `b7fbdb5` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host s... [truncated]
| E-025 | RSI-025 | V01 — an overlaid round keeps the re-run's own manifest and says so: `round_overlay.py` records each `manifest-<profile>.json` the re-run directory holds in `overlay.json` (`rerun_manifests`) and in the copy's generated README record, and `round_summary.py` reads `<round>/overlay.json` and prints, per profile, how many repeats were re-run, from where and under which manifest instead of the round's manifest as their environment | baseline: a MET copy of the 2026-12-21 round whose three kind w5 repeats come from a re-run that carries its own `manifest-kind.json` (dedicated host, 8 CPUs) is summarised with only the round's manifest (`AMD Ryzen 7 5800X 8-Core Processor (16 CPUs)`, collected 2026-12-21T10:02:52Z), `overlay.json` has keys `['base', 'criterion_3', 'overlay', 'replaced', 'sources']` and the summary text names no overlay and no re-run; candidate: the summary states the overlay (replaced repeat count, re-run directory) and, per profile, prints the re-run manifest's collected time, host and tools beside the round's | accepted | probe on the committed 2026-12-21 round with its three kind w5 repeats taken from a run_suite-layout re-run fixture that carries its own `manifest-kind.json` (`host.cpu_model` `RFBench dedicated node`, 8 CPUs, collected 2027-01-01T03:00:00Z): before — `overlay.json` keys `['base', 'criterion_3', 'overlay', 'replaced', 'sources']`, the summary's kind section printed only the round's manifest (`AMD Ryzen 7 5800X 8-Core Processor (16 CPUs)`, collected 2026-12-21T10:02:52Z) and named no overlay or re-run; after — `overlay.json` adds `rerun_manifests`, the copy README records Re-run manifest (kind): manifest-kind.json (collected 2027-01-01T03:00:00Z), the summary reads Overlay: 3 repeat(s) re-run from ... (kind 3) — overlay.json and - re-run host: Ubuntu 24.04 LTS, kernel 6.6.87.2-microsoft-standard-WSL2, RFBench dedicated node (8 CPUs), the round's own host line stays for the other repeats, a re-run with no manifest read... [truncated]
| E-026 | RSI-026 | V01 - the publication summary carries the round's recorded memory and CPU | reading each repeat's `summary.json` `resources` and printing the across-repeat median [min-max] of the whole-deployment peak MiB (`total_peak_mib`), the core deployment's memory (`total_mem_mib.p50` less the per-task `task-pods` component), the sampled total memory p50 and the window CPU seconds (`total_cpu_seconds`) per cell reproduces the round README's own definitions (peak = median of per-repeat whole-deployment peak MiB [min-max], CPU-s = median of per-repeat window CPU-seconds) exactly, and a cell whose repeats recorded no sample reads `unmeasured`, never 0 | MET copy of the 2026-12-21 round: summary 451 lines, no memory or CPU number (`grep -c 'resources\|total_peak_mib\|cpu_seconds' benchmarks/scripts/round_summary.py` 0); README table reads 15.0 [8.2-15.7] MiB and 0.78 CPU-s for single-host w1 `rustflow`, 4,584 MiB peak for kind w4 `airflow-k8s` | summary 491 lines; single-host w1 `rustflow` `- resources (repeats 5): peak MiB 15.00 [8.20-15.68], core mem MiB p50 13.97 [6.81-14.80], total mem MiB p50 13.97 [6.81-14.80], CPU-s 0.78 [0.73-0.82]`; kind w4 `airflow-k8s` `peak MiB 4584.00 [3394.00-4622.00], core 1158.00 [1039.00-1391.00], total 3017.00 [2067.00-3047.00], CPU-s 1912.85 [710.17-2595.91]`; 3 kind `rustflow-k8s` cells `- resources: unmeasured` + caveat; raw line names `driver.log`, `summary.log` | accepted | 4 `RoundSummaryTests` (all `ERROR` with the script stashed: `FAILED (errors=4)`), `-k RoundSummaryTests` `Ran 17 tests OK`, `benchmarks/tests` `Ran 215 tests in 9.793s OK (skipped=3)`; probe on the scratch MET copy rc 0 (committed round untouched); PR #69 CI 6/6 `success` on `e77b912`; `docs/rsi/RSI_CHANGELOG.md` RSI-026 |
| E-027 | RSI-027 | V01 — the publication summary carries the protocol's fifth bullet: a reproduction command per cell derived from the round and a reviewer line | reading `docs/sop/BENCHMARK_PROTOCOL.md` "Publication template" bullet 5 ("Reproduction commands and reviewer.") against `round_summary.py` renders nothing for it (`grep -ci 'reproduc\|reviewer' benchmarks/scripts/round_summary.py` 0), although `rerun_plan.py` already derives the recorded `run_suite.sh` command of any cell from the round's `window.json`; printing per cell the command `rerun_plan.plan()` derives (or `not derived — <reason>` when the record cannot reproduce the cell) plus a reviewer line (`--reviewer NAME`, `not recorded` otherwise) covers the bullet from recorded files only | MET copy of the 2026-12-21 round: summary 491 lines, no `## Reproduction and reviewer` section, no `run_suite.sh` command, no reviewer line; `rerun_plan.py <round> single-host/raw/measured/w1_sequential/rustflow` prints `bash benchmarks/scripts/run_suite.sh --no-build --profile single-host --engines rustflow --workload w1_sequential --pipelines w1_seq_d100ms,w1_seq_d1s --repeats 5 --runs 2 --results <rerun-dir>` | summary gains `## Reproduction and reviewer`: one line per cell with the derived command (38 cells on the 2026-12-21 copy, all derived), the RSI-021 chart note on the 14 kind chart cells, `- reviewer: not recorded — name the maintainer who reviewed the round before publication` without `--reviewer` and `- reviewer: <name>` with it; `build()["reproduction"]` / `["reviewer"]` in `--json` | accepted | 2 new `RoundSummaryTests` (`test_reproduction_section_derives_each_cells_recorded_command`, `test_reviewer_is_not_recorded_until_named`), both `FAILED (errors=2)` with `round_summary.py` stashed; `-k RoundSummaryTests` `Ran 19 tests OK`; `benchmarks/tests` `Ran 217 tests in 12.285s OK (skipped=3)`; probe on the scratch MET copy of the 2026-12-21 round (never committed, committed round untouched): 491 -> 533 lines, 38 derived / 0 not derived, 14 chart notes; `python3 scripts/spec_test_trace.py --check` rc 0; PR #70 CI 6/6 `success` on `72d7323` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`) |
| E-028 | RSI-028 | V01 — the publication summary prints the across-repeat min-max of each percentile beside its median [IQR] | `BENCHMARK_PROTOCOL.md` "Run sequence" step 5 asks to "Calculate median, IQR and min/max across repeats" and report uncertainty and n; `round_summary.py` `_quartiles()` already records `min`/`max` per percentile in the `--json` record, but `render()` prints only `median [IQR]` per metric line (the resources line is the only min-max in the rendered summary) | MET copy of the 2026-12-21 round: 533 lines, 0 `across-repeat min-max` lines (the resources line is the only min-max), `benchmarks/tests` 217 (3 skipped) | every measured metric line gains `; across-repeat min-max: p50 <min>-<max>, p95 ..., p99 ...` from the recorded per-percentile `min`/`max`, the measured-values header names it, an unmeasured metric stays `unmeasured`; expected 217 min-max lines on the copy, every other line unchanged, `benchmarks/tests` 219 (3 skipped) | accepted | 2 new `RoundSummaryTests` (`test_each_metric_line_prints_the_across_repeat_min_max`, `test_committed_round_metric_min_max_matches_the_recorded_repeats`), both fail with `round_summary.py` at HEAD (`FAILED (failures=1, errors=1)`); `-k RoundSummaryTests` `Ran 21 tests OK`; `benchmarks/tests` `Ran 219 tests in 12.440s OK (skipped=3)`; probe on the scratch MET copy of the 2026-12-21 round (never committed, committed round untouched): 533 -> 533 lines, 0 -> 217 metric lines with `across-repeat min-max`, every other line unchanged; `python3 scripts/spec_test_trace.py --check` rc 0; PR #71 CI 6/6 `success` on `16f9448` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`) |
| E-029 | RSI-029 | V01 — the publication summary reports the round's recorded cold/warm start evidence (B02): per profile/engine the cold ok/rows and elapsed p50 [min-max] ms (n), the warm ok/rows, state retained, elapsed, stop and start-to-ready p50 [min-max] ms (n) and the B02 correctness verdict, read from `<profile>/raw/B02/<engine>/summary.json`; `not recorded` for a pair the round has no B02 file for | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 4 names "cold vs warm" beside core/total memory; the 2026-12-21 round records B02 for all six profile/engine pairs (`single-host/raw/B02/rustflow/summary.json` `cold_elapsed_ms.p50` 708.54, `warm_elapsed_ms.p50` 938.89, `warm_stop_ms.p50` 639.86, `warm_start_to_ready_ms.p50` 296.58 = the README B02 table), while `round_summary.py` reads none of it | MET copy of the 2026-12-21 round: 533 lines, `grep -ci 'cold\|warm'` 0; the README's B02 table has 6 pairs | a `## Cold and warm start (B02)` section with one line per profile/engine pair equal to the README B02 table (6 lines on the copy, 0 -> 6), `not recorded in this round` when the round has no B02 file, `benchmarks/tests` 219 -> 222 (3 new `RoundSummaryTests`) | accepted | 3 new `RoundSummaryTests` (`test_cold_and_warm_start_is_reported_from_the_b02_records`, `test_a_round_without_b02_records_says_cold_and_warm_is_not_recorded`, `test_committed_round_cold_warm_matches_the_recorded_readme_table`) fail with `round_summary.py` at HEAD (`FAILED (errors=3)`); `-k RoundSummaryTests` `Ran 24 tests OK`; `benchmarks/tests` `Ran 222 tests in 12.829s OK (skipped=3)`; probe on the scratch MET copy of the 2026-12-21 round (never committed, committed round untouched): 533 -> 542 lines, 0 -> 6 cold/warm pair lines equal to the round README B02 table, the other 533 lines unchanged (`diff` additions only); `python3 scripts/spec_test_trace.py --check` rc 0; PR #72 CI c3d278b |
| E-030 | RSI-030 | V01 — the publication summary reports the round's recorded unsupported cases (N/A): `round_summary.py` scans `<profile>/raw/measured*/<workload>/<engine>/repeat-NN/na.txt` (the note `run_suite.sh` writes when it refuses a cell as not supported) and prints them under Correctness | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 3 asks for "unsupported cases"; the 2026-12-21 round records two N/A cells (`kind/raw/measured/w2_fanout_mapped/rustflow-k8s/repeat-00/na.txt` `N/A: w2_fanout_mapped is not_supported_until RF-117 (#29), RF-111 (#23), RF-112 (#24)`; `kind/raw/measured/w6_notify_branches/rustflow-k8s/repeat-00/na.txt` `N/A: w6_notify_branches is not_supported_until RF-112 (#24)`), yet the MET copy summary has no line naming them | MET copy of the 2026-12-21 round: 542 lines, `grep -ci 'unsupported\|N/A'` 0; two non-empty `na.txt` files under `kind/raw/measured/` | the Correctness section names them (`- unsupported cases (N/A): 2 recorded` plus one line per file equal to its recorded note), a round with none reads `- unsupported cases (N/A): none recorded`, an empty `na.txt` is not a record; `benchmarks/tests` 222 -> 225 (3 new `RoundSummaryTests`) | accepted | 3 new `RoundSummaryTests` (`test_unsupported_case_notes_are_reported_from_the_recorded_files`, `test_a_round_without_unsupported_cases_says_none_recorded`, `test_committed_round_unsupported_cases_match_the_recorded_na_notes`) fail with `round_summary.py` at HEAD (`FAILED (errors=3)`); `-k RoundSummaryTests` `Ran 27 tests OK`; `benchmarks/tests` `Ran 225 tests in 13.096s OK (skipped=3)`; probe on the scratch MET copy of the 2026-12-21 round (never committed, committed round untouched): 542 -> 545 lines, 0 -> 2 unsupported-case lines equal to the recorded na.txt notes, every other line unchanged (`diff` additions only); `python3 scripts/spec_test_trace.py --check` rc 0; PR #73 CI 6/6 `success` on `0832246` |
| E-031 | RSI-031 | V01 — the publication summary reports the round's recorded idle baseline (B01): `round_summary.py` `b01_cell()`/`b01_records()` read each engine's `<profile>/raw/B01/<engine>/summary.json` and render `## Idle baseline (B01)` — per profile/engine idle seconds at interval (samples), core RSS and total memory p50 [min-max] MiB (n), startup and start-to-ready ms, health ok/checked, last components and the B01 correctness verdict; `not recorded` for a pair without the file | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 4 asks for "Core vs total memory, task runtime effects, cold vs warm"; RSI-026 rendered the resources line and RSI-029 the B02 cold/warm half, while the round records a B01 idle sweep for all six profile/engine pairs (`core_rss_mib`/`total_mem_mib`, `startup_ms`, `startup_ready_ms`, `health_checks`, `last_components`, `correctness`) and the MET copy summary has no line naming idle or B01 | MET copy of the 2026-12-21 round: 545 lines, `grep -ci 'idle\|B01'` 0, while the 6 recorded B01 summaries hold single-host 600 s at 1 s / kind 40 samples at 15 s per engine (single host rustflow core RSS p50 6.19 [6.19-6.19], total 9.30 [9.04-9.77] MiB, health 10/10) | the Idle baseline (B01) section prints one line per profile/engine pair equal to its recorded summary (6 pair lines on the 2026-12-21 copy), a pair without B01 reads `not recorded`, a round with none prints one not-recorded line and no zeros; `benchmarks/tests` 225 -> 228 (3 new `RoundSummaryTests`) | accepted | 3 new `RoundSummaryTests` (`test_idle_baseline_is_reported_from_the_b01_records`, `test_a_round_without_b01_records_says_idle_baseline_is_not_recorded`, `test_committed_round_idle_baseline_matches_the_recorded_readme_table`) fail with `round_summary.py` at HEAD (`FAILED (errors=2)` on the two filtered; the third needs `b01_cell`); `-k RoundSummaryTests` `Ran 30 tests in 4.998s OK`; `benchmarks/tests` `Ran 228 tests in 14.398s OK (skipped=3)`; probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): 545 -> 554 lines, `diff` adds the nine lines only, the 6 pair lines equal the round README B01 table (single host rustflow core RSS 6.19 [6.19-6.19], total 9.30 [9.04-9.77] MiB, health 10/10; kind airflow-k8s 1003.00 [925.00-1069.00], total 1054.00 [975.00-1120.00], health 9/9); `cargo fmt --all -- --check` rc 0; `python3 scripts/spec_test_trace.py --check` rc 0; PR #74 CI 6/6 `success` on `c8b591a` |
| E-032 | RSI-032 | V01 — the publication summary reports each cell's recorded measurement scope (the workload it actually ran): `round_summary.py` `cell_workload()` reads the cell's recorded `window.json`/`summary.json` (the files `rerun_plan.py` derives a re-run from) and the cell block prints `- workload: <arrival kind>; pipelines ...; window N min; rate R/min; runs N per pipeline` | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 1 asks for the workload (and "No marketing claim beyond measured scope"); the 2026-12-21 round records every cell's `window.json` (`kind` serial/poisson/cron, `pipelines`, `minutes`, `rate_per_minute`) and kind `w1_sequential` measured one pipeline (`w1_seq_d100ms`) while single-host `w1_sequential` measured two (`w1_seq_d100ms`, `w1_seq_d1s`), yet the MET copy summary prints both cells as `w1_sequential` with no scope line | MET copy of the 2026-12-21 round: 554 lines, 0 workload-scope lines (`grep -c '^- workload:'` 0; the 38 lines naming a pipeline set are all in `## Reproduction and reviewer` commands) | every measured cell block names its recorded scope above its `- raw:` line (38 cells on the 2026-12-21 copy; kind w1 `serial; pipelines w1_seq_d100ms; 1 run per pipeline` vs single-host w1 `serial; pipelines w1_seq_d100ms, w1_seq_d1s; 2 runs per pipeline`), a pipeline set of more than 4 reads `pipelines 20 (<first> … <last>)`, a cell the record cannot reproduce reads `- workload: not recorded — <reason>`, and `--json` carries `workload_scope`; `benchmarks/tests` 228 -> 231 (3 new `RoundSummaryTests`) | accepted | 3 new `RoundSummaryTests` (`test_each_cell_names_its_recorded_workload_scope`, `test_a_cell_without_a_recorded_window_says_workload_not_recorded`, `test_committed_round_workload_scope_matches_the_recorded_window`) and one existing expectation updated for the new line (`test_a_repeat_without_metrics_ms_renders_none_recorded`: the heading is now followed by its `- workload: not recorded — ...` line before `- raw:`); `-k RoundSummaryTests` `Ran 33 tests OK`; `benchmarks/tests` `Ran 231 tests in 16.335s OK (skipped=3)`; MET copy of the 2026-12-21 round 554 -> 592 lines (38 `- workload:` lines, `diff` 0 lines removed) — kind w1 `serial; pipelines w1_seq_d100ms; 1 run per pipeline`, single-host w1 `serial; pipelines w1_seq_d100ms, w1_seq_d1s; 2 runs per pipeline`, kind w4 `poisson; pipelines 20 (w4_p01_d3s … w4_p20_d3s); window 1 min; rate 30/min`, kind w5 `cron; pipelines 20 (w5_m01 … w5_f10); window 2 min`; `--json` 38/38 cells `workload_scope.recorded` true (26 run-counted, 12 timed) |
| E-033 | RSI-033 | V01 — the publication summary reports each cell's recorded task runtime effects: `round_summary.py` `cell_effects()` sums each repeat's `summary.json` `attempts`, `effects`, `correctness.failed_attempts` (with the `failures_expected_by_design` flag), `runs_triggered`, `runs_seen` and `run_states` over the cell's repeats, and `_effects_lines()` prints one line per cell under `## Correctness` | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 4 asks for "task runtime effects" and bullet 3 for "Correctness and failure results"; the 2026-12-21 round README's correctness tables record per workload Attempts 400 / Effects 400 / failed attempts 0 (single-host w1_sequential, 5 repeats per engine) and kind w5_cron_fleet/airflow-k8s attempts 210 / effects 210 / run states running 113 + success 7, while the MET copy summary (592 lines) reports per cell only ms metrics, resources and workload scope and its Correctness section only aggregates (repeats passing, failed repeats, lost or duplicated runs, w3 verdicts) | 2026-12-21 MET copy: 592 lines, 0 per-cell attempt or effect counts (`grep -c '^- effects'` 0; the only `attempts` is the `attempts.csv` name in the raw-data line) | every cell gets one effects line under Correctness equal to the counters its repeats recorded (attempts, effects, failed attempts with the expected-by-design note, runs triggered/seen, run states); a cell whose repeats recorded none of those fields reads `not recorded — ...` (never zeros), a cell recorded by only some repeats says so, and `--json` cells gain `effects`; 38 cell lines on the 2026-12-21 copy | accepted | 3 new `RoundSummaryTests` (`test_each_cell_reports_its_recorded_task_runtime_effects`, `test_a_cell_without_recorded_effect_counters_says_not_recorded`, `test_committed_round_task_runtime_effects_match_the_recorded_readme_table`); with `round_summary.py` at HEAD the 3 fail (`FAILED (errors=3)`), after the change `-k RoundSummaryTests` `Ran 36 tests ... OK` and `benchmarks/tests` `Ran 234 tests in 17.190s OK (skipped=3)`; MET copy of the 2026-12-21 round 592 -> 631 lines (1 effects header + 38 cell lines, `diff` 0 lines removed) — single-host `w1_sequential`/`rustflow`: attempts 400, effects 400, failed attempts 0; runs triggered 20, seen 20; run states succeeded 20; kind `w3_retry_timeout`/`rustflow-k8s`: attempts 4, effects 2, failed attempts 1 (expected by design); kind `w5_cron_fleet`/`airflow-k8s`: attempts 210, effects 210, runs triggered 0, seen 120, run states running 113, success 7; `--json` 38/38 cells carry `effects` |
| E-034 | RSI-034 | V01 — the publication summary reports each cell's recorded cron window drain outcome: `round_summary.py` `cell_drain()` reads each repeat's `window.json` `drain` (`drained`, `waited_ms`, `still_pending`) and `_drain_lines()` prints one line per cell that recorded one under `## Correctness` | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 3 asks for "Correctness and failure results"; criterion 3 hinges on the cron windows draining (the three 2026-12-21 kind w5 repeats failed because they did not, ADR-041), the round README's w5 details quote the recorded drain (`drained = true`, `still_pending = 0`, waited 342-395 ms Airflow / 1,002 ms RustFlow), and `window.json` records `drain` for 18 repeats (6 w5 cells x 3) while the MET copy summary (631 lines) says nothing about whether any window drained (`grep -c drain benchmarks/scripts/round_summary.py` 0) | MET copy of the 2026-12-21 round: 631 lines, `grep -c drain benchmarks/scripts/round_summary.py` 0; `window.json` records a drain for 18 repeats of the 6 w5 cells (kind airflow-k8s drained false, still_pending 38/35/40, waited 3,600,761/3,602,086/3,600,394 ms; single-host rustflow 3/3 drained, waited 1002 ms each; kind airflow-multi waited 541/466/489 ms) | every cell whose repeats recorded a drain gets one line under Correctness equal to its records (`N/N repeats drained; waited ms p50 X [min-max]; still pending N`), a cell with none is not printed, a round with no drain record at all prints one `not recorded` line, a partial cell says `(recorded in N of M repeats)`, `--json` cells gain `drain`; 5 cell lines + 1 header on the 2026-12-21 MET copy, every other line unchanged, `benchmarks/tests` 234 -> 237 | accepted (PR #77, CI 6/6 `success` on `3c559f6`) | `python3 -m unittest discover -s benchmarks/tests` -> `Ran 237 tests in 17.647s OK (skipped=3)`; 3 new `RoundSummaryTests` fail with `round_summary.py` at HEAD (`FAILED (errors=3)`); real probe on a consistent MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 631 -> 638 lines, `diff` adds 7 lines (1 header + 6 w5 cell lines) and removes none; base round records `kind/w5_cron_fleet/airflow-k8s: 0/3 repeats drained; waited ms p50 3600761.00 [3600394.00-3602086.00]; still pending 113`, `single-host/w5_cron_fleet/rustflow: 3/3 repeats drained; waited ms p50 1002.00 [1002.00-1002.00]; still pending 0`, `single-host/w5_cron_fleet/airflow-local: 3/3 repeats drained; waited ms p50 371.00 [342.00-372.00]; still pending 0`; `--json` 38/38 cells carry `drain` |
| E-035 | RSI-035 | V01 — the publication summary reports each manifest's recorded host limits: `round_summary.py` `host_limits()` reads `host.cpu_governor`, `host.cgroup`, `host.fs_of_tmp` as `env_manifest.sh` records them and `_host_limits_line()` prints one `- host limits:` line per manifest | 2026-12-21 MET copy: 638 lines, 0 lines naming the recorded power setting, cgroup or tmp filesystem (`grep -c 'cpu_governor\|cgroup\|fs_of_tmp' benchmarks/scripts/round_summary.py` 0) | MET copy of the 2026-12-21 round: 638 lines, `grep -c 'cpu_governor\|cgroup\|fs_of_tmp' benchmarks/scripts/round_summary.py` 0, while both manifests record `cpu_governor` `cat: /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor: No such file or directory`, `cgroup` `cgroup2fs`, `fs_of_tmp` (`/dev/sdf ext4 1055762868 17636620 984422776 2% /` single-host) | per-manifest `- host limits: power governor ...; cgroup cgroup2fs; tmp fs /dev/sdf ext4 ... /` (also for a re-run manifest via the `- re-run ` prefix), a field the manifest did not record is omitted and a manifest with none gets no line; 2 lines added on the 2026-12-21 MET copy (638 -> 640), 3 new `RoundSummaryTests`, `benchmarks/tests` 237 -> 240 | accepted (PR #78, CI 6/6 `success` on `0190839`) | 3 new tests fail with `round_summary.py` at HEAD (`FAILED (failures=1, errors=2)`); `python3 -m unittest discover -s benchmarks/tests` -> `Ran 240 tests in 18.226s OK (skipped=3)`; real probe on the scratch MET copy of the 2026-12-21 round: rc 0, 638 -> 640 lines, `diff` adds 2 lines and removes none |
| E-036 | RSI-036 | V01 — the publication summary reports the window-scoped runs each repeat recorded beside its counters: `round_summary.py` `cell_effects()` sums `pre_window_runs`, `post_window_runs` and `post_window_attempts` over the cell's repeats (counting the repeats that recorded each as an int) and `_window_scope_lines()` prints a pre-window line naming the cells that booked catch-up runs plus `0 in the other N recorded cell(s)`, and a post-window line only where a repeat recorded a nonzero post-window count | `BENCHMARK_PROTOCOL.md` "Publication template" bullet 3 asks for "Correctness and failure results" and "No marketing claim beyond measured scope"; every repeat's `summary.json` records `pre_window_runs` (and, since RSI-012, `post_window_runs`/`post_window_attempts`), the 2026-12-21 round README's w5 details say "Airflow books pre-window catch-up runs — 20 per repeat on airflow-local and airflow-celery, 0 on RustFlow (`pre_window_runs`); they are counted for correctness and excluded from latency", and the effects lines (RSI-033) print `attempts 360` beside `seen 120` for those cells without saying how many of the attempts are pre-window | MET copy of the 2026-12-21 round: 640 lines, 0 lines naming a pre-window or post-window run (`grep -c "pre_window\|post_window" benchmarks/scripts/round_summary.py` 0), while the 4 Airflow w5 cells record 20 `pre_window_runs` per repeat (60 per cell) and the RustFlow w5 cells record 0; `post_window_*` is absent from this round's records (added by RSI-012 afterwards) | one line naming the cells with recorded pre-window runs (`kind/w5_cron_fleet/airflow-k8s 60 (20 per repeat, recorded in 3 of 3 repeats)`, ...) and `0 in the other 34 recorded cell(s)`, a post-window line only where a repeat recorded a nonzero count (none on the 2026-12-21 round), no line when no repeat recorded either, `--json` cell `effects` carries the counters; 640 -> 641 lines on the 2026-12-21 MET copy, `benchmarks/tests` 240 -> 243 | pending | pending |


## RSI-033 — 2027-01-02 — V01 the publication summary reports each cell's recorded task runtime effects (B34)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 4 asks for "Core vs total memory, task runtime effects, cold vs warm" and bullet 3 for "Correctness and failure results". RSI-024..RSI-032 rendered the measured ms values, resources, cold/warm, the idle sweep, unsupported cases and the measured scope, but never a cell's task runtime effects — the counters every repeat's `summary.json` records beside its latency (`attempts`, `effects`, `correctness.failed_attempts` with `failures_expected_by_design`, `runs_triggered`, `runs_seen`, `run_states`). The 2026-12-21 round README's correctness tables quote them per workload (single-host `w1_sequential` 400 attempts / 400 effects per engine; kind `w5_cron_fleet`/`airflow-k8s` attempts 210, effects 210, run states running 113 + success 7), while the MET copy summary (592 lines) had no per-cell attempt or effect count (`grep -c '^- effects'` 0; the only `attempts` was the `attempts.csv` name in the raw-data line) and its Correctness section only aggregates (repeats passing, failed repeats, lost or duplicated runs, w3 verdicts, unsupported cases).
- Hypothesis (E-033): summing each repeat's recorded counters over the cell's repeats and printing one line per cell under `## Correctness` (attempts, effects, failed attempts with the recorded expected-by-design note, runs the driver triggered and saw, run states) states the template's task runtime effects from recorded files only and leaves every other rendered line unchanged; a cell whose repeats recorded none of those fields reads `not recorded — ...` (never zeros), a cell covered by only some repeats says `(recorded in N of M repeats)`, and `--json` cells gain `effects`.
- Change: `benchmarks/scripts/round_summary.py` — `EFFECT_COUNTS`, `cell_effects()` (sums `attempts`/`effects`/`runs_triggered`/`runs_seen`/`correctness.failed_attempts`/`failures_expected_by_design`/`run_states` over the repeats that record all four counters, counts them in `recorded`), `_failed_text()`/`_effects_line()`/`_effects_lines()` rendered after the w3 verdict lines in `## Correctness`, `effects` in each `--json` cell, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (fixture counters with a partial record and an expected-by-design cell, a round without any counters, the committed round's README table numbers); `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 592 lines, 0 per-cell attempt or effect counts, `benchmarks/tests` 231 (3 skipped); candidate — 631 lines (1 effects header + 38 cell lines, `diff` removes none), lines equal to the round README's correctness tables, `benchmarks/tests` 234 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 234 tests in 17.190s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 36 tests in 8.558s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`FAILED (errors=3)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0 with `--reviewer wcr2000`, 592 -> 631 lines, `diff` adds 39 lines and removes none; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched (existing summary assertions pass unchanged); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF (the `.py` test file stays LF).
- Decision: accepted; PR #76, CI 6/6 `success` on `00e2d87` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-033).
- Next: RSI-034 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.
