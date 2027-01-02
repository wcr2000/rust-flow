# RSI Changelog
Accepted and rejected iterations. One section per iteration; rejected
experiments keep their numbers.

## RSI-000 — 2026-12-29 — adopt the RSI protocol (process, docs only)
- Added: `docs/sop/RSI_PROTOCOL.md`, `docs/adr/ADR-040-recursive-self-improvement-loop.md`,
  `docs/rsi/RSI_STATE.md`, `RSI_BACKLOG.md`, `RSI_EXPERIMENTS.md`,
  `RSI_BENCHMARKS.md`, `RSI_MEMORY.md`, `RSI_CHANGELOG.md`; link in
  `docs/sop/MASTER_SOP.md`.
- Metrics: baseline recorded, no system metric claimed to improve.
- Decision: accepted (docs-only unit; gates = CI).
- Rejected experiments: none yet.
- Next: RSI-001 — B01 benchmark publication summary (see `RSI_EXPERIMENTS.md`).

## RSI-001 — 2026-12-29 — B03 metrics script (tooling, docs + Python only)
- Problem: Evaluate was 12 hand-run shell commands whose numbers had to be retyped into
  `RSI_EXPERIMENTS.md`/`RSI_STATE.md` every run (drift risk). B01, the intended first unit, was
  evaluated and left **blocked**: `benchmarks/results/README.md` marks all four sets internal and
  criterion 3 of `benchmarks/PLAN.md` is unmet, so nothing can be published without a
  dedicated-host rerun and the maintainer's answer.
- Change: `scripts/rsi_metrics.py` (stdlib only; text/`--json`/`--out`, `--root`),
  `benchmarks/tests/test_rsi_metrics.py` (12 tests), updates to `RSI_STATE/BACKLOG/EXPERIMENTS/MEMORY/BENCHMARKS`.
- Baseline metric: 12 manual commands per Evaluate; frozen metrics at `4491e00`: `rust_loc 60528`,
  `test_fns 829`, `test_files 104`, `crates 10`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`,
  `adrs 39`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 4`.
- Candidate metric: 1 command (`python3 scripts/rsi_metrics.py`) printing the same 11 values;
  all frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests -p test_rsi_metrics.py` → `Ran 12 tests ... OK`;
  the PR CI (fmt, clippy, test, cargo-deny, bench tooling) is the authority on merge.
- Decision: accepted (tooling gain with unit tests; no frozen metric changed).
- Lesson: reproduce each `RSI_BENCHMARKS.md` recipe verbatim in Python — `grep -l '^Status: part implemented'`
  is a prefix match (`RF-201` carries a trailing description), and `ls`-based recipes see untracked
  files while `git ls-files` ones do not.
- Next: RSI-002 — B02 flake removal in `crates/rustflow-scheduler/tests/rf104_sensor.rs:547`.

## RSI-002 — 2026-12-29 — B09 `ETXTBSY` retry for the `command` secret helper (scheduler fix + test)
- Problem: `test on PostgreSQL` failed twice in ~20 CI runs on 2026-12-29 at
  `crates/rustflow-scheduler/tests/rf116_secrets.rs:381` with
  `the secret helper could not be started: Text file busy (os error 26)` — once on the
  Python-only PR #40 and once on `main` after merge; both reruns passed. A helper script
  that another thread just wrote (or a helper file being replaced) is open for writing
  while `resolve_command` spawns it, so `exec` returns `ETXTBSY` and the attempt fails
  before start. Re-ranked before coding: placed **B09** ahead of the RSI-001 nominee B02
  (test-only wall-clock check; needs a slow host to observe).
- Change: `crates/rustflow-scheduler/src/secrets.rs` — new `spawn_helper` retries the
  spawn while it fails with `ErrorKind::ExecutableFileBusy` (25 attempts, 10 ms apart,
  ~240 ms worst case) and returns any other error at once; `resolve_command` uses it.
  `crates/rustflow-scheduler/tests/rf116_secrets.rs` — regression test
  `a_secret_helper_open_for_writing_is_retried_until_it_starts` (holds the helper open for
  writing for 80 ms, expects the resolved value). `specs/RF-116-secrets-and-variables.md`
  documents the retry. `RSI_STATE/BACKLOG/EXPERIMENTS/BENCHMARKS/MEMORY` updated.
- Baseline metric: `ETXTBSY` failures 2 in ~20 CI runs on 2026-12-29 (no rerun-free 20-run
  sample exists); frozen metrics at `1ccb754`: `rust_loc 60528`, `test_fns 829`.
- Candidate metric: the regression test is red before the fix (spawn returns `ETXTBSY`)
  and green after; `rust_loc 60583`, `test_fns 830`, all other frozen metrics unchanged.
- Gates: `cargo fmt --all -- --check` exit 0 locally (scheduler cannot be compiled on
  Windows: Unix-only dependencies); CI on PR #41 head `28a61c7`: `fmt, clippy, test`,
  `test on PostgreSQL` and `cargo-deny` all `success`.
- Decision: accepted (named defect removed with a regression test that fails before the
  change; bounded retry, no other behavior touched).
- Lesson: a script or helper file written by one thread and `exec`d by another can fail
  with `ETXTBSY` while any process (including a forked sibling that has not exec'd yet)
  holds a write fd; retry `ExecutableFileBusy` for a bounded time instead of failing the
  attempt.
- Next: RSI-003 — B02 wall-clock flake in `crates/rustflow-scheduler/tests/rf104_sensor.rs:547`.

## RSI-003 — 2026-12-29 — B02 sensor poke-gap check uses the stored clock bound (test fix)
- Problem: `rf104_sensor.rs:547` asserted a fixed `gap >= 900 ms` between pokes of the
  end-to-end "never succeeds" sensor test and failed on CI with
  `next poke started 869 ms after the last ended`. `decide_sensor` stores
  `eligible_at = min(ended + interval, first_started + timeout)`, so when a poke ends
  late in the wait the next one is correctly due at the deadline, less than one interval
  later — the assertion contradicted the contract it was checking.
- Change: `crates/rustflow-scheduler/tests/rf104_sensor.rs` — `next_poke_due` computes the
  bound the scheduler stores, `assert_no_tight_loop` asserts `started_at >= due` for every
  adjacent poke pair on the stored attempt clock; the end-to-end test calls it; two new pure
  tests pin the observed slow-host sample (`T0+1_131` end → `T0+2_000` start, 869 ms) and a
  tight loop (10 ms after the last end) that must still fail. `RSI_STATE/BACKLOG/EXPERIMENTS/
  MEMORY/BENCHMARKS` updated. No product code, no spec change (RF-104 already states the cap).
- Baseline metric: no rerun-free sample; the flake is an observed CI failure
  (`next poke started 869 ms after the last ended`); frozen metrics at `c37b233`: `rust_loc
  60583`, `test_fns 830`.
- Candidate metric: the derived bound accepts the observed 869 ms sample and rejects a tight
  loop; `rust_loc 60667` (+84), `test_fns 832` (+2), all other frozen metrics unchanged.
- Gates: `cargo fmt --all -- --check` exit 0 locally; CI on PR #43 head `1e4f148`:
  `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny` all `success`. The docs commit
  `e88e663` then hit an unrelated new flake in `crates/rustflow-cli/tests/rf007_cli_signals.rs:99`
  (`took 4.07378683s` against a 4 s bound) on `fmt, clippy, test`; recorded as backlog B10.
- Decision: accepted (named defect removed; the checker still enforces a full wait to the
  interval or the deadline).
- Lesson: assert a scheduler timing contract on the stored `now` values the scheduler
  wrote, not on a wall-clock floor — a capped wait is shorter than the interval by design,
  and a slow host makes that visible.
- Next: RSI-004 — B04 release bump automation script.
## RSI-004 — 2026-12-29 — B04 release bump script (tooling, docs + Python only)
- Problem: every release bump was a hand edit of the same files (the 0.1.1 bump PR
  `bb29955` touched 7 files by hand) and the only check that the version agrees across
  `Cargo.toml`, `Cargo.lock`, both Kubernetes `newTag` lines, `CHANGELOG.md`, the notes
  file and `README.md` was the RF-160 Rust test, which cannot compile on this Windows host.
- Change: `scripts/release_bump.py` (stdlib; `VERSION --kind minor|patch [--date] [--root]`
  and `--check`), `benchmarks/tests/test_release_bump.py` (16 tests),
  `specs/RF-160-release-prep.md` documents the tool, `RSI_STATE/BACKLOG/EXPERIMENTS/MEMORY/
  BENCHMARKS` updated.
- Baseline metric: 7 files edited by hand per bump PR (`bb29955`); no local check short of CI.
- Candidate metric: 1 bump command edits 8/9 files (SECURITY only on a minor bump) and
  `--check` prints 10/10 on the merged 0.1.1 tree and on a filled scratch bump; frozen
  metrics unchanged (`rust_loc 60667`, `test_fns 832`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` → `Ran 63 tests ... OK
  (skipped=3)`; `python3 scripts/release_bump.py 0.1.1 --check` → `10/10 checks passed`;
  CI on PR #44 head `2e6ede3`: `tooling unit tests`, `fmt, clippy, test`,
  `test on PostgreSQL`, `cargo-deny` all `success`.
- Decision: accepted (tooling gain with unit tests; no product code, no frozen metric changed).
- Lesson: keep human prose behind explicit markers (`TODO(release-bump)`) and make the
  checker reject leftovers, so a scaffold can never pass as a finished release note.
- Next: RSI-005 — B10 wall-clock bound in `crates/rustflow-cli/tests/rf007_cli_signals.rs:99`.

## RSI-005 — 2026-12-29 — B10 timed-out CLI task test proves SIGTERM from a trap marker (test fix)
- Problem: `rf007_cli_signals.rs:99` asserted the whole `rustflow run` took under 4 s for a 1 s timeout; under
  parallel test load the binary start pushed it to 4.07 s on the docs-only PR #43 commit `e88e663`
  (`fmt, clippy, test`, job log of check-run 162408579564). The bound measured the CI host, not the stop.
- Change: the task is `sh -c "trap 'echo term > <marker>; exit 0' TERM; sleep 30 & wait $!"` with
  `timeout_seconds: 1`; the test asserts the marker holds `term` (a stop that skipped to the SIGKILL after the
  5 s grace period never runs the trap) and keeps a 60 s hang guard. `docs/rsi/RSI_EXPERIMENTS.md`: E-005 row +
  RSI-005 re-rank; `RSI_BACKLOG/STATE/MEMORY/CHANGELOG` updated, frozen metrics unchanged.
- Baseline metric: `rf007_cli_signals.rs:99` `took < 4 s` failed at 4.07378683 s on a loaded CI host (one
  failure observed, PR #43).
- Candidate metric: the marker file, independent of process start time; `rust_loc 60683` (+16),
  `test_fns 832` unchanged, all other frozen metrics unchanged.
- Gates: `cargo fmt --all -- --check` exit 0 locally; CI on PR #45 head `e4785c8`: `fmt, clippy, test`,
  `test on PostgreSQL`, `cargo-deny` all `success`; job log shows the rewritten test `ok` in 1.1 s.
- Decision: accepted (named defect removed from a test with a deterministic evidence assertion; no product
  code touched).
- Lesson: a wall-clock bound around a spawned binary measures the CI host's start time; assert the evidence
  the behaviour leaves (a trap marker) and keep the clock only as a hang guard.
- Next: RSI-006 — B05 migration-parity guard (SQLite vs PostgreSQL migration lists).

## RSI-006 — 2026-12-30 — B05 SQLite/PostgreSQL migration parity guard (test)
- Problem: the PostgreSQL migration list had only `postgres_migrations_reach_the_latest_version`, which checks
  ascending versions and `last == LATEST_SCHEMA_VERSION`; a deleted intermediate entry (e.g. 23, which adds
  `api_token.scopes`) stayed green there and only surfaced later as `column "scopes" of relation "api_token"
  does not exist` in the `test on PostgreSQL` job. Nothing compared the two schemas object by object.
- Change: `crates/rustflow-storage/src/pg_schema.rs` gains `missing_postgres_versions` (a pure helper with two
  cases), `postgres_migrations_mirror_every_sqlite_version_after_the_baseline`, and
  `postgres_and_sqlite_schemas_hold_the_same_tables_and_columns`, which builds a fresh in-memory SQLite store
  and — only when `RUSTFLOW_TEST_POSTGRES_URL` is set — a fresh PostgreSQL schema, then compares
  `sqlite_master` + `PRAGMA table_info` against `information_schema.columns` with the documented `run.rowid`
  removed and asserted present. `docs/rsi/RSI_EXPERIMENTS.md`: E-006 row + RSI-006 re-rank written before the
  code (`720c0d5`); `RSI_BACKLOG/STATE/MEMORY` updated; frozen metrics unchanged apart from
  `rust_loc`/`test_fns`.
- Baseline metric: `rust_loc 60683`, `test_fns 832`, `postgres_migrations_reach_the_latest_version` the only
  PostgreSQL-schema test; no schema-object comparison existed.
- Candidate metric: `rust_loc 60806` (+123), `test_fns 835` (+3 tests); PostgreSQL job log shows
  `pg_schema::tests::postgres_and_sqlite_schemas_hold_the_same_tables_and_columns ... ok`.
- Gates: `cargo fmt --all -- --check` exit 0 locally; first CI round failed to compile (E0282 type annotation,
  both Rust jobs), fixed in `e3d9819`; PR #49 CI on `e3d9819`: `fmt, clippy, test`, `test on PostgreSQL`,
  `cargo-deny`, `tooling unit tests` and `Airflow 3.1.7 imports the benchmark DAGs` `success`.
- Decision: accepted (named gap closed with a guard that fails on a removed intermediate PostgreSQL entry and
  on any table/column drift between the engines; no product code touched).
- Lesson: a version-list guard must compare every version after the baseline and, where a server exists,
  compare the migrated schemas themselves — the last-version assertion alone cannot see a deleted middle entry.
- Next: RSI-007 — B06 CI duration budget or B07 spec-to-test traceability (re-rank first).

## RSI-007 — 2026-12-30 — B07 spec-to-test traceability check (tooling + specs + docs)
- Problem: only 18 of 32 `specs/RF-*.md` cited a test file at all (the provenance audit compared spec ids to records by hand), nothing locally verified that a cited test file or test name still exists, and 13 implemented specs named no test file. B06 (CI duration budget) was re-ranked second: it needs live workflow-run history and a token the repo and CI do not have, so its check could only run by hand. B01 stays blocked.
- Change: `scripts/spec_test_trace.py` (stdlib; `--root`, `--json`, `--check`), `benchmarks/tests/test_spec_test_trace.py` (5 tests), a `## Tests` section in 13 specs (`RF-001, 002, 004, 005, 006, 008, 102, 103, 113, 116, 118, 120, 121`), `docs/rsi/RSI_EXPERIMENTS.md` (E-007 row + RSI-007 re-rank in `49169bf` before the code), `RSI_BACKLOG/STATE/BENCHMARKS/MEMORY` updated.
- Baseline metric: `specs_cited 18` of 32, `specs_uncited_implemented 13`, `test_citations 45`, `cited_names 51`, no check for either; frozen metrics at `8e4d9cb`: `rust_loc 60806`, `test_fns 835`.
- Candidate metric: `specs_cited 31` of 32 (all implemented specs; `RF-201` part and exempt), `specs_uncited_implemented 0`, `test_citations 98`, `citations_missing 0`, `names_missing 0`; frozen metrics unchanged (no `.rs` file touched).
- Gates: `python3 scripts/spec_test_trace.py --check` exit 1 before the backfill and 0 after; `python3 -m unittest discover -s benchmarks/tests` -> `Ran 68 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #50 CI on `6b4d587`: `fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests` and `Airflow 3.1.7 imports the benchmark DAGs` `success` (the benchmark `single-host smoke` job was still running).
- Decision: accepted (measured gap closed with a check that fails on a missing citation, a test-less cited file or a drifted cited name; no product code touched).
- Lesson: a spec that names no test cannot be traced; make the citation machine-checkable and let the check list the specs that lack one instead of auditing them by hand.
- Next: RSI-008 — B06 CI duration budget or B08 loop iteration efficiency (re-rank first).

## RSI-008 — 2026-12-30 — B06 CI duration budget (tooling + docs)
- Change: `scripts/ci_duration_report.py` (median wall time per `<workflow>|<event>` from an Actions runs snapshot; `--record`, `--check`, `--json`), `benchmarks/tests/test_ci_duration_report.py` (12 tests), `docs/rsi/ci_duration_baseline.json` recorded at `c5c310a` from the 74-run snapshot, `docs/rsi/RSI_EXPERIMENTS.md` E-008 re-rank (`0922374`) before the code, RSI docs updated. No `.rs` file touched.
- Baseline metric: no recorded `ci_median_seconds`; snapshot at `c5c310a`: `CI|pull_request` 212.0 s (n=30), `CI|push` 223.0 s (n=14), `Benchmark tooling|pull_request` 573.5 s (n=12), `Build binaries|push` 690.5 s (n=2).
- Candidate metric: baseline JSON 8 groups / 3 enforced; `--check` exit 0 on the recorded snapshot, exit 1 on a +21% fixture (120 s for a 100 s baseline passes); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`), `benchmarks/tests` 80 tests (3 skipped).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 80 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0; PR #51 CI on `efaa34e`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (recorded baseline + a check that fails only on a >20% median regression of a group with >= 5 baseline runs).
- Lesson: a duration budget needs a committed median baseline and an explicit sample floor; record every group, enforce only those with enough runs.
- Next: RSI-009 — B08 loop iteration efficiency (re-rank first).

## RSI-009 — 2026-12-30 — B08 loop iteration budget (tooling + docs)
- Problem: no file recorded what one loop run costs; the 137-run snapshot at `7a82476` spans 8..98 model round-trips per run (median 56.0) with 9 runs at >= 100 tool calls, and no baseline existed to see a run getting more expensive. B01 stayed blocked (criterion 3 of `benchmarks/PLAN.md` unmet).
- Change: `scripts/loop_iteration_report.py` (stdlib; `--input`, `--record`, `--baseline`, `--check`, `--json`), `benchmarks/tests/test_loop_iteration_report.py` (17 tests), `docs/rsi/loop_iteration_baseline.json` recorded from the 137-run snapshot, E-009 re-rank (`6c1a4a3`) before the code, RSI docs updated. No `.rs` file touched, no release (tooling + docs only).
- Baseline metric: no recorded `loop_iterations_median`; 137 finished `rustflow-hourly-loop` runs: median 56.0 iterations, p90 70, max 98, cap_hits 0.
- Candidate metric: baseline JSON 1 job enforced; `--check` exit 0 on the recorded snapshot, exit 1 on a +25% snapshot (median 70.0, 9 cap hits) and on a single run at 100 iterations; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`), `benchmarks/tests` 97 tests (3 skipped).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 97 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0; PR #52 CI on `594c598`: all six checks `success`.
- Decision: accepted (recorded baseline + a check that fails on a >20% median growth or any run at the 100-iteration cap).
- Lesson: the iteration counter is only a budget once a snapshot of it is readable from the repo; count model round-trips (`api_call_count`), not tool calls, and treat the cap as a hard rule because a median alone hides one run at the ceiling.
- Next: RSI-010 — B11 loop prompt size (re-rank first); B01 stays blocked.

## RSI-010 — 2026-12-30 — B11 loop prompt size (tooling + docs)
- Change: `scripts/loop_prompt_report.py` (latest prompt characters per loop job from the cron output headers, with a per-skill/loop-instruction section split; `--record`, `--check`, `--json`), `benchmarks/tests/test_loop_prompt_report.py` (25 tests), `docs/rsi/loop_prompt_baseline.json` recorded at `1210ae9` from the 50-file snapshot, E-010 re-rank (`b3839ab`) before the code, RSI docs updated. No `.rs` file touched.
- Baseline metric: no recorded `loop_prompt_chars`; 50 runs: latest 89,483 chars (median 60,038.0, min 55,086, max 89,483); sections rustflow-dev 50,554 / github-pr-workflow 28,887 / loop instructions 10,018.
- Candidate metric: baseline JSON 1 job enforced; `--check` exit 0 on the recorded snapshot, exit 1 on a +20.7% fixture (108,000 chars), unit boundary 120 vs 100 passes / 121 fails; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`), `benchmarks/tests` 122 tests (3 skipped).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 122 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0; PR #53 CI on `6eeaa4c`: all six checks `success`.
- Decision: accepted (recorded latest-prompt baseline + a check that fails only on a >20% growth).
- Lesson: the prompt is a step function re-sent every iteration — budget the latest run, and split it by section so the growth is attributable.
- Next: RSI-011 — re-rank first (seeded backlog drained except B01, blocked).

## RSI-011 — 2026-12-30 — V01 ADR-041 decision 3: Airflow cron drain order (bench tooling + docs)
- Problem: `driver.py` paused the cron DAGs before draining; an Airflow pause also freezes scheduling of
  queued task instances (ADR-041), so the drain waited on runs the scheduler would never start
  (`still_pending: 49` after 900.4 s in the 2026-12-30 diagnostic repeat) and criterion 3 of
  `benchmarks/PLAN.md` could not pass on a re-run. Seeded backlog drained, parity empty -> validation track.
- Change: `benchmarks/scripts/driver.py` — `run_ref`, `close_cron_window`, `wait_drained(targets=…)`,
  `Airflow.pending_runs` tags its `pipeline`, cron `finally:` uses `close_cron_window` and records
  `drain.targets`; `benchmarks/tests/test_bench.py` `CronDrainOrderTests` (8 tests); `benchmarks/PLAN.md`.
- Baseline metric: frozen-engine probe pause-then-drain -> `{'drained': False, 'still_pending': 1}`; the 8
  new tests error against the pre-change driver; `benchmarks/tests` 122 tests.
- Candidate metric: drain-then-pause for Airflow -> `{'drained': True, 'still_pending': 0, 'targets': 1}`
  then paused; post-window DagRuns ignored; RustFlow order unchanged `[("pause", True), "poll"]`;
  `benchmarks/tests` 130 tests (3 skipped); frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 130 tests ... OK (skipped=3)`;
  `cargo fmt --all -- --check` exit 0 locally; PR #54 CI on `a9797ab`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (ADR-041 decision 3 with bench tests that fail before the change; no product code).
- Lesson: an engine's pause is not one behaviour — snapshot the in-flight set at window close and drain
  that set before pausing on Airflow, while an unpaused cron schedule keeps creating runs.
- Next: RSI-012 — re-rank first; the remaining validation slice is the three kind repeats on the node (B12).

## RSI-012 — 2026-12-30 — V01 a cron window keeps only the runs due at or before it closed (bench tooling + docs)
- Problem: RSI-011 drains an Airflow cron window with the DAGs unpaused, so the cron schedule creates post-window DagRuns while the targets drain and the pause freezes them `running`; `collect.py` exports them inside its ±330 s margin and `summarize.py` counted them in `run_states`, correctness and latency (`correctness.pass False`, `tasks_not_started 3`, `dispatch_ms n 21` on the repro fixture). The seeded backlog is drained, parity empty and B12 blocked on the node, so the validation track (ladder step 3) had the queue.
- Change: `benchmarks/scripts/summarize.py` — `post_window(x, win)`; effects matched against every exported attempt first, post-window rows excluded from `run_states`, correctness, unstarted/failed counts and every latency metric and reported as `post_window_runs` / `post_window_attempts`; their consumed effects not counted as duplicates. `benchmarks/tests/test_bench.py` `SummarizePostWindowTests` (5 tests); `benchmarks/README.md`.
- Baseline metric: `attempts 44`, `runs_seen 4`, `run_states {'running': 2, 'success': 2}`, `correctness.pass False`, `tasks_not_started 3`, `dispatch_ms n 21`, `first_task_ms n 2`; the 5 new tests against the pre-change `summarize.py` -> `Ran 48 tests ... FAILED (failures=1, errors=4, skipped=3)`; `benchmarks/tests` 130 tests.
- Candidate metric: `attempts 40`, `runs_seen 2`, `post_window_runs 2`, `post_window_attempts 4`, `correctness.pass True`, `tasks_not_started 0`, `duplicate_effects 0`, `dispatch_ms n 20`, `first_task_ms n 1`; `benchmarks/tests` 135 tests (3 skipped, +5); frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 135 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #55 CI on `59f1b74`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (named defect removed with regression tests that fail before the change; no product code).
- Lesson: a window is a set of runs, not everything the collector exported around it — a fix that changes what the engine does at the window boundary (draining unpaused) must be re-read through the collector and summarizer.
- Next: RSI-013 — re-rank first; the remaining validation slice is the three kind repeats on the node (B12).

## RSI-013 — 2026-12-30 — V01 criterion 3 scored from a results round directory (bench tooling + docs)
- Problem: criterion 3 of `benchmarks/PLAN.md` was judged by hand from the round README tables every time a round ended, although every fact it needs is in the `summary.json` `summarize.py` writes per repeat; the two committed rounds were scored that way (2026-12-21: 110 measured repeats, 3 failing — `kind/w5_cron_fleet/airflow-k8s/repeat-00..02`; 2026-12-19: 104 measured repeats, 1 failing — same cell, under the older `measured_kind` layout). After the B12 kind repeats run on the `RFBench` node the same hand reading would decide whether the gate is met. Seeded backlog drained, parity empty, B12 blocked on the node -> validation track (ladder step 3).
- Change: `benchmarks/scripts/criterion3_gate.py` (new, stdlib only) — reads `<profile>/raw/measured*/<workload>/<engine>/repeat-NN/summary.json`, reports the cells (repeats passing / repeats run), the failing repeats with their failing correctness counters or run states, the lost-or-duplicated counter total, and the `w3_retry_timeout` run-state agreement across the engines of each profile (`match` / `mismatch` / `not-failed` / `uncompared`); `--json` prints the dict, `--check` exits 1 when not met. `benchmarks/tests/test_bench.py` `Criterion3GateTests` (7 tests); `benchmarks/README.md` layout line and note.
- Baseline metric: no command produced the verdict; recorded numbers 110 repeats / 3 failing (2026-12-21) and 104 repeats / 1 failing (2026-12-19); `benchmarks/tests` 135 tests (3 skipped), `test_bench.py` 48.
- Candidate metric: `criterion3_gate.py benchmarks/results/2026-12-21/63319a5` -> NOT MET, `repeats 110`, failures exactly `kind / w5_cron_fleet / airflow-k8s / repeat-00..02` (`running 38`, `running 35`, `running 40`), w3 `match` on `kind` and `single-host`, `lost or duplicated runs: 0`; `.../2026-12-19/fdd5f17e8f71` -> NOT MET, `repeats 104`, one failure (`running 3`), w3 `match` (so `measured_kind` is read); `--check` on 2026-12-21 exits 1; the synthetic passing round is MET and every guard fixture (failing repeat, `duplicate_effects 1` with `pass: true`, w3 mismatch / uncompared / not-failed, empty directory) reads NOT MET with its reason; `benchmarks/tests` 142 tests (3 skipped, +7); frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 142 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #56 CI on `40e0f93`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a new verification helper with tests that reproduce the two recorded round verdicts; no product code).
- Lesson: a win criterion that lives only in a report table is re-judged by hand at every round — encode it as a command over the files the harness already writes, and prove the command against the rounds whose verdicts are already recorded (including the older directory layout) before trusting it on the next round.
- Next: RSI-014 — re-rank first; the remaining validation slice is the three kind repeats on the node (B12), scored with `criterion3_gate.py <round> --check`.
## RSI-014 — 2026-12-30 — V01 criterion 3 fails closed on an incomplete round (bench tooling + docs)
- Problem: `benchmarks/scripts/criterion3_gate.py` (RSI-013) scores only the repeats present in the directory it is given, so a partial directory reads `criterion 3: MET` with exit 0: a copy of the committed 2026-12-21 round with the `kind` profile removed reads MET (79 repeats, 1 profile, no AF-K/RF-K cell), a kind-only copy reads MET (28 repeats), and a copy without the `w3_retry_timeout` cell reads MET with only a note, although criterion 3 of `benchmarks/PLAN.md` requires the w3 outcomes to match Airflow's. The B12 flow hands the gate a kind-only re-run directory, so the next scoring would have read MET on three repeats. The validation track (ladder step 3) was the queue: seeded backlog drained, parity empty, B12 blocked on the node.
- Change: `benchmarks/scripts/criterion3_gate.py` — `PLAN_SETUPS` (the six setups of `benchmarks/PLAN.md`'s "Setups compared" table by profile), `coverage()` returning profiles / missing profiles / missing setups / `complete`, and reasons for a missing profile (`round does not cover the <profile> profile`), a present profile without a setup (`<profile> has no cell for <engine>`) and a profile without a w3 repeat (`<profile> has no w3_retry_timeout repeat to compare`); the result dict gains `coverage`, the render a `coverage:` line. `benchmarks/tests/test_bench.py` `Criterion3GateTests`: fixture is now a complete round (both profiles, six setups, w3 in each) and 3 new tests (missing profile with every repeat passing, missing setup, missing w3); `benchmarks/README.md` note.
- Baseline metric: the RSI-013 gate on partial copies of 2026-12-21 — single-host only: `criterion 3: MET` rc 0 (79 repeats); kind only: `MET` (28); single-host without `w3_retry_timeout`: `MET` (64, a note only); kind `w5` 3 repeats: NOT MET (3 failed). `benchmarks/tests` 142 tests (3 skipped), `test_bench.py` 55.
- Candidate metric: the same four directories -> NOT MET rc 1 with `round does not cover the kind profile` / `round does not cover the single-host profile` / `single-host has no w3_retry_timeout repeat to compare`, `coverage: INCOMPLETE — …`; committed 2026-12-21 still NOT MET (3 failures, 110 repeats, `coverage complete`) and 2026-12-19 still NOT MET (1 failure, 104 repeats, complete); the synthetic complete round is MET; `benchmarks/tests` 145 tests (3 skipped, +3), `test_bench.py` 58; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 145 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; the new tests error against the pre-change gate (`AttributeError: … has no attribute 'PLAN_SETUPS'`), the behavioral before/after is the CLI probe above; PR #57 CI on `5277e03`: all six checks `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a named defect removed from a verification helper, with tests; no product code, no release).
- Lesson: a verification helper that scores only what it finds is fail-open — an incomplete input reads as a pass. Encode the expected coverage in the checker (profiles, setups, the comparison cell) and prove with a partial copy of a real round that the verdict flips with a named reason; a partial directory must never produce a MET.
- Next: RSI-015 — re-rank first; the remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start. The re-run must be scored inside a complete round directory (copy the round and replace the repeats): a kind-only directory now reads NOT MET. B01 stays blocked behind criterion 3.

## RSI-015 — 2026-12-30 — V01 a re-run is folded into a copy of the round it replaces (bench tooling + docs)
- Problem: RSI-014 made the criterion 3 gate fail closed, so the B12 kind re-run directory cannot read MET (`round does not cover the single-host profile`) and the three `w5_cron_fleet` / `airflow-k8s` repeats have to be folded into a copy of `benchmarks/results/2026-12-21/63319a5` by hand: copy 1,096 files / 8.8 MB and swap 3 repeat directories (9 files each) with nothing in the tree recording which repeats came from the re-run. The validation track (ladder step 3) was the queue: seeded backlog B02..B15 done, B01 blocked behind criterion 3, parity empty (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes), B12 blocked on the `RFBench` node.
- Change: `benchmarks/scripts/round_overlay.py` (new, stdlib only) — `overlay(base, rerun, out)` validates first, then copies `base` to `out`, replaces each repeat directory the re-run holds (resolved with `criterion3_gate.repeats`, so "a measured repeat" means the same thing as in the verdict) and writes `out/overlay.json` (`base`, `overlay`, `replaced`); refusals (`OverlayError`, exit 2, nothing written): unknown repeat path, existing `out`, re-run with no measured repeat. The copy is scored with `criterion3_gate.evaluate` and rendered; `--json`, `--check`. `benchmarks/tests/test_bench.py` `RoundOverlayTests` (5 tests); `benchmarks/README.md` layout + note.
- Baseline metric: `criterion3_gate.py <kind-only 3-repeat copy>` -> NOT MET (`round does not cover the single-host profile; kind has no cell for airflow-multi; kind has no cell for rustflow-k8s; kind has no w3_retry_timeout repeat to compare; 3 repeat(s) failed the correctness gate`); assembly was a hand copy of 1,096 files / 8.8 MB plus 3 repeat dirs of 9 files; `benchmarks/tests` 145 tests (3 skipped), `test_bench.py` 58.
- Candidate metric: `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun> <out>` -> `replaced: kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00..02`, copy `110 repeats`, `2 profiles`, `coverage: complete`, `NOT MET — 3 repeat(s) failed the correctness gate` (the re-run held copies of the same repeats, so the verdict equals the base round's), `overlay.json` written, base round untouched (`git status` clean under `benchmarks/results/`), second run refused `output directory already exists` exit 2; synthetic round: base NOT MET (2 failing repeats) -> copy MET, 18 repeats, only the 2 re-run repeats differ; `benchmarks/tests` 150 tests (3 skipped, +5), `test_bench.py` 63; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 150 tests ... OK (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR CI is the authority on merge.
- Decision: accepted (a checked assembly step for the B12 re-run with unit tests; no product code, no release).
- Lesson: a fail-closed checker pushes the work upstream — once a partial input can never pass, the step that assembles the complete input must be a checked command too, with the refused cases named and a manifest in the result so a later reader can see which evidence was replaced.
- Next: RSI-016 — re-rank first; the remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start: run them, then `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.

## RSI-016 — 2026-12-31 — V01 a run_suite-layout re-run directory overlays the round it replaces (bench tooling + docs)
- Problem: `run_suite.sh` writes repeats at `<results>/<workload>/<engine>/repeat-NN`, the layout the
  `RFBench` node produced for the 2026-12-30 diagnostic repeat, but `round_overlay.py` read repeats
  only through `criterion3_gate.repeats()` (7-part `<profile>/raw/measured*/...` path): the three
  2026-12-21 kind w5 repeats in the run_suite layout were refused with `no measured repeat under the
  re-run directory` (rc 2), so the B12 re-run output still had to be hand-placed into the round
  layout. Seeded backlog drained, parity empty, B12 blocked on the node -> validation track.
- Change: `benchmarks/scripts/round_overlay.py` — `host_repeat_dirs()`, `resolve()` (round-layout
  repeats as they are; a run_suite-layout repeat mapped onto the unique round repeat with the same
  workload/engine/repeat; unknown, ambiguous and doubly-claimed repeats refused with nothing
  written), `overlay.json` `sources`; `benchmarks/tests/test_bench.py` `RoundOverlayTests`
  `write_host_repeat` + 3 tests; `benchmarks/README.md`.
- Baseline metric: `round_overlay.py benchmarks/results/2026-12-21/63319a5 <run_suite-layout copy of
  the 3 kind w5 repeats> <out>` -> `refused: no measured repeat under the re-run directory`, rc 2;
  the 3 new tests against the pre-change script -> `FAILED (failures=2, errors=1)`; `benchmarks/tests`
  150 tests (3 skipped), `test_bench.py` 63.
- Candidate metric: same probe -> 3 repeats replaced (`kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00..02`),
  `sources` recorded, copy 110 repeats / 2 profiles / coverage complete / `criterion 3: NOT MET — 3
  repeat(s) failed the correctness gate`, base untouched; `benchmarks/tests` 153 tests (3 skipped,
  +3), `test_bench.py` 66; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`,
  `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 153 tests ... OK (skipped=3)`;
  `cargo fmt --all -- --check` exit 0 locally; PR CI is the authority on merge.
- Decision: accepted (one command overlays the node's re-run directory; tests fail before the
  change; no product code, no release).
- Lesson: a checker that reads only its own tree's layout rejects what the producing script writes —
  read the producer's `--results` path, accept its layout by key, refuse ambiguity by name.
- Next: RSI-017 — re-rank first; the remaining validation slice is the three kind `w5_cron_fleet`
  `airflow-k8s` repeats on the `RFBench` node (B12, main-session job): run them, then
  `round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir> --check`.
## RSI-017 — 2026-12-31 — V01 the B12 re-run command is read from the round it replaces (bench tooling + docs)
- Problem: the handoff's B12 re-run command (`run_suite.sh --profile kind --engines airflow-k8s
  --workload w5_cron_fleet --repeats 3`) drops `--minutes` (driver default `observe_minutes` 30 vs the
  2026-12-21 kind w5 repeats' recorded `minutes: 2.0`) and `--results` (run_suite.sh would write into
  `benchmarks/results/<date>/<commit>`). Seeded backlog drained, parity empty, B12 blocked on the
  `RFBench` node -> validation track.
- Change: `benchmarks/scripts/rerun_plan.py` (`select`, `_cell`, `command`, `plan`, `main`) +
  `benchmarks/tests/test_bench.py` `RerunPlanTests` (6 tests) + `benchmarks/README.md`.
- Baseline metric: handoff command missing `--minutes`/`--results`; `rerun_plan.py` absent;
  `benchmarks/tests` 153 tests (3 skipped), `test_bench.py` 66.
- Candidate metric: the committed 2026-12-21 kind w5 cell -> `--pipelines <20 recorded> --repeats 3
  --minutes 2 --results <rerun-dir>`, rc 0; layout refusals by name; `benchmarks/tests` 159 tests
  (3 skipped, +6), `test_bench.py` 72; frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 159 tests ... OK (skipped=3)`;
  `cargo fmt --all -- --check` exit 0 locally; PR CI is the authority on merge.
- Decision: accepted (re-run parameters derived from the round's record, refusals tested; no product
  code, no release).
- Lesson: a hand-copied re-run command drifts from the record it must reproduce — derive it from the
  round's `window.json`/`summary.json`, print a placeholder output path, refuse a cell the record
  cannot reproduce.
- Next: RSI-018 — re-rank first; the remaining validation slice is the B12 kind w5 repeats on the
  `RFBench` node (main-session job): `rerun_plan.py` -> run on the node -> `round_overlay.py
  <round> <rerun-dir> <out-dir> --check`.

## RSI-018 — 2026-12-31 — V01 a re-run repeat is folded in only when its recorded window equals the round's (bench tooling + docs)
- Problem: after RSI-017 the B12 flow is `rerun_plan.py` -> run on the node -> `round_overlay.py
  --check`, but the overlay accepts a re-run repeat on path alone: on the committed 2026-12-21 round
  a copy of the three kind w5 repeats with `repeat-00/window.json` edited to `minutes: 30.0` and 5
  pipelines overlaid with `replaced: …/repeat-00, …/repeat-01, …/repeat-02` and wrote `overlay.json`,
  so the copy would read as a cell-for-cell replacement it is not. Seeded backlog drained, parity
  empty, B12 blocked on the `RFBench` node -> validation track.
- Change: `benchmarks/scripts/round_overlay.py` — `RECORD_FIELDS`, `recorded_window()`,
  `_recorded_value()`, `check_record()` (compares the re-run repeat's `window.json` with the round
  repeat's: workload, kind, minutes, rate_per_minute, pipeline set, repeat; refuses a differing field
  by name with both values, and a missing `window.json` on either side, before `copytree` so nothing
  is written); `benchmarks/tests/test_bench.py` `RoundOverlayTests` — fixture repeats record a
  derived `window.json` (`write_repeat_dir(..., window=...)`), 6 new tests (30-minute window + CLI rc
  2, smaller pipeline set, poisson kind with rate, repeat number mismatch, missing `window.json` on
  the re-run and on the round side, positive control on the committed round); `benchmarks/README.md`.
- Baseline metric: mutated rerun accepted (`replaced` 3 repeats, `overlay.json` written, rc 1 only
  because the other two repeats fail); the 6 new tests fail against the pre-change script
  (`Ran 14 tests ... FAILED (failures=6)`); `benchmarks/tests` 159 tests (3 skipped), `test_bench.py` 72.
- Candidate metric: mutated rerun refused `re-run repeat does not reproduce the round repeat it
  replaces: w5_cron_fleet/airflow-k8s/repeat-00 -> kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00:
  minutes 2.0 -> 30.0; pipelines …`, rc 2, no output directory; unchanged copies of the three
  2026-12-21 kind w5 repeats overlay in one command (3 replaced, copy NOT MET with the same 3
  failures); `benchmarks/tests` 165 tests (3 skipped, +6), `test_bench.py` 78; frozen metrics
  unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 165 tests in 6.445s OK
  (skipped=3)`; `cargo fmt --all -- --check` exit 0 locally; PR #61 CI on `41709c3` — all six checks
  `success` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow
  3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Decision: accepted (a re-run recorded under a different window can no longer replace a round
  repeat; refusals and the positive control tested; no product code, no release).
- Lesson: a re-run is a replacement only when its recorded window equals the round's — compare the
  record before copying and refuse the mismatch or a missing record by name rather than trusting the
  path.
- Next: RSI-019 — re-rank first; the remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: `rerun_plan.py` -> run on the node with a fresh `--results` dir -> copy it back ->
  `round_overlay.py <round> <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.
## RSI-019 — 2026-12-31 — V01 the overlaid copy records what the re-run replaced (bench tooling + docs)
- Problem: after RSI-018 the B12 finish left the copy of the round describing the round as first
  measured — the copy's `README.md` still read `the three w5_cron_fleet airflow-k8s repeats failed
  to drain` / `kind 28/31 pass` even when the re-run repeats passed, and `overlay.json` held no
  criterion 3 verdict; `benchmarks/README.md` admitted the README still had to be edited by hand.
- Change: `benchmarks/scripts/round_overlay.py` — `README_MARK`, `readme_record()`,
  `write_readme_record()`, `overlay()` scores the copy and writes `criterion_3` into `overlay.json`
  plus the generated `## Re-run overlay` section into the copy's `README.md` (created when the
  round has none, CRLF preserved, original round text above it); `RoundOverlayTests` +7 tests;
  `benchmarks/README.md`.
- Baseline metric: copy README byte-identical to the base, `overlay.json` keys `['base',
  'overlay', 'replaced', 'sources']`; the 7 new tests fail against the pre-change script
  (`Ran 85 tests ... FAILED (failures=2, errors=5, skipped=3)`); `benchmarks/tests` 165 tests.
- Candidate metric: copy README gains the record (3 repeats with sources, `Criterion 3 at overlay
  time: **NOT MET** — 3 repeat(s) failed the correctness gate`), `overlay.json` gains
  `criterion_3`, base untouched; `benchmarks/tests` 172 tests (3 skipped, +7), `RoundOverlayTests`
  21; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`,
  `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 172 tests in 8.135s OK
  (skipped=3)`; `-k RoundOverlayTests` -> `Ran 21 tests ... OK`; `cargo fmt --all -- --check` exit 0
  locally; PR CI on the head commit is the authority on merge.
- Decision: accepted (the copy carries its own record of what the re-run replaced and the verdict;
  no product code, no release).
- Lesson: a copy has to say what it replaced — score it at overlay time and write the verdict and
  the replaced repeats into the copy's own README and `overlay.json`, keeping the round's original
  text above it.
- Next: RSI-020 — re-rank first; the remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: `rerun_plan.py` -> run on the node with a fresh `--results` dir -> copy the dir back ->
  `round_overlay.py <round> <rerun-dir> <out-dir> --check`. B01 stays blocked behind criterion 3.

## RSI-020 — 2026-12-31 — V01 the kind round's pinned Airflow chart is pre-fetched and digest-verified (bench tooling + docs)
- Problem: the B12 command needs the Airflow Helm chart `run_suite.sh` pins (`AIRFLOW_CHART_VERSION`,
  default 1.22.0) and the benchmark host's fetch of it from archive.apache.org resets/times out in
  under 5 minutes; the chart was pre-fetched by hand (find the `urls` entry in the 157,063-byte
  `index.yaml`, download, sha256 vs `digest`, copy to the node).
- Change: `benchmarks/scripts/fetch_airflow_chart.py` — `pinned_version()`, `read_index()`,
  `entries()`, `pick()`, `download()`, `chart_file()`, `resolve()`, `main()` (`--out-dir`,
  `--version`, `--index-file`, `--index-url`, `--run-suite`, `--check`, `--json`);
  `FetchAirflowChartTests` +9 tests; `benchmarks/README.md` script line + kind pre-fetch paragraph.
- Baseline metric: no helper in the tree, pre-flight 4 hand steps, `benchmarks/tests` 172 tests.
- Candidate metric: one command prints `chart: airflow 1.22.0 (downloaded)`, `sha256: verified
  (1f7d1dfe…)` and `AIRFLOW_CHART_TGZ=<path>` (live index 157,063 bytes, tarball 291,304 bytes);
  second run `(present)` rc 0, `--check` rc 0 present / rc 1 absent, `--version 9.9.9` rc 2;
  `benchmarks/tests` 181 tests (3 skipped, +9), `FetchAirflowChartTests` 9; frozen metrics unchanged
  (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 181 tests in 7.895s OK
  (skipped=3)`; `-k FetchAirflowChartTests` -> `Ran 9 tests in 0.071s OK`; `cargo fmt --all --
  --check` exit 0 locally; PR #63 CI on `29eec94` (fmt, clippy, test; test on PostgreSQL;
  cargo-deny; tooling unit tests; Airflow 3.1.7 imports the benchmark DAGs; single-host smoke):
  all six `success`.
- Decision: accepted (the chart pre-flight of the kind round is one checked command, version read
  from the repo's own pin and digest verified before use; no product code, no release).
- Lesson: an infrastructure step the next round cannot run without belongs in the repo as a checked
  command — pin-derived version, index digest, verify before use, leave nothing on disk on refusal.
- Next: RSI-021 — re-rank first; the only remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not
  start: `fetch_airflow_chart.py` -> `rerun_plan.py` -> run on the node -> copy back ->
  `round_overlay.py --check`. B01 stays blocked behind criterion 3.
## RSI-021 — 2026-12-31 — V01 the kind re-run command carries the pre-fetched Airflow chart (bench tooling + docs)
- Problem: the re-run command `rerun_plan.py` (RSI-017) prints for a kind cell that installs the Airflow
  chart (`airflow-k8s`, `airflow-multi`) carried no `AIRFLOW_CHART_TGZ=`, so a node running it as printed
  made `helm upgrade --install airflow apache-airflow/airflow --version 1.22.0` fetch the chart from
  archive.apache.org at run time — the under-5-minute stall RSI-020 pre-fetches around — and the plan
  never named the chart step (probe: plan output `grep -c chart` 0, `--json` keys without any chart key).
- Change: `benchmarks/scripts/rerun_plan.py` — `needs_chart()` (kind `airflow-k8s`/`airflow-multi`),
  `chart_pin()` (reads `run_suite.sh` `AIRFLOW_CHART_VERSION` through `fetch_airflow_chart.pinned_version`),
  `chart_tarball()`, `--chart-tgz <host path>` and `--run-suite` flags, `chart_version`/`chart_tgz` in the
  plan entry, `AIRFLOW_CHART_TGZ=<path>` prefix on the command, refusal by name of a tarball that is not
  the pinned `airflow-<version>.tgz`, and a `# chart:` pre-fetch hint line when no chart is given;
  `RerunPlanTests` +5 tests (11); `benchmarks/README.md` rerun_plan paragraph. No `.rs` file touched.
- Baseline metric: 0 of the printed commands carried `AIRFLOW_CHART_TGZ=`; plan JSON keys
  `['command','engine','minutes','pipelines','profile','rate','repeats','replaces','runs','workload']`;
  `benchmarks/tests` 181 tests.
- Candidate metric: kind w5 `airflow-k8s` plan with `--chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`
  prints `AIRFLOW_CHART_TGZ=/mnt/d/rfbench/charts/airflow-1.22.0.tgz bash benchmarks/scripts/run_suite.sh
  --no-build --profile kind ...`, JSON `chart_version` `1.22.0` and `chart_tgz`; without `--chart-tgz` the
  hint names `fetch_airflow_chart.py` and `--chart-tgz`; `airflow-1.20.0.tgz` refused rc 2; a kind
  `rustflow-k8s` and a single-host cell never carry the prefix; `benchmarks/tests` 186 tests (3 skipped, +5),
  `RerunPlanTests` 11; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`,
  `benchmark_result_sets 5`).
- Gates: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 186 tests in 8.227s OK (skipped=3)`;
  `-k RerunPlanTests` -> `Ran 11 tests in 0.329s OK`; `cargo fmt --all -- --check` exit 0 locally (no `.rs`
  change); PR #64 CI on `01960e5`: 6/6 `success` (fmt, clippy, test; test on PostgreSQL; cargo-deny; tooling unit tests; Airflow 3.1.7 imports the benchmark DAGs; single-host smoke).
- Decision: accepted (the printed plan is the whole command the node runs, chart included, with the
  chart version read from the repo's own pin and a wrong-version tarball refused; no product code, no release).
- Lesson: a printed command is only a hand-off when it carries every input the host cannot fetch itself —
  when an earlier unit makes an input pre-fetched (`fetch_airflow_chart.py`), the command another unit
  prints has to name that input, prefix it and refuse the wrong version instead of letting the host retry
  the fetch it cannot do. Evidence: RSI-021, `--chart-tgz` in `benchmarks/scripts/rerun_plan.py`,
  `RerunPlanTests`.
- Next: RSI-022 — re-rank first; the only remaining validation slice is the three `w5_cron_fleet`
  `airflow-k8s` kind repeats on the `RFBench` node (B12), a main-session job this loop must not start:
  `fetch_airflow_chart.py` -> `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz` -> run on
  the node -> copy back -> `round_overlay.py --check`. B01 stays blocked behind criterion 3.

## RSI-022 — 2026-12-31 — V01 the RFBench node cannot run the B12 re-run as handed off (observation, docs only)
- Problem + evidence: read-only recon of the `RFBench` WSL2 distro on `desktop-vqjkhuo` over ssh (`wsl -d RFBench -e bash -s`) found three harness copies, all predating the RSI-011 drain fix: `/opt/rfbench/rustflow` (git checkout `bed8b18`, 2026-12-29, branch `fix/rfbench-kind-chart-fetch`, clean, `origin` = `/mnt/d/rfbench/rf-main.bundle` whose main is `816ad82`), `/opt/rfbench/rf-main` (2026-12-20) and `/opt/rfbench/rustflow-old-63319a5e` (the 2026-12-21 round commit). `grep -c close_cron_window` in `driver.py` is 0 and `grep -c post_window` in `summarize.py` is 0 in all three; the checkout has none of `rerun_plan.py`, `fetch_airflow_chart.py`, `criterion3_gate.py`, `round_overlay.py` (its `run_suite.sh` carries `AIRFLOW_CHART_TGZ` 4 times from `bed8b18`). So the command the RSI-021 handoff prints dies on `rerun_plan.py` on the node, and even past that the pre-fix `driver.py` would pause before drain and stall the same three repeats.
- Hypothesis (E-022): the node can run the handoff command as printed, with a harness copy carrying RSI-011 and the RSI-013..021 tooling.
- Baseline / candidate metric: n/a — no repo code changed; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `test_files 104`, `crates 10`, `specs_total 32`, `adrs 40`, `provenance_pending 0`, `benchmark_result_sets 5`).
- Verified on the node so the fix is one command: `git ls-remote https://github.com/wcr2000/rust-flow.git refs/heads/main` -> `2d623a686003ca56f323da1d370b50ef4d07eba1` rc 0 (anonymous, public repo), the API answers 200, `bed8b18` is an ancestor of main and the worktree is clean, and the staged chart `D:/rfbench/charts/airflow-1.22.0.tgz` (291,304 bytes) has sha256 `1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6` = the pinned digest. Fix (main session, on the node): `cd /opt/rfbench/rustflow && git fetch https://github.com/wcr2000/rust-flow.git main && git checkout -B b12-kind-w5 FETCH_HEAD`.
- Regression / security: no `.rs`, workflow, gate or test file touched; no token used on the node (public repo, anonymous read); the node's containers and distro state were not changed (the recon only read files and ran `git log`/`git ls-remote`/`certutil`); `python3 -m unittest discover -s benchmarks/tests` and `python3 scripts/spec_test_trace.py --check` unchanged.
- Decision: accepted as an observation-only unit (state files + an issue #24 checkpoint comment; no release).
- Lesson: see `RSI_MEMORY.md` (RSI-022).
- Next: RSI-023 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node: move the harness to main (`git fetch` + `checkout`), run `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz` from that checkout, copy the results back, then `round_overlay.py --check`. B01 stays blocked behind criterion 3.

## RSI-023 — 2026-12-31 — V01 a read-only host pre-flight for the B12 kind re-run
- Problem + evidence: RSI-022 found the `RFBench` node's three harness copies all predate the RSI-011 drain fix and carry none of the RSI-013..021 tooling, so the B12 handoff command dies there; the check itself was six hand commands over ssh (`grep` the markers, `ls benchmarks/scripts`, the chart digest, the checkout's git state) and still did not say whether the node's tools, images or exec bits held.
- Hypothesis (E-023): one read-only command on the host reproduces the RSI-022 finding on the node's current checkout, reads READY on a checkout that carries the fix and the chart, and refuses each single missing piece by name.
- Change: `benchmarks/scripts/node_preflight.py` — `check()` runs 17 read-only checks (`MARKERS` for `driver.py` `close_cron_window` and `summarize.py` `post_window`, `REQUIRED_FILES` for the tooling, `EXECUTABLES`, `TOOLS`, `IMAGES`, `_chart_result` for the pinned chart tarball of an `airflow-k8s`/`airflow-multi` cell), `render()` prints `READY` or `NOT READY` with a fix per gap, `--checkout`/`--chart`/`--engine`/`--json`, exit 0/1; 10 `NodePreflightTests`; `benchmarks/README.md` script line + pre-flight paragraph. No `.rs` file touched.
- Baseline / candidate metric: no command answers "can this host run the printed re-run" (six hand checks over ssh); `benchmarks/tests` 186. Candidate: one command, 17 checks, exit 0/1; `benchmarks/tests` 196 (3 skipped, +10).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 196 tests in 8.975s OK (skipped=3)`; `-k NodePreflightTests` -> `Ran 10 tests in 0.251s OK`; local probe on this checkout: harness checks pass, 6 of 17 fail only on `docker`/`kind`/`helm` and both images (no Docker/WSL on this host); real read-only probe on the `RFBench` node over ssh (script piped to `/tmp/rf-preflight`, removed in the same command): `NOT READY: 6 of 17 checks failed — /opt/rfbench/rustflow cannot run the airflow-k8s kind re-run as printed`, naming `driver.py` (no `close_cron_window`), `summarize.py` (no `post_window`) and the missing `rerun_plan.py`/`criterion3_gate.py`/`round_overlay.py`/`fetch_airflow_chart.py`, while the other 11 checks passed (chart `airflow-1.22.0.tgz` staged, `run_suite.sh`/`env_manifest.sh` executable, `docker`/`kind`/`helm`/`kubectl` on PATH, both images present); frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Regression / security: no `.rs` file touched (`cargo fmt --all -- --check` exit 0); the script makes no network call, uses no token and changes nothing on the host; the piped node copy lived in `/tmp/rf-preflight` and was removed in the same command; no test expectation, workflow or criterion edited.
- Decision: accepted; PR #66 CI 6/6 `success` on `e7cfbce` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-023).
- Next: RSI-024 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node: refresh the checkout to main, run `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`. B01 stays blocked behind criterion 3.

## RSI-024 — 2027-01-01 — V01 the publication summary of a round is generated from its records, gated on criterion 3
- Problem + evidence: the summary the maintainer allows to publish once criterion 3 is met (`docs/sop/BENCHMARK_PROTOCOL.md` Publication template) was assembled by hand from the round's 110 `summary.json` files and README tables (the README quote pooled numbers typed by hand), and nothing in the tree refused to emit a publishable summary for a round that fails criterion 3 (`grep -rln publish benchmarks/scripts` 0). The 2026-12-21 round still reads NOT MET with 3 failing repeats.
- Hypothesis (E-024): `benchmarks/scripts/round_summary.py` builds the protocol summary from the round's recorded files only when the criterion 3 gate reads MET, refuses a NOT MET round with nothing written, and its across-repeat statistics are exact on a fixture.
- Change: `benchmarks/scripts/round_summary.py` — `metric_record()`/`cell_metrics()` (across-repeat median/IQR of the per-repeat p50/p95/p99, pooled n, inclusive linear quartiles, `repeats` counts only repeats that measured the metric), `manifest()` (versions/host/tools/images/chart per profile), `build()` (gate first; returns `publishable: false` with the blockers when NOT MET), `render()` (the protocol template as markdown), `main()` (`--json`, `--out FILE`, `--check`, repeatable `--caveat`), exit 0 / 1 (`--check`) / 2 (refused); 9 `RoundSummaryTests`; `benchmarks/README.md` script line + paragraph. No `.rs` file touched.
- Baseline / candidate metric: no generator (hand-read summary, no refusal); `benchmarks/tests` 196. Candidate: one command, 9 tests, `benchmarks/tests` 205 tests (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 205 tests in 9.152s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 9 tests OK`; real probe on the committed 2026-12-21 round: `refused: … — criterion 3 is NOT MET: 3 repeat(s) failed the correctness gate` rc 2 (`--check` rc 1) with `--out` nothing written; on a temp copy with its three failing repeats flipped to pass (fixture only, not committed): rc 0, 38 cells, 110 repeats, 453 lines, both manifests read, `coverage complete`; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Regression / security: no `.rs`, workflow, gate or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess) and writes nothing unless `--out` on a publishable round; `cargo fmt --all -- --check` unchanged.
- Decision: accepted; PR #67 CI 6/6 `success` on `b7fbdb5` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-024).
- Next: RSI-025 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node: refresh the checkout to main, run `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, then `round_summary.py <out-dir> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-025 — 2027-01-01 — V01 an overlaid round keeps the re-run's own manifest and the summary states it
- Problem + evidence: walking the B12 flow end to end on a fixture of the 2026-12-21 round found that an overlaid copy loses the re-run's environment — `round_overlay.py` copies only the repeat directories (the re-run's `manifest-<profile>.json`, which `run_suite.sh` writes at a results root, is dropped) and `round_summary.py` never read `overlay.json`. Probe: a MET copy whose three kind w5 repeats came from a re-run carrying `manifest-kind.json` (`RFBench dedicated node`, 8 CPUs, collected 2027-01-01T03:00:00Z) was summarised with only the round's manifest (`AMD Ryzen 7 5800X 8-Core Processor (16 CPUs)`, collected 2026-12-21T10:02:52Z) and named no overlay or re-run.
- Hypothesis (E-025): the overlay records the re-run's manifest and the summary prints the overlay and that manifest per profile, so a dedicated-host re-run is never published under the round's host.
- Change: `benchmarks/scripts/round_overlay.py` — `MANIFEST_KEEP`, `rerun_manifests(rerun)` (every `manifest-*.json` at the re-run root, manifest fields + `path`), stored as `rerun_manifests` in `overlay.json` and named in the copy's generated README record (`- Re-run manifest (<profile>): ...`, or `not recorded in the re-run directory`); the copy still holds only the round's manifest. `benchmarks/scripts/round_summary.py` — `overlay_record(root)` (overlay base/re-run dir, replaced repeats per profile, `rerun_manifests`; an unreadable `overlay.json` reads `present but unreadable`), `_manifest_lines()` split out of `_versions_lines()`, `render()` prints `Overlay: N repeat(s) re-run from <dir> (<profile> n) — overlay.json` and per profile `- re-run manifest (N overlaid repeat(s)): ...` + `- re-run repo/host/tools/images/airflow chart:` beside the round's own lines. `benchmarks/README.md` records the contract.
- Baseline / candidate metric: before — `overlay.json` keys `['base', 'criterion_3', 'overlay', 'replaced', 'sources']`, summary names no overlay or re-run, `benchmarks/tests` 205; candidate — `overlay.json` + `rerun_manifests`, summary line `Overlay: 3 repeat(s) re-run from ... (kind 3)` and `- re-run host: ..., RFBench dedicated node (8 CPUs)`, `benchmarks/tests` 211 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 211 tests in 9.903s OK (skipped=3)`; `-k RoundOverlayTests -k RoundSummaryTests` -> `Ran 36 tests OK`; the 6 new tests fail on the pre-change scripts (`FAILED (failures=1, errors=5)`); real probe on the committed 2026-12-21 round + the run_suite-layout re-run fixture: overlay `criterion 3: MET`, copy README `- Re-run manifest (kind): ...`, summary prints the overlay line and the re-run manifest/host/tools beside the round's.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the scripts read the round/re-run directories only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #68 CI 6/6 `success` on `1f81d3f` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-025).
- Next: RSI-026 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node: refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --out <summary.md>` (which now prints the re-run manifest beside the round's). B01 stays blocked behind criterion 3.

## RSI-026 — 2027-01-01 — V01 the publication summary reports the round's recorded memory and CPU
- Problem + evidence: the `BENCHMARK_PROTOCOL.md` "Publication template" asks for "Core vs total memory, task runtime effects, cold or warm" beside the measured values, and every repeat's `summary.json` records `resources` (`components` with `mem_mib` p50/p95/p99, `total_mem_mib`, `total_peak_mib`, `total_cpu_seconds`), but the RSI-024 summary printed none of it (`grep -c 'resources\|total_peak_mib\|cpu_seconds' benchmarks/scripts/round_summary.py` 0) and its raw-data line omitted the repeat logs (`driver.log`, `summary.log`, present in all 110 committed repeats). Probe: the MET copy of the 2026-12-21 round printed 451 lines with no memory or CPU number, while the round README's own definition (peak = median of per-repeat whole-deployment peak MiB [min-max]; CPU-s = median of per-repeat window CPU-seconds) reads 15.0 [8.2-15.7] MiB and 0.78 CPU-s for single-host `w1_sequential` / `rustflow`, and 4,584 MiB peak for kind `w4_short_tasks_load` / `airflow-k8s`.
- Hypothesis (E-026): the summary reads the recorded `resources` per repeat, prints the across-repeat median [min-max] of peak MiB, core deployment memory, total memory and CPU-s per cell, and prints `unmeasured` (never 0) for a cell whose repeats recorded no sample, reproducing the README table's own numbers exactly.
- Change: `benchmarks/scripts/round_summary.py` — `TASK_PODS`/`RESOURCE_FIELDS`, `_spread()`, `repeat_resources()` (one repeat: `peak_mib` = `total_peak_mib`, `cpu_seconds` = `total_cpu_seconds`, `total_mem_p50_mib` = `total_mem_mib.p50`, `core_mem_p50_mib` = that total less the per-task `task-pods` component; absent = None), `cell_resources()` (across-repeat median [min-max] and the count of repeats with a sample), `build()` adds each cell's `resources` and the top-level `unmeasured_resources`, `_resources_line()` renders the cell line or `- resources: unmeasured`, `render()` prints the definitions under the measured-values header, a caveat naming every cell with no resource sample, and the raw-data line names `driver.log` and `summary.log`; 4 `RoundSummaryTests`; `benchmarks/README.md` paragraph. No `.rs` file touched.
- Baseline / candidate metric: before — summary 451 lines with no memory/CPU line, `benchmarks/tests` 211; candidate — summary 491 lines on the MET copy (38 `- resources (repeats N)` lines, header definition, 1 caveat): single-host w1 `rustflow` `peak MiB 15.00 [8.20-15.68], core mem MiB p50 13.97 [6.81-14.80], total mem MiB p50 13.97 [6.81-14.80], CPU-s 0.78 [0.73-0.82]`; kind w4 `airflow-k8s` `peak MiB 4584.00 [3394.00-4622.00], core mem MiB p50 1158.00 [1039.00-1391.00], total mem MiB p50 3017.00 [2067.00-3047.00], CPU-s 1912.85 [710.17-2595.91]`; the 3 kind `rustflow-k8s` cells `- resources: unmeasured` + caveat `unmeasured resources (no repeat recorded a sample): kind/w1_sequential/rustflow-k8s, kind/w2_fanout_static/rustflow-k8s, kind/w3_retry_timeout/rustflow-k8s`; `benchmarks/tests` 215 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 215 tests in 9.793s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 17 tests OK`; with `round_summary.py` stashed the same 4 new tests fail (`FAILED (errors=4)`); real probe on the scratch MET copy of the 2026-12-21 round (never the committed round): rc 0, 491 lines; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess) and writes nothing unless `--out` on a publishable round; files kept CRLF.
- Decision: accepted; PR #69 CI 6/6 `success` on `e77b912` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-026).
- Next: RSI-027 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node: refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --out <summary.md>` (now with the re-run manifest and the recorded memory/CPU). B01 stays blocked behind criterion 3.

## RSI-027 — 2027-01-01 — V01 the publication summary names each cell's reproduction command and a reviewer
- Problem + evidence: `BENCHMARK_PROTOCOL.md` "Publication template" bullet 5 is "Reproduction commands and reviewer." and the `round_summary.py` render (RSI-024..RSI-026) had no section for it (`grep -ci 'reproduc\|reviewer' benchmarks/scripts/round_summary.py` 0): a MET copy of the 2026-12-21 round rendered 491 lines with no `run_suite.sh` command and no reviewer line, although `rerun_plan.py` (RSI-017) already derives the recorded command of any cell from the round's `window.json`.
- Hypothesis (E-027): printing per cell the command `rerun_plan.plan()` derives (or `not derived — <reason>` when the record cannot reproduce the cell) plus a reviewer line (`--reviewer NAME`, `not recorded` otherwise) covers the bullet from recorded files only, with the chart note (RSI-021) for kind chart cells.
- Change: `benchmarks/scripts/round_summary.py` — `rerun_plan` import, `cell_reproduction()` (per cell: `command`, `error`, `chart_version`), `build(root, caveats, reviewer)` gains `reproduction` and `reviewer`, `render()` appends `## Reproduction and reviewer` before `## Raw data`, `--reviewer NAME` CLI flag; 2 `RoundSummaryTests` (`write_window` helper, `test_reproduction_section_derives_each_cells_recorded_command`, `test_reviewer_is_not_recorded_until_named`) + `benchmarks/README.md` paragraph.
- Baseline / candidate metric: before — MET copy summary 491 lines, no reproduction or reviewer section, `benchmarks/tests` 215 (3 skipped); candidate — summary 533 lines: 38 cells all derived (`bash benchmarks/scripts/run_suite.sh ... --results <rerun-dir>`), 14 kind chart cells carry the `AIRFLOW_CHART_TGZ=` note, `- reviewer: not recorded — name the maintainer who reviewed the round before publication (--reviewer NAME)`; with `--reviewer "wcr2000 (maintainer)"` the line reads `- reviewer: wcr2000 (maintainer)`; `benchmarks/tests` 217 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 217 tests in 12.285s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 19 tests OK`; with `round_summary.py` stashed the two new tests fail (`FAILED (errors=2)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): 38 derived / 0 not derived; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #70, CI 6/6 `success` on `72d7323`; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-027).
- Next: RSI-028 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-028 — 2027-01-01 — V01 the publication summary prints the across-repeat min-max of each percentile
- Problem + evidence: `BENCHMARK_PROTOCOL.md` "Run sequence" step 5 asks to "Calculate median, IQR and min/max across repeats" and report sample size and uncertainty; `round_summary.py` `_quartiles()` already records `min`/`max` per percentile in the `--json` record, but `render()` printed only `median [IQR]` on each metric line (`grep -c 'across-repeat min-max'` 0 on the MET copy of the 2026-12-21 round, 533 lines; the resources line was the only min-max in the whole summary).
- Hypothesis (E-028): appending the recorded min and max of the per-repeat percentile values beside the median [IQR] (and naming it in the measured-values header) completes the protocol's third across-repeat statistic from recorded files only, leaving every other rendered line byte-identical and an unmeasured metric `unmeasured`.
- Change: `benchmarks/scripts/round_summary.py` — `_metric_line(name, rec)` factored out of `render()` and appended `; across-repeat min-max: p50 <min>-<max>, ...` for every percentile whose record holds a min and max, measured-values header names it, module docstring paragraph; 2 `RoundSummaryTests` (`test_each_metric_line_prints_the_across_repeat_min_max`, `test_committed_round_metric_min_max_matches_the_recorded_repeats`) + `benchmarks/README.md` paragraph.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 533 lines, 0 metric lines with min-max, `benchmarks/tests` 217 (3 skipped); candidate — 533 lines, 217 metric lines with `; across-repeat min-max: p50 ...` (e.g. single-host `w1_sequential`/`rustflow` `first_task_ms` `p50 70.00 [47.00] ...; across-repeat min-max: p50 22.00-101.00, p95 105.00-204.00, p99 105.00-204.00`; a single-repeat cell reads `p50 14315.80-14315.80`), only the header sentence and the appended suffix differ (0 other lines changed), `benchmarks/tests` 219 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 219 tests in 12.440s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 21 tests OK`; with `round_summary.py` at HEAD the two new tests fail (`FAILED (failures=1, errors=1)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 533 lines, 217 min-max lines; `python3 scripts/spec_test_trace.py --check` rc 0; frozen metrics unchanged (`rust_loc 60806`, `test_fns 835`, `adrs 40`, `benchmark_result_sets 5`).
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched (the existing metric-line assertion still matches verbatim); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #71, CI 6/6 `success` on `16f9448`; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-028).
- Next: RSI-029 — re-rank first; the only remaining validation slice is B12/B23 on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.
## RSI-029 — 2027-01-01 — V01 the publication summary reports the round's recorded cold/warm start (B02)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 4 asks for "Core vs total memory, task runtime effects, cold vs warm"; RSI-026 rendered the memory half and the cold vs warm half was never read, although the 2026-12-21 round records a B02 sweep for all six profile/engine pairs (`<profile>/raw/B02/<engine>/summary.json`: `cold_elapsed_ms` p50 708.54 ms for single-host `rustflow`, `warm_elapsed_ms` 938.89, `warm_stop_ms` 639.86, `warm_start_to_ready_ms` 296.58 = the round README's B02 table) — the MET copy summary was 533 lines with `grep -ci 'cold\|warm'` 0.
- Hypothesis (E-029): reading each engine's recorded B02 summary and rendering one line per profile/engine pair (cold/warm ok of rows, state retained, elapsed/stop/start-to-ready p50 [min-max] ms with n, B02 correctness) completes the template's cold vs warm bullet from recorded files only, leaving every other rendered line unchanged; a round with no B02 file reads `not recorded` instead of zeros.
- Change: `benchmarks/scripts/round_summary.py` — `_dist()` normalises a recorded distribution, `b02_cell()`/`b02_records()` read `<profile>/raw/B02/<engine>/summary.json` for every cell pair and put `cold_warm` into the `--json` record, `_dist_text()`/`_cold_warm_line()`/`_cold_warm_lines()` render the `## Cold and warm start (B02)` section after Correctness (stop/start-to-ready only where the engine recorded them), module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (fixture B02 writer, not-recorded round, committed-round README numbers); `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 533 lines, 0 lines mention cold or warm, `benchmarks/tests` 219 (3 skipped); candidate — 542 lines, 6 pair lines equal to the round README B02 table (single host `rustflow`: cold 10/10 ok, elapsed p50 `708.54` [683.49-737.64] ms (n 10); warm 10/10 ok, state retained 10/10, elapsed `938.89` [829.83-1013.32], stop `639.86` [551.74-711.25], start-to-ready `296.58` [278.09-323.41] ms), the other 533 lines byte-identical, `benchmarks/tests` 222 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 222 tests in 12.829s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 24 tests OK`; with `round_summary.py` at HEAD the 3 new tests fail (`FAILED (errors=3)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 533 -> 542 lines, `diff` shows additions only; `python3 scripts/spec_test_trace.py --check` rc 0; PR #72 CI c3d278b.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched (the existing summary assertions still pass unchanged); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #72, CI c3d278b; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-029).
- Next: RSI-030 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-030 — 2027-01-01 — V01 the publication summary names the round's recorded unsupported cases (N/A)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 3 asks for "Correctness and failure results, unsupported cases, caveats"; RSI-024 rendered correctness and caveats, and the 2026-12-21 round records two kind cells as N/A notes beside a repeat directory (`run_suite.sh` writes `na.txt` where the driver refused a cell as not supported and skips it: `kind/raw/measured/w2_fanout_mapped/rustflow-k8s/repeat-00/na.txt` `N/A: w2_fanout_mapped is not_supported_until RF-117 (#29), RF-111 (#23), RF-112 (#24)`; `kind/raw/measured/w6_notify_branches/rustflow-k8s/repeat-00/na.txt` `N/A: w6_notify_branches is not_supported_until RF-112 (#24)`), yet the MET copy summary was 542 lines with `grep -ci 'unsupported\|N/A'` 0.
- Hypothesis (E-030): reading every non-empty `na.txt` under the measured tree and printing its recorded note under `## Correctness` names the unsupported cases from recorded files only, leaving every other rendered line unchanged; a round with none reads `none recorded` and an empty file is not a record.
- Change: `benchmarks/scripts/round_summary.py` — `UNSUPPORTED_FILE`, `unsupported_cases()` (walks `<profile>/raw/measured*/<workload>/<engine>/repeat-NN/na.txt`, normalises the note to one line), `_unsupported_lines()` rendered in the Correctness section, `unsupported` in the `--json` record, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (fixture note + empty file, none-recorded round, committed-round notes); `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 542 lines, 0 lines naming unsupported/N/A, `benchmarks/tests` 222 (3 skipped); candidate — 545 lines, `- unsupported cases (N/A): 2 recorded — a cell the driver refused as not supported, never a measured cell` plus `  - kind/w2_fanout_mapped/rustflow-k8s/repeat-00: N/A: w2_fanout_mapped is not_supported_until RF-117 (#29), RF-111 (#23), RF-112 (#24)` and `  - kind/w6_notify_branches/rustflow-k8s/repeat-00: N/A: w6_notify_branches is not_supported_until RF-112 (#24)`, every other line unchanged, `benchmarks/tests` 225 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 225 tests in 13.096s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 27 tests in 4.266s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`FAILED (errors=3)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 542 -> 545 lines, `diff` adds the three lines only; `python3 scripts/spec_test_trace.py --check` rc 0; PR #73 CI 6/6 `success` on `0832246` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`).
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched (existing summary assertions pass unchanged); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #73, CI 6/6 `success` on `0832246`; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-030).
- Next: RSI-031 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-031 — 2027-01-02 — V01 the publication summary reports the round's recorded idle baseline (B01)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 4 asks for "Core vs total memory, task runtime effects, cold vs warm"; RSI-026 rendered the per-cell resources line and RSI-029 the B02 cold/warm half, while the 2026-12-21 round records a 600 s idle sweep (B01) for all six profile/engine pairs — `<profile>/raw/B01/<engine>/summary.json` holds `core_rss_mib`/`total_mem_mib` (p50/p95/min/max, n), `startup_ms`, `startup_ready_ms`, `health_checks`, `last_components` and a correctness verdict — and the MET copy summary had 0 lines mentioning idle or B01 (`grep -ci 'idle\|B01'` 0 of 545 lines), although the round README's B01 table quotes those recorded distributions.
- Hypothesis (E-031): reading each engine's recorded B01 summary and rendering one line per profile/engine pair (idle seconds at the interval and samples, core RSS and total memory p50 [min-max] MiB with n, startup and start-to-ready ms, health ok/checked, last components, B01 correctness) completes the template's core-vs-total memory evidence from recorded files only, leaving every other rendered line unchanged; a pair without the file reads `not recorded` and a round with none prints one not-recorded line, never zeros.
- Change: `benchmarks/scripts/round_summary.py` — `B01_DIR`, `b01_cell()`/`b01_records()` read `<profile>/raw/B01/<engine>/summary.json` for every cell pair (`idle` in the `--json` record), `_mib_text()`/`_idle_line()`/`_idle_lines()` render `## Idle baseline (B01)` after the cold/warm section, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (fixture summary, none-recorded round, committed-round table); `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 545 lines, 0 lines mentioning idle/B01, `benchmarks/tests` 225 (3 skipped); candidate — 554 lines, 6 pair lines equal to the round README's B01 table (single host `rustflow`: idle 600.00 s at 1.00 s intervals (600 samples), core RSS p50 6.19 [6.19-6.19] MiB (n 600), total mem p50 9.30 [9.04-9.77] MiB (n 600), startup 845.35 ms, start-to-ready 145.69 ms, health 10/10 ok, components rustflow 9.53, correctness pass; kind `airflow-k8s` 40 samples at 15 s, core RSS 1003.00 [925.00-1069.00], total 1054.00 [975.00-1120.00] MiB, health 9/9 ok), every other line unchanged, `benchmarks/tests` 228 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 228 tests in 14.398s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 30 tests in 4.998s OK`; with `round_summary.py` at HEAD the new tests fail (`FAILED (errors=2)` on the two filtered, the committed-round test also errors on the missing `b01_cell`); `cargo fmt --all -- --check` rc 0; real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 545 -> 554 lines, `diff` adds the nine lines only; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched (existing summary assertions pass unchanged); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #74, CI 6/6 `success` on `c8b591a` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-031).
- Next: RSI-032 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-032 — 2027-01-02 — V01 the publication summary states the measurement scope of every cell it reports (B33)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 1 asks for the workload ("Engine versions, profile, hardware, workload, durability and logs") and forbids any marketing claim beyond measured scope; RSI-024..RSI-031 rendered versions/hardware/logs, resources, measurements, cold/warm and the idle sweep, but a measured cell was named only by its workload id — the 2026-12-21 round records each cell's measured scope in `window.json` (`kind`, `pipelines`, `minutes`, `rate_per_minute`) beside `summary.json` `runs_triggered`, and its two `w1_sequential` cells differ: kind `airflow-k8s` recorded `pipelines: ["w1_seq_d100ms"]` / `runs_triggered` 1 while single-host `rustflow` recorded `["w1_seq_d100ms", "w1_seq_d1s"]` / 2. The MET copy summary (554 lines) had 0 `- workload:` lines and its 38 pipeline-name lines were all reproduction commands, so both cells read as the same `w1_sequential` heading.
- Hypothesis (E-032): reading each cell's recorded window files through `rerun_plan.plan()` (the derivation the re-run command already uses) and rendering one `- workload:` line as the first line of every cell block (arrival kind; pipelines, compacted to `N (<first> … <last>)` above 4; window minutes and arrival rate where timed; runs per pipeline where run-counted) states the measured scope from recorded files only, leaves every other rendered line unchanged, reads `not recorded — <reason>` for a cell the record cannot describe (never a guessed scope, never zeros), and adds `workload_scope` to the `--json` cells.
- Change: `benchmarks/scripts/round_summary.py` — `MAX_LISTED_PIPELINES`, `cell_workload()` (via `rerun_plan.plan()`/`select()` for pipelines, minutes, rate, runs plus the repeats' `window.json` kind), `_workload_line()`/`_num_text()`, `workload_scope` in each cell of the `--json` record, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (`test_each_cell_names_its_recorded_workload_scope`, `test_a_cell_without_a_recorded_window_says_workload_not_recorded`, `test_committed_round_workload_scope_matches_the_recorded_window`) and one existing expectation updated for the new line (`test_a_repeat_without_metrics_ms_renders_none_recorded`); `benchmarks/README.md` paragraph; `docs/rsi/RSI_{BACKLOG,EXPERIMENTS,STATE,MEMORY,CHANGELOG}.md`.
- Baseline / candidate metric: before — MET copy of the 2026-12-21 round 554 lines, 0 `- workload:` lines, `benchmarks/tests` 228 (3 skipped); candidate — 592 lines (38 `- workload:` lines, `diff` removes none), kind `w1_sequential`/`airflow-k8s` `- workload: serial; pipelines w1_seq_d100ms; 1 run per pipeline` against single-host `w1_sequential`/`rustflow` `- workload: serial; pipelines w1_seq_d100ms, w1_seq_d1s; 2 runs per pipeline`, kind `w4_short_tasks_load`/`airflow-k8s` `- workload: poisson; pipelines 20 (w4_p01_d3s … w4_p20_d3s); window 1 min; rate 30/min`, kind `w5_cron_fleet`/`rustflow-k8s` `- workload: cron; pipelines 20 (w5_m01 … w5_f10); window 2 min`, `--json` 38/38 cells `workload_scope.recorded` true (26 run-counted, 12 timed), `benchmarks/tests` 231 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 231 tests in 16.335s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 33 tests OK`; real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 554 -> 592 lines, `diff` adds the 38 lines only; `--json` probe lists 38 recorded cells with `workload_scope`.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation weakened (one text-order assertion updated for the added line, stated above); the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #75, CI 6/6 `success` on `a2628e7` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-032).
- Next: RSI-033 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.


## RSI-033 — 2027-01-02 — V01 the publication summary reports each cell's recorded task runtime effects (B34)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 4 asks for "task runtime effects" and bullet 3 for "Correctness and failure results"; the 2026-12-21 round records per repeat `attempts`, `effects`, `correctness.failed_attempts` (+ `failures_expected_by_design`), `runs_triggered`, `runs_seen`, `run_states`, and the round README's correctness tables quote them (single-host `w1_sequential` 400 attempts / 400 effects per engine; kind `w5_cron_fleet`/`airflow-k8s` attempts 210, effects 210, run states running 113 + success 7), yet the MET copy summary (592 lines) had `grep -c '^- effects'` 0 and no per-cell attempt or effect count.
- Hypothesis (E-033): reading each repeat's recorded counters and printing one line per cell under `## Correctness` states the template's task runtime effects from recorded files only, leaves every other rendered line unchanged, reads `not recorded — ...` for a cell whose repeats recorded none (never zeros), says `(recorded in N of M repeats)` for a partial record and adds `effects` to the `--json` cells.
- Change: `benchmarks/scripts/round_summary.py` — `EFFECT_COUNTS`, `cell_effects()`, `_failed_text()`/`_effects_line()`/`_effects_lines()`, `effects` in each `--json` cell, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests`; `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 592 lines, 0 per-cell attempt/effect counts, `benchmarks/tests` 231 (3 skipped); candidate — 631 lines (1 effects header + 38 cell lines, none removed), lines equal to the round README's correctness tables, `benchmarks/tests` 234 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 234 tests in 17.190s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 36 tests in 8.558s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`FAILED (errors=3)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 592 -> 631 lines, `diff` adds 39 lines and removes none; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #76, CI 6/6 `success` on `00e2d87` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-033).
- Next: RSI-034 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.


## RSI-034 — 2027-01-02 — V01 the publication summary reports each cell's recorded cron window drain (B35)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` publication template bullet 3 asks for "Correctness and failure results"; criterion 3 hinges on the cron windows draining (the three 2026-12-21 kind `w5_cron_fleet`/`airflow-k8s` repeats failed because they did not, ADR-041), the round README's w5 details quote the recorded drain (`drained = true`, `still_pending = 0`, waited 342-395 ms Airflow / 1,002 ms RustFlow), and each cron repeat's `window.json` records a `drain` (`drained`, `waited_ms`, `still_pending`) — 18 repeats of the 6 w5 cells on the 2026-12-21 round: kind `airflow-k8s` `drained: false`, `still_pending` 38/35/40, waited 3,600,761/3,602,086/3,600,394 ms; single-host `rustflow` 3/3 drained, waited 1002 ms each — yet the MET copy summary (631 lines) says nothing about whether any window drained (`grep -c drain benchmarks/scripts/round_summary.py` 0).
- Hypothesis (E-034): reading each repeat's recorded `window.json` `drain` and printing one line per cell that recorded one under `## Correctness` states the cron drain outcome from recorded files only, leaves every other rendered line unchanged, omits a cell that recorded none (a round with none reads `not recorded — ...`), says `(recorded in N of M repeats)` for a partial record and adds `drain` to the `--json` cells.
- Change: `benchmarks/scripts/round_summary.py` — `DRAIN_FIELDS`, `cell_drain()`, `_drain_line()`/`_drain_lines()`, `drain` in each `--json` cell, module docstring; `benchmarks/tests/test_bench.py` 3 new `RoundSummaryTests` (`test_each_cell_reports_its_recorded_cron_window_drain`, `test_a_round_without_drain_records_says_not_recorded`, `test_committed_round_cron_drain_matches_the_recorded_window`); `benchmarks/README.md` paragraph; `docs/rsi/RSI_{BACKLOG,EXPERIMENTS,STATE,MEMORY,CHANGELOG}.md`.
- Baseline / candidate metric: before — 2026-12-21 MET copy 631 lines, 0 drain lines, `grep -c drain benchmarks/scripts/round_summary.py` 0, `benchmarks/tests` 234 (3 skipped); candidate — 638 lines (1 drain header + 6 per-cell lines, none removed), each line equal to its repeats' recorded `window.json` drain (base round: kind `w5_cron_fleet`/`airflow-k8s` `0/3 repeats drained; waited ms p50 3600761.00 [3600394.00-3602086.00]; still pending 113`, single-host `w5_cron_fleet`/`rustflow` `3/3 repeats drained; waited ms p50 1002.00 [1002.00-1002.00]; still pending 0`, single-host `w5_cron_fleet`/`airflow-local` `p50 371.00 [342.00-372.00]`), `--json` 38/38 cells carry `drain`, `benchmarks/tests` 237 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 237 tests in 17.647s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 39 tests in 8.968s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`FAILED (errors=3)`); real probe on a consistent MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 631 -> 638 lines, `diff` adds 7 lines and removes none; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #77, CI 6/6 `success` on `3c559f6` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-034).
- Next: RSI-035 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-035 — 2027-01-02 — V01 the publication summary reports each manifest's recorded host limits (B36)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` asks to record "storage/fs, container/cgroup limits, ... power settings" and its publication template's first bullet asks for "Engine versions, profile, hardware, ...". `benchmarks/scripts/env_manifest.sh` records three host limits per manifest (`host.cpu_governor`, `host.cgroup`, `host.fs_of_tmp`; lines 40-42), both 2026-12-21 manifests hold them (`cpu_governor` `cat: /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor: No such file or directory`, `cgroup` `cgroup2fs`, `fs_of_tmp` the `/dev/sdf ext4 ... /` row), yet `round_summary.py` `_manifest_lines()` printed only os, kernel, cpu_model, cpus_online and mem_total (`grep -c 'cpu_governor\|cgroup\|fs_of_tmp' benchmarks/scripts/round_summary.py` 0) and the 2026-12-21 MET copy summary (638 lines) named none of them.
- Hypothesis (E-035): printing each manifest's recorded power governor, cgroup and tmp filesystem as one `- host limits:` line after the `- host:` line states the recorded hardware limits from recorded files only, omits a field the manifest did not record (never invented, never zeros) and prints no line for a manifest that recorded none; every other rendered line stays unchanged.
- Change: `benchmarks/scripts/round_summary.py` — `HOST_LIMIT_FIELDS`, `_limit_text()` (one line; a `df -T` record keeps its data row), `host_limits()`, `_host_limits_line()`, call in `_manifest_lines()` after the `- host:` line (so the overlay's re-run manifest prints it too via the `- re-run ` prefix), module docstring; `benchmarks/tests/test_bench.py` `write_manifest(limits=None)` plus 3 new `RoundSummaryTests`; `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 638 lines, 0 host-limit lines, `benchmarks/tests` 237 (3 skipped); candidate — 640 lines (one `- host limits:` line per profile manifest, the 638 existing lines unchanged), `benchmarks/tests` 240 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 240 tests in 18.226s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 42 tests in 9.367s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`Ran 3 tests ... FAILED (failures=1, errors=2)`); real probe on the scratch MET copy of the 2026-12-21 round (never committed, base round untouched): rc 0, 638 -> 640 lines, `diff` adds 2 lines and removes none; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #78, CI 6/6 `success` on `0190839` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-035).
- Next: RSI-036 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-036 — 2027-01-02 — V01 the publication summary reports each cell's recorded window-scoped runs (B37)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` asks for "Correctness and failure results" and "No marketing claim beyond measured scope"; every repeat's `summary.json` records `pre_window_runs` beside `attempts` and, since RSI-012, `post_window_runs`/`post_window_attempts`; the 2026-12-21 round README's w5 details say "Airflow books pre-window catch-up runs — 20 per repeat on airflow-local and airflow-celery, 0 on RustFlow (`pre_window_runs`); they are counted for correctness and excluded from latency" — yet the effects lines (RSI-033) printed `attempts 360` beside `runs seen 120` for those cells unexplained and `round_summary.py` rendered none of the counters (`grep -c 'pre_window\|post_window' benchmarks/scripts/round_summary.py` 0 on the MET copy that produced 640 lines; the 4 Airflow w5 cells record 20 per repeat = 60 per cell, the RustFlow w5 cells 0).
- Hypothesis (E-036): summing the recorded pre-/post-window counters per cell over the repeats that recorded them and printing one pre-window line (cells that booked runs plus `0 in the other N recorded cell(s)`) and a post-window line only where a repeat recorded a nonzero count explains the attempts/runs gap from recorded files only, adds one line to the 2026-12-21 copy and leaves every existing line unchanged.
- Change: `benchmarks/scripts/round_summary.py` — `cell_effects()` window-scope counters (`pre_window_runs`, `pre_window_recorded`, `post_window_runs`, `post_window_attempts`, `post_window_recorded`; ints only), `_window_scope_lines()`, call in `render()` after `_effects_lines()`; 3 new `RoundSummaryTests`; `benchmarks/README.md` paragraph; `docs/rsi/` rows.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 640 lines, 0 window-scope lines, `benchmarks/tests` 240 (3 skipped); candidate — 641 lines (one pre-window line, the 640 existing lines unchanged), `benchmarks/tests` 243 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 243 tests in 18.930s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 45 tests in 9.921s OK`; with `round_summary.py` at HEAD the 3 new tests fail (`errors=2`, `errors=1`); MET copy probe rc 0, 640 -> 641 lines, `diff` adds one line and removes none; `python3 scripts/spec_test_trace.py --check` rc 0.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #79, CI 6/6 `success` on `4822d56` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-036).
- Next: RSI-037 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <name> --out <summary.md>`. B01 stays blocked behind criterion 3.

## RSI-037 — 2027-01-02 — V01 the benchmark manifest records the durability and auth configuration (B38)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` "Publication template" bullet 1 asks for "Engine versions, profile, hardware, workload, durability and logs" and "No claiming an advantage based simply on disabling durability/auth"; the 2026-12-21 manifests record `profile`, `collected_utc`, `host`, `tools`, `repo`, `images` and `airflow_chart_version` and nothing about the store or the auth, so the next round's publication summary could not state the durability item, and a manifest cannot be re-recorded after its round.
- Hypothesis (E-037): recording the harness's durability/auth settings in `env_manifest.sh` and printing them as one `- durability:` line per manifest fills the template's last unstated item from recorded files only; a round that predates the block stays unchanged.
- Change: `benchmarks/scripts/env_manifest.sh` — new `durability` block (`rustflow_store`, `rustflow_auth`, `airflow_metadata_db`, `airflow_auth`, from this tree's config); `benchmarks/scripts/round_summary.py` — `DURABILITY_FIELDS`, `durability()`, `_durability_line()`, appended by `_manifest_lines()` after `- airflow chart:`, `MANIFEST_KEEP` gains `durability` and `manifest()` reuses it; `benchmarks/scripts/round_overlay.py` `MANIFEST_KEEP` gains `durability`; `benchmarks/README.md` paragraph; 4 new `RoundSummaryTests` in `benchmarks/tests/test_bench.py`.
- Baseline / candidate metric: before — 2026-12-21 MET copy summary 641 lines, manifests 0 durability keys, `benchmarks/tests` 243 (3 skipped); candidate — 641 lines unchanged for the committed manifests, 643 lines on a MET copy whose manifests carry the block, `benchmarks/tests` 247 (3 skipped).
- Verified: `python3 -m unittest discover -s benchmarks/tests` -> `Ran 247 tests in 19.718s OK (skipped=3)`; `-k RoundSummaryTests` -> `Ran 49 tests in 11.110s OK`; with `round_summary.py` at HEAD the 3 renderer tests fail (`errors=2`, `failures=1`); `bash -n benchmarks/scripts/env_manifest.sh` clean, both profiles print the block; scratch MET copy probe 641 lines (`diff` only the reviewer line), block-injected copy 643 lines with `--json` `versions.<profile>.durability`.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; scripts read the round directory only; files kept CRLF.
- Decision: accepted; PR #80, CI 6/6 `success` on `76f66cc` (`fmt, clippy, test`, `test on PostgreSQL`, `cargo-deny`, `tooling unit tests`, `Airflow 3.1.7 imports the benchmark DAGs`, `single-host smoke (RustFlow, Airflow Local and Celery)`); no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-037).
- Next: RSI-038 — re-rank first; parity is empty and the backlog is drained except B01/B12/B23, blocked on the `RFBench` node (a main-session job this loop must not start): refresh the checkout to main, `node_preflight.py` (expect READY), `rerun_plan.py --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz`, run the printed command with `--results /mnt/d/rfbench/results/b12-kind-w5`, copy back, `round_overlay.py --check`, `round_summary.py <out-dir> --reviewer <maintainer> --caveat ... --out <summary.md>`.

## RSI-038 — 2027-01-02 — V01 the publication summary states each cell's repeat count against the protocol minimum (B39)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` "Run sequence" step 3 and `PLAN.md` Procedure step 3 require at least 5 independent repeats per scenario/config (10 preferred), and the publication template ends "No marketing claim beyond measured scope"; the 2026-12-21 round's 38 cells hold 13 at 1 repeat, 14 at 3 and 11 at 5 (27 of 38 below the minimum, 0 at 10) yet `round_summary.py` compared no cell against it while a 3-repeat round reads criterion 3 MET.
- Hypothesis (E-038): rendering each cell's scored repeat count against the protocol minimum makes the shortfall explicit from recorded files only, with no gate change.
- Change: `benchmarks/scripts/round_summary.py` — `PROTOCOL_MIN_REPEATS`, `PROTOCOL_PREFERRED_REPEATS`, `repeat_minimum()`, `_repeat_min_lines()`, block rendered after the scope, `repeat_minimum` in `--json`; `benchmarks/README.md` paragraph; 4 new `RoundSummaryTests` in `benchmarks/tests/test_bench.py` (`met_round` gains `repeats`/`w3_repeats`).
- Baseline / candidate metric: before — 641 lines on the 2026-12-21 MET copy, `benchmarks/tests` 247 (3 skipped); candidate — 672 lines (27 below-minimum cell lines), 251 tests (3 skipped).
- Verified: the 4 new tests fail with `round_summary.py` at HEAD (`errors=4`); after the change `-k protocol_minimum` 3 OK, `-k committed_round_repeat_counts` 1 OK, `-k RoundSummaryTests` 53 OK, full `benchmarks/tests` `Ran 251 tests in 20.495s OK (skipped=3)`; scratch MET copy probe rc 0, 672 lines.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; criterion 3 unchanged; reads the round directory only; files kept CRLF.
- Decision: accepted; PR #81, CI 6/6 success on head `abf3b3d`; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-038).
- Next: RSI-039 — re-rank first; the backlog is drained except B01/B12/B23/B40: B12/B23 are blocked on the `RFBench` node (a main-session job) and B40 is the maintainer decision RSI-038 exposed (full dedicated-host round at >= 5 repeats per cell vs a reduced-repeat round published with the recorded shortfall as a caveat); B01 stays blocked behind criterion 3 and B40.

## RSI-039 — 2027-01-02 — V01 the repeat plan costs the repeats a round is missing to reach the protocol minimum (B41)
- Problem + evidence: `BENCHMARK_PROTOCOL.md` "Run sequence" step 3 (and `PLAN.md` Procedure step 3) asks for at least 5 independent repeats per scenario/config (10 preferred); RSI-038 counts the shortfall (27 of 38 cells of the 2026-12-21 round below 5) but no command names the repeats still missing or the recorded measurement-window time they would take, so the B40 decision had no cost figure.
- Hypothesis (E-039): a repeat plan read from the round's own `window.json` `start_ms`/`end_ms` names each below-target cell's missing repeats and costs them at the cell's recorded median window, states what the record does not hold (setup/teardown/warm-up) and that overlay cannot add repeats, and `--check` exits 1 while any cell is below the target.
- Change: `benchmarks/scripts/repeat_plan.py` — `window_ms()`, `plan(root, target)`, `render()`, CLI `[--target N] [--json] [--check]`; 6 new `RepeatPlanTests`; `benchmarks/README.md`; `docs/rsi/RSI_{BACKLOG,EXPERIMENTS,STATE,CHANGELOG,MEMORY}.md`.
- Baseline / candidate metric: before — the gap is a count only, `benchmarks/tests` 251 (3 skipped); candidate — 80 missing repeats (9,417.1 s / 2.62 h extra) at 5 per cell and 270 missing (+28,032.7 s) at 10, criterion 3 untouched, `benchmarks/tests` 257 (3 skipped).
- Verified: with `repeat_plan.py` absent the new class fails on import (`FAILED (errors=1)`); after it `-k RepeatPlanTests` -> `Ran 6 tests in 0.756s OK`, full `benchmarks/tests` -> `Ran 257 tests in 21.340s OK (skipped=3)`; CLI probe on the committed 2026-12-21 round `--check` rc 1.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; the script reads the round directory only (no network, no token, no subprocess); files kept CRLF.
- Decision: accepted; PR #82, CI 6/6 success on head `da137c1`; no release (tooling/docs only).
- Lesson: see `RSI_MEMORY.md` (RSI-039).
- Next: RSI-040 — re-rank first; parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes) and the backlog is drained except B01/B12/B23/B40 — B12/B23 are blocked on the `RFBench` node (a main-session job this loop must not start) and B40 is the maintainer decision RSI-038 exposed, now costed by RSI-039 (`benchmarks/scripts/repeat_plan.py`: the 2026-12-21 round is 27 of 38 cells below 5 with 80 repeats missing, 9,417.1 s / 2.62 h of recorded measurement window, 18,594.0 s at 5 per cell; at the preferred 10, 270 missing and +28,032.7 s — setup/teardown/warm-up not recorded): decide whether the dedicated-host round re-runs the whole round at >= 5 repeats per cell or a reduced-repeat round is published with the recorded shortfall as a caveat. Next human action on the `RFBench` node: refresh the checkout to main (`cd /opt/rfbench/rustflow && git fetch https://github.com/wcr2000/rust-flow.git main && git checkout -B b12-kind-w5 FETCH_HEAD`), run `python3 benchmarks/scripts/node_preflight.py --checkout /opt/rfbench/rustflow --chart /mnt/d/rfbench/charts/airflow-1.22.0.tgz` (expect `READY`), then `python3 benchmarks/scripts/rerun_plan.py benchmarks/results/2026-12-21/63319a5 kind/raw/measured/w5_cron_fleet/airflow-k8s --chart-tgz /mnt/d/rfbench/charts/airflow-1.22.0.tgz` and run the printed command with `--results /mnt/d/rfbench/results/b12-kind-w5`; copy that dir back to mywin, `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir> --check`, and if it reads MET `python3 benchmarks/scripts/round_summary.py <out-dir> --reviewer <maintainer> --caveat ... --out <summary.md>` (its repeat-count block will name the cells below the protocol minimum). B01 stays blocked behind criterion 3 and B40.

## RSI-040 — 2027-01-03 — V01 validation checkpoint: the ladder is idle, the two remaining actions are the owner's (observation, docs only)
- Problem + evidence: re-rank after RSI-039 leaves B01/B12/B23/B40 as the only open rows — B12/B23 need the `RFBench` node refreshed and the three kind `w5_cron_fleet`/`airflow-k8s` repeats run (a main-session job this loop must not start), B40 is the maintainer's repeat-scope decision, B01 sits behind criterion 3 and B40; parity is empty (31 specs `implemented`, 1 `part implemented`, 0 unticked boxes). The open issue #24 had no checkpoint since 2026-12-31 (RSI-023) and the B40 decision with its cost existed only in `docs/rsi/`.
- Hypothesis (E-040): one comment on issue #24 naming the missing measurement, the host, the derived node command and the repeat-scope cost, plus a docs-only RSI record, leaves the next actor with everything needed and no repository code change.
- Change: comment on issue #24 (`#issuecomment-8313586965`); `docs/rsi/RSI_{STATE,EXPERIMENTS,BACKLOG,CHANGELOG,MEMORY}.md`. No code, no test, no gate.
- Baseline / candidate metric: before — issue #24 newest comment 2026-12-31 (RSI-023), `benchmarks/tests` 257 OK (skipped=3); after — #24 comment posted and read back (3,967 chars, 0 backslashes), `criterion3_gate.py` still NOT MET (3 kind w5 repeats, `run_states running` 38/35/40), `repeat_plan.py` target 5: 27 of 38 cells below, 80 repeats missing, 9,176.9 s recorded, 9,417.1 s extra -> 18,594.0 s (5.16 h); target 10: 270 missing, +28,032.7 s.
- Regression / security: no `.rs`, workflow, gate, protocol or existing test expectation touched; no token or secret in the comment; files kept CRLF.
- Decision: accepted (process only); this docs-only PR.
- Lesson: see `RSI_MEMORY.md` (RSI-040).
- Next: the loop is idle — the next run re-checks whether the `RFBench` node checkout was refreshed and the 3 kind repeats run (B12/B23) or the maintainer answered B40, and otherwise reports idle in Thai with no new slice.
