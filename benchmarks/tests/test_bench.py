"""Unit tests for the benchmark tooling (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import contextlib
import csv
import io
import json
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH / "payload"))
sys.path.insert(0, str(BENCH / "scripts"))

import bench_spec  # noqa: E402
import collect  # noqa: E402
import criterion3_gate  # noqa: E402
import driver  # noqa: E402
import fetch_airflow_chart  # noqa: E402
import idle_start  # noqa: E402
import node_preflight  # noqa: E402
import round_overlay  # noqa: E402
import round_summary  # noqa: E402
import repeat_plan  # noqa: E402
import rerun_plan  # noqa: E402
import summarize  # noqa: E402


class SpecTests(unittest.TestCase):
    def setUp(self):
        self.spec = bench_spec.load_spec()

    def test_all_workloads_expand_and_validate(self):
        pls = bench_spec.pipelines(self.spec)
        bench_spec.validate(pls)
        names = {p.workload for p in pls}
        self.assertEqual(names, set(self.spec["workloads"]))

    def test_expected_shapes(self):
        by = {p.name: p for p in bench_spec.pipelines(self.spec)}
        self.assertEqual(len(by["w1_seq_d3s"].tasks), 20)
        self.assertEqual(len(by["w2_static_d1s_c16"].tasks), 102)
        self.assertEqual(by["w2_static_d1s_c16"].concurrency, 16)
        self.assertEqual(by["w5_m01"].schedule, "* * * * *")
        self.assertEqual(by["w5_f10"].schedule, "*/5 * * * *")
        w3 = {t.task_id: t for t in by["w3_retry_timeout"].tasks}
        self.assertTrue(w3["flaky"].flaky)
        self.assertEqual(w3["too_slow"].timeout_s, 2)
        self.assertTrue(by["w6_notify"].rustflow_supported)
        self.assertTrue(by["w2_mapped_d1s_c4"].rustflow_supported)

    def test_duration_tags(self):
        self.assertEqual(bench_spec.duration_tag(0.1), "d100ms")
        self.assertEqual(bench_spec.duration_tag(3), "d3s")
        self.assertEqual(bench_spec.duration_tag(2.5), "d2p5s")


class GeneratorTests(unittest.TestCase):
    def run_gen(self, workload, out):
        return subprocess.run(
            [sys.executable, str(BENCH / "scripts" / "gen_rustflow.py"), "--workload", workload,
             "--out", out, "--sink", "/bench/sink", "--payload-bin", "/usr/local/bin/rf-bench-payload"],
            capture_output=True, text=True)

    def test_generates_every_supported_pipeline(self):
        spec = bench_spec.load_spec()
        for w, cfg in spec["workloads"].items():
            with tempfile.TemporaryDirectory() as d:
                p = self.run_gen(w, d)
                if cfg["rustflow"] == "supported":
                    self.assertEqual(p.returncode, 0, p.stderr)
                    meta = json.loads(Path(d, "meta.json").read_text())
                    want = [x.name for x in bench_spec.pipelines(spec, only=[w])]
                    self.assertEqual([m["name"] for m in meta["pipelines"]], want)
                    for name in want:
                        text = Path(d, f"{name}.yaml").read_text()
                        self.assertIn("version: 1", text)
                        self.assertIn(f'"--pipeline", "{name}"', text)
                        self.assertNotIn("python", text.lower())
                else:
                    self.assertEqual(p.returncode, 3)
                    self.assertIn("N/A", p.stderr)

    def test_retry_fields_rendered(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.run_gen("w3_retry_timeout", d).returncode, 0)
            text = Path(d, "w3_retry_timeout.yaml").read_text()
            self.assertIn("max_attempts: 3", text)
            self.assertIn("retry_delay_seconds: 5", text)
            self.assertIn("timeout_seconds: 2", text)
            self.assertIn('"--flaky"', text)

    def test_mapped_pipeline_rendered(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.run_gen("w2_fanout_mapped", d).returncode, 0)
            text = Path(d, "w2_mapped_d1s_c4.yaml").read_text()
            self.assertIn('"/bin/sh", "-c"', text)
            self.assertIn("printf '%03d'", text)
            self.assertIn("RUSTFLOW_OUTPUT_FILE", text)
            self.assertIn("    map:\n      over: items\n      path: items\n", text)
            self.assertIn('"--item", "${map.item}"', text)
            self.assertIn("max_concurrency: 4", text)
            self.assertIn("trigger_rule: all_done", text)
            self.assertNotIn("python", text.lower())

    def test_trigger_rule_and_fail_every_rendered(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.run_gen("w6_notify_branches", d).returncode, 0)
            text = Path(d, "w6_notify.yaml").read_text()
            self.assertIn('"--fail-every", "10"', text)
            self.assertIn("    trigger_rule: one_failed\n", text)
            self.assertNotIn("map:", text)
            # every-10th failure is the only expected failure; no other task rule differs
            self.assertEqual(text.count("trigger_rule:"), 1)

    def test_relative_paths_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p = subprocess.run(
                [sys.executable, str(BENCH / "scripts" / "gen_rustflow.py"), "--workload",
                 "w1_sequential", "--out", d, "--sink", "relative/sink"],
                capture_output=True, text=True)
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("must be an absolute path", p.stderr)

    def test_container_sink_accepted_on_every_host(self):
        # The sink is a path inside the Linux task container, so a leading slash is
        # absolute even when the harness is rendered on Windows.
        with tempfile.TemporaryDirectory() as d:
            p = self.run_gen("w1_sequential", d)
            self.assertEqual(p.returncode, 0, p.stderr)
            text = Path(d, "w1_seq_d1s.yaml").read_text()
            self.assertIn('"/bench/sink"', text)


class HashTests(unittest.TestCase):
    def test_known_vectors(self):
        # Same vectors as the payload binary's tests (benchmarks/payload/src/main.rs).
        self.assertEqual(bench_spec.fnv1a64(b""), 0xCBF29CE484222325)
        self.assertEqual(bench_spec.fnv1a64(b"a"), 0xAF63DC4C8601EC8C)
        self.assertEqual(bench_spec.result_hash("p", "t", None, "s"),
                         f"{bench_spec.fnv1a64(b's|p|t|'):016x}")
        self.assertNotEqual(bench_spec.result_hash("p", "t", None, "s"),
                            bench_spec.result_hash("p", "t", "000", "s"))


PAYLOAD_BIN = os.environ.get(
    "BENCH_PAYLOAD_BIN", str(BENCH / "payload" / "target" / "release" / "rf-bench-payload"))


@unittest.skipUnless(os.path.exists(PAYLOAD_BIN), "payload binary not built")
class PayloadBinaryTests(unittest.TestCase):
    """Runs the native payload; CI builds it first. Checks it agrees with bench_spec."""

    def run_bin(self, sink, *extra):
        return subprocess.run([PAYLOAD_BIN, "--engine", "e", "--pipeline", "p", "--task", "t",
                               "--duration", "0", "--sink", sink, *extra],
                              capture_output=True, text=True)

    def test_hash_matches_harness(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.run_bin(d, "--item", "007")
            self.assertEqual(p.returncode, 0, p.stderr)
            rec = json.loads(Path(d, "effects.jsonl").read_text().splitlines()[0])
            self.assertEqual(rec["result_hash"],
                             bench_spec.result_hash("p", "t", "007", "rf-bench-1"))
            self.assertEqual(rec["item"], "007")
            self.assertLessEqual(rec["user_start_ns"], rec["user_end_ns"])

    def test_flaky_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.run_bin(d, "--flaky").returncode, 1)
            self.assertEqual(self.run_bin(d, "--flaky").returncode, 0)

    def test_usage_error(self):
        p = subprocess.run([PAYLOAD_BIN, "--engine"], capture_output=True, text=True)
        self.assertEqual(p.returncode, 2)


def write_window(d: Path, workload: str, pipelines: list[str], kind="serial"):
    (d / "window.json").write_text(json.dumps({
        "engine": "rustflow", "workload": workload, "pipelines": pipelines, "kind": kind,
        "repeat": 0, "start_ms": 1_000_000, "end_ms": 2_000_000}))


class CollectRustFlowTests(unittest.TestCase):
    def test_rows_from_sqlite(self):
        with tempfile.TemporaryDirectory() as td:
            db = Path(td, "rustflow.db")
            con = sqlite3.connect(db)
            con.executescript("""
              CREATE TABLE run (run_id TEXT, workflow TEXT, trigger_kind TEXT, logical_end INTEGER,
                created_at INTEGER, started_at INTEGER, ended_at INTEGER, state TEXT);
              CREATE TABLE task_instance (run_id TEXT, task_id TEXT, attempts INTEGER, eligible_at INTEGER);
              CREATE TABLE attempt (run_id TEXT, task_id TEXT, number INTEGER, state TEXT,
                started_at INTEGER, ended_at INTEGER);
              INSERT INTO run VALUES ('r1','w3_retry_timeout','manual',NULL,1000100,1000110,1020000,'failed');
              INSERT INTO task_instance VALUES ('r1','flaky',2,1006500);
              INSERT INTO attempt VALUES ('r1','flaky',1,'failed',1000120,1001200);
              INSERT INTO attempt VALUES ('r1','flaky',2,'succeeded',1006600,1007700);
            """)
            con.commit()
            con.close()
            rows = collect.rustflow_rows(str(db), ["w3_retry_timeout"], 1_000_000, 2_000_000)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["ready_ms"], "")          # earlier attempt: unknown
            self.assertEqual(rows[1]["ready_ms"], 1006500)     # current attempt
            self.assertEqual(rows[0]["run_due_ms"], 1000100)   # manual: created_at

    def test_mapped_copy_ids_become_task_and_map_index(self):
        with tempfile.TemporaryDirectory() as td:
            db = Path(td, "rustflow.db")
            con = sqlite3.connect(db)
            con.executescript("""
              CREATE TABLE run (run_id TEXT, workflow TEXT, trigger_kind TEXT, logical_end INTEGER,
                created_at INTEGER, started_at INTEGER, ended_at INTEGER, state TEXT);
              CREATE TABLE task_instance (run_id TEXT, task_id TEXT, attempts INTEGER, eligible_at INTEGER);
              CREATE TABLE attempt (run_id TEXT, task_id TEXT, number INTEGER, state TEXT,
                started_at INTEGER, ended_at INTEGER);
              INSERT INTO run VALUES ('r1','w2_mapped_d1s_c4','manual',NULL,1000100,1000110,1020000,'succeeded');
              INSERT INTO task_instance VALUES ('r1','work[0]',1,1000200);
              INSERT INTO task_instance VALUES ('r1','work[1]',1,1000200);
              INSERT INTO attempt VALUES ('r1','work[0]',1,'succeeded',1000210,1001200);
              INSERT INTO attempt VALUES ('r1','work[1]',1,'succeeded',1000210,1001300);
            """)
            con.commit()
            con.close()
            rows = collect.rustflow_rows(str(db), ["w2_mapped_d1s_c4"], 1_000_000, 2_000_000)
            self.assertEqual([(r["task_id"], r["map_index"]) for r in rows],
                             [("work", "0"), ("work", "1")])


class SummarizeTests(unittest.TestCase):
    def test_metrics_and_correctness(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w1_sequential", ["w1_seq_d100ms"])
            (d / "runs.jsonl").write_text(json.dumps(
                {"pipeline": "w1_seq_d100ms", "key": "k", "engine_run_id": "r1",
                 "triggered_ms": 1_000_000, "final_state": "succeeded"}) + "\n")
            rows, effects = [], []
            t = 1_000_050
            for i in range(1, 21):
                tid = f"t{i:02d}"
                start, end = t, t + 150
                rows.append({c: "" for c in collect.COLUMNS} | {
                    "engine": "rustflow", "pipeline": "w1_seq_d100ms", "run_id": "r1",
                    "trigger": "manual", "run_due_ms": 1_000_000, "run_created_ms": 1_000_000,
                    "run_start_ms": 1_000_010, "run_end_ms": 1_000_050 + 20 * 200,
                    "run_state": "succeeded", "task_id": tid, "attempt": 1,
                    "state": "succeeded", "ready_ms": start - 20, "queued_ms": start,
                    "start_ms": start, "end_ms": end})
                effects.append({"engine": "rustflow", "pipeline": "w1_seq_d100ms", "task_id": tid,
                                "item": None, "pid": 1,
                                "result_hash": bench_spec.result_hash("w1_seq_d100ms", tid, None,
                                                                      "rf-bench-1"),
                                "user_start_ns": (start + 30) * 1_000_000,
                                "user_end_ns": (start + 130) * 1_000_000})
                t = end + 50
            with open(d / "attempts.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
                wr.writeheader()
                wr.writerows(rows)
            (d / "effects.jsonl").write_text("".join(json.dumps(e) + "\n" for e in effects))
            rc = summarize.main(["--results", str(d), "--sink", str(d), "--status", "test"])
            self.assertEqual(rc, 0)
            s = json.loads((d / "summary.json").read_text())
            m = s["metrics_ms"]
            self.assertEqual(m["first_task_ms"]["p50"], 50)
            self.assertEqual(m["handoff_ms"]["n"], 19)
            self.assertEqual(m["handoff_ms"]["p50"], 50)
            self.assertEqual(m["handoff_user_ms"]["p50"], 100)  # (end+50+30) - (start+130)
            self.assertEqual(m["dispatch_ms"]["p95"], 20)
            self.assertTrue(s["correctness"]["pass"])
            row = list(csv.DictReader(open(d.parent / "results.csv")))[0]
            self.assertEqual(row["measurement_status"], "test")
            self.assertEqual(row["core_idle_mib"], "null")

    def test_duplicate_effect_fails_correctness(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w1_sequential", ["w1_seq_d100ms"])
            (d / "runs.jsonl").write_text("")
            with open(d / "attempts.csv", "w", newline="") as f:
                csv.DictWriter(f, fieldnames=collect.COLUMNS).writeheader()
            e = {"engine": "x", "pipeline": "w1_seq_d100ms", "task_id": "t01", "item": None,
                 "pid": 1, "result_hash": bench_spec.result_hash("w1_seq_d100ms", "t01", None,
                                                                 "rf-bench-1"),
                 "user_start_ns": 1, "user_end_ns": 2}
            (d / "effects.jsonl").write_text(json.dumps(e) + "\n")
            summarize.main(["--results", str(d), "--sink", str(d)])
            s = json.loads((d / "summary.json").read_text())
            self.assertFalse(s["correctness"]["pass"])
            self.assertEqual(s["correctness"]["duplicate_effects"], 1)

    def test_producer_task_is_not_an_effectless_success(self):
        # w2 mapped: the root `items` task only emits the item list and runs no
        # payload, so a successful attempt without an effect is expected there.
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w2_fanout_mapped", ["w2_mapped_d1s_c16"])
            (d / "runs.jsonl").write_text(json.dumps(
                {"pipeline": "w2_mapped_d1s_c16", "key": "k", "engine_run_id": "r1",
                 "triggered_ms": 1_000_000, "final_state": "succeeded"}) + "\n")
            row = {c: "" for c in collect.COLUMNS} | {
                "engine": "airflow", "pipeline": "w2_mapped_d1s_c16", "run_id": "r1",
                "trigger": "manual", "run_due_ms": 1_000_000, "run_created_ms": 1_000_000,
                "run_start_ms": 1_000_010, "run_end_ms": 1_000_500, "run_state": "succeeded",
                "task_id": "items", "attempt": 1, "state": "success", "start_ms": 1_000_020,
                "end_ms": 1_000_100}
            with open(d / "attempts.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
                wr.writeheader()
                wr.writerow(row)
            (d / "effects.jsonl").write_text("")
            summarize.main(["--results", str(d), "--sink", str(d)])
            s = json.loads((d / "summary.json").read_text())
            self.assertEqual(s["correctness"]["successful_attempts_without_effect"], 0)
            self.assertEqual(s["correctness"]["duplicate_effects"], 0)
            self.assertTrue(s["correctness"]["pass"])

    def test_rustflow_mapped_copies_match_their_items(self):
        # A RustFlow mapped copy arrives as task `work` with map_index 0..n-1
        # (``work[i]``, RF-117) and its effect carries the item it was given.
        pipe = "w2_mapped_d1s_c16"
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w2_fanout_mapped", [pipe])
            (d / "runs.jsonl").write_text(json.dumps(
                {"pipeline": pipe, "key": "k", "engine_run_id": "r1",
                 "triggered_ms": 1_000_000, "final_state": "succeeded"}) + "\n")
            base = {c: "" for c in collect.COLUMNS} | {
                "engine": "rustflow", "pipeline": pipe, "run_id": "r1", "trigger": "manual",
                "run_due_ms": 1_000_000, "run_created_ms": 1_000_000, "run_start_ms": 1_000_010,
                "run_end_ms": 1_001_400, "run_state": "succeeded", "attempt": 1}
            rows = [base | {"task_id": "items", "state": "succeeded", "start_ms": 1_000_020,
                            "end_ms": 1_000_100, "ready_ms": 1_000_010, "queued_ms": 1_000_020}]
            effects = []
            for i in range(4):
                item = f"{i:03d}"
                start = 1_000_200 + i * 100
                rows.append(base | {"task_id": "work", "map_index": item, "state": "succeeded",
                                    "start_ms": start, "end_ms": start + 80,
                                    "ready_ms": start - 10, "queued_ms": start})
                effects.append({"engine": "rustflow", "pipeline": pipe, "task_id": "work",
                                "item": item, "pid": 1,
                                "result_hash": bench_spec.result_hash(pipe, "work", item, "rf-bench-1"),
                                "user_start_ns": (start + 10) * 1_000_000,
                                "user_end_ns": (start + 70) * 1_000_000})
            rows.append(base | {"task_id": "join", "state": "succeeded", "start_ms": 1_000_700,
                                "end_ms": 1_000_800, "ready_ms": 1_000_690, "queued_ms": 1_000_700})
            effects.append({"engine": "rustflow", "pipeline": pipe, "task_id": "join", "item": None,
                            "pid": 1,
                            "result_hash": bench_spec.result_hash(pipe, "join", None, "rf-bench-1"),
                            "user_start_ns": 1_000_720 * 1_000_000,
                            "user_end_ns": 1_000_790 * 1_000_000})
            with open(d / "attempts.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
                wr.writeheader()
                wr.writerows(rows)
            (d / "effects.jsonl").write_text("".join(json.dumps(e) + "\n" for e in effects))
            rc = summarize.main(["--results", str(d), "--sink", str(d), "--status", "test"])
            self.assertEqual(rc, 0)
            s = json.loads((d / "summary.json").read_text())
            corr = s["correctness"]
            self.assertEqual(corr["successful_attempts_without_effect"], 0)
            self.assertEqual(corr["duplicate_effects"], 0)
            self.assertTrue(corr["pass"], corr)

    def test_scheduled_runs_sharing_a_run_id_stay_separate(self):
        # Airflow names scheduled runs scheduled__<logical date>, so two DAGs that
        # fire on the same tick share a run_id. A failed run in one must not hide
        # behind a successful run in the other.
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w1_sequential", ["w1_seq_d100ms", "w1_seq_d1s"], kind="cron")
            (d / "runs.jsonl").write_text("")
            base = {c: "" for c in collect.COLUMNS} | {
                "engine": "airflow", "run_id": "scheduled__2026-12-19T00:01:00+00:00",
                "trigger": "scheduled", "run_due_ms": 1_000_000, "run_created_ms": 1_000_000,
                "run_start_ms": 1_000_010, "run_end_ms": 1_000_500, "task_id": "t01",
                "attempt": 1, "start_ms": 1_000_020, "end_ms": 1_000_200}
            rows = [base | {"pipeline": "w1_seq_d100ms", "run_state": "success",
                            "state": "success"},
                    base | {"pipeline": "w1_seq_d1s", "run_state": "failed", "state": "failed"}]
            with open(d / "attempts.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
                wr.writeheader()
                wr.writerows(rows)
            e = {"engine": "airflow", "pipeline": "w1_seq_d100ms", "task_id": "t01",
                 "item": None, "pid": 1,
                 "result_hash": bench_spec.result_hash("w1_seq_d100ms", "t01", None,
                                                       "rf-bench-1"),
                 "user_start_ns": 1_000_030 * 1_000_000, "user_end_ns": 1_000_130 * 1_000_000}
            (d / "effects.jsonl").write_text(json.dumps(e) + "\n")
            summarize.main(["--results", str(d), "--sink", str(d)])
            s = json.loads((d / "summary.json").read_text())
            self.assertEqual(s["runs_seen"], 2)
            self.assertEqual(s["run_states"], {"success": 1, "failed": 1})
            self.assertFalse(s["correctness"]["pass"])

    def test_percentile_nearest_rank(self):
        self.assertEqual(summarize.pct([1, 2, 3, 4], 50), 2)
        self.assertEqual(summarize.pct([1, 2, 3, 4], 95), 4)
        self.assertIsNone(summarize.pct([], 50))


class IdleStartTests(unittest.TestCase):
    def test_quantities_in_mib(self):
        self.assertEqual(idle_start.parse_qty_mi("1Gi"), 1024.0)
        self.assertEqual(idle_start.parse_qty_mi("512Ki"), 0.5)
        self.assertEqual(idle_start.parse_qty_mi("8Mi"), 8.0)
        self.assertEqual(idle_start.parse_qty_mi(str(2 * 1048576)), 2.0)

    def test_stats_skips_unknown_values(self):
        s = idle_start.stats([None, 3, 1, 2])
        self.assertEqual((s["n"], s["p50"], s["min"], s["max"]), (3, 2.0, 1.0, 3.0))
        self.assertEqual(idle_start.stats([None])["p50"], None)

    def test_die_times_reads_only_die_events(self):
        events = [
            {"Action": "kill", "timeNano": 1_000_000_000_000},
            {"Action": "die", "timeNano": 1_000_100_000_000},
            {"Action": "start", "Time": 1_000_900_000_000},
            {"Action": "die", "Time": 1_001_000_000_000},
            {"Action": "die"},
        ]
        self.assertEqual(idle_start.die_times_ms(events), [1_000_100.0, 1_001_000.0])
        self.assertEqual(idle_start.die_times_ms([]), [])

    def test_stop_split_uses_first_death_after_the_command(self):
        dies = [999_000.0, 1_000_400.0, 1_000_700.0]
        self.assertEqual(idle_start.stop_split(dies, 1_000_000.0, 1_050.0),
                         (400.0, 650.0))

    def test_stop_split_needs_a_death_inside_the_window(self):
        self.assertIsNone(idle_start.stop_split([], 1_000_000.0, 900.0))
        self.assertIsNone(idle_start.stop_split([999_000.0], 1_000_000.0, 900.0))
        self.assertIsNone(idle_start.stop_split([1_002_000.0], 1_000_000.0, 900.0))

    def test_correctness_needs_a_seeded_run_for_the_warm_check(self):
        ok = idle_start.correctness_summary(10, 10, 10, 10, True)
        self.assertTrue(ok["pass"])
        self.assertTrue(ok["warm_state_seeded"])
        unseeded = idle_start.correctness_summary(10, 10, 10, 10, False)
        self.assertFalse(unseeded["pass"])
        self.assertFalse(unseeded["warm_state_seeded"])
        self.assertTrue(unseeded["warm_all_ready_same_state"])
        unknown = idle_start.correctness_summary(10, 10, 10, 10, None)
        self.assertFalse(unknown["pass"])

    def test_correctness_warm_restarts_must_all_keep_state(self):
        bad = idle_start.correctness_summary(10, 10, 9, 10, True)
        self.assertFalse(bad["pass"])
        self.assertFalse(bad["warm_all_ready_same_state"])
        cold_only = idle_start.correctness_summary(10, 10, 0, 0, None)
        self.assertTrue(cold_only["pass"])
        self.assertIsNone(cold_only["warm_state_seeded"])
        self.assertFalse(idle_start.correctness_summary(9, 10, 10, 10, True)["pass"])

    def test_seed_pipeline_is_a_one_task_workflow(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = idle_start.write_seed_pipeline(Path(tmp))
            text = p.read_text()
        self.assertIn('name: "b02-seed"', text)
        self.assertIn("  seed:", text)
        self.assertEqual(text.count("command:"), 1)
        self.assertIn('"--duration", "0"', text)
        self.assertIn('"--sink", "/bench/sink"', text)


class WindowFixTests(unittest.TestCase):
    def test_failed_attempts_ignore_in_flight_states(self):
        attempts = [{"state": "succeeded"}, {"state": "running"}, {"state": "queued"},
                    {"state": "up_for_retry"}, {"state": "failed"}, {"state": "upstream_failed"}]
        self.assertEqual(summarize.failed_attempt_count(attempts), 2)

    def test_cron_run_due_before_the_window_is_not_measured(self):
        self.assertTrue(summarize.before_window(999, 1000))
        self.assertFalse(summarize.before_window(1000, 1000))
        self.assertFalse(summarize.before_window(1001, 1000))
        self.assertFalse(summarize.before_window(None, 1000))
        self.assertFalse(summarize.before_window(1, None))

    def test_wait_drained_polls_until_no_run_is_pending(self):
        class Engine:
            def __init__(self):
                self.left = [2, 1, 0]

            def pending_runs(self, pipelines):
                return [{"state": "running"}] * self.left.pop(0)

        self.assertEqual(driver.wait_drained(Engine(), ["p"], 5, poll_s=0),
                         {"drained": True, "waited_ms": 0, "still_pending": 0})
        res = driver.wait_drained(Engine(), ["p"], 0, poll_s=0)
        self.assertFalse(res["drained"])
        self.assertEqual(res["still_pending"], 2)

    def test_wait_drained_reports_a_query_error_instead_of_raising(self):
        class Engine:
            def pending_runs(self, pipelines):
                raise RuntimeError("engine unreachable")

        res = driver.wait_drained(Engine(), ["p"], 5, poll_s=0)
        self.assertFalse(res["drained"])
        self.assertIn("engine unreachable", res["error"])


class CronDrainOrderTests(unittest.TestCase):
    """ADR-041 decision 3: an Airflow pause freezes queued task instances, so an
    Airflow cron window drains the runs that existed at window close with the DAGs
    still unpaused and pauses afterwards; RustFlow keeps pause-before-drain."""

    def test_airflow_cron_drains_while_unpaused_then_pauses(self):
        class Engine:
            def __init__(self):
                self.pending = [{"pipeline": "p", "dag_run_id": "r1", "state": "queued"}]
                self.paused = False
                self.polls = 0
                self.events = []

            def pending_runs(self, pipelines):
                self.polls += 1
                self.events.append(("poll", self.paused))
                if self.paused:
                    return list(self.pending)  # a pause freezes the queued run
                if self.polls >= 2:
                    self.pending = []
                return list(self.pending)

            def set_paused(self, pipeline, paused):
                self.events.append(("pause", pipeline, paused))
                self.paused = paused

        e = Engine()
        drain, errors = driver.close_cron_window(e, ["p"], 5, "airflow")
        self.assertEqual(errors, [])
        self.assertTrue(drain["drained"])
        self.assertEqual(drain["still_pending"], 0)
        self.assertEqual(drain["targets"], 1)
        self.assertTrue(e.paused)
        # every drain poll ran unpaused and the pause came last
        self.assertEqual(e.events[-1], ("pause", "p", True))
        self.assertTrue(all(not ev[1] for ev in e.events if ev[0] == "poll"))

    def test_airflow_cron_ignores_dag_runs_created_after_the_window_closed(self):
        class Engine:
            """The DAGs stay unpaused, so the cron schedule keeps creating DagRuns."""

            def __init__(self):
                self.polls = 0
                self.paused = False

            def pending_runs(self, pipelines):
                self.polls += 1
                out = []
                if self.polls >= 2:
                    out.append({"pipeline": "p", "dag_run_id": f"after-{self.polls}",
                                "state": "queued"})
                if self.polls < 3:
                    out.append({"pipeline": "p", "dag_run_id": "target", "state": "queued"})
                return out

            def set_paused(self, pipeline, paused):
                self.paused = paused

        e = Engine()
        drain, errors = driver.close_cron_window(e, ["p"], 5, "airflow")
        self.assertEqual(errors, [])
        self.assertEqual(drain["targets"], 1)
        self.assertTrue(drain["drained"])
        self.assertEqual(drain["still_pending"], 0)
        self.assertTrue(e.paused)

    def test_airflow_cron_reports_a_target_that_never_finishes(self):
        class Engine:
            def __init__(self):
                self.paused = False

            def pending_runs(self, pipelines):
                return [{"pipeline": "p", "dag_run_id": "stuck", "state": "scheduled"}]

            def set_paused(self, pipeline, paused):
                self.paused = paused

        e = Engine()
        drain, errors = driver.close_cron_window(e, ["p"], 0, "airflow")
        self.assertEqual(errors, [])
        self.assertFalse(drain["drained"])
        self.assertEqual(drain["still_pending"], 1)
        self.assertEqual(drain["targets"], 1)
        self.assertTrue(e.paused)

    def test_airflow_cron_pauses_even_when_the_snapshot_fails(self):
        class Engine:
            def __init__(self):
                self.paused = False
                self.calls = 0

            def pending_runs(self, pipelines):
                self.calls += 1
                raise RuntimeError("scheduler unreachable")

            def set_paused(self, pipeline, paused):
                self.paused = paused

        e = Engine()
        drain, errors = driver.close_cron_window(e, ["p"], 5, "airflow")
        self.assertFalse(drain["drained"])
        self.assertIn("scheduler unreachable", drain["error"])
        self.assertEqual(e.calls, 1)  # the snapshot failed; no drain loop ran
        self.assertTrue(e.paused)

    def test_rustflow_cron_still_pauses_before_draining(self):
        class Engine:
            def __init__(self):
                self.events = []

            def pending_runs(self, pipelines):
                self.events.append("poll")
                return []

            def set_paused(self, pipeline, paused):
                self.events.append(("pause", paused))

        e = Engine()
        drain, errors = driver.close_cron_window(e, ["p"], 5, "rustflow")
        self.assertEqual(errors, [])
        self.assertEqual(drain, {"drained": True, "waited_ms": 0, "still_pending": 0})
        self.assertEqual(e.events, [("pause", True), "poll"])

    def test_a_failing_pause_is_reported_and_the_drain_stands(self):
        class Engine:
            def pending_runs(self, pipelines):
                return []

            def set_paused(self, pipeline, paused):
                raise RuntimeError("auth expired")

        drain, errors = driver.close_cron_window(Engine(), ["p1", "p2"], 5, "airflow")
        self.assertTrue(drain["drained"])
        self.assertEqual(len(errors), 2)
        self.assertTrue(errors[0].startswith("p1: "))
        self.assertIn("auth expired", errors[0])

    def test_airflow_pending_runs_name_their_dag(self):
        class FakeHttp:
            def call(self, method, path, body=None, headers=None):
                return 200, {"dag_runs": [{"dag_run_id": "a", "state": "running"},
                                          {"dag_run_id": "b", "state": "success"}]}

        eng = driver.Airflow.__new__(driver.Airflow)
        eng.http = FakeHttp()
        rows = eng.pending_runs(["w5_m01"])
        self.assertEqual([(r["pipeline"], r["dag_run_id"]) for r in rows], [("w5_m01", "a")])

    def test_run_ref_identifies_both_engines(self):
        self.assertEqual(driver.run_ref({"dag_run_id": "x", "pipeline": "p"}), ("p", "x"))
        self.assertEqual(driver.run_ref({"run_id": "r1"}), ("", "r1"))


class CollectAirflowTests(unittest.TestCase):
    def test_unstarted_task_instances_are_exported(self):
        # ADR-039 decision 5: the collector used to drop `t.start_date IS NULL`,
        # so a non-drained window exported as all-success. Keep the task
        # instance row with its queued/scheduled state and an empty start_ms.
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            script = d / "fake_psql.py"
            sql_log = d / "sql.txt"
            script.write_text(
                "import sys\n"
                "sql = sys.stdin.read()\n"
                "open(%r, 'w', encoding='utf-8').write(sql)\n" % str(sql_log)
                + "if 'information_schema' in sql:\n"
                + "    print('task_instance.scheduled_dttm')\n"
                + "else:\n"
                + "    print('w5_m01,r1,scheduled,1000000,1000100,1000200,,running,"
                  "t01,0,1,success,1000300,1000400,1000500,1000600')\n"
                + "    print('w5_m01,r1,scheduled,1000000,1000100,1000200,,running,"
                  "t02,0,1,queued,1000700,1000800,,')\n")
            cmd = f'"{Path(sys.executable).as_posix()}" "{script.as_posix()}"'
            rows = collect.airflow_rows(cmd, ["w5_m01"], 1_000_000, 2_000_000)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["start_ms"], "1000500")
            self.assertEqual(rows[1]["task_id"], "t02")
            self.assertEqual(rows[1]["state"], "queued")
            self.assertEqual(rows[1]["ready_ms"], "1000700")
            self.assertEqual(rows[1]["queued_ms"], "1000800")
            self.assertEqual(rows[1]["start_ms"], "")
            self.assertEqual(rows[1]["end_ms"], "")
            self.assertNotIn("start_date IS NOT NULL",
                             sql_log.read_text(encoding="utf-8"))


class SummarizeUnstartedTests(unittest.TestCase):
    def test_unstarted_tasks_are_counted_not_measured(self):
        # 5 of the 20 chained tasks started, 15 are still queued when the
        # window is collected (the ADR-039 stall shape). They are counted in
        # correctness.tasks_not_started and stay out of every latency metric.
        with tempfile.TemporaryDirectory() as td:
            d = Path(td, "repeat-00")
            d.mkdir()
            write_window(d, "w1_sequential", ["w1_seq_d100ms"], kind="cron")
            (d / "runs.jsonl").write_text("")
            rows, effects = [], []
            t = 1_000_050
            for i in range(1, 6):
                tid = f"t{i:02d}"
                start, end = t, t + 150
                rows.append({c: "" for c in collect.COLUMNS} | {
                    "engine": "airflow", "pipeline": "w1_seq_d100ms", "run_id": "r1",
                    "trigger": "schedule", "run_due_ms": 1_000_000, "run_created_ms": 1_000_000,
                    "run_start_ms": 1_000_010, "run_state": "running", "task_id": tid,
                    "attempt": 1, "state": "success", "ready_ms": start - 20,
                    "queued_ms": start, "start_ms": start, "end_ms": end})
                effects.append({"engine": "airflow", "pipeline": "w1_seq_d100ms",
                                "task_id": tid, "item": None, "pid": 1,
                                "result_hash": bench_spec.result_hash("w1_seq_d100ms", tid, None,
                                                                      "rf-bench-1"),
                                "user_start_ns": (start + 30) * 1_000_000,
                                "user_end_ns": (start + 130) * 1_000_000})
                t = end + 50
            for i in range(6, 21):
                rows.append({c: "" for c in collect.COLUMNS} | {
                    "engine": "airflow", "pipeline": "w1_seq_d100ms", "run_id": "r1",
                    "trigger": "schedule", "run_due_ms": 1_000_000, "run_created_ms": 1_000_000,
                    "run_start_ms": 1_000_010, "run_state": "running", "task_id": f"t{i:02d}",
                    "attempt": 1, "state": "queued", "ready_ms": t, "queued_ms": t + 10})
            with open(d / "attempts.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
                wr.writeheader()
                wr.writerows(rows)
            (d / "effects.jsonl").write_text("".join(json.dumps(e) + "\n" for e in effects))
            rc = summarize.main(["--results", str(d), "--sink", str(d)])
            self.assertEqual(rc, 0)
            s = json.loads((d / "summary.json").read_text())
            self.assertEqual(s["attempts"], 20)
            self.assertEqual(s["correctness"]["tasks_not_started"], 15)
            self.assertEqual(s["metrics_ms"]["dispatch_ms"]["n"], 5)
            self.assertEqual(s["metrics_ms"]["handoff_ms"]["n"], 4)
            self.assertFalse(s["correctness"]["pass"])


class SummarizePostWindowTests(unittest.TestCase):
    """RSI-012 / ADR-041: a drain-first Airflow cron close keeps the DAGs unpaused
    while the in-flight runs drain, so the cron schedule creates DagRuns after
    end_ms (collect.py exports them inside its +-330 s margin) and the pause then
    freezes them running. They are not runs of the window."""

    START, END = 1_000_000, 1_060_000
    P = "w1_seq_d100ms"

    def row(self, run, due, state, tid, astate, start=None, end=None, queued=None):
        r = {c: "" for c in collect.COLUMNS} | {
            "engine": "airflow", "pipeline": self.P, "run_id": run, "trigger": "schedule",
            "run_due_ms": due, "run_created_ms": due, "run_start_ms": due + 5,
            "run_state": state, "task_id": tid, "attempt": 1, "state": astate,
            "ready_ms": (start - 20) if start else queued, "queued_ms": queued or start}
        if start is not None:
            r["start_ms"], r["end_ms"] = start, end
        return r

    def effect(self, tid, start):
        return {"engine": "airflow", "pipeline": self.P, "task_id": tid, "item": None, "pid": 1,
                "result_hash": bench_spec.result_hash(self.P, tid, None, "rf-bench-1"),
                "user_start_ns": (start + 30) * 1_000_000,
                "user_end_ns": (start + 130) * 1_000_000}

    def finished_run(self, run, due, rows, effects, t0, tasks=20):
        t = t0
        for i in range(1, tasks + 1):
            tid = f"t{i:02d}"
            rows.append(self.row(run, due, "success", tid, "success", t, t + 150, t))
            effects.append(self.effect(tid, t))
            t += 200
        return t

    def summarize_dir(self, d, rows, effects, kind="cron"):
        d.mkdir(parents=True, exist_ok=True)
        (d / "window.json").write_text(json.dumps({
            "engine": "airflow", "workload": "w1_sequential", "pipelines": [self.P],
            "kind": kind, "repeat": 0, "start_ms": self.START, "end_ms": self.END}))
        (d / "runs.jsonl").write_text("")
        with open(d / "attempts.csv", "w", newline="") as f:
            wr = csv.DictWriter(f, fieldnames=collect.COLUMNS)
            wr.writeheader()
            wr.writerows(rows)
        (d / "effects.jsonl").write_text("".join(json.dumps(e) + "\n" for e in effects))
        rc = summarize.main(["--results", str(d), "--sink", str(d)])
        return rc, json.loads((d / "summary.json").read_text())

    def fixture(self):
        rows, effects = [], []
        self.finished_run("catchup", self.START - 60_000, rows, effects, self.START + 1_000)
        self.finished_run("r1", self.START + 10_000, rows, effects, self.START + 11_000)
        # post-window DagRuns the unpaused tick created while draining: r2 finished
        # one task before the pause and is frozen running with 2 tasks scheduled;
        # r3 is frozen with its first task scheduled. 4 rows, 1 effect.
        rows.append(self.row("r2", self.END + 60_000, "running", "t01", "success",
                             self.END + 70_000, self.END + 70_150, self.END + 70_000))
        effects.append(self.effect("t01", self.END + 70_000))
        for i in (2, 3):
            rows.append(self.row("r2", self.END + 60_000, "running", f"t{i:02d}", "scheduled",
                                 queued=self.END + 70_300))
        rows.append(self.row("r3", self.END + 120_000, "running", "t01", "scheduled",
                             queued=self.END + 130_000))
        return rows, effects

    def test_post_window_runs_are_not_part_of_a_cron_window(self):
        with tempfile.TemporaryDirectory() as td:
            rc, s = self.summarize_dir(Path(td, "repeat-00"), *self.fixture())
            self.assertEqual(rc, 0)
            self.assertEqual(s["attempts"], 40)          # 44 exported, 4 post-window
            self.assertEqual(s["post_window_runs"], 2)
            self.assertEqual(s["post_window_attempts"], 4)
            self.assertEqual(s["runs_seen"], 2)
            self.assertEqual(s["run_states"], {"success": 2})
            self.assertTrue(s["correctness"]["pass"])
            self.assertEqual(s["correctness"]["tasks_not_started"], 0)
            self.assertEqual(s["correctness"]["duplicate_effects"], 0)
            self.assertEqual(s["metrics_ms"]["dispatch_ms"]["n"], 20)
            self.assertEqual(s["metrics_ms"]["first_task_ms"]["n"], 1)

    def test_a_post_window_run_that_finished_its_tasks_adds_no_duplicate(self):
        with tempfile.TemporaryDirectory() as td:
            rows, effects = [], []
            self.finished_run("r1", self.START + 10_000, rows, effects, self.START + 11_000)
            t = self.END + 70_000
            for i in (1, 2):
                tid = f"t{i:02d}"
                rows.append(self.row("r2", self.END + 60_000, "success", tid, "success",
                                     t, t + 150, t))
                effects.append(self.effect(tid, t))
                t += 200
            rc, s = self.summarize_dir(Path(td, "repeat-00"), rows, effects)
            self.assertEqual(rc, 0)
            self.assertEqual(s["post_window_runs"], 1)
            self.assertEqual(s["correctness"]["duplicate_effects"], 0)
            self.assertTrue(s["correctness"]["pass"])
            self.assertEqual(s["metrics_ms"]["dispatch_ms"]["n"], 20)

    def test_an_unfinished_in_window_run_still_fails(self):
        with tempfile.TemporaryDirectory() as td:
            rows, effects = [], []
            self.finished_run("r1", self.START + 10_000, rows, effects, self.START + 11_000,
                              tasks=19)
            for x in rows:  # the run itself is still running when it is collected
                x["run_state"] = "running"
            rows.append(self.row("r1", self.START + 10_000, "running", "t20", "queued",
                                 queued=self.END - 500))
            rc, s = self.summarize_dir(Path(td, "repeat-00"), rows, effects)
            self.assertEqual(rc, 0)
            self.assertEqual(s["post_window_runs"], 0)
            self.assertFalse(s["correctness"]["pass"])
            self.assertEqual(s["correctness"]["tasks_not_started"], 1)

    def test_a_run_due_at_window_close_is_in_the_window(self):
        with tempfile.TemporaryDirectory() as td:
            rows, effects = [], []
            self.finished_run("r1", self.END, rows, effects, self.END + 1_000)
            rc, s = self.summarize_dir(Path(td, "repeat-00"), rows, effects)
            self.assertEqual(rc, 0)
            self.assertEqual(s["post_window_runs"], 0)
            self.assertEqual(s["runs_seen"], 1)
            self.assertTrue(s["correctness"]["pass"])

    def test_the_filter_applies_to_cron_windows_only(self):
        with tempfile.TemporaryDirectory() as td:
            rows, effects = [], []
            self.finished_run("r1", self.START + 10_000, rows, effects, self.START + 11_000)
            rows.append(self.row("r2", self.END + 60_000, "running", "t01", "scheduled",
                                 queued=self.END + 70_000))
            rc, s = self.summarize_dir(Path(td, "repeat-00"), rows, effects, kind="serial")
            self.assertEqual(rc, 0)
            self.assertEqual(s["post_window_runs"], 0)
            self.assertEqual(s["runs_seen"], 2)
            self.assertFalse(s["correctness"]["pass"])


class Criterion3GateTests(unittest.TestCase):
    """RSI-013: criterion 3 of benchmarks/PLAN.md is computed from the summary.json
    files a round directory holds, so a round (the B12 kind repeats included) is
    scored by one command instead of by reading the README tables."""

    ROUND_1221 = BENCH / "results" / "2026-12-21" / "63319a5"
    ROUND_1219 = BENCH / "results" / "2026-12-19" / "fdd5f17e8f71"

    def write_repeat(self, root, profile, workload, engine, repeat, states,
                     passed=True, measured="measured", **counters):
        d = root / profile / "raw" / measured / workload / engine / f"repeat-{repeat:02d}"
        d.mkdir(parents=True, exist_ok=True)
        c = {"pass": passed, "bad_hash": 0, "successful_attempts_without_effect": 0,
             "duplicate_effects": 0, "runs_not_finished": 0, "runs_missing_in_engine": 0,
             "failed_attempts": 0, "tasks_not_started": 0, "failures_expected_by_design": False}
        c.update(counters)
        (d / "summary.json").write_text(json.dumps({"run_states": states, "correctness": c}),
                                        encoding="utf-8")
        return d

    def round_fixture(self, root):
        # a complete round: both profiles and every setup of PLAN.md, w3 in both
        for profile, engines in criterion3_gate.PLAN_SETUPS.items():
            for e in engines:
                self.write_repeat(root, profile, "w3_retry_timeout", e, 0, {"failed": 1},
                                  failures_expected_by_design=True)
                self.write_repeat(root, profile, "w5_cron_fleet", e, 0, {"succeeded": 20})

    def test_a_complete_passing_round_meets_criterion_3(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["criterion_3"], {"met": True, "reasons": []})
            self.assertEqual(r["repeats"], 12)
            self.assertEqual(len(r["cells"]), 12)
            self.assertEqual(r["failures"], [])
            self.assertEqual(r["lost_or_duplicated"], 0)
            self.assertEqual(r["coverage"]["complete"], True)
            self.assertEqual({p: w["verdict"] for p, w in r["w3"].items()},
                             {"kind": "match", "single-host": "match"})
            with contextlib.redirect_stdout(io.StringIO()) as out:
                rc = criterion3_gate.main([str(root), "--check"])
            self.assertEqual(rc, 0)
            self.assertIn("criterion 3: MET", out.getvalue())

    def test_a_failed_repeat_is_named_and_check_exits_1(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            self.write_repeat(root, "kind", "w5_cron_fleet", "airflow-k8s", 1, {"running": 3},
                              passed=False, measured="measured_kind")
            r = criterion3_gate.evaluate(root)
            self.assertFalse(r["criterion_3"]["met"])
            self.assertEqual(r["repeats"], 13)
            self.assertEqual(r["failures"], [{
                "profile": "kind", "workload": "w5_cron_fleet", "engine": "airflow-k8s",
                "repeat": 1, "reasons": ["run_states running 3"]}])
            with contextlib.redirect_stdout(io.StringIO()) as out:
                rc = criterion3_gate.main([str(root), "--check"])
            self.assertEqual(rc, 1)
            self.assertIn("kind / w5_cron_fleet / airflow-k8s / repeat-01", out.getvalue())
            self.assertIn("NOT MET", out.getvalue())
            with contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(criterion3_gate.main([str(root), "--json"]), 0)
            self.assertFalse(json.loads(out.getvalue())["criterion_3"]["met"])

    def test_lost_or_duplicated_counter_blocks_even_when_pass_is_true(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            self.write_repeat(root, "single-host", "w1_sequential", "rustflow", 0,
                              {"succeeded": 2}, duplicate_effects=1)
            r = criterion3_gate.evaluate(root)
            self.assertFalse(r["criterion_3"]["met"])
            self.assertEqual(r["failures"], [])
            self.assertEqual(r["lost_or_duplicated"], 1)
            self.assertTrue(any("lost or duplicated" in x for x in r["criterion_3"]["reasons"]))

    def test_w3_outcomes_must_match_airflow_and_end_failed(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            self.write_repeat(root, "kind", "w3_retry_timeout", "rustflow-k8s", 0,
                              {"failed": 2}, failures_expected_by_design=True)
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["w3"]["kind"]["verdict"], "mismatch")
            self.assertFalse(r["criterion_3"]["met"])
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.write_repeat(root, "kind", "w3_retry_timeout", "rustflow-k8s", 0, {"failed": 1},
                              failures_expected_by_design=True)
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["w3"]["kind"]["verdict"], "uncompared")
            self.assertFalse(r["criterion_3"]["met"])
            self.assertTrue(any("no Airflow engine" in x for x in r["criterion_3"]["reasons"]))
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            for e in ("airflow-k8s", "airflow-multi", "rustflow-k8s"):
                self.write_repeat(root, "kind", "w3_retry_timeout", e, 0, {"failed": 1, "running": 1},
                                  failures_expected_by_design=True)
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["w3"]["kind"]["verdict"], "not-failed")
            self.assertFalse(r["criterion_3"]["met"])

    def test_a_round_missing_a_profile_is_not_met_even_when_every_repeat_passes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            shutil.rmtree(root / "single-host")
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["repeats"], 6)
            self.assertEqual(r["failures"], [])
            self.assertFalse(r["criterion_3"]["met"])
            self.assertIn("round does not cover the single-host profile",
                          r["criterion_3"]["reasons"])
            self.assertFalse(r["coverage"]["complete"])
            self.assertEqual(r["coverage"]["missing_profiles"], ["single-host"])
            with contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(criterion3_gate.main([str(root), "--check"]), 1)
            self.assertIn("coverage: INCOMPLETE — missing profile single-host", out.getvalue())

    def test_a_round_missing_one_setup_is_not_met(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            shutil.rmtree(root / "kind" / "raw" / "measured" / "w5_cron_fleet" / "airflow-multi")
            shutil.rmtree(root / "kind" / "raw" / "measured" / "w3_retry_timeout" / "airflow-multi")
            r = criterion3_gate.evaluate(root)
            self.assertFalse(r["coverage"]["complete"])
            self.assertEqual(r["coverage"]["missing_engines"], {"kind": ["airflow-multi"]})
            self.assertFalse(r["criterion_3"]["met"])
            self.assertIn("kind has no cell for airflow-multi", r["criterion_3"]["reasons"])

    def test_a_profile_without_a_w3_comparison_is_not_met(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.round_fixture(root)
            shutil.rmtree(root / "kind" / "raw" / "measured" / "w3_retry_timeout")
            r = criterion3_gate.evaluate(root)
            self.assertEqual(r["failures"], [])
            self.assertTrue(r["coverage"]["complete"])
            self.assertFalse(r["criterion_3"]["met"])
            self.assertEqual(r["criterion_3"]["reasons"],
                             ["kind has no w3_retry_timeout repeat to compare"])

    def test_an_empty_directory_is_not_met(self):
        with tempfile.TemporaryDirectory() as td:
            r = criterion3_gate.evaluate(Path(td))
            self.assertFalse(r["criterion_3"]["met"])
            self.assertEqual(r["repeats"], 0)
            self.assertTrue(any("no measured repeat" in n for n in r["notes"]))

    def test_committed_round_2026_12_21_reads_not_met_with_the_three_afk_w5_repeats(self):
        r = criterion3_gate.evaluate(self.ROUND_1221)
        self.assertFalse(r["criterion_3"]["met"])
        self.assertEqual(r["repeats"], 110)
        self.assertEqual(r["profiles"], ["kind", "single-host"])
        self.assertEqual([(f["profile"], f["workload"], f["engine"], f["repeat"])
                          for f in r["failures"]],
                         [("kind", "w5_cron_fleet", "airflow-k8s", 0),
                          ("kind", "w5_cron_fleet", "airflow-k8s", 1),
                          ("kind", "w5_cron_fleet", "airflow-k8s", 2)])
        self.assertEqual({p: w["verdict"] for p, w in r["w3"].items()},
                         {"kind": "match", "single-host": "match"})
        self.assertEqual(r["lost_or_duplicated"], 0)
        self.assertEqual(r["coverage"], {"profiles": ["kind", "single-host"], "missing_profiles": [],
                                         "missing_engines": {}, "complete": True})

    def test_committed_round_2026_12_19_reads_measured_kind_and_one_failed_repeat(self):
        r = criterion3_gate.evaluate(self.ROUND_1219)
        self.assertFalse(r["criterion_3"]["met"])
        self.assertEqual(r["repeats"], 104)
        self.assertEqual([(f["profile"], f["workload"], f["engine"], f["repeat"])
                          for f in r["failures"]],
                         [("kind", "w5_cron_fleet", "airflow-k8s", 0)])
        self.assertEqual(r["w3"]["kind"]["verdict"], "match")
        self.assertEqual(r["coverage"]["complete"], True)


class RoundOverlayTests(unittest.TestCase):
    """RSI-015: a re-run of a cell is folded into a copy of the round it replaces,
    so the criterion 3 gate scores the re-run inside a complete round."""

    W5 = "kind/raw/measured/w5_cron_fleet/airflow-k8s"

    def write_repeat(self, root, profile, workload, engine, repeat, states,
                     passed=True, measured="measured", **counters):
        d = root / profile / "raw" / measured / workload / engine / f"repeat-{repeat:02d}"
        return self.write_repeat_dir(d, states, passed=passed, **counters)

    def write_host_repeat(self, root, workload, engine, repeat, states, passed=True, **counters):
        """A repeat in the layout run_suite.sh writes on the benchmark host."""
        d = root / workload / engine / f"repeat-{repeat:02d}"
        return self.write_repeat_dir(d, states, passed=passed, **counters)

    def write_repeat_dir(self, d, states, passed=True, window=None, **counters):
        d.mkdir(parents=True, exist_ok=True)
        c = {"pass": passed, "bad_hash": 0, "successful_attempts_without_effect": 0,
             "duplicate_effects": 0, "runs_not_finished": 0, "runs_missing_in_engine": 0,
             "failed_attempts": 0, "tasks_not_started": 0, "failures_expected_by_design": False}
        c.update(counters)
        (d / "summary.json").write_text(json.dumps({"run_states": states, "correctness": c}),
                                        encoding="utf-8")
        (d / "runs.jsonl").write_text('{"state": "succeeded"}\n', encoding="utf-8")
        # The window record a repeat was measured under (RSI-018): the round and a
        # faithful re-run agree on it, so a fixture repeat records one derived from
        # its own path and a test can override a field to model a drifted re-run.
        record = {"engine": "rustflow" if d.parts[-2].startswith("rustflow") else "airflow",
                  "workload": d.parts[-3], "pipelines": ["p1", "p2"], "kind": "cron",
                  "repeat": int(d.parts[-1].split("-")[1]), "minutes": 2.0}
        if window:
            record.update(window)
        (d / "window.json").write_text(json.dumps(record), encoding="utf-8")
        return d

    def round_fixture(self, root):
        """A complete round (both profiles, six setups, w3) whose two kind AF-K
        w5 repeats failed — the shape of the committed 2026-12-21 round."""
        for profile, engines in criterion3_gate.PLAN_SETUPS.items():
            for e in engines:
                self.write_repeat(root, profile, "w3_retry_timeout", e, 0, {"failed": 1},
                                  failures_expected_by_design=True)
                for rep in (0, 1):
                    states, passed = {"succeeded": 20}, True
                    if profile == "kind" and e == "airflow-k8s":
                        states, passed = {"running": 3}, False
                    self.write_repeat(root, profile, "w5_cron_fleet", e, rep, states, passed=passed)

    def rerun_fixture(self, root):
        for rep in (0, 1):
            self.write_repeat(root, "kind", "w5_cron_fleet", "airflow-k8s", rep, {"succeeded": 20})

    def test_overlay_replaces_only_the_rerun_repeats_and_the_copy_reads_met(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            self.assertFalse(criterion3_gate.evaluate(base)["criterion_3"]["met"])
            manifest = round_overlay.overlay(base, rerun, out)
            self.assertEqual(manifest["replaced"],
                             [f"{self.W5}/repeat-00", f"{self.W5}/repeat-01"])
            self.assertEqual(json.loads((out / "overlay.json").read_text(encoding="utf-8")),
                             manifest)
            r = criterion3_gate.evaluate(out)
            self.assertEqual(r["criterion_3"], {"met": True, "reasons": []})
            self.assertEqual(r["repeats"], 18)
            self.assertEqual(r["failures"], [])
            self.assertEqual(r["coverage"]["complete"], True)
            for rel in manifest["replaced"]:
                self.assertEqual((out / rel / "summary.json").read_bytes(),
                                 (rerun / rel / "summary.json").read_bytes())
            kept = "single-host/raw/measured/w3_retry_timeout/rustflow/repeat-00/summary.json"
            self.assertEqual((out / kept).read_bytes(), (base / kept).read_bytes())
            self.assertFalse((base / "overlay.json").exists())
            self.assertTrue(criterion3_gate.evaluate(base)["failures"])

    def test_a_rerun_repeat_the_round_does_not_have_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_repeat(rerun, "kind", "w5_cron_fleet", "airflow-k8s", 5, {"succeeded": 20})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-05",
                          str(cm.exception))
            with contextlib.redirect_stderr(io.StringIO()) as err:
                rc = round_overlay.main([str(base), str(rerun), str(out)])
            self.assertEqual(rc, 2)
            self.assertIn("refused:", err.getvalue())
            self.assertFalse(out.exists())

    def test_an_existing_output_directory_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            out.mkdir()
            (out / "keep.txt").write_text("x", encoding="utf-8")
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("already exists", str(cm.exception))
            self.assertEqual([p.name for p in out.iterdir()], ["keep.txt"])

    def test_a_rerun_without_a_measured_repeat_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            idle = rerun / "kind/raw/idle_10m/B01/airflow-k8s"
            idle.mkdir(parents=True)
            (idle / "summary.json").write_text("{}", encoding="utf-8")
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("no measured repeat", str(cm.exception))
            self.assertFalse(out.exists())

    def test_the_cli_scores_the_copy_and_check_exits_1_while_a_repeat_still_fails(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            for rep in (0, 1):
                self.write_repeat(rerun, "kind", "w5_cron_fleet", "airflow-k8s", rep,
                                  {"running": 3}, passed=False)
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                rc = round_overlay.main([str(base), str(rerun), str(out), "--check"])
            self.assertEqual(rc, 1)
            text = stdout.getvalue()
            self.assertIn(f"replaced: {self.W5}/repeat-00", text)
            self.assertIn("criterion 3: NOT MET", text)
            out2 = td / "merged-json"
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                rc = round_overlay.main([str(base), str(rerun), str(out2), "--json"])
            self.assertEqual(rc, 0)
            d = json.loads(stdout.getvalue())
            self.assertEqual(d["overlay"]["replaced"],
                             [f"{self.W5}/repeat-00", f"{self.W5}/repeat-01"])
            self.assertEqual(d["criterion_3_gate"]["criterion_3"]["met"], False)

    def test_a_run_suite_layout_rerun_is_mapped_onto_the_round_repeats(self):
        """RSI-016: the benchmark host writes <workload>/<engine>/repeat-NN."""
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            for rep in (0, 1):
                self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", rep, {"succeeded": 20})
            self.assertFalse(criterion3_gate.evaluate(base)["criterion_3"]["met"])
            manifest = round_overlay.overlay(base, rerun, out)
            self.assertEqual(manifest["replaced"],
                             [f"{self.W5}/repeat-00", f"{self.W5}/repeat-01"])
            self.assertEqual(manifest["sources"], {
                f"{self.W5}/repeat-00": "w5_cron_fleet/airflow-k8s/repeat-00",
                f"{self.W5}/repeat-01": "w5_cron_fleet/airflow-k8s/repeat-01"})
            self.assertEqual(json.loads((out / "overlay.json").read_text(encoding="utf-8")),
                             manifest)
            r = criterion3_gate.evaluate(out)
            self.assertEqual(r["criterion_3"], {"met": True, "reasons": []})
            self.assertEqual(r["repeats"], 18)
            self.assertEqual(r["coverage"]["complete"], True)
            for rep in (0, 1):
                self.assertEqual(
                    (out / self.W5 / f"repeat-{rep:02d}" / "summary.json").read_bytes(),
                    (rerun / "w5_cron_fleet" / "airflow-k8s" / f"repeat-{rep:02d}" /
                     "summary.json").read_bytes())
            self.assertTrue(criterion3_gate.evaluate(base)["failures"])
            self.assertFalse((rerun / "kind").exists())

    def test_a_run_suite_layout_repeat_the_round_does_not_have_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 5, {"succeeded": 20})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("w5_cron_fleet/airflow-k8s/repeat-05", str(cm.exception))
            self.assertIn("not in the round it replaces", str(cm.exception))
            self.assertFalse(out.exists())

    def test_a_run_suite_layout_repeat_matching_two_round_repeats_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_repeat(base, "kind", "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20},
                              measured="measured_kind")
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            msg = str(cm.exception)
            self.assertIn("matches more than one round repeat", msg)
            self.assertIn("kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00", msg)
            self.assertIn("kind/raw/measured_kind/w5_cron_fleet/airflow-k8s/repeat-00", msg)
            self.assertFalse(out.exists())

    def test_a_rerun_recording_a_different_window_length_is_refused(self):
        """RSI-018: the handoff command's 30-minute default is not the round's 2.0."""
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20},
                                   window={"minutes": 30.0})
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 1, {"succeeded": 20})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            msg = str(cm.exception)
            self.assertIn("does not reproduce the round repeat it replaces", msg)
            self.assertIn("w5_cron_fleet/airflow-k8s/repeat-00", msg)
            self.assertIn(f"{self.W5}/repeat-00", msg)
            self.assertIn("minutes 2.0 -> 30.0", msg)
            with contextlib.redirect_stderr(io.StringIO()) as err:
                rc = round_overlay.main([str(base), str(rerun), str(out)])
            self.assertEqual(rc, 2)
            self.assertIn("refused:", err.getvalue())
            self.assertFalse(out.exists())

    def test_a_rerun_recording_a_different_pipeline_set_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20},
                                   window={"pipelines": ["p1"]})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("pipelines ['p1', 'p2'] -> ['p1']", str(cm.exception))
            self.assertFalse(out.exists())

    def test_a_rerun_recording_a_different_cell_kind_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20},
                                   window={"kind": "poisson", "rate_per_minute": 30.0})
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            msg = str(cm.exception)
            self.assertIn("kind 'cron' -> 'poisson'", msg)
            self.assertIn("rate_per_minute None -> 30.0", msg)
            self.assertFalse(out.exists())

    def test_a_rerun_repeat_filed_under_another_repeat_number_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            d = self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 1, {"succeeded": 20})
            record = json.loads((d / "window.json").read_text(encoding="utf-8"))
            record["repeat"] = 0
            (d / "window.json").write_text(json.dumps(record), encoding="utf-8")
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("repeat 1 -> 0", str(cm.exception))
            self.assertFalse(out.exists())

    def test_a_repeat_without_a_recorded_window_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 0, {"succeeded": 20})
            self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", 1, {"succeeded": 20})
            (rerun / "w5_cron_fleet/airflow-k8s/repeat-00/window.json").unlink()
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("re-run repeat records no window.json", str(cm.exception))
            self.assertIn("w5_cron_fleet/airflow-k8s/repeat-00", str(cm.exception))
            self.assertFalse(out.exists())
            (rerun / "w5_cron_fleet/airflow-k8s/repeat-00/window.json").write_text(
                json.dumps({"workload": "w5_cron_fleet", "kind": "cron", "repeat": 0,
                            "pipelines": ["p1", "p2"], "minutes": 2.0}), encoding="utf-8")
            (base / self.W5 / "repeat-01/window.json").unlink()
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(base, rerun, out)
            self.assertIn("round repeat records no window.json", str(cm.exception))
            self.assertIn(f"{self.W5}/repeat-01", str(cm.exception))
            self.assertFalse(out.exists())

    def test_the_committed_round_kind_w5_rerun_copies_overlay_when_the_record_matches(self):
        """RSI-018 positive control: unchanged copies of the 2026-12-21 kind w5
        repeats in the node's layout pass the record check and overlay."""
        round_dir = BENCH / "results" / "2026-12-21" / "63319a5"
        cell = round_dir / self.W5
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            rerun, out = td / "rerun", td / "merged"
            for rep in (0, 1, 2):
                shutil.copytree(cell / f"repeat-{rep:02d}",
                                rerun / "w5_cron_fleet" / "airflow-k8s" / f"repeat-{rep:02d}")
            manifest = round_overlay.overlay(round_dir, rerun, out)
            self.assertEqual(manifest["replaced"], [f"{self.W5}/repeat-{r:02d}" for r in (0, 1, 2)])
            r = criterion3_gate.evaluate(out)
            self.assertEqual(r["criterion_3"]["met"], False)
            self.assertEqual(len(r["failures"]), 3)
            self.assertFalse((round_dir / "overlay.json").exists())
            # The same copies with a 30-minute window on one repeat are refused.
            record = json.loads((rerun / "w5_cron_fleet/airflow-k8s/repeat-00/window.json")
                                .read_text(encoding="utf-8"))
            record["minutes"] = 30.0
            (rerun / "w5_cron_fleet/airflow-k8s/repeat-00/window.json").write_text(
                json.dumps(record), encoding="utf-8")
            out2 = td / "merged2"
            with self.assertRaises(round_overlay.OverlayError) as cm:
                round_overlay.overlay(round_dir, rerun, out2)
            self.assertIn("minutes 2.0 -> 30.0", str(cm.exception))
            self.assertFalse(out2.exists())

    def test_the_copy_readme_records_the_rerun_and_keeps_the_round_text(self):
        """RSI-019: the copy's README says what the re-run replaced and the verdict."""
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            (base / "README.md").write_text("# Round\n\nThe kind w5 repeats failed.\n",
                                            encoding="utf-8")
            self.rerun_fixture(rerun)
            manifest = round_overlay.overlay(base, rerun, out)
            kept = (base / "README.md").read_text(encoding="utf-8")
            text = (out / "README.md").read_text(encoding="utf-8")
            self.assertTrue(text.startswith(kept))
            self.assertIn(round_overlay.README_MARK, text)
            self.assertIn("## Re-run overlay", text)
            self.assertIn(f"- Base round: `{base.as_posix()}`", text)
            self.assertIn(f"- Re-run directory: `{rerun.as_posix()}`", text)
            self.assertIn("- Replaced repeats (2):", text)
            for rel in manifest["replaced"]:
                self.assertIn(f"  - `{rel}` <- `{rel}`", text)
            self.assertIn("- Overlay manifest: `overlay.json`", text)
            self.assertIn("- Criterion 3 at overlay time: **MET**", text)
            self.assertEqual((base / "README.md").read_text(encoding="utf-8"), kept)
            self.assertFalse((base / "overlay.json").exists())

    def test_a_round_without_a_readme_gets_one_holding_the_record(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            self.assertFalse((base / "README.md").exists())
            round_overlay.overlay(base, rerun, out)
            text = (out / "README.md").read_text(encoding="utf-8")
            self.assertTrue(text.startswith("# Re-run overlay copy\n"))
            self.assertIn("## Re-run overlay", text)
            self.assertIn("Criterion 3 at overlay time: **MET**", text)

    def test_a_copy_that_still_fails_records_not_met_with_the_reason(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            for rep in (0, 1):
                self.write_repeat(rerun, "kind", "w5_cron_fleet", "airflow-k8s", rep,
                                  {"running": 3}, passed=False)
            round_overlay.overlay(base, rerun, out)
            r = criterion3_gate.evaluate(out)
            text = (out / "README.md").read_text(encoding="utf-8")
            self.assertIn("Criterion 3 at overlay time: **NOT MET** — ", text)
            for reason in r["criterion_3"]["reasons"]:
                self.assertIn(reason, text)

    def test_the_overlay_manifest_records_the_criterion3_verdict(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            manifest = round_overlay.overlay(base, rerun, out)
            r = criterion3_gate.evaluate(out)
            self.assertEqual(r["criterion_3"], {"met": True, "reasons": []})
            self.assertEqual(manifest["criterion_3"], r["criterion_3"])
            self.assertEqual(json.loads((out / "overlay.json").read_text(encoding="utf-8")),
                             manifest)
            self.assertEqual(manifest["criterion_3"], {"met": True, "reasons": []})

    def test_the_record_lists_the_host_layout_source_of_each_replaced_repeat(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            for rep in (0, 1):
                self.write_host_repeat(rerun, "w5_cron_fleet", "airflow-k8s", rep, {"succeeded": 20})
            round_overlay.overlay(base, rerun, out)
            text = (out / "README.md").read_text(encoding="utf-8")
            for rep in (0, 1):
                self.assertIn(f"  - `{self.W5}/repeat-{rep:02d}` <- "
                              f"`w5_cron_fleet/airflow-k8s/repeat-{rep:02d}`", text)

    def test_the_record_keeps_the_crlf_line_endings_of_the_round_readme(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            (base / "README.md").write_bytes(b"# Round\r\n\r\nOriginal text.\r\n")
            self.rerun_fixture(rerun)
            round_overlay.overlay(base, rerun, out)
            data = (out / "README.md").read_bytes()
            self.assertTrue(data.startswith(b"# Round\r\n\r\nOriginal text.\r\n"))
            self.assertNotIn(b"\n", data.replace(b"\r\n", b""))
            self.assertIn("## Re-run overlay\r\n".encode("utf-8"), data)

    def test_the_committed_round_copy_records_the_overlay(self):
        """RSI-019 probe on the committed 2026-12-21 round."""
        round_dir = BENCH / "results" / "2026-12-21" / "63319a5"
        cell = round_dir / self.W5
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            rerun, out = td / "rerun", td / "merged"
            for rep in (0, 1, 2):
                shutil.copytree(cell / f"repeat-{rep:02d}",
                                rerun / "w5_cron_fleet" / "airflow-k8s" / f"repeat-{rep:02d}")
            manifest = round_overlay.overlay(round_dir, rerun, out)
            base_readme = (round_dir / "README.md").read_bytes()
            copy_readme = (out / "README.md").read_bytes()
            self.assertTrue(copy_readme.startswith(base_readme))
            text = copy_readme.decode("utf-8")
            self.assertIn("## Re-run overlay", text)
            self.assertIn(f"- Base round: `{round_dir.as_posix()}`", text)
            self.assertIn("- Replaced repeats (3):", text)
            self.assertEqual(len(manifest["replaced"]), 3)
            self.assertEqual(text.count(round_overlay.README_MARK), 1)
            self.assertIn("Criterion 3 at overlay time: **NOT MET** — 3 repeat(s) failed", text)
            self.assertEqual(manifest["criterion_3"],
                             criterion3_gate.evaluate(out)["criterion_3"])
            self.assertEqual((round_dir / "README.md").read_bytes(), base_readme)

    def write_rerun_manifest(self, root, profile, *, cpu="Dedicated Node CPU", cpus=8,
                             collected="2027-01-01T03:00:00Z"):
        """The ``manifest-<profile>.json`` run_suite.sh writes at a re-run's results root."""
        raw = {"profile": profile, "collected_utc": collected,
               "host": {"os": "Ubuntu 24.04 LTS", "kernel": "6.6.87", "cpu_model": cpu,
                        "cpus_online": cpus, "mem_total": "16777216 kB"},
               "tools": {"docker": "29.1.3"}, "repo": {"commit": "63319a5e8f6a", "dirty": False},
               "images": {"rustflow": "sha256:3a6d"}, "airflow_chart_version": "1.22.0"}
        path = root / f"manifest-{profile}.json"
        path.write_text(json.dumps(raw), encoding="utf-8")
        return path

    def test_the_overlay_records_the_rerun_manifest_and_the_copy_readme_names_it(self):
        """RSI-025: the copy keeps the round's manifest as the round's, records the re-run's."""
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            base_manifest = base / "kind" / "raw" / "measured" / "manifest-kind.json"
            base_manifest.parent.mkdir(parents=True, exist_ok=True)
            base_manifest.write_text(json.dumps({"profile": "kind",
                                                 "host": {"cpu_model": "Round CPU"}}),
                                     encoding="utf-8")
            self.write_rerun_manifest(rerun, "kind")
            manifest = round_overlay.overlay(base, rerun, out)
            recorded = manifest["rerun_manifests"]["kind"]
            self.assertEqual(recorded["path"], "manifest-kind.json")
            self.assertEqual(recorded["collected_utc"], "2027-01-01T03:00:00Z")
            self.assertEqual(recorded["host"]["cpu_model"], "Dedicated Node CPU")
            self.assertEqual(recorded["host"]["cpus_online"], 8)
            # the copy holds the round's manifest only, unchanged
            self.assertEqual([p.name for p in base_manifest.parent.glob("manifest-*.json")],
                             ["manifest-kind.json"])
            self.assertEqual(json.loads((out / "kind" / "raw" / "measured" / "manifest-kind.json")
                                        .read_text(encoding="utf-8"))["host"]["cpu_model"], "Round CPU")
            self.assertEqual(json.loads((out / "overlay.json").read_text(encoding="utf-8"))
                             ["rerun_manifests"]["kind"]["path"], "manifest-kind.json")
            self.assertIn("- Re-run manifest (kind): `manifest-kind.json` "
                          "(collected 2027-01-01T03:00:00Z)",
                          (out / "README.md").read_text(encoding="utf-8"))

    def test_an_overlay_of_a_rerun_without_a_manifest_records_none_and_says_so(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            base, rerun, out = td / "round", td / "rerun", td / "merged"
            self.round_fixture(base)
            self.rerun_fixture(rerun)
            manifest = round_overlay.overlay(base, rerun, out)
            self.assertEqual(manifest["rerun_manifests"], {})
            self.assertIn("- Re-run manifest: not recorded in the re-run directory",
                          (out / "README.md").read_text(encoding="utf-8"))


class RerunPlanTests(unittest.TestCase):
    """RSI-017: the re-run command is read from the round's recorded parameters."""

    ROUND = BENCH / "results" / "2026-12-21" / "63319a5"
    W5 = "kind/raw/measured/w5_cron_fleet/airflow-k8s"

    def write_cell_repeat(self, root, profile, workload, engine, repeat, *, minutes=None,
                          rate=None, pipelines=("p1",), runs_triggered=0, window=True):
        d = root / profile / "raw" / "measured" / workload / engine / f"repeat-{repeat:02d}"
        d.mkdir(parents=True, exist_ok=True)
        if window:
            w = {"engine": engine, "workload": workload, "pipelines": list(pipelines),
                 "repeat": repeat}
            if minutes is not None:
                w["minutes"] = minutes
            if rate is not None:
                w["rate_per_minute"] = rate
            (d / "window.json").write_text(json.dumps(w), encoding="utf-8")
        (d / "summary.json").write_text(json.dumps({
            "runs_triggered": runs_triggered, "run_states": {"succeeded": 20},
            "correctness": {"pass": True}}), encoding="utf-8")
        return d

    def test_the_2026_12_21_kind_w5_cell_plans_the_recorded_two_minute_three_repeat_run(self):
        entries = rerun_plan.plan(self.ROUND, [self.W5])
        self.assertEqual(len(entries), 1)
        e = entries[0]
        self.assertEqual((e["profile"], e["workload"], e["engine"], e["repeats"]),
                         ("kind", "w5_cron_fleet", "airflow-k8s", 3))
        self.assertEqual(e["minutes"], 2)
        self.assertIsNone(e["rate"])
        self.assertIsNone(e["runs"])
        self.assertEqual(e["replaces"], [f"{self.W5}/repeat-{i:02d}" for i in range(3)])
        self.assertEqual(len(e["pipelines"]), 20)
        self.assertTrue(e["command"].startswith("bash benchmarks/scripts/run_suite.sh --no-build "))
        self.assertIn("--profile kind --engines airflow-k8s --workload w5_cron_fleet ", e["command"])
        self.assertIn(" --repeats 3 --minutes 2 --results <rerun-dir>", e["command"])
        self.assertNotIn("--rate", e["command"])
        self.assertNotIn("--runs", e["command"])

    def test_serial_and_poisson_cells_take_runs_and_rate_from_the_record(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            for rep in (0, 1):
                self.write_cell_repeat(td, "single-host", "w1_sequential", "rustflow", rep,
                                       pipelines=("w1_seq_d100ms", "w1_seq_d1s"), runs_triggered=4)
            self.write_cell_repeat(td, "single-host", "w4_short_tasks_load", "airflow-local", 0,
                                   minutes=1.0, rate=30.0, pipelines=("w4_p00",), runs_triggered=29)
            entries = rerun_plan.plan(td, ["single-host/raw/measured"])
            self.assertEqual(len(entries), 2)
            w1, w4 = entries
            self.assertEqual((w1["workload"], w1["repeats"], w1["runs"], w1["minutes"]),
                             ("w1_sequential", 2, 2, None))
            self.assertIn("--pipelines w1_seq_d100ms,w1_seq_d1s --repeats 2 --runs 2 "
                          "--results <rerun-dir>", w1["command"])
            self.assertEqual((w4["workload"], w4["rate"], w4["minutes"], w4["runs"]),
                             ("w4_short_tasks_load", 30, 1, None))
            self.assertIn(" --repeats 1 --rate 30 --minutes 1 --results <rerun-dir>",
                          w4["command"])

    def test_a_cell_not_numbered_from_zero_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            self.write_cell_repeat(td, "kind", "w5_cron_fleet", "airflow-k8s", 2, minutes=2.0)
            with self.assertRaises(rerun_plan.PlanError) as cm:
                rerun_plan.plan(td, ["kind/raw/measured/w5_cron_fleet/airflow-k8s"])
            self.assertIn("round repeats are [2]", str(cm.exception))
            self.assertIn("run 3 repeat(s)", str(cm.exception))

    def test_repeats_disagreeing_on_a_recorded_parameter_are_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            self.write_cell_repeat(td, "kind", "w5_cron_fleet", "airflow-k8s", 0, minutes=2.0)
            self.write_cell_repeat(td, "kind", "w5_cron_fleet", "airflow-k8s", 1, minutes=5.0)
            with self.assertRaises(rerun_plan.PlanError) as cm:
                rerun_plan.plan(td, ["kind/raw/measured/w5_cron_fleet/airflow-k8s"])
            self.assertIn("disagree on minutes", str(cm.exception))
            self.assertIn("repeat-01", str(cm.exception))

    def test_a_serial_cell_without_a_recorded_run_count_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            self.write_cell_repeat(td, "single-host", "w1_sequential", "rustflow", 0,
                                   pipelines=("w1_seq_d100ms",), runs_triggered=0)
            with self.assertRaises(rerun_plan.PlanError) as cm:
                rerun_plan.plan(td, ["single-host/raw/measured/w1_sequential/rustflow"])
            self.assertIn("--runs is not recorded", str(cm.exception))

    def test_the_cli_prints_the_plan_and_refuses_an_unknown_selector(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            self.write_cell_repeat(td, "kind", "w5_cron_fleet", "airflow-k8s", 0, minutes=2.0)
            self.write_cell_repeat(td, "kind", "w1_sequential", "airflow-k8s", 0, window=False)
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                rc = rerun_plan.main([str(td), "kind/raw/measured/w5_cron_fleet/airflow-k8s"])
            self.assertEqual(rc, 0)
            text = stdout.getvalue()
            self.assertIn("replaces kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00", text)
            self.assertIn(" --repeats 1 --minutes 2 --results <rerun-dir>", text)
            self.assertIn("round_overlay.py", text)
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                rc = rerun_plan.main([str(td), "kind/raw/measured/w5_cron_fleet", "--json"])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(stdout.getvalue())[0]["minutes"], 2)
            with contextlib.redirect_stderr(io.StringIO()) as err:
                rc = rerun_plan.main([str(td), "kind/raw/measured/w6_notify_branches"])
            self.assertEqual(rc, 2)
            self.assertIn("refused:", err.getvalue())
            with self.assertRaises(rerun_plan.PlanError) as cm:
                rerun_plan.plan(td, ["kind/raw/measured/w1_sequential/airflow-k8s"])
            self.assertIn("no recorded window.json", str(cm.exception))


    def test_a_kind_chart_cell_carries_the_pre_fetched_chart_on_its_command(self):
        tgz = "/mnt/d/rfbench/charts/airflow-1.22.0.tgz"
        entries = rerun_plan.plan(self.ROUND, [self.W5], chart_tgz=tgz)
        e = entries[0]
        self.assertEqual(e["chart_version"], "1.22.0")
        self.assertEqual(e["chart_tgz"], tgz)
        self.assertTrue(e["command"].startswith(
            f"AIRFLOW_CHART_TGZ={tgz} bash benchmarks/scripts/run_suite.sh --no-build "))
        self.assertIn(" --profile kind --engines airflow-k8s --workload w5_cron_fleet ", e["command"])
        self.assertIn(" --repeats 3 --minutes 2 --results <rerun-dir>", e["command"])

    def test_the_chart_version_is_the_run_suite_pin(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            rs = td / "run_suite.sh"
            rs.write_text('AIRFLOW_CHART_VERSION="${AIRFLOW_CHART_VERSION:-2.0.1}"\n', encoding="utf-8")
            tgz = "/mnt/d/rfbench/charts/airflow-2.0.1.tgz"
            e = rerun_plan.plan(self.ROUND, [self.W5], chart_tgz=tgz, run_suite=rs)[0]
            self.assertEqual(e["chart_version"], "2.0.1")
            self.assertTrue(e["command"].startswith(f"AIRFLOW_CHART_TGZ={tgz} bash "))
            with self.assertRaises(rerun_plan.PlanError) as cm:
                rerun_plan.plan(self.ROUND, [self.W5], run_suite=rs,
                                chart_tgz="/mnt/d/rfbench/charts/airflow-1.22.0.tgz")
            self.assertIn("airflow-1.22.0.tgz is not the pinned chart airflow-2.0.1.tgz",
                          str(cm.exception))

    def test_a_chart_tarball_of_another_version_is_refused(self):
        with self.assertRaises(rerun_plan.PlanError) as cm:
            rerun_plan.plan(self.ROUND, [self.W5], chart_tgz="/mnt/d/rfbench/charts/airflow-1.20.0.tgz")
        self.assertIn("airflow-1.20.0.tgz is not the pinned chart airflow-1.22.0.tgz",
                      str(cm.exception))
        self.assertIn("AIRFLOW_CHART_VERSION 1.22.0", str(cm.exception))

    def test_a_cell_that_does_not_install_the_chart_never_carries_it(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            self.write_cell_repeat(td, "kind", "w5_cron_fleet", "rustflow-k8s", 0, minutes=2.0)
            self.write_cell_repeat(td, "single-host", "w4_short_tasks_load", "airflow-local", 0,
                                   minutes=1.0, rate=30.0)
            tgz = "/mnt/d/rfbench/charts/airflow-1.22.0.tgz"
            e = rerun_plan.plan(td, ["kind/raw/measured"], chart_tgz=tgz)[0]
            self.assertEqual((e["engine"], e["chart_version"], e["chart_tgz"]),
                             ("rustflow-k8s", None, None))
            self.assertNotIn("AIRFLOW_CHART_TGZ", e["command"])
            e = rerun_plan.plan(td, ["single-host/raw/measured"], chart_tgz=tgz)[0]
            self.assertEqual((e["chart_version"], e["chart_tgz"]), (None, None))
            self.assertNotIn("AIRFLOW_CHART_TGZ", e["command"])

    def test_the_cli_names_the_chart_step_and_carries_the_tarball_when_given(self):
        with contextlib.redirect_stdout(io.StringIO()) as stdout:
            rc = rerun_plan.main([str(self.ROUND), self.W5])
        self.assertEqual(rc, 0)
        text = stdout.getvalue()
        self.assertIn("Airflow chart 1.22.0 (airflow-1.22.0.tgz)", text)
        self.assertIn("fetch_airflow_chart.py", text)
        self.assertIn("--chart-tgz", text)
        self.assertNotIn("AIRFLOW_CHART_TGZ=/", text)
        tgz = "/mnt/d/rfbench/charts/airflow-1.22.0.tgz"
        with contextlib.redirect_stdout(io.StringIO()) as stdout:
            rc = rerun_plan.main([str(self.ROUND), self.W5, "--chart-tgz", tgz, "--json"])
        self.assertEqual(rc, 0)
        e = json.loads(stdout.getvalue())[0]
        self.assertEqual((e["chart_version"], e["chart_tgz"]), ("1.22.0", tgz))
        self.assertTrue(e["command"].startswith(f"AIRFLOW_CHART_TGZ={tgz} bash "))
        with contextlib.redirect_stderr(io.StringIO()) as err:
            rc = rerun_plan.main([str(self.ROUND), self.W5,
                                  "--chart-tgz", "/mnt/d/rfbench/charts/airflow-1.20.0.tgz"])
        self.assertEqual(rc, 2)
        self.assertIn("not the pinned chart airflow-1.22.0.tgz", err.getvalue())


class FetchAirflowChartTests(unittest.TestCase):
    """RSI-020: the pinned Airflow chart a kind round needs is pre-fetched and
    digest-verified in one command, so the benchmark host never fetches it."""

    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.td = Path(td.name)
        self.src = self.td / "src" / "airflow-1.22.0.tgz"
        self.src.parent.mkdir()
        self.src.write_bytes(b"fake helm chart tarball\n")
        self.digest = fetch_airflow_chart.sha256_file(self.src)
        self.out = self.td / "charts"

    def index_text(self, url=None, digest=None, version="1.22.0"):
        url = url or self.src.as_uri()
        digest = digest if digest is not None else self.digest
        return "\n".join([
            "apiVersion: v1",
            "entries:",
            "  airflow:",
            "  - annotations:",
            "      artifacthub.io/changes: |",
            "        - description: a dash line inside the annotations block",
            "          is not a chart entry",
            "    apiVersion: v2",
            "    appVersion: 3.2.2",
            "    digest: sha256:" + digest,
            "    name: airflow",
            "    urls:",
            "    - " + url,
            f"    version: {version}",
            "  - apiVersion: v2",
            "    digest: " + "0" * 64,
            "    name: airflow",
            "    urls:",
            "    - file:///no/such/airflow-1.21.0.tgz",
            "    version: 1.21.0",
            "  other:",
            "  - apiVersion: v2",
            "    digest: " + "1" * 64,
            "    name: other",
            "    urls:",
            "    - https://example.invalid/other-1.0.0.tgz",
            "    version: 1.0.0",
            "generated: 2026-12-31T00:00:00Z",
            "",
        ])

    def write_index(self, text=None):
        path = self.td / "index.yaml"
        path.write_text(text if text is not None else self.index_text(), encoding="utf-8")
        return path

    def run_main(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = fetch_airflow_chart.main([str(a) for a in args])
        return rc, out.getvalue(), err.getvalue()

    def test_the_pinned_version_is_read_from_run_suite(self):
        self.assertEqual(
            fetch_airflow_chart.pinned_version(BENCH / "scripts" / "run_suite.sh"), "1.22.0")

    def test_the_entry_is_picked_out_of_a_helm_index_with_other_charts_and_annotations(self):
        found = fetch_airflow_chart.entries(self.index_text())
        self.assertEqual([e["version"] for e in found], ["1.22.0", "1.21.0"])
        chart = fetch_airflow_chart.pick(found, "1.22.0")
        self.assertEqual(chart["digest"], self.digest)  # the sha256: prefix is stripped
        self.assertEqual(chart["urls"], [self.src.as_uri()])

    def test_an_unknown_version_is_refused_naming_the_newest_versions(self):
        with self.assertRaises(fetch_airflow_chart.ChartError) as cm:
            fetch_airflow_chart.pick(fetch_airflow_chart.entries(self.index_text()), "9.9.9")
        self.assertIn("airflow 9.9.9 is not in the index", str(cm.exception))
        self.assertIn("newest versions held: 1.22.0, 1.21.0", str(cm.exception))

    def test_the_download_is_verified_and_prints_the_env_line(self):
        idx = self.write_index()
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out)
        self.assertEqual(rc, 0, err)
        dest = self.out / "airflow-1.22.0.tgz"
        self.assertEqual(dest.read_bytes(), self.src.read_bytes())
        self.assertIn("chart: airflow 1.22.0 (downloaded)", out)
        self.assertIn(f"sha256: verified ({self.digest})", out)
        self.assertIn(f"AIRFLOW_CHART_TGZ={dest.as_posix()}", out)
        self.assertEqual(sorted(p.name for p in self.out.iterdir()), ["airflow-1.22.0.tgz"])
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out, "--json")
        self.assertEqual(rc, 0, err)
        result = json.loads(out)
        self.assertEqual((result["version"], result["status"], result["digest"]),
                         ("1.22.0", "present", self.digest))

    def test_a_download_whose_sha256_differs_from_the_digest_is_refused_and_leaves_nothing(self):
        idx = self.write_index(self.index_text(digest="2" * 64))
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out)
        self.assertEqual(rc, 2)
        self.assertIn("does not match the index digest", err)
        self.assertEqual(list(self.out.iterdir()), [])  # neither the tarball nor a .part file

    def test_an_already_verified_tarball_is_reused_without_downloading(self):
        self.out.mkdir()
        (self.out / "airflow-1.22.0.tgz").write_bytes(self.src.read_bytes())
        idx = self.write_index(self.index_text(url="file:///no/such/airflow-1.22.0.tgz"))
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out)
        self.assertEqual(rc, 0, err)
        self.assertIn("(present)", out)
        self.assertIn(f"AIRFLOW_CHART_TGZ={(self.out / 'airflow-1.22.0.tgz').as_posix()}", out)

    def test_an_existing_file_that_does_not_match_the_digest_is_refused_naming_both(self):
        self.out.mkdir()
        tampered = self.out / "airflow-1.22.0.tgz"
        tampered.write_bytes(b"not the chart\n")
        rc, out, err = self.run_main("--index-file", self.write_index(), "--out-dir", self.out)
        self.assertEqual(rc, 2)
        self.assertIn("existing file does not match the index digest", err)
        self.assertIn(fetch_airflow_chart.sha256_file(tampered), err)
        self.assertIn(self.digest, err)
        self.assertEqual(tampered.read_bytes(), b"not the chart\n")

    def test_check_writes_nothing_and_exits_one_until_the_tarball_is_verified(self):
        idx = self.write_index()
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out, "--check")
        self.assertEqual(rc, 1)
        self.assertIn("not present:", out)
        self.assertFalse(self.out.exists())
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out)
        self.assertEqual(rc, 0, err)
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out, "--check")
        self.assertEqual(rc, 0, err)
        self.assertIn("(present)", out)

    def test_a_missing_index_and_an_index_without_the_chart_are_refused(self):
        rc, out, err = self.run_main("--index-file", self.td / "nope.yaml", "--out-dir", self.out)
        self.assertEqual(rc, 2)
        self.assertIn("index file not found", err)
        idx = self.write_index("apiVersion: v1\nentries:\n  other:\n  - version: 1.0.0\n")
        rc, out, err = self.run_main("--index-file", idx, "--out-dir", self.out)
        self.assertEqual(rc, 2)
        self.assertIn("airflow 1.22.0 is not in the index", err)
        rc, out, err = self.run_main("--index-file", self.write_index(), "--out-dir", self.out,
                                     "--version", "1.21.0")
        self.assertEqual(rc, 2)
        self.assertIn("cannot download file:///no/such/airflow-1.21.0.tgz", err)


class NodePreflightTests(unittest.TestCase):
    """RSI-023: read-only readiness check for a kind re-run host."""

    SCRIPT = BENCH / "scripts" / "node_preflight.py"
    PIN = 'AIRFLOW_CHART_VERSION="${AIRFLOW_CHART_VERSION:-1.22.0}"\n'

    def make_checkout(self, root, *, driver="def close_cron_window(e, p, m, d):\n",
                      summarize="def post_window():\n", skip=()):
        root = Path(root)
        for rel in node_preflight.REQUIRED_FILES:
            if rel in skip:
                continue
            p = root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(self.PIN if rel.endswith("run_suite.sh") else "#!/bin/sh\n", encoding="utf-8")
        for rel, text in (("benchmarks/scripts/driver.py", driver),
                          ("benchmarks/scripts/summarize.py", summarize)):
            if rel in skip or text is None:
                continue
            p = root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(text, encoding="utf-8")
        return root

    def make_chart(self, root, name="airflow-1.22.0.tgz"):
        chart = Path(root) / name
        chart.write_bytes(b"chart")
        return chart

    def fake_probe(self, *, missing_tools=(), missing_images=(), not_exec=()):
        def probe(argv):
            if argv[0] == "which":
                return (1, "") if argv[1] in missing_tools else (0, f"/usr/bin/{argv[1]}")
            if argv[0] == "test":
                return (1, "") if any(str(argv[2]).endswith(x) for x in not_exec) else (0, "")
            if argv[0] == "docker":
                return (1, "") if argv[-1] in missing_images else (0, "sha256:abc")
            raise AssertionError(argv)
        return probe

    def ready(self, root, *, driver="def close_cron_window(e, p, m, d):\n",
              summarize="def post_window():\n", skip=(), **probe_kw):
        with tempfile.TemporaryDirectory() as chart_dir:
            chart = self.make_chart(chart_dir)
            checkout = self.make_checkout(root, driver=driver, summarize=summarize, skip=skip)
            return node_preflight.check(checkout, chart=str(chart), probe_fn=self.fake_probe(**probe_kw))

    def item(self, result, name):
        return next(c for c in result["checks"] if c["name"] == name)

    def test_a_checkout_with_the_fix_the_pinned_chart_and_the_tools_reads_ready(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td)
            self.assertTrue(res["ready"], node_preflight.render(res))
            self.assertEqual(res["failed"], [])
            self.assertEqual(res["chart_version"], "1.22.0")
            text = node_preflight.render(res)
            self.assertTrue(text.startswith("READY: "))
            self.assertIn("chart 1.22.0", text)
            self.assertTrue(self.item(res, "harness:benchmarks/scripts/driver.py")["ok"])
            self.assertTrue(self.item(res, "harness:benchmarks/scripts/summarize.py")["ok"])
            self.assertTrue(self.item(res, "chart:tarball")["ok"])

    def test_a_stale_driver_without_the_drain_fix_is_not_ready_naming_the_refresh(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, driver="def drain_first():\n")
            self.assertFalse(res["ready"])
            self.assertIn("harness:benchmarks/scripts/driver.py", res["failed"])
            entry = self.item(res, "harness:benchmarks/scripts/driver.py")
            self.assertIn("close_cron_window", entry["detail"])
            self.assertIn("git fetch https://github.com/wcr2000/rust-flow.git main", entry["fix"])
            rendered = node_preflight.render(res)
            self.assertTrue(rendered.startswith("NOT READY: "))
            self.assertIn("fix: ", rendered)

    def test_a_stale_summarizer_without_post_window_is_not_ready(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, summarize="def scope():\n")
            self.assertFalse(res["ready"])
            self.assertIn("harness:benchmarks/scripts/summarize.py", res["failed"])
            self.assertIn("post_window", self.item(res, "harness:benchmarks/scripts/summarize.py")["detail"])

    def test_a_checkout_without_the_rerun_tooling_is_not_ready_naming_the_file(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, skip=("benchmarks/scripts/rerun_plan.py",))
            self.assertFalse(res["ready"])
            self.assertIn("file:benchmarks/scripts/rerun_plan.py", res["failed"])
            self.assertIn("git fetch", self.item(res, "file:benchmarks/scripts/rerun_plan.py")["fix"])

    def test_the_chart_is_required_for_airflow_kind_cells_and_ignored_for_rustflow(self):
        with tempfile.TemporaryDirectory() as td:
            checkout = self.make_checkout(td)
            res = node_preflight.check(checkout, chart=None, engine="airflow-k8s",
                                       probe_fn=self.fake_probe())
            self.assertFalse(res["ready"])
            entry = self.item(res, "chart:tarball")
            self.assertIn("airflow-1.22.0.tgz", entry["detail"])
            self.assertIn("fetch_airflow_chart.py", entry["fix"])
            res2 = node_preflight.check(checkout, chart=None, engine="rustflow-k8s",
                                        probe_fn=self.fake_probe())
            self.assertTrue(res2["ready"], node_preflight.render(res2))
            self.assertIn("does not install", self.item(res2, "chart:tarball")["detail"])

    def test_a_chart_tarball_of_another_version_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            checkout = self.make_checkout(td)
            chart = self.make_chart(td, "airflow-1.20.0.tgz")
            res = node_preflight.check(checkout, chart=str(chart), probe_fn=self.fake_probe())
            self.assertFalse(res["ready"])
            self.assertIn("chart:tarball", res["failed"])
            self.assertIn("not the pinned chart airflow-1.22.0.tgz",
                          self.item(res, "chart:tarball")["detail"])

    def test_a_non_executable_env_manifest_is_not_ready_with_the_chmod_fix(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, not_exec=("env_manifest.sh",))
            self.assertFalse(res["ready"])
            self.assertIn("exec:benchmarks/scripts/env_manifest.sh", res["failed"])
            self.assertIn("chmod +x", self.item(res, "exec:benchmarks/scripts/env_manifest.sh")["fix"])

    def test_a_missing_image_is_not_ready_naming_it_and_the_build(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, missing_images=("rustflow-bench/airflow:3.1.7",))
            self.assertFalse(res["ready"])
            self.assertIn("image:rustflow-bench/airflow:3.1.7", res["failed"])
            fix = self.item(res, "image:rustflow-bench/airflow:3.1.7")["fix"]
            self.assertIn("docker build -f benchmarks/config/airflow/Dockerfile", fix)

    def test_a_missing_kind_tool_is_not_ready(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.ready(td, missing_tools=("kind",))
            self.assertFalse(res["ready"])
            self.assertIn("tool:kind", res["failed"])
            self.assertIn("install kind", self.item(res, "tool:kind")["fix"])

    def test_the_cli_prints_json_and_exits_one_on_a_checkout_without_the_fix(self):
        with tempfile.TemporaryDirectory() as td:
            checkout = self.make_checkout(td, driver="def stale():\n", summarize="def stale():\n")
            done = subprocess.run([sys.executable, str(self.SCRIPT), "--checkout", str(checkout),
                                   "--json"], capture_output=True, text=True, timeout=60)
            self.assertEqual(done.returncode, 1, done.stderr)
            data = json.loads(done.stdout)
            self.assertFalse(data["ready"])
            self.assertIn("harness:benchmarks/scripts/driver.py", data["failed"])
            self.assertIn("harness:benchmarks/scripts/summarize.py", data["failed"])
            self.assertTrue(all({"name", "ok", "detail", "fix"} <= set(c) for c in data["checks"]))


class RoundSummaryTests(unittest.TestCase):
    """RSI-024: the publication summary of a round is built from its recorded
    files only when criterion 3 of benchmarks/PLAN.md is met."""

    SCRIPT = BENCH / "scripts" / "round_summary.py"

    def write_repeat(self, root, profile, workload, engine, repeat, *, states=None,
                     passed=True, metrics=None, expected_by_design=False):
        d = root / profile / "raw" / "measured" / workload / engine / f"repeat-{repeat:02d}"
        d.mkdir(parents=True, exist_ok=True)
        summary = {
            "run_states": states or {"succeeded": 4},
            "correctness": {"pass": passed, "bad_hash": 0, "successful_attempts_without_effect": 0,
                            "duplicate_effects": 0, "runs_not_finished": 0,
                            "runs_missing_in_engine": 0, "failed_attempts": 0,
                            "tasks_not_started": 0,
                            "failures_expected_by_design": expected_by_design},
        }
        if metrics is not None:
            summary["metrics_ms"] = metrics
        (d / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
        return d

    def write_manifest(self, root, profile, limits=None, durability=None):
        raw = {"profile": profile, "collected_utc": "2026-12-21T10:02:52Z",
               "host": {"os": "Ubuntu 24.04 LTS", "kernel": "6.6.87", "cpu_model": "Test CPU",
                        "cpus_online": 16, "mem_total": "24608956 kB"},
               "tools": {"docker": "29.1.3",
                         "kubectl": "Client Version: v1.34.1\nKustomize: v5.7.1"},
               "repo": {"commit": "63319a5e8f6afe582ee2f946800325c137569e2d", "dirty": False,
                        "cargo_lock_sha256": "c7675978  /x/Cargo.lock",
                        "workloads_sha256": "5119c69e  /x/workloads.json"},
               "images": {"rustflow": "sha256:3a6d", "airflow": "sha256:aba1"},
               "airflow_chart_version": "1.22.0"}
        raw["host"].update(limits or {})
        if durability is not None:
            raw["durability"] = durability
        d = root / profile / "raw" / "measured"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"manifest-{profile}.json").write_text(json.dumps(raw), encoding="utf-8")

    def series(self, i):
        """Repeat i's metrics: three repeats make an even 100/110/120 ladder."""
        return {"first_user_ms": {"n": 10, "p50": 100.0 + 10 * i, "p95": 200.0 + 10 * i,
                                  "p99": 300.0 + 10 * i, "min": 1.0, "max": 400.0},
                "dispatch_ms": {"n": 0, "p50": None, "p95": None, "p99": None,
                                "min": None, "max": None}}

    def met_round(self, root, repeats=3, w3_repeats=1):
        """A complete round (both profiles, six setups, w3) that passes criterion 3."""
        for profile, engines in criterion3_gate.PLAN_SETUPS.items():
            for e in engines:
                for rep in range(w3_repeats):
                    self.write_repeat(root, profile, "w3_retry_timeout", e, rep,
                                      states={"failed": 1}, expected_by_design=True)
                for rep in range(repeats):
                    metrics = (self.series(rep) if (profile, e) == ("single-host", "rustflow")
                               else None)
                    self.write_repeat(root, profile, "w1_sequential", e, rep, metrics=metrics)

    def run_main(self, *args):
        return subprocess.run([sys.executable, str(self.SCRIPT), *args],
                              capture_output=True, text=True, timeout=60)

    def cell(self, result, profile, workload, engine):
        return next(c for c in result["cells"]
                    if (c["profile"], c["workload"], c["engine"]) == (profile, workload, engine))

    def test_a_met_round_summarises_versions_correctness_and_across_repeat_stats(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host")
            self.write_manifest(root, "kind")
            result = round_summary.build(root)
            self.assertTrue(result["publishable"])
            self.assertEqual(result["scope"]["repeats"], 24)
            self.assertEqual(result["scope"]["cells"], 12)
            self.assertEqual(result["scope"]["profiles"], ["kind", "single-host"])
            self.assertTrue(result["scope"]["coverage"]["complete"])
            cell = self.cell(result, "single-host", "w1_sequential", "rustflow")
            self.assertEqual((cell["repeats"], cell["passed"]), (3, 3))
            self.assertEqual(cell["raw"], [f"single-host/raw/measured/w1_sequential/rustflow/"
                                           f"repeat-{i:02d}" for i in range(3)])
            first = cell["metrics"]["first_user_ms"]
            self.assertEqual((first["repeats"], first["n"]), (3, 30))
            self.assertEqual(first["p50"], {"median": 110.0, "iqr": 10.0, "q1": 105.0,
                                            "q3": 115.0, "min": 100.0, "max": 120.0})
            self.assertEqual(first["p95"]["median"], 210.0)
            self.assertEqual(first["p99"]["median"], 310.0)
            dispatch = cell["metrics"]["dispatch_ms"]
            self.assertEqual((dispatch["repeats"], dispatch["n"], dispatch["p50"]), (0, 0, None))
            text = round_summary.render(result)
            self.assertNotIn("None", text)
            self.assertEqual(text.splitlines()[0],
                             "# RustFlow benchmark round round — publication summary")
            self.assertIn("Criterion 3 of benchmarks/PLAN.md: MET", text)
            self.assertIn("coverage complete — every profile and setup of PLAN.md", text)
            self.assertIn("- host: Ubuntu 24.04 LTS, kernel 6.6.87, Test CPU (16 CPUs)", text)
            self.assertIn("- tools: docker 29.1.3, kubectl Client Version: v1.34.1 Kustomize: v5.7.1",
                          text)
            self.assertIn("- images: airflow sha256:aba1, rustflow sha256:3a6d", text)
            self.assertIn("### single-host / w1_sequential / rustflow — 3/3 repeats pass", text)
            self.assertIn("- first_user_ms (repeats 3, pooled n 30): p50 110.00 [10.00], "
                          "p95 210.00 [10.00], p99 310.00 [10.00]", text)
            self.assertIn("- dispatch_ms: unmeasured", text)
            self.assertIn("repeats passing the correctness gate: 24/24", text)
            self.assertIn("failed repeats: 0", text)
            self.assertIn("lost or duplicated runs: 0", text)
            self.assertIn("w3_retry_timeout outcomes, single-host:", text)
            self.assertIn("unmeasured metrics: single-host/w1_sequential/rustflow: dispatch_ms", text)

    def test_the_committed_round_is_refused_and_nothing_is_written(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "summary.md"
            committed = BENCH / "results" / "2026-12-21" / "63319a5"
            res = self.run_main(str(committed), "--out", str(out))
            self.assertEqual(res.returncode, 2)
            self.assertEqual(res.stdout, "")
            self.assertIn("criterion 3 is NOT MET", res.stderr)
            self.assertIn("repeat(s) failed the correctness gate", res.stderr)
            self.assertFalse(out.exists())
            checked = self.run_main(str(committed), "--check", "--out", str(out))
            self.assertEqual(checked.returncode, 1)
            self.assertFalse(out.exists())
            result = round_summary.build(committed)
            self.assertFalse(result["publishable"])
            self.assertEqual(result["blockers"], ["3 repeat(s) failed the correctness gate"])

    def test_check_exits_zero_on_a_met_round(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            res = self.run_main(str(root), "--check")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertTrue(res.stdout.startswith(
                "# RustFlow benchmark round r — publication summary"))

    def test_json_and_out_write_only_for_a_publishable_round(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            root = td / "r"
            self.met_round(root)
            out = td / "summary.json"
            res = self.run_main(str(root), "--json", "--out", str(out))
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(res.stdout.strip(), f"wrote {out}")
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertTrue(data["publishable"])
            self.assertEqual(data["scope"]["repeats"], 24)
            self.assertEqual(self.cell(data, "single-host", "w1_sequential", "rustflow")
                             ["metrics"]["first_user_ms"]["p50"]["median"], 110.0)

    def test_caveats_are_carried_into_the_summary(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            res = self.run_main(str(root), "--caveat", "shared WSL2 host",
                                "--caveat", "reduced scope, below protocol repeats")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn("## Caveats\n- shared WSL2 host\n"
                          "- reduced scope, below protocol repeats", res.stdout)
            self.assertEqual(round_summary.build(root, caveats=["x"])["caveats"], ["x"])

    def test_a_missing_manifest_is_reported_not_invented(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertEqual(result["versions"], {"kind": None, "single-host": None})
            text = round_summary.render(result)
            self.assertEqual(text.count("- manifest: not recorded"), 2)

    def test_a_repeat_without_metrics_ms_renders_none_recorded(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            result = round_summary.build(root)
            cell = self.cell(result, "single-host", "w1_sequential", "airflow-local")
            self.assertEqual(cell["metrics"], {})
            text = round_summary.render(result)
            self.assertIn("### single-host / w1_sequential / airflow-local — 3/3 repeats pass\n"
                          "- workload: not recorded — no recorded window.json in "
                          "single-host/raw/measured/w1_sequential/airflow-local/repeat-00; "
                          "the re-run parameters are not recorded\n"
                          "- raw: single-host/raw/measured/w1_sequential/airflow-local/repeat-00",
                          text)
            self.assertIn("airflow-local/repeat-02\n- metrics: none recorded", text)

    def test_a_repeat_that_measured_nothing_adds_no_n_and_stays_null(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            empty = {"first_user_ms": {"n": 0, "p50": None, "p95": None, "p99": None,
                                       "min": None, "max": None}}
            self.write_repeat(root, "single-host", "w1_sequential", "rustflow", 2,
                              metrics=empty)
            result = round_summary.build(root)
            first = self.cell(result, "single-host", "w1_sequential", "rustflow")["metrics"]["first_user_ms"]
            self.assertEqual((first["repeats"], first["n"]), (2, 20))
            self.assertEqual(first["p50"]["median"], 105.0)
            self.assertEqual(first["p50"]["iqr"], 5.0)

    def test_a_missing_round_directory_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            res = self.run_main(str(Path(td) / "missing"))
            self.assertEqual(res.returncode, 2)
            self.assertIn("not a directory", res.stderr)

    def write_resources(self, root, profile, workload, engine, repeat, *,
                        peak=None, cpu=None, total_p50=None, components=None):
        p = (root / profile / "raw" / "measured" / workload / engine
             / f"repeat-{repeat:02d}" / "summary.json")
        summary = json.loads(p.read_text(encoding="utf-8"))
        summary["resources"] = {
            "components": components or {},
            "total_mem_mib": {"n": 10 if total_p50 is not None else 0, "p50": total_p50,
                              "p95": total_p50, "p99": total_p50, "min": total_p50,
                              "max": total_p50},
            "total_peak_mib": peak, "total_cpu_seconds": cpu}
        p.write_text(json.dumps(summary), encoding="utf-8")

    def test_resources_are_reported_per_cell_across_repeats(self):
        """RSI-026: the summary carries the memory and CPU the repeats recorded."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            for i in range(3):
                self.write_resources(root, "single-host", "w1_sequential", "rustflow", i,
                                     peak=100.0 + 10 * i, cpu=1.0 + i, total_p50=50.0 + 5 * i,
                                     components={"rustflow": {"mem_mib": {"p50": 50.0 + 5 * i}}})
            result = round_summary.build(root)
            res = self.cell(result, "single-host", "w1_sequential", "rustflow")["resources"]
            self.assertEqual(res["repeats"], 3)
            self.assertEqual(res["peak_mib"], {"median": 110.0, "min": 100.0, "max": 120.0,
                                               "repeats": 3})
            self.assertEqual(res["cpu_seconds"]["median"], 2.0)
            self.assertEqual(res["total_mem_p50_mib"]["median"], 55.0)
            self.assertEqual(res["core_mem_p50_mib"]["median"], 55.0)
            text = round_summary.render(result)
            self.assertIn("- resources (repeats 3): peak MiB 110.00 [100.00-120.00], "
                          "core mem MiB p50 55.00 [50.00-60.00], total mem MiB p50 55.00 "
                          "[50.00-60.00], CPU-s 2.00 [1.00-3.00]", text)
            # the cells whose repeats recorded no resources read unmeasured, never 0
            self.assertEqual(self.cell(result, "kind", "w1_sequential", "rustflow-k8s")
                             ["resources"]["repeats"], 0)
            self.assertEqual(text.count("- resources: unmeasured"), 11)
            self.assertIn("unmeasured resources (no repeat recorded a sample): "
                          "kind/w1_sequential/airflow-k8s", text)
            self.assertIn("(summary.json, window.json, attempts.csv, effects.jsonl, samples.csv, "
                          "driver.log, summary.log)", text)

    def test_core_memory_excludes_per_task_pods(self):
        """RSI-026: core memory is the sampled total less the coarse task-pods component."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            self.write_resources(root, "kind", "w1_sequential", "airflow-k8s", 0,
                                 peak=4622.0, cpu=1912.85, total_p50=3017.0,
                                 components={"api-server": {"mem_mib": {"p50": 327.0}},
                                             "task-pods": {"mem_mib": {"p50": 1626.0}}})
            result = round_summary.build(root)
            res = self.cell(result, "kind", "w1_sequential", "airflow-k8s")["resources"]
            self.assertEqual((res["repeats"], res["core_mem_p50_mib"]["median"],
                              res["total_mem_p50_mib"]["median"]), (1, 1391.0, 3017.0))
            text = round_summary.render(result)
            self.assertIn("- resources (repeats 1): peak MiB 4622.00 [4622.00-4622.00], "
                          "core mem MiB p50 1391.00 [1391.00-1391.00], total mem MiB p50 "
                          "3017.00 [3017.00-3017.00], CPU-s 1912.85 [1912.85-1912.85]", text)

    def test_a_repeat_without_resource_samples_stays_unmeasured(self):
        """The kind rustflow-k8s shape records ``components {}`` and nulls, never zeros."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            for i in range(3):
                self.write_resources(root, "kind", "w1_sequential", "rustflow-k8s", i)
            result = round_summary.build(root)
            res = self.cell(result, "kind", "w1_sequential", "rustflow-k8s")["resources"]
            self.assertEqual(res["repeats"], 0)
            self.assertEqual((res["peak_mib"], res["core_mem_p50_mib"], res["total_mem_p50_mib"],
                              res["cpu_seconds"]), (None, None, None, None))
            text = round_summary.render(result)
            block = text.split("### kind / w1_sequential / rustflow-k8s")[1].split("###")[0]
            self.assertEqual(block.strip().splitlines()[-1], "- resources: unmeasured")

    def test_committed_round_resources_match_the_recorded_readme_numbers(self):
        """The aggregate reproduces the committed 2026-12-21 README's peak and CPU-s row."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        d = base / "single-host" / "raw" / "measured" / "w1_sequential" / "rustflow"
        summaries = [json.loads((d / f"repeat-{i:02d}" / "summary.json").read_text(encoding="utf-8"))
                     for i in range(5)]
        res = round_summary.cell_resources(summaries)
        self.assertEqual(res["repeats"], 5)
        self.assertEqual(round(res["peak_mib"]["median"], 1), 15.0)
        self.assertEqual((round(res["peak_mib"]["min"], 1), round(res["peak_mib"]["max"], 1)),
                         (8.2, 15.7))
        self.assertEqual(round(res["cpu_seconds"]["median"], 2), 0.78)
        kind = base / "kind" / "raw" / "measured" / "w4_short_tasks_load" / "airflow-k8s"
        summaries = [json.loads((kind / f"repeat-{i:02d}" / "summary.json").read_text(encoding="utf-8"))
                     for i in range(3)]
        res = round_summary.cell_resources(summaries)
        self.assertEqual(round(res["peak_mib"]["median"]), 4584)
        self.assertEqual(round(res["core_mem_p50_mib"]["median"]), 1158)
        self.assertEqual(round(res["total_mem_p50_mib"]["median"]), 3017)


    def write_overlay(self, root, replaced, rerun_manifests=None,
                      rerun="/mnt/d/rfbench/results/b12-kind-w5"):
        (root / "overlay.json").write_text(json.dumps({
            "base": "benchmarks/results/2026-12-21/63319a5", "overlay": rerun,
            "replaced": list(replaced), "sources": {r: r for r in replaced},
            "rerun_manifests": rerun_manifests or {}}), encoding="utf-8")

    def test_an_overlaid_round_states_the_rerun_and_its_manifest(self):
        """RSI-025: a re-run's repeats are not published under the round's manifest."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "merged"
            self.met_round(root)
            self.write_manifest(root, "kind")
            self.write_manifest(root, "single-host")
            replaced = [f"kind/raw/measured/w1_sequential/airflow-k8s/repeat-{i:02d}"
                        for i in range(3)]
            self.write_overlay(root, replaced, {"kind": {
                "path": "manifest-kind.json", "collected_utc": "2027-01-01T03:00:00Z",
                "host": {"os": "Ubuntu 24.04 LTS", "kernel": "6.6.87",
                         "cpu_model": "Dedicated Node CPU", "cpus_online": 8,
                         "mem_total": "16777216 kB"},
                "tools": {"docker": "29.1.3"}}})
            result = round_summary.build(root)
            self.assertTrue(result["publishable"])
            self.assertEqual(result["overlay"]["profiles"], {"kind": 3})
            self.assertEqual(result["overlay"]["rerun"], "/mnt/d/rfbench/results/b12-kind-w5")
            self.assertEqual(result["overlay"]["rerun_manifests"]["kind"]["path"],
                             "manifest-kind.json")
            text = round_summary.render(result)
            self.assertIn("Overlay: 3 repeat(s) re-run from `/mnt/d/rfbench/results/b12-kind-w5` "
                          "(kind 3) — `overlay.json`", text)
            self.assertIn("- host: Ubuntu 24.04 LTS, kernel 6.6.87, Test CPU (16 CPUs)", text)
            kind = text.split("### kind", 1)[1].split("### single-host", 1)[0]
            self.assertIn("- re-run manifest (3 overlaid repeat(s)): `manifest-kind.json` "
                          "(collected 2027-01-01T03:00:00Z)", kind)
            self.assertIn("- re-run host: Ubuntu 24.04 LTS, kernel 6.6.87, "
                          "Dedicated Node CPU (8 CPUs)", kind)
            self.assertIn("- re-run tools: docker 29.1.3", kind)
            single = text.split("### single-host", 1)[1].split("## Measured", 1)[0]
            self.assertNotIn("re-run", single)

    def test_an_overlaid_round_without_a_rerun_manifest_says_it_is_not_recorded(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "merged"
            self.met_round(root)
            self.write_manifest(root, "kind")
            self.write_overlay(root, ["kind/raw/measured/w1_sequential/airflow-k8s/repeat-00"])
            text = round_summary.render(round_summary.build(root))
            kind = text.split("### kind", 1)[1].split("### single-host", 1)[0]
            self.assertIn("- re-run manifest (1 overlaid repeat(s)): not recorded — the manifest "
                          "above is not the environment of the overlaid repeats", kind)

    def test_a_round_without_overlay_json_reports_no_overlay(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertIsNone(result["overlay"])
            self.assertNotIn("Overlay:", round_summary.render(result))

    def test_an_unreadable_overlay_json_is_reported_not_ignored(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            (root / "overlay.json").write_text("{", encoding="utf-8")
            result = round_summary.build(root)
            self.assertFalse(result["overlay"]["readable"])
            self.assertIn("Overlay: `overlay.json` is present but unreadable",
                          round_summary.render(result))

    def write_window(self, root, profile, workload, engine, *, minutes=2.0, pipelines=None):
        for d in (root / profile / "raw" / "measured" / workload / engine).glob("repeat-*"):
            (d / "window.json").write_text(json.dumps({
                "workload": workload, "kind": "window", "minutes": minutes,
                "rate_per_minute": None, "pipelines": pipelines or ["w1_seq_d100ms",
                                                                     "w1_seq_d1s"]}),
                encoding="utf-8")

    def test_reproduction_section_derives_each_cells_recorded_command(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertEqual(len(result["reproduction"]), 12)
            self.assertTrue(all(r["command"] is None and "no recorded window.json" in r["error"]
                                for r in result["reproduction"]))
            text = round_summary.render(result)
            self.assertIn("## Reproduction and reviewer\n", text)
            self.assertIn("- single-host/w1_sequential/rustflow: not derived — no recorded "
                          "window.json", text)
            self.write_window(root, "single-host", "w1_sequential", "rustflow")
            self.write_window(root, "kind", "w1_sequential", "airflow-k8s")
            result = round_summary.build(root)
            rustflow = next(r for r in result["reproduction"]
                            if (r["profile"], r["workload"], r["engine"]) ==
                            ("single-host", "w1_sequential", "rustflow"))
            self.assertEqual(rustflow["command"],
                             "bash benchmarks/scripts/run_suite.sh --no-build --profile "
                             "single-host --engines rustflow --workload w1_sequential "
                             "--pipelines w1_seq_d100ms,w1_seq_d1s --repeats 3 --minutes 2 "
                             "--results <rerun-dir>")
            airflow = next(r for r in result["reproduction"]
                           if (r["profile"], r["workload"], r["engine"]) ==
                           ("kind", "w1_sequential", "airflow-k8s"))
            self.assertEqual(airflow["chart_version"], "1.22.0")
            text = round_summary.render(result)
            self.assertIn("- kind/w1_sequential/airflow-k8s: `bash benchmarks/scripts/"
                          "run_suite.sh --no-build --profile kind --engines airflow-k8s "
                          "--workload w1_sequential --pipelines w1_seq_d100ms,w1_seq_d1s "
                          "--repeats 3 --minutes 2 --results <rerun-dir>` — installs Airflow "
                          "chart 1.22.0", text)
            self.assertIn("AIRFLOW_CHART_TGZ= only from rerun_plan.py --chart-tgz", text)

    def test_reviewer_is_not_recorded_until_named(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "r"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertIsNone(result["reviewer"])
            self.assertIn("- reviewer: not recorded — name the maintainer who reviewed the "
                          "round before publication (`--reviewer NAME`)",
                          round_summary.render(result))
            named = self.run_main(str(root), "--reviewer", "wcr2000 (maintainer)")
            self.assertEqual(named.returncode, 0, named.stderr)
            self.assertIn("- reviewer: wcr2000 (maintainer)\n", named.stdout)
            self.assertNotIn("not recorded — name the maintainer", named.stdout)
            data = self.run_main(str(root), "--reviewer", "wcr2000 (maintainer)", "--json")
            self.assertEqual(json.loads(data.stdout)["reviewer"], "wcr2000 (maintainer)")


    def test_each_metric_line_prints_the_across_repeat_min_max(self):
        """RSI-028: the protocol's Run sequence step 5 asks for median, IQR and
        min/max across repeats; the min-max is rendered beside the median [IQR]."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            text = round_summary.render(round_summary.build(root))
            self.assertIn("- first_user_ms (repeats 3, pooled n 30): p50 110.00 [10.00], "
                          "p95 210.00 [10.00], p99 310.00 [10.00]; across-repeat min-max: "
                          "p50 100.00-120.00, p95 200.00-220.00, p99 300.00-320.00", text)
            self.assertIn("## Measured values (ms; median [IQR] across repeats of the "
                          "per-repeat p50/p95/p99, pooled n; across-repeat min-max of each "
                          "percentile)", text)
            self.assertIn("- dispatch_ms: unmeasured", text)
            self.assertNotIn("unmeasured, pooled", text)

    def test_committed_round_metric_min_max_matches_the_recorded_repeats(self):
        """The min-max on a metric line is the min and max of the recorded per-repeat values."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        d = base / "single-host" / "raw" / "measured" / "w1_sequential" / "rustflow"
        summaries = [json.loads((d / f"repeat-{i:02d}" / "summary.json").read_text(encoding="utf-8"))
                     for i in range(5)]
        rec = round_summary.cell_metrics(summaries)["first_task_ms"]
        values = [float(s["metrics_ms"]["first_task_ms"]["p50"]) for s in summaries]
        self.assertEqual((rec["p50"]["min"], rec["p50"]["max"]), (min(values), max(values)))
        line = round_summary._metric_line("first_task_ms", rec)
        self.assertIn("- first_task_ms (repeats 5, pooled n 20): p50 70.00 [47.00], "
                      "p95 151.00 [7.00], p99 151.00 [7.00]; across-repeat min-max: "
                      "p50 22.00-101.00, p95 105.00-204.00, p99 105.00-204.00", line)

    def write_b02(self, root, profile, engine, *, cold=(700.0, 720.0),
                  warm=((900.0, 600.0, 280.0), (940.0, 640.0, 300.0)), passed=True):
        """A B02 sweep summary (cold/warm starts) in the round's recorded shape."""
        d = root / profile / "raw" / "B02" / engine
        d.mkdir(parents=True, exist_ok=True)

        def dist(values):
            if not values:
                return {"n": 0, "p50": None, "p95": None, "min": None, "max": None}
            return {"n": len(values), "p50": statistics.median(values), "p95": max(values),
                    "min": min(values), "max": max(values)}

        cold_rows = [{"repeat": i, "ok": True, "elapsed_ms": v} for i, v in enumerate(cold)]
        warm_rows = [{"repeat": i, "ok": True, "ready": True, "state_same": True,
                      "elapsed_ms": e, "stop_ms": s, "start_to_ready_ms": r}
                     for i, (e, s, r) in enumerate(warm)]
        data = {"engine": engine, "profile": profile,
                "cold_requested": len(cold_rows), "warm_requested": len(warm_rows),
                "cold_rows": cold_rows, "warm_rows": warm_rows,
                "cold_ok": sum(1 for r in cold_rows if r["ok"]),
                "warm_ok": sum(1 for r in warm_rows if r["ok"]),
                "cold_elapsed_ms": dist([r["elapsed_ms"] for r in cold_rows]),
                "warm_elapsed_ms": dist([r["elapsed_ms"] for r in warm_rows]),
                "warm_stop_ms": dist([r["stop_ms"] for r in warm_rows]),
                "warm_start_to_ready_ms": dist([r["start_to_ready_ms"] for r in warm_rows]),
                "correctness": {"pass": passed}}
        (d / "summary.json").write_text(json.dumps(data), encoding="utf-8")

    def test_cold_and_warm_start_is_reported_from_the_b02_records(self):
        """RSI-029: the protocol template's cold vs warm start is read from B02."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_b02(root, "single-host", "rustflow")
            result = round_summary.build(root)
            entry = next(e for e in result["cold_warm"]
                         if (e["profile"], e["engine"]) == ("single-host", "rustflow"))
            self.assertTrue(entry["recorded"])
            self.assertEqual(entry["path"], "single-host/raw/B02/rustflow/summary.json")
            self.assertEqual(entry["cold"]["elapsed_ms"],
                             {"n": 2, "p50": 710.0, "p95": 720.0, "min": 700.0, "max": 720.0})
            self.assertEqual(entry["warm"]["state_same"], 2)
            self.assertEqual(entry["warm"]["stop_ms"]["p50"], 620.0)
            self.assertEqual(entry["warm"]["start_to_ready_ms"]["p50"], 290.0)
            self.assertTrue(entry["pass"])
            text = round_summary.render(result)
            self.assertIn("## Cold and warm start (B02)\n", text)
            self.assertIn("- single-host/rustflow: cold 2/2 ok, elapsed p50 710.00 "
                          "[700.00-720.00] ms (n 2); warm 2/2 ok, state retained 2/2, "
                          "elapsed p50 920.00 [900.00-940.00] ms (n 2), stop p50 620.00 "
                          "[600.00-640.00] ms (n 2), start-to-ready p50 290.00 "
                          "[280.00-300.00] ms (n 2); correctness pass", text)
            self.assertIn("- kind/rustflow-k8s: not recorded", text)
            self.assertNotIn("None", text)

    def test_a_round_without_b02_records_says_cold_and_warm_is_not_recorded(self):
        """A round with no B02 sweep prints one not-recorded line, never zeros."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertEqual(len(result["cold_warm"]), 6)
            self.assertTrue(all(e["recorded"] is False for e in result["cold_warm"]))
            text = round_summary.render(result)
            self.assertIn("## Cold and warm start (B02)\n- not recorded in this round — no "
                          "<profile>/raw/B02/<engine>/summary.json", text)
            self.assertNotIn("- single-host/rustflow: not recorded", text)

    def test_committed_round_cold_warm_matches_the_recorded_readme_table(self):
        """The B02 line reproduces the committed round README's cold/warm table."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        entry = round_summary.b02_cell(base, "single-host", "rustflow")
        self.assertTrue(entry["recorded"])
        self.assertEqual((entry["cold"]["ok"], entry["warm"]["ok"]), (10, 10))
        self.assertEqual(entry["cold"]["elapsed_ms"]["p50"], 708.54)
        self.assertEqual(entry["warm"]["elapsed_ms"]["p50"], 938.89)
        self.assertEqual(entry["warm"]["stop_ms"]["p50"], 639.86)
        self.assertEqual(entry["warm"]["start_to_ready_ms"]["p50"], 296.58)
        self.assertEqual(entry["warm"]["state_same"], 10)
        self.assertIn("- single-host/rustflow: cold 10/10 ok, elapsed p50 708.54 "
                      "[683.49-737.64] ms (n 10); warm 10/10 ok, state retained 10/10, "
                      "elapsed p50 938.89 [829.83-1013.32] ms (n 10), stop p50 639.86 "
                      "[551.74-711.25] ms (n 10), start-to-ready p50 296.58 "
                      "[278.09-323.41] ms (n 10); correctness pass",
                      round_summary._cold_warm_line(entry))
        kind = round_summary.b02_cell(base, "kind", "airflow-k8s")
        self.assertEqual((kind["cold"]["elapsed_ms"]["p50"], kind["warm"]["elapsed_ms"]["p50"]),
                         (76554.46, 51559.69))
        self.assertIsNone(kind["warm"]["stop_ms"])
        self.assertNotIn("stop p50", round_summary._cold_warm_line(kind))
        missing = round_summary.b02_cell(base, "kind", "no-such-engine")
        self.assertFalse(missing["recorded"])
        self.assertEqual(round_summary._cold_warm_line(missing),
                         "- kind/no-such-engine: not recorded")

    def write_b01(self, root, profile, engine, *, idle_seconds=600.0, interval_s=1.0,
                  samples=600, passed=True):
        """A B01 idle-baseline summary in the round's recorded shape."""
        d = root / profile / "raw" / "B01" / engine
        d.mkdir(parents=True, exist_ok=True)

        def dist(values):
            return {"n": len(values), "p50": statistics.median(values), "p95": max(values),
                    "min": min(values), "max": max(values)}

        data = {"engine": engine, "profile": profile, "idle_seconds": idle_seconds,
                "interval_s": interval_s, "startup_ms": 845.35, "startup_ready_ms": 145.69,
                "startup_detail": "ok", "health_detail": "ok", "samples": samples,
                "core_rss_mib": dist([6.19, 6.19]), "total_mem_mib": dist([9.04, 9.76]),
                "health_checks": {"checked": 10, "ok": 10, "last": "ok"},
                "last_components": {"rustflow": 9.53},
                "correctness": {"pass": passed, "reason": "healthy during idle"}}
        (d / "summary.json").write_text(json.dumps(data), encoding="utf-8")

    def test_idle_baseline_is_reported_from_the_b01_records(self):
        """RSI-031: the protocol template's core vs total memory is read from B01."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_b01(root, "single-host", "rustflow")
            result = round_summary.build(root)
            entry = next(e for e in result["idle"]
                         if (e["profile"], e["engine"]) == ("single-host", "rustflow"))
            self.assertTrue(entry["recorded"])
            self.assertEqual(entry["path"], "single-host/raw/B01/rustflow/summary.json")
            self.assertEqual(entry["samples"], 600)
            self.assertEqual(entry["core_rss_mib"],
                             {"n": 2, "p50": 6.19, "p95": 6.19, "min": 6.19, "max": 6.19})
            self.assertAlmostEqual(entry["total_mem_mib"]["p50"], 9.4, places=6)
            self.assertEqual(entry["health"], {"checked": 10, "ok": 10})
            self.assertEqual(entry["components"], {"rustflow": 9.53})
            self.assertTrue(entry["pass"])
            text = round_summary.render(result)
            self.assertIn("## Idle baseline (B01)\n", text)
            self.assertIn("- single-host/rustflow: idle 600.00 s at 1.00 s intervals "
                          "(600 samples); core RSS p50 6.19 [6.19-6.19] MiB (n 2), total mem "
                          "p50 9.40 [9.04-9.76] MiB (n 2); startup 845.35 ms, start-to-ready "
                          "145.69 ms; health 10/10 ok; components rustflow 9.53; "
                          "correctness pass", text)
            self.assertIn("- kind/rustflow-k8s: not recorded", text)
            self.assertNotIn("None", text)

    def test_a_round_without_b01_records_says_idle_baseline_is_not_recorded(self):
        """A round with no B01 sweep prints one not-recorded line, never zeros."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertEqual(len(result["idle"]), 6)
            self.assertTrue(all(e["recorded"] is False for e in result["idle"]))
            text = round_summary.render(result)
            self.assertIn("## Idle baseline (B01)\n- not recorded in this round — no "
                          "<profile>/raw/B01/<engine>/summary.json", text)
            self.assertNotIn("- single-host/rustflow: not recorded", text)

    def test_committed_round_idle_baseline_matches_the_recorded_readme_table(self):
        """The B01 line reproduces the committed round README's idle table."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        entry = round_summary.b01_cell(base, "single-host", "rustflow")
        self.assertTrue(entry["recorded"])
        self.assertEqual((entry["samples"], entry["interval_s"], entry["idle_seconds"]),
                         (600, 1.0, 600.0))
        self.assertEqual(entry["core_rss_mib"]["p50"], 6.19)
        self.assertEqual(entry["total_mem_mib"]["p50"], 9.3)
        self.assertEqual(entry["health"], {"checked": 10, "ok": 10})
        self.assertIn("- single-host/rustflow: idle 600.00 s at 1.00 s intervals (600 samples); "
                      "core RSS p50 6.19 [6.19-6.19] MiB (n 600), total mem p50 9.30 "
                      "[9.04-9.77] MiB (n 600); startup 845.35 ms, start-to-ready 145.69 ms; "
                      "health 10/10 ok; components rustflow 9.53; correctness pass",
                      round_summary._idle_line(entry))
        kind = round_summary.b01_cell(base, "kind", "airflow-k8s")
        self.assertEqual((kind["samples"], kind["interval_s"]), (40, 15.0))
        self.assertIn("core RSS p50 1003.00 [925.00-1069.00] MiB (n 40), total mem p50 "
                      "1054.00 [975.00-1120.00] MiB (n 40)", round_summary._idle_line(kind))
        self.assertIn("health 9/9 ok", round_summary._idle_line(kind))
        self.assertIn("components api-server 291.00", round_summary._idle_line(kind))
        missing = round_summary.b01_cell(base, "kind", "no-such-engine")
        self.assertFalse(missing["recorded"])
        self.assertEqual(round_summary._idle_line(missing), "- kind/no-such-engine: not recorded")

    def test_unsupported_case_notes_are_reported_from_the_recorded_files(self):
        """RSI-030: the protocol template's unsupported cases are the recorded na.txt notes."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            na = root / "kind" / "raw" / "measured" / "w6_notify_branches" / "rustflow-k8s" / "repeat-00"
            na.mkdir(parents=True)
            (na / "na.txt").write_text(
                "N/A: w6_notify_branches is not_supported_until RF-112 (#24)\n", encoding="utf-8")
            empty = root / "kind" / "raw" / "measured" / "w2_fanout_mapped" / "rustflow-k8s" / "repeat-00"
            empty.mkdir(parents=True)
            (empty / "na.txt").write_text("", encoding="utf-8")
            result = round_summary.build(root)
            self.assertEqual(result["unsupported"], [{
                "profile": "kind", "workload": "w6_notify_branches", "engine": "rustflow-k8s",
                "repeat": 0,
                "path": "kind/raw/measured/w6_notify_branches/rustflow-k8s/repeat-00/na.txt",
                "note": "N/A: w6_notify_branches is not_supported_until RF-112 (#24)"}])
            text = round_summary.render(result)
            self.assertIn("- unsupported cases (N/A): 1 recorded — a cell the driver refused as not "
                          "supported, never a measured cell\n"
                          "  - kind/w6_notify_branches/rustflow-k8s/repeat-00: N/A: w6_notify_branches "
                          "is not_supported_until RF-112 (#24)", text)
            self.assertNotIn("w2_fanout_mapped", text)

    def test_a_round_without_unsupported_cases_says_none_recorded(self):
        """A round with no na.txt record prints one none-recorded line, never a blank line."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertEqual(result["unsupported"], [])
            text = round_summary.render(result)
            self.assertIn("- unsupported cases (N/A): none recorded\n", text)

    def test_committed_round_unsupported_cases_match_the_recorded_na_notes(self):
        """The committed 2026-12-21 round's two N/A cells render from their na.txt files."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        entries = round_summary.unsupported_cases(base)
        self.assertEqual([(e["profile"], e["workload"], e["engine"], e["repeat"]) for e in entries],
                         [("kind", "w2_fanout_mapped", "rustflow-k8s", 0),
                          ("kind", "w6_notify_branches", "rustflow-k8s", 0)])
        self.assertEqual(entries[0]["note"], "N/A: w2_fanout_mapped is not_supported_until "
                                             "RF-117 (#29), RF-111 (#23), RF-112 (#24)")
        self.assertEqual(entries[1]["note"],
                         "N/A: w6_notify_branches is not_supported_until RF-112 (#24)")
        lines = round_summary._unsupported_lines(entries)
        self.assertEqual(lines[0], "- unsupported cases (N/A): 2 recorded — a cell the driver "
                                    "refused as not supported, never a measured cell")
        self.assertEqual(lines[1], "  - kind/w2_fanout_mapped/rustflow-k8s/repeat-00: N/A: "
                                   "w2_fanout_mapped is not_supported_until RF-117 (#29), "
                                   "RF-111 (#23), RF-112 (#24)")
        self.assertEqual(lines[2], "  - kind/w6_notify_branches/rustflow-k8s/repeat-00: N/A: "
                                   "w6_notify_branches is not_supported_until RF-112 (#24)")

    def test_each_cell_names_its_recorded_workload_scope(self):
        """RSI-032: the protocol template's workload is the cell's recorded window."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            cell = self.cell(result, "single-host", "w1_sequential", "rustflow")
            self.assertFalse(cell["workload_scope"]["recorded"])
            self.assertIn("no recorded window.json", cell["workload_scope"]["error"])
            text = round_summary.render(result)
            self.assertIn("- workload: not recorded — no recorded window.json in "
                          "single-host/raw/measured/w1_sequential/rustflow/repeat-00",
                          text)
            for d in (root / "single-host" / "raw" / "measured" / "w1_sequential"
                      / "rustflow").glob("repeat-*"):
                (d / "window.json").write_text(json.dumps({
                    "workload": "w1_sequential", "kind": "serial", "minutes": 2.0,
                    "rate_per_minute": 30.0,
                    "pipelines": ["w1_seq_d100ms", "w1_seq_d1s"]}), encoding="utf-8")
            for d in (root / "kind" / "raw" / "measured" / "w1_sequential"
                      / "airflow-k8s").glob("repeat-*"):
                (d / "window.json").write_text(json.dumps({
                    "workload": "w1_sequential", "kind": "serial",
                    "pipelines": [f"p{i}" for i in range(1, 7)]}), encoding="utf-8")
                summary = json.loads((d / "summary.json").read_text(encoding="utf-8"))
                summary["runs_triggered"] = 6
                (d / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
            result = round_summary.build(root)
            scope = self.cell(result, "single-host", "w1_sequential",
                              "rustflow")["workload_scope"]
            self.assertTrue(scope["recorded"])
            self.assertEqual((scope["kind"], scope["pipelines"], scope["minutes"],
                              scope["rate"], scope["runs"]),
                             ("serial", ["w1_seq_d100ms", "w1_seq_d1s"], 2.0, 30.0, None))
            text = round_summary.render(result)
            self.assertIn("- workload: serial; pipelines w1_seq_d100ms, w1_seq_d1s; "
                          "window 2 min; rate 30/min\n", text)
            long = self.cell(result, "kind", "w1_sequential", "airflow-k8s")["workload_scope"]
            self.assertEqual((len(long["pipelines"]), long["runs"]), (6, 1))
            self.assertIn("- workload: serial; pipelines 6 (p1 … p6); 1 run per pipeline\n", text)
            self.assertIn("- workload: serial; pipelines w1_seq_d100ms, w1_seq_d1s; "
                          "window 2 min; rate 30/min\n- raw: ", text)

    def test_a_cell_without_a_recorded_window_says_workload_not_recorded(self):
        """A round whose cells have no window.json says so, never a guessed scope."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            scopes = [c["workload_scope"] for c in result["cells"]]
            self.assertEqual(len(scopes), 12)
            self.assertTrue(all(s["recorded"] is False and s["pipelines"] is None
                                and s["minutes"] is None and s["rate"] is None
                                and s["runs"] is None and s["error"] for s in scopes))
            text = round_summary.render(result)
            self.assertEqual(text.count("- workload: not recorded — "), 12)
            self.assertIn("- workload: not recorded — no recorded window.json in "
                          "kind/raw/measured/w1_sequential/airflow-k8s/repeat-00", text)
            self.assertNotIn("None", text)

    def test_committed_round_workload_scope_matches_the_recorded_window(self):
        """The committed round's scope lines equal its recorded window.json files."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        kind = round_summary.cell_workload(base, "kind", "w1_sequential", "airflow-k8s")
        self.assertTrue(kind["recorded"])
        self.assertEqual((kind["kind"], kind["pipelines"], kind["minutes"], kind["rate"],
                          kind["runs"]),
                         ("serial", ["w1_seq_d100ms"], None, None, 1))
        self.assertEqual(round_summary._workload_line(kind),
                         "- workload: serial; pipelines w1_seq_d100ms; 1 run per pipeline")
        single = round_summary.cell_workload(base, "single-host", "w1_sequential", "rustflow")
        self.assertEqual((single["pipelines"], single["runs"]),
                         (["w1_seq_d100ms", "w1_seq_d1s"], 2))
        self.assertEqual(round_summary._workload_line(single),
                         "- workload: serial; pipelines w1_seq_d100ms, w1_seq_d1s; "
                         "2 runs per pipeline")
        w4 = round_summary.cell_workload(base, "kind", "w4_short_tasks_load", "airflow-k8s")
        self.assertEqual((w4["kind"], len(w4["pipelines"]), w4["minutes"], w4["rate"]),
                         ("poisson", 20, 1.0, 30.0))
        self.assertEqual(round_summary._workload_line(w4),
                         "- workload: poisson; pipelines 20 (w4_p01_d3s … w4_p20_d3s); "
                         "window 1 min; rate 30/min")
        w5 = round_summary.cell_workload(base, "kind", "w5_cron_fleet", "rustflow-k8s")
        self.assertEqual(round_summary._workload_line(w5),
                         "- workload: cron; pipelines 20 (w5_m01 … w5_f10); window 2 min")
        w6 = round_summary.cell_workload(base, "kind", "w6_notify_branches", "airflow-k8s")
        self.assertEqual(round_summary._workload_line(w6),
                         "- workload: serial; pipelines w6_notify; 10 runs per pipeline")
        missing = round_summary.cell_workload(base, "kind", "w1_sequential", "no-such-engine")
        self.assertFalse(missing["recorded"])
        self.assertIn("- workload: not recorded — ", round_summary._workload_line(missing))

    def test_each_cell_reports_its_recorded_task_runtime_effects(self):
        """RSI-033: the template's task runtime effects are the counters a cell recorded."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host")
            self.write_manifest(root, "kind")
            result = round_summary.build(root)
            cell = self.cell(result, "single-host", "w1_sequential", "rustflow")
            self.assertFalse(cell["effects"]["recorded"])
            text = round_summary.render(result)
            self.assertEqual(text.count("not recorded — no repeat recorded attempts, effects, "
                                        "runs or run states"), 12)
            self.assertIn("  - single-host/w1_sequential/rustflow: not recorded — ", text)
            self.assertNotIn("attempts 0,", text)

            def stamp(profile, workload, engine, repeat, states=None, correctness=None,
                      **counters):
                d = (root / profile / "raw" / "measured" / workload / engine
                     / f"repeat-{repeat:02d}" / "summary.json")
                summary = json.loads(d.read_text(encoding="utf-8"))
                summary.update(counters)
                if states is not None:
                    summary["run_states"] = states
                summary["correctness"].update(correctness or {})
                d.write_text(json.dumps(summary), encoding="utf-8")

            for rep in range(3):
                stamp("single-host", "w1_sequential", "airflow-local", rep, attempts=30,
                      effects=30, runs_triggered=1, runs_seen=1, states={"success": 1})
            stamp("single-host", "w1_sequential", "rustflow", 0, attempts=80, effects=80,
                  runs_triggered=2, runs_seen=2, states={"succeeded": 2})
            stamp("single-host", "w1_sequential", "rustflow", 1, attempts=80, effects=80,
                  runs_triggered=2, runs_seen=2, states={"succeeded": 2},
                  correctness={"failed_attempts": 4, "failures_expected_by_design": True})
            stamp("kind", "w3_retry_timeout", "rustflow-k8s", 0, attempts=4, effects=2,
                  runs_triggered=1, runs_seen=1, states={"failed": 1},
                  correctness={"failed_attempts": 1})
            result = round_summary.build(root)
            full = self.cell(result, "single-host", "w1_sequential", "airflow-local")["effects"]
            self.assertEqual((full["recorded"], full["repeats"], full["attempts"], full["effects"],
                              full["failed_attempts"], full["expected_by_design"],
                              full["runs_triggered"], full["runs_seen"], full["run_states"]),
                             (3, 3, 90, 90, 0, 0, 3, 3, {"success": 3}))
            part = self.cell(result, "single-host", "w1_sequential", "rustflow")["effects"]
            self.assertEqual((part["recorded"], part["repeats"], part["attempts"],
                              part["failed_attempts"], part["expected_by_design"],
                              part["run_states"]),
                             (2, 3, 160, 4, 1, {"succeeded": 4}))
            text = round_summary.render(result)
            self.assertIn("  - single-host/w1_sequential/airflow-local: attempts 90, effects 90, "
                          "failed attempts 0; runs triggered 3, seen 3; run states success 3\n",
                          text)
            self.assertIn("  - single-host/w1_sequential/rustflow: attempts 160, effects 160, "
                          "failed attempts 4 (expected by design in 1 of 2 repeats); runs "
                          "triggered 4, seen 4; run states succeeded 4 "
                          "(recorded in 2 of 3 repeats)\n", text)
            self.assertIn("  - kind/w3_retry_timeout/rustflow-k8s: attempts 4, effects 2, "
                          "failed attempts 1 (expected by design); runs triggered 1, seen 1; "
                          "run states failed 1\n", text)
            self.assertIn("- task runtime effects per cell", text)
            self.assertLess(text.index("- task runtime effects per cell"),
                            text.index("- unsupported cases (N/A)"))

    def test_a_cell_without_recorded_effect_counters_says_not_recorded(self):
        """A round whose repeats recorded no counters says so, never zeros (RSI-033)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            effects = [c["effects"] for c in result["cells"]]
            self.assertEqual(len(effects), 12)
            for rec in effects:
                self.assertEqual((rec["recorded"], rec["attempts"], rec["effects"],
                                  rec["failed_attempts"], rec["runs_triggered"], rec["runs_seen"],
                                  rec["run_states"]), (0, 0, 0, 0, 0, 0, {}))
            self.assertEqual(sorted(rec["repeats"] for rec in effects).count(3), 6)
            text = round_summary.render(result)
            self.assertEqual(text.count("  - "), 12)
            self.assertEqual(text.count(": not recorded — no repeat recorded attempts, effects, "
                                        "runs or run states in its summary.json"), 12)
            self.assertNotIn("attempts 0", text)
            self.assertNotIn("None", text)

    def test_committed_round_task_runtime_effects_match_the_recorded_readme_table(self):
        """The committed round's effect counters equal its README correctness tables (RSI-033)."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"

        def effects(profile, workload, engine, repeats):
            d = base / profile / "raw" / "measured" / workload / engine
            summaries = [json.loads((d / f"repeat-{i:02d}" / "summary.json")
                                    .read_text(encoding="utf-8")) for i in range(repeats)]
            return round_summary.cell_effects(summaries, len(summaries))

        w1 = effects("single-host", "w1_sequential", "rustflow", 5)
        self.assertEqual((w1["attempts"], w1["effects"], w1["failed_attempts"],
                          w1["runs_triggered"], w1["runs_seen"], w1["run_states"]),
                         (400, 400, 0, 20, 20, {"succeeded": 20}))
        self.assertEqual(round_summary._effects_line(
            {"profile": "single-host", "workload": "w1_sequential", "engine": "rustflow",
             "effects": w1}),
            "  - single-host/w1_sequential/rustflow: attempts 400, effects 400, failed attempts "
            "0; runs triggered 20, seen 20; run states succeeded 20")
        w3 = effects("kind", "w3_retry_timeout", "rustflow-k8s", 1)
        self.assertEqual((w3["attempts"], w3["effects"], w3["failed_attempts"],
                          w3["expected_by_design"]), (4, 2, 1, 1))
        self.assertEqual(round_summary._effects_line(
            {"profile": "kind", "workload": "w3_retry_timeout", "engine": "rustflow-k8s",
             "effects": w3}),
            "  - kind/w3_retry_timeout/rustflow-k8s: attempts 4, effects 2, failed attempts 1 "
            "(expected by design); runs triggered 1, seen 1; run states failed 1")
        w5 = effects("kind", "w5_cron_fleet", "airflow-k8s", 3)
        self.assertEqual((w5["attempts"], w5["effects"], w5["runs_triggered"], w5["runs_seen"],
                          w5["run_states"]), (210, 210, 0, 120, {"running": 113, "success": 7}))
        w6 = effects("single-host", "w6_notify_branches", "airflow-local", 3)
        self.assertEqual(round_summary._effects_line(
            {"profile": "single-host", "workload": "w6_notify_branches",
             "engine": "airflow-local", "effects": w6}),
            "  - single-host/w6_notify_branches/airflow-local: attempts 150, effects 117, "
            "failed attempts 6 (expected by design); runs triggered 30, seen 30; run states "
            "failed 3, success 27")

    def test_each_cell_reports_its_recorded_cron_window_drain(self):
        """A cell's cron window drain comes from each repeat's recorded window.json (RSI-034)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            cell = root / "single-host" / "raw" / "measured" / "w1_sequential" / "rustflow"
            for i, waited in enumerate((1000, 1200)):
                (cell / f"repeat-{i:02d}" / "window.json").write_text(json.dumps(
                    {"kind": "cron", "drain": {"drained": True, "waited_ms": waited,
                                               "still_pending": 0}}), encoding="utf-8")
            stalled = (root / "kind" / "raw" / "measured" / "w1_sequential" / "airflow-k8s"
                       / "repeat-00" / "window.json")
            stalled.write_text(json.dumps(
                {"kind": "cron", "drain": {"drained": False, "waited_ms": 3600000,
                                           "still_pending": 38}}), encoding="utf-8")
            result = round_summary.build(root)
            part = self.cell(result, "single-host", "w1_sequential", "rustflow")["drain"]
            self.assertEqual((part["recorded"], part["repeats"], part["drained"],
                              part["still_pending"], part["waited_ms"]),
                             (2, 3, 2, 0, [1000.0, 1200.0]))
            text = round_summary.render(result)
            self.assertIn("- cron window drain per cell", text)
            self.assertIn("  - single-host/w1_sequential/rustflow: 2/2 repeats drained; waited ms "
                          "p50 1100.00 [1000.00-1200.00]; still pending 0 "
                          "(recorded in 2 of 3 repeats)\n", text)
            self.assertIn("  - kind/w1_sequential/airflow-k8s: 0/1 repeats drained; waited ms "
                          "p50 3600000.00 [3600000.00-3600000.00]; still pending 38 "
                          "(recorded in 1 of 3 repeats)\n", text)
            self.assertNotIn("airflow-local: 0/", text)
            self.assertLess(text.index("- cron window drain per cell"),
                            text.index("- unsupported cases (N/A)"))

    def test_a_round_without_drain_records_says_not_recorded(self):
        """A round whose repeats recorded no drain says so, never zeros (RSI-034)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            self.assertTrue(all(c["drain"]["recorded"] == 0 for c in result["cells"]))
            text = round_summary.render(result)
            self.assertIn("- cron window drain: not recorded in this round — no repeat's "
                          "window.json records a drain (cron windows only, ADR-041)\n", text)
            self.assertNotIn("cron window drain per cell", text)

    def test_committed_round_cron_drain_matches_the_recorded_window(self):
        """The committed round's drain records equal its w5 window.json files (RSI-034)."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        rows = criterion3_gate.repeats(base)
        stalled = round_summary.cell_drain(base, rows, "kind", "w5_cron_fleet", "airflow-k8s")
        self.assertEqual((stalled["recorded"], stalled["drained"], stalled["still_pending"],
                          stalled["waited_ms"]), (3, 0, 113, [3600761.0, 3602086.0, 3600394.0]))
        self.assertEqual(round_summary._drain_line(stalled),
                         "  - kind/w5_cron_fleet/airflow-k8s: 0/3 repeats drained; waited ms "
                         "p50 3600761.00 [3600394.00-3602086.00]; still pending 113")
        drained = round_summary.cell_drain(base, rows, "single-host", "w5_cron_fleet", "rustflow")
        self.assertEqual((drained["drained"], drained["recorded"], drained["still_pending"],
                          drained["waited_ms"]), (3, 3, 0, [1002.0, 1002.0, 1002.0]))
        local = round_summary.cell_drain(base, rows, "single-host", "w5_cron_fleet",
                                         "airflow-local")
        self.assertEqual(round_summary._drain_line(local),
                         "  - single-host/w5_cron_fleet/airflow-local: 3/3 repeats drained; "
                         "waited ms p50 371.00 [342.00-372.00]; still pending 0")
        self.assertEqual(round_summary.cell_drain(base, rows, "single-host", "w1_sequential",
                                                  "rustflow")["recorded"], 0)

    def test_host_limits_are_reported_from_the_recorded_manifest(self):
        """A manifest's recorded power setting, cgroup and tmp fs print as one line (RSI-035)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host", limits={
                "cpu_governor": "powersave",
                "cgroup": "cgroup2fs",
                "fs_of_tmp": "Filesystem     Type  1K-blocks     Used Available Use% Mounted on\n"
                             "/dev/sdf       ext4 1055762868 17636620 984422776   2% /"})
            self.write_manifest(root, "kind", limits={"cgroup": "cgroup2fs"})
            text = round_summary.render(round_summary.build(root))
            self.assertIn("- host limits: power governor powersave; cgroup cgroup2fs; tmp fs "
                          "/dev/sdf ext4 1055762868 17636620 984422776 2% /\n", text)
            self.assertIn("- host limits: cgroup cgroup2fs\n", text)
            self.assertNotIn("Filesystem", text)
            section = text[text.index("### single-host"):]
            host_line = section.index("- host: Ubuntu 24.04 LTS")
            limits_line = section.index("- host limits: power governor powersave")
            tools_line = section.index("- tools: docker 29.1.3")
            self.assertLess(host_line, limits_line)
            self.assertLess(limits_line, tools_line)

    def test_a_manifest_without_host_limits_prints_no_host_limits_line(self):
        """A manifest that recorded none of the three limits gets no line, never zeros (RSI-035)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host")
            self.write_manifest(root, "kind")
            result = round_summary.build(root)
            self.assertEqual(round_summary.host_limits(result["versions"]["single-host"]), {})
            self.assertIsNone(round_summary._host_limits_line(result["versions"]["kind"]))
            self.assertNotIn("- host limits:", round_summary.render(result))

    def test_committed_round_host_limits_match_the_recorded_manifest(self):
        """The committed round's host limits are its manifest's recorded values (RSI-035)."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        single = round_summary.manifest(base, "single-host")
        self.assertEqual(round_summary.host_limits(single), {
            "cpu_governor": "cat: /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor: "
                            "No such file or directory",
            "cgroup": "cgroup2fs",
            "fs_of_tmp": "/dev/sdf ext4 1055762868 17636620 984422776 2% /"})
        self.assertEqual(round_summary._host_limits_line(single),
                         "- host limits: power governor cat: /sys/devices/system/cpu/cpu0/cpufreq/"
                         "scaling_governor: No such file or directory; cgroup cgroup2fs; tmp fs "
                         "/dev/sdf ext4 1055762868 17636620 984422776 2% /")
        kind = round_summary.host_limits(round_summary.manifest(base, "kind"))
        self.assertEqual(kind["fs_of_tmp"], "/dev/sdf ext4 1055762868 17693172 984366224 2% /")

    def test_durability_is_reported_from_the_recorded_manifest(self):
        """A manifest's recorded durability and auth facts print as one line (RSI-037)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            full = {"rustflow_store": "SQLite (PRAGMA journal_mode=WAL, synchronous=FULL) in /state",
                    "rustflow_auth": "API token (--token-file /run/bench/api-token)",
                    "airflow_metadata_db": "postgres:17 (container rfbench-postgres)",
                    "airflow_auth": "username/password (POST /auth/token)"}
            self.write_manifest(root, "single-host", durability=full)
            self.write_manifest(root, "kind", durability={"rustflow_store": "SQLite"})
            text = round_summary.render(round_summary.build(root))
            self.assertIn(
                "- durability: RustFlow state SQLite (PRAGMA journal_mode=WAL, synchronous=FULL) "
                "in /state; RustFlow auth API token (--token-file /run/bench/api-token); "
                "Airflow metadata DB postgres:17 (container rfbench-postgres); "
                "Airflow auth username/password (POST /auth/token)\n", text)
            self.assertIn("- durability: RustFlow state SQLite\n", text)
            section = text[text.index("### single-host"):]
            chart_line = section.index("- airflow chart: 1.22.0")
            durability_line = section.index("- durability: RustFlow state")
            self.assertLess(chart_line, durability_line)

    def test_a_manifest_without_durability_prints_no_durability_line(self):
        """A manifest that recorded no durability facts gets no line, never a guess (RSI-037)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host")
            self.write_manifest(root, "kind")
            result = round_summary.build(root)
            self.assertEqual(round_summary.durability(result["versions"]["single-host"]), {})
            self.assertIsNone(round_summary._durability_line(result["versions"]["kind"]))
            self.assertNotIn("- durability:", round_summary.render(result))

    def test_committed_round_manifests_predate_the_durability_record(self):
        """The 2026-12-21 manifests recorded no durability block, so none is printed (RSI-037)."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        for profile in ("single-host", "kind"):
            record = round_summary.manifest(base, profile)
            self.assertEqual(round_summary.durability(record), {})
            self.assertIsNone(round_summary._durability_line(record))

    def test_env_manifest_records_the_durability_block_for_both_profiles(self):
        """env_manifest.sh writes the durability block the summary renders (RSI-037)."""
        bash = shutil.which("bash")
        if not bash:
            self.skipTest("bash is not available on this host")
        script = BENCH / "scripts" / "env_manifest.sh"
        for profile, db in (("single-host", "postgres:17 (container rfbench-postgres)"),
                            ("kind", "PostgreSQL (Airflow chart 1.22.0 bundled postgresql, "
                                     "postgresql.enabled)")):
            p = subprocess.run([bash, str(script), profile], capture_output=True, text=True,
                               timeout=180)
            self.assertEqual(p.returncode, 0, p.stderr[-500:])
            block = json.loads(p.stdout)["durability"]
            self.assertEqual(block, {
                "rustflow_store": "SQLite (PRAGMA journal_mode=WAL, synchronous=FULL) in /state",
                "rustflow_auth": "API token (--token-file /run/bench/api-token)",
                "airflow_metadata_db": db,
                "airflow_auth": "username/password (POST /auth/token)"})

    def test_window_scoped_runs_are_reported_from_the_recorded_counters(self):
        """RSI-036: pre-window catch-up runs and post-window runs a repeat recorded."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            self.write_manifest(root, "single-host")
            self.write_manifest(root, "kind")

            def stamp(profile, workload, engine, repeat, **counters):
                d = (root / profile / "raw" / "measured" / workload / engine
                     / f"repeat-{repeat:02d}" / "summary.json")
                summary = json.loads(d.read_text(encoding="utf-8"))
                summary.update({"attempts": 10, "effects": 10, "runs_triggered": 0,
                                "runs_seen": 2, "run_states": {"success": 2}})
                summary.update(counters)
                d.write_text(json.dumps(summary), encoding="utf-8")

            for rep in range(3):
                stamp("single-host", "w1_sequential", "airflow-local", rep,
                      pre_window_runs=20, post_window_runs=0, post_window_attempts=0)
                stamp("single-host", "w1_sequential", "rustflow", rep, pre_window_runs=0)
                stamp("kind", "w1_sequential", "airflow-k8s", rep, pre_window_runs=20)
            stamp("kind", "w1_sequential", "airflow-k8s", 0, post_window_runs=5,
                  post_window_attempts=8)
            result = round_summary.build(root)
            full = self.cell(result, "single-host", "w1_sequential", "airflow-local")["effects"]
            self.assertEqual((full["pre_window_runs"], full["pre_window_recorded"],
                              full["post_window_runs"], full["post_window_attempts"],
                              full["post_window_recorded"]), (60, 3, 0, 0, 3))
            zero = self.cell(result, "single-host", "w1_sequential", "rustflow")["effects"]
            self.assertEqual((zero["pre_window_runs"], zero["pre_window_recorded"]), (0, 3))
            text = round_summary.render(result)
            self.assertIn(
                "- pre-window catch-up runs (each repeat's summary.json `pre_window_runs`; "
                "booked by the engine before the window opened — counted for correctness, "
                "excluded from latency): kind/w1_sequential/airflow-k8s 60 "
                "(20 per repeat, recorded in 3 of 3 repeats), "
                "single-host/w1_sequential/airflow-local 60 (20 per repeat, recorded in 3 of "
                "3 repeats); 0 in the other 1 recorded cell(s)\n", text)
            self.assertIn(
                "- post-window runs excluded from latency (each repeat's summary.json "
                "`post_window_runs`/`post_window_attempts`, kept by summarize.py post_window "
                "when a drain-first close leaves runs created after the window): "
                "kind/w1_sequential/airflow-k8s 5 run(s), 8 attempt(s) (recorded in 1 of 3 "
                "repeats)\n", text)
            self.assertLess(text.index("- task runtime effects per cell"),
                            text.index("- pre-window catch-up runs"))
            self.assertLess(text.index("- pre-window catch-up runs"),
                            text.index("- unsupported cases (N/A)"))

    def test_a_round_without_window_scoped_runs_prints_no_window_scope_line(self):
        """A round whose repeats recorded no pre/post-window count says nothing (RSI-036)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            for profile, engines in criterion3_gate.PLAN_SETUPS.items():
                for engine in engines:
                    for rep in range(3):
                        d = (root / profile / "raw" / "measured" / "w1_sequential" / engine
                             / f"repeat-{rep:02d}" / "summary.json")
                        summary = json.loads(d.read_text(encoding="utf-8"))
                        summary.update({"attempts": 10, "effects": 10, "runs_triggered": 1,
                                        "runs_seen": 1, "run_states": {"success": 1}})
                        d.write_text(json.dumps(summary), encoding="utf-8")
            result = round_summary.build(root)
            self.assertEqual(round_summary._window_scope_lines(result["cells"]), [])
            text = round_summary.render(result)
            self.assertNotIn("pre-window", text)
            self.assertNotIn("post-window", text)
            self.assertNotIn("recorded cell(s)", text)

    def test_committed_round_pre_window_runs_match_the_recorded_repeats(self):
        """The committed round's w5 pre-window runs equal its repeats' records (RSI-036)."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"

        def effects(profile, workload, engine, repeats):
            d = base / profile / "raw" / "measured" / workload / engine
            summaries = [json.loads((d / f"repeat-{i:02d}" / "summary.json")
                                    .read_text(encoding="utf-8")) for i in range(repeats)]
            return round_summary.cell_effects(summaries, len(summaries))

        airflow = effects("single-host", "w5_cron_fleet", "airflow-local", 3)
        self.assertEqual((airflow["pre_window_runs"], airflow["pre_window_recorded"],
                          airflow["post_window_recorded"]), (60, 3, 0))
        rustflow = effects("single-host", "w5_cron_fleet", "rustflow", 3)
        self.assertEqual((rustflow["pre_window_runs"], rustflow["pre_window_recorded"]),
                         (0, 3))
        lines = round_summary._window_scope_lines([
            {"profile": "single-host", "workload": "w5_cron_fleet",
             "engine": "airflow-local", "effects": airflow},
            {"profile": "single-host", "workload": "w5_cron_fleet",
             "engine": "rustflow", "effects": rustflow}])
        self.assertEqual(len(lines), 1)
        self.assertTrue(lines[0].endswith(
            "single-host/w5_cron_fleet/airflow-local 60 (20 per repeat, recorded in 3 of 3 "
            "repeats); 0 in the other 1 recorded cell(s)"))

    def test_repeat_counts_below_the_protocol_minimum_are_listed(self):
        """RSI-038: a cell under the protocol's 5 repeats is named with its count."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root)
            result = round_summary.build(root)
            record = result["repeat_minimum"]
            self.assertEqual((record["minimum"], record["preferred"], record["cells"]),
                             (5, 10, 12))
            self.assertEqual(len(record["below"]), 12)
            self.assertEqual(record["at_minimum"], 0)
            self.assertEqual(record["at_preferred"], 0)
            self.assertEqual(record["below"][0],
                             {"profile": "kind", "workload": "w1_sequential",
                              "engine": "airflow-k8s", "repeats": 3})
            text = round_summary.render(result)
            self.assertIn("## Repeat counts vs the protocol minimum", text)
            self.assertIn("Protocol (BENCHMARK_PROTOCOL.md \"Run sequence\" step 3; PLAN.md "
                          "Procedure step 3): at least 5 independent repeats per "
                          "scenario/config, 10 preferred.", text)
            self.assertIn("- 12 of 12 cell(s) below the minimum of 5; 0 at 5-9; 0 at 10 or more",
                          text)
            self.assertIn("- kind/w1_sequential/airflow-k8s: 3 repeats — below the protocol "
                          "minimum 5 (preferred 10)", text)
            self.assertIn("- kind/w3_retry_timeout/airflow-k8s: 1 repeat — below the protocol "
                          "minimum 5 (preferred 10)", text)
            self.assertLess(text.index("## Repeat counts vs the protocol minimum"),
                            text.index("## Versions and hardware"))

    def test_a_round_meeting_the_protocol_minimum_reports_none_below(self):
        """RSI-038: 5 repeats per cell clears the minimum; the count line says so."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.met_round(root, repeats=5, w3_repeats=5)
            result = round_summary.build(root)
            record = result["repeat_minimum"]
            self.assertEqual((record["cells"], record["below"], record["at_minimum"],
                              record["at_preferred"]), (12, [], 12, 0))
            text = round_summary.render(result)
            self.assertIn("- 0 of 12 cell(s) below the minimum of 5; 12 at 5-9; 0 at 10 or more",
                          text)
            self.assertIn("- every one of 12 cell(s) meets the protocol minimum of 5 repeat(s)",
                          text)
            self.assertNotIn("— below the protocol minimum", text)

    def test_repeat_minimum_separates_the_minimum_and_the_preferred_count(self):
        """RSI-038: a cell below 5 is listed, 5-9 counts at the minimum, 10+ at preferred."""
        cells = [{"profile": "single-host", "workload": f"w{i}_x", "engine": "rustflow",
                  "repeats": n} for i, n in enumerate((0, 1, 4, 5, 9, 10, 12))]
        record = round_summary.repeat_minimum(cells)
        self.assertEqual([b["repeats"] for b in record["below"]], [0, 1, 4])
        self.assertEqual((record["at_minimum"], record["at_preferred"], record["cells"]),
                         (2, 2, 7))
        lines = round_summary._repeat_min_lines(record)
        self.assertIn("- 3 of 7 cell(s) below the minimum of 5; 2 at 5-9; 2 at 10 or more",
                      lines[2])
        self.assertEqual(len(lines), 3 + 3)

    def test_committed_round_repeat_counts_against_the_protocol_minimum(self):
        """RSI-038: the 2026-12-21 round holds 27 of 38 cells below the minimum of 5."""
        base = BENCH / "results" / "2026-12-21" / "63319a5"
        cells: dict[tuple, int] = {}
        for r in criterion3_gate.repeats(base):
            key = (r["profile"], r["workload"], r["engine"])
            cells[key] = cells.get(key, 0) + 1
        record = round_summary.repeat_minimum(
            [{"profile": k[0], "workload": k[1], "engine": k[2], "repeats": n}
             for k, n in sorted(cells.items())])
        self.assertEqual((record["cells"], len(record["below"]), record["at_minimum"],
                          record["at_preferred"]), (38, 27, 11, 0))
        self.assertEqual(sorted({b["repeats"] for b in record["below"]}), [1, 3])
        self.assertIn({"profile": "kind", "workload": "w5_cron_fleet",
                       "engine": "airflow-k8s", "repeats": 3}, record["below"])
        self.assertNotIn(("single-host", "w1_sequential", "rustflow"),
                         [(b["profile"], b["workload"], b["engine"]) for b in record["below"]])


class RepeatPlanTests(unittest.TestCase):
    """RSI-039: the repeat gap to the protocol minimum and its recorded window cost."""

    ROUND = BENCH / "results" / "2026-12-21" / "63319a5"
    SCRIPT = BENCH / "scripts" / "repeat_plan.py"

    def write_repeat(self, root, profile, workload, engine, repeat, window_ms=1000,
                     with_window=True):
        d = root / profile / "raw" / "measured" / workload / engine / f"repeat-{repeat:02d}"
        d.mkdir(parents=True, exist_ok=True)
        (d / "summary.json").write_text(json.dumps({
            "run_states": {"succeeded": 1}, "correctness": {"pass": True}}), encoding="utf-8")
        if with_window:
            (d / "window.json").write_text(json.dumps({
                "engine": engine, "workload": workload, "repeat": repeat,
                "start_ms": 1000000, "end_ms": 1000000 + window_ms}), encoding="utf-8")
        return d

    def run_cli(self, *args):
        return subprocess.run([sys.executable, str(self.SCRIPT), *args],
                              capture_output=True, text=True, timeout=60)

    def test_the_2026_12_21_round_plans_80_missing_repeats_at_the_minimum_of_5(self):
        record = repeat_plan.plan(self.ROUND)
        t = record["totals"]
        self.assertEqual((record["target"], record["protocol_minimum"], record["protocol_preferred"]),
                         (5, 5, 10))
        self.assertEqual((t["cells"], t["repeats"], t["below"], t["missing_repeats"],
                          t["unestimated_cells"], t["window_recorded_cells"]),
                         (38, 110, 27, 80, 0, 38))
        self.assertAlmostEqual(t["recorded_window_ms"], 9176909.0, delta=1.0)
        self.assertAlmostEqual(t["extra_window_ms"], 9417082.0, delta=1.0)
        c = next(x for x in record["cells"] if (x["profile"], x["workload"], x["engine"])
                 == ("kind", "w1_sequential", "airflow-k8s"))
        self.assertEqual((c["repeats"], c["missing"], c["window_repeats"]), (1, 4, 1))
        self.assertAlmostEqual(c["median_window_ms"], 271643.0, delta=1.0)
        self.assertAlmostEqual(c["extra_window_ms"], 1086572.0, delta=1.0)
        ten = repeat_plan.plan(self.ROUND, 10)
        self.assertEqual((ten["target"], ten["totals"]["below"], ten["totals"]["missing_repeats"]),
                         (10, 38, 270))

    def test_a_round_at_the_target_plans_no_missing_repeat_and_check_exits_0(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            for rep in range(5):
                self.write_repeat(root, "single-host", "w1_sequential", "rustflow", rep,
                                  window_ms=2000 + rep * 100)
            record = repeat_plan.plan(root)
            self.assertEqual((record["totals"]["below"], record["totals"]["missing_repeats"],
                              record["totals"]["extra_window_ms"]), (0, 0, 0))
            text = repeat_plan.render(record)
            self.assertIn("every cell meets the target of 5 repeat(s): no repeat missing", text)
            self.assertNotIn("missing;", text)
            proc = self.run_cli(str(root), "--check")
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("0 cell(s) below the target of 5", proc.stdout)

    def test_a_round_below_the_target_reports_the_gap_and_check_exits_1(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.write_repeat(root, "kind", "w5_cron_fleet", "airflow-k8s", 0, window_ms=120000)
            self.write_repeat(root, "kind", "w5_cron_fleet", "airflow-k8s", 1, window_ms=120000)
            text = repeat_plan.render(repeat_plan.plan(root))
            self.assertIn("- cells 1, scored repeats 2; 1 cell(s) below the target of 5", text)
            self.assertIn("- missing to the target: 3 repeat(s) across 1 cell(s)", text)
            self.assertIn("- recorded measurement-window time: 240.0 s over 2 repeat(s)", text)
            self.assertIn("- the missing repeats add 360.0 s at each cell's recorded median window "
                          "-> 600.0 s at the target of 5", text)
            self.assertIn("- kind/w5_cron_fleet/airflow-k8s: 2 repeats, 3 missing; median window "
                          "120.0 s over 2 recorded repeat(s); extra 360.0 s", text)
            self.assertIn("round_overlay.py replaces existing repeat numbers only", text)
            proc = self.run_cli(str(root), "--check")
            self.assertEqual(proc.returncode, 1)
            self.assertIn("1 cell(s) below the target of 5", proc.stdout)

    def test_a_cell_without_a_recorded_window_reports_its_gap_without_a_time(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "round"
            self.write_repeat(root, "kind", "w1_sequential", "rustflow-k8s", 0, with_window=False)
            record = repeat_plan.plan(root)
            c = record["cells"][0]
            self.assertEqual((c["missing"], c["median_window_ms"], c["extra_window_ms"],
                              c["window_repeats"]), (4, None, None, 0))
            self.assertEqual(record["totals"]["unestimated_cells"], 1)
            text = repeat_plan.render(record)
            self.assertIn("- kind/w1_sequential/rustflow-k8s: 1 repeat, 4 missing; window not "
                          "recorded — extra time not estimated", text)
            self.assertIn("1 cell(s) hold no readable window.json", text)
            self.assertIn("(1 cell(s) not estimated)", text)
            proc = self.run_cli(str(root), "--json")
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIsNone(json.loads(proc.stdout)["cells"][0]["median_window_ms"])

    def test_window_ms_reads_end_minus_start_and_refuses_what_is_not_a_window(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            (d / "window.json").write_text(json.dumps({"start_ms": 1000, "end_ms": 3500}),
                                           encoding="utf-8")
            self.assertEqual(repeat_plan.window_ms(d), 2500.0)
            (d / "window.json").write_text(json.dumps({"start_ms": 3500, "end_ms": 1000}),
                                           encoding="utf-8")
            self.assertIsNone(repeat_plan.window_ms(d))
            (d / "window.json").write_text(json.dumps({"start_ms": True, "end_ms": 2000}),
                                           encoding="utf-8")
            self.assertIsNone(repeat_plan.window_ms(d))
            (d / "window.json").write_text(json.dumps({"start_ms": 1000}), encoding="utf-8")
            self.assertIsNone(repeat_plan.window_ms(d))
            (d / "window.json").write_text("{not json", encoding="utf-8")
            self.assertIsNone(repeat_plan.window_ms(d))
            self.assertIsNone(repeat_plan.window_ms(d / "missing"))

    def test_the_cli_refuses_an_empty_round_and_a_target_below_one(self):
        with tempfile.TemporaryDirectory() as td:
            empty = Path(td) / "empty"
            empty.mkdir()
            proc = self.run_cli(str(empty))
            self.assertEqual(proc.returncode, 2)
            self.assertIn("refused: no measured repeat", proc.stderr)
            root = Path(td) / "round"
            self.write_repeat(root, "single-host", "w1_sequential", "rustflow", 0)
            proc = self.run_cli(str(root), "--target", "0")
            self.assertEqual(proc.returncode, 2)
            self.assertIn("refused: target must be at least 1 repeat, got 0", proc.stderr)


if __name__ == "__main__":
    unittest.main()
