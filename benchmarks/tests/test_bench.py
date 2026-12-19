"""Unit tests for the benchmark tooling (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import csv
import json
import os
import sqlite3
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
import rf_payload  # noqa: E402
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
        self.assertFalse(by["w6_notify"].rustflow_supported)
        self.assertFalse(by["w2_mapped_d1s_c4"].rustflow_supported)

    def test_duration_tags(self):
        self.assertEqual(bench_spec.duration_tag(0.1), "d100ms")
        self.assertEqual(bench_spec.duration_tag(3), "d3s")
        self.assertEqual(bench_spec.duration_tag(2.5), "d2p5s")


class GeneratorTests(unittest.TestCase):
    def run_gen(self, workload, out):
        return subprocess.run(
            [sys.executable, str(BENCH / "scripts" / "gen_rustflow.py"), "--workload", workload,
             "--out", out, "--sink", "/bench/sink", "--python", "/usr/bin/python3",
             "--payload-dir", "/opt/bench/payload"], capture_output=True, text=True)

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

    def test_relative_paths_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p = subprocess.run(
                [sys.executable, str(BENCH / "scripts" / "gen_rustflow.py"), "--workload",
                 "w1_sequential", "--out", d, "--sink", "relative/sink"],
                capture_output=True, text=True)
            self.assertNotEqual(p.returncode, 0)


class PayloadTests(unittest.TestCase):
    def test_hash_is_deterministic(self):
        a = rf_payload.result_hash("p", "t", None, "s")
        self.assertEqual(a, rf_payload.result_hash("p", "t", None, "s"))
        self.assertNotEqual(a, rf_payload.result_hash("p", "t", "000", "s"))

    def test_effect_written(self):
        with tempfile.TemporaryDirectory() as d:
            out = rf_payload.work(engine="e", pipeline="p", task_id="t", duration_s=0, sink=d)
            lines = Path(d, "effects.jsonl").read_text().splitlines()
            self.assertEqual(len(lines), 1)
            rec = json.loads(lines[0])
            self.assertEqual(rec["result_hash"], out["result_hash"])
            self.assertLessEqual(rec["user_start_ns"], rec["user_end_ns"])

    def test_flaky_fails_odd_calls_only(self):
        with tempfile.TemporaryDirectory() as d:
            kw = dict(engine="e", pipeline="p", task_id="f", duration_s=0, sink=d, flaky=True)
            with self.assertRaises(rf_payload.PayloadFailure):
                rf_payload.work(**kw)
            rf_payload.work(**kw)
            with self.assertRaises(rf_payload.PayloadFailure):
                rf_payload.work(**kw)
            self.assertEqual(len(Path(d, "effects.jsonl").read_text().splitlines()), 1)

    def test_fail_every(self):
        with tempfile.TemporaryDirectory() as d:
            results = []
            for _ in range(6):
                try:
                    rf_payload.work(engine="e", pipeline="p", task_id="x", duration_s=0, sink=d,
                                    fail_every=3)
                    results.append(True)
                except rf_payload.PayloadFailure:
                    results.append(False)
            self.assertEqual(results, [True, True, False, True, True, False])

    def test_cli_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            env = {**os.environ, "PYTHONPATH": str(BENCH / "payload")}
            base = [sys.executable, "-m", "rf_payload", "--engine", "e", "--pipeline", "p",
                    "--task", "f", "--duration", "0", "--sink", d, "--flaky"]
            self.assertEqual(subprocess.run(base, env=env, capture_output=True).returncode, 1)
            self.assertEqual(subprocess.run(base, env=env, capture_output=True).returncode, 0)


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
                                "result_hash": rf_payload.result_hash("w1_seq_d100ms", tid, None,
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
                 "pid": 1, "result_hash": rf_payload.result_hash("w1_seq_d100ms", "t01", None,
                                                                 "rf-bench-1"),
                 "user_start_ns": 1, "user_end_ns": 2}
            (d / "effects.jsonl").write_text(json.dumps(e) + "\n")
            summarize.main(["--results", str(d), "--sink", str(d)])
            s = json.loads((d / "summary.json").read_text())
            self.assertFalse(s["correctness"]["pass"])
            self.assertEqual(s["correctness"]["duplicate_effects"], 1)

    def test_percentile_nearest_rank(self):
        self.assertEqual(summarize.pct([1, 2, 3, 4], 50), 2)
        self.assertEqual(summarize.pct([1, 2, 3, 4], 95), 4)
        self.assertIsNone(summarize.pct([], 50))


if __name__ == "__main__":
    unittest.main()
