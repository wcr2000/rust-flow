"""Unit tests for scripts/loop_iteration_report.py (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "loop_iteration_report.py"

spec = importlib.util.spec_from_file_location("loop_iteration_report", SCRIPT)
assert spec is not None and spec.loader is not None
loop_iteration_report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(loop_iteration_report)

JOB = "rustflow-hourly-loop"


def _run(iterations, job=JOB, end_reason="cron_complete", index=0, tool_calls=None):
    return {
        "job": job,
        "started_at": f"2026-12-30T0{index % 10}:00:00",
        "ended_at": f"2026-12-30T0{index % 10}:20:00",
        "end_reason": end_reason,
        "iterations": iterations,
        "tool_calls": iterations if tool_calls is None else tool_calls,
    }


def _snapshot(*runs):
    return {"runs": list(runs)}


def _baseline(median=56, samples=137, cap_hits=0, enforced=True, threshold=0.20):
    return {
        "schema": 1,
        "commit": "7a82476",
        "threshold": threshold,
        "min_samples": 5,
        "cap": 100,
        "jobs": {
            JOB: {
                "samples": samples,
                "median_iterations": median,
                "min_iterations": 8,
                "max_iterations": median,
                "cap_hits": cap_hits,
                "enforced": enforced,
            }
        },
    }


class GroupingTests(unittest.TestCase):
    def test_median_per_job_ignores_suppressed_and_unfinished_runs(self):
        snapshot = loop_iteration_report.snapshot_runs(
            [
                _snapshot(
                    _run(30),
                    _run(40),
                    _run(200),  # runaway run: median must not move
                    _run(0, end_reason="cron_suppressed"),
                    _run(90, end_reason="missed"),
                    _run(50, job="other-loop"),
                )
            ]
        )
        summary = loop_iteration_report.summarize_runs(snapshot)
        self.assertEqual(sorted(summary), sorted([JOB, "other-loop"]))
        self.assertEqual(summary[JOB]["samples"], 3)
        self.assertEqual(summary[JOB]["median_iterations"], 40.0)
        self.assertEqual(summary[JOB]["max_iterations"], 200)
        self.assertEqual(summary["other-loop"]["samples"], 1)

    def test_missing_or_negative_iterations_are_skipped(self):
        runs = [
            {"job": JOB, "end_reason": "cron_complete"},
            {"job": JOB, "end_reason": "cron_complete", "iterations": -1},
            {"job": JOB, "end_reason": "cron_complete", "iterations": 12},
        ]
        summary = loop_iteration_report.summarize_runs(runs)
        self.assertEqual(summary[JOB]["samples"], 1)
        self.assertEqual(summary[JOB]["median_iterations"], 12.0)

    def test_cap_hits_count_runs_at_or_above_the_cap(self):
        summary = loop_iteration_report.summarize_runs(
            [_run(99), _run(100), _run(135)]
        )
        self.assertEqual(summary[JOB]["cap_hits"], 2)

    def test_even_sample_median_is_recorded_as_a_float(self):
        summary = loop_iteration_report.summarize_runs([_run(10), _run(11)])
        self.assertEqual(summary[JOB]["median_iterations"], 10.5)

    def test_small_group_is_recorded_but_not_enforced(self):
        summary = loop_iteration_report.summarize_runs([_run(20), _run(30), _run(40), _run(50)])
        self.assertEqual(summary[JOB]["samples"], 4)
        self.assertFalse(summary[JOB]["enforced"])
        summary = loop_iteration_report.summarize_runs(
            [_run(20), _run(30), _run(40), _run(50), _run(60)]
        )
        self.assertTrue(summary[JOB]["enforced"])

    def test_bare_list_snapshot_is_accepted(self):
        runs = loop_iteration_report.snapshot_runs([[_run(7)]])
        self.assertEqual(len(runs), 1)
        with self.assertRaises(ValueError):
            loop_iteration_report.snapshot_runs(["not a snapshot"])


class BaselineTests(unittest.TestCase):
    def test_record_baseline_carries_the_budget_settings(self):
        baseline = loop_iteration_report.record_baseline(
            [_run(value) for value in (40, 50, 60, 70, 80)], "7a82476", "2026-12-30"
        )
        self.assertEqual(baseline["schema"], 1)
        self.assertEqual(baseline["commit"], "7a82476")
        self.assertEqual(baseline["recorded_at"], "2026-12-30")
        self.assertEqual(baseline["threshold"], 0.20)
        self.assertEqual(baseline["min_samples"], 5)
        self.assertEqual(baseline["cap"], 100)
        self.assertEqual(baseline["jobs"][JOB]["median_iterations"], 60.0)
        self.assertTrue(baseline["jobs"][JOB]["enforced"])

    def test_recorded_snapshot_passes_its_own_baseline(self):
        runs = [_run(value) for value in (40, 50, 60, 70, 80)]
        baseline = loop_iteration_report.record_baseline(runs, "7a82476", "2026-12-30")
        payload = loop_iteration_report.report(
            baseline, loop_iteration_report.summarize_runs(runs)
        )
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["rows"][0]["status"], "ok")
        self.assertEqual(payload["regressions"], [])


class CheckTests(unittest.TestCase):
    def _row(self, baseline, runs):
        payload = loop_iteration_report.report(
            baseline, loop_iteration_report.summarize_runs(runs)
        )
        return payload, payload["rows"][0]

    def test_median_growth_past_twenty_percent_is_a_regression(self):
        payload, row = self._row(_baseline(median=56), [_run(68)] * 5)
        self.assertEqual(row["status"], "regression")
        self.assertFalse(payload["passed"])

    def test_median_growth_of_exactly_twenty_percent_passes(self):
        payload, row = self._row(_baseline(median=50), [_run(60)] * 5)
        self.assertEqual(row["delta"], 0.2)
        self.assertEqual(row["status"], "ok")
        self.assertTrue(payload["passed"])

    def test_one_run_at_the_cap_fails_with_an_unchanged_median(self):
        runs = [_run(56), _run(56), _run(56), _run(56), _run(100)]
        payload, row = self._row(_baseline(median=56), runs)
        self.assertLess(row["delta"], 0.20)
        self.assertEqual(row["cap_hits"], 1)
        self.assertEqual(row["status"], "regression")

    def test_cap_hit_already_in_the_baseline_is_not_an_extra_regression(self):
        runs = [_run(56), _run(56), _run(56), _run(100), _run(56)]
        payload, row = self._row(_baseline(median=56, cap_hits=1), runs)
        self.assertEqual(row["status"], "ok")

    def test_too_few_snapshot_runs_are_insufficient_not_a_regression(self):
        payload, row = self._row(_baseline(median=56), [_run(200)] * 4)
        self.assertEqual(row["status"], "insufficient")
        self.assertTrue(payload["passed"])

    def test_unenforced_baseline_job_is_skipped(self):
        payload, row = self._row(_baseline(enforced=False), [_run(500)] * 6)
        self.assertEqual(row["status"], "skipped")
        self.assertTrue(payload["passed"])

    def test_job_absent_from_baseline_is_reported_new(self):
        payload = loop_iteration_report.report(
            _baseline(), loop_iteration_report.summarize_runs([_run(30, job="nightly-loop")])
        )
        self.assertEqual([row["status"] for row in payload["rows"]], ["insufficient", "new"])
        self.assertTrue(payload["passed"])


class CliTests(unittest.TestCase):
    def test_check_exit_codes_on_a_recorded_baseline(self):
        runs = [_run(value) for value in (40, 50, 60, 70, 80)]
        with tempfile.TemporaryDirectory() as tmp:
            snap = Path(tmp) / "loop_runs.json"
            base = Path(tmp) / "baseline.json"
            snap.write_text(json.dumps(_snapshot(*runs)), encoding="utf-8")
            self.assertEqual(
                loop_iteration_report.main(
                    ["--input", str(snap), "--record", str(base), "--commit", "7a82476"]
                ),
                0,
            )
            self.assertEqual(
                loop_iteration_report.main(
                    ["--input", str(snap), "--baseline", str(base), "--check"]
                ),
                0,
            )
            snap.write_text(json.dumps(_snapshot(*([_run(80)] * 5))), encoding="utf-8")
            self.assertEqual(
                loop_iteration_report.main(
                    ["--input", str(snap), "--baseline", str(base), "--check"]
                ),
                1,
            )

    def test_missing_baseline_exits_two(self):
        with tempfile.TemporaryDirectory() as tmp:
            snap = Path(tmp) / "loop_runs.json"
            snap.write_text(json.dumps(_snapshot(_run(30))), encoding="utf-8")
            code = loop_iteration_report.main(
                ["--input", str(snap), "--baseline", str(Path(tmp) / "absent.json")]
            )
            self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
