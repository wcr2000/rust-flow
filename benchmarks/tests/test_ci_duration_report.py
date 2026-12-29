"""Unit tests for scripts/ci_duration_report.py (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci_duration_report.py"

spec = importlib.util.spec_from_file_location("ci_duration_report", SCRIPT)
assert spec is not None and spec.loader is not None
ci_duration_report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci_duration_report)

BASE = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _run(name, event, seconds, conclusion="success", index=0):
    start = BASE + timedelta(minutes=index * 43)
    return {
        "name": name,
        "event": event,
        "conclusion": conclusion,
        "run_started_at": _iso(start),
        "updated_at": _iso(start + timedelta(seconds=seconds)),
        "created_at": _iso(start - timedelta(seconds=5)),
    }


def _page(*runs):
    return {"total_count": len(runs), "workflow_runs": list(runs)}


class GroupingTests(unittest.TestCase):
    def test_median_per_workflow_and_event_ignores_cancelled(self):
        runs = [
            _run("CI", "pull_request", 100, index=0),
            _run("CI", "pull_request", 120, index=1),
            _run("CI", "pull_request", 300, index=2),
            _run("CI", "pull_request", 900, conclusion="cancelled", index=3),
            _run("CI", "pull_request", 50, conclusion="failure", index=4),
            _run("CI", "push", 400, index=5),
        ]
        summary = ci_duration_report.summarize_runs(runs)
        self.assertEqual(sorted(summary), ["CI|pull_request", "CI|push"])
        self.assertEqual(summary["CI|pull_request"]["samples"], 4)
        self.assertEqual(summary["CI|pull_request"]["median_seconds"], 110.0)
        self.assertEqual(summary["CI|pull_request"]["max_seconds"], 300.0)
        self.assertEqual(summary["CI|push"]["median_seconds"], 400.0)
        self.assertFalse(summary["CI|pull_request"]["enforced"])
        self.assertFalse(summary["CI|push"]["enforced"])

    def test_falls_back_to_created_at_when_start_missing(self):
        run = _run("CI", "push", 60)
        run["run_started_at"] = None
        self.assertEqual(ci_duration_report.run_seconds(run), 65.0)

    def test_snapshot_accepts_page_and_bare_list(self):
        run = _run("CI", "push", 60)
        merged = ci_duration_report.snapshot_runs([_page(run), [run]])
        self.assertEqual(len(merged), 2)


class CheckTests(unittest.TestCase):
    def _baseline(self, seconds, samples):
        runs = [_run("CI", "pull_request", seconds, index=i) for i in range(samples)]
        return ci_duration_report.record_baseline(runs, "c5c310a", "2026-12-30")

    def test_check_passes_on_the_baseline_snapshot(self):
        runs = [_run("CI", "pull_request", 200 + i, index=i) for i in range(28)]
        baseline = ci_duration_report.record_baseline(runs, "c5c310a", "2026-12-30")
        payload = ci_duration_report.report(baseline, ci_duration_report.summarize_runs(runs))
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["regressions"], [])
        self.assertEqual(payload["rows"][0]["status"], "ok")

    def test_twenty_one_percent_slower_fails_the_check(self):
        baseline = self._baseline(100, 6)
        snapshot = ci_duration_report.summarize_runs(
            [_run("CI", "pull_request", 121, index=i) for i in range(6)]
        )
        payload = ci_duration_report.report(baseline, snapshot)
        self.assertFalse(payload["passed"])
        self.assertEqual(payload["regressions"], ["CI|pull_request"])
        self.assertEqual(payload["rows"][0]["status"], "regression")

    def test_exactly_twenty_percent_is_not_a_regression(self):
        baseline = self._baseline(100, 6)
        snapshot = ci_duration_report.summarize_runs(
            [_run("CI", "pull_request", 120, index=i) for i in range(6)]
        )
        self.assertTrue(ci_duration_report.report(baseline, snapshot)["passed"])

    def test_insufficient_snapshot_samples_do_not_fail(self):
        baseline = self._baseline(100, 6)
        snapshot = ci_duration_report.summarize_runs(
            [_run("CI", "pull_request", 500, index=i) for i in range(2)]
        )
        payload = ci_duration_report.report(baseline, snapshot)
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["rows"][0]["status"], "insufficient")

    def test_low_sample_baseline_group_is_recorded_but_skipped(self):
        runs = [_run("Build binaries", "push", 690, index=i) for i in range(2)]
        baseline = ci_duration_report.record_baseline(runs, "c5c310a", "2026-12-30")
        self.assertFalse(baseline["groups"]["Build binaries|push"]["enforced"])
        snapshot = ci_duration_report.summarize_runs(
            [_run("Build binaries", "push", 5000, index=i) for i in range(8)]
        )
        payload = ci_duration_report.report(baseline, snapshot)
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["rows"][0]["status"], "skipped")

    def test_new_workflow_is_informational(self):
        baseline = self._baseline(100, 6)
        snapshot = ci_duration_report.summarize_runs(
            [_run("CI", "pull_request", 100, index=i) for i in range(6)]
            + [_run("probe", "push", 12, index=9)]
        )
        payload = ci_duration_report.report(baseline, snapshot)
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["rows"][-1]["group"], "probe|push")
        self.assertEqual(payload["rows"][-1]["status"], "new")

    def test_missing_group_in_snapshot_is_insufficient(self):
        baseline = self._baseline(100, 6)
        payload = ci_duration_report.report(baseline, {})
        self.assertTrue(payload["passed"])
        self.assertEqual(payload["rows"][0]["status"], "insufficient")
        self.assertIn("no completed runs", ci_duration_report.format_rows(payload)[0])


class CliTests(unittest.TestCase):
    def test_record_then_check_exit_codes(self):
        runs = [_run("CI", "pull_request", 210, index=i) for i in range(6)]
        with tempfile.TemporaryDirectory() as tmp:
            page = Path(tmp) / "runs.json"
            base = Path(tmp) / "baseline.json"
            page.write_text(json.dumps(_page(*runs)), encoding="utf-8")
            self.assertEqual(
                ci_duration_report.main(
                    ["--input", str(page), "--record", str(base), "--commit", "abc1234",
                     "--date", "2026-12-30"]
                ),
                0,
            )
            recorded = json.loads(base.read_text(encoding="utf-8"))
            self.assertEqual(recorded["commit"], "abc1234")
            self.assertEqual(recorded["threshold"], 0.2)
            self.assertEqual(recorded["groups"]["CI|pull_request"]["median_seconds"], 210.0)
            self.assertEqual(
                ci_duration_report.main(
                    ["--input", str(page), "--baseline", str(base), "--check"]
                ),
                0,
            )
            slower = Path(tmp) / "slow.json"
            slower.write_text(
                json.dumps(
                    _page(*[_run("CI", "pull_request", 260, index=i) for i in range(6)])
                ),
                encoding="utf-8",
            )
            self.assertEqual(
                ci_duration_report.main(
                    ["--input", str(slower), "--baseline", str(base), "--check"]
                ),
                1,
            )

    def test_missing_baseline_returns_two(self):
        with tempfile.TemporaryDirectory() as tmp:
            page = Path(tmp) / "runs.json"
            page.write_text(json.dumps(_page(_run("CI", "push", 60))), encoding="utf-8")
            self.assertEqual(
                ci_duration_report.main(
                    ["--input", str(page), "--baseline", str(Path(tmp) / "none.json")]
                ),
                2,
            )


if __name__ == "__main__":
    unittest.main()
