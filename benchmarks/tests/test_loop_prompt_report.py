"""Unit tests for scripts/loop_prompt_report.py (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "loop_prompt_report.py"

spec = importlib.util.spec_from_file_location("loop_prompt_report", SCRIPT)
assert spec is not None and spec.loader is not None
loop_prompt_report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(loop_prompt_report)

JOB = "rustflow-hourly-loop"
MARKER = (
    '[IMPORTANT: The user has invoked the "{name}" skill, indicating they want to '
    "follow its instructions. The full skill content is loaded below.]"
)


def _prompt_file(
    *,
    job=JOB,
    run_time="2026-12-30 07:00:00",
    dev="dev body",
    pr=None,
    loop="You are the recurring loop instructions",
    header=None,
    preamble=True,
    response="ok",
):
    parts = []
    if preamble:
        parts.append("\n")
    parts.append(MARKER.format(name="rustflow-dev") + "\n\n" + dev + "\n")
    if pr is not None:
        parts.append("\n" + MARKER.format(name="github-pr-workflow") + "\n\n" + pr + "\n")
    if loop is not None:
        parts.append("\n" + loop + "\n")
    body = "".join(parts)
    text = (
        f"# Cron Job: {job}\n\n**Job ID:** abc\n**Run Time:** {run_time}\n"
        "**Schedule:** every 120m\n\n"
    )
    if header is not None:
        text += f"**Prompt Characters:** {header}\n"
    text += "## Prompt\n" + body
    text += f"\n**Response Characters:** {len(response)}\n## Response\n\n{response}\n"
    return text


def _write(directory: Path, name: str, text: str) -> Path:
    path = directory / name
    path.write_text(text, encoding="utf-8")
    return path


def _sizes(latest, samples=6, job=JOB):
    """A summarized job dict shaped like summarize_job's output."""
    return {
        job: {
            "samples": samples,
            "latest_chars": latest,
            "latest_run_time": "2026-12-30 07:00:00",
            "median_chars": float(latest),
            "min_chars": latest,
            "max_chars": latest,
            "sections": {"skill: rustflow-dev": 10},
            "enforced": samples >= loop_prompt_report.MIN_SAMPLES,
        }
    }


def _baseline(chars=100, enforced=True, threshold=0.20, samples=6):
    return {
        "schema": 1,
        "commit": "abc1234",
        "recorded_at": "2026-12-30",
        "threshold": threshold,
        "min_samples": loop_prompt_report.MIN_SAMPLES,
        "jobs": {
            JOB: {
                "samples": samples,
                "latest_chars": chars,
                "latest_run_time": "2026-12-30 07:00:00",
                "median_chars": float(chars),
                "min_chars": chars,
                "max_chars": chars,
                "sections": {},
                "enforced": enforced,
            }
        },
    }


class ParsePromptTextTests(unittest.TestCase):
    def test_reads_header_job_and_run_time(self):
        run = loop_prompt_report.parse_prompt_text(
            _prompt_file(header=4321), name="2026-12-30_07-00-00.md"
        )
        self.assertEqual(run["job"], JOB)
        self.assertEqual(run["run_time"], "2026-12-30 07:00:00")
        self.assertEqual(run["prompt_chars"], 4321)
        self.assertEqual(run["source"], "2026-12-30_07-00-00.md")

    def test_falls_back_to_body_length_without_header(self):
        run = loop_prompt_report.parse_prompt_text(_prompt_file(dev="abcd", pr=None))
        self.assertGreater(run["body_chars"], len("abcd"))
        self.assertEqual(run["prompt_chars"], run["body_chars"])

    def test_body_stops_at_response_marker(self):
        text = _prompt_file(header=99, response="x" * 500)
        run = loop_prompt_report.parse_prompt_text(text)
        self.assertLess(run["body_chars"], 600)
        self.assertEqual(run["prompt_chars"], 99)

    def test_sections_cover_each_skill_and_the_loop_instructions(self):
        run = loop_prompt_report.parse_prompt_text(
            _prompt_file(dev="d" * 40, pr="p" * 30, loop="You are the recurring " + "l" * 10)
        )
        sections = run["sections"]
        self.assertEqual(
            list(sections),
            ["preamble", "skill: rustflow-dev", "skill: github-pr-workflow", "loop instructions"],
        )
        self.assertLess(sections["preamble"], 5)
        self.assertGreater(sections["skill: rustflow-dev"], sections["skill: github-pr-workflow"])
        self.assertEqual(sections["loop instructions"], len("You are the recurring ") + 10)

    def test_sections_sum_matches_body_without_trailing_whitespace(self):
        run = loop_prompt_report.parse_prompt_text(_prompt_file(dev="d" * 20, pr="p" * 10))
        self.assertEqual(sum(run["sections"].values()), run["body_chars"])

    def test_unknown_job_and_missing_prompt_heading(self):
        run = loop_prompt_report.parse_prompt_text("just text\n**Prompt Characters:** 12\n")
        self.assertEqual(run["job"], "unknown")
        self.assertEqual(run["prompt_chars"], 12)
        self.assertIsNone(run["run_time"])

    def test_no_loop_marker_leaves_last_skill_to_the_end(self):
        run = loop_prompt_report.parse_prompt_text(_prompt_file(dev="abcd", pr="efgh", loop=None))
        self.assertNotIn("loop instructions", run["sections"])
        self.assertEqual(
            run["sections"]["skill: github-pr-workflow"],
            len(MARKER.format(name="github-pr-workflow")) + 2 + 4,
        )


class SummarizeTests(unittest.TestCase):
    def test_latest_is_the_newest_run_time_not_file_order(self):
        runs = [
            loop_prompt_report.parse_prompt_text(
                _prompt_file(header=500, run_time="2026-12-30 09:00:00"), name="a.md"
            ),
            loop_prompt_report.parse_prompt_text(
                _prompt_file(header=300, run_time="2026-12-29 09:00:00"), name="b.md"
            ),
        ]
        job = loop_prompt_report.summarize_runs(runs)[JOB]
        self.assertEqual(job["latest_chars"], 500)
        self.assertEqual(job["min_chars"], 300)
        self.assertEqual(job["max_chars"], 500)
        self.assertEqual(job["median_chars"], 400.0)
        self.assertEqual(job["samples"], 2)
        self.assertFalse(job["enforced"])

    def test_groups_by_job_name(self):
        runs = [
            loop_prompt_report.parse_prompt_text(_prompt_file(header=10, job="other")),
            loop_prompt_report.parse_prompt_text(_prompt_file(header=20)),
        ]
        summary = loop_prompt_report.summarize_runs(runs)
        self.assertEqual(sorted(summary), ["other", JOB])
        self.assertEqual(summary[JOB]["latest_chars"], 20)

    def test_enforced_needs_min_samples(self):
        runs = [
            loop_prompt_report.parse_prompt_text(_prompt_file(header=10, run_time=f"2026-12-30 0{i}:00:00"))
            for i in range(loop_prompt_report.MIN_SAMPLES)
        ]
        self.assertTrue(loop_prompt_report.summarize_runs(runs)[JOB]["enforced"])


class ExpandInputTests(unittest.TestCase):
    def test_directory_expands_to_sorted_markdown_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            _write(directory, "b.md", "x")
            _write(directory, "a.md", "x")
            _write(directory, "notes.txt", "x")
            files = loop_prompt_report.expand_inputs([str(directory)])
            self.assertEqual([p.name for p in files], ["a.md", "b.md"])

    def test_files_and_directories_can_be_mixed(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            one = _write(directory, "one.md", "x")
            extra = _write(directory, "two.md", "x")
            files = loop_prompt_report.expand_inputs([str(one), str(directory)])
            self.assertEqual([p.name for p in files], ["one.md", "two.md"])
            self.assertIn(extra, files)


class BaselineTests(unittest.TestCase):
    def test_record_baseline_carries_protocol_fields(self):
        runs = [loop_prompt_report.parse_prompt_text(_prompt_file(header=100))]
        baseline = loop_prompt_report.record_baseline(runs, "abc1234", "2026-12-30")
        self.assertEqual(baseline["schema"], 1)
        self.assertEqual(baseline["commit"], "abc1234")
        self.assertEqual(baseline["recorded_at"], "2026-12-30")
        self.assertEqual(baseline["threshold"], 0.20)
        self.assertEqual(baseline["jobs"][JOB]["latest_chars"], 100)

    def test_record_round_trips_through_json(self):
        runs = [loop_prompt_report.parse_prompt_text(_prompt_file(header=100))]
        baseline = loop_prompt_report.record_baseline(runs, "abc1234", "2026-12-30")
        again = json.loads(json.dumps(baseline))
        self.assertEqual(again["jobs"][JOB]["sections"], baseline["jobs"][JOB]["sections"])


class CompareTests(unittest.TestCase):
    def test_ok_when_flat(self):
        rows = loop_prompt_report.compare(_baseline(100), _sizes(100))
        self.assertEqual(rows[0]["status"], "ok")
        self.assertEqual(rows[0]["delta"], 0.0)

    def test_boundary_exactly_twenty_percent_passes_and_one_more_fails(self):
        self.assertEqual(loop_prompt_report.compare(_baseline(100), _sizes(120))[0]["status"], "ok")
        self.assertEqual(
            loop_prompt_report.compare(_baseline(100), _sizes(121))[0]["status"], "regression"
        )

    def test_regression_names_the_job_in_the_report(self):
        payload = loop_prompt_report.report(_baseline(100), _sizes(150))
        self.assertFalse(payload["passed"])
        self.assertEqual(payload["regressions"], [JOB])
        self.assertEqual(payload["rows"][0]["delta"], 0.5)

    def test_non_enforced_baseline_is_skipped(self):
        rows = loop_prompt_report.compare(_baseline(100, enforced=False), _sizes(500))
        self.assertEqual(rows[0]["status"], "skipped")
        self.assertIsNone(rows[0]["delta"])

    def test_few_snapshot_runs_are_insufficient(self):
        rows = loop_prompt_report.compare(_baseline(100), _sizes(500, samples=2))
        self.assertEqual(rows[0]["status"], "insufficient")

    def test_job_missing_from_snapshot_is_insufficient(self):
        rows = loop_prompt_report.compare(_baseline(100), {})
        self.assertEqual(rows[0]["status"], "insufficient")
        self.assertIsNone(rows[0]["latest_chars"])

    def test_unseen_job_is_new_and_does_not_fail(self):
        snapshot = _sizes(50, job="another-job")
        payload = loop_prompt_report.report(_baseline(100), snapshot)
        self.assertTrue(payload["passed"])
        self.assertEqual([row["status"] for row in payload["rows"]], ["insufficient", "new"])


class CliTests(unittest.TestCase):
    def _run_cli(self, *args):
        return loop_prompt_report.main(list(args))

    def test_record_then_check_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            baseline_path = directory / "baseline.json"
            for i in range(loop_prompt_report.MIN_SAMPLES):
                _write(directory, f"2026-12-30_0{i}-00-00.md", _prompt_file(header=100))
            code = self._run_cli(
                "--input", str(directory), "--record", str(baseline_path),
                "--commit", "abc1234", "--date", "2026-12-30",
            )
            self.assertEqual(code, 0)
            self.assertTrue(baseline_path.exists())
            code = self._run_cli(
                "--input", str(directory), "--check", "--baseline", str(baseline_path)
            )
            self.assertEqual(code, 0)

    def test_check_fails_on_a_latest_run_over_threshold(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            baseline_path = directory / "baseline.json"
            baseline_path.write_text(json.dumps(_baseline(100)), encoding="utf-8")
            for i in range(loop_prompt_report.MIN_SAMPLES):
                _write(directory, f"2026-12-30_0{i}-00-00.md", _prompt_file(header=100))
            _write(directory, "2026-12-30_09-00-00.md", _prompt_file(header=121, run_time="2026-12-30 09:00:00"))
            code = self._run_cli("--input", str(directory), "--check", "--baseline", str(baseline_path))
            self.assertEqual(code, 1)

    def test_missing_baseline_exits_two(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            _write(directory, "a.md", _prompt_file(header=100))
            code = self._run_cli("--input", str(directory), "--baseline", str(directory / "nope.json"))
            self.assertEqual(code, 2)

    def test_format_rows_lists_the_sections(self):
        rows = loop_prompt_report.compare(_baseline(100), _sizes(100))
        payload = {"rows": rows, "threshold": 0.2, "passed": True}
        lines = loop_prompt_report.format_rows(payload)
        self.assertEqual(len(lines), 2)
        self.assertIn("latest 100 chars baseline 100", lines[0])
        self.assertIn("skill: rustflow-dev 10", lines[1])


if __name__ == "__main__":
    unittest.main()
