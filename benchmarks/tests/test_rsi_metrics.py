"""Unit tests for scripts/rsi_metrics.py (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "rsi_metrics.py"

spec = importlib.util.spec_from_file_location("rsi_metrics", SCRIPT)
assert spec is not None and spec.loader is not None
rsi_metrics = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsi_metrics)


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\r\n")


class CollectFixtureTests(unittest.TestCase):
    """Counts on a tiny synthetic repository."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        _git(cls.root, "init", "-q")

        _write(
            cls.root / "crates/rustflow-a/src/lib.rs",
            "#[test]\nfn one() {}\n#[tokio::test]\nasync fn two() {}\n",
        )
        _write(
            cls.root / "crates/rustflow-a/tests/api.rs",
            "#[test]\nfn t1() {}\n#[test]\nfn t2() {}\n",
        )
        _write(cls.root / "crates/rustflow-b/src/main.rs", "fn main() {}\n")
        _write(cls.root / "crates/README.md", "crates\n")

        _write(
            cls.root / "specs/RF-001-demo.md",
            "Status: implemented\n- [x] done\n- [ ] open one\n  - [ ] open two\n",
        )
        _write(
            cls.root / "specs/RF-002-demo.md",
            "Status: part implemented — dynamic mapping\n- [x] only\n",
        )

        _write(cls.root / "docs/adr/ADR-001-demo.md", "Status: accepted\n")
        _write(cls.root / "docs/adr/README.md", "index\n")

        _write(cls.root / "legal/provenance/RF-001.yaml", "review:\n  status: signed_off\n")
        _write(cls.root / "legal/provenance/RF-002.yaml", "review:\n  status: pending\n")

        _write(cls.root / "benchmarks/results/README.md", "results\n")
        _write(cls.root / "benchmarks/results/2026-01-01/abc123/README.md", "run\n")
        _write(cls.root / "benchmarks/results/2026-01-02/def456/README.md", "run\n")

        _git(cls.root, "add", "-A")
        # Untracked files must not count.
        _write(cls.root / "crates/rustflow-a/src/untracked.rs", "#[test]\nfn x() {}\n")

        cls.metrics = rsi_metrics.collect(cls.root)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_tracked_rust_files(self):
        # lib.rs (4 lines) + api.rs (4) + main.rs (1); the untracked file is ignored.
        self.assertEqual(self.metrics["rust_loc"], 9)
        self.assertEqual(self.metrics["test_files"], 1)

    def test_test_attribute_lines(self):
        self.assertEqual(self.metrics["test_fns"], 4)

    def test_crate_directories(self):
        self.assertEqual(self.metrics["crates"], 2)

    def test_specs(self):
        self.assertEqual(self.metrics["specs_total"], 2)
        self.assertEqual(self.metrics["specs_part"], 1)
        self.assertEqual(self.metrics["specs_open_boxes"], 2)

    def test_adrs(self):
        self.assertEqual(self.metrics["adrs"], 1)

    def test_provenance(self):
        self.assertEqual(self.metrics["provenance_records"], 2)
        self.assertEqual(self.metrics["provenance_pending"], 1)

    def test_benchmark_result_sets_depth_two_only(self):
        self.assertEqual(self.metrics["benchmark_result_sets"], 2)

    def test_every_metric_present(self):
        self.assertEqual(tuple(self.metrics), rsi_metrics.METRICS)


class CliTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        _git(self.root, "init", "-q")
        _write(self.root / "crates/rustflow-a/src/lib.rs", "#[test]\nfn one() {}\n")
        _write(self.root / "specs/RF-001-demo.md", "Status: implemented\n")
        _git(self.root, "add", "-A")

    def tearDown(self):
        self._tmp.cleanup()

    def _run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--root", str(self.root), *args],
            check=True,
            capture_output=True,
            text=True,
        )

    def test_text_output_is_metric_value_lines(self):
        out = self._run().stdout
        lines = out.splitlines()
        self.assertEqual(len(lines), len(rsi_metrics.METRICS))
        parsed = dict(line.split(" ", 1) for line in lines)
        self.assertEqual(tuple(parsed), rsi_metrics.METRICS)
        self.assertEqual(parsed["rust_loc"], "2")

    def test_json_matches_text(self):
        text = dict(
            line.split(" ", 1)
            for line in self._run().stdout.splitlines()
        )
        data = json.loads(self._run("--json").stdout)
        self.assertEqual(data, {k: int(v) for k, v in text.items()})

    def test_out_writes_text_block(self):
        target = self.root / "snapshot.txt"
        self._run("--out", str(target))
        self.assertEqual(target.read_text(encoding="utf-8"), self._run().stdout)


class WorkspaceTests(unittest.TestCase):
    @unittest.skipUnless((ROOT / ".git").exists(), "not a git checkout")
    def test_workspace_metrics_are_positive(self):
        metrics = rsi_metrics.collect(ROOT)
        self.assertGreater(metrics["rust_loc"], 0)
        self.assertGreater(metrics["test_fns"], 0)
        self.assertGreaterEqual(metrics["specs_total"], 1)


if __name__ == "__main__":
    unittest.main()
