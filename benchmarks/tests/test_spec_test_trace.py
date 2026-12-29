"""Unit tests for scripts/spec_test_trace.py (standard library only).

  python3 -m unittest discover -s benchmarks/tests -v
"""

from __future__ import annotations

import importlib.util
import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "spec_test_trace.py"

spec = importlib.util.spec_from_file_location("spec_test_trace", SCRIPT)
assert spec is not None and spec.loader is not None
spec_test_trace = importlib.util.module_from_spec(spec)
spec.loader.exec_module(spec_test_trace)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\r\n")


class FixtureTests(unittest.TestCase):
    """Traceability counts on a tiny synthetic repository."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)

        _write(
            cls.root / "crates/rustflow-a/tests/rf001_demo.rs",
            "#[test]\nfn first_case() {}\n",
        )
        _write(
            cls.root / "crates/rustflow-a/tests/rf002_empty.rs",
            "//! helper only, no test attribute here\nfn helper() {}\n",
        )
        _write(
            cls.root / "crates/rustflow-a/src/lib.rs",
            "pub fn demo_case() {}\n",
        )
        _write(
            cls.root / "specs/RF-001-demo.md",
            "Status: implemented\n"
            "Tests: `crates/rustflow-a/tests/rf001_demo.rs`, "
            "case `first_case`.\n",
        )
        _write(
            cls.root / "specs/RF-002-demo.md",
            "Status: implemented\n"
            "Cites `crates/rustflow-a/tests/rf002_empty.rs` and "
            "`crates/rustflow-a/tests/gone.rs`.\n",
        )
        _write(
            cls.root / "specs/RF-003-demo.md",
            "Status: implemented\nNo test is named here.\n",
        )
        _write(
            cls.root / "specs/RF-004-demo.md",
            "Status: implemented\nMentions `nowhere_case_name`.\n",
        )
        _write(
            cls.root / "specs/RF-005-demo.md",
            "Status: part implemented — scope only\nNothing cited.\n",
        )

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_counts_on_fixture(self):
        metrics, issues = spec_test_trace.audit(self.root)
        self.assertEqual(metrics["specs_total"], 5)
        self.assertEqual(metrics["specs_cited"], 1)
        self.assertEqual(metrics["specs_uncited_implemented"], 2)
        self.assertEqual(metrics["specs_uncited_part"], 1)
        self.assertEqual(metrics["test_citations"], 3)
        self.assertEqual(metrics["citations_missing"], 2)
        self.assertEqual(
            issues["missing_citations"],
            [
                "RF-002-demo.md: crates/rustflow-a/tests/gone.rs",
                "RF-002-demo.md: crates/rustflow-a/tests/rf002_empty.rs",
            ],
        )
        self.assertEqual(
            issues["uncited_implemented"],
            ["RF-003-demo.md", "RF-004-demo.md"],
        )
        self.assertEqual(issues["uncited_part"], ["RF-005-demo.md"])

    def test_cited_name_must_exist_in_code(self):
        metrics, issues = spec_test_trace.audit(self.root)
        # `first_case` is in a test file, `nowhere_case_name` is nowhere.
        self.assertEqual(issues["missing_names"], ["RF-004-demo.md: nowhere_case_name"])
        self.assertEqual(metrics["names_missing"], 1)

    def test_check_exits_one_on_a_gap(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = spec_test_trace.main(["--root", str(self.root), "--check"])
        self.assertEqual(code, 1)
        self.assertIn("uncited implemented spec: RF-003-demo.md", err.getvalue())
        self.assertIn("missing cited name: RF-004-demo.md: nowhere_case_name", err.getvalue())

    def test_check_passes_when_nothing_is_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write(
                root / "crates/rustflow-a/tests/rf001_demo.rs",
                "#[test]\nfn first_case() {}\n",
            )
            _write(
                root / "specs/RF-001-demo.md",
                "Status: implemented\nSee `crates/rustflow-a/tests/rf001_demo.rs` "
                "(`first_case`).\n",
            )
            _write(root / "specs/RF-201-scope.md", "Status: part implemented — scope\n")
            out = io.StringIO()
            with redirect_stdout(out):
                code = spec_test_trace.main(["--root", str(root), "--check"])
        self.assertEqual(code, 0)
        self.assertIn("citations_missing 0", out.getvalue())
        self.assertIn("names_missing 0", out.getvalue())

    def test_real_repository_has_no_traceability_gap(self):
        metrics, issues = spec_test_trace.audit(ROOT)
        self.assertEqual(issues["missing_citations"], [])
        self.assertEqual(issues["missing_names"], [])
        self.assertEqual(issues["uncited_implemented"], [])
        self.assertEqual(metrics["specs_uncited_implemented"], 0)


if __name__ == "__main__":
    unittest.main()
