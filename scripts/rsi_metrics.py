#!/usr/bin/env python3
"""Local RSI metrics for the Evaluate step (docs/sop/RSI_PROTOCOL.md).

Prints the repository-side metrics defined in docs/rsi/RSI_BENCHMARKS.md in
one call, so an iteration's Evaluate step is one command instead of the
hand-run block of git/grep/wc commands:

  python3 scripts/rsi_metrics.py
  python3 scripts/rsi_metrics.py --json
  python3 scripts/rsi_metrics.py --out snapshot.txt

Text output is one `metric value` line per metric in the order of the
baseline table in RSI_BENCHMARKS.md. Metric definitions are frozen there;
this script implements them verbatim and adds none of its own.

The GitHub-side metrics (open_issues, open_prs, releases_published) are not
computed here: they need the API and a token, which is never committed.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

METRICS = (
    "rust_loc",
    "test_fns",
    "test_files",
    "crates",
    "specs_total",
    "specs_part",
    "specs_open_boxes",
    "adrs",
    "provenance_records",
    "provenance_pending",
    "benchmark_result_sets",
)

TEST_RE = re.compile(r"#\[(?:tokio::)?test")
OPEN_BOX_RE = re.compile(r"^\s*- \[ \]")
PART_STATUS = "Status: part implemented"


def tracked_files(root: Path, *pathspecs: str) -> list[str]:
    """Tracked paths matching the pathspecs, as git ls-files lists them."""
    cmd = ["git", "-C", str(root), "ls-files", "-z", "--", *pathspecs]
    out = subprocess.run(cmd, check=True, capture_output=True).stdout
    return [p for p in out.decode("utf-8", "replace").split("\0") if p]


def line_count(path: Path) -> int:
    """Lines as `wc -l` counts them: newline bytes (CRLF included)."""
    data = path.read_bytes()
    return data.count(b"\n")


def matching_lines(path: Path, pattern: re.Pattern[str]) -> int:
    text = path.read_text(encoding="utf-8", errors="replace")
    return sum(1 for line in text.splitlines() if pattern.search(line))


def has_part_status(path: Path) -> bool:
    """`Status: part implemented` as the spec header writes it (prefix)."""
    return any(
        line.startswith(PART_STATUS) for line in read_text(path).splitlines()
    )


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def collect(root: Path) -> dict[str, int]:
    """Compute every repository-side metric in RSI_BENCHMARKS.md at `root`."""
    rs = tracked_files(root, "*.rs")
    test_files = tracked_files(root, "crates/*/tests/*.rs")

    specs_rf = sorted((root / "specs").glob("RF-*.md"))
    specs_all = sorted((root / "specs").glob("*.md"))
    provenance = sorted((root / "legal" / "provenance").glob("*.yaml"))

    result_sets = [
        d for d in (root / "benchmarks" / "results").glob("*/*") if d.is_dir()
    ]

    return {
        "rust_loc": sum(line_count(root / rel) for rel in rs),
        "test_fns": sum(
            matching_lines(root / rel, TEST_RE) for rel in rs
        ),
        "test_files": len(test_files),
        "crates": sum(
            1 for d in (root / "crates").glob("rustflow-*") if d.is_dir()
        ),
        "specs_total": len(specs_rf),
        "specs_part": sum(1 for p in specs_rf if has_part_status(p)),
        "specs_open_boxes": sum(
            sum(1 for line in read_text(p).splitlines() if OPEN_BOX_RE.search(line))
            for p in specs_all
        ),
        "adrs": len(list((root / "docs" / "adr").glob("ADR-*.md"))),
        "provenance_records": len(provenance),
        "provenance_pending": sum(
            1 for p in provenance if "status: pending" in read_text(p)
        ),
        "benchmark_result_sets": len(result_sets),
    }


def render_text(metrics: dict[str, int]) -> str:
    return "".join(f"{key} {metrics[key]}\n" for key in METRICS)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--root",
        default=str(Path(__file__).resolve().parent.parent),
        help="repository root (default: the checkout holding this script)",
    )
    parser.add_argument("--json", action="store_true", help="print JSON")
    parser.add_argument("--out", help="write the text block to this file too")
    args = parser.parse_args(argv)

    root = Path(args.root).resolve()
    metrics = collect(root)

    if args.json:
        text = json.dumps(metrics, indent=2) + "\n"
    else:
        text = render_text(metrics)
    sys.stdout.write(text)
    if args.out:
        Path(args.out).write_text(
            render_text(metrics), encoding="utf-8", newline="\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
