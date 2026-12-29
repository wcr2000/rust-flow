#!/usr/bin/env python3
"""Spec-to-test traceability check (docs/rsi/RSI_BACKLOG.md row B07).

A `specs/RF-*.md` cites tests in two ways:

- a test file path: ``crates/<crate>/tests/<file>.rs``;
- a backticked snake_case identifier naming a test function (for example in
  a failure-case table or a ``## Tests`` section).

This script collects both and verifies them:

- every cited test file exists and holds at least one ``#[test]`` or
  ``#[tokio::test]``;
- every cited identifier occurs verbatim in the code under ``crates/``,
  ``benchmarks/`` or ``scripts/``;
- every spec whose ``Status:`` is ``implemented`` cites at least one
  existing test file. ``part implemented`` specs are counted separately and
  exempt (RF-201 records scope only and ships no code or test).

Usage::

    python3 scripts/spec_test_trace.py
    python3 scripts/spec_test_trace.py --json
    python3 scripts/spec_test_trace.py --check   # exit 1 on a gap
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

METRICS = (
    "specs_total",
    "specs_cited",
    "specs_uncited_implemented",
    "specs_uncited_part",
    "test_citations",
    "citations_missing",
    "cited_names",
    "names_missing",
)

PATH_RE = re.compile(r"crates/[A-Za-z0-9_-]+/tests/[A-Za-z0-9_]+\.rs")
NAME_RE = re.compile(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+){2,})`")
TEST_RE = re.compile(r"#\[(?:tokio::)?test")
TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

CORPUS_ROOTS = ("crates", "benchmarks", "scripts")
CORPUS_SUFFIXES = {".rs", ".py", ".sh", ".js", ".mjs", ".sql", ".yaml", ".yml", ".toml"}


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def spec_status(text: str) -> str:
    """`part`, `implemented` or `other`, from the spec's `Status:` line."""
    for line in text.splitlines():
        if line.startswith("Status:"):
            value = line[len("Status:") :].strip()
            if value.startswith("part implemented"):
                return "part"
            if value.startswith("implemented"):
                return "implemented"
            return "other"
    return "other"


def test_file_ok(root: Path, rel: str) -> bool:
    """The cited test file exists and contains a Rust test function."""
    path = root / rel
    return path.is_file() and TEST_RE.search(read_text(path)) is not None


def code_tokens(root: Path) -> set[str]:
    """Every identifier occurring in code, tests, scripts and benchmarks."""
    tokens: set[str] = set()
    for base in CORPUS_ROOTS:
        directory = root / base
        if not directory.is_dir():
            continue
        for path in directory.rglob("*"):
            if path.is_file() and path.suffix in CORPUS_SUFFIXES:
                tokens.update(TOKEN_RE.findall(read_text(path)))
    return tokens


def audit(root: Path) -> tuple[dict[str, int], dict[str, list[str]]]:
    """Traceability metrics and the list of gaps behind them."""
    tokens = code_tokens(root)
    specs = sorted((root / "specs").glob("RF-*.md"))
    uncited_implemented: list[str] = []
    uncited_part: list[str] = []
    missing_citations: list[str] = []
    missing_names: list[str] = []
    cited_specs = citations = names = 0

    for spec in specs:
        text = read_text(spec)
        status = spec_status(text)
        cited = sorted(set(PATH_RE.findall(text)))
        bad_files = [rel for rel in cited if not test_file_ok(root, rel)]
        if not cited:
            if status == "implemented":
                uncited_implemented.append(spec.name)
            elif status == "part":
                uncited_part.append(spec.name)
        elif not bad_files:
            cited_specs += 1
        citations += len(cited)
        missing_citations.extend(f"{spec.name}: {rel}" for rel in bad_files)

        cited_names = sorted(set(NAME_RE.findall(text)))
        names += len(cited_names)
        missing_names.extend(
            f"{spec.name}: {name}" for name in cited_names if name not in tokens
        )

    metrics = {
        "specs_total": len(specs),
        "specs_cited": cited_specs,
        "specs_uncited_implemented": len(uncited_implemented),
        "specs_uncited_part": len(uncited_part),
        "test_citations": citations,
        "citations_missing": len(missing_citations),
        "cited_names": names,
        "names_missing": len(missing_names),
    }
    issues = {
        "uncited_implemented": uncited_implemented,
        "uncited_part": uncited_part,
        "missing_citations": missing_citations,
        "missing_names": missing_names,
    }
    return metrics, issues


def render_text(metrics: dict[str, int]) -> str:
    return "".join(f"{key} {metrics[key]}\n" for key in METRICS)


def has_gap(issues: dict[str, list[str]]) -> bool:
    return bool(
        issues["uncited_implemented"]
        or issues["missing_citations"]
        or issues["missing_names"]
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--root",
        default=str(Path(__file__).resolve().parent.parent),
        help="repository root (default: the checkout holding this script)",
    )
    parser.add_argument("--json", action="store_true", help="print JSON")
    parser.add_argument(
        "--check", action="store_true", help="exit 1 when a citation gap exists"
    )
    args = parser.parse_args(argv)

    root = Path(args.root).resolve()
    metrics, issues = audit(root)

    if args.json:
        sys.stdout.write(json.dumps({"metrics": metrics, "issues": issues}, indent=2))
        sys.stdout.write("\n")
    else:
        sys.stdout.write(render_text(metrics))

    if args.check and has_gap(issues):
        for spec in issues["uncited_implemented"]:
            print(f"uncited implemented spec: {spec}", file=sys.stderr)
        for item in issues["missing_citations"]:
            print(f"missing test citation: {item}", file=sys.stderr)
        for item in issues["missing_names"]:
            print(f"missing cited name: {item}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
