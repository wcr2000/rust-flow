"""Fold a re-run of existing repeats into a copy of the results round they replace.

A round is scored as a whole (``criterion3_gate.py``, RSI-014): a kind-only
re-run directory can never read MET.  After a cell is re-measured, its repeats
are folded into a copy of the round they replace:

  python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir>
  python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir> --json
  python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir> --check

Only repeats the round already holds are replaced (the whole repeat directory:
``summary.json``, ``runs.jsonl``, ``attempts.csv``, ``effects.jsonl``,
``samples.csv``, ...).  A re-run repeat the round does not hold, an existing
output directory and an overlay holding no measured repeat are refused with
nothing written.  The base round is never modified.  ``<out-dir>/overlay.json``
records the base round, the re-run directory and the repeat paths replaced.
The copy is scored with the criterion 3 gate and the verdict printed
(``--check`` exits 1 when not met).
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import criterion3_gate

OVERLAY_MANIFEST = "overlay.json"


class OverlayError(Exception):
    """The overlay cannot be made; nothing was written."""


def repeat_dirs(root: Path) -> list[Path]:
    """Relative repeat directories under a round or re-run directory, sorted.

    Uses the gate's own repeat scan so "a measured repeat" means the same thing
    here as it does in the criterion 3 verdict.
    """
    return sorted({Path(r["path"]).parent for r in criterion3_gate.repeats(root)})


def overlay(base: Path, rerun: Path, out: Path) -> dict:
    """Copy ``base`` to ``out`` and replace the repeats ``rerun`` holds."""
    if not base.is_dir():
        raise OverlayError(f"not a directory: {base}")
    if not rerun.is_dir():
        raise OverlayError(f"not a directory: {rerun}")
    if out.exists():
        raise OverlayError(f"output directory already exists: {out}")
    rels = repeat_dirs(rerun)
    if not rels:
        raise OverlayError(f"no measured repeat under the re-run directory: {rerun}")
    unknown = [d.as_posix() for d in rels if not (base / d / "summary.json").is_file()]
    if unknown:
        raise OverlayError("re-run repeat not in the round it replaces: " + ", ".join(unknown))
    shutil.copytree(base, out)
    replaced = []
    for rel in rels:
        shutil.rmtree(out / rel)
        shutil.copytree(rerun / rel, out / rel)
        replaced.append(rel.as_posix())
    manifest = {"base": base.as_posix(), "overlay": rerun.as_posix(), "replaced": replaced}
    (out / OVERLAY_MANIFEST).write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8")
    return manifest


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory the repeats are replaced in")
    ap.add_argument("rerun", help="directory holding the re-run repeats")
    ap.add_argument("out", help="new directory for the overlaid copy (must not exist)")
    ap.add_argument("--json", action="store_true",
                    help="print the manifest and the gate result as JSON")
    ap.add_argument("--check", action="store_true", help="exit 1 when criterion 3 is not met")
    a = ap.parse_args(argv)
    try:
        manifest = overlay(Path(a.round), Path(a.rerun), Path(a.out))
    except OverlayError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    result = criterion3_gate.evaluate(Path(a.out))
    if a.json:
        print(json.dumps({"overlay": manifest, "criterion_3_gate": result}, indent=1))
    else:
        for rel in manifest["replaced"]:
            print(f"replaced: {rel}")
        print(f"overlay: {len(manifest['replaced'])} repeat(s) from {manifest['overlay']} "
              f"into {manifest['base']}")
        print(f"manifest: {(Path(a.out) / OVERLAY_MANIFEST).as_posix()}")
        print(criterion3_gate.render(result))
    if a.check and not result["criterion_3"]["met"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
