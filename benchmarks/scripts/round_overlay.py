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
nothing written.  A repeat may come in the round layout
(``<profile>/raw/measured*/<workload>/<engine>/repeat-NN``) or in the
``run_suite.sh`` layout the benchmark host writes
(``<workload>/<engine>/repeat-NN``); the latter is mapped onto the round repeat
with the same workload, engine and repeat number when that repeat is unique in
the round, and refused by name when it is unknown or matches more than one.
A re-run has to reproduce the cell it replaces, so the re-run repeat's
recorded ``window.json`` (workload, kind, minutes, rate_per_minute, pipeline
set, repeat) must equal the round repeat's; a re-run repeat recording a
different window — or no ``window.json`` at all, on either side — is refused by
name with nothing written (``rerun_plan.py`` derives the command from the same
record).  The base round is never modified.  ``<out-dir>/overlay.json`` records
the base round, the re-run directory, the repeat paths replaced, ``sources``
(the re-run path each replaced repeat came from), ``rerun_manifests`` (the
re-run's own ``manifest-<profile>.json`` records, kept out of the copy so the
round's manifest stays the manifest of the repeats it measured) and the copy's
criterion 3 verdict (``criterion_3``).  The copy is scored with the criterion 3 gate and the
verdict printed (``--check`` exits 1 when not met).  The copy's ``README.md``
gains a generated ``## Re-run overlay`` record of the same facts (created when
the round has no README), because the round's own tables describe it as first
measured (RSI-019).
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import criterion3_gate

OVERLAY_MANIFEST = "overlay.json"
README_MARK = "<!-- round_overlay: re-run overlay record (generated) -->"


class OverlayError(Exception):
    """The overlay cannot be made; nothing was written."""


def repeat_dirs(root: Path) -> list[Path]:
    """Relative repeat directories under a round or re-run directory, sorted.

    Uses the gate's own repeat scan so "a measured repeat" means the same thing
    here as it does in the criterion 3 verdict.
    """
    return sorted({Path(r["path"]).parent for r in criterion3_gate.repeats(root)})


def host_repeat_dirs(root: Path) -> list[Path]:
    """Relative repeat directories in the ``run_suite.sh`` layout, sorted.

    The benchmark host writes a repeat at ``<results>/<workload>/<engine>/
    repeat-NN/`` (no ``<profile>/raw/measured`` prefix), so the gate cannot see
    it; a repeat at that depth is read here instead.
    """
    found = set()
    for path in sorted(root.rglob("summary.json")):
        rel = path.relative_to(root).parts
        if len(rel) != 4 or criterion3_gate.REPEAT_RE.match(rel[2]) is None:
            continue
        found.add(Path(*rel[:3]))
    return sorted(found)


def resolve(base: Path, rerun: Path) -> list[tuple[Path, Path]]:
    """``(re-run repeat dir, round repeat dir)`` pairs for one overlay.

    Round-layout repeats are used as they are; a ``run_suite.sh``-layout repeat
    is mapped onto the unique round repeat with the same workload, engine and
    repeat number.  An unknown repeat and an ambiguous one are refused by name.
    """
    pairs: list[tuple[Path, Path]] = []
    for rel in repeat_dirs(rerun):
        if not (base / rel / "summary.json").is_file():
            raise OverlayError("re-run repeat not in the round it replaces: " + rel.as_posix())
        pairs.append((rel, rel))
    by_key: dict[tuple[str, str, int], list[Path]] = {}
    for r in criterion3_gate.repeats(base):
        by_key.setdefault((r["workload"], r["engine"], r["repeat"]), []).append(
            Path(r["path"]).parent)
    for rel in host_repeat_dirs(rerun):
        workload, engine, rep = rel.parts
        m = criterion3_gate.REPEAT_RE.match(rep)
        if m is None:
            continue
        number = int(m.group(1))
        matches = by_key.get((workload, engine, number), [])
        if not matches:
            raise OverlayError("re-run repeat not in the round it replaces: " + rel.as_posix())
        if len(matches) > 1:
            raise OverlayError(
                f"re-run repeat matches more than one round repeat: {rel.as_posix()} -> "
                + ", ".join(m.as_posix() for m in matches))
        pairs.append((rel, matches[0]))
    claimed: dict[Path, Path] = {}
    for source, target in pairs:
        if target in claimed:
            raise OverlayError("two re-run repeats replace the same round repeat: "
                               f"{claimed[target].as_posix()}, {source.as_posix()} -> {target.as_posix()}")
        claimed[target] = source
    return sorted(pairs, key=lambda p: p[1].as_posix())


RECORD_FIELDS = ("workload", "kind", "minutes", "rate_per_minute", "pipelines", "repeat")


def recorded_window(repeat_dir: Path):
    """The ``window.json`` a repeat records, or None when it holds none."""
    path = repeat_dir / "window.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _recorded_value(window: dict, key: str):
    """A recorded parameter in a comparable form (pipeline order does not matter)."""
    value = window.get(key)
    if key == "pipelines":
        return sorted(value or [])
    if key in ("minutes", "rate_per_minute"):
        return None if value is None else float(value)
    return value


def check_record(rerun: Path, source: Path, base: Path, target: Path) -> None:
    """Refuse a re-run repeat whose recorded window differs from the round repeat.

    The re-run replaces the round repeat cell for cell, so the parameters
    ``rerun_plan.py`` derives the command from have to be the ones the round
    recorded; a differing field is named with both values.
    """
    new = recorded_window(rerun / source)
    if new is None:
        raise OverlayError(
            "re-run repeat records no window.json, so it cannot be compared with the "
            "repeat it replaces: " + source.as_posix())
    old = recorded_window(base / target)
    if old is None:
        raise OverlayError(
            "round repeat records no window.json, so a re-run repeat cannot be compared "
            "with it: " + target.as_posix())
    differences = []
    for key in RECORD_FIELDS:
        was, now = _recorded_value(old, key), _recorded_value(new, key)
        if was != now:
            differences.append(f"{key} {was!r} -> {now!r}")
    if differences:
        raise OverlayError(
            "re-run repeat does not reproduce the round repeat it replaces: "
            f"{source.as_posix()} -> {target.as_posix()}: " + "; ".join(differences))


# the manifest fields a publication summary prints (round_summary.py)
MANIFEST_KEEP = ("collected_utc", "host", "tools", "repo", "images", "airflow_chart_version",
                 "durability")


def rerun_manifests(rerun: Path) -> dict:
    """The re-run directory's own ``manifest-<profile>.json`` records, by profile.

    ``run_suite.sh`` writes one manifest per profile at the results root of a
    run.  The overlay copies the repeated directories only, so without this
    record the copy (and the summary built from it) would attribute the re-run's
    repeats to the round's original manifest.  A missing or unreadable manifest
    is left out; the overlay stays possible and the summary says it is missing.
    """
    out: dict = {}
    for path in sorted(rerun.glob("manifest-*.json")):
        profile = path.stem[len("manifest-"):]
        if not profile:
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict):
            continue
        record = {k: raw.get(k) for k in MANIFEST_KEEP if k in raw}
        record["path"] = path.name
        out[profile] = record
    return out


def readme_record(manifest: dict, result: dict) -> str:
    """The generated record appended to the copy's ``README.md`` (RSI-019).

    A copy has to say what the re-run replaced and what criterion 3 read at
    overlay time; the round's own tables describe it as first measured.
    """
    verdict = "MET" if result["criterion_3"]["met"] else "NOT MET"
    reasons = result["criterion_3"]["reasons"]
    lines = [
        README_MARK,
        "",
        "## Re-run overlay",
        "",
        "This directory is an overlaid copy made by `benchmarks/scripts/round_overlay.py`.",
        "The round's own text above describes it as first measured; the repeats below were",
        "replaced by the re-run directory and the verdict here was read on the copy at overlay time.",
        "",
        f"- Base round: `{manifest['base']}`",
        f"- Re-run directory: `{manifest['overlay']}`",
    ]
    rerun_m = manifest.get("rerun_manifests") or {}
    if rerun_m:
        for profile, record in sorted(rerun_m.items()):
            lines.append(f"- Re-run manifest ({profile}): `{record['path']}` (collected "
                         f"{record.get('collected_utc', 'unknown')})")
    else:
        lines.append("- Re-run manifest: not recorded in the re-run directory")
    lines.append(f"- Replaced repeats ({len(manifest['replaced'])}):")
    for target in manifest["replaced"]:
        lines.append(f"  - `{target}` <- `{manifest['sources'][target]}`")
    lines += [
        f"- Overlay manifest: `{OVERLAY_MANIFEST}`",
        f"- Criterion 3 at overlay time: **{verdict}**"
        + ((" — " + "; ".join(reasons)) if reasons else ""),
        "",
    ]
    return "\n".join(lines)


def write_readme_record(out: Path, manifest: dict, result: dict) -> None:
    """Append the re-run record to the copy's README.md, or create one (RSI-019)."""
    path = out / "README.md"
    record = readme_record(manifest, result)
    if path.is_file():
        text = path.read_bytes().decode("utf-8")
        newline = "\r\n" if "\r\n" in text else "\n"
        if not text.endswith(newline):
            text += newline
        path.write_bytes((text + newline + record.replace("\n", newline)).encode("utf-8"))
    else:
        path.write_bytes(("# Re-run overlay copy\n\n" + record).encode("utf-8"))


def overlay(base: Path, rerun: Path, out: Path) -> dict:
    """Copy ``base`` to ``out`` and replace the repeats ``rerun`` holds."""
    if not base.is_dir():
        raise OverlayError(f"not a directory: {base}")
    if not rerun.is_dir():
        raise OverlayError(f"not a directory: {rerun}")
    if out.exists():
        raise OverlayError(f"output directory already exists: {out}")
    pairs = resolve(base, rerun)
    if not pairs:
        raise OverlayError(f"no measured repeat under the re-run directory: {rerun}")
    for source, target in pairs:
        check_record(rerun, source, base, target)
    shutil.copytree(base, out)
    replaced = []
    sources = {}
    for source, target in pairs:
        shutil.rmtree(out / target)
        shutil.copytree(rerun / source, out / target)
        replaced.append(target.as_posix())
        sources[target.as_posix()] = source.as_posix()
    manifest = {"base": base.as_posix(), "overlay": rerun.as_posix(),
                "replaced": replaced, "sources": sources,
                "rerun_manifests": rerun_manifests(rerun)}
    result = criterion3_gate.evaluate(out)
    manifest["criterion_3"] = result["criterion_3"]
    write_readme_record(out, manifest, result)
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
