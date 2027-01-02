"""Plan the repeats a benchmark round still needs to reach the protocol repeat minimum.

``BENCHMARK_PROTOCOL.md`` "Run sequence" step 3 (and ``benchmarks/PLAN.md``
Procedure step 3) asks for at least 5 independent repeats per scenario/config,
10 preferred.  ``round_summary.py`` states each cell's scored repeat count
against that minimum (RSI-038); this script costs the gap: for every cell below
a target it names the repeats still missing and the recorded measurement-window
time those repeats would take, so the repeat scope of a dedicated-host round
can be decided from the round's own records.

  python3 benchmarks/scripts/repeat_plan.py <round> [--target N] [--json] [--check]

Each repeat's measurement window is its ``window.json`` ``end_ms`` minus
``start_ms``; a cell's typical repeat is the median of its recorded windows and
each missing repeat is costed at that median.  Only the recorded measurement
window is costed — setup, teardown and warm-up are not recorded in a round and
are excluded.  A cell whose repeats hold no readable ``window.json`` still
reports its repeat gap with the extra time not estimated.

The plan is a planning record only: no gate changes, criterion 3 is untouched
and the round is never modified.  ``--check`` exits 1 while any cell is below
the target and 0 when every cell meets it.  ``round_overlay.py`` replaces
existing repeat numbers only, so missing repeats cannot be folded into an
existing round by overlay: a round at the target is run whole on the benchmark
host (``rerun_plan.py`` derives a cell's ``run_suite.sh`` command).
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path

import criterion3_gate
import round_summary

WINDOW_FILE = "window.json"


class PlanError(Exception):
    """A repeat plan cannot be read from the round."""


def window_ms(repeat_dir: Path) -> float | None:
    """The repeat's recorded measurement window in ms (``end_ms`` - ``start_ms``), or None.

    None when the repeat holds no readable ``window.json``, when either bound is
    missing or not a number, or when the window ends before it starts.
    """
    try:
        window = json.loads((repeat_dir / WINDOW_FILE).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(window, dict):
        return None
    start, end = window.get("start_ms"), window.get("end_ms")
    for value in (start, end):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
    if end < start:
        return None
    return float(end) - float(start)


def plan(root: Path, target: int = round_summary.PROTOCOL_MIN_REPEATS) -> dict:
    """Each cell's repeat gap to ``target`` and the recorded window time it costs.

    Cells are the scored cells of the round (the same grouping
    ``round_summary.repeat_minimum()`` counts).  A cell's ``missing`` repeats
    are costed at the median of its recorded windows; the totals add the
    recorded window time of every repeat to the estimated extra time.  Raises
    ``PlanError`` for a round with no measured repeat or a target below 1.
    """
    if target < 1:
        raise PlanError(f"target must be at least 1 repeat, got {target}")
    rows = criterion3_gate.repeats(root)
    if not rows:
        raise PlanError(f"no measured repeat under {root}")
    grouped: dict[tuple, list] = {}
    for r in rows:
        grouped.setdefault((r["profile"], r["workload"], r["engine"]), []).append(r)
    cells = []
    for key in sorted(grouped):
        items = grouped[key]
        windows = []
        for r in items:
            ms = window_ms(root / Path(r["path"]).parent)
            if ms is not None:
                windows.append(ms)
        median = statistics.median(windows) if windows else None
        missing = max(0, target - len(items))
        cells.append({
            "profile": key[0], "workload": key[1], "engine": key[2],
            "repeats": len(items), "missing": missing,
            "window_repeats": len(windows),
            "recorded_window_ms": sum(windows),
            "median_window_ms": median,
            "extra_window_ms": None if median is None else missing * median,
        })
    below = [c for c in cells if c["missing"] > 0]
    unestimated = [c for c in below if c["extra_window_ms"] is None]
    totals = {
        "cells": len(cells),
        "repeats": len(rows),
        "below": len(below),
        "missing_repeats": sum(c["missing"] for c in below),
        "window_recorded_cells": sum(1 for c in cells if c["median_window_ms"] is not None),
        "recorded_window_ms": sum(c["recorded_window_ms"] for c in cells),
        "extra_window_ms": sum(c["extra_window_ms"] for c in below
                               if c["extra_window_ms"] is not None),
        "unestimated_cells": len(unestimated),
    }
    return {"round": root.name, "target": target,
            "protocol_minimum": round_summary.PROTOCOL_MIN_REPEATS,
            "protocol_preferred": round_summary.PROTOCOL_PREFERRED_REPEATS,
            "cells": cells, "totals": totals}


def _s(value_ms: float | None) -> str:
    """Milliseconds as seconds with hours in parentheses once past an hour."""
    if value_ms is None:
        return "—"
    seconds = float(value_ms) / 1000.0
    if seconds >= 3600.0:
        return f"{seconds:,.1f} s ({seconds / 3600.0:.2f} h)"
    return f"{seconds:,.1f} s"


def _cell_line(c: dict) -> str:
    one = "repeat" if c["repeats"] == 1 else "repeats"
    head = (f"- {c['profile']}/{c['workload']}/{c['engine']}: {c['repeats']} {one}, "
            f"{c['missing']} missing")
    if c["median_window_ms"] is None:
        return head + "; window not recorded — extra time not estimated"
    return (head + f"; median window {_s(c['median_window_ms'])} over "
            f"{c['window_repeats']} recorded repeat(s); extra {_s(c['extra_window_ms'])}")


def render(record: dict) -> str:
    """The repeat plan as text: totals first, then one line per below-target cell."""
    totals = record["totals"]
    lines = [f"# Repeat plan for {record['round']} — target {record['target']} repeat(s) per cell",
             f"Protocol (BENCHMARK_PROTOCOL.md \"Run sequence\" step 3; PLAN.md Procedure step 3): "
             f"at least {record['protocol_minimum']} independent repeats per scenario/config, "
             f"{record['protocol_preferred']} preferred.",
             f"- cells {totals['cells']}, scored repeats {totals['repeats']}; "
             f"{totals['below']} cell(s) below the target of {record['target']}"]
    if totals["below"] == 0:
        lines.append(f"- every cell meets the target of {record['target']} repeat(s): "
                     "no repeat missing")
        return "\n".join(lines)
    lines.append(f"- missing to the target: {totals['missing_repeats']} repeat(s) across "
                 f"{totals['below']} cell(s)")
    recorded = (f"- recorded measurement-window time: {_s(totals['recorded_window_ms'])} over "
                f"{totals['repeats']} repeat(s)")
    if totals["window_recorded_cells"] < totals["cells"]:
        recorded += (f" ({totals['cells'] - totals['window_recorded_cells']} cell(s) hold no "
                     "readable window.json)")
    lines.append(recorded)
    extra = (f"- the missing repeats add {_s(totals['extra_window_ms'])} at each cell's recorded "
             "median window")
    if totals["unestimated_cells"]:
        extra += f" ({totals['unestimated_cells']} cell(s) not estimated)"
    else:
        extra += (f" -> {_s(totals['recorded_window_ms'] + totals['extra_window_ms'])} at the "
                  f"target of {record['target']}")
    lines.append(extra)
    lines.append("- setup, teardown and warm-up are not recorded in a round and are excluded; "
                 "only measurement windows are costed")
    lines.append("- note: round_overlay.py replaces existing repeat numbers only, so missing "
                 "repeats cannot be added to this round by overlay — a round at the target is "
                 "run whole on the benchmark host (rerun_plan.py derives a cell's run_suite.sh "
                 "command)")
    for c in record["cells"]:
        if c["missing"] > 0:
            lines.append(_cell_line(c))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory to plan the repeats of")
    ap.add_argument("--target", type=int, default=round_summary.PROTOCOL_MIN_REPEATS,
                    help="repeats per cell the plan aims at (default: the protocol minimum %d; "
                         "the protocol prefers %d)" % (round_summary.PROTOCOL_MIN_REPEATS,
                                                       round_summary.PROTOCOL_PREFERRED_REPEATS))
    ap.add_argument("--json", action="store_true", help="print the plan as JSON")
    ap.add_argument("--check", action="store_true",
                    help="exit 1 while any cell is below the target, 0 when every cell meets it")
    a = ap.parse_args(argv)
    try:
        record = plan(Path(a.round), a.target)
    except PlanError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    if a.json:
        print(json.dumps(record, indent=1))
    else:
        print(render(record))
    if a.check:
        return 1 if record["totals"]["below"] else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
