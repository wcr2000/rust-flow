"""Pre-fetch the Airflow Helm chart a kind round pins, and verify its digest.

A kind round runs ``helm`` against the chart ``run_suite.sh`` pins
(``AIRFLOW_CHART_VERSION``, default ``1.22.0``).  On the benchmark host that fetch
from archive.apache.org resets or times out before the first measurement, so the
chart is pre-fetched on the workstation, copied to the host and passed as
``AIRFLOW_CHART_TGZ=...``:

  python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir>
  python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir> --check
  python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir> --version 1.22.0
  python3 benchmarks/scripts/fetch_airflow_chart.py --index-file index.yaml --out-dir <dir>

The chart version is read from ``run_suite.sh`` unless ``--version`` is given,
its ``urls`` entry and ``digest`` are read from the Helm repo index
(``https://airflow.apache.org/index.yaml``, or ``--index-file``), the tarball is
downloaded to ``<out-dir>/<file>`` and its sha256 must equal the recorded digest,
which is printed with the ``AIRFLOW_CHART_TGZ=<path>`` line to pass on the host.
An already-verified tarball is reused without a download; an existing file that
does not match the digest, a version the index does not hold, an index that
cannot be read and a download whose sha256 differs from the digest are refused
by name and leave nothing behind.  ``--check`` writes nothing: it exits 1 when
the verified tarball is not in ``<out-dir>`` and 0 when it is.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import urllib.request
from pathlib import Path

DEFAULT_INDEX_URL = "https://airflow.apache.org/index.yaml"
CHART_NAME = "airflow"
PIN_RE = re.compile(r'^AIRFLOW_CHART_VERSION="\$\{AIRFLOW_CHART_VERSION:-([^}"]+)\}"')
KEY_RE = re.compile(r"^    ([A-Za-z0-9_.-]+):\s*(.*)$")


class ChartError(Exception):
    """The chart cannot be resolved, downloaded or verified as recorded."""


def pinned_version(run_suite: Path) -> str:
    """The chart version ``run_suite.sh`` pins (the script's own default)."""
    if not run_suite.is_file():
        raise ChartError(f"run_suite.sh not found: {run_suite}")
    for line in run_suite.read_text(encoding="utf-8").splitlines():
        m = PIN_RE.match(line.strip())
        if m:
            return m.group(1)
    raise ChartError(f"no AIRFLOW_CHART_VERSION default in {run_suite}")


def read_index(index_file: Path | None, index_url: str) -> tuple[str, str]:
    """The Helm repo index text and where it came from."""
    if index_file is not None:
        if not index_file.is_file():
            raise ChartError(f"index file not found: {index_file}")
        return index_file.read_text(encoding="utf-8"), index_file.as_posix()
    try:
        req = urllib.request.Request(index_url, headers={"User-Agent": "rustflow-bench"})
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode("utf-8"), index_url
    except Exception as exc:  # noqa: BLE001 - reported by name
        raise ChartError(f"cannot read the chart index {index_url}: {exc}") from exc


def _unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        return value[1:-1]
    return value


def entries(index_text: str, name: str = CHART_NAME) -> list[dict]:
    """Chart entries for ``name`` in a Helm repo ``index.yaml``.

    Only the keys a pre-fetch needs are read — ``version``, ``digest`` and the
    ``urls`` list — at the indentation the Helm repo index writes them, so no
    YAML library is needed.  Deeper lines (an entry's ``annotations`` block and
    its text) are skipped.
    """
    lines = index_text.splitlines()
    in_entries = False
    section = f"  {name}:"
    start = None
    for i, line in enumerate(lines):
        if line.rstrip() == "entries:":
            in_entries = True
            continue
        if in_entries and start is None and line.rstrip() == section:
            start = i + 1
            continue
        if start is not None and line.strip() and not line.startswith(" "):
            break  # next top-level key ends the entries mapping
        if start is not None and re.match(r"^  [A-Za-z0-9_.-]+:\s*$", line):
            break  # next chart under entries
    if start is None:
        return []
    body = []
    for line in lines[start:]:
        if line.strip() and not line.startswith(" "):
            break
        if re.match(r"^  [A-Za-z0-9_.-]+:\s*$", line):
            break
        body.append(line)
    blocks: list[list[str]] = []
    for line in body:
        if re.match(r"^  -( |$)", line):
            blocks.append([line])
        elif blocks:
            blocks[-1].append(line)
    out = []
    for block in blocks:
        entry: dict = {"version": None, "digest": None, "urls": []}
        current = None
        for line in block[1:]:
            m = KEY_RE.match(line)
            if m:
                current = m.group(1)
                value = _unquote(m.group(2))
                if current == "version":
                    entry["version"] = value
                elif current == "digest":
                    entry["digest"] = value[len("sha256:"):] if value.startswith("sha256:") else value
                continue
            if current == "urls" and re.match(r"^    - \S", line):
                entry["urls"].append(_unquote(line[6:]))
        if entry["version"]:
            out.append(entry)
    return out


def _version_key(version: str) -> tuple:
    return tuple(int(part) for part in re.findall(r"\d+", version)) or (0,)


def pick(found: list[dict], version: str) -> dict:
    """The entry for exactly ``version``, or a refusal naming the newest the index holds."""
    for entry in found:
        if entry["version"] == version:
            return entry
    versions = sorted((e["version"] for e in found), key=_version_key, reverse=True)
    shown = versions[:8]
    tail = f" and {len(versions) - len(shown)} older" if len(versions) > len(shown) else ""
    raise ChartError(
        f"chart {CHART_NAME} {version} is not in the index; newest versions held: "
        + ", ".join(shown) + tail)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def chart_file(chart: dict) -> str:
    """The tarball's file name: the recorded URL's own name when it has one."""
    url = chart["urls"][0] if chart["urls"] else ""
    name = url.split("/")[-1].split("?")[0]
    return name or f"{CHART_NAME}-{chart['version']}.tgz"


def download(url: str, dest: Path, digest: str, timeout: float = 300.0) -> None:
    """Download ``url`` to ``dest``; keep it only when its sha256 equals ``digest``."""
    part = dest.with_name(dest.name + ".part")
    h = hashlib.sha256()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "rustflow-bench"})
        with urllib.request.urlopen(req, timeout=timeout) as r, open(part, "wb") as f:
            while True:
                chunk = r.read(65536)
                if not chunk:
                    break
                h.update(chunk)
                f.write(chunk)
        got = h.hexdigest()
        if got != digest:
            raise ChartError(
                f"downloaded tarball sha256 {got} does not match the index digest {digest}: {url}")
        os.replace(part, dest)
    except ChartError:
        raise
    except Exception as exc:  # noqa: BLE001 - reported by name
        raise ChartError(f"cannot download {url}: {exc}") from exc
    finally:
        if part.exists():
            part.unlink()


def resolve(index_text: str, version: str) -> dict:
    """The chart entry for ``version`` with its URL and digest checked."""
    chart = pick(entries(index_text), version)
    if not chart["urls"]:
        raise ChartError(f"chart {CHART_NAME} {version} records no url in the index")
    if not chart["digest"]:
        raise ChartError(f"chart {CHART_NAME} {version} records no digest in the index")
    return chart


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out-dir", required=True, help="directory the verified tarball is kept in")
    ap.add_argument("--version", help="chart version (default: run_suite.sh AIRFLOW_CHART_VERSION)")
    ap.add_argument("--index-file", help="Helm repo index.yaml on disk instead of the URL")
    ap.add_argument("--index-url", default=DEFAULT_INDEX_URL, help="Helm repo index URL")
    ap.add_argument("--run-suite", default=str(Path(__file__).with_name("run_suite.sh")),
                    help="run_suite.sh the pinned chart version is read from")
    ap.add_argument("--check", action="store_true",
                    help="write nothing; exit 1 when the verified tarball is not in --out-dir")
    ap.add_argument("--json", action="store_true", help="print the result as JSON")
    a = ap.parse_args(argv)
    try:
        version = a.version or pinned_version(Path(a.run_suite))
        text, source = read_index(Path(a.index_file) if a.index_file else None, a.index_url)
        chart = resolve(text, version)
        digest, url = chart["digest"], chart["urls"][0]
        out_dir = Path(a.out_dir)
        dest = out_dir / chart_file(chart)
        if dest.is_file():
            got = sha256_file(dest)
            if got != digest:
                raise ChartError(
                    f"existing file does not match the index digest: {dest.as_posix()} "
                    f"sha256 {got} != digest {digest} (remove it to download again)")
            status = "present"
        elif a.check:
            print(f"not present: {dest.as_posix()}")
            return 1
        else:
            out_dir.mkdir(parents=True, exist_ok=True)
            download(url, dest, digest)
            status = "downloaded"
    except ChartError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    result = {"chart": CHART_NAME, "version": version, "url": url, "digest": digest,
              "index": source, "file": dest.as_posix(), "sha256": "verified", "status": status}
    if a.json:
        print(json.dumps(result, indent=1))
    else:
        print(f"chart: {CHART_NAME} {version} ({status})")
        print(f"index: {source}")
        print(f"url: {url}")
        print(f"file: {dest.as_posix()}")
        print(f"sha256: verified ({digest})")
        print(f"AIRFLOW_CHART_TGZ={dest.as_posix()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
