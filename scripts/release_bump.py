#!/usr/bin/env python3
"""Prepare a RustFlow release version bump from one command (B04, RSI-004).

Usage:
  release_bump.py VERSION --kind minor|patch [--date YYYY-MM-DD] [--root DIR]
  release_bump.py VERSION --check [--root DIR]

The bump run edits every file a release touches, in place, and refuses to
write anything if a precondition fails:

  Cargo.toml                                  [workspace.package] version
  Cargo.lock                                  version of each workspace member
  deploy/kubernetes/kustomization.yaml       newTag
  deploy/kubernetes/upgrade/kustomization.yaml newTag
  CHANGELOG.md                                dated section above the previous one
  docs/releases/vVERSION.md                   notes skeleton from the template
  README.md                                   status line + notes link
  SECURITY.md                                 supported-versions row (minor only)

The human-written prose (changelog bullets, release highlights, the
upgrading note) is left as `TODO(release-bump)` markers. Fill them, then run
`--check`: it re-asserts the invariants the RF-160 test enforces in CI plus
the provenance gate of LICENSE_POLICY rule 6, so a bump PR can be verified
on a host where the Rust workspace does not compile. `--check` fails while
any marker or pending provenance record remains.

The script is stdlib only and preserves each file's line endings (the repo
is checked out CRLF on Windows and LF on Linux).

Exit codes: 0 ok, 1 check failed, 2 refused (bad argument or precondition).
"""

from __future__ import annotations

import argparse
import datetime as _dt
import re
import sys
from pathlib import Path

KUSTOMIZATIONS = (
    "deploy/kubernetes/kustomization.yaml",
    "deploy/kubernetes/upgrade/kustomization.yaml",
)
MARKER = "TODO(release-bump)"
SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
STATUS_LINE = re.compile(
    r"^> \*\*Status: (\d+\.\d+\.\d+),.*\*\* \(\[notes\]\(docs/releases/v\d+\.\d+\.\d+\.md\)\)\.$"
)

NOTES_TEMPLATE = """# RustFlow {version}

Released {date}.

RustFlow is a workflow orchestrator in one Rust binary. {version} is a
{kind} release of the {pilot} pilot; see
[docs/releases/v{prev}.md](v{prev}.md) for the previous release and its
install notes.

## {section}

- {marker}: summarize the user-visible changes.

## Install

Download the archive for your platform and its `.sha256` file from the
release (built by the "Build binaries" workflow), check it, and put
`rustflow` on your `PATH`:

```sh
sha256sum -c rustflow-{version}-x86_64-unknown-linux-gnu.sha256   # or: shasum -a 256 -c
tar -xzf rustflow-{version}-x86_64-unknown-linux-gnu.tar.gz
sudo install -m 0755 rustflow-{version}-x86_64-unknown-linux-gnu/rustflow /usr/local/bin/
rustflow --version
```

| Archive | Runs on | Tested |
|---|---|---|
| `x86_64-unknown-linux-gnu` | 64-bit x86 Linux with glibc 2.35 or newer | full test suite in CI, plus a smoke test of the built binary |
| `aarch64-unknown-linux-gnu` | 64-bit ARM Linux with glibc 2.35 or newer | smoke test only (under emulation) |
| `aarch64-apple-darwin` | macOS 11 or newer on Apple silicon | smoke test only |

Each archive holds the binary, `LICENSE`, `NOTICE`, `THIRD-PARTY-NOTICES.txt`
(the licenses of the crates compiled in), `README.md` and `CHANGELOG.md`.
Next to it are a CycloneDX SBOM (`.cdx.json`) and the `.sha256` file.

Start with [docs/getting-started.md](../getting-started.md).

## Known limitations

The limitations of {prev} still apply; see
[docs/releases/v{prev}.md](v{prev}.md).

## Upgrading

- {marker}: say whether a schema change needs `rustflow db upgrade`.

The full list of changes is in [CHANGELOG.md](../../CHANGELOG.md).
"""


class Refused(Exception):
    """A precondition failed; nothing was written."""


def _split(text: str) -> tuple[list[str], str]:
    """Return lines without terminators and the newline sequence to write."""
    nl = "\r\n" if "\r\n" in text else "\n"
    return text.replace("\r\n", "\n").split("\n"), nl


def _join(lines: list[str], nl: str) -> str:
    return nl.join(lines)


def _triple(version: str) -> tuple[int, int, int]:
    m = SEMVER.match(version)
    if not m:
        raise Refused(f"version {version!r} is not X.Y.Z")
    return int(m.group(1)), int(m.group(2)), int(m.group(3))


def read_text(root: Path, rel: str) -> str:
    path = root / rel
    if not path.is_file():
        raise Refused(f"missing file: {rel}")
    return path.read_bytes().decode("utf-8")


def workspace_version(cargo_toml: str) -> str:
    lines, _ = _split(cargo_toml)
    in_pkg = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("["):
            in_pkg = stripped == "[workspace.package]"
            continue
        if in_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    raise Refused("Cargo.toml has no [workspace.package] version")


def member_names(root: Path, cargo_toml: str) -> list[str]:
    m = re.search(r"members\s*=\s*\[(.*?)\]", cargo_toml, re.S)
    if not m:
        raise Refused("Cargo.toml has no workspace members list")
    dirs = re.findall(r'"([^"]+)"', m.group(1))
    names = []
    for rel in dirs:
        manifest = read_text(root, f"{rel}/Cargo.toml")
        nm = re.search(r'^name\s*=\s*"([^"]+)"', manifest, re.M)
        if not nm:
            raise Refused(f"{rel}/Cargo.toml has no package name")
        names.append(nm.group(1))
    return names


def bump_cargo_toml(text: str, version: str) -> str:
    lines, nl = _split(text)
    in_pkg = False
    done = False
    for i, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("["):
            in_pkg = stripped == "[workspace.package]"
            continue
        if in_pkg and re.match(r'^version\s*=\s*"[^"]+"', stripped):
            lines[i] = re.sub(r'version\s*=\s*"[^"]+"', f'version = "{version}"', line, count=1)
            done = True
            break
    if not done:
        raise Refused("Cargo.toml has no [workspace.package] version")
    return _join(lines, nl)


def bump_cargo_lock(text: str, members: list[str], version: str) -> str:
    lines, nl = _split(text)
    out: list[str] = []
    in_block = False
    block_name = None
    bumped = 0
    for line in lines:
        if line.strip() == "[[package]]":
            in_block = True
            block_name = None
        elif line.startswith("[") and line.strip() != "[[package]]":
            in_block = False
            block_name = None
        elif in_block:
            nm = re.match(r'^name\s*=\s*"([^"]+)"', line)
            if nm:
                block_name = nm.group(1)
            elif block_name in members and re.match(r'^version\s*=\s*"[^"]+"', line):
                line = re.sub(r'version\s*=\s*"[^"]+"', f'version = "{version}"', line, count=1)
                bumped += 1
                block_name = None
        out.append(line)
    if bumped != len(members):
        raise Refused(
            f"Cargo.lock: bumped {bumped} workspace packages, expected {len(members)}"
        )
    return _join(out, nl)


def bump_kustomization(text: str, version: str) -> str:
    lines, nl = _split(text)
    for i, line in enumerate(lines):
        if line.strip().startswith("newTag:"):
            new = re.sub(r'newTag:\s*"[^"]*"', f'newTag: "{version}"', line, count=1)
            if new == line:
                raise Refused(f"newTag line has no quoted version: {line!r}")
            lines[i] = new
            return _join(lines, nl)
    raise Refused("kustomization has no newTag line")


def bump_readme(text: str, version: str, kind: str, pilot: str) -> str:
    lines, nl = _split(text)
    phrase = (
        f"a patch release of the {pilot} pilot"
        if kind == "patch"
        else f"a minor release of the {pilot} pilot"
    )
    for i, line in enumerate(lines):
        if status_line_ok(line):
            lines[i] = (
                f"> **Status: {version}, {phrase}** "
                f"([notes](docs/releases/v{version}.md))."
            )
            return _join(lines, nl)
    raise Refused("README.md has no `> **Status: X.Y.Z, ...` line")


def status_line_ok(line: str) -> bool:
    return bool(STATUS_LINE.match(line)) or bool(
        re.match(r"^> \*\*Status: \d+\.\d+\.\d+, .*\*\* \(\[notes\]\(docs/releases/v\d+\.\d+\.\d+\.md\)\)\.$", line)
    )


def bump_changelog(text: str, version: str, date: str, kind: str) -> str:
    lines, nl = _split(text)
    if any(line.startswith(f"## [{version}]") for line in lines):
        raise Refused(f"CHANGELOG.md already has a section for {version}")
    if "## [Unreleased]" not in [line.strip() for line in lines]:
        raise Refused("CHANGELOG.md has no `## [Unreleased]` heading")
    section = "Fixed" if kind == "patch" else "Changed"
    block = [
        f"## [{version}] - {date}",
        "",
        f"Release notes: [docs/releases/v{version}.md](docs/releases/v{version}.md).",
        "",
        f"### {section}",
        "",
        f"- {MARKER}: describe the user-visible changes.",
        "",
    ]
    start = next(i for i, line in enumerate(lines) if line.strip() == "## [Unreleased]")
    insert_at = len(lines)
    for i in range(start + 1, len(lines)):
        if lines[i].startswith("## ["):
            insert_at = i
            break
    lines[insert_at:insert_at] = block
    return _join(lines, nl)


def render_notes(version: str, prev: str, date: str, kind: str, pilot: str, nl: str) -> str:
    text = NOTES_TEMPLATE.format(
        version=version,
        prev=prev,
        date=date,
        kind=kind,
        pilot=pilot,
        section="Fixed" if kind == "patch" else "Changed",
        marker=MARKER,
    )
    return text.replace("\n", nl)


def bump_security(text: str, version: str) -> str:
    major, minor, _ = _triple(version)
    row = (
        f"| {major}.{minor}.x (pilot) | on `main`, and in a new "
        f"{major}.{minor}.x release when needed |"
    )
    lines, nl = _split(text)
    if any(line.startswith(f"| {major}.{minor}.x ") for line in lines):
        raise Refused(f"SECURITY.md already has a {major}.{minor}.x row")
    for i, line in enumerate(lines):
        if line.strip() == "| Version | Security fixes |":
            if i + 1 >= len(lines) or not lines[i + 1].startswith("|---"):
                raise Refused("SECURITY.md versions table has no separator row")
            lines.insert(i + 2, row)
            return _join(lines, nl)
    raise Refused("SECURITY.md has no supported-versions table")


def pending_provenance(root: Path) -> list[str]:
    pending = []
    for path in sorted((root / "legal" / "provenance").glob("*.yaml")):
        if re.search(r"status:\s*pending", path.read_bytes().decode("utf-8")):
            pending.append(path.name)
    return pending


def plan_bump(root: Path, version: str, kind: str, date: str) -> dict[str, str]:
    """Return rel path -> new text. Raises Refused before any write."""
    new_t = _triple(version)
    cargo_toml = read_text(root, "Cargo.toml")
    old = workspace_version(cargo_toml)
    old_t = _triple(old)
    if new_t <= old_t:
        raise Refused(f"version {version} is not greater than the current {old}")
    if kind == "patch" and new_t[:2] != old_t[:2]:
        raise Refused(f"kind patch but {version} changes major/minor from {old}")
    if kind == "minor" and (new_t[0] != old_t[0] or new_t[1] <= old_t[1]):
        raise Refused(f"kind minor but {version} does not raise the minor from {old}")
    pilot = f"{old_t[0]}.{old_t[1]}"

    notes_rel = f"docs/releases/v{version}.md"
    if (root / notes_rel).exists():
        raise Refused(f"{notes_rel} already exists")
    members = member_names(root, cargo_toml)
    changelog = read_text(root, "CHANGELOG.md")
    nl = "\r\n" if "\r\n" in changelog else "\n"
    changes = {
        "Cargo.toml": bump_cargo_toml(cargo_toml, version),
        "Cargo.lock": bump_cargo_lock(read_text(root, "Cargo.lock"), members, version),
        "CHANGELOG.md": bump_changelog(changelog, version, date, kind),
        "README.md": bump_readme(read_text(root, "README.md"), version, kind, pilot),
        notes_rel: render_notes(version, old, date, kind, pilot, nl),
    }
    for rel in KUSTOMIZATIONS:
        changes[rel] = bump_kustomization(read_text(root, rel), version)
    if kind == "minor":
        changes["SECURITY.md"] = bump_security(read_text(root, "SECURITY.md"), version)
    return changes


def apply_bump(root: Path, changes: dict[str, str]) -> None:
    for rel, text in changes.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode("utf-8"))


def check(root: Path, version: str) -> list[tuple[str, bool, str]]:
    """Return (name, ok, detail) for every release invariant."""
    results: list[tuple[str, bool, str]] = []
    new_t = _triple(version)
    pilot = f"{new_t[0]}.{new_t[1]}"

    def add(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))

    try:
        cargo_toml = read_text(root, "Cargo.toml")
        cur = workspace_version(cargo_toml)
        add("Cargo.toml workspace version", cur == version, cur)

        lock = read_text(root, "Cargo.lock")
        members = member_names(root, cargo_toml)
        found = []
        blocks = lock.replace("\r\n", "\n").split("[[package]]")
        for block in blocks[1:]:
            nm = re.search(r'^name = "([^"]+)"', block, re.M)
            vm = re.search(r'^version = "([^"]+)"', block, re.M)
            if nm and vm and nm.group(1) in members:
                found.append((nm.group(1), vm.group(1)))
        bad = [n for n, v in found if v != version]
        add(
            "Cargo.lock workspace versions",
            len(found) == len(members) and not bad,
            f"{len(found)}/{len(members)} members, wrong: {bad}" if bad else f"{len(members)}",
        )

        for rel in KUSTOMIZATIONS:
            lines = read_text(root, rel).replace("\r\n", "\n").split("\n")
            tag = next((l.strip() for l in lines if l.strip().startswith("newTag:")), "")
            add(f"{rel} newTag", f'"{version}"' in tag, tag)

        changelog = read_text(root, "CHANGELOG.md")
        add(
            "CHANGELOG section and Unreleased",
            bool(re.search(rf"^## \[{re.escape(version)}\][ \t]", changelog, re.M))
            and "## [Unreleased]" in changelog,
            "",
        )
        notes_rel = f"docs/releases/v{version}.md"
        notes = read_text(root, notes_rel) if (root / notes_rel).is_file() else ""
        add(
            f"{notes_rel} heading",
            notes.startswith(f"# RustFlow {version}\n") or notes.startswith(f"# RustFlow {version}\r"),
            "",
        )

        readme = read_text(root, "README.md")
        status = next(
            (l for l in readme.replace("\r\n", "\n").split("\n") if l.startswith("> **Status: ")),
            "",
        )
        add(
            "README status line",
            f"Status: {version}," in status
            and f"(docs/releases/v{version}.md)" in status,
            status[:80],
        )
        add(
            "SECURITY.md supported row",
            any(
                l.startswith(f"| {pilot}.x ")
                for l in read_text(root, "SECURITY.md").replace("\r\n", "\n").split("\n")
            ),
            f"{pilot}.x",
        )

        leftovers = [
            rel
            for rel, text in (("CHANGELOG.md", changelog), (notes_rel, notes))
            if MARKER in text
        ]
        add("no leftover release markers", not leftovers, ", ".join(leftovers))

        pending = pending_provenance(root)
        add("provenance records signed off", not pending, ", ".join(pending))
    except Refused as exc:
        add("release files readable", False, str(exc))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("version", help="new version, X.Y.Z")
    parser.add_argument("--kind", choices=("minor", "patch"))
    parser.add_argument("--date", help="release date YYYY-MM-DD (default: today)")
    parser.add_argument("--root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--check", action="store_true", help="verify only, write nothing")
    args = parser.parse_args(argv)
    root = Path(args.root)
    version = args.version

    if args.check:
        try:
            results = check(root, version)
        except Refused as exc:
            print(f"FAIL: {exc}", file=sys.stderr)
            return 1
        for name, ok, detail in results:
            suffix = f" ({detail})" if detail and (not ok or name != "README status line") else ""
            print(f"{'PASS' if ok else 'FAIL'}: {name}{suffix}")
        failed = [name for name, ok, _ in results if not ok]
        print(f"{len(results) - len(failed)}/{len(results)} checks passed")
        return 0 if not failed else 1

    if not args.kind:
        print("refused: --kind minor|patch is required for a bump", file=sys.stderr)
        return 2
    date = args.date or _dt.date.today().isoformat()
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", date):
        print(f"refused: --date {date!r} is not YYYY-MM-DD", file=sys.stderr)
        return 2
    try:
        changes = plan_bump(root, version, args.kind, date)
    except Refused as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    apply_bump(root, changes)
    for rel in changes:
        print(f"updated {rel}")
    print(
        f"next: fill every {MARKER} marker (CHANGELOG.md, docs/releases/v{version}.md), "
        f"then run `python3 scripts/release_bump.py {version} --check`"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
