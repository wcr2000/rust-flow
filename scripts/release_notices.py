#!/usr/bin/env python3
"""Third-party notices and a CycloneDX SBOM for the `rustflow` binary.

Reads `cargo metadata` for one target, follows the normal (not build or dev)
dependencies of the rustflow-cli package, and writes:

  OUT_DIR/THIRD-PARTY-NOTICES.txt  every crate compiled into the binary,
                                   with its license expression and the
                                   license files it ships
  OUT_DIR/sbom.cdx.json            CycloneDX 1.5 JSON with the same crates

Usage: release_notices.py TARGET OUT_DIR [--offline]

Exits 1 if a crate has no license expression, or neither ships a license
file nor names one, so a release never goes out without its notices
(docs/sop/LICENSE_POLICY.md).
"""

import json
import os
import subprocess
import sys
import uuid

LICENSE_PREFIXES = ("license", "licence", "copying", "notice", "unlicense")
LICENSE_WORDS = ("license", "licence")


def metadata(target, offline):
    cmd = ["cargo", "metadata", "--format-version", "1", "--locked", "--filter-platform", target]
    if offline:
        cmd.append("--offline")
    return json.loads(subprocess.run(cmd, check=True, capture_output=True, text=True).stdout)


def runtime_packages(meta, root_name):
    by_id = {p["id"]: p for p in meta["packages"]}
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    root = next(p["id"] for p in meta["packages"] if p["name"] == root_name and p["id"] in meta["workspace_members"])
    seen, todo = set(), [root]
    while todo:
        pid = todo.pop()
        if pid in seen:
            continue
        seen.add(pid)
        for dep in nodes[pid]["deps"]:
            if any(k["kind"] is None for k in dep["dep_kinds"]):
                todo.append(dep["pkg"])
    workspace = set(meta["workspace_members"])
    return sorted((by_id[i] for i in seen if i not in workspace), key=lambda p: (p["name"], p["version"]))


def license_files(pkg):
    root = os.path.dirname(pkg["manifest_path"])
    found = []
    if pkg.get("license_file"):
        found.append(os.path.join(root, pkg["license_file"]))
    for name in sorted(os.listdir(root)):
        path = os.path.join(root, name)
        lower = name.lower()
        named = lower.startswith(LICENSE_PREFIXES) or any(w in lower for w in LICENSE_WORDS)
        if os.path.isfile(path) and named and path not in found:
            found.append(path)
    return found


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(args) != 2:
        sys.exit(__doc__)
    target, out_dir = args
    meta = metadata(target, "--offline" in sys.argv)
    version = next(p["version"] for p in meta["packages"] if p["name"] == "rustflow-cli")
    packages = runtime_packages(meta, "rustflow-cli")
    os.makedirs(out_dir, exist_ok=True)

    problems = []
    parts = [
        f"Third-party software in rustflow {version} ({target})\n",
        "The rustflow binary is licensed under Apache-2.0 (see LICENSE and NOTICE).\n"
        "It includes the following crates, each under its own license:\n",
    ]
    parts.append("".join(f"  {p['name']} {p['version']}  {p.get('license') or '?'}\n" for p in packages))
    for p in packages:
        files = license_files(p)
        if not p.get("license"):
            problems.append(f"{p['name']} {p['version']}: no license expression")
        if not files:
            problems.append(f"{p['name']} {p['version']}: no license file")
        parts.append("\n" + "=" * 78 + f"\n{p['name']} {p['version']}  ({p.get('license')})\n" + "=" * 78 + "\n")
        for f in files:
            with open(f, encoding="utf-8", errors="replace") as fh:
                parts.append(f"\n--- {os.path.basename(f)} ---\n\n{fh.read().rstrip()}\n")
    with open(os.path.join(out_dir, "THIRD-PARTY-NOTICES.txt"), "w", encoding="utf-8") as fh:
        fh.write("".join(parts))

    def purl(p):
        return f"pkg:cargo/{p['name']}@{p['version']}"

    sbom = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "serialNumber": f"urn:uuid:{uuid.uuid4()}",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "name": "rustflow",
                "version": version,
                "licenses": [{"expression": "Apache-2.0"}],
                "properties": [{"name": "target", "value": target}],
            }
        },
        "components": [
            {
                "type": "library",
                "name": p["name"],
                "version": p["version"],
                "purl": purl(p),
                **({"licenses": [{"expression": p["license"].replace("/", " OR ")}]} if p.get("license") else {}),
            }
            for p in packages
        ],
    }
    with open(os.path.join(out_dir, "sbom.cdx.json"), "w", encoding="utf-8") as fh:
        json.dump(sbom, fh, indent=2)
        fh.write("\n")

    print(f"{len(packages)} third-party crates")
    for msg in problems:
        print(f"error: {msg}", file=sys.stderr)
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
