#!/usr/bin/env python3
"""Every version number in the repository matches the newest heading in `changes.txt`.

Why this exists: a branch listed its changes under a new `changes.txt` heading and was
merged with every crate and Python project still on the previous version, and it
happened twice. Nothing else in `verify.sh` reads a version number, so a forgotten bump
only shows up at release time.

The first line of `changes.txt` is the version being worked on. Checked against it:
the workspace version in `Cargo.toml`, which every crate must inherit rather than set
on its own; the version of each workspace crate in `Cargo.lock`; the two Python
projects; and their entries in `uv.lock`. A mismatched lock file means the bump was
made by hand without updating it, which `cargo update --workspace` and `uv lock` fix.

Usage:
    scripts/version_check.py             # exit non-zero, naming each mismatch

A pure source read; it takes well under a second.
"""

import pathlib
import re
import sys

import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
PYTHON_PROJECTS = ["pyproject.toml", "ml/src/pyproject.toml"]


def read_toml(path):
    with open(ROOT / path, "rb") as handle:
        return tomllib.load(handle)


def changelog_version():
    """The version heading on the first non-empty line of `changes.txt`."""
    for line in (ROOT / "changes.txt").read_text(encoding="utf-8").splitlines():
        if line.strip():
            heading = line.strip()
            if not re.fullmatch(r"\d+\.\d+\.\d+", heading):
                sys.exit(
                    f"changes.txt starts with {heading!r}, not a version heading such as 0.4.0"
                )
            return heading
    sys.exit("changes.txt is empty")


def main():
    expected = changelog_version()
    found = []  # (where, version)
    # A crate with a version of its own is left behind by the next bump, whatever it says now
    own = []

    workspace = read_toml("Cargo.toml")
    found.append(("Cargo.toml [workspace.package]", workspace["workspace"]["package"]["version"]))

    members = []
    for member in workspace["workspace"]["members"]:
        manifest = read_toml(f"{member}/Cargo.toml")
        package = manifest["package"]
        members.append(package["name"])
        version = package.get("version")
        if version != {"workspace": True}:
            own.append((f"{member}/Cargo.toml", str(version)))

    # Workspace crates are the locked packages with no registry or git source
    lock = read_toml("Cargo.lock")["package"]
    locked = {p["name"]: p["version"] for p in lock if "source" not in p}
    for name in members:
        found.append((f"Cargo.lock {name}", locked.get(name, "missing")))

    python_names = []
    for path in PYTHON_PROJECTS:
        project = read_toml(path)["project"]
        python_names.append(project["name"])
        found.append((f"{path} [project]", project["version"]))

    uv = {p["name"]: p["version"] for p in read_toml("uv.lock")["package"]}
    for name in python_names:
        found.append((f"uv.lock {name}", uv.get(name, "missing")))

    wrong = [(where, version) for where, version in found if version != expected]
    if own:
        print("   every crate must take `version.workspace = true`, but:")
        for where, version in own:
            print(f"     {where} sets {version}")
    if wrong:
        print(f"   changes.txt is at {expected}, but:")
        for where, version in wrong:
            print(f"     {where}: {version}")
        print("   bump Cargo.toml and both pyproject.toml files, then run")
        print("   `cargo update --workspace` and `uv lock`")
    if own or wrong:
        return 1
    print(f"   all {len(found)} version numbers at {expected}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
