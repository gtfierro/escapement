"""Check that the crates, the wheel and the changelog agree on one version.

    python3 scripts/check_release.py              # CI: versions are consistent
    python3 scripts/check_release.py --tag v0.1.0 # release: the tag matches too

Prints the version. With --notes FILE, writes that version's changelog section
to FILE for the GitHub release.
"""

import argparse
import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent


def fail(message):
    sys.exit(f"check_release: {message}")


def load(path):
    with open(ROOT / path, "rb") as handle:
        return tomllib.load(handle)


def changelog_section(version):
    lines = (ROOT / "CHANGELOG.md").read_text().splitlines()
    heading = f"## {version}"
    if heading not in lines:
        fail(f"CHANGELOG.md has no '{heading}' heading")
    start = lines.index(heading) + 1
    end = next((i for i in range(start, len(lines)) if lines[i].startswith("## ")), len(lines))
    section = "\n".join(lines[start:end]).strip()
    if not section:
        fail(f"CHANGELOG.md section '{heading}' is empty")
    return section


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", help="release tag, which must be v<version>")
    parser.add_argument("--notes", type=pathlib.Path, help="write release notes here")
    args = parser.parse_args()

    root = load("Cargo.toml")
    version = root["workspace"]["package"]["version"]
    if not re.fullmatch(r"\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?", version):
        fail(f"workspace version {version!r} is not semver")
    for manifest in sorted(ROOT.glob("crates/*/Cargo.toml")):
        if load(manifest)["package"].get("version") != {"workspace": True}:
            fail(f"{manifest.relative_to(ROOT)} must use version.workspace = true")
    if load("crates/python/pyproject.toml")["project"].get("dynamic") != ["version"]:
        fail("crates/python/pyproject.toml must take its version from Cargo (dynamic = ['version'])")
    if (ROOT / "LICENSE").read_text() != (ROOT / "crates/python/LICENSE").read_text():
        fail("crates/python/LICENSE must match the repository LICENSE")
    lock = (ROOT / "Cargo.lock").read_text()
    if f'name = "escapement-bindings"\nversion = "{version}"' not in lock:
        fail("Cargo.lock is stale; run cargo update -w")
    if args.tag is not None and args.tag != f"v{version}":
        fail(f"tag {args.tag!r} does not match version {version}")
    if args.tag is not None or args.notes is not None:
        notes = changelog_section(version)
        if args.notes is not None:
            args.notes.write_text(notes + "\n")
    print(version)


if __name__ == "__main__":
    main()
