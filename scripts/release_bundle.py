"""Assemble and verify the distribution files that passed release testing."""

import argparse
from hashlib import file_digest
import json
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.request import urlopen


WHEEL_PLATFORMS = (
    "manylinux_2_28_x86_64",
    "manylinux_2_28_aarch64",
    "musllinux_1_2_x86_64",
    "musllinux_1_2_aarch64",
    "macosx_11_0_arm64",
    "macosx_11_0_x86_64",
    "win_amd64",
)


def python_version(version):
    """Translate the supported Cargo pre-release suffixes to PEP 440."""
    match = re.fullmatch(r"(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?", version)
    if not match:
        raise ValueError(f"Unsupported release version {version}")
    base, suffix, number = match.groups()
    return base if suffix is None else base + {"alpha": "a", "beta": "b", "rc": "rc"}[suffix] + number


def checksums(root, version):
    """Require every supported distribution and hash the exact bytes."""
    prefix = f"escapement_db-{python_version(version)}"
    expected = {f"{prefix}.tar.gz"} | {f"{prefix}-cp311-abi3-{p}.whl" for p in WHEEL_PLATFORMS}
    paths = {p.name: p for p in (root / "dist").iterdir()}
    if paths.keys() != expected:
        raise ValueError(f"Missing {sorted(expected - paths.keys())}, unexpected {sorted(paths.keys() - expected)}")
    hashes = {}
    for name, path in sorted(paths.items()):
        if not path.is_file() or path.is_symlink():
            raise ValueError(f"Expected a distribution file at {path}")
        with path.open("rb") as stream:
            hashes[name] = file_digest(stream, "sha256").hexdigest()
    return hashes


def check_index(version, expected, *, complete):
    """Reject foreign bytes before upload and verify public files after upload."""
    url = f"https://pypi.org/pypi/escapement-db/{python_version(version)}/json"
    try:
        with urlopen(url, timeout=30) as response:
            data = json.load(response)
    except HTTPError as error:
        if error.code == 404 and not complete:
            return
        raise
    actual = {file["filename"]: file["digests"]["sha256"] for file in data["urls"]}
    if any(expected.get(name) != digest for name, digest in actual.items()):
        raise ValueError("PyPI already serves files outside the approved bundle or with different hashes")
    if complete and actual != expected:
        raise ValueError(f"PyPI is missing {sorted(expected.keys() - actual.keys())}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["create", "verify"])
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--version", help="required when assembling a bundle")
    parser.add_argument("--check-index", choices=["partial", "complete"],
                        help="compare PyPI's hashes before or after upload")
    args = parser.parse_args()
    if args.check_index and args.operation != "verify":
        parser.error("--check-index requires verify")

    try:
        root = args.bundle
        metadata = root / "release.json"
        manifest = root / "SHA256SUMS"
        with (root / "release-notes.md").open("rb") as notes:
            notes_hash = file_digest(notes, "sha256").hexdigest()
        if args.operation == "create":
            if not args.version:
                parser.error("--version is required for create")
            version = args.version
            hashes = checksums(root, version)
            metadata.write_text(json.dumps(dict(commit=args.commit, version=version, notes=notes_hash)) + "\n")
            manifest.write_text("".join(f"{digest}  {name}\n" for name, digest in hashes.items()))
        else:
            prepared = json.loads(metadata.read_text())
            version = prepared["version"]
            if prepared["commit"] != args.commit or prepared["notes"] != notes_hash:
                raise ValueError("Release metadata disagrees with the source commit or notes")
            computed = checksums(root, version)
            if manifest.read_text() != "".join(f"{digest}  {name}\n" for name, digest in computed.items()):
                raise ValueError("The distribution hashes differ from the tested bundle")
            if args.check_index:
                check_index(version, computed, complete=args.check_index == "complete")
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"release bundle: {error}\n")
    print(version)


if __name__ == "__main__":
    main()
