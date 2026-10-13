"""Check/render Benitoite diagrams, then build the Jupyter Book from the repo root."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "docs" / "diagrams"
GENERATED = ROOT / "docs" / "_generated" / "diagrams"


def diagrams(command):
    executable = shutil.which(command)
    if executable is None:
        raise RuntimeError(f"Benitoite command {command!r} was not found. "
                           "Install bon or set BON to its executable path. "
                           "See docs/how-to/build-the-book.md.")
    sources = sorted(SOURCES.glob("*.bon"))
    if not sources:
        raise RuntimeError("no Benitoite source diagrams found")
    # The solver's label-overflow warnings must fail the documentation build too.
    for source in sources:
        result = subprocess.run([executable, "check", str(source)], cwd=ROOT,
                                text=True, capture_output=True, check=False)
        diagnostics = result.stdout + result.stderr
        print(diagnostics, end="", flush=True)
        if result.returncode or "warning:" in diagnostics.lower() or "ok (unique)" not in diagnostics:
            raise RuntimeError(f"diagram did not pass a unique, warning-free solve: {source.name}")
    GENERATED.parent.mkdir(parents=True, exist_ok=True)
    # Render all diagrams before replacing the previous output set. A failed
    # renderer cannot leave a half-updated set of figures for the book to use.
    with tempfile.TemporaryDirectory(prefix="diagrams-", dir=GENERATED.parent) as directory:
        staging = Path(directory)
        for source in sources:
            subprocess.run([executable, "render", str(source), "-o", str(staging / f"{source.stem}.svg")],
                           cwd=ROOT, check=True)
        GENERATED.mkdir(exist_ok=True)
        for previous in GENERATED.glob("*.svg"):
            if previous.stem not in {source.stem for source in sources}:
                previous.unlink()
        for rendered in staging.glob("*.svg"):
            rendered.replace(GENERATED / rendered.name)
    print(f"Rendered {len(sources)} diagrams into {GENERATED.relative_to(ROOT)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--diagrams-only", action="store_true")
    parser.add_argument("--serve", action="store_true", help="Start the local Jupyter Book preview")
    parser.add_argument("--bon", default=os.environ.get("BON", "bon"))
    args = parser.parse_args()
    if args.diagrams_only and args.serve:
        parser.error("choose either --diagrams-only or --serve")
    try:
        diagrams(args.bon)
        if not args.diagrams_only:
            executable = shutil.which("jupyter-book")
            if executable is None:
                raise RuntimeError("jupyter-book was not found; run through make docs or uv --project docs")
            command = [executable, "start"] if args.serve else [executable, "build", "--html", "--strict"]
            subprocess.run(command, cwd=ROOT, check=True)
    except (RuntimeError, subprocess.CalledProcessError) as error:
        print(f"Documentation build failed: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
