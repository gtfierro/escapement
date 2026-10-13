"""Render the Benitoite figures, inline them, and build the Marp slide deck.

The output is one self-contained HTML file (or PDF) with every figure embedded
as a data URI, so it can be opened or sent without the repository.
"""
import argparse
import base64
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

from build_docs import GENERATED, ROOT, diagrams

DECK = ROOT / "slides" / "walkthrough.md"
OUTPUT = ROOT / "_build" / "slides"
# Pinned like every other build input; bump deliberately.
MARP = "@marp-team/marp-cli@4.2.3"
FIGURE = re.compile(r"!\[w:(\d+)(?: h:(\d+))?\]\(\.\./docs/_generated/diagrams/([\w-]+\.svg)\)")


def inline(markdown):
    # Marp's Markdown parser refuses SVG data URIs in image links, so each
    # figure becomes an HTML image (the deck is built with --html).
    def embed(match):
        width, height, name = match.group(1), match.group(2) or "440", match.group(3)
        svg = base64.b64encode((GENERATED / name).read_bytes()).decode()
        return (f'<img src="data:image/svg+xml;base64,{svg}" '
                f'style="width:auto;max-width:{width}px;max-height:{height}px">')
    return FIGURE.sub(embed, markdown)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdf", action="store_true", help="Also export a PDF (needs Chrome)")
    parser.add_argument("--bon", default=os.environ.get("BON", "bon"))
    args = parser.parse_args()
    npx = shutil.which("npx")
    try:
        if npx is None:
            raise RuntimeError("npx was not found; install Node.js to build the slides")
        diagrams(args.bon)
        OUTPUT.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="slides-") as directory:
            source = Path(directory) / DECK.name
            source.write_text(inline(DECK.read_text()))
            formats = [("html", [])] + ([("pdf", ["--pdf", "--allow-local-files"])] if args.pdf else [])
            for suffix, flags in formats:
                target = OUTPUT / f"{DECK.stem}.{suffix}"
                subprocess.run([npx, "--yes", MARP, "--html", *flags, str(source), "-o", str(target)],
                               stdin=subprocess.DEVNULL, check=True)  # Marp reads a piped stdin
                print(f"Wrote {target.relative_to(ROOT)}", flush=True)
    except (RuntimeError, subprocess.CalledProcessError) as error:
        print(f"Slide build failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
