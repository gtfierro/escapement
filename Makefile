.PHONY: docs docs-diagrams docs-serve docs-clean slides slides-pdf

# Docs use their own locked environment; the engine extension is not rebuilt.
docs:
	uv run --project docs --locked python scripts/build_docs.py

docs-diagrams:
	uv run --project docs --locked python scripts/build_docs.py --diagrams-only

docs-serve:
	uv run --project docs --locked python scripts/build_docs.py --serve

# A self-contained HTML deck in _build/slides; needs bon and Node (npx).
slides:
	uv run --project docs --locked python scripts/build_slides.py

slides-pdf:
	uv run --project docs --locked python scripts/build_slides.py --pdf

# Only documentation build products are removed.
docs-clean:
	python3 -c 'import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ("_build", "docs/_generated")]'
