.PHONY: test test-engine bench-store bench-repair bench-engine lint docs docs-api docs-diagrams docs-serve docs-clean slides slides-pdf

PYTHON_TESTS = python.test_bindings python.test_client python.test_benchmarks \
	python.test_live_example python.test_provenance_graph

# The CI test job: Rust (with an embedded PostgreSQL), Python bindings, demos.
test:
	uv sync --locked
	cargo test --locked -p escapement-core -- --include-ignored
	$(MAKE) test-engine
	uv run --locked python -m unittest $(PYTHON_TESTS)
	cargo run --locked --example demo
	uv run --locked python examples/demo.py

# The engine crates. The store's TimescaleDB tests run when
# ESCAPEMENT_TEST_TIMESCALE names a database with the extension installed,
# and print that they were skipped otherwise.
test-engine:
	uv sync --locked
	cargo test --locked --release --all-features \
		-p escapement-geometry -p escapement-plan -p escapement-series -p escapement-store -p escapement-exec -p escapement-repair -p escapement-engine -p escapement-bindings
	uv run --project crates/python --locked pytest crates/python/tests

# The store benchmark on the full fixture. Name the servers with
# BENCH_TIMESCALE and BENCH_POSTGRES (a database without the extension).
bench-store:
	cargo run --locked --release -p escapement-store --bin escapement-store-bench -- --duckdb \
		$(if $(BENCH_TIMESCALE),--timescale $(BENCH_TIMESCALE)) \
		$(if $(BENCH_POSTGRES),--postgres $(BENCH_POSTGRES))

# The repair benchmark on the full fixture, on DuckDB, with the Python pool
# of the environment uv sync builds.
bench-repair:
	uv sync --locked
	cargo run --locked --release -p escapement-repair --features bench --bin escapement-repair-bench

# The Python-facing benchmarks reuse the store's Benicia-scale fixture.
bench-engine:
	uv run --project crates/python --locked cargo run --locked --release -p escapement-engine --bin escapement-engine-bench -- --duckdb $(if $(BENCH_POSTGRES),--postgres $(BENCH_POSTGRES))

# The CI lint job.
lint:
	python3 scripts/check_release.py
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
	cargo clippy --all-targets --no-default-features --locked -- -D warnings

# Docs use their own locked environment; the engine extension is not rebuilt.
docs:
	uv run --project docs --locked python scripts/build_docs.py

# The Python API reference, docs/api.md, from the bindings' docstrings. It is
# committed, so the book builds without the extension; a binding test fails
# when it is out of date.
docs-api:
	uv run --project crates/python --locked python scripts/python_api.py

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
