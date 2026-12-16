.PHONY: test bench-store bench-repair bench-engine lint docs docs-api docs-diagrams docs-serve docs-clean

PACKAGE = --project crates/python --locked

# The 0.5 release suite covers DuckDB. Use test-postgres to include
# the experimental store and, when configured, TimescaleDB.
.PHONY: test-postgres
.DEFAULT_GOAL := test
test-postgres:
	uv sync $(PACKAGE)
	cargo test --locked --release --workspace --all-features

test:
	uv sync $(PACKAGE)
	cargo test --locked --release --workspace --features escapement/bench,escapement/replay-rebuild
	uv run $(PACKAGE) pytest crates/python/tests
	uv run $(PACKAGE) python examples/tanks/main.py

# The store benchmark on the full fixture. Name the servers with
# BENCH_TIMESCALE and BENCH_POSTGRES (a database without the extension).
bench-store:
	cargo run --locked --release -p escapement $(if $(or $(BENCH_POSTGRES),$(BENCH_TIMESCALE)),--features postgres) --bin escapement-store-bench -- --duckdb \
		$(if $(BENCH_TIMESCALE),--timescale $(BENCH_TIMESCALE)) \
		$(if $(BENCH_POSTGRES),--postgres $(BENCH_POSTGRES))

# The repair benchmark on the full fixture, on DuckDB, with the Python pool
# of the environment uv sync builds.
bench-repair:
	uv sync $(PACKAGE)
	cargo run --locked --release -p escapement --features bench --bin escapement-repair-bench

# The Python-facing benchmarks reuse the store's Benicia-scale fixture.
bench-engine:
	uv run $(PACKAGE) cargo run --locked --release -p escapement $(if $(BENCH_POSTGRES),--features postgres) --bin escapement-engine-bench -- --duckdb $(if $(BENCH_POSTGRES),--postgres $(BENCH_POSTGRES))

# The CI lint job.
lint:
	python3 scripts/check_release.py
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

# Docs use their own locked environment; the engine extension is not rebuilt.
docs:
	uv run --project docs --locked python scripts/build_docs.py

# The Python API reference, docs/api.md, from the bindings' docstrings. It is
# committed, so the book builds without the extension; a binding test fails
# when it is out of date.
docs-api:
	uv run $(PACKAGE) python scripts/python_api.py

docs-diagrams:
	uv run --project docs --locked python scripts/build_docs.py --diagrams-only

docs-serve:
	uv run --project docs --locked python scripts/build_docs.py --serve

# Only documentation build products are removed.
docs-clean:
	python3 -c 'import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ("_build", "docs/_generated")]'
