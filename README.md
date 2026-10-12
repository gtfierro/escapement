# Softsensor Core

A small Rust engine that keeps derived IoT sensor streams synchronized with readings and knowledge-graph metadata. The first local end-to-end slice is implemented.

The engine recomputes changed output groups, invokes deterministic native or Python/Polars functions, and publishes signed insertions and retractions in one atomic epoch. SQL, rolling windows and tiered history are subsequent milestones.

**Run the slice**

```sh
uv sync --locked
cargo test --locked -- --include-ignored
cargo run --locked --example demo
```

The demo selects temperature sensors from a Brick RDF fixture, runs two room averages in parallel, feeds room alarms and a building aggregate, then applies corrections, a graph change, late input, deletions, and restart. It uses real Python/Polars workers over Arrow IPC and a temporary DuckDB database. Optional arguments are a fresh database path and a Python executable.

The [Rust demo](examples/demo.rs) and its [plan declarations](examples/support/mod.rs) contain walkthrough comments. Run the same scenario from Python using the embedded PyO3 engine:

```sh
uv sync --locked
uv run --locked python examples/demo.py
uv run --locked python -m unittest discover -s python -p test_bindings.py
```

The [Python demo](examples/demo.py) defines the dataflow with typed `Plan`, `Operator`, window, selection, and function helpers. `uv sync` builds and installs the extension with maturin. Native engine calls release the GIL while Rust processes or waits; transform functions use the existing isolated Arrow workers. Editable installs reuse the dev Cargo profile; wheel builds use the release profile.

`cargo test` alone runs the Rust-only suite; the four Python tests require `uv sync` and are explicitly ignored unless requested. Dependencies are pinned in `Cargo.lock` and `uv.lock`. Bundled DuckDB requires a C++ toolchain and makes the first build substantial. This slice was tested with Rust 1.99 and Python 3.13 on macOS.

The [implementation guide](docs/implementation.md) describes the Rust API, Python client, command driver, enforced bounds, and current limitations. This is a local correctness prototype; all current readings fit in memory and no throughput target is claimed.

The selected baseline is the [smaller semantic core](CORE.md): DBSP-style signed changes, recompute-and-diff output groups, and one atomic epoch for the DAG. A versioned dependency/provenance graph drives parallel execution of ready operators and disjoint output groups. Independent component commits are a later extension; initially a slow or failed operator delays epoch publication. CORE.md takes precedence over the earlier per-binding scheduler design.

**Design documents**

| Document | Purpose |
| --- | --- |
| [Semantic core and parallel execution](CORE.md) | Current baseline: change algebra, epoch commit, provenance, and independence conditions |
| [Implemented slice and usage](docs/implementation.md) | Runnable interfaces, contracts, validation, and limits |
| [Architecture and rationale](DESIGN.md) | Earlier architecture and background requirements; scheduling is superseded |
| [Processing contract](docs/processing.md) | Earlier design; time geometry and function contracts remain useful reference material |
| [Storage and recovery contract](docs/storage.md) | Earlier schema; archive handoff and physical recovery cases remain reference material |
| [First milestone](docs/milestone-1.md) | Correction/deletion acceptance fixture; per-binding scheduling steps are superseded |

**Baseline scope**

Implemented: one database owner; embeddable Rust core with PyO3 Python bindings and typed declaration helpers; a synchronous Python client for the local command driver; fixed declared output ports with stable stream IDs; pointwise and fixed-bucket transforms; effective-time graph membership; corrections and deletes; durable inbox; parallel operator computation; atomic whole-epoch publication; versioned structural provenance outbox and committed execution lineage.

DuckDB supplies local transactions. Arrow is the Python batch boundary. Oxigraph supplies a Turtle/SPARQL adapter; callers can instead provide normalized graph snapshots. Python workers do not write the database. The intended archive order is S3/Parquet followed by PostgreSQL; neither is implemented yet.

Next: indexed affected-input reads, pooled workers, SQL and finite rolling grids, a background network service, and tiered storage. Deferred: distributed execution, a general incremental SQL compiler, automatically inferred Python dependencies, arbitrary mutable Python state, unbounded dynamic output creation, independently committed components, unlimited transaction-time travel, and high availability.

**Invariant**

For fixed resolved inputs, binding history, and transformation version, processing corrections in different batches must converge to full recomputation of the same result. Retry and restart must preserve this result. Comparisons use the declared numeric tolerance where floating arithmetic is involved.

Workload scale is unknown. The design defines correctness and admission limits; throughput, restart time, and completion-latency targets require measurement.
