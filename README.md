# Escapement

A small embeddable engine that keeps derived sensor streams ("soft sensors")
correct as their inputs change: late readings, corrections, deletions, and
metadata edits that move sensors between rooms. You declare each computation,
its inputs, and the streams it owns. The engine stores readings, recomputes only
the groups a change affects, and publishes inputs and outputs together in one
atomic **epoch**. It is a Rust library with Python bindings. State is held in
memory and persisted in DuckDB or, optionally, PostgreSQL.

Function failures are isolated by default. The failed branch retains its last
successful values and reports failure status; independent branches keep
updating. A retry rebuilds the affected branch from current inputs.

The name comes from the clock mechanism that holds a gear train back and
releases it one tick at a time. The engine does the same with accepted work:
requests wait in a durable inbox and are released in discrete, all-or-nothing
epochs, and published state only ever moves forward.

**Read the [documentation book](https://github.com/gtfierro/escapement/blob/main/docs/index.md).** Start with the
[overview](https://github.com/gtfierro/escapement/blob/main/docs/index.md), then the four concepts chapters
([model](https://github.com/gtfierro/escapement/blob/main/docs/concepts/model.md), [operators](https://github.com/gtfierro/escapement/blob/main/docs/concepts/operators.md),
[epochs](https://github.com/gtfierro/escapement/blob/main/docs/concepts/epochs.md), [storage](https://github.com/gtfierro/escapement/blob/main/docs/concepts/storage.md)) and the
[API tour](https://github.com/gtfierro/escapement/blob/main/docs/guide/using-the-engine.md). Run `make docs` to check and render
the Benitoite figures and build the book; see the
[build instructions](https://github.com/gtfierro/escapement/blob/main/docs/how-to/build-the-book.md).

## Quick start

```sh
uv sync --locked            # builds the PyO3 extension (first build compiles DuckDB)
uv run --locked python examples/first_soft_sensor.py
```

```python
from escapement import Engine, Mutation

with Engine("sensors.duckdb") as engine:
    receipt = engine.ingest("gateway", "batch-1", [
        Mutation.put("urn:sensor:temperature", 1_000_000_000, 21.5),
    ])
    engine.step()                                   # run one epoch
    snapshot = engine.read_after(receipt)           # a snapshot that includes it
    print(snapshot.value("urn:sensor:temperature", 1_000_000_000))
```

Declaring operators and plans is covered in
[Using the engine](https://github.com/gtfierro/escapement/blob/main/docs/guide/using-the-engine.md).

## Examples and tests

```sh
make test                                    # everything below, as CI runs it
cargo test --locked -- --include-ignored     # Rust, PostgreSQL and Python-executor tests
cargo run --locked --example demo            # eight-step correctness scenario in Rust
uv run --locked python examples/demo.py      # the same scenario from Python
uv run --locked python -m examples.live      # live RDF-selected DAG; Ctrl-C to stop
uv run --locked python -m unittest python.test_bindings
```

The [demos](https://github.com/gtfierro/escapement/blob/main/examples/demo.rs) select temperature sensors from a Brick RDF
fixture, run two room means in parallel, feed alarms and a building sum, then
apply corrections, a graph change, late input, deletions, and a restart. The
[live example](https://github.com/gtfierro/escapement/blob/main/examples/live/README.md) separates a generator, an RDF-selected
DAG, Python/Polars functions, and a consumer. Use `--ticks 12 --interval 0.25`
for a finite run.

`cargo test` runs the Rust suite, including the PostgreSQL store checked
against DuckDB. Those tests start a throwaway PostgreSQL 18 server with
[postgresql_embedded](https://github.com/theseus-rs/postgresql-embedded). The
first run downloads the server into `~/.theseus` (set `GITHUB_TOKEN` if GitHub
rate-limits it); later runs work offline. To use your own server instead, set
`ESCAPEMENT_TEST_POSTGRES=postgres://user@host/db`; each test makes a new
schema there. The embedded server will not start as root, as in some
containers, so use your own server there. The Python-executor tests are
ignored unless requested with `--include-ignored`, and need `uv sync`.
Dependencies are pinned in `Cargo.lock` and `uv.lock`. CI runs the tests on
Linux, macOS and Windows, checks that the library builds with Rust 1.89 (the
minimum supported version), and tests the bindings on Python 3.11 and 3.14.
[RELEASING.md](https://github.com/gtfierro/escapement/blob/main/RELEASING.md) covers cutting a release.

The [load experiments](https://github.com/gtfierro/escapement/blob/main/benchmarks/README.md) provide seeded fanout, chain, burst,
backfill, and ingestion workloads, with sweeps and result checks:

```sh
uv run --locked python -m benchmarks.run --config benchmarks/workloads/fanout.toml
```

## Design documents

| Document | Purpose |
| --- | --- |
| [Semantic core](https://github.com/gtfierro/escapement/blob/main/CORE.md) | The selected baseline: change algebra, epoch commit, provenance, and the conditions for parallel execution |
| [Python API](https://github.com/gtfierro/escapement/blob/main/docs/reference/api.md) | The calls, types, and exceptions of the basic loop; [operations](https://github.com/gtfierro/escapement/blob/main/docs/reference/operations.md) covers the rest |
| [Design and intended use](https://github.com/gtfierro/escapement/blob/main/docs/design/intended-use.md) | Why the engine is shaped this way, and how to build processing semantics on it |
| [Decisions and future work](https://github.com/gtfierro/escapement/blob/main/docs/design/future-work.md) | Why an in-house engine, and contracts for rolling windows (now implemented), tiered history, completeness, and upgrades |

## Scope

This is a local correctness prototype. All current state fits in memory, one
process owns one database, and no throughput target is claimed. The core never
runs metadata queries: callers turn metadata into each operator's input list
(the examples use rdflib) and mirror the provenance feed into their own graph. Next steps
include SQL operators, tiered history,
and a network service; see [future work](https://github.com/gtfierro/escapement/blob/main/docs/design/future-work.md).

**Invariant.** For fixed source readings, input lists, and operator
versions, applying corrections in any batching or order converges to a full
recomputation of the same result, and retry and restart preserve it.

Python functions use a bounded warm worker pool. See [running Python functions](https://github.com/gtfierro/escapement/blob/main/docs/reference/functions.md#running-python-functions) for timing, queue, and RSS definitions.
