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

**Read the [documentation book](docs/index.md).** Start with the
[overview](docs/index.md), then the four concepts chapters
([model](docs/concepts/model.md), [operators](docs/concepts/operators.md),
[epochs](docs/concepts/epochs.md), [storage](docs/concepts/storage.md)) and the
[API tour](docs/guide/using-the-engine.md). Run `make docs` to check and render
the Benitoite figures and build the book; see the
[build instructions](docs/how-to/build-the-book.md).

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
[Using the engine](docs/guide/using-the-engine.md).

## Examples and tests

```sh
cargo test --locked -- --include-ignored     # Rust suite plus the Python-dependent tests
cargo run --locked --example demo            # eight-step correctness scenario in Rust
uv run --locked python examples/demo.py      # the same scenario from Python
uv run --locked python -m examples.live      # live RDF-selected DAG; Ctrl-C to stop
uv run --locked python -m unittest discover -s python -p test_bindings.py
```

The [demos](examples/demo.rs) select temperature sensors from a Brick RDF
fixture, run two room means in parallel, feed alarms and a building sum, then
apply corrections, a graph change, late input, deletions, and a restart. The
[live example](examples/live/README.md) separates a generator, an RDF-selected
DAG, Python/Polars functions, and a consumer. Use `--ticks 12 --interval 0.25`
for a finite run.

`cargo test` alone runs the Rust-only suite. The Python-dependent tests are
ignored unless requested and need `uv sync`. The PostgreSQL store is checked
against DuckDB by `ESCAPEMENT_TEST_POSTGRES=postgres://... cargo test --locked
--features postgres --test postgres -- --ignored`, each test in a new schema of
that database. Dependencies are pinned in
`Cargo.lock` and `uv.lock`. This slice was tested with Rust 1.99 and Python 3.13
on macOS.

The [load experiments](benchmarks/README.md) provide seeded fanout, chain, burst,
backfill, and ingestion workloads, with sweeps and result checks:

```sh
uv run --locked python -m benchmarks.run --config benchmarks/workloads/fanout.toml
```

## Design documents

| Document | Purpose |
| --- | --- |
| [Semantic core](CORE.md) | The selected baseline: change algebra, epoch commit, provenance, and the conditions for parallel execution |
| [Python API](docs/reference/api.md) | The calls, types, and exceptions of the basic loop; [operations](docs/reference/operations.md) covers the rest |
| [Design and intended use](docs/design/intended-use.md) | Why the engine is shaped this way, and how to build processing semantics on it |
| [Decisions and future work](docs/design/future-work.md) | Why an in-house engine, and contracts for rolling windows (now implemented), tiered history, completeness, and upgrades |

## Scope

This is a local correctness prototype. All current state fits in memory, one
process owns one database, and no throughput target is claimed. The core never
runs metadata queries: callers turn metadata into each operator's input list
(the examples use rdflib) and mirror the provenance feed into their own graph. Next steps
include SQL operators, tiered history,
and a network service; see [future work](docs/design/future-work.md).

**Invariant.** For fixed source readings, input lists, and operator
versions, applying corrections in any batching or order converges to a full
recomputation of the same result, and retry and restart preserve it.

Python functions use a bounded warm worker pool. See [running Python functions](docs/reference/functions.md#running-python-functions) for timing, queue, and RSS definitions.
