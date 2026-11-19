# Changelog

Escapement follows [Semantic Versioning](https://semver.org). `escapement-core`
on crates.io and `escapement-db` on PyPI share one version. The release workflow
publishes a tag `vX.Y.Z` only when this file has a `## X.Y.Z` heading, and the
section under that heading becomes the GitHub release notes.

## Unreleased

## 0.1.0

The first release of the Rust crate `escapement-core` and the Python package
`escapement-db`.

- Atomic epochs. Accepted requests wait in a durable inbox. Each epoch applies
  a prefix of them, re-evaluates only the operator groups that the changes
  affect, and publishes inputs and outputs in one commit. Published state only
  moves forward.
- Operators over fixed buckets, rolling windows, pointwise and sequential
  (event-time ordered) inputs. There are native mean, sum, max, min and count,
  and Python/Polars functions run in a bounded pool of warm workers.
- Late readings, corrections, range deletions, and plan activations that move
  streams between groups. `Engine::preview` shows what activating a plan would
  change without accepting it.
- Isolated failures. A failing operator keeps its last successful outputs and
  reports its failure status, while independent branches keep updating. A
  retry rebuilds the failed branch from current inputs.
- Reading history: snapshots, version and reading history queries, stream
  statistics, Arrow batch reads, and an immutable plan at each published epoch.
- Storage in DuckDB 2.0, or in PostgreSQL through a `postgres://` URL. The
  `postgres` feature is on by default.
- Python wheels for Linux (x86_64, aarch64), macOS (arm64, x86_64), and Windows
  (x64), all on the stable ABI for Python 3.11 and later.

### For users of pre-release builds

Projects that pinned a Git revision before 0.1.0, such as Acquirium, should know
about these changes. The Python API is unchanged.

- **DuckDB 2.0 (from 1.4).** Existing databases open and keep working, and
  writes leave them in their original format, so older builds can still open
  them. A database created by 0.1.0 is in the 2.0 format, which builds on
  DuckDB 1.4 cannot open.
- **License metadata is BSD-3-Clause.** `LICENSE` always was; the crate
  manifest wrongly said MIT.
- **Rust: Arrow 60 (from 56).** `Snapshot::query_batch`, `Engine::query_batch`
  and `ipc_stream` use `RecordBatch` from Arrow 60. Code that passes those
  batches to its own `arrow` crate needs the same version.
- **Rust: `postgres` is a default feature**, and the minimum Rust version is
  1.89. Depend with `default-features = false` to leave PostgreSQL out.
- **Windows:** `python_worker_stats()` reports each worker's interpreter PID,
  not that of the virtual environment's launcher.
