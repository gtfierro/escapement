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
- Storage in DuckDB, or in PostgreSQL through a `postgres://` URL. The
  `postgres` feature is on by default.
- Python wheels for Linux (x86_64, aarch64), macOS (arm64, x86_64), and Windows
  (x64), all on the stable ABI for Python 3.11 and later.
