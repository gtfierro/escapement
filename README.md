# Escapement

Escapement keeps derived time series correct as readings arrive late, get
corrected or deleted, sensors move between groups, and function code changes.

Every change is a changed interval of event time. The engine finds the
windows that read it, re-runs their Python functions, keeps only results that
differ, and publishes the source and derived changes together in one atomic
epoch. Readers pin an epoch and never wait.

```text
  writers ──► log (admission) ──► epoch driver ──► atomic publish ──► readings / history
                                    │  changed intervals                     ▲
                                    │  dirty windows → Python workers        │
                                    └─ diff & cascade (early cutoff)    snapshots (lock-free)
```

Escapement is a Rust library with Python bindings (`escapement-db`, imported
as `escapement`) backed by ordinary DuckDB or PostgreSQL tables.

## Try it

```sh
uv run --project crates/python python examples/tanks/main.py
```

A late reading raises a tank's mean from 21 to 25; the alarm on that mean
re-evaluates to 0 (unchanged, stopping propagation); a snapshot of the
earlier epoch still reads 21.

- [Book](docs/index.md): data model, windows, execution, failures, storage, and Python guide.
- [Python API reference](docs/api.md): every class, method, and argument.

## Develop

- Package source: `crates/python`
- Tests: `make test`
- Lint: `make lint`
- Docs: `make docs` (needs `uv`, Node.js, and the Benitoite `bon` CLI)
- Releases: [RELEASING.md](RELEASING.md)
