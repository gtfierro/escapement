# Escapement

Escapement keeps derived time series correct as readings arrive late, get
corrected or deleted, sensors move between groups, and function code changes.

Every change is a changed interval of event time. The epoch driver
publishes the sources atomically; the evaluator then finds the windows that
read the change, re-runs their Python functions, keeps only results that
differ, and publishes the derived changes in the next epoch. New and
redefined calculations build in the background without holding up writes.
Readers pin an epoch and never wait.

```text
  writers --> request log --> driver --> source epoch
                                               |
                             evaluator <-------+--> change log <-- snapshots
                                 |                      |              |
                                 +--> derived epoch ----+              |
                                                        v              |
                                               native DuckDB spans <---+
                                                        |              |
                                                        v              |
                                              immutable Parquet <------+
```

Escapement is a Rust library with Python bindings (`escapement-db`, imported
as `escapement`). The DuckDB backend opens a [layout 10 directory](docs/storage.md)
containing the catalog and immutable Parquet segments. A background worker settles
changes, seals spans and reclaims replaced files. Use `engine.flush()` after
a bulk load to finish eligible work. PostgreSQL retains its own schema.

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
