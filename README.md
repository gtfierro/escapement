# Escapement

Escapement keeps derived time series correct. Acquirium declares
calculations over sensor streams, such as each tank's mean temperature per
minute and an alarm on that mean. Escapement maintains them while readings
arrive late, get corrected or deleted, sensors move between groups, and
function code changes.

Every such event is a changed interval of event time. The engine finds the
windows that read it, re-runs their Python functions, keeps only the results
that differ, and publishes the source change and every derived change
together in one atomic epoch. Readers pin an epoch and never wait.

Escapement is a Rust library with Python bindings, and it stores readings in
ordinary DuckDB or PostgreSQL tables.

## Try it

```sh
uv run --project crates/python python examples/tanks/main.py
```

A late reading raises a tank's mean from 21 to 25, the alarm on that mean is
evaluated and stays 0, and a snapshot of the earlier epoch still reads 21.

Read the [book](docs/index.md) for how the engine works. It starts with
readings and windows and builds up to how a change moves through the graph.
Look up a call in the [Python API reference](docs/api.md).

## Develop

The Python package is `escapement-db`, imported as `escapement`, in
`crates/python`. `make test` runs the regression suite and `make docs` builds
the book, which needs `uv`, Node.js and the Benitoite `bon` CLI. The
[release guide](RELEASING.md) covers packaging.
