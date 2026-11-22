# Escapement

Escapement is an embedded engine for maintaining derived time series.
Declare the streams an operator reads, how it groups readings, and what
it computes. Escapement updates affected results as readings arrive,
change, or are deleted. It publishes inputs and outputs together in an
atomic epoch.

A plan can compute a room's mean from two thermometers and feed that mean
to an alarm. Correcting one thermometer repairs the affected mean and
alarm. A reader can pin a snapshot to read both at the same epoch.

Escapement runs as a Rust library with Python bindings and stores data in
DuckDB or PostgreSQL.

## Try it

```sh
uv sync --locked
uv run --locked python examples/first_soft_sensor.py
```

The example publishes a mean of 25, corrects a reading, and reads the new
mean of 15. The pinned snapshot still shows 25.

Start with the [book](https://github.com/gtfierro/escapement/blob/main/docs/index.md)
or look up a call in the [Python API](https://github.com/gtfierro/escapement/blob/main/docs/reference/api.md).
The [operations reference](https://github.com/gtfierro/escapement/blob/main/docs/reference/operations.md)
covers storage, limits, and status.

## Develop

Run `make test` for the regression suite and `make docs` to build the book.
See the [book build instructions](https://github.com/gtfierro/escapement/blob/main/docs/how-to/build-the-book.md)
for tools, the [benchmark guide](https://github.com/gtfierro/escapement/blob/main/benchmarks/README.md)
for load experiments, and the [release guide](https://github.com/gtfierro/escapement/blob/main/RELEASING.md)
for packaging.
