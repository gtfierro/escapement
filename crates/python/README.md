# Escapement

`escapement-db` is the Python interface to Escapement's epoch engine,
imported as `escapement`. It uses DuckDB for a database path or
PostgreSQL for a database URL. It runs on CPython 3.11 and later.

```sh
pip install escapement-db
```

```python
import polars as pl
import pyarrow as pa
from escapement import Engine

rows = pa.table({
    "stream": ["tank_1.temp"],
    "time": [1_704_067_200_000_000_000],
    "number": [21.0],
    "text": pa.nulls(1, type=pa.string()),
})

with Engine.open("plant.duckdb", workers=4) as engine:
    saved = engine.write("probe", "sample-1", rows)
    snapshot = engine.snapshot(after=saved, timeout=30)
    print(pl.DataFrame(snapshot.read(["tank_1.temp"])))
```

## Writes and snapshots

A write accepts a PyArrow table, reader or record batch, a Polars data
frame, or another producer of an Arrow C stream or record batch. The
columns are `stream`, `time`, `number`, and `text`. A row sets at most
one of `number` and `text`. When both are null, it deletes that key.
Range deletes supplied as `(stream, start, end)` tuples apply first.

Times are UTC nanoseconds. Arrow time columns also accept timezone-aware
timestamps. Python range arguments accept integer nanoseconds or
timezone-aware datetimes. The start is inclusive and the end is exclusive,
and either may be `None`.

A receipt identifies the request by sequence. Keep its `sequence` to
reconstruct a `Receipt(sequence)` after reopening. A snapshot and any
streams it produces retain the store until they are released. Release
them before reopening the same DuckDB file. Each Arrow stream is
consumed once. To read the same snapshot again, call `snapshot.read` again.

Snapshot methods include `extent`, `describe`, `plan`, `changed_since`,
`versions`, `changes`, and `plan_versions`. The version feeds accept an
epoch cursor and give each row its `since` and `until` epochs. A name no
stream has reads as a stream with no readings; only `describe` refuses it.
`read(..., values="number")` or `values="text"` returns one kind of reading,
and `limit` counts only those. A snapshot's `applied` is the sequence of the
last request it reflects.

`snapshot.changes(after, skip=0, limit=None)` is the change feed from
epoch `after` through the snapshot, as one Arrow stream: a row with
weight 1 for each version that began and -1 for each that ended, with its
`epoch` and its `ordinal` within that epoch. To resume after the change
numbered `k` in epoch `e`, call `changes(e - 1, skip=k + 1)`. The stream
reads storage a page at a time, so taking only the first rows reads only
those.

The engine also exposes `preview`, `retry`, `status`, `epochs`,
`epochs_of`, and `prune`. `Engine.open(..., history_epochs=N)` prunes after
each epoch to keep the last N, never past a pinned snapshot.
`close(drain=True, timeout=None)` returns whether the engine stopped within
the timeout; a later call waits on the same stop.

The [Python API reference](../../docs/api.md) documents every class, method
and argument. It is generated from the package's docstrings by
`make docs-api`.

## Deploying a plan

`engine.activate("deploy-1", plan)` accepts the canonical plan JSON as a
dictionary or string. The top-level keys are `templates`, `instances`,
and `bindings`. Each is a list of plan rows. `snapshot.plan()` returns
the same shape.

A template names a Python module, a function in that module, and the
SHA-256 digest of the module's source bytes. The binding searches
`module_paths`, which defaults to the caller's Python path at open time.
It saves the function module's bytes when first deployed. A worker loads
that source from storage even if the file is edited or removed.

Parent package initializers, sibling modules, and libraries are part of
the worker's Python environment. Keep that environment stable for
reproducible results. A standalone module has no parent initializer.

Calls raise `Refused`, `Capacity`, `Closed`, `Timeout`, `NotFound`, or
`Fault`, all subclasses of `EscapementError`. Errors encountered after
an Arrow stream starts are delivered through the consuming Arrow library.
