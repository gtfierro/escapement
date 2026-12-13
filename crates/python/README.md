# Escapement

`escapement-db` is the Python binding for Escapement (imported as
`escapement`), backed by DuckDB and immutable Parquet files.
Requires CPython 3.11+. This development branch opens layout 10 directories.
Use a fresh path for new data. Migrate existing single-file databases externally.
A background worker settles changes and seals eligible spans. History defaults
to 30 days of commit age. Set `retention=None` for unlimited history.
The default wheel build excludes PostgreSQL.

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

with Engine.open("plant.store", workers=4) as engine:
    saved = engine.write("probe", "sample-1", rows)
    snapshot = engine.snapshot(after=saved, timeout=30)
    print(pl.DataFrame(snapshot.read(["tank_1.temp"])))
```

## Writes and snapshots

- `write(source, request_id, rows=None, *, deletes=None)` accepts any Arrow C
  stream/table/batch (PyArrow, Polars) with columns `stream`, `time`,
  `number`, `text` (at most one of `number`/`text` set; both null deletes the
  key). Range deletes `(stream, start, end)` apply first.
- `write_group(source, request_id, rows)` admits up to 100,000 rows atomically
  and keeps its retry identity across log compaction until
  `acknowledge_group(source, request_id, receipt)`.
- Times are UTC nanoseconds (Arrow time columns and Python range arguments
  also accept timezone-aware datetimes). Ranges are `[start, end)` with `None`
  for open ends.
- Every `Snapshot` holds a retention lease on its epoch until dropped (release
  snapshots and streams before reopening the same DuckDB directory). Each returned
  `Batches` stream is single-use.
- `snapshot.read(streams, ..., values="number" | "text")` filters by value
  kind before `limit`. Unknown stream names read as empty; only `describe`
  raises `NotFound`.
- Other snapshot reads: `extent`, `describe`, `plan`, `changed_since`,
  `versions`, `plan_versions`, `catalog()`, `catalog_revision`, and `applied`.
- Engine management: `preview`, `retry`, `status`, `epochs`, `epochs_of`,
  `prune`, `history_epochs=N` (automatic pruning on `Engine.open`),
  `flush()`, `backup(path)` and
  `close(drain=True, timeout=None)`.

## Plans and catalogs

- `activate(request_id, plan, *, source="admin", modules=())` deploys plan
  JSON (`templates`, `instances`, `bindings`). Module source bytes are taken
  from `modules` or resolved on `module_paths`, verified against each
  template's SHA-256 digest, and saved in storage so later file edits do not
  affect workers.
- `publish_catalog(request_id, catalog, plan=None, ...)` stores opaque `bytes`
  content-addressed by SHA-256 (optionally alongside a plan activation),
  readable via `snapshot.catalog()`.

All errors subclass `EscapementError`: `Refused`, `Capacity`, `Closed`,
`Timeout`, `NotFound`, `Fault`. See the
[Python API reference](../../docs/api.md) for every class, method, and
argument.
