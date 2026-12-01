# Python API

The `escapement` package (`escapement-db` on PyPI) wraps the Rust engine for
CPython 3.11+. Data moves as Arrow C streams, so PyArrow and Polars pass
without copies.

## Example

[`examples/tanks/`](../examples/tanks/main.py) runs the two-probe tank
example from [Execution](execution.md):

```sh
uv run --project crates/python python examples/tanks/main.py
```

```text
epoch 2: mean 21.0, alarm 0.0
epoch 3: mean 25.0, alarm 0.0
epoch 2 again: mean 21.0, alarm 0.0
```

## Functions

### Per-window mode

A `per_window` function receives `(frame, ctx)` for one window and returns a
`dict[port, pl.DataFrame]` containing **every** declared port:

```python
def mean_temperature(frame, ctx):
    time = pl.Series([ctx["anchor_ns"]], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return {"mean": pl.DataFrame({"time": time, "value": [frame["value"].mean()]})}
```

- **Input `frame`**: columns `role`, `stream`, `time` (UTC ns), `value` (`Float64`), `text` (`String`).
- **Context `ctx`**: `template`, `instance`, `parameters`, `anchor` / `anchor_ns`,
  `body` / `body_ns`, and `inputs` (each a dict of `role`, `stream`, `context`,
  `reads` / `reads_ns`, `covers` / `covers_ns`, and `port` for `own_ports` roles).
  Datetime fields are UTC microsecond-rounded; `*_ns` fields are exact int64 nanoseconds.
- **Output frames**: columns `time` (tz-aware `Datetime`), `value` (`Float64`),
  and optional `text` (`String`). Each row sets **exactly one** of `value` and
  `text`; timestamps must lie in `body`; return an empty frame to retract a port.

### Vectorized mode

A `vectorized` function is called once per run with:
- **`frame`**: columns `instance`, `anchor`, `role`, `stream`, `time`, `value`, `text`.
- **`ctx`**: `template`, `instances` (`{key: {"parameters": ...}}`), `windows`
  (Polars frame: `instance`, `anchor`, `body_start`, `body_end`), `inputs`
  (Polars frame of bound input coverages).
- **Output frames**: same as per-window plus an `instance` (`String`) column.

Each window must be computed solely from its own rows. Templates with
`own_ports` roles always run in `per_window` mode.

## Plans

A plan is a dict (or JSON string) with `templates`, `instances`, and
`bindings`—the same shape `snapshot.plan()` returns:

```python
{
    "id": "tank_mean",
    "annotations": None,
    "definition": {
        "function": {"module": "functions", "name": "mean_temperature",
                     "digest": DIGEST, "mode": "per_window"},
        "window": {"anchors": {"grid": {"origin": 0, "step": MINUTE}}, "body": "bucket"},
        "roles": {"temperature": {"reach": {"span": {"before": 0, "after": 0}},
                                  "reads": "bound", "driving": True}},
        "ports": ["mean"],
        "freshness": "synchronous",
    },
}
```

| Field | Values |
| --- | --- |
| `function.mode` | `"per_window"` or `"vectorized"` |
| `window.anchors` | `{"grid": {"origin", "step"}}` or `{"instant": {}}` |
| `window.body` | `"bucket"` or `"point"` |
| `role.reach` | `{"span": {"before", "after"}}` or `{"latest": {"max_age"}}` (`max_age` may be `None`) |
| `role.reads` | `"bound"` or `{"own_ports": [...]}` |
| `freshness` | `"synchronous"` or `"asynchronous"` |
| `valid_from`, `valid_to` | UTC nanoseconds or `None` (unbounded) |

## Lifecycle

```text
  Engine.open(target)
     ├── activate(id, plan, modules=...)        deploy plan + store module bytes
     ├── publish_catalog(id, bytes, plan=...)   store opaque catalog (+ optional plan)
     ├── write / write_group                    admit readings -> Receipt
     ├── snapshot(epoch | after=receipt)        pin epoch -> read / versions / changes / catalog
     ├── preview / status / epochs / retry / prune
     └── close(drain=True, timeout=None)        stop admission, drain, join workers
```

```python
with Engine.open("plant.duckdb", workers=4) as engine:
    receipt = engine.write("gateway", "batch-17", table)
    snapshot = engine.snapshot(after=receipt, timeout=30)
    frame = pl.DataFrame(snapshot.read(["tank_a.mean"]))
```

Key calls:

- **`Engine.open(target, ...)`**: accepts a DuckDB path or `postgres://` URL.
  Use as a context manager (`drain=True` on clean exit, `drain=False` on exception).
  `history_epochs=N` enables automatic retention pruning after each epoch.
- **`activate(request_id, plan, *, source="admin", modules=())`**: verifies
  each template module's SHA-256 digest and stores its source bytes from
  `modules` (tuples of `(name, digest, file, is_package, source_bytes)`) or
  `module_paths`. Workers load stored bytes, so later edits on disk cannot
  mutate a running plan. Use `preview(plan)` to inspect blast radius first.
- **`write(source, request_id, rows=None, *, deletes=None)`**: accepts any
  Arrow table/batch/stream with columns `stream`, `time`, `number`, `text`
  (both null deletes the key); `deletes` lists `(stream, start, end)` ranges
  applied first.
- **`write_group(source, request_id, rows)` / `acknowledge_group(...)`**:
  admits up to 100,000 rows atomically with a retry identity pinned across log
  compaction until acknowledged.
- **`publish_catalog(request_id, catalog, plan=None, ...)`**: stores opaque
  `bytes` content-addressed by SHA-256 (optionally alongside a plan
  activation), readable via `snapshot.catalog()` and `snapshot.catalog_revision`.
- **`snapshot(epoch=None, *, after=None, timeout=30.0)`**: pins an epoch with
  a retention lease until dropped. Methods: `read`, `extent`, `describe`,
  `plan`, `changed_since`, `versions`, `changes`, `plan_versions`, `catalog`,
  `catalog_revision`, `applied`. Each returned `Batches` stream is single-use
  and keeps the store open until released.
- **`close(drain=True, timeout=None)`**: closes admission first so racing
  requests either drain or raise `Closed`; returns whether threads stopped in
  time.

## Errors

All errors subclass `EscapementError`: `Refused`, `Capacity`, `Closed`,
`Timeout`, `NotFound`, `Fault`. See the [API reference](api.md#errors) for
exact conditions and all `Engine.open` parameters.

## Building the docs

Install `uv`, Node.js, and the Benitoite `bon` CLI. Run `make docs` to check
and render `docs/diagrams/*.bon` and build the book, or `make docs-serve` for
a live preview.

`docs/api.md` is generated from `escapement` docstrings via `make docs-api`
and checked by the binding tests.
