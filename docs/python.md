# Python API

The `escapement` package (`escapement-db` on PyPI) wraps the Rust engine for
CPython 3.11+. Data moves as Arrow C streams, so PyArrow and Polars pass
without copies.

## Choose an operation

Start with `Engine.open`. Use the engine to change the store and obtain a
snapshot to read it. Reuse that snapshot when comparing several streams
so a concurrent publication cannot split the comparison across epochs.
[Architecture](architecture.md) walks through the choice of snapshot.

| Task | Engine operations |
| --- | --- |
| Submit readings and manage write groups | `write`, `write_group`, `acknowledge_group` |
| Inspect or replace the calculation plan | `preview`, `activate` |
| Publish application metadata or retire an unbound source | `publish_catalog`, `retire` |
| Inspect progress or trace a request | `status`, `epochs`, `epochs_of`, `snapshot` |
| Stop new evaluations temporarily | `pause`, `pauses`, `wait_paused`, `resume` |
| Recover failed calculations | `retry` |
| Revisit selected history with the installed functions | `preview_recompute`, `recompute`, `recomputation`, `wait_recomputation` |
| Coordinate storage maintenance during a bulk load | `begin_import`, `pending_import`, `advance_import` |
| Maintain or copy the store | `flush`, `prune`, `repack`, `backup` |
| Shut down | `close` |

| Question at a snapshot | Snapshot members |
| --- | --- |
| Which publication, requests and evaluation cursor does it cover? | `epoch`, `applied`, `evaluated` |
| What was installed? | `catalog_revision`, `catalog`, `plan` |
| Which streams exist, how current are they and what data do they hold? | `describe`, `extent`, `read` |
| What changed over retained history? | `changed_since`, `versions`, `plan_versions` |

See the [API reference](api.md) for arguments, return types and exceptions.
A receipt's `sequence` identifies its log entry. A read returns `Batches`,
which exposes the Arrow stream protocol through `__arrow_c_stream__`.

## Example

[`examples/tanks/`](../examples/tanks/main.py) runs the two-probe tank
example from [Execution](execution.md):

```sh
uv run --project crates/python python examples/tanks/main.py
```

```text
epoch 5: mean 21.0, alarm 0.0
epoch 7: mean 25.0, alarm 0.0
epoch 5 again: mean 21.0, alarm 0.0
```

## Functions

A function receives `(frame, ctx)` for one window and returns a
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

## Plans

A plan is a dict (or JSON string) with `templates`, `instances`, and
`bindings`—the same shape `snapshot.plan()` returns:

```python
{
    "id": "tank_mean",
    "annotations": None,
    "definition": {
        "function": {"module": "functions", "name": "mean_temperature",
                     "digest": DIGEST},
        "window": {"anchors": {"grid": {"origin": 0, "step": MINUTE}}, "body": "bucket"},
        "roles": {"temperature": {"reach": {"span": {"before": 0, "after": 0}},
                                  "reads": "bound", "driving": True}},
        "ports": ["mean"],
    },
}
```

| Field | Values |
| --- | --- |
| `function.mode` | optional `"per_window"` (omitted on canonical export) |
| `window.anchors` | `{"grid": {"origin", "step"}}` or `{"instant": {}}` |
| `window.body` | `"bucket"` or `"point"` |
| `role.reach` | `{"span": {"before", "after"}}` or `{"latest": {"max_age"}}` (`max_age` may be `None`) |
| `role.reads` | `"bound"` or `{"own_ports": [...]}` |
| `valid_from`, `valid_to` | UTC nanoseconds or `None` (unbounded) |
| instance `active_from`, `active_until` | optional UTC nanoseconds: only windows anchored in `[active_from, active_until)` exist ([windows](windows.md#activity-bounds)); omitted when unbounded, and on canonical export |

## Lifecycle

```text
  Engine.open(target)
     ├── activate(id, plan, modules=...)        deploy plan + store module bytes
     ├── publish_catalog(id, bytes, plan=...)   store opaque catalog (+ optional plan)
     ├── write / write_group                    admit readings -> Receipt
     ├── retire(id, {name: stream_id})          end source streams -> Receipt
     ├── snapshot(epoch | after=receipt)        pin epoch -> read / versions / describe
     ├── preview / status / epochs / retry / prune
     ├── backup(path)                           copy a DuckDB store at one epoch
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
  `workers` sets the live Python pool size. `build_workers` defaults to
  `workers` and sets the size of the separate pool for builds, whose
  processes start as build work arrives.
- **`activate(request_id, plan, *, source="admin", modules=())`**: verifies
  each template module's SHA-256 digest and stores its source bytes from
  `modules` (tuples of `(name, digest, file, is_package, source_bytes)`) or
  `module_paths`. Workers load stored bytes, so later edits on disk cannot
  mutate a running plan. Use `preview(plan)` to inspect blast radius first:
  for each instance it gives every reason it changes, the anchor ranges it
  would calculate and those whose output it would retract, at most how much
  work that is, and, for an instance downstream of a change, the instances
  it reads that change and the windows it may evaluate as a result, counted
  apart ([API reference](api.md), and `docs/execution.md`, "Previews").
  The activation evaluates nothing; its new and redefined instances are
  built in the background, and `snapshot(after=receipt, built=True)` waits
  for them.
- **`write(source, request_id, rows=None, *, deletes=None)`**: accepts any
  Arrow table/batch/stream with columns `stream`, `time`, `number`, `text`
  (both null deletes the key); `deletes` lists `(stream, start, end)` ranges
  applied first.
- **`write_group(source, request_id, rows)` / `acknowledge_group(...)`**:
  admits up to 100,000 rows atomically with a retry identity pinned across log
  compaction until acknowledged.
- **`retire(request_id, streams, *, source="admin")`**: ends the lifetimes
  of source streams. `streams` maps each name to the ID `describe` reported
  for it. Current reads lose the stream and its readings at once; a later
  write starts a new stream. Earlier snapshots keep both until retention
  passes, and maintenance reclaims the storage after that. A derived stream,
  a bound source and a name that no longer has the ID given are refused
  ([Stream identity](model.md#stream-identity)).
- **`publish_catalog(request_id, catalog, plan=None, ...)`**: stores opaque
  `bytes` content-addressed by SHA-256 (optionally alongside a plan
  activation), readable via `snapshot.catalog()` and `snapshot.catalog_revision`.
- **`snapshot(epoch=None, *, after=None, derived=True, built=False, timeout=30.0)`**:
  pins an epoch with a retention lease until dropped. With `after`, waits for
  the first epoch whose derived values reflect the request; `derived=False`
  waits only for the epoch that applied it, and `built=True` also for the
  builds it started, such as an activation's
  ([Failures and builds](freshness.md#builds)). Methods: `read`, `extent`, `describe`,
  `plan`, `changed_since`, `versions`, `plan_versions`, `catalog`,
  `catalog_revision`, `applied`, `evaluated`. Each returned `Batches` stream
  is single-use and keeps the store open until released.
- **`backup(path)`**: copies a DuckDB store into a new file at one published
  epoch, which it returns, while epochs keep publishing; `Engine.open` on the
  copy resumes there. PostgreSQL stores use `pg_dump`
  ([Storage](storage.md#backup)).
- **`close(drain=True, timeout=None)`**: closes admission first so racing
  requests either drain or raise `Closed`; a drain applies them and evaluates
  them live, but does not wait for builds. Returns whether threads stopped
  in time.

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
