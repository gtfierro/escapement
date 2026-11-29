# Python API

The `escapement` package wraps the engine. It runs on CPython 3.11 and
later. Data goes in and out as Arrow, so PyArrow and Polars objects pass
without copies.

## Example

[`examples/tanks/`](../examples/tanks/main.py) runs the example from
[Execution](execution.md). From the repository root:

```sh
uv run --project crates/python python examples/tanks/main.py
```

```text
epoch 2: mean 21.0, alarm 0.0
epoch 3: mean 25.0, alarm 0.0
epoch 2 again: mean 21.0, alarm 0.0
```

The late reading raised the mean. The alarm was evaluated and did not change.
A snapshot of epoch 2 still reads the old mean.

## Functions

In per-window mode a function receives one window's readings as a Polars
frame, plus a context dictionary. It returns one frame per port:

```python
def mean_temperature(frame, ctx):
    time = pl.Series([ctx["anchor_ns"]]).cast(pl.Datetime("ns", "UTC"))
    return {"mean": pl.DataFrame({"time": time, "value": [frame["value"].mean()]})}
```

The frame has one row per reading the window reads, with columns `role`,
`stream`, `time`, `value` and `text`.

The context contains:

- `instance` and its `parameters`;
- the window's `anchor` and `body`;
- `inputs`: for each input, its `role`, `stream`, binding `context`, the
  interval it `reads`, and the part its binding `covers`.

Times appear both as UTC datetimes and as nanoseconds (`anchor_ns`,
`body_ns`, ...).

Returned times must lie in the window's body. Returning no rows for a port
removes what the window owned on that port.

## Vectorized functions

In `vectorized` mode the function is called once per run. Its frame holds
every window's rows, each tagged with `instance` and `anchor`. It returns
rows tagged with `instance`, and must compute each window from that window's
rows alone. A template that reads its own output is always called per
window.

## Plans

A plan is a dictionary with three lists: `templates`, `instances` and
`bindings`. `snapshot.plan()` returns the same shape. A template names its
function by module, function name, and the SHA-256 digest of the module's
source:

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
| `window.anchors` | `{"grid": {"origin", "step"}}` or `{"instant": {}}` |
| `window.body` | `"bucket"` or `"point"` |
| role `reach` | `{"span": {"before", "after"}}` or `{"latest": {"max_age"}}` |
| role `reads` | `"bound"`, or `{"own_ports": [...]}` to read the template's own output |
| `freshness` | `"synchronous"` or `"asynchronous"` |
| binding `valid_from`, `valid_to` | nanoseconds, or `None` for unbounded |

## Activation

`engine.activate(request_id, plan)` admits a plan. It saves the source of
each named module under its digest. Workers load the saved source even if the
file is later edited, so a running plan never changes under its results.

`engine.preview(plan)` reports the work an activation would cause without
admitting it.

## Writes and reads

```python
with Engine.open("plant.duckdb", workers=4) as engine:
    receipt = engine.write("gateway", "batch-17", table)
    snapshot = engine.snapshot(after=receipt, timeout=30)
    frame = pl.DataFrame(snapshot.read(["tank_a.mean"]))
```

- `Engine.open` takes a DuckDB path or a `postgres://` URL.
- `write(source, request_id, rows, deletes=...)` takes any Arrow table,
  batch or stream with columns `stream`, `time`, `number` and `text`. A row
  with both values null deletes its key. `deletes` is a list of
  `(stream, start, end)` ranges, applied before the rows.
- `snapshot()`, `snapshot(epoch)` and `snapshot(after=receipt)` select an
  epoch. A snapshot offers `read`, `extent`, `describe`, `plan`,
  `changed_since`, `versions`, `changes` and `plan_versions`, and `applied`,
  the sequence of the last request it reflects. Each returned Arrow stream
  can be consumed once.
- `snapshot.read(streams, values="number")` returns only numbers, and
  `values="text"` only text; `limit` counts only those. A name no stream has
  reads as an empty stream.
- `status`, `epochs`, `epochs_of`, `retry` and `prune` report on and manage
  the engine. `Engine.open(..., history_epochs=N)` prunes after each epoch to
  keep the last N.
- `close(drain=True, timeout=None)` returns whether the engine stopped in
  time. A request racing the close is either admitted and drained, or raises
  `Closed`.

The [Python API reference](api.md) documents every class, method and
argument.

## Errors

All errors subclass `EscapementError`: `Refused`, `Capacity`, `Closed`,
`Timeout`, `NotFound` and `Fault`. The [reference](api.md#errors) says when
each is raised, and lists the settings `Engine.open` accepts.

## Building the docs

Install `uv`, Node.js and the Benitoite `bon` CLI. Run `make docs` from the
repository root, or `make docs-serve` for a live preview. Figures are
Benitoite sources in `docs/diagrams/`. The build checks that each one solves
uniquely with no overflowing labels, then renders it into
`docs/_generated/diagrams/`.

The [Python API reference](api.md) is generated from the docstrings of
`escapement` and committed. After changing a docstring or signature, run
`make docs-api`; the binding tests fail while `docs/api.md` is out of date.
