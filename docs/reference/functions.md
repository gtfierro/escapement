# Function contract

The exact interface between the engine and an operator's function. For why
functions work this way, see [operators](../concepts/operators.md#functions-return-complete-results).

## Native functions

Native functions run in the engine process and read only numeric rows; text
readings are ignored. Each writes at most one row per group, at the group's
timestamp, to its one port.

| Declaration | Output per group | With no numeric rows |
| --- | --- | --- |
| `Native.mean(port)` | mean of all rows | no row |
| `Native.mean(port, per_stream=True)` | mean of each stream's mean | no row |
| `Native.sum(port)` | sum | no row |
| `Native.max(port)` / `Native.min(port)` | maximum / minimum | no row |
| `Native.count(port)` | number of rows | no row |
| `Native.threshold(port, above)` | the value, if `> above` | no row |

`threshold` fails the epoch if a group holds more than one number. Use it with
`Pointwise()` on a single stream.

## Python functions

```python
def f(frame: pl.DataFrame, context: dict) -> dict[str, pl.DataFrame]: ...
```

Declare with `PythonFunction.from_file(path, entrypoint)`. The engine records
the file's SHA-256 and checks it on every call, so editing the file requires a
new operator version.

### Input frame

One row per input row of the group:

| Column | Type | Notes |
| --- | --- | --- |
| `role` | String | the input's role |
| `stream` | String | |
| `event_time_ns` | Int64 | |
| `sample_key` | Int64 | |
| `value` | Float64 | null for a text reading |
| `text` | String | null for a numeric reading |
| `quality` | UInt32 | |
| `context` | String | the input's `context` map, as JSON |

A stream listed under two roles contributes each reading once per role.

### Context

| Key | Value |
| --- | --- |
| `window_ns` | the group's timestamp: the event time, bucket start, or rolling grid point |
| `window_start_ns`, `window_end_ns` | the window's extent, half-open |
| `inputs` | the operator's inputs valid in this window, including ones with no rows |
| `inputs[i]["span_start_ns"]`, `["span_end_ns"]` | that input's span inside the window ([partial windows](../concepts/windows.md#partial-windows)) |
| `parameters` | the operator's `parameters` |
| `operator` | the operator declaration |
| `epoch`, `applied_through`, `plan_id` | diagnostics only; a result must not depend on them |

### Output

Return a dict with **every** declared port, each a frame with this schema, in
this order (`escapement.SCHEMA`):

```python
{"event_time_ns": pl.Int64, "sample_key": pl.Int64,
 "value": pl.Float64, "text": pl.String, "quality": pl.UInt32}
```

A numeric function may leave out `text`. Each row must:

- be at the group's timestamp (`context["window_ns"]`),
- have a unique `sample_key` within the port, and
- set exactly one of `value` (finite) and `text`.

An empty frame is valid and retracts the group's previous output. Anything else
listed below fails the epoch.

### Helpers

| Helper | Returns |
| --- | --- |
| `emit(context, value, quality=0)` | one row at the window, number or text; `empty()` if `value` is `None` |
| `empty()` | an empty frame: no output, retracting any old row |
| `emit_windows(frame)` | batch output from `window_ns`, `value`, and optional `text`, `quality` columns |

## Batch functions

By default the function is called once per affected group. With
`PythonFunction.from_file(path, entrypoint, batch=True)` it is called once per
operator per epoch, with every affected group:

- `frame` has an extra `window_ns` column. A row read by several overlapping
  rolling groups appears once per group.
- `context["windows"]` lists each group's context (the per-group keys above),
  including groups with no rows. `operator`, `parameters`, and the diagnostic
  keys sit at the top level.
- The result covers all groups. Each row must be at one of the affected groups'
  timestamps. A group with no rows in the result is retracted.

Batching saves a call and an Arrow file per group, which matters for pointwise
and rolling operators with many affected groups. `batch` is part of the
definition: switching it needs a new version, which rebuilds the operator.

## What fails an epoch

| Cause | Error |
| --- | --- |
| a port missing or extra | `ValidationError` |
| wrong columns or types | `ValidationError` |
| a row off the group timestamp, a duplicate sample key, a non-finite value, both or neither of `value` and `text`, another null | `ValidationError` |
| the function raises, crashes, or exceeds its timeout | `ExecutionError` |
| output or log larger than 16 MiB | `CapacityError` |
| the module's bytes no longer match the digest | `ExecutionError` |

A failed epoch publishes nothing; see [failure and recovery](../concepts/epochs.md#failure-and-recovery).

## Purity

A function's result may depend only on its frame, its inputs' context, and its
parameters. Not allowed: wall-clock reads, randomness, network or live-graph
reads, and state carried between calls. Immutable models and caches that do not
change results may stay loaded in a warm worker. The engine does not sandbox or
verify this. See [Python workers](python-workers.md) for the process model.
