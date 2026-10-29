# Python API

Every public name in `escapement`. Times are integer UTC nanoseconds. Event-time
ranges are half-open, `start ≤ time < end`. For a guided tour, see
[using the engine](../guide/using-the-engine.md); for Rust and the command-line
driver, see [Rust and CLI](rust-and-cli.md).

## Engine

```python
Engine(path, *, python=None, workers=4, python_pool_size=None,
       python_max_worker_jobs=10_000, python_max_worker_age=1800.0,
       epoch_requests=128, max_pending_requests=10_000, retry_window=100_000)
```

| Argument | Meaning |
| --- | --- |
| `path` | a DuckDB file, `":memory:"`, or a `postgres://` URL ([backends](data-model.md#storage-backends)) |
| `python` | interpreter for Python workers; default: the current one |
| `workers` | operators that may run at once |
| `python_pool_size`, `python_max_worker_*` | the worker pool ([Python workers](python-workers.md)) |
| `epoch_requests` | most requests one epoch applies |
| `max_pending_requests` | most accepted-but-unapplied requests |
| `retry_window` | retry identities remembered, at least |

One engine owns one database; a second owner is refused. Share one engine
across threads: its calls release the GIL. Use it as a context manager, or call
`close()`. Snapshots stay readable after close.

### Submit

| Method | Returns | Notes |
| --- | --- | --- |
| `ingest(source, request_id, mutations)` | `Receipt` | durable on return; not yet visible |
| `activate(request_id, plan, *, source="admin")` | `Receipt` | `plan` is a `Plan` or its dict form |
| `preview(plan)` | dict | what activating would do; runs nothing ([previewing](../concepts/incremental.md#previewing-an-activation)) |

`(source, request_id)` is the retry identity. The same payload returns the
original receipt; a different one raises `RetryConflictError`.

### Drive

| Method | Returns | Notes |
| --- | --- | --- |
| `step()` | report dict, or `None` if idle | runs one epoch |
| `start(*, interval=0.05, report_capacity=0)` | `Processor` | background driver; don't also call `step()` |

A report holds `epoch`, `applied`, `requests`, `source_mutations`, `changes`,
`peak_workers`, `timings` (`prepare_ms`, `compute_ms`, `publish_ms`,
`total_ms`), `operator_ms`, `operator_input_rows`, and `executions`: one
`{operator, version, groups, changed_rows}` per operator.

### Read

| Method | Returns | Notes |
| --- | --- | --- |
| `snapshot()` | `Snapshot` | the latest published epoch |
| `read_after(receipt, *, timeout=0.0)` | `Snapshot` | waits until `receipt` is applied; never runs an epoch |
| `status()` | dict | `epoch`, `accepted`, `applied`, `pending_requests` |
| `query(stream, *, start, end, epoch=None, limit=10_000, descending=False)` | `list[Reading]` | as published by `epoch`; latest by default |
| `versions(stream, *, start, end, limit=10_000)` | `list[Version]` | every value of each key, oldest first |
| `explain(stream, event_time_ns, *, sample_key=0, epoch=None)` | dict or `None` | the reading and, if derived, its plan, operator, group, and exact input rows |

### Follow

| Method | Returns | Notes |
| --- | --- | --- |
| `changes(*, epoch=0, ordinal=0, limit=1000)` | list of dicts | signed rows after the exclusive cursor `(epoch, ordinal)` |
| `epochs(*, epoch=0, limit=1000)` | list of dicts | provenance records after `epoch` |
| `epochs_of(sequences)` | `list[int \| None]` | the epoch that published each request sequence; `None` until one has |
| `python_worker_stats()` | dict | process-local pool counters ([diagnostics](python-workers.md#diagnostics)) |

Each change is `{epoch, ordinal, weight, row}`, where `weight` is `+1` or `−1`
and `row` is a complete reading. Each epoch record is
`{epoch, applied_through, activated, executions}`.

## Processor

Returned by `Engine.start()`. A background thread that steps whenever work is
pending.

| Method | Notes |
| --- | --- |
| `read_after(receipt, *, timeout=30.0)` | waits for publication; raises the processor's error if it paused |
| `wake()` | skip the idle poll after a submit |
| `status()` | frontiers, `running`, `error`, `last_report`, cumulative `stats` ([diagnostics](data-model.md#diagnostics)) |
| `retry()` | resume after a failed epoch |
| `stop(*, drain=True)` | stop; with `drain`, first apply everything accepted |
| `take_reports()`, `clock_ns()` | drain buffered reports (needs `report_capacity`) |

A failed epoch pauses the processor until `retry()`. Stop and release it before
reopening the database.

## Snapshot

One published epoch, immutable.

| Member | Returns |
| --- | --- |
| `epoch`, `applied` | the epoch and its applied frontier |
| `plan` | the active plan as a dict, or `None` |
| `value(stream, event_time_ns, *, sample_key=0)` | a number, text, or `None` |
| `query(stream, *, start, end, limit=10_000, descending=False)` | `list[Reading]` |
| `readings(stream=None)` | all readings, of one stream or every stream |
| `stats(stream)` | `{count, first_ns, last_ns}` without reading rows, or `None` |

## Values

| Type | Members |
| --- | --- |
| `Mutation.put(stream, event_time_ns, value, *, sample_key=0, quality=0)` | insert or replace; `value` is a finite float or a str |
| `Mutation.delete(stream, event_time_ns, *, sample_key=0)` | remove; deleting an absent key is a no-op |
| `Mutation.delete_range(stream, *, start=None, end=None)` | remove every reading with event time in `[start, end)`; an omitted bound is unbounded |
| `Receipt(sequence)` | `sequence`: position in the inbox, valid only for this database; build one from a stored sequence to `read_after` it |
| `Reading` | `stream`, `event_time_ns`, `sample_key`, `value`, `quality`, `revision` |
| `Version` | the `Reading` fields plus `since_epoch` and `until_epoch` (`None` while current) |

A request may not repeat a key. `revision` is the inbox sequence that last
changed a source row, or the epoch that last changed a derived row; an
identical write keeps it.

## Declarations

Frozen dataclasses. They only describe; the engine validates on submit.

| Class | Fields |
| --- | --- |
| `Input(stream, role, valid_from=None, valid_to=None, context=None)` | validity `[valid_from, valid_to)`; `None` is unbounded; `context` is a `str → str` map passed to the function |
| `Pointwise()` | one group per timestamp |
| `FixedBucket(width_ns, origin_ns=0)` | `[start, start + width)`, output at start |
| `Rolling(lookback_ns, step_ns, lookahead_ns=0, origin_ns=0)` | `[t − lookback, t + lookahead]`, output at `t` |
| `Native.mean/sum/max/min/count(port)`, `Native.threshold(port, above)` | [native functions](functions.md#native-functions) |
| `PythonFunction.from_file(path, entrypoint, *, batch=False)` | pins the file's SHA-256 ([Python functions](functions.md#python-functions)) |
| `Operator(id, inputs, outputs, window, function, version="1", parameters={})` | `outputs` maps port → stream; `parameters` are JSON values |
| `Plan(id, operators)` | a complete set of operators under an immutable ID |

`(id, version)` names an operator's definition: window, function, outputs, and
parameters. Change any of them under a new version. Inputs may change under the
same version ([definition changes](../concepts/incremental.md#definition-changes)).

A plan is rejected if it has a cycle, two owners for a stream, an output that is
already a source stream, or a reused version with a different definition.

## Errors

| Exception | Base | Raised when |
| --- | --- | --- |
| `ValidationError` | `ValueError` | a request, plan, or function output breaks a contract |
| `RetryConflictError` | `ValueError` | a retry identity is reused with a different payload |
| `PendingError` | `TimeoutError` | `read_after` timed out |
| `CapacityError` | `EngineError` | the inbox is full (retry later), or an epoch exceeds a row or group limit |
| `ExecutionError` | `EngineError` | a function failed; the epoch published nothing |
| `BusyError` | `EngineError` | another epoch is running |
| `ClosedError` | `EngineError` | the engine is closed |

`EngineError` derives from `RuntimeError`.

## Helpers

| Name | Returns |
| --- | --- |
| `SCHEMA`, `emit`, `empty`, `emit_windows` | output helpers for Python functions ([helpers](functions.md#helpers)) |
| `artifact_digest(code)` | the SHA-256 a `PythonFunction` pins |
| `build_info()` | `{version, debug_assertions, arch, os}` of the native build |
