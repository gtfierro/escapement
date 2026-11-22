# Python API

The calls for the basic loop: open an engine, submit requests, run epochs, and
read results. Inspecting and tuning a running engine (history, change feeds,
status, limits, storage) is in [operations](operations.md); writing functions
is in the [function contract](functions.md). For a guided tour, see
[the room mean example](../tutorials/first-soft-sensor.md).

Times are integer UTC nanoseconds. Event-time ranges are half-open,
`start ≤ time < end`.

## Engine

`Engine(path, *, workers=4, ...)` opens a DuckDB file, `":memory:"`, or a
`postgres://` URL ([backends](operations.md#storage-backends)). `workers` is how
many operators may run at once; the other arguments are
[tuning](operations.md#tuning).

One engine owns one database; a second owner is refused. Share one engine
across threads: its calls release the GIL. Use it as a context manager, or call
`close()`.

| Method | Returns | Notes |
| --- | --- | --- |
| `ingest(source, request_id, mutations)` | `Receipt` | durable on return; not yet visible |
| `ingest_many(source, requests)` | a `Receipt` or exception for each | `requests` is a list of `(request_id, mutations)`, written in as few transactions as limits allow |
| `activate(request_id, plan, *, source="admin")` | `Receipt` | `plan` is a `Plan` or its dict form |
| `start()` | `Processor` | runs epochs in the background whenever work is pending |
| `step()` | report, or `None` if idle | runs one epoch yourself instead of `start()` ([reports](operations.md#status-and-reports)) |
| `read_after(receipt, *, timeout=0.0)` | `Snapshot` | waits for `receipt` when you call `step()` yourself |
| `snapshot()` | `Snapshot` | the latest published epoch |
| `plan_at(epoch)` | `dict` or `None` | the immutable plan active at a published epoch; `None` before the first activation; rejects future epochs |

`(source, request_id)` identifies a request for retries. Resending the same
payload returns the original receipt; a different payload raises
`RetryConflictError`.

`ingest_many` returns, in order, what `ingest` would return for each request,
and the exception it would raise in place of raising it: check each result
with `isinstance(result, Receipt)`. A rejected request does not stop the
others. Concurrent `ingest` calls also share transactions, so writers on
several threads pay for fewer commits.

## Processor

Returned by `Engine.start()`. Don't also call `step()`.

| Method | Notes |
| --- | --- |
| `read_after(receipt, *, timeout=30.0)` | waits until `receipt` is published; raises the error that paused the processor |
| `wake()` | run the next epoch now instead of at the next poll |
| `stop(*, drain=True)` | stop; with `drain`, first apply everything accepted |

Function failures are isolated by default. The failed operator and its
downstream consumers retain their last successful outputs; raw data and
independent branches continue publishing. Their entries in `status()["failures"]`
contain `error`, `blocked_by`, and `since_epoch`. A published receipt does not
promise that every derived stream is current.

After repairing the cause, [`retry()`](operations.md#status-and-reports) requests
another attempt, even without new source data. Changed inputs or a corrected
activation also trigger recovery. The branch is rebuilt from current inputs,
including missed deletions. Failure status survives restart.

Database commit failures still pause publication. `isolate_failures=False`
selects the older policy in which any function error aborts the whole epoch.
Stop the processor before reopening the database.

## Snapshot

One published epoch, immutable. It stays readable after the engine closes.

| Member | Returns |
| --- | --- |
| `epoch`, `applied`, `plan` | the epoch, its applied frontier, and the active plan as a dict (or `None`) |
| `failures` | failed and blocked operators at this epoch, keyed by operator ID |
| `value(stream, event_time_ns, *, sample_key=0)` | a number, text, or `None` |
| `query(stream, *, start=None, end=None, limit=10_000, descending=False)` | `list[Reading]` |
| `query_arrow(stream, *, start=None, end=None, limit=10_000, descending=False)` | the same rows as one `pyarrow.RecordBatch`: `event_time_ns`, `sample_key`, `value` (numbers; null on text rows), `text`, `quality`. Built in Rust, for bulk reads |
| `readings(stream=None)` | every reading of one stream, or of every stream |
| `stats(stream)` | `{count, first_ns, last_ns}` without reading rows, or `None` |

## Writes

| Type | Meaning |
| --- | --- |
| `Mutation.put(stream, event_time_ns, value, *, sample_key=0, quality=0)` | insert or replace; `value` is a finite float or a str |
| `Mutation.delete(stream, event_time_ns, *, sample_key=0)` | remove one key; deleting an absent key is a no-op |
| `Mutation.delete_range(stream, *, start=None, end=None)` | remove every reading in `[start, end)`; an omitted bound is unbounded |
| `Receipt(sequence)` | a request's position in the inbox, valid only for this database; rebuild one from a stored sequence to wait on it |
| `Reading` | `stream`, `event_time_ns`, `sample_key`, `value`, `quality`, `revision` |

A request applies its mutations in order and may not repeat a key. `revision`
is the inbox sequence that last changed a source row, or the epoch that last
changed a derived row; an identical write keeps it.

## Declarations

Frozen dataclasses. They only describe; the engine validates on submit.

| Class | Fields |
| --- | --- |
| `Input(stream, role, valid_from=None, valid_to=None, context=None)` | validity `[valid_from, valid_to)`; `None` is unbounded; `context` is a `str → str` map passed to the function |
| `Pointwise()` | one group per timestamp |
| `FixedBucket(width_ns, origin_ns=0)` | `[start, start + width)`, output at start |
| `Rolling(lookback_ns, step_ns, lookahead_ns=0, origin_ns=0)` | `[t − lookback, t + lookahead]`, output at `t` |
| `Native.mean/sum/max/min/count(port)`, `Native.threshold(port, above)` | [native functions](functions.md#native-functions) |
| `Native.cumulative_sum(port, reset=None)`, `Native.integral(port, per_ns, reset=None, max_gap_ns=None)` | [sequential functions](functions.md#sequential-functions); `reset` is a `FixedBucket` |
| `PythonFunction.from_file(path, entrypoint, *, batch=False, sequential=False)` | [Python functions](functions.md#python-functions); [sequential](functions.md#sequential-python-functions) ones receive `context["previous"]` |
| `Operator(id, inputs, outputs, window, function, version="1", parameters={}, as_of={})` | `outputs` maps port → stream; `parameters` are JSON values; `as_of` maps a role to its maximum age in ns ([as-of inputs](../concepts/windows.md#as-of-inputs)) |
| `Plan(id, operators)` | a complete set of operators under an immutable ID |

`(id, version)` names an operator's definition: window, function, outputs,
parameters, and as-of roles. Change any of them under a new version. Inputs may change under the
same version ([definition changes](../concepts/incremental.md#definition-changes)).

A plan is rejected if it has a cycle, two owners for a stream, an output that is
already a source stream, or a reused version with a different definition.

## Errors

| Exception | Base | Raised when |
| --- | --- | --- |
| `ValidationError` | `ValueError` | a request, plan, or function output breaks a contract |
| `RetryConflictError` | `ValueError` | a retry identity is reused with a different payload |
| `PendingError` | `TimeoutError` | `read_after` timed out |
| `CapacityError` | `EngineError` | the inbox is full (retry later), or an epoch exceeds a [limit](operations.md#tuning) |
| `ExecutionError` | `EngineError` | execution cannot complete; ordinary function errors are recorded in `failures` under the default isolation policy |
| `BusyError` | `EngineError` | another epoch is running |
| `ClosedError` | `EngineError` | the engine is closed |

`EngineError` derives from `RuntimeError`.
