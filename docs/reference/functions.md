# Function contract

The exact interface between the engine and an operator's function, and how
Python functions run. For why functions work this way, see [operators](../concepts/operators.md#functions-return-complete-results).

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

### Sequential functions

These build each group's result on the latest earlier group that wrote one,
its state, and need a pointwise or fixed window. See
[sequential operators](../concepts/sequential.md) for how they repair.

| Declaration | Output per group | With no numeric rows |
| --- | --- | --- |
| `Native.cumulative_sum(port, reset=None)` | the previous total, or zero, plus the group's sum | no row |
| `Native.integral(port, per_ns, reset=None, max_gap_ns=None)` | the previous total plus `(v₀ + v) / 2 × (t − t₀) / per_ns`; zero at the first reading | no row |

- **`reset`**, a `FixedBucket(width_ns, origin_ns=0)`, restarts the total at
  each bucket boundary: a group whose previous group lies in an earlier
  bucket starts from zero. Buckets are compared by the groups' timestamps.
- **`integral`** needs `Pointwise()`, and fails the epoch if a group holds more
  than one number. `(t₀, v₀)` is the previous group's reading. A step longer
  than `max_gap_ns` adds nothing. A step across a reset boundary counts in
  the period it ends in, so the period totals add up to the integral without
  a reset.
- **`per_ns`** is the rate's time unit: `3_600_000_000_000` turns a flow per
  hour into a volume.

A sequential function's `GroupInput` carries `previous`: the earlier group's
`group`, `rows` and `outputs`, as `explain` returns them. A Python function is
sequential with `sequential=True` ([sequential Python functions](#sequential-python-functions)).

## Python functions

```python
def f(frame: pl.DataFrame, context: dict) -> dict[str, pl.DataFrame]: ...
```

Declare with `PythonFunction.from_file(path, entrypoint)`. The engine records
the file's SHA-256 (`artifact_digest(code)` computes it) and checks it on every
call, so editing the file requires a new operator version.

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

A stream listed under two roles contributes each reading once per role. An
[as-of role](../concepts/windows.md#as-of-inputs) contributes each input's
latest reading at or before the group's timestamp, at its own `event_time_ns`.

### Context

| Key | Value |
| --- | --- |
| `window_ns` | the group's timestamp: the event time, bucket start, or rolling grid point |
| `window_start_ns`, `window_end_ns` | the window's extent, half-open |
| `inputs` | the operator's inputs valid in this window, including ones with no rows |
| `inputs[i]["span_start_ns"]`, `["span_end_ns"]` | that input's span inside the window ([partial windows](../concepts/windows.md#partial-windows)) |
| `parameters` | the operator's `parameters` |
| `previous` | a sequential function's state ([below](#sequential-python-functions)); absent otherwise and for the first window |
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
| `previous_value(context, port, default=None)` | the number or text the previous window wrote on `port`, its last row; `default` for the first window |
| `previous_outputs(context, port)` | the previous window's rows on `port`, as an output frame |
| `previous_rows(context)` | the previous window's input rows, as an input frame without `context` |
| `same_period(context, width_ns, origin_ns=0)` | whether the previous window lies in this window's reset period; false for the first window |

## Batch functions

By default the function is called once per affected group. With
`PythonFunction.from_file(path, entrypoint, batch=True)` it is called once per
batch of affected groups. Each group's result must be independent of which
other groups share its batch.

- `frame` has an extra `window_ns` column. A row read by several overlapping
  rolling groups appears once per group.
- `context["windows"]` lists each group's context (the per-group keys above),
  including groups with no rows. `operator`, `parameters`, and the diagnostic
  keys sit at the top level.
- The result covers the groups in this batch. Each row must be at one of those groups'
  timestamps. A group with no rows in the result is retracted.

Batching saves a call and an Arrow file per group, which matters for pointwise
and rolling operators with many affected groups. `batch` is part of the
definition: switching it needs a new version, which rebuilds the operator.

## Sequential Python functions

With `PythonFunction.from_file(path, entrypoint, sequential=True)` the function
is called once per group, in event-time order, and `context["previous"]` holds
the latest earlier group that wrote outputs:

| Key | Value |
| --- | --- |
| `window_ns` | that group's timestamp |
| `rows` | its input rows, each with `role`, `stream`, `event_time_ns`, `sample_key`, `value`, `text`, `quality` |
| `outputs` | its output rows by port, each with `event_time_ns`, `sample_key`, `value`, `text`, `quality` |

Write everything the next group needs as outputs, using a text port for state
that is not a reading, such as a model's covariance as JSON. A group that
writes nothing is skipped: the next group sees the one before it. Sequential
functions need a pointwise or fixed window and cannot be declared `batch`:
the engine already sends their windows to the worker in runs, and the worker
calls the function once per window. `sequential` is part of the definition,
and is omitted when false. See
[sequential operators](../concepts/sequential.md#python-sequential-functions).

## What fails an epoch

| Cause | Error |
| --- | --- |
| a port missing or extra | `ValidationError` |
| `batch` and `sequential` together, or `sequential` with a rolling window | `ValidationError` at activation |
| wrong columns or types | `ValidationError` |
| a row off the group timestamp, a duplicate sample key, a non-finite value, both or neither of `value` and `text`, another null | `ValidationError` |
| the function raises, crashes, or exceeds its timeout | `ExecutionError` |
| output or log larger than 16 MiB | `CapacityError` |
| the module's bytes no longer match the digest | `ExecutionError` |

A failed epoch publishes nothing; see [failure and recovery](../concepts/epochs.md#failure-and-recovery).

## Purity

A function's result may depend only on its frame, its inputs' context, and its
parameters. Not allowed: wall-clock reads, randomness, network or live-graph
reads, and state carried between calls other than a sequential function's `previous`. Immutable models and caches that do not
change results may stay loaded in a warm worker. The engine does not sandbox or
verify this.

## Running Python functions

### Process model

- Python functions run in **worker processes**, not in the engine's
  interpreter.
- In each epoch, an operator with affected groups leases one worker and
  evaluates all its groups there, one after another.
- Workers stay warm. A worker loads one module (identified by SHA-256) once
  and serves later jobs for any entry point in it.
- Independent operators lease separate workers, so they run in parallel.
- Each worker runs one job at a time. Rows travel as Arrow files; control
  messages as JSON lines.

Workers are trusted code, not a sandbox.

### Configuration

| `Engine(...)` argument | Default | Meaning |
| --- | --- | --- |
| `python_pool_size` | `workers` | resident processes across all modules; `0` starts a fresh process per job |
| `python_max_worker_jobs` | 10,000 | jobs before a worker is replaced |
| `python_max_worker_age` | 1800 s | age before an idle worker is replaced |
| `python` | current interpreter | interpreter workers run |

Fixed in Python, configurable in Rust's `PythonExecutor`:

| Setting | Default |
| --- | --- |
| `timeout` | 30 s per group, including waiting for a slot and starting a worker; a batch call gets 30 s × its groups |
| `max_output_bytes` | 16 MiB per output or log file |

The pool grows on demand to its bound and does not prelaunch. When it is full
and a different module needs a slot, an idle worker is evicted. A busy worker is
never interrupted for age.

### Identity

- Every job re-reads the module and checks its digest, even on a warm worker.
- A worker serves one module digest and one interpreter. Versions never share a
  process.
- Only the module file is pinned. Helper modules, installed packages, and model
  files come from the shared environment. Treat it as immutable while running,
  and restart the engine after changing it.

### Failure

A timeout, crash, malformed reply, or oversized output kills the worker (and,
on Unix, its process group) and fails the epoch. Any failed epoch also resets
the idle pool, so a retry starts on fresh processes. The scheduler lets
outstanding jobs finish before resetting.

Closing the engine kills idle workers. A running `Processor` keeps the engine
alive until it is stopped.

### Diagnostics

`engine.python_worker_stats()` returns process-local counters. They are not a
work ledger and reset when the engine reopens.

| Key | Meaning |
| --- | --- |
| `spawned`, `reused`, `discarded` | workers started, warm leases, workers retired |
| `failures`, `resets` | failed jobs, pool resets |
| `resident`, `idle`, `active`, `peak_active` | slots in use; `active = resident − idle` is occupancy, not CPU |
| `queued`, `peak_queued`, `oldest_queue_age_ms`, `queue_timeouts` | jobs waiting for a slot |
| `telemetry` | histograms of the job phases below |
| `workers` | each live worker: PID, module, state, age, jobs, last job |
| `rss_bytes`, `rss_sampled_bytes`, `rss_complete`, `rss_peak_observed_bytes` | sampled resident memory |

Job phases in `telemetry`:

| Phase | Covers |
| --- | --- |
| `prepare` | reading and hashing the module, building the Arrow input |
| `queue_wait` | waiting for a lease |
| `cold_start` | starting a process, imports, and the handshake |
| `execution` | from lease to validated result |
| `cold_service`, `warm_service` | prepare + execution, split by whether the job started a worker |
| `total` | service + queue wait + cold start |

`p50_upper_ms` and `p95_upper_ms` are histogram bucket bounds, not exact
percentiles. Memory is sampled when stats are requested, counts shared pages in
every process, and excludes a worker's children; treat it as an estimate.
