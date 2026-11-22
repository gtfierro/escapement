# Operations

Inspecting and tuning a running engine: previews, history, the change feed,
status, limits, and storage. The basic loop is in the [Python API](api.md);
[storage and history](../concepts/storage.md) explains the ideas.

## Previewing a plan

`engine.preview(plan)` returns what activating `plan` would do, without
accepting it or running a function: each operator's change (`new`,
`redefined`, `rebound`, or `unchanged`) and the groups it would re-evaluate,
and whether that work is `within_limits`. It fails as `activate` would for an
invalid plan. See
[previewing an activation](../concepts/incremental.md#previewing-an-activation).

## History and provenance

| `Engine` method | Returns |
| --- | --- |
| `query(stream, *, start=None, end=None, epoch=None, limit=10_000, descending=False)` | `list[Reading]` as published by `epoch`; the latest by default |
| `query_arrow(...)` | the same arguments, as one `pyarrow.RecordBatch`; see [`Snapshot.query_arrow`](api.md#snapshot) |
| `versions(stream, *, start=None, end=None, limit=10_000)` | `list[Version]`: every value of each key, oldest first |
| `explain(stream, event_time_ns, *, sample_key=0, epoch=None)` | the reading and, if derived, its plan, operator, group, and exact input rows; or `None` |
| `epochs(*, epoch=0, limit=1000)` | the provenance record of each epoch after `epoch` |
| `plan_at(epoch)` | the complete plan active at that published epoch, or `None` before the first activation; available after reopening |
| `epochs_of(sequences)` | the epoch that published each request sequence, or `None` until one has |

A `Version` has the `Reading` fields plus `since_epoch` and `until_epoch`
(`None` while current). An epoch record is
`{epoch, applied_through, activated, executions}`: the plan it activated, if
any, and one `{operator, version, groups, changed_rows}` per operator that ran.

For a retained stale reading, `explain` includes `stale_since_epoch` and uses
the plan and inputs from before the failure. It does not attribute old results
to newer readings or an unsuccessful replacement function.

## Following changes

`engine.changes(*, epoch=0, ordinal=0, limit=1000)` returns the signed rows
published after the exclusive cursor `(epoch, ordinal)`. Each change is
`{epoch, ordinal, weight, row}`: `weight` is `+1` or `−1`, and `row` is a
complete reading. A correction is a `−1` for the old row and a `+1` for the
new. See [following the engine](../concepts/storage.md#following-the-engine).

## Status and reports

`engine.status()` returns the durable frontiers: `epoch`, `accepted`,
`applied`, and `pending_requests`. It also counts, since the engine opened,
`admission_commits`, the transactions that admitted requests, and
`admitted_requests`, the requests they held.

`active_epoch` reports the elapsed time and each operator's phase, group
counts, and last evaluated group while an epoch is running.
`oldest_pending_ms` measures the age of the oldest unpublished request.
It is null when the inbox is empty or its oldest request predates this
engine process.

`failures` maps failed and blocked operator IDs to `error`, `blocked_by`, and
`since_epoch`. These entries are durable and agree with the published snapshot.

`step()` returns a report for the epoch it ran: `epoch`, `applied`, `requests`,
`source_mutations`, `changes`, `peak_workers`, `operator_ms`,
`operator_input_rows`, `executions` (as in an epoch record), and `timings`
(`prepare_ms`, `compute_ms`, `publish_ms`, `total_ms`). The
[benchmark guide](../../benchmarks/README.md#measurements-and-files) defines
each timing.

A `Processor` adds:

| Method | Returns |
| --- | --- |
| `status()` | the table below |
| `retry()` | requests another attempt for failed operators; also resumes after a global publication error |
| `take_reports()` | drains buffered reports; needs `start(report_capacity=n)` |
| `clock_ns()` | the processor's monotonic clock, for correlating reports with outside timings |

| `status()` key | Holds |
| --- | --- |
| `engine` | the frontiers and per-operator `failures`, as `Engine.status()` |
| `running`, `error` | whether it is stepping; the error that paused it |
| `seal`, `seal_error` | DuckDB's sealed epoch, estimated unsealed bytes, and the most recent background seal error |
| `refresh`, `refresh_error` | active cached generation and input epoch, and the most recent background refresh error |
| `refresh_timing` | latest refresh started by this processor, with start, manifest-ready, and admission timestamps on the same monotonic clock as epoch reports |
| `last_report` | the last epoch report |
| `stats` | cumulative counts since start: epochs, requests, mutations, changes, groups, failures, peak workers, stage times, and `operators` per operator ID |
| `report_capacity`, `reports_buffered`, `uptime_ns` | the report buffer and lifetime |

`start(*, interval=0.05, report_capacity=0)` sets the idle poll interval and how
many recent reports to keep; a full buffer drops its oldest. Stats reset when
the processor stops and are not persisted.

Python worker counters are under
[running Python functions](functions.md#diagnostics). `build_info()` returns
the native build's `{version, debug_assertions, arch, os}`.

## Tuning

| Limit | Default | Bounds | Set with |
| --- | --- | --- | --- |
| `workers` | 4 | operators running at once | `Engine(...)` |
| `profile_operator` | `None` | collect phase timings for one independent operator in ordinary epoch reports | `Engine(...)` or Rust `Limits` |
| `isolate_failures` | `True` | retain failed operators' outputs and block only downstream consumers | `Engine(...)` |
| `stage_rebuilds` | `True` | use Parquet staging for eligible operators in file-backed DuckDB | `Engine(...)` or Rust `Limits` |
| `epoch_requests` | 128 | requests per epoch | `Engine(...)` |
| `max_pending_requests` | 10,000 | accepted, unapplied requests | `Engine(...)` |
| `retry_window` | 100,000 | retry identities remembered; must cover `max_pending_requests` | `Engine(...)` |
| `max_request_bytes` | 4 MiB | one normalized request | Rust `Limits` |
| `admission_requests` | 128 | requests admitted in one transaction | Rust `Limits` |
| `admission_bytes` | 16 MiB | request JSON admitted in one transaction; a larger request is admitted alone | Rust `Limits` |
| `max_mutations` | 10,000 | mutations per request | Rust `Limits` |
| `max_input_rows` | 1,000,000 | input rows per operator per epoch | Rust `Limits` |
| `max_output_rows` | 1,000,000 | output rows per operator per epoch | Rust `Limits` |
| `max_groups_per_operator` | 100,000 | affected groups per operator per epoch | Rust `Limits` |

On Linux, Rust callers can set `PythonExecutor::max_worker_address_space`
to cap a worker's virtual address space in bytes. The limit applies to
pooled and fresh workers, including their Python and Arrow imports.
See [Python worker settings](functions.md#running-python-functions) for
the pool's other limits. The engine retains every published version.

## Storage backends

| | DuckDB | PostgreSQL |
| --- | --- | --- |
| Open with | a file path, or `":memory:"` | a `postgres://` or `postgresql://` URL |
| Ownership | a file lock | a session advisory lock on database and schema |
| Schema | the file | the connection's current schema, which must exist |
| Indexes | none | `changes(epoch, ordinal)`, `changes(stream, event_time, sample, epoch, ordinal)`, `epochs(applied)` |
| Unsigned integers | native | `BIGINT` |

Choose a PostgreSQL schema with `search_path`, which keeps several stores in
one database:

```python
Engine("postgres://user@host/plant?options=-csearch_path%3Descapement")
```

PostgreSQL text sorts with collation `"C"`, so results match DuckDB's byte
order. Maintaining indexes makes publishing slower than in DuckDB. Connections
are unencrypted, and a lost connection fails the next call; reopen the engine
to recover.

## Tables

| Table | Holds |
| --- | --- |
| `request_log`, `request_mutations` | DuckDB request headers and typed commands in request and mutation order |
| `derived_versions` | DuckDB derived versions and tombstones newer than the last seal |
| `staged_blocks` | DuckDB published Parquet replacements awaiting a seal |
| `block_directory`, `sealed` | DuckDB's immutable Parquet paths and the epoch they cover |
| `pending`, `changes` | PostgreSQL unapplied requests and signed row changes |
| `retries_0`, `retries_1` | retry identities with payload digests, in two rotating generations |
| `state` | schema version, epoch, applied frontier, next sequence |
| `operator_failures` | failure map changes by epoch, including recovery |
| `cached_states` | effective cached generations and their published input and output epochs |
| `stream_kinds` | which streams are sources and which derived; reserved forever |
| `plans`, `definitions` | digests that keep plan IDs and operator versions immutable |
| `epochs`, `activations`, `executions` | provenance; back the `epochs` feed |

A reading as of epoch E: `since_epoch <= E AND (until_epoch IS NULL OR until_epoch > E)`.

DuckDB file stores retain applied requests and derived versions until the
seal that covers them. PostgreSQL and in-memory DuckDB remove applied
requests at publication. Retry identities rotate independently. When the
current generation reaches `retry_window`, the other is dropped and becomes
current. Once an identity rotates out, the engine accepts it again as a
new request.

Use `engine.query` and `engine.versions` for current and historical reads.
New DuckDB stores use schema version 13. Opening a DuckDB store from an
earlier schema requires the engine version that created it. PostgreSQL
uses schema version 9 and upgrades version 8 on open.

`engine.seal()` on a file-backed DuckDB store returns the epoch sealed.
It writes one fixed UTC-day block per changed stream and day, with
Parquet row groups targeting 4,096 versions. Current reads load the
relevant groups as needed.
A running processor also starts a seal when the estimated size of
unsealed versions, changed keys, and applied requests reaches 512 MiB
or the oldest unsealed publication with such data reaches six hours.
Rust callers can tune these triggers with `Limits::seal_policy`. If a seal
fails, the processor reports the error and retries while live publication
continues.
Keep the database and its adjacent `<database>.blocks` directory together
when moving or backing up a store that uses sealing, staged rebuilds, or
cached refresh. Take the copy while the engine is closed.

## Large plan rebuilds

File-backed DuckDB stages eligible rebuilds by default. On activation,
each new or redefined operator with independent pointwise or fixed windows
can write private Parquet blocks. The normal scheduler installs those
blocks into the candidate before running consumers. An input-only change
to an existing definition uses incremental evaluation.

The epoch publishes the staged blocks and synchronous changes in one
DuckDB transaction. Ordinary failure isolation still applies. Committed
epoch reports include `staged_blocks`, the count of files published by
that epoch. `processor.status()["stats"]["staged_activations"]` counts
epochs with staged blocks since the processor started. Use
`stage_rebuilds=False` to compare with ordinary evaluation.

For staged operators, the group and input-row limits size batches, and
each window must fit the input- and output-row limits. Incremental
consumers use the regular per-operator limits.

## Cached refresh

Set an operator's `cached` field to `Cached { every_ms }` in Rust or
`Cached(every_ms=...)` in Python. File-backed DuckDB supports one cached
operator per plan with independent pointwise or fixed windows. The
processor uses one refresh thread and a separate Python worker pool.
`every_ms` spaces starts of each generation while the engine is running.
`engine.refresh_once()` computes and admits one due run for manual
driving. The next `step()` publishes its request.

A new generation or a material change in one of its inputs makes a full
refresh due. Each run uses a pinned input epoch. The previous publication
serves while it computes, and readers can inspect generation and input
epoch in `snapshot.cached` or `engine.status()["cached"]`. The foreground
epoch publishes the refresh and its synchronous results together. It
retries the same manifest if synchronous evaluation fails.

The first implementation uses the existing row limits for batches and
caps a full cached replacement at `max_output_rows`. An admitted refresh
uses one pending request slot. A completed manifest survives reopen even
if its request has yet to be admitted.
