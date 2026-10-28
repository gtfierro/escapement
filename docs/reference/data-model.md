# Data model and limits

Stored types, database tables, storage backends, default limits, and runtime
diagnostics. [Storage and history](../concepts/storage.md) explains how they
fit together.

## Core types

The Rust names; Python exposes the same shapes ([Python API](api.md)).

| Type | Fields | Meaning |
| --- | --- | --- |
| `Key` | `stream`, `time: i64`, `sample: i64` | one observation's identity |
| `Value` | a finite `f64` or text, `quality: u32` | what a key holds |
| `Reading` | key, value, `revision` | a current row |
| `Mutation` | `Put` or `Delete` at a key | a source write |
| `Input` | stream, role, `valid_from`, `valid_to`, context | one stream an operator reads |
| `Operator` | ID, version, inputs, outputs, window, function, parameters | one computation |
| `Plan` | ID, operators | the complete active configuration |
| `Receipt` | `sequence: u64` | a request's inbox position |
| `Snapshot` | epoch, applied frontier, plan, streams | one published epoch |
| `Version` | reading, `since_epoch`, `until_epoch` | one value of a key over epochs |
| `EpochRecord` | epoch, applied frontier, activation, executions | one epoch's provenance |
| `Execution` | operator, version, groups, changed rows | one operator's work in an epoch |

The authoritative definitions are in `src/model.rs`.

## Tables

| Table | Holds |
| --- | --- |
| `changes` | every signed row ever published, by `(epoch, ordinal)`: the only table of readings |
| `versions` (view) | each value of each key with `since_epoch` and `until_epoch` (`NULL` while current) |
| `readings` (view) | `versions` where `until_epoch IS NULL` |
| `pending` | accepted, unapplied request payloads; deleted when applied |
| `retries_0`, `retries_1` | retry identities with payload digests, in two rotating generations |
| `state` | schema version, epoch, applied frontier, next sequence |
| `stream_kinds` | which streams are sources and which derived; reserved forever |
| `plans`, `definitions` | digests that keep plan IDs and operator versions immutable |
| `epochs`, `activations`, `executions` | provenance; back the `epochs` feed |

A reading as of epoch E: `since_epoch <= E AND (until_epoch IS NULL OR until_epoch > E)`.

Publishing only appends, except for deleting applied `pending` rows. Retry
identities rotate: when the current generation reaches `retry_window`, the other
is dropped and becomes current. An identity older than that is accepted again
as a new request, so `retry_window` must cover `max_pending_requests`.

The views can be queried directly with DuckDB on a copy of the file, or while no
engine owns it. There are no schema migrations yet.

## Storage backends

| | DuckDB | PostgreSQL |
| --- | --- | --- |
| Open with | a file path, or `":memory:"` | a `postgres://` or `postgresql://` URL |
| Ownership | a file lock | a session advisory lock on database and schema |
| Schema | the file | the connection's current schema, which must exist |
| Indexes | none | `changes(epoch, ordinal)`; `changes(stream, event_time, sample, epoch, ordinal)` |
| Unsigned integers | native | `BIGINT` |

Choose a PostgreSQL schema with `search_path`, which keeps several stores in
one database:

```python
Engine("postgres://user@host/plant?options=-csearch_path%3Descapement")
```

PostgreSQL notes:

- The client is built with the `postgres` cargo feature, which the Python wheel
  enables.
- Text sorts with collation `"C"`, so results match DuckDB's byte order.
- Maintaining indexes makes publishing slower than in DuckDB.
- Connections are unencrypted. A lost connection fails the next call; reopen the
  engine to recover.

## Limits

| Limit | Default | Bounds | Python argument |
| --- | --- | --- | --- |
| `workers` | 4 | operators running at once | yes |
| `epoch_requests` | 128 | requests per epoch | yes |
| `max_pending_requests` | 10,000 | accepted, unapplied requests | yes |
| `retry_window` | 100,000 | retry identities remembered | yes |
| `max_request_bytes` | 4 MiB | one normalized request | Rust only |
| `max_mutations` | 10,000 | mutations per request | Rust only |
| `max_input_rows` | 1,000,000 | input rows per operator per epoch | Rust only |
| `max_output_rows` | 1,000,000 | output rows per operator per epoch | Rust only |
| `max_groups_per_operator` | 100,000 | affected groups per operator per epoch | Rust only |

Python worker limits (timeout, output size, pool) are in
[Python workers](python-workers.md#configuration).

Not limited: process memory, CPU, native function time, total epoch time, and
disk use. History is never pruned.

## Diagnostics

`Processor.status()` returns:

| Key | Holds |
| --- | --- |
| `engine` | frontiers, as `Engine.status()` |
| `running`, `error` | whether it is stepping; the error that paused it |
| `last_report` | the last epoch report ([step](api.md#drive)) |
| `stats` | cumulative counts since start: epochs, requests, mutations, changes, groups, failures, peak workers, stage times, and `operators` per operator ID |
| `report_capacity`, `reports_buffered`, `uptime_ns` | the report buffer and lifetime |

Stats reset when the processor stops and are not persisted. Pass
`report_capacity` to `start()` to keep recent reports; `take_reports()` drains
them, and a full buffer drops its oldest. The
[benchmark guide](../../benchmarks/README.md#measurements-and-files) defines
each timing.
