# Data model and limits

This page describes implemented types and bounds. The
[concepts chapters](../concepts/model.md) explain their purpose;
[API contracts](api.md) give the operational details.

## Stored identities and declarations

| Type | Fields or structure | Meaning |
| --- | --- | --- |
| `Key` | `stream: String`, `time: i64`, `sample: i64` | Logical observation identity; time is UTC nanoseconds |
| `Value` | `value: f64`, `quality: u32` | Finite numeric data and application-defined quality |
| `Reading` | key, data, material revision | Current source or derived row |
| `Mutation` | `Put` or `Delete` at a key | Last accepted write wins; absent-key deletion is a no-op |
| `Input` | stream, role, `valid_from` (default unbounded), optional `valid_to`, context | One stream an operator reads, over a half-open event-time interval; the core never sees the query that produced it. The role is the name the function sees the stream's rows under; inputs may share it |
| `Operator` | ID/version, inputs, output-port map, window, function, optional parameters | One computation instance with exclusive output-stream ownership; the version names the definition (window, function, outputs, parameters), not the inputs |
| `Plan` | ID, operators | Complete active configuration; plan IDs are immutable |
| `EpochRecord` | epoch, applied frontier, optional `Activation` (plan and digest), `Execution`s | Durable provenance of one epoch, from `epochs` |
| `Execution` | operator, version, groups evaluated, rows changed | One operator's work in an epoch |
| `Receipt` | `sequence: u64` | Durable request acceptance position, scoped to one database |
| `Snapshot` | epoch, applied frontier, plan, stream partitions | Immutable committed relations |
| `Range` | optional start and end (half-open event time), limit, descending | Bounds for `query` and `versions` |
| `Version` | reading, `since_epoch`, optional `until_epoch` | One value of a key and the epochs it was current for |

Source material revisions identify the inbox sequence that last changed the row.
Derived material revisions identify the publication epoch that last changed it.
Semantic no-ops keep their previous revision. These are not one interchangeable
clock or unlimited historical row versions.

## In-memory structures

The snapshot maps stream IDs to ordered stream partitions. Each partition is a
persistent `imbl::OrdMap<(time, sample), Reading>`: cloning is constant time and a
write copies only the path to its key, so candidates and old snapshots share
history. Range reads use the selected stream's ordered keys. An epoch's `Delta`
records the keys it changed, by stream; it drives affected groups and the signed
change list.

The compiled plan is built once per activation. It has an output-stream-to-owner
map, an operator index, each operator's sorted inputs, predecessor counts,
and child lists. The scheduler uses a ready queue, remaining-predecessor counts, and bounded
worker slots. It merges staged predecessor results before scheduling a consumer.
Groups within one operator are evaluated sequentially.

## DuckDB tables

| Table | Role |
| --- | --- |
| `state` | Schema version, committed epoch, applied frontier, next sequence, retry generation |
| `retries_0`, `retries_1` | `(source, request_id)` retry identities with 128-bit payload digests, in two generations |
| `pending` | Payloads of accepted, not yet applied requests; deleted once applied |
| `stream_kinds` | Reserved source/derived identities |
| `plans`, `definitions` | Immutable declaration digests |
| `epochs` | Applied frontier per published epoch |
| `activations` | Every activated plan declaration, by publishing epoch; `epochs` derives its digest |
| `executions` | Operators that invoked their function per epoch, with group and changed-row counts |
| `changes` | Ordered signed full-row changes as typed columns, appended by epoch and ordinal: the complete history of every source and derived stream |
| `versions` (view) | Every version of every reading from `changes`: its row plus `since_epoch` and `until_epoch` (the epoch of the key's next change; NULL while current) |
| `readings` (view) | The current version of every reading: `versions` where `until_epoch` is NULL. Open builds the same rows in memory by replaying `changes` |

Publication only appends, except for deleting applied `pending` payloads.
DuckDB reclaims deleted rows at checkpoint only in tables without an index, so
`pending` has none. Retry identities rotate: once the current generation holds
`retry_window` identities (100,000 by default), the other table is dropped and
becomes current. At least that many recent identities stay deduplicated; an
older request ID is accepted again as a new request. The window must cover
`max_pending_requests`.

The `epochs`, `activations` and `executions` tables back the `epochs` feed.
Row-level lineage is not stored: `explain` recomputes it from `activations` and
`versions`. A reading as of epoch E is the version with `since_epoch <= E` and
`until_epoch` NULL or greater than E; `query` and `explain` use that predicate.
The views can also be queried directly with DuckDB on a copy of the file, or
while no engine owns it.

The authoritative implementation is `src/store.rs`. Schema migrations, feed
retention and archived segments are absent. Without feed retention, `explain`
reaches back to the first epoch.

## Function boundary

Python input columns are `role`, `stream`, `event_time_ns`, `sample_key`, `value`,
`quality`, and serialized metadata `context`. The function receives a frame and
context envelope, and returns a dictionary containing every declared port. Each
port is a complete result frame with this ordered schema:

```python
{"event_time_ns": pl.Int64, "sample_key": pl.Int64,
 "value": pl.Float64, "quality": pl.UInt32}
```

Rows must use the group timestamp and unique sample keys. Empty ports are valid
and retract old output. Missing/extra ports, nulls, nonfinite values, or invalid
keys fail the epoch. The module digest pins bytes, not a fully hermetic Python
dependency environment.

## Default bounds

| Bound | Default | Scope |
| --- | --- | --- |
| Worker slots | 4 | Parallel operator tasks |
| Requests per epoch | 128 | Contiguous accepted prefix |
| Pending requests | 10,000 | Durable accepted-minus-applied backlog |
| Normalized request bytes | 4 MiB | One accepted request |
| Mutations per request | 10,000 | Native mutation request |
| Selected input rows | 1,000,000 | One operator evaluation |
| Output rows | 1,000,000 | One operator evaluation |
| Affected groups | 100,000 | One operator evaluation |
| Python timeout | 30 seconds | One subprocess/group invocation |
| Python output/log file bound | 16 MiB | Each checked worker file; polled and checked after exit |
| Background idle poll | 50 ms | Default Python `Engine.start` and Acquirium wrapper |
| Timing history capacity | 0 | Disabled by default; opt-in count of epoch reports |

The Acquirium wrapper separately caps input batches at 10,000 rows before
last-row-wins normalization. Benchmarks intentionally override several defaults;
their `config.json` records the effective settings. Rust exposes the full `Limits`
structure; the current Python constructor exposes workers, epoch requests, and
pending-request capacity.

There is no hard OS memory limit, native computation timeout, completion-latency
guarantee, or automatic disk retention. Python file bounds may overshoot briefly
between polls. Group-level execution timeouts do not bound a whole epoch.

## Runtime diagnostics

`Processor.status()` includes engine frontiers, running/error state, the last epoch
report, cumulative `stats`, timing-buffer capacity/occupancy, and uptime. Stats
count committed epochs, requests, normalized source mutations, signed changes,
evaluated groups, failed attempts, peak workers, and stage times. `stats.operators`
breaks the work down per operator ID: epochs in which it evaluated a group,
groups, input rows handed to its function, changed output rows, and compute
milliseconds. Each epoch report has the matching `operator_ms` and
`operator_input_rows`. Stats reset with the processor lifetime and are not
persisted.

Set `report_capacity` when starting the driver to retain a bounded timing history.
`take_reports()` drains it; `clock_ns()` has the same monotonic origin as each
report's `completed_ns`. A full buffer evicts its oldest report and increments
`reports_dropped` without blocking computation. The
[benchmark guide](../../benchmarks/README.md#measurements-and-files) defines every
reported timing boundary.
