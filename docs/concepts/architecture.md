# Architecture and data flow

Escapement maintains streams derived from other streams. A host application
such as Acquirium supplies the plan and submits edits to source data. This
chapter follows one edit through a file-backed DuckDB engine. Thermometer B
corrects its reading at 2 s from 30 to 10. Thermometer A still reads 20.
The room mean at 0 s changes from 25 in epoch 1 to 15 in epoch 2.

## System boundary

The **host** calls Escapement through the Rust or Python API. The **store**
writes requests and publications. The **epoch driver** selects work, the
**scheduler** determines which operators can run, and the **executor** runs
their functions. Those roles run in the host process. A custom Python
function runs in a separate worker process. The DuckDB file and any Parquet
blocks hold the durable data.

```{figure} ../_generated/diagrams/embedded-architecture.svg
:label: fig-embedded-architecture
:alt: The host application calls Escapement in the same process. Escapement writes durable data to DuckDB and Parquet and dispatches custom functions to separate Python workers.

Process and storage boundaries. A native operator runs inside the host process.
```

The [execution overview](epochs.md#how-the-components-work-together) follows
one request across these boundaries. The figures below show the records and
working state at each step. Dark headers identify durable objects, green
boxes show data in memory, and rounded blue boxes show executing code.

## Admission

The gateway calls `ingest()` with its source name, a request ID, and a list
of mutations. The store assigns a **sequence number** in admission order.
DuckDB's `request_log` holds one header per request. Its
`request_mutations` table holds one typed row per mutation, joined to
the header by sequence number. The ordinal preserves mutation order
within the request. A plan activation puts the plan in its header.

```{figure} ../_generated/diagrams/duckdb-inbox-records.svg
:label: fig-duckdb-inbox-records
:alt: Request headers 1, 2, and 3 are stored in request_log. Header 1 records the plan activation, header 2 has two initial puts in request_mutations, and header 3 has one put that changes B to 10.

Selected DuckDB columns. The highlighted sequence ties the correction's header to its mutation row. Stream names and times are abbreviated.
```

The header and mutations commit together before the receipt is returned.
A retry with the same retained identity and payload returns the original
receipt. Applied requests stay in the file until a seal covers them.
[Inbox limits and retries](inbox.md) describes the caller contract.

## Epoch selection and concurrent writes

**Accepted** is the highest durable request sequence. **Applied** is the
highest sequence in a published epoch. An epoch takes a fixed prefix of the
pending sequence range and starts from the latest published snapshot. A
**candidate** is its private working state. Its stream index shares
unchanged data with the previous snapshot.

Here the driver takes request 3. The gateway then admits request 4, a newer
correction to the same reading. The driver computes epoch 2 without
holding the store lock, so request 4 can receive a receipt while the
dashboard still reads epoch 1.

```{figure} ../_generated/diagrams/epoch-frontiers.svg
:label: fig-epoch-frontiers
:alt: After receipt 3, accepted is 3 and applied is 2. When receipt 4 arrives, epoch 2 is processing request 3, applied remains 2, and readers see mean 25. After epoch 2 commits, applied is 3 and a fresh snapshot reads mean 15.

Read left to right. Receipt 4 advances acceptance during computation. Publication advances application through request 3.
```

## Incremental scheduling

A reading key consists of a stream, event time, and sample key. Request 3
changes the key `(B, 2 s, 0)`. The scheduler maps that change to the room
mean's fixed window `[0 s, 10 s)`. It prepares **the whole input group**
from the candidate, including A's unchanged reading. The window starting
at 10 s receives no work in this epoch.

```{figure} ../_generated/diagrams/changed-key-to-window.svg
:label: fig-changed-key-to-window
:alt: The update to B at 2 seconds selects the first ten-second window. For that window the candidate has A equal to 20 and B equal to 10. The adjacent window at 10 seconds is unaffected.

The changed key selects the work. The input group contains both of the window's readings.
```

### Operators that read derived streams

Extend the plan with a second room, an alarm, and a building mean. Room A
is the original room. Its alarm consumes that room's mean and emits a row
above 24. Room B's inputs C and D stay at 18 and 22, so its existing mean
is 20. The building operator averages the two room means at the same
window timestamp.

```{figure} ../_generated/diagrams/dataflow-fork-join.svg
:label: fig-dataflow-fork-join
:alt: Room A recomputes its mean to 15. Its alarm consumes 15 and removes the alarm. The building operator consumes the new 15 from room A and the retained 20 from room B to produce 17.5. The changes publish together.

Room A's mean feeds two consumers. The building operator reads both room means, including the unchanged one.
```

One operator owns each derived stream. The scheduler tracks how many
predecessors remain for each operator and can dispatch independent ready
operators in parallel. A predecessor with no affected groups supplies
its existing rows. When a result changes, the scheduler updates the
candidate and passes the changed keys downstream. Consumers read the
candidate's updated rows. Equal results stop propagation along that edge.

## Function execution

The scheduler constructs each group with its rows, window bounds, and
declared inputs. The executor calls a built-in function in memory. For
Python it writes the rows to temporary Arrow IPC files and metadata to
context files, then dispatches the job to a worker. The worker writes
its output rows by port. The Rust executor reads the files and checks
the output schema and declared ports before it returns the results to
the scheduler.

```{figure} ../_generated/diagrams/executor-process-boundary.svg
:label: fig-executor-process-boundary
:alt: The scheduler's group enters the host process paths for native and Python functions. The Python path passes files to a worker process and validates returned files. Both paths return output rows to the scheduler.

Both paths feed the same candidate. The worker has the supplied group and produces rows for the engine to apply.
```

## Publication

In the original one-operator plan, evaluation changes two keys, B and the
room mean. The driver compares them against the previous snapshot. In
one transaction the store appends the mean's new version, appends an
epoch record, and advances the current epoch and applied sequence. The
source put is already durable in `request_mutations`. Its visibility
advances with the applied sequence.

```{figure} ../_generated/diagrams/epoch-commit-records.svg
:label: fig-epoch-commit-records
:alt: Publication sets state epoch to 2 and applied to 3, appends epoch 2 with applied 3 and a room mean version of 15, and enables fresh epoch 2 snapshots. A pinned epoch 1 snapshot still has a mean of 25.

Selected rows after commit. Request 4 remains pending, so the next sequence is already 5 while applied is 3.
```

After the commit, the store installs the new snapshot in memory. A reader
holding epoch 1 can still read 25. A fresh snapshot reads B = 10 and mean =
15 together. The change feed exposes the mean replacement as a retraction
of 25 and an insertion of 15. DuckDB stores the final derived version for
that key at epoch 2.

## Sealed history and restart

A **seal** takes a snapshot of published history, writes Parquet blocks by
stream and UTC day, and commits their file references in the DuckDB block
catalog. The catalog update and the trimming of covered log rows share a
transaction. The [seal figure](storage.md#sealing) shows that cut at epoch 2.

Now apply request 4, which changes B at 2 s to 14, after the seal.
Epoch 3 computes a mean of 17. The snapshot's per-stream index points
to a sealed base for that day and an in-memory **overlay**. Look up the
key in the overlay first. If it has no entry, read the relevant Parquet
row group. Either path selects the version visible at the query's epoch.

```{figure} ../_generated/diagrams/sealed-day-lookup.svg
:label: fig-sealed-day-lookup
:alt: The room mean's sealed UTC-day block has values 25 and 15 at epochs 1 and 2. The overlay holds all three versions of the changed key, including the new epoch 3 value 17. A lookup checks the overlay first.

The overlay supplies the full history for the changed key. Earlier versions can share storage with the decoded base.
```

On restart after epoch 3, the store loads block references from the
catalog. It replays request 4 as a source change and the stored mean of
17 as a derived change. These records restore the publication without
invoking operators. Requests beyond the published frontier stay in the
inbox for the driver to process.

```{figure} ../_generated/diagrams/duckdb-replay-tail.svg
:label: fig-duckdb-replay-tail
:alt: With epoch 2 sealed and epoch 3 published, reopening reads the block catalog for Parquet history and restores request 4 and the stored derived mean from the DuckDB logs. Together they restore the epoch 3 snapshot.

Reopening combines the catalog through epoch 2 with the source and derived rows from epoch 3.
```

```{figure} ../_generated/diagrams/publication-crash-cuts.svg
:label: fig-publication-crash-cuts
:alt: A crash immediately after receipts 3 and 4 restores epoch 1 with both requests pending. A crash after epoch 2 commits or its seal commits restores epoch 2 with only request 4 pending.

Three restart points in the request 3 example, before epoch 3 has published.
```

See [storage and history](storage.md) for the query interfaces and
[repository map](../design/repository-map.md) for the implementation entry
points.
