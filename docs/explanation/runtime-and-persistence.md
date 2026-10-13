# Runtime and persistence

The [core contract](how-the-engine-works.md) says which state may become visible.
The [dataflow layer](operators-and-dataflow.md) computes that state. This chapter
explains the implementation boundaries that make acceptance, execution,
publication, and recovery work together.

We continue the same correction: B changes from 30 to 10 at event time 2s; the
room mean changes from 25 to 15 at bucket start 0s. The runtime must make those
two replacements visible together.

## One owner coordinates the database

The engine is a Rust library with Python bindings through PyO3. One engine owns a
DuckDB file; callers share that owner across threads. The Acquirium wrapper
normalizes numeric batches and starts a Rust background processor. A caller can
also drive epochs explicitly with `step()`.

```{figure} ../_generated/diagrams/architecture.svg
:name: engine-architecture
:alt: Nested boxes show the Rust runtime enclosing a materialized function, with source readings and a frozen plan in square data boxes, selection and mean operations in rounded gray boxes, and mean 15 in Y. Durable inbox request 3 feeds the candidate state. Input and result cross one heavy commit rule into a DuckDB storage cylinder before the new snapshot and change feed become visible.

The outer box owns acceptance and publication. The inner boxes compute the
candidate result. Follow both input and output arrows into the same transaction:
there is no publication between correcting B and replacing its mean.
```

DuckDB provides local transactions and persists accepted requests, plans, and
the append-only change feed; current rows are the feed's latest change per key,
rebuilt in memory on open. Rust maintains the in-memory relations and schedules
evaluation. DuckDB does not schedule the dataflow or execute its Python functions.

The integrator resolves each selection into stream memberships before
deployment; the core receives the result under the selection's handle and never
runs a query. Queries, ontology inference and detection of metadata changes
belong to the application, which activates new memberships when they change.
The examples resolve Turtle with rdflib; the live example supplies its own
metadata-file watcher. The kernel has no Brick or ASHRAE 223 vocabulary.

## The inbox separates acceptance from completion

A submission is durably recorded before its receipt returns. The retry identity
is `(source, request_id)`. Identical normalized payloads return the original
receipt; a different payload at that identity is rejected. Identities are kept
for a bounded window of recent requests, so a retry must arrive within it.
Source conflicts use the last accepted write in inbox order.

An epoch consumes a bounded contiguous prefix. Submissions can continue while it
computes, within inbox capacity, but those later requests wait for a later epoch.
The active plan and resolved metadata remain frozen during evaluation.

```{figure} ../_generated/diagrams/epoch.svg
:name: epoch-publication
:alt: A timeline has separate lanes for durable requests, private workspace, reader-visible snapshots, and request frontiers. The private lane changes B to 10 and mean to 15 while the reader lane stays at B 30 and mean 25. Only across the vertical commit rule does the reader lane change to epoch 2 and the applied frontier advance from 2 to 3.

Time runs left to right; each horizontal lane follows one kind of state. The
private workspace changes while the reader lane stays at epoch 1. Crossing the
heavy commit rule changes the reader lane and applied frontier together. The
unchanged reading A = 20 is omitted to keep the transition easy to see.
```

Here request #1 activated the plan and #2 contained the initial readings. Epoch 1
applied both, so its applied frontier is 2. Accepting correction request #3 moves
the accepted frontier to 3 while readers still see epoch 1. Epoch 2 applies #3,
publishes B = 10 and mean = 15, and moves the applied frontier to 3. Request
positions count accepted requests; epoch numbers count publications. One epoch
can include several requests.

A query captures an immutable committed snapshot. Its stream partitions are
shared until changed, so an old pinned snapshot stays readable while the engine
builds and publishes a new one. Waiting for a receipt returns a snapshot that
includes it, possibly along with later requests.

## Workers return candidates

Native functions run in Rust. A Python function receives its complete group input
and context through Arrow files in a subprocess. The executor checks the pinned
module digest, validates the returned ports and rows, and enforces per-invocation
time and file bounds.

Workers do not own database connections or publish results. They return candidate
rows to the evaluator. The current implementation starts one Python subprocess
per operator per epoch, which evaluates all of that operator's affected groups;
a persistent worker pool is future work. The subprocess is fault isolation, not a
security sandbox or a fully hermetic dependency environment.

## A single transaction determines recovery

Publication commits source and derived rows, the active plan, signed changes,
the epoch's provenance record, and the applied frontier together. If the process
stops before commit, the old snapshot remains authoritative and the accepted
prefix can run again. After commit, the applied frontier prevents another
application of that prefix.

No authoritative calculation state is hidden inside workers. Reconstructing
committed relations and rerunning pending requests is sufficient for this
recompute-and-diff implementation. It may repeat expensive unfinished work.

A failed function publishes none of its epoch. The background driver pauses until
the caller repairs the artifact or environment and explicitly retries. A queued
replacement plan is not a general repair mechanism: an earlier failed prefix
may block it. Graceful shutdown can drain accepted work, but there is no hard
deadline for interrupting an already-running native function.

## External delivery uses cursor feeds

Two append-only feeds share the epoch cursor. `changes` exposes committed signed
rows; `history` exposes each epoch's provenance in the core's own types: the
applied frontier, any activated plan, and the operators that ran. A consumer, such
as a graph mirror, stores the last epoch it wrote in the same transaction as what
it wrote, and resumes from there. Records are immutable, so a replay rewrites the
same content; the core needs no acknowledgments and serves any number of
consumers. A lagging consumer does not affect the running plan.

Acquirium needs the corresponding durable relay on the ingestion side. Writing
its source store and then this engine in separate calls leaves a crash gap. A
source-store outbox closes that gap; the bridge currently provides the receiving
boundary, not the complete server integration.

## Capacity is a separate concern

Current relations fit in RAM. Applied request payloads and acknowledged provenance
are deleted, and retry identities are kept for a bounded window; the change feed
is not pruned. S3/PostgreSQL tiers, resumable repairs, and independently committing
components are future work. Admission and computation have explicit bounds, but
the idle polling interval is not a completion-latency guarantee.

Use the [reference](../implementation.md) for exact APIs and limits, the
[integration guide](../how-to/acquirium-integration.md) for Acquirium cutover work,
and [load experiments](../../benchmarks/README.md) to measure representative
history, bursts, and Python execution costs.
