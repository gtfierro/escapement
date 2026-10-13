# Integrate a numeric soft sensor with Acquirium

Use this guide when you have a deterministic numeric computation to port. The
bridge exists; Acquirium's server has not been switched to this backend. Exact
column, identity, deployment, and query contracts are in the
[bridge reference](../reference/acquirium.md).

## Declare the computation

Separate pure numeric calculation from network calls, notifications, registration,
and mutable model state. Define explicit input roles, a pointwise or fixed-bucket
window, stable output stream references, and a versioned function. Each output
stream must have one owner.

Resolve inputs with Acquirium's graph tooling. Convert the resolved results into
`stream`, `group`, and `role` columns, then call `inputs_from_frame`, which
returns each group's input list. Use the
canonical external `ref_uri` as each stream ID. A point/property URI is not
necessarily its storage reference.

Choose input validity before deployment. Preserve old intervals for
prospective changes; edit past intervals when you intend to repair history. Build
one complete plan containing all operators that should remain active.

## Open one shared processor

```python
from escapement.acquirium import AcquiriumProcessor

processor = AcquiriumProcessor(
    "escapements.duckdb",
    workers=4,
    max_pending_requests=1000,
    report_capacity=1024,
)
```

Keep this owner in the server process and share it across ingestion/query threads.
Use a separate comparison output reference while the old app remains active.
Activate the complete plan with a stable deployment request ID, then wait for its
receipt before claiming deployment is visible.

## Relay accepted source changes durably

Feed normalized numeric batches with `ref_uri`, timezone-aware `ts`, `value`, and
`value_kind`. Keep stable source and request IDs across delivery retries. Split
large backfills into batches of at most 10,000 input rows. Relay deletions
explicitly; nulls do not mean delete.

```python
receipt = processor.ingest_arrow(source_id, stable_batch_id, numeric_table)
snapshot = processor.wait(receipt, timeout=30)
```

For a live cutover, add an outbox in Acquirium's source-store transaction. Deliver
its immutable payload to the core, then acknowledge it after receiving the durable
receipt. Two independent writes to the source store and core leave a crash gap.
The source-store outbox is integration work still to be implemented.

## Expose committed outputs

Either route registered derived references to `processor.timeseries(...)`, or
project the signed change feed into the existing time-series store. A projection
must apply retractions and persist its cursor with the sink update. Mirror
`epochs` into a provenance graph the same way: store the last epoch with the
written triples, and keep that graph separate from the metadata selections read.

Capture one snapshot for related reads. Check `status()` for pending work and
paused failures. Repair a failed artifact/environment before calling `retry()`;
do not bypass an unpublished prefix.

## Measure, then switch ownership

Run [load experiments](../../benchmarks/README.md) with representative batch sizes,
history, bursts, and Python functions. Compare final historical results with the
old app through corrections, late data, metadata moves, and deletion.

Stop the old producer before assigning its output reference to the new operator.
Stop source relays and other API callers before closing the processor. A normal
`close()` drains accepted work; `close(drain=False)` finishes the current epoch and
leaves later work durable for restart.
