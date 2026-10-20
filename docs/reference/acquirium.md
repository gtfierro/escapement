# Acquirium integration

The [numeric bridge](../../python/escapement/acquirium.py) embeds the Rust engine and
a Rust background processor, accepts Acquirium's normalized numeric batches, and
returns Arrow time-series ranges. It has no Acquirium/Ray import dependency.
The existing Acquirium checkout has not been modified or switched to this backend.

```sh
uv sync --locked
uv run --locked python -m examples.live
uv run --locked python -m unittest discover -s python -p test_acquirium.py
```

The [live example](../../examples/live/README.md) separates a periodic sensor
generator, a DAG definition, Python/Polars functions and a terminal consumer.
It executes real SPARQL against a Turtle fixture, selects both raw and derived
streams, and demonstrates late readings, corrections and live metadata edits.
It runs until Ctrl-C; use `--ticks 12 --interval 0.25` for a finite run and
`--database /tmp/escapement-live.duckdb` for persistence across runs. The components
share one local engine; the example does not connect to an Acquirium server.

## Replacement boundary

The current Acquirium checkout has these relevant interfaces:

| Component | Integration |
| --- | --- |
| `Apps/runner.py`: Ray keep-alive loop and `App.run(ctx)` | Port deterministic numeric calculations to declared operators. The core schedules affected groups. |
| `Server/manager.py`: three time-series insertion paths | Durably relay normalized numeric mutations after registered reference/value resolution. |
| `Client/explore` and `DataObject.metadata(include_ref_uris=True)` | Keep semantic discovery/inference in Acquirium; freeze resolved results as operator inputs. |
| `graph_status()["source_version"]` | Detect source changes and activate a complete new plan with an explicit effective-time policy. |
| `Storage/base.py`: `TimeseriesStore` | Keep raw/text stores. Route derived reads to the core or project its signed feed into the existing store. |
| App graph registration | Register virtual points/external references as today; use their canonical reference IDs as outputs. |

This bridge does not implement the full `TimeseriesStore` protocol or the existing
`App` API. Logs, text/event streams, arbitrary SQL, stream registration and webhook
delivery remain in Acquirium. Apps that fetch arbitrary history, consult live
services, or consume mutable trained state need explicit redesign. Port the pure
calculation first; notifications consume committed changes outside the operator.

## Ownership and identities

Start one `AcquiriumProcessor` in the server process per core database. Share it
across ingestion/query threads and stop producers/relays before closing it. It
automatically processes new requests and accepted work remaining after restart.

Acquirium's property/point URI differs from its external stream reference. One
point can have several references. Use the resolved storage `ref_uri` as the core
key, including for outputs. Within Acquirium, obtain those IDs with its own helper:

```python
from acquirium.internals.models import compute_ref_uri
from escapement.acquirium import AcquiriumProcessor

processor = AcquiriumProcessor("escapements.duckdb")
sensor_ref = str(compute_ref_uri("gateway", "temperature"))
mean_ref = str(compute_ref_uri("app:tank_mean", "urn:derived:tank:mean"))
```

The bridge deliberately does not duplicate Acquirium's UUID namespace/algorithm.
Register output points/references in Acquirium before exposing them to clients.
The core reserves derived ownership and rejects direct source writes to outputs.

## Numeric ingestion

Use Manager's normalized frame after it resolves `ref_name` and retrieves the
registered `value_kind`. The two equivalent entry points are:

```python
receipt = processor.ingest_frame(source_id, stable_batch_id, numeric_frame)
receipt = processor.ingest_arrow(source_id, stable_batch_id, numeric_table)
committed = processor.wait(receipt, timeout=30)  # Optional publication barrier.
```

Columns: `ref_uri`, `ts`, `value`, `value_kind`. All rows must be registered numeric
streams. Timezone-aware timestamps convert to signed UTC nanoseconds with overflow
checks and no precision loss. Values can be finite numbers or numeric strings.
Nulls, booleans, text and nonfinite values reject the whole batch. Explicitly
partition mixed numeric/text input in Acquirium. Numeric nulls require a chosen
application policy; they are never silently deleted or dropped. `ingest_frame`
also supports Manager's Object-typed values.

Duplicate `(ref_uri, ts)` keys keep the last row, matching Acquirium's DuckDB store.
Normalized mutations are sorted, so equivalent unique rows in another transport
order have the same retry identity. Inputs use sample key 0 and quality 0. Batches
are capped at 10,000 input rows; split larger backfills with stable chunk IDs.
Each chunk has its own acceptance; epochs can combine chunks. An arbitrarily large
backfill does not publish as one atomic operation.

Retries reuse `(source_id, stable_batch_id)` with the same normalized payload.
Capacity errors mean retry later; no partial acceptance occurs. Do not synthesize
request IDs solely from payload hashes: identical values may legitimately recur
after other corrections.

`processor.delete(...)` explicitly deletes an observation. Acquirium's
`replace=True` deletes all old stream rows before inserting the replacement set;
it is **not** equivalent to upsert and is not implemented by this bridge. Relay
explicit deletes/upserts within the bounds or add a transactional replacement
request before migrating that behavior.

### Durable source relay

Writing the existing store and the core inbox in successive calls leaves a crash
gap. The first live integration should add a source-store outbox:

1. Commit the raw-store update and its immutable normalized mutation payload,
   source ID and stable request ID in the **same source-store transaction**.
   Capture corrections/deletions as events; polling current rows can miss them.
2. A server-owned relay delivers pending outbox batches to the bridge. Retries
   reuse the recorded identity and payload.
3. Acknowledge the outbox entry after the core returns its durable receipt.
   If acknowledgment fails, redelivery is safe. Processing may occur later; its
   backlog/failures remain visible independently of delivery status.

The source outbox/relay requires Acquirium storage and Manager changes and is not
implemented here. Making the core inbox authoritative for numeric ingestion and
projecting its feed into the existing raw store is an alternative, larger change.

## Metadata and deployment

Keep inference/query building in Acquirium. Normalize results to `stream`, `group`,
`role`, using reference IDs and entity group URIs. For a query with a tank alias:

```python
import polars as pl
from escapement.acquirium import inputs_from_frame

data = query.data()  # Lazy DataObject; metadata uses resolved bindings.
metadata = data.metadata(include_ref_uris=True)
rows = metadata.select(
    pl.col("ref_uri").alias("stream"),
    pl.col("entity__tank").alias("group"),
    pl.col("data_alias").alias("role"),
)
by_tank = inputs_from_frame(frame=rows, valid_from_ns=effective_start_ns)
# One operator per tank: Operator(id=..., inputs=by_tank[tank_uri], ...)
```

The core never sees `query`: Acquirium owns it. When `source_version` changes,
rerun it, rebuild the input lists, and activate a plan with them; operators with
an unchanged definition recompute only the groups the new inputs affect. Alias
names depend on the query. `group` decides which operator a row feeds, and
`role` is the name its readings take in the function. Optional `context_columns` preserve annotations as strings;
the bridge does not convert units. Fetch any additional unit metadata from
Acquirium, then validate units or convert explicitly in the versioned function.

Resolve against a coherent source cut. If `source_version` changes during
resolution, retry before deploying. Serialize deployments and activate a
**complete plan**, including every operator to retain. Activation replaces the
whole plan; it is not per-app registration. An authoritative operator registry/
deployment controller is still needed in Acquirium for independently registered
apps to share the engine. New metadata revisions require new immutable plan IDs;
retries of a revision must reproduce the same declaration.

Effective time is explicit. Reusing the historical start with new inputs
repairs old groups. For prospective changes, keep the old inputs with closed
`valid_to` intervals and add new ones starting at the change time. A plan
containing only the new inputs loses old event-time context.
`inputs_from_frame` gives every row one common interval; callers can combine
lists with different intervals. An operator whose list becomes empty stays
deployed and clears its old outputs on activation.

## Reads, projections and operations

`timeseries(ref_uri, start_ns=..., end_ns=..., limit=..., descending=...)` returns
Arrow columns `ref_uri`, `ts: timestamp[ns, UTC]`, `value: float64`. Bounds are
half-open. Pass one captured `snapshot()` to multiple queries for coherent reads,
or use `wait(receipt)` for read-your-write behavior. Pass `epoch=` to read any
earlier published epoch from history.

`versions(ref_uri, start_ns=..., end_ns=...)` returns every version of the range:
`ref_uri`, `ts`, `value`, `quality`, `revision`, `since_epoch` and `until_epoch`
(null while current). Every source and soft-sensor stream keeps its full history,
including corrected and deleted values. Native `Snapshot.query` also
exposes sample keys, quality and material revisions. Arrow export currently copies
through Reading objects; it is not a zero-copy bulk API.

Two options for integrating Acquirium's query API:

- Route registered derived references to the core's range queries. This preserves
  the core publication boundary without a second derived copy.
- Project signed `changes(epoch, ordinal, limit)` into the existing store. Filter
  owned derived references, apply retractions/inserts, and commit the cursor with
  sink updates. Pages can split epochs or retract/insert pairs; buffer complete
  epochs if the sink promises atomic visibility. A captured publication frontier
  and lookahead to the next epoch can identify completion. Existing `emit_outputs`
  only writes values and cannot apply this feed safely.

`epochs` exposes each epoch's provenance in the core's own types: the applied
frontier, any activated plan with its digest, and the operators that ran. How to
represent it in RDF is Acquirium's choice; [provenance_graph.py](../../examples/provenance_graph.py)
is a reference rdflib mapping. A mirror stores its last epoch with what it wrote
and resumes from it; records are immutable, so replays are harmless. Keep the
mirror out of the source graphs that selections are resolved from, so provenance
writes do not count as metadata changes and trigger re-resolution. That
provenance graph, and the mirror loop, are still Acquirium integration work.

`status()` reports frontiers, backlog, last epoch, running state and paused error.
It also includes volatile `stats` counters for committed requests/mutations,
evaluated groups, stage timings and failed attempts, and per-operator totals in
`stats["operators"]` (groups, input rows, changed rows, compute time). Set `report_capacity=1024`
when opening to retain a bounded diagnostic history; `take_reports()` drains it
and `clock_ns()` shares its monotonic timing origin. Buffer overflow increments
`stats["reports_dropped"]`. The [benchmark harness](../../benchmarks/README.md) uses
these APIs for load generation, latency measurement and correctness checks.
A failing operator leaves the epoch unpublished and pauses automatic retries.
`wait()` surfaces the failure. Repair the pinned artifact/environment and call
`retry()` to reevaluate the same prefix. A queued replacement plan is not a general
repair mechanism because the failed prefix may precede it in another bounded
epoch. Administrative supersession is not implemented.

Successful context exit drains accepted work and joins the worker.
`close(drain=False)` finishes any running epoch and leaves the rest pending. If
draining fails, close still releases ownership and raises; pending requests survive
restart. Join concurrent API calls before reopening. Native users must release
the Processor handle as well as close Engine: Processor retains shared ownership
after `stop()`. Native functions cannot yet be forcibly interrupted, so shutdown
has no hard deadline.

## Cutover sequence

1. Port one deterministic numeric pointwise/fixed-bucket soft sensor. Run it on
   separate comparison output references while the old app remains active.
2. Add durable relay and graph-refresh/deployment hooks in Acquirium. Compare
   history through late arrivals, corrections, deletion and metadata changes.
3. Add read routing or a transactional signed-feed sink. Stop the old producer
   before assigning its output references to the core.
4. Measure burst backlog, repair cost, worker startup and restart memory with
   representative history; set admission/retention bounds before expanding.

All current relations still fit in RAM; the change feed is unpruned.
Tiered history, affected-input indexing, pooled workers, SQL and
trained-model artifacts remain subsequent work.
