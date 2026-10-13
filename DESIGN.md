# Softsensor Core — proposed design

Earlier architecture, 2026-10-12. The in-house choice remains, but [CORE.md](CORE.md) supersedes this document's per-binding scheduling and publication design with parallel computation inside atomic epochs. The text below preserves the proposal; the [implementation guide](docs/implementation.md) and [benchmark guide](benchmarks/README.md) describe the code and measurements now available.

**Decision.** Build a single-node Rust service around an in-house durable scheduler that recomputes affected time windows. Expose the same core through Python bindings. Use Arrow batches for arbitrary Python/Polars transforms, DuckDB for local storage and SQL execution, and versioned archive manifests for S3/Parquet or PostgreSQL history. Native operators may later implement the same execution contract. Feldera, DBSP, and a general incremental SQL compiler are outside the implementation baseline.

Earlier detailed contracts are retained in [processing semantics](docs/processing.md), [storage and recovery](docs/storage.md), and [the first milestone](docs/milestone-1.md). Their time geometry, archive failure cases, and acceptance fixtures remain useful; their per-binding coordination model is superseded by CORE.md. [README.md](README.md) records the current scope and reading order.

The primary workload is arbitrary Python over declared windows. That makes dependency tracking, bounded repair, and atomic publication more valuable initially than adopting a general incremental SQL compiler. Window recomputation is incremental in the affected region, but is not necessarily incremental in the number of changed rows. Be explicit about this distinction in documentation and performance reports.

Confirmed requirements: single-node service with an embeddable Rust core and Python client; arbitrary Python/Polars transforms; tiered retained history; flexible latency with defined semantics and resource bounds. Stream count, rates, and total history are unknown. Numerical settings below are starting configuration examples, not capacity promises.

**Relationship to Acquirium.** Reviewed repository commit `8034f1e06ef1c3a7a3f4f5d3739d65c18c822b24`, particularly `Materialization/{models,planner,runtime,revision_store}.py` and the documentation below. Its existing design already includes revision frontiers, affected-window replacement, tombstones, durable work cursors, and generation checks. Preserve those semantics and the distinction between input context and output replacement range. [Materialization internals](https://github.com/DataDrivenCPS/acquirium/blob/8034f1e06ef1c3a7a3f4f5d3739d65c18c822b24/docs/explanation/materialization-internals.md)

Acquirium currently repairs retained outputs when query membership/context changes and offers stable named outputs alongside identities derived from bound inputs. The new design makes metadata time semantics explicit and adds tier-independent snapshots and repair coverage. [Apps](https://github.com/DataDrivenCPS/acquirium/blob/8034f1e06ef1c3a7a3f4f5d3739d65c18c822b24/docs/explanation/apps.md)

**Engine choices.** These are architectural judgments based on the linked project sources, not comparative benchmark results.

| Candidate | Appropriate role | Decision |
| --- | --- | --- |
| Small Rust window scheduler | Graph bindings, Python execution, historical repair, durable publication | Primary implementation |
| Feldera `dbsp` crate | Native relational delta operators and maintained aggregates | Deferred alternative; not a baseline dependency |
| Full Feldera platform | SQL-first continuous analytics | Strong alternative if SQL becomes the primary authoring model; larger deployment/compiler commitment |
| Timely/Differential Dataflow | General Rust incremental and iterative computation | Viable alternative, but more low-level machinery than this first version needs |
| Materialize database/source | Full continuous SQL database | Avoid extracting an embedded core for this project |
| duckDBSP | Experimental DuckDB IVM extension | Track and benchmark separately; not the initial dependency |
| Redpanda and Benthos/Redpanda Connect | Optional durable transport and ingestion adapters | Useful at the edge; do not supply the required materialization semantics by themselves |

Materialize's current main license is BSL with use restrictions and a later Apache change date; it should not be treated as a generally permissive open-source library. Differential Dataflow is separately MIT licensed. [Materialize license](https://github.com/MaterializeInc/materialize/blob/main/LICENSE), [Differential Dataflow](https://github.com/TimelyDataflow/differential-dataflow)

Feldera's open-source portions are MIT licensed, with Enterprise portions excluded. Its `dbsp` crate provides Rust computation operators; the full product adds SQL-to-Rust compilation. The documented UDF path uses Rust, even when deployed through the Python SDK. Arbitrary Python window functions still need a separate execution path. [Feldera license](https://github.com/feldera/feldera/blob/main/LICENSE), [DBSP crate](https://docs.rs/dbsp/latest/dbsp/), [SQL introduction](https://docs.feldera.com/sql/intro/), [UDF documentation](https://docs.feldera.com/sql/udf/)

Feldera's product documentation labels checkpoint/fault-tolerance features Enterprise-only. The DBSP API also exposes lower-level checkpoint/restore primitives. These are different layers: audit the exact pinned source and feature licenses before depending on those primitives, and design atomic coordination with this service's outputs and frontiers regardless. Do not assume either turnkey open-source recovery or that all persistence primitives are unavailable. [Product fault tolerance](https://docs.feldera.com/pipelines/fault-tolerance/), [DBSP circuit API](https://docs.rs/dbsp/latest/dbsp/circuit/index.html)

duckDBSP is a separate, explicitly experimental C++ DuckDB extension. OpenIVM is another project in this area, not a name for Feldera. Redpanda Connect provides configurable source/processor/sink pipelines. [duckDBSP](https://github.com/getravi/duckDBSP), [OpenIVM](https://openivm.org/), [Benthos](https://github.com/redpanda-data/benthos)

**System shape.**

```mermaid
flowchart TD
    I[IoT connectors / historical imports] --> C[Rust commit coordinator]
    G[Brick / ASHRAE 223 graph adapter] --> B[Versioned stream bindings]
    B --> C
    C --> H[(Local durable catalog and hot data)]
    H --> S[Dirty-range scheduler]
    S --> E[Python / SQL / native executor]
    E --> P[Validate and atomically publish]
    P --> H
    H --> A[Archive manager]
    A --> X[(S3 Parquet or PostgreSQL)]
    X --> R[Tier-aware snapshot reader]
    H --> R
    R --> E
    R --> Q[Historical query API]
    H --> O[Durable output change feed]
```

Start with one Rust crate with internal modules and one Python binding crate. Avoid a plugin framework or multiple services. The Rust service owns database writes and scheduling. Python worker subprocesses receive Arrow IPC batches and return Arrow results; an embedded mode may invoke Python locally, with weaker isolation. PyO3 supplies the native client/core boundary. Native and SQL workers use the same result-publication contract.

The graph adapter owns ontology/query knowledge; the processing kernel consumes normalized bindings. Integrate existing Rust graph tooling rather than teaching the engine Brick or ASHRAE 223 directly.

**Data and time model.**

An observation is logically keyed by `(stream_id, event_time, sample_key)`. Default `sample_key=0` means one value per timestamp, matching ordinary sensor series. An explicit sample key permits multiple distinct events at the same timestamp. Require a declared value schema and unit per stream; use compact integer IDs internally and stable URIs externally.

Maintain separate fields:

| Field | Meaning |
| --- | --- |
| `event_time` | When the physical reading occurred; UTC with declared precision |
| `commit_seq` | Monotonically increasing durable mutation order |
| `source_revision` / `ingest_id` | Producer ordering and retry identity |
| `graph_revision` | Published graph snapshot used to resolve bindings |
| `definition_version` | Code, parameters, environment, and dependency contract |
| `publication_seq` | Durable identity of an output publication |

Late data receives a new commit sequence even when its event time is old. An update is conceptually a retraction of the old tuple plus insertion of the new tuple. A timestamp change is deletion at the old key plus insertion at the new key. Retain durable tombstones until every dependent reader and archive compaction can safely forget them.

Deduplicate retries by stable ingest identity. For competing values at one key, use the highest producer revision when supplied; reject conflicting payloads at the same producer revision. Otherwise explicitly use last committed write. Arrival-order independence applies only when the resolved input relation is the same; it cannot resolve ambiguous conflicting corrections without an ordering rule.

The core correctness target is: for a fixed resolved input snapshot, binding history, and definition version, incremental repair converges to the same outputs as full recomputation. Floating-point aggregates need specified tolerances or a deterministic reduction strategy; do not promise bitwise equivalence across different reduction orders.

**Graph selections become versioned input relations.**

SPARQL or the existing query DSL returns bindings with at least:

```text
selection_id, group_key, input_role, stream_id,
effective_from, effective_to, context, graph_revision
```

`group_key` is a stable entity such as a room, pump, or plant. `input_role` distinguishes inputs such as supply temperature and return temperature. Query results have set semantics by default: duplicate graph paths must not multiply a sensor's contribution. Many-to-one grouping is distinct from matching one complete role assignment. Validate ambiguous roles rather than creating accidental Cartesian products.

Reevaluate selectors against a fully published graph snapshot after graph changes. Initially, conservatively reevaluate all registered selectors and diff their normalized results. Cache identical selectors, debounce graph bursts, and index candidate dependencies later. Predicate-only invalidation is not sufficient for arbitrary SPARQL paths, negation, imports, or inference changes. Include all metadata visible to a transform in the binding fingerprint, including units and calibration values.

Support these explicit membership policies:

| Policy | Meaning |
| --- | --- |
| `effective_time` — recommended | New membership applies over explicit event-time validity intervals. Default a new change to its graph publication time when no effective time is supplied. |
| `reinterpret_history` | Apply the latest selection/context to a declared historical range and repair that range. |
| `frozen` | Pin the resolved selection/context until explicit redeployment. |

The initial effective interval for an existing graph is unknown. At deployment, declare its starting validity (for example the requested backfill start); do not fabricate historical equipment membership. Persist validity intervals and transaction revisions so a metadata correction can be recorded later with an earlier effective time. This supports two time dimensions without requiring a general bitemporal RDF database.

Membership and context changes are data changes. Determine the affected event interval, then propagate it through operator dependencies. For a window that spans a membership boundary, use membership valid at each contributing input's event time. If users want membership at the output timestamp instead, that is a different explicitly declared operator policy.

Activate bindings, pending repair, and the new plan generation together in the local catalog. Persist enough normalized graph context to reproduce computation without rereading the live RDF store. The graph store need not participate in a distributed transaction: capture its complete revision, stage the resolved plan, and atomically activate that captured version locally. Expose the active versus latest available graph revision.

Generated output metadata is published back through an idempotent outbox. Validate the dependency DAG, including newly selected derived streams, before activating a plan. Reject cycles and uncontrolled recursive output discovery in version one.

**Output identity and lifecycle.**

Support one-to-one, many-to-one, and one-to-many through grouping plus declared output ports. Give named outputs a stable URI and one owner. For entity-grouped derived outputs, derive identity from `(deployment_id, group_key, output_port)`, so replacing a physical sensor does not rename the room's soft sensor. Offer identity derived from source IDs when a conversion should follow a specific physical stream. Keep definition version separate from stream identity.

Version one supports a fixed set of declared ports; arbitrary data-dependent stream creation can follow later. Every invocation returns all its ports, including explicitly empty results. Empty means remove previous values in the replacement interval. A missing port is a validation error, preventing stale outputs caused by a forgotten assignment. A removed binding stops future production; retain historical rows under effective-time semantics and repair them only when the selected policy requires it.

**Operator contract and bounded recomputation.**

Every operator declares:

- Input selection, roles, grouping, expected units and value schemas.
- Output ports, keys, timestamp convention, and empty/null behavior.
- Dependency geometry: pointwise, fixed bucket, trailing/leading window, or replay-from-checkpoint.
- Alignment: exact timestamp, fixed grid, or as-of with a finite maximum age; never an implicit unbounded forward fill.
- Execution version, resource limits, scheduling target, and repair policy.

Require pure, deterministic Python functions of the supplied input and context. Persist model artifacts, seeds if applicable, dependency lockfiles, and parameters by digest. A Python source hash alone does not capture imported helpers, package versions, or model state. External calls and notifications belong in consumers of the committed output feed.

The baseline uses integer UTC nanoseconds, half-open replacement ranges, and an explicitly inclusive rolling input support `[t-L, t+A]`. A dirty input range `[a,b)` dirties output candidates in `[a-A,b+L)`; evaluating an output range `[u,v)` requires input context `[u-L,v+A)`. Snap candidates to the declared output grid. Fixed buckets use half-open input intervals instead. Exact boundaries, overflow handling, and examples are specified in [processing semantics](docs/processing.md); do not infer rolling closure from a Python library default. Never split a semantic bucket just to meet a batch-size preference.

Example: with a trailing ten-minute average and one-minute output grid, a corrected noon sample affects only grid outputs whose ten-minute input windows contain noon. Read the earlier context needed for those outputs, recompute, and publish only affected output keys. Do not replace the entire larger input context interval.

Compose dependency bounds through the DAG. Two trailing ten-minute operators can propagate a change up to twenty minutes forward. Interpolation needs neighbor-aware invalidation; as-of joins need the next sample and/or configured maximum age. Recursive filters, cumulative sums, and arbitrary mutable Python state are not finite-window operators. Initially reject them unless explicitly scheduled as full replay; later support versioned state checkpoints and replay to the present or to a provably equivalent state.

The engine cannot infer an arbitrary Python function's dependency radius or partition invariance. The declaration is a correctness contract. Validate it with boundary fixtures and randomized partition-equivalence checks. Deployment should reject missing bounds instead of guessing.

**Python and SQL authoring.** Illustrative proposed API, not working code:

```python
engine.define(
    name="room-temperature",
    inputs=graph_selection(query=room_temperature_query, group_by="room"),
    membership=effective_time(initial_from="2026-01-01T00:00:00Z"),
    operator=fixed_buckets(
        width="5m", origin="1970-01-01T00:00:00Z", closed="left",
        transform="sensors.room_temperature:compute",
    ),
    outputs={"mean": derived_stream(key="room", unit="DEG_C")},
    late_data="repair",
    initial_backfill=retained_history(),
    scheduling={"coalesce": "250ms", "max_dispatch_wait": "2s"},
)

def compute(inputs, context):
    # Inputs are Arrow/Polars data with effective membership and units resolved.
    # Calculate each sensor's sample mean per bucket, then the room mean.
    # Equal weighting per sensor avoids overweighting faster-reporting devices.
    return {"mean": room_bucket_means(inputs)}
```

SQL uses the same declared input tables, snapshot, context extent, grouping, and output replacement interval. Version one executes SQL against bounded snapshots using DuckDB. State clearly that SQL is scheduled affected-window recomputation, not unrestricted continuous incremental SQL. Allow only registered input relations and deterministic functions; reject undeclared external reads. Unsupported unbounded dependencies require explicit full refresh or deployment rejection.

For common sums/counts/means and joins, add in-house native operators once measured costs justify them. They must emit the same keyed output deltas and obey the same version and publication rules. A future external executor is a separate architecture decision.

**Late data, completeness, and latency.**

Out-of-order arrivals are a core feature because historical backfill already requires old-event-time mutations. Initially publish provisional results from currently available data; later observations can revise them. Separate processing freshness from event-time completeness.

| Setting | Semantics |
| --- | --- |
| Coalescing delay, e.g. 250 ms | Batch nearby arrivals to reduce repeated work |
| Maximum dispatch wait, e.g. 2 s | Under available worker capacity, dirty work becomes eligible by this deadline; sustained arrivals cannot debounce it forever |
| Reorder horizon, e.g. 5 min | Optional stream-specific estimate for provisional/stable status, not a rejection cutoff |
| Worker timeout and memory/input-byte limits | Hard admission/execution bounds where supported; exceeding them fails/retries or requires a larger declared budget |
| Local history target, e.g. 7 days | Tier-placement policy, never a correctness or repair cutoff |
| Repair budget | Bounds background CPU, I/O, concurrency, and archive reads |

No unconditional completion-latency bound exists for arbitrary Python, remote storage, or overload. Report queue age, execution duration, pending repair coverage, and observed end-to-end latency separately. Set a service-level target after measuring a supported workload envelope. A useful planning equation is `update delay = coalescing + queueing + archive fetch + execution + durable commit`.

A stream watermark is a declared expectation about event completeness. A timestamp-derived watermark is heuristic, especially with bad clocks or idle sources. Combine watermarks across required inputs conservatively, and define idleness explicitly. A watermark never authorizes silently dropping a correction accepted by this engine. For an output needing lookahead `A`, stable coverage cannot extend beyond the relevant input watermark minus `A`.

Use statuses such as provisional, stable-under-policy, repair-pending, blocked, and unavailable-history. Stable-under-policy remains revisable through explicit backfills. Truly immutable finality requires rejecting later mutations for that range; do not label ordinary materialized values final.

**Tiered history with corrections.**

Start with a local DuckDB database owned by one service process, using batched writes and short publication transactions. This matches DuckDB's documented in-process concurrency model; measure hot upsert performance before choosing it for high-rate deployments. [DuckDB concurrency](https://duckdb.org/docs/current/connect/concurrency)

The history interface is `read(streams, event_range, snapshot_token, byte_budget)`. Callers never decide whether a reading is local or archived. A snapshot token includes committed data revision, active definition/binding versions, and an archive-manifest generation.

Store recent rows and correction overlays locally. Archive immutable, moderately sized segments partitioned by time and stream shard, with `(stream_id, event_time, sample_key, revision, deleted, value, quality)` and pruning statistics. Avoid one file per sensor. Store catalog, dirty work, definitions, active manifests, and offsets durably even after values move out.

S3 uses immutable Parquet objects. DuckDB already provides S3 and Parquet readers, including projection/filter pushdown; the engine must still supply the snapshot, merge, and revision semantics. [S3 support](https://duckdb.org/docs/current/core_extensions/httpfs/s3api), [Parquet support](https://duckdb.org/docs/current/data/parquet/overview)

PostgreSQL implements the same archive interface with immutable segment IDs and versioned rows. It is a historical store, not an independently writable second authority. If external clients may modify archived values, they must use a mutation API or ordered CDC stream that enters the same commit log; otherwise the correctness contract is broken. A second independently mutable database is outside the simple first version.

Archive protocol:

1. Capture a local revision and select immutable segment contents while preserving active snapshot leases.
2. Write to a new object key, or commit rows under a new PostgreSQL segment ID. Verify durability and content checksum/count.
3. Atomically activate the manifest entry in the local catalog. Retire the matching local versions only after publication and active-reader checks. Concurrent corrections remain in the local overlay.
4. Garbage-collect unreferenced uploads and superseded segments only after all relevant leases/checkpoints expire.

There is no transaction spanning S3 and the local database. Upload-before-manifest makes interrupted uploads harmless orphans; local rows remain authoritative until the manifest switch. Moving data between tiers emits no logical sensor changes.

At query revision `R`, union visible base segments and overlays, resolve each logical key to its highest visible revision, then apply tombstones. Do not discard tombstones before resolving older base values, or deleted readings will reappear. Compaction uses the same rule and cannot remove versions needed by pinned snapshots. Retain only versions needed for active jobs, recovery, and an optional audit retention policy; unlimited transaction-time travel is not a baseline requirement.

A correction to last year's archived reading is committed locally immediately, producing durable dirty ranges. Repair fetches only affected archive segments and dependency context. The new derived values also enter a local overlay. Large backfills use the same protocol in bounded chunks; they do not require downloading or rewriting the entire archive.

History deletion is a separate policy from archival. Refuse repairs whose dependency context has been intentionally deleted, unless an explicitly approximate mode is requested and marked. Source data expiry need not delete derived history, but it makes that history non-reproducible; record coverage accordingly. If archive access fails, keep the repair pending and expose the error rather than treating missing data as an empty series.

Archive placement does not by itself protect the local catalog and recent data against machine loss. Define backups of catalog, manifests, graph/binding history, definitions, and recent commits separately. Single-node crash recovery and host-loss recovery have different guarantees.

**Durable work and publication.**

Use an application change journal in the local database, committed with accepted data mutations and source retry/offset state. The database WAL handles physical recovery; the application journal records logical work and permits replay. Derived output changes also enter the journal in their publication transaction.

Minimal logical tables:

```text
streams, observation_versions, changes, source_offsets
definitions, bindings, binding_intervals, output_ownership
dirty_ranges, work_items, progress, output_versions
archive_segments, snapshot_leases, outbox
```

One coordinator owns writes. Workers execute outside write transactions. For each job:

1. Capture a consistent input revision, binding/definition generation, archive manifest, output range, and work cursor. Retain the snapshot data needed to resume it, or explicitly abandon and restart the whole unfinished job against a newer snapshot after failure.
2. Read all input roles at that snapshot, including boundary context. Execute deterministic code with bounded resources.
3. Validate output schemas, ownership, key uniqueness, timestamp range, units, and completion of every declared port.
4. In one local transaction, verify the generation and work cursor; diff old and new output rows in the replacement range; write changed values/tombstones, downstream dirty work, progress, and outbox records. Unchanged output values produce no downstream change.
5. Acknowledge success after commit. If the process fails before commit, retry. A committed cursor prevents duplicate publication after retry.

New input after the captured revision remains pending; it cannot be skipped by advancing a frontier to a later value than the job actually read. Definition changes revoke old jobs through a durable generation token. Reset/deletion events either finish in commit order after an older job or explicitly revoke it; an old job cannot publish after a newer replacement and resurrect values.

Window workers have no authoritative in-memory state, making recovery straightforward. Future native stateful operators need a checkpoint tied to a committed frontier, with deterministic replay after it. An advanced in-memory state cannot be reused following failed publication without rollback or rebuild. A computation library's checkpoint alone does not atomically commit this service's catalog and output feed.

Promise exactly-once effects in local materialized storage under this protocol, while execution may occur multiple times. An external sink receives an at-least-once change feed and needs idempotent keys or its own transaction integration. Retain feed history through subscriber offsets or require resnapshot after expiration.

**DAG consistency and historical repair.**

The minimal default is atomic publication per binding/range, with eventual convergence across the DAG. A downstream job waits for relevant predecessor repair coverage and reads a pinned input snapshot; it must not treat a merely advanced global revision as proof that every ancestor is caught up. Expose this freshness explicitly.

Provide a stronger barrier read: `query(..., through=R, wait_timeout=...)` waits until every relevant ancestor has consumed changes through captured raw commit `R` and completed repairs over the required dependency ranges. If newer inputs are already included, return the actual snapshot/version information; `through=R` is an at-least freshness guarantee, not exact time travel. Exact revision reads require retained versions and a separately specified coherent cut.

For applications requiring no intermediate branch mixtures, an optional coordinated epoch stages all affected outputs in a dependency component against one raw/binding snapshot and atomically activates them after all nodes finish. This costs staging storage and allows one slow Python node to hold up that component; it should not be the universal default.

Expose three repair scopes: automatically inferred affected ranges, an explicit output range, and full retained history. The operator declares the dependency footprint; the caller chooses a scope at least as large as that footprint. Do not allow a too-small requested input range to silently truncate output repair.

Durable repair jobs contain the definition/binding version, source snapshot, input context, output interval, chunk cursor, and status. Coalesce overlapping dirty intervals and replace older queued work with a superset only when doing so preserves revision coverage. Split finite work at semantic bucket boundaries with row/byte admission checks; a one-day chunk is not a memory bound. An oversized indivisible bucket must spill through a supported operator or fail explicitly.

Reserve worker and I/O capacity for live ranges; background backfill has a bounded share and aging to avoid permanent starvation. If old repair dependencies reach the live range, the affected live outputs are stale until the repair completes. Scheduling priority cannot bypass this dependency.

Same-definition backfills may publish completed chunks progressively, with pending coverage visible to queries. A definition upgrade defaults to a shadow output generation: rebuild requested history, replay intervening changes, briefly fence the cutover frontier, and atomically switch the active generation. Propagate invalidation to downstream definitions. An explicit prospective code change is also possible, but must record the event-time version boundary; silently mixing algorithms in history is unacceptable.

**Efficiency and resource bounds.**

Use stream-to-binding reverse indexes so ingestion wakes only affected work. Keep numeric IDs, typed columnar batches, coalesced ranges, and shared input reads for compatible snapshots. Batch Python calls; avoid one interpreter crossing per sample. Cap executor concurrency and native thread pools together to avoid oversubscription.

Bound in-memory queues by bytes as well as counts. Spill accepted work to the durable journal and apply source backpressure when durable backlog/disk budgets are reached. Never acknowledge discarded input as accepted. Gate expensive archive reads and graph rebinds separately from live work.

For input rate `r`, window width `W`, and refresh period `p`, repeatedly recomputing a dense rolling window can read roughly `r*W/p` rows per second per binding before sharing and pruning. Large `W/p` is the main signal to add native maintained aggregates. One metadata change can legitimately affect millions of outputs; no engine can guarantee work proportional only to the number of changed input records in that case.

S3 offloading does not bound a DBSP/Differential operator's internal state automatically. If native execution is added, define state retention, replay seeds, and the path for repairs older than retained state. Feldera's lateness/waterline mechanism is an assumption supporting state reclamation, not a universal arbitrary-backfill solution. [Feldera time-series semantics](https://docs.feldera.com/tutorials/time-series/)

**Implementation sequence and acceptance evidence.**

1. Build the Rust commit journal, local snapshot reader, dirty-range algebra, Python Arrow worker, and atomic publication. Port representative Acquirium contract fixtures for maps, buckets, rolling windows, deletions, named outputs, and chains.
2. Add graph binding versions, effective-time membership, deterministic output identities, SQL window execution, and status/barrier APIs.
3. Implement archive manifests and snapshot leases with local immutable Parquet first, then S3. Add PostgreSQL as the second archive adapter. Exercise corrections while archive migration and compaction run.
4. Add durable chunked backfill, generation replacement, resource admission, and crash-injection coverage. These are required before claiming the design's persistence and repair guarantees.
5. Benchmark realistic rates and window shapes, including graph churn and archived corrections. Introduce maintained native aggregates only where recomputation is expensive and the same recovery contract can be preserved.

The correctness oracle is full recomputation from the resolved snapshot. Compare it with shuffled arrivals, varying batch/chunk boundaries, duplicates, replacements, deletions, empty outputs, simultaneous input and membership edits, and restarts at every publication/archive step. Include windows crossing tier boundaries, old tombstones after compaction, removed/reintroduced sensors, and unavailable archive data. Test floating results with the declared numeric policy.

Benchmark at least steady ingestion, a 100x short burst, sparse streams, dense rolling windows, many sensors per group, one-month backfill during live ingestion, and metadata removal with large fanout. Report throughput, p50/p95/p99 freshness, peak process/worker memory, durable backlog, local/remote bytes read, recomputation amplification, and restart/recovery time. Until these are measured, the design offers defined correctness and resource controls, not a claimed throughput or end-to-end latency bound.
