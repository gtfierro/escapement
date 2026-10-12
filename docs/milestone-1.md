# First milestone: correct derived streams under correction and restart

Historical implementation sequence: [CORE.md](../CORE.md) replaces per-binding work/publication with atomic epochs and parallel dependency-ready tasks. Preserve the acceptance fixture below, interpreting reads and restart at committed epoch boundaries; the old per-binding stale-publication scenario is superseded by deferring new inputs/plans to the next epoch.

Status: historical plan. The [implemented first slice](implementation.md) demonstrates graph-selected Python computation, correction, deletion propagation, and restart using the newer atomic-epoch protocol. The remaining text preserves the earlier proposed contracts and sequence; the implementation guide records what is actually available.

**Module boundaries**

Start with `softsensor-core` and a separate Python binding package; use modules rather than a crate per concept. A small service binary uses the same core methods. Exact dependency versions are chosen and pinned during implementation.

```text
softsensor-core/
  model       IDs, schemas, observation mutations, definition manifests
  time        checked intervals, grids, dependency expansion
  graph       normalized binding adapter interface and plan validation
  store       transactional catalog, version reads, receipts, pins
  planner     bindings, stable outputs, DAG and reverse dependency index
  scheduler   obligations, readiness, work claims, attempts, budgets
  executor    common batch contract; Python subprocess implementation
  publish     validation, result diff, atomic versions/progress/outbox
  query       committed reads, coverage and causal barriers
  archive     interface only in milestone one
python/
  client      service requests and typed results
  worker      entrypoint loading, Arrow IPC, context, typed errors
  bindings    native core wrapper, after the core interface settles
```

The scheduler owns no durable truth. The store owns transitions; the executor returns a candidate result; the publisher decides whether it is still authorized to commit. SQL/native executors can be added without changing publication semantics.

Proposed application API operations (names are design placeholders):

| Operation | Result and contract |
| --- | --- |
| `register_stream(spec)` | Stable stream ID and validated schema/unit/conflict policy |
| `ingest(request_id, mutations)` | Durable receipt including commit sequence; deterministic retry behavior |
| `deploy(manifest, binding_snapshot)` | Validated initial definition, active generation, output identities |
| `activate_bindings(snapshot, effective_from)` | Atomic plan activation receipt and repair coverage |
| `repair(deployment, output_range)` | Durable job/obligation identity; expands input context automatically |
| `read(streams, range, after?, timeout?)` | Values plus snapshot, generation and pending coverage |
| `inspect(deployment)` | Binding count, pending/blocked ranges, oldest work, errors, graph/code versions |
| `changes(cursor)` | Committed upserts/tombstones with stable IDs; expired cursors require resnapshot |

Use a local command driver to exercise the core first. Implement the same operations in a thin service once the acceptance scenario passes; protocol choice must not alter receipts, errors, or consistency. Baseline service workers run as subprocesses and exchange bounded Arrow IPC plus a small versioned context envelope. They have no database handle. Trusted code is assumed; a subprocess is fault isolation, not a security sandbox.

The graph adapter's initial implementation can replay normalized snapshots in tests. The milestone demonstration must also resolve a small RDF fixture through existing graph tooling, so it proves stream selection rather than only hard-coded bindings. Support one ontology/query path first; the kernel remains independent of Brick/ASHRAE 223 vocabulary.

**Acceptance scenario**

All readings are degrees Celsius on the same UTC date. The room average uses five-minute half-open buckets with bucket-start output timestamps. It computes a sample mean per sensor, then an equally weighted mean of participating sensors. Empty sensor histories do not contribute; no participating readings means no output. A second transform emits an alarm row equal to the room average when it exceeds 25 C; otherwise it returns an empty table. Both return all declared ports.

Graph snapshot G1 binds temperature sensors A and B to Room R from 10:00 onward. Sensor C belongs to another room. Outputs `R/temperature` and `R/high-temperature` have stable entity-derived identities.

| Step | Mutation | Room R output at 10:00 | Alarm at 10:00 |
| --- | --- | --- | --- |
| 1 | A@10:01=20; A@10:02=24; B@10:03=30; C@10:01=100 | 26: mean of A=22 and B=30 | 26 |
| 2 | Retry step 1 with identical request identity | 26; original receipt returned | 26; no duplicate publication |
| 3 | Correct B@10:03 to 20 | 21 | Previous row deleted, with committed tombstone |
| 4 | Stop and restart the engine | 21 | Still absent |
| 5 | Activate G2: B removed from Room R effective 10:00 | 22 | Absent |
| 6 | Late insertion A@10:04=40 | 28 | 28 |
| 7 | Delete A@10:04 | 22 | Deleted again |
| 8 | Delete A@10:01 and A@10:02 | No row | No row |

Before step 3, start a worker, commit the correction while it runs, then let it publish: the range must remain dirty until the correction is processed. Repeat with step 5 changing generation: the old worker must be rejected instead. For restart testing, kill immediately before and after the publication commit; either complete outcome is valid, a partial output/progress commit is not.

Use a barrier read after each step to check final outputs. Also inspect ordinary reads during work and verify that they expose pending coverage. The alarm deletion must be observable in the change feed. Room C's changes must not schedule Room R. Repeat with shuffled observation arrival and different request batch boundaries while preserving producer revision semantics.

**Incremental implementation order**

1. Define canonical IDs, mutation/conflict rules, checked interval algebra, and declaration validation. Establish the full-recompute reference for the fixture; use a separate straightforward evaluator as the correctness oracle.
2. Implement the local store: ingestion receipts, version rows, atomic invalidation, snapshot reads, and dirty-range coverage. Verify that a deletion remains detectable even after current-value queries omit its row.
3. Implement a deterministic in-process test executor, exclusive per-binding work claims, attempt fencing, publication diff, and atomic progress. Exercise all publication crash boundaries before introducing Python.
4. Add Arrow subprocess execution and the actual Polars room/alarm functions. Validate malformed, empty, duplicate-key, oversized, and timed-out results. Verify native thread limits do not multiply uncontrolled across workers.
5. Add normalized graph snapshots, RDF adapter demonstration, stable output identities, temporal membership, and generation replacement. Complete the eight-step scenario.
6. Add query barriers, inspect output, durable change feed, and a thin runnable service entry point. Document how to reproduce the demonstration from a fresh data directory and after restart.

**Evidence required to call the milestone complete**

- The scenario runs through the public core/service interface, including real Python functions and RDF selection.
- Incremental results match the independent full-recompute oracle for randomized arrival, duplicate, correction, and deletion sequences; window-boundary cases have hand-computed expectations.
- Crash injection demonstrates receipt deduplication, publication atomicity, durable outstanding work, and stale-attempt fencing.
- Diamond-shaped dependencies cannot report a clean barrier while a relevant branch is pending. Generation changes invalidate stale results and stale barrier receipts.
- Different chunk sizes produce identical keyed outputs within the declared numeric tolerance.
- Every configured resource limit either has enforcement evidence or is explicitly exposed as advisory. No throughput or completion-latency claim is made from a functional fixture.

**Following milestones**

M2 adds finite rolling grids, bounded SQL, a fuller Python client/binding package, scheduling/diagnostics, chunked backfill, and code-version lifecycle. M3 adds archive manifests, leases, local Parquet handoff, S3, and archived repair; M4 adds the PostgreSQL archive adapter, backups, failure/load testing, and production packaging. The historical retention API is fixed early, while each backend must independently pass the same snapshot and crash contract.

Benchmark the representative workload before optimizing operators. Track bytes read per changed observation, executed windows, downstream changes, maximum memory, pending-work age, archive bytes, and recovery duration. The first optimization candidates are shared reads and coalescing; maintained aggregates require their own replay/state correctness evidence.
