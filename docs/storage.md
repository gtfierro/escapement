# Storage and recovery contract

Historical design: [CORE.md](../CORE.md) now governs the durable inbox and epoch publication model. Per-binding work/progress tables below are superseded. Archive handoff, version resolution, and physical failure cases remain reference material for the storage backend.

Status: implementation design, revision 1. DuckDB is the initial local backend, owned by one Rust writer. The logical contracts are independent of its physical layout. SQL below is relational notation, not a runnable migration.

**Authority and transactions**

The local catalog and application journal are authoritative for accepted mutations, plans, work, output visibility, and archive manifests. Python workers, graph adapters, and archive writers never modify those tables independently. The database's own WAL provides local transactional durability; an application change journal is needed for semantic invalidation and output delivery.

Keep transactions short. Ingestion acknowledges after local commit. Source offsets/receipt identities, observation versions, and obligations commit together. Archive writes finish before their local manifest activation. Generated RDF and external output delivery use a durable outbox. No cross-database or object-store transaction is assumed.

**Logical schema**

| Relation | Key / important fields | Invariant |
| --- | --- | --- |
| `commits` | `seq`, kind, recorded time | Committed mutations have an ordered identity |
| `streams` | `stream_id`, unique URI, schema, unit, conflict policy | Stream identity survives tier movement |
| `ingest_receipts` | `(source_id, request_id)`, digest, seq, result | Retry cannot become a second accepted mutation |
| `observation_versions` | `(stream_id, event_ns, sample_key, seq)`, deleted, typed value, quality, producer revision | Append committed versions; at most one row per key per transaction |
| `changes` | `(seq, ordinal)`, stream/key/range, mutation kind, root cause coverage | Deletions and replacements are discoverable without reading only current values |
| `definitions` | `(deployment_id, version)`, artifact digest, normalized declaration | Executable semantics are immutable |
| `plans` | `generation`, activation seq, graph revision, status | Only one active plan per activation domain |
| `bindings` | `(generation, binding_id)`, group, definition version, context digest | Declaration is immutable within a generation |
| `binding_progress` | binding, active generation, publication serial | Publication serial fences the captured prior output used to prepare a diff |
| `binding_intervals` | generation, binding, role, stream, `[from,to)`, context | Effective-time intervals are part of the captured plan |
| `output_owners` | stream, binding, port, generation | Unique active writer; historical ownership remains traceable |
| `dirty_ranges` | obligation ID, binding, interval, cause seq, root causes, generation, reason | Absence means clean only after invalidation is complete |
| `work_items` | work ID, binding, revision, interval, generation, state, attempt, captured coverage, error | A worker result can complete captured coverage once |
| `snapshot_pins` | pin ID, revision, manifest generation, definition/plan, owner, expiry | Pinned versions cannot be reclaimed |
| `archive_segments` | segment ID, URI/backend, revision/time/key statistics, checksum, manifest visibility | Only activated segments participate in reads |
| `archive_jobs` | job ID, source snapshot, object IDs, state | Upload retry is idempotent and recoverable |
| `outbox` | event ID, seq, destination, payload/reference | Event delivery retries do not rerun transforms |

Raw and derived observations share the version relation; derived rows additionally reference work/definition lineage. `CommitSeq` also identifies publication order; there is no second independent clock to coordinate. Distinguish cause revision from publication revision in lineage. Optional current-value projections and reverse indexes are accelerators, rebuildable from authoritative rows and manifests.

Required access paths: observations by stream/event time/revision; changes by sequence and stream; bindings by input stream; dirty work by binding and range; work by state; manifests by time/stream shard and visibility; receipts by producer request. Validate their physical implementation with representative data before choosing indexes that duplicate large columns.

**Read algorithm and retention**

A snapshot token captures `(R, manifest_generation, plan_generation, definition_versions, pin_id)`. For each logical observation key, choose the maximum visible sequence at or below `R` across local versions and active archive segments. Deduplicate identical physical copies of the same logical version, then apply deletion. Conflicting content for one key/revision is corruption, not a merge tie-break.

Apply value-dependent filters only after resolving versions/tombstones. Otherwise filtering out a newer value can incorrectly expose an older value. Time/key pruning may occur first, since those define observation identity. Range replacement must enumerate existing output keys as well as new results, including archived outputs, to generate required tombstones. Fetch prior outputs outside the writer transaction and fence their prepared diff with the binding's captured publication serial and generation. Direct raw ingestion into owned derived streams is rejected.

Job pins are durable leases. Renew during work; an expired pin revokes its attempt before reclamation. A returning worker with a revoked pin cannot publish. After restart, either resume a valid pin or discard the unfinished attempt and issue a new job against a new snapshot; do not continue a cursor using silently changed inputs.

To collect old versions, retain all versions newer than the oldest required snapshot and a baseline version at/before that snapshot for every key. Tombstones can only disappear when no older base value can become visible through any live manifest or retained snapshot. Snapshot retention and optional audit retention are distinct. Bound lease duration/disk usage and cancel/replan long jobs before exhausting space.

**Job state machine**

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running: pin inputs and issue attempt token
    Running --> Committed: atomic outputs and covered obligations
    Running --> Pending: retryable error or restart, new attempt token
    Running --> Blocked: contract error or missing retained context
    Pending --> Superseded: generation revoked
    Running --> Superseded: generation revoked
    Blocked --> Pending: dependency or configuration repaired
    Committed --> [*]
    Superseded --> [*]
```

Outstanding obligations remain independently durable through failures or supersession. New-generation activation must create replacement obligations before revoking old work. `Committed` is written in the same transaction as output versions, feed records, and removal/splitting of covered dirty ranges. A process-local worker-success flag never proves publication.

**Archive handoff**

The history reader API is conceptually `scan(streams, event_range, snapshot, limits) -> ordered Arrow batches`. History residence is not exposed to transforms. Select time partitions and stream shards that produce moderate segment sizes; avoid a file per sensor. Sort within segments by observation key then revision and record pruning statistics.

Archive states are `planned -> uploaded -> active -> retired -> deleted`. Only `active` entries visible to the captured manifest participate in new reads. Old pinned manifests may continue reading retired objects.

1. Pin revision `R` and record an archive job selecting exact immutable local versions. Historical corrections after `R` are outside that job.
2. Write immutable Parquet to unique object keys. A PostgreSQL adapter instead commits rows under immutable segment IDs. Retry with stable job/segment identity and verify the content checksum and row count.
3. In one local transaction, activate new manifest entries and mark the exact exported local versions eligible for reclamation. Newer local versions and tombstones are retained. A local copy may coexist temporarily with the archive; reads deduplicate by key/revision.
4. Reclaim eligible local versions only when pinned readers no longer require their old physical location. Pin renewal and reclamation are serialized by the coordinator.
5. Compact base segments plus overlays by writing new immutable segments, then atomically switch the manifest. Delete old objects after all referencing snapshots expire.

Do not reconstruct manifests from bucket listing. Unreferenced uploads can be cleaned after an orphan grace period and a catalog check. Never delete an active or pinned segment just because an archive worker lost its acknowledgement. Upload verification failure keeps local data authoritative.

Archive membership does not imply all values before a timestamp are archived: sparse ranges and corrections require explicit coverage. Keep coverage for known-empty intervals, intentionally expired history, and unavailable segments. Distinguish empty data from data that cannot be read.

PostgreSQL history is immutable from the engine's perspective. Out-of-band mutation is unsupported; external writers must enter through ingestion or a separately designed CDC adapter. Pinning an immutable segment avoids relying on a PostgreSQL read transaction surviving an engine crash. S3 is the first external adapter, PostgreSQL the second.

**Code and plan replacement**

Persist artifact bundles by digest outside mutable working directories and reference them from definitions. A missing bundle blocks jobs visibly. Storage snapshots also pin schema and conversion-policy versions.

Milestone one allows initial deployment and graph-plan replacement; semantic code upgrades are rejected until their lifecycle exists. The later default upgrade builds a shadow output generation, catches up to a captured frontier, activates it atomically, and invalidates downstream ranges. Never change code beneath an active definition version. Prospective code changes need explicit event-time validity boundaries.

**Crash matrix**

| Failure boundary | Required recovery |
| --- | --- |
| Before ingestion commit | No accepted receipt; retry is safe |
| After ingestion commit, before source acknowledgement | Receipt deduplicates retry; obligations already exist |
| After work claim, before result | Fence the abandoned attempt and retry with valid inputs |
| During publication transaction | Either all output/progress/outbox changes exist or none do |
| After publication, before worker acknowledgement | Committed work rejects duplicate publication |
| After graph snapshot compilation, before activation | Old plan remains active |
| After plan activation, before old worker returns | Old generation cannot publish |
| During archive upload | Local versions remain; incomplete/unreferenced upload is reclaimable |
| After upload, before manifest activation | Local versions remain; retry verifies and activates the uploaded segment |
| After activation, before local reclamation | Duplicate physical versions resolve to one logical version |
| After compaction activation, before old object deletion | Old objects remain readable for pins, then are reclaimed |
| Archive read unavailable | Work stays dirty; queries report unavailability, never an invented empty result |

Logical deletion is a mutation that causes repair. Retention expiry is an explicit loss of recomputation capability and is reported as such. Archive offloading and physical compaction are neither: they preserve logical values and must not trigger sensor output changes.

Local transaction recovery handles process and machine restart with an intact durable disk. Loss of that disk requires coordinated backups of the catalog, manifests, artifact bundles, binding history, and non-archived data. The single-node baseline provides no automatic failover. Recovery-point objectives for remote backup remain a deployment policy to measure and document.
