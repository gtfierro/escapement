# Shared implementation contract

[Dispatch](../../IMPLEMENTATION.md) · [Owners](agents.md) · [Proof](acceptance.md)

The [December 16 review](readiness-2026-12-16.md#layout-and-interfaces)
records the DuckDB layout 10 schema and implemented interfaces for this
candidate. The original design follows for context. Where the signature
or placement differs, use the reviewed implementation.
No backwards compatibility. Existing deployments migrate through Acquirium.
Preserve the logical Store contract wherever this document does not
explicitly change it.

## H0 interfaces

Retain `series::Store` and its memory oracle. Keep Parquet details below
DuckStore. The coordinator establishes the following Rust seams in one
commit. Types below specify semantics and ownership. Pick concrete
lifetimes and visibility in that commit. Keep DuckDB connections on their
owning thread. Return the existing Result types and actionable errors.

| Provider | Caller | Handoff |
|---|---|---|
| LEAD | All | Layout version and store options, module tree, feature selection, Store delegation, settings, status and error variants. Split the existing DuckStore implementation into helpers without duplicating trait impls |
| CATALOG | WRITE, READ, ENGINE | `Streams::at(name, epoch)`, living-name lookup, immutable ID to kind, staged additions and endings applied to the cache after commit, monotone ID allocation, catalog DDL and table identifiers |
| WRITE | Driver, evaluator | Ordered source operations or precomputed derived changes on Publication. A single publish transaction produces the actual net key count, epoch note and receipt mapping. Propagate that result to backlog accounting |
| ENGINE | SETTLE | `eligible_through()` and per-pass pin guard, one maintenance worker, explicit wake, stop and drain. Keep log eligibility separate from file leases |
| READ | WRITE, Store, SETTLE | `as_of(tx, epoch, selection)` and `versions(tx, through, selection, after)` with normalized stream/time bounds. Accept an existing transaction for net-change lookup. Expose unfiltered settled rows for settlement |
| FILES | READ, SETTLE, DURABLE | `plan_scan(tx, selection)`, `stage_sorted(connection, spec, rows)` returning a PreparedSet, and `install(tx, expected, prepared)`. Preparation owns new bytes, install only updates catalog tables inside the caller's transaction |
| DURABLE | READ, WRITE, FILES, SETTLE | `begin_pinned(connection)` establishes a real snapshot and generation lease. `publish_swap(expected, prepared, apply)` validates identities, owns commit and queues retirement. `apply(tx)` adds logical changes without nested commits |
| SETTLE | ENGINE, manual tests | `maintain_once(bounds, policy)` returns progress, row counts, observed settled epoch and fault. Support deterministic settle, seal, rewrite and reclaim requests using the same implementation |
| API | APP | Rust options and status exposed through PyO3, Python wrapper, error mapping, backup and offline maintenance commands. Test with a rebuilt local wheel |

H0 also defines a fixture constructor, clock and deterministic pause/fail
hooks under test configuration. Keep the existing public API operational
during extraction. Avoid a persistent parallel layout-9 code path.
`store/duck.rs` may remain the parent of `store/duck/*.rs`.
LEAD owns cross-file wiring. Each child module implements its own helpers.
Use the exact path map in [agents](agents.md).

### Build boundary

The starting Rust crate defaults to `postgres`. Python depends on it with
defaults and the Rust development dependency enables `bench`. Audit
feature unification with `cargo tree -e features -p escapement` and
`cargo tree -e features -p escapement-bindings`. Add `parquet` to the
pinned DuckDB dependency alongside `bundled` and `json`. Prove offline
COPY, read_parquet and parquet_metadata in the compiled Rust binary
and packaged wheel, with a clean extension directory and external
extension downloads disabled. The Python DuckDB probes do not prove this.

Target DuckDB-only default builds for this branch, including self dev
dependencies and Python. Keep PostgreSQL source and contract coverage
for follow-up. Keep PG identifiers and version constants isolated from
the DuckDB layout bump. Reject PostgreSQL URLs before touching the file
system in the DuckDB build. No implicit conversion of a DSN into a path.
Do not claim all-features support without running it. Inventory existing
CI/release commands that force PostgreSQL. LEAD must explicitly document
deferred jobs and the DuckDB build matrix. Do not suppress test failures,
silently change PostgreSQL stores, delete PostgreSQL tests or publish a
wheel as a compatible general-purpose release.

## Storage layout and ownership

```text
store/
    catalog.duckdb              sole transaction authority
    segments/sources/           immutable data, fresh identity per file
    segments/derived/
    staging/                    private unpublished work on same filesystem
```

Open with exclusive store ownership for the lifetime of connections,
workers and pins. Coordinate across processes, canonical path aliases
and maintenance tools. Independent processes must not collect each
other's files. Accept a new directory or a valid layout-10 store. Refuse
old files, unknown nonempty directories, incomplete stores and incompatible
settings without mutating them. In-memory fixtures may use a private
temporary directory for segment tests. They cannot pass disk gates.
Keep request identities, pending payloads, applied sequences, epoch
records, plans, modules, catalog revisions, evaluation and maintenance
metadata from Step 5. Distinguish the durable request queue from changes
to readings.

| Data | Required contents and invariant |
|---|---|
| Publication state | Layout, published epoch P, public evaluated cursor G, applied sequence and stream ID high water. Publication is its sole writer |
| Upkeep state | Explicit settled-through S, retention floor R, current physical generation V, on-disk layout parameters and maintenance progress. An empty log must not imply that a pending source epoch was evaluated |
| Streams | Stable ID, name, source or derived, lifetime [since, until). At most one live ID per name. Never reuse retired IDs. Bounds-check existing Rust u32, SQL integer, epoch and time representations |
| Change log | One net row per changed (stream, event_time, since). Both payloads NULL means a tombstone. Exactly one non-null numeric or text value otherwise |
| History | Prior non-deleted logical versions with exclusive until. Separate from files containing settled current values. Physical rewrites never change version stamps |
| Native spans | Catalog of kind, half-open event-time interval, native table identity and generation. Rows carry stream, event_time, value, text, since. Sort by stream and time within each batch |
| Manifest | Immutable file ID, relative path, format, kind, time bounds, group coverage, generation of installation, byte count, integrity digest and row count. No globs. No absolute archive paths |
| Stream ranges | Per-file stream ID, min/max event time, count and inclusive first/last row groups, computed from actual footer boundaries. Entry and file become visible in the same transaction |
| Reclamation | Superseded file references and retirement generation, or equivalent recoverable ownership record. Record logical retirement independently from unlink success |

Keep one authoritative settled owner for every key. Source and derived
occupancies are separate. For a fixed kind, a span is either native or
represented by disjoint immutable groups. The manifest must also describe
empty coverage or know how to route a new key into an absent group.
Persist the routing boundaries used when writing a span. Per-stream
presence alone cannot route a late insert. No lookup may assume current
weights, nonnegative time, contiguous IDs, a fixed number of files or
fixed row-group size.

Plan activation assigns fresh IDs to missing sources in name order,
then to missing outputs in template, instance key and port order. Keep
existing IDs and the stream ID high water across activation and reopen.
This order improves locality during builds. Readers must still support
arbitrary ID gaps and the original ordering in existing catalogs.

### Configuration and proposed starting points

| Knob | Proposed starting point | Meaning |
|---|---|---|
| Store target | Directory | Old files refused with upgrade guidance. No in-place layout migration |
| Partition interval | 56 days | Positive UTC event-time span, aligned to Monday 1970-01-05 using Euclidean division and checked wide arithmetic. Persist the alignment and width |
| Stream groups | 8 | Target count of contiguous ID ranges per kind, approximately balanced by observed rows at seal. Never split a stream between groups in one span. Fewer groups for small spans |
| Seal age | 56 days | Finite default. A complete settled span whose exclusive end is at or before UTC now minus this age can seal. Zero seals any settled span, including the current partial span on explicit flush. None keeps data native |
| Change log trigger | 1,000,000 rows | Soft trigger, not a write limit. Also schedule eligible work on idle timeout, explicit flush, import completion, reopen and advancing eligibility |
| Maintenance work | 1M log rows per settle, 4M rows per independent rewrite work unit as initial targets | Coalesce whole epochs, split standalone maintenance work by group or time. Count staged bytes, enforce headroom and report unavoidable oversize operations |
| History retention | 30 days, None for explicit unlimited | Based on commit timestamps. Does not expire current source readings or define seal age |
| Compression | Zstandard | Use a consistent physical schema and real Parquet statistics. No runtime extension downloads |

The eight-week, eight-group starting point matches the tested
[stream grouping](../stream-groups.md) and [tiered read](../tiered-storage.md)
layouts. The proposed 56-day seal age is a separate policy. It normally
leaves one complete span and the current partial span native for a live
feed. An old archive can seal fully. These are starting values for
measurement. Include a 28-day comparison and high-skew streams in H4.

Test nondefault widths, tiny limits, clock injection and disabled/zero
age. A changed seal age affects future work. Never silently reinterpret
existing bounds. Repartition or regroup through explicit rewrites,
including a many-to-many replacement. No feedback controller. Avoid
repeatedly sealing partially imported data by using an explicit bulk
policy with a final flush. A migrated write must traverse the same durable
admission, publication, evaluation and settlement path as a live write.
Direct SQL loading is a benchmark tool only.

## Logical operations

### Publish

1. Preserve request identity, digest, retry and order rules. Resolve
   operations in order. A range delete followed by a put can leave a
   value, and a later delete can suppress an earlier put. Validate
   finite numbers, text, time and ownership as today.
2. Under the existing publication turn, compare only the touched keys
   and ranges against the actual visible P in one pinned transaction.
   Use set-based SQL for bulk operations. No Rust materialization of
   every old row. Equal replacement writes no change. A range delete
   emits one tombstone per visible removed key. An absent key emits none.
   Compare numbers as the existing Value contract does, including ±0.
3. Append net changes and commit the plan, records, stream additions and
   endings, cursor, note, applied sequence, request payload removal and
   epoch atomically. Preserve retries and catalog revisions even at zero
   net keys. The note's keys count comes from actual net changes. Keep
   existing derived difference validation and Step 5 conflict checks.
   Publish caches only after success. Rollback leaves the prior epoch.
4. Activation computes no readings. Retire removed derived streams by
   closing their lifetime in one set-based operation. Never enumerate
   their old output keys on the driver. Continuing outputs remain visible
   during rebuild. A re-added name gets a fresh ID. A write to a formerly
   derived, now unowned name can establish a source. Historical lookups
   resolve the ID valid at that epoch. Reconciliation rejects stale output.

### Read

At retained epoch Q, select settled current rows with since ≤ Q and
history with since ≤ Q < until. For each key, the latest change with
since ≤ Q masks either base answer, including when it deletes the key.
Add surviving changes even if no file or active span matched. Resolve
the winner **before** value filters, limits, latest/oldest selection,
counts and paging. Honor canonical output order, duplicate requests,
empty selections, implicit all streams and strict bounds. Never let a
file-statistics shortcut resurrect a deleted latest value.

Apply one resolver to range, stream_range, edges, extent, counts, times,
versions, changed, changed_since, net-change lookup and evaluator reads.
For versions, include tombstones while deriving the next since, close
the settled version at its first replacement, omit tombstones from
output, clip ends after the requested through epoch, and retain gaps.
The evaluator can use a log-only summary when after ≥ S. Older public
comparisons must cover settled and historical transitions as well.
Preserve exact small sets and conservative large sets. For a reused
name report the full affected interval. For `changed_since` count one
transition per (stream, time, change epoch). A replacement counts once,
even across settlement. Deduplicate coincident ends and starts when
recovering transitions from history. Update trait docs, memory model
and callers together. This count sizes work and excludes metadata-only
lifetime changes. Handle a change of identity separately.

### Settle without losing the evaluator's change stream

P is published, G is the public source cursor. E is the furthest epoch
through which no unprocessed source request occurs after G. S is a
durable prefix of complete settled epochs. Invariants are S ≤ E ≤ P and
G ≤ E, with no required ordering between S and G.

- On open derive E by walking epoch notes after G up to the first
  non-pass epoch, even if it wrote zero keys. Under the publication turn
  advance through the new pass epoch when caught up. Otherwise retain
  the greater of old E and new G. A source publication alone cannot
  advance E. See the [replay analysis](../storage-experiments.md#settling-during-a-build-with-no-incoming-data).
- Pin the starting E for every live pass and **each** independent build
  before it can plan a change scan. Register, sample and release using
  the same synchronization. Release by guard on commit, discard, fault,
  cancellation and shutdown. Use the pinned boundary for source change
  summaries and the original derived read epoch for derived checks.
  Keep actual source reads at their specified epochs. Do not use the
  single active-build progress slot as the pin set.
- One upkeep connection selects S′ ≤ min(E, all in-flight E pins).
  Choose a bounded whole-epoch prefix (S, S′]. Allow a single large
  eligible epoch through, process it in bounded staging chunks and
  publish it indivisibly. Never split a logical epoch or cap source
  publication at the evaluator read budget. Drain eligible leftovers
  without waiting for a new source request. Expose blocked work.
- Derive version chains in SQL by key and since. End old settled rows
  at the first change, append replaced live intermediate versions to
  history, and write only the final live row of each key. Preserve
  unchanged rows and timestamps. For a cold key prepare replacements
  for the affected groups, including newly inserted keys. Multiple
  pending updates coalesce in one pass. Leave corrections in the log
  until that prefix can publish. No independent per-file log truncation.
- For a native span, join the complete cut to existing rows by stream
  and event time. An empty join proves the delete can be skipped for
  that span as long as the generation remains unchanged. A stream
  predicate must include every changed stream, even for deletes.
- Commit native changes, history, cold swaps, indexes, S′ and deletion
  of exactly the chosen log prefix together. Recheck expected S and V.
  A correction appended after the cut remains visible in the log. With
  no changes in a valid prefix, advancing S is still meaningful.
  A pure seal or reorganization never advances S or consumes log rows.

## Physical safety and lifetime

Use **three distinct protections**. Logical epoch leases protect readable
history. Evaluator pins protect change scans. Physical generation leases
protect files opened by a read, stream, backup or maintenance scan.
A single epoch may be served by several different physical generations.

1. One upkeep writer serializes settlement, sealing, rewrites, reclamation
   and explicit maintenance. It does expensive preparation off the
   publication turn. Readers acquire the generation gate in shared mode,
   start a DuckDB transaction, actually read catalog state to establish
   its MVCC snapshot, and register a V pin before releasing the gate.
   A bare BEGIN is insufficient. Do this before any lookup of paths,
   including a writer's as-of comparison. Use that transaction for all
   manifest, index, base, history and log reads.
2. A swap holds the same gate exclusively for validation, metadata
   publication and retirement registration. It cannot pass a reader
   halfway through registering its pin. Keep the gate short. Stage file
   bytes, index data, history inputs and heavy joins beforehand. Do not
   hold engine state, lease mutexes or the publication turn across file
   staging, channel waits or worker joins. Publication may perform its
   own transactional I/O. Define a single lock order at H0.
   No path holding the generation gate may wait for engine state.
3. Keep the V pin until the transaction and all file users finish,
   including the dedicated stream worker. While holding an epoch lease,
   the worker may close its query and transaction after copying a page
   into owned memory. Resume in a new pinned transaction at the same
   logical epoch, resolving the manifest again and continuing strictly
   after the delivered key in query order. A raw store scan without
   that lease must keep its original transaction. On cancellation disconnect,
   interrupt, join and release in an order that cannot strand a bounded
   channel. If a file is removed from V when installing V+1, readers at
   **any** older generation might still use it. Unlink conservatively
   only when the minimum pinned V is at least V+1, or no pins remain,
   and the path is absent from the current manifest. Never reuse file IDs.
4. Prepare new, unique, write-once files on the same filesystem. Finalize
   and sync each file, rename without replacing existing paths and sync
   affected directories before committing references. Validate paths,
   schema, count, row ordering, uniqueness, bounds, coverage, checksum
   and index correspondence. Use relative, internally generated paths.
   File discovery during a query always comes from the pinned manifest.
5. Publish all replacement files and their index entries, retire the old
   set and bump V in one transaction after checking the exact expected
   inputs. Support N→M, empty results, split/merge, regroup, recompress
   and partial time rewrites preserving unaffected edges. Refuse stale
   inputs. A late write always uses the log. A rewrite preserves logical
   since stamps. Never overwrite a live Parquet file.
6. Failed publication rolls back before retirement. On an ambiguous
   commit outcome, recover against the authoritative catalog before
   any deletion or retry. Startup takes exclusive ownership, recovers
   DuckDB including its WAL, validates the committed generation and
   identifies missing or damaged files before cleanup. Fail closed with
   paths and IDs. Collect only provably unreferenced owned artifacts.
   Never follow symlinks out of the root or delete unrelated files.
   A failed unlink is retriable and does not undo a published swap.

### Retention, shutdown, backup and repack

R advances by commit age, constrained by G, S, oldest required reflects
and build epochs, active reads, snapshots and leases. Serialize advancing
R with admission of new logical pins. Commit the floor first, then remove
eligible history and expired stream rows in bounded batches. Keep IDs
and routing metadata until all dependent rows have gone. Reclaim mixed
files by swap. Never remove a current reading for its age. Retiring a
derived group must not force a source rewrite. Preserve manual prune.

Expose P, G, E, S, R, oldest evaluator pin, V, file pins, log rows and
bytes, active and sealed sizes/counts, pending GC, work in progress,
backlog reason and last upkeep fault. Retry with backoff, no spin.
Stop between transactions or finish/rollback the current one. Respect
existing close, manual step and drain semantics. Explicit maintenance
flush waits for eligible work and reports blockers rather than faking
success or waiting forever on the caller's own pin.

Backup takes one pinned transaction and copies the catalog and **exactly**
the referenced immutable files to a fresh sibling staging directory.
Check the existing backup callback pins the same snapshot as the copy.
Keep pending requests, IDs, plan, cursor, version history, manifest and
sequences. Verify all relative paths, digests, reopen and resume before
publishing by durable rename to an absent destination. Refuse nesting,
aliases, collisions and partial destinations. No references back to the
source. Failure must leave the source intact and the target unpublished.

Offline repack requires exclusive ownership. Produce a separately named,
verified replacement directory, including its own file set, using the
same snapshot-copy machinery. Report actual used, reusable and on-disk
bytes. No automatic destructive cutover. An administrator can point the
service at the verified output while retaining the original. The 111 ms
catalog-only experiment excludes data copy, checks and installation.
