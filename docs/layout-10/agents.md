# Implementation assignments

[Dispatch](../../IMPLEMENTATION.md) · [Contract](contract.md) · [Proof](acceptance.md)

Use one owner per path. Rust paths below are relative to
`crates/escapement/src/` unless they start with `tests/` (relative to
`crates/escapement/`) or name a repository path. New module names are
intentional. LEAD registers them at H0 and removes the extracted bodies
from the parent as the children land. The owning worker writes and tests
the child. Where existing tests or helpers need converting and have no
owner listed here, LEAD assigns them once in the integration ledger.
Do not move another role's code while it is editing it.

Every role reads the contract and acceptance matrix. Before coding,
report the base SHA, dependencies and first failing case to LEAD. Before
returning, exercise the public path as well as helper tests. Keep work
in a private worktree, except LEAD on integration. Give the coordinator
small commits and evidence at each handoff. Leave the status of a gate
open whenever a dependency, test or result is missing.

## LEAD — integration and shared contracts

**Own** the integration worktree, manifests, lockfiles, build and CI
selection, `error.rs`, `series/{store,error,mod}.rs`, `store/{mod,duck}.rs`,
test module registration, the integration fixture entry point
`tests/store/layout10.rs`, planning docs and ledger. Own `lib.rs` through
H0, then transfer it explicitly to ENGINE. Own unassigned compile fixes.

**Start** on the seed. Read the older reports for context. Verify git
bases, free space, build tools, feature trees and available workers.
Dispatch FILES, QA and REPLAY early. Record the actual machine and clock
for each lane. Assign backup reviewers. Author the shared options, type
definitions and method signatures from the contract. Fix the lock order,
error categories, test clock, pause points, fixture API and DDL names
with their owners. Keep tests callable outside unit-test cfg where needed
through a test feature. No production fault backdoor.

**Deliver** H0 as a buildable commit with a real bundled round trip,
one set of trait methods and test harness registration. Issue the SHA
and refreshed prompts. Dispatch the remaining roles in dependency order.
Merge the first working path into one H1 test using public Store calls
and deterministic maintenance controls. Integrate and review each gate.
Keep the app SHA, wheel hash and run report tied to the candidate.

**Prove** a clean DuckDB build, explicit refusal of PG URLs and old
layouts, the H1 scenario, all H2–H5 evidence and a clean diff. Review
WRITE with READ, ENGINE with SETTLE, and FILES with DURABLE. For a failed
gate report the first reproducer, owner, impact and rerun required.

## CATALOG — schema, names and stream lifetime

**Own** `store/duck/catalog.rs`, `store/current.rs`,
`series/{streams,types}.rs`, `admission.rs`, `query.rs` and
`tests/store/layout10_catalog.rs`. Coordinate changes to query selection
with READ. DURABLE owns directory and recovery checks before schema open.

**Start** at H0 with a schema diagram, type conversions and table names
for the other providers. On a smaller team start this design on the seed.
Supply the initial creation transaction before adding cache changes.

**Deliver** the full DuckDB schema including state, indexes, lifetime,
log/history, routing, physical generations, retirement and native span
tables. Preserve durable Step 5 state. Add epoch-aware name resolution,
one live name, monotone IDs, set-based stream endings and staged cache
deltas. Expose versioned stream selection for explicit and implicit reads.
Agree timestamps and commit-time indexing with SETTLE.

**Prove** create/reopen, legacy refusal without writes, name reuse across
epochs, failure before cache update, new key into an empty group, retired
highest ID after pruning and reopen, ID overflow, and isolation of source
and derived spans. Check that large activation does no per-reading work.

## FILES — real Parquet and lightweight index

**Own** `store/duck/{segments,index}.rs` and
`tests/store/layout10_files.rs`. LEAD integrates dependency and module
edits. Supply on-disk schema, prepared replacements and scan lists.

**Start** on the seed with the offline Rust smoke case. Give LEAD the
minimal manifest change immediately. Agree relative paths, identities,
row-group index fields and fsync ownership with CATALOG and DURABLE.

**Deliver** a streaming sorted writer, measured row weights for contiguous
ID groups within one kind and span, file validation, unique final paths
and durable installation of bytes before manifest publication. Implement
manifest selection by bounds and stream presence, batched parameterized
file scans, per-stream index creation from actual footer boundaries, and
transactional metadata install. Support disjoint and empty outputs.
Report files, row groups considered and bytes, separating estimates from
measured I/O. Keep index size proportional to occupied stream/file pairs.

**Prove** bundled COPY, metadata and read without downloads, skewed and
sparse runs crossing row groups, single huge stream, tiny files, missing
groups, negative times and boundaries, sorted uniqueness, quotes in paths,
bad footers, invalid coverage and stale expected sets. Compare pruned
reads with independent full scans. No directory scan in the read path.

## READ — query resolution and streaming

**Own** `store/duck/read.rs`, DuckDB helpers in `store/sql.rs` and
`tests/store/layout10_read.rs`. LEAD delegates the existing DuckStream
and stream_worker entry points. Leave shared PG SQL isolated.

**Start** at H0 with the fixture and resolver signatures. Send WRITE a
transaction-reusing touched-key lookup. Send SETTLE an unmasked base
scan. Use DURABLE's snapshot guard before manifest lookup.

**Deliver** one logical resolver over native, selected files, history
and log. Cover all Store queries listed in the contract, selection,
paging, aggregates, masks, versions, changes, lifetimes and true bounded
streaming. Batch adjacent evaluator reads. Keep one transaction and file
pin across all pages. Preserve cancellation and error propagation.

**Prove** the hand oracle before and after each physical transition,
filtered latest after overwrite, delete gaps, newly inserted cold keys,
duplicate selections, crossing windows, no base match, historical names
and a held backpressured stream across swaps. Compare the query plans
for a narrow read and a sweep. Account for any full scans.

## WRITE — publication and net changes

**Own** `driver.rs`, `series/{changes,view}.rs`, `store/duck/publish.rs`
and `tests/engine/layout10_write.rs`. ENGINE updates repair callers.
LEAD owns Publication and the Store result type.

**Start** at H0 by tracing admission through source and derived commit,
including when the existing note gets its key count. Agree the ordered
input representation and post-commit result with ENGINE and LEAD.

**Deliver** set-based touched-key comparison in the publishing
transaction. Preserve ordered puts, range deletes, replace semantics,
duplicates, zero-key epochs and idempotent request recovery. Atomically
persist the actual net count, note, receipts, stream lifetimes and log.
Keep evaluator-produced differences validated. Do no settlement, file
rewrite or derived computation in the driver.

**Prove** mixed overlapping requests, same-value replacement, text,
±0, empty or absent delete, conflicting request digest, 100k delete and
unchanged replace, giant epoch bounded staging, cache rollback, and
admission across process death. Trace actual net counts through to status.

## ENGINE — evaluator safety and maintenance lifecycle

**Own** `lib.rs` after H0, `evaluator.rs`, `repair/`, `leases.rs`,
`upkeep.rs` and `tests/engine/layout10_engine.rs`. Publish the pin and
scheduler API early. Preserve Step 5 scheduling.

**Start** at H0 with a state-transition test for P, G, E, S and per-pass
pins. Trace source notes, derived read epochs, reorder and discard paths.
Agree with SETTLE on eligibility sampling and logical retention barriers.

**Deliver** recovery and updates of E, guard-based registration for live
and both build passes, safe changed-since boundaries and current request
accounting. Own one background upkeep worker, explicit maintenance and
manual mode, configuration validation, status, wakeups, error backoff,
drain and close. Keep admission of epoch readers atomic with floor moves.

**Prove** the two-build ordering schedule, no-input drain, pending zero-key
and activation recovery, G behind S, fault and retry, cancellation,
blocked maintenance, prompt close and pinned snapshots. Verify pass read
budgets and derived correctness during independent live writes.

## SETTLE — settlement, sealing, rewrites and retention

**Own** `store/duck/{settle,compact,retention}.rs` and
`tests/store/layout10_settle.rs`. Use the FILES prepared set and DURABLE
swap, including for retention of mixed files.

**Start** at H0 with a pure prefix planner, SQL version-chain fixtures
and synchronous calls for H1. Connect ENGINE scheduling as soon as the
synchronous path passes. Agree deterministic clock and policy controls.

**Deliver** bounded whole-epoch settlement with staged history, native
updates and selective cold replacement in one commit. Implement age-based
automatic sealing, explicit flush after bulk load, regrouping, splitting,
merging, recompression, duration retention, manual prune, small native
cleanup batches and disk headroom accounting. Isolate background work
from input commits. Track throughput and rewrite amplification.

**Prove** multiple generations per key, tombstones, empty and oversized
epochs, a concurrent suffix, a stale plan, zero and disabled seal age,
cross-boundary many-to-many rewrites, retention under leases, mixed live
and retired groups, no source rewrite for derived-only retirement, and
no busy loop when blocked. Check exact log deletion and history bounds.

## DURABLE — ownership, swaps, recovery, backup and repack

**Own** `store/duck/{generation,recovery,backup}.rs`,
`tests/engine/layout10_durable.rs` and the internal directory lock,
physical lease and transaction APIs. FILES syncs prepared data. You
verify durability before publishing and own GC and backup sync.

**Start** at H0. Supply the pinned transaction and expected-generation
swap APIs before recovery tooling. Review the lock order with LEAD.
Coordinate deterministic crash points with QA.

**Deliver** exclusive store ownership, generation gate and RAII pins,
atomic validation and commit, conservative retirement, startup recovery,
integrity checks, safe orphan removal and retry. Implement pinned
standalone backup, verified offline repack and disk accounting. Expose
operations through LEAD and API. Handle ambiguous commit results safely.

**Prove** every fault row in acceptance.md with QA, process contention,
path aliases, held readers two generations old, streaming cancellation,
backup concurrent with writes and swaps, pending requests after restore,
bad digest, missing file, symlink escape and failed unlink retry.

## QA — independent oracle and adversarial integration

**Own** `tests/support/{contract,memory}.rs`,
`tests/common/{fixture,faulty}.rs`, `tests/common/store/mod.rs`,
`tests/store/layout10_oracle.rs`, `tests/engine/layout10_crash.rs` and
QA harnesses under `benchmarks/layout10/qa/`. LEAD registers targets.

**Start** on the seed. Capture current DuckDB contract results and
expected cases independent of the new SQL. Hand the reference fixture
and failpoint names to producers before they implement. Preserve existing
laws and test the oracle against hand-derived answers.

**Deliver** deterministic interleavings, bounded randomized replay
across reopen, independent physical invariants and subprocess crash
tests. Add a verifier for backup, manifest and index coverage. Keep tiny
test cases suitable for CI. Shrink every failure into a saved regression.

**Prove** full coverage of the acceptance matrix on the candidate,
including failures in early and late phases. Return counts, seeds, exact
commands and unresolved races. Audit ignored and feature-excluded tests
against the original list. A zero-test filter fails the check.

## API — binding, wheel and user documentation

**Own** `crates/python/` except Cargo manifests, `scripts/python_api.py`,
`scripts/smoke_wheel.py`, `docs/{storage,model,python,execution,api}.md`,
the repository README and examples. LEAD handles workspace CI.

**Start** after H0 with the constructor and returned status schema.
Share a typed Python usage example and local wheel location with APP.
Verify the built native library's provenance in a clean environment.

**Deliver** directory open, settings, retention seconds or None, seal
controls, bulk completion, deterministic maintenance, status, errors,
backup and repack via PyO3 and Python. Remove obsolete history_epochs
and compression options from the DuckDB API. Document directory handling,
history loss on migration, manual mode, pin safety and maintenance faults.
Regenerate docs. Keep CPU and I/O waits outside the GIL.

**Prove** newly installed release wheel works offline in a fresh process
without a Python duckdb import, actually seals and reads files, closes a
blocked stream, backs up, restores, rejects an old file and PostgreSQL
URLs, and validates bad options. Run Python tests, docs checks and tanks.

## APP — Acquirium consumer and migration rehearsal

**Own** a separate Acquirium worktree from local `scaling/remove-change-feed`
at `e9e32e15c2f50df55c4062204b6180e8aaca0464` (PR 161).
Use `/home/gabe/src/acquirium` only to inspect refs and create a separate
worktree. Preserve the user's checkout and unrelated changes. Own the
consumer's core, server configuration, manager, transforms, CLI, tests
and migration documentation. Do not edit the nested Escapement repo.

**Start** after H0 with API's settings example. Inventory existing path
markers, dependency pins and tests. Locate the external migration
command separately. The local consumer base lacks the high-level
`src/acquirium/migration.py` found at `origin/develop` commit `2fd4e651`.
Verify compatibility in an isolated fixture. Do not merge an unrelated
branch or assume the command or a public wheel is installed.

**Deliver** a directory default with detection of a legacy
`escapement-epoch.duckdb` before creating anything, memory limit, duration
and tier settings, removal of obsolete refresh/freshness assumptions,
receipt and canonical fallback behavior, 200/202 reload status, and
compilation outside the semantic lock with revision revalidation.
Document a local wheel override and migration through ordinary ingest.
Keep deployment and published dependency changes separate.

**Prove** focused core and manager tests plus consumer unit tests using
the Makefile test list through `uv run --no-sync pytest`. Rehearse
fresh migration, source and derived checks, pending receipt recovery,
restart and rollback on a disposable fixture. If the external tool cannot
run against this combination, give exact evidence and keep that gate open.

## REPLAY — independent performance evidence

**Own** `benchmarks/layout10/` except `qa/` and timestamped external
scratch reports. No engine changes or edits to archived results. You
are the sole large benchmark operator across the team.

**Start** on the seed. Inventory available data and runtime, confirm
space and lock coordination and prepare a small synthetic fixture. Use
the SQL probes as controls. Collect baseline read cases and expected
digests independently. Do not tie up the benchmark lock while coding.

**Deliver** a reproducible runner for the actual release engine, inputs,
request traces, raw timing and resource logs, summaries and assertions
specified in acceptance.md. Exercise bulk-only, mixed, ongoing streams,
historical corrections, reclamation and rebuild under load. Rehearse a
scaled run before launching the full run.

**Prove** H3 smoke and H4 scale results on the exact SHA and wheel.
Compare native-only policy with hybrid, report sample counts, latency
distributions, errors, storage and backlogs. Keep source and derived
results separate. Report a partial or missed target without relabeling
it as a pass. Hand LEAD the command and isolated output directory.
