# Layout 10 integration ledger

[Dispatch](../../IMPLEMENTATION.md) · [Contract](contract.md) · [Gates](acceptance.md)

The [migration and rollback rehearsal](rollback-2026-12-16.md) covers interrupted copy, recovery of the five queued incident writes on fresh stores and the H5 hold.

The [December 16 readiness review](readiness-2026-12-16.md) records
the layout and interface review, physical row checks, packaged hourly
comparison, archive-scale restore and remaining release work. Its gate
decisions supersede the earlier progress reports.

The [Phase 2 mixed replay](phase2-2026-12-15.md) tracks the full hybrid
workload and verification results. The [hourly audit](hourly-audit-2026-12-16.md)
explains the digest change and the remaining constant-signal issue.

The [Phase 1 validation report](phase1-2026-12-15.md) tracks the pinned
release wheel, resource controls, crash and retry tests, extended seed
coverage and open acceptance gates. It supersedes earlier gate summaries.

The [sustained trials](sustained-2026-12-15.md) cover 20k and 100k samples/s during settlement and native retirement. Both drained and verified after reopen. The higher rate exposed longer waits for complete means.

The [sampling study](sampling-2026-12-15.md) compares source throughput,
complete batched means and Acquirium driver timing on short fresh-store runs.

The [checkpoint and delete timings](retirement-costs.md) separate
live commits performing checkpoints from live inserts waiting for
another thread's checkpoint. Both affect the dense retirement tail.
The [recurring checkpoint study](checkpoint-cycles-2026-12-16.md)
checks 16, 64 and 256 MiB thresholds through multiple WAL rotations
and verifies recovery after unclean exits.

The [stabilization report](stabilization-2026-12-15.md) covers resumable
DuckDB scans, fresh inserts and the short archive and retirement trials.
Use those fixtures to screen changes before a populated-store run. Dense
retirement remains above the live commit budget.

The [statement profile and DuckDB probe](reader-internals-2026-12-15.md)
identify undo traversal on frequently updated state rows as a cause
of the paused-reader slowdown.

The [reader controls](reader-controls-2026-12-15.md) show that writes
remained slow after retirement when an Arrow scan was paused. A snapshot
lease alone behaved much like the empty control.

The [FIFO rebuild study](fifo-rebuild-2026-12-15.md) covers held Arrow
readers, temporary storage and live latency in twelve full trials.
Rebuild remains opt-in for profiling. H4 is open.

The [checkpoint and delete controls](retirement-controls-2026-12-15.md)
include nine runs of dense retirement and recovery. None met the p99
target. The checkpoint and deletion defaults remain unchanged.

The [December 15 maintenance replay](maintenance-turns-2026-12-15.md)
tests the FIFO scheduler now in normal builds. The earlier
[reclamation experiments](reclamation-experiments-2026-12-15.md) cover
the fixed pause and rebuild prototypes. The [selective retirement
study](selective-retirement-2026-12-15.md) measures how payload and
obsolete fraction change the result. Bounded deletion remains the default.

The [December 14 integration report](closeout-2026-12-14.md) covers
the combined durability checks, Acquirium, cross-version migration and
the first native source publication measurements. Earlier dispatches
below describe the work at their individual revisions.

See the [scale validation report](validation-2026-12-13.md) for the first
release-wheel replay on archived sources and the randomized disk run.

## Directory-store integration · 2026-12-13 · Neutra

**Current scope.** The public DuckDB store uses layout 10 in this worktree.
Open a fresh directory whose parent exists. Never point it at the original
archive. The PostgreSQL schema stays at 9. The shared transition count now
counts a replacement once per key and epoch. This integrates the QA
expectations from `e1c120b`.

**H1 manual crossing.** The physical implementation starts at `6ca5e4b`.
The Rust test `store::layout10::crossing_stream_survives_replacement_and_relocation`
applies Q1–Q5 through the public store using an explicit evaluated cursor.
It compares retained ranges, numeric edge searches and versions to the
independent oracle. Q1 verifies a real Parquet footer, stream range and native
row. The Q1 stream pauses after path selection, Q4 publishes during the Q3
settlement and a second swap precedes reader release. The old file remains
readable, then collection reclaims both retired files. The backup and renamed
original both reopen with the full retained history.

The physical tests also exercise empty derived groups, unmodified neighboring
files, failed transactions, corrupted bytes, missing index rows and interrupted
collection. A separate process exits after file rename, before swap commit
and after commit. Each reopen must find one complete generation and the
expected log suffix. No production configuration enables these test hooks.

**Driver check.** `manual_driver_crosses_sealed_and_native_spans` repeats
the trace using real request receipts and the durable evaluator cursor after
each manual step. It checks the independent model on both sides of explicit
maintenance and again after reopening.

### Verification

The Rust storage implementation under test is
`b461b1d698894d04f340cec559caa48a90e13a68`. The additional driver test is
`7996c786fbab56e07040bdf8db7b7f1d3094ccd8`. The integration target is
`.claude/layout10-target` under the original checkout. The worker interpreter
is the Step 5 Python environment. Logs below are relative to
`../layout10-logs/` from this worktree.

| Run | Evidence |
|---|---|
| `full10e.log` | 54 unit, 344 integration, 1 bundled Parquet and 4 policy tests passed. The 14.5-million-reading Benicia fixture was ignored by default |
| `driver10.log` | All 11 layout 10 integration tests passed with the added driver fixture. This overlaps the preceding run |
| `bind10b.log`, `python10c.log` | 27 tests passed with the locally built extension and current Python source. Polars issued one FutureWarning. No wheel was tested |
| `clippy10.log`, `checkpg10.log` | Clippy clean with warnings denied. PostgreSQL feature compile check only |
| `h1-tree.txt`, `h1-python-tree.txt` | Both feature trees contain bundled JSON and Parquet support |

```sh
export ESCAPEMENT_PYTHON="$(realpath ../step-5/crates/python/.venv)/bin/python"
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib --test escapement --test layout10_parquet --test layout10_policy
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement layout10
cargo clippy --locked --offline --release -p escapement --no-default-features --features bench --lib --tests -- -D warnings
cargo check --locked --offline --release -p escapement --features postgres,bench --lib --tests
cargo build --locked --offline --release --workspace --no-default-features --features escapement/bench --lib --tests
export PYTHONPATH="$(mktemp -d)"
mkdir "$PYTHONPATH/escapement"
cp crates/python/python/escapement/__init__.py "$PYTHONPATH/escapement/"
cp "${CARGO_TARGET_DIR:-target}/release/lib_native.so" "$PYTHONPATH/escapement/_native.so"
uv run --no-cache --offline --no-project --python "$ESCAPEMENT_PYTHON" python -m pytest -q crates/python/tests
```

### Automatic maintenance · 2026-12-13 · Neutra

The engine now chooses a whole-epoch prefix under independent pass pins.
The background worker drains eligible changes, seals native spans,
collects retired files and advances duration retention. Explicit flush
and synchronous pruning use the same writer. On restart, epoch notes
distinguish a pass-only suffix from an unevaluated source publication,
even when that publication wrote no keys. Python exposes the
physical settings and progress counters. See [storage](../storage.md).

The Rust implementation is `25f2b4b` and the Python controls are at
`84cf86c`. The commands in the preceding section reproduce the main
checks. The results below supersede the manual-only test totals.

| Run | Result |
|---|---|
| `h2b.log` | 54 unit, 351 integration, 1 codec and 4 policy tests passed. One ignored 14.5-million-reading fixture |
| `h2-schedule-{1..5}.log` | Six scheduler tests passed five additional times with three test threads. Includes concurrent correction, paused live pass, two builds, failed seal retry, age retention and synchronous pruning |
| `h2bindb.log`, `h2pythonb.log` | 29 Python tests passed against the locally built extension, with one Polars FutureWarning |
| `h2clippyb.log`, `h2-finalcheck.log`, `h2-production-check.log` | Clippy with warnings denied, workspace test check and release library check without bench features passed |

The row trigger is configurable. The one-second batching interval and
30-second idle wake are initial implementation choices. The tests establish
correctness on these fixtures and do not establish optimal timing. The
30-day default history window uses commit timestamps. Set `retention=None`
in Python when the application needs unlimited history.

### Stream retirement · 2026-12-13 · Neutra

DuckDB now closes an absent derived name in the plan transaction. It
computes the difference by output name across the whole plan, so a
continuing output keeps its ID. Admission projects the same change across
pending activations. Snapshot lookups follow the name's chain of IDs at
the requested epoch. A removed name is absent from `describe` until a
write or activation establishes a new ID. The evaluator compares IDs
even if a withdrawal and reactivation leave identical plan text.

Activation writes no per-reading tombstones for the removed streams.
A name-based `changed_since` comparison invalidates the whole timeline
when the old ID ends. Raw transition counts exclude these endings.
Versions refer to the lifetime visible at the requested endpoint.

Upkeep waits for both R and S to reach the exclusive end. Each turn
replaces one affected derived group, deletes up to 100,000 rows from
one native derived span or removes up to 4,096 expired catalog entries.
These batch sizes are initial choices. The sparse index identifies mixed
groups that need a rewrite and wholly retired files that need no decode.
The usual generation pins protect superseded files. Native DELETE frees
space for database reuse. Offline repack can then produce a smaller
replacement directory.

The new `retired_names` table preserves the ID and name needed by plan
history below R. Reopen checks the allocator against both dictionaries.
Create a fresh directory when testing this schema. Earlier experimental
layout 10 directories lack the table. PostgreSQL retirement is deferred.

The four `engine::retirement` tests cover rollback, reuse, a continuing
output during rebuild, a late live pass, a paused build, native cleanup,
a failed mixed rewrite and retry, an empty replacement, stable source
file IDs and digests, reopen and high-water ID protection. The independent
memory model and randomized snapshot and feed checks now track lifetimes.

A separate small Python run in `retire-cycles.sh` kept snapshots of
12 successive derived lifetimes. After a source claimed the name, the
snapshots returned their 12 distinct values. Releasing them allowed
pruning to epoch 85. The backup reopened at epoch 86 with one source
file, the new value and all 12 historical instance rows. The script and
`retire-cycles.log` are local in `../layout10-logs/`.

| Final run | Evidence |
|---|---|
| `retire-final.log` | 55 unit, 355 integration, 1 bundled Parquet and 4 policy tests passed. The 14.5-million-reading Benicia fixture remained ignored |
| `retire-final-bind.log`, `retire-final-py.log` | 30 Python tests passed with the rebuilt local extension. Polars issued one FutureWarning |
| `retire-final-clippy.log`, `retire-final-pg.log` | Clippy passed with warnings denied. PostgreSQL feature compilation passed without a runtime trial |

### Orphan recovery and offline repack · 2026-12-13 · Neutra

A separate DuckDB connection commits a `staged_segments` entry before
COPY can write data. The manifest swap removes that entry atomically.
After WAL recovery and validation of all committed files, startup collects
unpublished files identified by the journal. The physical writer also
retries cleanup between turns. Collection checks both possible names,
the file identity, the active manifest and the retirement queue. It
syncs the directories before forgetting the entries. Backup and repack
copy neither pending file cleanup queue into the finished store.

Unjournaled files and replaced paths are left alone. This includes files
from older experiments and any empty staging file left by a crash before
registration. An interrupted backup may leave an unpublished temporary
directory beside its destination. The store does not scan arbitrary
backup parents. Earlier experimental layout 10 stores without this new
journal require a fresh migration.

With the engine stopped and all snapshots and readers released, run
`Engine.repack(source, destination)` in Python or
`DuckStore::repack(source, destination, &options)` in Rust. Repack takes
exclusive ownership, reads the saved span width, checkpoints the source
and builds a separate directory using the backup machinery. The source
retains its logical data, pending requests and identity. After an
independent reopen and segment verification, a read-only attachment
allows exact comparisons in both directions with `EXCEPT ALL`, one table
at a time, including native spans. Allow space for both copies and any
DuckDB spill files. Only a verified copy gets the requested final name.
Switching the service and retiring the original are operator decisions.

The crash test exits at seven boundaries from before COPY through
swap commit. It checks both the manifest and the files after restart.
Recovery tests exercise failed unlinks, a replacement during collection,
unrelated files, a symlink and a damaged active file. Repack tests cover
ownership, missing and nested paths, collisions, verification failure
after changing a pending request, and resumption after moving the source.

[The disk fixture](../../benchmarks/layout10/qa/repack.py) loaded 30,000
seeded text readings, closed and reopened the store, deleted 29,000
and pruned their history. Both policies preserved all 1,000 surviving
values at epoch 22. The check summed allocated file blocks independently
of the API and verified Parquet filenames and digests. The final run
in `repack-measure.log` produced the following byte counts.

| Policy | Source on disk | Source reusable DuckDB blocks in bytes | Replacement on disk | Reduction |
|---|---:|---:|---:|---:|
| Native | 15,216,640 | 9,699,328 | 2,633,728 | 82.7% |
| Immediate sealing | 12,607,488 | 9,437,184 | 3,170,304 | 74.9% |

The sealed case retained the same 272,732 bytes of live Parquet data.
The replacement had zero free DuckDB blocks in both cases. These are
measurements of a small fixture with heavy deletion. Checkpoint timing
can change the source allocation. An earlier native run measured
16,003,072 bytes before and 2,633,728 after. While retaining the original,
budget for the sum of both directories plus temporary verification space.

| Final run | Evidence |
|---|---|
| `repack-final.log` | 57 unit, 358 integration, 1 Parquet and 4 policy tests passed. The 14.5-million-reading Benicia fixture remained ignored |
| `repack-final-bind.log`, `repack-final-py.log` | 31 Python tests passed against the rebuilt local extension. One Polars FutureWarning |
| `repack-final-clippy.log`, `repack-final-pg.log` | Clippy with warnings denied and the PostgreSQL feature compile check passed. No PostgreSQL runtime trial |

**Remaining gates.** H0 still needs the final schema and interface review.
H2 remains open for bounded staging of very large epochs, deeper
observability, the full randomized matrix and the full automatic crossing
trace with a held reader.
H3–H5 remain open for the rest of the crash matrix, the packaged wheel,
consumer migration and full bulk and mixed replay evidence. These
fixtures establish no deployment-scale performance estimate.

## Derived build slowdown

The [Dec 14 replay](derived-growth-2026-12-14.md#full-replay-results)
cut combined build time from 11 h 26 min to 4 h 13 min. Both plans
matched the batched control. New derived streams now receive IDs in
instance and port order. DuckDB skips empty native deletes and uses
bounded stream lists for sparse cuts. All three changes are enabled
in ordinary builds. The source ingestion investigation remains open.

## Investigate bulk source ingestion

The [first paired runs](closeout-2026-12-14.md) cover items 1 and 2
on synthetic mixed traffic. Repeat on the archive before changing defaults.
In the first 606 completed groups of the 904b64c replay (592.8 million
readings), the importer spent 41.4% of elapsed time submitting writes and
50.2% waiting for the last source confirmation after each group. These
are importer wall times. Publication overlaps admission, and confirmations
include observer queueing. The trace alone cannot identify the slowest
engine operation. See `.claude/layout10-validation/derived-polars/full-hybrid/events.jsonl`.

1. Time Arrow conversion, request serialization and durable log commits
   separately from stream lookup, difference calculation, key checks,
   DuckDB staging and publication. Measure observer delays separately.
2. Compare the [replay loader](../../benchmarks/layout10/replay.py)'s
   drain every 16 requests with a sliding window of 16 outstanding
   requests. Keep the same shard boundaries and verification barriers.
3. If per-reading work dominates, compare columnar ingestion with the
   current path on identical bulk and mixed inputs. Track rows/s, live
   write p99, memory and settlement backlog. Verify matching digests
   after reopen, receipt ordering and crash recovery.

## Earlier work

The following dispatch describes the first build, before the layout switch.

## First dispatch · 2026-12-13

The starting SHA is `58f540f3a089fd10a04de3f82677949291b7c9c8`.
LEAD integrates on `scaling/step-4`. FILES, QA and REPLAY work in
sibling worktrees on `layout10/files`, `layout10/qa` and
`layout10/replay`. The initial Rust build uses the release profile and
integration-only target at `.claude/layout10-target` under the original checkout.
Each additional worktree needs its own target directory. The first
shared-target rerun used the FILES library without the integration
publication callbacks. Discard the results in `kickoff.log`. The
integration rebuild cleared Escapement artifacts while retaining bundled
dependencies. Feature inventories and test logs are in `../layout10-logs/` relative
to the integration worktree. Do not run timed workloads during builds.

The first build still opens the Step 5 schema. The policy and interfaces
below precede the layout switch. The H1 disk test must run on a fresh
layout 10 directory. Use the gate ledger in acceptance.md for signoff.

## Shared interfaces

- LEAD owns `store::Options.storage` of type `StoragePolicy` and
  `Options.hooks` of type `Hooks`. Rust durations here are UTC
  nanoseconds. Use `span(time)` only for previously unrouted times.
  Existing catalog boundaries always take precedence. Check
  `can_seal(span, now, flush)` only after the span has settled.
- QA and producers share a per-store callback `Hooks::at(phase)`.
  Under the bench feature, `Hooks::new(clock, phase)` takes two shared
  closures. The default clock is the engine clock. Hooks are never
  configured by an environment variable in the engine. Publication
  pauses at `publish.before_commit` and `publish.committed`. The latter
  is after durable commit and before the cache notification. Only the
  first can abort the transaction.
- FILES owns `duck::segments::TABLES` with `segments` and
  `stream_ranges`, and the helpers `segments::stage_sorted`,
  `segments::install` and `index::plan_scan`. Use the trusted input
  columns `stream INTEGER, event_time BIGINT, value DOUBLE, text VARCHAR,
  since BIGINT`. SegmentSpec uses kind, half-open event-time interval,
  inclusive first_stream and last_stream and target groups. The caller
  owns the encompassing transaction and the file retirement queue.
  CATALOG owns span coverage, including sealed spans with zero files.
  A newly occupied ID gap must not overlap either adjacent group.
- DURABLE creates `staging/`, `segments/sources/` and
  `segments/derived/` before staging, and owns recovery. FILES emits
  `stage.before`, `stage.written`, `stage.synced`, `stage.renamed`
  and `stage.dir_synced`. Read pauses are `read.snapshot` before pin
  registration and `read.paths` after lookup but before file open.
  Publication of replacements emits `swap.history`, `swap.index`,
  `swap.log_deleted`, `swap.before_commit` and `swap.committed` at
  applicable boundaries.
- QA's `tests/store/layout10_oracle.rs` provides `hand_trace(boundary)`,
  `seeded_trace(seed, steps)` and `Oracle::apply(epoch, ops)`. Use the
  actual receipt epochs. Compare key transitions, counting a same-epoch
  replacement once. Verify the query both before and after settlement.
- API and REPLAY use Python keyword arguments `partition_interval`,
  `stream_groups`, `seal_after`, `retention`, `change_log_rows`
  and `max_request_bytes`. Python durations use seconds. Preserve the
  4 MiB default request byte limit. Full replay can explicitly raise
  this to fit long stream names in 100k-row requests. Implement
  `engine.flush()` and expose `published`, `evaluated`, `eligible`,
  `settled`, `retention`, `generation`, `change_log` (rows),
  `sealed_files` and `upkeep_fault` in status alongside existing fields.
  These bindings are dependencies for real replay. Do not time an older
  wheel and attribute its results to the candidate.

## Build coverage

The default backend and binding select bundled DuckDB with JSON and
Parquet. PostgreSQL remains opt-in. The development dependency on the
PostgreSQL test server can still compile without enabling that backend.
`make test`, CI's workspace lint and tests, and the MSRV job still use
all features. The TimescaleDB job explicitly enables postgres. The
DuckDB-only release test commands in acceptance.md are the independent
layout 10 gate. Record results of all-feature jobs separately.

## H1 integration order

1. CATALOG defines the new initialization SQL alongside the existing
   request, epoch, plan and record tables. Use `upkeep_state` with
   `settled` and `generation`, `spans` with `kind, lo, hi, native_table`
   (NULL native_table denotes sealed), `change_log` with the same five
   columns as the segment input, and `retired_segments` with
   `file_id, path, kind, retired_at`. A tombstone has no value payload.
   Include `segments::TABLES` in the creation transaction. Store layout,
   routing width and origin independently from runtime policy. Keep the
   PG layout number unchanged. Change the accepted DuckDB layout only
   together with its new schema and directory opener.
2. DURABLE owns the generation gate and the retirement transaction.
   Take the maintenance writer before preparing a swap. Readers acquire
   the existing retention gate before the generation gate when both are
   needed. Within the generation gate establish the DuckDB snapshot,
   read V, then take the pin map mutex to register. A swap takes the
   generation gate exclusively and never waits for an engine lock.
   Release pins using the map mutex alone. Copy eligible retirement
   candidates while protected and unlink outside both gates. Never wait
   for an old reader inside a swap.
3. READ consumes `index::plan_scan` on the caller's pinned connection,
   binding `ScanPlan.paths` in order. WRITE and SETTLE reuse the same
   snapshot resolver and never open another transaction in it. Freeze
   the ordered publication result and Store maintenance signatures with
   the three owners before editing those callers.
4. The H1 fixture must observe sealed file IDs, pinning across an actual
   replacement, the retained Q1–Q5 histories, survival of a concurrent
   suffix and independent reopen. Reuse the QA helper functions and
   [phase schedule](../../benchmarks/layout10/qa/README.md).

## Outstanding at the first dispatch

- The DuckDB file path and layout 9 publication path remain active until
  the directory switch. The FILES code is exercised directly in Rust
  tests but has no engine callers yet. Expect unused-code warnings until
  READ, SETTLE and DURABLE are connected. Do not mask the warnings.
- Linux directory sync is the tested path. DURABLE must address Windows
  directory durability and verify it independently before claiming
  platform coverage.
- No candidate wheel, migration rehearsal, full replay or rollout has
  occurred. Leave H0 open until shared schema and all Rust interfaces
  are integrated. The default layout cannot pass H1 yet.

## First-dispatch verification on Neutra

The Rust source for these checks is at `96e204d`. Tests ran in the
release profile with locked offline dependencies. The full integration
log is `../layout10-logs/integration-only.log`. Reproduce with a fresh
target directory owned by this worktree.

```sh
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib store::duck
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test layout10_parquet
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test layout10_policy
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement layout10
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement store::contract::duckdb
```

The seven segment tests include a 500,031-row fixture checked both ways
against the input after reopen. The offline Rust codec test verifies
Zstandard, real footer metadata and both payload types. Four policy tests
cover routing, eligibility, validation and DSN refusal. Six QA tests
include a manual-engine disk replay and subprocess termination on both
sides of publication. The 18 existing contract checks cover the Step 5
DuckDB implementation.

The first dispatch left `e1c120b` pending for the SQL and trait change.
It deliberately failed the old replacement-count rule if picked alone.

All 36 focused Rust checks passed in the clean integration rerun on
Neutra. The tests exercise the Parquet helpers and existing engine
separately. The real native plus sealed crossing test remains outstanding.

Nine independent replay tests and a metadata-only preflight passed
at `698fc5e`. The preflight used CPython 3.12.14, recorded the local
asset inventory in `../layout10-logs/preflight.json` and did not open
the archive. Run the helper tests independently of a candidate wheel.

```sh
cd benchmarks/layout10
uv run --offline --no-project --no-cache --python /home/gabe/data/escapement-exp-2026-12-10/venv312/bin/python python -B -m unittest test_replay
```
