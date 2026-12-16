# Acceptance and release evidence

[Dispatch](../../IMPLEMENTATION.md) · [Contract](contract.md) · [Owners](agents.md)

See the [integration ledger](integration.md) for current results. The table
below records handoff status. A prototype test shows feasibility only. Require real DuckDB storage
and Parquet bytes at every integrated gate. Run all destructive and fault
cases in new, disposable directories. Use public APIs for mutations except
for explicit test hooks, corruption injection and independent inspection.

## Gate ledger

LEAD copies this ledger into a dated run report. Use OPEN, PASS, FAIL or
BLOCKED. A skipped assertion, timeout, missing log or missing platform
stays open or blocked. Record the exact Escapement and consumer SHAs,
wheel hash, test command, host, data version, timestamps, owner, reviewer
and output path per row. Include failing seeds and the next concrete fix.
Retest affected rows after every fix. No promotion from a mixed set of
unreviewed revisions. A completed demo does not clear a deployment gate.

| Gate | Owners | Minimum evidence | At handoff |
|---|---|---|---|
| H0 | LEAD, FILES, QA | Interfaces and DDL frozen, offline Rust COPY/read/footer, clean baseline and feature inventory | OPEN |
| H1 | CATALOG, FILES, READ, WRITE, DURABLE, SETTLE, LEAD | First disk test including real seal, correction, atomic replacement, held stream and reopen | OPEN |
| H2 | ENGINE, SETTLE, WRITE, READ, QA | Automatic driver, evaluator, two build pins, retirement, duration retention, random oracle and manual mode | OPEN |
| H3 | DURABLE, QA, API, APP, REPLAY, LEAD | Crash and recovery, backup, repack, full DuckDB suite, release wheel, consumer, migration fixture and mixed-load smoke | OPEN |
| H4 | REPLAY, QA | Full input and rebuild verification, throughput, disk and latency targets with raw logs | OPEN |
| H5 | LEAD, APP | Reproducible candidate, audit of deferred jobs, rollback rehearsal and explicit go or hold decision | OPEN |

## H0 and H1 · make it real first

1. Capture the Step 5 DuckDB tests and feature trees before changing
   defaults. Compare the list again afterwards. Compile a small Rust
   test against the pinned bundled DuckDB. In a fresh extension directory
   with autoinstall and autoload disabled, write both values to actual
   Parquet with Zstandard, check the footer and query it again. Verify
   the packaged wheel independently at H3. Block H0 if either the bundled
   codec or real metadata path needs downloads.
2. In `tests/store/layout10.rs` use a clock and two contiguous spans
   meeting at B. Use one source s, event times in UTC nanoseconds offset
   from B. At Q1 settle both sides, seal only the older span and assert
   file identity, manifest, footer, index and native row counts. Use
   deterministic maintenance through eligible epochs. Q labels are
   publication checkpoints, with additional pass epochs as necessary.
   Map them to actual epochs in assertions.

| Checkpoint | Ordered source operations | Net keys | Visible sorted pairs at offsets from B |
|---|---|---:|---|
| Q1 | put (-1,90), (0,100) | 2 | (-1,90), (0,100) |
| Q2 | put (-1,91), (0,"hot") | 2 | (-1,91), (0,"hot") |
| Q3 | delete [-1,0), put (-5,50) | 2 | (-5,50), (0,"hot") |
| Q4 | delete [-5,0), put (-5,50), (-1,92) | 1 | (-5,50), (-1,92), (0,"hot") |
| Q5 | put (-1,92), delete [1,4) | 0 | same as Q4 |

3. Open a Q1 reader on V, pause after path selection before opening the
   file. Append Q2 and Q3, verify overlay answers, then settle through Q3
   with a rewrite. Append Q4 after selection of the cut and before commit
   to prove the suffix survives. Force a second rewrite after Q4. Assert
   Q1 still reads the old answers, the unpinned current view sees Q4,
   the superseded file remains while pinned and is eventually removed
   after release. Check Q5 advances the receipt with zero new changes.
   Close, reopen and query each retained Q. Repeat with automatic upkeep.
4. Through Q5 the -1 versions are 90 in [Q1,Q2), 91 in [Q2,Q3) and 92
   from Q4. Through Q2, 91 has no end. The -5 version starts only at Q3.
   At Q2 the latest **numeric** reading is 91, never 100. At Q3 it is
   50. At Q3 the interval [-1,0) is empty. Changes in (Q1,Q4] touch
   exactly {-5,-1,0} and count five key transitions. Verify as-of and
   versions before and after every settle and swap. Include an empty
   cold group and a derived stream in the next case.

## H2 · independent semantic and concurrency checks

- Run the same request trace against an independent memory model and
  directory stores with sealing disabled, immediate and delayed. Use at
  least 32 reproducible seeds of 100 operations in the short suite and
  256 seeds in the extended run. Compare all retained epochs on small
  traces after each physical transition. Save the minimized failing trace.
  Randomize settlement boundaries, pure rewrites, reopening, floor moves,
  snapshots, activations, retirement and retries. Check every public read
  shape and status invariants. Independently enumerate the physical rows
  to detect duplicates hidden by the resolver.
- Exercise negative times, reserved endpoints, adjacent and overlapping
  windows, exclusions, gaps, typed masks, finite validation, text bytes,
  ±0, strict latest and maximum age. Compare paged order, edges, empty
  selections, explicit duplicates, all streams and both sides of the
  1,024-point change threshold. Large summaries must have no false
  negatives. Include a change reverted to its original value.
- Verify admission order, request digest collisions, 100k equal replace
  and 100k range delete. Replaying the former appends zero changes and
  deleting an already absent key appends none. Force a single epoch larger
  than the settlement budget. Crash and retry on either side of the
  commit. Check high-water sequences and no repeated effects.
- Close one derived name, re-add it, then separately reuse a retired name
  for a source. Old epochs resolve old IDs. Activation adds no tombstones
  for ended output rows. A continuing output stays visible as it rebuilds.
  Retire a group mixed with live streams and verify untouched source file
  IDs and digests. After the floor passes, release storage and old catalog
  entries without reusing the maximum ID.
- Hold a build A at E=a. Advance eligibility, start independent B at b>a,
  let B commit first, publish more sources, run a live pass and force
  upkeep. S cannot exceed a. Discard or reconcile A, then verify drain
  and the same outputs as serial execution. Repeat in reverse order,
  with faults, close and retry. Include a chain and a self-read. No
  stale write may commit after plan revision or stream reuse.
- Exercise S>G with only derived pass epochs after G. Reopen with a
  pending zero-change source, a pending activation, a running build and
  no incoming data in separate cases. Check S ≤ E ≤ P, G ≤ E, and the
  exact surviving log. Prove an idle, eligible tail drains below the
  trigger. While blocked expose why and do no unbounded retry loop.
- Race retention with epoch lease admission, active reads and backup.
  In a controlled clock test, include the exact cutoff, equal commit
  times, clock regression and unlimited history. Preserve the floor
  epoch's values and version starts. Reads older than R must fail.
  Exercise repeated stop, restart, manual step, explicit flush and a
  blocked stream. Use barriers and bounded waits, no timing sleeps for
  ordering. Fail a deadlock with a phase trace.

## H3 · file lifecycle and failure matrix

Use subprocess hard exits as well as returned errors. Kill only the
disposable child started by this harness. Record the injected phase,
durable receipt, last acknowledged epoch and expected generation before
each crash. Reopen twice, verify the oracle and manifest invariant, then
perform another write and rewrite. Simulated process death cannot prove
power-loss safety. Audit sync and rename ordering separately.

| Injection or race | Required observation |
|---|---|
| Second process or alias while owner lives, old file, incompatible directory, PG DSN | Clear refusal with original bytes intact and no new store |
| Pause between MVCC read and V registration | Swap waits for registration. Pause after registration and the swap proceeds while the file remains protected |
| V reader, unrelated V+1 swap, V+2 retires V file, streaming channel full | No early unlink, no lost pin, dropping consumer terminates worker and eventually releases file |
| Before/after staging write, file sync, rename and directory sync | Only old committed set reachable. Unpublished owned artifacts removable on recovery |
| Input identity or S changed before install, disk full during multi-file stage | No partial change or log loss. Retry replans from durable state |
| After history insert, after index install, after log delete, before commit | Roll back as one unit. Old S, V, data and log agree |
| Immediately after commit before notification or cleanup, ambiguous outcome | Reopen chooses complete committed generation. Never delete possibly committed replacements |
| During GC, unlink denied, double recovery | Readers still correct, fault observable, retry idempotent. No user files removed |
| Missing, swapped, truncated, digest-mismatched path, escaping path or symlink | Fail closed on referenced corruption with offending identity. No cleanup outside owned paths |
| Reader held while N→M rewritten, empty result, split at boundary, regroup, merge and recompress | Identical logical versions and unaffected edges, exact new index, no live path overwritten |
| Backup concurrent with admission, publication, seal, retention and swap | Exactly one epoch and physical set, pending data and receipts consistent. Restore from relocated directory with original inaccessible |
| Backup copy or verification fails, nested target, occupied destination, interruption before publish | No usable partial destination, no mutation of original or existing target |
| Offline repack with active owner, successful repack when closed | First refused. Second verifies all data, plans, IDs, queue, history and resume. Compare actual disk bytes before and after |

### Build and consumer evidence

Run after H0 changes remove implicit PostgreSQL feature activation.
Record the exact commands used on a clean checkout. Verify the intended
test counts and DuckDB backend rather than relying on filters alone.

```sh
cargo tree -e features -p escapement
cargo tree -e features -p escapement-bindings
cargo fmt --all -- --check
cargo check --locked -p escapement --no-default-features
cargo clippy --locked --workspace --all-targets --no-default-features --features escapement/bench -- -D warnings
uv sync --project crates/python --locked
uv run --project crates/python --locked cargo test --locked --release -p escapement --no-default-features --features bench --test escapement store::contract::duckdb
uv run --project crates/python --locked cargo test --locked --release -p escapement --no-default-features --features bench --test escapement layout10
uv run --project crates/python --locked cargo test --locked --release --workspace --no-default-features --features escapement/bench
uv run --project crates/python --locked pytest crates/python/tests
uv run --project crates/python --locked python examples/tanks/main.py
uv run --offline --no-project scripts/check_release.py
make docs-api
git diff --exit-code -- docs/api.md
git diff --check
```

Also run default-feature tests on a clean consumer build. Build a release
wheel with `uv build --wheel crates/python`, install that exact artifact
in a separate clean environment and run `scripts/smoke_wheel.py` outside
the source tree via `uv run --no-sync` with that environment. Record the
loaded native path, Python version and wheel digest. Verify bundled
Parquet with downloads disabled. Document jobs still selecting
`--all-features` and all PostgreSQL exclusions separately.

In Acquirium run `uv run --no-sync pytest tests/unit/test_escapement_core.py tests/unit/test_manager_value_kinds.py`
and the Makefile unit list, with the same local wheel. Assert legacy
path refusal, disabled and zero seal age, duration validation, fallback,
receipts, reload status, compiler lock release and revision conflicts.
Migrate a fixture with both value types, gaps, duplicates, removed names
and derived outputs. Restart, verify rebuilt values and a correction to
a sealed span. The external migration copies current source data and
required configuration, then rebuilds derived state. It does not preserve
old epoch numbers, prior history or old receipt identities. Test backup
and restore of a new store separately, which must preserve all three.

## H4 · scale and performance

### Data and host controls

- On Neutra the original is under `/home/gabe/data/eichler-2026-12-08/`.
  Keep `escapement-epoch.duckdb` and its WAL immutable. Never open the
  original with the engine. Use a verified read-only SQL export or a
  prepared scratch copy with a compatible legacy reader. If read-only
  recovery is impossible, stop that export and work from a copy. Before
  any old engine opens a scratch copy, include its WAL and run
  `/home/gabe/data/escapement-exp-2026-12-10/scripts/prepare_copy.py`
  on the copy only. Record its queue change. Never feed that layout
  directly to the new engine.
- Stored functions need CPython 3.12.14 and the recorded dependencies.
  Inspect `/home/gabe/data/escapement-exp-2026-12-10/venv312/`. Use an
  isolated compatible environment with the candidate wheel. Use
  `uv run` for Python. No edits to historical environments, runtime
  bypasses, stale cached bindings or debug DuckDB builds.
- One operator holds `flock` on `/home/gabe/data/escapement-bench.lock`
  for each timed job, including preparation that uses substantial I/O.
  Avoid nested locking. One large scratch database at a time. Check
  `df -h` before each copy. Require at least 65 GB available and enough
  for measured peak temporary files, staged replacement and WAL plus
  headroom. Stream inputs or serialize passes to fit. Use smaller
  fixtures for simultaneous backup tests if necessary and disclose the
  scale. Keep archived inputs and other users' jobs intact.
- Keep DuckDB at 32 GB preferred, 40 GB maximum on Neutra. Measure whole
  process-tree RSS and spill separately. Eichler can run isolated tests
  on authorized scratch resources. No live service restart, production
  DB access, deployment or cross-host data transfer is implied.
- Controls are in [the tier report](../tiered-storage.md) and
  [the scaling report](../scaling-plan.md). Raw records are under
  `/home/gabe/data/escapement-step4/native-tail-2026-12-13/` and
  `/home/gabe/data/escapement-step5/continuation-2026-12-12/full/`.
  Reuse workload definitions. Keep old results read-only.

### Workload and pass criteria

REPLAY must deliver a runner with small and full profiles, reproducible
seeds, explicit policy and input range, and JSONL per request. Compare
the candidate's hybrid and native-only settings on identical inputs for
the timed cases. Use separate serial runs. Keep a scale or scope mismatch
visible in the ledger. Start the full run with the hybrid configuration.

| Case | Required evidence and targets |
|---|---|
| Bulk then idle | Replay ≥1 billion source readings through durable admission in 100,000-row requests as part of the full import. Verify receipts, full source digest, no lost keys. After catch-up, eligible backlog falls below 1M and explicit flush drains it to zero. Confirm actual sealed files |
| Streaming and mixed | Offer 20-key writes at 1 and 10 Hz, including a 10-minute 10 Hz run with recorded scheduled arrivals. Repeat during bulk import, sealing, compaction and evaluation. Verify every receipt and visible payload. Report queue slope and final catch-up time |
| Replacements | Measure new, changed and identical 20, 300 and 10k writes, 100k unchanged replace, and the 2.5M correction and deletion. Record rows inspected and changed, latency and peak memory. No cap based on evaluator pass_rows |
| Sealed history | Query recent day, historical sweep, single and many streams, crossed boundaries and evaluator windows. Correct many keys in one group, then sparse keys over many groups. Report indexed versus full scans and bytes rewritten per changed byte |
| Activation and rebuild | Replay the 30,079-cleaner change, writes queued behind activation, live work during two concurrent build passes, one failed function and resume. No per-output retirement work on the driver. Verify all rebuilt results against independent computation or matching trusted reference |
| Reclamation | Expire ended streams while ingest continues. Check freed segment bytes after leases drain, native reusable space after checkpoint, total on-disk bytes after offline repack, peak workspace, and time spent pin-blocked |

For each result include hardware, threads, settings, wall time, offered
and completed rate, queue depth, P/G/E/S/R/V, throughput, wakeup and
maintenance durations, file and row-group counts, log size, stamp storage,
settle join and change-query cost, memory and disk peak. Report p50,
p90, p99 and max for scheduled-to-admitted, commit, source confirmation,
G and built latency separately. Include queueing, failures, timeouts,
sample counts and censoring. A producer that waits for each completion
hides lag. Use monotonic scheduled arrivals and separate completion
tracking. Compare first and last steady intervals and plot backlog over
time. Repeat short live tests at least three times with ≥1,000 samples
per measured condition before interpreting p99. Separate cold and warm.

**Performance assessment (updated December 16).** Compare the same
20-key workload to a paired idle run without maintenance on the same
release build. Keep twice idle commit p50 as a rough reference for
commit p99 during settling and reclamation. Report each trial, ratio
and miss count separately for routine and bulk work. An isolated
threshold miss alone does not block H4.

Require no missing or duplicated receipts, no unbounded backlog growth
and eventual catch-up with no extra write. Check whether the system
sustains 10 Hz, how often and how long writes stall, and whether latency
or outstanding work grows over time or persists after cleanup. Investigate
substantial slowdowns and reproducible regressions against comparable
runs. Preserve individual results so host variability remains visible.

The earlier source archive had 1,673,230,934 readings. Verify counts and
canonical ordered digests per stream and time shard, including type,
nulls and normalized zeros. Compare versions within the new store with a
reference operation trace. Across migration compare logical values by
name and event time at equivalent checkpoints. Never compare unrelated
epoch IDs, stream IDs or plans. Report any input exclusions with counts.

The 3 h 43 min Step 5 build and 67.1% cleaner utilization at eight
workers are context. The SQL hybrid sweep was 314 ms against 170 ms
native. The short compaction runs showed variable tails and did not
establish the latency goal. Record deviations and the 90% utilization
aspiration separately. Never turn those measurements into a performance
claim about the new engine.

## H5 · operational decision

Publish a local evidence report only. Describe what passed, what failed,
which jobs were deferred, estimated migration and rebuild time, peak
disk requirements and the exact rollback boundary. Rehearse the sequence
on disposable data. Actual service cutover requires separate authorization.

1. Preserve a verified legacy backup, old binary and configuration.
   Migrate to a fresh directory. Fence source writes or capture and
   replay every delta with a verified watermark. Drain pending requests
   before final comparison. Preserve the old service while staging.
2. Wait for required builds, compare source and derived digests, verify
   restart, receipt behavior, backup restore and free space. Route traffic
   only after the final fence and verified equality.
3. Before new writes, revert routing to the intact old service if needed.
   After new writes, fence again and reconcile every acknowledged delta
   back to the fallback via a rehearsed external route. Without that route
   hold writes and recover the new store. Never roll back to a stale copy.
4. If time expires, report the latest green gate, reproducible failing
   case and next owner. Do not disable sealing, leases, durability checks
   or retention to claim completion.
