# Reader lifetime and live writes during retirement

The [resumable reader trial](stabilization-2026-12-15.md) tests the
follow-up change. The paused scans below use the original implementation.

The [follow-up profile](reader-internals-2026-12-15.md) measured the cost
of DuckDB walking retained versions of the engine's state rows.

**The sustained slowdown followed the paused scan.** Once physical
cleanup and manual pruning stopped, the snapshot alone behaved much
like the empty control. Pausing the Arrow scan doubled median write
latency. All three paused runs returned close to the control latency
after the consumer finished and the engine flushed.

## Matched write windows

Times are medians of the three run medians. Counts pool the three runs.
The empty control has the same verification and flush boundary.

| Condition | Before release, ms | After release, ms | Over 100 ms before / 1,500 | Over 100 ms after / 1,500 |
|---|---:|---:|---:|---:|
| No reader | 51.17 | 51.16 | 12 | 8 |
| Snapshot only | 50.12 | 51.23 | 3 | 7 |
| Paused scan | 102.20 | 51.99 | 758 | 11 |

The difference was already visible before stopping manual pruning.
Among the last 900 offers across the three pruning phases per condition,
3 exceeded 100 ms with no reader, 2 with a snapshot and 352 with a
paused scan. All these offers came after the last retirement transaction.

Both snapshot conditions held retention at epoch 45,862 after a single
advance. With no reader it advanced 38–41 times. Only the paused scan
retained 178 old files. In that condition the WAL reached about 983 MiB
and the watcher saw no checkpoint transitions before release. The
post-release flush left 3,456 bytes of WAL. The two other conditions
peaked below 30 MiB and had 50–52 observed transitions during native
deletion alone.

The scan bundles a live DuckDB transaction, a file generation pin and
a blocked producer. The measurements isolate their combined effect.
They cannot tell how much comes from accumulated versions, deferred
checkpoints or another part of the open query. The release boundary
includes a flush, so these results do not establish how quickly writes
recover without one.

**Next experiment.** Keep the public epoch lease, fetch a bounded page
in a short read transaction and close it before waiting for the
consumer. Resume at the same epoch, preserving requested stream order,
duplicate requests, time direction and bounds. Compare uninterrupted
throughput as well as paused behavior and check exact ordered output
through swaps. Repeated scans or sorts could erase the gain. Keep the
current read path until this tradeoff is measured. The separate
latency problem during active retirement remains even with no reader.

## Where the time went

These are medians of the three run means for the paused scan, in
milliseconds per scheduled write. The selected timings cover parts
of the path from scheduled offer to source commit.

| Stage | Before release | After release |
|---|---:|---:|
| Append work before log commit | 13.34 | 5.14 |
| Log commit to reading pending requests | 22.66 | 0.41 |
| Publication setup before staging | 22.63 | 4.56 |
| Final source transaction commit | 7.02 | 6.59 |
| Entire write | 108.56 | 55.03 |

Waiting for the driver turn after the request became visible accounted
for 17.09 ms within the second row before release and 0.34 ms after.
Publication setup includes opening a transaction, applying requests
and checking streams. The timer cannot attribute the cost to a specific
SQL statement. In the paused runs the first flush after release took
454–464 ms and reclaimed 6.27 GiB of Parquet files. The other controls
took 9–10 ms rounded to whole milliseconds.

## Individual pruning phases

Each row covers 1,000 writes. Times are milliseconds except for cleanup.
The ratio divides p99 by the unrounded idle p50. The target is 2×.
All nine runs missed it. In aggregate 245 writes exceeded their paired
budgets with no reader, 248 with a snapshot and 711 with a paused scan.

| Round and condition | Idle p50 | Budget | Pruning p99 | Ratio | Misses | Cleanup, s |
|---|---:|---:|---:|---:|---:|---:|
| 1 · Snapshot | 49.08 | 98.17 | 170.84 | 3.48× | 95 | 54.90 |
| 1 · Scan | 57.25 | 114.50 | 173.16 | 3.02× | 196 | 58.23 |
| 1 · None | 50.20 | 100.41 | 178.76 | 3.56× | 76 | 55.14 |
| 2 · Scan | 57.00 | 114.00 | 191.08 | 3.35× | 336 | 58.42 |
| 2 · None | 50.90 | 101.79 | 163.45 | 3.21× | 78 | 54.64 |
| 2 · Snapshot | 50.58 | 101.15 | 159.18 | 3.15× | 73 | 55.25 |
| 3 · None | 50.77 | 101.53 | 176.99 | 3.49× | 91 | 55.67 |
| 3 · Snapshot | 50.59 | 101.18 | 172.14 | 3.40× | 80 | 54.16 |
| 3 · Scan | 57.70 | 115.40 | 184.16 | 3.19× | 179 | 58.57 |

## What each control holds

The [FIFO rebuild trials](fifo-rebuild-2026-12-15.md) showed slower
writes with a paused reader even after the last retirement transaction.
The three controls here use the same FIFO deletion algorithm. Each
worker reads the same 4,460,586 derived readings to warm the range and
record its digest before the timed writes.

| Condition | State across writes | Verification at the release boundary |
|---|---|---|
| No reader | Drop the initial snapshot | Read unchanged range again at the current epoch |
| Snapshot only | Retain the epoch lease without a query | Read range again at the original epoch |
| Paused scan | Retain the lease and pause a second Arrow read after 65,536 rows | Consume the remaining batches from the original query |

An [engine snapshot](../../crates/escapement/src/lib.rs) limits how far
pruning can advance. A [streaming worker](../../crates/escapement/src/store/duck.rs)
also opens a DuckDB read transaction and pins the physical file
generation. The worker can queue only two additional pages. In the
paused case it cannot finish the query until the consumer resumes.

## Workload and measurements

Each round rotates the order on Neutra, with one fresh store copy at
a time. The starting epoch permits retirement of the same 178 sealed
groups, 121,005,877 obsolete native rows and 30,081 names in all cases.
The worker uses 100,000-row deletes, a 16 MiB checkpoint threshold, two
workers, eight build workers and a 32 GB DuckDB memory limit.

1. Schedule 1,000 idle writes, then 1,000 with manual prune requests
   approximately once a second. Keep automatic maintenance enabled.
2. Check the last 300 pruning offers separately. They must start after
   the last physical retirement step. Manual pruning continues here.
3. Stop manual pruning and flush. Schedule 500 writes with the reader
   condition unchanged. Flush again, verify the range digest and
   release the reader. The empty control follows the same schedule.
4. Flush to drain eligible files, then schedule another 500 writes.
   The release and flush costs fall between the two 50-second windows.
   Flush once more before the restart check.

Each write carries 20 keys. Measure from the fixed 10 Hz deadline to
the native source commit, including any queueing. The common 100 ms
period makes counts comparable even when a reader slows the idle phase.
The [H4 target](acceptance.md#h4--scale-and-performance) still compares
each 1,000-write pruning p99 to twice its own idle median. The shorter
windows are diagnostics.

## Verification

All 27,000 scheduled writes passed live and restart checks. Each worker
exited without closing the engine after the last flush. All copies
recovered their recorded frontiers, with empty change logs and retired
file queues. The checks covered per-shard digests of 1,673,230,934
source readings, counts and two aggregate hashes of 123,997,338 surviving
native derived rows, disappearance of obsolete native rows and equality
of the selected read digest. They exclude independent recomputation of
all sealed derived outputs and a crash with the reader still open.
Completed rates across all windows were 9.969–10.005 writes/s. Sampled
change logs peaked at 300 rows. The runner removed all verified copies.

## Reproduction

Use the [reader commands](../../benchmarks/layout10/README.md#compare-reader-lifetimes-during-retirement)
with Python 3.12.14, the closed `derived-locality/full-hybrid` fixture
and the same `replay-profile` release wheel as the FIFO rebuild trials.
Its SHA-256 is
`93f6d4017618f127a6d6ea42973507957ea46ae97675509f7d460a5cab47a6fa`.
The main checkout keeps the traces and per-phase stage means under
`.claude/layout10-validation/reader-controls/full/`.
