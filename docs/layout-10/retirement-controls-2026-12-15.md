# Checkpoint and native delete controls on Neutra

The [FIFO rebuild comparison](fifo-rebuild-2026-12-15.md) reports the
follow-up with and without a paused Arrow reader.

The [FIFO scheduling study](maintenance-turns-2026-12-15.md) found more
slow source commits close to DuckDB checkpoint activity. These experiments
change one setting at a time while repeating the same large retirement.

**Keep 16 MiB and 100,000 rows.** None of the nine runs met the live
commit target. Raising the checkpoint threshold reduced the number of
slow writes but left the slowest one percent over budget. Smaller
deletes extended cleanup by 66% and increased the total number of misses.

## Design

| Policy | DuckDB checkpoint threshold | Maximum native rows deleted per transaction |
|---|---:|---:|
| Baseline | 16 MiB | 100,000 |
| Larger WAL | 64 MiB | 100,000 |
| Smaller deletes | 16 MiB | 50,000 |

The same profiling wheel and FIFO scheduler run all three policies with
durability enabled. A cloned connection checks the threshold at open.
The runner rotates trial order in three consecutive rounds so each
policy runs first, second and last once. Each trial gets its own process
and fresh copy of the populated `derived-locality/full-hybrid` store.
The parent holds the benchmark lock. The host has 16 logical CPUs.
The engine uses two workers, eight build workers and a 32 GB DuckDB
memory setting.

Each trial offers 1,000 idle writes followed by 1,000 writes during
pruning, 20 keys per write at 10 Hz. Idle permits automatic upkeep. The
prune worker waits one second between calls. The paired payloads and
timestamps use the round 3 ranges from the scheduling study. This series
omits the intervening explicit settlement phase. Compare against the
baseline within this series because the amount of WAL already present
at the first prune can affect the next checkpoint.

The target is scheduled offer through native source commit p99 at most
twice that trial's idle median. A miss is one write over this budget.
The full 100-second pruning phase includes time after cleanup. Also
report the number of offers and misses specifically during native work,
including gaps between transactions. This separates the duration of
competing work from the fraction of writes it slows.

## Results

Each row below summarizes three runs. Times, ratios and peak sizes are
medians of trial measurements. Misses count all 3,000 pruning writes.
WAL transitions count close and completion pairs starting during native
deletion. Peak WAL is sampled every 10 ms and includes the secondary
log if present. A sample can miss a short peak.

| Measurement | Baseline | Larger WAL | Smaller deletes |
|---|---:|---:|---:|
| Cleanup, s | 53.46 | 52.11 | 88.97 |
| Native deletion, s | 42.63 | 41.38 | 78.06 |
| Mean active time per native step, ms | 28.67 | 27.92 | 26.01 |
| WAL transitions during deletion | 52 | 14 | 55 |
| Observed time in WAL transitions, s | 2.80 | 0.87 | 2.88 |
| Pruning commit p99, ms | 140.42 | 165.25 | 160.45 |
| Pruning p99 / idle p50 | 2.94× | 3.49× | 3.37× |
| Over budget / 3,000 | 207 | 141 | 282 |
| Peak WAL, MiB | 22.25 | 69.81 | 21.14 |
| Peak sampled process RSS, GiB | 1.61 | 1.60 | 1.58 |
| Peak sampled run directory, GiB | 44.69 | 44.73 | 44.69 |
| DuckDB catalog open, ms | 135 | 172 | 65 |
| Full engine open, s | 14.92 | 15.37 | 15.22 |

### All trials in execution order

All latencies are milliseconds. The WAL column is the size left for
recovery at exit. Budget and ratios use unrounded idle medians.

| Round and policy | Idle p50 / p99 | Budget | Prune p99 | Ratio | Misses | Cleanup, s | WAL, MiB | Catalog open |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 · baseline | 47.78 / 90.95 | 95.55 | 140.42 | 2.94× | 65 | 53.46 | 15.24 | 144 |
| 1 · larger WAL | 47.40 / 80.87 | 94.80 | 165.25 | 3.49× | 51 | 52.11 | 53.66 | 176 |
| 1 · smaller deletes | 47.64 / 81.29 | 95.28 | 164.69 | 3.46× | 90 | 88.97 | 4.11 | 69 |
| 2 · larger WAL | 47.88 / 87.59 | 95.76 | 143.71 | 3.00× | 42 | 51.76 | 2.49 | 113 |
| 2 · smaller deletes | 47.58 / 82.81 | 95.17 | 160.45 | 3.37× | 99 | 88.96 | 4.15 | 65 |
| 2 · baseline | 47.42 / 81.11 | 94.84 | 171.58 | 3.62× | 87 | 54.69 | 11.32 | 133 |
| 3 · smaller deletes | 47.61 / 85.53 | 95.23 | 157.41 | 3.31× | 93 | 89.18 | 2.56 | 59 |
| 3 · baseline | 47.41 / 85.20 | 94.83 | 133.26 | 2.81× | 55 | 52.63 | 9.12 | 135 |
| 3 · larger WAL | 47.95 / 94.82 | 95.90 | 171.16 | 3.57× | 48 | 52.34 | 46.75 | 172 |

### What the controls tell us

**Checkpoint frequency matters.** The larger WAL reduced misses in
each round, 32% overall. It improved p99 in only one of three rounds.
Within the native work, use a fixed interval of one idle median from
each scheduled offer to classify proximity to an observed checkpoint.
The baseline recorded 81 misses among 157 nearby writes and 97 among
1,128 others. At 64 MiB there were only 46 nearby writes, but 32 missed
and so did 79 of the other 1,194. The latter 6.6% miss rate alone is a
problem. The watcher sees only part of a checkpoint, and changing the
threshold can also affect transaction timing. These counts cannot
isolate each cause. The three trials show substantial p99 variability.

**A smaller batch buys little time per step.** Halving the row count
cut the average active step by about 9%. The number of steps nearly
doubled. Across the three runs this exposed 2,336 scheduled writes to
native work, up from 1,285. The share missing the target during that
work fell from 178/1,285 to 231/2,336, yet more writes were slow overall.

**Next experiment.** Keep [H4](acceptance.md#h4--scale-and-performance)
open. Compare bounded deletes against the [survivor rebuild](selective-retirement-2026-12-15.md)
on the same FIFO scheduler, checkpoint threshold, fresh copies and
rotated trial order. The previous rebuild used the fixed pause scheduler.
Measure the largest uninterrupted step, peak workspace with an old
snapshot held across the swap, and live p99. Keep the rebuild opt-in
until its space requirements can be bounded. Bulk overlap is separate.

## Verification and reproduction

Before timing, each private copy has 121,005,877 expired native rows in
two derived spans. The elapsed cleanup interval runs from the first
sealed swap through the last retired-name transaction. Each run expects
178 sealed swaps and eight batches of names. The two native row counts
predict 1,211 delete transactions at 100,000 rows and 2,421 at 50,000.
The analyzer rejects a different total.

The worker drains the engine and checks receipts and payloads before
exiting without closing the store. This preserves the remaining WAL.
The parent measures DuckDB catalog open, then full engine startup which
includes checking sealed-file hashes. Recovery starts from the same
point in the workload with different amounts of WAL remaining. The
experiment tests process loss after committed work. It does not model
a power failure, a crash inside a transaction or the maximum possible
recovery time.

All nine copies recovered the same frontiers they had before exit.
All 18,000 live writes passed payload checks and post-restart digest
comparison. Every run matched all 1,673,230,934 archived source readings
and the counts, XOR and sum of row hashes of 123,997,338 surviving
native derived rows. Retired names increased by 30,081 in each copy.
The checks do not recompute every sealed derived output. Pruning
completed at 9.997–10.002 writes/s, with 42–56 writes overlapping a
call that advanced retention per run. The sampled change log stayed at
or below 240 rows during pruning and every cleanup completed before the
last drain. Final flushes took 31–98 ms. No sampled faults, missing
timings or unpaired WAL events occurred. All temporary stores were
removed after verification.

The [runner and summary commands](../../benchmarks/layout10/README.md#compare-checkpoint-thresholds-and-deletion-batches)
use Python 3.12.14 and the `replay-profile` feature. Normal builds have no
checkpoint or batch override. The wheel was built from `06341e3` plus
the profiling changes in this study. Its SHA-256 was
`e8738f6f029a3a01543e7afd22f50f00c0a078e174f544f01868b03fdb5b0961`.
Evidence lives in the original checkout under
`.claude/layout10-validation/retirement-controls/`. The series is in
`full/`, with a raw trace, restart events and analysis per run.
`controls.csv` records the measurements across the series. The 40 Python
replay checks passed, along with 63 focused Rust tests each on default
and profiling builds and 62 on the experimental rebuild build. Clippy
passed in all three configurations.
