# Native survivor rebuilds under FIFO maintenance

The [reader controls](reader-controls-2026-12-15.md) separate the
snapshot lease from a paused Arrow scan in matched write windows.

The [checkpoint and delete controls](retirement-controls-2026-12-15.md)
left the live latency target open. This comparison keeps the same FIFO
scheduler and 16 MiB checkpoint threshold. It changes the native cleanup
algorithm and whether an Arrow consumer pauses during retirement.

**Keep bounded deletes as the default.** Rebuilding cut median cleanup
from about 54–58 seconds to 13 seconds. It reduced misses in every
paired round, but all twelve runs exceeded their p99 targets. The larger
rebuild transaction occupied the maintenance turn for about two seconds.
It also raised peak process memory substantially.

## Results

Times and peaks are medians of the three runs in each column. Miss counts
include all 3,000 pruning writes in that condition. An individual miss
means the scheduled write took longer than the paired budget.

| Metric | Deletes | Rebuild | Deletes, held | Rebuild, held |
|---|---:|---:|---:|---:|
| Total cleanup, s | 54.13 | 13.22 | 58.02 | 13.13 |
| Native work, s | 42.52 | 2.48 | 47.02 | 2.27 |
| Longest native step, ms | 159 | 2,057 | 75 | 2,028 |
| Longest manual wait, ms | 261 | 1,577 | 164 | 1,541 |
| Pruning commit p99, ms | 148.94 | 111.21 | 190.24 | 182.76 |
| Over budget / 3,000 | 227 | 69 | 805 | 313 |
| Misses / offers during native work | 165 / 1,289 | 27 / 75 | 459 / 1,411 | 56 / 69 |
| Misses / offers after cleanup | 12 / 1,307 | 23 / 2,552 | 208 / 1,199 | 129 / 2,548 |
| Peak process RSS, GiB | 1.62 | 4.42 | 3.28 | 5.60 |
| Peak sampled run directory, GiB | 44.69 | 44.69 | 45.78 | 44.88 |
| Peak WAL, MiB | 32.22 | 11.62 | 980.63 | 55.24 |
| Observed WAL transitions during writes | 53 | 1 | 0 | 0 |
| Catalog open after worker exit, ms | 110 | 366 | 24 | 24 |
| Full restart, s | 14.97 | 15.69 | 15.00 | 15.52 |

### What changed

**Exposure fell, while individual native steps grew.** Rebuilding reduced
the number of writes over budget by 70% without a held reader and 61%
with one. Much of this gain came from shortening the period when live
writes competed with native work. During the two rebuild steps and the
gap between them, 27 of 75 unpinned offers and 56 of 69 pinned offers
still ran over budget. A single manual caller waited up to 1.77 seconds.
FIFO can hand off only after a step commits.

**The reader affected writes even after cleanup.** For writes scheduled
after the last retirement transaction, the miss rate without a paused
reader was about 0.9% for either algorithm. With the reader it was
17.3% for deletes and 5.1% for rebuild. These are different observation
lengths because cleanup ended sooner with rebuild. The effect deserves
a control that holds just an epoch lease and one that pauses an Arrow
scan, followed by matched write windows before and after release.
That would separate the cost of retaining history from the additional
cost of an open scan.

**The checkpoint threshold did not cap WAL size.** The watcher saw no
WAL transitions during the held writes. The pinned delete trials reached
about 981 MiB of WAL each. The held rebuilds reached 55 MiB. After
reader release and the final flush, the held cases had only 3,456 bytes
left for restart. Their open times do not measure recovery with a large
WAL still present. Each held run released 178 files totaling 6.27 GiB
of allocated Parquet space. The final flush after release took 366–459
ms. The fastest samples recorded a maximum RSS of 5.62 GiB, with no
spill observed in the directory scans.

### Individual trials in execution order

All latencies below are milliseconds. Budgets and ratios use the
unrounded idle median. Each pruning phase has 1,000 writes.

| Round and case | Idle p50 / p99 | Target | Prune p99 | Ratio | Misses | Cleanup, s |
|---|---:|---:|---:|---:|---:|---:|
| 1 · rebuild, held | 53.41 / 90.13 | 106.83 | 191.35 | 3.58× | 134 | 13.13 |
| 1 · deletes | 48.16 / 80.33 | 96.31 | 138.58 | 2.88× | 70 | 53.53 |
| 1 · deletes, held | 53.64 / 91.59 | 107.27 | 200.58 | 3.74× | 254 | 58.02 |
| 1 · rebuild | 47.54 / 81.04 | 95.08 | 111.21 | 2.34× | 29 | 13.22 |
| 2 · deletes | 47.80 / 80.66 | 95.59 | 169.80 | 3.55× | 86 | 54.28 |
| 2 · deletes, held | 54.16 / 96.33 | 108.32 | 181.58 | 3.35× | 271 | 56.98 |
| 2 · rebuild | 47.91 / 91.08 | 95.81 | 103.96 | 2.17× | 19 | 13.05 |
| 2 · rebuild, held | 56.90 / 93.98 | 113.81 | 182.76 | 3.21× | 88 | 12.86 |
| 3 · deletes, held | 55.03 / 93.45 | 110.06 | 190.24 | 3.46× | 280 | 58.36 |
| 3 · rebuild | 49.19 / 95.99 | 98.39 | 112.41 | 2.29× | 21 | 13.31 |
| 3 · rebuild, held | 55.72 / 101.29 | 111.45 | 176.24 | 3.16× | 91 | 13.15 |
| 3 · deletes | 49.41 / 99.50 | 98.83 | 148.94 | 3.01× | 71 | 54.13 |

## Design

Three rounds each compare four fresh copies of the populated Neutra
replay. The first round runs rebuild with a held reader, deletes without
one, deletes with one, then rebuild without one. Each later round moves
the first case to the end. Every copy starts on the same release profiling
wheel with two workers, eight build workers and a 32 GB DuckDB memory
limit. Each schedules 1,000 idle and 1,000 pruning writes at 10 Hz,
20 keys per write. Automatic maintenance remains enabled. The target
is the 99th percentile from scheduled offer to source commit at or below
twice that trial's idle median.

In both cases the engine replaces or drops 178 sealed groups, then
reclaims two native derived spans and retires 30,081 names. Bounded
deletion takes 1,211 steps of up to 100,000 rows. Rebuild creates a new
constrained table per affected span, copies all surviving versions with
their original stamps, changes the route and drops the old table in
one transaction. Each step can hold the maintenance turn until commit.
The input has 121,005,877 expired native rows and 123,997,338 survivors.
This study concerns dense retirement. The [size and payload
study](selective-retirement-2026-12-15.md) covers sparse and text cases.

### What the paused consumer holds

Before the idle phase the worker reads selected active derived streams
over the two native spans and computes a digest. A second read at the
same epoch consumes one Arrow batch and then stops requesting pages.
The engine worker can buffer two more pages, so the scan holds a DuckDB
transaction and physical generation pin. The public snapshot also holds
a logical lease that limits retention to its epoch. The selected epoch
already allows all the obsolete streams to retire. The lease limits how
often later prune calls can advance the retention floor.

After pruning and a flush, the test checks that the old generation's
files are still present in the retirement queue. It finishes the
paused stream and requires a matching digest, drops the lease and
flushes again. The analysis requires both the first and last native
steps to fall inside the pin interval. Compare algorithms within each
reader condition. The held trials combine physical and logical effects.

### Timers and space

Fast samples approximately every 10 ms during scheduled writes cover
process RSS, WAL sizes and the allocated DuckDB catalog. The regular
directory sampler also includes Parquet, staging and spill about once
per second. The before and after flush footprints measure the allocated
Parquet bytes freed after reader release. DuckDB may reuse blocks in
its existing file. A small change in file length cannot establish a
safe bound on temporary space or memory.

## Verification

All 24,000 writes passed live and post-restart verification. Each held
reader returned the expected 4,460,586 rows and digest. Retention
advanced once per held trial, with two or three requests overlapping
the advancing call. Unpinned trials had 38–61 requests overlapping
advancing calls. Physical reclamation overlapped scheduled writes in
every trial. Pruning phases completed at 9.994–10.002 writes/s and
sampled change logs peaked at 540 rows. Cleanup finished at least 38 s
before each pruning phase drained.

After the last flush the worker exited without closing the engine. Each
copy recovered its recorded frontiers with empty change log and retired
file queue. Each matched the archived source digests for 1,673,230,934
readings and the counts and two aggregate hashes of surviving native
derived rows. These checks exclude independent recomputation of all
sealed derived outputs. The crash test occurs after reader release and
committed cleanup. A separate test injected a storage-full error before
the FIFO rebuild committed and verified rollback and successful retry.

All 42 Python replay tests and the focused Rust suites passed (63 default,
64 profiling and 62 with the earlier rebuild feature). Clippy passed for
all three. Verified private copies were removed. [H4](acceptance.md#h4--scale-and-performance)
remains open for live latency and bulk overlap. Production use of rebuild
also needs an enforceable workspace limit and a bound on uninterrupted
maintenance time.

## Reproduction

Follow the [FIFO replay commands](../../benchmarks/layout10/README.md#compare-fifo-rebuilds-with-held-readers)
with Python 3.12.14, the closed `derived-locality/full-hybrid` input
and the `replay-profile` feature alone. The wheel came from `fe4b363`
plus the profiling changes in this study. Its SHA-256 was
`93f6d4017618f127a6d6ea42973507957ea46ae97675509f7d460a5cab47a6fa`.
The main checkout's `.claude/layout10-validation/fifo-rebuild/`
contains the patch, wheel, logs and per-run traces and results under
`full/`. The summary is `rebuild.csv`. The parent serialized all runs
with the benchmark lock.
