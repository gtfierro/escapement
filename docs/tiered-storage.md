# Keeping the recent tail in DuckDB

> This report records the experiment and its original recommendation.
> The [implementation packet](../IMPLEMENTATION.md) requires both native
> DuckDB and immutable Parquet with automatic sealing and atomic replacement.

**Keep native DuckDB as the default candidate for active workloads.
Use grouped Parquet as an optional archive when disk space matters
and historical corrections are rare.** On this archive the hybrid
with two native spans used 7.29 GiB versus 10.21 GiB for one native
table. Its recent-day read took 14 ms versus 25 ms, but its historical
sweep took 314 ms versus 170 ms.

Splitting the same native data into three tables recovered much of the
recent-read gain at 18 ms and finished the sweep in 192 ms. That makes
the smaller active table worth testing independently of Parquet in the
engine. The next comparison should use real evaluator windows, include
outputs, and measure write-to-derived latency while a build is running.
Keep span width and the number of active spans configurable.

## What changed

The [stream grouping trials](stream-groups.md) showed that neighboring
stream IDs often travel together on Eichler. This experiment keeps that
layout for older data and stores recent intervals in native DuckDB tables.
It tests all **1,673,230,934 source readings** from the December 8
archive. Derived data, request admission and Python execution are outside
the measurement.

- **One native table** appends sorted runs, one per time interval.
- **Three native tables** keep the same old runs together and put each
  of the two newest spans in a separate table.
- **Two native spans** put 1,498,344,378 old readings in 96 Parquet
  files and keep 123,369,024 and 51,517,532 readings in the native tables.
- **One native span** seals the older of those two tables into eight
  files. **Fully sealed** also moves the remaining partial span into
  Parquet. A writable DuckDB catalog remains in both cases.

The design uses a sparse prefix followed by configurable intervals,
eight weeks here. The last span stops at the archive end. Parquet files
use Zstandard compression and eight contiguous ID ranges balanced by
archive row count. Rows are sorted by stream and time inside each file.
The [prototype](../benchmarks/segment_index/tiered.py) keeps an active
interval table alongside the existing segment manifest and index. A
read transaction selects the overlapping native tables and files, applies
the same half-open time and stream filters, then merges the log and
retained history at the requested epoch.

## Identical windows on both sides of a seal

| Layout | Recent day | Edge A | Edge B | Typical history | Build sweep |
|---|---:|---:|---:|---:|---:|
| One native table | 25.0 | 31.8 | 32.5 | 10.9 | 170.2 |
| Three native tables | 18.0 | 32.3 | 29.7 | 10.2 | 192.3 |
| Two native spans | 14.0 | 57.4 | 25.3 | 14.6 | 314.0 |
| One native span | 14.2 | 75.4 | 52.1 | 13.6 | 297.5 |
| Fully sealed | 36.6 | 75.5 | 69.0 | 13.8 | 291.9 |

Figures are milliseconds. The two crossing probes read the 12 hours
on each side of the same fixed instant in all five layouts. Edge A is
the start of the older tail table. Edge B is the start of the newer
table. The day and crossing requests each select 300 streams. The
typical history returns 41,005 rows. Each read includes transaction
boundaries, catalog and log lookups, and a count and payload hash.
Reported values are medians of four executions after one warm-up.

The sweep uses the same 12 groups of single-pass cleaners as the prior
trial, with a separate synthetic log writer at 10 Hz. It is the median
of six sweeps after warm-up. Exact evaluator windows were unavailable,
so the harness requests full histories. The current harness includes
snapshot and overlay checks in every layout. Compare timings within
this table. The earlier settled-only probe did less work.

At edge B the same 35,108 rows came from two native tables, then
eight files plus one table, then sixteen files. The corresponding
times were 25.3, 52.1 and 69.0 ms. A recent-only query can skip the
Parquet index entirely. Requests crossing the boundary still pay for
older files.

## Sealing and reclaiming space

The harness froze the settled table, staged the sorted files and index,
and synced file contents and directory entries. A second cursor then
committed a correction to a key in the span. One transaction published
the files, retired the old native table and advanced the generation.
An existing reader kept its original table and value. A new reader saw
the correction, and a read at the preceding epoch saw the old value.
Both seals passed.

| Native span | Rows | Prepare and sync | Publish | Added Parquet |
|---|---:|---:|---:|---:|
| Older | 123,369,024 | 4.62 s | 19.8 ms | 494 MiB |
| Final | 51,517,532 | 2.01 s | 18.3 ms | 182 MiB |

Concurrency during these seals used a separate synthetic log table.
No scheduled writer arrival landed inside either short commit. The
late correction was injected deterministically before each commit.

| State | Total on disk, MiB | Free inside DuckDB, MiB |
|---|---:|---:|
| Two native spans, after load | 7,465 | — |
| First seal and checkpoint | 7,961 | 751 |
| Reload 51.5 million rows into an unpublished native table | 7,960 | 392 |
| Drop that table and checkpoint | 7,960 | 749 |
| Final seal and checkpoint | 8,142 | 1,106 |

The total includes on-disk Parquet and catalog bytes. The reload used
the same catalog without increasing its size. File collection after
a Parquet rewrite returned space directly. Native retirement left
reusable pages inside DuckDB, so sealing increased the observed disk
footprint even after the reader released its snapshot.

After six more compactions the catalog occupied 1,114 MiB with only
8.75 MiB of used blocks. With writers stopped, copying the catalog into
a separate database and checkpointing it took 111 ms. The new catalog
was 7.8 MiB. All ten tables matched in both directions, the next file
ID exceeded the current maximum, and the reopened copy reproduced the
original archive count and hash at epoch 30000. The timing excludes
validation. Parquet stayed in place. A production replacement would
need its own reader drain, recovery and atomic installation protocol.
The copy alone cannot serve as a backup of external files.

## Late corrections

In a 14.9-million-row week already sealed, the prototype updated
10,000 keys across 5,736 streams, deleted 5,000 and restored 2,500.
Writing these three log transactions took 9.6, 7.3 and 6.8 ms.
The first two read columns below use different versions. The last
two compare the **same epoch** on either side of physical compaction.

| Warm read, ms | Before changes | Log overlay | Compacted |
|---|---:|---:|---:|
| Corrected stream, one week | 7.0 | 7.4 | 7.4 |
| 300 streams, one week | 47.3 | 47.9 | 46.2 |
| Entire week | 110.3 | 130.2 | 111.1 |
| Day crossing edge B | 50.9 | 54.1 | 52.7 |
| Recent day | 14.6 | 13.9 | 14.3 |
| 27 full histories | 52.5 | 58.9 | 52.8 |

Staging eight replacement files cost 3.25 s and 495 MiB. Publication
cost 34 ms. A correction committed after staging remained in the log
after the swap. The old reader kept its pinned view. All five retained
week snapshots matched independent expected counts and hashes through
collection. The test held back file deletion until reader release.
Compaction handled existing keys only. The lookup tests separately
cover inserts without a matching file, rollback, tombstones and text.

## Live writes during repeated compaction

For this test the writer used the **same change log** as the compactor.
It offered 20 new readings and an epoch marker every 100 ms, and a
separate cursor read all 20 keys back through the snapshot path. These
new keys lie beyond the end of the sealed data. Six preloaded waves of
10,000 corrections repeatedly rewrote a different 120-million-row span.
The test forced one rewrite per wave to keep pressure on the system.
A real compactor could combine them.

| DuckDB threads | Six rewrites | Live batches | Commit p50 / p99 | Confirmed p50 / p99 | Confirmed over 100 ms |
|---|---:|---:|---:|---:|---:|
| 12, first | 18.8 s | 189 | 11.5 / 119.3 | 27.9 / 129.9 | 7 |
| 4 | 35.0 s | 351 | 9.6 / 89.6 | 15.5 / 103.4 | 4 |
| 12, repeat | 16.7 s | 169 | 12.1 / 39.3 | 29.9 / 60.2 | 0 |

Latencies in milliseconds start at scheduled arrival and include queueing.
Confirmation includes the read itself. It is an upper bound on visibility
on this connection. The 60 idle batches before each run had median
confirmation times of 12.5 to 13.8 ms. All live payloads and epoch markers
passed verification. Four threads improved median confirmation latency
but nearly doubled maintenance time. The variation between the two
12-thread runs rules out a confident p99 ranking. The thread limit
applied to the entire database, including the writer.

## Limits and reproduction

The initial bulk loads ran once each with 20 synthetic entries every
100 ms on a separate log. The two-span hybrid took 76.4 s, one native
table took 45.3 s, and three native tables took 41.1 s. Scheduled write
p99 was 380, 1,737 and 583 ms respectively. These include queueing and
are sensitive to a small number of stalls. The file path materializes a
sorted batch, writes and syncs the files, then builds the index. The
native controls sort directly into the target tables. These figures
measure the tested implementations and include different staging work.

Trials ran serially under the shared lock on Neutra with DuckDB 2.0.0,
32 GB of memory and 12 threads except for the stated four-thread test.
The three hybrid states were measured in succession. Fully sealed
queries reconstructed the original epoch after compaction, including
history where necessary. No physical generation lease manager, online
catalog replacement, concurrent backup or process-crash test was added.

Scripts, frozen queries, results and reproduction instructions are at
`/home/gabe/data/escapement-step4/native-tail-2026-12-13/` on Neutra.
Run the [standalone tests](../benchmarks/segment_index/test_tiered.py)
from their directory with `uv run --with duckdb==2.0.0 test_tiered.py -v`.
