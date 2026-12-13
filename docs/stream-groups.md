# Grouping streams inside a time span

**Keep native DuckDB as the reference for active data. For a bulk
Parquet archive, test contiguous stream ID ranges balanced by row count.**
First check whether the workload actually reads neighboring IDs together.
A longer sort interval helped historical reads on both backends.

On the 12 sampled groups, the eight-week ID layout took 241 ms under
concurrent writes, down from 1,072 ms for weekly Parquet. That beats
weekly native at 267.5 ms. Giving native the same eight-week interval
cut its time to 129.5 ms. The ID layout occupied 6.87 GiB against native's
10.21 GiB. Native also handled both historical correction batches faster.

The four-week, four-range alternative used 5.93 GiB and took 355 ms.
Weekly Parquet gave the smallest footprint and the cheapest scattered
file rewrite. The choice depends on how often old readings change and
how much history a query touches. Keep group count and span width configurable.
These runs do not establish an optimal interval or justify automatic
retuning.

## Why these cuts

The [previous index experiment](segment-index.md) found that each of
12 sampled historical builds needed every weekly source file. We tested
two changes separately. A longer time interval puts more of a stream's
history in each sorted run. Splitting each interval by stream limits how
much unrelated data shares a file with those runs.

This time all trials loaded the **1,673,230,934 source readings** in
the December 8 Eichler archive. The derived files were outside the test.
The comparison covers bulk loading, querying settled sources, and
rewriting existing keys. It does not measure end-to-end evaluator time.

The [assignment function](../benchmarks/segment_index/stream_groups.py)
takes the archived count of each stream, chooses an ordering, then
divides the cumulative row count at equal intervals. Each stream goes
to the group containing its midpoint. A very large stream can cross a
target cut but stays intact. All files sort by stream ID and event time.

- **ID ranges** keep neighboring numeric stream IDs together.
- **Density groups** order streams by total rows over this archive.
  This combines sampling rate and time active.
- **Access groups** order streams by the first recorded build pass with
  input for that stream. This uses the same trace as the read probes.
  It tests how much knowing the order in advance could help. It gives
  no evidence about prediction on a different workload.

The weights came from existing stream statistics. A fresh bulk import
would need counts or estimates. Assignments stay fixed during a trial.
Readers find files through the per-stream index, so they need no copy
of the current routing plan. Old files can retain their original grouping.

### How many groups does a build touch?

Among the 1,245 Step 5 passes with at least ten single-pass cleaners,
1,223 had all those source IDs in one of eight ID ranges. Access order
raised that to 1,240. Density order put **none** in a single group,
averaging 3.72 groups per pass. These are membership counts before
filtering by event time. They exclude other inputs to those passes.

Including multi-pass cleaners changes the picture. The following means
cover all 1,638 build passes with cleaner input and 148 live passes with
input for at least one archived source. Eleven live-only sources had no
archived readings and are excluded. The shuffled control orders streams
by a stable hash of their IDs and counts membership only.

| Assignment to eight groups | Build mean | Live mean | Builds confined to one group |
| --- | ---: | ---: | ---: |
| Numeric ID | 1.19 | 1.86 | 1,342 |
| Density | 6.69 | 5.01 | 4 |
| First observed build pass | 1.16 | 1.00 | 1,383 |
| Shuffled | 7.44 | 7.13 | 5 |

The Step 5 scheduler at `624ea00` breaks ties by instance ID after
reader count and graph depth (`repair/build.rs`, function `roots`).
Walking the 28,734 archived cleaner bindings in instance ID order,
the numeric source ID decreased just 15 times. A deployment assigning
IDs independently of instance order could behave more like the shuffled
control. This is a reason to measure locality before choosing ID ranges.

## Bulk load and storage

All trials ran serially on Neutra using DuckDB 2.0.0 with 12 threads
and a 32 GB memory limit. The prefix of sparse early data was one
interval. Regular intervals start at the same point in January 2025.
The last interval stops at the archive end. A temporary sorted batch
fed one transaction per interval. Parquet used Zstandard, a target of
122,880 rows per row group and the same transactionally published
[segment index](segment-index.md) in every layout. File counts refer
to Parquet data files. Size includes the checkpointed catalog.

| Store | Files | GiB | Load (s) | Writes | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Weekly | 103 | 5.40 | 66.1 | 661 | 11.41 | 74.14 |
| 8 weeks | 14 | 6.86 | 52.9 | 528 | 12.42 | 414.21 |
| 4 weeks, 4 ID ranges | 108 | 5.93 | 75.8 | 758 | 10.7 | 235.24 |
| 8 weeks, 8 ID ranges | 112 | 6.87 | 77.2 | 772 | 11.43 | 145.75 |
| 8 weeks, 8 density groups | 112 | 5.60 | 76.2 | 761 | 10.96 | 380.99 |
| 8 weeks, 8 access groups | 112 | 6.86 | 80.9 | 808 | 11.19 | 428.39 |
| Native weekly | — | 12.57 | 65.1 | 650 | 11.13 | 124.72 |
| Native 8 weeks | — | 10.21 | 48.9 | 489 | 11.32 | 373.63 |

During load a second connection committed 20 synthetic log rows and
an epoch every 100 ms. The percentiles include queueing since scheduled
arrival. The run drained the queue and verified the writer counts. Load
times include sort, file sync, index construction and publication for
Parquet. They exclude computing stream weights, the initial routing
table and the final explicit checkpoint. Each configuration ran once.
Tail latency is especially sensitive to individual stalls.

Longer sorted runs did not uniformly help compression. Eight-week
files in ID order occupied 6.87 GiB, up from 5.40 GiB weekly. Grouping
by density brought that down to 5.60 GiB, with much wider variation in
file sizes. The smallest density file contained 652 rows. The smallest
eight-week ID-range file contained 4.49 million.

## Settled reads

Times are milliseconds. The first five columns after the store name
show medians of three warm executions after one warm-up. Read times
include file selection and a count and payload hash in SQL. The sparse
probe has 50,000 readings in three weekly files. The typical stream
has 41,005 readings across 67 weekly files. The dense stream has
10.2 million rows. The day query requests 300 streams. The archived
latest-value probes used different query strategies on native and
Parquet, so the table omits them.

| Store | Sparse | Typical | Dense | 27 IDs | One day | Build sweep |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Weekly | 7.1 | 37.1 | 69.4 | 108.0 | 22.7 | 1072.2 |
| 8 weeks | 10.6 | 51.8 | 81.4 | 78.9 | 34.3 | 666.3 |
| 4 weeks, 4 ID ranges | 6.4 | 15.8 | 35.9 | 63.0 | 31.8 | 355.1 |
| 8 weeks, 8 ID ranges | 4.3 | 12.7 | 30.3 | 47.2 | 32.1 | 241.1 |
| 8 weeks, 8 density groups | 5.3 | 11.5 | 29.6 | 83.3 | 29.9 | 431.9 |
| 8 weeks, 8 access groups | 4.9 | 13.7 | 29.0 | 50.0 | 34.0 | 192.1 |
| Native weekly | 8.7 | 11.2 | 17.9 | 38.6 | 19.6 | 267.5 |
| Native 8 weeks | 7.7 | 10.1 | 18.2 | 22.3 | 22.5 | 129.5 |

The **build sweep** runs with the 10 Hz log writer active. It is the
median of six complete sweeps after warm-up. Each sweep reads the same
12 source groups as the [index trial](segment-index.md), covering 12
to 26 streams per group. The reports omit the precise time windows,
so each query reads full histories of the selected single-pass cleaners.
The writer targets a separate log. These reads exclude overlay resolution,
Python work, scheduling and derived publication.

### What the scans did

Totals across the 12 groups without concurrent writes. File visits
count the same path again on subsequent queries. The last two columns
sum per-query warm medians, so the planning column is approximate.
It includes the harness's work to select files and construct SQL.
DuckDB reports row group scans and bytes in a separate profiling run.
Profiled bytes can include cached reads and do not measure physical disk
traffic. Native scans use different row groups. The Parquet metadata
cache was off in every trial.

| Store | File visits | Groups scanned | Profiled MiB | Plan (ms) | Total (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Weekly | 1236 | 2692 | 1139.9 | 68.3 | 1010.5 |
| 8 weeks | 168 | 477 | 352.7 | 41.5 | 648.8 |
| 4 weeks, 4 ID ranges | 351 | 813 | 365.2 | 46.0 | 339.7 |
| 8 weeks, 8 ID ranges | 196 | 483 | 253.9 | 40.0 | 220.3 |
| 8 weeks, 8 density groups | 615 | 897 | 408.1 | 43.2 | 411.9 |
| 8 weeks, 8 access groups | 168 | 271 | 147.3 | 42.1 | 183.8 |
| Native weekly | — | 2882 | — | 0.3 | 266.0 |
| Native 8 weeks | — | 508 | — | 0.3 | 139.4 |

The 8-week time-only plan visited 168 files and the 8-range ID plan
visited 196. They scanned 477 and 483 row groups respectively. The ID
plan still reduced profiled reads from 370 to 266 million bytes. The
typical stream visited 11 files and scanned 11 groups in both layouts.
File size and metadata work are plausible contributors. These counters
cannot isolate the cost of reading footers.

### Is a learned grouping worth it?

The access layout won the eight-week Parquet sweep, but one unusual
query accounts for the entire isolated read advantage over ID ranges.
Pass 18358 requested 19 streams from three ID ranges. Ordering by
observed access cut its row groups from 229 to 23 and its warm time
from 56.0 to 16.7 ms. For the other 11 queries together the ID layout
took 164 ms and access order took 167 ms. Relearning a layout from each
build would need evidence that unusual groups like this recur.

## Cost of correcting old values

Each trial first replaced 10,000 numeric values in the busiest stream
of the chosen week. A second disjoint batch replaced 10,000 values
across 5,876 streams in that same week. Both sets used deterministic
key hashes. Parquet rewrote every affected file, prepared replacement
index entries and published them with the old versions in history.
Native DuckDB updated the keys and inserted history in a transaction.

| Store | Local files | MiB | Local ms | Spread files | MiB | Spread ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Weekly | 1 | 47.8 | 341 | 1 | 47.9 | 373 |
| 8 weeks | 1 | 182.1 | 1175 | 1 | 182.2 | 1026 |
| 4 weeks, 4 ID ranges | 1 | 49.7 | 327 | 4 | 170.2 | 1169 |
| 8 weeks, 8 ID ranges | 1 | 29.7 | 212 | 8 | 182.0 | 1374 |
| 8 weeks, 8 density groups | 1 | 43.7 | 255 | 8 | 163.7 | 1278 |
| 8 weeks, 8 access groups | 1 | 29.9 | 211 | 8 | 182.0 | 1297 |
| Native weekly | — | — | 25 | — | — | 125 |
| Native 8 weeks | — | — | 33 | — | — | 99 |

MiB counts new Parquet bytes. The native update also writes to the
database and WAL. Its byte cost was not measured. Timings include
publication and exclude selecting the test keys, checking answers,
checkpointing and collecting old files. These are single observations.

The chosen week falls in the **short final span** for the eight-week
layouts. It contains 51.5 million rows, compared with about 132 million
in the median unsplit interval. A scattered correction in a full
interval could require substantially more rewriting.

Every load and final state matched the expected count and XOR of hashes
over stream, event time, numeric value, text and version stamp. All 19
read cases matched the earlier benchmark. The checks also covered
20,000 history entries per trial, the old reader's snapshot, the updated
week and absence of retired index entries. The harness held physical
deletion until the reader closed. It provides no production lease or
crash recovery implementation.

## What to test in the engine

The [native tail comparison](tiered-storage.md) follows up on this
question with two mutable spans, stepwise sealing, corrections, storage
reuse and live read-back measurements during compaction.

Trace the actual stream sets and time bounds in the evaluator before
choosing a default. Measure the fraction of requests confined to one
ID range, including multi-pass cleaners, and how many files corrections
would invalidate. For bulk loads followed by streaming, a useful next
comparison is to leave recent data in native tables and seal older,
rarely corrected spans in grouped files. The test needs to include
queries crossing that boundary and account for pinned generations during
backup and reclamation. No production storage changes are in this trial.

## Reproduction

The scripts, source weights, frozen query IDs and raw measurements live
in `/home/gabe/data/escapement-step4/stream-groups-2026-12-12/` on
Neutra. Follow its README from a fresh scratch directory. The
[assignment tests](../benchmarks/segment_index/test_stream_groups.py)
also run independently with `uv run test_stream_groups.py -v` from
their directory.
