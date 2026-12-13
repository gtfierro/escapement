# Can a stream index close the Parquet read gap?

**Use a stream index selectively for sparse history lookups. Keep native
DuckDB as the reference for historical builds.** On Eichler, half of the
28,734 source streams appeared in at least 82 of 103 files. A quarter
appeared in at most 20. That difference in coverage matters more than
the number of readings a query returns.

The [prototype](../benchmarks/segment_index/segment_index.py) extends
the [hybrid experiment](hybrid-storage.md). No engine code changed.

The [stream grouping follow-up](stream-groups.md) varies the layout
beneath this index. Longer spans and contiguous stream ID ranges brought
the Parquet build sweep close to weekly native performance. Native
DuckDB benefited from longer sort intervals too.

## What the index does

One row per file and stream records the first and last event time, row
count and inclusive first and last Parquet row groups. A numeric file ID
links these rows to the manifest, which owns the path, kind and half-open
time span. Sources and derived outputs remain separate. The index uses
actual row group lengths from the footer and works with arbitrary span
lengths. The seven-day target after the initial sparse years was held
constant for comparison.

After writing and syncing a sorted file, the prototype reads stream IDs,
timestamps and row ordinals to prepare the index on the writer connection.
The publication transaction inserts the manifest, stream ranges and
load marker together. A replacement retires the old ID and its index
rows in the same transaction. Physical deletion waits for pinned readers.

For a request over `[a,b)`, keep streams with `first_time < b` and
`last_time >= a` in overlapping files. Scan their distinct paths, with
the exact stream and time predicates still in place. DuckDB uses Parquet
statistics inside each file. The group bounds let us measure how close
that gets to the groups containing the requested streams. They do not
force DuckDB to read a specified list of row groups.

## Cost on the full archive

On Neutra, the 3,245,690,282 readings produced 206 files and 3,663,816
index entries. Source and output counts and hashes matched the previous
archive checks, including values, text and epoch stamps.

| Full load | Original hybrid | Indexed hybrid | Native |
|---|---:|---:|---:|
| Checkpointed size | 10.57 GiB | 10.62 GiB | 24.61 GiB |
| Wall time | 101.20 s | 105.97 s | 111.04 s |
| Scheduled write p99 | 70.75 ms | 99.20 ms | 318.63 ms |

The indexed catalog added 59 MiB to the checkpointed footprint, about
0.55%. Preparing the index took 8.98 seconds within the load, excluding
publication. The difference between total load times also includes
run-to-run variation. The original hybrid load comes from the previous
trial. Each load ran once with 12 DuckDB threads, a 32 GB limit and
independent 20-row log commits every 100 ms. Tail latencies need repeats.

## Which queries benefit?

Times below are warm medians in milliseconds, including file selection
and a count and hash of all result columns. Each hybrid pair alternated
on the same files with DuckDB 2.0.0's Parquet metadata cache off. After
one warm-up each case had four timed reads and a separate profiling read.
The last column shows files selected by the original and indexed plans.

| Read | Manifest | Indexed | Native | Files |
|---|---:|---:|---:|---:|
| Absent stream | 40.6 | 2.2 | 0.7 | 103 → 0 |
| Sparse stream, 50,000 rows | 42.0 | 7.8 | 9.4 | 103 → 3 |
| Typical stream, 41,005 rows | 49.0 | 36.8 | 10.1 | 103 → 67 |
| Dense stream, 10.2 million rows | 71.8 | 70.3 | 17.1 | 103 → 92 |
| Clustered build, 27 streams | 100.1 | 106.7 | 76.9 | 103 → 103 |
| Mixed history, 48 streams | 563.4 | 582.7 | 303.7 | 206 → 206 |
| One day, 300 streams | 20.3 | 22.1 | 19.3 | 1 → 1 |
| Day crossing a boundary, 300 streams | 35.3 | 39.2 | 24.3 | 2 → 2 |

The sparse example is the largest source by row count among streams
present in at most five files. This deliberately tests a favorable case.
For the typical stream, both plans read 67 groups. Avoiding 36 file
opens and their metadata work saved 12 ms. With the metadata cache on,
the corresponding times were 36.9 and 28.8 ms. Sparse reads still
improved from 33.9 to 6.8 ms.

For the 27-stream build, DuckDB scanned 332 groups with either plan.
Only 327 contained the requested streams. Grouping files by their exact
subset of requested IDs made DuckDB scan precisely 327, but planning
and executing the extra SQL branches raised latency to 316 ms. The
mixed 48-stream case fell from 3,026 to 2,993 groups and took 639 ms.
Neither case justifies routing reads by individual row group.

For latest values across 300 streams, choosing files tied at each
stream's last timestamp cut a full-history ranking from 2,168 to
17.4 ms. The existing recent-first scan already took 12.5 ms and
returned the same values. The timestamp shortcut assumes settled data.
A deletion can expose an earlier reading, and an epoch cutoff can
exclude the latest one.

## Build locality and concurrent writes

The Step 5 reports identify instances and input counts per pass.
They omit the exact request windows. We mapped cleaner bindings to
source IDs, kept instances with input in only one build pass, then
sampled 12 evenly spaced groups from the 1,245 passes with at least
ten eligible instances. Each query read the full histories of 12 to
26 streams. These approximate the recorded groupings. They omit
multi-pass cleaners, Python execution, scheduling and derived writes.

All 12 groups touched all 103 source files. Both plans scanned 2,692
groups. The stream ranges identified 2,672 candidate groups. With the
cache off, the sum of the 12 warm medians rose from 985 to 1,040 ms,
including 17 and 69 ms respectively to plan the queries in the harness.
With the cache on, the totals were 844 and 892 ms. Each median here uses
two timed scans after warm-up.

With the independent 10 Hz log writer running, a complete sweep of
the 12 groups took **286 ms native, 946 ms with the manifest and
1,037 ms with the index**. Each figure is the median of six sweeps
after one warm-up, with the Parquet metadata cache off. These reads
targeted settled files only. The short concurrent trials had too few
writes to characterize tail latency. All 21 read cases agreed across
native and both hybrid variants on counts and payload hashes.

For an archive store, bypass the extra lookup on short windows and
broad builds. The next useful measurement is to trace actual evaluator
windows, including multi-pass cleaners, and measure the distribution of
files touched per request. That would tell us how often a selective
lookup can pay for maintaining the index. The present evidence gives
little reason to add a custom row-group reader.

## Publication checks and scope

A separate 14.7-million-row source file received 10,000 corrections,
5,000 deletes and 2,500 reinsertions. Settlement took 387 ms. Full
snapshot hashes at four epochs matched the reference before settlement,
after settlement and after file collection. An indexed 300-stream
reader retained its original 249,731 rows through publication while a
new lookup saw 249,675. No index rows referenced retired files after
cleanup. The harness explicitly held back deletion until reader release.

Four standalone tests cover short final groups, shared and multi-group
runs, time edges, empty files, missing IDs, tied maxima, rollback,
replacement and reopen. Production generation leases, concurrent backup
and crash recovery of the extended manifest remain outside this trial.

The scripts, measured samples and stream ID lists are archived at
`/home/gabe/data/escapement-step4/segment-index-2026-12-12/` on Neutra.
The [standalone tests](../benchmarks/segment_index/test_segment_index.py)
run with `uv run --with duckdb==2.0.0 test_segment_index.py -v` from
their directory.
