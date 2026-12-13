# Native DuckDB, a Parquet catalog, and DuckLake on Eichler

**Keep the native split layout as the reference for Step 4. Carry the
hybrid forward as a candidate for bulk archives.** Its 57% smaller
footprint and ability to return space promptly after a complete
retirement are real advantages. Native reads were faster on seven of
the eight main full-size read patterns when using the recent-first
query for latest values. Settling sparse corrections also cost less
with native tables. These tradeoffs matter to the evaluator, which can
read many long histories and correct small numbers of keys.

The [stream index follow-up](segment-index.md) found that sparse
history reads benefit from skipping files. All 12 sampled build groups
still touched every source file. Native DuckDB read those groups 3.6
times as fast as indexed Parquet with a concurrent log writer.

The next comparison should replay actual evaluator requests, including
historical corrections, while compaction and streaming ingest run.
Use the same Python worker settings and compare end-to-end build time,
write-to-visible and write-to-derived latency, peak disk use and restart
behavior. Keep the existing Store contract and PostgreSQL adapter.
Changing the execution engine at the same time would obscure which
part of the system explains the difference.

## What was measured

Neutra ran one trial at a time against the read-only December 8
Eichler archive. Every store used DuckDB 2.0.0 for execution, 12 threads,
a 32 GB memory limit, and separate source and derived tables or files.
PostgreSQL was outside this comparison. The DuckLake extension reported
version `417a9117f5`.

- **Native** uses the split DuckDB tables from the [previous layout
  experiments](storage-experiments.md). A bulk transaction appends
  the sorted source and output rows and a marker for the loaded range.
- **Hybrid** uses a DuckDB catalog, a table of immutable file paths with
  kind, time bounds and row count, and Zstandard Parquet files. Write
  each new file, sync the file and directory, then commit the references
  and load marker together. Queries select paths by kind and time from
  the catalog, including that lookup in their timing. Each file uses a
  target of 122,880 rows per row group.
- **DuckLake** uses a local DuckDB metadata catalog and Parquet data.
  All writable tables, including the load markers and small writer
  transactions, belong to one DuckLake database. We set its
  [inlining threshold](https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining)
  to 100 rows. We tested the default Parquet codec separately on eight
  weeks, then selected Zstandard for the matched comparison.

All three sort by stream and event time inside each load span. The full
runs load sparse early years together, then one week per transaction
from January 2025 onward. At every stage checks compare row counts and
XORs of hashes over stream, timestamp, number, text and epoch. A separate
check counts committed log entries and epoch markers.

The full load and the eight-week mixed load have an independent writer
committing 20 synthetic change-log rows plus an epoch every 100 ms.
Latency includes time queued since scheduled arrival. The harness drains
all arrivals scheduled during the load and takes nearest-rank percentiles.
The writer ends before read timings. The separate compaction trial runs
a writer during the rewrite.

These are SQL prototypes. Bulk data goes straight to settled storage.
The tests omit request admission, Python functions, evaluator scheduling
and publication through the live engine. A load marker stands in for
engine metadata. Figures reflect one run per configuration. File sizes
are apparent bytes including the catalog and any WAL at the sample
time, rather than peak temporary disk requirements.

## Full archive under concurrent writes

The backup held 1,673,230,934 source and 1,572,459,348 derived rows.
Each file-based trial produced 206 data files. Both used Zstandard.
Loading, reading and retiring ran as distinct phases. The full trials
ran in order of hybrid, native, then DuckLake.

| Measurement | Native | Hybrid | DuckLake |
|---|---:|---:|---:|
| File footprint after load | 24.61 GiB | 10.57 GiB | 10.57 GiB |
| Bulk load | 123.82 s | 101.20 s | 125.12 s |
| Scheduled writes during load | 1,238 | 1,012 | 1,251 |
| Idle write median, 30 writes | 7.83 ms | 9.86 ms | 18.82 ms |
| Write median during load | 12.03 ms | 11.35 ms | 33.09 ms |
| Write p90 | 40.27 ms | 18.69 ms | 70.36 ms |
| Write p99 | 123.22 ms | 70.75 ms | 124.23 ms |
| Slowest write | 268.12 ms | 150.76 ms | 196.19 ms |

The custom file catalog avoided writing the bulk rows into the same
database as the streaming writer. CPU, storage bandwidth and the DuckDB
execution pool remained shared. The earlier native trials showed
substantial variation in tail latency, so the observed p99 difference
is a reason to repeat the comparison under engine load.

### Settled reads

Time in milliseconds for a count and payload hash, median of three
warm runs after one first run. The queries include file selection but
exclude transfer of matching rows to a Python worker. All ten cases
agreed across stores. The two alternative query pairs agreed as well.

| Query | Native | Hybrid | DuckLake |
|---|---:|---:|---:|
| 300 sources for a day | 17.8 | 24.4 | 68.1 |
| Same duration spanning a bucket boundary | 23.5 | 37.2 | 81.0 |
| All inputs for a week | 18.8 | 29.4 | 35.1 |
| Full history of 27 clustered build inputs | 43.8 | 116.0 | 113.3 |
| Same with explicit ID bounds | 38.0 | 109.7 | 126.5 |
| Typical source, 41,005 readings | 10.5 | 57.0 | 47.2 |
| Largest source, 10.2 million readings | 17.9 | 74.8 | 68.0 |
| Full history of 24 sources and 24 outputs | 360.4 | 682.0 | 683.0 |
| Latest value of 300 sources, rank full history | 1,227.9 | 2,158.6 | 2,283.9 |
| Same latest values, search from the newest end | 17.9 | 12.9 | 56.6 |

For the last row, start with four days ending one day beyond the
archive's reference time, widen by four each step, and keep only
unresolved IDs. All 300 IDs came from the live set. Sparse and
disconnected streams will need more searches. Escapement already uses
widening windows for edge reads. The full-history ranking is a control.

The 27 IDs came from an actual build pass. Its real time range is shorter
than this entire-history query. No conclusion about end-to-end rebuild
duration follows from this probe alone. The hybrid catalog can prune on
time and kind, but a long query for one stream has to consider all the
files of that kind. Recording the stream ranges within each file or
serving frequently read spans from native storage could reduce that
cost. Each would add maintenance work.

### Full retirement and restoration

After checking the reads, we simulated expiry of every derived row
with no retained reader. Native and DuckLake issued `DELETE FROM
outputs`. The hybrid removed the manifest references, then unlinked
the now-unreferenced files. We checked the empty output relation and
all source rows before restoring exactly the same output data.

| Measurement | Native | Hybrid | DuckLake |
|---|---:|---:|---:|
| Whole-output deletion or manifest commit | 1.631 s | 0.007 s | 151.121 s |
| Subsequent cleanup | 0.002 s | 0.289 s | 0.298 s |
| File footprint after cleanup | 24.61 GiB | 5.37 GiB | 5.37 GiB |
| Restore from the archive | 65.76 s | 54.49 s | 46.10 s |
| File footprint after restore | 24.61 GiB | 10.57 GiB | 10.57 GiB |

Native reused internal blocks. The file stores released files to the
filesystem. These are physical operations after expiry. A plan change
must still be able to end a stream without synchronously deleting its
readings. Recomputing derived outputs was outside this probe.

A separate eight-week trial checked how much the operation matters.
When **every output** can expire and the table has no dependencies,
dropping and recreating it with an epoch marker in one transaction took
9.2 ms on native and 38.3 ms on DuckLake. An existing transaction still
saw all 114,222,996 output rows and no new marker in both cases.
A new reader saw an empty table and the marker. DuckLake also returned
the old rows at the previous snapshot before expiration. This is an
alternative to the expensive row deletion in this narrow case. It cannot
discard a subset of expired streams or replace historical retention.

## Smaller bulk loads and the price of partial retirement

We also ran eight complete weeks containing 233,459,718 readings
(119,236,722 source and 114,222,996 derived). The quiet run measures a
one-time import. The mixed run uses the same data with the concurrent
writer. Each engine returned matching counts and payload hashes in all
eight read cases.

| Layout | Quiet load | Mixed load | Quiet store | Writes during load | Write median / max |
|---|---:|---:|---:|---:|---:|
| Native | 6.39 s | 6.24 s | 1,761 MiB | 62 | 12.0 / 56.7 ms |
| Hybrid | 6.33 s | 6.17 s | 770 MiB | 61 | 11.8 / 44.4 ms |
| DuckLake, default codec | 5.86 s | 6.47 s | 1,431 MiB | 64 | 43.2 / 127.7 ms |
| DuckLake, Zstandard | 7.68 s | 8.57 s | 770 MiB | 85 | 37.5 / 126.2 ms |

Parquet compression explains much of the space difference between the
first two file-based trials. Both produced 16 files. With Zstandard,
DuckLake used about the same space as manually written Parquet. Small
sample sizes limit the latency comparison.

After the mixed load and reads, the harness retired the same scattered
subset of derived streams (`hash(stream) % 5 = 0`), leaving 90,041,752
output rows. Native and hybrid rewrote surviving rows in weekly spans.
DuckLake deleted the selected keys, then ran its rewrite procedure with
a 10% delete threshold. We checked the surviving rows before and after
cleanup, then removed all remaining outputs and restored the originals.

| Layout | Partial rewrite + cleanup | MiB before / after cleanup | After all outputs removed | After restore |
|---|---:|---:|---:|---:|
| Native | 3.12 s | 1,851 / 1,851 | 1,763 MiB | 1,763 MiB |
| Hybrid | 1.85 s | 1,072 / 692 | 390 MiB | 771 MiB |
| DuckLake, Zstandard | 7.35 s | 1,249 / 776 | 389 MiB | 770 MiB |

The native file retained reusable space. Its final size was within a
megabyte of its initial mixed-load size. For the file stores, a decrease
in reported file size also means space is no longer reserved in those
files. The hybrid needs room for old and new files at once. The probe
waited for readers to finish, then removed the unreferenced files.
DuckLake cleanup included [expiring snapshots](https://ducklake.select/docs/stable/duckdb/maintenance/expire_snapshots)
and removing old files. A production store must respect every retained
epoch and active lease.

### Compaction during live writes

A separate run kept the 10 Hz writer active while removing and compacting
the same subset. Cleanup waited for the writer to drain. All three
finished without writer errors and preserved the expected live rows.

| Store | Rewrite | Writes | Idle median | During median | During maximum |
|---|---:|---:|---:|---:|---:|
| Native | 3.87 s | 38 | 7.9 ms | 9.7 ms | 108 ms |
| Hybrid | 1.78 s | 17 | 8.5 ms | 11.8 ms | 26 ms |
| DuckLake, Zstandard | 8.02 s | 80 | 18.2 ms | 28.9 ms | 254 ms |

The custom rewrite finished soonest. Seventeen writes cannot establish
a tail latency guarantee. A repeated mixed workload should also include
readers holding old generations and enough time to exercise cleanup.

## Corrections and historical reads

We loaded one week containing 14,725,635 source rows. Three more epochs
updated 10,000 keys, deleted 5,000 of those, then reinserted 2,500.
The log stored one new version or delete marker per changed key. An
independent reference query constructed the expected answer for each
epoch. We checked the counts and hashes at all four epochs before
settling, after settling and after physical cleanup, including 15,000
historical versions. A reader that had opened the original generation
before the swap still saw its old contents afterward. All stores passed.

| Layout | Three change-log commits, ms | Settle |
|---|---:|---:|
| Native | 8.0 / 9.0 / 8.9 | 61 ms |
| Hybrid | 10.9 / 7.8 / 6.9 | 368 ms |
| DuckLake, Zstandard | 18.8 / 20.5 / 19.2 | 138 ms |

The hybrid replaced a whole week's file. The other stores performed
keyed deletes and inserts. All used an explicit history table in the
catalog's writable database. The hybrid result estimates the cost of
eagerly merging sparse changes into a large immutable file. Small sorted
delta files could postpone that work, adding reads and a compaction
policy. The experiment did not test that extension.
## Where the transaction ends

A direct probe failed when one transaction inserted readings into
DuckLake and updated a table in a separately attached DuckDB database.
Moving the second table into DuckLake succeeded. This affects how an
Escapement epoch publishes its plan, maintenance records, readings and
cursor together. A store using two independently writable catalogs
would need a different commit protocol.

The hybrid can leave new files invisible until the manifest transaction
commits. A separate physical generation pin is necessary while a query
is using a path, even if compaction leaves every logical epoch intact.
A query must acquire a consistent manifest and log view. A read-only
DuckDB transaction alone cannot prevent a file from being unlinked.
Backups need the same protection.

For each store, a child process wrote one million rows and changed a
frontier in the same publication. It terminated itself with SIGKILL
once immediately before commit and, in a fresh store, once immediately
after commit returned. All six reopens showed the expected pair.
The old epoch had zero readings and the old frontier. The new epoch
had exactly one million readings with the expected sum and frontier.

In the uncommitted case the hybrid harness verified an orphan existed,
then removed it after checking the catalog. DuckLake also left a
Parquet file unreferenced by the visible table. This probe covers a
process crash on either side of commit. Power loss, a kill inside the
commit, missing or damaged segments, and concurrent backup recovery
remain untested.

## Reproduction

The scripts, extension digest, commands, verification output and JSON
samples are in `/home/gabe/data/escapement-step4/hybrid-2026-12-12/` on
Neutra. Use the archive's README in a fresh scratch directory. The 22
storage trials and six process-kill checks ran under the shared lock.
The original Eichler store remained read-only. No production service
or remote host participated.
