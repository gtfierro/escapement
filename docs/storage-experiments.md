# Choosing a DuckDB layout for bulk and live data

These Phase A experiments compare physical layouts for the [change log
design](change-log-design.md). They use DuckDB 2.0.0 on Neutra with the
December 8 Eichler backup attached read-only. Each run starts with a
fresh store, 12 DuckDB threads and a 32 GB memory limit.

A bucket is a span of **event time**. The sort key within a bucket is
stream ID followed by timestamp. A bucket boundary splits the sort
order, but creates no separate file or table. Late arrivals can add
another sorted batch for an old bucket. Rewriting merges batches in
one transaction, copying just surviving rows with their original
version stamps. The interval says nothing about when a rewrite runs,
how long history lasts or which time windows a function evaluates.

## Recommendation

See also the [hybrid comparison](hybrid-storage.md) for the same
workload on immutable Parquet and DuckLake.

Start DuckDB with **separate settled source and derived tables** and a
**seven-day default** for the sort interval. Keep it configurable per
store. A longer interval merits testing for a mostly historical archive.
A shorter interval helps narrow time-range reads. Use the same interval
for all streams and size maintenance transactions independently by row
count. Leave automatic tuning out.

Measure the maximum storage footprint and write delays throughout the
engine replay. In particular, include long periods without source writes,
an import with steady streaming writes, the end of the rebuild, and
retention after both complete and partial retirements. The SQL timings
below cannot predict end-to-end ingest latency.

## Bulk load and removal of all outputs

The eight full weeks starting at week 2960 contain 233,459,718 rows,
including 119,236,722 source readings and 114,222,996 derived readings.
We loaded two 28-day spans in separate transactions, deleted all derived
readings one week per transaction, checkpointed and restored the same
values in the same two spans. We repeated removal and restore three
times. Counts and XORs of row hashes including value, text and epoch
matched after each load and restore. Every deletion left exactly the
expected source count and checksum.

A single table sorted by kind places source and derived readings in
separate runs **within each week**, but does not store a kind column.
The split layout gives sources and outputs their own tables, with the
same schema. Both use the existing stream catalog to route rows.
At Eichler both kinds span nearly the entire ID range. A site that
loaded all sources before defining outputs may already have substantial
clustering by kind.

| Layout | Load (s) | Initial file (MiB) | Used after first removal (MiB) | File after restores 1 / 2 / 3 (MiB) |
|---|---:|---:|---:|---:|
| One table, 7 days | 5.29 | 1754.75 | 1409.75 | 2325.50 / 2325.50 / 2325.50 |
| Same, larger checkpoint budget | 5.52 | 1755.25 | 911.75 | 1864.50 / 1864.50 / 1864.50 |
| One table by kind, 7 days | 5.53 | 1751.75 | 914.50 | 1781.50 / 1781.50 / 1781.25 |
| Split, 1 day | 5.68 | 1887.75 | 954.00 | 1887.75 / 1887.75 / 1888.00 |
| Split, 7 days | 5.64 | 1752.75 | 885.00 | 1753.75 / 1753.75 / 1753.75 |
| Split, 28 days | 5.74 | 1589.50 | 798.75 | 1589.50 / 1590.25 / 1589.50 |

File size uses total database blocks. Used space excludes reusable
blocks. Both exclude the WAL and scratch space. Reuse matters because
restoring a dataset can consume free blocks without shrinking the file.

The first removal in the interleaved layout took 1.53 s with the
default `max_vacuum_tasks=100`, and 2.62 s with 10,000. The larger
budget helped at a cost. Sorting by kind took 0.41 s and splitting took
0.21 s at seven days. Subsequent restores naturally clustered derived
rows even in the baseline, which helps explain its plateau. A deployment
continually mixing new source and derived batches may behave differently.

The same loads with a second connection committing 20 synthetic keys at
10 Hz completed in 5.42–5.88 s. Each saw only 54–58 concurrent writes.
The longer runs below are more useful for latency.

## Which interval fits the workload?

We repeated the split layout on **all 3,245,690,282 current readings**,
including sparse early years. For each interval we loaded the same sparse
prefix and then up to 28 days per transaction, sorted by bucket, stream
and time. A concurrent writer scheduled 20 new log rows every 100 ms
on a separate connection, advancing a publication counter in the same
transaction. Bulk SQL wrote directly to the settled tables. These probes
exclude request staging, overlay reads, net-change detection, moving
replaced versions to history, and the evaluator. They isolate the cost
of physical organization and contention with a writer.

| Probe | 1 day | 7 days | 28 days |
|---|---:|---:|---:|
| Initial file, GiB | 26.39 | 24.53 | 22.20 |
| Bulk load, s | 103.6 | 100.6 | 97.1 |
| One day of 300 sources, ms | 13.4 | 17.6 | 24.3 |
| One day of 300 outputs, ms | 12.6 | 16.2 | 24.0 |
| 300 sources across a Monday boundary, ms | 14.9 | 22.8 | 24.4 |
| Week of inputs, 14.7M rows, ms | 38.2 | 32.5 | 47.5 |
| Full history of one typical source, ms | 23.4 | 9.8 | 8.0 |
| Full history of largest source, 10.2M rows, ms | 34.1 | 17.9 | 19.1 |
| Full history of 27 clustered source IDs, ms | 180.8 | 49.2 | 26.9 |
| Full history of 24 sources and 24 outputs, ms | 2,149 | 535 | 184 |

Read times are medians of six warm SQL count and hash queries after a
first run, with the writer still active. All counts and checksums matched
across intervals. The 27 source IDs came from replay epoch 19861. The
query reads their entire histories, more than that single pass needed.
The mixed query uses one ID list on a union of both tables. Routing
each ID to the right table first is worth checking in the engine.

The whole-history result matters for builds. In the completed replay
27,135 of 30,079 cleaners appeared in one build pass. The week of all
inputs measures a different operation. Choosing an interval on that
single query would give too much weight to one workload.

### Live writes during large transactions

The elapsed time for each write runs from scheduled arrival to commit,
including delay behind earlier writes. Percentiles use nearest rank.
The table groups completed writes by actual start during the load. A
request still in progress when the phase ended could be excluded. There
was one trial per interval, ordered 7, 28, 1. Short-lived contention
can dominate the tail. No ranking of interval widths by write latency
is justified from these runs.

| Sort interval | Idle median, ms | Writes during load | Load median, ms | p90, ms | p99, ms | Maximum, ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 day | 7.8 | 1,035 | 13.8 | 193 | 589 | 1,030 |
| 7 days | 8.0 | 1,006 | 19.6 | 198 | 3,546 | 4,397 |
| 28 days | 7.7 | 971 | 11.8 | 59 | 450 | 714 |

### Sorting interval and transaction size are separate choices

A second pair kept the split seven-day sort order. We held the sparse
prefix of 76,957,842 readings fixed, changing only the span of the
subsequent transactions. To capture the tail we waited for every write
scheduled during the load, even those queued at its end.

| Dense span per transaction | Largest dense batch | Total load | Writes | Median | p90 | p99 | Maximum |
|---|---:|---:|---:|---:|---:|---:|---:|
| 7 days | 34.72M | 126.63 s | 1,266 | 12.0 ms | 33 ms | 139 ms | 277 ms |
| 28 days | 138.77M | 106.35 s | 1,063 | 12.5 ms | 41 ms | 197 ms | 334 ms |

Batching more work saved 20.28 s in this pair. The 99th percentile
of write execution alone was 119 and 124 ms respectively. Waiting
behind earlier writes increases the difference in scheduled latency.
Peak process RSS was 31.3 and 31.2 GiB respectively. The 4.4 s stall
from the first weekly run did not recur at the same batch size.
Smaller batches shortened the longest dense bulk transaction from
4.55 to 1.59 s. These trials do not establish a bound on write delays.

### Full retirement with ongoing writes

After the initial load and reads, each run deleted all 1,572,459,348
derived rows, one week per transaction regardless of sort interval.
We verified the surviving 1,673,230,934 sources, restored the same
derived values, checked both tables against the original, stopped the
writer and checkpointed. We also checked the concurrent log row count.

| Sort interval | Retirement | Restore | Free GiB just after removal | Final file GiB | Final used GiB |
|---|---:|---:|---:|---:|---:|
| 1 day | 22.63 s | 52.95 s | 12.89 | 26.45 | 26.42 |
| 7 days | 29.63 s | 51.51 s | 11.99 | 24.56 | 24.56 |
| 28 days | 45.39 s | 48.37 s | 0.37 | 32.85 | 22.22 |

The 28-day file had 10.63 GiB free after the final checkpoint. Those
blocks became available too late to avoid the observed file growth.
The initial and post-removal measurements use the automatic checkpoints
that occurred during the run. Only the final measurement includes an
explicit checkpoint. File sizes exclude the WAL, which can also grow
during maintenance.

We repeated the 28-day run with an ordinary checkpoint between removal
and restore. This time 10.93 GiB was already free *before* the command,
which took 61 ms. The final file grew just 26.75 MiB. The variation
rules out attributing the improvement to the manual checkpoint. Measure
both reusable space and peak file plus WAL during engine tests. Do not
assume every removal makes room immediately for its replacement.

## Scattered partial removal

Retiring every output is favorable to split tables. To measure a less
favorable case, we removed a fixed subset of derived stream IDs
(`hash(stream) % 5 = 0`) from the eight-week split layout. That deleted
24,181,244 of 114,222,996 outputs. A writer ran at 10 Hz throughout.
We compared native cleanup alone with two ways to rewrite the
90,041,752 surviving outputs before restoring the deleted ones.
All trials passed checks for the surviving rows, the source rows and
the complete restored data.

| Cleanup | Extra used MiB after restore | Extra file MiB after restore | Rewrite time | Longest rewrite transaction |
|---|---:|---:|---:|---:|
| Native, budget 100 | 152.50 | 213.75 | — | — |
| Native, budget 10,000 | 155.50 | 231.75 | — | — |
| Rewrite a week at a time | 9.25 | 231.75 | 4.70 s | 747 ms |
| Rewrite up to 4M rows at a time | 10.75 | 247.75 | 5.52 s | 340 ms |

Compare the increase in *used* space with the increase in the file.
Both rewrites left reusable blocks. Neither reduced the file's high
water mark in this single cycle. During compaction, database plus WAL
peaked around 2.24–2.26 GiB and process RSS around 7.2–7.5 GiB in the
100 ms samples. No temporary spill files were observed.

Eight full-week transactions copied up to 11,353,584 rows apiece.
The bounded variant counted rows by stream within each week and split
the sorted ID ranges into 24 transactions. The largest had 3,999,998
rows. Median transaction time fell from 555 ms to 209 ms. The 46 and
55 writes completed during compaction had median scheduled-to-commit
latencies of 33.1 ms and 18.6 ms respectively. These are small samples.
A stream exceeding the budget on its own would also need time splits.

For a full retirement, first let DuckDB reuse empty groups. For a
partial retirement, consider a bounded rewrite of the affected derived
ranges when significant space remains occupied. Avoid rewriting source
rows when only derived streams have ended. A global increase to the
checkpoint budget did little here. Test repeated partial retirements
and actual historical version expiry before choosing a trigger.

## Settling during a build with no incoming data

The completed layout-9 replay is also a test case for the proposed
layout-10 settle limit. In 1,531 build commits after the last source
request, the evaluator produced 1,528,826,162 differences. The last live
pass added 20. With a limit at `G`, all 1,528,826,182 would remain in the
change log indefinitely if no further source request arrived.

We modeled a separate boundary `E` for **source change scans**. Keep
`G` as the public cursor. There must be no unevaluated source request
in `(G, E]`.

- At open, walk the epoch notes after `G` to the first pending source
  epoch. Set `E` to its predecessor or the published epoch if none is
  pending. Even a request that changed no keys counts.
- Under the publication turn, when a pass commits through the last
  source epoch, advance `E` through the new pass epoch. Otherwise use
  the greater of its old value and the new `G`. A source publication
  alone never advances it.
- Pin the boundary seen by each pass until commit or discard. Use the
  least of current `E` and every active pin as the last epoch eligible
  for settling. Both builds can hold pins and finish out of order.
- A live pass still reads sources at its chosen epoch. Only its source
  change summary starts at the pinned `E`. Reconciliation checks source
  changes after its pin through the new `G` when that range is nonempty.
  Its derived scan starts at the original published epoch, which is at
  least as new as the pin. Public historical comparisons still need the
  settled tables. Existing retention leases on `G`, records and snapshots
  continue to protect old versions.

The trace calculation paired 1,638 plans and runs with the publication
spans, conservatively accounting for one ambiguous completion. The peak
ineligible count was 4,534,769 rows and the final count was zero. With
instantaneous settling of every eligible prefix above a million rows,
the simulation triggered 889 settles, peaked at 6,031,635 rows before
a settle and left 782,950 eligible rows. This estimates eligibility only.
The implementation still has to measure upkeep throughput, peak log size
and latency. A million rows is a trigger, never a hard bound.

Exercise this rule with a silent rebuild, a new source request during a
build, an activation with no row changes, inverted build commits and a
restart with pending requests. Compare every retained snapshot against
the reference store throughout.

## Reproducing the results

The archived scripts, commands, verification checks and latency samples
are in `/home/gabe/data/escapement-step4/phase-a-2026-12-12/` on Neutra.
The 21 SQL trials ran serially under the benchmark lock. The archive's
`README.md` explains how to rerun them in a fresh scratch directory.
`settle_trace.py` reads the previous layout-9 profile separately.
No live site database was used.
