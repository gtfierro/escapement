# Recurring checkpoints during dense retirement

**Keep the default and move on to the remaining validation work.**
All four trials kept up at 10 writes/s and recovered the expected data.
Cleanup temporarily made writes slower. There was no sustained buildup
of outstanding writes. Raising the WAL threshold reduced the frequency
of delays over 100 ms in this sample, but even 256 MiB had pauses near
300–360 ms. A second 256 MiB trial had nearly three times as many
active writes over 100 ms as the first.

## Does cleanup fall behind?

| Threshold MiB | Active median by third, ms | Median after cleanup, ms | Peak outstanding | Catch-up ms |
|---|---|---:|---:|---:|
| 16 | 59.0 → 55.5 → 56.6 | 44.9 | 4 | 58.9 |
| 64 | 56.1 → 56.3 → 54.9 | 43.7 | 4 | 65.3 |
| 256 | 55.3 → 56.2 → 60.5 | 46.0 | 4 | 64.4 |
| 256 repeat | 52.4 → 60.1 → 60.3 | 43.0 | 3 | 62.9 |

Split native deletion into three equal time intervals. Outstanding
counts every write due but still uncommitted, including late submissions
and the current arrival. Catch-up includes payload and observer checks
after the last submission. Each 600-write prune phase finished within
60 seconds. At 256 MiB the median rose by 5–8 ms across cleanup in
both trials. It fell again once deletion finished. The default
had more spikes, but its median stayed close to 57 ms.

Treat twice the paired idle median as a diagnostic reference per the
[updated performance guidance](acceptance.md#h4--scale-and-performance).
All four full-phase p99 values exceeded it. This short test screens for
recurring stalls and backlog. It cannot establish long-run behavior
during continuous retirement or close H4 for the production workload.

## Method

On Neutra, scale the [short fixture](retirement-stabilization.md) to
220 million rows in one native span. Half belong to 2,000 retired
streams. Each trial starts from a new copy of that same closed store.
Delete 100,000 rows per transaction under FIFO maintenance. Keep two
engine workers, a 4 GB memory limit and durability enabled. The worker
checks the effective automatic checkpoint threshold at catalog open.

Schedule 100 idle writes and then 600 writes with explicit pruning at
10 Hz, each with 20 readings. Measure from deadline to source commit.
The paired budget is twice the idle median. Use a common 100 ms cutoff
as well, since the short idle controls vary. An active write has a
deadline between the start and end of the 1,100 native steps, including
gaps. The remaining writes capture time before deletion starts and
after it finishes while pruning continues.

Count WAL close and delete or replacement pairs starting during cleanup
with Linux inotify. These windows cover part of each checkpoint. A
longer write has more chances to overlap a window. For causal evidence
see the earlier [direct lock timings](retirement-costs.md). The worker
exits without running shutdown hooks, so these trials have no DuckDB
exit-time timer dump.

## Live write delays

| Threshold MiB | Checkpoints | Cleanup s | Active over 100 ms | Share | Active over budget | Active p99 ms | Active max ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 16 | 48 | 40.23 | 73 / 403 | 18.1% | 91 / 403 | 232.7 | 391.1 |
| 64 | 12 | 38.44 | 45 / 384 | 11.7% | 56 / 384 | 287.2 | 387.2 |
| 256 | 3 | 41.33 | 11 / 413 | 2.7% | 9 / 413 | 183.4 | 357.6 |
| 256 repeat | 3 | 40.56 | 32 / 406 | 7.9% | 46 / 406 | 239.4 | 294.1 |

| Threshold MiB | Idle p50 ms | Budget ms | Prune p99 ms | Ratio | Over budget / 600 | Active misses near WAL | Active misses overlapping WAL |
|---|---:|---:|---:|---:|---:|---:|---:|
| 16 | 42.7 | 85.4 | 202.8 | 4.75 | 96 | 47 | 58 |
| 64 | 40.7 | 81.5 | 213.3 | 5.24 | 57 | 18 | 25 |
| 256 | 58.4 | 116.7 | 180.2 | 3.09 | 17 | 4 | 5 |
| 256 repeat | 42.2 | 84.4 | 205.2 | 4.86 | 46 | 4 | 6 |

The ratio compares the full pruning phase p99 to paired idle p50.
“Near” tests a fixed interval starting at the scheduled deadline and
lasting one idle median. “Overlapping” extends through actual commit.
Both columns count subsets of the same active misses.

In the first 256 MiB trial five of nine active misses overlapped WAL
transitions. The other four were consecutive writes starting with
`prune-3-43`. Its admission log commit and a native retirement commit
both took about 305 ms at the same time without a WAL transition.
One additional miss preceded native deletion. Seven more occurred at
`prune-3-544` through `550`, starting 11 seconds after native deletion
finished. That cluster included longer log and source commits and
waits for a publication turn, without another checkpoint signal.
The trace cannot identify the cause of the shared stall.

## Recovery

After all 700 writes drain, the worker deliberately exits without
closing the engine. The parent measures engine open before reading any
data. It compares accepted, applied, published, settled and retention
frontiers, both seed writes, all scheduled payloads, retired names and
the counts, XOR and sum of hashes for retained rows. This exercises
process recovery with warm filesystem caches and whatever WAL remains
at drain. It does not measure a power loss, a mid-checkpoint crash or
worst-case recovery with a full WAL.

| Threshold MiB | Peak WAL MiB | WAL at exit MiB | Catalog open ms | Engine open ms |
|---|---:|---:|---:|---:|
| 16 | 23.0 | 5.6 | 63.1 | 113.2 |
| 64 | 73.7 | 49.4 | 119.0 | 168.3 |
| 256 | 260.3 | 69.3 | 151.0 | 201.2 |
| 256 repeat | 264.1 | 67.1 | 145.8 | 193.9 |

Catalog open is part of engine open. Peaks come from 10 ms samples of
both WAL files. The checkpoint threshold triggers work and can be
exceeded. Recovery times depend on the residual WAL and its contents,
so these measurements cannot establish a fixed cost per threshold.

## Reproduction

Follow the [runner instructions](../../benchmarks/layout10/README.md#exercise-repeated-checkpoints-on-a-synthetic-store)
and repeat 256 MiB last with a fresh output directory. Trial order
was 256, 16, 64, 256-repeat. Evidence is under
`.claude/layout10-validation/checkpoint-cycles` in the main checkout.
The first fixture was generated separately with `fast_retire.seed`.
The [diagnostic wheel](retirement-costs.md#reproduction) was the same
one used for E and F, SHA-256
`4424d842d9f397b545b7e9258f74b83a1288582dcb20049c32111d92c2ccd412`.
It predates the Phase 1 release candidate. The measurements isolate
the threshold with this build. The harness can regenerate the summary
from each completed trace with `checkpoint_cycles.analyze(root)`.
