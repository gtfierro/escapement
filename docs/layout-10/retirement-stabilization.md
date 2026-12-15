# Short native retirement replay

The [direct timing follow-up](retirement-costs.md) isolates checkpoint
work and shared storage lock waits in the same fixture.

## Workload

The [runner](../../benchmarks/layout10/fast_retire.py) creates a fresh
layout 10 store. Two real writes establish epochs. To avoid rebuilding
the entire archive, the runner then seeds one native span offline, while
holding the closed store's ownership lock. Its 4,000 synthetic derived
streams have 5,000 numeric rows each. Every other stream has ended.
These names have no associated cleaner plan. This fixture measures
the cost of reclaiming dense native data. It excludes sealing,
activation, the large catalog, cleaner work and paused readers.

Run the same 20-key source workload at 10 Hz for 60 idle writes, then
60 writes with concurrent explicit prune requests. Maintenance runs in
the background. The final flush finishes any remaining work, including
cleanup that falls outside the scheduled write window. Use the 16 MiB
checkpoint threshold, 100,000-row delete steps, two engine workers and
a 4 GB DuckDB memory limit. Measure from each fixed offer deadline to
the native source commit. Count misses above twice that run's idle
median and also above the common 100 ms period. Mark offers during
native cleanup by their deadlines between the first and last delete
steps, including gaps between them.

The checks require 100 committed native steps, one final name batch,
an overlapping live offer and restart verification. The engine must
apply all 120 scheduled writes. Verify their payloads live and on
reopen. Require exactly 2,000 retired names, no expired native rows
and unchanged survivor counts, XOR and sum of hashes including
stream, time, both value columns and stamp.

## Scheduling experiment

The optional profiling control in [upkeep.rs](../../crates/escapement/src/upkeep.rs)
checks for admitted source requests after each completed background
cleanup step. When any are pending, release the FIFO ticket, wait for
the already accepted sequence to publish or for a fixed deadline,
then request another ticket. Later admissions cannot extend the
deadline. No grace applies to explicit flush, shutdown drains or
settlement steps. The control neither changes the native transaction
size nor allocates a new table for survivors.

## Neutra results on December 15

All nine runs verified. Each measured window lasts six seconds. The
table includes every run, including the slow third baseline. An active
miss exceeds twice that trial's idle median. The next column uses a
fixed 100 ms deadline for those same active offers. The final column
counts misses across all 60 pruning offers, including any outside the
deletion window.

| Grace | Run | Cleanup (s) | Active misses / offers | Active over 100 ms | All misses |
|---|---|---:|---:|---:|---:|
| 0 ms | 1 | 3.25 | 10/33 | 8 | 20 |
| 0 ms | 2 | 3.04 | 6/30 | 4 | 6 |
| 0 ms | 3 | 5.28 | 35/44 | 33 | 35 |
| 25 ms | 1 | 4.49 | 10/44 | 9 | 10 |
| 25 ms | 2 | 4.31 | 7/33 | 4 | 7 |
| 25 ms | 3 | 4.26 | 6/42 | 5 | 6 |
| 50 ms | 1 | 5.06 | 2/44 | 1 | 2 |
| 50 ms | 2 | 4.10 | 6/41 | 4 | 6 |
| 50 ms | 3 | 4.39 | 6/44 | 5 | 6 |

Keep zero grace in production. At 50 ms, cleanup took a median 4.39 s
versus 3.25 s. Even in its best trial two active commits missed their
budget. The third baseline accounts for 35 of 51 active misses, so the
pooled reduction exaggerates the typical benefit. In one trial for
each policy cleanup continued after the last scheduled arrival, by
0.97, 1.10 and 0.70 s respectively. Short trials can reject a poor
tradeoff but cannot certify p99. Measure the long individual delete
and checkpoint stalls before increasing any scheduling delay.

### What still blocks writes

Use the same exposure test as the large replay. Starting at each
scheduled deadline, check whether a WAL checkpoint notification
interval overlaps the next idle median's worth of time. This window
is independent of how long the write took. Pooling the three runs
per policy gives these counts during native cleanup.

| Grace | Misses near WAL transitions | Misses outside those intervals |
|---|---:|---:|
| 0 ms | 11/12 | 40/95 |
| 25 ms | 10/12 | 13/107 |
| 50 ms | 10/12 | 4/117 |

At 50 ms, ten of the fourteen remaining misses were near checkpoints.
The notifications cover only part of a checkpoint and may arrive late.
Use this association to prioritize direct timing of checkpoint work.
It does not establish that those ten writes waited on a checkpoint.

## Reproduce

Use a release wheel with `replay-profile` alone in the existing replay
environment. Supply an unused directory below the scratch root for
each run. The runner holds the benchmark lock and removes the disposable
store, keeping the trace and summary.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/fast_retire.py --wheel "$WHEEL" --grace 0 --output "$OUT/b1"
```

Substitute 25 or 50 for the grace in milliseconds. The default is zero.
Use the order 0/25/50, 25/50/0, 50/0/25. Keep the first release build
for the entire comparison.
