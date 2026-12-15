# Maintenance handoff and live writes on Neutra

The [checkpoint and delete controls](retirement-controls-2026-12-15.md)
complete the follow-up experiments proposed below.

The [earlier comparison](reclamation-experiments-2026-12-15.md) separated
two problems. A manual prune could wait for the entire retirement wave.
At the same time, an unrelated source write could take longer to commit
during a physical cleanup step. This replay tests the new handoff and
uses additional timers to investigate those slow commits.

## Scheduler

Normal builds now use [FIFO maintenance turns](../../crates/escapement/src/upkeep.rs).
At the end of each successful background step, the worker checks the
queue. If anyone is waiting, it passes the turn and reserves its own
place behind the current waiters under one mutex. Later arrivals queue
behind it. With no waiters the worker continues immediately. Staging,
commit and the catalog progress sample finish before any handoff.

A manual prune keeps the turn through the retention commit. This prevents
another background step from acquiring the directory while the caller
holds engine state for the final check. A background cycle finishes its
current safe settlement prefix, makes cleanup progress, then resamples
the safe cut if the row trigger or one-second timer is due. Explicit
flushes and shutdown drains retain fixed targets. A long transaction,
an explicit flush or other queued work can still delay a caller. There
is no hard time bound.

## Initial retirement

All three policies used 100,000-row native deletes and a copy of the
same populated engine. The first two columns come from earlier runs.
Each policy has one large retirement observation. Compare the direction
and size of changes. These are insufficient repetitions to establish
a stable initial p99.

| Measurement | Whole cycle | 1 ms pause | FIFO |
|---|---:|---:|---:|
| Cleanup, s | 53.79 | 57.23 | 53.81 |
| Longest manual wait, ms | 53,910 | 264 | 55.5 |
| Peak sampled change log during pruning, rows | 10,860 | 260 | 220 |
| Idle commit p50, ms | 48.15 | 47.57 | 47.76 |
| Settlement commit p99, ms | 94.75 | 91.13 | 92.05 |
| Pruning commit p99, ms | 168.81 | 164.99 | 130.77 |
| Pruning misses per 1,000 | 75 | 85 | 58 |

The FIFO run recorded 178 sealed swaps, 1,211 native delete steps and
eight batches of retired names. Of 58 slow writes, 50 were scheduled
during the native phase. The 95.5 ms budget is twice the paired idle
median. Timestamps run from the scheduled offer to the native source
commit, including any time waiting to submit.

### Checkpoint activity

A Linux watcher observed DuckDB closing its main write-ahead log (WAL)
and subsequently deleting or replacing it. This brackets part of a
checkpoint in the bundled DuckDB. The measurements can be delayed by
scheduling. We exclude intervals whose notifications arrived together.
A WAL transition alone cannot identify the thread performing the work.

Within the 429 offers scheduled during native deletion, 41 of 50 misses
overlapped a measured WAL interval. Longer writes have more opportunities
to intersect other work, so also compare fixed windows of one idle
median starting at each deadline, independent of when the write finished.

| Native deletion | Offers | Over budget | Share |
|---|---:|---:|---:|
| WAL interval intersects the fixed window | 49 | 17 | 34.7% |
| No intersection in that window | 380 | 33 | 8.7% |

This association warrants a controlled checkpoint experiment. It cannot
separate checkpoint cost from the delete transactions generating WAL.
Even in the group without a nearby observed checkpoint, more than one
percent of writes exceeded the budget.

## After catch-up

The post-retirement flush took 36 ms. Both the change log and retired
file queue were empty. Each of the next three rounds rotated the order
of 1,000 idle, 1,000 settlement and 1,000 pruning writes on the same
engine. Idle allows automatic work. Each other condition adds a caller
that waits one second between operations.

| Round | Idle p50 / p99, ms | Settlement p99, ms | Pruning p99, ms | Pruning misses |
|---|---:|---:|---:|---:|
| 4 | 49.15 / 95.42 | 84.72 (1.72×) | 88.37 (1.80×) | 4 |
| 5 | 48.54 / 84.15 | 89.97 (1.85×) | 93.08 (1.92×) | 9 |
| 6 | 48.50 / 85.63 | 90.43 (1.86×) | 84.55 (1.74×) | 2 |

All six p99 measurements met the 2× budget. Across these 3,000 pruning
writes, 15 exceeded their individual budgets. Only one overlapped an
explicit prune call. Twelve overlapped settlement transactions that ran
entirely outside any explicit call. The other two overlapped the same
observed WAL transition. In the fixed window comparison, 12 of 157
writes near these independent settlements exceeded the budget, as did
3 of 2,843 elsewhere. Automatic work can also run while a manual caller
waits, so this classification is conservative.

In the round with nine slow pruning writes, applying the source write
averaged 31.8 ms for those nine against 13.2 ms for all pruning writes.
The admission log commit averaged 13.1 ms against 6.8 ms. Waiting for the
driver turn averaged less than 0.1 ms on those nine. The preceding
[rebuild run](reclamation-experiments-2026-12-15.md) had a different
mix of delays. The timers point to concurrent database work across
several stages. They do not establish a single bottleneck in the driver.

Tail events remain even with passing p99. Round 6 included a 400 ms
settlement-phase write. Four of its six over-budget writes overlapped
a 346 ms WAL interval. The watcher recorded 55 close and completion
pairs overall, including two coalesced pairs and no unmatched events.

## Decisions

Keep FIFO handoff and the existing 100,000-row transaction bound.
The [selection experiment](selective-retirement-2026-12-15.md) found
substantial savings for dense numeric spans. Sparse retirements and
text can reverse the result. An offline rule selected 24 winning pairs
after observing the data. A live test and a workspace bound are still
needed before enabling it.

[H4](acceptance.md#h4--scale-and-performance) remains open. Next, vary
the DuckDB checkpoint threshold on disposable copies under the same
dense retirement workload. Hold the deletion budget fixed, measure
checkpoint frequency, WAL and memory peaks, recovery time and live p99,
and repeat the initial cleanup. Then compare against smaller delete
steps at the original threshold. Keep durability enabled. Test concurrent
bulk import separately.

## Verification and reproduction

The 12,000 scheduled 20-key writes ran at 10 Hz with 9.998–10.003
completions per second across the twelve conditions. The peak sampled
change log across all phases was 240 rows. The final flush took 48 ms.
The largest explicit prune took 138 ms including the wait. Sampled
process RSS peaked at 1.62 GiB and the sampled run directory at
44.70 GiB. The trials recorded no missing receipts, payload verification
errors, sampled faults or lost timing samples. In the three steady
rounds, 89, 88 and 89 requests overlapped a flush advancing settlement.
For advancing prune calls the counts were 33, 45 and 46.

Reopen showed all 50,387 receipts applied, settlement at publication
epoch 69,852, 483 sealed files, no pending changes and no retired files.
The archived source digests matched for 1,673,230,934 readings.
The [same native checks](reclamation-experiments-2026-12-15.md#verification-and-limits)
matched the counts and fingerprints of 123,997,338 surviving derived
rows. All 121,005,877 expired native rows were gone and 30,081 names
were retired. These checks do not verify every sealed derived value.

The default build passed 63 focused Rust checks including the FIFO race,
settlement between seals and crash recovery. The opt-in rebuild build
passed 62. All 38 Python replay checks passed. Clippy passed with both
configurations. Disposable stores were removed after verification.

Use the [replay instructions](../../benchmarks/layout10/README.md#compare-retirement-policies)
with the FIFO scheduler from `e7dde3b`, the profiling changes in this
report's revision and the `replay-profile` feature. The run used the same
Neutra reference as the previous comparison, Python 3.12.14, seed 1213,
two workers, eight build workers and a 32 GB DuckDB limit. The local
evidence directory is `.claude/layout10-validation/maintenance-turns/`
under the original checkout. It holds the build revision and patch, raw
trace, paired and pruning summaries, native fingerprints and test logs.
The wheel SHA-256 was
`9c8a8fbb1e3bcb55763ca5601b6bcb46bbd63d723bfed750da06d58db75bf6ee`.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_maintenance.py --source "$SOURCE" --experiment rotate --watch-wal --wheel "$WHEEL" --output "$SCRATCH/paired" > "$SCRATCH/paired.json"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/pruning.py "$SCRATCH/paired/events.jsonl" --turns 178 1211 8 > "$SCRATCH/pruning.json"
```
