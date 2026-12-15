# Scheduling and native reclamation experiments on Neutra

Follow-up work tested [FIFO maintenance handoff](maintenance-turns-2026-12-15.md)
and [selective retirement](selective-retirement-2026-12-15.md).
The comparisons below refer to the original scheduler at `84c3edb`.

The [pruning study](pruning-2026-12-15.md) identified two problems.
Manual pruning waited for a background cycle to finish. Live writes
slowed down during native deletion. These experiments test the two
mechanisms separately, then rotate the order of the steady controls.

Yielding reduced the longest manual wait from 54 s to 264 ms.
Rebuilding the native tables on top of that change cut total cleanup
from 57 s to 14 s. Both the initial cleanup and one of three steady
pruning rounds still missed the live commit target. Keep both changes
experimental.

## Comparison design

Each initial trial used an independent copy of the same populated replay,
a 32 GB DuckDB limit and the same 20-key writes at 10 Hz. Round 3 has
1,000 requests each during idle, settlement and pruning, in that order.
Idle permits automatic upkeep. Each variant adds one change to the
previous one. The rebuild result includes the scheduling change.

1. **Control** uses the measured `84c3edb` replay from the pruning study.
   It holds the maintenance mutex across a fixed target and all eligible
   cleanup, with at most 100,000 native deletions per step.
2. **Yield** uses `replay-yield`. The background worker releases the turn
   after a committed cleanup step, waits 1 ms and reacquires it. Once a
   second it resamples the safe settlement target. Explicit flush and
   shutdown still drain their fixed targets. A 1 ms pause gives another
   caller a chance to run. It provides no fairness or latency guarantee.
3. **Rebuild** uses `replay-rebuild`, which includes yielding. For each
   affected native derived span, create a constrained table and copy the
   surviving rows with their original version stamps. Update the owning
   span and drop the original table in the same transaction. Existing
   readers keep the previous DuckDB catalog snapshot.

The two native spans held 114,222,996 and 6,782,881 expired rows alongside
117,109,160 and 6,888,178 survivors. The obsolete share was about 49% in
each. A rebuild copies roughly as much as it discards on this input.
A sparse correction or small retirement can have a much higher copy cost
per discarded row. Neither feature is enabled by default.

## What yielding changes

In the control the sampled settlement cursor stayed put for the entire
cleanup. With yielding, 100 settlement transactions advanced it by 1,118
epochs between the first and last samples in the cleanup window. The
sampled maximum queue of retired files fell from 178 to 11. The full
cleanup took about 3.4 seconds longer. Manual pruning could make progress
throughout, while live writes still saw substantial delays.

The timing target is scheduled offer through source commit, p99 no more
than twice that round's idle p50. Report a miss when an individual write
exceeds that budget. The longest maintenance mutex wait is a separate
measurement. Backlog and memory are sampled once per second. The initial
retirement happens once per trial. Its p99 is descriptive and cannot
establish a repeatable improvement on its own.

## Initial retirement measurements

| Round 3 metric | Control | Yield | Yield + rebuild |
|---|---:|---:|---:|
| Total reclamation, s | 53.79 | 57.23 | 13.70 |
| Native work, s | 44.08 | 45.59 | 2.26 |
| Sealed groups, s | 9.41 | 11.28 | 10.88 |
| Native steps | 1,211 | 1,211 | 2 |
| Longest mutex wait, ms | 53,910 | 264 | 1,308 |
| Longest explicit prune call, ms | 53,949 | 344 | 1,347 |
| Peak sampled log rows during pruning | 10,860 | 260 | 420 |
| Peak sampled retired files during cleanup | 178 | 11 | 26 |
| Peak sampled process RSS, GiB | 1.58 | 1.59 | 4.34 |
| Peak sampled store size, GiB | 44.84 | 44.70 | 44.70 |
| Idle commit p50, ms | 48.15 | 47.57 | 48.14 |
| Idle commit p99, ms | 104.16 | 82.53 | 80.06 |
| Settlement commit p99, ms | 94.75 | 91.13 | 90.51 |
| Settlement p99 / idle p50 | 1.97× | 1.92× | 1.88× |
| Prune commit p99, ms | 168.81 | 164.99 | 104.98 |
| Prune p99 / idle p50 | 3.51× | 3.47× | 2.18× |
| Prune misses / 1,000 writes | 75 | 85 | 25 |
| Misses / offers during native work | 69 / 441 | 70 / 456 | 8 / 22 |
| Misses / offers during sealed work | 3 / 94 | 10 / 113 | 9 / 109 |

Elapsed reclamation starts at the first recorded physical cleanup step
and ends at the last, including time between steps. The worker processed
178 sealed groups and eight batches of names in each case. Wall times
for separate groups exclude the small gaps between groups. These timings
are independent of the duration of any single manual prune call.

Rebuild finished its two native steps in 207 and 2,044 ms respectively.
The largest transaction can still monopolize the maintenance turn for
seconds. The worker completed 19 settlements between the first and last
samples during reclamation. Rebuilding reduced the window of exposure to
native work. Only 22 requests arrived during the two native transactions
and the gap between them. The slowest took 166 ms to commit. Avoid
inferring a reliable within-transaction p99 from so few samples.

The initial prune phase still exceeded its 96.3 ms budget. All three
variants missed the initial target. The low idle median and variable
idle p99 make it important to report both phases for every repetition.

## Steady writes after retirement

The rebuild run flushed after round 3 in 54 ms and checked the retired
file queue was empty. The remaining rounds used the same engine and
fresh keys with increasing event times. Each phase lasted about 100 s.
The explicit worker waits a second between calls. All 188 physical
reclamation steps had already completed. Pruning here measures advancing
retention alongside normal work. These are repetitions within one run.

| Round and order | Idle p50 / p99, ms | Budget, ms | Settle p99, ms | Prune p99, ms | Prune result |
|---|---:|---:|---:|---:|---|
| 4 · idle, settle, prune | 49.51 / 95.44 | 99.03 | 90.39 (1.83×) | 90.35 (1.82×) | Pass |
| 5 · settle, prune, idle | 49.61 / 82.70 | 99.23 | 87.43 (1.76×) | 107.44 (2.17×) | Miss |
| 6 · prune, idle, settle | 50.65 / 98.00 | 101.29 | 85.97 (1.70×) | 95.75 (1.89×) | Pass |

Budgets use the unrounded idle medians. In order, 41, 36 and 45 writes
overlapped a call that advanced retention. For settlement the counts
were 85, 96 and 92. The peak sampled change log across these nine phases
was 240 rows.

Pruning had 6, 17 and 7 individual misses in rounds 4–6. The paired
idle counts were 6, 3 and 9. Settlement had 3, 3 and 1. All three
settlement rounds passed. The initial and steady phases across the two
new trials completed 9.997–10.003 writes/s at 10 Hz. After the final
submission in each phase, observers drained in 67–117 ms. The final
explicit flush took 34 ms for yield and 35 ms for rebuild.

In round 5, four of the 17 misses overlapped an explicit prune call
even when counting calls that made no progress. The remaining 13
alone would exceed the p99 allowance. This rules out waiting inside
explicit prune calls as a complete explanation. Background work and
costs that persist beyond the call can still affect other requests.
For the 17 misses, the admission log commit averaged 11.4 ms more than
the phase mean and publication commit averaged 11.8 ms more. The gap
between log commit and reading pending requests grew by another 10.0 ms.
Several stages contributed. These intervals do not isolate a device,
lock or DuckDB operation as the cause.

## What to do next

Keep [H4](acceptance.md#h4--scale-and-performance) open. The change to
scheduling is useful for backlog and manual wait. For a production
candidate, prefer handing off between committed steps when a caller
is waiting or settlement is due. Check progress under continuous load
and preserve the fixed flush and shutdown behavior. The fixed 1 ms
pause in this trial is an experimental setting.

For dense retirement, compare rebuilding against bounded deletion at
several obsolete fractions on both small and large spans. Measure peak
temporary space and memory with a snapshot held across the swap.
Require a size and space limit before selecting rebuild. Keep bounded
deletion for sparse cases until the crossover is measured.

For live writes, capture automatic settlement intervals, the handoff
from durable admission to the driver, and checkpoint timing alongside
both commits. Repeat the rotated controls with the ordinary build plus
timers on a cleaned copy. This separates routine variance from the
effect of changing the retirement implementation. The maintenance
trials here do not cover overlapping bulk import.

## Verification and limits

The yield trial applied all 3,000 requests and the rebuild trial applied
all 12,000. Both verified receipts and live payloads with no dropped
timings or sampled faults. Each reopened with settlement at publication,
an empty change log and zero retired files. Both matched all archived
source digests across 1,673,230,934 readings.

In each copy 30,081 names moved to the retired set and 121,005,877
expired native derived rows disappeared. Both native spans matched
the original survivor counts and the XOR and sum of DuckDB row hashes
over stream, time, numeric value, text and version stamp for 123,997,338
rows. These fingerprints are a check on the affected native tables.
Sealed derived outputs still need independent full verification. Sampled
store sizes cannot establish a worst-case workspace bound or demonstrate
space returned to the filesystem after checkpoint or repack.

Focused Rust tests passed with the default build (52), yield (52)
and rebuild (53), including rollback before commit and a held snapshot
that first binds the old table after the swap. All 36 Python replay
checks passed, along with formatting, Clippy and diff checks.
The disposable test stores were removed after verification.

## Reproduction

Use the [retirement runner](../../benchmarks/layout10/README.md#compare-retirement-policies)
from `1b6329a` with the archived `derived-locality/full-hybrid` source,
seed 1213, two workers and eight build workers. Neutra has 16 logical
CPUs. The release wheels used Python 3.12.14. Run one at a time. Use
`initial` for yield and `rotate` for rebuild. Pass `--turns 178 1211 8`
and `--turns 178 2 8`, respectively, to `pruning.py` on these traces.

The local evidence directory under the main checkout is
`.claude/layout10-validation/reclamation-ab/`. It contains
`control.metrics`, `before.txt`, the native fingerprint query
(`native.py`), the phase analysis (`metrics.py`, `stages.py`) and the
two measured runs in `schedule/` and `rebuild/`. Each run has the
wheel, build revision `d7df216` plus `diagnostic.patch`, the raw trace
in `paired/events.jsonl`, `paired.json`, `metrics.txt` and `after.txt`.
The [control](pruning-2026-12-15.md#verification-and-reproduction) is
from the earlier investigation.

An initial attempt in `yield/` stopped before live offers because the
Python extension lacked the profiling hook. After fixing the feature
forwarding, the yield runner used that closed private copy after a
recovery flush. Its local `trial.py` ran only round 3. The rebuild
trial used a fresh private copy and the rotated runner.

| Wheel | SHA-256 |
|---|---|
| Yield | `7f3d157f95e44ce24e1b3c2e141ede5961b5dd3323cc328cce063db88651add0` |
| Yield + rebuild | `1e9818dedd0785142de600199740cae6981ae358c124068ce5d860e08c8f26d9` |
