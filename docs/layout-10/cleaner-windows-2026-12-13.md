# What an Eichler cleaner rebuild evaluates

The [replay](../../benchmarks/layout10/replay.py) builds two plans in
sequence to exercise replacement of a populated plan. The active plan
filters each stream by its own hourly mean and population standard
deviation. A reading more than two standard deviations from the mean
is dropped. Text passes through. The candidate uses a different cleaner
and six-hour buckets, then feeds 75 downstream instances.

| Plan | Cleaner | Nonempty stream buckets | Source readings per bucket |
|---|---|---:|---:|
| Active | hourly-outliers | 251,392,850 | 6.66 |
| Candidate | interpolated-outliers | 44,191,391 | 37.86 |

These are distinct pairs of bound stream and UTC bucket, counting each
pair once if it contains any reading. Empty hours cost no function call.
A rebuild can evaluate a bucket again after a change or retry. The
[completed Step 5 replay](../scaling-plan.md#eichler-profiles) recorded
44,192,269 cleaner windows and included the downstream work. Its 3 h 43 min
covered the candidate rebuild. It cannot predict both phases here.

The count used the closed 59cd657 scratch store on Neutra. All 30,079
hourly bindings had distinct inputs and no validity bounds. No bound
source keys remained in the change log. For each source span, mark occupied
hours in a bitmap from its manifest files or native table, excluding the
synthetic streams. Each boundary aligns with both grids. Counting set
bits and then folding groups of six hours covered 1,673,230,934 readings.
This measures occupancy on the imported streams at both widths.

## Where a worker spends time

Escapement already sends many windows in one Arrow message. The archived
Acquirium 0.4.3b2 wrapper exposes a scalar function. The [worker](../../crates/escapement/python/worker.py#L574)
therefore calls it once for every window in the message. The archived
hourly template has one ordinary measurement input. All 30,079 bindings
carry aliases and none specify a unit conversion. The adapter builds
and joins an alias table for each call, then selects just time, value,
text and stream for this input.

A probe timed disjoint stages on the calling thread over 1,952 complete
hours from eight source files. It used the stored function and runtime
check, with one Polars thread. Input preparation took 43.1%, the cleaner
16.6%, Acquirium output conversion 24.9%, and Escapement output checking
10.0%. The rest includes worker setup and context construction. This is
a sample of the Python worker. It excludes the engine, pipes and storage.

## Check semantics before comparing speed

The worker already supports an opt-in `__escapement_batch__` function.
The probe sent identical Arrow inputs to the ordinary and batch paths.
A direct Polars mean and standard deviation grouped by window changed
the membership of the result. All affected windows contained constant
values. Rounding in a reduction can move the cutoff even for such a
window. Preserve the original per-window Series reductions in input
order, then join the resulting statistics by window and apply a single
filter. That version matched all returned rows and evaluated anchors
in both samples.

| Eight messages of | Inputs | Scalar outputs | Changed rows with grouped reductions | Changed rows preserving reductions | Scalar thread CPU | Batch thread CPU preserving reductions |
|---|---:|---:|---:|---:|---:|---:|
| 244 windows | 10,605 | 10,454 | 514 in 44 windows | 0 | 1.694 s | 0.027 s |
| 976 windows | 42,666 | 42,138 | 2,130 in 179 windows | 0 | 6.453 s | 0.039 s |

The two samples can overlap. Each selected evenly spaced groups from
the first 64,000 rows of each file, skipping the last incomplete group.
These are single local observations during the replay. Timings span
worker run construction through validated results, excluding final IPC
serialization. Larger message sizes illustrate the window caps for
500k and 2M pass budgets. Actual runs also obey a row cap. Neither
measurement establishes end-to-end throughput or full-archive equality.

## Arrow buffers and DuckDB execution

The [Rust encoder](../../crates/escapement/src/exec/wire.rs#L251) builds
Arrow IPC messages. The [pool](../../crates/escapement/src/exec/pool.rs#L474)
sends them through pipes to separate processes. A probe checked the
worker side after receipt on the eight 976-window messages above. The
window ID, timestamp and value buffers all lay inside the received IPC
payload, and all three retained the same addresses through the Polars
import and timestamp cast. This check used PyArrow 23.0.1 and Polars
1.44.2. It says nothing about string buffers, the pipe transfer or
serialization of the results.

DuckDB 2.0.0 read the same Arrow inputs. Grouping by the message-local
window ID with `avg` and `stddev_pop`, joining the statistics to each
row, and retaining text or values within two standard deviations returned
40,320 rows. The reference returned 42,138. All 1,818 missing readings
came from 153 constant windows. There were no extra rows. The batch
function preserving the per-window reductions again matched the reference.
This was an equality check on a single SQL formulation. It did not
compare execution speeds. The scratch probe and output are
`arrow_hourly.py` and `arrow_hourly.log` alongside the other probes.

## Batched cleaner and storage checks

At 3,211 seconds into the hourly plan on 69f2ade the difference from
the last sample before activation was 6,244,294,245 Parquet rows for
128,142,333 settled changes, or 48.7 times. The last sample had no
retired files waiting for deletion. This ratio counts rows written
across all streams, including probes. It excludes DuckDB's own writes.

Escapement 2b5516e delays the first seal of a derived span until the
earliest active, nonfailed build frontier reaches the end of the span.
The [replay](../../benchmarks/layout10/README.md) can additionally hold
the range across the two activations. This costs native DuckDB space
until the second plan finishes. Watch disk, settlement time, ingest
latency and the final seal separately. Reclamation must still respect
snapshots of the first plan.

Acquirium 5039f4a4 adds a six-hour interpolation batch to the hourly
one from a4d37410. On Neutra eight messages of 976 six-hour windows
contained 249,401 readings sampled from the closed source store. The
archived calculation and both new paths agreed exactly on all statuses
and 245,135 output rows. The threshold was 3.5 with the original hourly
source bindings. Calling-thread CPU for worker dispatch, calculation
and validation was 8.48 s for the archived scalar path and 0.093 s for
the batch. This excludes other threads, interprocess transport, the Rust
evaluator and storage. It cannot predict replay wall time.

A second check used both installed runtimes, the archived bindings for
one synthetic counter per energy family, and the actual two activations
projected to those counters. Both produced identical per-stream digests
for 780 hourly rows and 1,361 replacement rows including energy. With
derived import registered, neither plan flush wrote any derived Parquet.
Releasing the range wrote all 2,141 rows once. Both snapshots still
matched after reopen. This checks explicit deferral, not the independent
performance effect of the automatic frontier rule.

Local evidence is under `.claude/layout10-validation/derived-polars/`
in `compare-six.py`, `six-*.log`, `tiny.py` and `small-*.txt`. The full
trial combines batched execution and deferred sealing. A digest comparison
remains open for each scalar plan that did not finish.

## Next checks

1. Test the hourly batch function against the scalar reference over all
   source groups, including constant, mixed text, singleton and threshold
   cases. Keep scalar fallback for unsupported bindings and failures.
   Check the six-hour interpolation separately.
2. Measure derived rewrites alongside throughput. In the first 1,121 s
   after active plan start on 69f2ade, committed Parquet output rose by
   677.2M rows for 48.4M settled transitions, about 14 times. This includes
   live probes and replacements. Maintenance overlapped worker execution.
   Reclamation frees space but still leaves the cost of rewriting files.
3. Compare pass budgets on matching inputs after the current trial. Track
   memory, writes during the build, and output equality alongside speed.

Neutra scratch evidence under `.claude/layout10-validation/59cd657/`
includes `count_windows.py` and `occupied-hours.log`, plus `check_hourly`,
`verify_hourly` and `sizing_hourly` scripts and logs. The replay trace is
in the sibling `69f2ade/full-hybrid/events.jsonl`. The probes ran against
the closed store using the candidate environment. The running replay
kept its original function and settings.
