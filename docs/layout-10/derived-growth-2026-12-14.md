# Why derived builds slow as a plan fills

**The combined builds ran 2.7 times faster.** The evaluator works
through instances whose output names sort in a different order. Giving
nearby outputs nearby IDs helps DuckDB skip row groups when checking
for old keys. The [full replay](#full-replay-results) also tested
skipping empty deletes and narrowing sparse settlement joins.

## What changed in the live replay

Neutra ran Escapement 2b5516e, harness 904b64c and batched Acquirium
5039f4a4. The [two-plan replay](cleaner-windows-2026-12-13.md) holds the
derived range native through both activations. The hourly build produced
1,572,459,348 readings across 30,079 instances. Activation through hashing
took 6 h 20 min. The scalar control stopped early, so we have no full
scalar digest to compare. The six-hour replacement was still running
when these samples were taken.

[Build growth](../../benchmarks/layout10/build_growth.py) subtracts
successive counters over complete 15-minute intervals. Published changes
are settled rows plus the outstanding log, differenced across endpoints.
One cut settles a prefix of whole epochs. The table skips the first
interval of each plan to exclude the live probe burst. Times are minutes
from the plan event, rounded.

| Plan and minutes | Changes/s | Changes/epoch | Settled rows/cut | Seconds/cut | Of which holding swap gate |
|---|---:|---:|---:|---:|---:|
| Hourly 15–30 | 128,245 | 243,100 | 497,524 | 1.48 | 0.63 s |
| Hourly 345–360 | 43,166 | 243,044 | 468,342 | 6.03 | 1.92 s |
| Six-hour 15–30 | 203,002 | 256,329 | 548,764 | 1.37 | 0.61 s |
| Six-hour 120–135 | 78,953 | 256,743 | 484,041 | 4.31 | 1.49 s |

The hourly publisher was still moving about 243k changes per epoch
while throughput fell by two thirds. Settlement cost quadrupled for a
slightly smaller cut. The writer spent less than 50 ms total **waiting**
for the swap gate in each interval. Holding the gate delays new snapshot
registration. The timers overlap foreground work, so they cannot be added
to infer stall time. Parquet rows written stayed flat throughout both
builds so far. The early six-hour cuts were cheap again with all the
hourly history retained. A new range of stream IDs fits that pattern.

## Where CPU went

A 35-second user-space profile of the replay process during the six-hour
build at 08:27 Mountain time on Dec 14 collected 18,083 samples at 39 Hz
per active thread. Of these, 4,468 (24.7%) landed in DuckDB hash join
probing (`JoinHashTable::GetRowPointers`) and 2,787 (15.4%) in integer
filtering (`ComparisonFilterExecutor::SelectTyped<int>`). The wheel was
stripped. Attribution counts only unique byte-identical instruction
blocks of at least 40 bytes matched to a local symbolized DuckDB build.
These operators run in several queries. The samples do not identify
the fraction attributable to an individual SQL statement.

A separate 35-second check at 08:32 compared cumulative process CPU
times. The main process used 462 CPU-seconds, about 13 cores. Its eight
worker children used about five CPU-seconds combined, at whole-second
resolution. This is a late cleaner sample. It says little about the
earlier scalar energy calculations.

## How the native scans grow

In the control, [plan activation](../../crates/escapement/src/series/store.rs#L716)
assigns new IDs in stream-name order. [Build scheduling](../../crates/escapement/src/repair/build.rs#L78)
prioritizes readers and depth, then instance ID. In the hourly plan the
median group of 16 adjacent instances covers 89.9% of the output-name
rank range between its smallest and largest IDs. Sorting each appended
batch by ID leaves many DuckDB row groups covering much of the same
range. Their minimum and maximum IDs give little help ruling out a match.

Four operations can encounter that layout.

1. [Prefetch](../../crates/escapement/src/repair/instance.rs#L550) requests
   prior output values to compute differences. The [native read](../../crates/escapement/src/store/duck/read.rs#L43)
   filters by stream and time.
2. [Publication](../../crates/escapement/src/store/duck.rs#L782) checks
   how many changed keys already exist at the preceding epoch.
3. [Settlement](../../crates/escapement/src/store/duck/settle.rs#L110)
   joins each affected native table with the delta to preserve old versions.
4. In the control the [swap transaction](../../crates/escapement/src/store/duck/settle.rs#L372)
   joined it again to delete matching keys, even when the first join was empty.

The [scan probe](../../benchmarks/layout10/native_scans.py) uses DuckDB
2.0.0 and the real plan names with synthetic readings. One native span
holds 256 points per stream, ordered by batch and then stream and time.
The next 16 streams contribute 4,096 keys. The replacement model places
the 75 energy inputs first and swaps adjacent eight-stream blocks among
the remaining cleaners. The mixed case replaces one new stream with one
already present halfway through the build.

| Model with 6,291,456 prior rows | ID order | Native read | Publication check | History join | Delete |
|---|---|---:|---:|---:|---:|
| Both plans, fresh or mixed | Output name | 6,291,456 | 6,291,456 | 6,291,456 | 6,291,456 |
| Hourly, fresh | Instance | 0 | 0 | 0 | 0 |
| Hourly, mixed | Instance | 122,880 | 69,632 | 69,632 | 69,632 |
| Replacement, fresh | Instance | 139,264 | 40,960 | 40,960 | 40,960 |
| Replacement, mixed | Instance | 262,144 | 116,736 | 3,190,784 | 3,190,784 |

With name order, the same operations also scanned every row at 262,144
and 2,097,152 prior rows. With instance order in the mixed replacement
case, adding a literal stream list to the two settlement joins reduced
each to 116,736 rows scanned. The list alone did nothing for name order.
Both versions matched the expected overlap and delete counts.

These are DuckDB operator scan counts on the native branches. The probe
omits history, log overlays, other spans, real stream densities and
concurrency. It models output ranks rather than recovering actual row
groups from the live database. It measures neither device I/O nor a
replay speedup.

## Full replay results

Neutra used fresh stores with the same archived plans, batched Acquirium
worker and transform paths. The control used harness `904b64c`. The
candidate used `5d57e6e` with all three changes. The combined result
does not establish the contribution of any single change.

| Measurement | Batched control | Candidate |
|---|---:|---:|
| Import through first flush | 58.6 min | 57.4 min |
| Hourly build | 6 h 12 min | 2 h 16 min |
| Six-hour and energy build | 5 h 14 min | 1 h 57 min |
| Combined builds | 11 h 26 min | 4 h 13 min |
| Derived seal | 145 s | 157 s |

Build time runs from the plan event through the last built receipt,
excluding digest computation. At about 1,540 hourly instances remaining,
the preceding 15 minutes averaged 41,506 changes/s in the control and
177,797 in the candidate. Settlement took 5.93 and 0.70 seconds per cut
respectively. Sealing cost about 12 seconds more after both builds.

Both `verified_derived` events matched the control by stream name.
The hourly digest covered 1,572,459,348 readings in 28,734 nonempty
streams. The replacement covered 1,640,570,830 in 28,807. The small
scalar fixture also matched across plan retirement, and the two batched
wheels agreed after a sealed source correction, deletion and second
reopen. The interrupted full scalar run still lacks output digests.

Both original runs sustained 10 writes/s before stopping on the first
concurrent settlement trial. The harness treated a safe partial flush
as fatal. The [corrected harness](../../benchmarks/layout10/replay.py)
recorded partial cuts separately in fresh maintenance trials on closed
store copies. Each copy accepted 9,000 writes across three rounds of
idle, settlement and pruning. The control recorded 55 partial flushes
and the candidate 47. Both drained to zero and verified 1,673,230,934
source rows after reopening.

| Source observation p99 at 10 writes/s | Control | Candidate |
|---|---:|---:|
| Idle | 91.2 ms | 97.4 ms |
| Concurrent settlement | 101.8 ms | 92.9 ms |
| Concurrent pruning | 138.5 ms | 127.8 ms |

Each cell pools 3,000 receipt observations. Observer queueing contributes
to this latency. The follow-up trials have separate traces under
`live-flush/derived-polars` and `live-flush/derived-locality` in the
local validation directory. Neither original trace ended with a reopen.

## Default implementation

- Plan activation allocates missing sources in name order followed by
  missing outputs in template, instance key and port order. Existing IDs
  stay fixed. Scheduler priority and public name ordering are unchanged.
  A fresh store is necessary to measure allocation across an entire plan.
- A native table whose history join matched no keys skips its delete.
  The swap still checks the generation and settled prefix and publishes
  intermediate versions and final inserts.
- A cut of at most 128 distinct streams adds their complete list to both
  native joins, including IDs touched only by tombstones. Broader cuts
  use the exact key join alone. The cap limits SQL size and the extra
  distinct scan has a cost even for broad cuts.

The experimental Cargo switches were removed at promotion. To reproduce
the historical comparison, use `5d57e6e` with `instance-order`,
`skip-empty-delete` and `sparse-settlement` on the Escapement crate.
Use the same transform directory for both runs. Moving identical scripts
changed the compiled function digests in preflight.

## Reproduce on Neutra

Use the same replay environment with DuckDB 2.0.0. The first command
reads the append-only trace. The second uses only the plan JSON and a
one-thread, 512 MB in-memory fixture. Neither opens a replay store.

```sh
ROOT=/home/gabe/src/acquirium/escapement/.claude/layout10-validation/derived-polars
uv run --no-cache --offline --no-project --python "$ROOT/venv/bin/python" python -B benchmarks/layout10/build_growth.py "$ROOT/full-hybrid/events.jsonl"
uv run --no-cache --offline --no-project --python "$ROOT/venv/bin/python" python -B benchmarks/layout10/native_scans.py
```

The local `slowdown/` subdirectory contains `windows.jsonl`,
`scan-counts.json`, `workers.txt`, `derived.data`, `map.py` and `map.log`.
The CPU mapping is specific to this capture and the two local binaries.
