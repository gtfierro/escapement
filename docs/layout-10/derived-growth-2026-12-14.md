# Why derived builds slow as a plan fills

**Test stream ID locality first.** The evaluator works through instances
whose output names sort in a different order. DuckDB repeatedly checks
growing native tables for keys that are usually absent. In a controlled
probe, changing only the output ID allocation let it skip almost all the
old rows. A full replay is still needed to measure the wall-time benefit.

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
4. The [swap transaction](../../crates/escapement/src/store/duck/settle.rs#L372)
   joins it again to delete matching keys, even when the first join was empty.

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

## Recommended experiment

1. Compare the current allocation with assigning **new derived IDs**
   in deterministic template, instance key and port order. Preserve
   existing IDs, source semantics and priority for downstream readers.
   Review the documented name-order contract and every caller of
   `plan_streams`. A control that changes only the scheduler's final
   tie-break to output ID would preserve allocation but may scatter
   source reads. Measure both input and output work.
2. Separately skip the native delete when the staged history join found
   zero matches, subject to the existing generation check. Test a bounded
   explicit stream predicate for sparse corrections. Keep the exact key
   join, history and tombstone handling. Do not infer absence from a
   stream being new to a particular pass.
3. Compare early and late cuts at equal input budgets. Check per-stream
   output digests against this batched run, prior snapshots after plan
   retirement, correction and restart, final seal cost, and live write
   latency. Keep the scalar comparison open. A faster build that simply
   moves its cost into sealing or foreground writes is insufficient.

## Candidate and comparison

The `scaling/step-4-locality` trial enables three independent Cargo
features. All three default to off. The same batched worker and archived
plans run on both sides.

| Feature | Change | Boundary |
|---|---|---|
| `instance-order` | Allocate missing sources by name first, then missing outputs by template, key and port | Existing IDs stay fixed. Scheduler priority is unchanged. A mixed activation can assign different numeric IDs to new sources. |
| `skip-empty-delete` | Skip a native table's delete when its exact old-key join is empty | The swap checks the generation and settled prefix. Intermediate versions and final inserts still publish. |
| `sparse-settlement` | Add the complete stream list to the native history and delete joins | Use one list for the whole cut, including tombstones. Above 128 distinct streams use the original exact join alone. |

The cap limits SQL size. It is a trial value. The extra distinct scan
costs work even on broad cuts. Check source import as well as backfill.
The stream allocator is shared by admission, preview, activation and
repair. Read results remain ordered by name where the API promises it.

Use separate fresh stores under `derived-polars` and `derived-locality`.
Pass the control's original `derived-polars/transforms` path to both
runs. Copying identical scripts to a different path changed the compiled
function digests in preflight. Reusing the path matched every digest.
Reusing an existing catalog would leave all previous output IDs in place.
Compare the candidate against the batched trace by stream name. Require
`verified_derived` for both plans before claiming equivalence. A missing
reference leaves the corresponding comparison open. The small scalar
fixture checks 780 hourly and 1,361 replacement readings including
reopening the retired plan's snapshot. Both installed batched wheels
also produced identical output digests after a sealed source correction
and deletion. The fixture checked each allocation order in its closed
catalog and reread both earlier snapshots after a second reopen. Full
scalar equivalence remains open.

Compare the 15-minute windows at similar numbers of remaining instances,
including changes per second, rows per cut, seconds per cut and swap hold
time. Include import, final seal, live write latency and reopen in the
decision. If the result is mixed, rebuild with individual flags omitted
to isolate costs. A combined run cannot assign a speedup to one flag.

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
