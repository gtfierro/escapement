# Live-write acceptance after simplifying window context

Linux, file-backed DuckDB, four native workers, and one Polars thread. The original and combined release executors used identical copies of one sealed database, 200,000 training rows, 160 passes, and 40,000 scoring windows. Each run offered 100 live readings every 100 ms for 18 seconds, then drained. Three blocks rotate cases and alternate build order within each case and temperature. Warm runs change and restore one feature before timing. Native worker count was fixed. No scorer profiling was enabled in the timed runs.

Values are original → combined. Write and receipt p99 pool 540 live calls per cell. Applying epoch and RSS are medians over the three runs, with RSS sampled across the process tree every 20 ms. The last column is the single longest call-to-publication wait among live writes overlapping the applying epoch.

| Scenario | Scorer | Write p99 ms | Receipt p99 ms | Peak RSS MiB | Applying epoch ms | Longest overlapping write ms |
|---|---|---:|---:|---:|---:|---:|
| baseline | cold | 74 → 64 | 50 → 49 | 221 → 223 | — | — |
| baseline | warm | 58 → 62 | 47 → 49 | 324 → 324 | — | — |
| compute | cold | 56 → 57 | 34 → 46 | 938 → 457 | 21 → 32 | 33 → 55 |
| compute | warm | 58 → 57 | 47 → 36 | 1,037 → 557 | 19 → 15 | 69 → 55 |
| publish | cold | 666 → 561 | 653 → 551 | 1,115 → 629 | 815 → 704 | 833 → 762 |
| publish | warm | 711 → 524 | 702 → 515 | 1,113 → 630 | 805 → 692 | 941 → 750 |

## Changed-model writes overlapping application

| Scorer | Build | Overlapping calls | Write p99 ms | Longest wait ms | Matched live-only p99 ms |
|---|---|---:|---:|---:|---:|
| cold | before | 24 | 822 | 833 | 58 |
| cold | move | 22 | 753 | 762 | 44 |
| warm | before | 25 | 940 | 941 | 27 |
| warm | move | 21 | 737 | 750 | 46 |

## Context bytes

A separate changed-model run captured all ten serialized requests delivered to the scorer. File capture was disabled during the timed comparisons. Counts below include each field name, colon and complete value. Separating commas and braces are listed as overhead. Input fields include the entire inputs array and its delimiters.

40,000 distinct windows, 2 distinct input declarations excluding clipped bounds, 21,807,070 total bytes.

| Field | Bytes | Share |
|---|---:|---:|
| inputs | 15,240,000 | 69.9% |
| window_start_ns | 1,480,000 | 6.8% |
| window_end_ns | 1,400,000 | 6.4% |
| window_ns | 1,240,000 | 5.7% |
| plan_id | 880,000 | 4.0% |
| applied_through | 800,000 | 3.7% |
| epoch | 400,000 | 1.8% |
| window punctuation | 320,000 | 1.5% |
| job fields, delimiters and window list | 47,070 | 0.2% |

The input-by-field counts and per-run metrics are in [context-bytes.json](context-bytes.json) and [comparison.json](comparison.json). The native-control comparison from the preceding experiment used a separate fixture-specific executor. No production native as-of plan was enabled.

The longest overlapping write fell in each of the six changed-model pairs. The unchanged-model case had write p99 near 57 ms on both builds. These 18-second runs measure a single publication and leave the long-soak acceptance criterion open.

Across all ten requests, the same two static input declarations contributed 8.68 MB of fields. Input spans matching the window bounds contributed another 5.44 MB. Repeated job diagnostics contributed 2.08 MB. A focused transport experiment could send the declarations once per batch, reconstruct the current Python dictionary, and compare end-to-end latency including reconstruction. Partial-window bounds and zero-row inputs still need their existing semantics. At four workers the earlier native reference took 325 ms for 40,000 windows on this fixture. A tighter publication target also calls for measuring native preparation and output application.
