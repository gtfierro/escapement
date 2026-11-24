# Acceptance of batch input declaration sharing

Checkpoint 92885cf and the uncommitted prototype ran from identical copies of one sealed DuckDB database in fresh Linux processes. Three paired blocks alternated build order and rotated cases. The load offered 180 writes of 100 readings over 18 seconds per run. There were four native workers, one Polars thread, 200,000 training readings and 40,000 scoring windows. Warm cases changed and restored a single feature before timing. The timed runs used the ordinary publication path with scorer profiling disabled.

Original → prototype. Write p99 and receipt p99 pool the individual writes. Epoch and sampled peak process-tree RSS are medians of three run totals. The longest wait is the maximum ingest-call-to-publication time among writes that overlapped application.

| Case | Scorer | Write p99 ms | Receipt p99 ms | Applying epoch ms | Longest overlapping wait ms | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|
| baseline | cold | 56 → 56 | 46 → 34 | — → — | — → — | 221 → 220 |
| baseline | warm | 55 → 57 | 34 → 45 | — → — | — → — | 324 → 323 |
| compute | cold | 56 → 57 | 46 → 45 | 15 → 20 | 29 → 63 | 457 → 457 |
| compute | warm | 57 → 54 | 46 → 36 | 20 → 32 | 34 → 37 | 556 → 555 |
| publish | cold | 502 → 496 | 493 → 487 | 632 → 666 | 741 → 686 | 630 → 626 |
| publish | warm | 457 → 396 | 447 → 382 | 596 → 557 | 620 → 564 | 630 → 625 |

## Paired changed-model results

Pairs improved and median within-pair percentage change where lower is better.

| Scorer | Epoch | Write p99 | Longest overlapping wait | Peak RSS |
|---|---:|---:|---:|---:|
| cold | 1/3 (+5.4%) | 1/3 (+18.5%) | 1/3 (+13.1%) | 3/3 (-0.5%) |
| warm | 3/3 (-6.6%) | 3/3 (-21.5%) | 3/3 (-15.3%) | 3/3 (-0.6%) |

The enabled oracle checks the model, every score, the live terminal relations, and publication of all receipts. The sample covers one fixture and one changed-model publication per run. Raw traces include the recorded scheduled times and receipt times, epoch frontiers, and process-tree RSS samples.
