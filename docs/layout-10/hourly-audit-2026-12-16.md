# Why the Phase 2 hourly results changed

The [Phase 2 comparison](phase2-2026-12-15.md) found 82,667,429 more
readings in 1,763 hourly output streams than the December 14 replay.
Every added reading belongs to one of 5,938,353 UTC hours in which all
the numeric samples were equal. The earlier filter dropped every
sample in each of those hours. No changed hour had a varying signal.

This change comes from Acquirium's hourly cleaner. The replacement
plan uses a different six-hour cleaner. All 28,807 nonempty output
streams of that plan matched the previous replay.

## Two ways to lose a constant hour

The old rule keeps a numeric reading when its distance from the mean
is at most twice the population standard deviation. It preserves text.
A constant hour has zero mathematical spread, but the two floating-point
reductions can round differently. Acquirium `f5b8ca72` makes the value
column contiguous and accepts all readings when the computed deviation
is zero. That handles the first case below.

| Identical readings | Polars mean | Population standard deviation | Prior count | Phase 2 count | Count with exact equality check |
|---|---:|---:|---:|---:|---:|
| 12 × 282.68 | 282.67999999999995 | 0 | 0 | 12 | 12 |
| 11 × 59.84 | 59.840000000000025 | 7.1054 × 10⁻¹⁵ | 0 | 0 | 11 |

Both cases occur in the archive. In the second, the distance between
the reading and the rounded mean is three units in the last place.
Twice the computed deviation covers only two. The rule rejects every
sample even though all 11 values are identical.

**Correction in Acquirium `31c932ee`.** In both scalar and batched execution, keep
an hour's readings whenever the minimum and maximum non-null numeric
values are equal. Preserve all text, including in numeric hours.
For varying signals retain the existing two-deviation test. A fixed
epsilon would also classify real small changes as constant.

The initial scratch version passed the two examples through
the packaged Acquirium scalar and batch paths at one and four Polars
threads, including a split input. It also kept the fault code mixed
into a constant window and rejected the outlier in a window containing
eleven 1.0 readings and one 1.00000000001. This experiment leaves the
application and the original validation evidence unchanged.

## Full archive check

The independent reconstruction matched the old and Phase 2 output
counts and digests for every nonempty stream. It reproduced 1,345
empty outputs in both runs. The source and output identities came from
the archived active plan's 30,079 one-to-one bindings.

| Evidence | Streams differing between runs | Other bindings | Total |
|---|---:|---:|---:|
| Bindings | 1,763 | 28,316 | 30,079 |
| Source readings | 365,867,034 | 1,307,363,900 | 1,673,230,934 |
| Occupied stream hours | 26,944,979 | 224,447,871 | 251,392,850 |
| Readings restored in Phase 2 | 82,667,429 | 0 | 82,667,429 |
| Streams still losing constant readings | 171 | 3 | 174 |
| Constant hours still affected | 17,057 | 3 | 17,060 |
| Constant readings still discarded | 6,376,552 | 510 | 6,377,062 |

The two versions agree on three streams where both still discard
constant hours. Comparing only differing digests would miss 510
readings. These losses affect hourly derived outputs. Both source
verification passes in the replay succeeded.

| Hourly output | Readings |
|---|---:|
| Previous replay | 1,572,459,348 |
| Phase 2 replay | 1,655,126,777 |
| Predicted after exact constant detection | 1,661,503,839 |

The proposed output is a prediction for the full plan. A separate
check executed the proposed function through Acquirium's packaged
batch adapter on **all 174 affected streams**. It processed 72,202,137
inputs across 2,114,251 occupied hours. All 174 digests matched the
prediction. The batch returned 71,382,869 readings compared with
65,005,807 in Phase 2. The predicted result for every other stream
matches Phase 2. This check did not publish results through Escapement
or rerun the full scalar adapter.

## Implementation verification

Acquirium `31c932ee` shares `_hourly_stats` between scalar and batch
execution. For a constant hour the helper returns the common value and
zero deviation. For a text-only hour it returns a null mean and zero
deviation. Both cases keep all input rows. Otherwise the helper uses
the same contiguous Polars reductions as before.

Both regression tests failed on `f5b8ca72`. The packaged batch omitted
22 numeric samples and the reopen test lost all 11 numeric readings
after a correction made the hour constant. Both now pass. All seven
tests in `tests/unit/test_batch_transforms.py` passed with one and four
Polars threads. The broader transform suite passed all 73 tests at
four threads. Both archived plans compiled with the updated scripts.

| Check on the implementation | Result |
|---|---|
| Packaged batch adapter on the 174 affected streams | All digests matched. 71,382,869 readings returned, an increase of 6,377,062 |
| Shared statistics helper plus independent filtering and hashing across all 30,079 bindings | All predicted digests and empty outputs matched. 1,661,503,839 output readings across 28,734 nonempty streams |
| Change relative to the Phase 2 trace | Exactly 174 streams changed. No constant reading was lost |

The archive checks used the extracted inputs. This first validation ran the full packaged adapter only for the 174
affected streams. The [later readiness check](readiness-2026-12-16.md#hourly-and-application-checks)
ran it for every archived binding and matched all predictions.
The correction has not been deployed or applied to the existing replay
store. A new full engine run would be needed to measure end-to-end
performance with the updated cleaner.

The `implemented/` subdirectory of the audit holds `before.log`,
`batch-1.log`, `batch-4.log`, `transform-suite.log`, `plan-check.log`, `packaged.log`,
`control.jsonl`, `changed.jsonl`, `aggregate.log` and `verified.sha256`.
The two JSONL files partition bindings by the original Phase 2
discrepancy. Compare their new digests to `predicted.json`. The
`after_ok` field compares with the uncorrected Phase 2 replay.

## Method and local evidence

1. Export the affected sources and the other bindings in two passes
   from a read-only SQL attachment of the archive. Sort each stream by
   timestamp. Verify the time and value digests against the source
   shard events from Phase 2.
2. Partition by stream and UTC hour. Compute the mean and population
   standard deviation of each contiguous slice with Polars 1.44.2.
   Reconstruct both filters independently using NumPy and hash each
   stream in [replay order](../../benchmarks/layout10/inputs.py).
   This shares the original Polars reductions. It bypasses the engine,
   worker adapter and application filter code.
3. Compare the reconstructed counts and digests directly with the
   `derived` events in both original traces. Independently classify
   constant hours from equal numeric extrema, ignoring nulls. Keep text
   in both results. The archive contained 93,714,594 text readings.
4. Check the proposed function against the predicted stream digests
   using the actual batch adapter, archived timestamps, bindings and
   original replay digest implementation.

The audit files are under `.claude/layout10-validation/phase2/hourly-audit`
on Neutra. `export.py`, `check.py` and `results.jsonl` cover changed
streams. Their counterparts in `rest/` cover all other bindings.
`report.py` checks both traces and writes `summary.json` and
`predicted.json`. The latter's SHA-256 is
`0be4e17e19cde69104160a07d2995c5311d010d15fa8575733e57cd39eb755d6`.
`proposed.py` holds the isolated experiment. See `probe-1.log`,
`probe-4.log` and `packaged.log` for wrapper checks. The two scratch
Parquet exports occupy about 12.8 GiB and can be reused to validate
the application change without another archive export.
