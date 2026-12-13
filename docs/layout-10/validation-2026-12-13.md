# Layout 10 scale validation · 2026-12-13

[Acceptance gates](acceptance.md) · [Replay procedure](../../benchmarks/layout10/README.md)

## Failed first candidate · d33e79b

**H4 FAIL. Discard all performance numbers for this candidate.** The
operator stopped the disposable run at 1,347 s when immutable file counts
diverged from publication. The recovered read-only catalog reported
737,202,318 net new keys in the epoch notes. It held 11,637,887 rows in
201 sealed files, 20,000 live probe rows in one native table, 983,040 rows
in the suffix and zero history rows. No corrections, deletions or
retirements had started. See `stopped-catalog.log`. The original archive
and its WAL remained read-only.

Three disjoint writes of 100,000 keys into one sealed group returned
only the last 100,000. The 300,000-row Rust correction test returned
150,001 rows. A separate native test lost earlier versions after a
250,000-key delete. Smaller traces missed both failures.

In the bundled DuckDB 2.0.0 path, creating an empty temporary table and
then inserting a large file could report all rows inserted but return
zero rows to the next scan. An independent SQL probe reproduced this with
200,000 rows. An empty history insert followed by a large insert could
also leave the latter invisible to the swap. Settlement now materializes
each input in one statement and combines all history parts in one insert.
It checks the replacement file count in rows against the old manifest
plus new values less the number of previous keys ended. On mismatch the
old generation and change log remain intact.

## First five minutes of the failed replay

The first 1,000 live writes completed during an actual
archive import with automatic sealing enabled. The settlement backlog
grew to 33.1 million rows and then dropped below the million-row trigger
while admission continued. The p99 for observing source publication was
1.49 s. These observations describe the failing trace only.

The full run started at 18:27:17 UTC. The primary checkpoint includes
complete events up to 300 s from the trace origin. At that point 2,474
bulk requests covering 152,038,597 rows had been admitted. The source
observer had matched 2,466 receipts covering 151,547,077 rows, including
123.3 million in 100,000-row batches. This is **505,157 rows/s** including
archive export and startup. There were nine bulk offers awaiting source
observation and ten awaiting the evaluator cursor at the cutoff. No
request failure or sampled fault had been recorded. Current-value
comparison and reopen follow the full 1,673,230,934-row import.

### Live traffic during bulk import

The producer scheduled 1,000 writes of 20 keys at 10 Hz. The first 100 s
also included source observations covering 42,575,397 bulk rows. Every live
receipt had a source, payload, cursor and built observation. The live
observers drained 693 ms after the last submission. Latencies below are
milliseconds from each scheduled arrival, including observer queueing.

| Event | n | p50 | p90 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Admission | 1,000 | 29.6 | 154.5 | 667.0 | 773.6 |
| Visible source snapshot | 1,000 | 642.3 | 1,074.9 | 1,494.0 | 1,757.6 |
| Payload checked | 1,000 | 685.7 | 1,129.2 | 1,539.0 | 1,798.0 |
| Evaluator cursor | 1,000 | 897.5 | 1,483.9 | 1,936.3 | 2,175.8 |
| Built wait | 1,000 | 890.9 | 1,477.0 | 1,919.9 | 2,171.3 |

No cleaner plan had been activated. The cursor and built observers run
independently. Their difference here does not measure rebuild cost.
The first and last 250 scheduled writes had median source observations
of 604 and 562 ms. This one trial cannot establish steady-state performance
or the 2× commit target. That requires paired idle measurements, repetitions
and a timestamp taken immediately after the durable commit.

### Sampled unsettled rows

Each bar represents approximately one million change-log rows. The peak
occurred in the sparse historical import and its aftermath. At 90 s the
extractor had already moved into the next shard. The first sample below a
million after the peak came at 197 s. The trigger controls when maintenance
starts and the size of its normal cuts. The log can grow past it.

```text
elapsed    millions
   30 s     6.66   #######
   60 s    11.43   ###########
   90 s    18.19   ##################
  120 s    22.43   ######################
  151 s    31.52   ################################
  157 s    33.09   #################################
  181 s    12.78   #############
  197 s     0.51   #
  211 s     1.11   #
  241 s     0.98   #
  271 s     0.51   #
  299 s     0.39   .
```

The one-second samples peaked at 23 pending requests, 161 sealed files,
429 retired files, 8.48 GB process-tree RSS, 2.31 GB allocated disk and
1.23 GB spill. These maxima can occur at different times. The last sample
at 299.06 s had P/G/E/S/R/V of 1681/1678/1678/1676/0/195, nine pending
requests and zero retired files.

## Controls and remaining evidence

| Gate | Status at checkpoint | Evidence and limitations |
|---|---|---|
| H0 | OPEN | Release build and offline smoke passed. Interface review remains separate |
| H1 | OPEN | See [integration](integration.md) for the manual crossing. Automatic crossing with a paused reader remains open |
| H2 | OPEN | Eichler started the release Rust disk oracle with 32 seeds × 100 checkpoints × three policies at 18:30:41 UTC. The extended profile is separate |
| H3 | OPEN | Installed wheel passed the external smoke. All four small controls reopened. Consumer migration, crash matrix and independent review remain open |
| H4 | FAIL | Hybrid run subsequently stopped for row loss. Full source and derived equality, native control, live trials and reclamation require separate evidence |
| H5 | OPEN | Hold deployment. No production state changed |

Each small control imported 5,129 synthetic source rows, verified 37 live
payloads, applied all 55 receipts, flushed to zero change-log rows and
rechecked the source digests on reopen. Both hybrid runs ended with four
Parquet files. Both native runs ended with zero. The only explicit prune
in each small run returned floor zero. None demonstrates space reclamation.
The full run has no independent derived digest supplied. A successful
rebuild alone cannot close that comparison.

## Reproduction and provenance

- Engine and replay runner at clean `d33e79b6a02ed948c24323fa8ae59c14fe5c236c`.
  The progress reader was added separately. Acquirium checkout
  `04bd2f3af3462c4adc69add2602fd6621970449b` was inventoried only.
  The isolated environment uses the archive's Acquirium 0.4.3b2 packages.
- CPython 3.12.14, DuckDB 2.0.0 extractor, PyArrow 23.0.1, Polars 1.44.2,
  psutil 7.2.2. The private venv copied the historical dependencies except
  Escapement. Installed the local release wheel without resolving dependencies.
  Wheel SHA-256 `dbed1f23d4af26759ea1a8d8604b9896d9e03faa4e6da33b96f6cca1d26fb186`.
  The runner compares the installed wrapper and native hashes to the wheel.
- Neutra, Core Ultra 7 255H, 16 logical CPUs, 100.5 GB RAM. The extractor
  uses four threads and 6 GB, the engine uses two live and eight build workers
  with a 32 GB DuckDB limit. Seed 1213, 56-day width and seal age, eight
  groups, 30-day retention. The December 8 database and WAL were attached
  read-only. Budget 115 GB against 132 GiB available, allowing for source,
  retained builds, a replacement, spill, WAL and headroom. This is a
  planning allowance extrapolated from the [prior data sizes](../tiered-storage.md),
  subject to checking the actual peak.
- Run owner LEAD. Independent review pending. Evidence root on Neutra
  `.claude/layout10-validation/d33e79b` under the original Escapement checkout.
  See `build.log`, `preflight.json`, `harness.log`, `small-{hybrid,native}-{mixed,bulk}/`,
  `full-hybrid/events.jsonl`, `300s.json`, `300s.csv` and `eichler-oracle.log`.
  Keep trace data local. The only artifact sent to Eichler was the Rust
  integration test executable, verified by SHA-256 in private scratch.

Use the [candidate setup](../../benchmarks/layout10/README.md) and a fresh
scratch parent. The full import runs alone under the shared lock.

```sh
uv build --offline --wheel crates/python --python "$PY" --out-dir "$SCRATCH/wheels"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/test_replay.py -v
for policy in hybrid native; do
    uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --policy "$policy" --wheel "$WHEEL" --output "$SCRATCH/small-$policy-mixed"
    uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --policy "$policy" --wheel "$WHEEL" --output "$SCRATCH/small-$policy-bulk" --bulk-only
done
PYTHONHASHSEED=0 uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --profile full --wheel "$WHEEL" --output "$SCRATCH/full-hybrid" --workspace-gb 115
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/progress.py "$SCRATCH/full-hybrid" --through-seconds 300 --backlog "$SCRATCH/300s.csv"
ESCAPEMENT_LAYOUT10_PROFILE=short nice -n 15 ./oracle-test common::fixture::layout10::disk_history_matches_hand_and_seeded_traces --exact --nocapture
```
