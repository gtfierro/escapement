# Layout 10 scale validation · 2026-12-13

[Acceptance gates](acceptance.md) · [Replay procedure](../../benchmarks/layout10/README.md)

## Corrected candidate · 59cd657

**Release decision on hold.** The failing rewrite cases now pass. The second
full hybrid replay started at 18:58:05 UTC in a fresh directory. The
original archive and WAL had unchanged sizes, permissions and modification
times on the second preflight. The earlier disposable store is invalid
and cannot be reused.

| Check | Result |
|---|---|
| Rust release | 59 unit, 358 integration, 1 Parquet and 4 policy tests passed. One unrelated fixture ignored. Clippy and formatting clean |
| Installed release | External smoke and 11 harness tests passed. Each of four small controls applied 55 receipts, verified 37 live payloads and reopened with zero unsettled changes |
| Multi-row-group rewrite | Native and sealed each verified 100,000, 200,000, 300,000 and 50,000 rows by digest at four retained epochs before and after reopen |
| Archived prefix | 80 requests, 4,915,200 real source readings across 2,402 streams. After flush, 184 sealed files and zero outstanding changes. The per-stream digests matched twice, including after reopen |

The prefix trial used the first 80 Arrow batches of the first time shard,
the same full hybrid settings as the larger run, no live traffic and a
temporary store. It checked the half-open input window in one scan. The
first and reopened digest reads took 712 and 707 ms. This trial verifies
only those input batches. The 32-seed Eichler trial on the earlier executable
cannot validate the correction. The rerun on the SHA-256 checked corrected
executable passed on Eichler at 20:02:01 UTC. It covered the hand case
and 32 seeds × 100 steps × three sealing policies. See `eichler-oracle.log`.

The exact revision is `59cd65732624277d151780d97d9106e5ff972cbc` and the
wheel SHA-256 is
`8556d08ba61602537d159886431ace8a1f29fb7c9cda98efe9ad6b925aa1124d`.
The evidence root is `.claude/layout10-validation/59cd657` on Neutra.
See `rewrite.log`, `prefix.py`, `prefix.log`, `prefix/events.jsonl` and
`full-hybrid/events.jsonl`. The same commands and environment below apply
with the new interpreter and wheel. Run the [installed rewrite check](../../benchmarks/layout10/README.md)
before the replays. The regression logs are in `../layout10-logs/validation-*.log`
relative to the Step 4 worktree.

### Corrected hybrid replay through source verification

The baseline completed its import flush at 6,108.4 seconds, including
1,448.7 seconds in the flush. The store reported zero unsettled changes,
282 sealed files and zero retired files. The first verification compared
all 14 source shards with the input digests. All **1,673,230,934** archive
readings matched. The last shard read completed at 6,286.8 seconds and
the replay continued through the correction controls into the derived
rebuild. Reopened equality and full rebuild checks are still outstanding.
This is the original `59cd657` run. The [new maintenance trial](lifecycle-2026-12-13.md)
uses fresh stores with a different catalog. Low-priority builds and
correctness tests overlapped part of the baseline drain on Neutra, so
this elapsed time is unsuitable for a paired latency comparison.

### Corrected hybrid replay through source publication

The importer reported **1,673,230,934 archive rows** in 27,237 requests
at 4,659.6 seconds. Of those, 1,361,300,000 rows arrived in 100,000-row
requests. All bulk source and cursor observations were accounted for by
4,706.1 seconds. No sampled fault or trace issue was reported.

| Elapsed seconds | Bulk rows observed | Pending requests | Unsettled changes |
|---:|---:|---:|---:|
| 4,499.5 | 1,618,398,138 | 12 | 608,535,846 |
| 4,706.1 | 1,673,230,934 | 0 | 610,653,122 |

The latter sample had S = 8466 and P = 12879. The sampled peaks through
this point were 622,173,030 unsettled changes and 91.51 GB of workspace.
See `4500s.json` and `4707s.json`. Publication alone establishes neither
a drained store nor source equality. The [design review](sealing-review.md)
uses this gap to evaluate when a span should first become immutable.

### Corrected hybrid replay through 300 seconds

The observer matched 2,241 bulk receipts covering **137,684,517 rows**
(458,948 rows/s from startup). Of those, 112 million rows were in
100,000-row requests. The producer had offered 2,250 bulk requests,
and 2,249 covering 138,176,037 rows were admitted. Nine offers still
awaited source observation and ten awaited the cursor. The trace showed
no request failure or sampled fault. The full archive digest check runs
after import. Publication rate alone cannot establish migration throughput.

The sampled change log peaked at 52,324,000 rows at 295.62 s. Each bar
below represents about two million rows. The trigger of one million
rows governs settlement scheduling and normal cut size. It does not
bound the backlog.

```text
elapsed    millions of unsettled rows
   30 s     7.13   ####
   60 s    14.16   #######
   90 s    19.38   ##########
  121 s    29.44   ###############
  151 s    38.38   ###################
  181 s    47.62   ########################
  211 s    51.14   ##########################
  241 s    48.15   ########################
  271 s    49.15   #########################
  300 s    52.08   ##########################
```

At 299.64 s P/G/E/S/R/V were 1525/1523/1525/1076/0/123. The queue
had three pending requests while 52,078,240 rows awaited settlement.
The samples peaked at 24 pending requests, 202 sealed files, 513 retired
files, 11.94 GB process-tree RSS, 5.67 GB disk and 1.20 GB spill.
Peaks occurred at different times. See `300s.json` and `300s.csv`.

**H4 OPEN for the corrected wheel.** The [backlog investigation](backlog-2026-12-13.md)
matched 78 successive settlement steps with the input and measured the
effect of first-seal timing on an isolated fixture. The first source
verification and drain have since passed. The remaining checks include
both rebuilds, restart and the full native control.

### Mixed live traffic on the corrected wheel

Neutra scheduled 1,000 writes of 20 keys at 10 Hz during the archive
import. All 1,000 receipts had a source, payload, cursor and built
observation. Live observers drained 1.11 seconds after the last submission.
Latencies below are milliseconds from each scheduled arrival, including
observer queueing. No cleaner plan had been activated at this point.

| Event | n | p50 | p90 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| Admission | 1,000 | 22.0 | 106.2 | 686.2 | 1,032.0 |
| Visible source snapshot | 1,000 | 672.1 | 1,121.9 | 1,507.5 | 1,768.2 |
| Payload checked | 1,000 | 715.6 | 1,169.5 | 1,551.0 | 1,804.2 |
| Evaluator cursor | 1,000 | 900.7 | 1,476.7 | 1,889.5 | 2,093.8 |
| Built wait | 1,000 | 895.5 | 1,469.9 | 1,886.2 | 2,085.3 |

The first and last 250 scheduled writes had median source observations
of 655 and 626 ms. Their p99 went from 1,382 to 1,606 ms. This one trial
cannot establish steady-state performance or the 2× commit target.
That requires paired idle measurements, repetitions and a timestamp
taken immediately after the durable commit.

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
It checks the number of rows in the replacement files against the prior
manifest count plus new values minus the number of previous keys ended. On mismatch the
old generation and change log remain intact.

## Controls and remaining evidence for the first candidate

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
