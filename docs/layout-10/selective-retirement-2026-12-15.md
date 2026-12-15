# Choosing how to retire a native span · Neutra, December 15

Keep 100,000-row deletes as the default. On 8 million numeric rows,
retiring 1% took 17 ms with deletes and 292 ms with a rebuild. Retiring
50% took 928 ms with deletes and 236 ms with a rebuild. The crossover
depends on both span size and payload. Even a faster rebuild can hold
the maintenance turn for longer than a single delete step.

## Measurements

The [SQL benchmark](../../benchmarks/layout10/retirement.py) ran 81 pairs
on fresh DuckDB files. The numbers below are medians of three trials,
in milliseconds, summing committed steps until the last affected row was
gone. Each cell gives **delete / rebuild**. The order alternated within
each set of three. A reader held the original route across every trial.

| Obsolete rows | 1M numeric | 8M numeric | 1M text, 32 bytes |
|---:|---:|---:|---:|
| 0.1% | 9.9 / 61.5 | 11.8 / 292.9 | — |
| 1% | 14.4 / 59.6 | 17.4 / 292.3 | — |
| 5% | 15.3 / 71.7 | 62.5 / 283.3 | — |
| 10% | 16.6 / 55.5 | 116.5 / 279.2 | 17.4 / 186.6 |
| 20% | 29.9 / 56.7 | 244.1 / 256.1 | — |
| 25% | 43.3 / 50.9 | 308.8 / 237.7 | — |
| 30% | 46.2 / 50.4 | 448.4 / 239.8 | — |
| 40% | 56.1 / 50.0 | 517.8 / 245.8 | — |
| 50% | 88.8 / 65.0 | 928.2 / 236.2 | 78.4 / 121.0 |
| 60% | 85.2 / 69.1 | 1,078.5 / 243.2 | — |
| 75% | 103.6 / 45.7 | 1,154.1 / 182.5 | — |
| 90% | 116.7 / 31.1 | 1,029.7 / 125.4 | 188.3 / 56.4 |

The median crossover fell between 30 and 40% for the smaller numeric
span, between 20 and 25% for the larger. Text reversed the winner at
50% on the smaller span. The text cases only bracket a crossover
between 50 and 90%. These timings measure total time spent on native
steps. They exclude checkpoint, reopened verification, sealed work,
catalog-wide scans, the final empty pass and any pauses between steps.

## A candidate for further testing

The [offline comparison](../../benchmarks/layout10/retirement_results.py)
asks what would happen if rebuild were considered only on all-numeric
spans of 1–8 million rows with at least 500,000 expired rows and at least
half the span obsolete. All 24 qualifying pairs were faster with rebuild
even charging one exact count of expired rows against each rebuild.
The count used a semi-join with an already prepared expired table. Median
count time across individual fixture types ranged from 1.0 to 15.4 ms.
A selector pays for a probe on rejected cases too. Repeating it before
each delete batch would penalize those cases further.

This is a conservative filter chosen after seeing the measurements.
Only the two endpoints of the size range were tested. Some faster
rebuilds fall outside it, including the two much larger spans in the
[archive replay](reclamation-experiments-2026-12-15.md). The experiment
used known fixture size and type. Production needs a way to establish
these or account for the additional scans. Count affected **rows** in
the transaction that selects the span. Unequal stream lengths make
the fraction of expired stream IDs a poor proxy.

| Maximum across the 24 qualifying pairs | Delete | Rebuild |
|---|---:|---:|
| One committed step, ms | 117.57 | 256.08 |
| Sampled process RSS growth, MiB | 83.65 | 205.74 |
| Sampled file growth while pinned, MiB | 17.10 | 39.78 |
| File growth after reader release and checkpoint, MiB | 36.25 | 40.25 |

A row limit can bound copied row count. It cannot by itself bound
bytes, memory or latency. The size and density filter still permits a
4-million-row copy in one transaction. A free-space reading is only a
point-in-time check. WAL growth, old versions, other writers, variable
length values and spill all matter. Even the post-checkpoint file can
be larger than the starting file. Keep using bounded deletes where
there is no enforceable reservation or where a long uninterrupted
transaction is unacceptable. Before enabling a selector, test under
live writes with a held reader, skewed streams, mixed payloads and
restricted workspace. Check rollback and retry when a reservation fails.
This experiment sets no service limit and does not establish H4.

## Method and verification

DuckDB 2.0.0, Python 3.12.14, four DuckDB threads, a 2 GB DuckDB memory
setting and 1 GB maximum temporary directory size. Each checkpointed
source had 10,000 equal-length streams. A permutation spread expired IDs
through the span. Numeric fixtures used sine values. Text fixtures used
32-character hexadecimal hashes. Each process opened a disposable copy.
The writer rebuilt the expired set before each step, using the native
constraints and the SQL from
[retire.rs](../../crates/escapement/src/store/duck/retire.rs). Each
step included opening and closing the writer cursor and committing. The
delete loop used the known batch count. The rebuild updated the route
and dropped the old table in the same transaction as the survivor copy.
The parent held the replay benchmark lock. These are local SQL costs in
isolation from the engine workload.

The reader first scanned the old table after the last write committed.
All 162 trials retained its old route and row count. After release,
checkpoint and reopen, every survivor count, XOR and sum of hashes over
stream, time, both value columns and version stamp matched the reader's
independent filter on the original. All six fingerprints per fixture
agreed. RSS and logical database, WAL and spill sizes were sampled about
every 5 ms and after the last commit. Growth is relative to just before
the timed work. Samples can miss short peaks. The checkpoint size is a
separate reading after the pinned reader was released.

## Reproduce

Use a Python 3.12 replay environment with DuckDB, PyArrow and psutil.
Choose an empty scratch directory with at least 8 GB free. The parent
cleans its temporary databases on exit. On Neutra the evidence is under
the main checkout in `.claude/layout10-validation/selection/`. The
original main matrix is `results.jsonl`. It ran before adding the text
flag and moving the file copy from parent to child. The timed SQL was
the same.

```sh
for matrix in main crossover text
do
    uv run --no-cache --offline --no-project --python "$PY" python -B \
        benchmarks/layout10/retirement.py --scratch "$OUT" --matrix "$matrix" > "$OUT/$matrix.jsonl"
done
uv run --no-cache --offline --no-project --python "$PY" python -B \
    benchmarks/layout10/retirement_results.py "$OUT/main.jsonl" "$OUT/crossover.jsonl" "$OUT/text.jsonl"
```
