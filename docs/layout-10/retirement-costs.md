# What delays live writes during native retirement

**Keep the production defaults.** The main long pauses in this fixture
came from automatic checkpoints. A live write can run the checkpoint
itself or wait for a maintenance checkpoint to release a storage lock.
The DELETE statement accounts for about 7 ms per 100,000 rows.
Neither a new scheduler nor a smaller delete batch addresses both
checkpoint paths.

## Measured work

On Neutra on December 15, 2026, repeat the [short retirement fixture](retirement-stabilization.md)
using the same 20 million native rows, 100 transactions deleting
10 million expired rows and 60 paired idle and 60 pruning offers at
10 Hz. A miss is a scheduled-to-source-commit delay above twice that
trial's idle median. Count active arrivals by deadline between the
first and last native steps. The denominator changes with cleanup time.
All 18 runs drained, reopened and verified survivor hashes, retired
names and live payloads. The sample is too small to certify p99.

In the first twelve trials, cross the checkpoint threshold with the
previous grace experiment. The 256 MiB setting defers all checkpoints
past the writes in this short fixture. WAL durability stays enabled.
Each row pools three runs for counts and uses medians for elapsed time
and WAL remaining at close. Close includes stopping the sampler.

| Trial | MiB | Grace | Active misses / offers | Misses / 180 prune offers | Cleanup | WAL at close | Close |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 16 | 0 ms | 28 / 93 | 30 | 3.08 s | 6.3 MiB | 98 ms |
| B | 256 | 0 ms | 3 / 79 | 3 | 2.69 s | 77.3 MiB | 162 ms |
| C | 16 | 50 ms | 18 / 126 | 18 | 4.12 s | 11.6 MiB | 118 ms |
| D | 256 | 50 ms | 4 / 114 | 5 | 3.64 s | 77.3 MiB | 161 ms |

**Who runs checkpoints?** In A, 12 automatic checkpoints took a median
97 ms each, ranging from 31 to 146 ms. Six ran in native retirement
commits, five in live source commits and one during settlement. The
median alone exceeds the roughly 82 ms live budget. C still ran 12,
including four in live source commits. Grace extends cleanup by about
a second. Its benefit largely disappears in the deferred control.

**What does one native step cost?** Mean ms per step across 300 steps
per condition, measured inside the reclaim call. Setup covers catalog
checks, the private transaction, expired IDs and candidate selection.
Commit includes DuckDB work and any automatic checkpoint on that call.
The final four columns are components of commit. Do not add them again.

| Trial | Whole step | Setup | DELETE | Commit | WAL lock | WAL write | fsync inside commit | Checkpoint |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 23.97 | 6.81 | 6.60 | 10.53 | 0.10 | 0.72 | 6.86 | 1.78 |
| B | 21.46 | 5.20 | 7.18 | 9.05 | 0.11 | 0.69 | 6.79 | 0 |
| C | 24.61 | 6.71 | 6.81 | 11.05 | 0.06 | 0.74 | 6.80 | 2.11 |
| D | 22.08 | 5.45 | 7.41 | 9.20 | 0.09 | 0.74 | 6.81 | 0 |

**What delays admission?** Repeat A and B three times each with extra
timers around DuckDB's shared vacuum and checkpoint locks. In DuckDB
v2.0.0, `DuckTransaction::SetModifications` takes a shared vacuum lock
for inserts and deletes. A full checkpoint can hold that lock exclusively.
Updates use the shared checkpoint lock. These are independent of the WAL
mutex acquired at commit.

| Trial | Active misses / offers | Admission INSERT calls | Total INSERT time | Vacuum lock time within INSERT | Remaining ms per INSERT |
|---|---:|---:|---:|---:|---:|
| E, 16 MiB | 21 / 93 | 93 | 863.15 ms | 731.03 ms | 1.42 |
| F, 256 MiB | 6 / 82 | 82 | 99.79 ms | 0.03 ms | 1.22 |

Nine vacuum lock acquisitions lasting 44–121 ms fell inside admission
INSERT calls in E. Each overlapped a checkpoint on another thread.
One update waited 31 ms for the shared checkpoint lock. WAL lock
acquisition occasionally took up to 36 ms. The INSERT totals use
interval containment, so overlapping work by other threads can also
contribute. The Rust admission stage includes preparing the statements.

**Limits and next decision.** In B, mean live commit latency during
cleanup was 53.5 ms versus 43.7 ms at idle, averaging each run equally.
There is still a smaller contention cost outside checkpoints. This
fixture excludes the large catalog, file retirement and cleaner work.
The [populated-store 64 MiB trials](retirement-controls-2026-12-15.md)
already showed that fewer checkpoints can leave p99 above target.
A 256 MiB WAL will also fill on a sustained workload. Before changing
defaults, test a bounded configuration through several actual checkpoint
cycles and measure recovery from an unclean exit. Do not add scheduling
or storage machinery based on the short run. H4 remains open.

The [follow-up experiment](checkpoint-cycles-2026-12-16.md) exercises
all three checkpoint thresholds across 1,100 deletes and reopens each
store after an unclean exit.

## Reproduction

Local evidence is under `.claude/layout10-validation/retire-cost` in
the main checkout. Each trial contains `events.jsonl`, `duck.csv` and
`result.json`. The combined analysis is `results.json`. Run order was
ABCD, DCBA, BDAC, then EF, FE, EF. The two diagnostic wheel hashes were
`03a42d64326b01c2f033ff3cd793564715ce60511798139231359b7e6b503dfc`
and `4424d842d9f397b545b7e9258f74b83a1288582dcb20049c32111d92c2ccd412`.
The checked-in probe includes the extra lock timers. The error reporting
for failed trace writes was revised after the runs.

Use a private release build on Linux x86-64 with the exact unpacked
bundled DuckDB directory containing `ub_src_transaction.cpp`. The
[probe](../../benchmarks/layout10/retire_probe.py) recompiles that
translation unit in scratch space and links it ahead of the static
archive. It buffers timestamps in memory and saves them on process exit.
Keep this wheel separate from release artifacts. Set `PY` to a disposable
replay environment and `SCRATCH` to an absolute scratch directory.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retire_probe.py "$DUCKDB" "$SCRATCH/probe"
uv build --offline --wheel crates/python --python "$PY" --out-dir "$SCRATCH/wheels" -C "build-args=--features=replay-profile -- -C linker=$SCRATCH/probe/linker"
WHEEL=$(echo "$SCRATCH"/wheels/*.whl)
uv pip install --offline --no-deps --reinstall --python "$PY" "$WHEEL"
ESCAPEMENT_TRIAL_TIMES="$SCRATCH/e1/duck.csv" uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/fast_retire.py --output "$SCRATCH/e1" --wheel "$WHEEL" --checkpoint-mib 16 --grace 0
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retire_cost.py "$SCRATCH/e1"
```

Give each trial a new directory. The [analyzer](../../benchmarks/layout10/retire_cost.py)
aligns monotonic clocks and matches complete WAL transactions to Rust
calls. A thread can change between calls on one connection. Nested
calls are resolved by unique containment, with missing or ambiguous
assignments rejected. The timers divide wall time within a call.
Concurrent durations across different calls cannot be added.
