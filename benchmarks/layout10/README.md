# Layout 10 workload replay

These scripts replay production-shaped workloads against layout 10 and
collect evidence: timings, disk use and output comparisons. They were
written to validate layout 10 for Escapement 0.5. The reports linked
below are that campaign's results, kept at commit `08a82cd`; the
[storage chapter](../../docs/storage.md) describes current behavior.

## Check the harness first

From the Escapement repository root on Neutra, use the existing CPython
environment read-only for the harness tests and metadata inventory.
The tests create a tiny legacy-shaped fixture. They never open the
actual archive. By default preflight only stats host assets and reports
settings. The optional batched preflight also compiles local scripts and
validates the two plan JSON files.

```sh
PY=/home/gabe/data/escapement-exp-2026-12-10/venv312/bin/python
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/test_replay.py -v
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --preflight --profile full
```

This environment has an older engine. Never install a new wheel there.
For a candidate run use a separate environment with PyArrow 23.0.1,
psutil 7.2.2, the candidate release wheel and its dependencies. Full
runs also need DuckDB 2.0.0 for archive export, CPython 3.12.14 and
the exact recorded dependencies for the stored Acquirium functions.
Keep runtime checks enabled. The runner checks the imported wrapper
and native extension against the named wheel before opening a store.
Record the clean candidate SHA that produced that wheel independently.

## Run a candidate

Set PY to the separate interpreter, WHEEL to the installed release
artifact, and SCRATCH to an existing scratch parent with enough room.
Use one new output name for each run. The runner itself takes the
shared Neutra benchmark lock. Coordinate with the lead and stop other
heavy builds on that host before timing. Avoid an outer flock.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --preflight --wheel "$WHEEL"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/check_rewrite.py --wheel "$WHEEL"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --wheel "$WHEEL" --output "$SCRATCH/small-hybrid"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --wheel "$WHEEL" --output "$SCRATCH/small-native" --policy native
```

The rewrite check verifies three 100,000-key writes and a 250,000-key
delete against all four retained snapshots before and after reopening.
It covers both policies and crosses the DuckDB row group boundary that
exposed the [first scale failure](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/validation-2026-12-13.md).

To exercise reserve refusal and recovery with 4 million public readings
across two sealed groups, run the [headroom check](check_headroom.py).
It uses a temporary directory and an intentionally impossible reserve.
It never fills a filesystem to provoke an error. See the
[resource report](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/phase1-resources.md).

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/check_headroom.py --wheel "$WHEEL"
```

Repeat the small replays with `--bulk-only` to finish the initial import and flush before
starting the same live writes. Use `--width-days 28 --groups 4` for the
narrower comparison, and `--seal-days 0` for immediate sealing. Keep
`--seed` constant across policies. The default is 1213.
Use `--settlement-rows 4000000` to test larger settlement transactions
while keeping the wake threshold fixed. By default the small profile
uses 500 rows for each setting and the full profile uses 1,000,000.

Use `--import-mode progressive` to release the completed source prefix
after each shard. `--import-mode deferred` holds the whole interval until
the load succeeds. The default `automatic` uses age and the pending-log
check alone. Each policy waits for the same source and cursor observations
at shard boundaries. For a full run, `--align-shards` aligns the regular
input boundaries to the store's UTC grid. Keep this off for the initial
comparison. The `import_upkeep` section of `summary.json` covers startup
through the import flush, including any concurrent probes. Busy time
includes cut selection and settlement, excluding pure seals and cleanup.

The smaller [automatic engine trial](../../crates/escapement/examples/import_lifecycle.rs)
uses synthetic data, interleaved recent writes, deliberate mid-span flushes
and full reopened value checks. Run it alone on a benchmark host with
`cargo run --locked --release -p escapement --features bench --example import_lifecycle`.
See the [first comparison](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/lifecycle-2026-12-13.md).

Full runs require the lead's go-ahead after integration, a prior small
run, a checked disk budget and a single large scratch store at a time.
Check `df -h` before each run. Set BUDGET to the measured space needed
in decimal GB including store, sort spill, WAL, staged files and margin.
The runner enforces a minimum of 65 GB. Supply REFERENCE containing
independent `active.json` and `candidate.json` stream digests, or omit
`--expected-derived` and keep that comparison explicitly open. Alternatively,
`--reference-events PATH` compares against each complete derived result
in a previous scalar replay's `events.jsonl`. A missing plan stays open.
Any mismatched digest fails the run.

Two independent full-profile switches control the derived experiment.

- `--defer-derived` registers the historical range before the active build
  and releases it after both builds and their checks. Look at the
  `derived-seal` flush for the final cost. Retained snapshots still require
  the retired plan's readings. Count both plans when estimating space.
- `--batched-transforms DIR` executes **trusted** local
  `hourly_outliers.py`, `interpolated_outliers.py` and `energy.py` during
  preflight and replay. Supply the first two from the batched Acquirium
  checkout and the exact energy source embedded in the archived functions.
  Use a separate environment with that Acquirium wheel. The harness
  compiles new wrappers for this runtime, checks windows, roles, ports and
  batch dispatch, and substitutes only function references in memory.
  The environment event records source hashes, runtime and both sets of
  digests. Historical annotations remain as recorded. Compare the output
  against the scalar run before claiming full equivalence.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/replay.py --profile full --wheel "$WHEEL" --output "$SCRATCH/full-hybrid" --workspace-gb "$BUDGET" --expected-derived "$REFERENCE"
```

Run the native control separately after preserving all hybrid evidence
and freeing its scratch capacity. No automatic cleanup runs. The full
profile streams only current source readings from a read-only attachment
including WAL recovery. If this fails, stop the run. Never open the old
file with the candidate or change the original. The SQL extractor uses
6 GB alongside a 32 GB engine budget. Admission requires explicit
`max_request_bytes=67108864` and `max_request_rows=100001` for real stream
names and a 100k-row replace with one range delete.

## Investigating slower derived builds

Use [the derived build analysis](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/derived-growth-2026-12-14.md)
for commands and interpretation. `build_growth.py` reads a live or
completed event trace in 15-minute intervals. `native_scans.py` reads
only the archived plan JSON and compares DuckDB scan counts on synthetic
readings. Both leave the replay database untouched.

## Receipt timeouts and cancellation

Each admission starts one deadline for its source, cursor and optional
build observations. Time waiting for a worker counts toward `--timeout`.
A worker retries a native snapshot wait in slices of at most one second.
Only the wait repeats. Admission and payload verification run once.
The producer's separate explicit build wait also checks for cancellation.

The first failed observation, producer or sampler stops other queues
sharing the trace. Workers finish outstanding calls and the runner joins
them before closing the engine. Skipped observations stay missing in the
report. Cancellation does not undo an admitted write or bound a running
verification query. An aborted replay cannot pass the verification gates.

## Check a running replay

Use the candidate interpreter to read the trace without connecting to the
store or acquiring the benchmark lock. Omit the cutoff for the latest view.
The optional CSV path must be new.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/progress.py "$SCRATCH/full-hybrid" --through-seconds 300 --backlog "$SCRATCH/300s.csv"
```

A cutoff includes complete events through that many seconds after the trace
origin. Check the reported elapsed time. Missing observations may still be
in flight. `source_observed_rows` counts request rows associated with a
published receipt. Only the later per-shard comparison checks archive values.
The report retains the first sampled fault of each kind, including a fault
that clears before the last status. The two quarters use scheduled arrival
order so a slow reply cannot move into a later group. Check the actual
retention floor for pruning trials. A successful call can leave it unchanged.

## Interpret the evidence

- `events.jsonl` records monotonic deadlines, receipts, observations,
  failures, engine status, process-tree RSS, storage, import digests,
  reads, rewrites and reopen. Treat names and plan data as local.
- `summary.json` reports counts, missing observations, nearest-rank
  p50/p90/p99 and maxima by phase, plus sampled resource peaks. Raw
  deadlines and the one-second status trace enable queue drift analysis.
  Review whether maintenance actually overlapped arrivals. A nominal
  phase name alone cannot establish that.
- In concurrent settlement trials a writer can publish while the evaluator
  still holds an earlier cut. A `flush_partial` event records the exact
  reached, eligible and published epochs reported by the engine. The worker
  checks progress and faults, then tries again on the next one-second tick.
  `progress.py` counts partial and complete calls separately in `flush_results`.
  Other refusals remain fatal. After arrivals and receipt waits finish,
  the final `reclaim` flush must succeed and leave an empty change log.
- Each stream digest is a count and SHA-256 of four concatenated binary
  SHA-256 digests. Columns are little-endian int64 UTC nanoseconds,
  little-endian float64 with either zero sign and text slots normalized
  to +0, little-endian int32 UTF-8 lengths (-1 for numeric), then text
  bytes. Empty strings are significant. Compare source digests per
  half-open time shard, derived digests over whole named streams.
- `source_ms` ends at the first observed published snapshot. `confirmed_ms`
  includes payload readback. `cursor_ms` and `built_ms` include observer
  queueing. The seed's epoch note timestamp precedes the commit. Use
  the 2× reference only with actual post-commit instrumentation,
  verified maintenance overlap and a paired idle control.
- The synthetic live probe writes distinct sources while the archived
  plans build. This isolates driver interference. The archived incident
  inbox, real cleaner inputs under live change, indexed scan counters,
  pin-blocked GC and offline repack require separate evidence. Never
  infer exact archival equivalence from a successful smoke run.

## Measure source commit time

Build an opt-in wheel for a **separate** candidate environment. Ordinary
wheels omit the Rust collector. With the environment described above,
set `WHEEL` to the resulting artifact and install it in that environment.

```sh
uv build --offline --wheel crates/python --python "$PY" --out-dir "$SCRATCH/profile-wheels" -C 'build-args=--features=replay-profile'
uv pip install --offline --no-deps --reinstall --python "$PY" "$WHEEL"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_ingest.py --wheel "$WHEEL" --output "$SCRATCH/barrier" --batches 64 --live 80
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_ingest.py --analyze --output "$SCRATCH/barrier"
```

Each synthetic batch writes 100,000 numeric points over 100 streams.
Live traffic offers 20-key requests at 10 Hz. Use a new output directory
per run. Vary `--window` to cap outstanding bulk receipts (default 16).
The default producer drains all observers at each barrier.
`--sliding-window` frees one slot at a time. Both drain at shard boundaries.
Both window options also work with `replay.py`, which defaults to four
outstanding receipts with live traffic and 16 with `--bulk-only`.
Pass `--window 16` to reproduce older mixed replays. In `profile_ingest.py`
add `--maintenance 1000 --rounds 3` for paired idle, settle and prune
trials **after** the import. Verify actual maintenance overlap separately.

Cache a small sorted prefix of the first read-only archive shard for
quick comparisons. Preparation keeps the original Arrow boundaries.
Use a private scratch directory because the IPC file contains real data.
The loader creates a fresh store and compares both archive and live
digests after reopening. `mixed_during_bulk_ms` counts offers scheduled
from the first bulk offer up to the final native source commit.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_ingest.py --prepare-prefix "$SCRATCH/prefix.arrow" --batches 256
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_ingest.py --archive-prefix "$SCRATCH/prefix.arrow" --batches 64 --live 50 --window 4 --wheel "$WHEEL" --output "$SCRATCH/mixed-4"
```

For a 15–20 second retirement trial see the [native fixture](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/retirement-stabilization.md).
The [checkpoint study](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/retirement-costs.md) shows how to
time native DELETE, WAL, fsync and shared storage locks independently.

The same analyzer accepts completed `replay.py` runs on an instrumented
wheel. It aligns monotonic clocks, joins source receipts by publication
epoch and rejects missing observations, lost samples and missing reopen
checks. Phase `commit_ms` runs from scheduled offer through DuckDB commit.
`observer_ms` is the additional wait for Python to observe that publication.
Stage `commit` counts only the transaction finish once per source epoch.
`log_commit` measures admission log commit. Stages from different threads
overlap. The sum is not elapsed time. Bulk throughput stops at the final
receipt barrier and excludes final settlement and reopen verification.

For a populated-store trial, set `SOURCE` to a closed full replay directory
with both derived comparisons and the source digests. Use the instrumented
environment. Allow room for a full copy plus 65 GB. The owner lock protects
the copy. Only the copy is opened and pruned. A small reopened fixture with
`--smoke` exercises the same path with five requests per condition.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_maintenance.py --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/paired" > "$SCRATCH/paired.json"
```

This repeats 1,000 writes at 10 Hz for each condition in rounds 3–5.
`overlapping_requests` counts scheduled-to-commit intervals intersecting
a flush or prune call where the corresponding cursor advanced. Inspect
that count alongside each ratio. An absent count provides no evidence of
overlap. Automatic upkeep can also advance a cursor during a call.

For a completed maintenance trial, inspect the longest explicit prune
and requests that exceeded twice their paired idle median.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/pruning.py "$SCRATCH/paired/events.jsonl"
```

This analysis requires one live producer with serial admission. It groups
arrivals by scheduled deadline. A request scheduled before a prune can
still overlap it. All explicit calls count here, even when a lease kept
the retention point fixed. `prune_wait` is the wait for the maintenance
worker, `prune_settle` is the synchronous catch-up and `prune_state`
covers the final protected update. Directory, owner and gate waits and
`prune_tx` are nested inside that update. `reclaim` records physical steps
that made progress and can overlap the wait. `publish_owner_wait` is
part of `publish_setup`. Older captures omit the additional timers.

On Linux add `--watch-wal` to `profile_maintenance.py` to record when
the main DuckDB WAL closes and is then removed or replaced. These
notifications bracket part of checkpoint work in the bundled engine.
They can arrive late or together. Inspect the unmatched and coalesced
counts in `pruning.py` before interpreting the intervals. Monitoring
ends before the final flush and close. An empty trace cannot exclude
other checkpoint activity.

The latest profiling wheel records settlement transactions including
background work, derived publication and its nested commit, and the
admission bookkeeping between a durable append and the visibility of
the accepted frontier. In the analysis, `log_to_pending` covers the
period from durable admission through the start of the driver's pending
read. `visible_to_pending` starts at the frontier update. Its nested
`turn_after_visible` counts only time spent waiting to publish after that
update. Concurrent requests may join a publication already in progress.
The `exposure` counts distinguish requests due inside a measured interval
from requests that overlap it at any time through commit. A longer write
has a greater chance to overlap independent work. The `fixed` counts use
one idle median from each deadline regardless of the actual latency.
`settlement_outside_calls` includes only settlement transactions entirely
outside recorded prune and flush calls. It undercounts automatic work
when a manual caller waits behind a background transaction.

For a single fixed retirement wave, supply `--turns SEALED NATIVE NAMES`
only after independently counting the work in the closed input catalog.
Use the number of affected sealed files, the sum of per-table counts of
100,000-row batches (round each table up), then the count of 4,096-ID
batches rounded up. The analyzer rejects a mismatch in the total.
Additional retirements, retries, or changing the batch sizes invalidate
this breakdown. See the [pruning study](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/pruning-2026-12-15.md).

### Compare retirement policies

Build the two experimental release wheels separately using the profiling
instructions above. Both include the native timers. Ordinary builds use
FIFO handoff and bounded deletes. The original whole-cycle control is
available at `84c3edb`.

| Cargo feature | Change under test | Expected native steps for this archive |
|---|---|---:|
| `replay-profile` | Hand off between committed steps when another caller is queued, with 100,000-row deletes | 1,211 |
| `replay-yield` | Pause 1 ms between committed cleanup steps even without waiters | 1,211 |
| `replay-rebuild` | Same scheduling plus one transaction per affected native table to retain its survivors | 2 |

For example, use `-C 'build-args=--features=replay-rebuild'` with
`uv build`. Select the matching interpreter and wheel for each trial.
Each run requires a fresh copy and enough free space for the copy plus
65 GB. Run the trials serially. Rebuild can copy an entire table even
when only one row expired. Restrict it to disposable benchmark stores.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_maintenance.py --experiment initial --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/initial"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/profile_maintenance.py --experiment rotate --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/rotated"
```

`initial` stops after round 3 and verifies the reopened store.
`rotate` drains retirement after round 3, then runs rounds 4–6 in
cyclic order so each condition occurs first, second and last once.
Event times increase throughout. Compare each round to its own idle
median. Keep the initial retirement separate from the steady results.
With the archived fixture, pass `--turns 178 2 8` to `pruning.py` for
the rebuild trial and `--turns 178 1211 8` for the bounded deletes.

For the isolated SQL comparison, see the [selective retirement
report](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/selective-retirement-2026-12-15.md#reproduce).
It varies span size, expired fraction and payload with a pinned reader.

### Compare checkpoint thresholds and deletion batches

On Linux, build with `replay-profile` alone. Use the closed full hybrid
input from the retirement study and a new output path with room for a
private store plus 65 GB. The parent holds the benchmark lock, sets the
worker policy and starts each run in a fresh process. Leave
`ESCAPEMENT_REPLAY_RETIREMENT` unset in the parent. An ordinary build
ignores this variable.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_controls.py --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/controls"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_summary.py "$SCRATCH/controls" > "$SCRATCH/controls.csv"
```

The three rounds rotate baseline (16 MiB, 100,000 rows), checkpoint64
(64 MiB, 100,000 rows) and delete50k (16 MiB, 50,000 rows). Every trial
uses a new copy. Schedule 1,000 idle writes, then 1,000 during pruning at
10 Hz on the same clock grid as the initial study. Omit its separate
settlement phase. Idle still permits automatic maintenance.

The worker verifies admission, payloads and the final flush, then exits
without closing the engine so the parent must recover the WAL. The parent
checks frontiers, rereads all new writes and the source archive, and
compares native survivor fingerprints. It removes only verified copies,
leaving the trace, recovery events and analysis. A failed trial can leave
its private store behind. `--smoke` runs each configuration once on a
closed small fixture and checks the recovery path with five writes per
condition. The CSV analysis requires the full nine-run series.

### Exercise repeated checkpoints on a synthetic store

Use a Linux release wheel with `replay-profile`, the shared benchmark lock
and the same private-copy disk headroom as above. Start in a new scratch
directory. The first invocation creates the closed fixture. Later runs
reuse it under its ownership lock. Each run leaves its own recovered copy,
`events.jsonl` and `result.json`. Never point the fixture at a live store.

```sh
for mib in 256 16 64; do
    uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/checkpoint_cycles.py \
        --wheel "$WHEEL" --fixture "$SCRATCH/fixture" --output "$SCRATCH/$mib" --checkpoint-mib "$mib" || break
done
```

The default 1,100 delete transactions generate enough WAL to cross even
the 256 MiB threshold several times. Check the actual `checkpoints` count.
The worker exits without a clean close after drain and the parent verifies
the reopened data. Increase `--count` if the last scheduled write precedes
the end of native cleanup. Keep `--idle-count` and `--count` identical
across policies. This short diagnostic cannot certify H4.

### Compare FIFO rebuilds with held readers

Use the same release profiling wheel and source as above. Pass
`--rebuild` to both commands, leaving the separate `replay-rebuild`
Cargo feature off. That feature selects the earlier 1 ms pause.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_controls.py --rebuild --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/rebuild"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_summary.py --rebuild "$SCRATCH/rebuild" > "$SCRATCH/rebuild.csv"
```

Each of three rounds runs four cases in rotating order. At a 16 MiB
checkpoint threshold, compare 100,000-row deletes against one survivor
copy per affected native span, each with and without a paused Arrow
stream. Held trials keep the epoch lease from before the idle phase through
the first post-prune flush. They verify the remaining batches against
the pre-swap digest and require retired files to drain during the pause.
The epoch lease also limits retention advances, so compare policies
within each reader condition. For the small smoke case, use the closed
64-batch numeric fixture from `profile_ingest.py`. Its reader uses source
streams and exercises restart and release without retiring native spans.

The CSV includes the longest complete native step, sampled RSS, growth
of the allocated catalog plus logical WAL size, and the change in
allocated Parquet bytes after releasing the reader. The fast samples
run about every 10 ms during writes. Directory scans remain at about
one-second intervals. File growth cannot measure DuckDB's reuse of
previously allocated blocks. These samples do not bound workspace needs.

### Compare reader lifetimes during retirement

Use the same profiling wheel, closed archive and benchmark lock as the
FIFO rebuild trials. All three cases use FIFO deletes with the same
100,000-row batch size and 16 MiB checkpoint threshold.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_controls.py --readers --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/readers"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_summary.py --readers "$SCRATCH/readers" > "$SCRATCH/readers.csv"
```

The runner rotates the order across three rounds. Each worker warms
the same derived range and computes its digest. `none` drops the snapshot,
`lease` holds the public snapshot without a query and `resume` pauses an
Arrow stream after one batch. Following the usual 1,000 idle writes and
1,000 writes under pruning, the worker stops manual calls and flushes.
It schedules 500 more writes, flushes, verifies the selected range,
releases the reader and flushes again before a final 500 writes.
The empty control reads the current snapshot when verifying that range.
Every phase runs at 10 Hz. Restart verification includes all four ranges.

The CSV checks the retention floor, retired files, scheduled deadlines
and release boundary. The tail covers the last 300 pruning offers and
must start after the final physical step. The short windows are for
comparing medians and counts over the 100 ms arrival period. Only use
the full paired idle and pruning phases for the live p99 gate. For
`--smoke`, use the same 64-batch fixture as the held-reader trials.

### Locate the cost of a paused scan

Use `--reader resume` for one diagnostic replay with restart verification.
Run `retirement_summary.py --single "$SCRATCH/replay/1-resume"` to
audit retention, file release, cleanup and the matched write windows.
The historical `--reader scan` control below requires a wheel from
`3b1a797` that holds the original transaction while blocked.
Build the same release wheel with `replay-profile`. For native CPU sampling
keep the symbol table by setting maturin's `strip = false` in a private
build copy. Keep the installed library in place while decoding samples.

```sh
perf record --clockid mono -e cpu-clock:u -F 499 --call-graph dwarf,4096 --no-buildid-cache -o "$SCRATCH/replay.perf" -- uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/retirement_controls.py --reader scan --source "$SOURCE" --wheel "$WHEEL" --output "$SCRATCH/replay"
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/reader_profile.py "$SCRATCH/replay/1-scan/events.jsonl" > "$SCRATCH/statements.json"
```

The JSON reports mean milliseconds per receipt for the whole phase
and for consecutive blocks of 100 scheduled writes. `wait_in_derived_state`
is the part of the visible driver wait overlapping the evaluator's
state lookup and update. It is included in both `wait_in_derived` and
`visible_wait`. The per-phase monotonic bounds `start_ns` and `end_ns`
cover the first deadline through drain. Convert them to seconds for
`perf report --time START,END`.

For the separate single-threaded DuckDB probe, use the build command in
[`duckdb_reader_cost.cpp`](duckdb_reader_cost.cpp) with the release
archives from the bundled `libduckdb-sys` build and matching headers.
Run once in memory and once on a fresh file. The probe validates the
DuckDB source ID, results, undo pin counts and unchanged WAL size at
each release boundary. Counts are specific to that build and workload.

## Investigating a settlement backlog

During an append-only portion of the full hybrid import, collect immutable
source file footers in a separate trace outside the sampled store. Use
the installed candidate interpreter. The sampler holds a descriptor only
while reading a footer. It leaves the catalog and the replay lock alone.

```sh
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/amplification.py "$SCRATCH/full-hybrid" "$SCRATCH/footers.jsonl" --capture-seconds 600
uv run --no-cache --offline --no-project --python "$PY" python -B benchmarks/layout10/amplification.py "$SCRATCH/full-hybrid" "$SCRATCH/footers.jsonl" --generations 135 213
```

Choose a baseline and end generation from the actual trace. The example
uses [the December 13 replay](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/backlog-2026-12-13.md).
The capture may include older retired files. A directory listing alone
cannot identify active versions. Use only a sequence of growing groups
with stable minimum stream IDs and version starts, one replacement per
group in each cut, and every generation sampled. Missing captures,
regrouping, corrections, partial inputs or another writer can invalidate
the inference. The analyzer checks each cut against the source observer.
It measures replacement file lengths and rows. WAL, native writes,
temporary data and physical device I/O are separate costs.

Run the synthetic comparison in private scratch on an isolated worker.
On Neutra serialize the timed executable with the shared benchmark lock.
The example creates temporary stores and verifies all results on reopen.

```sh
cargo build --locked --offline --release -p escapement --no-default-features --features bench --example settlement
flock -n /home/gabe/data/escapement-bench.lock "${CARGO_TARGET_DIR:-target}/release/examples/settlement"
```

## Sampling and buffering

The [sampling study](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/sampling-2026-12-15.md) uses a fresh
store for each 20-second cell. Use a release wheel in an environment with the
Acquirium checkout's test dependencies, NumPy and psutil. Set `PY` to that
Python interpreter, `APP` to the checkout and `OUT` to an empty scratch directory.
The shared benchmark lock in `inputs.py` must exist. Driver runs use the
checkout's in-process test server and require a working asyncio event loop.

```sh
export PYTHONPATH="$APP/src:$APP" ESCAPEMENT_PYTHON="$PY" POLARS_MAX_THREADS=4
run_sampling() {
    uv run --no-cache --offline --no-project --python "$PY" python -B "$@"
}
sample_cell() {
    run_sampling benchmarks/layout10/sampling.py "$2" --output "$OUT/$1-$2" "${@:3}"
}
set -e
run_sampling benchmarks/layout10/test_sampling.py
for c in A B C D E 25 50 200 500; do sample_cell source "$c"; done
for c in C E 50 25 A B D 200 500; do sample_cell mean "$c" --derived; done
for c in C E; do sample_cell driver "$c" --driver; done
for c in C E 50 E50 D A B; do sample_cell both "$c" --driver --derived; done
for c in E C; do sample_cell frames "$c" --frames --derived; done
run_sampling benchmarks/layout10/sampling_report.py "$OUT"/*.json > "$OUT/results.csv"
```

Each summary has a matching JSONL trace with one row per receipt. The
report independently recomputes p99 from those traces before emitting CSV.
Run in Bash. The interval cases use 20 streams except E50, which uses 100.

### Sustained sampling

From the same Bash session, use the steps below with the driver changes
in Acquirium `cdccba8a` and a new scratch directory. This requires DuckDB
in the harness environment for the offline fixture. The optional plot uses
Matplotlib. The smoke trial runs the same checks with four five-second
phases. Allow time after the offered load for exact readback, a clean
close, reopen and a second readback.

```sh
run_sampling benchmarks/layout10/sampling.py E --frames --derived --sustained \
    --seconds 20 --output "$OUT/check-E"
for c in C E; do
    run_sampling benchmarks/layout10/sampling.py "$c" --frames --derived --sustained \
        --seconds 600 --output "$OUT/$c"
done
run_sampling benchmarks/layout10/sampling_report.py --phases "$OUT/C.json" "$OUT/E.json" > "$OUT/phases.csv"
run_sampling benchmarks/layout10/sampling_report.py --backlog "$OUT/backlog.png" "$OUT/C.json" "$OUT/E.json"
for c in C E 50 E50; do sample_cell event "$c" --driver --derived; done
sample_cell repeat E --driver --derived
run_sampling benchmarks/layout10/sampling_report.py "$OUT"/{event,repeat}-*.json > "$OUT/events.csv"
```

The `.upkeep.jsonl` trace records status every second. Explicit flushes
during live evaluation can settle a safe prefix. A final idle flush must
drain the entire change log. Both the source and the derived readbacks
must match independently generated values. The native retirement check
compares two hashes and the surviving count with the original fixture.
The phase report requires complete time coverage and a retention advance
during the load. Each late publication stays in its scheduled input phase.
