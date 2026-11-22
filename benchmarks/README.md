# Local load experiments

These are small, repeatable experiments for the embedded engine. The [Acquirium paper, §6.5](https://gtf.fyi/papers/acquirium2026saka.pdf)
motivates two axes: concurrent lightweight apps and composed chain depth. Here,
fanout uses independent thresholds; chains use a sum followed by identity sums,
rather than the paper's increments. Each operator lists its inputs, as an
integrator's resolved metadata query would supply them. The paper measures individual app processing; these experiments
measure durable receipt-frontier publication for an atomic DAG epoch, including
local storage. Results are not directly comparable. Plan setup is timed
separately; this is not a reproduction of the paper's graph-query study.

Run commands from the repository root:

```sh
uv sync --locked
uv run --locked python -m benchmarks.run --config benchmarks/workloads/fanout.toml
uv run --locked python -m benchmarks.run --config benchmarks/workloads/backfill.toml
```

Each run creates a fresh folder in `benchmarks/results/`. Use `--output PATH` to
name it; existing folders are refused. The DuckDB database is temporary and is
removed after the engine closes, including ordinary failures and Ctrl-C. Use
`--keep-database` to retain `state.duckdb` inside the result folder. Results are
always retained. Force-killing a process can leave temporary files behind.

## Cached refresh under live load

Install a release build of the Python bindings and run on Linux.

```sh
uv run --locked python -m benchmarks.mixed_load --output benchmarks/results/mixed-load
```

Every case starts from a copy of the same sealed DuckDB database and offers
100 readings every 100 ms across 1,000 live streams, each with a native
pointwise operator. The baseline runs live writes alone. The compute case
edits a training row's quality flag, so the Python trainer reads and refits
its entire history and produces the same scalar. The publication case edits
the training value, so the same refit changes the model and invalidates
the as-of input of every historical scoring window. These are synthetic
workloads with identical live mutations and an independent final-value
check. The suite rotates case order and starts a fresh process for each run.

The defaults use 18 seconds of offered load per run, 200,000 training rows,
160 gradient passes, 40,000 scoring windows, and three repetitions of each
case. Use `--help` for size overrides. Each case stores live receipt timings,
epoch reports, queue samples and process-tree RSS samples. The suite summary
pools individual write latencies and compares writes overlapping each refresh
phase with writes in the same elapsed-time interval of its baseline.

Write latency starts when the ingest call begins. The receipt-based
measurement starts when the call returns, and scheduled latency also
includes any slip in the load generator. Publication time is sampled when
the processor returns from a committed epoch. The background interval
includes computation and Parquet staging. The scorer timing is the
synchronous operator's work in the applying epoch.

RSS is sampled every 20 ms where the monitor can run. It sums the engine
process and its descendants, including shared pages counted in multiple
processes. The timed runs start with cold Python workers. This experiment
measures a short run and one cached operator. The design's longer soak
and multi-refresh byte-budget checks have separate acceptance criteria.

Use `--profile-scorer` to repeat the changed-model case with detailed scorer
timings. Compare worker counts with the same dataset and live schedule.

```sh
uv run --locked python -m benchmarks.mixed_load --profile-scorer --seconds 9 \
  --workers 4 --output benchmarks/results/scorer-four-workers
uv run --locked python -m benchmarks.mixed_load --profile-scorer --seconds 9 \
  --workers 1 --output benchmarks/results/scorer-one-worker
```

The profile records window discovery, native input preparation, the Python
executor call, and output application including the scorer's local diff.
The executor breakdown covers request encoding, pool wait, cold start,
the Python function, the worker's remaining request/reply time, and native
result decoding. The worker's remaining time includes IPC and validation.
Pool counters isolate the scorer in this workload because it is the only
foreground Python operator. The trainer has a separate pool.

Add `--warm-scorer` to prime the foreground worker by changing and restoring
one feature before the timed run. The publication profile checks the number
of foreground worker starts during measurement. Use separate cold and warm
comparisons and alternate the order of the builds within each pair.

## Run the 24-hour storage soak in the foreground

Run from the repository root on Linux with the release build you want to test.
The command creates a fresh file-backed DuckDB store, runs one native
pointwise threshold per stream, and offers 100 readings every 100 ms. Each
of the 1,000 streams receives one reading per second.

```sh
uv run --locked python -m benchmarks.soak \
  --output benchmarks/results/storage-soak
```

Progress prints every five seconds. It shows published rows and their recent
rate, the pending queue and oldest write, publication p99, resident memory,
seal progress, and read syscalls on the foreground engine threads. Use
`--seconds 60 --progress-seconds 1` for a short smoke run. Ctrl-C stops
submitting, drains accepted writes, and saves a partial summary.

Use a new output directory on a volume with space for a day's history. The
database and its blocks are retained there alongside `progress.csv`,
`summary.json`, and the build identity in `environment.json`. Request timing
uses bounded buffers and fixed-size latency histograms. The p99 displayed
is the upper edge of its 1 ms bucket. The summary includes latency from
both the ingest call and the scheduled deadline, so producer slip stays
visible. A completed run exits nonzero if ingest-to-publication p99 reaches
500 ms. The final check probes source and derived values at the beginning,
middle, and end of the run.

Use the RSS series across seal cycles to assess memory growth. The Linux
`/proc` counters cover the epoch driver and its execution pool, with the
seal thread measured separately. The read syscall count includes
cache-served reads and other read syscalls on those threads. Physical
read bytes alone cannot detect reads served by the page cache. If the
foreground count increases, inspect a short syscall trace to identify the
file descriptors and paths. The counters do not cover memory-mapped reads
or auxiliary database threads.

Run this workload in Escapement to measure its storage and publication
behavior directly. Then use the same candidate in Acquirium's integration
tests for request normalization, semantic query and plan deployment,
receipt visibility, Arrow reads, and restart.

## Watch performance while generating data

Add `--progress` for a live terminal line about once a second. For example, this
generates 60 batches of 20 readings and targets 20 batches per second (400
readings/second). Actual duration grows if generation or admission falls behind:

```sh
uv run --locked python -m benchmarks.run \
  --config benchmarks/workloads/fanout.toml --progress \
  --set batches=60 --set batch_size=20 --set rate_hz=20.0
```

The line reports accepted and rejected batch counts, pending requests, applied
source rows per second, completed epochs, cumulative publication p95, and the last
epoch's duration. The rate averages the last five seconds, because an epoch
publishes many rows at once and can outlast the print interval; counts and
latency percentiles cover measured load since warmup ended. Publication latency
uses actual commit timestamps, not the time the terminal line was printed.
If timing reports are lost, the live percentile reads `invalid`. A final
`[drained ...]` line appears even for runs shorter than one second; correctness
verification and the final summary follow it.

Progress is sampled by the load harness, so slow generation/admission can delay
printing. Enablement is recorded in `environment.json`; terminal output adds
measurement overhead. Leave `--progress` off for quiet comparison runs. The
[live sensor demo](../examples/live/README.md) instead displays changing sensor
results and metadata edits, rather than performance telemetry.

To observe overload, use `workloads/burst.toml` with `--progress`,
`--set rate_hz=0`, and `--set max_pending_requests=8`. The benchmark counts capacity
rejections and continues without retrying those offered batches, so watch
`rejected` alongside throughput. Results and detailed CSV/JSON files are saved
after each run.

## Workloads and sweeps

| Config | Measures |
| --- | --- |
| `workloads/ingest.toml` | Durable ingestion/publication with no derived operators |
| `workloads/fanout.toml` | Independent threshold branches; vary `width` and `workers` |
| `workloads/chain.toml` | Dependent operators; vary `depth` |
| `workloads/burst.toml` | Several batches offered together at a fixed average rate |
| `workloads/backfill.toml` | Old timestamps and corrections to previously accepted keys |

The source generator uses a fixed seed, nanosecond event times, and finite numeric
values. Event time advances independently of the host clock. `late_every` shifts
every Nth batch into older history; `correction_every` reuses the previous accepted
batch's keys with new values. Corrections take precedence when both are due. The
final oracle includes warmup, corrections, and accepted data only. Every source
and terminal output relation must match it exactly for a run to pass.

```sh
# Sweep independent branches; every case/repeat gets a fresh Python process/DB.
uv run --locked python -m benchmarks.sweep \
  --config benchmarks/workloads/fanout.toml \
  --dimension width --values 1,10,50,100,200 --repeats 3 \
  --output benchmarks/results/fanout-sweep

# Sweep dependent chain length.
uv run --locked python -m benchmarks.sweep \
  --config benchmarks/workloads/chain.toml \
  --dimension depth --values 1,5,10,20 --repeats 3 \
  --output benchmarks/results/chain-sweep

# Equivalent Python functions. Start small: workers currently spawn per group.
uv run --locked python -m benchmarks.run \
  --config benchmarks/workloads/chain.toml \
  --set 'backend="python"' --set depth=2 --set batches=10 \
  --set warmup_batches=1 --set batch_size=1 --set streams=1 --set rate_hz=1.0

# Offer batches as quickly as this producer can submit them, with a small inbox.
uv run --locked python -m benchmarks.run \
  --config benchmarks/workloads/burst.toml \
  --set rate_hz=0 --set max_pending_requests=8

uv run --locked python -m benchmarks.summarize benchmarks/results \
  --output benchmarks/results/comparison.csv
```

`--set name=value` accepts TOML literals; strings need quotes as shown. See
[`config.py`](config.py) for all defaults. `rate_hz` is **batches per second**;
multiply by `batch_size` for the target offered row rate. Zero disables pacing.
`burst_batches` controls how many requests share a deadline. `batches` bounds the
experiment; `warmup_batches` are admitted and drained before timing starts.
Unpaced runs have no offer deadlines; scheduling distributions are empty.

Deadlines are fixed relative to the start of load. A late producer never resets
the schedule to hide delay. There is one synchronous admission producer; this
does not simulate unlimited concurrent clients. Capacity rejection drops that
offered batch, records it, and continues without retry. An `ok` run may contain
rejections: inspect acceptance, completion, achieved rates, scheduling slip and
backlog together. A slow producer can miss its target without filling the inbox.

## Measurements and files

| Artifact | Contents |
| --- | --- |
| `config.json`, `environment.json` | Effective settings, seed, versions, native debug flag, host, source digest and Git state |
| `plan.json` | Operators with their inputs, including Python artifact digest |
| `requests.csv` | Offered batch deadlines, call entry/return, acceptance/rejection, receipt sequence and completion |
| `epochs.jsonl` | Committed epoch frontiers, counts, stage times, per-operator times and evaluated groups |
| `backlog.csv` | Sampled accepted/applied frontiers, pending requests, admission counters and the number of failed operators |
| `summary.json` | Rates, p50/p95/p99/max latency, counts, drain time, CPU/RSS, disk size and correctness result |

All request and completion timestamps use the **same Rust monotonic clock**.
Completion is sampled just after `Engine.step()` returns, after commit. Reports
are collected later; polling delay does not inflate publication timestamps.

- `admission_ms`: wrapper call entry to receipt return; includes normalization
  and durable inbox work. Accepted calls only; rejections remain in raw CSV.
- `publication_ms`: wrapper call entry to the first committed epoch frontier
  covering that receipt. It includes admission, waiting, computation and commit.
  An epoch may supersede several writes to the same key; this is not a promise
  that every intermediate value was emitted. Commit can precede receipt return.
- `schedule_slip_ms`: intended offer deadline to wrapper call entry, including
  generator cost and accumulated submission delay.
- `scheduled_publication_ms`: intended deadline to publication, exposing delay
  that a closed producer might otherwise hide.
- `accepted_rows_per_load_s`: accepted input rows / actual offering interval.
  `published_mutations_per_elapsed_s`: applied normalized source mutations /
  offering-plus-observed-drain interval. These are not derived-output rates.
- Runtime stage times are elapsed wall time. `prepare_ms` reads the prefix;
  `compute_ms` applies requests, schedules/diffs the DAG; `publish_ms` includes
  store-lock wait and transaction publication. `total_ms` covers the whole step.
  Per-operator time includes input selection and diff, but excludes dependency
  wait. Parallel operator times can sum to more than epoch compute time.

Warmup/activation epochs are excluded from latency and runtime totals. Measured
history still contains warmup data, intentionally. Percentiles use linear
interpolation over individual requests, not averages of epoch percentiles.
Backlog is sampled and may miss brief peaks. CPU deltas exclude setup, warmup and
verification; parent CPU includes both engine and harness. Parent peak RSS is a
process-lifetime high-water mark, including setup/warmup. Child peak RSS is the
largest child, not simultaneous aggregate worker memory. On Windows, which has
no `getrusage`, only parent CPU is measured and the other three are null. Disk
size is measured after closing DuckDB and before temporary cleanup.

Timing collection uses a bounded runtime buffer. `report_capacity` defaults to
4096; the harness drains it during pacing/admission/drain. Any overflow increments
`reports_dropped`, invalidates all publication latency samples for that run, and
makes the command exit unsuccessfully. Runtime counters still accumulate. Failed
computations do not count as committed epochs; `failed_attempts` records them.
Failures write partial results and return a nonzero exit code. `drain_timeout`
bounds the polling wait, not shutdown of already-running native computation.

The harness holds finite request/report/oracle lists until completion. Its memory,
sampling and Python normalization costs are part of this embedded benchmark.
The core holds all current relations in RAM and evaluates only the groups each
epoch's changes affect, so per-epoch cost should stay flat as history grows;
compare early and late epochs in `epochs.jsonl` to check. This measures the
current implementation, not a capacity guarantee or an archive/tiering
implementation.

## Build mode and interpretation

`uv sync` and `uv run` build the extension with the **release** profile and rebuild
it when Rust sources change, so `uv run --locked python -m benchmarks.run ...` measures
optimized code. `environment.json` records the compiled extension's
`debug_assertions` flag (`false` for release), a build hint rather than a complete
compiler-options record.

Keep the compiler/profile, hardware, seed, batch size, pacing, historical size,
worker count and sampling settings with any comparison. Run repetitions on an
otherwise idle machine. A width sweep changes the number of operators sharing a
fixed sensor set; it does not increase source rate. A depth sweep keeps input rate
fixed. Use the ingest baseline to see the storage/admission floor, and compare
native/Python runs with the same DAG and data. The source digest describes files
on disk. `uv run` rebuilds the release extension when Rust sources change, so
the extension matches them.

The first suite deliberately stays small: metadata redeployment under load,
graph-model-size sweeps, long-lived retention, multiple producers and crash/restart
load experiments can be added as separate workloads once these baselines are useful.

## Runtime stats without this harness

```python
from escapement import Engine

with Engine("sensors.duckdb") as engine:
    processor = engine.start(report_capacity=1024)
    status = processor.status()
    print(status["engine"]["pending_requests"], status["stats"])
    reports = processor.take_reports()  # Drain diagnostic history; counters stay.
    timestamp_ns = processor.clock_ns()  # Same origin as completed_ns in reports.
    processor.stop()  # The processor holds the engine until it stops.
```

The native Python API also accepts `Engine.start(report_capacity=...)`; Rust uses
`Processor::start_with_reports`. History is disabled by default (`0`), while
counters and the latest epoch report remain available. Stats reset when a driver
starts; they are not persisted or a substitute for the durable change feed. The
buffer is bounded by report count; each report has one timing entry per operator.
