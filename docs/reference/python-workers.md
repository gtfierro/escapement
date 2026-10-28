# Python workers

How the engine runs Python functions. The function interface itself is in the
[function contract](functions.md).

## Process model

- Python functions run in **worker processes**, not in the engine's
  interpreter.
- In each epoch, an operator with affected groups leases one worker and
  evaluates all its groups there, one after another.
- Workers stay warm. A worker loads one module (identified by SHA-256) once
  and serves later jobs for any entry point in it.
- Independent operators lease separate workers, so they run in parallel.
- Each worker runs one job at a time. Rows travel as Arrow files; control
  messages as JSON lines.

Workers are trusted code, not a sandbox.

## Configuration

| `Engine(...)` argument | Default | Meaning |
| --- | --- | --- |
| `python_pool_size` | `workers` | resident processes across all modules; `0` starts a fresh process per job |
| `python_max_worker_jobs` | 10,000 | jobs before a worker is replaced |
| `python_max_worker_age` | 1800 s | age before an idle worker is replaced |
| `python` | current interpreter | interpreter workers run |

Fixed in Python, configurable in Rust's `PythonExecutor`:

| Setting | Default |
| --- | --- |
| `timeout` | 30 s per group, including waiting for a slot and starting a worker; a batch call gets 30 s × its groups |
| `max_output_bytes` | 16 MiB per output or log file |

The pool grows on demand to its bound and does not prelaunch. When it is full
and a different module needs a slot, an idle worker is evicted. A busy worker is
never interrupted for age.

## Identity

- Every job re-reads the module and checks its digest, even on a warm worker.
- A worker serves one module digest and one interpreter. Versions never share a
  process.
- Only the module file is pinned. Helper modules, installed packages, and model
  files come from the shared environment. Treat it as immutable while running,
  and restart the engine after changing it.

## Failure

A timeout, crash, malformed reply, or oversized output kills the worker (and,
on Unix, its process group) and fails the epoch. Any failed epoch also resets
the idle pool, so a retry starts on fresh processes. The scheduler lets
outstanding jobs finish before resetting.

Closing the engine kills idle workers. A running `Processor` keeps the engine
alive until it is stopped.

## Diagnostics

`engine.python_worker_stats()` returns process-local counters. They are not a
work ledger and reset when the engine reopens.

| Key | Meaning |
| --- | --- |
| `spawned`, `reused`, `discarded` | workers started, warm leases, workers retired |
| `failures`, `resets` | failed jobs, pool resets |
| `resident`, `idle`, `active`, `peak_active` | slots in use; `active = resident − idle` is occupancy, not CPU |
| `queued`, `peak_queued`, `oldest_queue_age_ms`, `queue_timeouts` | jobs waiting for a slot |
| `telemetry` | histograms of the job phases below |
| `workers` | each live worker: PID, module, state, age, jobs, last job |
| `rss_bytes`, `rss_sampled_bytes`, `rss_complete`, `rss_peak_observed_bytes` | sampled resident memory |

Job phases in `telemetry`:

| Phase | Covers |
| --- | --- |
| `prepare` | reading and hashing the module, building the Arrow input |
| `queue_wait` | waiting for a lease |
| `cold_start` | starting a process, imports, and the handshake |
| `execution` | from lease to validated result |
| `cold_service`, `warm_service` | prepare + execution, split by whether the job started a worker |
| `total` | service + queue wait + cold start |

`p50_upper_ms` and `p95_upper_ms` are histogram bucket bounds, not exact
percentiles. Memory is sampled when stats are requested, counts shared pages in
every process, and excludes a worker's children; treat it as an estimate.
