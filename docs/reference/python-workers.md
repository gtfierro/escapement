# Persistent Python workers

Python operators are pure `(frame, context) -> {port: frame}` calculations.
Immutable models and transparent caches may remain loaded; results must not
depend on earlier invocations or replica selection. Mutable application state,
external side effects, and unversioned external dependencies are outside this
contract. Stateful operators with checkpoint/replay semantics are not supported.

The native executor leases one process per affected operator invocation, with
all of that operator's affected groups evaluated serially. Processes load one
SHA-256-identified module once and serve subsequent jobs, including different
entrypoints in that module. Multiple replicas serve independent ready operators.
There is no group chunking, adaptive scaling, or overlapping epoch publication.

## Batch functions

By default the worker calls the function once per affected group. A function
declared with `PythonFunction.from_file(path, entrypoint, batch=True)` (Rust:
`Function::Python { batch: true, .. }`) is called once per invocation instead:

- `frame` holds every affected group's rows with an extra Int64 `window_ns`
  column. A row read by several overlapping rolling groups appears once per
  group.
- `context["windows"]` lists each affected group's context in order, including
  groups with no rows, alongside `context["operator"]`, `epoch`,
  `applied_through`, and `plan_id`.
- The function returns one frame per port covering all groups. Each row must
  sit at an affected group's timestamp; any other row fails the epoch. A group
  with no returned rows is retracted, as an empty per-group result is.

Batching removes per-group Arrow files, context copies and calls, so pointwise
and rolling operators with many affected groups can compute in one vectorized
pass. `batch` is part of the function, so switching modes is a new definition
and rebuilds the operator's history. The flag is omitted from serialized
declarations when false.

## Configuration

`Engine(path, workers=4, python_pool_size=None,
python_max_worker_jobs=10_000, python_max_worker_age=1800.0)`:

- `workers` bounds concurrent native operator jobs.
- `python_pool_size` bounds resident Python processes across all artifacts;
  omitted means `workers`. Zero selects fresh processes for profiling/control.
- `python_max_worker_jobs` and `python_max_worker_age` bound reuse by completed
  jobs and seconds since launch. Both must be positive. Expired idle processes
  are replaced on the next lease; busy jobs are not interrupted by age limits.

Rust `PythonExecutor` exposes `pool_size` (default four), `max_worker_jobs`,
`max_worker_age`, `timeout` (30 seconds/group), and `max_output_bytes`
(16 MiB/file). The pool grows on demand up to its fixed bound. It does not
prelaunch unused processes or automatically measure worker RSS. Recycling by
job count and age bounds lifetime, not peak memory. Native operator limits and
resident capacity can be configured separately.

## Identity and protocol

Every invocation rereads and validates the declared module digest, even on
warm reuse. Pool identity includes interpreter path and module digest; the
protocol version is fixed by the engine build and handshaken before first use.
The engine copies validated module bytes into a private worker directory.
Different module versions never share a process. Resident capacity is global,
so an idle incompatible module is evicted when a new artifact needs a slot.

This release still uses a single-file artifact and shared interpreter environment.
Helper modules, dependency environments, and model assets are not independently
hashed or bundled. Treat that environment as immutable while running, and restart
the owner after changing dependencies. A future bundle/environment descriptor
can strengthen deployment identity without changing the pure function signature.

Each process handles one synchronous job at a time. Arrow input/output and
JSON contexts remain private to an invocation. Bounded newline-delimited JSON
control frames carry the protocol version and a process-local invocation ID;
they are not a durable work ledger. Python/native stdout and stderr go to bounded
logs rather than the reply pipe. These are trusted processes, not security sandboxes.

Timeouts include waiting for a pool slot and cold initialization. Timeout,
crash, malformed control/output, or output/log overflow kills and reaps the
leased process. On Unix the worker owns a process group, which is killed before
reaping so forked children cannot hold the protocol pipe open during cleanup.
Functions remain trusted; this is not a sandbox for detached descendants.
Any failed computation or publication also resets idle workers;
in-flight old-generation leases cannot reenter the pool. Native source/derived
publication stays atomic, and retry starts the unpublished prefix with fresh
processes. The scheduler finishes outstanding jobs before resetting a failed
epoch. Engine destruction kills and reaps idle processes; a live Processor still
holds engine ownership until stopped/released.

## Diagnostics

`engine.python_worker_stats()` returns process-local `spawned` (successful
handshakes), `reused` (warm leases), `discarded`, `failures`, `resets`, `resident`,
`idle`, `active`, and `peak_active`. Resident includes starting/leased/retiring processes;
these counters do not replace durable engine progress. `active` describes leases,
not CPU utilization. Rust exposes the same optional statistics through Engine
and Executor. No pool state survives owner restart.
