# Execution for 0.2: parallel epochs and cached operators

Status for Linux and DuckDB, November 2026. The synchronous scheduler
uses Rayon for operators and independent window preparation. It batches
execution and exposes active-epoch progress. The Python executor supports
a per-process Linux address-space ceiling. File-backed DuckDB stages
new or redefined independent pointwise and fixed operators by default.
One cached operator per plan can run full refreshes on a background
worker and publish through the request log. See the
[storage design](storage-0.2.md) for the log, blocks, versions, and snapshots.

## Two problems

- **An epoch should use the machine.** Most streams and most operators are
  independent of each other, and the plan says which.
- **A slow operator should not hold everything up.** Retraining a model takes
  minutes; rebuilding an operator over ten years reads hundreds of millions
  of rows. Today either one holds the applied frontier until it finishes.

Independent work runs in parallel inside an epoch. Marking an operator
cached moves its evaluation into the background. Publishing its result
still takes an epoch, including any synchronous work the result triggers.

## What does not change

- There is one log and one epoch counter. Every published state is one epoch
  number.
- An operator is a function of its window's readings and the plan. Results
  do not depend on arrival order, on timing, or on how work was scheduled.
- Operators that are not marked are evaluated in the epoch that changes
  their inputs, and publish together with them.

Independent DAGs that commit separately are not part of this design. They
help only when nothing is shared, and they would replace the single epoch
number with one per DAG in every read, version and feed cursor.

## Parallelism within an epoch

The plan is a DAG of operators. Two operators with no path between them can
run at the same time, and so can the windows of one operator, since each
window owns its own output keys.

- **Operators** become ready when every operator they read from has
  finished, even one that changed nothing. Ready operators run concurrently.
- **Windows** of one operator are prepared in parallel and evaluated
  together. Windows of a sequential operator are evaluated in order: each
  needs the one before it.
- **Reads** start from the last published snapshot. Each ready operator
  also sees the current epoch's source changes and the staged changes from
  all its completed predecessors, including deletions. Readers outside the
  epoch continue to see the published snapshot until commit.
- **Results are merged in a fixed order**, by stream and then key, so the
  epoch record and the change feed are identical however the work was
  interleaved.

### Where the work is

Operators are Python functions. An operator's task in an epoch has two
parts:

- **The engine's part**: finding the affected windows, reading and decoding
  their rows, building the Arrow batches the function receives, and diffing
  what it returns against the stored rows.
- **The function's part**, which runs in a pool of Python worker processes.

The engine's part runs on one [Rayon](https://docs.rs/rayon) pool, sized by
`workers`, in place of a thread spawned per operator:

- An operator is a task spawned in a scope when it becomes ready. Finishing
  it releases its consumers, which spawn in turn. Work stealing balances
  them across threads.
- Preparing an operator's windows is a parallel iterator inside its task.
  The same pool runs both levels, so a plan with one wide operator and a
  plan with a thousand narrow ones both fill the machine.
- Decoding row groups happens on the thread that asked, and lands in the
  shared cache.

The function's part is bounded by the Python pool, not by Rayon:

- A task sends its windows to worker processes and waits, holding a Rayon
  thread while it does. The two pools are sized together.
- **No lock is held across a parallel call.** Tasks read snapshots and
  return results; only the epoch thread touches the store.

### Jobs that span operators

A plan is mostly many instances of a few functions, such as the mean over
each of a thousand rooms. Each instance is currently its own round trip to
a Python worker.

In a Linux debug-build smoke run with DuckDB, four workers, and five
1,000-row epochs, 1,000 independent native operators published in about
120 ms per epoch at the median. The equivalent Python threshold operators
took about 2.4 s per epoch at the median, and live writes queued at the
offered rate of 1,000 readings/s. This short run measures the whole epoch.
Use a release build and worker timings to quantify the cost of the round
trips before choosing a batching strategy.

The remedy is to group by function, not by operator: ready operators that
share a function send their windows in one job, and the engine splits the
results back by operator. Each window is still evaluated on its own inputs,
so nothing about the function's contract changes.

## Long epochs

An ordinary operator may have a long history to recompute: its definition
changed, or a large import landed upstream. The engine allows this. The
epoch takes as long as the work takes, and everything else waits behind it.

- **It is evaluated in batches**, like a cached operator's catch-up, so it
  never holds more than a batch of inputs.
- **Its results are staged** in block files as it goes
  ([storage](storage-0.2.md)), so the epoch's memory stays bounded and its
  record stays small.
- **Its progress can be read while it runs.** `status` does not wait for
  the epoch. It reports the epoch in progress: when it started, and for
  each operator whether it is waiting, running or done, with the windows
  evaluated out of the windows found so far, and the event time reached.

The scheduler selects staging per operator. For eligible rebuilds it
discovers groups in event-time order and writes completed rows to private
Parquet files. Consumers read those files through the candidate snapshot.
Incremental consumers discover changed keys from the files as they need
them. One publication commits the file references and the ordinary row
changes. Group and input-row limits size staged batches. A single window
must fit the input- and output-row limits. The regular evaluator applies
per-operator limits to incremental work.

The longer-term target applies batching and staging to more epoch shapes,
including incremental, rolling, and sequential work.

An operator whose consumers can use its last complete result can be marked
cached.

## Cached operators

An operator is cached only when the plan marks it so. The engine never
decides from how long a function takes, since that would make what a
snapshot contains depend on load. A cached operator is not evaluated in
epochs. It runs on its own loop, and **its consumers read its last published
output as if it were a source stream.**

```
Operator { ..., cached: Some(Cached { every_ms }) }
```

The first implementation covers one independent pointwise or fixed
operator per file-backed DuckDB plan. Each due run computes a full
replacement at a pinned input epoch and makes its completed Parquet
manifest durable. The engine admits one refresh request at a time.
Reopening reuses a completed run and discards incomplete work. The
applying epoch holds the request pending if synchronous evaluation fails.
Incremental refresh, batch checkpoints, and shared byte reservations are
future milestones.

Each refresh publishes once. While it runs, readers and synchronous
consumers see the last complete output. A new operator has no rows until
its first publication. After a redefinition, the old output stays visible
until the complete replacement is ready.

### Computing a refresh

1. When the operator is new, its plan changes, or its inputs change, it
   becomes due for a refresh. At most one run per operator is outstanding.
   Run starts are spaced by at least `every_ms` milliseconds. Changes accumulate while a
   run is waiting, computing, or awaiting publication.
2. The run pins input epoch E and the operator generation active at E. The
   generation identifies its definition and effective input bindings. For
   the same generation, let A be the input epoch used by the last
   published refresh. Storage identifies input changes in (A, E], and the
   run finds the windows they affect. For a new generation the run
   rebuilds the full result, including retractions of obsolete rows.
3. The run evaluates affected windows in batches on a separate pool with
   its own Python workers. The engine setting `batch_rows` sizes Python
   jobs. A sequential operator works oldest first and carries its computed
   predecessor state across batch boundaries. Independent windows can run
   in any order.
4. The run stages window replacements privately. A durable manifest records
   its generation, E, completed work, and any state needed to resume a
   sequential run. After a crash, recovery can resume from the last
   checkpoint. Storage retains files referenced by that manifest.
5. Once the result is complete, its manifest joins the queue for
   publication. When admitted, the engine appends one retryable request
   referencing the manifest. The applying epoch checks the
   generation. A superseded run is discarded. For an active run, the
   epoch applies the replacements to the candidate, recomputes synchronous
   consumers from the differences, and commits the results and refresh
   metadata together. The log records the request identity so recovery
   can recognize a publication that already committed.

The published output equals a full evaluation against the inputs visible at
E. Inputs that change after E are picked up by the next refresh. A refresh
whose inputs stayed unchanged after E has no further work until another
relevant change. Background computation leaves epoch workers available,
but the publishing epoch can be long when the changed output affects many
synchronous consumers.

### Admission under load

Live writes and background refreshes compete for memory, CPU, and disk.
The engine can defer a refresh at two points while its last publication
continues to serve. This applies Welsh and Culler's idea of controlling
admission at the stage where requests compete and measuring latency from
arrival through service. [Adaptive Overload Control for Busy Internet
Servers, §§3.2–3.3](https://www.usenix.org/legacy/event/usits03/tech/full_papers/welsh/welsh_html/usits.html)

- **Before decoding a batch**, the dispatcher reserves a background worker
  slot and space from one byte budget shared by all refreshes. This budget
  comes out of the engine's memory allowance. Size the reservation for
  decoded inputs, Arrow and IPC buffers, and worker memory retained through
  execution and staging. Release capacity as the buffers are freed. A run
  waiting for capacity holds neither a worker nor a partially prepared
  batch. If a batch exceeds its reservation, retry with fewer whole windows.
  Enforce the worker memory limit even when a Python function allocates
  more than estimated. If a single window exceeds the full per-job allowance,
  record a resource error and keep serving the last publication. Retry when
  that window's inputs, operator generation, or memory allowance change.
- **Before appending a publication request**, the engine chooses the oldest
  ready manifest. Waiting manifests stay on disk and release their workers.
  Across the engine, at most one refresh publication request may be in the
  log awaiting application. Its slot is released when an epoch commits
  that request or records it as superseded. On restart, the unapplied log
  determines whether the slot is occupied. Live writes continue to append
  in log order. A burst of completed refreshes therefore puts at most one
  refresh ahead of a newly accepted write.

One publication can still require a long epoch. For example, changing one
model row can invalidate a year of synchronous scores. Once its request
enters the log, later writes wait for that epoch. Version 0.2 accepts this
cost to publish the refreshed result and its synchronous consequences together.

Start with fixed worker, byte, and publication limits. Use the mixed-load
measurements below to decide whether admission needs to adapt to live latency.

### What a reader sees

A query identifies the published generation and input epoch of each cached
output it reads or depends on, as of the query's snapshot. This also lets
a reader see when a previous generation is still serving during a rebuild.

`status` additionally reports the active run's target generation, pinned
input epoch, and number of windows completed out of those discovered.
A checkpoint advances this progress. Only the publication changes the
visible output and change feed.

If a cached run fails, its last publication continues to serve. The error
and the epoch since which maintenance has failed are reported by `status`
and with queries on the operator and its downstream streams. Transient
failures are retried on a later run.

### Example: a model that retrains

A trainer reads a 30-day rolling window and writes model parameters. A
scorer reads the latest parameters through an as-of input and scores each
reading. The trainer is `cached` with `every_ms` set to 86,400,000. The scorer uses
the last published parameters while training runs.

When a new model is published, the engine recomputes every scored window
that reads it, including historical scores if a correction changes an older
model. This work runs in the publication epoch. The epoch that originally
published a score remains available to readers who need the earlier value.

## Milestones

1. **Rayon inside an epoch.** Operators as scoped tasks, window
   preparation as parallel iterators, results merged in key order. The existing tests pass
   with completion order randomized. In a diamond-shaped DAG, change a
   source feeding both branches and compare the joined output and ordered
   feed with serial evaluation, whichever branch finishes first.
2. **Status of the epoch in progress**, and long epochs evaluated in
   batches with staged results.
3. **Measure an epoch at the target**: a thousand operators, one window
   each. Then jobs that span operators, if the measurement calls for them.
4. **Atomic cached refresh.** Add the plan field, background workers,
   changed-range discovery, private staging, and a single publication per
   refresh. Check first publication, ordinary corrections, and redefinition
   against full evaluation at the pinned input epoch. During a multi-batch
   refresh, verify that queries and the feed see the replacement only at
   publication and that synchronous consumers update in the same epoch.
   Enforce shared admission limits during batch preparation and before log
   append. Exercise simultaneous refreshes and an oversized single window.
5. **Recovery and status.** Checkpoint staged work, expose progress and
   failure, and test crashes during computation and on either side of
   publication. Activate a new generation with an old request pending and
   verify that the old request cannot overwrite its results.

## Mixed-load acceptance

Replay the same live writes at the target rate of 1,000 readings/s in
three runs. First measure foreground alone. Then add a history rebuild
and measure foreground latency while the rebuild computes and stages.
Finally, publish one changed model row with a long history of synchronous
scores and measure the resulting epoch separately. Continue each run until
the refresh and all queued live writes have published, where applicable.

Record live write acceptance-to-publication p99 and sample the age of the
oldest accepted, unpublished write even while an epoch is running. Record
how long each due refresh has waited since its first unserved input change,
time spent waiting for batch capacity, compute and staging time, ready
manifest wait, and synchronous consumer time in the publication epoch.
Track peak resident bytes across engine and workers and peak reserved batch
bytes. These measurements distinguish resource contention during a rebuild
from the cost of applying its result and reveal a refresh that never gets
a turn.

Compare foreground latency during background computation with the baseline
and the [storage design's steady-state targets](storage-0.2.md#acceptance).
Report the longest live-write wait during the expensive publication as well
as the run-wide p99. Verify refresh completion under sustained ingest,
budget enforcement, and at most one unapplied refresh request across a
burst of ready manifests. Use these runs to choose initial worker counts,
byte allowances, and `batch_rows`.

### Initial mixed-load result

Three 18-second repetitions per case on Linux and DuckDB used a release
build, 1,000 live readings/s, 200,000 training rows, and 40,000 historical
scoring windows. The p99 time from ingest call to publication was 56 ms
at baseline, 58 ms during a run with a background refit that reproduced
the model, and 646 ms in the run with a changed model. Writes overlapping
the changed model's applying epoch took up to 793 ms. The median applying
epoch took 770 ms, of which 678 ms was synchronous scorer work and 37 ms
was commit time. Peak sampled process-tree RSS was 221 MiB in the baseline,
936 MiB with a background refit, and 1,113 MiB with a changed model.
[Benchmark and reproduction instructions](../../benchmarks/README.md#cached-refresh-under-live-load)

### Scorer profile

Three further repetitions per worker count profiled the same 40,000-window
publication during nine seconds of live load per run. At four native
workers, the median scorer took 959 ms. The median executor call took
684 ms, including 297 ms of native request preparation, 200 ms of worker
I/O and validation, 101 ms of cold startup, and 17 ms inside the scoring
function. Window discovery took 11 ms, input preparation 126 ms, and output
application and the scorer's diff 108 ms.

The median applying epoch was 1,077 ms with four workers and 777 ms with
one. These runs used cold workers and grouped repetitions by worker count.
The native request preparation path builds full window context as JSON,
then discards the row fields that travel in Arrow.
