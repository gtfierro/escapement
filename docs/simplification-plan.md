# Escapement simplification plan

## How a write works today

Escapement stores timestamped readings and maintains derived streams computed by Python functions. A **template** defines a calculation and its windows. An **instance** applies that template to a particular group, such as Tank A, and owns the resulting streams. A **binding** tells the instance which input stream to read over which time span. Instances form a dependency graph because one instance can read another's output.

A **window** is one unit of calculation, such as the 09:00–09:01 mean for Tank A. A **run** is one message to a Python worker and can carry several windows. An **epoch** is one published database state. Window times come from the readings. Epoch numbers come from the order in which the engine commits. A reading measured at 09:00 can first appear in epoch 3, long after the engine has seen newer measurements. [Data and plans](model.md) · [Windows](windows.md)

Take Tank A with readings of 20 and 22 in its 09:00 window. At epoch 2, its mean is 21 and its alarm is 0. The alarm reads the mean and triggers only above 25. Now a late reading of 33 arrives for that same window.

1. **Admission** appends the write to a durable queue in the database and returns a receipt. The write is now recoverable. Readers continue to see epoch 2.
2. **The epoch driver** takes the write from the queue and builds a private candidate for epoch 3. It finds the windows that read the changed time, fetches their inputs, and calls Python. The 09:00 mean changes from 21 to 25. That change dirties the alarm's window. The alarm evaluates to 0 again, so there is no alarm change to write or propagate.
3. **Publication** commits the source reading, the new mean, and the record of which requests epoch 3 applied in a single database transaction. A new snapshot sees 25. A snapshot pinned at epoch 2 still sees 21. [Execution](execution.md) · [Publication](storage.md#publication)

This is where DBSP fits. The mean hands its output change to the alarm, which emits a change only if its own result differs. DBSP formalizes this composition. For a mean expressed in incremental primitives, a late reading can update a running sum and count directly. With an arbitrary Python function, Escapement uses the window as the unit it can rerun and compare. The proposals below target the work around that computation. [DBSP paper, sections 3 and 4](https://mihaibudiu.github.io/work/budiu-vldb25.pdf#page=5)

## 1. Storage on DuckDB and PostgreSQL

### What happens today

DuckDB and PostgreSQL implement the same Rust `Store` contract. They use the same logical tables. `readings` holds the current value at each stream and timestamp. `history` holds older versions. When the tank mean changes, the backend moves 21 into `history` with `until = 3` and inserts 25 into `readings` with `since = 3`. The transaction also advances the published epoch and marks the queued requests applied. The plan tables have their own versions, so a snapshot can also see which calculation and bindings were active at its epoch. [Storage tables and versions](storage.md#tables) · [Store contract](../crates/escapement/src/series/store.rs#L189)

There is already shared code for producing the plan diff, validating publication inputs, and building common queries. Each adapter still does much of the work of turning those decisions into a transaction. Two examples show where the split is today.

- **Plan changes.** Suppose a probe's binding moves from Tank A to Tank B starting Monday. Shared code identifies which versioned plan rows end and which begin. Each adapter then prepares the database keys to close the old rows, verifies that each closure matched one active row, and inserts the replacements. Each also performs conversions such as resolving the binding's stream name to its integer ID. DuckDB uses an appender for new plan rows. PostgreSQL uses prepared inserts. [DuckDB plan writes](../crates/escapement/src/store/duck.rs#L825) · [PostgreSQL plan writes](../crates/escapement/src/store/pg.rs#L747)
- **Request publication.** Each adapter reads the accepted and applied positions of the queue, checks the requested publication boundary, advances the published epoch, clears the payloads of newly applied requests, checks that it cleared the expected number, and writes the epoch record. Both use shared helpers for parts of the validation and encoding. Both still spell out the sequence and its checks. [DuckDB request publication](../crates/escapement/src/store/duck.rs#L641) · [PostgreSQL request publication](../crates/escapement/src/store/pg.rs#L1063)

### Proposed simplification

Start with plan changes. Have the shared store code prepare the final row values and closure keys from the diff. Each adapter would bind and execute those operations using its own driver. Apply the same approach to maintenance records and request publication wherever there is a whole duplicated decision to move. For example, the shared code could decide how many request payloads must be cleared and build the epoch record from the same validated request range.

The reduction is one implementation of each policy, with separate implementations of database I/O. Measure the net reduction across all three files after the first extraction. Use the existing store contract and crash tests to check both transactions. If deployments can use a single database, retiring the other adapter would remove much more code and reduce the set of supported deployments.

## 2. How Python runs are shared

### What happens today

Suppose one request changes a reading in Tank A and one in Tank B. Both tanks use the same `tank_mean` template, and their means can be computed independently. The scheduler normally groups instances of the same template and dependency depth, then waits until their upstream groups have finished. Within the group, it prepares each instance's dirty windows and fetches their inputs. An instance whose initial work fits in one run can hand that run back to the scheduler. An instance with several runs proceeds on its own. [Scheduler grouping](../crates/escapement/src/repair/schedule.rs#L78) · [Instance preparation](../crates/escapement/src/repair/instance.rs#L1122)

If A and B both fit, the scheduler can combine their windows and Arrow inputs and send one message to a worker. In per-window mode, Python still calls the function for each window. In vectorized mode, it can call the function once for the combined run. The scheduler splits the returned rows and outcomes by instance so each mean goes to the right stream. If a crash or timeout prevents the worker from returning an outcome for either tank, the executor can split the run and retry its halves to identify the failing instance. A normally completed run can report a failure for one tank directly. [Run packing and result handling](../crates/escapement/src/repair/schedule.rs#L249) · [Python modes](python.md#vectorized-mode) · [Failure isolation](../crates/escapement/src/exec/isolate.rs)

### Proposed simplification

Schedule A and B as individual ready tasks. Each task builds batches of its own windows, sends them to Python, and receives its own results. A and B can run in parallel on separate workers. With one instance per run, the scheduler can drop template-depth groups, packing across instances, splitting outcomes back apart, and recursive isolation of a failed shared run. The tradeoff is more messages to Python for workloads with many small instances, and potentially more vectorized calls. Use the existing `share_runs` comparison in `make bench-repair` to measure the tradeoff before removing the shared path. [Repair benchmark](../crates/escapement/src/bin/repair_bench.rs#L827)

## 3. How background refreshes work

### Why there is a separate path today

A synchronous calculation such as a tank mean runs while the driver builds the epoch that dirtied it. That works for short calculations. A model that trains over a month of readings can take long enough to hold up every write behind it. An **asynchronous** instance does its Python work on a separate refresh thread and worker pool. Live epochs continue to publish during training, and a synchronous scorer can keep using the previous model. [Asynchronous templates](freshness.md#asynchronous-templates)

Suppose the published model reflects the inputs at epoch 8. Its maintenance record holds that epoch as `reflects`. The refresh thread picks it up when epoch 10 is current and pins epoch 10. These two numbers answer different questions. Epoch 8 identifies what the visible model already incorporates. Epoch 10 identifies the inputs this attempt will read. The worker checks what changed between those two states to decide which windows to run. If the model definition changed, it can recompute the whole instance. [Maintenance records](freshness.md#maintenance-records) · [Refresh implementation](../crates/escapement/src/repair/refresh.rs#L39)

### What the worker saves today

Say those dirty windows take three Python runs. As each run succeeds, the worker applies its output to a private candidate and also commits a checkpoint in the database. The checkpoint has two parts.

- **`staging`** holds one record per in-progress or completed refresh. It records the pinned epoch, definition digest, how far through the window anchors the worker has finished, and the output times the refresh will replace.
- **`staged`** holds the output rows produced so far. The replacement region matters even when the output is empty. For example, deleting the last reading in a window can mean removing a previously published output.

In both SQL backends, a staging transaction validates that progress and the replacement region only grow, checks the output rows, and saves the rows together with their progress. Those private rows are separate from `readings` and `history`, so live snapshots still see the epoch-8 model. The worker makes a final staging write that marks the result complete after the last run. Retention keeps the pinned epoch available while a refresh is running and while it has a staging record, so the epoch is still available when the driver needs to apply the result. [Checkpoint writes](../crates/escapement/src/repair/instance.rs#L1383) · [Progress validation](../crates/escapement/src/series/maintenance.rs#L279) · [Retention pins](../crates/escapement/src/lib.rs#L354)

### How the completed model becomes visible today

The worker submits a small `Refresh::Apply` request through the same durable queue as regular writes. The large result stays in the staging tables. The epoch driver takes the refresh request on its own and checks whether the result still applies to the current plan and maintenance state. It installs the staged rows into a candidate and evaluates the affected synchronous readers, such as the scorer, using that candidate. Publication commits the model and scorer together and consumes the staged result. A newly failing synchronous reader can reject the refresh, in which case the previous outputs stay visible. If relevant inputs changed while training ran, the installed model may still be behind, with `reflects = 10`. [Install path](../crates/escapement/src/repair/refresh.rs#L228) · [Rejected refreshes](freshness.md#rejected-refreshes)

### What happens on restart today

| Where the engine stopped | Current recovery |
| --- | --- |
| After run 1, with epoch 10 still current and the same definition | Reload the staged output, rebuild that part of the private candidate, and skip the finished anchors when running the remaining windows. |
| After run 1, with the latest epoch now 12 | The next attempt pins epoch 12. The epoch-10 checkpoint no longer matches that pin. Discard it and compute from the model's published cut at epoch 8 to epoch 12. |
| After marking the result complete, before admission | When the epoch and definition still match, the refresh path can submit the saved result without calling Python again. |
| After admission, before publication commits | The log still contains the apply request and the database still holds its result. Retry the publication epoch. That may rerun the scorer. The model calculation is already complete. |

The checkpoint feature saves work on an interrupted calculation when the next attempt can use the same pin and definition. That is a narrower case than recovering a completed, admitted result. [Resume decision](../crates/escapement/src/repair/refresh.rs#L106) · [Tests for interrupted computation](../crates/escapement/tests/repair/backends.rs#L276) · [Tests for interrupted publication](../crates/escapement/tests/engine/refresh.rs#L207)

### Proposed simplification

Remove recovery **inside** the Python calculation. In the three-run example, the worker processes all three runs using its private candidate. At the end it saves the complete replacement in one transaction and queues it for publication. The final result carries the pinned epoch, definition, replacement region, and rows. The driver can recover that result through the log if publication is interrupted. A completed result that has yet to enter the log can be reused if it still applies.

This removes the progress cursor, the staging transaction after each run, the checks that one checkpoint extends the last, and the startup branch that rebuilds the candidate from partial output and skips finished windows. A crash halfway through at epoch 10 would now repeat work even if epoch 10 is still current. When live writes have already advanced to epoch 12, both designs start a new attempt at epoch 12.

Test interruption both during calculation and after the completed result is saved. Preserve completed results referenced by accepted requests during the rollout. Measure peak memory and live-write latency for a large result, since writing one completed replacement moves storage work to the end of the computation.
