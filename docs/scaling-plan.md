# Scaling plan: a change log, sorted readings, and cursors

On December 8, a plan change at Eichler stalled ingest until the server was killed. The change replaced 30,079 cleaner instances with new ones. Activating it retired their 1.57 billion output readings in one epoch, so the epoch ran out of memory and the five Niagara writes queued behind it never published. Live ingest had already been falling behind since December 6.

Both problems have one cause: an epoch that writes a reading also computes every derived value that follows from it. The cost of a write then depends on the plan and on the readings stored, not on the write.

This plan takes derived work out of the write and rests the engine on three ideas. It replaces the earlier seven-step plan, which is kept in `scaling-plan.previous.md`.

## Progress

| Step | Branch | Result |
|---|---|---|
| 1. Remove the change feed, add backup | `scaling/step-1-feed-backup` | Done. Acquirium's side is PR #161 |
| 2. Batch, in today's engine | `scaling/step-2-batch` | Done. 300 dirty cleaners: 0.19 s, from 2.85 s; fixed cost 0.14 s, from 0.48 s; 2 store queries and 2 worker messages, from 601 and 300. Outputs identical on Eichler |
| 3. The evaluator | `scaling/step-3` | 3a to 3c done: set-based plan writes (activation publication 1.55 s, from 38.65 s), `changed_since`, `Changes::rebase`, the stream index, layout 9; the evaluator's live passes, with sources visible in 0.12 s and derived values at `G` in 0.39 s for 300 cleaner inputs (step 2: 0.33 s), outputs identical on Eichler. 3d done: build passes beside live passes; redefining the 30,079 cleaners activates in 3.77 s (publication 1.18 s) and builds at about 43,000 output rows/s with writes reaching `G` in 0.13 to 0.32 s during the build; a live pass costs the same with 30,000 building records. 3e done: a randomized test of the laws while live passes commit under a build pass (it found a reconcile bug); every pass charged to `pass_rows` (500,000 by default, in Rust and Python), live passes ending early and a correction of 2.5 million readings on Eichler going to building in 26 build passes, with write-to-G and build throughput as in 3d. 3f done: the Python and Acquirium-facing API of the design's section 9 (`snapshot(after=receipt, built=True)` waits for builds, `status()["evaluating"]`, `describe`'s `activating` reason), a source epoch capped at `pass_rows / 8` keys (on Eichler it makes the 2.5-million-reading correction slower: `G` 55.7 s behind its first request against 5.5 s, since the driver publishes the 63 small epochs back to back before any live pass commits; reverted in 3g; see the design's 3f findings and Decision 5), the close tests' races fixed (0 failures in 50 runs), and the book rewritten around passes and builds. 3g done: the evaluator commits between the driver's source epochs, builds keep a turn under steady writes, readers build right behind their inputs, build runs bounded in windows, activation of 270,000 instances in 10.9 s (from 268 s) and their builds in 149 s (from 26 min), live turns reserve what they count. The checks on Eichler passed except two (the design's 3g results), both fixed after 3g: the streams are kept in memory and looked up, so a one-reading epoch costs 0.10 s to visible and 0.27 s to `G` with 300,000 instances against 0.09 s and 0.25 s with 30,000 (from 0.18 s and 0.44 s); and the budget bounds reads only (Decision 8), so the live passes of a bulk import onto 300 inputs read at most 475,000 rows and hold about as many differences, with RSS at most 18.2 GiB. Step 3 is done |
| 4. Change log and sorted readings | `scaling/step-4` | [Layout 10 integration](layout-10/integration.md) includes DuckDB directory stores, immutable Parquet swaps, retention, retirement, backup and repack. [Consumer and replay checks](layout-10/closeout-2026-12-14.md) are under way. PostgreSQL deferred |
| 5. Build throughput | `scaling/step-5` | Parallel runs, a separate build worker pool, and two independent build passes in flight. The full replay built all instances in 3 h 43 min at eight build workers. Sustained cleaner utilization was 67.1%, below the 90% target. |

Step 5 follows Step 3. The layout 10 work starts from Step 5 and includes the storage experiments from the separate Step 4 design branch.

## The three ideas

| Idea | Borrowed from | What Escapement has today |
|---|---|---|
| **Sorted readings.** `readings` is written sorted by week, stream and time, so DuckDB's row groups act as per-stream blocks. | Gorilla's per-series blocks; time-window compaction in Prometheus and Cassandra | `readings` in arrival order |
| **A change log.** New rows go to a small table in arrival order, each stamped with its epoch. In the background it settles into `readings`. | Log-structured merge trees; the head block in Prometheus and InfluxDB | Every write updates `readings` and `history` in place |
| **Cursors.** An instance is a function and a cursor: the epoch it has read up to. One loop brings all instances forward, behind the write. | DISTIL on BTrDB; TimescaleDB continuous aggregates | `reflects`, used for failed, backfilling and asynchronous instances |

Three names need care:

- Escapement already calls its queue of accepted requests "the log" (table `log`). This plan calls that the **request log** and the new table the **change log**.
- An **instance** is what Acquirium calls a soft sensor.
- A **cursor** here is an epoch. A **frontier** is an event time: how far a build has got. Today's code calls the frontier `Backfilling { cursor }`.

[The evaluator design](evaluator-design.md) makes step 3 concrete and is the reference for it where the two differ in detail.

```text
 writers                                              readers
    │ request                                            ▲ snapshot(epoch)
    ▼                                                    │
┌─────────────┐  epoch   ┌────────────────────────────────────────────────┐
│ request log │ ───────► │ change log   recent rows, arrival order, stamped │
└─────────────┘  driver  │     │ settles when the log is over its size      │
                         │     ▼                                            │
                         │ readings     sorted by week, stream, time        │
                         │ history      replaced and deleted versions       │
                         └────────────────────────────────────────────────┘
                              │ what changed            ▲ changed outputs,
                              │ after the cursor        │ committed as an
                              ▼                         │ ordinary epoch
                         ┌──────────────────────────────────┐
                         │ evaluator: one loop, all cursors, │
                         │ its own Python worker pool        │
                         └──────────────────────────────────┘
```

The epoch driver never runs a function. The evaluator never blocks a write.

## What the measurements showed

Raw results and scripts for the December 10 runs are in `/home/gabe/data/escapement-exp-2026-12-10/`: the engine profile in `findings.md`, the layout experiment in `layout/results.md`.

### At the incident

Escapement 0.4.5 with Acquirium's production setting of `workers=2`, on one 16-core machine, against a copy of the pre-recovery backup: 3.2 billion readings, 30,079 instances, published epoch 18353.

| Case | Result |
|---|---|
| One-reading write, nothing else running | 0.7 s per epoch |
| Activating the unchanged plan again | 6.1 s |
| Redefining the 30,079 cleaners, no readings moved | 41 s, 24 GiB resident |
| Backfill of the redefined cleaners | 39,000 output rows/s, about 11 hours in total |
| Live writes during that backfill | median 8.7 s, max 12.1 s |
| Instances evaluated under live load from December 6 | about 20 per second |

### Engine profile, December 10

The same engine with timing spans added, running the real cleaner functions on a copy of the backup.

**A live epoch** that writes one reading to each of N cleaner inputs:

| N dirty cleaners | 0 | 1 | 20 | 300 |
|---|---|---|---|---|
| Write to visible | 0.58 s | 0.70 s | 0.87 s | 3.35 s |

- **Fixed cost, 0.57 s per epoch.** Loading the 30,079-instance plan (164 ms), copying it (90 ms), walking every instance (75 ms), and freeing the copies. While 30,000 instances were backfilling, plan comparisons added 1.19 s to every epoch.
- **Per dirty cleaner, two queries are 88% of the time.** One reads its inputs and one reads its stored output for comparison, about 16 ms each. The function itself is 1.6 ms.
- **A batched prototype** read all dirty windows with one query per template and sent each worker one message. For 300 cleaners it took 0.48 s against the engine's 2.78 s, with identical outputs.
- **Estimated ceiling with batching:** about 1,100 instances/s at two workers, against 109/s measured and about 20/s in production.

**Backfill** of the redefined cleaners:

- 47,700 output rows/s, about one instance per second, 9 to 10 hours in total.
- **Python is the limit, not SQL.** The function uses 51% of the two workers' capacity. The workers are idle 42% of the time, waiting on serial work: 2.3 s of each 9.3 s step is plan loading, plan comparison, an extent query and publication. SQL is about 10%.
- The whole rebuild is about 9.5 CPU-hours of function calls. That is a floor of about 4.7 hours at two workers and an estimated 1.5 to 2 hours at eight, whatever the engine does.
- Eight workers gave 64,300 rows/s today, 1.35 times more. Every query got 3 to 4 times slower under contention.
- The activation epoch took 35 s, of which 28 s was publication of the plan rows and 30,079 records.
- Live writes during the backfill took a median of 11.8 s to become visible, against 0.86 s outside it.

The earlier profile's "Python is about 9%" counted only the engine process. It is wrong.

### Layout experiment, December 10

All 3.2 billion readings were rewritten sorted by week, stream and time, with the most recent six hours of writes (75 million rows) held in a separate table as a change log. DuckDB 2.0.0, 12 threads, 40 GB memory limit. Every read returned the same rows as the backup. Times are warm medians.

| Read | Backup as it is | Sorted + change log |
|---|---|---|
| 300 streams, last day, one query | 41 ms | 32 ms |
| 300 streams, last day, one query per stream | 4.7 s | 4.2 s |
| Typical stream (41,000 rows), full life | 31 ms | 18 ms |
| Largest stream (10.2 million rows), full life | 125 ms | 104 ms |
| One week of every instance's input | 52–60 million rows/s | 93–96 million rows/s |
| What changed since one epoch back | 16 ms | 1 ms |
| Newest reading of each of 300 streams | 510 ms | 62 ms |
| Newest 1,000 readings of each of 300 streams | 5.8 s | 1.0 s |
| Count, first and last time for 20 streams | 1.0 s | 0.12 s |

What this says:

- **The cost is in the number of queries.** DuckDB checks every row group's statistics on every query. With about 30,000 row groups, a query costs 5–16 ms before it reads a row.
- **Sorting is a modest gain for range reads and a large one for newest-first reads.**
- **Sorting is cheap.** The full rewrite took under two minutes. The sorted table is 23.7 GiB against 27.2 GiB.
- **Late corrections are cheap.** Updating 10 rows in an old week took 35 ms plus a 0.27 s checkpoint, with no file growth. Rewriting a whole week of 34 million rows took about 1 s. The file grew 212 MB on the first rewrite and not on later ones, and reads of that week pruned as well afterwards.
- **Keep the week prefix.** Sorting by stream and time alone is 35% smaller, but one-week reads scan 61–71% of the table.
- **A change log cannot settle by age.** Every row in the backup was written in the 4.3 days before it.
- **A large change log still works.** With 639 million rows in it, "what changed since a day back" took 450 ms.
- **Every newest-first read today pays about 0.4 s** for one `max(event_time)` query over `readings` (`bound_edges`). On the freshly written table it takes 17 ms. The likely cause is that DuckDB cannot answer `max` from statistics once rows have been deleted from a row group; that is not verified.
- **A per-stream table of counts and time ranges did not help.** It cut rows scanned but added a query, and reads were no faster.

Not measured: the sorted table in the experiment had no `since` column, the engine itself was not run on the new layout, and nothing was run on PostgreSQL. The one-query read of 300 streams left out the ASOF join the engine adds above 64 intervals, in both layouts.

## How a write happens

The tank example from [Execution](execution.md): `probe_1` and `probe_2` feed `tank_mean`, which feeds `high_alarm`. After epoch 2 the 09:00 mean is 21.0 and the alarm is 0. Then a late reading arrives: `probe_1 = 33.0` at `09:00:50`.

1. **Admission**, unchanged. The request is validated, appended to the request log, and the writer gets a receipt.
2. **The epoch driver takes a batch**, unchanged.
3. **The driver commits epoch 3 in one transaction:**
   - appends the batch's rows to the change log with `since = 3`;
   - writes the `epochs` row and marks the requests applied.
4. **Readers see it.** A snapshot at epoch 3 or later includes the late reading.
5. **The evaluator wakes**, because the published epoch is past its cursor. See the next section.
6. **Later, the change log settles** into `readings`.

A correction and a delete are rows in the change log too. A point delete marks one key. A range delete names a stream and a time range.

What the commit no longer does:

- It does not look up the keys it writes. Today each epoch finds the rows it replaces and moves them to `history`.
- It does not load the plan, visit instances, compare plans or run Python.

So a write costs what it writes.

### Reading

A read at epoch `E` takes, for each key, the newest version stamped at or before `E`:

```text
change log   rows with since <= E
readings     rows with since <= E
history      rows with since <= E < until
                    │
                    ▼
      newest since per key wins;
      if it is a delete, the key is absent
```

This is today's rule from [Storage](storage.md#queries-on-versions) with one more place to look.

### Settling

When the change log is over its size limit, a background thread moves rows from it into `readings`, in one transaction on its own connection:

1. A row in `readings` that a change-log row replaces or deletes moves to `history`, with `until` set to the replacing row's `since`.
2. The newest version of each key is inserted into `readings`, with its `since`, sorted by week, stream and time. If the change log holds older versions of the same key, they go to `history`.
3. Those rows leave the change log.

A week that has collected several sorted batches is rewritten as one.

Where the 09:00 mean lives as the example continues (epoch 4 is the evaluator's commit, below):

```text
                 change log         readings           history
after epoch 2                       21.0 (since 2)
after epoch 4    25.0 (since 4)     21.0 (since 2)
after settling                      25.0 (since 4)     21.0 (since 2, until 4)

A read at epoch 3 returns 21.0 wherever the versions live.
A read at epoch 4 or later returns 25.0.
```

Two rules:

- **Settling changes where a version lives, never what a read returns.** It needs no epoch and readers never wait for it.
- **A row settles only after the evaluator's shared cursor has passed it.** The evaluator therefore finds new changes in the change log. A building instance never holds settling back; it reads `readings` by event time.

## How cursors work

The evaluator has one cursor `G`, an epoch. Every instance without a maintenance record shares it.

**Invariant:** at every published epoch, the output of an instance without a record equals its function applied to the source readings as of `G`.

So all such outputs agree with each other. They trail the sources by the time one pass takes.

### One pass

The evaluator repeats this whenever the driver has published a source epoch after `G`. It does not wake on its own commits.

1. **Pick a read point** `H`: the newest published epoch, or an earlier one if the work since `G` exceeds the pass's budget.
2. **Ask the change log what changed** on source streams, for `G < since <= H`: which streams, at which times. One query. If a plan was activated in that range, the changed plan rows are part of the answer.
3. **Find the instances that read those streams**, from an index of stream to instances. No other instance is touched.
4. **Run them in dependency order.** Sources are read at `H`. Derived inputs are read at the latest published epoch, since only the evaluator writes them. For each template in turn:
   - apply the dirty rule, unchanged, to get dirty windows, and check existence;
   - read the inputs of all its dirty windows with one query, and their stored outputs with another;
   - evaluate in the worker pool, several instances per worker message;
   - compare with the stored outputs and keep the differences;
   - pass those differences to the instances that read them, later in the same pass.
5. **Commit.** All differences commit as one ordinary epoch, serialized with the driver's: rows in the change log, record changes and `G = H`, in one transaction. If a plan activation published after `H`, results are dropped only for instances it removed; the rest stand, because their readers in the same pass consumed them. If nothing differs, the epoch still commits, to store `G`.

A change travels the whole graph within the pass that picks it up. The pass's budget caps the rows it reads at every level. The differences waiting to commit are reported, not capped: a cleaner writes about as many rows as it reads, and no function on Eichler writes more, so a pass holds about twice the budget (the design's Decision 8).

A crash loses at most one pass. The next pass starts from the stored `G` and computes the same results.

### The tank example

```text
            epoch 2          epoch 3                    epoch 4
            ───────          ───────                    ───────
sources                      probe_1 09:00:50 = 33
                                   │
one pass                           ├─ tank_mean reruns 09:00:  21.0 -> 25.0 ─┐
(G = 2, H = 3)                     │                                         │
                                   └─ high_alarm reruns 09:00 on 25.0:       │
                                      0, same as stored, nothing to write    │
                                                                             ▼
commit                                                         mean 09:00 = 25.0, G = 3
```

- **Epoch 3** is the late reading. The mean and the alarm are unchanged in this epoch.
- **The pass** finds `probe_1` changed at `09:00:50`. That dirties `tank_mean`'s 09:00 window, which returns 25.0 against a stored 21.0. The new mean dirties `high_alarm`'s 09:00 window in the same pass. It returns 0, the same as stored. This is early cutoff, as today.
- **Epoch 4** commits the new mean and moves `G` to 3.

### Knowing when derived values are in

`G` is the answer. `snapshot(after=receipt)` waits until `G` reaches the epoch that applied the receipt, so a caller that writes and then reads a derived value sees it with no change. `derived=False` returns the applying epoch, as today. `snapshot.evaluated` gives `G` at a snapshot. `describe` reports, as today, which streams are behind and why, with the frontier.

### Instances that are behind

An instance has a maintenance record while it is failed, building, or held behind one that is. The record splits the instance's output at a frontier:

```text
event time ───────────────────────────────────────────────►
 ████████████████████████████ │ ░░░░░░░░░░░░░░░░░░░░░░░░░
 built: the current definition │ not built: `definition` applied
 on inputs as of `cursor`      │ to inputs as of `reflects`
                            frontier
```

```text
Maintenance { definition, reflects, frontier, error }
```

- `definition` and `reflects` are today's fields. `frontier` is the first anchor not built.
- The built side always reflects `G`: every live pass applies the changes behind every frontier, or moves the frontier back to them. So the record needs no cursor of its own, and moving `G` changes no record.
- Changes beyond the frontier are skipped for this instance. The build picks them up when it gets there.
- **One rule covers every way of falling behind:** work that cannot be done now moves the frontier back to the first window not done. New, redefined, too large, failed and held are all a frontier somewhere.

### Failures

- A failing instance's frontier moves back to its first failed window. The windows before it publish; the failed window and everything after it keep their stored output. Today a failure discards the instance's whole epoch.
- A failure during a build keeps the frontier, and the built side keeps getting live work.
- It retries under today's rules: an input to a failed window changes, a plan activation changes it, or `retry()` is called.
- A record whose `reflects` is older than the retention point rebuilds from the start.

### Holds

**An instance is built only as far as everything it reads is built.** An instance that reads a failed or building instance gets a record of its own. Its frontier is capped at the first of its own windows that would read the input's stale side, so a reader with a two-day lookback stays two days behind. Before the cap it keeps updating. `describe` reports it as `held`.

This is today's rule. It means an instance never computes from an input that is part old and part new.

### What already exists

- The dirty rule, existence, runs, comparison, early cutoff and dependency order within a pass.
- Maintenance records, holds, and a build position per instance (`Backfilling { cursor }`) that survives a restart.
- The asynchronous refresher: it pins an epoch, evaluates off the driver, and drops its result if the definition changed before install.
- A worker run that carries several instances. The engine sends one at a time.

The plan moves this work off the driver, batches its reads, and makes building the one path for all large work.

## Out-of-order readings

A reading is out of order when its event time is earlier than readings already stored. The late `probe_1` reading is one. Nothing in the design treats it specially:

- **Writing.** The change log is in arrival order, so an old event time is just another row. The commit costs the same as for a new reading.
- **Reading.** A read lays the change log over `readings`, so the row is visible at once.
- **Settling.** The row joins its own week in `readings`. A week that collects several late batches is rewritten sorted, about 1 s for a full week at Eichler.
- **Instances.** The row appears in "what changed after the cursor" with its event time. The dirty rule turns that time into the windows that read it, however old. Only those windows rerun, and early cutoff stops the change where outputs stop differing.
- **Past reads.** The row carries the epoch that wrote it. A read pinned before that epoch does not see it.

```text
event time ─────────────────────────────────────────────────────────►
readings    [ week 14 ][ week 15 ][ week 16 ]      ...     [ week 49 ]
                 ▲
change log       ●  late reading for week 14, since = E   ● ● ●  new readings
                 │
                 └── read now: laid over week 14
                     when settled: joins week 14, keeping since = E
                     read pinned before E: hidden
```

A correction replaces a value at a key that already exists. It follows the same path, and the value it replaces moves to `history` when the correction settles.

For an instance that is building, a late reading behind its frontier is applied in the next pass. One beyond its frontier waits for the build.

## Building

Building is the one path for work too large for a pass. It always starts at the oldest affected time and rolls forward.

An instance gets a frontier when:

- it is new, or its definition changed: the frontier starts at the beginning of its inputs;
- its bindings changed over a span too large for a pass: the frontier starts at the beginning of the span. A small rebind is ordinary live work;
- its work in a pass exceeds the budget, as after a bulk import of old readings or a long range delete: the frontier starts at its earliest dirty window;
- something it reads has a frontier: it is held behind it.

Live work and building each commit in their own passes. Step 5 gives
builds separate workers and can overlap two independent build passes.

A build pass:

1. takes building instances in dependency order, inputs before their readers, until the budget is full;
2. moves each frontier forward by a slice sized from the rows actually there;
3. applies the dirty rule from the record's `definition` and `reflects` to the windows in the slice. A new or redefined instance evaluates every window. A held or oversized one evaluates only windows whose inputs changed;
4. compares with stored output and commits the differences with the new frontiers.

```text
event time ──────────────────────────────────────────────►
 week 1    week 2    week 3  │  week 4    week 5   ...  now
 ████████  ████████  ███████ │  ░░░░░░░░  ░░░░░░░░
          built              ▲       not built yet
                          frontier
```

- **A redefined instance** keeps its stored output and rewrites only values that differ. Before the frontier it holds new values; after it, values from the old definition.
- **A removed instance's** output streams are ended without moving readings. In step 3 a read rule hides them: a derived stream is readable at an epoch only while the plan at that epoch outputs it. Step 4 makes it one row: `streams` gains `since` and `until`, retention reclaims the readings, and a re-added name gets a new id. Until then a re-added name shows its old readings and builds over them, like a redefinition.
- **An instance that reads its own output** builds the same way, each slice starting from the previous slice's published output. A change behind its frontier moves the frontier back to that time, because every later output may depend on it.
- **A crash** resumes at the stored frontier.
- **Activating a plan computes nothing.** It writes plan rows set-based and ends removed instances' records. The evaluator finds new and changed instances in its next pass.
- **Activating the previous plan again** is another redefinition. The instance builds again from the start and rewrites what differs.

What readers see during a build:

- A building instance's newest values come last. Its live values stop updating until the frontier reaches them, and so do those of everything held behind it.
- At Eichler, redefining the cleaners means hours of that, bounded below by the Python time: about 4.7 hours at two workers.
- `describe` reports `backfilling` or `held` with the frontier, so a reader knows how far a stream is built.

The December 8 change under this design: one epoch writes the plan rows and ends 30,079 streams, the five Niagara writes commit behind it, and the evaluator builds the new cleaners week by week while writes continue.

## Past reads and retention

Every version keeps its stamp in the change log, in `readings` and in `history`. `snapshot(epoch)` works as today for any epoch at or after the retention point.

Retention deletes two things, in the background and in bounded batches:

- `history` rows whose `until` is at or before the retention point;
- rows of streams that ended at or before it.

The retention window defaults to 30 days and is a setting. Today nothing is pruned unless `history_epochs` is set, and that option counts epochs; the window is a duration, mapped to an epoch through the commit times in `epochs`.

The size of the change log has no effect on how far back a read can reach.

## What is deleted

- Derived evaluation inside an epoch. It moves to the evaluator.
- `freshness`. Every template runs behind the write, so `synchronous` and `asynchronous` are one thing.
- The refresher, refresh requests, `Rejected` records and the dedicated refresh epoch.
- `should_defer`, which decides only at activation, and the driver's alternation between live epochs and backfill steps.
- Unbounded work in one epoch: inline whole recompute, the catch-up of a held instance, and the build of an instance that reads its own output.
- The per-epoch plan load, copy, walk and comparisons.
- The change feed (`changes`), as in the earlier plan. `versions` stays.

## Steps

### 1. Remove the change feed, add backup

Unchanged from the earlier plan.

- Delete `Store::feed`, `FeedKey`, `FeedRow`, `sql::feed`, the pager, `Snapshot::changes` and its Python binding.
- Add `Engine::backup(path)`. DuckDB copies the database on its own connection. PostgreSQL uses `pg_dump`, documented.

### 2. Batch, in today's engine

No change in behaviour. This is the evaluator's read and evaluate path, built and measured first.

- One `Store::range` call per group for the inputs and stored outputs of all its dirty windows together. A group is one template at one depth of the graph; the groups that commit 552a0ee removed come back for this.
- Several instances per worker message. An instance keeps only a successful outcome from a shared message. If its function raised, or the message crashed or timed out, it runs again alone under today's rules, because a shared message's printed log covers every instance in it. Records and failure messages are then exactly as if it had never shared.
- Hold the plan behind `Arc`, cache its digest, and stop copying it per epoch. Keep each template's execution context with the plan too: every epoch that evaluated anything rebuilt it, about 0.13 s at Eichler.
- Replace the `max(event_time)` bound query on newest-first reads.
- Docs: [Execution](execution.md#parallelism).
- **Check, on the backup copy:**
  - Outputs are identical to the unbatched engine's.
  - An epoch that dirties 300 cleaners spends under 0.6 s on them, against 2.78 s.
  - The fixed cost of an epoch falls well below 0.57 s.
  - A newest-first read no longer pays 0.4 s.

### 3. The evaluator (layout 9)

On today's tables. "What changed" is one query over today's `since` and `until` columns per pass: 15 ms for one epoch and 191 ms for 1,000 on the backup. [The evaluator design](evaluator-design.md) splits this step into sub-steps 3a to 3g, each leaving the test suite passing.

- Layout 9 adds the record's `frontier`, `G` in `store_state` and in each `epochs` row, and, on PostgreSQL, indexes on `readings(since)`, `history(since)` and `history(until)`. A layout-8 store is refused; see "Upgrading" below.

- The epoch driver commits source changes only, and does not load the plan.
- The evaluator runs live passes and build passes as described: one shared cursor, records with frontiers, holds, a pass-level budget, slices sized from real row counts.
- Plan activation writes plan rows and computes nothing. Its publication took 28 s in the profile because each changed plan row was ended with its own `UPDATE`, 1.26 ms each; one `UPDATE ... FROM` a temporary table took 0.01 s for all 30,079. Plan and record writes become set-based.
- An epoch record lists only the instances that epoch changed. Today every write epoch lists every backfilling instance, about 30,000 entries at Eichler.
- Settings: the pass budget replaces `backfill_budget_rows` (500,000 by default in the Python binding). The per-instance `Limits` (`windows`, `input_rows`, `output_rows`) stay as failure limits. `workers` stays; step 5 adds a separate count for builds.
- Delete what the list above names, except the storage items.
- Docs: [Execution](execution.md) and [Failures and refreshes](freshness.md) are rewritten around passes, records with frontiers and holds. [Python](python.md) and [API](api.md) lose `freshness` and the refresh calls.
- **Check, on the backup copy:**
  - A one-reading epoch costs the same with 30,000 and 300,000 instances.
  - A synthetic load matching December 7, about one write per second each dirtying about 20 cleaners, keeps up with at least 10 times headroom.
  - Replaying the December 8 change publishes the activation in under a second, and the five Niagara writes publish right behind it.
  - Write latency stays at baseline while the cleaners build, and live derived values trail by no more than one build pass.
  - Memory stays under its limit through a bulk import of old readings onto 300 cleaner inputs.
  - A crash or a failure mid-build resumes at the frontier.
  - A chain and a diamond with one input building never publish a value computed from a part-built input.
  - The tank example gives the pass shown above.

### 4. The change log and sorted readings (layout 10)

- Add the change log. The commit appends to it and looks up no keys.
- Reads lay the change log over `readings` and `history`.
- Add the settling thread, behind the evaluator's shared cursor.
- `streams` gains `since` and `until`. Removal ends a stream. Retention reclaims ended streams and old `history` in bounded batches.
- A layout-9 store is refused; see "Upgrading" below. The experiment's sorted rewrite of Eichler's readings took under two minutes, so a store built fresh is not slowed by sorting.
- PostgreSQL: `readings` partitioned by week with an index on stream and time, and the change log indexed on `since`. The store contract cases cover it.
- The retention window, a duration with a 30-day default, replaces `history_epochs`.
- Docs: [Storage](storage.md) and [Data and plans](model.md) describe the change log, settling and stream lifetimes.
- **Check:**
  - Every read returns the same rows as layout 9 holding the same data, at current and past epochs.
  - Commit time for a write does not depend on how many keys it replaces.
  - Settling under live load does not slow commits.
  - A bulk load of a billion rows ends with the change log back under its size limit.
  - Measure the `since` column's size, the settling join, and "what changed" by stamp on the sorted table.

### 5. Build throughput

Python sets the floor: about 9.5 CPU-hours for the cleaner rebuild. The engine's job is to keep the workers busy.

- Send independent runs of one slice to the build workers concurrently.
  Apply answers in window order so a failure saves the same frontier.
  Runs that read their own output stay serial.
- Give builds a separate pool. `build_workers` defaults to `workers`, and
  the build processes start on demand. Live passes continue evaluating
  while the build workers run.
- Plan the next build while one runs. The two passes take disjoint roots
  and downstream instances and can commit in either order. Two in flight
  can hold about twice the memory of one, with a `pass_rows` read budget
  per pass.
- **Check:** during a build the workers are busy at least 90% of the time, and the cleaner rebuild finishes within a small factor of the Python floor for the worker count.

On reopen, the store shares the current plan from its last activation
through the published epoch. A build can keep the same cursor through many
build commits, and caching from the newest published epoch made each pass
reload the plan at that older cursor.

The first write after opening the store reached `G` in 4.4 s with 300,079
instances, while the first pass loaded the maintenance records. Later
writes took about 0.27 s at the median. Consider loading those records
lazily if the engine starts reopening frequently.

#### Eichler profiles

In the first two-worker replay, Python requests occupied 95.3% of the
sampled worker time during the kWh phase. The cleaner samples
below use the plan cache fix, with two live workers and DuckDB's memory
limit at 32 GiB. Each row covers a 150- or 210-second window from a
successive section of the same replay. Input density varies between
sections.

| Build workers | `pass_rows` | Python worker utilization | Windows/s |
|---|---:|---:|---:|
| 2 | 500,000 | 80.7% | 1,908 |
| 2 | 1,000,000 | 88.1% | 2,115 |
| 2 | 2,000,000 | 81.7% | 1,882 |
| 6 | 2,000,000 | 79.2% | 4,247 |
| 8 | 500,000 | 66.9% | 2,860 |
| 8 | 2,000,000 | 73.3% | 4,588 |

With two build workers and the default budget, 150 writes to inputs of
built cleaners took a median of 51 ms to become visible and 304 ms to
reach `G`. The 90th percentile to `G` was 457 ms.

The full replay used eight build workers and `pass_rows=2,000,000`, the
fastest settings in the cleaner samples. It finished in 3 h 43 min,
including the kWh readers. It rebuilt 44.2 million cleaner windows and
3.85 million kWh windows, with no failed turns and no remaining maintenance
records. Peak process RSS was 36.4 GiB.

During the kWh sample, Python requests occupied 97.5% of worker time.
The sustained cleaner phase after the write probe occupied 67.1%.
Build commits took 2.10 s at the median. Workers were idle during commits
for 16.4% of the sampled worker time. The cleaner phase after
the final kWh commit took about 3 h 30 min, roughly three times the
9.5 CPU-hour floor divided by eight.

During the full replay, 148 writes to inputs of built cleaners took a
median of 70 ms to become visible and 361 ms to reach `G`. The 90th
percentiles were 770 ms and 1.85 s respectively.

### Order

Steps 1 and 2 can ship at once and change no behaviour. Step 3 fixes what stalled Eichler. Step 4 depends on step 3, because settling follows the evaluator's cursor. Step 5 follows step 3.

Each step passes the store contract cases and its own checks on plain PostgreSQL as well as DuckDB before the next step starts. The Eichler-scale checks run on DuckDB, where the backup is.

### Upgrading

The engine does not migrate stores between layouts, and backward compatibility is not a goal. A build refuses a store of an older layout with a clear message. Existing deployments move with Acquirium's `acquirium migrate`, which copies raw readings into a new store through ordinary ingest; the new engine then builds every derived value. At Eichler that rebuild is hours of Python time, bounded below by about 4.7 hours at two workers.

## Implementing this

Take one step at a time, on a branch, and run that step's checks before starting the next.

- **The backup** is `/home/gabe/data/eichler-2026-12-08/escapement-epoch.duckdb`. It is read-only. Copy it for anything that writes.
- **A copy needs one repair before the engine opens it.** A 39.5 MB catalog request sits at the front of its request queue and will be applied on open. `scripts/prepare_copy.py` in `/home/gabe/data/escapement-exp-2026-12-10/` removes it.
- **The stored functions load only on their recorded runtime:** CPython 3.12.14 with acquirium 0.4.3b2. `venv312/` in that directory has it.
- **Useful from that directory:**
  - `findings.md`, the engine profile and the list of gaps in today's backfill code, with file and line references;
  - `scripts/batched_prototype.py`, the batched read and worker call that step 2 implements;
  - `scripts/live_epochs.py` and `scripts/backfill_run.py`, which drive the checks;
  - `instrumentation.diff` and `instrumentation-prof.rs`, the timing spans used for the profile;
  - `layout/scripts/bench.py` and `layout/scripts/build_week.py`, the read benchmarks and the sorted rewrite, for step 4;
  - `sorted.duckdb`, the backup rewritten in the sorted layout with a six-hour change log.
- **The backup is layout 8**, which steps 3 and 4 refuse. Their Eichler checks convert each copy with a test-only script kept beside the check scripts, never in the engine: SQL that adds layout 9's columns and records, and for layout 10 a rewrite of `readings` sorted with an empty change log, as the layout experiment's `layout/scripts/build_week.py` did.
- **Limits on this machine:** set DuckDB's memory limit to 40 GB or less. Production runs `workers=2`.
- **Step 2 must not change results.** The existing test suite passes unchanged, and outputs on the backup copy match the unbatched engine's.
- **Step 3 leaves some details to the implementer:** the exact record fields, the budget numbers, and how a build pass picks instances. Write those down and have them reviewed before building on them.
- **Step 3's checklist of hard cases** is section 2.4 of `findings.md`: a chain and a diamond with a building input, an instance reading its own output, a plan change during a pass, a failure mid-build, corrections on either side of a frontier, and deletes that remove a window's last reading. Section 2.3 lists what today's backfill code already does, with file and line references.

## What the incident asked for

The incident reports (`acquirium-issue-2026-12-08.md` and `acquirium-issue-2026-12-08-findings.md` in the Acquirium repository) asked for five things.

| Asked for | Where this plan answers it |
|---|---|
| A plan change that cannot stall writes | Activation computes nothing and retires no readings (step 3, step 4) |
| A way to cancel an accepted plan | Activating the previous plan, which publishes as fast as any small epoch. No manual renumbering of the request log |
| No request that fails the same way on every restart | Activation computes nothing, and the 28 s activation publication is fixed (step 3) |
| Progress during a rebuild | `describe` reports each building instance's frontier |
| A bounded memory footprint | The pass budget caps what a pass reads, and so holds it to about twice that; Acquirium sets a DuckDB memory limit |

## Related documents

- `scaling-plan.previous.md`: the earlier seven-step plan this one replaces.
- `simplification-plan.md`: parts 2 (one instance per run) and 3 (no refresh staging) have landed, in commits 552a0ee, b527bef and 9164bed. Part 3 becomes moot when step 3 removes the refresher. Part 1, moving shared store policy out of the DuckDB and PostgreSQL adapters, is independent of this plan and still open. Step 4 adds code to both adapters, so doing part 1 first would mean less duplicated work.
- [What is at the centre of Escapement](https://claude.ai/artifact/BB3Euq5RNHEmVqHHHPjnaZ): an illustrated introduction to the three ideas.

## Acquirium

- **Derived values follow their inputs.** `snapshot(after=receipt)` now waits for `G`, so `Core.wait` and code that writes and then reads a derived output need no change. Code that only needs its own source rows can pass `derived=False`.
- **`freshness` goes away** from apps and declarations. The class-based apps design promises that a refreshed asynchronous output publishes together with its synchronous readers. That promise is dropped.
- **Pinned epochs keep working.** The client pins an epoch for replacement resolution and sample reads, and experiment observations record one. The earlier plan said nothing reads old states. That was wrong.
- **`ready_canonical`** keeps falling back while a stage is `backfilling` or held behind one that is.
- **Reload** returns 200 when the engine is caught up within its wait, otherwise 202 with the receipt.
- **Retention.** With the 30-day default, an experiment observation older than the window can no longer be reread at its epoch. Acquirium either copies what an observation must keep, or a site that runs long experiments sets a longer window.
- **Runtime match.** Stored modules load only on the exact Python patch version and Acquirium build recorded with them. The profile hit this: every instance failed to load on a different patch version.
- **Step 1:** remove `/engine/changes`, `Core.changes`, the client methods, the change-feed tests, `examples/streaming/` and its how-to; add an `acquirium backup` command.
- **Upgrades** go through `acquirium migrate`, for step 3's layout and for step 4's.
- On `scaling/layout10-app`, compile outside the shared metadata lock, then recheck revisions before installing. The earlier lock covered a 133 s compile at Eichler.
- Set a site-specific DuckDB buffer limit with `memory_limit`. The consumer otherwise uses the engine default.

## Open

- [Sustained sampling](layout-10/sustained-2026-12-15.md) verified both ten-minute frame loads under native maintenance. Acquirium now batches callbacks by oldest age and row count. At 100k samples/s, 9.32% of inputs waited over 500 ms for their complete mean. Establish the application freshness budget and check the production transforms before choosing further optimizations.

- [FIFO survivor rebuilds](layout-10/fifo-rebuild-2026-12-15.md) shortened
  dense retirement to 13 seconds but missed the live commit target.
  Keep the [16 MiB checkpoint threshold and 100,000-row deletes](layout-10/retirement-controls-2026-12-15.md).
  The [reader controls](layout-10/reader-controls-2026-12-15.md)
  isolated the sustained slowdown to paused scans. The [DuckDB probe](layout-10/reader-internals-2026-12-15.md)
  confirmed that state reads and updates walk retained undo entries.
  The [resumable reader](layout-10/stabilization-2026-12-15.md)
  releases the transaction after sustained backpressure. Repeat the
  populated-store controls before sign-off. The [short retirement
  fixture](layout-10/retirement-stabilization.md) still shows misses
  without a reader. [Direct timings](layout-10/retirement-costs.md)
  found live commits running checkpoints and inserts waiting for the
  vacuum lock. Keep the current defaults. A larger WAL postpones work
  and needs a recovery budget before any production trial.
  Bound workspace and uninterrupted step time
  before enabling [selective rebuilding](layout-10/selective-retirement-2026-12-15.md).
  Repeat under bulk overlap before closing H4.
- [Bulk source ingestion](layout-10/stabilization-2026-12-15.md) now has a short archive fixture. Validate the four-request mixed producer with sustained live arrivals and the 16-request bulk producer over the full archive. Keep the performance gate unchanged.
- **The change log's size limit.** It comes out of step 4. The pass budget starts at 500,000 rows (`pass_rows`), from the evaluator design.

## Decided

- [FIFO maintenance handoff](layout-10/maintenance-turns-2026-12-15.md)
  lets queued callers proceed between committed background steps.
  Preserve fixed flush and shutdown targets. All three steady rounds
  passed after catch-up on Neutra. The initial retirement remains open.
- [Derived stream locality and native settlement](layout-10/derived-growth-2026-12-14.md#full-replay-results) are the default. Keep existing IDs, allocate new outputs by owner and port, skip empty native deletes and filter sparse joins.
- Keep the three ideas, the stamp on every version, derived values following their inputs, whole-graph passes, holds, builds that roll forward, a 30-day configurable retention window, `snapshot(after=receipt)` waiting for derived values by default, the windows before a failure publishing, and no migration in the engine. PostgreSQL behavior is deferred for layout 10.

Accepted costs, from the evaluator design:

- A pass that changes nothing still commits an epoch, to store `G`. Under steady writes that is about twice as many epochs, which matters for `history_epochs` until step 4's duration-based window replaces it.
- Until step 4, removed streams stay on disk, hidden by the read rule.
- Until step 4, a range delete is one unbounded epoch in the driver, as Acquirium's `replace=` makes.

## Not in this plan

- **Building newest first.** It would bring live values back sooner after a redefinition. Builds always roll forward from the oldest time, which is one rule for every instance, including those that read their own output.
- **TimescaleDB compression.** PostgreSQL support is plain tables partitioned by week. A compressed hypertable is left for later.
- **A per-stream table of counts and time ranges.** The experiment built one and reads were no faster with it.
- **Our own block encoding.** Plain sorted rows gave the pruning we wanted and keep direct SQL possible.
- **Rebuild by copy** and **spans in the stream map**, from the earlier plan. A redefined instance now rewrites only the values that differ.
- **Reinstalling transforms after a runtime change**, and **the 39.5 MB catalog request** built by a 133 s compile.

## Prior art

- [Gorilla: a fast, scalable, in-memory time series database](https://www.vldb.org/pvldb/vol8/p1816-teller.pdf)
- [BTrDB: optimizing storage system design for timeseries processing](https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen)
- [DISTIL](https://godoc.org/gopkg.in/distil.v4), the derived-stream layer on BTrDB
- [TimescaleDB continuous aggregate refresh](https://www.tigerdata.com/blog/continuous-aggregate-refresh-demystified)
- [InfluxDB storage engine](https://docs.influxdata.com/influxdb/v2/reference/internals/storage-engine/)
- [Prometheus storage](https://next.prometheus.io/docs/prometheus/2.55/storage/)
