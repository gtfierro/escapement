# Scaling plan: large plans and large plan changes

On December 8, a plan change at Eichler stalled ingest until the server was killed. The change replaced 30,079 cleaner instances with new ones. Activating it retired their 1.57 billion output readings in one epoch, so the epoch ran out of memory and the five Niagara writes queued behind it never published.

Measurements on a copy of the pre-recovery backup show a second problem that started before the reload. Each epoch's cost grows with the size of the plan, and every instance reads its inputs with its own table scan. From December 6, live ingest at Eichler could not keep up.

This plan fixes both. Steps 2 and 3 make epochs cost what they change. Steps 4 and 5 make a plan change cost what it changes. After them, no epoch does work proportional to the plan or to the readings stored.

## What the measurements showed

The runs used Escapement 0.4.5 with Acquirium's production setting of `workers=2`, on one 16-core machine, against a copy of the backup: 3.2 billion readings, 30,079 instances, published epoch 18353.

| Case | Result |
|---|---|
| One-reading write, nothing else running | 0.7 s per epoch |
| Activating the unchanged plan again | 6.1 s |
| Redefining the 30,079 cleaners, no readings moved | 41 s, 24 GiB resident |
| Backfill of the redefined cleaners | 39,000 output rows/s, about 11 hours in total |
| Live writes during that backfill | median 8.7 s, max 12.1 s |

### Live ingest was already saturated

The epoch records in the backup show the history. Until about 21:00 on December 6, an epoch applied about 3 requests and committed every 0.85 s. From then on, each Niagara write dirtied hundreds of cleaner instances. Epoch time tracked the number of instances evaluated, at about 20 instances per second. Epochs took 10–100 s and batched 25–90 requests each. The reload hit an engine that was already behind.

### Where the time goes

A profile of each case attributes the cost to four places.

- **Every epoch visits every instance.** [`schedule::run`](../crates/escapement/src/repair/schedule.rs#L69) visits all 30,079 instances for a one-reading write, and their results merge under one lock. That costs about 0.5 s per epoch here and grows linearly with the plan. Each write epoch also reports every instance still backfilling: about 30,000 entries per epoch record.
- **Records multiply plan comparisons.** Each epoch loads the plan at every distinct epoch that a maintenance record reflects. It then compares each one with the current plan, using canonical JSON and SHA-256 over all instances ([`build_on`](../crates/escapement/src/repair/mod.rs#L515)). A failed record keeps the epoch it failed in. When failures spread over many epochs, every later epoch pays one full comparison per failure epoch, about 0.55 s each at this size, even though no plan was activated. A probe with transforms failing to load measured this: write latency rose from 1.4 s to 6.4 s over 10 epochs, while each epoch evaluated one instance.
- **The backfill estimator scans every reading.** Above 256 driving streams, [`should_defer`](../crates/escapement/src/repair/backfill.rs#L176) computes count, min and max for every stream in `readings` ([the extent query](../crates/escapement/src/store/duck.rs#L1372)). That single group-by over 3.2 billion rows is the 41 s and 24 GiB of the redefinition.
- **Each instance scans `readings` on its own.** `readings` has no index on DuckDB, and streams are interleaved in it. Reading one instance's input scans large parts of the table. Python accounts for about 9% of backfill time, and the two workers are busy less than half of it. Backfill steps alternate with live epochs ([`MAX_LIVE_STREAK`](../crates/escapement/src/driver.rs#L39)), so a live write waits behind a 9–11 s step.

The scheduler used to pack small same-template instances into multi-instance runs. Commit 552a0ee removed that, and [the TODO in `schedule.rs`](../crates/escapement/src/repair/schedule.rs#L10) anticipates this case: per-stream `(count, min_time, max_time)` stats, bulk reads and multi-instance runs.

### Storage experiments

Experiments with DuckDB 1.2.0 and TimescaleDB 2.28 at one tenth of Eichler's size, in a Python harness rather than the engine, checked what steps 1, 4 and 5 assume.

- **A second connection can write while the publisher commits.**
  - DuckDB took 7.4 million rows/s from a builder with no conflicts; publish p99 rose from 42 to 97 ms.
  - TimescaleDB took 0.49 million rows/s with publish p99 almost unchanged. About 145,000 exact-count reads saw no partial writes.
  - The builder's old event times leave compressed TimescaleDB chunks partly compressed, and recompression holds the read gate ([`pg.rs`](../crates/escapement/src/store/pg.rs#L50)).
- **Deleting ended streams is fast, but space comes back unevenly.**
  - DuckDB deleted 162.5 million rows in 18 s interleaved and 5 s clustered by stream. It reused the freed space only when deleted rows filled whole row groups, and the WAL grew 1.4 GB without checkpoints.
  - On TimescaleDB, `DELETE ... WHERE stream = ANY($1)` intermittently decompressed whole chunks and hit the 100,000-tuple limit, while literal ids worked. Tables grew 3x until VACUUM.
- **A DuckDB copy taken during publication is consistent.** All six copies landed on exactly one published epoch. Publishes slowed to 250–800 ms during each copy.

## 1. Remove the change feed, add backup

Nothing reads the change feed except backups, and a database copy does that job better.

- Delete `Store::feed`, `FeedKey`, `FeedRow`, `sql::feed`, the pager, [`Snapshot::changes`](../crates/escapement/src/query.rs#L522) and [its Python binding](../crates/python/src/lib.rs#L853). `versions` stays, for named streams only.
- Add `Engine::backup(path)`. On DuckDB it copies the database on its own connection with few threads. PostgreSQL uses `pg_dump`, documented.

## 2. Epochs do work only for what changed

- **Visit only affected instances.** Keep an index from each stream to the instances that read it. An epoch visits only instances downstream of the streams it changed, in DAG order, instead of the whole plan.
- **Revisit records only when due.** An instance with a record (failed, held or building) is revisited only when its inputs change, a plan activation changes it, or a retry is requested.
- **Report only touched instances.** An epoch record lists the instances the epoch evaluated or changed.
- **Key comparisons by plan version.** A record's `reflects` maps to the activation in force at that epoch. When that activation is the current one, the comparison is the unchanged one the base already gets.
- **Share the plan.** Hold the plan behind `Arc` instead of copying it on each call.
- **Check:** a one-reading epoch costs the same with 30,000 and 300,000 instances, and failures recorded across 100 epochs add nothing to later epochs.

## 3. Batched evaluation

- **One scan per template.** In each epoch or slice, one query reads the inputs of all dirty instances of a template, instead of one `readings` scan per instance.
- **Many instances per worker call.** The worker protocol carries several instances in one message. The worker calls the function once per instance, so functions see what they see today. A failure is still attributed to its instance.
- **Check:** a synthetic load matching Eichler on December 7, about one write per second each dirtying about 20 cleaner instances, runs against the backup copy. Epochs keep up with at least 10x headroom over the 20 instances per second production managed.

## 4. Stream lifetimes (layout 9)

A `streams` row becomes one lifetime of a name. Removing or replacing an output ends a row instead of moving readings.

- **Schema:** `streams` gains `since`, `until`, and each stream's count, first time and last time, updated at publication. Plan rows store stream names instead of ids, which removes [`Names`](../crates/escapement/src/store/mod.rs#L207).
- **Store:** `streams` and `stream_ids` take an epoch, and a publication lists the streams it ends. This lands in the reference store, DuckDB and PostgreSQL, with contract cases.
- **Repair:** a removed instance ([retraction](../crates/escapement/src/repair/mod.rs#L490)), an orphaned output ([`instance.rs`](../crates/escapement/src/repair/instance.rs#L597)) and a whole-stream delete end the stream instead of deleting its readings. A re-added name gets a new id ([`plan_streams`](../crates/escapement/src/series/store.rs#L563)). A binding whose name resolves to a different id than at the instance's cut is dirty over its whole span.
- **Reclaim:** a background thread deletes the rows of streams whose `until` is at or before retention, in bounded batches on its own connection.
  - DuckDB checkpoints between batches.
  - TimescaleDB writes stream ids as SQL literals, works chunk by chunk, vacuums between batches, and needs disk headroom for 3x temporary growth.
- **Compaction:** an offline DuckDB command rewrites the file sorted by stream, reusing the backup copy. It gives back space from interleaved deletes, which DuckDB otherwise does not reuse, and makes per-stream reads cheap.
- **Migration:** from layout 8 in place, by explicit command. It touches no readings.
- **Check:** replay the December 8 catalog change on the backup copy. The activation epoch writes no rows to `readings` or `history`, and the five queued Niagara writes publish right behind it.

## 5. Build then swap

New and redefined outputs are built off the driver under fresh stream ids, then swapped in by one small epoch.

- **Activation computes nothing.** Each new or redefined instance gets a `builds` row and a `building` record, whatever its size, so there is one path. A redefined output keeps its old values until the swap. `describe` reports it behind with reason `building`, which replaces `backfilling`. Reads stay values-only.
- **Builder:** a thread with its own worker pool, so live epochs never wait for workers ([`queue_wait`](../crates/escapement/src/exec/pool.rs#L112) is 60 s today).
  - It works time slices across many instances using step 3's batched reads, and sizes its work from step 4's per-stream counts instead of scanning.
  - It reads inputs at a pinned epoch, commits rows and cursor together, and never takes the driver's lock.
- **Chained builds:** builds run in DAG order. A downstream build reads its upstream's unpublished output by id, and restarts if the upstream is redefined mid-build. At Eichler, the `kwh-*` sensors read the cleaners' outputs.
- **Sequential functions:** an instance that reads its own previous output is built in time order, with each slice starting from the previous slice's last output under the new ids. Today it cannot be sliced at all ([`backfill.rs`](../crates/escapement/src/repair/backfill.rs#L418)).
- **Catch-up and install:** the builder re-pins until the remaining work is under the budget, then submits one request naming finished builds. That epoch checks each definition digest, ends the old rows and begins the new ones. The ordinary incremental pass brings them from the pin to that epoch.
- **Oversize inline work:** an instance whose inline work in an epoch would exceed the budget gets a build instead. After this step, no epoch does unbounded derived work.
- **TimescaleDB:** first test whether recompression needs the read gate. If it does, recompress built chunks one at a time, outside the publisher's path.
- **Deleted:** `should_defer`, the driver's backfill alternation, `RecordError::Backfilling` and inline whole recompute.
- **Check, on the backup copy:**
  - Activating the redefined cleaners publishes in under a second.
  - Live write latency during the build stays at baseline.
  - The build finishes well under the current 11 hours.
  - A crash mid-build resumes at the cursor, and a redefinition mid-build discards it.

## 6. Asynchronous whole refreshes through the builder

A new or redefined asynchronous instance is built and installed the same way. `Refresh::Apply` then carries only incremental results, which the refresher keeps handling.

## 7. Rebuild by copy

Some changes touch only part of an output: a large rebound span, a large range delete, or a function limited to a time range. For these, copy the unchanged ranges in SQL to a new id, recompute only the changed range, and install. Until this step, step 5 rebuilds such an instance whole, which is correct but recomputes more than it needs to.

## Acquirium

Almost all of this is Escapement. Acquirium's side:

- **Step 1:** remove `/engine/changes`, `Core.changes`, the client methods, the change-feed tests, `examples/streaming/` and its how-to; add an `acquirium backup` command.
- **Step 4:** expose migration and compaction as commands.
- **Step 5:** a reload returns 200 when everything is current within its wait, otherwise 202 with the receipt. `ready_canonical` and transform status key on `building`. Code and tests that install a transform and immediately read its outputs wait for the build, not only for the plan to publish.
- **Lock:** compile transforms outside the lock shared with experiment metadata delivery, and take it only to install, after checking the graph revision. Today it is held through compilation (133 s at Eichler) and the wait for publication, which matches the metadata timeouts every 30 s in Eichler's journal.
- **Memory:** set a default DuckDB memory limit. Without one, the runs above reached 24–31 GiB.
- **Retention:** a short default window replaces unlimited history. Nothing reads old states today, and with unlimited history nothing would ever be reclaimed.

## Order

Step 1, then steps 2 and 3, then steps 4 and 5, then steps 6 and 7. Steps 2 and 3 fix the problem Eichler had before any reload, and step 5 depends on both. Acquirium's lock and memory-limit changes can ship at any time.

## Not in this plan

- **Spans in the stream map.** Resolving a name to a list of `(id, interval)` pairs would let a partial rebuild swap only a range. Repair assumes one id per name throughout, and step 7 covers range changes without it.
- **Transforms after a runtime change.** Acquirium refuses to load a transform whose recorded Python runtime differs from the worker's, so a Python or package upgrade fails every transform until a reload. Step 2 makes those failures cheap. Reinstalling automatically on startup is a separate decision.
- **The catalog request.** At Eichler it was 39.5 MB, built from a 133 s compile.
