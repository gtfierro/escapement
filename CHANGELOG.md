# Changelog

Escapement follows [Semantic Versioning](https://semver.org). It is released
as the Python package `escapement-db` on PyPI, imported as `escapement`. The
release workflow publishes a tag `vX.Y.Z` only when this file has a
`## X.Y.Z` heading, and the section under that heading becomes the GitHub
release notes.

## 0.5.0-beta.4

Install with `pip install escapement-db==0.5.0b4`. The DuckDB store remains
on layout 11. Stores created with 0.5.0b1 or later can reopen without
migration.

- With `history_epochs` set, old history is pruned after each epoch even while
  a reader looks up the epoch of its write. Such a reader could hold back the
  prune, and the history then stayed until another epoch published.
- The release check `make release-compat` works with current Acquirium again,
  and also opens a store that the previous release left with writes waiting.

## 0.5.0-beta.3

Install with `pip install escapement-db==0.5.0b3`. The DuckDB store remains
on layout 11. Stores created with 0.5.0b1 or 0.5.0b2 can reopen without
migration. Before going back to an earlier release, let every pending write
publish.

- `catalog.duckdb` shrinks after a large sealing. Sealing a bulk import left
  the file at its full size, 22 GB for a store with 0.8 GB in it, because
  DuckDB returns only free space at the end of the file and small tables were
  written there meanwhile. Once nothing is left to settle or seal, maintenance
  copies the tables that remain into the free space, if that returns 1 GiB or
  more and at least twice what it writes. Publication and admission wait for
  about a second at most. An open snapshot delays the shrink until it ends,
  and a long queue or a very large history puts it off.
- `Engine.open` takes `epoch_rows`, the most rows one source epoch applies,
  1,000,000 by default. `epoch_requests` alone does not bound an epoch once
  `max_request_rows` is raised: 99 waiting requests of 160,000 rows ran out of
  a 3 GB `memory_limit`, and every retry took the same requests and failed the
  same way. A write that holds more than `epoch_rows` is applied alone.
- Writes waiting to publish are stored compressed. A bulk import repeats the
  full stream name on every reading, and storing it uncompressed was most of
  what an import wrote to disk. Request digests and the `max_request_bytes`
  limit are unchanged, and pending writes of earlier releases still publish.
  A release before this one cannot read a store closed with compressed
  writes still pending.
- One batch can hold readings far apart in time without reading everything
  stored between them. The lookup of what each written reading held before
  covered every stream of the batch over the batch's whole time range, and
  sorted it. An import of old readings with one current reading in it took
  seconds per batch on a large store, and with more current readings arriving
  meanwhile the queue could stop draining. The lookup now reads only the
  56-day spans a batch touches, and single readings by their exact times.
- Large stores open faster. Opening checks the SHA-256 of every sealed file,
  which it did one file at a time and, on ARM, without the processor's SHA
  instructions. It now checks several files at once. The check is the same.

## 0.5.0-beta.2

Install with `pip install escapement-db==0.5.0b2`. The DuckDB store remains
on layout 11. Stores created with 0.5.0b1 can reopen without migration.

- Deployment previews batch extent queries for unbounded driving streams
  on new and redefined instances. Where a window range covers only part of
  a stream, the preview still queries that range for an exact row count.
- `Snapshot.behind()` reports unfinished instances once per instance across
  all output ports. Use it to check progress and identify failures, pauses
  and upstream holds at a published epoch.
- `Snapshot.plan_versions()` accepts a `template` filter and an inclusive
  `through` epoch for paging one template's retained history. DuckDB filters
  the rows before they reach Python.
- Progress queries reuse the validated dependency graph and avoid loading
  full pass reports when only the evaluation cursor is needed.
- Wheels exclude cached Python bytecode from local builds.

## 0.5.0-beta.1

- **Breaking.** DuckDB layout 11 is the only layout this build creates or
  opens. It adds each instance's activity bounds to the catalog. Stores of
  layout 10 (0.5.0a4) are refused on open; copy their readings into a new
  store. Request encodings and digests differ from 0.5.0a4's.
- Instances have activity bounds, `active_from` and `active_until`: a
  half-open interval of anchor time outside which no window exists. Builds
  and live passes evaluate only eligible windows and read only the input
  they need, so a short interval over years of history does not scan it.
  Narrowing the bounds retracts the outputs of windows that leave them,
  widening evaluates those that enter, and an instance that reads its own
  output restarts at its first eligible window. A bounds change with the
  same definition is `rebound`. PostgreSQL stores refuse bounded plans.

- A build pass that panics no longer hangs the engine. Its thread ended
  without saying so, and the evaluator, and every close after it, waited
  for it for ever. The panic is now the pass's fault: nothing of the pass
  commits, `status()["evaluator_fault"]` gives its message, and the
  evaluator tries again after its pause.
- Two build passes in flight no longer wait for each other's runs. They
  shared one Rayon pool, whose waiting threads could take the other pass's
  work, so a pass that had finished waited to commit until a run of the
  other ended. Each pass now has a pool of its own.
- `Engine.status()` reports `layout`, the layout version the open store
  records and opening checked, so diagnostics can name a deployment's
  storage layout without inferring it from the package version.

- `Engine.preview` explains each instance's change. `reasons` lists every
  field that differs (`function_changed`, `window_changed`, `roles_changed`,
  `parameters_changed`, `outputs_changed`, `bindings_changed`,
  `activity_changed`). `calculate` and `retract` give the merged anchor
  ranges whose windows are calculated and whose stored output is removed
  with nothing in its place, kept apart, including where a binding ended.
  `affected_by` names the changing instances a downstream instance reads
  directly, or the removed ones it was bound to.

- `Engine.retire(request_id, {name: stream_id})` ends source streams. The
  name leaves the catalog at once and current reads return nothing for it;
  the next write under the name starts a new, empty stream with a new ID.
  Earlier snapshots keep the old identity and its readings, and maintenance
  reclaims them, in shared sealed files too, once retention passes the
  retirement. Each name carries the ID the caller means, as
  `Snapshot.describe` now reports it in `id`, so a resent or stale
  retirement never ends a later stream that reused the name. A derived
  stream (named with its instance), a source the plan in force binds, and
  a name without that ID are refused. PostgreSQL stores refuse retirement.

  ```python
  sid = engine.snapshot().describe(["probe/7"])[0]["id"]
  receipt = engine.retire("retire-probe-7", {"probe/7": sid})
  engine.snapshot(after=receipt, derived=False)  # "probe/7" is gone here
  ```

- A build pass carries a change through an instance that reads its own
  output only as far as its budget allows, then moves the instance's
  frontier back and continues in later build passes. A carry after each
  run looks only at what that run changed, so a long carry no longer reads
  its stored output again run after run.
- `Engine.recompute(request_id, instances, ranges=None)` evaluates the
  named instances' windows again over half-open anchor ranges, all history
  when `ranges` is left out, whether or not their inputs changed. Ranges are
  merged and cut to each instance's activity bounds. Build passes evaluate
  exactly the requested windows, a gap between ranges included, without
  moving frontiers. Readers are repaired where outputs change, and an
  instance reading its own output carries on past the range while results
  differ. Progress is durable per request in the new `recomputations`
  table. It survives restarts, failures and retries. Plan changes
  supersede what they must, with a reason. `Engine.recomputation`,
  `wait_recomputation` and `preview_recompute` report, wait for and
  count the work. Status counts each instance's windows `evaluated`,
  exact and fixed once it is complete, and at most how many are
  `remaining`. A request's rows are pruned together, never while any of
  its instances has work left. A failed instance named alone is refused in favor of
  `retry`; one named with others is skipped and reported. PostgreSQL
  stores refuse recomputation. Development stores of layout 11 made before
  this table are refused as incomplete.

  ```python
  engine.recompute("ops-1", [("pca", "engineering")], [(start, end)])
  status = engine.wait_recomputation("ops-1", timeout=600)
  ```

- `Engine.pause(request_id, template)` and `Engine.resume(request_id,
  template)` stop and restart a template's evaluation. Once the epoch that
  applies a pause commits, no pass starts an evaluation of the template;
  passes already evaluating it finish and publish, and `wait_paused` waits
  for that. `Engine.pauses()` reports each paused template's epoch and
  whether it is still `pausing`. Writes go on being accepted: a paused
  instance's frontier moves back over what they dirty, its readers are held
  behind it, and the build passes after the resume bring them to what a
  store built from the start would hold. Pauses are stored in the new
  `pauses` table, restored before the evaluator starts, and kept across
  redefinitions, rebinds and new instances; removing the template ends its
  pause. `describe` reports the reason `paused`, and a recomputation's
  instance held by a pause reports `paused`. PostgreSQL stores refuse
  pauses. Development stores of layout 11 made before this table are
  refused as incomplete.
- `Engine.preview` and `Engine.preview_recompute` count the work a change
  may cause downstream, apart from the work it schedules. Each instance
  gets `potential`: the anchor ranges of the windows that read output that
  may change, at most how many windows and stored rows that is, and
  whether new upstream output makes it `uncertain`. Paths that meet are
  merged and direct work is never counted again. `earliest` gives the first
  affected anchor, `preview` reports `sequential`, and a recomputation
  preview's new `downstream` maps every reader it reaches to its potential
  work and the instances it comes through. A sequential instance's carry
  past a recomputed range is counted as potential work.

## 0.5.0-alpha.4

Install this preview with `pip install escapement-db==0.5.0a4`.
Use a fresh directory for testing. Preserve the previous store and its
WAL, application configuration and binaries before migrating.

- **Breaking.** DuckDB layout 10 uses a directory with a DuckDB catalog,
  native spans and immutable Parquet segments. Earlier single-file stores
  require external migration. The Python wheels use DuckDB only.
- Support Windows x64 directory stores, write-through publication of
  segments and backups, and free space checks. The first alpha tag failed
  Windows validation before publication. The second tag exposed a race
  in the smoke test. Use `snapshot(after=receipt, built=True)` when a
  newly activated instance must finish building before the read.
- Clear a recovered evaluator fault as soon as its successful retry
  publishes the new cursor, including when retention is still running.
- PostgreSQL and TimescaleDB remain experimental Rust features outside
  the 0.5 release suite. Their catalogs can still list retired streams.
- Apply corrections and reclaim retired streams by replacing sealed
  files atomically. Readers retain the old files until they finish.
  Configure partition width, sealing age, history retention and resource
  limits when opening the engine. History defaults to 30 days.
- Add grouped writes, import progress tracking, background maintenance,
  explicit flush and offline repack. A backup preserves receipts and
  history. Migrating raw readings and rebuilding starts new sequences.

- Allocate new streams during plan activation in two groups. Missing
  sources come first by name, then derived outputs by template, instance
  key and port. Existing IDs stay fixed. DuckDB skips redundant deletes
  and narrows native scans when settling changes to a few streams.
- Evaluate derived streams in an evaluator of their own. The epoch driver
  applies requests as source epochs and evaluates nothing; the evaluator
  follows with pass epochs that commit the derived values, the maintenance
  records and its cursor `G` (`Status::evaluated`, `Snapshot.evaluated`)
  together. PostgreSQL remains on its separate layout 9 in the Rust feature.
  **Breaking.**
- `snapshot(after=receipt)` waits for the derived values (`G` at or past the
  request's epoch); `derived=False` gives the epoch that applied it, and the
  new `built=True` also waits for the builds the request started, such as an
  activation's. In Rust: `Engine::snapshot_after`, `snapshot_applied` and
  `snapshot_built`. **Breaking.**
- Maintenance records carry a frontier: the instance's windows before it are
  current, the rest are stale. New and redefined instances, and work that
  does not fit a pass, are built in build passes that run beside live passes,
  are paused while each live pass commits, and drop what a live pass changed
  under them before committing. A failure keeps the windows before it.
  Readers of an instance that is behind are held at a cap behind its
  frontier and keep being evaluated before it. **Breaking.**
- `describe` reasons are `activating`, `failed`, `held` and `backfilling`,
  each with `frontier` and `reflects`; `refreshing` and `rejected` are gone.
  **Breaking.**
- Remove asynchronous templates and the refresher: a plan's `freshness` is
  accepted and ignored. `Engine.open` loses `refresh_workers`,
  `refresh_interval` and `backfill_budget_rows` and gains `pass_rows`, the
  budget of one pass. `status()` loses `refreshing`, `refresh_fault` and
  `building`, and gains `evaluated`, `evaluator_fault` and `evaluating`, the
  pass in progress (`kind`, `after`, `through`, `epoch`, `phase`, counts,
  `rows` and `differences`). **Breaking.**
- Bound what each pass reads by `pass_rows`: a live pass reads source epochs
  while their keys come to an eighth of it, and an instance whose work does
  not fit gets a frontier instead. The differences a pass writes are
  reported (`differences` in its note and in `evaluating`), not bounded, so
  a pass holds about twice `pass_rows` rows.
- A wait for a request no longer holds retention while it looks up the
  request's epoch, which could leave `history_epochs` pruning an epoch
  behind until the next epoch published.
- An activation evaluates nothing and writes plan rows and records
  set-based, so a plan that changes 30,000 instances activates in seconds
  rather than tens of seconds.
- Remove the change feed: `Snapshot::changes` and `changes_schema` in Rust,
  `Snapshot.changes` in Python, and `Store::feed`, `FeedKey` and `FeedRow` in
  the storage interface. `Snapshot.versions(after=...)` stays, and a backup
  replaces the feed as the way to copy a store. **Breaking.**
- Add `Engine::backup(path)` in Rust and `Engine.backup(path)` in Python. On
  DuckDB it copies the store into a new directory at one published epoch, which it
  returns, while epochs keep publishing; an engine opened on the copy resumes
  at that epoch. A PostgreSQL store refuses and names `pg_dump`. `Store` gains
  a `backup` method that refuses by default.
- Keep the active plan behind `Arc`, with its instance digests, rows, DAG and
  templates' execution contexts computed once, instead of copying it and
  rebuilding the contexts in every epoch. `Store` gains an
  `active` method that returns it, and `plan::Active` and
  `plan::compare_active` are new.
- Keep every stream's name and kind in memory, loaded once and grown by each
  publication, and look names and ids up there: a source epoch or a pass no
  longer lists every stream, so its cost no longer grows with how many the
  store holds. `Store::streams` returns the shared `series::Streams`, and
  `Store::stream_ids` and `stream_kinds` are gone; `plan_streams` takes a
  lookup of existing streams' kinds. **Breaking** for `Store` implementors.
- Read the dirty instances of one template together: an epoch reads the
  inputs and stored outputs of every dirty window of a template at one depth
  of the DAG with one `Store::range` call, rather than two per instance. The
  new `repair::Settings::read_span` bounds the stream time one shared read
  covers; `0` reads every instance alone. DuckDB joins the requested
  intervals beyond 8 of them, rather than writing a predicate term for each
  of up to 64. Published results are unchanged.
- Send the single runs of many instances of one template to a worker in one
  message, at least one message for each worker. An instance keeps only a
  successful answer from a shared message; one that raises, or whose
  message crashes or times out, runs again alone, so records are unchanged.
  `Executor` gains a `parallelism` method: the worker count for `Pool`, one
  for the reference executor, and unbounded by default, which keeps one
  instance to a run for executors that do not say.
- On DuckDB, a read from an unbounded end (newest or oldest first) no longer
  asks for the earliest or latest time in the tables each time: the store
  asks once and widens the answer as it publishes.

## 0.4.5

- Read and write `docs/api.md` as UTF-8 in `scripts/python_api.py` so the API
  reference check passes on Windows (`v0.4.4` failed on Windows CI and did not
  publish; this release includes `0.4.4`'s DuckDB `memory_limit` support).

## 0.4.4

- Add DuckDB `memory_limit` support (`StoreOptions::memory_limit` in Rust,
  `Engine.open(..., memory_limit=...)` in Python, and the
  `ESCAPEMENT_DUCKDB_MEMORY_LIMIT` environment variable fallback) so DuckDB's
  buffer manager can be bounded on shared hosts.

## 0.4.3

- Push `Values` (`value IS NOT NULL` / `text IS NOT NULL`) down into SQL for
  `extent`, `range`, and `edges` across DuckDB, PostgreSQL/TimescaleDB, and
  `MemoryStore`, so empty-mode reads short-circuit at `extent` without scanning
  rows of the other kind.
- Add single-scan streaming reads (`Store::stream_range`) for large unbounded
  DuckDB `range_pages()` queries using `Statement::stream_arrow`, preserving
  MVCC snapshot isolation across concurrent `prune` and cancelling cleanly on
  early drop.

## 0.4.2

- Slim worker context payload to template id, declared ports, and non-empty
  instance parameters; raise default worker `max_runs` to 10,000.
- Cap Python-bound repair threads (`min(workers * 2, cpus)`) to bound concurrent
  in-flight stream memory.
- Mark all-stream unbounded range selections exact in SQL generation.
- Add opt-in batch evaluation (`__escapement_batch__`) in the Python worker with
  vectorized output checks and per-window fallback on error.
- Report in-flight epoch progress in `Engine.status()["building"]`.
- Add out-of-core chunked backfill (`RecordError::Backfilling`,
  `backfill_budget_rows`, and `Engine.status()["backfilling"]`) so large plan
  activations commit immediately and backfill across bounded epochs with
  durable progress and interleaved live writes.

## 0.4.1

- Admit large plan activations and catalog updates as whole requests. The
  observation write and retry byte limit still applies. Large activations
  are admitted in their own transaction when they exceed the batch budget.

## 0.4.0

- Remove `vectorized` template mode (`Mode` enum in Rust; `"mode": "per_window"`
  remains accepted on input and omitted on canonical export).
- Schedule each instance individually in DAG order (`repair::Settings::share_runs`
  and recursive run-splitting isolation removed).
- Remove `staging` / `staged` checkpoint tables (layout 8); completed
  asynchronous refreshes are queued in `log` via Arrow IPC.
- Remove `Pool::resolve`, `Pool::reload`, `Pool::stats`, `Pool::pids`, and
  worker-side module resolution.
- Eliminate internal `arrow::RecordBatch` round-trips across `Store`, `view`,
  and `exec`.
- Move `MemoryStore`, the store contract suite, and property/test helpers out
  of the `escapement` library crate into integration tests.
- Replace hand-written JSON codecs with serde wire structs and golden tests.

## 0.3.0

- `Snapshot.read(..., values="number" | "text")` returns only the readings of
  that kind. The filter applies before `limit`, so a limited read returns as
  many readings of the kind as the stream has, up to the limit.
- Reads of readings (`read`, `versions`, `changed_since`, as `extent` already
  did) answer a name no stream has as a stream with no readings, with the
  usual schema, instead of raising `NotFound`. A stream exists once a
  request puts a reading in it, so a stream never written is such a name.
  `describe` still raises `NotFound` for one.
- `Engine.open(..., history_epochs=N)` keeps the last N published epochs
  readable: the driver prunes after each epoch publishes, never past an
  epoch a live snapshot, an unfinished read or a refresh still needs. A
  failed prune is reported as `status()["prune_fault"]` and retried at the
  next epoch.
- `Engine.close(drain=..., timeout=...)` returns whether the engine stopped
  within the timeout. A close that runs out of time leaves the engine
  stopping and refusing requests; a later close waits on the same stop, and
  `close(drain=False)` gives up a drain after the epoch being built.
  Admission closes before the threads are told to stop, so a concurrent
  request is either admitted and drained or refused with `Closed`.
- Every `Snapshot` now holds a retention lease on its epoch until it is
  dropped; `Engine.pinned_snapshot` is removed.
- `Engine.publish_catalog` now accepts opaque `bytes` payloads stored
  content-addressed in the engine's store (layout 7), readable from
  `Snapshot.catalog()`; `Engine.write(..., catalog_revision=...)` is removed.
- `Engine.activate` accepts optional `modules=()` directly;
  `Engine.activate_modules` is removed.
- The Rust `Engine::shutdown` takes a timeout and returns whether the
  engine stopped within it; `Engine::close` still waits. `Read` has a
  `values` field, and `Settings` a `history_epochs` field.

## 0.2.1

- Publish application catalog revisions with readings or plan activations.
  Snapshots report the revision at their epoch.
- Keep pinned snapshots and open Arrow readers readable as retention advances.
  A failed prune leaves the retention point unchanged.
- Admit grouped writes with one durable receipt. Their retry identities are kept
  until the caller acknowledges finalization.
- Activate plans with supplied Python source bytes, including virtual filenames.
- Escapement 0.2.1 requires a layout 6 store.

## 0.1.3

- The inbox stores reading writes as Arrow IPC to preserve their Float64
  bits. Plan and control requests use JSON with round-trip float decoding.
- Admission reuses the encoded payload for the size limit, retry digest,
  and database write.
- This release opens layout 5 stores. Use a fresh store and copy published raw
  readings through the Acquirium migration command when moving from layout 4.

## 0.1.2

The first published `escapement-db` release includes the epoch engine described
in 0.1.0 below and the refresh fix from 0.1.1.

- Include `tzdata` so PyArrow can convert UTC timestamps on systems without a time zone database.
- Run the Windows Python suite against the release wheel while the Rust suite builds.

## 0.1.1

- Stop an asynchronous refresh when its pinned definition has been superseded.
  Renaming an output during a refresh now lets the worker move on to the new
  definition without staging rows for the old stream.

## 0.1.0

The initial release candidate for `escapement-db`, the epoch engine's Python package.

- Atomic epochs. Writes are admitted to a durable inbox, and each epoch
  applies a prefix of them and publishes the source changes and every derived
  change together. Readers pin an epoch and never wait.
- Plans of templates, instances and bindings. Python functions over Polars
  frames run once per window or once per run in vectorized mode, in a pool of
  isolated worker processes. An asynchronous template is refreshed outside
  the epochs and published when it finishes.
- Late readings, corrections, deletes, binding changes and new function code
  re-run only the windows they reach, and only results that differ are
  published.
- Snapshots read rows, extents, descriptions, version history, a change feed
  and the plan as of their epoch, as Arrow streams. `prune` sets how far back
  history can be read.
- Storage in DuckDB, or in PostgreSQL through a `postgres://` URL.
- Python wheels for glibc and musl Linux (x86_64, aarch64), macOS (arm64,
  x86_64), and Windows (x64), all using the stable ABI for standard CPython
  3.11 and later.

The previous engine, the `escapement-core` crate and its Python API, was never
released and has been removed.
