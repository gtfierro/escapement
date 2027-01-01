# Storage

## DuckDB directory stores

Layout 11 opens a new or empty directory, or reopens a complete directory
created by this build. A single process owns it until its connections and
stream workers close. Layout 11 is layout 10 with the `instances` columns
`active_from` and `active_until`, which hold
[activity bounds](windows.md#activity-bounds), and the `recomputations`
and `pauses` tables ([below](#recomputations)). A development store made
before either table was added is refused as incomplete. Stores of earlier layouts,
layout 10 included, are refused on open, not upgraded. Copy their readings
into a fresh location; migrate older single-file stores with the
application migration tool. Keep the original for rollback.
`engine.status()["layout"]` reports the layout the open store records, which
opening checked: 11 for a DuckDB directory and 9 for PostgreSQL. Tools that
report a deployment's storage read it there rather than infer it from the
package version.

```text
store/
  catalog.duckdb       published epochs, change log, history, native spans and manifest
  store.lock           exclusive ownership
  segments/sources/    immutable source readings
  segments/derived/    immutable derived readings
  staging/             files being prepared
```

Event time places a reading in a half-open span. The Rust storage policy
defaults to 56-day spans aligned to Monday 1970-01-05 UTC. The catalog
persists this width. The seal age defaults to 56 days after a span ends
and can be set independently. At sealing, each kind gets up to eight
contiguous stream ID groups by default. The groups balance observed row
counts and keep each stream together within a span.

## Automatic maintenance

The DuckDB engine runs a maintenance worker on a separate connection.
It wakes when the log reaches `change_log_rows` or after a one-second
batching interval. Each settlement transaction takes as many whole
eligible epochs as fit in `settlement_rows`. A single oversized epoch
settles in one transaction. Both settings default to 1,000,000 rows
and can be tuned independently on reopen. An idle store periodically
checks for aging spans and pending file deletions.

The driver publishes source readings immediately. The evaluator advances
the source cursor `evaluated` when a pass commits. Maintenance can also
incorporate subsequent pass-only epochs up to `eligible`. Each live pass
and each independent build protects the change history it needs. The
worker stops at the oldest such boundary. `settled` records how far the
worker has committed, even if an epoch changed no keys.

### Sizing a rewrite

DuckDB can spill temporary tables and sorts while preparing a correction.
The old files stay readable until the entire replacement commits and
earlier readers release them. Budget for all replacement files together,
the spill directory, catalog growth and WAL. Free space in `staging/`
alone tells only part of the story. A finished replacement moves to its
final name in `segments/` before the transaction publishes the manifest.

`Engine.open` takes three independent settings. Each accepts a positive
byte count or a size string such as `"512MiB"`. They apply for one open.

| Setting | Scope | When omitted |
|---|---|---|
| `memory_limit` | DuckDB buffer manager across connections. Process RSS also includes allocations outside that manager | `ESCAPEMENT_DUCKDB_MEMORY_LIMIT` or DuckDB default |
| `spill_limit` | DuckDB temporary directory across connections, including reads | DuckDB default |
| `staging_reserve` | Minimum available bytes on the staging filesystem before and after each nonempty Parquet write on Linux, macOS and Windows | No reserve check |

The compressed size is known only after writing. One output can
temporarily cross the reserve and concurrent writers can consume free
space. Use a filesystem quota if a hard storage ceiling is required.
An empty replacement can still remove a group under pressure.

A refused rewrite leaves the old manifest and pending changes readable.
Check `upkeep_fault`, free disk space and retry with `flush()`, or reopen
with a revised budget. Maintenance and recovery collect unpublished files
using their recorded identities. Never remove files by hand.

Use `engine.status()["upkeep"]["max_cut_rows"]` to spot a single epoch
larger than the settlement target. `max_swap_bytes` counts the largest
combined size of new Parquet files in a committed swap since open. It
excludes failed attempts, older files, DuckDB spill and WAL.

### Historical imports

Use one coordinated loader per kind. Before admitting a known import,
register the remaining half-open range of UTC nanoseconds. This keeps
overlapping native spans mutable through pauses and flushes. It does
not change the write path, block settlement, or unseal existing groups.
The source and derived ranges are independent.

For ordered input, assume each shard covers **all streams** before its
exclusive end. Advance only after all covering receipts and required
evaluation have succeeded. A loader that supplies one stream at a time
can wait until the whole load succeeds and advance once to the end.

```python
engine.begin_import("source", first_ns, end_ns)
for shard_end_ns, batches in ordered_shards:
    for request_id, batch in batches:
        receipt = engine.write("archive", request_id, batch)
        engine.snapshot(after=receipt, built=True, timeout=120)
    engine.advance_import("source", shard_end_ns)
engine.flush()
```

The final shard ends at `end_ns`. A release within a span leaves the
whole span mutable. A release at the end of the import clears the
registration. An exception leaves the unfinished range registered.
After reopening, check `engine.pending_import("source")` and resume
from the loader's durable input checkpoint. Registration controls
sealing only. It cannot recover the loader's position or deduplicate
an import by itself.

Even without registration, first sealing skips a span with published
changes still waiting in the log, including deletes. A later correction
after the seal decision uses normal atomic replacement. A loader that
pauses after settlement can still trigger early sealing unless it
registers the import.

For derived data the engine also waits for every active, nonfailed
instance to finish building through the span's exclusive end. An instance
that has yet to start holds back all first seals of derived data. The
engine still settles changes into DuckDB and can seal source spans.
This rule survives restart and applies to flushes too. A downstream
instance waiting on a failed input can keep derived data mutable until
the dependency recovers or the instance retires.

If a bulk rebuild will replace one plan with another, register the
affected range with `begin_import("derived", start_ns, end_ns)` before
activation. Advance it to the end after the final build succeeds. This
prevents sealing in the gap between plans. Any spans already sealed
continue to use atomic replacement.

### Flushing and space reclamation

The flush works toward a fixed published epoch. If an evaluator pass or
build prevents full settlement, the call drains the safe prefix and raises
`Refused`. Check `oldest_evaluator_pin` and `upkeep_fault` in status.
Earlier readers may still hold retired files. A flush at `seal_after=0`
can also seal the current partial span. Use `seal_after=None` to keep
settled data native. A manual Rust engine performs maintenance on explicit
`flush` or as needed for synchronous pruning.

After each settlement cut and on each cleanup turn, maintenance tries
up to 32 eligible retired files, oldest first. It syncs each affected
directory before removing the retirement records. An unlink or sync
failure leaves those records for retry and preserves the committed
settlement boundary. The batch limits file count. File size and long
reader pins still affect peak space.

Cleanup checks the original file identity before unlinking a retired
name. If the name now belongs to a different file, or a pending
retirement from an earlier layout 10 build lacks an identity, cleanup
leaves the bytes in place and removes the queue entry. These files
can continue to occupy disk space. Keep the store directory under the
exclusive control of its owner.

Sealing also frees space inside `catalog.duckdb`. DuckDB reuses it, but
returns it to the file system only at the end of the file. Once nothing is
left to settle, seal or collect, maintenance copies all tables that remain
into the free space near the start, and the file shrinks at the next
checkpoint. It does so when that returns 1 GiB or more and at least twice
what it writes, and never during an import. It copies one native table a
turn, beside publication. Publication and admission wait only for the copy of
the other tables, about a second at most: it is put off while more than 16
requests or 64 MiB of payloads wait, or those tables hold over 5 million
rows. An open snapshot delays the shrink until it ends. `flush` and a
draining close finish a shrink that is due before they return.

`engine.status()["upkeep"]` reports cumulative work since open. Divide
the increase in `parquet_rows` by the increase in `settled_rows` to
measure output per change over a load, including its final flush.
Native-only data and deletes can lower that ratio. Compare
`swap_hold_ns` and `max_swap_hold_ns` with live latency. A lock hold
shows potential blocking time, not how long a particular request waited.

### Retired streams

Ending a stream's lifetime, by dropping an output from the plan or by
retiring a source, updates one catalog row. No reading is read, copied or
tombstoned, so a retirement costs the same for an empty stream and for one
with years of readings in shared sealed files.

The rows stay where they are while any retained epoch can name the stream.
Once the retention point and the settled epoch both pass the end,
maintenance reclaims them one step at a time, oldest work first:

- A sealed file whose rows all belong to ended streams is dropped.
- A file shared with live streams is rewritten with the survivors and
  swapped atomically, like a correction. The old file goes once earlier
  readers release it.
- Native tables lose the rows in batches of 100,000. Each batch searches the
  span's table, so a large native span takes several turns.

Last, the stream's catalog row goes. Its name stays in `retired_names` for
`plan_versions`, and the ID is never assigned again. A snapshot held open
before the retirement keeps the rows readable for as long as it is held.
The engine makes no promise about when the space returns. Watch
`retired_files` and the store's size. Nothing has to be purged by hand.

## Tables

DuckDB keeps these tables in the catalog. A sealed span has a manifest
entry per occupied group and retains its routing boundaries even when empty.

```text
Data:    change_log (stream, event_time, value, text, since)
         history    (stream, event_time, value, text, since, until)
         streams    (id, name, kind, since, until)
Storage: spans, segments, stream_ranges, staged_segments, retired_segments,
         upkeep_state, pending_imports
Plan:    templates, instances, bindings
State:   maintenance, recomputations, pauses
Control: log, log_state, epochs, store_state
Assets:  modules, catalogs
```

`store_state` holds the layout, published epoch, retention point, last
applied request and evaluator cursor `G`. Each `epochs` row records the
cursor and the work done in that epoch. The settled epoch and physical
generation live in `upkeep_state`. SQL uses `event_time` and `value` for the
Arrow fields `time` and `number`.

### Recomputations

`recomputations` keeps each [recomputation](freshness.md#recomputation)'s
progress, one row per request and instance:

```text
recomputations (seq, source, request_id, template, instance, applied, pending, detail)
```

`seq` and `(source, request_id)` name the request, so its status is found
after the log forgets its identity. `applied` is the epoch that applied it,
before which no evaluation counts toward it. `detail` is canonical JSON
holding the `requested`, `remaining` and `superseded` anchor ranges, the
number of windows `evaluated` for the request so far, a `reason` and
whether the instance was `skipped`. `pending` is true while
anything remains. The source epoch that applies a request inserts its rows.
A pass that evaluates remaining anchors, or a plan change that supersedes
them, replaces the rows in the same transaction as the pass's records, so a
crash keeps a request's progress exactly as far as the committed passes
took it. Rows are current state, not versions. Pruning deletes a request's rows
together, once none has work remaining and it was applied before the
retention point; while any instance of a request has work remaining, every
row of it stays, so its status stays whole across failures, retries and
restarts. PostgreSQL stores refuse recomputation.

### Pauses

`pauses` holds each [pause](freshness.md#pausing) as a version:

```text
pauses (template, since, until)
```

The source epoch that applies a pause inserts a row with `since` set to the
epoch, unless the template is paused already; the one that applies its
resume, or an activation that removes the template, sets `until`. A
template is paused at an epoch when a row has `since <= epoch < until`.
Pruning deletes rows with `until` at or before the retention point.
PostgreSQL stores refuse pauses.

## Queries on versions

A read pins one catalog snapshot and its physical generation. It selects
native tables and Parquet files using the manifest and per-stream time
ranges. For a given key and epoch, the newest applicable change wins.
A tombstone hides the key. If no change applies, the reader uses the settled
value or a retained historical version. Type filters and limits apply after
this choice, so a numeric query cannot rediscover a number replaced by text.

Version intervals include `since` and exclude `until`. A same-epoch
replacement counts as one transition. Plan rows and maintenance records
also carry version boundaries.

## Publication

Each DuckDB epoch commits the following changes together.

1. Append one net change per changed key. Both payload columns are null
   for deletion. An unchanged key adds no row.
2. Update plans, maintenance records, recomputation rows, applied request
   identities and the evaluator cursor as required. Clear the applied
   requests' payloads.
3. Record the epoch and advance the published epoch, including for a no-op.

Settlement takes a complete prefix of the change log, saves retained
historical versions and updates the affected spans. A correction to a
sealed group writes a new immutable file. One catalog transaction swaps
the file references and index entries, advances the settled epoch and
removes that prefix. Newer changes remain visible in the log. A reader
holding an older generation can finish before collection removes the
superseded files.

PostgreSQL keeps layout 9 with current rows in `readings` and ended
versions in `history`. It has no activity columns, so admission and
preview refuse a plan with activity bounds. The following example
illustrates that representation.

```{figure} _generated/diagrams/versions.svg
:label: fig-versions
:alt: The readings and history tables before and after epoch 3 in the tank example. After epoch 2, readings holds probe_1 at 09:00:10, probe_2 at 09:00:40, tank_a.mean at 09:00 with value 21.0 and tank_a.alarm at 09:00 with 0, all since epoch 2, and history is empty. Epoch 3 inserts probe_1 at 09:00:50 with 33.0 and tank_a.mean 25.0, both since 3, and moves the old mean row to history with until 3. A snapshot at epoch 2 still reads 21.0 by combining both tables; a snapshot at epoch 3 reads 25.0.

`readings` and `history` after epochs 2 and 4. Source epoch 3 inserts the late reading (`since = 3`); pass epoch 4 inserts the new mean (`since = 4`) and moves the old mean to `history` (`until = 4`).
```

## Restart

Opening a store reads `store_state` and resumes from the last published epoch.
Nothing is replayed. Pending rows in `log` become the next source epoch's
input; the evaluator starts its next pass from the stored `G` and records, and
builds resume at the committed frontiers. An uncommitted epoch leaves no
trace.

## Snapshots

Every read runs on a `Snapshot`, which holds a retention lease on its epoch
until dropped:

| Call | Epoch |
| --- | --- |
| `snapshot()` | Latest published epoch |
| `snapshot(epoch)` | Specific epoch $\ge$ retention point |
| `snapshot(after=receipt)` | First epoch whose derived values reflect that request (blocks up to `timeout`) |
| `snapshot(after=receipt, derived=False)` | The source epoch that applied it |
| `snapshot(after=receipt, built=True)` | Once the builds it started are over too |

All reads on one snapshot see that exact epoch, without blocking the driver
or the evaluator, or waiting on them.

## Reading readings

```text
snapshot.read(streams, start=None, end=None, limit=None, newest_first=False, values=None)
```

Returns a stream of Arrow record batches (`stream`, `time`, `number`, `text`)
in `[start, end)`, ordered by stream and time:

- `limit` applies **per stream** (one call fetches the latest value of every
  stream with `newest_first=True, limit=1`).
- `values="number"` or `"text"` filters before `limit`.
- Unwritten stream names return zero rows (never `NotFound`). A source stream
  is created on its first put.

The engine returns stored readings as-is; ad-hoc resampling belongs in the
caller's dataframe library, reusable calculations in a template.

## Other reads

| Call | Returns |
| --- | --- |
| `extent(streams, start, end)` | Per-stream `count`, `first`, and `last` time (omits empty/unknown streams) |
| `describe(streams)` | Stream `id`, `kind`, owning `instance`, and staleness `behind` (`NotFound` on unknown stream) |
| `plan()` | Active plan JSON as of the snapshot |
| `changed_since(epoch, streams)` | Event-time intervals differing between `epoch` and this snapshot |
| `versions(streams, start, end, after)` | Visible versions (`since`, `until`); with `after`, only versions that began or ended after `after` |
| `plan_versions(after)` | Plan table rows with `since` and `until` |
| `catalog()` / `catalog_revision` | Opaque application catalog bytes and SHA-256 digest at this epoch |
| `applied` | Sequence of the last request reflected by this snapshot |

## Retention

DuckDB keeps 30 days of historical commits by default. The Python
`retention` setting is in seconds. Use `retention=None` to disable automatic
age-based pruning. This controls the availability of earlier snapshots.
The event time of a current reading never makes it expire. A 20-year-old
measurement loaded today is part of today's commit.

The retention point can advance to a commit exactly at the age cutoff.
That epoch remains readable. DuckDB considers commits in epoch order
and stops at the first commit newer than the cutoff. If the clock moves
backwards, a later commit with an older timestamp cannot cause that
newer commit to expire early. A clock change never moves the retention
point backwards.

Automatic pruning stops at the settled epoch and the evaluator cursor.
An explicit prune can first settle a safe prefix to make progress.
`engine.prune(before)` advances the **retention point** $H$ and deletes
`history` rows with `until <= H` (versions that ended at or before $H$):

- Current values remain readable. Expired versions still in the change log
  are hidden and omitted when settlement writes history.
- `snapshot(e)` for $e < H$ raises `Refused`.
- A stale instance whose `reflects < H` recomputes in full on its next run.
- $H$ never advances past any pinned epoch: a live `Snapshot`, an unconsumed
  `Batches` stream, the evaluator's cursor `G`, the cursor a build pass in
  progress read at, or a stale instance's `reflects`, a paused instance's
  among them.

```{figure} _generated/diagrams/retention.svg
:label: fig-retention
:alt: Nine published epochs numbered 1 through 9. prune(7) was requested, but a pin at epoch 5 holds the retention point H at 5. Epochs 1 through 4 are pruned (history with until <= 5 deleted, snapshot refused); epochs 5 through 9 remain readable until the pin drops.

Retention and pins. `prune(7)` stops at $H = 5$ while epoch 5 is pinned; once the pin drops, retention can advance to 7.
```

Opening with `history_epochs=N` automates pruning after each published epoch
to retain the last $N$ epochs. A failed prune leaves $H$ unchanged and surfaces
in `status()["prune_fault"]` until a later prune succeeds.

## Backup

`engine.backup(path)` copies one published epoch into a new directory and
returns that epoch. The copy includes the catalog, pending requests and
all immutable files referenced by the pinned snapshot. Publishing can
continue while the backup holds its generation pin.

Choose a new path outside the source directory. Escapement also refuses a
destination with a `.wal` sibling. It copies into a private staging
directory, reopens the copy to check its epoch and file digests, then
renames the directory and syncs its parent. A failure during that last
sync can leave a verified copy at the destination. Open the complete
directory to resume, as described under [restart](#restart).

PostgreSQL stores refuse `backup`. Use `pg_dump` on the engine's schema,
which also reads every table in one transaction and so holds one epoch:

```text
pg_dump --schema=<schema> --format=custom --file=escapement.dump <url>
pg_restore --dbname=<url of the new database> escapement.dump
```

With TimescaleDB, follow its backup instructions, which wrap `pg_restore` in
`timescaledb_pre_restore()` and `timescaledb_post_restore()`.

## Direct SQL

Use the snapshot API so epoch and history queries stay identical across
backends. PostgreSQL allows concurrent external SQL readers; the DuckDB directory
has one owner. Never write directly to tables—all
mutations must go through engine requests.
