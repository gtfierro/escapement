# Storage

## Tables

The database is the sole store—Escapement keeps no separate in-memory copy of
published readings. It stores ordinary tables in DuckDB or PostgreSQL:

```text
Data:    readings (stream, event_time, value, text, since)   -- current version per key
         history  (stream, event_time, value, text, since, until) -- replaced/deleted versions
         streams  (id, name, kind)                           -- id -> name, source|derived

Plan:    templates, instances, bindings                      -- versioned by (since, until)
State:   maintenance (frontier, error, since, until)         -- staleness & failure records
Control: log, log_state, epochs, store_state                 -- inbox, epoch records, pointers
Assets:  modules (by digest), catalogs (by digest)           -- immutable Python & catalog bytes
```

`store_state` holds the layout, the published epoch, the retention point, the
last request applied, and the evaluator's cursor `G` (`evaluated`): the
latest source epoch whose changes the current derived values reflect. Each
`epochs` row keeps `G` as of its epoch, and a note: for a source epoch, the
keys it wrote; for a pass epoch, the pass's kind, cursors, rows charged and
the instances whose output or record changed. This is layout 9; a store of
another layout is refused on open, and no build upgrades one.

Every reading version lives in **exactly one** of `readings` or `history`.
Separating current rows from history avoids scanning dead versions on current
reads (roughly 20× faster for day-scale scans).

> Note: SQL tables name the columns `event_time` and `value`; the Arrow
> read/write API exposes them as `time` and `number`.

## Queries on versions

| Question | Rows |
| --- | --- |
| Current value | `readings` |
| Value as of epoch $E$ | `readings` where `since <= E` $\cup$ `history` where `since <= E AND until > E` |
| Changes made by epoch $E$ | added: `since = E`; removed: `history` with `until = E` |

PostgreSQL indexes `readings (since)`, `history (since)` and `history (until)`,
on every chunk of a hypertable with TimescaleDB, so that the changes made by a
range of epochs are found without scanning either table. DuckDB has no index:
it skips row groups by their `since` and `until` statistics, which follow the
order rows were written in.

Plan rows (`templates`, `instances`, `bindings`) and `maintenance` carry
`since` and `until` epochs the same way, so historical plans and staleness are
plain SQL queries.

## Publication

Each epoch commits in one database transaction:

1. Move every rewritten or deleted key from `readings` to `history` with
   `until = E`.
2. Insert the epoch's new versions into `readings` with `since = E`.
3. Write the `epochs` row, update `maintenance` and `store_state` (`G`, in
   a pass epoch), and clear
   the applied requests' payloads in `log` (retaining recent request identities
   for deduplication).

An epoch that activates a plan also ends the plan rows the new plan lacks and
adds the rows it has, and ends the records of the instances it removes. Plan
rows and records are written set-based, as readings are: the keys of the rows
to end go to a temporary table and one `UPDATE ... FROM` ends them, so an
activation that changes all 30,079 instances of a plan costs one statement per
table rather than one per row.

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
| `describe(streams)` | `kind`, owning `instance`, and staleness `behind` (`NotFound` on unknown stream) |
| `plan()` | Active plan JSON as of the snapshot |
| `changed_since(epoch, streams)` | Event-time intervals differing between `epoch` and this snapshot |
| `versions(streams, start, end, after)` | Visible versions (`since`, `until`); with `after`, only versions that began or ended after `after` |
| `plan_versions(after)` | Plan table rows with `since` and `until` |
| `catalog()` / `catalog_revision` | Opaque application catalog bytes and SHA-256 digest at this epoch |
| `applied` | Sequence of the last request reflected by this snapshot |

## Retention

By default nothing is deleted and every epoch stays readable.
`engine.prune(before)` advances the **retention point** $H$ and deletes
`history` rows with `until <= H` (versions that ended at or before $H$):

- Current values in `readings` are untouched.
- `snapshot(e)` for $e < H$ raises `Refused`.
- A stale instance whose `reflects < H` recomputes in full on its next run.
- $H$ never advances past any pinned epoch: a live `Snapshot`, an unconsumed
  `Batches` stream, the evaluator's cursor `G`, the cursor a build pass in
  progress read at, or a stale instance's `reflects`.

```{figure} _generated/diagrams/retention.svg
:label: fig-retention
:alt: Nine published epochs numbered 1 through 9. prune(7) was requested, but a pin at epoch 5 holds the retention point H at 5. Epochs 1 through 4 are pruned (history with until <= 5 deleted, snapshot refused); epochs 5 through 9 remain readable until the pin drops.

Retention and pins. `prune(7)` stops at $H = 5$ while epoch 5 is pinned; once the pin drops, retention can advance to 7.
```

Opening with `history_epochs=N` automates pruning after each published epoch
to retain the last $N$ epochs. A failed prune leaves $H$ unchanged and surfaces
in `status()["prune_fault"]` until a later prune succeeds.

## Backup

`engine.backup(path)` copies a DuckDB store into a new DuckDB file and
returns the epoch the copy holds. The copy is that one published epoch,
whole: `readings`, `history`, the plan, `maintenance`, the `epochs` records,
and the requests pending then, still pending. `Engine.open(path)` on the
copy resumes at that epoch, as a [restart](#restart) does.

The copy runs on a connection of its own, in one transaction:

```text
ATTACH '<path>' AS escapement_backup_N
BEGIN
  SELECT published FROM store_state         -- fixes the snapshot: epoch E
  COPY FROM DATABASE <store> TO escapement_backup_N (SCHEMA)
  COPY FROM DATABASE <store> TO escapement_backup_N (DATA)
COMMIT
CHECKPOINT escapement_backup_N; DETACH escapement_backup_N
```

Each epoch publishes in one transaction, and a DuckDB transaction reads one
snapshot for its whole life, so every table in the copy is as of epoch $E$.
Readers never block writers in DuckDB: the driver and the evaluator keep publishing
while the copy runs, and epochs after $E$ are not in it. Until the copy
commits, DuckDB keeps the rows those epochs replace. DuckDB's thread count
belongs to the whole database, not a connection, so the copy shares the
store's threads.

A path that already exists, or has a `.wal` beside it, is refused. A copy
that fails removes what it wrote.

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
backends. PostgreSQL allows concurrent external SQL readers; DuckDB allows
only the engine's process to open the file. Never write directly to tables—all
mutations must go through engine requests.
