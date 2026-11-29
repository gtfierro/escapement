# Storage

## Tables

The database is the store. Escapement keeps no copy of published readings.
It writes ordinary tables in DuckDB or PostgreSQL and leaves caching,
compression and indexing to the database.

```text
readings (stream, time, number, text, since)
history  (stream, time, number, text, since, until)
streams  (id, name, kind)
```

- `readings` holds the current version of every key, one row per key.
- `history` holds every version that has been replaced or deleted.
- `streams` maps stream ids to names and kinds.

Each version is in exactly one of `readings` and `history`.

Current versions have their own table because nearly every read wants them.
Picking the latest version out of a single table of all versions made a
day's average over every stream about twenty times slower.

## Queries on versions

Each question the engine asks about versions is one query:

| Question | Rows |
| --- | --- |
| Current value | `readings` |
| Value as of epoch E | `readings` with `since <= E`, and `history` with `since <= E < until` |
| Changes made by epoch E | added: versions with `since = E`; removed: `history` rows with `until = E` |

## Plan tables

The plan is stored the same way, in `templates`, `instances` and `bindings`.
Each row carries the epochs it was active. These tables are small, so active
and ended rows share one table each. Which streams feed which outputs, as of
any epoch, is a SQL join.

## Publication

An epoch publishes in one transaction:

1. Each key the epoch rewrote or deleted has its row moved from `readings`
   to `history`, with `until` set to the epoch.
2. The epoch's new versions are inserted into `readings`, with `since` set
   to the epoch.
3. The epoch record and maintenance records are written, and the applied
   requests are removed from the log.

```{figure} _generated/diagrams/versions.svg
:label: fig-versions
:alt: The readings and history tables before and after epoch 3 in the tank example. After epoch 2, readings holds probe_1 at 09:00:10, probe_2 at 09:00:40, tank_a.mean at 09:00 with value 21.0 and tank_a.alarm at 09:00 with 0, all since epoch 2, and history is empty. Epoch 3 inserts probe_1 at 09:00:50 with 33.0 and tank_a.mean 25.0, both since 3, and moves the old mean row to history with until 3. A snapshot at epoch 2 still reads 21.0 by combining both tables; a snapshot at epoch 3 reads 25.0.

The tables after epoch 2 and after epoch 3. Epoch 3 inserts the late reading and the new mean, and moves the old mean to `history` with `until = 3`.
```

A SQL reader therefore sees whole epochs. Rows staged by a refresh live in a
separate table until an epoch moves them in with the same steps.

## Restart

Opening a store reads the last published epoch from the database. Nothing is
replayed and no function is called. Requests still in the log become the
next epoch's input. An epoch that never committed leaves no trace.

## Snapshots

Every read is made on a snapshot:

| Call | Snapshot |
| --- | --- |
| `snapshot()` | The latest published epoch |
| `snapshot(epoch)` | An earlier epoch, back to the retention point |
| `snapshot(after=receipt)` | The first epoch that includes that request; waits for it |

All reads on one snapshot see the same epoch. A reader queries the tables as
of its epoch, so readers never wait for the epoch driver, and the driver
never waits for readers.

## Reading readings

```text
read(streams, start, end, limit, newest_first, values)
```

`read` returns every reading of each stream in `[start, end)` as Arrow
record batches with columns stream, time, number and text, ordered by stream
and time. `limit` applies per stream, so one call returns the newest value of
every stream, or every stream's value at a past time. `values` keeps only the
numbers or only the text, and applies before `limit`: the newest number of a
stream is found however much text was written after it.

A stream exists once a request puts a reading in it. A name no stream has
reads as a stream with no readings, so a reader can name a stream before its
first reading arrives.

The engine returns readings as stored. Aligning or resampling streams is
computation: do a one-off in the caller's dataframe library, and make a
result worth keeping into a template.

## Other reads

| Call | Returns |
| --- | --- |
| `extent` | Which streams have readings in a range, with counts and first and last times; a name no stream has is left out |
| `describe` | Each stream's kind, and for derived streams whether they are current; a name no stream has is refused |
| `plan` | The plan as of the snapshot |
| `changed_since(epoch)` | The event-time intervals that differ between that epoch and this one |
| `versions(after=epoch)` | Every version that began or ended after that epoch |
| `changes(after, skip=, limit=)` | The same changes as signed rows in epoch order, each numbered within its epoch |
| `plan_versions(after=epoch)` | The same, for plan rows |
| `applied` | The sequence of the last request the snapshot reflects |

In the tank example, `versions(after=2)` on epoch 3 returns three rows: the
late reading and the new mean, each with `since = 3`, and the old mean with
`since = 2, until = 3`. There is no alarm row, because the alarm did not
change.

## The change feed

The **change feed** is `versions(after=E)`. A consumer that holds every
version through epoch E can apply these rows, adding new versions and filling
in `until` on ended ones, to hold every version through the snapshot's epoch.
That epoch becomes its next cursor. Applying the rows and saving the cursor
in one transaction makes an interrupted pull safe to repeat.

A consumer that applies changes one at a time instead reads
`changes(after=E)`: the same rows as signed changes, a removal (weight -1) for
each version that ended and an addition (weight 1) for each that began,
ordered by epoch and numbered from 0 within each epoch. A cursor is an epoch
and an ordinal; `changes(e - 1, skip=k + 1)` resumes after change `k` of epoch
`e`. The feed is one query per page over a window of epochs, not a snapshot
per epoch, so a consumer far behind pays for the rows it takes.

A backup is such a consumer. The engine provides the feed; an outside job
pulls it into another database or into files. A store rebuilt from a copy has
no maintenance records, so it evaluates each instance once and compares.
Because functions are deterministic, nothing changes.

## Retention

By default nothing is deleted, so every past epoch stays readable. `history`
grows with every replaced reading, including each revision of a bucket that
is still filling.

`prune(before)` sets a **retention point** H and deletes `history` rows that
ended before H. Then:

- current values are unaffected;
- a read as of an epoch before H is refused, never answered wrongly;
- an instance whose record reflects an epoch before H is recomputed in full
  the next time it runs.

`prune` never moves H past an epoch something still reads: a pinned
snapshot, an Arrow stream not yet consumed, a refresh, or the epoch a stale
instance's output reflects.

An engine opened with `history_epochs=N` sets H itself. After each epoch
publishes, the driver prunes to keep the last N epochs, before it starts the
next one. Retention therefore moves only when an epoch publishes: a pin
released while the engine is idle frees its history at the next epoch. A
prune that fails leaves H where it was, which only keeps more history, and is
reported in `status()` until a later one succeeds.

## Direct SQL

The query API is the supported way to read, because it handles epochs and
history the same way on both databases. On PostgreSQL, any client can also
query `readings` and `history` directly while the engine runs. A DuckDB file
can only be opened by the engine's process. Rows written directly to the
tables are invisible to the engine; all writes go through requests.
