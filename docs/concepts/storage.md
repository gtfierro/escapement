# Storage and history

The engine keeps its state in two forms:

- **In memory:** the current snapshot, built for fast reads and cheap copies.
- **On disk:** an append-only log of every change ever published.

The log is the only durable copy. Everything else, including the in-memory
state after a restart, is derived from it.

## In memory: snapshots share structure

An epoch copies the published snapshot and writes into the copy (stage 2 of
[an epoch](epochs.md#inside-one-epoch)). Readers may hold old snapshots for as
long as they like. Both are only affordable if a copy is nearly free.

A snapshot maps each stream to an ordered map from `(time, sample)` to its
reading. Both the map of streams and each stream's map are persistent trees
([`imbl::OrdMap`](https://docs.rs/imbl)): copying one takes constant time,
however many streams or rows it holds, and writing a key copies only the path
from the root to that key.

```{figure} ../_generated/diagrams/snapshots.svg
:label: fig-snapshots
:alt: Two roots, epoch 1 and epoch 2. Epoch 1 points to streams B, mean, and A; epoch 2 points to A, a new B, and a new mean. Stream A and its row are shared by both. The new B and new mean nodes and their rows B at 2s equals 10 and mean at 0s equals 15 are new, drawn bold.

Epochs 1 and 2 share everything the correction did not touch. Only B's and the
mean's paths are new (bold). A reader holding epoch 1 keeps a complete tree at
no extra cost; the old nodes are freed when it lets go.
```

So:

- **Candidates are cheap.** An epoch costs memory only for what it changes.
- **Pinned snapshots are cheap.** A held snapshot costs only the nodes later
  epochs replaced.
- **Range reads are ordered.** Reading one stream's time range walks its map,
  merged with the runs below it.

Under the map, each stream also keeps sorted arrays of rows, its runs,
shared by every snapshot and never modified. Opening the engine loads each
stream as one run, and the map holds only writes since: new rows, corrections,
and deletions that hide a run's rows. A tree built in time order fills its
nodes only halfway, so the engine moves rows out of it as they accumulate:

- **Appends** after a stream's last run move to a new run once they number an
  eighth of the stream's runs, between 256 and 16,384 rows. Each row is copied
  once, and older runs not at all.
- **Corrections and deletes** inside the runs stay in the map until they
  number a quarter of the stream. Then every row is copied into one run.

A row costs about 66 bytes in a run and twice that in the map, so a running
engine holds its history almost as compactly as a reopened one. Snapshots that
hold the old runs keep them until they are dropped.

All current rows must fit in memory. This is the main scaling limit today.

## On disk: one log

The database stores readings only as signed changes, in one table, `changes`,
ordered by `(epoch, ordinal)`. Two SQL views derive everything else
([](#fig-storage)).

```{figure} ../_generated/diagrams/storage.svg
:label: fig-storage
:alt: A changes table lists epoch 1 inserting A 20, B 30 and mean 25, and epoch 2 retracting B 30, inserting B 10, retracting mean 25 and inserting mean 15. A lead window derives the versions view, with since and until epochs per value. Filtering until is NULL gives the readings view A 20, B 10, mean 15. Filtering since at most 1 and until greater than 1 gives the state as of epoch 1: A 20, B 30, mean 25.

The running example on disk. `versions` pairs each insert with the epoch of
that key's next change, giving the interval `[since, until)` when the value was
current. `readings` keeps the open intervals. A past epoch is a filter.
```

A reading **as of epoch E** is the version with `since ≤ E` and `until` empty
or greater than E. There is no separate history table, and no "current" table
that could drift from the log.

On open, the engine scans `changes` once and keeps each key's last change. That
rebuilds the snapshot. Requests still in the inbox are simply the next epoch's
input. Recovery needs no checkpoint or replay log.

The same tables work in DuckDB (a file path) or PostgreSQL (a `postgres://`
URL). See [storage backends](../reference/operations.md#storage-backends).

## Reading history

Three calls, each over a half-open event-time range `start ≤ time < end`:

| Call | Returns |
| --- | --- |
| `snapshot.query(stream, start=, end=)` | rows of one published epoch, from memory |
| `engine.query(stream, start=, end=, epoch=E)` | rows as epoch E published them |
| `engine.versions(stream, start=, end=)` | every value each key has had, with `since_epoch` and `until_epoch` |

```python
>>> [r.value for r in engine.query("urn:room:r:mean", epoch=1)]
[25.0]
>>> [(v.value, v.since_epoch, v.until_epoch) for v in engine.versions("urn:room:r:mean")]
[(25.0, 1, 2), (15.0, 2, None)]
```

## Provenance

Why does the mean hold 15? The engine answers at three levels.

**The plan says what could produce a row.** It declares every operator, its
inputs, and its outputs. Each activated plan is stored with its epoch.

**The epochs feed says what ran.** `engine.epochs()` lists, per epoch, the
applied frontier, any plan activated, and each operator that ran, with how many
groups it evaluated and rows it changed:

```python
>>> engine.epochs()[1]
{'epoch': 2, 'applied_through': 3, 'activated': None,
 'executions': [{'operator': 'room-mean', 'version': '1', 'groups': 1, 'changed_rows': 2}]}
```

**`explain` says exactly which rows.** `engine.explain(stream, time, epoch=E)`
finds the operator and group that own the row and rebuilds that group's input
as of E. The result is exactly what the function received:

```python
>>> e = engine.explain("urn:room:r:mean", 0)
>>> e["derivation"]["operator"], [r["reading"]["data"]["value"] for r in e["derivation"]["rows"]]
('room-mean', [20.0, 10.0])
```

Explain those inputs the same way to walk upstream. Row lineage is recomputed,
not stored: storing it would multiply storage by every operator's fan-in, while
recomputing costs one group's read. Python modules are identified by digest,
not stored, so reproducing an old output also needs the module's bytes.

## Following the engine

Two append-only feeds let other systems follow the engine:

- `changes(epoch=, ordinal=)`: signed rows after an exclusive cursor, for every
  stream. Start at `(0, 0)`.
- `epochs(epoch=)`: provenance records after an epoch.

A consumer, such as a time-series sink, stores its cursor **in the same
transaction** as what it wrote. After a crash it resumes from the cursor and
rewrites the same records. Records never change, so the replay is harmless. The
engine keeps no per-consumer state, and a slow consumer never slows it down.
[`examples/provenance_graph.py`](../../examples/provenance_graph.py) mirrors the
`epochs` feed into RDF this way.

## What is kept

| State | Kept |
| --- | --- |
| Applied request payloads | deleted by the epoch that applies them |
| Retry identities | at least the last `retry_window` (100,000) |
| Change log, plans, provenance | forever; no pruning yet |

Because nothing is pruned, `versions`, `query(epoch=)`, and `explain` reach back
to the first epoch. Archiving old history is
[future work](../design/future-work.md#tiered-history).
