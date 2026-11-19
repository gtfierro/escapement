# Storage and history

The engine keeps its state in two forms:

- **In memory:** epoch-stamped versions of each key, shared by snapshots.
- **On disk:** an append-only log of every change ever published.

The log is the only durable copy. Everything else, including the in-memory
state after a restart, is derived from it.

## In memory: snapshots share structure

An epoch copies the published snapshot and writes into the copy (stage 2 of
[an epoch](epochs.md#inside-one-epoch)). Readers may hold old snapshots for as
long as they like. Both are only affordable if a copy is nearly free.

A snapshot names an epoch and shares the stream and day-block directories.
Within each block, `(time, sample)` identifies a chain of versions. The
directories and each block's write overlay use persistent trees. Snapshot
copies take constant time, and updates copy the tree paths they touch.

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

Open blocks keep sorted runs of key histories shared by snapshots.
New readings, corrections,
and deletions go into an overlay that takes precedence over the base runs.
The engine packs this overlay as it grows.

- **Appends** after a block's last run move to a new run once they number an
  eighth of the block's runs, between 256 and 16,384 keys. Each entry is copied
  once, and older runs not at all.
- **Corrections and deletes** inside the runs stay in the map until they
  reach the block's folding threshold. Then the block's histories move into
  one run. A deletion adds a tombstone to its key's history.

Sealed blocks use one UTC day per file. The engine reads their Parquet
row groups on demand and caches decoded groups by byte size. Writes to
a sealed day keep just the changed keys in an overlay. The next seal
merges the overlay with the file one row group at a time.
[Storage design](../design/storage-0.2.md)

## On disk: one log

The database logs readings in the signed `changes` table ordered by
`(epoch, ordinal)`. A file-backed DuckDB store can seal published versions
to Parquet blocks using `engine.seal()`. On open, the engine loads the
catalog and replays newer changes to build open version chains.
A correction's retraction and insertion
become one version. A plain retraction becomes a tombstone. Requests
still in the inbox supply the next epoch's input.

An as-of read at epoch E takes the most recent version with `since ≤ E`.
A tombstone means that the key is absent. The change feed finds changed
keys in sealed row groups and the index of unsealed epochs. It compares
each key's versions on either side of its publication epoch.

The same tables work in DuckDB (a file path) or PostgreSQL (a `postgres://`
URL). See [storage backends](../reference/operations.md#storage-backends).

## Reading history

Three calls, each over a half-open event-time range `start ≤ time < end`:

| Call | Returns |
| --- | --- |
| `snapshot.query(stream, start=, end=)` | rows of one published epoch |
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
