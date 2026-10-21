# Storage, history, and provenance

The engine keeps the same state in two forms. **In memory**, it holds the
current snapshot, organized for fast reads and cheap copies. **On disk**, it
holds an append-only log of every change ever published. The log is the only
durable copy of the data. Everything else is derived from it, including the
in-memory state after a restart. This chapter covers both forms and the read
APIs built on them.

## In memory: snapshots that share structure

A snapshot maps each stream to an ordered map from `(time, sample)` to its
reading. The maps are *persistent* data structures
([`imbl::OrdMap`](https://docs.rs/imbl)). Cloning one takes constant time, and
writing a key copies only the path from the root to that key.

```{figure} ../_generated/diagrams/snapshots.svg
:label: fig-snapshots
:alt: Two roots, epoch 1 and epoch 2. Epoch 1 points to streams B, mean, and A; epoch 2 points to A, a new B, and a new mean. Stream A and its row are shared by both. The new B and new mean nodes and their rows B at 2s equals 10 and mean at 0s equals 15 are new, drawn bold.

Structural sharing between epochs 1 and 2. B's correction and the new mean
copy only their own paths, shown bold. Stream A is shared. A reader holding
epoch 1 keeps a complete, unchanging tree at no extra cost. The old B and mean
nodes are freed once no reader holds epoch 1.
```

This structure is what makes the epoch protocol cheap:

- **Candidates are cheap.** An epoch clones the published snapshot and writes
  into the clone. Readers keep the original.
- **Pinned snapshots are cheap.** A snapshot you hold stays valid however many
  epochs follow. It costs memory only for the nodes that later epochs replaced.
- **Range reads are ordered.** `snapshot.query(stream, start=, end=)` walks one
  stream's map between two keys and never scans other streams.

All current rows must fit in memory. This is the main scaling limit today.

## On disk: one log, two views

The database stores rows only as **changes**. Each epoch appends its signed rows
in one transaction, ordered by `(epoch, ordinal)`. Two SQL views derive
everything else, as [](#fig-storage) shows.

```{figure} ../_generated/diagrams/storage.svg
:label: fig-storage
:alt: A changes table lists epoch 1 inserting A 20, B 30 and mean 25, and epoch 2 retracting B 30, inserting B 10, retracting mean 25 and inserting mean 15. A lead window derives the versions view, with since and until epochs per value. Filtering until is NULL gives the readings view A 20, B 10, mean 15. Filtering since at most 1 and until greater than 1 gives the state as of epoch 1: A 20, B 30, mean 25.

The running example on disk. `changes` is the only table holding readings.
`versions` pairs each insertion with the epoch of the same key's next change
(SQL `lead()`), giving the interval `[since, until)` during which that value was
current. `readings` holds the rows still current. Any past epoch is a filter on
the same view.
```

So **a reading as of epoch E** is the version with `since ≤ E` and `until`
either empty or greater than E. No separate history is written, and there is no
"current table" that could drift out of sync with the log. A correction ends one
version and starts the next in the same epoch. A deletion only ends one.

A reading's value is in one of two columns: `value` for a number, `text` for
text. Exactly one is set on each row, so a stream that switches between the two
keeps one history.

The other tables are small bookkeeping:

| Table | Holds |
| --- | --- |
| `state` | schema version, published epoch, applied frontier, next sequence |
| `pending` | payloads of accepted, not yet applied requests; deleted when applied |
| `retries_0`, `retries_1` | recent retry identities, rotated in two generations |
| `stream_kinds` | which streams are sources and which are derived |
| `plans`, `definitions` | digests that keep plan IDs and operator versions immutable |
| `epochs`, `activations`, `executions` | the provenance of each epoch (below) |

Opening a database loads the current rows and the latest plan into memory. It
gets those rows by scanning `changes` once in feed order and keeping each key's
last change, which gives what `readings` would without its window's sort over
all of history. Requests still in `pending` are simply the next epoch's input.
Recovery needs no separate replay log and no checkpoint.

### PostgreSQL

The same tables and views can live in PostgreSQL. Open the engine with a URL
in place of a path:

```python
Engine("postgres://user@host/plant?options=-csearch_path%3Descapement")
```

The tables go in the connection's current schema, which must exist; choose it
with `search_path` as above to keep several stores in one database. Everything
above holds unchanged: one epoch is one transaction, opening replays `changes`
(streamed with binary `COPY`), and the history API reads the `versions` view.
The differences are in the schema, not the logical relation:

- **Ownership.** The engine holds a session advisory lock on its database and
  schema. A second engine, in this process or another, is refused. The lock is
  released when the connection closes, including when the owner exits.
- **Indexes.** `changes` has a primary key on `(epoch, ordinal)` for the
  feed cursor and an index on `(stream, event_time, sample, epoch, ordinal)`
  that history reads use below the view's window. Maintaining them makes
  publishing slower than in DuckDB.
- **Types.** PostgreSQL has no unsigned integers, so epochs, sequences,
  revisions and qualities are `BIGINT`. Sorted text collates as `"C"`, so
  results come back in the same byte order as from DuckDB.

The PostgreSQL client is built with the `postgres` cargo feature, which the
Python wheel enables. Connections are unencrypted (no TLS), and a lost
connection fails the engine's next call rather than reconnecting: reopen the
engine to recover.

## Reading history

Three calls cover the history API. All of them take a half-open event-time
range, `start ≤ time < end`.

| Call | Returns | Served from |
| --- | --- | --- |
| `snapshot.query(stream, start=, end=)` | current rows of one published epoch | memory |
| `engine.query(stream, start=, end=, epoch=E)` | rows as published by epoch E | memory for the latest epoch; otherwise `versions` |
| `engine.versions(stream, start=, end=)` | every version, each with `since_epoch` and `until_epoch` | `versions` |

For the running example:

```python
>>> [(r.value, r.revision) for r in engine.query("urn:room:r:mean", epoch=1)]
[(25.0, 1)]
>>> [(v.value, v.since_epoch, v.until_epoch) for v in engine.versions("urn:room:r:mean")]
[(25.0, 1, 2), (15.0, 2, None)]
```

A reading's `revision` identifies what last changed it materially: the inbox
sequence for a source row and the epoch for a derived row. Rewriting an
identical value keeps the old revision.

## Provenance: what produced each row

The engine records provenance at two levels and recomputes a third on demand.

**The plan is structural provenance.** It declares every operator, version,
input, and output. Each activated plan is stored with the epoch that
activated it.

**The epochs feed is execution provenance.** For each epoch,
`engine.epochs(epoch=after)` returns its applied frontier, the plan it
activated (if any), and every operator that invoked its function, with the
number of groups evaluated and output rows changed:

```python
>>> engine.epochs()
[{'epoch': 1, 'applied_through': 2, 'activated': {'digest': '…', 'plan': {…}},
  'executions': [{'operator': 'room-mean', 'version': '1', 'groups': 1, 'changed_rows': 1}]},
 {'epoch': 2, 'applied_through': 3, 'activated': None,
  'executions': [{'operator': 'room-mean', 'version': '1', 'groups': 1, 'changed_rows': 2}]}]
```

**Row-level lineage is recomputed, not stored.** `engine.explain(stream, time,
epoch=E)` loads the plan active at E, finds the operator and group that own the
row, and rebuilds that group's input from the `versions` view as of E. The
result is exactly what the function received:

```python
>>> e = engine.explain("urn:room:r:mean", 0)
>>> e["reading"]["data"]["value"], e["derivation"]["operator"], e["derivation"]["group"]
(15.0, 'room-mean', 0)
>>> [(r["reading"]["key"]["stream"], r["reading"]["data"]["value"]) for r in e["derivation"]["rows"]]
[('urn:sensor:a', 20.0), ('urn:sensor:b', 10.0)]
```

Inputs can be explained the same way, at the same epoch, to walk upstream. A
source reading has no derivation. Storing lineage per row would multiply storage
by the fan-in of every operator. Recomputing it costs one group's read.
Python modules are identified by digest, not stored, so reproducing an old
output also needs that module's bytes.

## Feeds for external consumers

Two append-only cursors let other systems follow the engine without coupling to
it:

- `changes(epoch=, ordinal=, limit=)` returns signed rows after an exclusive
  `(epoch, ordinal)` cursor, for sources and derived streams alike. Start at
  `(0, 0)`.
- `epochs(epoch=, limit=)` returns provenance records after an epoch.

A consumer such as a time-series sink or an RDF provenance mirror stores its
cursor **in the same transaction** as the data it wrote. After a crash it
resumes from that cursor and rewrites identical records. Records never change,
so replays are idempotent. The engine needs no acknowledgements, serves any
number of consumers, and is not slowed by a consumer that lags.
[`examples/provenance_graph.py`](../../examples/provenance_graph.py) is a
reference rdflib mirror of the `epochs` feed.

## What is retained

| State | Retention |
| --- | --- |
| Applied request payloads | deleted in the epoch that applies them |
| Retry identities | at least the most recent `retry_window` (default 100,000) |
| Change log, plans, provenance | kept forever; there is no pruning yet |

Because the log is never pruned, `versions`, `query(epoch=…)`, and `explain`
reach back to the first epoch. Archiving old history to object storage, with the
logical relation unchanged, is [future work](../design/future-work.md#tiered-history).
