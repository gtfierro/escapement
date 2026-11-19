# Storage for 0.2: bounded memory at plant scale

Status: design, November 2026. Nothing here is implemented yet. No 0.1 store
needs to keep working: 0.2 changes the on-disk format and the Rust `Snapshot`
API freely, and has no migration.

## Target

**1,000 points at 1 Hz, with ten years of history**, every reading still
correctable, on a single node, with memory capped by a byte budget. The design
should degrade gracefully toward 10,000 points. The places where that larger
scale would force changes are marked.

| Quantity | At the target | Today's design |
| --- | --- | --- |
| Raw readings | 3.15 × 10¹¹ rows | |
| Ingest | 1,000 rows/s | under 1% of the 235,000/s measured in Acquirium |
| Resident memory | the budget, e.g. 1 GiB | 66 B/row, about 19 TiB |
| Change log on disk | a bounded write-ahead tail | 34 B/row, about 10 TiB |
| Chunks on disk | about 5.4 B/row, about 1.6 TiB | |
| Open | the chunk directory plus the log tail | a replay of all of history |
| `query(epoch=)`, `versions`, `explain` | the rows in the requested range | a window over the whole log |

The 5.4 B/row was measured on `deployments/BENICIA` (112 streams × 30 days at
1/min, noisy doubles). Each stream's rows were written to Parquet with delta
encoding on times and revisions, byte-stream-split floats, and zstd. The same
rows took 13.6 B/row in Arrow IPC with zstd and 19.4 B/row in default Parquet.
Derived streams add to all of these figures.

## One structure: versioned chunks

Today a stream is a `Partition`, made of immutable sorted runs plus a small
persistent overlay of recent writes. The change log is the only durable copy.

In 0.2 the runs become **chunks**, which can be on disk or in memory, and they
become the durable copy of history:

- A chunk holds one stream's rows for a contiguous key range. Cold chunks
  default to 256k rows, about 1.7 MiB encoded, which is about three days at
  1 Hz.
- A chunk keeps **every version** of the keys in its range: the slot, the
  `since_epoch`, the value, quality and revision, or a tombstone. The
  versions of one key sit next to each other. A current read takes each
  key's last version. A read as of epoch E takes the last version with
  `since ≤ E`.
- Corrections are rare, so keeping versions costs almost nothing. It means
  current state, snapshots as of an epoch, `versions` and `explain` all read
  one structure. There is no separate history store, and the log isn't needed
  for history.
- **Chunks are immutable, and their ids are never reused.** A correction never
  edits a chunk. Rewriting one produces a new chunk with a new id, and the
  directory swaps one for the other. So any copy of a chunk, decoded or cached,
  can never be stale. Holding on to it can only waste memory.

```
Partition { head: Head, chunks: Arc<Vec<ChunkRef>>, len }
Head      = resident runs + overlay   (today's Partition, limited to the live horizon)
ChunkRef  = Arc<{ id, first_slot, last_slot, rows, bytes, max_since_epoch }>   (~64 B, always resident)
```

The directory of `ChunkRef`s is part of the snapshot, a persistent structure
exactly like today's runs. A held snapshot keeps its own directory, so reads
are consistent for free, with no epoch-visibility bookkeeping in the database.
The target has about 1.2M cold chunks, so the directory takes about 80 MiB.
At 10,000 points it would be about 800 MiB. That's the first place the larger
target would need the directory paged from the database instead of resident.

## What stays in memory

| Resident | Why | Size at the target |
| --- | --- | --- |
| **The head of each stream**, back to the live horizon | Epochs at the head never read disk | 1 h × 1,000 streams ≈ 3.6M rows ≈ 240 MiB |
| **The chunk directory and per-stream summaries** | Any read can find its chunks without a query | about 80 MiB |
| **Chunks being read**, pinned by `Arc` | They're freed when the last reader drops them | the readers' working set |
| An optional **decoded chunk cache** | Repeated reads of the same old range | whatever is left of the budget |

The **live horizon** comes from the active plan. For each input stream it is
the farthest back any operator reaches from the head: the window span, a
rolling lookback, or an as-of maximum age, with a floor of one hour by
default. Rows newer than the horizon stay resident. Older rows move into
chunks, and the head's runs become a chunk once they pass the horizon.

Because the head covers everything a live window needs, steady-state epochs
never fault. Disk reads come only from three things:

- corrections and late data older than the horizon
- history reads (`query`, `versions`, `explain`, dashboards over old ranges)
- recomputes (rebinding, rebuilds, sequential repairs)

## Reading a chunk that isn't resident

Measured with DuckDB 1.4.4 and Parquet, from the database's buffer pool:

| Chunk | Encoded | Fetch | Decode | Decoded, columnar |
| ---: | ---: | ---: | ---: | ---: |
| 64k rows | 425 KiB | 0.4 ms | 1.3 ms | 1.9 MiB |
| 256k rows | 1.7 MiB | 0.8 ms | 2.4 ms | 7.5 MiB |

So a cold correction costs a few milliseconds per input stream it touches.
Decoded chunks are stored column by column, about 30 B/row, not as today's
66 B row structs.

**0.2 starts without a cache.** A read that misses the head fetches and decodes
the chunk, holds it in an `Arc` for as long as the read lasts, and drops it.
DuckDB's and PostgreSQL's own buffer pools already cache the encoded bytes.

The cache is added only if measurements show repeated decoding of the same
chunks. The likely trigger is a dashboard reading the same last week over and
over, which at 1,000 streams decodes about 3,000 chunks, roughly 7 s of decoding,
per refresh. Immutability keeps a cache simple when it comes:

- The map is keyed by chunk id, and the values are `Arc` chunks. There is no
  invalidation; a rewrite makes a new id, and the old entry just ages out.
- Eviction is CLOCK by bytes, within whatever the head and directory leave of
  the budget. Evicting only drops the cache's reference, so a reader holding
  the chunk is unaffected. Pinned bytes are counted against the budget until
  the reader releases them.
- Long scans (rebinding, rebuilds, sequential repairs, bulk history reads)
  don't insert into it, so they can't flush the useful entries.

## Writes

- **Appends** go to the head, as today.
- **A correction or delete older than the horizon** fetches its chunk to read
  the old version and diff against it, then records the change in a small
  per-stream overlay of cold edits. When a chunk has collected enough edits,
  or the cold overlay is over its share of the budget, only that chunk is
  rewritten. Today's fold, which copies the whole stream, goes away.
- **A range delete** writes one range tombstone, not a delete per key.
- **Flushes and rewrites** are encoded off the epoch thread from a pinned
  snapshot. The blob row is inserted in its own transaction, and is an orphan
  until referenced. The next epoch commit then swaps the directory entries,
  but only if the sources haven't changed since; otherwise the blob is dropped
  and the work redone later. A retired chunk's blob is deleted when its last
  `ChunkRef` drops, meaning no snapshot holds it. On open, blobs that no
  directory row references are deleted.

## Storage

- **Chunks** are Parquet blobs in the store's database: a `BLOB` in DuckDB,
  and `bytea` with `STORAGE EXTERNAL` in PostgreSQL. Encoding is
  delta-binary-packed times and revisions, byte-stream-split values, a
  dictionary for quality, and zstd. 1.6 TiB in one database is a normal size.
  A `SegmentStore` trait hides where blobs live, so moving cold chunks to
  files or object storage later doesn't need re-encoding.
- **A `chunks` table** holds the directory rows, written in the same
  transaction as the epoch that swaps them in.
- **`changes` becomes a write-ahead tail.** Open loads the directory, then
  replays only the epochs since the head was last flushed. Whole epoch ranges
  older than `wal_retention` are dropped once they're flushed. The `versions`
  and `readings` SQL views go away.

### The change feed reaches back arbitrarily far

`changes(epoch=, ordinal=)` keeps its meaning: every signed change after the
cursor, in order, with no limit on how old the cursor can be. It's served from
two places that give identical output:

- **Recent cursors** read the write-ahead tail, sequentially, as today. This is
  the fast path, and `wal_retention` sets how far back it reaches. The default
  is 7 days, about 20 GiB at the target, since the tail costs 34 B/row.
- **Older cursors** read the chunks. Every version is kept with its
  `since_epoch`, so the changes in epoch F are the versions with `since = F`
  (inserts) and the versions those replaced (retracts). Each directory entry
  records its chunk's largest `since_epoch`. A rewrite puts the new version
  beside the one it replaces, so a chunk with nothing newer than the cursor is
  skipped entirely. The cost of catching up is proportional to what changed
  since the cursor, not to the size of history.

For both paths to agree, the ordinal within an epoch is defined as (stream,
slot) order, not arrival order. The write-ahead log writes in that order too,
and a test checks that both paths produce byte-identical pages for the same
cursor. Catch-up is returned in pages, as now, so resuming a month back streams
that month's rows without holding them.

## Reads

- **`Snapshot` API.** `rows`, `range`, `get`, `readings`, `all_readings` and
  `stats` return `Result`, and iterators hold chunk `Arc`s, not borrowed
  `&Row`s. A failed read is an error. It never becomes an empty series, and an
  epoch that hits one fails and retries like any other.
- **`query(epoch=E)`, `versions`, `explain`** read the head and the chunks
  that overlap the range, as of E. Their cost depends on the range.

## Long recomputes leave the epoch path

Rebuilding one operator over ten years of one 1 Hz stream reads 315M rows.

- **Prospective activation.** `Activate { plan, from: Some(t) }` recomputes
  redefined or rebound operators only from event time t onward, and records
  the boundary in each operator's provenance. A redefinition must say either
  `from` or `rebuild`.
- **Rebuilds and backfills run as background jobs.** The job builds a shadow
  copy of the operator's outputs in event-time chunks. Live epochs keep
  publishing the current outputs and also apply new changes to the shadow.
  When the shadow catches up, the next epoch swaps it in atomically. Progress
  is durable, so a restart resumes a job. While it runs, the outputs read as
  `repair-pending`, with the job's progress.
- **Sequential repairs** that run past a group-count threshold become jobs the
  same way.

## Bulk import

Ten years through the request path at 235,000 rows/s would take about 15 days.
`Engine::import(stream, sorted batches)` writes chunks directly for ranges
with no data yet; ranges that overlap existing data merge as corrections. The
downstream operators then evaluate the imported range as a background job. The
target is at least 2M rows/s.

## Milestones

1. **Chunks and `SegmentStore`, everything still resident.** The Parquet
   chunk format, a DuckDB store and a PostgreSQL store, the resident
   directory, and the fallible `Snapshot` API. The existing test suite passes.
2. **Bounded memory.** The live horizon, flushing the head into chunks, cold
   reads with no cache, per-chunk rewrites, range tombstones, deleting
   unreferenced blobs, and budget accounting with per-category metrics.
3. **Write-ahead log.** Open from the directory plus the log tail, log
   truncation with `wal_retention`, and the change feed served from chunks
   for cursors older than the tail.
4. **History from chunks.** `query(epoch=)`, `versions` and `explain` read
   chunks, and the SQL history views are deleted.
5. **Background jobs.** `from` on activations, resumable shadow rebuilds,
   `repair-pending`.
6. **Bulk import.**
7. **Decoded chunk cache**, if milestone 2's measurements call for it.

## Acceptance

Five targets are checked on stores of 10⁸, 10⁹ and 10¹⁰ rows, built with the
bulk importer. The 10¹⁰-row store is about 54 GiB on disk. The point is to show
that each cost stays flat as history grows.

| Check | Target |
| --- | --- |
| Resident memory with a 1 GiB budget | under 1.5 GiB, flat across sizes |
| Open | under 5 s, flat across sizes |
| A correction a year back | published at p99 under 50 ms |
| One stream, one day, current or as of an epoch | read in under 20 ms |
| Disk on Benicia-like data | at most 8 B/row |

Two more targets are measured once:

- **Soak.** 1,000 streams at 1 Hz with one operator each, for 24 h: no
  growth in memory, no cold reads in steady-state epochs, and p99
  publication under 500 ms.
- **Bulk import.** At least 2M rows/s.

## Open questions

- **`wal_retention` default.** Seven days of fast catch-up is a guess at how
  long an Acquirium consumer stays offline. Any older cursor still works, just
  more slowly.
- **Horizon floor and chunk size.** One hour and 256k rows are guesses, to be
  tuned once milestone 2 can measure.
