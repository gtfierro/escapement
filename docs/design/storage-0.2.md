# Storage for 0.2: a log in front of blocks

Status for Linux and DuckDB, November 2026. The engine seals published
cuts into UTC-day Parquet blocks. Recovery loads the directory and
replays typed source requests and derived versions through each epoch's
applied frontier. Reads decode selected row groups into a
shared 64 MiB cache. A correction keeps a per-key version history in a
write overlay and loads only its row group. The processor seals in the
background based on estimated unsealed bytes or age. Sealing streams one
key-aligned row group at a time. Full activations of independent pointwise
and fixed operators can opt into staging on DuckDB. Columnar open blocks
and staged publication for other epoch shapes remain design work.
0.2 can change the on-disk format and the Rust `Snapshot` API freely.

## What the engine is for

Operators are Python functions, or anything else callable, that follow one
rule: the output for a window depends only on the readings in that window and
the plan. The engine does not look inside a function, so it cannot maintain a
result incrementally. It finds the windows a change touches, hands each
function its window's rows, and compares the result with what is stored.

Storage therefore has one job: make "these streams, over this time range"
cheap to read, wherever the rows are, while writes keep arriving.

## The design

```
writes ──► log ──(an epoch runs)──► open blocks ──(a seal)──► block files
           durable                  in memory, decoded        Parquet
```

1. **The log.** Every accepted request is appended to one durable log in the
   database. Each epoch appends one more entry: its results. The log is the
   only thing written on the path of a write or an epoch.
2. **Blocks.** A stream is a sequence of blocks, each covering an aligned
   interval of event time. Source and derived streams are stored the same
   way. An epoch moves readings from the log into their streams' open blocks,
   and its operators' results into the open blocks of the derived streams.
3. **Seals.** Open blocks live decoded in memory. A seal writes them to
   files and trims the log behind them. Nothing in memory is durable on its
   own account; after a crash, the open blocks are rebuilt from the log.
4. **Versions.** A block keeps every value each key has held, stamped with
   the epoch that wrote it. A snapshot is an epoch number, and every read is
   as of an epoch.
5. **One cache** holds decoded parts of block files that reads have fetched.

## Target

**1,000 points at 1 Hz, with ten years of history**, every reading still
correctable, on a single node, with memory capped by a byte budget. The
places where 10,000 points would force a change are marked.

| Quantity | At the target |
| --- | --- |
| Raw readings | 3.15 × 10¹¹ rows |
| Ingest | 1,000 rows/s |
| Resident memory | the budget, 2 GiB in the examples below |
| Block files | about 5.4 B/row, about 1.6 TiB |
| Log | the requests and results since the last seal |
| Open | the block directory, and a replay of the log |
| Any read | the blocks its range touches |

## Versions and snapshots

A **version** is one value a key has held:

```
(stream, time, sample, since) -> value or text, quality, revision
                               | deleted
```

`since` is the epoch that wrote it. Versions are never changed or removed. A
key's value **as of epoch E** is its version with the greatest `since ≤ E`,
or nothing if that version is a deletion.

A **snapshot** is an epoch number and a constant-time copy of the open blocks
as they stood at that epoch. Every read is
`read(stream, range, as_of = epoch)`. Live windows, readers holding an old
snapshot, `query(epoch=)`, `versions` and `explain` are all this one read.
Because blocks keep every version, a snapshot at epoch E can read a file
written long after E and ignore what is newer than itself.

In DBSP's terms ([the semantic core](../../CORE.md)): the change feed is the
stream of changes, one Z-set per epoch, and the versions are its integral,
kept at every epoch and indexed by key. Each can be checked against the
other.

## The log

The log has two kinds of entry. DuckDB stores them in related tables
so it can append mutations and versions in typed columns.

- **A request**: a batch of mutations, or a plan activation, with its retry
  identity. A request is accepted once its header and its ordered
  mutations commit. Point writes, deletes, and range deletes have typed
  columns in `request_mutations`.
- **An epoch record**: the epoch number, the last request it applied, the
  final versions or tombstones its operators wrote to derived streams,
  the plan it activated if any, and its provenance. Appending this record
  is the publication. It is one transaction.

Source readings are written once, as requests. Derived results are written
once, as epoch records. Requests are logged as commands because applying them
is cheap and exact; results are logged as values because recomputing them
would run every function again and would rely on each being deterministic.

**Recovery** replays the log after the last seal. Requests are re-applied to
give the source versions, with the epoch numbers the epoch records assign.
Epoch records give the derived versions. No function runs. Requests after
the last epoch record are simply the next epoch's input.

**An epoch that fails** appends nothing. Its requests stay in the log and the
next attempt takes them again.

## Blocks

- A block holds every version of every key of one stream in one **bucket**:
  an aligned interval of event time, `[start, start + width)`. A key's
  versions sit together, oldest first.
- Buckets of one stream never overlap, and a key's bucket follows from its
  timestamp. A range read concatenates blocks without merging them.
- A block is **open** while it has versions in memory that its file lacks.
  The block receiving new readings is open, and so is an old block that has
  just been corrected.
- A block file is immutable Parquet. A seal that changes a block writes a
  new file with a new generation number. Generations are never reused, so a
  decoded copy is never stale.

### Open blocks in memory

- Readings that arrive in time order, which is nearly all of them, are
  appended to decoded columns in runs of 4,096 rows: about 44 bytes a row.
- Everything else (late readings, corrections, deletions) goes in a small
  ordered map over the columns.
- Both are shared structures, so a snapshot copies them in constant time and
  an epoch's candidate costs only what it writes.
- A read merges an open block's memory with its file, if it has one, and
  takes the union of their versions.

### Bucket width

The implementation currently fixes the width at one UTC day for all
streams. The proposed rule selects a width per stream from **1 hour, 1 day,
or 30 days**, all
aligned to the Unix epoch, so every boundary of a wider bucket is also a
boundary of the narrower ones. The aim is 50k to 500k rows per block:

| Rate | Width | Rows per block |
| --- | --- | ---: |
| 100 Hz | 1 hour | 360,000 |
| 1 Hz | 1 day | 86,400 |
| 1 per minute | 30 days | 43,200 |

- A stream's first seal picks its width from the rate of the rows it holds,
  and one day when there are too few to tell.
- Afterwards a slow rule adjusts it: when a stream's last three closed
  blocks are all far outside the aim, the width moves one step, from the
  next boundary of the wider of the two widths. Existing blocks are
  untouched.

Boundaries are fixed by time, not by row count, so there is no interval
bookkeeping, no splitting and no merging.

### Files

A block file has delta-binary-packed time, sample, `since` and revision,
byte-stream-split values, dictionary-encoded quality and text, and zstd
level 3. Decoding checks the schema and the version order, so a corrupt file
is an error, never wrong rows.

A file is divided into **row groups of about 4,096 versions**, and a key's
versions never straddle two. Point and range reads use the catalog's
key ranges to select groups. The current reader decodes all columns in
each selected group.

Files live beside the database, at
`blocks/<stream id>/<start>-<generation>.parquet`. They are ordinary Parquet,
so DuckDB and other tools can read history directly; what they see is
versions. A `BlockStore` with `put`, `get` and `delete` hides where the bytes
are, and each directory row records the location.

## Seals

The current `seal()` operation captures the published epoch on entry,
writes the dirty day blocks outside the writer lock, and atomically installs
their directory entries. That transaction trims derived versions through
the sealed epoch and source requests through that epoch's applied sequence.
Later publications may continue during encoding.

A running processor triggers the same operation at 512 MiB of estimated
unsealed versions, changed keys, and applied requests, or six hours after
the oldest unsealed publication with such data. Applied no-op requests
count toward the trigger because recovery still needs their records.
Recovered unsealed work is eligible immediately. Concurrent writes,
cache entries, and pinned snapshots also use memory.

### Target seal lifecycle

A seal starts when the open blocks reach their share of the memory budget,
or the oldest unsealed log entry reaches a maximum age, and no seal is
running:

1. At an epoch boundary C, the open blocks' memory is frozen and a new, empty
   generation starts taking writes. Reads merge both.
2. On a background thread, each frozen block is merged with its file, if it
   has one, and written as a new file.
3. One transaction swaps every changed directory row, records C as sealed,
   and drops the log up to C.
4. The replaced files are deleted, and the frozen generation is released.
   What was written goes into the cache, so recent blocks stay decoded.

- **A seal is atomic.** The files are written first and named by nothing;
  the single transaction makes them the store. A crash before it leaves
  files that no directory row names, which are deleted on open, and the log
  intact.
- **A reader takes its memory copy first and looks up files second.** It
  then finds every version up to its epoch in one place or both. A reader
  whose file was replaced under it looks the block up again.
- **A block is written once after it closes**, and a handful of times while
  it is open. How many is the dial below.
- **Log generations** would allow a seal to drop an entire generation.
  The current seal deletes the covered prefixes from the log tables.

### The dial

One setting, the interval between seals, trades memory against writes and
open time. At the target:

| Seal every | Open blocks in memory | Block writes per day | Rows replayed on open |
| --- | ---: | ---: | ---: |
| 2 hours | about 300 MiB | about 2.8 GB | 7.2M |
| 6 hours | about 900 MiB | about 0.9 GB | 21.6M |
| 24 hours | about 3.6 GiB | 0.47 GB | 86.4M |

The log itself writes about 2.9 GB a day at the target, so block writes
below a few GB a day are not the dominant cost. The examples in this
document use six hours.

## Reads

- **Every read can fail, item by item.** A failed read is an error, never a
  shorter series, and an epoch that hits one fails and retries.
- **Reads are lazy, from either end**, and hold one row group at a time.
- The engine reads a stream in five ways:
  - **Ranges**: a window's span, `query`, `explain`.
  - **Nearest rows**: an as-of input's latest row at or before a group, and
    a sequential operator's previous output. These step from block to block,
    and the directory skips blocks that cannot answer.
  - **Changes at known keys**: an epoch diffs its candidate against the
    published snapshot at the keys it wrote.
  - **Changed ranges**: the event-time ranges of a stream that changed after
    epoch A and through epoch B.
  - **Whole-stream scans**, when an activation rebinds an operator. This is
    the one read bounded by history rather than by the request.

## What stays in memory

With a 2 GiB budget at the target:

| Resident | Size |
| --- | --- |
| **Open blocks**, two generations during a seal | about 900 MiB at six hours |
| **The block directory**: per stream, a sorted list of buckets with their generation, row counts, slot extent and `since` range | 3.65M blocks × about 48 B ≈ 175 MiB |
| **The cache** of decoded row groups, by bytes | what the budget leaves |
| Row groups a reader holds | freed when it lets go |

- A live window that reaches back less than the seal interval is served
  from open blocks and what the last seal left in the cache. Steady-state
  epochs do not read files.
- The cache maps `(generation, row group)` to decoded columns. Nothing
  invalidates it. Whole-stream scans and bulk history reads don't insert, so
  they can't push out what live epochs use.
- At 10,000 points the open blocks need about 9 GiB at six hours and the
  directory about 1.75 GiB. Those are the first two places the larger target
  needs a change: a shorter seal interval with a cheaper way to write an
  open block, and a directory paged from the database.

## The change feed

`changes(epoch=, ordinal=)` returns every signed change after the cursor,
however old the cursor is. The changes of epoch F are defined by versions:
each version with `since = F` is an insertion, unless it is a deletion,
preceded by a retraction of the version it replaced. Within an epoch they
are ordered by stream, then slot.

The feed is computed from versions and from nothing else. Memory keeps, for
each unsealed epoch, the keys it wrote; for sealed epochs the directory's
`since` ranges select the blocks. Catching up costs the blocks written since
the cursor, not the size of history, and no second copy of history is kept.

## The database

DuckDB or PostgreSQL holds the log and the catalog: retry identities, plans,
provenance, each stream's widths and the block directory. All of it is small
rows. Block bytes are not stored in it: measured on DuckDB 2.0.0 with 1,000
blobs of 470 KB in one table, appending or replacing one blob made the next
checkpoint rewrite all 470 MB, and fetching one by primary key took about
240 ms.

**Open** loads the directory and replays the log. The cache starts empty.

## Staged blocks

An eligible operator rebuild merges its sorted results into the previous
histories one Parquet row group at a time. Each changed day file contains
the complete history of that stream and day through the new epoch. A
downstream operator in the epoch reads the replacement files through the
usual snapshot reader.

The publication transaction writes file references to `staged_blocks`
alongside the epoch record. Recovery loads the latest staged file for a
day and replays derived log versions after its coverage. The next seal
folds the staged days into its complete cut and retires their files when
readers release them. An interrupted attempt leaves unreferenced files
that the next open removes.

The staging design covers three workloads:

- **Bulk import.** An import is an epoch whose source versions are staged.
  The target is at least 2M rows/s; encoding alone runs at about 38M rows/s
  on one core.
- **A long epoch.** An operator recomputed over a long history stages its
  results as it goes, so the epoch's memory stays bounded however much it
  writes. See [execution for 0.2](execution-0.2.md).
- **A cached refresh.** Its private manifest keeps window replacements live
  across restarts. The applying epoch reads the completed manifest and
  stamps changed rows with its publication epoch. It publishes those
  versions, their synchronous consequences, and the refresh metadata
  together. The first implementation applies replacements through the
  regular derived-version log.
  Files can be reclaimed once neither a run nor the published store
  references them.

## Not in this design

- **A cold tier.** Moving old blocks to S3 or PostgreSQL is postponed. The
  `BlockStore` and the location in each directory row are all it needs.
- **Making long recomputes fast.** Rebuilding an ordinary operator over ten
  years of a 1 Hz stream is allowed and runs as one epoch, which holds the
  applied frontier while it reads 315M rows. Memory stays bounded; latency
  does not. [Execution for 0.2](execution-0.2.md) reports its progress, and
  offers cached operators for work that should not hold up anything else.
- **Pruning versions.** An output revised every epoch gains a version per
  epoch. The remedy is a compaction frontier: a store-wide epoch H below
  which snapshots are not readable, so a seal keeps, for each key, only its
  last version at or before H and everything after. With H at zero, which
  this design assumes, nothing is pruned.
- **Pieces.** An open block could be sealed as small files that are merged
  when its bucket closes. Block writes would then stop depending on the seal
  interval. This is the remedy if 10,000 points needs frequent seals.
- **Summaries.** A count, minimum, mean and maximum per row group, in the
  file's footer, would let a plot of a year read a few hundred numbers
  instead of every row.

## Measurements

On `deployments/BENICIA` (112 streams × 30 days at 1/min, noisy doubles),
each stream's 43,200 rows in one block, with the Rust `parquet` crate 60.1:

| Per 256k rows | Encoded | Decode | Encode | Decoded, columnar |
| --- | ---: | ---: | ---: | ---: |
| | 5.4 B/row, 1.7 MiB | 1.4 ms | 6.9 ms | 44 B/row, 11 MiB |

The same rows take 13.6 B/row in Arrow IPC with zstd and 19.4 B/row in
default Parquet. Derived streams add to all of these figures.

On DuckDB 2.0.0, with synthetic data, measured once:

- **Blobs**: the result under "The database" above.
- **A native readings table**, 1,000 streams × 6 hours at 1 Hz in arrival
  order: 8.5 B/row, and one stream's last hour in 2.1 ms. A read's cost
  grows with every stream's rows in the range, so it is not a substitute
  for per-stream blocks.

Not yet measured: reading a block file from disk, the cost of 4,096-row
groups in bytes per row, the size of a log row, and how fast the log replays.

## Milestones

1. **The block encoding and fallible reads.** Done.
2. **Versions in memory.** Open blocks as columns and a map, snapshots as
   epochs, every read as of an epoch, and the feed computed from versions.
   The SQL history views are deleted. The existing test suite passes.
3. **The log.** Requests and epoch records in one log, kept until sealed,
   and recovery by replay. The separate change table is removed.
4. **Block files.** Row groups, the `BlockStore`, the directory, seals, and
   open from the directory plus the log.
5. **Bounded memory.** The cache and budget accounting, with per-category
   metrics.
6. **Bucket widths.** The ladder and the rule that moves a stream along it.
   Until then every stream uses one day.
7. **Staged blocks**, and bulk import on them.

## Acceptance

Checked on stores of 10⁸, 10⁹ and 10¹⁰ rows, built with the bulk importer, to
show that each cost stays flat as history grows:

| Check | Target |
| --- | --- |
| Resident memory with a 2 GiB budget | under 2.5 GiB, flat across sizes |
| Open, six hours unsealed | under 10 s, flat across sizes |
| A correction a year back | published at p99 under 50 ms |
| One stream, one day, current or as of an epoch | read in under 20 ms |
| Disk on Benicia-like data | at most 8 B/row |

Measured once:

- **Soak.** 1,000 streams at 1 Hz with one operator each, for 24 h: no
  growth in memory, no file reads in steady-state epochs, and p99
  publication under 500 ms.
- **Bulk import.** At least 2M rows/s.

Correctness, on random histories of writes, corrections, deletions, seals
and crashes:

- Integrating the feed up to any epoch E gives exactly the snapshot as of E.
- A store that is sealed, killed and reopened at random points reads the
  same as one that kept everything in memory.

## Related work

| System | What this design takes from it |
| --- | --- |
| DBSP (Budiu et al., VLDB 2023) | Snapshots and changes as integral and derivative of one stream, and the feed property that follows |
| Command logging (Malviya et al., ICDE 2014) | Logging requests rather than their effects, and recovering by replay; used here for source readings, with values logged for derived results |
| Differential Dataflow's shared arrangements (McSherry et al., VLDB 2020) | One indexed, versioned structure shared by every reader, and the compaction frontier as the way to prune |
| BtrDB (Andersen and Culler, FAST 2016) | Every version of a time series kept, changed ranges between two versions as a read, and per-interval summaries |
| LSM-trees (O'Neil et al., 1996; Dayan and Idreos, SIGMOD 2018) | A write buffer with a frozen generation, and the cost model behind the dial |
| Delta Lake (Armbrust et al., VLDB 2020) | Immutable Parquet files made current by a transactional directory |
| Gorilla (Pelkonen et al., VLDB 2015) | Time-aligned blocks per series with the recent ones in memory |

Noria's partial state (Gjengset et al., OSDI 2018), where missing results
are computed when first read, bears on long recomputes.

## Open questions

- **The seal interval and the budget.** Six hours and 2 GiB are a starting
  point. Replay speed decides whether six hours meets the open target.
- **Row group size.** 4,096 rows makes one hour of a 1 Hz stream one cache
  entry. Smaller groups cost bytes per row; larger ones cost cache.
- **The width rule's thresholds.**
- **Block files under PostgreSQL.** With a PostgreSQL log and catalog, block
  files still live on the engine's disk, so the store is in two places.
  Storing them as `bytea` rows would keep it in one, if it measures well.
- **Value encoding.** ALP (Afroozeh et al., SIGMOD 2024) does much better
  than 5.4 B/row on doubles that are really decimals. Whether Benicia's are,
  and whether it can be had inside Parquet, is unmeasured.
- **Decoded width.** On Benicia, sample and quality are always zero. Leaving
  out columns that are constant across a run would take decoded rows from 44
  bytes to about 32.
- **Backup.** A store is a database and a directory of block files. A
  consistent copy needs both as of the same seal. How to take one while the
  engine runs is not designed.
- **Finding the windows a plan change affects.** When an activation changes
  an operator's inputs, the engine scans each changed stream whole. Scanning
  only the time ranges where the old and new inputs differ would bound it by
  the change.
