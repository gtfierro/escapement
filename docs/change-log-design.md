# The change log and sorted readings: design for step 4

This settles the details that step 4 of the [scaling plan](scaling-plan.md) left
open. Nothing here is built yet. It is written to be reviewed before any code
changes.

File and line references are to `scaling/step-3` at `f1baec7`. **This is an unfinished draft.** The
work stopped before the experiments against the backup ran; "Status of this document"
near the end says what is reasoned and what is measured, and each section marks the
numbers it still lacks. Measurements marked **[measured]** were taken for this document;
the scripts, and the results so far, are in `/home/gabe/data/escapement-step4/`
(`results.md`). They use DuckDB 2.0.0, the engine's bundled version.

## The design in one picture

Three facts carry the design.

1. **A commit appends; it never moves a row.** The publisher works out an epoch's net
   change in SQL against the published state and appends it to the change log, in
   arrival order, each row stamped with the epoch. A delete is a row with no value.
2. **Settling takes a prefix of epochs.** A separate upkeep connection moves every
   change-log row up to an epoch `S` into `readings` (newest versions, sorted by week,
   stream and time) and `history` (replaced versions), in one transaction. `S` never
   passes the evaluator's cursor, so "what changed since `G`" is the change log alone.
3. **A read lays the change log over the settled tables.** Per key, the newest version
   at or before the read's epoch wins. Because settling takes a prefix, every change-log
   row is newer than every settled row of its key, and the read is today's `as_of` less
   the keys the log holds, plus the log's newest version of each.

```text
                       publisher                         upkeep thread
writes ──► net change ──► change_log ─── since <= S ───► readings (sorted, by week)
           (SQL, at          (arrival order,              history  (replaced versions)
            commit)           stamped since)
                                │
read at E ──► readings ∖ keys in change_log(since <= E)
              ∪ history(since <= E < until)
              ∪ newest change_log row per key (since <= E), unless a delete
```

Stream lifetimes, retention by duration and PostgreSQL's tables hang off these three.

---

## 1. Tables

Layout 10 changes four tables and adds three. Everything else is layout 9's.

```sql
-- A stream lives from the epoch that added it to the one that ended it.
-- A name has at most one living stream; a name used again gets a new id.
CREATE TABLE streams (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, kind VARCHAR NOT NULL,
                      since BIGINT NOT NULL, until BIGINT);
-- Settled: each key's newest version, sorted by (week, stream, event_time) within
-- each batch settling appends. No key or index on DuckDB.
CREATE TABLE readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                       value DOUBLE, text VARCHAR, since BIGINT NOT NULL);
-- Settled versions that a newer one replaced, kept for the retention window.
CREATE TABLE history (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                      value DOUBLE, text VARCHAR, since BIGINT NOT NULL,
                      until BIGINT NOT NULL);
-- Not settled: every change after the settled epoch, in arrival order. A row with
-- value and text both NULL is a delete.
CREATE TABLE change_log (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                         value DOUBLE, text VARCHAR, since BIGINT NOT NULL);
-- Written only by the upkeep connection: the retention point.
CREATE TABLE upkeep_state (retention BIGINT NOT NULL);
-- Written only by the upkeep connection, DuckDB only: sorted batches per week.
CREATE TABLE weeks (week BIGINT NOT NULL, batches INTEGER NOT NULL);
```

- `store_state` loses `retention` (it moves to `upkeep_state`, section 5).
- `streams` loses `UNIQUE` on `name` and gains `since` and `until` (section 6).
- The settled epoch is not stored: it is the oldest `since` in the change log less one,
  or the published epoch when the log is empty.
- The change log is not the request `log` (layout 9's table of requests whose identity
  is kept). The names are close; the code calls the new one `change_log` throughout and
  never "log".

No migration: a layout-9 store is refused on open, as layout 8 is today, and
`acquirium migrate` copies readings into a fresh one (section 10).

## 2. Reading

### The rule

A read at epoch `E` takes, for each key, the newest version stamped at or before `E`,
and leaves the key out if that version is a delete. Settling moves a prefix of epochs
(section 4): it takes every change-log row with `since <= S` and nothing after. Three
facts follow, and they make the SQL simple:

1. Every change-log row is newer than every settled version of its key.
2. A settled version visible at `E` is in `readings` (`since <= E`) or in `history`
   (`since <= E < until`), never both, as today.
3. `history` and the change log never both answer: a `history` row has `until <= S`, so it
   is visible only at `E < S`, where no change-log row (`since > S`) is.

So the settled answer is today's `sql::as_of` (`store/sql.rs:160-167`), less the
`readings` rows whose key has a change-log row at or before `E`, plus the newest such
change-log row of each key unless it is a delete:

```sql
-- sql::as_of(E, columns, P, values) in layout 10 (DuckDB)
SELECT {columns} FROM readings r
  WHERE (P) AND since <= E {values}
    AND NOT EXISTS (SELECT 1 FROM change_log c        -- DuckDB plans this as a hash anti-join
                    WHERE (P) AND c.since <= E
                      AND c.stream = r.stream AND c.event_time = r.event_time)
UNION ALL
SELECT {columns} FROM history
  WHERE (P) AND since <= E AND until > E {values}
UNION ALL
SELECT {columns} FROM (
  SELECT stream, event_time, value, text FROM change_log
  WHERE (P) AND since <= E
  QUALIFY row_number() OVER (PARTITION BY stream, event_time ORDER BY since DESC) = 1)
WHERE (value IS NOT NULL OR text IS NOT NULL) {values}
```

`P` is the predicate `sql::select` already writes, constants only, so DuckDB prunes the
row groups of all three tables by `stream`, `event_time` and `since`. The `values` filter
on the change log is applied after the newest version is chosen: a key whose newest
version is text must not show an older number. A delete row is a row with both `value`
and `text` `NULL`, which no stored reading can be.

Every read the engine makes wraps `as_of`, so this one function is most of the read path:

| Read | Today (`store/duck.rs`) | Layout 10 |
|---|---|---|
| `range`, up to 8 intervals | `as_of` with an exact predicate, `ORDER BY stream, event_time` (`1380-1427`) | the same, on the new `as_of` |
| `range`, more intervals | the hull and a stream list, then `ASOF JOIN requests` to keep only the intervals | the same: the join runs on the merged rows |
| `edges` (newest or oldest first) | windows widening from the requested end; `arg_max(..., limit)` per stream up to 32 rows, `row_number()` beyond (`228-320`, `1547-1592`) | the same |
| `extent`, `counts` | `count`, `min`, `max` over `as_of` (`1594-1654`) | the same |
| `stream_range` | `as_of` streamed in pages (`1429-1541`) | the same |
| a past epoch | `E` below the published epoch | the same; the change log answers only when `E > S` |

`DuckStore::times` (`duck.rs:559-579`), the bound for edge searches from an unbounded
end, also takes the change log's `min` and `max`.

### What changed

The evaluator asks with `after = G` and settling never passes `G`, so its question is the
change log alone, in arrival order, which DuckDB prunes by `since`:

```sql
-- Store::changed_since(after, through) when after >= S
SELECT stream, count(*), min(event_time), max(event_time)
FROM change_log WHERE since > {after} AND since <= {through} GROUP BY stream
-- then the bucket query of duck.rs:1726-1731 over the same rows
```

The count becomes the rows written: a key changed in three epochs counts three, and a
replaced key counts once where today it counts twice (the ended version and the new
one). It only sizes work. `Store::changed(streams, after, through)` with `after < S`
(a record's `reflects`, or the public `changed_since` from an old epoch) adds today's
`touched` over `readings` and `history` (`sql.rs:181-190`); it names its streams, and
on the sorted table a stream is a few row groups a week. The store knows `S` in memory:
on open it is the oldest `since` in the change log less one, or the published epoch when
the log is empty, and every settle raises it.

### Versions

`Store::versions` reports each version with its `until`. A settled `readings` row ends at
the first change-log row of its key; a change-log version ends at the next one:

```sql
WITH l AS (SELECT stream, event_time, value, text, since,
                  lead(since) OVER (PARTITION BY stream, event_time ORDER BY since) AS next
           FROM change_log WHERE (P) AND since <= {through}),
     f AS (SELECT stream, event_time, min(since) AS first FROM l GROUP BY ALL)
SELECT r.stream, r.event_time, r.value, r.text, r.since, f.first AS until
  FROM readings r LEFT JOIN f USING (stream, event_time) WHERE (P) AND r.since <= {through}
UNION ALL
SELECT stream, event_time, value, text, since, CASE WHEN until <= {through} THEN until END
  FROM history WHERE (P) AND since <= {through}
UNION ALL
SELECT stream, event_time, value, text, since, next FROM l
  WHERE value IS NOT NULL OR text IS NOT NULL
-- with `after`, each half keeps the versions that began or ended in (after, through]
```

> **Not measured yet.** This SQL against today's on a layout-10 copy of the backup with a
> 6-hour change log (75 million rows: epochs 17800 to 18353, the 2023 import among them)
> and with the live log alone (about 196,000 rows), for one stream's life and day, the
> largest stream, 300 streams over a day and an hour (the ASOF path) at the published
> epoch and at 18000 and 17500, newest 1 and 1,000 of 300 streams, `extent`, "what changed"
> over 1, 53 and 553 epochs, and three weekly input slices. Scripts: `build_l10.py`,
> `bench_reads.py`, `run_reads.sh`, `stamp_scan.py` (how well `since` prunes on the sorted
> table). Whether the change log needs its own ordering or index is open until then; the
> design assumes it does not on DuckDB (arrival order already clusters it by `since`, and
> live rows by recent event time).

## 3. Writing

### The commit appends its net change

Today the driver reads the published readings each write touches (`view::apply`,
`series/view.rs:261-275`), works out the net change in memory (`Changes`, before and after
per key), and publication moves every replaced key from `readings` to `history`, deletes
it from `readings` and inserts the new version (`store/duck.rs:699-760`,
`store/pg.rs:561-624`).

In layout 10 the driver reads nothing. It resolves the epoch's ops in order in memory,
which needs no store: the last put of each key, and the delete ranges, with a put that a
later delete covers dropped. Publication then computes the net change against the
published epoch in the same SQL transaction that commits the epoch, and appends it:

```sql
-- puts(stream, event_time, value, text) and deletes(stream, lo, hi): the epoch's
-- writes, appended to temporary tables. V is sql::as_of(E - 1, ...) of section 2,
-- restricted to the runs of the written keys (sql::runs_predicate), so that only
-- their row groups are read.
INSERT INTO change_log
SELECT p.stream, p.event_time, p.value, p.text, {E} FROM puts p
WHERE NOT EXISTS (SELECT 1 FROM (V) v                       -- writing the value a key
                  WHERE v.stream = p.stream AND v.event_time = p.event_time   -- holds
                    AND v.value IS NOT DISTINCT FROM p.value                 -- changes nothing
                    AND v.text IS NOT DISTINCT FROM p.text)
UNION ALL
SELECT v.stream, v.event_time, NULL, NULL, {E} FROM (V) v   -- a delete row for every key
WHERE EXISTS (SELECT 1 FROM deletes d                       -- a delete range removes,
              WHERE d.stream = v.stream                     -- unless the epoch puts it
                AND v.event_time >= d.lo AND v.event_time < d.hi)
  AND NOT EXISTS (SELECT 1 FROM puts p
                  WHERE p.stream = v.stream AND p.event_time = v.event_time)
```

(The value comparison also compares `signbit`, so that `-0.0` replaces `0.0` as it does
today.)

What this keeps and what it drops:

- **Kept: writing a key's current value changes nothing** ([Data and plans](model.md)).
  The change log, `changed_since`, `versions` and the evaluator see exactly the keys whose
  value changed, as today. A driver that resends an overlapping window, or Acquirium's
  `replace=` rewriting a range unchanged, appends nothing.
- **Dropped: moving and deleting rows at commit.** No commit deletes a row or writes
  `history`; that is settling's (section 4). The cost of a commit follows the keys it
  writes and the readings in their runs, not how many of them it replaces.
- **Dropped: the driver's reads and its in-memory `Changes`.** A range delete of millions
  of readings never enters the engine's memory; DuckDB works it out within its own memory
  limit, spilling if it must. This closes the plan's accepted cost "a range delete is one
  unbounded epoch in the driver".

The `INSERT` reports how many rows it appended: the epoch's `keys`, for its note and for
the evaluator's choice of `H` (evaluator design, section 4).

### The evaluator's commit goes the same way

A pass's differences are already net: the evaluator compared them with the stored
outputs. They are published through the same statement, as puts and single-key deletes,
and the store refuses the epoch if it appends fewer rows than the differences hold. That
is today's count check (`store/duck.rs:755-757`), which is what makes `Changes::rebase`
safe in the SQL stores: a difference that is no longer one means something other than the
evaluator wrote a derived stream.

### Range deletes

**A range delete is one delete row per key it removes, worked out at commit.** The two
alternatives considered:

- **A range tombstone row** (`stream`, `lo`, `hi`, `since`) costs one row at commit, but
  every read, `versions` and settling must then join every tombstone in range against the
  rows it covers, and `changed_since` can only report the range, not the keys. Worse, the
  commit cannot see what the range held, so `replace=` of unchanged readings deletes and
  rewrites every key: the evaluator reruns every window over them, and settling moves
  every one to `history`, where the 30-day window keeps them.
- **Delete rows computed in Rust**, as today: the driver reads the range into memory.
  That is the unbounded epoch the plan wants gone.

> **Not measured yet.** The commit cost of this statement against today's path for 20 live keys, 300 live keys, 20 and 10,000 corrections, 10,000 unchanged rewrites, 10,000 new keys, a 2.5-million-reading range delete, the same range rewritten unchanged by `replace=`, and a 1.28-million-key bulk epoch. The tombstone alternative was not measured. The script is ready: `/home/gabe/data/escapement-step4/scripts/bench_commit.py`. Until it runs, the choice above is reasoning, not evidence.

## 4. Settling

### When, and how far

An upkeep thread, with its own connection, settles when the change log holds more than
`change_log_rows` rows (section 8). It settles every row it may in one go: those with
`since <= S`, where `S` is the settle floor the evaluator publishes in the engine's state,
the oldest cursor any pass in progress reads from (`G` at the start of a live pass, the
`after` of a build pass that `reconcile` will ask about, `repair/mod.rs:1259-1262`). So
`changed_since(G, H)` is always the change log alone. The store counts the log's rows in
memory: every publication adds what it appended, every settle subtracts what it removed,
and open counts them once.

Nothing else holds settling back. Readers do not: settling changes no answer at any
epoch, and each statement of a read sees one committed state.

### The transaction

One transaction on the upkeep connection, with `S` fixed at its start:

```sql
BEGIN;
-- 1. The rows to settle, each with the since of its key's next version in the log.
CREATE TEMP TABLE settling AS
  SELECT stream, event_time, value, text, since,
         lead(since) OVER (PARTITION BY stream, event_time ORDER BY since) AS next
  FROM change_log WHERE since <= {S};
CREATE TEMP TABLE settling_keys AS
  SELECT stream, event_time, min(since) AS first FROM settling GROUP BY ALL;
-- 2. A readings row the log replaces or deletes goes to history, ended by the key's
--    first log version. W: the touched weeks' bounds as constants, so only their row
--    groups are read.
INSERT INTO history
  SELECT r.stream, r.event_time, r.value, r.text, r.since, k.first
  FROM readings r JOIN settling_keys k USING (stream, event_time) WHERE (W);
-- 3. An older log version of a key goes straight to history, ended by the next.
INSERT INTO history SELECT stream, event_time, value, text, since, next FROM settling
  WHERE next IS NOT NULL AND (value IS NOT NULL OR text IS NOT NULL);
-- 4. Those readings rows leave.
DELETE FROM readings USING settling_keys k
  WHERE readings.stream = k.stream AND readings.event_time = k.event_time AND (W);
-- 5. Each key's newest version, unless a delete, joins readings, sorted.
INSERT INTO readings SELECT stream, event_time, value, text, since FROM settling
  WHERE next IS NULL AND (value IS NOT NULL OR text IS NOT NULL)
  ORDER BY week(event_time), stream, event_time;
-- 6. The rows leave the log.
DELETE FROM change_log WHERE since <= {S};
COMMIT;
```

`week(t)` is the Monday-aligned UTC week, `(t - 4 days) div 7 days`. Steps 2 and 4 check
that they moved and deleted the same rows, as publication's count check does today.

The upkeep connection is the only one that deletes or updates `readings`, `history` and
`change_log` rows. The publisher only appends to `change_log`, so the two never write the
same row (below).

> **Not measured yet.** Commit and read latency while one large settle (epochs 17800 to 18300, about 75 million log rows, the 2023 import among them) runs beside a writer at 10 commits a second, with RSS, WAL size and the checkpoint. The script is ready: `/home/gabe/data/escapement-step4/scripts/settle_concurrent.py`. Until it runs, the choice above is reasoning, not evidence.

### Weeks of several batches

Each settle appends one sorted batch to every week it touches. A batch's row groups cover
one week and a run of streams, so a stream's read in that week touches one row group per
batch, and every query checks every row group's statistics. Settling therefore keeps, in a
small table only it writes,

```text
weeks (week BIGINT PRIMARY KEY, batches INTEGER NOT NULL)
```

and when a settle would give a week its `K`th batch it rewrites the week instead, in the
same transaction: the week's rows, less those the settle replaces, plus its new ones, as
one sorted batch (`DELETE` the week, `INSERT ... ORDER BY stream, event_time`).

> **Not measured yet.** What 2, 4, 8 and 16 sorted batches in one week cost a one-stream read, the 300-stream read and a week's input slice, and what rewriting the week costs. `K` is 8 until it does. The script is ready: `/home/gabe/data/escapement-step4/scripts/week_batches.py`. Until it runs, the choice above is reasoning, not evidence.

PostgreSQL keeps `readings` in a B-tree per partition and needs neither the table nor the
rewrite.

## 5. The upkeep thread

One thread per engine, with its own store connection, does the work that moves or
deletes settled rows: settling, week rewrites, making PostgreSQL partitions, and
reclaiming retention. It takes over retention, which today runs inline after every
publication (`Shared::retain`, `lib.rs:543-565`, called from `driver.rs:109` and
`evaluator.rs:370`) and deletes all the history it frees in one statement.

```text
loop:
    wait until: the change log is over its limit, the retention point moved,
                reclaiming has more to do, or shutdown
    if the change log is over its limit and the settle floor has moved: settle to it
    else if reclaiming has work: one batch
```

- **One thing at a time.** Settling and reclaiming never run together, so their
  transactions never conflict with each other, and memory holds one of them.
- **Never in the publisher's way.** The publisher appends to `change_log`, `epochs` and
  the plan tables, and updates `store_state`. The upkeep connection deletes from
  `change_log`, `readings`, `history` and `streams`, appends to `readings` and `history`,
  and updates `upkeep_state` and `weeks`. DuckDB's optimistic concurrency fails a commit
  only when two transactions change the same row, and these never do **[measured]**:
  settling while the publisher appends to the change log, moving readings while it
  appends, retention deleting ended `streams` rows while activation adds and ends others,
  all committed. Two transactions updating the same `store_state` row do conflict
  ("Conflict on update!"), which is why the retention point moves out of it.
- **The publisher never waits for it.** Nothing the publisher does takes a lock the
  upkeep thread holds. A read takes a snapshot per statement, so a settle commits
  between a read's statements without changing its answer (section 2).
- **Failures.** A failed settle or reclaim batch rolls back and changes nothing. The
  thread records the failure in `status()["upkeep_fault"]` and tries again after a
  back-off. `prune_fault` goes. The change log grows
  meanwhile; reads stay correct and slow down (section 8).
- **Shutdown** stops the thread between transactions. A settle in progress finishes or
  is abandoned by closing; either leaves the store consistent.

The settle floor is the evaluator's. `Shared` gains it beside `G`: a live pass holds
the floor at its `G` from start to commit, and a build pass at the oldest of its
`after` and `derived` (`repair/mod.rs:1235-1262`). A stalled evaluator (an input that
fails forever, a build that cannot commit) holds the floor and the change log grows
past its limit; `status()` reports both, and section 8 says what that costs.

## 6. Streams over time

### The rows

```text
streams (id INTEGER PRIMARY KEY, name, kind, since BIGINT NOT NULL, until BIGINT)
```

- `since` is the epoch that added the stream: a source stream's first put, or the
  activation that added the instance owning a derived one. `until` is the epoch that
  ended it, `NULL` while it lives.
- Only derived streams end, at the activation that removes their instance. No request
  ends a source stream; a delete removes readings, not the stream.
- A name has at most one living stream. A name used again after its stream ended gets a
  new id, with `since` the epoch that adds it. PostgreSQL enforces this with
  `CREATE UNIQUE INDEX ... ON streams (name) WHERE until IS NULL`; DuckDB has no partial
  unique index, so the `UNIQUE` on `name` goes and the store checks a new stream against
  the living names in memory, as `Names::check_new` already does
  (`store/mod.rs:231`).
- Ids are not reused while any row of the stream remains. Retention deletes a stream's
  `streams` row in the same transaction as its last readings, so an id that comes back
  after that (the store numbers from the highest id plus one) names nothing anyone can
  read.

Ending a stream is one set-based `UPDATE streams SET until = E FROM ended_streams`, in the
activation's epoch, beside the plan rows it ends. Its readings stay where they are until
retention passes `until`.

### Reading a stream at an epoch

**A stream is readable at epoch `E` when `since <= E` and `until` is `NULL` or after
`E`.** A name resolves, at `E`, to the stream that was living then.

This replaces step 3's read rule ("a derived stream is readable only while the plan at
`E` outputs it", `query.rs:1108-1113`), and the plan load that rule needed for a read at
a past epoch (evaluator design, section 6). The answers are the same at every epoch the
rule covered: a removed instance's stream reads as empty from the epoch that removed it,
because it ended then. The one difference is the one step 3 left for this step: a
re-added name now reads as a new, empty stream, and its new instance builds into it from
nothing rather than over the old instance's readings.

### What changes in `series::Streams`

Today `Streams` (`series/streams.rs`) holds `by_name: name -> id` and
`by_id: id -> (name, kind)`, and assumes an id keeps its name for the life of the store.
Step 4 keeps one `Streams` per store, loaded once and grown by publications, and changes
what it holds:

```rust
struct Index {
    /// Every stream a name has had, oldest first; the last may be living.
    by_name: HashMap<Arc<str>, Vec<StreamId>>,
    by_id: HashMap<StreamId, Stream>,
    next: u32,
}
struct Stream { name: Arc<str>, kind: StreamKind, since: Epoch, until: Option<Epoch> }

impl Streams {
    /// The living stream named `name`: what writes, plans and admission use.
    pub fn id(&self, name: &str) -> Option<StreamId>;
    pub fn get(&self, name: &str) -> Option<(StreamId, StreamKind)>;
    /// The stream named `name` at `epoch`: what a snapshot's reads use.
    pub fn at(&self, name: &str, epoch: Epoch) -> Option<(StreamId, StreamKind)>;
    /// After a publication commits: its new streams, and those it ended.
    pub fn add(&self, streams: &[NewStream]);
    pub fn end(&self, ids: &[StreamId], epoch: Epoch);
    /// After retention deletes them.
    pub fn remove(&self, ids: &[StreamId]);
}
```

A name has a handful of streams at most, so `at` is a short scan. A handle still sees
every stream published so far, and no answer a reader relies on changes: a read at `E`
looks up the stream living at `E`, which keeps its id and lifetime until retention
passes it, and retention never passes a leased epoch.

Who uses which:

- **Admission** (`admission.rs:59-80`) keeps kinds by name for the living streams. A
  write to the name of an ended derived stream is no longer refused as a write to a
  derived stream: it creates a source stream with a new id, as a put to any unknown name
  does. The `Book` applies an accepted activation's removals to its kinds, as it already
  applies its additions.
- **The driver** (`driver.rs:159-208`) and **plan activation** (`plan_streams`,
  `series/store.rs:710-742`) resolve names with `id`, the living stream. An activation
  that outputs a name whose stream ended creates a new derived stream for it.
- **Snapshot reads** (`Snapshot::known`, `Snapshot::all`, `describe`, `changed_since`,
  `versions`; `query.rs:350-576`) resolve names with `at(name, snapshot epoch)`, and
  `all` lists the streams living at the snapshot. They no longer load the plan at a past
  epoch.
- **`changed_since(epoch, names)`** across a re-add: if a name's stream at `epoch` is not
  its stream at the snapshot, every time of both differs, and the answer for that name is
  every time (`Interval::ALL`), which the contract allows ("a set of times that holds every
  key whose value differs").
- **The evaluator** binds by name through the plan, at the plan's epoch, so it only ever
  sees living streams. A pass that commits after an activation drops removed instances'
  results already (evaluator design, section 3); their streams have ended, so nothing
  writes to an ended stream.

## 7. Retention

### The window

`retention`, a duration, 30 days by default, replaces `history_epochs`. The retention
point is the newest epoch committed at least `retention` ago, found from `epochs.committed`
(one indexed lookup on PostgreSQL, a pruned scan of a small table on DuckDB), and then held
back, as today (`lib.rs:518-540`), by `G`, the oldest `reflects` among the records, every
leased epoch, and now the settle floor. `retention=None` keeps everything, as an engine
without `history_epochs` does today. `Engine::prune(before)` stays, for a caller that wants
a point of its own; it moves the point and leaves the deleting to the upkeep thread.

### Two steps, two connections

1. **Moving the point** is instant: the engine takes the read gate alone, as `prune` does
   today (`store/duck.rs:2017-2034`), so no read passes the check and then loses rows,
   sets the point in memory, and the upkeep connection writes it to `upkeep_state`.
2. **Reclaiming** runs on the upkeep thread between settles, in transactions of at most
   `reclaim_rows` rows (10 million by default), until nothing is left:
   - `history` rows with `until` at or before the point;
   - every row, in `readings`, `history` and `change_log`, of a stream whose `until` is at
     or before the point, a batch of streams at a time, the last batch deleting their
     `streams` rows too.

Before the first step the upkeep connection wrote the point and the publisher
`store_state`; a separate one-row table keeps them apart.

```text
upkeep_state (retention BIGINT NOT NULL)   -- written only by the upkeep connection
```

`store_state.retention` goes. On open the engine reads the point from `upkeep_state` and
reclaims whatever an earlier run left.

> **Not measured yet.** Whether DuckDB reuses or returns the blocks that batched deletes free: deleting the 30,079 derived streams in batches, checkpointing, then appending as many rows. The script is ready: `/home/gabe/data/escapement-step4/scripts/reclaim.py`. Until it runs, the choice above is reasoning, not evidence.

## 8. The change log's size limit

> **Not settled.** The limit comes from two measurements not yet taken: what each read
> and each commit pays per million log rows (`size_sweep.py`, logs of 0.2, 1, 4, 16 and
> 75 million rows over the same settled tables), and what one settle costs at each size
> (`settle_concurrent.py`).

The reasoning the numbers will feed:

- Every read and every commit's net-change lookup scans the log's row groups that its
  predicate cannot prune. Live rows carry recent event times, so a read of old data
  prunes the log well and a read of the last hour does not: the cost of a live read grows
  with the live part of the log.
- Every settle pays a fixed cost (scanning the touched weeks of `readings` for the keys
  it moves) and a cost per row. Settling more often keeps the log small and pays the
  fixed cost more often.
- The log can never be settled below the evaluator's floor, so the limit must hold at
  least a pass's worth: the pass budget is 500,000 rows (`pass_rows`).

Proposed default, to be confirmed or replaced: `change_log_rows = 1,000,000`, twice the
pass budget, and about 3 hours of Eichler's live ingest. A bulk load passes it within
seconds and settles behind the evaluator in steps of what the evaluator has caught up on.

## 9. PostgreSQL

The same tables and the same rules; what differs is how PostgreSQL finds rows.

```sql
CREATE TABLE readings (stream integer NOT NULL, event_time bigint NOT NULL,
                       value double precision, text text, since bigint NOT NULL)
  PARTITION BY RANGE (event_time);
-- one partition a week, Monday 00:00 UTC, each with PRIMARY KEY (stream, event_time)
CREATE TABLE readings_default PARTITION OF readings DEFAULT;   -- empty but for mistakes
CREATE TABLE history (... since bigint NOT NULL, until bigint NOT NULL);
CREATE INDEX ON history (stream, event_time, since);
CREATE INDEX ON history (until);
CREATE TABLE change_log (stream integer NOT NULL, event_time bigint NOT NULL,
                         value double precision, text text, since bigint NOT NULL);
CREATE INDEX ON change_log (stream, event_time, since);
CREATE INDEX ON change_log (since);
CREATE UNIQUE INDEX ON streams (name) WHERE until IS NULL;
```

- **Partitions by week, made before they are needed.** The partition key is
  `event_time`, so a range read prunes partitions at plan time and reads each through
  its primary key; `readings(since)` goes (layout 9 added it for `changed_since`, which
  now reads the change log). A new week's partition is made by the upkeep connection
  as a plain table with the partition's `CHECK` constraint, then
  `ALTER TABLE readings ATTACH PARTITION`, which takes `SHARE UPDATE EXCLUSIVE` on
  `readings` and so waits for no reader. `CREATE TABLE ... PARTITION OF` takes
  `ACCESS EXCLUSIVE` and would queue behind every running read and stop new ones.
  Settling makes the partitions its rows need before it inserts; readings far outside
  the weeks that exist (an import from 2015) get theirs the same way, one per week.
  `history` is not partitioned: it holds 30 days of replaced versions, and retention
  deletes it by `until`.
- **Reads.** `sql::as_of` is section 2's, with `NOT EXISTS` (an anti-join on the change
  log's index) and `DISTINCT ON (stream, event_time) ... ORDER BY since DESC` for the
  newest log version. `range` keeps its `VALUES ... CROSS JOIN LATERAL` per interval and
  `edges` its `LIMIT` per request (`store/pg.rs`), now over three branches.
- **Commits and settling** are the statements of sections 3 and 4. Settling deletes with
  `DELETE ... USING settling_keys RETURNING` into `history`, as publication does today
  (`pg.rs:600-612`). PostgreSQL's MVCC needs nothing from the upkeep table for
  concurrency: the publisher appends to the change log and updates `store_state`; the
  upkeep connection deletes log rows and moves readings, and the two never touch the
  same row. Settling does not rewrite weeks: the primary key keeps each partition
  findable by stream and time whatever order its rows arrived in.
- **Reclaiming space.** A batched delete leaves dead tuples that autovacuum makes
  reusable; the file does not shrink. An ended stream's readings are spread over every
  week it lived, so dropping partitions does not reclaim them; whole old weeks are never
  dropped, since readings are kept forever.

> **Not measured yet.** Reads (`pg_bench.py`), the net-change commit, a 1-million-key delete and `replace=`, settling under 10 commits a second, and `PARTITION OF` against `ATTACH PARTITION` under a running read (`pg_write.py commit|settle|partition`), on weeks 2966 to 2970 of the backup (about 130 million readings; `pg_export.py`, `pg_load.py`). Retention and VACUUM reuse have no script yet. The script is ready: `/home/gabe/data/escapement-step4/scripts/pg_bench.py`. Until it runs, the choice above is reasoning, not evidence.

### TimescaleDB

The plan already leaves compressed hypertables out ("Not in this plan"). Today pg.rs
makes hypertables whenever the extension is installed and compresses chunks older than
`compress_after` (seven days by default) before publishing (`pg.rs:180-197`,
`396-495`). That code works against this design:

- Compressed chunks cannot be read by primary key, and the read gate exists because
  TimescaleDB 2.28 does not isolate compression and writes into compressed chunks from
  concurrent queries (`pg.rs:50-53`). Settling writes into old weeks whenever a
  correction arrives; under compression each such settle would take the gate alone.
- A hypertable is partitioned by its own chunking; it cannot also be the weekly
  partitioned table above.

So step 4 makes the same tables whether or not the extension is installed, and deletes
`compress`, `compress_due`, `chunks`, the `Chunk` type, `STATUS_COMPRESSED` and
`STATUS_PARTIAL`, `Options::chunk_interval` and `Options::compress_after`, the
`timescale` flag and the gate's exclusive uses for compression, and
`tests/store/compressed.rs`. A store on a TimescaleDB server works as on plain
PostgreSQL; nothing needs the extension.

## 10. Acquirium's side

Noted only; nothing in Acquirium changes with this document.

- **`acquirium migrate`** (merged to Acquirium's `develop` in PR #153,
  `src/acquirium/migration.py`; not on `gtf-data-processing-model`) copies raw readings
  between two running servers through the HTTP API and the destination's ingest. It does
  not touch either store's tables, so layout 10 needs no change to it. What changes is
  what the destination does with the copy: every request goes through the change log and
  settles behind `G`, so a long migration is a bulk load, the case check 4g measures. Its
  docs (`docs/reference/server/legacy-migration.md`) should say that a layout-9 store
  needs fresh storage, as they already say for any new layout, and that history (older
  versions of corrected readings) is not copied.
- **`history_epochs` goes.** `Core(path, history_epochs=...)` (`src/acquirium/core.py:147`),
  `Manager(history_epochs=...)` (`src/acquirium/Server/manager.py:104`, `175`, `298`) and
  the `history_epochs` / `ACQUIRIUM_HISTORY_EPOCHS` server setting
  (`src/acquirium/Server/config.py:134`) become `retention`, a duration (`"30d"` in TOML,
  seconds in the environment variable), passed to `Engine.open(retention=...)`. With no
  setting the engine keeps 30 days; today Acquirium keeps everything unless the option is
  set. Two tests use `history_epochs=1` (`tests/unit/test_manager_value_kinds.py:24`,
  `tests/unit/test_escapement_core.py:138`) and need a short duration instead.
- **Experiments.** An observation that pins an epoch older than 30 days can no longer be
  reread at it (the plan's Acquirium section already says this). A site with longer
  experiments sets a longer `retention`.
- **TimescaleDB.** Acquirium's PostgreSQL deployments get hypertables and seven-day
  compression today whenever the extension is installed (`Options::compress_after`
  defaults to seven days and the Python binding does not expose it). Under this design
  they get plain tables partitioned by week, compressed by nothing. Their docs
  (`docs/explanation/server-internals.md:80`, "rows older than 7 days are compressed
  automatically") change with it.
- **Status.** `status()` gains `change_log` (rows waiting to settle), `settled` (the
  epoch settled through) and `upkeep_fault`; `prune_fault` goes. Acquirium's health
  endpoint can report the first two.

## 11. What is deleted

- `view::apply` and the driver's read of touched ranges (`series/view.rs:261-275`,
  `driver.rs:224`), and the `before` half of `Changes` where only the driver used it.
- Publication's move of replaced keys into `history` and its delete from `readings`
  (`store/duck.rs:699-760`, `store/pg.rs:561-624`); settling does both.
- `Settings.history_epochs`, `Shared::retain`, `Status::prune_fault`.
- Step 3's `readable` rule and the plan load for past reads (`query.rs:1108-1113`).
- TimescaleDB: section 9's list, and `tests/store/compressed.rs`.
- `store_state.retention`, `streams.name UNIQUE`, PostgreSQL's `readings(since)` index.

## 12. How the work splits

Seven sub-steps. Each leaves `cargo test` and the Python tests passing on DuckDB and on
plain PostgreSQL, and the store contract cases (`tests/support/contract.rs`, random
histories checked against `tests/support/memory.rs`) cover every new store operation in
the sub-step that adds it.

### 4a. Remove TimescaleDB compression

Delete what section 9 lists. PostgreSQL stores are plain tables whether or not the
extension is installed. No layout change: a layout-9 store made on TimescaleDB still has
hypertables, which plain SQL reads and writes the same way.

- **Tests:** `tests/store/compressed.rs` goes; the PostgreSQL contract cases run as
  before.
- **Check:** `grep -i timescale` finds only the docs' note that it is not used.

### 4b. Layout 10's tables and stream lifetimes

The tables of section 1, on both stores, with `change_log` and `weeks` created and still
empty, and `upkeep_state` holding the retention point. `streams` gets `since` and
`until`; activation ends removed outputs and gives a re-added name a new id; `Streams`,
admission, plan activation and every snapshot read follow section 6. Step 3's
`readable` rule and the plan load for past reads go. PostgreSQL `readings` becomes
partitioned by week, with partitions made as publication needs them (moved to the upkeep
thread in 4d). A layout-9 store is refused.

- **Tests:** the contract gains streams that end and names that come back, checked
  against the memory store; a re-added name reads empty at the epoch that re-adds it and
  its old readings at earlier epochs; a write to an ended derived stream's name makes a
  source stream; `changed_since` across a re-add answers every time.
- **Check:** the Python tests that removed and re-added instances (step 3's
  `test_reactivated_*`) pass unchanged.

### 4c. The change log

Commits append their net change (section 3); `sql::as_of`, `versions`, `times`,
`changed` and `changed_since` read the change log (section 2); the driver stops calling
`view::apply`, and `Changes` keeps only what the evaluator needs. The store gains
`settle(through)`, the transaction of section 4, called by tests and by nothing else
yet.

- **Tests:** the contract interleaves settles at random epochs (never past the oldest
  epoch the history will ask `changed_since` about) and checks every read, at every
  retained epoch, against the memory store, before and after each settle. A range
  delete over 100,000 keys and a `replace=` of the same keys unchanged: the second
  appends nothing. The evaluator's count check refuses a derived epoch whose difference
  is no longer one.
- **Check on the backup's layout-10 copy:** every read case of section 2 returns the
  same rows as the backup, at the published epoch and at 18000 and 17500.

### 4d. The upkeep thread

Section 5: settling behind the settle floor when the log passes `change_log_rows`, week
rewrites at `K` batches, PostgreSQL partitions made ahead, `upkeep_fault` and the
change log's size in `status()`.

- **Tests:** a store under a writer thread with a small `change_log_rows` settles many
  times while reads from another thread compare against a reference; a failing settle
  (an injected error) leaves reads correct and is retried; a build pass in flight holds
  settling at its `after`.
- **Check:** settling under the live-load replay (section 4's experiment, through the
  engine) keeps commit latency within 2x of the idle median at p99.

### 4e. Retention by duration

Section 7: `Settings.retention` replaces `history_epochs`; moving the point and
reclaiming in batches on the upkeep thread; ended streams deleted.

- **Tests:** the contract gains retention steps at random points; a snapshot leased
  before a retention move keeps reading; an ended stream's rows and its `streams` row
  are gone once the point passes `until`, and the id is not reused while any row is
  left.
- **Check:** reclaiming the cleaners' 30,079 ended streams on the backup copy, under a
  live writer, keeps commit latency as in 4d.

### 4f. Python, docs

`Engine.open(retention=...)` in seconds (and `None`), `history_epochs` and
`compress_after` gone; `status()` gains `change_log`, `settled`, `upkeep_fault`.
[Storage](storage.md) and [Data and plans](model.md) describe the change log, settling,
stream lifetimes and retention; the PostgreSQL notes lose TimescaleDB.

### 4g. The step 4 checks on the backup

The plan's checks, on a layout-10 store built from the December 8 backup:

- Every read returns the same rows as layout 9 holding the same data, at current and
  past epochs (4c's comparison, through the engine).
- A source write's commit time is flat in the number of keys it replaces: 20 keys
  replaced and 20 new, 10,000 replaced and 10,000 new.
- Settling under live load does not slow commits (4d).
- A bulk load of a billion rows (Eichler's readings of 2024 and earlier, replayed
  through the driver in 100,000-row requests) ends with the change log under its limit,
  and the evaluator keeping up.
- The `since` column's size, the settling join, and "what changed" by stamp on the
  sorted table: the numbers of sections 2 and 4, taken again through the engine.

## 13. Risks

- **A stalled evaluator stops settling.** The log then grows without limit and every
  live read slows with it. `status()` shows it; the fix is the evaluator's (a failure
  sets a frontier and the floor moves on), but a bug there now costs read speed too.
- **The commit reads before it appends.** A live epoch's net-change lookup reads the
  written keys' row groups in `readings` and the whole live log. If the sweep shows
  that is slow at the limit, the alternative is a blind append for derived epochs (whose
  differences are already net) and the lookup for source epochs only.
- **DuckDB's row-group cost.** Every query pays per row group; settling into many weeks
  adds row groups, and week rewrites must keep up. Not measured.
- **PostgreSQL partitions.** An import into a hundred old weeks makes a hundred
  partitions in one settle. Not measured.

## Status of this document

Written up to the point the coordinator stopped the work. No measurement against the
backup ran: the shared bench lock was held by another agent's profile run the whole
time, and the layout-10 copy (`build_l10.py`) was still waiting for it. What is
**[measured]**: only DuckDB's write-write conflicts between the publisher and the upkeep
connection (section 5, `occ_probe.py`, on a small table). Every other section is the
design as reasoned from the code and the plan, and every place a number belongs says
so. Section 4's choice of one settling transaction, section 3's net-change commit over
tombstones, and section 8's limit are the ones to confirm first.

## Decisions

These need the user's call. Each has a recommendation.

1. **Range deletes: delete rows worked out at commit (recommended), or range
   tombstones.** Delete rows keep "writing a key's current value changes nothing", so
   `replace=` of unchanged readings costs the evaluator and history nothing, and every
   read stays a key anti-join. Tombstones commit in constant time but push range joins
   into every read and rework into the evaluator. Confirm once `bench_commit.py` has run.
2. **Delete TimescaleDB compression in step 4 (recommended).** The plan already leaves
   compressed hypertables out; keeping the code means a second table shape that
   settling would have to write into under an exclusive gate. Acquirium's `timescale`
   deployments lose compression.
3. **A write to an ended derived stream's name makes a new source stream
   (recommended).** The name is free once its instance is removed; refusing it would
   keep a removed instance's name reserved forever.
4. **`retention` defaults to 30 days even when Acquirium sets nothing (recommended,
   as the plan decided).** Today Acquirium keeps every epoch unless
   `ACQUIRIUM_HISTORY_EPOCHS` is set.
5. **`change_log_rows` default:** 1,000,000 proposed, pending section 8's measurements.
