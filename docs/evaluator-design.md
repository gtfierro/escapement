# The evaluator: design for step 3

This settles the details that step 3 of the [scaling plan](scaling-plan.md) left to
the implementer. Nothing here is built yet. It is written to be reviewed before any
code changes.

File and line references are to `scaling/step-2-batch` at `98359eb`. Measurements
marked **[measured]** were taken for this document on the December 8 backup, opened
read-only; the scripts are in `/home/gabe/data/escapement-step3/`. Everything else
about cost comes from `/home/gabe/data/escapement-exp-2026-12-10/findings.md`.

## The design in one picture

Three things carry the whole design. Everything below follows from them.

1. **One cursor `G`.** The epoch whose sources every instance without a record
   reflects. The evaluator owns it and moves it forward in live passes.
2. **A frontier per record.** An instance that cannot be brought to `G` whole
   gets a maintenance record. Its output is exact before the frontier and stale
   after it. Every reason an instance falls behind (new, redefined, too much work,
   a failure, an input that is behind) is a frontier somewhere.
3. **Passes.** A live pass moves `G` and applies what changed to everything before
   every frontier. A build pass moves frontiers forward at a fixed `G`. Each commits
   as one ordinary epoch. Build passes run beside live passes, not between them: a
   write pauses the build, its live pass commits, and the build then commits on top
   of it, having dropped whatever a live pass changed under it (section 5,
   alternation).

```text
                       sources as of G                    stale
event time ──────────────────────────────────────────┬──────────────────►
instance, no record   ████████████████████████████████████████████████████
instance with record  ███████████████████████████████│░░░░░░░░░░░░░░░░░░░
                                                     frontier
            live pass:  applies (G, H] to every █, moves G to H
            build pass: turns ░ into █ in slices, G stays
```

The rest of this document is those three ideas made concrete, in the order the
task listed.

---

## 1. The maintenance record

### Fields

```rust
pub struct Record {
    /// The definition digest the output after the frontier was computed
    /// under. "" for an instance that had no output before (new).
    pub definition: String,
    /// The cursor the output after the frontier reflects.
    pub reflects: Epoch,
    /// The first anchor not built. `UNBOUNDED_START` when nothing is built.
    pub frontier: Time,
    /// Why the frontier does not move, if it is stuck: a failure.
    pub error: Option<Failure>,
}

pub struct Failure { kind: String, message: String, windows: IntervalSet }
```

An instance with no record has, in effect, its frontier at the end of time.

### The invariant, each side of the frontier

**Before the frontier (built).** Every window whose anchor is before the frontier
holds the current definition applied to its inputs as of `G`: sources at `G`, and
derived inputs as the evaluator left them when it committed `G`.

**At or after the frontier (stale).** If `definition` is the instance's current
definition, every window there holds the current definition's output on inputs as
of `reflects` or later. If `definition` is not current, nothing is claimed.

That second clause is deliberately weaker than today's "the output is the function
applied to the inputs as of `reflects`" (`series/maintenance.rs:5-10`). It is what
makes one rule possible for every case: **work that cannot be done now moves the
frontier back to the first window not done.** Moving a frontier back never breaks
the stale-side clause, because the windows it gives up were computed by the current
definition on inputs as of a cursor at or after `reflects`. What a build does on the
stale side follows directly:

- `definition` is not current (new or redefined): evaluate every window.
- `definition` is current (oversized, failed, held): evaluate the windows whose
  inputs changed since `reflects`, which is today's dirty rule from a cut
  (`repair/instance.rs:716-757`). Every stale window was computed at or after
  `reflects`, so that set covers every window that can differ.

**At every published epoch.** Both clauses, and every hold, hold at each epoch the
evaluator publishes, live or build, with `G` that epoch's cursor. Live passes commit
while a build pass runs (section 5, alternation), so a build pass that read sources
at `G0` and derived streams at `P0` commits at the cursor `G1` the live passes left.
It commits only the turns whose reads, outputs and records, and whose inputs'
records, no live pass changed: those windows are the same at `G1` as at `G0`, so
the built side is at `G1` and every cap still holds.

### Why there is no `cursor` field

The plan sketched `{ definition, reflects, frontier, cursor, error }`, with `cursor`
for how current the built side is. In this design the built side is always exactly
at `G`: every live pass applies every change behind every frontier, or, when that
work is too large or fails, moves the frontier back to it. So the built side's cursor
is always the shared one, and a per-record cursor would only ever repeat `G`.

Leaving it out also removes the cost the plan wants gone: when `G` moves, no record
changes. Today every write epoch rewrote or listed every backfilling record
(findings 3.2).

### Where it is stored

Layout 9 adds one column to `maintenance` in both backends:

```text
maintenance (template, instance, definition, reflects,
             frontier BIGINT,      -- NULL: nothing built
             error JSON,           -- NULL, or {"failed": {kind, message, windows}}
             since, until)
```

The row stays versioned by `since` and `until` like the plan, so the records at any
epoch can still be read (`store/duck.rs:1171-1190`).

Record writes become set-based. Today `write_records` loads every record at the
previous epoch to check the changes, then ends each changed row with its own
`UPDATE` (`store/duck.rs:1195-1240`). That is the shape that made the activation
slow (section 6). The new write appends the changed ids to a temporary table, ends
their rows with one `UPDATE ... FROM`, and appends the new rows. `check_records`
(`series/maintenance.rs:204-238`) checks only the changed ids against the plan;
the "a removed instance still has a record" check moves into the activation, which
ends those rows itself (section 6).

### No migration

The engine does not upgrade stores. A layout-9 build refuses a layout-8 store with a
clear message, as layouts already do (`store/duck.rs:509-511`). Existing deployments
move with Acquirium's `acquirium migrate`, which copies the raw readings into a new
store through ordinary ingest; the new engine then builds every derived value under
this design. Nothing here maps today's records, refresh requests or `Backfilling`
cursors onto the new shape.

### Holds

An instance that reads an instance with a record is held: its frontier is no later
than the first of its own windows that would read the input's stale side.

```text
cap(B) = min over B's bindings to an output of A that has a record:
           first anchor of readers_B(role, [body_A(frontier_A).start, end of time) ∩ span)
frontier(B) <= cap(B)
```

`readers` and `body` are today's window arithmetic (`geometry/window.rs:319-356`,
`repair/anchors.rs:7`). A role that reads back two days, as `kwh-daily` does, gets a
cap two days behind its input's frontier, so a window that straddles the input's
frontier is computed once, after the input's slice has covered it (findings 2.4,
gap 1).

The cap is worked out at each instance's turn in a pass, after its inputs' turns, as
today's hold decision is (`repair/schedule.rs:203-211`). If an input's frontier moved
back, the reader's frontier moves back to the new cap. If it moved forward, a build
pass can move the reader forward to it in the same pass.

`describe` gives the reason in today's order: `failed` if `error` is set, else
`held` (with the failed or building instances that hold it) if an input has a record,
else `backfilling`. All three report the frontier.

---

## 2. The cursor `G`

### Stored

- `store_state` gains `evaluated BIGINT`: the current `G`, read on open.
- Each `epochs` row gains `evaluated BIGINT`: `G` as of that epoch. Driver epochs
  copy the current value; the evaluator's live-pass epochs set the new one.
- A new store starts with `evaluated = 0`.

### Committed with the pass

`Publication` (`series/store.rs:91-107`) gains `evaluated: Option<Epoch>`. A
live pass publishes its differences, its record changes, `evaluated = H` and its
note in one transaction, so `G` can never be ahead of, or behind, the derived values
it describes. A crash before the commit leaves the old `G` and the old outputs
together.

### Waiting on it

```rust
/// The first epoch at which every instance without a record reflects the
/// receipt's request: G at that epoch is at or after the epoch that applied it.
pub fn snapshot_after(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot>;

/// Today's `snapshot_after`: the epoch that applied the request.
pub fn snapshot_applied(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot>;

/// (3f) Once G reaches the request and every build in progress then is over:
/// built through, failed, or held behind a failure. The latest published epoch.
pub fn snapshot_built(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot>;
```

The wait is `wait_until` on the state, as today (`lib.rs:689-717`), with the
condition `status.evaluated >= epoch_of(receipt)` instead of `applied >= seq`. The
snapshot it returns is the first epoch whose `epochs.evaluated` reaches that epoch,
which is the evaluator epoch that committed it.

In Python, `Engine.snapshot(after=receipt)` keeps its name and waits for `G` by
default, with `derived=False` to get the applying epoch. That keeps every caller
that writes and then reads a derived output correct without changes. Acquirium's
`Core.wait` gets the new behaviour with no code change; one that only needs its own
source rows can pass `derived=False`. This default is decided (see Decisions at the end).

A receipt for an activation or a retry also works: once `G` passes its epoch, the
evaluator has seen the plan change or the retry, and `describe` says where every
instance it affected stands.

### What `describe` reports

- `Snapshot::evaluated()` (Python `snapshot.evaluated`): `G` as of the snapshot's
  epoch, from `epochs.evaluated`.
- For each derived stream, `behind` is `None` when its instance has no record: it
  reflects the snapshot's `evaluated`. Otherwise `behind` gives `reason`
  (`backfilling`, `held`, `failed`), `frontier`, `reflects`, and for `held` the
  instances holding it.
- An instance the plan at the snapshot changes or adds after `G` (an activation the
  evaluator has not reached) reports `reason = "activating"`. `describe` sees this
  by comparing the instance's digest at the snapshot with its digest at `G`.
- `describe` uses `Store::active` rather than `Store::plan` (`query.rs:370`), which
  today copies the 30,079-instance plan on every call.

---

## 3. A live pass

### When it runs

The evaluator thread waits on the engine's condition variable, as the refresher
does today (`refresher.rs:27-48`), for **a source epoch after `G`**: an epoch the
driver published. The state keeps `last_source_epoch`, set by the driver.

It must not wake on "the published epoch is past `G`", as the plan says: the
evaluator's own commit is always past `G`, so that condition would publish empty
evaluator epochs forever.

It does not wait for a build pass in progress. A build pass runs on a thread of its
own; for a source epoch the evaluator pauses it, runs and commits the live pass, and
lets the build go on (section 5, alternation). Only the evaluator's thread commits,
one epoch at a time.

### Step by step

```text
  G = 2                                                       commit epoch 4
    │                                                               ▲
    ▼                                                               │
 1 pick H       2 what changed       3 index           4 groups in DAG order
   H = 3   ──►  probe_1: {09:00:50} ──► tank_mean/a ──►  tank_mean   ──► high_alarm
                (one query)              (no other        dirty 09:00     dirty 09:00
                                          instance)       25.0 ≠ 21.0     0 = 0
                                                          overlay +1      nothing
                                                                     5 commit: mean = 25.0,
                                                                       G = 3, one epoch
```

**1. Pick a read point `H`.** `P` is the published epoch at the start of the pass,
pinned with a lease like any snapshot. `H` is the latest source epoch at or before
`P` that the budget allows (section 4), and at least the first source epoch after `G`.

**2. What changed after `G`.** One query on today's tables, with no stream filter,
built from today's `sql::touched` (`store/sql.rs:171-180`):

```sql
SELECT stream, count(*) AS keys, min(event_time), max(event_time)
FROM (SELECT stream, event_time FROM readings WHERE since > G AND since <= H
      UNION ALL
      SELECT stream, event_time FROM history
       WHERE (since > G AND since <= H) OR (until > G AND until <= H))
GROUP BY stream
```

**[measured]** On the backup this took 15 ms for one epoch, 17 ms for 10, 60 ms for
100 epochs (58 million keys) and 191 ms for 1,000 epochs (286 million keys), because
`since` and `until` follow insertion order and DuckDB prunes row groups on them
(`changed_summary_cost.py`).

Derived streams are dropped from the answer: their changes reach readers through the
pass's own overlay. For each source stream with at most `CHANGED_POINTS` (1,024) keys
a second query fetches the exact times, as `Store::changed` does now. For a larger
one it groups the times into at most 1,024 buckets between its first and last time
and returns each bucket's hull, which over-approximates as `changed_from_touched`
already may (`series/store.rs:492-502`). This becomes `Store::changed_since(after,
through) -> BTreeMap<StreamId, (u64, IntervalSet)>`, with a contract case that it
covers `Store::changed` for every stream.

PostgreSQL has no index for this. Layout 9 adds `readings (since)`, `history (since)`
and `history (until)` on plain PostgreSQL. With TimescaleDB, still not the focus,
the same indexes go on the hypertables.

**3. The stream-to-instance index.** `Active` (`plan/active.rs`) gains a map from
bound stream name to `(instance, binding)`, worked out once per plan like its digests.
The changed source streams give the first candidates. Others join the pass for
reasons the evaluator already knows:

- readers of an instance whose turn produced differences (from the same index);
- instances an activation in `(G, H]` added, redefined or rebound (section 6);
- instances a retry in `(G, H]` names, read from the driver's epoch notes.

No other instance is visited. Today every epoch walks all 30,079 instances
(`repair/schedule.rs:131-165`), at 75 ms.

**4. Dependency order.** The groups stay as step 2 made them: one template at one
depth of the DAG (`repair/schedule.rs:96-128`). They are worked out once per plan and
kept in `Active`; a pass skips a group with no candidate. Within a group, each
candidate's turn is `instance::begin` (`repair/instance.rs:174-251`) with three
changes:

- Its cut is `(G, plan at G)` if it has no record, and the record's
  `(definition, reflects)` otherwise. This is the existing rule: "only the starting
  cut varies" ([Execution](execution.md#other-kinds-of-change)).
- Its frontier is `min(record frontier, cap)`. The dirty set is cut at the
  frontier: windows after it are skipped, and a building instance's later
  windows wait for the build.
- `Status::Backfilling`, `asynchronous()` and the `defer_backfill` branch go.

Its reads are the group reads of step 2: one `Store::range` call for the inputs and
stored outputs of a part, one `Store::edges` call for `Latest` roles
(`repair/prefetch.rs:145-191`), then one worker message per worker
(`repair/schedule.rs:291-319`). A live pass is today's epoch build with a different
cut and a smaller set of instances.

**5. The read view.** The pass reads sources at `H` and derived streams at `P`. A
wrapper store, `PassStore`, sits under `Prefetched` and answers every read the
instance code makes at epoch `H` by splitting the request by stream kind: sources at
`H`, derived at `P`. Derived streams change only in the evaluator's own commits, so
`P` holds the latest derived values however many source epochs publish during the
pass. `PassStore::changed` answers:

- for an instance with no record (`after = G`): source streams from the one query in
  step 2; derived streams with nothing, because every derived change after `G`
  either came from the previous live pass, whose readers already saw it in that pass,
  or from a build pass, which writes only where held readers look;
- for an instance with a record (`after = reflects`): the store's own `changed`,
  sources up to `H` and derived up to `P`.

Today's code reads through `View::building(changes)` at `changes.base()`
(`series/view.rs:36-41`); with the overlay's base set to `H` and the store set to
`PassStore`, no instance code changes how it reads.

**6. Differences flow in memory.** The overlay is today's `Board.changes`
(`repair/schedule.rs:50-59`): each instance reads `changes.restrict(touched)` and its
differences are merged with `replace` (`repair/schedule.rs:422-440`). A reader later
in the pass sees them through the view, exactly as a downstream instance sees an
upstream one inside today's epoch.

**7. Commit.** The evaluator publishes its own epoch, holding the driver's
`stepping` lock (`lib.rs:348-349`) so that one epoch publishes at a time, as the
plan's "hand all differences to the epoch driver" asks (since 3g a turn that a
waiting commit takes before the driver's next epoch, Decision 7):

1. Rebase the overlay from `H` onto the published epoch `C - 1`. Nothing but the
   evaluator writes a derived stream, so every `before` value is still right.
   `Changes::rebase` is new; the publish's existing count check
   (`store/duck.rs:744-746`) refuses it if that were ever false.
2. Drop the changes and record updates of every instance the plan at `C - 1` no
   longer has (see below).
3. Publish epoch `C`: derived changes, changed records, `evaluated = H`, no requests,
   and a note listing only the instances whose output or record changed, with the
   pass kind, `G`, `H`, rows read and differences.

If nothing differs, the epoch still publishes, to store `G`.

### An activation between `H` and the commit

Say the pass read at `H` under plan `p`, and an activation at `A` (`H < A < C`)
published plan `p'`.

- **Instances `p'` keeps**, whatever it did to them: their results stand. They are
  the definition at `G = H` applied to sources at `H`, which is what the invariant
  says. The next pass covers `(H, H']`, which holds `A`, and gives a redefined
  instance its frontier and a rebound one its dirty spans, as for any activation.
- **Instances `p'` removes**: their changes and record updates are dropped, since
  `check_records` refuses a record for an instance the plan does not have
  (`series/maintenance.rs:210-216`), and their streams stop being read at `A`
  (section 6). Their readers in `p` were either removed too, or `p'` rebound them,
  and the next pass recomputes the rebound spans.

The plan said to drop results for any instance whose definition or bindings changed
after `H`. That would break the invariant for their readers, which consumed those
results in the same pass. Keeping them is both simpler and correct.

### What a pass holds in memory

- the overlay: every difference the pass has made, until the commit;
- the rows of the current read part, cleared between parts
  (`repair/schedule.rs:262-283`);
- the changed map: at most 1,024 intervals for each changed source stream;
- every record, kept by the evaluator since it is their only writer (about 6 MB at
  30,000 records), loaded once on open, not every epoch;
- the plan behind `Arc`, and one plan comparison for each distinct `reflects` among
  the records, kept until the next activation. Today each distinct `reflects` cost a
  plan load and a full comparison in every epoch, 1.19 s at Eichler (findings 2.2).

---

## 4. The budget

### What it counts

One number, `pass_rows`, default 500,000. A pass charges every row it reads, at every
level: inputs and the stored outputs it compares with. The differences it holds in
the overlay until the commit, the rows it will write, are counted and reported but not
charged (Decision 8).

The rows of a read part are charged when the part is read. The budget is checked
before each part is read and before each instance starts, so a pass exceeds it by at
most one read part, which `read_span` already bounds (`repair/mod.rs:107-113`). Every read goes through the
pass's `PassStore`, which charges what each `range` and `edges` call returns
(`repair::Budget`); the counts and extents that size work are not charged. The
pass's note records what it read (`rows`) and the differences it writes
(`differences`), and `status()["evaluating"]` shows both while it runs.

Reads bound a pass's time and the input it holds; what it writes follows from what
it read. A cleaner writes about as many rows as it reads, and no function on Eichler
writes more, so a pass holds about twice `pass_rows` in all: its reads, and
differences about as many. A function that wrote far more rows than it read would
make a pass hold more; none does today.

500,000 is the Python binding's backfill default today. Counting inputs and stored
outputs together, it lets a build pass evaluate about 250,000 cleaner input rows,
about 2.7 s of Python at two workers (findings 3.3: 21.6 µs per output row). Live
derived values do not wait for that: live passes run beside a build pass and pause it
between runs (section 5, alternation). The number is a setting; the step 3 checks
measure it.

The per-instance `Limits` (`repair/mod.rs:70-91`) stay as failure limits, applied per
instance per live pass and per build slice.

### Pulling `H` back

The driver records in each epoch's note how many keys it wrote (`Changes::len`). The
evaluator reads the notes of `(G, P]` with one `Store::epochs` call and takes the
latest `H` for which those keys are at most `pass_rows / 8`, and always at least one
source epoch. A changed key costs several rows read (the rest of its window and the
stored output), so the divisor keeps `H` honest; it is tuned by the checks.

Under the December 7 load (one write a second, 20 keys each) `H` is always `P`. Under
a bulk import, each 1.28-million-key epoch (128 requests of 10,000 rows,
`lib.rs:120`, `lib.rs:123`) gets a pass of its own.

### When an instance gets a frontier instead

Pulling `H` back cannot make one epoch's work smaller, and a cap on keys says nothing
about how much each key costs. So the pass also sizes each instance by real rows:

- An instance whose reads fit in a shared part (`Dirty::size`,
  `repair/instance.rs:303-317`) is read with its group and charged what it read.
- An instance that would read alone, because its reads span more than `read_span`
  or, in a live pass, more than a sixteenth of it (`schedule::COUNTED`: 64 hours by
  default, against a write's few six-hour windows on Eichler), is first counted with
  one `Store::extent` call over what it would read, at most one call per interval of
  its dirty set. If that is more than the budget has left, it is not read: it gets a
  frontier at its earliest dirty window.
- Once the budget is spent, every instance whose turn comes later and has work gets a
  frontier at its earliest dirty window, and its readers are held behind it.

```text
                         budget left
group 0  cleaners  ███████████████████░░░░░░  300 dirty, 280 fit; 20 large ones
                                              → frontier at earliest dirty window
group 1  kwh-*     ███░                       readers of the 280: fit
                                              readers of the 20: held behind them
commit             G = H, 20 + their readers get records
```

`G` always moves. The work that did not fit is now a build, which the plan already
said: "its work in a pass exceeds the budget … the frontier starts at its earliest
dirty window." A record with `definition` current builds only the windows whose
inputs changed since `reflects`, so if only a few windows were dirty, the build takes
one or two build passes and clears the record.

---

## 5. A build pass

A build pass reads sources at `G`, derived streams at `P` (the same `PassStore`), and
moves frontiers forward. It does not move `G`.

### Which instances build

An instance is a **root** if it has a record with no error (or a failed one that is
due, section 7) and its frontier is below its cap. A held instance whose cap is at
its frontier is not a root: it builds when its inputs do.

The pass:

1. Orders roots by how many instances are held behind them (most first), then by
   DAG depth, then by id. At Eichler this puts the 75 cleaners that the `kwh-*`
   instances read ahead of the other 30,004, so the energy sensors come back first.
   (3g: deepest first, so that the `kwh-*` instances come right behind them.)
2. Gives roots at most half the budget. It takes roots in that order, sizing each
   one's slice (below), until the half is planned. The first root always gets at
   least one anchor, so every pass makes progress.
3. Walks the DAG groups in order with the chosen roots and every instance held
   behind them. A held instance's cap is worked out after its inputs' turns; if it
   moved forward, and the budget is not spent, the instance follows to the new cap.
   Inputs always come before their readers, so a chain moves forward a slice at a
   time instead of level by level (findings 2.2). A reader the spent budget leaves
   behind is a root in a later pass.

This replaces `backfill::step` (`repair/backfill.rs:205-393`), its 128-candidate
window and its one extent query.

### Sizing a slice from real row counts

Today's slice width assumes readings are spread evenly over a stream's life
(`repair/instance.rs:1570-1594`), so a stream that got denser lately gets slices far
over budget (findings 2.1).

A build pass instead asks for a histogram, once for all its candidate roots, at `G`:

```sql
SELECT stream, event_time // 86400e9 AS day, count(*)
FROM (<rows as of G of the candidates' bound streams,
       event_time in [frontier, frontier + horizon)>)
GROUP BY stream, day
```

The horizon starts at 8 days and doubles while the previous slice of the same
instance came in under its share, up to the end of the stream. Each root takes whole
days until the next day would pass its share, then rounds down to its own anchor grid
(6 hours for the cleaners, 15 minutes or a day for `kwh-*`). One day that is over
the share on its own is split once more by hour. The slice always holds at least one
anchor. Rows the slice's windows read before its start (their look-back) are small
next to a day and are charged when read.

The final slice is `[frontier, end of time)`: it is taken when the histogram shows
no rows after the slice, and it bounds its candidates by the driving extent, as
`Work::hull` does today (`repair/instance.rs:908-926`).

### What a slice evaluates

A slice is a dirty set that happens to be an interval, so it goes through the same
`begin`, group read, `start` and message code as live work, and shares reads with the
other slices of its group:

- `definition` not current (new, redefined): dirty = every anchor in
  `[frontier, slice end)`;
- `definition` current (oversized, held, retried): dirty = the readers of what
  changed since `reflects`, within the slice, plus the rebound spans since
  `reflects` from the cached comparison.

`prepare` already retracts the bodies of dirty anchors whose windows no longer exist
(`repair/instance.rs:1823-1828`), which is how a slice clears the old definition's
leftover rows. Compared with stored output, only differences are written, so a
redefinition that changes nothing writes nothing.

Today's first slice also deletes every output the previous definition wrote that the
new one does not (`repair/instance.rs:1609-1615`). That is an unbounded delete. It
goes: a stream no instance outputs is no longer read (section 6).

### Holds stay behind their inputs

A held instance's slice ends at `min(its share, its cap)`. Its cap is computed from
its input's frontier *after* the input's slice in the same pass, so it never reads
the input's stale side. Its own dirty rule from `reflects` finds every window whose
input the input's slice rewrote, because those rows have versions after `reflects`.

```text
event time ─────────────────────────────────────────────────────────────►
cleaner A   ███████████████████████████████│░░░░░░░░░░░░░░░░   frontier_A
                                   2 days ←┤
kwh-daily B ██████████████████████████│░░░░░░░░░░░░░░░░░░░░░   cap = frontier_A − look-back
                                      frontier_B
```

### Alternation

```text
time ─────────────────────────────────────────────────────────────────────►
build thread  [build G0,P0 ··paused··        ··paused··        ] reconcile, commit
evaluator              [live]commit G1          [live]commit G2
driver                ▲w                       ▲w
```

The evaluator runs a live pass whenever there is a source epoch after `G`, and
otherwise plans a build pass if any root exists. The build pass runs on a thread of
its own (`Build::run`), with what it needs of the records and plans copied when it
was planned. While it runs, the evaluator waits for it to end or for a source epoch.
For a source epoch it pauses the build (`Progress::pause`): no further run of the
build goes to the executor until the live pass ends, and a build run is at most
`pass_rows / 64` input rows (`Settings::build_run_rows`) and, since 3g, a thirty-second
of that in windows (`Settings::build_run_windows`), so the executor has at most
one run of the build per worker ahead of the live pass's runs. The live pass runs
and commits, and the build goes on. A write waits for at most a build run and one
live pass before its derived values publish, never for the build pass. Build and
live passes use separate rayon pools, so a paused build's waiting turns never hold a
thread the live pass needs.

The build pass then commits on top of the live passes, at the cursor they left
(`repair::reconcile`). It read sources at its `G0` and derived streams at its `P0`.
Before it commits, it drops the turn of every instance

- whose record a live pass changed;
- whose output changed after `P0`;
- whose reads changed within the windows its turn claims: a derived input after
  `P0`, a source in `(G0, G1]` (the live passes evaluated those epochs against the
  old frontier; later ones the next live pass evaluates against the new);
- one of whose inputs' records a live pass changed, since its cap comes from them;
- or that reads an instance whose turn was dropped.

A plan activated after `P0` drops the whole pass. What is dropped the next build
pass makes again; the note counts it (`dropped`). This is optimistic concurrency:
builds are usually far behind the newest readings that writes touch, so little is
dropped. The build thread holds a lease on `G0`, so that retention never passes what
it reads while live passes move `G`. Only the evaluator's thread commits.

### An instance that reads its own output

A running total `R` builds the same way, with three differences from other
instances, all of which already exist in today's code in another form:

- **In order.** Its windows run in anchor order, each reading the previous one's
  output (`repair/instance.rs:1776-1783`, the carry at 846-903). Its scope is the
  slice, not `[first dirty anchor, end of time)`: `prepare` is given the slice end, and
  the carry stops there.
- **Across slices.** The previous slice's output is published before the next slice
  reads it, which is what `stored` needs (`repair/instance.rs:1213-1289`, findings
  2.2). The next slice always evaluates the anchor at the frontier, so the carry
  crosses the boundary.
- **A change behind the frontier.** In a live pass `R` carries the change forward from
  its window, in order, as today. If the carry reaches the frontier, it stops: the
  rest is stale anyway. If it runs out of budget first, the frontier moves back to the
  next window it would have evaluated. That is the general rule, not a special one:
  `R` rewinds only when the work is too large, never for a small late correction.
  `R` always reads alone, so its live turn counts what the carry would read first;
  when that is more than the budget has left, it counts the rows by bucket
  (`Store::counts`, `build_bucket` wide) and reads only the buckets that fit, at
  least one.

A caught-up `R` with a correction a year back is the same case with no record: the
carry runs as far as the budget allows, and if early cutoff has not stopped it by
then, `R` gets a frontier there. Everything after it is stale until the build passes
reach it, and `describe` says so.

---

## 6. Activation

### What it writes

The driver applies an activation (`Request::Activate`, or `Request::Catalog` with a
plan) as an epoch of its own, as `compose` already arranges (`driver.rs:143-161`).
The epoch:

1. ends and adds the plan rows that differ, as `write_plan` does now
   (`store/duck.rs:1081-1168`), set-based;
2. adds the streams the plan needs (`series/store.rs:553-581`);
3. ends the maintenance rows of instances the plan removes, set-based;
4. writes the epoch row and the activation's note.

It evaluates nothing, reads no readings, and runs no `should_defer` extent (2.9 s at
Eichler, findings 3.2). The evaluator's next live pass sees `activated` on an epoch
in `(G, H]`, compares the plan at `G` with the plan at `H` once (the comparison is
cached), and:

- gives each **new** instance a record `{definition: "", reflects: G, frontier: start}`;
- gives each **redefined** instance `{definition: digest at G, reflects: G, frontier: start}`;
  one already building gets the same, with its frontier back at the start;
- applies a **rebound** instance's rebound spans as live work: dirty, read and
  evaluated within the budget, or a frontier at the earliest rebound window if not.
  The plan said a rebound instance always gets a frontier; doing small rebinds live
  is cheaper and gives the same result;
- drops the records of **removed** instances from its memory (the activation has
  already ended them in storage).

Activating the previous plan again is another redefinition: the instance builds again
from the start and rewrites only what differs. Past its old frontier the stored output
is still the first definition's, so nothing there was lost; before it, the build puts
it back (findings 2.4, gap 4, last bullet).

### Ending removed streams without moving readings

Step 4 gives `streams` a `since` and `until`. Until then, step 3 uses a rule that
needs no new column:

> A derived stream is readable at epoch `E` only while the plan at `E` has an
> instance that outputs it.

Every read on a snapshot resolves names through `Snapshot::known`
(`query.rs:474-483`) and `Snapshot::all`; both filter derived streams by the outputs
of the plan at the snapshot's epoch, from `Store::active`, which is cached for the
current plan. A read at an earlier epoch loads the plan at that epoch once; `Current`
keeps the last few plans by activation epoch (`store/current.rs`).

The rule gives the same answers as today at every epoch already published: today a
removed instance's output was retracted in the epoch that removed it, so it read as
empty from then on, and before that the instance was in the plan. The readings
themselves stay in `readings` until step 4's retention reclaims ended streams. At
Eichler that is the 1.57 billion cleaner outputs that the December 8 activation tried
to move into `history` in one epoch.

A name that a later plan outputs again is readable again, with the old readings, and
its new instance builds over them from the start, writing only what differs. Before
its frontier it holds new values; after it, the old instance's. That is the same as a
redefinition, and `describe` reports it as building. Step 4 gives a re-added name a
new id, which makes the stale side empty instead.

### Why the publication took 28 s, and the fix

`write_plan` ends every changed plan row with its own prepared `UPDATE`
(`store/duck.rs:1091-1122`), and the PostgreSQL store does the same
(`store/pg.rs:729-780`). DuckDB has no index on these tables, so each `UPDATE` scans
the table. In the findings' redefinition every one of the 30,079 instance rows
changed (their `parameters` did), so the epoch ran 30,079 of them.

**[measured]** On a copy of the backup's plan tables, one prepared `UPDATE` per
instance row took 1.26 ms, about 38 s for all 30,079. One `UPDATE ... FROM` a
temporary table holding the same 30,079 keys took 0.01 s (`plan_update_cost.py`).
PostgreSQL's tables have no index on these columns either, so there each `UPDATE` is
a sequential scan as well.

The fix: `write_plan` appends the ended rows' keys to a temporary table, per plan
table, and ends them with one `UPDATE ... FROM` each, checking that the count matches,
as the readings path already does (`store/duck.rs:721-746`). The added rows are
already appended. The same applies to `write_records`. The real December 8 change ends
30,079 instance rows and 30,079 binding rows, which today would be over a minute.

The other parts of the 35 s are gone with step 3: the `should_defer` extent, and the
inline evaluation and record setting of 30,079 instances.

---

## 7. Failures and restarts

### A failure keeps or sets the frontier

A function's failure sets the frontier at the first failed window, if that is before
the current frontier, and records the failure:

- **Named windows** (`raised`, `invalid`): the windows the pass evaluated before the
  first failed one keep their results; the failed one and everything after it are
  stale. The record names every failed window, as today's runs do
  (`repair/instance.rs:1891-1935`).
- **Unnamed** (`load`, `crashed` twice, `timed_out` twice, `limit`): the frontier is
  the earliest dirty window and nothing of this pass is kept.
- **In a build slice**: the failed windows are at or after the frontier, so the
  frontier stays, and the built side keeps getting live work in every pass. Today a
  failure mid-build overwrote the `Backfilling` cursor and lost it
  (`repair/instance.rs:1708-1720`, findings 2.3).

An error stops the frontier, not the built side. A held reader of a failed instance
keeps updating before its cap and is reported `held`, with the failed instance in
`by`. Today's readers of a failed instance freeze entirely, and `describe` called
them held while they computed (findings 2.4, gap 5).

A function that cannot load does not run every pass: its frontier sits at its
earliest dirty window, and new readings land after it, where nothing is evaluated.

This changes one thing users can see: today a failure discards the instance's whole
epoch; with this rule, the windows before the first failure publish. That is
decided (see Decisions at the end).

### Retries

A failed instance's frontier moves again when it is **due**, under today's rule
(`repair/instance.rs:765-779`):

- `retry()` names it, or retries all: the driver records the ids in its epoch note,
  and the next live pass reads them;
- an activation in `(G, H]` redefines or rebinds it;
- a live pass's dirty set, worked out across the whole instance (the part after the
  frontier included, which costs no reads), meets a failed window. For an instance
  that reads its own output, any dirty window at or before the last failed one.

When due, the live pass clears `error` and the next build pass continues from the
frontier. Transient failures are still retried once at once on a solo run
(`repair/instance.rs:1399-1403`).

The plan's "a record whose `reflects` is older than the retention point rebuilds
from the start" stays as a guard: pruning never passes the oldest `reflects`
(`lib.rs:424-426`), but if it ever had, the record's `definition` is set to `""` so
its stale side is evaluated whole.

### Restarts

- **A crash mid-pass loses at most that pass.** Nothing of a pass is visible until
  its epoch commits. On open the evaluator reads `G` and the records and starts the
  next pass from them; the same `(G, H]` gives the same results.
- **A crash mid-build resumes at the stored frontier.** Every build pass commits its
  frontiers with its slices' differences.
- **A failed commit** (the database refuses) leaves `G`, the records and the outputs
  as they were. The evaluator records `evaluator_fault` in the status and tries again
  after a pause that doubles up to `fault_backoff`, as the driver does
  (`driver.rs:85-93`).
- **Closing** with `drain` applies every pending request, then runs live passes until
  `G` reaches the last source epoch, so that derived values reflect every applied
  write when it returns, as today. It does not wait for builds. A close without drain
  abandons the pass in progress, which is a crash as far as the store is concerned.
- **Retention** keeps every epoch from `min(G, oldest reflects)`: the pass's
  `changed(G, H)` needs the history after `G`.

---

## 8. The epoch driver after the change

### What it still does

- Takes pending requests in order (`driver.rs:143-161`), up to `epoch_requests`,
  ending a batch at an activation or a catalog publish.
- Applies writes: resolves names, creates source streams, and computes the epoch's
  source changes with `view::apply` (`driver.rs:196-254`). This still looks up and
  moves replaced keys, until step 4's change log.
- Applies activations and catalogs as in section 6, and retries as a note.
- Publishes the epoch with its requests and a note `{keys, retry}`, copies `G` into
  the epoch row, sets `last_source_epoch`, prunes under `history_epochs`, and wakes
  waiters.

### What it stops doing

- `repair::build_with_progress` (`driver.rs:275-281`): no plan load, no plan copy, no
  plan walk, no comparisons, no derived evaluation.
- The backfill alternation: `MAX_LIVE_STREAK`, `prefer_backfill` and
  `backfill_and_publish` (`driver.rs:37-39`, `63-64`, `307-351`).
- Counting backfilling instances after every activation or record change, which
  loads the plan and every record (`driver.rs:293-303`).
- Reporting every instance that is not current in every epoch's note
  (`driver.rs:369-391`). Driver epochs list no instances; evaluator epochs list only
  those whose output or record changed.

A one-reading write is then: admission, one key lookup, one transaction. The plan's
size does not enter it.

### Admission

Admission validates a write against the kinds of the streams it names, never the plan
(`admission.rs:88-109`). That does not change. What changes is the plan it holds: the
`Book` keeps a full `Plan` clone of the last accepted activation
(`admission.rs:49-55`, `133`) and reads one from the store on open and after a failed
append (`admission.rs:67`). It needs only the instance ids, to refuse a retry of an
instance the plan lacks (`admission.rs:136-146`). The `Book` keeps a set of instance
ids instead, read through `Store::active`.

---

## 9. What is deleted

### Engine, file by file

| File | Deleted |
|---|---|
| `refresher.rs` | the whole file: the refresher thread, `due`, `refresh_once` |
| `repair/refresh.rs` | the whole file: `refresh`, `Refreshed`, `applying` |
| `repair/backfill.rs` | the whole file: `should_defer`, `step`, `run_task`, `remaining`, `MAX_STEP_CANDIDATES` |
| `repair/mod.rs` | `Epoch` with its `refresh`, `backfill` and `activate` fields (a `Pass` replaces it); `build_on`'s per-epoch plan load, plan copies per `reflects`, comparisons, removed-instance retraction (`442-578`); `rejection` (`637-671`); `Settings::backfill_budget_rows`; statuses `Skipped`, `Applied`, `Rejected`, `Kept` |
| `repair/instance.rs` | `Applying`, `Stage`, `RefreshOutcome`, `asynchronous`, `install`, `refresh`, `rejection_due`, `bring_backfill_slice`, `SliceOutcome`, `finish_ok`, `finish_err`, `Shared::defer_backfill`, the `Backfilling` and asynchronous branches of `begin` |
| `repair/schedule.rs` | the freshness test in the hold decision; the walk of every group (only groups with candidates are visited) |
| `driver.rs` | `MAX_LIVE_STREAK`, `prefer_backfill`, `backfill_and_publish`, the `Refresh` arm of `compose`, the call to `repair::build_with_progress`, the backfilling count, the per-instance report |
| `lib.rs` | the refresher thread, `Executors::refresh`, `Engine::refresh_once`, `Backfilling` as a count of the driver's, `Status::refreshing` and `refresh_fault`, `State::refreshed` and `idle`, the refresh pin in `prune` (`421-423`), `Settings::refresh_interval` |
| `series/log.rs`, `series/write_ipc.rs` | `Request::Refresh`, `Refresh`, its wire and IPC encodings. |
| `series/maintenance.rs` | `RecordError::Rejected` and `Backfilling` |
| `plan/model.rs`, `plan/json.rs` | `Freshness` and `Template::freshness`. Plan JSON with `freshness` is still accepted and the field ignored, because stored template rows carry it and Acquirium sends it until it is updated; it is never written |
| `query.rs` | `Reason::Refreshing`; `describe`'s plan copy |
| `bin/*_bench.rs` | their freshness and refresh settings |

### Tests

`tests/engine/refresh.rs` goes. In `tests/repair/rules.rs` the refresh and rejection
cases go (`493-680`), and `chunked_backfill_slices_streams_catches_up_corrections_and_unblocks_readers`
(`777`) is replaced by the build tests of section 11. `the_maintenance_law_with_refreshes`
and `rejected_refreshes_keep_the_law` in `tests/repair/laws.rs` go.

### Python API

- `Engine.open` loses `refresh_workers`, `refresh_interval` and
  `backfill_budget_rows`, and gains `pass_rows=500_000`. `workers` now sizes the
  evaluator's pool, the only one.
- `Engine.snapshot(after=receipt)` waits for `G` by default; `derived=False` gives
  the applying epoch (decided). `built=True` (3f) also waits for the builds in
  progress when `G` reached the request, through `Engine::snapshot_built`; it
  needs `after` and `derived=True`. This is the only wait for builds: callers
  that polled `status()["backfilling"]` use it instead.
- `Snapshot.evaluated`: `G` at the snapshot.
- `status()` loses `refreshing`, `refresh_fault` and `building`; gains `evaluated`,
  `evaluating` (the pass in progress: `kind` "live" or "build", `after` (`G`),
  `through` (`H`), `epoch`, `phase` "evaluating" or "publishing",
  `instances_total`, `instances_done`, `windows_done`, `output_rows`, and `rows`
  charged to the budget) and `evaluator_fault`. `backfilling` keeps its name and becomes the number of instances
  with a frontier and no error, so Acquirium's readiness check keeps working.
- `describe` reasons are `backfilling`, `held`, `failed` and `activating`, each with
  `frontier` and `reflects`. `refreshing` and `rejected` go.
- Plan templates lose `freshness` in [Python](python.md) and [API](api.md).
- `crates/python/src/lib.rs`: the `open` signature (`221-297`), `status` keys
  (`496-501`), and the reason mapping (`877`).

---

## 10. The hard cases

Each case from findings 2.4, then the three the task adds.

**1. Chain A → B, A building.** B is held: its frontier is at most the first of its
windows that reads A's stale side (section 1, holds). B never computes from A's old
definition. Each build pass moves A a slice and then moves B up to the new cap in the
same pass. A window of B that straddles A's frontier through its look-back is behind
B's cap until A's slice covers its whole read, so it is computed once. A reader that
waits for `G` gets B's built side consistent with the sources at `G`, and `describe`
reports B `held` by A with its frontier. The invariant is about B's built side only,
which is exactly what is true.

**2. Diamond D reads A (building) and C (current).** D is held at its cap from A. C's
changes before the cap are applied in every live pass. C's changes after it wait for
the build, as the plan's hold rule decided: a building input delays the live values
of its siblings' readers past its frontier.

**3. Running total R.** Builds in order, a slice at a time, the carry crossing slices
through the published output (section 5). A correction behind R's frontier is live
work: R carries it forward within the budget and stops at the frontier. Only if the
carry outruns the budget does R's frontier move back to it. Repeated small late
corrections therefore never stop R's build. Large ones, arriving faster than one build
pass's progress, could; that is inherent in "every later output may depend on it",
and `describe` shows the frontier not moving.

**4. A plan change while a pass is in flight.** The commit keeps every result for an
instance the new plan still has: it is the definition at `G = H` on sources at `H`.
It drops only removed instances. The next pass applies the activation: frontiers for
new and redefined instances, rebound spans for rebound ones. Readers at the commit
epoch see sources at `C` and derived values at `H`, which `Snapshot.evaluated` says,
and instances the activation changed report `activating` until the next pass.
Activating the previous plan again rebuilds from the start and rewrites only what
differs (section 6).

**5. Failure mid-build.** The frontier stays; the failure is recorded with its
windows; the built side keeps getting live work; readers are held at their caps and
keep updating behind them. A retry continues from the frontier, not from the start,
and only when an input to a failed window changes, the plan changes it, or `retry()`
is called (section 7).

**6. A correction behind the frontier.** Live work in the next pass, charged against
the same budget as everything else. If it does not fit, the frontier moves back to its
window, which loses build progress but never correctness. A burst of old corrections
plus a slice cannot exceed the pass budget, because both are charged to it.

**7. A correction ahead of the frontier.** Skipped for this instance only. Every
other instance that reads the stream and is current gets it in the next live pass:
the skip is per instance, not per change. The building instance's readers see stale
output past its frontier until the build arrives, and `describe` says how far it is
built. For step 4: the change log settles behind the shared `G`, never a building
instance's frontier; a slice reads `readings` by event time at `G`.

**8. A delete that removes a window's last driving reading.** Before the frontier, or
for an instance with no record: the group read fetches the stored output of the dirty
windows with the inputs (step 2's one `range` call), existence fails, and `prepare`
retracts the window's body. After the frontier: skipped; the orphaned output stays
until the build reaches it and retracts it the same way. A range delete over years,
or a stream deleted and rewritten, is too large for a pass for every reader; each gets
a frontier at the start of the delete, which is the bounded form of today's unbounded
recompute.

**9. Budget semantics.** One pass-level budget over rows read at every level (section
4), checked before each read part and each turn; the differences a pass holds are
reported, not charged. A live
pass reads source epochs while their keys fit an eighth of it; an instance whose work
does not fit what is left gets a frontier at its earliest dirty window. Build passes
choose roots by how much they hold up, then DAG order; roots get half the budget and
the readers that follow them the rest, in the same pass while it lasts (section 5).

**10. Fairness to live work.** Live passes run beside the build pass in progress and
pause it, so a write's derived values wait for at most one run of the build
(`pass_rows / 64` input rows and `pass_rows / 2048` windows a worker) and one live pass, not the build pass. A build
pass runs whenever no live pass does, and (since 3g) after eight live passes in a row
that leave records to build, and its waiting runs go through between two live passes, so
live work cannot starve it; what a live pass changes under it costs only the turns
`reconcile` drops. A live pass is small unless writes are large, and then the large
part becomes builds.

**A delete that removes a window's last driving reading** is case 8.

**A bulk import of old readings onto 300 cleaner inputs.**

- The driver writes it in epochs of at most 1.28 million rows; each write costs what
  it writes. Its memory is the epoch's changes, as today.
- The live pass for the first such epoch: the changed summary lists 300 streams with
  many keys over old spans. Each cleaner's dirty windows span weeks, so its reads
  exceed a sixteenth of `read_span` and it is counted first; most counts exceed
  what the budget has left, and those cleaners get frontiers at their earliest
  dirty window without reading anything. Their readers are held. The pass commits `G` and the records.
- Build passes then evaluate only the windows whose inputs changed since `reflects`,
  a slice at a time, oldest first.
- What the pass holds: at most 1,024 intervals per changed stream, plus the budget.
  Memory stays under it.

**The December 8 plan change, replayed.**

| | Today | Step 3 |
|---|---|---|
| Activation epoch | ran out of memory retiring 1.57 billion rows; 35 s and 24.6 GiB in the findings' variant | plan rows (30,079 + 30,079 ended, 30,154 + 30,154 added, set-based), 30,154 streams added; nothing read, nothing evaluated, no readings moved. Expected well under a second |
| Five Niagara writes | never published | the next epochs, at baseline write cost |
| Old cleaner outputs | moved to `history` in the activation | stay in `readings`, unreadable from the activation on |
| New cleaners and `kwh-*` | built inline or deferred | the next live pass gives 30,154 records, frontier at the start, in one epoch; the 75 `kwh-*` are held behind their cleaners |
| Building | 9-11 h, 9.3 s steps, live writes at 8.7-14.7 s | build passes of about 2 s; the 75 cleaners with readers first, `kwh-*` right behind them; about 4.7 h of Python at two workers in total |
| Live writes meanwhile | median 11.8 s to visible | baseline to visible; derived values of built instances one build pass behind; of building ones, when the build reaches them |

---

## 11. How the work splits

Every sub-step leaves the engine working and the whole suite passing on the memory
store, DuckDB and PostgreSQL. Commit messages follow the repository's style.

### 3a. Store groundwork

No change in behaviour.

- Set-based `write_plan` and `write_records` in both stores.
- `Store::changed_since(after, through)`: the per-stream summary and intervals of
  section 3, in both stores and the memory store.
- `Changes::rebase`.
- `Active` keeps the stream-to-instance index and the groups.
- `describe` and the admission `Book` use `Store::active`.

Tests: contract cases in `tests/support/contract.rs` for `changed_since` against
`changed` on random histories; for `rebase` publishing over epochs that touched other
streams, and refused over one that touched the same key; for an activation that ends
every row of a large plan, checked row for row. **On the backup copy:** the December 8
activation with today's engine, publication time before and after.

### 3b. Layout 9

No change in behaviour.

- `maintenance.frontier`, `store_state.evaluated`, `epochs.evaluated`; PostgreSQL's
  `since` and `until` indexes; the record shape of section 1.
- No migration: a layout-8 store is refused on open.
- Today's engine on the new shape: `Backfilling { cursor }` is a record with a
  frontier and no error, `G` is kept equal to the published epoch.

Tests: golden JSON for the new error shape (`series/maintenance.rs` tests); a
layout-8 store is refused with a clear message; the existing suite unchanged.

### 3c. The evaluator, live passes

- The evaluator thread, `PassStore`, live passes, the commit, `snapshot_after` on
  `G`, `Snapshot::evaluated`, the read rule for removed instances' streams.
- The driver commits sources only.
- Deleted: the refresher, refresh requests, freshness, `Rejected`, the asynchronous
  path, `should_defer`, the backfill alternation.
- New and redefined instances are still computed whole, inside a live pass. That is
  today's Rust default (`backfill_budget_rows = usize::MAX`, `repair/mod.rs:131`), so
  the laws hold unchanged in meaning.

Tests:

- `the_function_law` and `the_maintenance_law` (`tests/repair/laws.rs`) restated for
  the cursor: after every pass, every instance without a record equals the oracle's
  recomputation from sources at `G` under the plan at `G`. The oracle helpers in
  `tests/support/repair.rs` (`recompute_instance`, `check_maintenance`) take the
  cursor's view: sources at the cursor, derived as committed with it.
- `the_tank_example_takes_one_pass`: epoch 3 holds only the late reading; epoch 4 the
  mean of 25.0 and `G = 3`; the alarm is evaluated and writes nothing.
- `a_write_epoch_reads_no_plan`: a store wrapper counts `plan` and `active` calls;
  a write epoch makes none.
- `an_activation_during_a_pass_drops_only_removed_instances`, with a gated executor
  as in `tests/engine/epochs.rs:159`.
- `a_crash_between_read_and_commit_computes_the_same_pass`
  (`tests/engine/recovery.rs` style, a child process killed before commit).
- `snapshot_after_waits_for_the_cursor`; `a_removed_instances_stream_reads_empty_from_its_removal`.

### 3d. Building

- Records with frontiers are built: build passes, holds with caps, slices sized from
  row counts, the own-output slice rules, failures that keep or set the frontier,
  retries from the frontier, frontiers moving back.
- New and redefined instances get frontiers instead of being computed whole.

Tests:

- `the_frontier_law`: a property test on the memory store with the reference executor
  and a small `pass_rows`, over random plans, writes, corrections, deletes, failures
  and activations. After every epoch: every built side equals the oracle at `G`;
  every stale side, for a record with the current definition, equals the oracle at
  some cursor at or after `reflects`, window by window; every held frontier is at most
  its cap. Once writes stop and failures are lifted, passes run until no record is
  left, and every stream equals the oracle.
- `a_chain_never_reads_an_unbuilt_input` and `a_diamond_waits_for_its_building_input`:
  the plan's check, run at every epoch with a recording executor that refuses any
  window whose input rows include a stale-side value.
- `a_running_total_builds_in_slices_and_rewinds`.
- `a_failure_mid_build_keeps_the_frontier`, `a_crash_mid_build_resumes_at_the_frontier`.
- `slices_follow_real_row_counts`: a stream ten times denser in its last month; no
  slice reads more than its share plus one window.
- `corrections_on_either_side_of_a_frontier`, `a_delete_of_a_windows_last_reading`,
  `reactivating_the_previous_plan_rewrites_only_differences`.

### 3e. The budget

- `H` pulled back by keys; oversized live work becomes a frontier; budget charged at
  every level; epoch notes list only what changed.

Tests: `a_bulk_import_becomes_builds_within_the_budget` (rows charged per pass never
exceed `pass_rows` plus one part); `the_read_point_is_pulled_back`;
`an_epoch_record_lists_only_changed_instances`;
`the_laws_hold_while_live_passes_commit_under_a_build`, a property test of the
concurrent build: the maintenance and frontier laws at every published epoch while
live passes commit under build passes, with small budgets.

### 3f. Python, Acquirium-facing API, and docs

The API of section 9; `crates/python/tests/test_bindings.py` and
`test_api_reference.py` updated. [Execution](execution.md) and
[Failures and refreshes](freshness.md) rewritten around passes, records with
frontiers and holds (the second retitled "Failures and builds");
[Python](python.md) and [API](api.md) lose `freshness` and the refresh calls.

### 3g. The step 3 checks on the backup

Scripts go in `/home/gabe/data/escapement-step3/scripts/`, results in
`/home/gabe/data/escapement-step3/results.md`. Each copy of the backup is about 29 GB,
so at most one copy at a time under the 60 GB limit; DuckDB's memory limit is 40 GB
or less; `workers=2`; CPython 3.12.14 with acquirium 0.4.3b2 from `venv312/`.
`prepare_copy.py` removes the catalog request for every check but the replay.

The engine refuses layout 8, and the backup is layout 8. A test-only script,
`to_layout9.py`, converts each prepared copy in SQL: it adds the new columns, sets `G`
to the published epoch, and rewrites the active records as the engine would have
written them (failed and held records keep `definition` and `reflects` with no
frontier; refresh and `Backfilling` records are dropped). It lives with the check
scripts and never ships. Writing it is part of 3b.

| Plan's check | How it is run |
|---|---|
| A one-reading epoch costs the same with 30,000 and 300,000 instances | On a prepared copy, write one reading to a cleaner input 50 times and time write-to-visible and write-to-`G`. Then activate a plan adding 270,000 instances of a trivial template, each bound to its own new, empty source stream, so their builds finish at once; repeat. Both medians within noise of each other |
| The December 7 load keeps up with 10× headroom | One write a second, each to 20 cleaner inputs at their newest time, for 10 minutes; record write-to-visible and write-to-`G`. Repeat at ten writes a second. `G` lag stays bounded (no growth over the run) and the 1/s medians are under a second |
| Replaying December 8 publishes the activation in under a second, and the five writes right behind it | A copy **without** `prepare_copy.py`, so the catalog request is applied on open, as `replay_retirement.py` in the backup's directory does. Time each epoch from the notes; check the plan counts and the five writes' epochs |
| Write latency at baseline during the build; live derived values trail by at most one build pass | Continue from the replay: writes every 2 s to 20 inputs of cleaners already built and 20 not yet built. Write-to-visible against the 0.86 s baseline; write-to-`G` against the longest build pass in the notes |
| Memory under its limit through a bulk import onto 300 cleaner inputs | 30 days of one-minute readings, older than anything stored, onto 300 cleaner inputs, as `write_group` requests. Sample RSS each second; check every pass note's rows against `pass_rows` |
| A crash or a failure mid-build resumes at the frontier | `kill -9` during the replay's build; reopen; frontiers equal the last committed note's and the build continues. Then activate a variant whose function raises after a chosen date for one cleaner: its frontier stops there, `describe` says `failed`, `retry()` after fixing the plan continues from it |
| A chain and a diamond never publish a value from a part-built input | During the build, after every build pass, recompute a sample of built `kwh-*` windows from the cleaner outputs at that epoch with the stored module, and compare. The exhaustive form is the property test in 3d |
| The tank example gives the pass shown | The unit test in 3c |

**3g results** (full numbers and method in
`/home/gabe/data/escapement-step3/results.md`; timing checks ran with no other
engine on the machine):

| Plan's check | Result | |
|---|---|---|
| One-reading epoch, 30,000 and 300,000 instances | to visible 0.10 / 0.18 s, to `G` 0.26 / 0.44 s | Failed: every epoch listed every stream (3g findings). After the fix, 0.09 / 0.10 s and 0.25 / 0.27 s: passes |
| December 7 load, 1/s and 10/s | 1/s: visible 0.12 s, `G` 0.32 s (medians), 1 to 2 epochs behind. 10/s: 0.30 s and 0.82 s, at most 15 epochs behind, the `G` median drifting from 0.76 to 0.87 s over 10 minutes | Passes; the drift is worth watching |
| December 8 replay | activation committed 0.64 s after open returned; the five writes the next epoch, 1.7 s later; 30,079 building and 75 held in the next live pass | Passes |
| Writes during the build | visible 0.06 s; to `G` 0.32 s (built inputs, p90 0.43 s, most 1.6 s) and 0.15 s (unbuilt); longest build pass 187 s | Passes, after the run window cap |
| Bulk import onto 300 cleaner inputs | RSS at most 17.3 GiB; live passes charged up to 942,000 rows of 500,000 (reads at most 475,000) | Memory passed; the rows check failed on differences. With the budget on reads only (Decision 8), reads at most 475,000 rows and RSS at most 18.2 GiB: passes |
| Crash and failure mid-build | after `kill -9`, frontiers equal the last note's and the build goes on; a raising cleaner stops at its first raising window, `failed`, and continues from there on `retry()` | Passes |
| Chain never reads a part-built input | 633 built `kwh-*` windows over two runs recomputed from the cleaners at their epochs: 0 differ, no cap passed | Passes |
| Tank example | unit test (3c) | Passes |

The 2.5-million-reading correction: `G` passed it 5.96 s after the first request
(3e 5.5 s, 3f 55.7 s); writes made meanwhile waited 0.48 s and 4.06 s for `G` (3e
4.9 s, 3f 35.3 s). The replay's build ran at about 1,500 windows a second
throughout; the `kwh-*` windows, one reading each, took its first 45 minutes.

---

## 12. Risks, and where this differs from the plan

### Where I think the plan is wrong or incomplete

1. **"Layout 9" is taken.** Step 3 changes the stored records and adds `G`, so it
   needs a layout of its own: step 3 becomes layout 9, and step 4's sorted readings
   layout 10.
2. **The record needs no `cursor`.** Because every change behind a frontier is
   applied in the next pass or moves the frontier back, the built side always reflects
   the shared `G` (section 1).
3. **"Drop results for an instance whose definition or bindings changed after `H`"**
   would break the invariant for its readers in the same pass. Only removed instances
   are dropped (section 3).
4. **"The evaluator wakes because the published epoch is past its cursor"** would
   loop on its own epochs. It wakes on a source epoch after `G`.
5. **"If nothing differs, only `G` is stored"** still costs an epoch, because `G` is
   committed with an epoch. Under steady writes there are about twice as many epochs.
   `history_epochs` counts epochs, so it keeps half as much time until step 4's
   retention window, a duration, replaces it.
6. **A rebound instance need not always get a frontier.** Small rebinds are live work
   (section 6).
7. **"Ending a stream writes one row" needs step 4's schema.** Step 3 uses the read
   rule of section 6 instead; it reclaims no disk.

### Risks

- **The failure rule is a visible change**: the windows before a failure publish
  (decided).
- **Range deletes are still unbounded in the driver.** `view::apply` reads every key a
  range delete removes into the epoch's changes (`series/view.rs:261-275`), and
  publication moves them all to `history`. A stream deleted and rewritten, as
  Acquirium's `replace=` does, can still make one large epoch. The evaluator bounds
  everything after it; the epoch itself waits for step 4's range-delete rows.
- **Long builds hide live values.** During the 4.7 h cleaner rebuild, live writes to
  an unbuilt cleaner's input publish their derived value only when the build reaches
  it. The plan accepted this; it is the cost of rolling forward.
- **History is pinned by `G` and by the oldest `reflects`.** A stalled evaluator, or a
  long build of a held instance, keeps history from being pruned for as long.
- **The histogram query is new per-pass cost** (section 5). On today's unsorted table
  an extent over 20 whole streams took 1 s (findings, section 4), so the horizon is kept
  short. If it shows in the checks, slices can be sized from the previous slice's
  rows instead, with the histogram only for a new frontier; step 5 overlaps it with
  the workers anyway.
- **Stale sides mix definitions.** A reader that reads past a frontier gets values
  from an older definition or older inputs; `describe` is the only signal.
- **`PassStore`'s rule for derived streams** rests on one fact: only the evaluator
  writes derived readings. Anything that breaks that later (a retraction in the
  driver, say) must go through the evaluator, or the rebase check refuses its commit.
- **Two queries instead of one** when a group reads both source and derived streams,
  because they are read at different epochs.

---

## Found while building 3a and 3b

- **`frontier` is `Option<Time>` for now**, not `Time` as section 1 has it, so that 3b's engine can still tell a backfill from a held record. A backfill with no slice run is stored as `UNBOUNDED_START`. 3c makes the field non-optional.
- **`Changes::rebase` is a weaker check in the SQL stores.** DuckDB and PostgreSQL refuse a rebase only when a key was inserted or deleted in between, because publication compares counts; a value replaced in between is refused only by the memory store. That holds while only the evaluator writes derived streams. 3c adds a value check at commit, or section 3's "the publish's count check refuses it" is read as covering inserts and deletes only.
- **`to_layout9.py` drops backfilling records.** On a store that had them, a 3b engine would treat those instances as current with half-built output. The Eichler backup has none.
- **`test_chunked_backfill_completes_across_epochs_and_live_writes` hangs about one run in 40 on a busy machine**, on the base commit as well. The activation epoch sticks in building and `close()` waits. 3c deletes the backfill path it tests.
- **Activation wall time is 13.7 s** on Eichler after 3a, with publication 1.55 s; the rest is the driver still setting 30,079 records and running backfill admission, which 3c removes.

## Found while building 3c

What 3c does differently from the sections above, and why.

- **Every source epoch is followed by a pass epoch**, even with no plan, since only a
  commit moves `G`. Epoch numbers about double. The tank picture in section 3 starts
  at `G = 2` with the late reading in epoch 3; with a pass epoch after every source
  epoch, the pass that moved `G` to 2 is itself an epoch, so the unit test
  (`the_tank_example_takes_one_pass`) has the late reading in epoch 4 and the pass in
  epoch 5 with `G = 4`.
- **`H` is the latest source epoch at or before `P`.** There is no budget yet (3e).
- **Records are read once per pass, at `P`**, not kept by the evaluator between
  passes, and filtered to the plan at `H`.
- **Comparisons are cached by plan identity.** The cache keys on the `Arc` pair
  (`then`, `now`) and drops entries a pass did not use. The stores cache only the
  current plan as `Active`, so a pass whose `G` is under an older plan loads that plan
  each time.
- **The instance visit's `Current` fast path is gone.** It assumed a source change
  was in the overlay; in a pass it is in the store, so the path marked dirty
  instances current.
- **A named failure re-evaluates the failed run's windows before the failed one**,
  alone. Without that, the frontier and the kept windows depended on how the windows
  were divided into runs (`runs_are_invisible` caught it). An unnamed failure keeps
  nothing and sets the frontier to the start of what was dirty.
- **A not-due failed record gets the live work before its frontier**: dirty since `G`
  within `[START, frontier)`. A failure there moves the frontier to the earliest of
  the new failure, the limit and the old frontier, and unions the error windows.
- **Moving a frontier back can leave two definitions on the stale side.** When the
  plan at `G` defines the instance differently from the record's `definition`, the
  windows given up were computed by the newer definition and the rest by the older.
  The record then names no definition (`""`), which claims nothing and is evaluated
  whole when due. The maintenance law found this.
- **The dirty rule for a record is two-sided**: the stale side from the record's cut,
  and whole unless the record names the current definition; the built side from `G`
  under the plan at `G`. Section 1 states the invariant; this is how a pass keeps it.
- **An instance that reads its own output keeps nothing on failure** (frontier
  `START`): its carry compares each window with the stored one before it, which a
  frontier would leave at two cursors. Building it in slices is 3d's.
- **Held records get frontier `START`.** Caps are 3d's.
- **`Store::stream_kinds`** resolves names to ids and kinds in one call, for the read
  rule. The stores' `Current` cache keeps the kind next to the id.
- **The read rule hides a removed stream's history from `versions` and
  `changed_since`** at a snapshot whose plan does not output it. A feed pulled after a
  removal never carries the removed stream; the feed test compares the follower only
  on streams readable where it pulled. `describe` still describes such a stream, with
  no instance and no `behind`. Step 4's `until` fixes this properly.
- **Retention stops at `G`**: the next pass reads what changed after it.
- **Executor faults are the evaluator's.** `Status::evaluator_fault` reports them and
  the driver keeps applying writes; `Status::fault` is the driver's alone. A drain
  retries a paused pass at once.
- **`status.building` describes the pass**, as epoch `P + 1`.
- **`Engine::step`** (manual engines) publishes one source epoch and then runs passes
  until `G` reaches it, returning the last epoch published.
- **A pass's note carries the catalog revision** in effect at `P`, since a snapshot
  reads its catalog from its epoch's note.
- **No value check at commit.** The rebase item under "Found while building 3a and
  3b" stays as it was: the commit checks that the cursor is still the pass's `G`,
  passes run one at a time, and only the evaluator writes derived streams, so a value
  replaced between `H` and the commit cannot happen today.
- **`describe` has no `activating` reason yet** (section 2). Left for 3f.

On the Eichler backup (layout-9 copy, `workers=2`, DuckDB `memory_limit` 32 GiB), the
step 2 write sequence, medians of five live epochs:

| cleaner inputs written | write to visible (source epoch) | write to `G` (pass) | step 2, write to visible |
|---|---|---|---|
| 0 (an unbound stream) | 0.034 s | 0.103 s | |
| 1 | 0.095 s | 0.258 s | 0.20 s |
| 20 | 0.120 s | 0.303 s | 0.27 s |
| 300 | 0.119 s | 0.389 s | 0.33 s |

Sources are visible in about 0.1 s at every size. Derived values reach `G` 0.03 to
0.06 s later than step 2 made them visible: the pass is a second epoch, with its own
wake, `changed_since`, record and plan reads and publication, about 0.07 s with
nothing to evaluate. The derived readings and versions written are identical to step
2's: 1,408 current readings and 1 ended version, and the same value sequence for every
key.

## Found while building 3d

What 3d does differently from sections 1, 5 and 7, and why.

- **The evaluator keeps records and plans between passes** (`repair::Memory`). Each
  pass syncs the records from the notes of the epochs after the last one it read,
  loads and compares old plans once per activation, and visits only the instances a
  change reaches: those reading a changed stream, the retried and the activated, and
  their readers. On a DuckDB store with 30,000 building records, a live pass that
  changes one input of one instance takes 24.6 ms, against 22.3 ms with no records
  (`a_live_pass_costs_the_same_with_30000_building_records`); it calls neither
  `maintenance`, `counts` nor `extent`.
- **`Store::counts`** gives the readings per stream and bucket of event time at an
  epoch, for sizing slices. Buckets are `Settings::build_bucket` wide (a day by
  default, a whole number of anchor steps on a grid). The horizon starts at 8 buckets
  and grows four times, not two, each time a slice takes all of it, up to 4,096
  buckets, so a quiet stream needs fewer passes. A bucket over the share on its own
  is not split by hour: the slice takes it whole.
- **A horizon with no reading jumps to the next reading.** A `latest` role reaches
  back without limit, so its instance counts every earlier reading against its share
  and a slice a horizon wide: past the last reading, thousands of passes read
  nothing. The planner then asks `extent` for the next reading and ends the slice at
  its bucket, or at the stop when none is left. `the_frontier_law` found this.
- **Only roots get sized slices.** Section 5's third step, a held reader taking a
  slice up to its input's new cap within the same pass, is reduced to this: a
  reader whose cap moves evaluates `[frontier, cap)` in its live turn of the next
  pass, unsized. Roots are ordered as section 5 says.
- **A slice of a record whose definition is not current retracts the stale output
  of anchors where no window can exist** (`Work::gone`), before its first and after
  its last reading, so that no output of the old definition is left behind a
  frontier.
- **An instance that reads its own output rewinds after a fixed carry.** In a live
  turn, once its carry has sent `pass_rows / 2` input rows, the frontier moves back
  to the next window. A fixed stand-in for 3e's budget. On a named failure it
  records the first failed window only, as 3c did, since which others a run names
  depends on how the windows fell into runs.
- **A write does not wait for the build pass in progress.** As section 5 has it, a
  write waits for the whole build pass in progress, and on Eichler a build pass took
  5.1 s (median, 27 s at most) with `pass_rows` 500,000: write-to-`G` during the
  build was 5 to 6 s for any write, an unbound stream's included. Ending build
  passes early does not fix it: a build pass's fixed cost, about 0.6 s of planning
  and reading its slices' input, is then paid on every write. Stopping at the next
  run brought write-to-`G` to 0.9 s and build throughput from 43,000 to 25,000
  output rows/s; runs of a 256th, to 0.65 s and 11,000 rows/s. So the build pass
  runs on a thread of its own instead (`Build::run`, with what it reads of the
  memory copied at planning), and the evaluator runs and commits a live pass for
  each source epoch meanwhile, with the build paused: no run of the build goes to
  the executor until the live pass ends, and a run is at most `pass_rows / 64`
  input rows (7,812), so the executor has little of the build ahead of the live
  pass. A sixty-fourth is a fixed stand-in for 3e's budget. Build and live passes
  use separate rayon pools, so a paused build's waiting turns never hold a thread
  the live pass needs.
- **A build pass commits on top of the live passes** (`repair::reconcile`). The
  build read sources at its `G0` and derived streams at its `P0`. Before it commits,
  it drops the turn of every instance whose record a live pass changed, whose output
  changed after `P0`, or whose reads changed within the windows its turn claims: a
  derived input after `P0`, a source after `G0` up to the cursor the live passes
  left (they evaluated those epochs against the old frontier; later ones the next
  live pass evaluates against the new). Readers of a dropped instance in the same
  pass are dropped too. The pass then commits at the current cursor. A plan
  activated meanwhile drops the whole pass. What is dropped the next build pass
  makes again. How much was dropped on Eichler was not counted; build throughput
  with writes every 2 s matched the throughput without the pause (below).
- **3c's "No value check at commit" no longer holds for build passes.** Passes no
  longer run one at a time: a build pass's commit follows live passes it did not
  see, so it checks what changed after its `P0` and `G0` (`reconcile`, above). A
  live pass still commits only at its own `G`, as in 3c.
- **`status.building` describes the build pass while live passes run beside it**;
  a live pass registers only when no build pass is in progress. Its epoch, `P0 + 1`,
  is then not the one the build commits as.
- **Statuses.** `Status::Building` is an instance with a record that is not held;
  `Held` one whose frontier is at its cap. A held reader shows its cap as its
  frontier, not `START` as in 3c.
- **The dirty set since `reflects` is conservative.** A record's stale side is
  checked against what changed since `reflects`, which includes its inputs' own
  build output. A held reader re-evaluates windows it already read when its cap
  moves, and writes nothing new. Correct, and wasted work for 3e or 3g to remove,
  for example by moving `reflects` when a slice evaluates every window of its range.
- **A rebound instance's stale side keeps its old bindings' values** until a build
  reaches the rebound spans, which are dirty since `reflects`. `the_frontier_law`
  checks a stale side against the plan at each cursor from `reflects`, not today's.
- **A named failure keeps the windows before it in a slice too**, with the frontier
  at the failed window, or the old frontier if that is later. An unnamed failure in a
  slice keeps nothing and leaves the frontier.
- **The plan's digests deadlocked about one run in ten.** `Active::digests`
  initialised a `OnceLock` with a parallel iterator; a rayon worker that waited on
  the lock could steal the initialising task. The pass now computes the digests up
  front, and inside a rayon worker they are computed serially.
- **An engine that opens on records mid-build reads them** (`Memory::refresh`) the
  first time no live pass is due, and resumes building at their frontiers.
- **`Engine::step` and `catch_up` build to completion**; a drain does not wait for
  builds. `snapshot(after=receipt)` waits for `G`, not for the builds the receipt
  started: tests wait on `status()["backfilling"]`, and a wait for builds is 3f's.
- **Epoch numbers grow by the build passes.** An activation's pass is followed by at
  least one build pass, so tests that counted epochs count them too.
- **`Faulty::maintenance` counts its calls**; before, the zero-call assertion in the
  rules test passed whatever the evaluator did.
- **The preview law holds for held instances only loosely.** A held instance
  re-evaluates windows under the conservative dirty rule above, so
  `preview_bounds_what_an_activation_evaluates` exempts unchanged and rebound
  instances with a record from its window and row bounds.

On the Eichler backup (layout-9 copy, `workers=2`, DuckDB `memory_limit` 32 GiB),
activating the redefinition of the 30,079 cleaners:

| | 3d | before |
|---|---|---|
| Activation wall time | 3.77 s | 13.7 s |
| Publication | 1.18 s | 1.55 s |
| The pass that gives every cleaner its record | 5.66 s after the activation | |

All 30,079 cleaners are then `Building`. During the build, with a write every
2 s to a built cleaner's input, an unbuilt cleaner's input and an unbound stream
in turn (180 s each, medians):

| | build pass waited for (600 s) | pause, 3 writes each 2 s | pause, 1 write each 2 s |
|---|---|---|---|
| Write to visible: built / unbuilt / unbound | 0.155 / 0.147 / 0.07 s | 0.121 / 0.069 / 0.053 s | 0.116 / 0.063 / 0.053 s |
| Write to `G`: built / unbuilt / unbound | 5.16 / 6.03 / 5.34 s | 0.323 / 0.144 / 0.127 s | 0.315 / 0.143 / 0.138 s |
| Build output rows/s | 43,167 | 40,850 | 46,896 |
| Instances built a second | 0.86 | 1.11 | 1.03 |
| Live pass, median | 0.32 s | 0.091 s | 0.109 s |

Write-to-`G` is back at 3c's numbers (0.26 to 0.39 s), and build throughput is
within 5% of a build that writes wait for. The maxima, 4.3 to 4.5 s, are the first
live pass after open, which reads the 30,000 records into the memory. A build pass
now takes about 5.8 s from one build commit to the next, pauses included, against
5.1 s; nothing waits for it. Ending build passes early instead, at the next run of
`pass_rows / 64` rows, gave write-to-`G` 0.9 s at 25,000 rows/s; at a 256th, 0.65 s
at 11,000 rows/s.

A `kill -9` during the build, with writes every 2 s, loses only the passes in
progress: the engine reopened in 2.7 s with the frontiers committed before the kill
(28,617 cleaners behind, from 30,079), and built on from them.

A live pass on a DuckDB store with 30,000 building records costs 24.6 ms, against
22.3 ms with none (`a_live_pass_costs_the_same_with_30000_building_records`).

## Found while building 3e

What 3e does differently from sections 4 and 5, and what it found.

- **The concurrent build has a property test.**
  `the_laws_hold_while_live_passes_commit_under_a_build` plans a build pass, commits
  live passes for random source epochs under it (inserts, corrections and deletes,
  behind, at and ahead of frontiers, aimed at built, building, held and own-output
  instances), with redefinitions, failures, lifts and retries among them, evaluates
  the build before or after them, reconciles and commits it, and checks the
  maintenance law and the frontier law at every published epoch. Plans are random,
  or a chain, a diamond and a running total with a reader. Once failures are lifted
  and the build ends, every stream equals the oracle at the last epoch. Budgets of 2
  to 40 rows and read spans of up to 60 make live passes leave work to build and pull
  their read points back. Eight runs of 3,000 cases each overlap about 10,000 build
  passes with live passes; of about 28,000 build turns, reconcile drops about 17,800
  one by one, in about 7,200 passes, and drops about 1,300 passes whole for a plan
  activated under them. About 6,600 live passes a run spend their budget, and 4,000
  have their read point pulled back.
- **Reconcile kept a reader's turn past its cap.** Found by the property test, before
  the budget. A build planned a reader while its input had no record; a live pass
  then gave the input a frontier through a named failure that changed no output, and
  left the reader's record alone. The reader's build turn had followed the input to
  the end; nothing it read or wrote had changed, so it committed a frontier past the
  cap the input's record now set. `reconcile` now also drops a turn when the record
  of any input it reads changed under the build. The budget makes this more common:
  it gives inputs frontiers without changing their output too.
- **A build pass pins a lease on its cursor.** It read sources at `G0` and derived
  streams at `P0`, and took no lease; retention follows the oldest `reflects` and
  the cursor, and only the records kept it behind `G0`. The build thread now holds a
  lease on `G0` until it commits.
- **The budget is charged where reads are made.** `PassStore` charges every row its
  `range` and `edges` return, so a part's reads, an instance's own reads and the
  stored outputs it compares with are all counted, whoever makes them. `extent` and
  `counts`, which size work, are not. Each turn's differences are charged as it
  merges. The total is in the note (`rows`). It depends on how reads were shared,
  so `Evaluated` compares equal whatever it charged (`Charged`).
- **An instance counts its reads when they span more than a sixteenth of
  `read_span`.** Section 4 counted only instances whose reads span more than
  `read_span` (1,024 hours), so a correction of a few million readings over a month
  of one cleaner's input went into a part, was read whole and passed the budget
  several times over. In a live pass an instance whose reads span more than 64 hours
  now reads alone and counts them first (`schedule::COUNTED`); a write's few
  six-hour windows still share reads with no count, so
  `a_live_pass_costs_the_same_with_30000_building_records` still calls `extent`
  zero times. An instance that does not read its own output counts each interval of
  its dirty set, up to 16 calls, so that two small corrections a year apart are not
  counted as the year between them.
- **A frontier moved back by the budget is at the first dirty anchor**, on a grid,
  not at the start of the dirty set's hull, which can fall between anchors. An
  unbuilt instance's frontier stays at the start of time: snapped, it was the grid's
  first anchor after it, a time near `i64::MIN` that the next pass took for a
  bounded frontier and enumerated windows from, one by one, until the allocation
  failed. The property tests found it about once in five runs of the suite.
- **The own-output carry reads as far as the budget allows.** 3d's stand-in, a carry
  of `pass_rows / 2` input rows, is gone. A running total reads alone, so its live
  turn counts its carry first, own-ports `Span` roles included; when the carry does
  not fit, it counts the rows by bucket (`Store::counts`, `build_bucket` wide) and
  reads the buckets that fit, at least one. If the carry would go on past them, the
  frontier moves back to the first anchor it would have evaluated.
- **A build pass's readers follow their inputs while the budget lasts**, unsized: a
  reader whose turn comes with budget left follows to its new cap, whatever that
  costs; one whose turn comes after is a root in a later pass. Section 5 sized the
  follow from the remaining budget. Roots keep half (`build::Planner`, 3d's
  `pass_rows / 2`, as the design has it).
- **`build_run_rows` stays.** `pass_rows / 64` bounds how much of a paused build the
  executor holds ahead of a live pass, not what a pass reads, so it is not part of
  the budget; it stays tied to `pass_rows` so that a smaller budget also pauses
  sooner.
- **The read point is pulled back as section 4 has it.** Each source epoch's note
  counts its keys (`source_note`, moved from the driver), and a live pass reads source
  epochs while they come to at most `pass_rows / 8` (`Pass::next_within`), the first
  always. A pass that ends early so commits what it has, with `G` at the last epoch
  it read; the next pass starts there.
- **A write behind a running total on every pass can keep it from finishing.** When
  a carry from the write to the end does not fit the budget, every live pass moves
  the total's frontier back and every build pass brings it to the end again.
  `writes_during_a_build_land_on_both_sides` wrote behind the frontier after every
  build pass with a 24-row budget and never ended; it now has a budget the carry
  fits. Section 10's case 3 already says so: a running total whose corrections
  arrive faster than a build's progress does not finish while they do.
- **Held readers still re-evaluate windows they already read.** Not changed in 3e.
  3d's suggested fix, moving `reflects` when a slice evaluates every window of its
  range, is sound only when the slice reaches the end of time: the stale side after
  the slice still needs everything that changed since the old `reflects`. A record
  would need a `reflects` for each range, and the waste should be measured on Eichler
  first (3g).
- **Three engine tests fail now and then, as they did at 3d's head.**
  `an_activation_during_a_pass_drops_only_removed_instances` took the first run its
  executor saw to be `t/a`'s, but `t/b` can run first (2 in 30 at 3d's head); it now
  waits for `t/a`'s. Not fixed: `a_close_without_drain_gives_up_a_drain_and_the_pass_being_built`
  (7 in 30 at 3d's head, 4 in 30 at 3e's) and
  `a_close_that_runs_out_of_time_can_be_waited_on_again` (1 in 30 and 2 in 30): the
  live passes of the writes made while the build is held have not committed when the
  test closes, or within ten seconds. Holding a reading before the plan, so that the
  pass held is surely a build pass, did not change how often they fail.
- **On Eichler the budget costs nothing measurable.** 3d's measurement, rerun on a
  fresh layout-9 copy for 3d's head and for 3e's (redefining the 30,079 cleaners,
  then 180 s of three writes every 2 s, 180 s more resumed, and 180 s of one write
  every 2 s):

  | | 3d: write to G, medians | 3d: output rows/s | 3e: write to G, medians | 3e: output rows/s | 3e: turns dropped |
  |---|---|---|---|---|---|
  | Activation, then three writes | 0.21, 0.20, 0.13 s | 41,575 | 0.21, 0.21, 0.14 s | 41,810 | 13 of 231 |
  | Resumed | 0.26, 0.18, 0.11 s | 40,616 | 0.27, 0.18, 0.12 s | 41,488 | 2 of 230 |
  | One write | 0.32, 0.19, 0.13 s | 59,660 | 0.33, 0.18, 0.13 s | 60,772 | 0 of 240 |

  Medians are for writes to a cleaner's input, to another cleaner's and to an
  unbound stream; writes became visible in 0.04 to 0.13 s in both. Activation
  took 3.51 s (publication 1.11 s), against 3.35 s (1.08 s). 3d's notes do not
  record drops. The script labels its writes "built" and "unbuilt" from
  `describe`, whose rows come in stream order, not the order asked, so those two
  labels are not what they say; both runs have the same mix.
- **A correction of 2.5 million readings goes to building.** Written into a built
  cleaner's input as 63 requests of 40,000 readings (requests are at most 4 MiB),
  one second apart over the 29 days before its last reading. The driver admitted
  them as six source epochs of 40,000 to 640,000 keys. One live pass a source
  epoch, as the read point allows: the first read 80,128 rows and evaluated three
  windows, the second read 403,243 rows and ten windows, the third counted the rest
  and moved the cleaner's frontier back 26 days, reading nothing; the cleaner then
  built in 26 build passes (about 86,000 of its rows each, 100 s in all) beside the
  other cleaners. No live pass charged more than 500,000 rows. G passed the last
  bulk epoch 5.5 s after the first request. An unbound write made then waited
  4.9 s for G, behind six live passes of 0.1 to 1.1 s each over epochs much larger
  than `pass_rows / 8`; the next, 4.9 s later, took 0.54 s, and the rest took 0.11
  to 0.25 s, as before (medians 0.29 s before and 0.31 s after, for the cleaner's
  inputs). A source epoch is the unit the read point moves by, so an admission of
  more keys than `pass_rows / 8` makes a live pass read more than its share;
  capping what one source epoch admits is left to 3f.

## Found while building 3f

What 3f does differently from sections 2, 4 and 9, and what it found.

- **A source epoch took writes while their keys fit `pass_rows / 8`**
  (`driver::compose`), the read point's unit, so that a bulk import would not
  make a source epoch one live pass must read over its budget. The first
  request was always taken, so a larger write was an epoch of its own, and a
  range delete counted as one key. Measured on Eichler (below), this cap was
  reverted in 3g; see the decision at the end.
- **On Eichler the cap makes the bulk correction slower, not faster.** 3e's
  measurement rerun at 3f's head on a fresh layout-9 copy (the cleaners'
  redefinition with 60 s of writes, then 2.5 million readings into a built
  cleaner's input as 63 requests of 40,000, with a write every 2 s): each
  request is now a source epoch of its own (two would be 80,000 keys, over
  `pass_rows / 8` = 62,500), and each gets a live pass of its own, charged
  80,000 to 128,000 rows. But the driver published the 62 source epochs back
  to back, 35.1 s in all (0.16 to 1.26 s each), and no live pass committed
  between them: the driver takes `stepping` again as soon as it lets it go,
  so the evaluator's commit waits until the log is empty. The 62 live passes
  then took 0.27 to 0.57 s each, 19.6 s in all. `G` passed the last bulk epoch
  55.7 s after the first request (3e: 5.5 s), and writes made meanwhile waited
  35.3 s and 20.5 s for `G` (3e: 4.9 s). Medians before and after were as in
  3e (0.29 and 0.33 s for a built cleaner's input, 0.11 to 0.12 s unbound).
  So the 4.9 s case is not gone: it is longer. Two costs are fixed per epoch,
  not per key, and the cap multiplies them: a source epoch's publication
  (about 0.5 s on this store, against 0.7 s for 3e's epochs of up to 640,000
  keys) and a live pass (about 0.3 s). And the driver starves the evaluator
  while requests are pending. Either a handoff of `stepping` to a waiting
  evaluator commit after each source epoch, or a cap well above `pass_keys`
  (or none), is needed before the cap helps; which is a decision for 3g's
  measurements. The logs are in `/home/gabe/data/escapement-step3/f3/`.
  3g reverts the cap (Decision 5) and makes the handoff (Decision 7).
- **The wait for builds is `snapshot_built`**, `built=True` in Python. It waits
  until `G` reaches the request and then until no record with no error
  reflects an epoch before the request's, or no build pass can find work. A
  record's `reflects` is the cursor of the pass that gave it and never moves
  while the record stays, so every build the request started, through an
  activation, a retry or the budget, is such a record. The evaluator publishes
  the oldest such `reflects` (`Memory::oldest_building`) with the cursor, under
  one lock, so a waiter never sees the cursor at the request with the records
  from before it. It waits for every build in progress when `G` reached the
  request, earlier requests' included, and not for later requests' with one
  exception: a reader held behind a failure that reflects an epoch before the
  request keeps the wait going while a later request's build runs, until no
  build pass finds work. A close ends the wait with `Closed`, since a drain
  does not wait for builds.
- **A write right after an activation is not built at `G` for the new
  instances.** With no reading yet, the activation's build pass and the
  write's live pass race: the live pass leaves the window to the record's
  stale side, and reconcile drops the build pass's turn for the write, so
  `snapshot(after=write)` can lack the new output until the next build pass.
  The tanks example now waits for the activation with `built=True` before
  writing.
- **`describe` reports `activating`** for each instance the plan at the
  snapshot adds, redefines or rebinds compared with the plan at its `G`, when
  an epoch in `(G, snapshot]` activated a plan; otherwise it reads no plan.
  The reason comes first, before a failure the instance's old record names,
  and its readers are `held` by it. Section 2 has the comparison by digest
  only; rebinds count too, since a rebound instance's windows change at the
  pass.
- **`Status::building` is `Status::evaluating`**, with `kind`, `after`,
  `through` and `rows`; its phase is "evaluating" rather than "building".
  While a build pass runs it is the build pass's; the live passes beside it
  are not shown, as in 3d.
- **The close tests' failures were the tests'.** With no reading before the
  plan, the build pass after the activation could end the record before the
  first write published, and that write's live pass was then the pass the
  gate held. And "the last epoch is a pass over the one before" did not mean
  both writes' live passes had committed: they may have one each. The tests
  write a reading before the plan, wait for the second write's receipt, and
  compare `G` with its epoch: 0 failures in 50 runs of each, alone and
  together, against 7 in 30 and 2 in 30 before.
- **A wait held retention back.** `applying` pinned the retention floor while
  it read a request's epoch, so the prune after the live pass over the request
  could stop at the old floor, and retention stayed an epoch behind until
  another epoch published (`the_driver_prunes_after_each_epoch`, about once a
  run of the whole suite under load). The lookup reads only epoch records,
  which a prune never removes; it holds no lease now.
- **The rayon pools are shared by every engine in a process**
  (`schedule::pool`). One engine's pass held in a function holds pool threads
  every other engine's passes of the same size need. Acquirium opens one
  engine a process, so this is not changed; giving each engine's memory pools
  of its own is a small change if that stops being true.

## Found while building 3g

- **A steady stream of writes starved builds.** A build pass was planned only
  when no source epoch was due, and when one was, the evaluator paused the
  build in progress again as soon as a live pass ended, before a waiting run
  had woken to take its place. Under writes that keep a source epoch due
  whenever a live pass ends (on Eichler, ten writes a second against live
  passes of about 0.3 s), no build pass was planned and one in progress sent
  nothing. `a_steady_stream_of_writes_does_not_starve_a_build` (writes every
  millisecond, live passes of 5 ms) timed out at 30 s. Now, after
  `LIVE_STREAK` (eight) live passes in a row that leave records to build, the
  next turn is a build pass's (`State::live_streak`), and `Progress::resume`
  grants the runs waiting then a place even if the next pause comes first. The
  executor still holds at most one build run per worker. The test passes in
  about 1.4 s; with the grant alone it timed out, and with the first version
  of the turn alone (below) it took 18.6 s. A first version handed the turn to a build after every live pass;
  on the replay that made the five Niagara writes wait 6.3 s for `G` behind the
  first build pass's planning, so the turn now waits for a streak that writes
  in ones and twos do not reach.
- **Readers built after every other root.** Roots were ordered by readers held,
  then shallowest first. On the replay the 75 cleaners the `kwh-*` instances
  read were built first, as section 5 has it, but the `kwh-*` instances did not
  follow them within a pass (the roots' slices spent the budget, 500,000 to
  640,000 rows a pass), and as roots of their own, at depth 1, they came after
  all 30,004 other cleaners: after 83 build passes none had built a window.
  Roots are now ordered deepest first among those holding as many readers. A
  reader is a root only once its cap has passed its frontier, so it never waits
  on its inputs.
- **Build runs bounded by rows alone held a worker for seconds.** On the replay,
  once the 75 cleaners were built the `kwh-*` instances took 15 build passes of
  50 to 210 s each, against 3 to 8 s for the cleaners' passes, and writes to a
  built cleaner's input waited for `G` 5.6 to 9.8 s (to an unbuilt one's,
  0.13 s). The pass notes show why: every build pass costs 1.1 to 1.7 ms of a
  worker a window, cleaners and `kwh-*` alike, but a cleaner window reads about
  25 rows and a `kwh-*` window one, so a pass of 500,000 rows held 250,000
  `kwh-*` windows and a run of 7,812 rows held about 7,000, some 8 s of a
  worker. A write to a built cleaner's input evaluates the cleaner, and its
  live pass waited for a worker behind such a run; a write to an unbuilt one
  evaluates nothing. Nothing stalled: the build evaluated about 1,700 windows
  a second throughout, and its output rows a second fell only because a
  `kwh-*` window writes one row. Build runs and the messages that pack them
  now hold at most `build_run_windows` windows, a thirty-second of
  `build_run_rows` (244 by default, about 0.3 s of a worker), which leaves the
  cleaners' runs of 100 to 350 windows about as they were. The passes are still
  charged in rows, so a pass of `kwh-*` windows is still minutes long; it
  costs a write nothing now, and the 3.9 million `kwh-*` windows take about
  40 minutes of two workers however they are divided. Rerun with the cap,
  writes to built cleaners' inputs reached `G` in 0.32 s (median; p90 0.43 s,
  most 1.6 s), against 1.55 s, 5.9 s and 9.8 s, and the cleaners went on at
  41,000 to 62,000 output rows a second once the `kwh-*` windows were done.
  The cap costs the `kwh-*` windows about a quarter more each (580 runs a pass
  where 40 were): 1,490 windows a second over the run. A larger cap trades
  that back against the wait. Charging windows to the pass budget, or sizing
  runs and passes from measured time, is step 5's.

- **Activating 270,000 instances took 268 s to publish.** `check_publish`
  looked for a repeated stream by scanning the streams before each new one,
  quadratic in the 540,000 streams the activation adds; every write waited
  behind the epoch. It uses sets now: 10.9 s on Eichler, and 7.6 s on a
  scratch store, against 0.8 s for 30,000.
- **A build pass took at most 168 roots.** Three sizing rounds of 8, 32 and
  128 roots at two workers. The 270,000 new instances, whose inputs are empty,
  took 1,608 build passes and 26 minutes. Seven rounds now, up to `pass_rows /
  64` roots a pass, and only roots with little to read take the later rounds:
  35 passes and 149 s.
- **Parallel live turns each took what was left of the budget.** A live turn
  that counts its reads first compared its count with the rows left, and turns
  start in parallel, so on the bulk import onto 300 cleaner inputs live passes
  charged up to 1.2 million rows of 500,000, about one 43,200-row turn for each
  of 16 threads. A turn now reserves what it counted (`Budget::reserve`) until
  its reads are charged. Counting by bucket through the prefetch store also
  charged the rows it counted, through the default `counts`; it now asks the
  inner store. The live passes of that import still charge up to 942,000 rows:
  reads stay under the budget (475,000), and each turn's differences, about as
  many rows as it reads for a cleaner, are charged after it is read. Bounding
  those would need an estimate of a turn's differences before it runs; instead
  the budget now bounds reads only (Decision 8).
- **Held readers re-read little.** On the replay the 73 `kwh-*` instances that
  built evaluated 1.03 windows for each window they built (2.96 million for 2.88
  million): with roots deepest first they build in a few large turns (59 of 71
  in one), so the re-reading 3d found in small turns does not show. No fix.
- **`reconcile` drops few turns.** 3 of 229 committed turns on the replay's
  first 35 minutes, each in a `kwh-*` pass of 70 to 100 s.
- **The first live pass after open** read the 30,154 records and committed
  2.7 s after `Engine.open` returned on the replay, and a first write on the
  store with 300,079 instances reached `G` in 4.4 s, against 0.44 s for the
  rest. Once per open; loading lazily is not worth its complexity yet.
- **A one-reading epoch costs more with 300,000 instances.** On Eichler,
  write to visible 0.18 s and to `G` 0.44 s with 300,079 instances, against
  0.16 s and 0.30 s on the same store with 30,079 (0.10 s and 0.26 s on a
  fresh copy); on a scratch store with trivial instances, 0.08 s and 0.18 s
  at 270,000 against 0.03 s and 0.06 s at 30,000. Every source epoch lists
  every stream (`repair::sources` clones `Store::streams`, 570,000 here, and
  builds a map of their kinds) and checks each new stream against all of
  them, and every pass builds a name map of every stream. Keeping the streams'
  names and kinds in the driver's and evaluator's memory, updated by the
  streams each epoch adds, would remove both. Done after 3g (below).
- **Four `kwh-*` instances failed on the replay**, with "transform timestamps
  must have microsecond precision": the check script's writes used nanosecond
  times, which the cleaners pass through. Not the engine's.

## Found while finishing step 3

The two checks 3g failed, rerun on a fresh copy of the backup with the same
scripts and no other engine on the machine (`results.md`, "Finishing step 3").

- **The streams are kept in memory.** A store loads its streams once, as one
  `series::Streams` that each publication adds its new streams to, and
  `Store::streams` shares it. Source epochs, the driver, passes, `reconcile`,
  admission and `describe` look up the names and ids they need instead of
  listing every stream. A one-reading write reached visible in 0.088 s and `G`
  in 0.252 s with 30,079 instances, and 0.102 s and 0.267 s with 300,079
  (medians of 50; 3g 0.176 s and 0.437 s). On a scratch store with trivial
  instances both sizes take 0.027 s and 0.049 s (3g 0.03 / 0.06 s at 30,000,
  0.08 / 0.18 s at 270,000). The first write after an open still reaches `G`
  in about 4.4 s at 300,079 instances, reading the records.
- **The budget bounds reads** (Decision 8). On the bulk import onto 300
  cleaner inputs no pass read more than `pass_rows`: live passes at most
  475,260 rows, holding at most 467,406 differences (942,645 rows in all),
  build passes at most 238,298 rows and 234,326 differences. RSS peaked at
  18.2 GiB (3g 17.3 GiB, with a DuckDB limit of 32 GiB); the store held the
  270,000 extra instances and their 540,000 streams, and opened at 9.7 GiB
  against 9.3 GiB.

## Decisions

Reviewed with the user on December 10:

1. **`snapshot(after=receipt)` waits for derived values by default**, with
   `derived=False` for the applying epoch.
2. **No migration in the engine.** Upgrades go through Acquirium's
   `acquirium migrate`; backward compatibility with layout 8 is not a goal.
3. **The windows before a failure publish.**

Decided after 3d:

4. **Build passes run beside live passes, with optimistic concurrency.** A write
   pauses the build pass in progress, its live pass commits, and `reconcile` drops
   what the live passes changed under the build before the build commits at the
   cursor they left (section 5, alternation). This replaces passes run one at a
   time, under which a write waited for the whole build pass in progress.

Decided after 3f:

5. **A source epoch takes writes whatever their keys.** 3f capped the keys one
   source epoch admits at `pass_rows / 8`. On Eichler that turned the 2.5
   million readings of 3e's bulk correction from 6 source epochs into 62, and
   `G` passed them 55.7 s after the first request instead of 5.5 s. Requests
   apply in order and `G` is one cursor, so every epoch is paid for in turn,
   and each has a fixed cost however few keys it holds: about 0.5 s to publish
   and 0.3 s for its live pass. The budget already bounds what each live pass
   reads, by turning what does not fit into frontiers, so the cap bought
   nothing for the time it cost. It is reverted.
6. **A write queued behind a bulk import waits for that import's few large
   epochs.** Accepted: no separate lanes for small requests, and no cursor
   inside a source epoch.
7. **The driver and the evaluator take turns to publish.** A pass commit
   that waits for `stepping` when a source epoch ends goes before the
   driver's next one (`Shared::stepping`, a turn kept in the engine's state
   in place of the mutex). The driver used to take the lock again as soon
   as it let it go, so while requests were pending no pass committed, and on
   Eichler 62 source epochs published back to back, 35 s, before the first
   live pass over them. The evaluator has one commit in hand at a time and
   runs a pass between two, so the driver waits for at most one commit a
   source epoch.

Decided after 3g:

8. **The budget bounds reads only.** `pass_rows` limits the rows a pass reads,
   inputs and the stored outputs it compares with. The differences it holds
   until the commit are counted and reported, in the pass's note
   (`differences`) and in `status()["evaluating"]`, but not charged. 3g charged
   each turn's differences after its reads, so the live passes of a bulk import
   onto 300 cleaner inputs read at most 475,000 rows and still charged up to
   942,000. Reserving an estimate of the differences before a turn reads would
   honour the limit, but would halve what a live pass reads for functions that
   write as much as they read. Reads are what bound a pass's time and the input
   it holds, so the limit stays on them, and a pass holds about twice
   `pass_rows` in all. A function that writes far more rows than it reads would
   make a pass hold more; none does on Eichler.
