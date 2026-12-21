# Failures and builds

## Falling behind

Normally every instance's output reflects the sources at the evaluator's
cursor `G` ([Execution](execution.md#two-kinds-of-epoch)). An instance falls
**behind** when:

- a plan activation adds or redefines it, and it has not been built yet;
- its work in a live pass does not fit the pass's [budget](execution.md#the-budget);
- its function fails;
- its template is paused while work is pending;
- an instance it reads is behind.

In every case the engine knows how far the output is current and which epoch
the rest reflects.

## Maintenance records

An instance that is behind carries a **maintenance record**:

```text
Maintenance { definition, reflects, frontier, error }

definition   the definition the stale side was computed under ("" for none)
reflects     the cursor the stale side reflects
frontier     the first anchor not built (the start of time when nothing is)
error = None
      | Failed { kind, message, windows }   the function failed on these anchors
```

The frontier splits the instance's event time in two:

```text
                       sources as of G                    stale
event time ──────────────────────────────────────────┬──────────────────►
instance, no record   ████████████████████████████████████████████████████
instance with record  ███████████████████████████████│░░░░░░░░░░░░░░░░░░░
                                                     frontier
```

**Invariant**, at every published epoch:

- **Before the frontier**, every window holds the current definition applied
  to its inputs as of `G`.
- **From the frontier on**, if `definition` is the current one, every window
  holds its output on inputs as of `reflects` or later. If it is not (the
  instance is new or redefined), nothing is claimed.

An instance with no record is current: in effect its frontier is at the end
of time. Work that cannot be done now moves the frontier back to the first
window not done, which never breaks the invariant. When `G` moves, no record
changes: the built side is always at the shared cursor.

## Holds

An instance that reads an instance with a record is **held**: its frontier is
no later than the first of its own windows that would read its input's stale
side.

```text
cap(B) = min over B's bindings to an output of A that has a record:
           first anchor of B that reads A at or after A's frontier
frontier(B) <= cap(B)
```

Suppose an input is stale from noon onward. An hourly point window with
two hours of **lookahead** first touches noon at 10:00. A point window
with only two hours of **lookback** first touches noon at 12:00. These
caps assume the input stays bound and both anchors are active. A held
reader can keep working before its cap without consuming stale input.

## Reasons

`snapshot.describe()` reports, for every derived stream, `behind = None` when
its instance is current at the snapshot's `evaluated`, and otherwise its
`frontier`, `reflects` and the first `reason` that applies:

| Reason | Meaning |
| --- | --- |
| `activating` | A plan activated after `evaluated` adds, redefines or rebinds the instance, and the evaluator has not reached the activation yet |
| `failed` | Its function failed (`kind`, `message`, `windows`); the frontier stays at the first failure until a retry is due |
| `paused` | Its template is [paused](#pausing) (`since`, the epoch that paused it); nothing of it is evaluated until it is resumed |
| `held` | It reads an instance that is behind (`by` lists the failed, paused, building or activating instances upstream), and is built only up to its cap |
| `backfilling` | Its own windows from the frontier on are being built in build passes |

A reader of an `activating` instance reports `held` by it until the
evaluator's pass over the activation gives the instance its record. A
reader of a paused instance with a record reports `held`, with the paused
instance among `by`; a failure is reported before a pause.

## Failures

A function fails if it raises, returns invalid rows/ports, fails to load,
crashes, times out, or exceeds a limit (`kind`: `raised`, `invalid`, `load`,
`crashed`, `timed_out`, `output_limit`, `limit`).

A failure isolates to the failing branch—never the pass:

- The failing instance's frontier moves to its first failed window, if that
  is before its frontier, and its record names the failure. When the
  function named the window it failed on (`raised`, `invalid`), the windows
  before it keep their new results; otherwise (`load`, `crashed`,
  `timed_out`, `limit`) nothing of the pass is kept and the frontier is the
  earliest dirty window.
- **Held** readers downstream keep being evaluated up to their caps, and
  report `held` with the failed instance in `by`.
- Source writes and independent branches publish normally.

```{figure} _generated/diagrams/failure-holds.svg
:label: fig-failure-holds
:alt: A two-branch DAG in one pass. On the top branch, probe_1 publishes, tank_mean/tank_a raises at 09:00 and records Failed with its frontier there, and high_alarm/tank_a is held, built up to its cap, with the windows reading 09:00 waiting. On the bottom branch, probe_3, tank_mean/tank_b, and high_alarm/tank_b evaluate and publish normally.

Failure isolation and holds. `tank_mean/tank_a` fails and holds its downstream alarm at its frontier; `tank_b` and all source writes publish normally.
```

A failure in a build slice is at or after the frontier, so the frontier stays
where it is and the built side keeps getting live work in every pass.

A failed database commit is different: nothing becomes visible. The driver or
the evaluator, whichever was committing, reports it in `status()` (`fault` or
`evaluator_fault`) and tries again after a pause. A build pass that panics is
handled the same way: nothing of it commits, `evaluator_fault` gives the
panic's message, and a close does not wait for it.

## Retries

Because functions are deterministic, a failed instance is not retried every
pass. It is **due** only when:

- a live pass's dirty set meets one of its failed `windows` (or any earlier
  window, if it reads its own output);
- a plan activation changes its definition or bindings;
- `engine.retry(...)` names it, or retries every failed instance.

Transient failures (`crashed`, `timed_out`) are retried once at once on a
solo run before recording a failure.

```text
  Current ──(fn fails)──► Failed ──(input/plan change or retry())──► Backfilling ──► Current
     │                                                                                 ▲
     └──(upstream behind)──► Held ──(upstream built past its windows)──────────────────┘
```

When a failed instance is due, the live pass clears its error, and build
passes continue from its frontier, paying only for the windows that changed
while it was behind.

## Builds

An activation evaluates nothing when it publishes. The evaluator's next live
pass finds it among the epochs after `G`, and:

- gives each **new** or **redefined** instance a record with its frontier at
  the start of time, which build passes then move forward;
- applies a **rebound** instance's changed spans as live work, within the
  budget, or gives it a frontier at the earliest rebound window;
- forgets the records of **removed** instances, which the activation ended.

A removed instance's stream reads as empty from the activation on; a later
plan that outputs it again makes it readable again.

[Build passes](execution.md#build-passes) then run beside live passes until
every frontier is at the end. While they do, writes keep being evaluated in
live passes: each pauses the build, commits, and lets it go on
([figure](#fig-build)). A long build hides only the stale side of the
instances it builds, and `describe` says where each one stands.

To wait for a build, pass `built=True`:

```python
receipt = engine.activate("deploy-2", plan)
snapshot = engine.snapshot(after=receipt, built=True, timeout=600)
```

It returns once `G` has reached the activation and every build in progress
then has ended: each of their instances is built, or stopped by a failure
(`failed`, or `held` behind one). It does not wait for builds that later
requests start. `status()["backfilling"]` counts the instances still to
build, and `status()["evaluating"]` reports the pass in progress.

## Recomputation

Repair evaluates a window again only when something it reads, or its
definition, changed. When something outside the plan changed, such as a
library the function calls, a recomputation asks for it explicitly:

```python
receipt = engine.recompute("ops-1", [("pca", "engineering")], [(start, end)])
status = engine.wait_recomputation("ops-1", timeout=600)
```

A request names instances and half-open anchor ranges, `None` for an open
end; leaving `ranges` out means all history. Admission refuses an empty list
of ranges, a range whose end is not after its start, and an instance the
plan does not have. It also refuses a request naming only a failed instance:
retry it, which resumes its work. A request is deduplicated by its ID like
any other.

**Applying it.** The source epoch that applies the request writes one row
per instance to the `recomputations` table, resolved against the plan and
records then ([Storage](storage.md#recomputations)). The anchors it
**requested** are the ranges merged and cut to the instance's activity
bounds; they start out **remaining**. An instance that had failed, or whose
bounds the ranges miss, is **skipped** with the reason and nothing is
forced. An epoch that applies a recomputation applies no activation after
it, so the rows always resolve against the plan their request was admitted
under.

**Evaluating it.** Remaining anchors are evaluated whether or not their
inputs changed:

- before an instance's frontier, in [build passes](execution.md#build-passes),
  as live work on its built side, a chunk at a time sized like a slice. The
  frontier does not move, and a range is never widened to the gap between
  two ranges;
- from the frontier on, by the instance's own build slices, which evaluate
  remaining anchors they pass instead of skipping unchanged ones: pending
  backfill satisfies the request once, rather than running twice.

An evaluation counts toward a row only if it read an epoch at or after the
one that applied the request. Evaluations made earlier do not count, even
when they covered the same windows. Each request keeps its own rows, so
overlapping requests progress independently and share any evaluation made
after both. Value-change gating is unchanged: readers are evaluated only
where an output changed, and an instance that reads its own output carries
on past the range while its results differ. A build pass brings such a
carry only as far as its budget reaches. The instance's frontier then moves
back to where the carry stopped, and its slices in later build passes
evaluate every window from there, so a change early in a long history is
carried a budget at a time rather than in one pass. Readers that do not
read their own output are evaluated in the same pass, however small the
budget: their work is bounded by the windows that read what changed.

**Failures and plan changes.** A failure leaves the remaining anchors in
place. Once a retry lifts it, the build passes resume them. The status
reports work held by the instance's own failure, or by a failed instance
upstream, as `failed`, once live passes have evaluated every applied
request, so a retry applied but not yet taken up does not read as a
failure. A plan that removes, replaces or redefines an
instance **supersedes** what remains, with the reason; the redefinition's
own rebuild evaluates every window anyway. New bounds supersede the remaining
anchors outside them. Unrelated changes, rebinding and widening leave the
work as it is. A new instance under an old name never takes up a removed
one's request.

**Following it.** `engine.recomputation(id)` reports the request's state:
`admitted`, `pending`, `complete` (every requested window evaluated and
published, superseded or skipped), or `failed` (only work a failure holds is
left). For each instance it reports the requested, completed, remaining and
superseded anchor ranges, and two window counts. `evaluated` is exact: the
windows the request's evaluations brought to the read point, counted as
they happen and stored with the row, so once nothing remains it never
changes, whatever later writes, corrections, deletions or plan changes do.
`remaining` is an estimate: at most that many windows are left, from the
stored extents (gaps between readings count too), zero once nothing
remains, and absent when it cannot be estimated. Completion covers the
requested instances only; repairs downstream go on, as `describe` shows.
`wait_recomputation` returns at completion or failure. A timeout raises and
the work goes on. A request's rows are kept and pruned together: while any
instance of it has work remaining, every row stays, finished ones included.
Once none has, its rows go when retention passes the epoch that applied it,
and its status is then no longer found.

`engine.preview_recompute(instances, ranges)` counts the work without
evaluating or writing anything. Per instance it reports the requested and
effective ranges, the built windows that would be evaluated again, the
pending ones (backfill or other requests) that count once, input and output
rows, whether evaluation carries past the range, and the instances
downstream. The work the requested windows may cause beyond themselves,
in a sequential instance past the range and in every reader where the
output it reads may change, is counted apart, as potential work
(`docs/execution.md`, "Previews"). Counts are upper bounds from stored
extents, and no time estimate is made.

What each way of running a function again does:

| | Runs | Which windows | Downstream | Changes state |
|---|---|---|---|---|
| Repair | On its own, every pass | Windows whose inputs or definition changed | Where outputs change | Publishes |
| Retry (`retry`) | When asked | A failed instance's windows from its frontier and failure | Where outputs change | Lifts the failure and publishes |
| Recompute (`recompute`) | When asked | Every window anchored in the ranges, changed or not | Where outputs change | Publishes; keeps progress per request |
| Preview (`preview`, `preview_recompute`) | When asked | None: counts what would run | Counts what may run, apart | Nothing |
| Pause (`pause`, `resume`) | When asked | None until resumed; then the windows written meanwhile | Held behind it | Writes the pause; keeps every other request's work |
| Acquirium simulation (read-only trials) | When asked | Chosen windows, against chosen inputs | Not evaluated | Nothing: results are returned, not published |

## Pausing

A pause stops a template's evaluation without stopping anything else:

```python
receipt = engine.pause("ops-2", "pca")
engine.snapshot(after=receipt, derived=False)  # applied
engine.wait_paused("pca", timeout=600)         # nothing of it running
...
engine.resume("ops-3", "pca")
```

**Requests.** `pause` and `resume` are requests in the log, admitted
against the plan the requests before them leave: a template that plan does
not have is refused, as is any pause on PostgreSQL. A pause of a paused
template, or a resume of one that is not, changes nothing. The source epoch
that applies them writes them to the `pauses` table
([Storage](storage.md#pauses)), and once it commits the engine's in-memory
registry has them (`crate::pause`). A reopened engine loads the table
before it starts its evaluator, so no pass runs ahead of a committed pause.

**Taking effect.** Every turn of every pass asks the registry before it
evaluates. A turn of a paused template evaluates nothing, so a pass in
flight starts no new evaluation of it from the moment the pause commits.
The registry counts, per template, the passes in flight that already began
a turn of it: until each has committed or ended, the pause is `pausing`;
then nothing of the template is evaluating or unpublished, and it is
`paused`. `engine.pauses()` reports both, and `wait_paused` waits for the
second. A resume takes effect for the passes planned after its epoch: a
build pass planned while the template was paused stays clear of it.

**While paused.** Writes go on being accepted and published, and other
templates are evaluated as before. A live pass treats a paused instance's
dirty windows as it does work that does not fit its budget: the frontier
moves back to the first of them, and the record keeps the epoch its stale
side reflects. Build passes take no paused instance as a root, give it no
slice, and let no input move it. When a build pass changes a paused
reader's built side, its frontier moves back over the windows changed; a
record created there reflects the build's cursor, which a build pass never
moves, so it names no definition and is evaluated whole from its frontier
after the resume. Nothing is retracted and no activity bound is applied
while paused: those wait for the build passes after the resume too.
Readers are held at the paused instance's frontier, as behind any building
input.

Failures, retries and recomputations keep their work. A failed instance
stays failed; a retry sent while paused lifts the failure, and the build
passes after the resume continue from the frontier. A recomputation's
remaining anchors of a paused instance wait, and its status reports them
`paused` (with `held_by` naming paused instances upstream), not `failed`;
the request stays `pending`.

**Plan changes.** Redefinition, rebinding, new instances and new activity
bounds keep the pause: the plan's changes are recorded as for any building
instance, and evaluated after the resume. A plan that removes the template
ends its pause in the activation's epoch, so a template added again under
the name starts unpaused.

**Resuming.** The build passes after the resume bring the paused instances
from their frontiers through every write, and their readers after them,
each dirty window once, to what a store built from the start would hold.
Resume returns once admitted; `snapshot(after=receipt, built=True)` waits
for the work. While a template is paused, that wait does not wait for it:
no build pass plans its work, so like a failed instance it ends the wait,
and `describe` reports it `paused`.

**Costs.** A paused instance's record keeps the epoch its stale side
reflects, and [retention](storage.md#retention) keeps the history after the
oldest such epoch: a long pause holds history, and the store grows with the
writes made during it. An idle paused template costs nothing per pass; a
write to what it reads costs a frontier comparison in the live pass. A
reader whose built side a build pass changed is evaluated whole from its
frontier after the resume. Closing works as for any building instance: a
drain does not wait for builds, and the pause stays in the store.

## Restarts and closing

- **A crash mid-pass loses at most that pass.** Nothing of a pass is visible
  until its epoch commits. On open the evaluator reads `G` and the records
  and starts the next pass from them; the same `(G, H]` gives the same
  results.
- **A crash mid-build resumes at the committed frontiers.** Every build pass
  commits its frontiers with its slices' differences, and the remaining
  anchors of recomputations with them.
- **Closing** with `drain=True` applies every pending request and runs live
  passes until `G` reaches the last source epoch, so derived values reflect
  every applied write. It does not wait for builds. A close without drain
  gives up the pass in progress.
- **Retention** keeps every epoch from the oldest of `G`, the oldest
  `reflects` and the cursor a build in progress read at
  ([Storage](storage.md#retention)).

## Checking a subset of builds

Rust `Snapshot::behind()` and Python `snapshot.behind()` return the unfinished
instances at one epoch, keyed in Python by `(template, key)`. They use the
same reasons as `describe` without enumerating source streams or duplicating
records for multiple ports.

For a published activation at input epoch A, first check that the snapshot's
`evaluated` has reached A. For the instances changed and the readers they
can affect, a record with `reflects < A` still matters. A failure, pause or
hold can prevent completion. A record reflecting A or later belongs to
later work. This is the epoch comparison used by `snapshot_built`, restricted
to the chosen instances. It does not request computation. Changes published
in the same epoch share the barrier. The caller must verify that the selected
definitions and bindings are still installed, including across removal and
reuse. Missing instances have no records either.

A caller can invalidate a target when a subsequent edit changes one of its
instances or a dependency. An edit to an independent scope of the same
template leaves the original target intact. A matching final definition
alone cannot prove continuity across replacement and restoration. Acquirium
keeps process-local tokens for disjoint sets of affected scopes, discarding
a whole token on overlap. Restart invalidates those tokens. Waiting for an
empty set gives no guarantee about earlier builds.

With no pending activation, `behind()` visits the maintenance records and
uses the validated dependency graph to resolve upstream holds. While an
activation is outstanding it can visit the full plan, including readers
whose own definition is unchanged. A caller retrieving every unfinished
instance still pays for every returned record.

Python `snapshot.plan_versions(after, template=name, through=end)` and Rust
`Snapshot::template_versions` select changes in `(after, end]` through at most
the snapshot epoch. In Python, omit `through` for the snapshot epoch.
Plan rows can outlive readable snapshots. Read them from a later snapshot
when the page ends before reading retention. DuckDB filters all three
tables before decoding rows. Loading the stream dictionary and decoding
all matching rows of a wide activation can still be expensive. Other
stores can filter after reading changes for all templates.
