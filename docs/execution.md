# Execution

## Example

Tank A has two probes. `tank_mean` computes their 1-minute bucket mean;
`high_alarm` writes 1 when the mean exceeds 25, else 0. Epoch 1 writes the
two readings and epoch 2 evaluates them:

```text
time       09:00:10   09:00:40
probe_1    20.0
probe_2               22.0

mean @ 09:00 = 21.0        alarm @ 09:00 = 0
```

Then a late reading arrives on `probe_1`: `33.0` at `09:00:50`. Epoch 3
publishes it and epoch 4 evaluates it. (The [Python example](python.md)
prints the same values; its epochs are numbered after the plan's activation
and the build passes that follow it, so its epochs 5 and 7 are 2 and 4 here.)

## The log

Every change enters through the **log**, an ordered durable queue in the
database.

**Admission** validates a request against the streams and pending plan,
appends it in a transaction, and returns a **receipt** (its log sequence). A
receipt guarantees durability, not visibility yet.

- Each `(source, request_id)` is deduplicated: resending identical contents
  returns the original receipt; different contents raise `Refused`.
- Each write's readings are compressed with zstd, or stored uncompressed when
  that is smaller. The retry digest and `max_request_bytes` both use the
  uncompressed form.
- Concurrent callers share admission transactions.
- When `max_pending` requests are queued, admission refuses new requests with
  `Capacity`.

## Two kinds of epoch

Two background threads publish epochs, one at a time:

```text
  log ──► epoch driver ──► source epoch ──► evaluator ──► pass epoch
          applies requests     sources,      evaluates      derived values,
          evaluates nothing    plans         every change   records, G
```

- The **epoch driver** takes pending requests in order and applies them as a
  **source epoch**: the source readings they write, the plans they activate,
  the retries they ask for. It evaluates nothing, so its cost does not grow
  with the plan.
- The **evaluator** owns every derived stream. It keeps a cursor **`G`**
  (`evaluated` in the status and on a snapshot): the latest source epoch
  whose changes every current instance reflects. Each **pass** it runs
  evaluates what changed after `G` and commits as a **pass epoch**: the
  derived differences, the instances' maintenance records, and the new `G`,
  in one transaction.

The two threads take turns to publish. A pass that is ready to commit goes
before the driver's next source epoch, so a long run of pending requests,
such as a bulk import, does not hold every live pass back until the log is
empty: the passes over its first epochs commit while the rest are applied.

Readers see all of an epoch or none of it. In the example, readers keep
seeing a mean of 21.0 at epoch 3, which holds the late reading, and see 25.0
from epoch 4.

```{figure} _generated/diagrams/epoch-flow.svg
:label: fig-epoch-flow
:alt: Writers append requests to the log through admission and get receipts. The epoch driver takes a prefix of pending requests and publishes them as a source epoch. The evaluator's live pass then runs the dirty rule on what changed, builds runs, has Python workers evaluate them, and compares the results with stored rows. Changes flow on to downstream instances. One transaction publishes the pass epoch with the derived changes, the records and the cursor G. Readers take a snapshot, which is an epoch number, and read the tables as of it without waiting on either thread.

A source epoch and the live pass after it. Writers append to the log; the driver publishes the sources; the evaluator evaluates and publishes the derived values; readers query as of a snapshot without waiting.
```

### Source epochs

The driver takes up to `epoch_requests` pending requests in order, and
stops once they hold `epoch_rows` rows:

- Writes and retries batch together. A bulk import therefore makes a few
  large source epochs rather than many small ones: each source epoch costs a
  publication and a live pass however few keys it holds, and the live pass's
  budget, not the epoch's size, bounds what it reads. `epoch_rows` bounds the
  memory a publication needs. A write that holds more rows is published
  alone. Do not lower `epoch_rows` to reduce latency: every epoch has a fixed
  cost, so many small ones delay a large correction's derived values.
- A plan activation or a catalog publish ends the batch, so later writes
  validate against the new plan.
- A retirement takes a source epoch of its own. The writes admitted before
  it publish first, under the identity it ends, and a put admitted after it
  creates a new stream in a later epoch
  ([Stream identity](model.md#stream-identity)).

An activation writes the plan rows that differ and ends the records of the
instances it removes. It evaluates nothing: the evaluator's next pass finds
the activation among the epochs after `G`.

### Waiting for an epoch

`snapshot(after=receipt)` waits for the first epoch whose `G` reaches the
epoch that applied the request: the derived values reflect it.
`derived=False` waits only for the source epoch. `built=True` also waits for
the build passes the request started, such as an activation's (see
[Build passes](execution.md#build-passes)).

## Live passes

The evaluator runs a **live pass** whenever a source epoch is published after
`G`. A pass:

1. **Picks a read point `H`**: the latest source epoch the budget allows,
   and at least the first one after `G` (see [The budget](execution.md#the-budget)).
2. **Finds what changed in `(G, H]`**: one query over `readings` and
   `history`, which gives each changed source stream its changed intervals.
3. **Finds the candidates**: the instances bound to a changed stream, those an
   activation in `(G, H]` added, redefined or rebound, and those a retry names.
   No other instance is visited.
4. **Visits them in DAG order**, applying the [dirty rule](execution.md#dirty-windows-and-existence)
   to each and evaluating what is dirty. An instance whose output changes
   makes its readers candidates too.
5. **Commits** a pass epoch with `G = H`. An epoch with no differences still
   publishes, to store `G`.

A pass reads sources at `H` and derived streams at the latest published epoch
when it started. Only the evaluator writes derived streams, so they hold the
latest derived values however many source epochs publish during the pass.
Differences flow from an instance to its readers in memory, before the commit.

## Changed intervals

Storage reports where each stream changed between two epochs:

$$
\mathrm{changed}(s, e_0, e_1) = \text{event-time intervals where stream } s \text{ differs between } e_0 \text{ and } e_1
$$

Writes, corrections, point deletes, and range deletes all reduce to the same
representation: exact points for few changes, covering intervals for many.
Over-approximating is safe (extra work, never wrong results). For `probe_1`
between epochs 2 and 3, the answer is `{09:00:50}`.

## Dirty windows and existence

A window is **dirty** if it reads a changed interval. For each changed
interval $[a, b)$ on stream $s$, and each binding of $s$ to role $r$ on an
instance, the **dirty rule** marks $\mathrm{readers}_r([a, b))$
([Window arithmetic](windows.md#window-arithmetic)).

`probe_1` at `09:00:50` dirties one window on `tank_mean/tank_a`: the `09:00`
bucket. [Overlap](windows.md#overlap) scales fan-out: a 10-minute rolling mean
stepped every minute would dirty ten windows (`09:01`..`09:10`).

The engine then checks [existence](windows.md#existence) for each dirty window:
- **Exists**: scheduled for evaluation.
- **No longer exists** (last driving reading deleted): not called; stored
  output is removed.

## Runs and comparison

The engine batches an instance's dirty windows into **runs** sized by a row
budget. Overlapping read intervals are merged so each reading is fetched from
storage once; each run travels to a Python worker as Arrow IPC tables
(`windows`, `inputs`, `rows`, `stored`).

When several instances of one template each have a single run, their runs
travel together: one message carries the runs of many instances, up to the
row budget, and a pass sends at least one message for each worker so that
none sits idle. The worker still evaluates each instance on its own, and
each instance takes its own answer from the reply. An instance keeps only a
successful answer from a shared message. If its function raised, or the
whole message failed (the worker crashed, or the message ran past its time
allowance), the instance runs again alone, so its record is exactly what it
would have been had it never shared a message. A crash or a timeout delays
the other instances of its message by one try.

The worker calls the function once per window and returns rows tagged by
port. Every returned row is checked:
- declared port, and every declared port present;
- timestamp inside an evaluated window's body;
- finite float or string (exactly one), at most one row per `(port, time)`.

Returned rows replace everything those windows owned; omitted keys are
removed. Each result is compared with the stored value at the same key—only
differences become changes.

In the example, `tank_mean` reads `20.0`, `22.0`, `33.0` and returns `25.0`.
Stored was `21.0`, so `tank_a.mean` changes at `09:00`.

## Propagation and early cutoff

Derived changes become changed intervals for downstream instances in the same
pass. `high_alarm/tank_a` sees `tank_a.mean` change at `09:00`, evaluates
`25.0`, and returns `0`—equal to the stored `0`. No change is emitted and
propagation stops (**early cutoff**).

```{figure} _generated/diagrams/cascade.svg
:label: fig-cascade
:alt: The live pass over the late reading in the tank example. The late probe_1 reading at 09:00:50 dirties tank_mean's 09:00 window. The mean changes from 21.0 to 25.0, which dirties high_alarm's 09:00 window. The alarm evaluates to 0, equal to the stored 0, so propagation stops. Tank B's instance is never visited because nothing it reads changed. Source epoch 3 writes the late reading; pass epoch 4 writes the new mean and moves the old mean to history.

The pass through the DAG. The mean changes (`21.0 -> 25.0`); the alarm stays `0` and cuts off propagation; Tank B is untouched.
```

Lookbacks add along a chain (two 10-minute lookbacks can reach 20 minutes
downstream); early cutoff bounds how far a change actually travels.

## The full loop

Each instance runs the same five-stage loop, feeding its output changes into
the next downstream instance:

```{figure} _generated/diagrams/dirty-loop.svg
:label: fig-dirty-loop
:alt: Five stages in a row, worked through for a rolling mean with a ten-minute lookback and an anchor every minute. Changed intervals: probe_1 differs at 09:00:50. Readers, per binding: anchors 09:01 through 09:10. Existence: all ten windows still have a driving reading, so ten are evaluated and none removed. Run: one Arrow batch of ten windows, readings fetched once from storage, the function called per window. Compare: results against stored rows, keeping the four that differ. Those changes are changed intervals on the instance's output stream, and an arrow returns them to the first stage for the next instance downstream.

One instance's loop for a 10-minute rolling mean. One changed point dirties 10 windows; 4 outputs differ and feed the next stage.
```

## Running totals

An instance that [reads its own output](windows.md#own-output) feeds its own
changes back into later anchors of itself, evaluated strictly in anchor order
until the first unchanged output stops the chain:

```{figure} _generated/diagrams/running-total.svg
:label: fig-running-total
:alt: Three hourly buckets of a running total of flow that resets each day: 22:00, 23:00 and 00:00. A flow reading at 22:30 is corrected, raising the 22:00 hour's flow from 5 to 7, so its total changes from 5 to 7. That total is the 23:00 window's previous input, so 23:00 is evaluated and its total changes from 12 to 14. The 00:00 window starts a new day and ignores previous, so it returns 4 again, unchanged, and evaluation stops.

Daily running total after a correction at 22:30. `22:00` and `23:00` change; `00:00` resets, stays unchanged, and stops the chain.
```

This is the only case where an instance's windows cannot run in parallel. A
chain that early cutoff does not stop runs as far as the pass's budget
allows; the rest of it is built in build passes.

## Other kinds of change

A **cut** is `(definition, epoch)`. Advancing an instance from cut $e_0$ to
$e_1$ dirties:

- **all anchors**, if the definition changed;
- $\mathrm{readers}_r(\mathrm{changed}(s, e_0, e_1) \cap \text{span})$ for
  each binding of stream $s$ to role $r$;
- $\mathrm{readers}_r(\text{span})$ for every span where a binding (or its
  `context`) was added, removed, or altered.

The starting cut determines which changes the evaluator sees. Activity
bounds and explicit requests can also select anchors directly.

| Change | Starting cut | Dirty windows |
| --- | --- | --- |
| Write, correction, late reading | `G` | Windows reading the changed key |
| Deletion | `G` | Same; windows left with no driving reading are removed |
| Binding moved / edited | `G` | Both affected instances over the changed span |
| Activity bounds changed | `G` | Evaluate newly eligible windows and retract output of departing windows without reading inputs |
| Explicit recomputation | Request applied | Revisit selected eligible anchors even if their inputs are unchanged. Pending anchors are covered by the build |
| New code or parameters | None | Every window of the instance, built in build passes |
| Build of a behind instance | its record's `reflects` | From its frontier on: windows reading what changed since |

### Previews

`preview(plan)` and `preview_recompute(instances, ranges)` count what a
change would do without invoking a calculation. The store computes counts
and time bounds at a single published epoch. For new or redefined instances
with unbounded activity, plan preview groups unbounded driving streams into
batches of up to 1,024 distinct stream IDs. Each batch takes one extent
query, including streams that turn out to be empty. A range containing
the entire stream reuses its count. A disjoint
range counts zero. Partial overlaps need a separate query because the
stream may have gaps. The preview splits the work in two groups.

- **Direct** work is what the change itself schedules: the windows dirtied
  by the rules above, or forced by a recomputation, and the windows whose
  output it retracts.
- **Potential** work is what readers downstream may then do. Whether it
  happens depends on what the functions return: a reader whose input comes
  back unchanged does not run.

One walk in DAG order finds the potential work. Each instance whose output
may change passes on the times it may change at, the bodies of its direct,
retracted and potential anchors. A reader takes
$\mathrm{readers}_r(\text{times} \cap \text{span})$ for each binding of a
changing stream, the same geometry a live pass uses, and merges the
results:

```text
   clean: direct [20,30) [60,70)
     │ bodies
     ▼
   back  (reads 10 back):   [20,40) [60,80)  ─┐
   ahead (reads 10 ahead):  [10,30) [50,70)  ─┤ merged once
     ▼                                        ▼
   join  (reads both):      [10,40) [50,80)   6 windows, not 8
```

- Paths that meet at an instance are merged before counting. An instance
  with direct work of its own counts only the potential work outside it.
- An instance that reads its own output may carry a change to the end of
  its data, so its potential work runs from its first exposed anchor to the
  last anchor its driving readings reach. Where it actually stops depends on
  when its results stop changing, which a preview cannot know.
- Windows are counted from stored extents, as for direct work, so the
  counts are upper bounds: gaps between readings count too. Where an input
  that drives a reader may get output with none stored now (a new instance,
  a moved window), windows may appear that no extent shows. The preview
  marks that work `uncertain` instead of guessing.
- Each instance reports its `earliest` affected anchor: the first anchor of
  its direct and potential work.

A deletion's preview is a plan preview of the plan without the stream's
readers, so it reports the same way.

## Parallelism

Instances are scheduled in **groups**, in DAG order. A group is the instances
of one template at one depth of the DAG, the length of the longest chain of
instances that leads to them. No instance of a group reads another, since
that would put them at different depths:

```text
  depth 0:  tank_mean  [a] [b] [c]  ── one read ──► Python pool
                        │
  depth 1:  high_alarm [a]          ── one read ──► Python pool
                        │
            deterministic merge (stream, key order) ──► atomic publish
```

- A group becomes **ready** once every group it reads from finishes. A
  group with no candidate is passed over.
- Its instances first find their dirty windows, in parallel. The group then
  reads, in one query, the inputs of every dirty window and the stored
  outputs those windows will replace, and each instance takes its own part
  of the result. Shared reads change how many queries a pass makes, never
  what it builds.
- A group's reads come in parts of at most `read_span` of stream time
  (1,024 stream-hours by default) so that what it holds in memory stays
  bounded. An instance that reads more than that, reads its own output, or
  is computed whole reads alone.
- Instances build runs of their own dirty windows up to the row budget. The
  single runs of a group's instances are sent together, in messages of up
  to the row budget, at least one for each Python worker. An instance with
  multiple runs sends them alone. During a build its independent runs can
  go to different workers at once, and the evaluator applies their results
  in window order. A live turn or a turn that reads its own output sends
  its runs in sequence.
- Tasks read only the pass's read view plus finished upstream changes and
  write only their own output streams—no locks, deterministic merge.
- Live passes and builds have separate Rayon and Python pools. Each pass
  in progress, live or build, has a Rayon pool lent to it alone, so a
  build pass never waits for runs of the other build pass in flight. In
  Python, `workers` sizes the live pool and `build_workers` sizes the
  build pool. The build pool starts its processes as work arrives and
  defaults to the live pool's size.

## The budget

Every pass, live or build, has a budget of about `pass_rows` rows (500,000 by
default). It counts every row a pass reads, inputs and the stored outputs it
compares with. The budget is checked before each part of a group's reads, so
a pass passes it by at most one part. The pass's note records what it read
(`rows`).

The budget bounds reads only. The differences a pass holds until the commit,
the rows it will write, are not counted against it; the note reports them
(`differences`), and `status()["evaluating"]` shows both while the pass
runs. Reads are what a pass's time and input follow. A cleaner writes about
as many rows as it reads, and no function on Eichler writes more, so a pass
holds about twice `pass_rows` rows in all; a function that wrote far more
than it read would make a pass hold more.

The budget keeps a live pass short whatever arrives:

- **The read point is pulled back.** Each source epoch's note counts the keys
  it wrote. A live pass reads source epochs while their keys come to at most
  `pass_rows / 8`, and always at least one; the next pass starts where it
  stopped. One source epoch can hold more keys than that, since the driver
  does not split writes by size; its live pass then turns what does not fit
  into frontiers, as below.
- **Large work gets a frontier.** An instance whose reads span more than a
  sixteenth of `read_span` counts them first. If they do not fit what the
  budget has left, it is not read: its record gets a **frontier** at its
  earliest dirty window, and its readers are held behind it. Once the budget
  is spent, every instance whose turn comes later and has work is treated
  the same way.

`G` always moves. The work that did not fit is built in build passes, and
[`describe`](freshness.md#reasons) reports the instance `backfilling` until
it is. The per-instance limits (`windows`, `input_rows`, `output_rows`) stay
as failure limits: exceeding one fails that instance like any other failure.

## Build passes

An instance that is new, redefined, or whose work did not fit a live pass
has a **maintenance record** with a frontier: its windows before the
frontier are current at `G`, and the rest are stale
([Failures and builds](freshness.md)). A **build pass** moves frontiers
forward at a fixed `G`:

1. It takes **roots**: instances with a record, no failure that is not due,
   and a frontier below the cap their inputs set. Roots that hold the most
   readers behind them go first, then the deepest, so that a reader builds
   right behind its inputs rather than after every other root.
2. It gives each root a **slice** of event time from its frontier, sized
   from the readings per day its inputs hold at `G` (`build_bucket`), until
   half the budget is planned. The first root always gets at least one
   anchor.
3. It evaluates the slices through the same group reads, runs and
   comparisons as a live pass: every window of a new or redefined instance,
   the windows reading what changed since `reflects` otherwise. Readers held
   behind a root follow it to their new caps while the budget lasts.
4. It commits the differences and the new frontiers. A record whose frontier
   reaches the end of the instance's windows is cleared.

A [recomputation](freshness.md#recomputation) adds forced anchors to this
loop, the remaining anchors of requests applied at or before `G`. An
instance with forced anchors before its frontier and cap is a root for
those, failed or not, and its chunk is the forced anchors from the first,
sized as a slice would be. Its turn evaluates them as live work on its built
side, whether or not their inputs changed, and leaves its frontier where it
is. A reader whose built side such a turn changed takes a live turn too,
evaluating only where outputs changed. These built-side turns are not
postponed when the budget is spent: a postponed turn's record would reflect
`G`, which hides what the build epochs changed from its later slices. Their
work is bounded by the chunk and by the windows that read what changed,
except for an instance that reads its own output, whose carry runs to its
frontier. Its turn counts its reads as a live turn does and stops at a cut
where the budget runs out; its frontier moves back to where the carry
stopped, and its slices, which evaluate every window of such an instance,
carry on from there in later build passes. A slice evaluates the forced anchors
it passes rather than skipping them as unchanged. Each turn reports the
anchors it evaluated, and the pass's commit writes them off the requests'
rows.

```{figure} _generated/diagrams/build.svg
:label: fig-build
:alt: A timeline of epochs 10 through 15 published by the epoch driver and the evaluator. A build pass reads at epoch 10 and evaluates its slices while writes and their live passes run. It reconciles any turns affected by the live passes and commits as epoch 15 at G = 13. Readers see the new frontiers at epoch 15.

A build pass beside live passes. Writes keep being evaluated promptly while the build runs; the build commits on top of the live passes, at the cursor they left.
```

A build pass runs on a thread of its own while live passes keep using their
own workers. The build divides each slice into runs of up to
`pass_rows / 64` input rows, subject to the run row budget, and up to a
thirty-second as many windows (244 by default). On Eichler, a window takes
about a millisecond of Python. Small runs give the build workers more pieces
to pick up as they become free.

The evaluator starts a build after at most eight consecutive live passes
with work eligible to build. While one build runs, it can plan and run a
second. The second takes roots whose downstream instances, including the
roots themselves, are disjoint from the first pass's. Either can commit
first. The evaluator gives due live work a turn between build commits.
Each build pass has its own `pass_rows` budget and keeps its changes until
commit, so two in flight can hold about twice as many rows as one. Manual
engines run one pass at a time.

Extra workers do not reserve a turn for a calculation added later.
If planning a second flight found no eligible disjoint work, the evaluator
waits for a flight to finish before trying again, even if live evaluation
has since activated an unrelated calculation. Instances within a pass
also publish together. An already current calculation can satisfy a scoped
wait throughout this delay. A new calculation awaiting its first build
cannot. Independent live work still uses its own pool.

A worker's run allowance limits one attempt. A timeout or crash can cost
a retry. A concurrent activation can then discard the pass, requiring
another turn with its own retry. There is no fixed elapsed bound on catch-up
or fairness guarantee across repeated invalidations.

The build then commits on top of earlier publications, with **optimistic
concurrency**. It read sources at its own `G0` and derived streams at the
epoch it started from. Before it commits, it **reconciles**, dropping the turn
of every instance whose record a live pass changed, whose output or reads a
live pass changed within the windows the turn claims, one of whose inputs'
records changed, whose recomputation rows a live pass changed, or that reads
a dropped instance. A turn claims the windows its frontier passed and the
forced anchors it evaluated. A plan activated
meanwhile drops the whole build. What is dropped the next build pass makes
again, and the note counts it (`dropped`). Builds are usually far behind the
newest readings that writes touch, so little is dropped. Only the
evaluator's thread commits.

`status()["evaluating"]` reports one active pass and gives builds priority.
`status()["backfilling"]` counts the instances still to build. A drain
finishes live work and lets builds already in flight finish and commit.
The next open resumes building from the committed frontiers.
