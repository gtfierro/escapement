# Execution

## Example

Tank A has two probes. `tank_mean` computes their 1-minute bucket mean;
`high_alarm` writes 1 when the mean exceeds 25, else 0. After epoch 2:

```text
time       09:00:10   09:00:40
probe_1    20.0
probe_2               22.0

mean @ 09:00 = 21.0        alarm @ 09:00 = 0
```

Then a late reading arrives on `probe_1`: `33.0` at `09:00:50` (the numbers
below match the [Python example](python.md)).

## The log

Every change enters through the **log**, an ordered durable queue in the
database.

**Admission** validates a request against the streams and pending plan,
appends it in a transaction, and returns a **receipt** (its log sequence). A
receipt guarantees durability, not visibility yet.

- Each `(source, request_id)` is deduplicated: resending identical contents
  returns the original receipt; different contents raise `Refused`.
- Concurrent callers share admission transactions.
- When `max_pending` requests are queued, admission refuses new requests with
  `Capacity`.

## Epochs

One background thread—the **epoch driver**—applies pending requests in three
steps:

1. **Take**: pops up to `epoch_requests` pending requests in order. Writes
   and retries batch together; a plan activation or catalog publish ends the
   batch (so later writes validate against the new plan); a refresh runs alone.
2. **Build**: starts from the last published snapshot and builds a private
   **candidate**—first the source changes, then every derived change they cause.
3. **Publish**: commits the candidate's changes, marks the requests applied,
   and writes the epoch and maintenance records in one transaction.

Readers see all of an epoch or none of it. In the example, the late reading is
request 3; epoch 3 adds it to the candidate while readers keep seeing epoch 2
until epoch 3 commits.

```{figure} _generated/diagrams/epoch-flow.svg
:label: fig-epoch-flow
:alt: Writers append requests to the log through admission and get receipts. The epoch driver takes a prefix of pending requests and builds a candidate. Inside the epoch, the dirty rule finds windows, the compute pool builds runs, Python workers evaluate them, and results are compared with stored rows. Changes flow back into the candidate and on to downstream instances. One transaction publishes the candidate into the readings and history tables with the epoch record. Readers take a snapshot, which is an epoch number, and read the tables as of it without waiting on the driver.

One epoch end to end. Writers append to the log; the epoch driver takes requests, builds the candidate, and publishes; readers query as of a snapshot without waiting.
```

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
row budget, and an epoch sends at least one message for each worker so that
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

Derived changes become changed intervals for downstream instances.
`high_alarm/tank_a` sees `tank_a.mean` change at `09:00`, evaluates `25.0`,
and returns `0`—equal to the stored `0`. No change is emitted and propagation
stops (**early cutoff**).

```{figure} _generated/diagrams/cascade.svg
:label: fig-cascade
:alt: Epoch 3 in the tank example. The late probe_1 reading at 09:00:50 dirties tank_mean's 09:00 window. The mean changes from 21.0 to 25.0, which dirties high_alarm's 09:00 window. The alarm evaluates to 0, equal to the stored 0, so propagation stops. Tank B's instance is never visited because nothing it reads changed. Publication writes the late reading and the new mean, and moves the old mean to history.

Epoch 3 through the DAG. The mean changes (`21.0 -> 25.0`); the alarm stays `0` and cuts off propagation; Tank B is untouched.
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

This is the only case where an instance's windows cannot run in parallel.

## Other kinds of change

A **cut** is `(definition, epoch)`. Advancing an instance from cut $e_0$ to
$e_1$ dirties:

- **all anchors**, if the definition changed;
- $\mathrm{readers}_r(\mathrm{changed}(s, e_0, e_1) \cap \text{span})$ for
  each binding of stream $s$ to role $r$;
- $\mathrm{readers}_r(\text{span})$ for every span where a binding (or its
  `context`) was added, removed, or altered.

One rule handles every event; only the starting cut varies:

| Change | Starting cut | Dirty windows |
| --- | --- | --- |
| Write, correction, late reading | Previous epoch | Windows reading the changed key |
| Deletion | Previous epoch | Same; windows left with no driving reading are removed |
| Binding moved / edited | Previous epoch | Both affected instances over the changed span |
| New code or parameters | None | Every window of the instance |
| Retry of failed instance | `reflects` epoch | Windows reading what changed since |
| Background refresh | Last refresh's `reflects` | Windows reading what changed since |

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

- A group becomes **ready** once every group it reads from finishes.
- Its instances first find their dirty windows, in parallel. The group then
  reads, in one query, the inputs of every dirty window and the stored
  outputs those windows will replace, and each instance takes its own part
  of the result. Shared reads change how many queries an epoch makes, never
  what it builds.
- A group's reads come in parts of at most `read_span` of stream time
  (1,024 stream-hours by default) so that what it holds in memory stays
  bounded. An instance that reads more than that, reads its own output, or
  is computed whole reads alone, as before.
- Instances build runs of their own dirty windows up to the row budget. The
  single runs of a group's instances are sent together, in messages of up
  to the row budget, at least one for each Python worker; an instance with
  more than one run sends them alone, one after another. Messages execute
  concurrently across the Rayon and Python worker pools.
- Tasks read only the published snapshot plus finished upstream changes and
  write only their own output streams—no locks, deterministic merge.

## Large changes

An epoch publishes whole or not at all; a large synchronous backfill (e.g. a
new template over years of history) makes one long epoch. Optional per-instance
engine limits (`windows`, `input_rows`, `output_rows`) can cap runaway work;
exceeding one fails that instance like any other failure. Slow calculations
belong in [asynchronous templates](freshness.md#asynchronous-templates).
