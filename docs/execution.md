# Execution

## Example

This chapter follows one late reading through the engine. Tank A has two
probes. The template `tank_mean` writes their mean for each one-minute
bucket. The template `high_alarm` reads each mean and writes 1 when it is
above 25, and 0 otherwise. After epoch 2 the store holds:

```text
time       09:00:10   09:00:40
probe_1    20.0
probe_2               22.0

mean at 09:00 = 21.0        alarm at 09:00 = 0
```

Then a reading from probe 1 arrives late: 33.0 at 09:00:50. The numbers below
are what the [Python example](python.md) prints.

## The log

The **log** is an ordered, durable list of requests in the database. Every
change enters through it.

Appending a request to the log is called **admission**. Each admission is a
database transaction. Afterwards the writer gets a **receipt**. A receipt
means the request is durable and will be applied. It does not mean the
request is visible yet.

Each request carries an identity, so resending one returns the original
receipt. Concurrent writers share admission transactions. When the log is
full, it refuses new requests and writers back off.

## Epochs

A single thread, the **epoch driver**, applies requests in three steps:

1. **Take.** It takes a bounded run of pending requests from the front of
   the log.
2. **Build.** It starts from the last published snapshot and builds a
   private **candidate**: first the source changes the requests make, then
   every derived change those cause.
3. **Publish.** One transaction writes the candidate's changes, marks the
   requests applied, and records what each instance evaluated.

Readers see either all of an epoch or none of it.

In the example, the late reading is request 3. Epoch 3 takes it and adds one
reading on `probe_1` to the candidate. Readers keep seeing epoch 2 until
epoch 3 commits.

```{figure} _generated/diagrams/epoch-flow.svg
:label: fig-epoch-flow
:alt: Writers append requests to the log through admission and get receipts. The epoch driver takes a prefix of pending requests and builds a candidate. Inside the epoch, the dirty rule finds windows, the compute pool builds runs, Python workers evaluate them, and results are compared with stored rows. Changes flow back into the candidate and on to downstream instances. One transaction publishes the candidate into the readings and history tables with the epoch record. Readers take a snapshot, which is an epoch number, and read the tables as of it without waiting on the driver.

The parts of one epoch. Writers append to the log; the epoch driver takes requests, builds the candidate, and publishes it; readers query the tables as of an epoch. The steps inside the driver are described below.
```

## Changed intervals

The engine first asks where each stream now differs from the last published
epoch. Storage answers with **changed intervals**:

$$
\mathrm{changed}(s, e_0, e_1) = \text{the event-time intervals where stream } s \text{ differs between epochs } e_0 \text{ and } e_1
$$

For `probe_1` between epochs 2 and 3 the answer is one point: 09:00:50.

A write, a correction, a deletion and a range delete all produce the same
kind of answer. A few changed keys come back as points; many come back as
ranges. A larger answer than necessary is safe. It costs work but never
gives a wrong result.

## Dirty windows

A window is **dirty** if it reads a changed interval. The **dirty rule**
finds them: for each changed interval $[a, b)$ on a stream $s$, and each
instance and role $r$ with $s \in I^r(\tau)$ there, the engine computes
$\mathrm{readers}_r([a, b))$, as defined in
[Windows](windows.md#window-arithmetic).

`probe_1` is bound to `tank_mean/tank_a` in the `temperature` role. The
reading at 09:00:50 lies in one window's read interval, the 09:00 bucket, so
one window is dirty.

[Overlap](windows.md#overlap) multiplies dirty windows. If `tank_mean` were
a rolling mean with a ten-minute lookback and a one-minute step, the same
reading would dirty the ten windows from 09:01 to 09:10.

## Removed windows

Next the engine checks whether each dirty window still
[exists](windows.md#existence):

- A dirty window that exists is evaluated.
- A dirty window that no longer exists, because its last driving reading was
  deleted, is not evaluated. Its stored output is removed.

## Runs

A **run** is a batch of dirty windows from instances of one template. The
engine never calls a function for a single window; it sends runs.

The engine sizes runs by a row budget. It sends each run to a Python worker
as one Arrow batch containing every reading the run's windows read, once
each, plus each window's anchor and read intervals. The worker calls the
function once per window, or once per run in vectorized mode, and returns
rows tagged by instance and port.

The engine checks every returned row:

- its time lies in the body of a window in the run;
- its numbers are finite;
- each port has at most one row per time.

The returned rows replace exactly what those windows owned. Any row a window
owned before and did not return is removed.

In the example the function receives 20.0, 22.0 and 33.0 and returns 25.0.

## Comparison

The engine compares each returned row with the stored row at the same key.
Only rows that differ become changes.

The mean at 09:00 was 21.0 and is now 25.0, so `tank_a.mean` has one change
at 09:00.

## Propagation

A change to a derived stream is a changed interval on that stream. Every
instance that reads the stream applies the dirty rule to it.

`high_alarm/tank_a` reads `tank_a.mean`, so its 09:00 window is dirty. It
returns 0, because 25.0 is not above 25. The stored row is also 0, so there
is no change, and nothing downstream of the alarm is evaluated.

Stopping when a result is unchanged is called **early cutoff**. Without it, a
correction would spread through every instance downstream.

```{figure} _generated/diagrams/cascade.svg
:label: fig-cascade
:alt: Epoch 3 in the tank example. The late probe_1 reading at 09:00:50 dirties tank_mean's 09:00 window. The mean changes from 21.0 to 25.0, which dirties high_alarm's 09:00 window. The alarm evaluates to 0, equal to the stored 0, so propagation stops. Tank B's instance is never visited because nothing it reads changed. Publication writes the late reading and the new mean, and moves the old mean to history.

Epoch 3, one level of the graph at a time. The mean changes from 21.0 to 25.0. The alarm is evaluated but still returns 0, so propagation stops. Tank B is not evaluated. The table lists the rows epoch 3 publishes.
```

Reach adds up along a path. A window with a ten-minute lookback feeding
another with a ten-minute lookback spreads one correction across twenty
minutes of downstream output. Early cutoff limits how far it actually goes.

## The full loop

The steps above form a loop. Each pass handles one instance. Its output
changes become the changed intervals for the next instances.

```{figure} _generated/diagrams/dirty-loop.svg
:label: fig-dirty-loop
:alt: Five stages in a row, worked through for a rolling mean with a ten-minute lookback and an anchor every minute. Changed intervals: probe_1 differs at 09:00:50. Readers, per binding: anchors 09:01 through 09:10. Existence: all ten windows still have a driving reading, so ten are evaluated and none removed. Run: one Arrow batch of ten windows, each reading sent once, the function called per window. Compare: results against stored rows, keeping the four that differ. Those changes are changed intervals on the instance's output stream, and an arrow returns them to the first stage for the next instance downstream.

The loop for one instance, a rolling mean with a ten-minute lookback. One changed point dirties ten windows; four results differ from the stored rows. Those four changes are the input to the next instance.
```

## Running totals

An instance that [reads its own output](windows.md#own-output)
runs the same loop on itself. Its output stream is also one of its inputs.

```{figure} _generated/diagrams/running-total.svg
:label: fig-running-total
:alt: Three hourly buckets of a running total of flow that resets each day: 22:00, 23:00 and 00:00. A flow reading at 22:30 is corrected, raising the 22:00 hour's flow from 5 to 7, so its total changes from 5 to 7. That total is the 23:00 window's previous input, so 23:00 is evaluated and its total changes from 12 to 14. The 00:00 window starts a new day and ignores previous, so it returns 4 again, unchanged, and evaluation stops.

A daily running total after a correction at 22:30. The 22:00 and 23:00 totals change. The 00:00 total starts a new day, returns its stored value, and stops the chain.
```

When the 22:00 total changes, the 23:00 window reads it, so that window is
dirty and is evaluated next. Evaluation stops at the first unchanged total.
For a total that resets daily, that is at most the end of the day.

These windows depend on each other, so they run strictly in order. This is
the only case in which the engine cannot evaluate an instance's windows in
parallel.

## Other kinds of change

A **cut** is a definition plus an epoch. To bring an instance from cut
$e_0$ to cut $e_1$, the engine marks these anchors dirty:

- every anchor, if the definition differs;
- $\mathrm{readers}_r\big(\mathrm{changed}(s, e_0, e_1) \cap \text{span}\big)$
  for each binding of a stream $s$ to a role $r$;
- $\mathrm{readers}_r(\text{span})$ for each span over which a binding was
  added, removed or altered, which is where $I^r(\tau)$ changed.

This one rule covers every kind of change. Only the starting cut differs:

| Change | Starting cut | Dirty windows |
| --- | --- | --- |
| A write, correction or late reading | The previous epoch | The windows that read the key |
| A deletion | The previous epoch | The same; a window left with no driving reading is removed |
| A probe moves to another tank | The previous epoch | Both instances, over the binding's span |
| New code or parameters | None | Every window of the instance |
| Retrying a failed instance | The epoch its output reflects | Windows that read what changed since |
| Refreshing a background instance | The epoch of its last refresh | Windows that read what changed since |

The last two rows are covered in [Failures and refreshes](freshness.md).

## Parallelism

Most instances are independent: a thousand tanks' means do not read each
other. The epoch driver exploits this.

- An instance is **ready** when every instance it reads from has finished,
  even if that instance changed nothing.
- The engine groups ready instances by template and divides their dirty
  windows into runs. Under load, more instances are ready at once, runs grow,
  and per-call overhead is spread over more windows.
- A work-stealing thread pool builds runs and compares results. A pool of
  long-lived Python processes evaluates them. Any process can run any
  function; it loads the function's code by digest.
- Each task reads the published snapshot plus the changes of instances that
  have finished. No task reads unfinished work.
- Results are merged in stream and key order, so the epoch's output is the
  same whatever order the tasks finished in.

Two tasks never conflict, because each stream has a single owner and an
instance runs only after its inputs are finished. No locks are needed.

## Large changes

An epoch publishes only when every instance it dirtied has been evaluated.
A large change, such as a new template over five years of history, makes one
long epoch, and later requests wait behind it. The engine accepts this: a
large change is published late, never in part.

Engine settings cap the windows, input rows and output rows one instance may
use in one epoch. The caps catch runaway changes. Exceeding one fails that
instance, like any other failure. Work too slow to wait for belongs in an
[asynchronous template](freshness.md#asynchronous-templates).

## Summary

Every stream is versioned. Each derived stream is owned by one instance. An
instance is a pure function from the intervals its windows read to the
intervals they own. A change to data, bindings or code is a set of changed
intervals. The engine evaluates the windows that read them, keeps the results
that differ, and publishes all of it in one epoch.
