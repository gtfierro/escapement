# Operators and plans

[The model](model.md) treated the whole computation as one function, F. This
chapter opens F. It is a set of **operators**, connected by the streams they
read and write and declared together in a **plan**. Each operator's declaration
gives the engine three things: which inputs one function call sees, which calls
a change can affect, and what may run in parallel.

## Anatomy of an operator

An operator has four parts:

| Part | Declares | Example |
| --- | --- | --- |
| **Inputs** | A list of streams, each with a role and an event-time validity interval | `urn:sensor:a` and `urn:sensor:b` as `temperature` |
| **Window** | How rows are grouped for one function call | fixed 10-second buckets |
| **Function** | What a call computes: native (`mean`, `sum`, `max`, `min`, `count`, `threshold`) or a Python entry point pinned by SHA-256 | `mean` |
| **Outputs** | Port names, each mapped to a stream the operator exclusively owns | port `mean` → `urn:room:r:mean` |

In Python:

```python
from escapement import FixedBucket, Input, Native, Operator

room_mean = Operator(
    id="room-mean",
    inputs=[Input("urn:sensor:a", "temperature"), Input("urn:sensor:b", "temperature")],
    outputs={"mean": "urn:room:r:mean"},
    window=FixedBucket(width_ns=10 * 1_000_000_000),
    function=Native.mean("mean"),
)
```

Native functions write one value per window to their single port. `mean`,
`sum`, `max`, `min` and `count` read every input row in the window and write
nothing for a window with none; `Native.mean(port, per_stream=True)` averages
each stream first. `Native.threshold(port, above)` expects at most one row and
passes its value through when it is above `above`. They run in the engine
process, with no Python worker.

An operator's ID and version name an immutable **definition**: its window,
function, and outputs. Changing any of those requires a new version, and the
engine then rebuilds that operator's outputs. Inputs are not part of the
definition. A later plan may give the same operator a different input list,
and the engine recomputes only what the change affects. Output ownership is exclusive. No two operators may write
the same stream, and a gateway can never write a stream that an operator owns.

## From relations to function calls

[](#fig-operator-evaluation) follows one operator from stored relations to
published rows.

```{figure} ../_generated/diagrams/operator-evaluation.svg
:label: fig-operator-evaluation
:alt: A readings table with rows A 1s 20, B 2s 10, C 3s 18, A 12s 22, and the inputs table of room-r-mean listing A and B as temperature. Step one keeps readings of listed streams that are valid at their time. Step two groups them into 10-second buckets: group 0s holds A 1s 20 and B 2s 10, group 10s holds A 12s 22. Each group calls mean, giving 15 and 22, which become rows 0s 15 and 10s 22 of the output stream.

Evaluating Room R's mean over the relations of epoch 2. ① *Select* joins
readings to the operator's inputs. C's rows are grayed because C is not one of
this operator's inputs, so it never sees them. ② *Group* assigns each row to the
fixed bucket that holds its event time. ③ The function runs once per group on
the group's **complete** input. ④ Its results become rows on the operator's
output stream, timestamped at the group start.
```

**Inputs** connect the operator to metadata. Each input says "stream *s*
plays role *r* for this operator, valid over event time `[from, to)`." Your
integrator builds each operator's list by running its own query, such as
SPARQL over a Brick model that says which sensors are in which room. The engine
never runs the query. It only joins readings to the list and keeps a reading
when its event time lies inside the input's validity. Validity is in event
time, so moving a thermometer on the first of the month means closing its input
in one room's operator and opening one in the other room's operator at that
time. Editing an interval in the past re-assigns past readings.

**Roles** are names the function sees its inputs under, like column aliases.
Every input row carries its input's role, in the `role` column of a Python
function's frame. The engine never acts on a role: scheduling, change detection,
and storage use only the stream and its validity. Several inputs usually share
a role. Room R's two sensors are both `temperature`, so the function receives
both streams' rows under that one name and can average them together, or split
them by the `stream` column. Different roles let one function tell kinds of
input apart, such as `measured` and `setpoint`. Listing the same stream twice
under one role adds nothing, because its rows are keyed by role and reading.
Listing it under two roles delivers each of its readings once per role.

**Grouping** bounds a function call. Three windows exist today:

| Window | One group holds | Output time |
| --- | --- | --- |
| `Pointwise()` | all input rows at one exact event time | that time |
| `FixedBucket(width_ns, origin_ns=0)` | rows in a half-open bucket `[start, start + width)` | the bucket start |
| `Rolling(lookback_ns, step_ns, lookahead_ns=0, origin_ns=0)` | rows in the inclusive span `[t − lookback, t + lookahead]` | `t`, on the grid `origin + k·step` |

Rolling groups overlap, so one reading belongs to every group from
`t − lookahead` through `t + lookback`, and a correction there repairs all of
them. With a ten-minute lookback, no lookahead and a one-minute grid, a noon
correction repairs 12:00 through 12:10 (eleven groups), which read input from
11:50 through 12:10. Chained rolling operators add their spans: a three-minute
trailing operator fed by that one repairs 12:00 through 12:13. A grid point
whose span has no rows is not evaluated, and one whose rows all went away is
evaluated with none and its output retracted. Both span ends are inclusive;
match Polars or SQL window closure to that rather than to a library default.

## The function contract

A function maps one group's complete input to that group's complete output:

```text
f(all input rows of the group, its inputs, the declaration)  →  {port: rows}
```

The function never sees "what changed" and never patches old output. It returns
the whole answer for its group, on every declared port, and the engine diffs
that answer against the stored rows. This one rule gives three behaviors:

- **Corrections are free.** For B's correction, the mean receives A = 20 and
  B = 10, not just the changed value, and returns 15. The engine emits
  `−mean@0s = 25` and `+mean@0s = 15`.
- **Empty output retracts.** A downstream alarm whose input drops below its
  threshold returns an empty port. The engine retracts the old alarm row.
  Returning nothing means "there is no alarm," not "leave it alone."
- **Unchanged output is free.** If a call returns exactly the rows already
  stored, nothing is published, and downstream operators find no changed input.

A Python function receives a Polars frame (`role`, `stream`, `event_time_ns`,
`sample_key`, `value`, `text`, `quality`) and a `context` dictionary holding the
window's timestamp (`window_ns`), its extent (`window_start_ns`,
`window_end_ns`), the inputs valid in the window, the operator's `parameters`,
and the operator declaration. Each input carries its span within the window
(`span_start_ns`, `span_end_ns`). A span that starts or ends inside the window
gives a partial window. Each row sets exactly
one of `value` (a number) and `text`, so a text reading has a null `value`,
which Polars aggregations such as `mean` skip. It returns a frame per port, in
the same form; a numeric function may leave out the `text` column:

```python
import polars as pl

SCHEMA = {"event_time_ns": pl.Int64, "sample_key": pl.Int64,
          "value": pl.Float64, "quality": pl.UInt32}

def mean_temperature(frame, context):
    if frame.is_empty():
        return {"mean": pl.DataFrame(schema=SCHEMA)}       # retracts any old mean
    return {"mean": pl.DataFrame({
        "event_time_ns": [context["window_ns"]], "sample_key": [0],
        "value": [frame["value"].mean()], "quality": [0],
    }, schema=SCHEMA)}
```

Functions must be **deterministic** and read **only** their declared group
input. Wall-clock time, randomness, network reads, and state kept between
calls all break the guarantees: replaying after a crash, recomputing after a
correction, and running operators in parallel. The engine checks what it can,
including ports, schema, finite numbers, and that each row is at the group
timestamp with a unique sample key. It cannot check purity.

## Which groups an epoch evaluates

Because a group's output depends only on that group's input, a change to one
input row can affect only the groups that contain it. The engine finds those
groups directly from the keys an epoch changed, as [](#fig-affected-groups)
shows.

```{figure} ../_generated/diagrams/affected-groups.svg
:label: fig-affected-groups
:alt: An event-time axis from 0 to 40 seconds above a table with four 10-second buckets of Room R's mean as columns and rows for inputs before, changed keys, inputs after, evaluated, old and new result, and output changes. Bucket 0s has a correction from 30 to 10 and its mean goes from 25 to 15. Bucket 10s has no change and is not evaluated. Bucket 20s receives a late reading and gains mean 21. Bucket 30s loses its only reading and its mean 19 is retracted.

One epoch's work for one operator. Each column is a group (a bucket), in
event-time order from left to right. Rows follow the epoch from top to bottom. The
engine evaluates exactly the groups that contain a changed input key: a
correction (0 s), a late arrival that creates a new group (20 s), and a
deletion that empties one (30 s). The emptied group is still visited. Its new
result is empty, so its old row is retracted. Bucket 10 s is never read.
```

The precise rule:

1. The epoch records every key it changes: source mutations, and every row each
   operator writes.
2. For each operator, the engine maps the changed keys of its input streams to
   groups. A key counts if any input, old or new, makes it valid at its
   time.
3. Each affected group is evaluated over its complete current input. Groups
   with no changed key are not touched, and their stored output stays.

The work is proportional to the number of changed keys and the size of the
groups they touch, not to the length of history.

**Metadata changes** take a slower path. When a re-activated plan changes an
operator's inputs, the engine scans each changed stream's history once. It
re-evaluates every group whose input rows or inputs differ, including old
ones, because validity is in event time. **Definition changes** are coarser
still: a new or redefined operator is rebuilt over all of its input history,
and a removed operator's outputs are retracted.

## A plan compiles into a DAG

A **plan** is the complete set of operators, each with its inputs, activated
together under an immutable plan ID. Activation compiles it. The compiler
finds the owner of every output stream, then adds an edge from that owner to
every operator that lists the stream as an input. The result must be a
directed acyclic graph (DAG). Cycles, two owners for one stream, and
overlapping inputs with conflicting context are rejected when the plan is
submitted.

To see the DAG, extend the example. Room S holds C = 18 and D = 22, so its mean
is 20. Each room has an alarm (`mean > 24`), and a building operator sums the
two means.

```{figure} ../_generated/diagrams/parallel-dag.svg
:label: fig-parallel-dag
:alt: Epoch 2's input branches into Room R mean, which changes from 25 to 15, and Room S mean, which is unchanged. Room R's alarm retracts; the building total changes from 45 to 35 after both means finish; Room S's alarm has nothing to evaluate. All outputs pass through one atomic commit.

The plan as a DAG during B's correction. The two room means are independent
and may run at the same time. The building total waits for both. Room S has no
changed input and evaluates zero groups, but it still has to *complete* before
the total may start. A consumer never reads an older result in place of
unfinished work. Every branch publishes in the same commit.
```

The scheduler is a dependency-counting ready queue. An operator becomes ready
when all its predecessors have finished in this epoch. It then runs on one of
`workers` threads and reads the candidate state, which includes its
predecessors' fresh output. There are no level-wide barriers, so Room R's alarm
can start as soon as Room R's mean finishes. Groups inside one operator run
sequentially. A Python operator evaluates all of an epoch's affected groups in
one subprocess.

Parallelism is safe because declarations make conflicts visible. Operators that
own disjoint outputs and only share reads commute, so any interleaving gives
the same result as a serial run. The [semantic core](../../CORE.md) states the
condition precisely, as read/write-domain disjointness.

Parallel execution does not split publication. The DAG publishes as a whole, so
a slow or failing operator delays every branch in that epoch. The
[next chapter](epochs.md) describes that publication step.
