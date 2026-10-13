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
| **Inputs** | Named roles, each filled by a *selection* or an explicit list of streams | role `temperature` ← selection `room-sensors`, group R |
| **Window** | How rows are grouped for one function call | fixed 10-second buckets |
| **Function** | What a call computes: native (`mean`, `sum`, `threshold`) or a Python entry point pinned by SHA-256 | `mean` |
| **Outputs** | Port names, each mapped to a stream the operator exclusively owns | port `mean` → `urn:room:r:mean` |

In Python:

```python
from softsensor import FixedBucket, Operator, Selection

room_mean = Operator(
    id="room-mean",
    inputs=[Selection(selection="room-sensors", group="urn:room:r", role="temperature")],
    outputs={"mean": "urn:room:r:mean"},
    window=FixedBucket(width_ns=10 * 1_000_000_000),
    function={"kind": "mean", "port": "mean", "per_stream": False},
)
```

An operator's ID and version name an immutable definition. Changing anything
about the operator requires a new version, and the engine then rebuilds that
operator's outputs. Output ownership is exclusive. No two operators may write
the same stream, and a gateway can never write a stream that an operator owns.

## From relations to function calls

[](#fig-operator-evaluation) follows one operator from stored relations to
published rows.

```{figure} ../_generated/diagrams/operator-evaluation.svg
:label: fig-operator-evaluation
:alt: A readings table with rows A 1s 20, B 2s 10, C 3s 18, A 12s 22, and a memberships table placing A and B in group R and C in group S. Step one selects rows of group R valid at their time. Step two groups them into 10-second buckets: group 0s holds A 1s 20 and B 2s 10, group 10s holds A 12s 22. Each group calls mean, giving 15 and 22, which become rows 0s 15 and 10s 22 of the output stream.

Evaluating Room R's mean over the relations of epoch 2. ① *Select* joins
readings to memberships and keeps group R. C's rows are grayed because C belongs
to group S, so this operator never sees them. ② *Group* assigns each row to the
fixed bucket that holds its event time. ③ The function runs once per group on
the group's **complete** input. ④ Its results become rows on the operator's
output stream, timestamped at the group start.
```

**Selection** connects the operator to metadata. A *membership* is one row of
the form "stream *s* plays role *r* in group *g* of selection *h*, valid over
event time `[from, to)`." Your integrator produces memberships by running its
own query, such as SPARQL over a Brick model, and passes them in the plan under
a selection handle. The engine never runs the query. It only joins readings to
memberships and keeps a reading when its event time lies inside the
membership's validity. Validity is in event time, so moving a thermometer on
the first of the month means closing one membership and opening another at
that time. Editing an interval in the past re-assigns past readings.

**Grouping** bounds a function call. Two windows exist today:

| Window | One group holds | Output time |
| --- | --- | --- |
| `Pointwise()` | all input rows at one exact event time | that time |
| `FixedBucket(width_ns, origin_ns=0)` | rows in a half-open bucket `[start, start + width)` | the bucket start |

## The function contract

A function maps one group's complete input to that group's complete output:

```text
f(all input rows of the group, its memberships, the declaration)  →  {port: rows}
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
`sample_key`, `value`, `quality`) and a `context` dictionary holding the group
start, the group's memberships, and the operator declaration. It returns a
frame per port:

```python
import polars as pl

SCHEMA = {"event_time_ns": pl.Int64, "sample_key": pl.Int64,
          "value": pl.Float64, "quality": pl.UInt32}

def mean_temperature(frame, context):
    if frame.is_empty():
        return {"mean": pl.DataFrame(schema=SCHEMA)}       # retracts any old mean
    return {"mean": pl.DataFrame({
        "event_time_ns": [context["group"]], "sample_key": [0],
        "value": [frame["value"].mean()], "quality": [0],
    }, schema=SCHEMA)}
```

Functions must be **deterministic** and read **only** their declared group
input. Wall-clock time, randomness, network reads, and state kept between
calls all break the guarantees: replaying after a crash, recomputing after a
correction, and running operators in parallel. The engine checks what it can,
including ports, schema, finite values, and that each row is at the group
timestamp with a unique sample key. It cannot check purity.

## Which groups an epoch evaluates

Because a group's output depends only on that group's input, a change to one
input row can affect only the groups that contain it. The engine finds those
groups directly from the keys an epoch changed, as [](#fig-affected-groups)
shows.

```{figure} ../_generated/diagrams/affected-groups.svg
:label: fig-affected-groups
:alt: A table with four 10-second buckets of Room R's mean as columns and rows for inputs before, changed keys, inputs after, evaluated, old and new result, and output changes. Bucket 0s has a correction from 30 to 10 and its mean goes from 25 to 15. Bucket 10s has no change and is not evaluated. Bucket 20s receives a late reading and gains mean 21. Bucket 30s loses its only reading and its mean 19 is retracted.

One epoch's work for one operator. Each column is a group (a bucket). The
engine evaluates exactly the groups that contain a changed input key: a
correction (0 s), a late arrival that creates a new group (20 s), and a
deletion that empties one (30 s). The emptied group is still visited. Its new
result is empty, so its old row is retracted. Bucket 10 s is never read.
```

The precise rule:

1. The epoch records every key it changes: source mutations, and every row each
   operator writes.
2. For each operator, the engine maps the changed keys of its input streams to
   groups. A key counts if any membership, old or new, makes it valid at its
   time.
3. Each affected group is evaluated over its complete current input. Groups
   with no changed key are not touched, and their stored output stays.

The work is proportional to the number of changed keys and the size of the
groups they touch, not to the length of history.

**Metadata changes** take a slower path. When a re-activated plan moves a
stream's memberships, the engine scans that stream's history once. It
re-evaluates every group whose input rows or memberships differ, including old
ones, because validity is in event time. **Definition changes** are coarser
still: a new or redefined operator is rebuilt over all of its input history,
and a removed operator's outputs are retracted.

## A plan compiles into a DAG

A **plan** is the complete set of operators plus the memberships of every
selection, activated together under an immutable plan ID. Activation compiles
it. The compiler finds the owner of every output stream, then adds an edge from
that owner to every operator that reads the stream, directly or through a
selection. The result must be a directed acyclic graph (DAG). Cycles, two
owners for one stream, and conflicting memberships are rejected when the plan
is submitted.

To see the DAG, extend the example. Room S holds C = 18 and D = 22, so its mean
is 20. Each room has an alarm (`mean > 20`), and a building operator sums the
two means.

```{figure} ../_generated/diagrams/parallel-dag.svg
:label: fig-parallel-dag
:alt: Epoch 2's input branches into Room R mean, which changes from 25 to 15, and Room S mean, which is unchanged. Room R's alarm retracts; the building sum changes from 45 to 35 after both means finish; Room S's alarm has nothing to evaluate. All outputs pass through one atomic commit.

The plan as a DAG during B's correction. The two room means are independent
and may run at the same time. The building sum waits for both. Room S has no
changed input and evaluates zero groups, but it still has to *complete* before
the sum may start. A consumer never reads an older result in place of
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
