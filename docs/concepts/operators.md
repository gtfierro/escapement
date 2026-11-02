# Operators

[The model](model.md) treated the whole computation as one function, F. In
practice F is many small computations: one mean per room, one alarm per mean.
Each is an **operator**. This chapter covers one operator in isolation.

## Anatomy

An operator declares four things:

| Part | Declares | Room R mean |
| --- | --- | --- |
| **Inputs** | which streams it reads, and in which role | A and B, as `temperature` |
| **Window** | which rows one function call sees | 10-second buckets |
| **Function** | what one call computes | `mean` |
| **Outputs** | the streams it writes, by port name | port `mean` → `urn:room:r:mean` |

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

An operator **owns** its output streams. No other operator, and no gateway, may
write them.

## What an operator does

Every operator runs the same four steps, shown in [](#fig-operator-evaluation).

```{figure} ../_generated/diagrams/operator-evaluation.svg
:label: fig-operator-evaluation
:alt: A readings table with rows A 1s 20, B 2s 10, C 3s 18, A 12s 22, and the inputs table of room-r-mean listing A and B as temperature. Step one keeps readings of listed streams that are valid at their time. Step two groups them into 10-second buckets: group 0s holds A 1s 20 and B 2s 10, group 10s holds A 12s 22. Each group calls mean, giving 15 and 22, which become rows 0s 15 and 10s 22 of the output stream.

Room R's mean after the correction. ① *Select* keeps readings of the
operator's inputs; C is not one, so it is grayed. ② *Group* assigns each row to
a bucket by event time. ③ The function runs once per group. ④ Results become
rows on the output stream, at the group's timestamp.
```

1. **Select** the rows of the operator's inputs (this chapter).
2. **Group** them by the window ([windows and groups](windows.md)).
3. **Call** the function once per group (this chapter).
4. **Write** the results to the output streams.

## Inputs select streams

An input says: *stream s plays role r for this operator, over event time
`[valid_from, valid_to)`.*

```python
Input("urn:sensor:b", "temperature", valid_from=0, valid_to=20 * SECOND)
```

Where do input lists come from? From your metadata. Your code runs a query, such
as "which sensors are in Room R?" over a Brick model, and builds one list per
operator. The engine never sees the query. It only joins readings to the list.

Validity is in **event time**, not arrival time. To move B to Room S at 20 s,
close B's input in Room R's operator at 20 s and open one in Room S's operator
from 20 s. Readings before 20 s stay with Room R, even ones that arrive later.
[Incremental evaluation](incremental.md#metadata-changes) shows what that
change recomputes.

## Roles name inputs

A role is the name the function sees an input's rows under, like a column
alias. Several inputs usually share one: A and B are both `temperature`, so the
mean sees all their rows together.

Different roles let a function tell inputs apart:

```python
inputs=[Input(T, "measured"), Input(SP, "setpoint")]
```

The engine never interprets a role. It only labels rows with it. Listing one
stream under two roles delivers its rows once per role.

## Functions return complete results

The function contract is one line:

```text
f(every input row of one group)  →  every output row of that group
```

The function never sees *what changed*, and never patches old output. It
returns the whole answer for its group, and the engine diffs that answer
against the stored rows. Three behaviors follow:

- **Corrections need no special code.** After B's correction, the mean
  receives A = 20 and B = 10 and returns 15. The engine emits `−25`, `+15`.
- **Empty output retracts.** An alarm whose input drops below its threshold
  returns nothing. The engine retracts the old alarm row. Nothing means "no
  alarm", not "leave it alone".
- **Unchanged output is free.** If a call returns the rows already stored,
  nothing is published and nothing downstream runs.

## Functions must be pure

A function must be **deterministic** and read **only** its group's input. The
engine depends on this to:

- replay an epoch after a crash,
- recompute a group after a correction, and
- run operators in parallel.

Wall-clock reads, randomness, network calls, and state kept between calls
break all three. The engine validates what it can (ports, schema, timestamps)
but cannot check purity. A result that depends on earlier ones, such as a
running total, gets its state from the engine instead; see
[sequential operators](sequential.md).

## Native and Python functions

**Native** functions run inside the engine: `mean`, `sum`, `max`, `min`,
`count`, and `threshold`, and the sequential `cumulative_sum` and `integral`.
Use them when they fit.

**Python** functions receive a Polars frame and return one per output port:

```python
from escapement import emit

def mean_temperature(frame, context):
    return {"mean": emit(context, frame["value"].mean())}   # None → no row
```

Declare one with `PythonFunction.from_file(path, "mean_temperature")`. The
engine pins the file's SHA-256 and runs it in a pool of worker processes. The
[function contract](../reference/functions.md) lists the frame's columns, the
`context` keys, and the output schema.

Next: [windows and groups](windows.md) decide what "one group" is.
