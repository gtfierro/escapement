# The model

Before asking how the engine works, fix what it promises. This chapter defines
the data it stores and one equation it keeps true. The rest of the book is about
keeping that equation true cheaply.

## The running example

Thermometers **A** and **B** are in Room R. A soft sensor, *Room R mean*,
averages the room's readings in 10-second buckets.

1. A reports **20 at 1 s**. B reports **30 at 2 s**. Both fall in the bucket
   `[0 s, 10 s)`, so the mean is **25**, stored at 0 s, the bucket's start.
2. Later, B's gateway corrects its reading: the value at 2 s was **10**. The
   mean must become **15**.

Every concepts chapter follows this correction.

## Readings

The engine stores one kind of row, a **reading**:

| Field | Type | Meaning |
| --- | --- | --- |
| `stream` | string | Which series, such as `urn:sensor:b` |
| `time` | `i64` | Event time: when it was measured, in UTC nanoseconds |
| `sample` | `i64` | Tells apart several values at one time (default `0`) |
| `value` | `f64` or string | A finite number, or text such as a fault code |
| `quality` | `u32` | An application-defined code (default `0`) |

`(stream, time, sample)` is the **key**. A key holds at most one value, so
writing it again replaces the value instead of adding a second one.

Readings from your gateway (**source streams**) and readings written by the
engine (**derived streams**) have the same shape. That is what lets a derived
stream feed another computation.

This book writes a reading as `stream@time = value`, for example `B@2s = 30`.

## Changes are signed rows

How should the correction travel? Not as "subtract 20": a consumer would need
to know how the value was computed. Instead, a change is a set of complete rows,
each with a weight. `+1` inserts a row; `−1` retracts it.

| Operation | Signed change |
| --- | --- |
| First reading of a key | `+ B@2s = 30` |
| Correction | `− B@2s = 30`, `+ B@2s = 10` |
| Deletion | `− B@2s = 10` |
| Writing an identical value | nothing |

Derived rows change the same way. When the mean moves from 25 to 15, the engine
emits `− mean@0s = 25` and `+ mean@0s = 15`. This is the *Z-set*
representation from DBSP [(Budiu et al., 2022)](https://arxiv.org/abs/2203.16684).

## The contract

Call everything the computation depends on **X**: source readings and the
declared plan. Call the computation **F**, and its derived readings
**Y = F(X)**. The engine stores X and Y together and keeps them consistent.
This is a **materialized function**, by analogy with a materialized view.

The engine moves forward in steps called **epochs**. Epoch *k* takes a batch of
input changes ΔX[k] and must reach:

```text
X[k]  = X[k−1] + ΔX[k]      apply the input changes
Y[k]  = F(X[k])             the result is F of the new input
ΔY[k] = Y[k] − Y[k−1]       publish the difference
```

The middle line is the contract. However X was reached, through any number of
corrections in any order, the published Y equals F evaluated fresh over it.

```{figure} ../_generated/diagrams/materialized-function.svg
:label: fig-materialized-function
:alt: Before-and-after comparison. X at epoch 1 has A at 20 and B at 30; applying the correction gives X at epoch 2 with B at 10. Each input flows through F to a mean of 25 or 15. The two result rows feed a comparison that emits removal of mean 25 and insertion of mean 15.

The contract for the correction. ΔX[2] turns X[1] into X[2]. F on each side
gives 25 and 15, and ΔY[2] is their difference. The figure shows *what* is
computed. The engine never re-runs F over all of X; [incremental
evaluation](incremental.md) shows how little it re-runs.
```

The plan is part of X. Deploying an operator, or moving a thermometer to another
room, is an input change like a reading. It goes through the same equation.

## The example in numbers

| Epoch | ΔX | X | Y | ΔY |
| --- | --- | --- | --- | --- |
| 0 | — | empty | empty | — |
| 1 | activate plan, `+A@1s = 20`, `+B@2s = 30` | `A@1s = 20`, `B@2s = 30` | `mean@0s = 25` | `+mean@0s = 25` |
| 2 | `−B@2s = 30`, `+B@2s = 10` | `A@1s = 20`, `B@2s = 10` | `mean@0s = 15` | `−mean@0s = 25`, `+mean@0s = 15` |

Three details:

- **No result is an empty relation, not zero.** Before epoch 1 there is no mean
  row at all.
- **An identical write is a no-op.** Sending `B@2s = 10` again publishes nothing.
- **The epoch does not set event time.** The correction arrives in epoch 2 and
  repairs the `[0 s, 10 s)` bucket. It would do the same a year later.

## Two clocks

That last detail deserves its own section. The engine keeps two independent
orders:

| Clock | Where it lives | It orders |
| --- | --- | --- |
| **Event time** | each row's `time` | when things were measured |
| **Epoch** | the engine | when the engine learned about them |

Event time decides *which* results a change touches. Epochs decide *when* the
change becomes visible. A late reading lands in a later epoch and repairs the
buckets its event time falls in. There is no watermark, and nothing is dropped
for being late.

```{figure} ../_generated/diagrams/two-clocks.svg
:label: fig-two-clocks
:alt: A table with epochs 1 to 4 as rows and five-minute windows 10:00, 10:05 and 10:10 as columns. Epoch 1 ingests A at 10:01 and 10:07 and computes windows 10:00 and 10:05. Epoch 2 ingests A at 10:12 and computes window 10:10. Epoch 3 receives a late reading A at 10:03 and recomputes window 10:00. Epoch 4 activates a plan whose span for A ends at 10:08 and recomputes windows 10:05 and 10:10.

Rows are epochs; columns are event-time windows. Each epoch touches only the
windows its changes fall in. New data (epochs 1–2), late data (epoch 3), and a
new plan (epoch 4) are handled the same way.
```

Next, [operators](operators.md) open up F.
