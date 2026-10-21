# The model

This chapter defines what the engine stores and what it promises about it. The
promise is one equation, and the rest of the book explains how the engine keeps
it cheaply.

## A running example

Thermometers **A** and **B** are in Room R. A reports **20 at 1 s**, and B
reports **30 at 2 s**. A soft sensor, *Room R mean*, averages each room's
readings in 10-second buckets. Both readings fall in the bucket `[0 s, 10 s)`,
so the engine stores **mean = 25 at 0 s**, the bucket's start.

Later, B's gateway corrects its reading: the value at 2 s was **10**, not 30.
The room mean must become **15**. That correction is the thread through every
chapter.

## Everything is a relation of readings

The engine stores one kind of row. A **reading** is a value at a key:

| Field | Type | Meaning |
| --- | --- | --- |
| `stream` | string | Which series, for example `urn:sensor:b` |
| `time` | `i64` | Event time in UTC nanoseconds: when it was measured |
| `sample` | `i64` | Distinguishes several values at one timestamp (default `0`) |
| `value` | `f64` or string | A finite number, or text such as a fault code |
| `quality` | `u32` | An application-defined quality code (default `0`) |

`(stream, time, sample)` is the **key**. A stream holds at most one current
row per key, so writing a key again replaces its value rather than appending a
second observation. Source streams, written by your gateway, and derived
streams, written by operators, have exactly the same shape. That is why a
derived stream can feed another operator.

Any stream may hold numbers and text side by side. A flow meter that reports
`"Bad"` during a fault keeps that row instead of losing it. Which kind a stream
is meant to hold is the integrator's metadata; the engine does not record it.
Native functions read only the numbers in their input, and Python functions
see both.

We write a reading compactly as `stream@time = value`. For example, `B@2s = 30`.

## Changes are signed rows

A change to a relation is a set of complete rows, each with a weight. Weight
`+1` inserts the row and `−1` retracts it. This is the *Z-set* representation
from DBSP [(Budiu et al., 2022)](https://arxiv.org/abs/2203.16684).

| Operation | Signed change |
| --- | --- |
| First reading of a key | `+ B@2s = 30` |
| Correction | `− B@2s = 30`, `+ B@2s = 10` |
| Deletion | `− B@2s = 10` |
| Rewriting an identical value | nothing |

A correction never travels as "subtract 20." It retracts the complete old row
and inserts the complete new one, so any consumer can apply it without knowing
how the value was computed. Derived outputs change the same way. When the room
mean moves from 25 to 15, the engine emits `− mean@0s = 25` and
`+ mean@0s = 15`.

## The materialized function

Let **X** be everything the computation depends on: the source readings, the
resolved metadata, and the declared plan. Let **F** be the declared computation,
and let **Y = F(X)** be the derived readings it produces. The engine stores X
and Y together and keeps them consistent as X changes. We call this a
**materialized function**, by analogy with a materialized view.

Processing happens in **epochs**. Epoch *k* takes a batch of input changes
ΔX[k] and must reach:

```text
X[k]  = X[k−1] + ΔX[k]          apply the input changes
Y[k]  = F(X[k])                 the result is the function of the new input
ΔY[k] = Y[k] − Y[k−1]           publish the difference
```

The middle line is the contract. The published result must equal a fresh
evaluation of F over the published input, however that input was reached.
The first and last lines say what is stored and what is emitted.

```{figure} ../_generated/diagrams/materialized-function.svg
:label: fig-materialized-function
:alt: Before-and-after comparison. X at epoch 1 has A at 20 and B at 30; applying the correction gives X at epoch 2 with B at 10. Each input flows through F to a mean of 25 or 15. The two result rows feed a comparison that emits removal of mean 25 and insertion of mean 15.

The contract for one epoch. The correction ΔX[2] turns X[1] into X[2].
Evaluating F on each side gives the old and new results, and their difference
ΔY[2] is two signed rows. This shows what is computed, not how. The engine never
re-evaluates F over all of X[1]. It reuses the stored Y[1] and evaluates only
the part of F the change touches ([](#fig-affected-groups)).
```

Including the plan in X matters. Deploying a new operator, or moving a
thermometer to another room in the metadata, is an input change like any other.
It goes through the same equation and is published the same way.

## The example in numbers

| Epoch | Input changes ΔX | Readings in X | Result Y | Output changes ΔY |
| --- | --- | --- | --- | --- |
| 0 | — | none | none | — |
| 1 | activate plan; `+A@1s = 20`, `+B@2s = 30` | `A@1s = 20`, `B@2s = 30` | `mean@0s = 25` | `+mean@0s = 25` |
| 2 | `−B@2s = 30`, `+B@2s = 10` | `A@1s = 20`, `B@2s = 10` | `mean@0s = 15` | `−mean@0s = 25`, `+mean@0s = 15` |

Three details are easy to miss:

- **No result is an empty relation, not zero.** Before epoch 1 there is no mean
  row at all.
- **The epoch does not set the event time.** The correction arrives in epoch 2
  but repairs the `[0 s, 10 s)` bucket, even if it arrives a year later.
- **An identical rewrite is a no-op.** Submitting `B@2s = 10` again changes
  nothing, so the epoch publishes no changes.

## Two clocks

The engine keeps event time and processing order separate:

| Clock | Lives in | Counts | Example |
| --- | --- | --- | --- |
| **Event time** | every row's `time` field | when something was measured | `B@2s` |
| **Epoch** | the engine | publications, in order | epoch 2 |
| **Request sequence** | the inbox | accepted requests, in order | request #3 |

Readings may arrive in any event-time order. A late or corrected reading lands
in a later epoch and repairs whatever buckets its event time touches. The
engine has no watermark and never drops a correction for being late.

## Why this model

Stating correctness as `Y[k] = F(X[k])` separates *what* from *how*. Today the
engine recomputes the affected groups and diffs them against their old rows.
A future maintained aggregate could compute the same ΔY without re-reading its
inputs. Either way, the contract and every consumer of the change feed stay the
same.

We borrow DBSP's model and vocabulary, but not its machinery. The engine does
not compile queries into incremental circuits. F is arbitrary user code, and
the engine makes evaluating it incremental by bounding *which* parts of F it
must re-run. The [next chapter](operators.md) shows how.
