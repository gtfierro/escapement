# How the engine works

**The big idea: keep the stored result of a function correct as its inputs change.**

A soft sensor is a stored result computed from other sensor readings. A room mean,
for example, combines the thermometers assigned to that room. New readings change
the mean. So can a correction to an old reading, or a metadata change that moves a
thermometer to another room.

The core handles all three cases through one abstraction: a **materialized
function**. It stores the inputs and their computed result, accepts changes to the
inputs, and publishes the corresponding changes to the result.

This chapter explains that outer contract. Treat the complete computation as one
box, `F`. Its operators, windows, and dependency graph belong inside the box; we
open it in [Operators and dataflow](operators-and-dataflow.md).

## A running example: two thermometers, one room

Thermometers A and B belong to Room R. A reports **20 at 1 second** and B reports
**30 at 2 seconds**. Our function takes the mean of the readings in each ten-second
bucket. Both readings fall in `[0s, 10s)`, so it stores **mean = 25 at 0 seconds**,
the bucket start.

Later, B corrects its reading to **10 at the same 2-second timestamp**. A stays at
20; the room mean becomes **15 at 0 seconds**. We will follow this same correction
through the equations, operators, and runtime. The
[first-sensor tutorial](../tutorials/first-soft-sensor.md) runs this example.

```{figure} ../_generated/diagrams/visual-key.svg
:name: diagram-notation
:alt: A square white box denotes data, a rounded gray box denotes an operation, a cylinder denotes durable storage, and a heavy labeled commit rule marks when a new snapshot becomes visible.

The same shapes mean the same things throughout the book. Arrows carry data or
show dependencies; nesting shows which boundary contains a component.
```

## The model: changes and snapshots

We borrow the model and terminology from **DBSP**. Database evolution can be
described either as a stream of snapshots or as a stream of changes. *Integration*
accumulates changes into snapshots; *differentiation* computes the difference
between successive snapshots. *Lifting* a function means applying it to each
snapshot. [Budiu et al., 2022, §§1–3](https://arxiv.org/html/2203.16684v1)

For this engine, let:

| Symbol | Meaning |
| --- | --- |
| `X` | Input state: source readings, resolved metadata, and active definitions |
| `F` | The evaluator: given that input state, produce the declared derived relations |
| `Y = F(X)` | The stored derived results |
| `ΔX`, `ΔY` | Changes to the input and result relations |

Including definitions in `X` makes a deployment change an input change too. The
evaluator has one meaning even when the declared computation changes.

```{figure} ../_generated/diagrams/materialized-function.svg
:name: materialized-function
:alt: A before-and-after comparison shows X at epoch 1 with A at 20 and B at 30, then X at epoch 2 with A at 20 and B at 10. Each input snapshot flows down through F to its mean, 25 or 15. Both result rows feed a comparison operation, which emits removal of mean 25 and insertion of mean 15.

The top arrow applies the correction. Follow each snapshot down through `F`:
the old inputs produce 25 and the new inputs produce 15. The two results meet
at `D`, which emits the signed replacement below. These are conceptual operations,
not separate runtime services.
```

A correction replaces a row rather than appending another observation at the same
key. For sensor B, changing 30 to 10 means retracting the row with 30 and inserting
the row with 10. The mean's old row is likewise replaced. DBSP represents such
changes with integer-weighted relations, called *Z-sets*; our changes use `−1` for
retraction and `+1` for insertion. Stored observations retain one current row per
key. [DBSP, §4](https://arxiv.org/html/2203.16684v1#S4)

## The contract: one complete result per epoch

An **epoch** is one batch of processing. At epoch `k`, the required state is:

```text
X[k]  = X[k-1] + ΔX[k]
Y[k]  = F(X[k])
ΔY[k] = Y[k] - Y[k-1]
```

The important line is `Y[k] = F(X[k])`: the published result must match evaluating
the declared computation on the published input state. An incremental algorithm
can avoid work, but it must preserve that equality.

### Put numbers into the equations

Start with no readings or derived rows at epoch 0. Epoch 1 activates the room-mean
plan and applies the first batch. Epoch 2 applies B's correction. Metadata and the
function stay fixed during the correction; the table shows only the reading and
result rows. All observations use the default sample key. We abbreviate each row
as `stream@event-time = value`, omitting quality and revision fields.

| Epoch `k` | Changes `ΔX[k]` | Readings in `X[k]` | Result `Y[k]` | Changes `ΔY[k]` |
| --- | --- | --- | --- | --- |
| 0: empty | — | No readings | No mean row | — |
| 1: first batch | `+ A@1s = 20`; `+ B@2s = 30` | `A@1s = 20`, `B@2s = 30` | `mean@0s = 25` | `+ mean@0s = 25` |
| 2: correction | `− B@2s = 30`; `+ B@2s = 10` | `A@1s = 20`, `B@2s = 10` | `mean@0s = 15` | `− mean@0s = 25`; `+ mean@0s = 15` |

The three lines at `k = 2` now read:

```text
X[2]  = {A@1s = 20, B@2s = 30} − {B@2s = 30} + {B@2s = 10}
      = {A@1s = 20, B@2s = 10}

Y[2]  = F(X[2]) = {mean@0s = 15}

ΔY[2] = {mean@0s = 15} − {mean@0s = 25}
```

Here `+` and `−` add or remove **rows**. The output change is two signed rows,
`−1 × (mean@0s = 25)` and `+1 × (mean@0s = 15)`. The numeric difference is −10,
but the feed carries the old and new rows so a consumer can replace the stored
result. Likewise, an absent mean at epoch 0 is an empty relation, not a mean of
zero. B's correction keeps the observation key `(B, 2s, default)`.

Epoch 2 is the second publication, not the second second of measurement time.
It repairs the same `[0s, 10s)` bucket, even if the correction arrives much later.
If a later request writes `B@2s = 10` again, the state and mean stay the same and
the epoch has no output changes.

This separates semantics from implementation. Today, the engine recomputes affected
groups and compares their results with the old rows. Later, an index or maintained
aggregate can compute the same changes more cheaply. The outer contract stays the
same. Borrowing DBSP's model does not mean we have implemented its general query
incrementalization algorithm.

The stream index here is processing order. Measurement time is a field in a row.
A reading from yesterday can change today's processing state and repair yesterday's
result. There is no requirement to receive observations in event-time order.

## The mechanism: accept, compute, publish

We implement the contract with a durable inbox and one publication boundary:

1. **Accept.** Store a request and return its receipt. The receipt confirms durable
   acceptance; it does not say the result is ready.
2. **Choose.** Take a bounded, contiguous prefix of accepted requests and resolve
   them in order against the last committed input state.
3. **Compute.** Build the candidate input state and evaluate `F` privately. Readers
   continue to see the old input and result together.
4. **Publish.** Commit the candidate inputs, results, signed changes, and applied
   request position atomically. Only then can a new query see them.

The **applied frontier** is the last accepted request included in that publication.
Waiting for a receipt returns a snapshot whose frontier includes it. Pinning that
snapshot keeps a coherent view even after later epochs publish.

The inbox and atomic commit are our engineering mechanism for enforcing the
contract. A failed evaluation leaves the previous publication intact and its
requests pending. Recovery can rerun an unfinished epoch. There is one publication
boundary for the complete function, regardless of how much parallel work happens
inside it.

See [the correction sequence](../tutorials/first-soft-sensor.md#watch-the-correction)
for concrete readings, publications, and pinned snapshots.

## Read the layers separately

```{figure} ../_generated/diagrams/architecture.svg
:name: nested-engine-layers
:alt: The runtime contains a durable inbox cylinder, the materialized-function boundary, and a heavy atomic commit rule above durable DuckDB state. Inside the function boundary, square data boxes in X hold A at 20, corrected B at 10, and the room plan. Rounded operations in F select a bucket and compute the mean. Y holds the candidate mean 15. Both input and result cross the same commit rule before epoch 2 becomes visible.

The boxes nest: the runtime publishes the materialized function; the operators
inside `F` compute its result. The same `X` and `Y` appear at every level. Candidate
rows become visible together at the DuckDB commit below them.
```

| Layer | Question it answers | Guide |
| --- | --- | --- |
| Materialized function | What must remain true when inputs change? | This chapter |
| Operators and dataflow | How is `F` declared and evaluated efficiently? | [Operators and dataflow](operators-and-dataflow.md) |
| Runtime and persistence | How do requests, computation, storage, and external systems cooperate? | [Runtime and persistence](runtime-and-persistence.md) |

The [semantic core](../../CORE.md) develops the conditional correctness argument.
The [reference](../implementation.md) specifies the implemented APIs and bounds.

**Reference.** Mihai Budiu, Frank McSherry, Leonid Ryzhyk, and Val Tannen (2022).
[*DBSP: Automatic Incremental View Maintenance for Rich Query Languages*](https://arxiv.org/abs/2203.16684).
arXiv:2203.16684.
