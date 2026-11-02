# Plans and scheduling

So far each operator has run alone. Real computations chain: a mean feeds an
alarm, two means feed a total. This chapter covers how operators are declared
together and the order they run in within one epoch.

## A plan is every operator

A **plan** is the complete set of operators, each with its inputs, under an
immutable plan ID. You never add one operator; you activate a whole new plan,
and the engine works out what differs ([definition changes](incremental.md#definition-changes)).

```python
plan = Plan(id="plan-2", operators=[room_r_mean, room_s_mean, r_alarm, s_alarm, total])
engine.activate("deploy-2", plan)
```

## The plan compiles into a DAG

Operators connect through streams. Activation finds the owner of every output
stream, then adds an edge from that owner to each operator that lists the stream
as an input. The result must be a directed acyclic graph. The engine rejects a
plan, at submission, with:

- a cycle,
- two owners for one stream, or
- a stream that is both a source and an operator's output.

## Running the DAG

Extend the example. Room S holds C = 18 and D = 22, so its mean is 20. Each room
has an alarm (`mean > 24`), and a building operator sums the two means.
[](#fig-parallel-dag) shows the epoch that applies B's correction.

```{figure} ../_generated/diagrams/parallel-dag.svg
:label: fig-parallel-dag
:alt: Epoch 2's input branches into Room R mean, which changes from 25 to 15, and Room S mean, which is unchanged. Room R's alarm retracts; the building total changes from 45 to 35 after both means finish; Room S's alarm has nothing to evaluate. All outputs pass through one atomic commit.

B's correction through the DAG. The two means run in parallel. Room S has no
changed input and evaluates nothing, but it must still *finish* before the
total starts. Every branch publishes in one commit.
```

The scheduler follows one rule: **an operator starts when every operator it
reads from has finished this epoch.**

- **Independent operators run in parallel**, on up to `workers` threads. Room R
  and Room S's means start together.
- **There are no level-wide barriers.** Room R's alarm starts as soon as Room
  R's mean finishes, without waiting for Room S.
- **Finishing counts even with no work.** Room S's mean evaluates zero groups,
  but the total still waits for it. Otherwise the total could read Room S's
  mean before the epoch decided whether it changed. An operator none of whose
  inputs changed, and whose inputs the plan did not rebind, finishes at once
  without taking a thread.
- **A consumer reads fresh results.** When the total runs, it sees Room R's new
  mean, 15, not the published 25.

Within one operator, groups run one after another. A Python operator sends all
of an epoch's affected groups to one worker process.

## Why parallel runs are safe

Two operators that write disjoint streams, and do not read each other's output,
commute: running them in either order, or at once, gives the same result. The
plan makes those read and write sets explicit, so the scheduler only runs such
operators together. [The semantic core](../../CORE.md) states the condition
precisely.

This depends on [pure functions](operators.md#functions-must-be-pure). Shared
mutable state inside Python would be an undeclared write.

## The DAG publishes as a whole

Parallel execution does not split publication. All operators finish, then the
epoch commits once. A slow or failing operator therefore delays every branch,
including unrelated ones.

Next: [epochs](epochs.md) explain that commit and what comes before it.
