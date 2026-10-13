# Operators and dataflow

The [core model](how-the-engine-works.md) treats the entire computation as one
function, `F`. This chapter opens that box. It explains how declarations give the
engine enough information to evaluate only affected groups, compose computations,
and run independent work in parallel.

Keep the [two-thermometer example](how-the-engine-works.md#a-running-example-two-thermometers-one-room)
in view: A stays at 20, B is corrected from 30 to 10, and Room R's ten-second
mean changes from 25 to 15. First we will open the single mean operator, then
add downstream operators to see how a plan connects them.

## An operator has a narrow interface

An **operator** declares input roles, a grouping rule, a versioned function, and
named output ports. Each port owns one stable output stream. Direct ingestion
cannot write to an operator-owned stream.

For one group, the function's interface is:

```text
complete group inputs + declared context -> complete group result
```

The function does not patch old rows or write the database. It returns every
declared port, including empty ones. The engine compares that result with the old
result and produces insertions and retractions. An empty alarm result therefore
clears an earlier alarm; it does not mean “leave the old alarm alone.”

This interface accommodates one-to-one, many-to-one, and one-to-many calculations.
An output may contain several rows when it gives them distinct sample keys at the
group timestamp. Output stream identities remain fixed in the declaration.

## Metadata determines the selected inputs

An observation is keyed by stream, event timestamp, and sample key. A membership
assigns a stream to an entity group and input role over a half-open event-time
interval. In our example, A and B both contribute to Room R's `temperature` role
from event time 0 onward. Their readings at 1s and 2s match those memberships.

An operator can read explicitly named streams or a named selection, entity group,
and role. Selection matches join readings to memberships by stream and validity.
The function receives the declared context, including memberships whose streams
currently have no observations.

```{figure} ../_generated/diagrams/relations.svg
:name: input-relations
:alt: Reading rows A at 1s with value 20 and B at 2s with value 10 join frozen memberships assigning both to Room R from time zero. The resulting room bucket contains both rows. Its mean is 15 and is emitted on the room-mean stream at bucket start zero.

Follow the arrows from readings and memberships into one selected room bucket.
`temp` abbreviates the `temperature` role. The function receives both rows,
including unchanged A, and emits the mean at the bucket start.
```

Selection answers **which room and role?** Membership validity checks each
reading's event time. Grouping then answers **which time bucket?** Here 1s and 2s
both fall in `[0s, 10s)`, so one function call receives the values 20 and 10. The
operator's `mean` port maps that call's result to the stable room-mean stream.

A selection is a handle. The integrator, not the engine, runs its query and
supplies the resulting memberships in the plan; when metadata changes it supplies
new ones, and the engine diffs them. Changing past membership reinterprets past
readings. A prospective move instead preserves the old interval and adds a new
interval beginning at the move time. Functions never query a changing live graph
during evaluation.

## A group bounds one recomputation

The current grouping rules are small:

| Rule | Inputs in one group | Output timestamp |
| --- | --- | --- |
| Pointwise | Observations at one exact event timestamp | That timestamp |
| Fixed bucket | Observations in a half-open bucket such as `[10:00, 10:05)` | Bucket start |

After an input changes, the engine finds groups whose selected inputs changed,
reevaluates each complete group, and diffs the result. It must consider groups
that existed before the change too: deleting the last reading still requires
visiting the now-empty group and removing its old output.

For B's correction, the affected group is Room R's bucket starting at 0s. The
function receives **A = 20 and B = 10**, not just B's changed value. It returns the
complete result `mean@0s = 15`; the engine compares that with `mean@0s = 25` and
produces the signed replacement. Other buckets keep their existing results.

Now extend the example with a downstream alarm operator that emits a row when
the room mean is above 20. Its old input, 25, produced an alarm. Its new input,
15, produces an empty result, so the engine retracts the old alarm row. Empty
output is how the function says the alarm has cleared.

The engine finds those groups from the keys that changed: each epoch records
which keys its requests and upstream operators wrote, and an operator maps the
changed keys of its inputs to groups. It never rescans history for ordinary
updates. Plan activation rebuilds only new or redefined operators and clears
removed outputs; an operator whose definition is unchanged treats new
memberships like changed input, re-evaluating just the groups whose rows or
memberships differ. Maintained aggregates can improve efficiency further without
changing the complete-result interface.

## The plan composes operators

A **plan** contains the complete operator declarations and frozen metadata. The
compiler identifies the owner of every derived stream, then connects that producer
to every operator reading its output. The result is a directed acyclic graph
(DAG). Cycles and conflicting output ownership are rejected.

An operator becomes ready when all its predecessors have completed. It reads the
candidate state containing their results from this epoch. Completion matters even
when a predecessor produces no changes: a consumer must not substitute an older
result for unfinished work.

To make parallelism visible, add Room S with readings 18 and 22, giving mean 20.
Its readings stay unchanged during B's correction. A building-sum operator reads
both room means: its result changes from `25 + 20 = 45` to `15 + 20 = 35`. This
small extension is only for the DAG illustration; the runnable first lesson
keeps one room and one mean.

```{figure} ../_generated/diagrams/parallel-dag.svg
:name: parallel-dataflow
:alt: One candidate source snapshot branches into Room R mean, changing from 25 to 15, and Room S mean, staying at 20. Arrows lead from each mean to its alarm and to a shared building sum. Room R's alarm clears; the sum becomes 35 after both means finish. All outputs join one atomic publication.

Read top to bottom. The fork exposes independent room computations; the two
arrows into the sum show its dependency on both. Room S can finish without a
change. Every branch still joins the same publication boundary.
```

The scheduler uses predecessor counts, a ready queue, and bounded worker slots.
It releases a ready consumer immediately rather than waiting for an entire graph
level. Operator instances can run concurrently; groups within one operator
currently run sequentially.

Parallel execution does not introduce another publication boundary. The core
still publishes the complete result of `F` in one epoch. A slow or failed operator
delays that publication, including independent branches.

## The declarations are a contract

Functions must be deterministic and use only declared group inputs, metadata
context, and immutable parameters. Hidden network reads, wall-clock dependence,
or shared mutable Python state break the assumptions that make replay and
parallel evaluation sound. The engine validates declarations; it does not prove
that arbitrary Python obeys them.

The same validated plan describes structural provenance: everything that may
affect an operator. Each epoch's history records which operators ran, how many
groups they evaluated and how many rows they changed. An operator that ran is not
a complete dependency declaration; an empty selection can acquire inputs after a
metadata change. Row-level lineage is recomputed on demand: `explain` returns the
exact rows and memberships a reading's group was evaluated with at an epoch.

For worker execution, provenance feeds, and recovery, continue with
[Runtime and persistence](runtime-and-persistence.md). For exact schemas, use the
[data-model reference](../reference/data-model.md).
