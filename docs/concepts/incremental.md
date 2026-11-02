# Incremental evaluation

[The contract](model.md#the-contract) says the published result must equal F
over all of X. Re-running F over all of history every epoch would satisfy it,
and would get slower forever. This chapter shows how the engine re-runs only
the part of F a change can affect.

## The key fact

A group's output depends only on that group's rows ([operators](operators.md#functions-return-complete-results)).
So a changed reading can only change the output of groups that contain it.
Every other group's stored output is still correct.

## Affected groups

The engine turns that fact into a procedure:

1. **Record changed keys.** Every key the epoch writes is recorded: source
   mutations, then every row each operator writes.
2. **Map keys to groups.** For each operator, each changed key in one of its
   input streams maps to the groups that contain its event time. The key counts
   if its input is valid at that time, under the old plan or the new one.
3. **Re-evaluate those groups, in full.** Each affected group is evaluated over
   its complete current input. Its new output is diffed against the stored
   output.

A changed key of an [as-of input](windows.md#as-of-inputs) maps instead to the
groups that read it, before or after the change: those with other rows and a
timestamp from the key's time until the stream's next reading, within the
maximum age. Correcting an hourly parameter repairs that hour's groups; adding
one between two others repairs the groups up to the next.

Groups with no changed key are never read.

```{figure} ../_generated/diagrams/affected-groups.svg
:label: fig-affected-groups
:alt: An event-time axis from 0 to 40 seconds above a table with four 10-second buckets of Room R's mean as columns and rows for inputs before, changed keys, inputs after, evaluated, old and new result, and output changes. Bucket 0s has a correction from 30 to 10 and its mean goes from 25 to 15. Bucket 10s has no change and is not evaluated. Bucket 20s receives a late reading and gains mean 21. Bucket 30s loses its only reading and its mean 19 is retracted.

One epoch for one operator. Columns are buckets; rows follow the epoch top to
bottom. Three kinds of change, three re-evaluated groups: a correction (0 s), a
late reading that creates a group (20 s), and a deletion that empties one
(30 s), whose old mean is retracted. Bucket 10 s is never read.
```

The cost of an epoch is proportional to the changed keys and the size of the
groups they touch, not to the length of history.

## Changes cascade through derived streams

Step 1 records operator writes too. When Room R's mean changes, that changed key
is an input change for every operator reading the mean, such as Room R's alarm.
The alarm re-evaluates the 0 s group and nothing else.

The cascade stops on its own. If a group's new output equals its stored output,
no key changes, and nothing downstream runs.

## Metadata changes

A new plan can change an operator's inputs without changing its definition.
The engine calls this **rebinding**. [](#fig-rebind) moves sensor B from Room R
to Room S at 20 s.

```{figure} ../_generated/diagrams/rebind.svg
:label: fig-rebind
:alt: Two tables. The first lists plan-1 and plan-2 inputs: room-r-mean reads A and B in plan 1, and A and B valid until 20 s in plan 2; room-s-mean reads C in plan 1, and C and B valid from 20 s in plan 2. The second table has buckets 0, 10, 20 and 30 seconds as columns, with B's readings at 2, 14, 23 and 35 seconds. Room R re-runs all four buckets: the first two give the same result, and in the last two it loses B and gets a new result. Room S does not run its first two buckets, and gains B with a new result in the last two.

Activating plan 2. Room S re-runs only the buckets where it gains B. Room R
re-runs every bucket that reads B, because B's input declaration changed and
a function can see that declaration. Before 20 s the result is the same, so
those groups publish nothing.
```

No reading changed here, so the engine cannot start from changed keys. Instead,
for each operator whose inputs changed, it scans the changed streams' history
and re-evaluates every group whose rows or input declarations differ. Validity
is in event time, so these groups can be old.

The engine errs toward re-running. Room R's early buckets still read the same
rows, but B's input now carries `valid_to = 20 s`, and the function's `context`
shows it. Rather than assume the function ignores that, the engine re-runs
those groups. Their output is unchanged, so they publish nothing and nothing
downstream runs.

A rebinding costs more than a correction: it scans the history of every
changed input, not just a few keys.

## Definition changes

An operator's ID and **version** name its *definition*: window, function,
outputs, and parameters. Inputs are not part of it.

| You change | Activate | The engine |
| --- | --- | --- |
| inputs only | a new plan, same operator version | re-evaluates the groups whose inputs moved |
| window, function, outputs, or parameters | a new plan, new operator version | rebuilds the operator over all its input history |
| nothing about an operator | a new plan | leaves it alone |
| removes an operator | a new plan without it | retracts its outputs |

Reusing a version with a different definition is rejected. A rebuild clears the
operator's old output and recomputes it, and anything downstream recomputes the
groups whose inputs actually changed.

## Previewing an activation

Before activating a plan, ask what it would cost:

```python
>>> [(op["id"], op["change"], op["groups"]) for op in engine.preview(plan_2)["operators"]]
[('room-r-mean', 'rebound', 4), ('room-s-mean', 'rebound', 2)]
```

`preview` runs no functions and accepts nothing. Each operator is `new`,
`redefined`, `rebound`, or `unchanged`, with the groups it would re-evaluate.
`within_limits` says whether that work fits the configured limits. Work
caused further downstream is flagged (`downstream`) but not counted, since it
depends on results not yet computed.

Next: [sequential operators](sequential.md) build each result on the one before.
