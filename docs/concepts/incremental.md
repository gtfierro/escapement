# Incremental evaluation

## Affected groups

For each operator, the engine takes the changed keys in its input streams
and uses the window to find the groups that could change. It reads each
affected group's complete input from the candidate snapshot and compares
the function's result with the stored output for that group.

| Change to the room's data | Work in the next epoch |
| --- | --- |
| Correct B at 2 s from 30 to 10 | Read A at 1 s and B at 2 s. Replace the mean at 0 s with 15. |
| Receive a late reading at 12 s | Recompute the bucket starting at 10 s. |
| Delete all input rows for the bucket at 0 s | Evaluate the empty group and retract any prior mean. |

The function receives rows and configuration for the group. The scheduler
owns the change detection. If the new output equals the stored output,
the comparison yields no changed key for downstream operators. A
changed [as-of input](windows.md#as-of-inputs) can affect multiple groups
before the next reading of that stream, within the maximum age.

## Metadata changes

A plan can give an operator a different input list. The engine examines
the changed streams and recomputes groups whose rows or input declarations
differ. An input's validity may affect historical groups.

## Definition changes

A new window, function, output mapping, parameter value, or as-of rule
requires a new operator version and rebuilds its results. A change to
the input list can keep the operator version. Removing an operator
retracts its outputs.

## Previewing an activation

`engine.preview(plan)` estimates the groups affected by a proposed plan
and reports whether it fits configured limits. It runs no functions.
Downstream effects can depend on values the functions will compute.
See [operations](../reference/operations.md#previewing-a-plan) for preview fields.
