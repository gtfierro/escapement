# Operators

An operator names its inputs, window, function, and output ports. Each port
writes to one stream owned by that operator. Another operator can list that
stream as an input.

## Inputs select streams

An input pairs a stream with a **role** such as `temperature` or `setpoint`.
The function can use the role to distinguish readings. An input may also
specify the measurement-time interval `[valid_from, valid_to)` over which
the stream belongs to the operator.

Applications resolve metadata into input lists. For example, if sensor B
moves rooms at noon, its input in the first room ends at noon and its input
in the second room starts there. A late morning reading still belongs to
the first room.

## Functions return complete results

A function receives all the rows for a [group](windows.md) and returns the
complete result for each port. An empty result retracts that group's
output. An identical result produces no downstream change.

Functions must be deterministic. Their result can depend on the input
and declared context, including any state supplied by the engine for
[sequential operators](sequential.md).

Use a native function such as `Native.mean("mean")` or write a Python
function that consumes a Polars frame. See the
[function contract](../reference/functions.md) for types and validation.
