# Plans and scheduling

In the [room example](epochs.md), the room mean operator turns two
temperature streams into one mean stream. Now add an **alarm operator**.
It reads that mean stream and writes an alarm row whenever the mean is
above 24.

The room mean operator is the **producer** of the mean stream. The alarm
operator is its **consumer**. Their connection is a **dependency**. In
the figure, the arrow from the mean operator to the alarm operator
carries the mean at 0 s.

```{figure} ../_generated/diagrams/correction-through-plan.svg
:label: fig-correction-through-plan
:alt: The correction to B changes the room mean from 25 to 15. The alarm operator reads 15 and removes the alarm at 0 seconds. One DuckDB commit publishes the correction, mean, and alarm removal.

The mean and alarm operators run in order. Their changes publish together.
```

## When an operator runs

The **scheduler** uses the plan to decide what can run next. Here it runs
the mean for the affected ten-second window. When the mean changes from
25 to 15, it runs the alarm with the new candidate row. The alarm returns
no row for that bucket, so the previous alarm is removed. The
[epoch commit](epochs.md#what-gets-committed) publishes all three changes.

A consumer waits for each producer. For example, a building mean that
reads two room means waits for both room operators. A room with no
affected windows can supply its existing result without running its
function. If neither input changes, the building mean has no work
for that window.

## How a plan becomes a graph

Escapement connects each derived stream's producer to the operators that
read it. Each stream has one producer, and the dependencies cannot form
a cycle. Together the connections form the **dataflow graph**.

[Incremental evaluation](incremental.md) explains how Escapement finds the
affected windows.
