# Readings and operators

Two thermometers in the same room send readings to a gateway. Thermometer A
reports 20 at 1 s and thermometer B reports 30 at 2 s. Each thermometer has a
**stream**, a named series of readings.

A reading's **key** is its stream, measurement time, and sample key. The
sample key defaults to zero and distinguishes readings at the same time
in one stream. The API takes measurement times in UTC nanoseconds. The
figures use seconds.

## From readings to one result

An **operator** is a rule that reads streams and writes a result stream.
Here it reads A and B, puts their readings in ten-second **windows**, and
writes one mean per window to the **Room mean** stream. A **plan** is the
set of rules the application gives Escapement. Our plan has one operator.

```{figure} ../_generated/diagrams/reading-to-mean.svg
:label: fig-reading-to-mean
:alt: Thermometer A reports 20 at 1 second and thermometer B reports 30 at 2 seconds. The room mean operator groups both readings in the first ten seconds and writes 25 to the room mean stream at 0 seconds.

The first window contains both readings. The result is timestamped at the start of that window.
```

If B reports a corrected value at 2 s with the same sample key, it
replaces B's original reading. The measurement time still puts it in
the same ten-second window. [Follow that write through Escapement](epochs.md).
