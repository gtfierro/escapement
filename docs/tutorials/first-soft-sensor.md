# Your first soft sensor

In this lesson, two thermometers contribute to one room mean. You will select the
thermometers through metadata, publish their mean, correct a reading, and reopen
the database. The function is native so you can first learn the engine's boundary
without worker-process details.

This is the runnable version of the book's
[running example](../concepts/model.md#the-example-in-numbers):
A = 20 and B = 30 produce 25; correcting B to 10 produces 15.

## Prepare the environment

From the repository root, install the Python bindings and their dependencies:

```sh
uv sync --locked
```

The first build compiles bundled DuckDB and requires a Rust and C++ toolchain.
Later builds reuse those artifacts.

## Run the lesson

```sh
uv run --locked python examples/first_soft_sensor.py
```

You should see:

```text
Accepted, but not yet published: 2
Published mean: 25.0
Corrected mean: 15.0
Pinned old mean: 25.0
Mean after reopen: 15.0
```

The two pending requests are the plan activation and the first batch. Calling
`step()` applies them together. Both observations fall in `[0, 10 seconds)`, so
the output is stored at event time zero.

## Follow the declaration

Open [the lesson source](../../examples/first_soft_sensor.py). The Turtle says both
sensors belong to the same room. The query produces the stream, group, and role
columns that the engine needs. `resolve_turtle`, a small rdflib helper in the
examples, freezes them as the plan's bindings. The engine itself never runs the
query; it only sees which streams belong to which room.

The `Selection` names that query result, the room, and the `temperature` input
role. The operator owns one output stream, `urn:lesson:room-mean`. Its ten-second
bucket rule determines which readings the mean function receives together.

The complete runnable source is included here:

```{literalinclude} ../../examples/first_soft_sensor.py
:language: python
```

## Watch the correction

```{figure} ../_generated/diagrams/correction-sequence.svg
:name: first-sensor-correction
:alt: Four steps show initial readings being accepted, epoch 1 publishing mean 25, a correction to B at the same timestamp being accepted, and epoch 2 publishing mean 15. The original pinned snapshot keeps mean 25. Publication retracts the old source and mean rows and inserts their replacements atomically.

Read from top to bottom. Accepting the correction leaves the published rows
unchanged until the next epoch commits. B keeps its observation key; its value
changes from 30 to 10. The mean changes from 25 to 15, while `original` stays at 25.
```

## Change one thing

Change the correction from 10 to 14 and update the two assertions for the new
mean. Predict the result before running: it should be 17. The first mean and the
pinned old mean should remain 25.

The lesson closes and reopens its DuckDB file to verify persistence. Its temporary
directory is removed at the end of the script. Next, run a
[live dataflow](live-dataflow.md) with Python functions and a background processor,
or read [using the engine](../guide/using-the-engine.md) for the rest of the API.
