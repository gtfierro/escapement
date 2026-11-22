# Follow a live dataflow

Three simulated thermometers feed two room means. A Python function selects
the warmer room mean and a second function raises an alarm at temperatures
above 27 degrees.

```sh
uv run --locked python -m examples.live --ticks 12 --interval 0.25
```

The [plan](../../examples/live/dag.py) selects input streams from a graph.
The [functions](../../examples/live/transforms.py) compute each group.
The [consumer](../../examples/live/consumer.py) reads related results from a
single committed snapshot.

The sixth batch includes a late reading. The ninth corrects an earlier
reading. Watch the affected buckets and their downstream outputs change.
See the [example source and metadata instructions](../../examples/live/README.md)
to try moving a sensor between rooms.
