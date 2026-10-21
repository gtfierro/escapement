# Follow a live dataflow

This lesson adds continuous ingestion, Python transforms, and a consumer to the
[first soft sensor](first-soft-sensor.md). The example separates the generator,
metadata, DAG declaration, functions, and consumer into readable files.

## Start a finite run

From the repository root:

```sh
uv sync --locked
uv run --locked python -m examples.live --ticks 12 --interval 0.25
```

Three simulated thermometers feed two room means in ten-second buckets. The two
means feed a hottest-room function, which feeds an alarm above 27 degrees. The
consumer prints committed snapshots. Numeric values depend on the simulation;
compare the relationships between the streams rather than expecting fixed text.

## Follow one batch through the files

1. Read [generator.py](../../examples/live/generator.py). It creates a normalized
   numeric batch with stream references and event timestamps.
2. Read [metadata.ttl](../../examples/live/metadata.ttl) and
   [dag.py](../../examples/live/dag.py). The SPARQL query selects both source and
   derived streams; output ownership determines the dependency edges.
3. Read [transforms.py](../../examples/live/transforms.py). Each function returns
   its complete group result. An empty alarm result clears an earlier alarm.
4. Read [consumer.py](../../examples/live/consumer.py). It captures a snapshot,
   then reads related outputs from that same publication.
5. Read [run.py](../../examples/live/run.py). It owns startup, metadata refresh,
   receipt waiting, and shutdown.

The sixth batch includes an older observation. The ninth corrects an earlier
observation. Watch older bucket results change with their downstream outputs.
The producer, Rust processor, and consumer share one local engine.

## Move a sensor through metadata

Copy the graph, then run continuously:

```sh
cp examples/live/metadata.ttl /tmp/escapement-live.ttl
uv run --locked python -m examples.live --metadata /tmp/escapement-live.ttl
```

In the copy, change `ex:sensor_r2` from `brick:hasLocation ex:room_r` to
`brick:hasLocation ex:room_s`. Save it. The runner runs the query again, builds
each room's input list, and activates a plan with the new lists. The operator
definitions are unchanged, so only the room buckets whose inputs moved, and their
dependents, are recomputed.

The example deliberately makes every input valid from event time zero. This
exercise therefore reinterprets retained history. A prospective move needs old
and new effective-time intervals; see
[point-in-time graph snapshots](../design/intended-use.md#point-in-time-graph-snapshots).

## Keep the database

```sh
uv run --locked python -m examples.live --database /tmp/escapement-live.duckdb
```

Stop with Ctrl-C and run the same command again. History survives. Without
`--database`, the example uses a temporary database and removes it after closing.
For every option and the exact component responsibilities, see the
[live example guide](../../examples/live/README.md).
