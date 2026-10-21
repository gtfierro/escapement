# Live soft sensors

Start the producer, streaming engine and terminal consumer:

```sh
uv sync --locked
uv run --locked python -m examples.live
```

Every second, three simulated temperature sensors publish a batch. Two room means
update in ten-second UTC buckets; the hottest room feeds a high-temperature alarm.
The consumer prints the latest three buckets when it observes a new epoch. Bucket
results update immediately and remain revisable by late readings and corrections.
An absent alarm row means clear for that bucket.

```text
R sensors --[inputs from metadata]--> R mean --+
                                              +--[inputs from metadata]--> hottest --> alarm
S sensor  --[inputs from metadata]--> S mean --+
```

Read these files in order:

| File | Responsibility |
| --- | --- |
| [metadata.ttl](metadata.ttl) | Physical/derived points, stream references and the room each sensor is in. |
| [dag.py](dag.py) | Real SPARQL query building each operator's inputs, window declarations and four explicit operators. |
| [transforms.py](transforms.py) | Pure Python/Polars functions for means, maximum and alarm. |
| [generator.py](generator.py) | Periodic source batches, one late reading and one correction. |
| [consumer.py](consumer.py) | Poll committed snapshots and display coherent derived history. |
| [run.py](run.py) | Deploy the DAG, watch RDF edits, start the producer and manage shutdown. |

The producer runs on a Python thread, the engine has its own Rust background
driver, and the consumer reads on the main thread. They share one database owner.
It uses the engine directly; no server, broker, or network transport is
required. Stream IDs are readable demo URIs; an integrator such as Acquirium
supplies its own stream references in a real integration.
The Turtle/SPARQL query runs in rdflib, outside the engine, which only receives
the resulting input lists.

At batch 6, the generator delivers an event from twelve seconds before startup.
At batch 9, it corrects the first r1 observation to 15 C. Watch earlier buckets
change and the dependent hottest-room/alarm streams update with them. Alarm rows
retract when the corrected hottest value no longer exceeds 27 C.

## Change metadata while it runs

Use a copy of the graph so you can edit it freely:

```sh
cp examples/live/metadata.ttl /tmp/escapement-live.ttl
uv run --locked python -m examples.live --metadata /tmp/escapement-live.ttl
```

Change `ex:sensor_r2` from `brick:hasLocation ex:room_r` to
`brick:hasLocation ex:room_s`, then save. The runner executes SPARQL again and
activates a new immutable plan. The sensor moves to room S and retained buckets
are recomputed through the DAG. Invalid RDF/declarations keep the previous plan
and print an error; another edit retries deployment.

This deliberately applies each resolution from event time zero, repairing all
retained history. Prospective changes require effective-time intervals; see
[point-in-time graph snapshots](../../docs/design/intended-use.md#point-in-time-graph-snapshots). Function code is pinned by digest;
live reload here applies to RDF, not Python modules.

## Persistence and finite runs

Keep data across runs:

```sh
uv run --locked python -m examples.live --database /tmp/escapement-live.duckdb
```

Reopen the same path to restore history and continue with a new producer session.
Ctrl-C stops generation, waits for the final receipt, and closes the engine.
Current history must fit in RAM; this is a small demonstration, not a retention
configuration for an unattended service.

For a short automatic run:

```sh
uv run --locked python -m examples.live --ticks 12 --interval 0.25
```
