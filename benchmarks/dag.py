"""Two paper-inspired DAG shapes with real metadata-selected source inputs."""
from pathlib import Path

from softsensor import Operator, Plan, Pointwise, PythonFunction, Selection, Streams, resolve_turtle

GROUP = "urn:bench:equipment"
QUERY = """
PREFIX brick: <https://brickschema.org/schema/Brick#>
PREFIX ref: <https://brickschema.org/schema/Brick/ref#>
SELECT ?stream ?group ?role WHERE {
    ?point a brick:Temperature_Sensor ; brick:hasLocation ?group ;
        ref:hasExternalReference ?stream .
    BIND("value" AS ?role)
}
"""


def source_stream(index):
    return f"urn:bench:source:{index}"


def build(config):
    # Fanout selects one sensor for each independent threshold. A chain's first
    # node selects all sensors; later nodes depend on their predecessor's output.
    triples = []
    for index in range(config.streams):
        group = f"urn:bench:group:{index}" if config.shape == "fanout" else GROUP
        triples.append(f"<urn:bench:point:{index}> a brick:Temperature_Sensor ; "
                       f"brick:hasLocation <{group}> ; "
                       f"ref:hasExternalReference <{source_stream(index)}> .")
    metadata = ("@prefix brick: <https://brickschema.org/schema/Brick#> .\n"
                "@prefix ref: <https://brickschema.org/schema/Brick/ref#> .\n" + "\n".join(triples))
    graph = resolve_turtle("benchmark", "sensors", metadata, QUERY, 0)
    operators = []
    terminals = []
    count = config.width if config.shape == "fanout" else config.depth
    if config.shape == "ingest":
        count = 0
    previous = None
    for index in range(count):
        output = f"urn:bench:derived:{index}"
        if config.shape == "fanout":
            group = f"urn:bench:group:{index % config.streams}"
            inputs = [Selection("sensors", group, "value")]
            function = {"kind": "threshold", "port": "out", "above": 25.0}
            entrypoint = "threshold"
            terminals.append(output)
        else:
            inputs = [Selection("sensors", GROUP, "value")]
            if previous is not None:
                inputs = [Streams("value", [previous])]
            function = {"kind": "sum", "port": "out"}
            entrypoint = "total"
        if config.backend == "python":
            function = PythonFunction.from_file(Path(__file__).with_name("transforms.py"), entrypoint)
        operators.append(Operator(
            id=f"operator-{index}", inputs=inputs, outputs={"out": output},
            window=Pointwise(), function=function,
        ))
        previous = output
    if config.shape == "chain":
        terminals.append(previous)
    return Plan("benchmark", graph, operators), metadata, terminals


def verify(processor, config, expected, terminals):
    """Compare every source and terminal row against a simple independent oracle."""
    snapshot = processor.snapshot()
    for index in range(config.streams):
        stream = source_stream(index)
        wanted = {time: value for (name, time), value in expected.items() if name == stream}
        check_stream(snapshot, stream, wanted)
    if config.shape == "fanout":
        for index, stream in enumerate(terminals):
            source = source_stream(index % config.streams)
            wanted = {time: value for (name, time), value in expected.items()
                      if name == source and value > 25.0}
            check_stream(snapshot, stream, wanted)
    elif config.shape == "chain":
        wanted = {}
        # Match the core's stable stream ordering, avoiding summation-order noise.
        for (stream, time), value in sorted(expected.items()):
            wanted[time] = wanted.get(time, 0.0) + value
        check_stream(snapshot, terminals[0], wanted)


def check_stream(snapshot, stream, wanted):
    rows = snapshot.query(stream, limit=len(wanted) + 1)
    actual = {row.event_time_ns: row.value for row in rows}
    if len(rows) != len(wanted) or actual != wanted:
        raise AssertionError(f"incorrect final relation for {stream}: "
                             f"expected {len(wanted)} rows, received {len(rows)}")
