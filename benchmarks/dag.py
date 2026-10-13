"""Two paper-inspired DAG shapes over listed source inputs."""
from pathlib import Path

from escapement import Input, Operator, Plan, Pointwise, PythonFunction

def source_stream(index):
    return f"urn:bench:source:{index}"


def build(config):
    # Fanout gives each independent threshold one sensor. A chain's first node
    # reads all sensors; later nodes depend on their predecessor's output.
    # These lists are what an integrator's resolved metadata query would supply.
    operators = []
    terminals = []
    count = config.width if config.shape == "fanout" else config.depth
    if config.shape == "ingest":
        count = 0
    previous = None
    for index in range(count):
        output = f"urn:bench:derived:{index}"
        if config.shape == "fanout":
            inputs = [Input(source_stream(index % config.streams), "value")]
            function = {"kind": "threshold", "port": "out", "above": 25.0}
            entrypoint = "threshold"
            terminals.append(output)
        else:
            inputs = [Input(source_stream(i), "value") for i in range(config.streams)]
            if previous is not None:
                inputs = [Input(previous, "value")]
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
    return Plan("benchmark", operators), terminals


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
