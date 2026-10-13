"""Two paper-inspired DAG shapes over selection-bound source inputs."""
from pathlib import Path

from softsensor import Operator, Plan, Pointwise, PythonFunction, Selection, Streams

GROUP = "urn:bench:equipment"


def source_stream(index):
    return f"urn:bench:source:{index}"


def build(config):
    # Fanout selects one sensor for each independent threshold. A chain's first
    # node selects all sensors; later nodes depend on their predecessor's output.
    # Memberships are what an integrator's resolved metadata query would supply.
    memberships = [{
        "selection": "sensors", "stream": source_stream(index),
        "group": f"urn:bench:group:{index}" if config.shape == "fanout" else GROUP,
        "role": "value", "valid_from": 0, "valid_to": None, "context": {},
    } for index in range(config.streams)]
    bindings = {"selections": {"sensors": "benchmark"}, "memberships": memberships}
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
    return Plan("benchmark", bindings, operators), terminals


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
