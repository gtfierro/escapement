"""A tank mean and an alarm on it, kept correct through a late reading.

Run from the repository root:
    uv run --project crates/python python examples/tanks/main.py
"""
from hashlib import sha256
from pathlib import Path
import tempfile

import pyarrow as pa
from escapement import Engine

HERE = Path(__file__).parent
DIGEST = sha256((HERE / "functions.py").read_bytes()).hexdigest()
SECOND = 1_000_000_000
MINUTE = 60 * SECOND
NINE = 9 * 60 * MINUTE  # 09:00 on 1 January 1970, UTC


def function(name):
    return {"module": "functions", "name": name, "digest": DIGEST, "mode": "per_window"}


def span(before=0, after=0):
    return {"reach": {"span": {"before": before, "after": after}}, "reads": "bound", "driving": True}


PLAN = {
    "templates": [
        {"id": "tank_mean", "annotations": None, "definition": {
            "function": function("mean_temperature"),
            "window": {"anchors": {"grid": {"origin": 0, "step": MINUTE}}, "body": "bucket"},
            "roles": {"temperature": span()},
            "ports": ["mean"],
        }},
        {"id": "high_alarm", "annotations": None, "definition": {
            "function": function("high_alarm"),
            "window": {"anchors": {"instant": {}}, "body": "point"},
            "roles": {"temperature": span()},
            "ports": ["alarm"],
        }},
    ],
    "instances": [
        {"template": "tank_mean", "key": "tank_a", "parameters": {}, "annotations": None,
         "outputs": {"mean": "tank_a.mean"}},
        {"template": "high_alarm", "key": "tank_a", "parameters": {"limit": 25}, "annotations": None,
         "outputs": {"alarm": "tank_a.alarm"}},
    ],
    "bindings": [
        {"template": "tank_mean", "instance": "tank_a", "role": "temperature", "stream": probe,
         "valid_from": None, "valid_to": None, "context": ""}
        for probe in ("probe_1", "probe_2")
    ] + [
        {"template": "high_alarm", "instance": "tank_a", "role": "temperature",
         "stream": "tank_a.mean", "valid_from": None, "valid_to": None, "context": ""},
    ],
}


def readings(*rows):
    return pa.table({
        "stream": [r[0] for r in rows],
        "time": pa.array([r[1] for r in rows], type=pa.int64()),
        "number": pa.array([r[2] for r in rows], type=pa.float64()),
        "text": pa.nulls(len(rows), type=pa.string()),
    })


def show(snapshot, label):
    table = pa.RecordBatchReader.from_stream(
        snapshot.read(["tank_a.mean", "tank_a.alarm"])).read_all()
    values = dict(zip(table["stream"].to_pylist(), table["number"].to_pylist()))
    print(f"{label}: mean {values['tank_a.mean']}, alarm {values['tank_a.alarm']}")


with tempfile.TemporaryDirectory() as directory:
    with Engine.open(f"{directory}/plant.duckdb", module_paths=[str(HERE)]) as engine:
        # The plan's instances are built in build passes after the activation;
        # built=True waits for them, so that the first write is evaluated live.
        engine.snapshot(after=engine.activate("deploy-1", PLAN), built=True)
        first = engine.write("gateway", "w-1", readings(
            ("probe_1", NINE + 10 * SECOND, 20.0),
            ("probe_2", NINE + 40 * SECOND, 22.0),
        ))
        before = engine.snapshot(after=first)
        show(before, f"epoch {before.epoch}")

        late = engine.write("gateway", "w-2", readings(("probe_1", NINE + 50 * SECOND, 33.0)))
        after = engine.snapshot(after=late)
        show(after, f"epoch {after.epoch}")
        show(engine.snapshot(before.epoch), f"epoch {before.epoch} again")
