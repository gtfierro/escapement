"""Maintain a ten-second room mean as its input readings change."""
from pathlib import Path
from tempfile import TemporaryDirectory

from escapement import Engine, FixedBucket, Input, Mutation, Native, Operator, Plan


SECOND = 1_000_000_000
A = "urn:sensor:a"
B = "urn:sensor:b"
MEAN = "urn:room:r:mean"

plan = Plan("room", [
    Operator(
        id="room-mean",
        inputs=[Input(A, "temperature"), Input(B, "temperature")],
        window=FixedBucket(width_ns=10 * SECOND),
        function=Native.mean("mean"),
        outputs={"mean": MEAN},
    ),
])


def run(database):
    with Engine(database) as engine:
        engine.activate("deploy-room", plan)
        receipt = engine.ingest("gateway", "initial", [
            Mutation.put(A, SECOND, 20.0),
            Mutation.put(B, 2 * SECOND, 30.0),
        ])
        engine.step()
        first = engine.read_after(receipt)
        print("First mean:", first.value(MEAN, 0))

        receipt = engine.ingest("gateway", "correction", [
            Mutation.put(B, 2 * SECOND, 10.0),
        ])
        engine.step()
        corrected = engine.read_after(receipt)
        print("Corrected mean:", corrected.value(MEAN, 0))
        print("Pinned mean:", first.value(MEAN, 0))


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        run(Path(directory) / "room.duckdb")
