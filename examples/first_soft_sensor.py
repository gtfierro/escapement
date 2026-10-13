"""The book's first lesson: one graph-selected mean, correction, and restart."""
from pathlib import Path
import tempfile

from rdf_selection import resolve_turtle
from softsensor import Engine, FixedBucket, Mutation, Operator, Plan, Selection

SECOND = 1_000_000_000
SENSOR_A = "urn:lesson:sensor-a"
SENSOR_B = "urn:lesson:sensor-b"
ROOM = "urn:lesson:room"
ROOM_MEAN = "urn:lesson:room-mean"

METADATA = """
@prefix brick: <https://brickschema.org/schema/Brick#> .
<urn:lesson:sensor-a> a brick:Temperature_Sensor ; brick:hasLocation <urn:lesson:room> .
<urn:lesson:sensor-b> a brick:Temperature_Sensor ; brick:hasLocation <urn:lesson:room> .
"""
QUERY = """
PREFIX brick: <https://brickschema.org/schema/Brick#>
SELECT ?stream ?group ?role WHERE {
    ?stream a brick:Temperature_Sensor ; brick:hasLocation ?group .
    BIND("temperature" AS ?role)
}
"""


def run(database):
    # Query RDF once, then freeze the resolved memberships in a plan. The
    # engine never runs the query; it only sees which streams belong where.
    bindings = resolve_turtle("graph-1", "room-sensors", METADATA, QUERY, 0)
    room_mean = Operator(
        id="room-mean",
        inputs=[Selection("room-sensors", ROOM, "temperature")],
        outputs={"mean": ROOM_MEAN},
        window=FixedBucket(width_ns=10 * SECOND),
        function={"kind": "mean", "port": "mean", "per_stream": False},
    )
    plan = Plan(id="plan-1", bindings=bindings, operators=[room_mean])

    with Engine(database) as engine:
        engine.activate("deploy-1", plan)
        initial = [
            Mutation.put(SENSOR_A, 1 * SECOND, 20.0),
            Mutation.put(SENSOR_B, 2 * SECOND, 30.0),
        ]
        receipt = engine.ingest("gateway", "batch-1", initial)
        print("Accepted, but not yet published:", engine.status()["pending_requests"])
        assert engine.snapshot().epoch == 0

        # Explicitly drive one epoch. Both inputs fall in the bucket [0, 10s).
        engine.step()
        original = engine.read_after(receipt)
        assert original.value(ROOM_MEAN, 0) == 25.0
        print("Published mean:", original.value(ROOM_MEAN, 0))

        # Retrying an accepted request does not create another request or output.
        retry = engine.ingest("gateway", "batch-1", initial)
        assert retry == receipt
        assert engine.step() is None

        # Correct the same observation key. Event time stays at two seconds.
        correction = Mutation.put(SENSOR_B, 2 * SECOND, 10.0)
        correction_receipt = engine.ingest("gateway", "correction-1", [correction])
        engine.step()
        corrected = engine.read_after(correction_receipt)
        assert corrected.value(ROOM_MEAN, 0) == 15.0
        assert original.value(ROOM_MEAN, 0) == 25.0
        print("Corrected mean:", corrected.value(ROOM_MEAN, 0))
        print("Pinned old mean:", original.value(ROOM_MEAN, 0))

    # Closing the first owner permits another owner to reconstruct durable state.
    with Engine(database) as reopened:
        assert reopened.snapshot().value(ROOM_MEAN, 0) == 15.0
        print("Mean after reopen:", reopened.snapshot().value(ROOM_MEAN, 0))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="first-soft-sensor-") as directory:
        run(Path(directory) / "sensors.duckdb")
