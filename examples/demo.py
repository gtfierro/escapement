"""The Rust demo's eight-step scenario, driven through embedded PyO3 bindings.

Run from the repository with: uv run python examples/demo.py
Optional argument: a fresh DuckDB path to retain after the demo exits.
"""
import argparse
from pathlib import Path
import tempfile

from rdf_selection import resolve_turtle
from softsensor import (
    Engine, FixedBucket, Mutation, Operator, Plan, Pointwise,
    PythonFunction, Selection, Streams,
)

ROOT = Path(__file__).resolve().parents[1]
MINUTE = 60_000_000_000  # Event timestamps are signed UTC nanoseconds.
BASE = 600 * MINUTE     # 1970-01-01 10:00 UTC; all inputs are in [10:00, 10:05).
A = "urn:example:A"
B = "urn:example:B"
C = "urn:example:C"
ROOM_R = "urn:example:R"
ROOM_S = "urn:example:S"
R_MEAN = "urn:derived:R:mean"
S_MEAN = "urn:derived:S:mean"
R_ALARM = "urn:derived:R:alarm"
S_ALARM = "urn:derived:S:alarm"
TOTAL = "urn:derived:building:sum"

QUERY = """
PREFIX brick: <https://brickschema.org/schema/Brick#>
SELECT ?stream ?group ?role WHERE {
    ?stream a brick:Temperature_Sensor ; brick:hasLocation ?group .
    BIND("temperature" AS ?role)
}
"""


def make_plan(turtle: str) -> Plan:
    # Resolve the selection with SPARQL, as Acquirium would; the engine only
    # sees the memberships, effective from BASE even for older data.
    bindings = resolve_turtle("G1", "room-temperature", turtle, QUERY, BASE)
    module = ROOT / "python/transforms.py"
    mean = PythonFunction.from_file(module, "room_mean")
    alarm = PythonFunction.from_file(module, "alarm")
    total = PythonFunction.from_file(module, "building_sum")

    # Each room owns a distinct output stream, so its mean can run independently.
    # The versioned module digest pins the function implementation for replay.
    room_r_mean = Operator(
        id="R-mean",
        inputs=[Selection(selection="room-temperature", group=ROOM_R, role="temperature")],
        outputs={"mean": R_MEAN},
        window=FixedBucket(width_ns=5 * MINUTE),
        function=mean,
    )

    room_s_mean = Operator(
        id="S-mean",
        inputs=[Selection(selection="room-temperature", group=ROOM_S, role="temperature")],
        outputs={"mean": S_MEAN},
        window=FixedBucket(width_ns=5 * MINUTE),
        function=mean,
    )

    # Referencing a derived stream creates a dependency on its producing operator.
    # An alarm returns an empty frame when the room mean is <=25, deleting an old
    # alarm if one existed. Pointwise outputs keep the mean's bucket timestamp.
    room_r_alarm = Operator(
        id="R-alarm",
        inputs=[Streams(role="mean", streams=[R_MEAN])],
        outputs={"alarm": R_ALARM},
        window=Pointwise(),
        function=alarm,
    )

    room_s_alarm = Operator(
        id="S-alarm",
        inputs=[Streams(role="mean", streams=[S_MEAN])],
        outputs={"alarm": S_ALARM},
        window=Pointwise(),
        function=alarm,
    )

    # Both room branches feed this join. Summing temperatures is only a simple
    # dataflow demonstration; this is not a physical building temperature.
    building_sum = Operator(
        id="building",
        inputs=[Streams(role="rooms", streams=[R_MEAN, S_MEAN])],
        outputs={"total": TOTAL},
        window=Pointwise(),
        function=total,
    )

    return Plan(
        id="P1",
        bindings=bindings,
        operators=[room_r_mean, room_s_mean, room_r_alarm, room_s_alarm, building_sum],
    )


def run(database: Path):
    turtle = (ROOT / "fixtures/building.ttl").read_text()
    plan = make_plan(turtle)

    # Engine embeds Rust in this Python process. It defaults worker Python to
    # sys.executable, so Polars/Arrow functions use this same virtual environment.
    with Engine(database, workers=4) as engine:
        if engine.snapshot().epoch != 0:
            raise ValueError("demo expects a fresh database")

        # 1. Activation and readings are durably accepted before being applied.
        # One step consumes both requests, computes ready DAG branches in parallel,
        # and publishes all source/derived values with the applied frontier.
        engine.activate("plan-1", plan)
        initial = [
            Mutation.put(A, BASE + 1 * MINUTE, 20),  # A at 10:01.
            Mutation.put(A, BASE + 2 * MINUTE, 24),  # A at 10:02.
            Mutation.put(B, BASE + 3 * MINUTE, 30),  # B at 10:03.
            Mutation.put(C, BASE + 1 * MINUTE, 100),  # C at 10:01.
        ]
        initial_receipt = engine.ingest("sensors", "initial", initial)
        assert engine.snapshot().epoch == 0
        report = engine.step()
        # The receipt has been applied, so read_after returns without waiting.
        pinned = engine.read_after(initial_receipt)
        assert pinned.value(R_MEAN, BASE) == 26  # mean(A)=22; mean(B)=30; room mean=26.
        assert pinned.value(R_ALARM, BASE) == 26
        assert pinned.value(TOTAL, BASE) == 126  # R=26 plus S=100.
        print(f"initial room=26 alarm=26 building=126; peak workers={report['peak_workers']}")

        # 2. An identical retry returns the original receipt and queues no work.
        retry_receipt = engine.ingest("sensors", "initial", initial)
        assert retry_receipt == initial_receipt
        retry_report = engine.step()
        assert retry_report is None

        # 3. Correct B@10:03: R becomes (22+20)/2=21 and the alarm retracts.
        # Reusing the stream/time/sample key replaces the existing observation.
        correction = Mutation.put(B, BASE + 3 * MINUTE, 20)
        correction_receipt = engine.ingest("sensors", "correction", [correction])
        engine.step()
        corrected = engine.read_after(correction_receipt)
        assert corrected.value(R_MEAN, BASE) == 21
        assert corrected.value(R_ALARM, BASE) is None
        assert pinned.value(R_MEAN, BASE) == 26  # A pinned old snapshot stays coherent.
        print("correction room=21 alarm deleted")

    # 4. Leaving the context releases database ownership. Reopening reconstructs
    # the committed relations, active plan and applied frontier from DuckDB.
    with Engine(database, workers=4) as engine:
        restored = engine.snapshot()
        assert restored.value(R_MEAN, BASE) == 21
        assert restored.value(R_ALARM, BASE) is None
        restart_report = engine.step()
        assert restart_report is None
        print("restart preserved the complete epoch")

        # 5. Move B to S in RDF and re-resolve effective membership from 10:00.
        # A new plan ID activates the new memberships. Operators are unchanged,
        # so only groups whose memberships moved are recomputed, history included.
        moved = turtle.replace(
            "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:R .",
            "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:S .",
        )
        bindings = resolve_turtle("G2", "room-temperature", moved, QUERY, BASE)
        updated_plan = Plan(id="P2", bindings=bindings, operators=plan.operators)
        metadata_receipt = engine.activate("plan-2", updated_plan)
        engine.step()
        repaired = engine.read_after(metadata_receipt)
        assert repaired.value(R_MEAN, BASE) == 22  # Only A contributes now.
        print("graph repair room=22 (B now belongs to S)")

        # 6. A late reading revises the existing 10:00 bucket. A's mean becomes
        # (20+24+40)/3=28, which also creates an alarm because it exceeds 25.
        late_reading = Mutation.put(A, BASE + 4 * MINUTE, 40)
        late_receipt = engine.ingest("sensors", "late", [late_reading])
        engine.step()
        after_late = engine.read_after(late_receipt)
        assert after_late.value(R_MEAN, BASE) == 28
        assert after_late.value(R_ALARM, BASE) == 28
        print("late: room=28, alarm=28")

        # 7. Delete the late reading by its stream and timestamp. A's original
        # readings remain, restoring the mean to 22 and retracting the alarm.
        delete_late = Mutation.delete(A, BASE + 4 * MINUTE)
        delete_late_receipt = engine.ingest("sensors", "delete-late", [delete_late])
        engine.step()
        after_delete_late = engine.read_after(delete_late_receipt)
        assert after_delete_late.value(R_MEAN, BASE) == 22
        assert after_delete_late.value(R_ALARM, BASE) is None
        print("delete-late: room=22, alarm=None")

        # 8. Delete A's remaining readings. Room R now has no observations, so
        # its mean disappears. The alarm remains absent as well.
        delete_first = Mutation.delete(A, BASE + 1 * MINUTE)
        delete_second = Mutation.delete(A, BASE + 2 * MINUTE)
        delete_last_receipt = engine.ingest(
            "sensors", "delete-last", [delete_first, delete_second]
        )
        engine.step()
        after_delete_last = engine.read_after(delete_last_receipt)
        assert after_delete_last.value(R_MEAN, BASE) is None
        assert after_delete_last.value(R_ALARM, BASE) is None
        print("delete-last: room=None, alarm=None")

        # Each epoch's provenance (activated plans, operators that ran) was
        # committed with its values. A graph mirror would follow this feed.
        history = engine.history()
        assert len(history) == after_delete_last.epoch
        activations = sum(record["activated"] is not None for record in history)
        print(f"{len(history)} epochs of provenance, {activations} plan activations")
    print("All eight steps passed through PyO3 + RDF + Python/Polars + DuckDB.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", nargs="?", type=Path)
    args = parser.parse_args()
    if args.database:
        run(args.database)
    else:
        with tempfile.TemporaryDirectory() as directory:
            run(Path(directory) / "demo.duckdb")
