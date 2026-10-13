"""Run after `uv sync`: python -m unittest discover -s python -p test_bindings.py."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import tempfile
import threading
import time
import unittest

from softsensor import (
    CapacityError, ClosedError, Engine, FixedBucket, Mutation, Operator, PendingError,
    Plan, PythonFunction, RetryConflictError, Selection, ValidationError,
    artifact_digest, resolve_turtle,
)

ROOT = Path(__file__).resolve().parents[1]
QUERY = """PREFIX brick: <https://brickschema.org/schema/Brick#>
SELECT ?stream ?group ?role WHERE {
 ?stream a brick:Temperature_Sensor ; brick:hasLocation ?group .
 BIND("temperature" AS ?role)
}"""


def plan(python=False):
    graph = resolve_turtle("G1", "temperature", (ROOT / "fixtures/building.ttl").read_text(), QUERY, 0)
    function = (PythonFunction.from_file(ROOT / "python/transforms.py", "room_mean")
                if python else {"kind": "mean", "port": "mean", "per_stream": True})
    return Plan("P1", graph, [Operator(
        id="mean", inputs=[Selection("temperature", "urn:example:R", "temperature")],
        outputs={"mean": "urn:mean"}, window=FixedBucket(300), function=function,
    )])


class BindingsTest(unittest.TestCase):
    def test_native_receipts_snapshots_validation_and_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sensors.duckdb"
            with Engine(path) as engine:
                readings = [Mutation.put("urn:sensor:x", 10, 20, sample_key=2, quality=7)]
                receipt = engine.ingest("source", "one", readings)
                self.assertEqual(receipt, engine.ingest("source", "one", readings))
                with self.assertRaises(RetryConflictError):
                    engine.ingest("source", "one", [])
                with self.assertRaises(PendingError):
                    engine.read_after(receipt)
                self.assertEqual(engine.snapshot().epoch, 0)
                report = engine.step()
                self.assertEqual(report["applied"], receipt.sequence)
                pinned = engine.read_after(receipt)
                self.assertEqual(pinned.value("urn:sensor:x", 10, sample_key=2), 20)
                row, = pinned.readings("urn:sensor:x")
                self.assertEqual((row.stream, row.event_time_ns, row.sample_key, row.quality),
                                 ("urn:sensor:x", 10, 2, 7))
                with self.assertRaises(AttributeError):
                    row.value = 99
                with self.assertRaises(AttributeError):
                    receipt.sequence = 99
                engine.ingest("source", "two", [Mutation.put("urn:sensor:x", 10, 30, sample_key=2)])
                engine.step()
                self.assertEqual(pinned.value("urn:sensor:x", 10, sample_key=2), 20)
                self.assertIsNone(engine.step())
                with self.assertRaises(ValidationError):
                    engine.ingest("source", "bad", [Mutation.put("urn:sensor:x", 11, float("nan"))])
                with self.assertRaises(ValueError):
                    engine.read_after(receipt, timeout=-1)
            # Explicit close is idempotent; snapshots outlive their owner.
            engine.close()
            with self.assertRaises(ClosedError):
                engine.step()
            self.assertEqual(pinned.readings()[0].value, 20)
            with Engine(path) as reopened:
                self.assertEqual(reopened.snapshot().value("urn:sensor:x", 10, sample_key=2), 30)

    def test_pending_plan_and_real_polars_work_survive_close(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sensors.duckdb"
            p = plan(python=True)
            with Engine(path) as engine:
                engine.activate("deploy", p)
                receipt = engine.ingest("source", "initial", [
                    Mutation.put("urn:example:A", 61, 20),
                    Mutation.put("urn:example:A", 62, 24),
                    Mutation.put("urn:example:B", 63, 30),
                ])
                self.assertEqual(engine.snapshot().applied, 0)
            with Engine(path) as engine:
                report = engine.step()
                pinned = engine.read_after(receipt)
                self.assertEqual(pinned.value("urn:mean", 0), 26)
                self.assertEqual(pinned.plan["id"], "P1")
                # Returned declaration dictionaries are detached copies.
                copy = pinned.plan
                copy["id"] = "mutated"
                self.assertEqual(engine.snapshot().plan["id"], "P1")
                # Lineage is reported per epoch, not stored.
                lineage, = report["lineage"]
                self.assertEqual(lineage["operator"], "mean")
                self.assertEqual(lineage["input_streams"], ["urn:example:A", "urn:example:B"])
                outbox = engine.provenance()
                self.assertTrue(any("readsStream" in record["triples"] for record in outbox))
                self.assertTrue(any("usedStream" in record["triples"] for record in outbox))
                engine.ack_provenance(outbox[-1]["id"])
                self.assertEqual(engine.provenance(), [])
                corrected = engine.ingest("source", "correct", [Mutation.put("urn:example:B", 63, 20)])
                engine.step()
                self.assertEqual(engine.read_after(corrected).value("urn:mean", 0), 21)
                self.assertEqual(pinned.value("urn:mean", 0), 26)
                engine.ingest("source", "clear", [
                    Mutation.delete("urn:example:A", 61), Mutation.delete("urn:example:A", 62),
                    Mutation.delete("urn:example:B", 63),
                ])
                engine.step()
                self.assertEqual(engine.snapshot().readings("urn:mean"), [])
                self.assertTrue(any(change["weight"] == -1 and change["row"]["key"]["stream"] == "urn:mean"
                                    for change in engine.changes()))

    def test_wait_releases_gil_so_another_python_thread_can_publish(self):
        with Engine(":memory:") as engine:
            receipt = engine.ingest("source", "one", [Mutation.put("urn:sensor:x", 10, 20)])
            entered = threading.Event()

            def wait_for_commit():
                entered.set()
                return engine.read_after(receipt, timeout=2)

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(wait_for_commit)
                self.assertTrue(entered.wait(timeout=2))
                # If read_after held the GIL, this thread could not run step()
                # before the reader timed out, and future.result() would fail.
                time.sleep(0.05)
                engine.step()
                self.assertEqual(future.result(timeout=2).applied, receipt.sequence)

    def test_limits_schema_and_artifact_helpers(self):
        with self.assertRaises(ValidationError):
            Engine(":memory:", workers=0)
        with Engine(":memory:", max_pending_requests=1) as engine:
            engine.ingest("source", "one", [])
            with self.assertRaises(CapacityError):
                engine.ingest("source", "two", [])
            engine.step()
            engine.ingest("source", "two", [])
        with Engine(":memory:") as engine:
            invalid = plan().to_dict()
            invalid["operators"][0]["window"]["width_ns"] = 0
            with self.assertRaises(ValidationError):
                engine.activate("bad-plan", invalid)
        self.assertEqual(artifact_digest(b"module"), hashlib.sha256(b"module").hexdigest())
        with self.assertRaises(ValidationError):
            resolve_turtle("G1", "bad", "", "ASK {}", 0)


if __name__ == "__main__":
    unittest.main()
