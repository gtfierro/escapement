"""Exercise the live example's real SPARQL-selected DAG and Polars functions."""
from pathlib import Path
import tempfile
import unittest

from examples.live.dag import (
    DIRECTORY, HIGH_TEMPERATURE_ALARM, HOTTEST_ROOM, ROOM_R_MEAN, ROOM_S_MEAN,
    build_plan,
)
from examples.live.generator import SENSOR_R1, SENSOR_R2, SENSOR_S1
from escapement import Engine, Mutation

BUCKET = 20_000_000_000
TIME = BUCKET + 1_000_000_000


class LiveExampleTest(unittest.TestCase):
    def test_metadata_selected_derived_inputs_repair_and_alarm_retraction(self):
        metadata = (DIRECTORY / "metadata.ttl").read_text()
        original = build_plan(metadata)
        with tempfile.TemporaryDirectory() as directory:
            with Engine(Path(directory) / "live.duckdb") as engine:
                processor = engine.start()
                wait = processor.read_after
                wait(engine.activate("original", original))
                batch = [Mutation.put(SENSOR_R1, TIME, 20.0), Mutation.put(SENSOR_R2, TIME, 24.0),
                         Mutation.put(SENSOR_S1, TIME, 30.0)]
                pinned = wait(engine.ingest("test", "initial", batch))
                self.assertEqual(pinned.value(ROOM_R_MEAN, BUCKET), 22)
                self.assertEqual(pinned.value(ROOM_S_MEAN, BUCKET), 30)
                self.assertEqual(pinned.value(HOTTEST_ROOM, BUCKET), 30)
                self.assertEqual(pinned.value(HIGH_TEMPERATURE_ALARM, BUCKET), 30)

                # Actual Turtle edit, followed by a new SPARQL resolution. The
                # hottest operator selects derived means via building metadata.
                moved = metadata.replace(
                    "ex:sensor_r2 a brick:Temperature_Sensor ;\n    brick:hasLocation ex:room_r ;",
                    "ex:sensor_r2 a brick:Temperature_Sensor ;\n    brick:hasLocation ex:room_s ;",
                )
                self.assertNotEqual(metadata, moved)
                repaired = wait(engine.activate("moved", build_plan(moved)))
                self.assertEqual(repaired.value(ROOM_R_MEAN, BUCKET), 20)
                self.assertEqual(repaired.value(ROOM_S_MEAN, BUCKET), 27)
                self.assertEqual(repaired.value(HOTTEST_ROOM, BUCKET), 27)
                self.assertIsNone(repaired.value(HIGH_TEMPERATURE_ALARM, BUCKET))
                self.assertEqual(pinned.value(HIGH_TEMPERATURE_ALARM, BUCKET), 30)

                corrected = wait(engine.ingest("test", "correction", [Mutation.put(SENSOR_R1, TIME, 40.0)]))
                self.assertEqual(corrected.value(HOTTEST_ROOM, BUCKET), 40)
                self.assertEqual(corrected.value(HIGH_TEMPERATURE_ALARM, BUCKET), 40)

                deleted = wait(engine.ingest("test", "delete", [Mutation.delete(SENSOR_R1, TIME)]))
                self.assertIsNone(deleted.value(ROOM_R_MEAN, BUCKET))
                self.assertEqual(deleted.value(HOTTEST_ROOM, BUCKET), 27)
                self.assertIsNone(deleted.value(HIGH_TEMPERATURE_ALARM, BUCKET))
                processor.stop()


if __name__ == "__main__":
    unittest.main()
