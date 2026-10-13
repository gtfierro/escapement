"""Exercise the live example's real SPARQL-selected DAG and Polars functions."""
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa

from examples.live.dag import (
    DIRECTORY, HIGH_TEMPERATURE_ALARM, HOTTEST_ROOM, ROOM_R_MEAN, ROOM_S_MEAN,
    build_plan,
)
from examples.live.generator import SENSOR_R1, SENSOR_R2, SENSOR_S1
from escapement.acquirium import AcquiriumProcessor

BUCKET = 20_000_000_000
TIME = BUCKET + 1_000_000_000


class LiveExampleTest(unittest.TestCase):
    def test_metadata_selected_derived_inputs_repair_and_alarm_retraction(self):
        metadata = (DIRECTORY / "metadata.ttl").read_text()
        original = build_plan(metadata)
        with tempfile.TemporaryDirectory() as directory:
            with AcquiriumProcessor(Path(directory) / "live.duckdb") as processor:
                deployment = processor.activate("original", original)
                processor.wait(deployment)
                batch = pa.table({
                    "ref_uri": [SENSOR_R1, SENSOR_R2, SENSOR_S1],
                    "ts": pa.array([TIME, TIME, TIME], type=pa.timestamp("ns", tz="UTC")),
                    "value": [20.0, 24.0, 30.0],
                    "value_kind": ["numeric", "numeric", "numeric"],
                })
                receipt = processor.ingest_arrow("test", "initial", batch)
                pinned = processor.wait(receipt)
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
                deployment = processor.activate("moved", build_plan(moved))
                repaired = processor.wait(deployment)
                self.assertEqual(repaired.value(ROOM_R_MEAN, BUCKET), 20)
                self.assertEqual(repaired.value(ROOM_S_MEAN, BUCKET), 27)
                self.assertEqual(repaired.value(HOTTEST_ROOM, BUCKET), 27)
                self.assertIsNone(repaired.value(HIGH_TEMPERATURE_ALARM, BUCKET))
                self.assertEqual(pinned.value(HIGH_TEMPERATURE_ALARM, BUCKET), 30)

                correction = pa.table({
                    "ref_uri": [SENSOR_R1],
                    "ts": pa.array([TIME], type=pa.timestamp("ns", tz="UTC")),
                    "value": [40.0], "value_kind": ["numeric"],
                })
                receipt = processor.ingest_arrow("test", "correction", correction)
                corrected = processor.wait(receipt)
                self.assertEqual(corrected.value(HOTTEST_ROOM, BUCKET), 40)
                self.assertEqual(corrected.value(HIGH_TEMPERATURE_ALARM, BUCKET), 40)

                receipt = processor.delete("test", "delete", ref_uri=SENSOR_R1, event_time_ns=TIME)
                deleted = processor.wait(receipt)
                self.assertIsNone(deleted.value(ROOM_R_MEAN, BUCKET))
                self.assertEqual(deleted.value(HOTTEST_ROOM, BUCKET), 27)
                self.assertIsNone(deleted.value(HIGH_TEMPERATURE_ALARM, BUCKET))


if __name__ == "__main__":
    unittest.main()
