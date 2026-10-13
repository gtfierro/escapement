"""Contract tests for the Acquirium bridge; no Ray/server dependency required."""
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

import polars as pl
import pyarrow as pa

from softsensor import (
    BusyError, ClosedError, Engine, ExecutionError, FixedBucket, Mutation,
    Operator, Plan, PythonFunction, Selection,
)
from softsensor.acquirium import AcquiriumProcessor, bindings_from_frame

SENSOR = "urn:acquirium#sensor-ref"
OUTPUT = "urn:acquirium#output-ref"
GROUP = "urn:equipment:tank"
BASE = 1_800_000_000_000_000_000
MINUTE = 60_000_000_000


def make_plan(bindings=None, id="P1", function=None):
    if bindings is None:
        bindings = pl.DataFrame({"stream": [SENSOR], "group": [GROUP], "role": ["temperature"]})
    resolved = bindings_from_frame(
        selection="temperatures", revision=id, frame=bindings, valid_from_ns=BASE,
    )
    return Plan(id=id, bindings=resolved, operators=[Operator(
        id="tank-mean", inputs=[Selection("temperatures", GROUP, "temperature")],
        outputs={"mean": OUTPUT}, window=FixedBucket(5 * MINUTE),
        function=function or {"kind": "mean", "port": "mean", "per_stream": False},
    )])


def batch(times, values, streams=None, kinds=None):
    return pa.table({
        "ref_uri": streams or [SENSOR] * len(times),
        "ts": pa.array(times, type=pa.timestamp("ns", tz="UTC")),
        "value": values,
        "value_kind": kinds or ["numeric"] * len(times),
    })


class AcquiriumTest(unittest.TestCase):
    def test_background_corrections_retry_metadata_retractions_queries_and_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "derived.duckdb"
            with AcquiriumProcessor(path, epoch_requests=1) as processor:
                deployment = processor.activate("deploy", make_plan())
                processor.wait(deployment)
                initial = batch([BASE + MINUTE, BASE + 2 * MINUTE], [20.0, 24.0])
                receipt = processor.ingest_arrow("gateway", "initial", initial)
                pinned = processor.wait(receipt)
                self.assertEqual(pinned.value(OUTPUT, BASE), 22)
                self.assertEqual(processor.ingest_arrow("gateway", "initial", initial), receipt)
                correction = processor.ingest_arrow("gateway", "correct", batch([BASE + MINUTE], [30.0]))
                processor.wait(correction)
                result = processor.timeseries(OUTPUT, start_ns=BASE, end_ns=BASE + 5 * MINUTE)
                self.assertEqual(result["value"].to_pylist(), [27])
                self.assertEqual(result.schema.field("ts").type, pa.timestamp("ns", tz="UTC"))
                self.assertEqual(processor.timeseries(OUTPUT, snapshot=pinned)["value"].to_pylist(), [22])
                inputs = lambda e: [row["reading"]["data"]["value"] for row in e["derivation"]["rows"]]
                self.assertEqual(inputs(processor.explain(OUTPUT, BASE)), [30, 24])
                explained = processor.explain(OUTPUT, BASE, epoch=pinned.epoch)
                self.assertEqual((explained["reading"]["data"]["value"], inputs(explained)), (22, [20, 24]))
                self.assertIsNone(processor.explain(SENSOR, BASE + MINUTE)["derivation"])
                self.assertIsNone(processor.explain(OUTPUT, BASE + MINUTE))
                # Past epochs stay queryable, and every version is kept.
                at_pin = processor.timeseries(OUTPUT, epoch=pinned.epoch)
                self.assertEqual(at_pin["value"].to_pylist(), [22])
                versions = processor.versions(OUTPUT).to_pydict()
                self.assertEqual(versions["value"], [22, 27])
                self.assertEqual(versions["until_epoch"], [versions["since_epoch"][1], None])
                with self.assertRaises(ValueError):
                    processor.timeseries(OUTPUT, epoch=1, snapshot=pinned)
                latest = processor.timeseries(SENSOR, limit=1, descending=True)
                self.assertEqual(latest["ts"].cast(pa.int64()).to_pylist(), [BASE + 2 * MINUTE])
                self.assertEqual(processor.status()["engine"]["pending_requests"], 0)
                changes = processor.changes()
                self.assertTrue(any(change["weight"] == -1 and change["row"]["key"]["stream"] == OUTPUT
                                    for change in changes))
                history = processor.epochs()
                self.assertEqual(history[0]["activated"]["plan"]["id"], "P1")
                self.assertTrue(all(run["operator"] == "tank-mean"
                                    for record in history[1:] for run in record["executions"]))
            with AcquiriumProcessor(path) as processor:
                self.assertEqual(processor.timeseries(OUTPUT)["value"].to_pylist(), [27])
                empty = pl.DataFrame(schema={"stream": pl.String, "group": pl.String, "role": pl.String})
                deployment = processor.activate("remove-membership", make_plan(empty, id="P2"))
                processor.wait(deployment)
                self.assertEqual(processor.timeseries(OUTPUT).num_rows, 0)
                self.assertEqual(processor.timeseries(SENSOR).num_rows, 2)
            with self.assertRaises(ClosedError):
                processor.snapshot()

    def test_normalized_manager_object_frame_and_duplicate_last_row_wins(self):
        with tempfile.TemporaryDirectory() as directory:
            with AcquiriumProcessor(Path(directory) / "data.duckdb") as processor:
                ts = datetime(2026, 4, 28, tzinfo=timezone.utc)
                frame = pl.DataFrame({
                    "ref_uri": [SENSOR, SENSOR], "ts": [ts, ts],
                    "value": ["20.0", 24.0], "value_kind": ["numeric", "numeric"],
                }, schema={"ref_uri": pl.String, "ts": pl.Datetime("us", "UTC"),
                           "value": pl.Object, "value_kind": pl.String})
                receipt = processor.ingest_frame("gateway", "duplicate", frame)
                processor.wait(receipt)
                self.assertEqual(processor.timeseries(SENSOR)["value"].to_pylist(), [24])
                # Retry normalization ignores superseded duplicates.
                self.assertEqual(processor.ingest_frame("gateway", "duplicate", frame.tail(1)), receipt)

    def test_validation_is_atomic_and_ns_precision_survives_deletion(self):
        with tempfile.TemporaryDirectory() as directory:
            with AcquiriumProcessor(Path(directory) / "data.duckdb") as processor:
                for invalid in [
                    batch([BASE, BASE + 1], [20.0, None]),
                    batch([BASE], [float("inf")]),
                    batch([BASE], [True]),
                    batch([BASE], ["hello"], kinds=["text"]),
                    batch([BASE], ["hello"]),
                    batch([BASE], [20.0], streams=[None]),
                    batch([None], [20.0]),
                    batch([BASE], [20.0]).drop(["value_kind"]),
                    pa.table({"ref_uri": [SENSOR], "ts": pa.array([BASE], type=pa.timestamp("ns")),
                              "value": [20.0], "value_kind": ["numeric"]}),
                ]:
                    with self.assertRaises(ValueError):
                        processor.ingest_arrow("gateway", "invalid", invalid)
                    self.assertEqual(processor.status()["engine"]["accepted"], 0)
                receipt = processor.ingest_arrow("gateway", "precise", batch([BASE + 7], [20.0]))
                pinned = processor.wait(receipt)
                self.assertEqual(processor.timeseries(SENSOR)["ts"].cast(pa.int64()).to_pylist(), [BASE + 7])
                deleted = processor.delete("gateway", "delete", ref_uri=SENSOR, event_time_ns=BASE + 7)
                processor.wait(deleted)
                self.assertEqual(processor.timeseries(SENSOR).num_rows, 0)
                self.assertEqual(pinned.value(SENSOR, BASE + 7), 20)
                # Checked datetime conversion must reject overflow, not wrap.
                far = pa.table({"ref_uri": [SENSOR], "ts": pa.array([datetime(2500, 1, 1, tzinfo=timezone.utc)],
                               type=pa.timestamp("us", tz="UTC")), "value": [20.0], "value_kind": ["numeric"]})
                with self.assertRaises(pa.ArrowInvalid):
                    processor.ingest_arrow("gateway", "overflow", far)

    def test_close_drains_and_background_open_replays_pending_work(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "data.duckdb"
            with Engine(path) as engine:
                receipt = engine.ingest("gateway", "pending", [Mutation.put(SENSOR, BASE, 20)])
            processor = AcquiriumProcessor(path, epoch_requests=1)
            self.assertEqual(processor.wait(receipt).value(SENSOR, BASE), 20)
            processor.ingest_arrow("gateway", "second", batch([BASE + 1], [24.0]))
            processor.close()
            processor.close()
            with Engine(path) as reopened:
                self.assertEqual(reopened.status()["pending_requests"], 0)
                self.assertEqual(len(reopened.snapshot().query(SENSOR)), 2)

    def test_operator_failure_surfaces_and_pending_prefix_survives_shutdown(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "data.duckdb"
            module = Path(directory) / "transform.py"
            good_code = '''import polars as pl
def mean(frame, context):
    return {"mean": pl.DataFrame({"event_time_ns": [context["group"]],
        "sample_key": [0], "value": [float(frame["value"].mean())], "quality": [0]},
        schema={"event_time_ns": pl.Int64, "sample_key": pl.Int64,
                "value": pl.Float64, "quality": pl.UInt32})}
'''
            module.write_text(good_code)
            function = PythonFunction.from_file(module, "mean")
            module.write_text("raise RuntimeError('artifact replaced')")
            processor = AcquiriumProcessor(path)
            processor.activate("deploy", make_plan(function=function))
            receipt = processor.ingest_arrow("gateway", "initial", batch([BASE + MINUTE], [20.0]))
            with self.assertRaises(ExecutionError):
                processor.wait(receipt)
            self.assertIsNotNone(processor.status()["error"])
            with self.assertRaises(ExecutionError):
                processor.close()
            # Failed draining still releases database ownership.
            with AcquiriumProcessor(path) as reopened:
                with self.assertRaises(ExecutionError):
                    reopened.wait(receipt)
                module.write_text(good_code)
                reopened.retry()
                snapshot = reopened.wait(receipt)
                self.assertEqual(snapshot.value(OUTPUT, BASE), 20)

    def test_native_driver_ownership_and_explicit_retry(self):
        with Engine(":memory:") as engine:
            driver = engine.start()
            with self.assertRaises(BusyError):
                engine.start()
            receipt = engine.ingest("gateway", "one", [Mutation.put(SENSOR, BASE, 20)])
            driver.wake()
            self.assertEqual(driver.read_after(receipt).value(SENSOR, BASE), 20)
            driver.stop()
            self.assertFalse(driver.status()["running"])
            self.assertEqual(driver.status()["report_capacity"], 0)
            self.assertEqual(driver.status()["stats"]["requests"], 1)
            self.assertEqual(driver.status()["stats"]["reports_dropped"], 0)
            self.assertEqual(driver.take_reports(), [])
            with self.assertRaises(ValueError):
                driver.retry()

    def test_empty_bindings_and_explicit_membership_time_bounds(self):
        bindings = pl.DataFrame({"stream": [SENSOR], "group": [GROUP], "role": ["temperature"],
                                 "unit": ["urn:unit:degC"]})
        resolved = bindings_from_frame(selection="temperature", revision="G1", frame=bindings,
                                       valid_from_ns=BASE, valid_to_ns=BASE + MINUTE,
                                       context_columns=["unit"])
        self.assertEqual(resolved["selections"], {"temperature": "G1"})
        self.assertEqual(resolved["memberships"][0]["context"], {"unit": "urn:unit:degC"})
        self.assertEqual(resolved["memberships"][0]["valid_to"], BASE + MINUTE)
        with self.assertRaises(ValueError):
            bindings_from_frame(selection="temperature", revision="G2", frame=bindings,
                                valid_from_ns=BASE, valid_to_ns=BASE)


if __name__ == "__main__":
    unittest.main()
