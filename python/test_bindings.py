"""Run after `uv sync`: python -m unittest discover -s python -p test_bindings.py."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import tempfile
import threading
import time
import unittest

from escapement import (
    Cached, CapacityError, ClosedError, Engine, FixedBucket, Mutation, Native, Operator, PendingError,
    Input, Plan, Pointwise, PythonFunction, Receipt, RetryConflictError, Rolling, ValidationError,
    artifact_digest,
)

ROOT = Path(__file__).resolve().parents[1]


def plan(python=False):
    # Room R's sensors, as an integrator's metadata query would list them.
    inputs = [Input(f"urn:example:{sensor}", "temperature", valid_from=0) for sensor in ("A", "B")]
    function = (PythonFunction.from_file(ROOT / "python/transforms.py", "room_mean")
                if python else {"kind": "mean", "port": "mean", "per_stream": True})
    return Plan("P1", [Operator(
        id="mean", inputs=inputs,
        outputs={"mean": "urn:mean"}, window=FixedBucket(300), function=function,
    )])


class BindingsTest(unittest.TestCase):
    def test_cached_model_cutover_uses_measurement_time_after_reopen(self):
        minute = 60_000_000_000
        noon = 12 * 60 * minute
        train, weights, feature, score = ("urn:cutover:" + s for s in
                                          ("training", "weights", "feature", "score"))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = root / "model.py"
            artifact.write_text("""from pathlib import Path
import time
from escapement import emit

def fit(frame, ctx):
    if ctx["window_ns"] == ctx["parameters"]["cutover"]:
        # Test barrier: let the foreground publish a reading during the refit.
        gate = Path(ctx["parameters"]["gate"])
        (gate / "entered").touch()
        deadline = time.monotonic() + 10
        while not (gate / "release").exists():
            if time.monotonic() > deadline:
                raise TimeoutError("refit was never released")
            time.sleep(0.01)
    return {"out": emit(ctx, frame["value"].mean())}

def predict(frame, ctx):
    rows = dict(zip(frame["role"], frame["value"]))
    value = rows["x"] * rows["model"] if "x" in rows and "model" in rows else None
    return {"out": emit(ctx, value)}
""")
            # Each training cohort is keyed by the model's effective time.
            plan = Plan("cutover", [
                Operator("trainer", [Input(train, "training")], {"out": weights},
                         Pointwise(), PythonFunction.from_file(artifact, "fit"),
                         parameters={"gate": str(root), "cutover": noon}, cached=Cached(1)),
                Operator("scorer", [Input(feature, "x"), Input(weights, "model")],
                         {"out": score}, Pointwise(), PythonFunction.from_file(artifact, "predict"),
                         as_of={"model": 24 * 60 * minute}),
            ])
            database = root / "model.duckdb"
            with Engine(database) as engine:
                engine.activate("deploy", plan)
                engine.ingest("train", "v1", [Mutation.put(train, noon - 60 * minute, 2)])
                engine.step()
                self.assertIsNotNone(engine.refresh_once())
                engine.step()
                engine.ingest("train", "v2", [Mutation.put(train, noon, 3)])
                engine.step()

                with ThreadPoolExecutor(max_workers=1) as pool:
                    refit = pool.submit(engine.refresh_once)
                    try:
                        deadline = time.monotonic() + 10
                        while not (root / "entered").exists():
                            self.assertFalse(refit.done(), "refit ended before reaching barrier")
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.01)
                        engine.ingest("sensor", "live", [Mutation.put(feature, noon - minute, 5),
                                                         Mutation.put(feature, noon, 5)])
                        engine.step()
                        pinned = engine.snapshot()
                        self.assertEqual(pinned.value(score, noon), 10)
                    finally:
                        (root / "release").touch()
                    self.assertIsNotNone(refit.result(timeout=10))
                self.assertIsNone(engine.snapshot().value(weights, noon))
                engine.step()
                current = engine.snapshot()
                self.assertEqual(current.value(weights, noon), 3)
                self.assertEqual(current.value(score, noon - minute), 10)
                self.assertEqual(current.value(score, noon), 15)
                self.assertIsNone(pinned.value(weights, noon))
                self.assertEqual(pinned.value(score, noon), 10)

            with Engine(database) as engine:
                engine.ingest("sensor", "late", [Mutation.put(feature, noon - minute, 7),
                                                 Mutation.put(feature, noon + minute, 7)])
                engine.step()
                current = engine.snapshot()
                self.assertEqual(current.value(score, noon - minute), 14)
                self.assertEqual(current.value(score, noon + minute), 21)

    def test_seal_keeps_historical_queries_across_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sealed.duckdb"
            stream = "urn:sensor:sealed"
            with Engine(path) as engine:
                engine.ingest("source", "initial", [Mutation.put(stream, 10, 20)])
                engine.step()
                self.assertEqual(engine.seal(), 1)
                engine.ingest("source", "correction", [Mutation.put(stream, 10, 30)])
                engine.step()
            with Engine(path) as engine:
                self.assertEqual([row.value for row in engine.query(stream, epoch=1)], [20])
                self.assertEqual([row.value for row in engine.query(stream)], [30])
                self.assertEqual(engine.seal(), 2)

    def test_historical_plans_survive_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plans.duckdb"
            with Engine(path) as engine:
                self.assertIsNone(engine.plan_at(0))
                engine.activate("first", plan())
                engine.step()
                first = engine.snapshot().epoch
                expected = engine.snapshot().plan
                engine.ingest("source", "data", [Mutation.put("urn:example:A", 0, 1)])
                engine.step()
                data_epoch = engine.snapshot().epoch
                engine.activate("empty", Plan("empty", []))
                engine.step()
                latest = engine.snapshot().epoch
                self.assertEqual(engine.plan_at(first), expected)
                self.assertEqual(engine.plan_at(data_epoch), expected)
                self.assertEqual(engine.plan_at(latest)["id"], "empty")
                with self.assertRaises(ValidationError):
                    engine.plan_at(latest + 1)
            with Engine(path) as engine:
                self.assertEqual(engine.plan_at(first), expected)
                self.assertEqual(engine.plan_at(data_epoch), expected)
                self.assertIsNone(engine.plan_at(0))
                self.assertEqual(engine.plan_at(latest)["id"], "empty")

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

    def test_ingest_many_returns_a_receipt_or_exception_for_each_request(self):
        with tempfile.TemporaryDirectory() as directory, Engine(Path(directory) / "s.duckdb") as engine:
            x = [Mutation.put("urn:sensor:x", 10, 20)]
            results = engine.ingest_many("source", [
                ("one", x), ("one", x), ("one", []),
                ("bad", [Mutation.put("urn:sensor:x", 11, float("nan"))]),
                ("two", [Mutation.put("urn:sensor:y", 10, 30)]),
            ])
            self.assertEqual(results[:2], [Receipt(1), Receipt(1)])
            self.assertIsInstance(results[2], RetryConflictError)
            self.assertIsInstance(results[3], ValidationError)
            self.assertEqual(results[4], Receipt(2))
            status = engine.status()
            self.assertEqual((status["admission_commits"], status["admitted_requests"]), (1, 2))
            engine.step()
            self.assertEqual(engine.snapshot().value("urn:sensor:y", 10), 30)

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
                execution, = report["executions"]
                self.assertEqual((execution["operator"], execution["groups"]), ("mean", 1))
                # The same epoch's durable provenance: the activation and the run.
                record, = engine.epochs()
                self.assertEqual(record["activated"]["plan"]["id"], "P1")
                self.assertEqual(record["executions"], [execution])
                self.assertEqual(engine.epochs(epoch=record["epoch"]), [])
                # A stored sequence finds its epoch, and can be waited on again.
                self.assertEqual(engine.epochs_of([receipt.sequence, receipt.sequence + 1]), [record["epoch"], None])
                self.assertEqual(engine.read_after(Receipt(receipt.sequence)).epoch, record["epoch"])
                corrected = engine.ingest("source", "correct", [Mutation.put("urn:example:B", 63, 20)])
                engine.step()
                self.assertEqual(engine.read_after(corrected).value("urn:mean", 0), 21)
                self.assertEqual(pinned.value("urn:mean", 0), 26)
                # One range clears A; a point delete removes B's only reading.
                engine.ingest("source", "clear", [
                    Mutation.delete_range("urn:example:A", start=61, end=63),
                    Mutation.delete("urn:example:B", 63),
                ])
                engine.step()
                self.assertEqual(engine.snapshot().readings("urn:example:A"), [])
                self.assertEqual(engine.snapshot().readings("urn:mean"), [])
                self.assertTrue(any(change["weight"] == -1 and change["row"]["key"]["stream"] == "urn:mean"
                                    for change in engine.changes()))

    def test_rolling_python_function_repairs_overlapping_windows(self):
        with tempfile.TemporaryDirectory() as directory:
            function = PythonFunction.from_file(ROOT / "python/transforms.py", "building_sum")
            p = Plan("rolling", [Operator(
                id="trailing-sum", inputs=[Input("urn:example:A", "x")],
                outputs={"total": "urn:trailing"}, function=function,
                window=Rolling(lookback_ns=3, step_ns=1),
            )])
            with Engine(Path(directory) / "sensors.duckdb") as engine:
                engine.activate("deploy", p)
                engine.ingest("source", "initial",
                              [Mutation.put("urn:example:A", t, t) for t in range(10)])
                engine.step()
                snapshot = engine.snapshot()
                # The group at 5 reads [2, 5]; the last reading at 9 is still read at 12.
                self.assertEqual(snapshot.value("urn:trailing", 5), 2 + 3 + 4 + 5)
                self.assertEqual(snapshot.value("urn:trailing", 12), 9)
                self.assertIsNone(snapshot.value("urn:trailing", 13))
                engine.ingest("source", "correct", [Mutation.put("urn:example:A", 4, 40)])
                report = engine.step()
                execution, = report["executions"]
                self.assertEqual(execution["groups"], 4)  # groups 4 through 7
                self.assertEqual(engine.snapshot().value("urn:trailing", 5), 2 + 3 + 40 + 5)
                self.assertEqual(engine.snapshot().value("urn:trailing", 8), 5 + 6 + 7 + 8)
            with self.assertRaises(ValidationError):
                with Engine(Path(directory) / "bad.duckdb") as engine:
                    engine.activate("bad", Plan("bad", [Operator(
                        id="bad", inputs=[Input("urn:example:A", "x")],
                        outputs={"total": "urn:bad"}, function=function,
                        window=Rolling(lookback_ns=3, step_ns=0),
                    )]))

    def test_native_builtins_over_a_rolling_window(self):
        functions = {"max": Native.max("out"), "min": Native.min("out"),
                     "count": Native.count("out"), "sum": Native.sum("out")}
        self.assertEqual(Native.threshold("out", 3).to_dict(),
                         {"kind": "threshold", "port": "out", "above": 3})
        self.assertEqual(Native.mean("out").to_dict(),
                         {"kind": "mean", "port": "out", "per_stream": False})
        p = Plan("builtins", [Operator(
            id=name, inputs=[Input("urn:example:A", "x")], outputs={"out": f"urn:{name}"},
            function=function, window=Rolling(lookback_ns=3, step_ns=1),
        ) for name, function in functions.items()])
        with Engine(":memory:") as engine:
            engine.activate("deploy", p)
            engine.ingest("source", "initial",
                          [Mutation.put("urn:example:A", t, (-1) ** t * t) for t in range(10)])
            engine.step()
            snapshot = engine.snapshot()
            # The window at 5 reads 2, -3, 4, -5.
            self.assertEqual(snapshot.value("urn:max", 5), 4)
            self.assertEqual(snapshot.value("urn:min", 5), -5)
            self.assertEqual(snapshot.value("urn:count", 5), 4)
            self.assertEqual(snapshot.value("urn:sum", 5), -2)
            self.assertEqual(snapshot.value("urn:count", 12), 1)
            self.assertIsNone(snapshot.value("urn:count", 13))

    def test_sequential_natives_build_on_earlier_windows(self):
        self.assertEqual(
            Native.integral("out", per_ns=60, reset=FixedBucket(600), max_gap_ns=300).to_dict(),
            {"kind": "integral", "port": "out", "per_ns": 60,
             "reset": {"width_ns": 600, "origin_ns": 0}, "max_gap_ns": 300})
        self.assertEqual(Native.cumulative_sum("out").to_dict(),
                         {"kind": "cumulative_sum", "port": "out"})
        flow = [Input("urn:example:flow", "flow")]
        p = Plan("totals", [
            Operator(id="count", inputs=flow, outputs={"out": "urn:count"},
                     window=FixedBucket(10), function=Native.cumulative_sum("out")),
            Operator(id="volume", inputs=flow, outputs={"out": "urn:volume"},
                     window=Pointwise(), function=Native.integral("out", per_ns=1)),
        ])
        with Engine(":memory:") as engine:
            engine.activate("deploy", p)
            engine.ingest("meter", "readings", [
                Mutation.put("urn:example:flow", t, 2.0) for t in (0, 5, 10, 20)])
            engine.step()
            snapshot = engine.snapshot()
            self.assertEqual(snapshot.value("urn:count", 20), 8.0)
            self.assertEqual(snapshot.value("urn:volume", 20), 40.0)
            # A late reading raises every later total.
            engine.ingest("meter", "late", [Mutation.put("urn:example:flow", 15, 4.0)])
            engine.step()
            snapshot = engine.snapshot()
            self.assertEqual(snapshot.value("urn:count", 10), 10.0)
            self.assertEqual(snapshot.value("urn:count", 20), 12.0)
            self.assertEqual(snapshot.value("urn:volume", 20), 50.0)

    def test_sequential_python_functions_carry_their_outputs_forward(self):
        transforms = ROOT / "python/transforms.py"
        self.assertEqual(
            PythonFunction.from_file(transforms, "ewma", sequential=True).to_dict()["sequential"], True)
        self.assertNotIn("sequential", PythonFunction.from_file(transforms, "ewma").to_dict())
        flow = [Input("urn:example:flow", "flow")]
        fit = [Input("urn:example:x", "x"), Input("urn:example:y", "y")]

        def python(entrypoint):
            return PythonFunction.from_file(transforms, entrypoint, sequential=True)

        p = Plan("stateful", [
            Operator(id="native-total", inputs=flow, outputs={"out": "urn:native-total"},
                     window=Pointwise(), function=Native.cumulative_sum("out", reset=FixedBucket(10))),
            Operator(id="python-total", inputs=flow, outputs={"total": "urn:python-total"},
                     window=Pointwise(), function=python("running_total"),
                     parameters={"reset_ns": 10}),
            Operator(id="smoothed", inputs=flow, outputs={"smoothed": "urn:smoothed"},
                     window=Pointwise(), function=python("ewma"), parameters={"tau_ns": 2}),
            Operator(id="fit", inputs=fit, window=Pointwise(), function=python("line_fit"),
                     outputs={"slope": "urn:slope", "intercept": "urn:intercept",
                              "state": "urn:fit-state"}),
        ])

        def series(snapshot, stream):
            return [(r.event_time_ns, r.value) for r in snapshot.readings(stream)]

        with Engine(":memory:") as engine:
            engine.activate("deploy", p)
            engine.ingest("meter", "readings", [
                Mutation.put("urn:example:flow", t, float(t % 3)) for t in range(25)]
                + [Mutation.put("urn:example:x", t, float(t)) for t in range(10)]
                + [Mutation.put("urn:example:y", t, 2.0 * t + 1) for t in range(10)])
            engine.step()
            snapshot = engine.snapshot()
            self.assertEqual(series(snapshot, "urn:python-total"),
                             series(snapshot, "urn:native-total"))
            self.assertEqual(snapshot.value("urn:python-total", 9), 9.0)
            self.assertAlmostEqual(snapshot.value("urn:slope", 9), 2.0, places=3)
            self.assertAlmostEqual(snapshot.value("urn:intercept", 9), 1.0, places=3)
            self.assertIsInstance(snapshot.value("urn:fit-state", 9), str)
            # A late reading repairs the rest of its reset period, and the
            # smoothed value from there to the end.
            before = series(snapshot, "urn:smoothed")
            engine.ingest("meter", "late", [Mutation.put("urn:example:flow", 12, 100.0)])
            report = engine.step()
            snapshot = engine.snapshot()
            groups = {e["operator"]: e["groups"] for e in report["executions"]}
            self.assertEqual(groups["python-total"], groups["native-total"])
            self.assertEqual(groups["python-total"], 9)  # 12 through 20, which is unchanged
            self.assertEqual(series(snapshot, "urn:python-total"),
                             series(snapshot, "urn:native-total"))
            after = series(snapshot, "urn:smoothed")
            self.assertEqual(after[:12], before[:12])
            self.assertTrue(all(a[1] > b[1] for a, b in zip(after[12:], before[12:])))
            explained = engine.explain("urn:python-total", 13)
            self.assertEqual(explained["derivation"]["previous"]["group"], 12)

        with self.assertRaises(ValidationError):
            with Engine(":memory:") as engine:
                engine.activate("bad", Plan("bad", [Operator(
                    id="both", inputs=flow, outputs={"total": "urn:total"}, window=Pointwise(),
                    function=PythonFunction.from_file(transforms, "running_total",
                                                      batch=True, sequential=True))]))

    def test_sequential_python_runs_match_native_totals_through_random_corrections(self):
        # The worker evaluates runs of windows in one call; its results and the
        # windows it evaluates must match the native function's, one at a time.
        transforms = ROOT / "python/transforms.py"
        flow = [Input("urn:example:flow", "flow")]
        operators = []
        for reset in (None, 50):
            suffix = "" if reset is None else "-reset"
            native = Native.cumulative_sum("out", reset=None if reset is None else FixedBucket(reset))
            operators += [
                Operator(id=f"native{suffix}", inputs=flow, outputs={"out": f"urn:native{suffix}"},
                         window=Pointwise(), function=native),
                Operator(id=f"python{suffix}", inputs=flow, outputs={"total": f"urn:python{suffix}"},
                         window=Pointwise(),
                         function=PythonFunction.from_file(transforms, "running_total", sequential=True),
                         parameters={} if reset is None else {"reset_ns": reset}),
            ]
        random, source = 3, {}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "runs.duckdb"
            engine = Engine(path)
            engine.activate("deploy", Plan("runs", operators))
            engine.ingest("meter", "initial",
                          [Mutation.put("urn:example:flow", t, 1.0) for t in range(0, 600, 2)])
            report = engine.step()
            for round in range(30):
                mutations = []
                for _ in range(3):
                    random = (random * 6364136223846793005 + 1442695040888963407) % 2**64
                    time = (random >> 33) % 600
                    if (random >> 20) % 4 == 0:
                        mutations.append(Mutation.delete("urn:example:flow", time))
                    else:
                        mutations.append(Mutation.put("urn:example:flow", time, float(random % 7)))
                engine.ingest("meter", f"round-{round}", mutations)
                report = engine.step()
                groups = {e["operator"]: e["groups"] for e in report["executions"]}
                snapshot = engine.snapshot()
                for suffix in ("", "-reset"):
                    self.assertEqual(groups.get(f"python{suffix}"), groups.get(f"native{suffix}"))
                    self.assertEqual(
                        [(r.event_time_ns, r.value) for r in snapshot.readings(f"urn:python{suffix}")],
                        [(r.event_time_ns, r.value) for r in snapshot.readings(f"urn:native{suffix}")])
                if round == 15:
                    engine.close()
                    engine = Engine(path)
            engine.close()

    def test_as_of_roles_read_the_latest_reading_within_their_age(self):
        function = PythonFunction.from_file(ROOT / "python/transforms.py", "calibrated")
        operator = Operator(
            id="calibrated", outputs={"calibrated": "urn:calibrated"}, window=Pointwise(),
            inputs=[Input("urn:example:raw", "reading"), Input("urn:example:gain", "gain")],
            function=function, as_of={"gain": 3})
        self.assertEqual(operator.to_dict()["as_of"], {"gain": {"max_age_ns": 3}})
        with Engine(":memory:") as engine:
            engine.activate("deploy", Plan("calibration", [operator]))
            engine.ingest("meter", "readings",
                          [Mutation.put("urn:example:raw", t, 1.0) for t in range(10)]
                          + [Mutation.put("urn:example:gain", 0, 2.0),
                             Mutation.put("urn:example:gain", 5, 3.0)])
            engine.step()
            values = lambda: {r.event_time_ns: r.value
                              for r in engine.snapshot().readings("urn:calibrated")}
            # Readings more than three after a gain have none.
            self.assertEqual(values(), {0: 2.0, 1: 2.0, 2: 2.0, 3: 2.0,
                                        5: 3.0, 6: 3.0, 7: 3.0, 8: 3.0})
            # A late gain repairs only the readings before the next one.
            engine.ingest("meter", "late", [Mutation.put("urn:example:gain", 4, 10.0)])
            execution, = engine.step()["executions"]
            self.assertEqual(execution["groups"], 1)
            self.assertEqual(values()[4], 10.0)
            rows = engine.explain("urn:calibrated", 2)["derivation"]["rows"]
            self.assertEqual([r["reading"]["key"]["time"] for r in rows if r["role"] == "gain"], [0])
        with self.assertRaises(ValidationError):
            with Engine(":memory:") as engine:
                engine.activate("bad", Plan("bad", [Operator(
                    id="native", inputs=operator.inputs, outputs={"out": "urn:out"},
                    window=Pointwise(), function=Native.sum("out"), as_of={"gain": 3})]))

    def test_text_readings_round_trip_and_natives_skip_them(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sensors.duckdb"
            p = Plan("count", [Operator(
                id="count", inputs=[Input("urn:example:A", "x")], outputs={"out": "urn:count"},
                function=Native.count("out"), window=FixedBucket(10),
            )])
            with Engine(path) as engine:
                engine.activate("deploy", p)
                engine.ingest("source", "mixed", [
                    Mutation.put("urn:example:A", 1, 20.5), Mutation.put("urn:example:A", 2, "Bad"),
                ])
                engine.step()
                snapshot = engine.snapshot()
                self.assertEqual(snapshot.value("urn:example:A", 2), "Bad")
                self.assertEqual(snapshot.value("urn:count", 0), 1)
                self.assertEqual([row.value for row in engine.query("urn:example:A")], [20.5, "Bad"])
                self.assertEqual(snapshot.stats("urn:example:A"),
                                 {"count": 2, "first_ns": 1, "last_ns": 2})
                self.assertIsNone(snapshot.stats("urn:missing"))
                change = next(c for c in engine.changes() if c["row"]["key"]["time"] == 2)
                self.assertEqual(change["row"]["data"]["value"], "Bad")
            with Engine(path) as reopened:
                self.assertEqual(reopened.snapshot().value("urn:example:A", 2), "Bad")
                version, = reopened.versions("urn:example:A", start=2)
                self.assertEqual(version.value, "Bad")

    def test_arrow_queries_return_record_batches(self):
        import pyarrow as pa
        with Engine(":memory:") as engine:
            engine.ingest("source", "initial", [
                Mutation.put("urn:example:A", 1, 20.5),
                Mutation.put("urn:example:A", 2, "Bad", quality=3),
                Mutation.put("urn:example:A", 3, 22.0),
            ])
            engine.step()
            engine.ingest("source", "correct", [Mutation.put("urn:example:A", 1, 21.0)])
            engine.step()
            batch = engine.snapshot().query_arrow("urn:example:A")
            self.assertIsInstance(batch, pa.RecordBatch)
            self.assertEqual(batch.schema, pa.schema([
                pa.field("event_time_ns", pa.int64(), nullable=False),
                pa.field("sample_key", pa.int64(), nullable=False),
                pa.field("value", pa.float64()),
                pa.field("text", pa.string()),
                pa.field("quality", pa.uint32(), nullable=False),
            ]))
            self.assertEqual(batch.to_pydict(), {
                "event_time_ns": [1, 2, 3], "sample_key": [0, 0, 0],
                "value": [21.0, None, 22.0], "text": [None, "Bad", None], "quality": [0, 3, 0],
            })
            latest = engine.snapshot().query_arrow("urn:example:A", start=2, limit=1, descending=True)
            self.assertEqual(latest.column("event_time_ns").to_pylist(), [3])
            historical = engine.query_arrow("urn:example:A", epoch=1, end=2)
            self.assertEqual(historical.column("value").to_pylist(), [20.5])
            self.assertEqual(engine.snapshot().query_arrow("urn:missing").num_rows, 0)
            with self.assertRaises(ValidationError):
                engine.query_arrow("urn:example:A", epoch=5)

    def test_preview_reports_a_rebuild_without_accepting_it(self):
        with Engine(":memory:") as engine:
            engine.activate("deploy", plan())
            engine.ingest("source", "initial", [Mutation.put("urn:example:A", 10, 20)])
            engine.step()
            redefined = plan()
            redefined = Plan("P2", [Operator(
                id="mean", version="2", inputs=redefined.operators[0].inputs,
                outputs={"mean": "urn:mean"}, window=FixedBucket(60), function=Native.mean("mean"),
            )])
            preview = engine.preview(redefined)
            self.assertEqual(preview["operators"], [{
                "id": "mean", "change": "redefined", "groups": 1, "input_rows": 1,
                "cleared_rows": 1, "downstream": False,
            }])
            self.assertEqual((preview["plan_id"], preview["removed"], preview["within_limits"]),
                             ("P2", [], True))
            self.assertEqual(engine.status()["accepted"], 2)
            with self.assertRaises(ValidationError):
                engine.preview(Plan("P1", redefined.operators))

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


if __name__ == "__main__":
    unittest.main()
