"""Small integration cases for benchmark correctness and measurement boundaries."""
import csv
from contextlib import redirect_stdout
from dataclasses import replace
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from escapement import CapacityError, Engine

from benchmarks.config import Config, load
from benchmarks.metrics import correlate
from benchmarks.progress import Progress
from benchmarks.run import Collector, run


class BenchmarkTest(unittest.TestCase):
    def test_live_progress_uses_commit_time_and_invalidates_lost_reports(self):
        requests = [
            {"sequence": 10, "started_ns": 1_050_000_000, "rejected": False},
            {"sequence": 11, "started_ns": 1_100_000_000, "rejected": False},
            {"sequence": None, "started_ns": 1_150_000_000, "rejected": True},
        ]
        baseline = {"source_mutations": 7, "completed_epochs": 3, "reports_dropped": 0}
        status = {
            "stats": {"source_mutations": 11, "completed_epochs": 4, "reports_dropped": 0},
            "engine": {"pending_requests": 1},
            "last_report": {"timings": {"total_ms": 5.0}},
        }
        reports = [{"report": {"applied": 10}, "completed_ns": 1_250_000_000}]
        reporter = Progress(requests, baseline, 1_000_000_000)
        terminal = io.StringIO()
        with redirect_stdout(terminal):
            reporter(status, 2_000_000_000, reports)
            status["stats"]["reports_dropped"] = 1
            reporter(status, 3_000_000_000, reports)
        first, lost = terminal.getvalue().splitlines()
        self.assertIn("accepted=2 rejected=1 pending=1", first)
        self.assertIn("applied_rows/s(5s)=4.0 epochs=1", first)
        # An interval without a published epoch averages, rather than reading 0.
        self.assertIn("applied_rows/s(5s)=2.0 ", lost)
        # Printing happens 750 ms after commit; latency must still be 200 ms.
        self.assertIn("publication_p95_ms=200.00", first)
        self.assertIn("publication_p95_ms=invalid", lost)

    def test_short_run_progress_matches_final_summary_and_excludes_warmup(self):
        config = Config(shape="ingest", batches=3, warmup_batches=2,
                        batch_size=2, rate_hz=0)
        terminal = io.StringIO()
        with tempfile.TemporaryDirectory() as directory, redirect_stdout(terminal):
            result = run(config, Path(directory) / "progress", progress=True)
        self.assertEqual(result["status"], "ok", result["error"])
        final = terminal.getvalue().splitlines()[-1]
        self.assertTrue(final.startswith("[drained "))
        self.assertIn("accepted=3 rejected=0 pending=0", final)
        self.assertIn(f"epochs={result['runtime']['completed_epochs']}", final)
        self.assertIn(f"publication_p95_ms={result['publication_ms']['p95']:.2f}", final)

    def test_native_shapes_with_late_values_and_corrections_exclude_warmup(self):
        with tempfile.TemporaryDirectory() as directory:
            for shape in ("ingest", "fanout", "chain"):
                with self.subTest(shape=shape):
                    config = Config(shape=shape, streams=2, width=3, depth=3,
                                    batches=6, warmup_batches=2, batch_size=2,
                                    rate_hz=0, late_every=2, correction_every=3)
                    output = Path(directory) / shape
                    result = run(config, output, keep_database=shape == "ingest")
                    self.assertEqual(result["status"], "ok", result["error"])
                    self.assertTrue(result["correctness_passed"])
                    self.assertEqual(result["runtime"]["requests"], 6)
                    self.assertEqual(result["runtime"]["source_mutations"], 12)
                    self.assertEqual(result["publication_ms"]["count"], 6)
                    self.assertEqual(result["schedule_slip_ms"]["count"], 0)
                    self.assertEqual(result["completion_fraction"], 1)
                    self.assertEqual(result["final_engine"]["pending_requests"], 0)
                    with (output / "requests.csv").open() as handle:
                        rows = list(csv.DictReader(handle))
                    self.assertEqual(len(rows), 6)
                    for row in rows:
                        self.assertGreaterEqual(int(row["completed_ns"]), int(row["started_ns"]))
                    reports = [json.loads(line) for line in (output / "epochs.jsonl").read_text().splitlines()]
                    self.assertEqual(sum(item["report"]["requests"] for item in reports), 6)
                    if shape != "ingest":
                        self.assertFalse(list(output.glob("*.duckdb")))
                    if shape == "ingest":
                        with Engine(output / "state.duckdb") as engine:
                            self.assertEqual(engine.status()["pending_requests"], 0)
                        self.assertTrue(result["database_retained"])

    def test_python_chain_uses_same_oracle(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Config(shape="chain", backend="python", streams=1, depth=2,
                            batches=2, warmup_batches=0, batch_size=1, rate_hz=0)
            result = run(config, Path(directory) / "python")
            self.assertEqual(result["status"], "ok", result["error"])
            self.assertEqual(result["runtime"]["requests"], 2)
            if sys.platform == "win32":
                # Windows has no getrusage, so worker CPU is not measured.
                self.assertIsNone(result["resources"]["children_cpu_s"])
            else:
                self.assertGreater(result["resources"]["children_cpu_s"], 0)

    def test_burst_deadlines_remain_fixed_when_producer_falls_behind(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "burst"
            config = Config(shape="ingest", batches=5, warmup_batches=0, batch_size=1,
                            burst_batches=2, rate_hz=100.0)
            result = run(config, output)
            self.assertEqual(result["status"], "ok", result["error"])
            with (output / "requests.csv").open() as handle:
                requests = list(csv.DictReader(handle))
            deadlines = [int(row["scheduled_ns"]) for row in requests]
            offsets = [deadline - deadlines[0] for deadline in deadlines]
            self.assertEqual(offsets, [0, 0, 20_000_000, 20_000_000, 40_000_000])
            self.assertEqual(result["schedule_slip_ms"]["count"], 5)
            self.assertGreaterEqual(result["load_s"], config.batches / config.rate_hz)
            for row in requests:
                self.assertGreaterEqual(int(row["started_ns"]), int(row["scheduled_ns"]))

    def test_rejections_are_counted_and_excluded_from_expected_values(self):
        from benchmarks.run import submit

        def reject_one(engine, request_id, mutations):
            if request_id == "load-1":
                raise CapacityError("controlled overload")
            return submit(engine, request_id, mutations)

        with tempfile.TemporaryDirectory() as directory:
            config = Config(batches=3, warmup_batches=0, batch_size=1, streams=1, width=1, rate_hz=0)
            with patch("benchmarks.run.submit", reject_one):
                result = run(config, Path(directory) / "overload")
            self.assertEqual(result["status"], "ok", result["error"])
            self.assertEqual(result["accepted_batches"], 2)
            self.assertEqual(result["rejected_batches"], 1)
            self.assertEqual(result["publication_ms"]["count"], 2)
            self.assertEqual(result["runtime"]["source_mutations"], 2)

    def test_failure_writes_partial_results_and_cleans_database(self):
        temporary_class = tempfile.TemporaryDirectory
        temporary_paths = []

        def tracked_directory(*args, **kwargs):
            instance = temporary_class(*args, **kwargs)
            temporary_paths.append(Path(instance.name))
            return instance

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "failure"
            config = Config(shape="ingest", batches=1, warmup_batches=0, batch_size=1, rate_hz=0)
            with patch("benchmarks.run.verify", side_effect=AssertionError("bad final values")), \
                    patch("benchmarks.run.tempfile.TemporaryDirectory", side_effect=tracked_directory):
                result = run(config, output)
            self.assertEqual(result["status"], "failed")
            self.assertIn("bad final values", result["error"])
            self.assertFalse(result["correctness_passed"])
            self.assertEqual(json.loads((output / "summary.json").read_text()), result)
            self.assertTrue((output / "requests.csv").exists())
            self.assertEqual(len(temporary_paths), 1)
            self.assertFalse(temporary_paths[0].exists())
            with self.assertRaises(FileExistsError):
                run(config, output)

    def test_frontier_correlation_handles_receipt_return_race_and_report_loss(self):
        requests = [{"sequence": 9, "started_ns": 55, "returned_ns": 65},
                    {"sequence": 12, "started_ns": 70, "returned_ns": 75},
                    {"sequence": None}]
        reports = [{"report": {"applied": 10}, "completed_ns": 60},
                   {"report": {"applied": 12}, "completed_ns": 90}]
        correlate(requests, reports, reports_dropped=0)
        self.assertEqual([row["completed_ns"] for row in requests], [60, 90, None])
        correlate(requests, reports[1:], reports_dropped=1)
        self.assertEqual([row["completed_ns"] for row in requests], [None, None, None])

    def test_configuration_rejects_mistyped_or_unbounded_inputs(self):
        for override in ({"batch_size": 10_001}, {"workers": 0}, {"rate_hz": float("nan")},
                         {"batches": True}, {"shape": "tree"}, {"drain_timeout": 0}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                replace(Config(), **override).validate()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "load.toml"
            path.write_text('shape = "chain"\ndepth = 2\n')
            config = load(path, ["depth=3", "rate_hz=0"])
            self.assertEqual(config.depth, 3)
            self.assertEqual(config.rate_hz, 0)
            with self.assertRaises(ValueError):
                load(path, ["typo=2"])

    def test_wrapper_reports_use_shared_monotonic_clock(self):
        with tempfile.TemporaryDirectory() as directory:
            with Engine(Path(directory) / "state.duckdb") as engine:
                processor = engine.start(report_capacity=2)
                from benchmarks.load import Generator
                mutations, _ = Generator(Config(batch_size=1)).batch(0)
                before = processor.clock_ns()
                receipt = engine.ingest("test", "one", mutations)
                processor.read_after(receipt)
                # Wait for report accounting as well as snapshot publication.
                collector = Collector(processor, .001)
                collector.drain(5)
                after = processor.clock_ns()
                reports = collector.reports
                self.assertEqual(len(reports), 1)
                self.assertLessEqual(before, reports[0]["completed_ns"])
                self.assertLessEqual(reports[0]["completed_ns"], after)
                self.assertEqual(reports[0]["report"]["source_mutations"], 1)
                self.assertEqual(processor.status()["stats"]["requests"], 1)
                self.assertEqual(processor.take_reports(), [])
                processor.stop()


if __name__ == "__main__":
    unittest.main()
