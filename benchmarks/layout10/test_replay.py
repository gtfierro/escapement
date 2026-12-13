"""Independent replay checks on a tiny synthetic archive and request trace."""

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from threading import Event
import json
import unittest

import duckdb
import pyarrow as pa

from evidence import Evidence, Requests, check_status, distribution, summarize
from inputs import Digests, archive_reader, archive_windows, rows, source_names, synthetic
from replay import options


def digest(*batches):
    """Compute a summary using arbitrary input batch boundaries."""
    result = Digests()
    for batch in batches:
        result.add(batch)
    return result.finish()


class Inputs(unittest.TestCase):
    """Compare generated and exported source data across physical encodings."""

    def test_golden(self):
        """Lock seed, fixture density and both payload representations."""
        batches = [batch for _, _, shard in synthetic(13) for batch in shard]
        self.assertEqual(sum(b.num_rows for b in batches), 5129)
        self.assertEqual(digest(batches[0]), {
            "fixture/dense": [4096, "958b456bc8b7883bb582ff931a3af7e0084b5e483b0dc0d737a8e340c1a22ae6"],
            "fixture/sparse": [3, "5b4120026c7df33edec6fd5155aa212a78c29598adc367505d5c9283ee77a4df"],
        })

    def test_stream_boundaries(self):
        """Dictionary streams, UTC timestamps, offsets and signed zero normalize."""
        batch = rows(["a", "a", "a", "a", "b"], [-1, 0, 1, 2, 4],
                     [-0.0, None, 3.5, None, None], [None, "", None, "☃", "b"])
        actual = pa.record_batch({
            "stream": batch.column("stream").dictionary_encode(),
            "time": batch.column("time").cast(pa.timestamp("ns", "UTC")),
            "number": pa.array([0.0, None, 3.5, None, None]),
            "text": batch.column("text"),
        })
        self.assertEqual(digest(batch), digest(actual[:1], actual[1:3], actual[3:]))
        self.assertNotEqual(digest(rows(["a"], [0], [0])),
                            digest(rows(["a"], [0], [None], [""])))
        self.assertNotEqual(digest(rows(["a", "a"], [0, 1], [None, None], ["ab", "c"])),
                            digest(rows(["a", "a"], [0, 1], [None, None], ["a", "bc"])))

    def test_bad_keys_and_masks(self):
        """A repeated key, invalid payload or nonfinite value invalidates evidence."""
        for bad in [rows(["a"], [0], [None]), rows(["a"], [1], [0.0], ["txt"]),
                    rows(["a"], [1], [float("inf")]), rows(["a", "a"], [2, 1], [1, 2])]:
            with self.assertRaises(ValueError):
                digest(bad)
        batch = rows(["x"], [0], [1])
        with self.assertRaises(ValueError):
            digest(batch, batch)

    def test_archive(self):
        """Read legacy rows in key order, skipping derived rows and refusing edits."""
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "quoted'file.duckdb"
            with duckdb.connect(str(path)) as db:
                db.execute("CREATE TABLE streams(id INTEGER, name VARCHAR, kind VARCHAR)")
                db.execute("INSERT INTO streams VALUES (19, 'source', 'source'), (1, 'old', 'derived')")
                db.execute("CREATE TABLE readings(stream INT, event_time BIGINT, value DOUBLE, text VARCHAR)")
                db.execute("INSERT INTO readings VALUES (19,4,NULL,'hi'),(1,4,9,NULL),(19,-5,1,NULL)")
            before = path.read_bytes()
            with archive_reader(path, Path(tmp) / "spill") as db:
                mapped = source_names(db)
                self.assertEqual(mapped, {19: "source"})
                result = [b for _, _, shard in archive_windows(db, mapped) for b in shard]
                self.assertEqual(digest(*result),
                                 digest(rows(["source"] * 2, [-5, 4], [1, None], [None, "hi"])))
                with self.assertRaises(duckdb.Error):
                    db.execute("DELETE FROM legacy.readings")
            self.assertEqual(path.read_bytes(), before)

    def test_settings(self):
        """Use the same inputs with independent width, seal age and memory limits."""
        args = SimpleNamespace(profile="small", policy="hybrid", width_days=28,
                               groups=4, seal_days=0)
        small = options(args)
        self.assertEqual(small["partition_interval"], 28 * 86400)
        self.assertEqual(small["seal_after"], 0)
        self.assertNotIn("max_request_bytes", small)
        args.profile = "full"
        args.policy = "native"
        full = options(args)
        self.assertIsNone(full["seal_after"])
        self.assertEqual(full["max_request_rows"], 100001)
        self.assertEqual(full["max_request_bytes"], 64 << 20)


class Measurement(unittest.TestCase):
    """Reject incomplete or inconsistent evidence rather than reporting timing success."""

    def test_existing_directory(self):
        """Pre-existing stores and reports remain untouched."""
        with TemporaryDirectory() as tmp:
            with self.assertRaises(FileExistsError):
                Evidence(Path(tmp))

    def test_gate(self):
        """Check observable order and background errors independently of the engine."""
        valid = dict(published=5, eligible=4, evaluated=2, settled=3, retention=2,
                     generation=1, change_log=2, sealed_files=1, pending=0,
                     fault=None, evaluator_fault=None, upkeep_fault=None)
        check_status(valid)
        for changes in [dict(eligible=2), dict(settled=5), dict(upkeep_fault="ENOSPC")]:
            with self.assertRaises(ValueError):
                check_status(valid | changes)

    def test_nonblocking_observers(self):
        """A pending build must not prevent source or cursor observations."""
        unblock = Event()
        source = Event()
        cursor = Event()

        def snapshot(*, after, derived, built, timeout):
            """Hold only built waits until the test confirms independent completion."""
            if built:
                self.assertTrue(unblock.wait(timeout))
            elif derived:
                cursor.set()
            return SimpleNamespace(applied=after.sequence, epoch=after.sequence)

        engine = SimpleNamespace(snapshot=snapshot, epochs_of=lambda items: [items[0].sequence])
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            with closing(Requests(engine, out, 5)) as requests:
                try:
                    for n in (1, 2):
                        requests.submit(str(n), "ordered", lambda: SimpleNamespace(sequence=n),
                                        verify=lambda snap: source.set(), built=True)
                    self.assertTrue(source.wait(2))
                    self.assertTrue(cursor.wait(2))
                finally:
                    unblock.set()
            stats = summarize(out.root / "events.jsonl")["phases"]["ordered"]
            self.assertEqual(stats["missing_source"], 0)
            self.assertEqual(stats["missing_cursor"], 0)
            self.assertEqual(stats["metrics"]["built_ms"]["n"], 2)

    def test_censor_and_repeats(self):
        """Report a missing observation, and reject duplicate durable sequences."""
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            out.log("offered", request="id", phase="load")
            out.log("admitted", request="id", phase="load", sequence=1, admit_ms=30)
            with self.assertRaises(ValueError):
                out.log("admitted", request="duplicate", phase="load", sequence=1)
            summary = summarize(out.root / "events.jsonl")
            self.assertEqual(summary["phases"]["load"]["missing_source"], 1)
            self.assertEqual(summary["phases"]["load"]["missing_cursor"], 1)
            self.assertIn("OPEN", summary["commit_gate"])
            self.assertEqual(json.loads(json.dumps(summary)), summary)
            self.assertEqual(distribution(range(1, 101)),
                             {"n": 100, "max": 100, "p50": 50, "p90": 90, "p99": 99})


if __name__ == "__main__":
    unittest.main()
