"""Synthetic clocks for the sampling report. No database or sleeps required."""

from types import SimpleNamespace
import unittest

from sampling import CASES, MS, Run
from sampling_report import warm_tail


class SamplingTest(unittest.TestCase):
    def test_matrix(self):
        """Each ideal flush fits one request and ends on a whole sample tick."""
        for key, (streams, hz, ms) in CASES.items():
            with self.subTest(case=key):
                self.assertEqual(1000 % ms, 0)
                self.assertEqual(hz * ms % 1000, 0)
                self.assertLessEqual(streams * (hz * ms // 1000), 10_000)

    def test_split_bucket(self):
        """A split in the final tick gives two streams different completion clocks."""
        run = Run(SimpleNamespace(case="B", seconds=3, derived=True))
        run.origin = 77
        for index in range(30):
            for count, extra in [(190, 0), (10, 50)]:
                start = run.origin + (index + 1) * 100 * MS
                run.records.append(dict(origin=run.origin, rows=count, flush=start,
                                        submit=start, admitted=start + 2 * MS,
                                        source=start + (10 + extra) * MS,
                                        derived=start + (20 + extra) * MS))
        data = run.summary()
        self.assertEqual(data["source"]["backlog"], [200, 200, 200])
        self.assertEqual(data["source"]["oldest_ms"], [100, 100, 100])
        self.assertEqual(data["derived"]["ms"]["max"], 120)
        self.assertEqual(data["complete_ms"]["max"], 170)
        self.assertEqual(data["complete_ms"]["p50"], 100)
        self.assertEqual(data["derived"]["drain_ms"], 70)
        stats = warm_tail(dict(data, streams=20, hz=100, rows=6000, requests=60), run.records)
        self.assertEqual(stats["complete_warm_p99_ms"], 170)
        self.assertEqual(stats["complete_warm_over_500ms_pct"], 0)

    def test_late_writer(self):
        """A slower writer must leave its missed deadlines in the backlog."""
        run = Run(SimpleNamespace(case="C", seconds=3, derived=False))
        run.origin = 0
        for i in range(1, 31):
            t = i * 200 * MS
            run.records.append(dict(rows=2000, flush=t, submit=t, admitted=t, source=t))
        data = run.summary()
        self.assertEqual(data["source"]["backlog"], [10_000, 20_000, 30_000])
        self.assertEqual(data["source"]["rows_s"], 10_000)
        self.assertEqual(data["source"]["drain_ms"], 3000)
        run.records[0]["flush"] = 0
        with self.assertRaisesRegex(ValueError, "before its deadline"):
            run.summary()


if __name__ == "__main__":
    unittest.main()
