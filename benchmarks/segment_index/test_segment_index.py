"""Exercise DuckDB segment publication, pruning and retirement in isolation."""

from pathlib import Path
import tempfile
import unittest

import duckdb

import segment_index as index


class SegmentTest(unittest.TestCase):
    """Keep a private on-disk catalog so reopen tests see only durable state."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.catalog = self.root / "catalog.duckdb"
        self.db = duckdb.connect(str(self.catalog))
        self.addCleanup(lambda: self.db.close())
        self.db.execute("""
            CREATE TABLE segments(kind VARCHAR, lo BIGINT, hi BIGINT, path VARCHAR, n BIGINT);
            CREATE TABLE deltas(stream INTEGER, event_time BIGINT)
        """)
        index.initialize(self.db)

    def prepare(self, name, rows, n, lo=0, hi=100, kind="sources"):
        """Write the sorted test file without publishing a reference to it."""
        path = self.root / (name + ".parquet")
        self.db.execute(f"""
            COPY ({rows} ORDER BY stream, event_time) TO {index.literal(path)}
            (FORMAT PARQUET, ROW_GROUP_SIZE 2048)
        """)
        return index.stage(self.db, kind, lo, hi, path, n)

    def publish(self, stmt):
        """Make the file and its stream ranges visible at one commit."""
        self.db.execute(f"BEGIN; {stmt}; COMMIT")

    def test_group_bounds_and_time_edges(self):
        """A stream can cross group boundaries or share both end groups."""
        stmt = self.prepare("a'b", """
            SELECT CASE WHEN i<100 THEN 1 WHEN i<4500 THEN 3 ELSE 4 END AS stream,
                   i AS event_time FROM range(4600) t(i)
        """, 4600, hi=5000)
        self.publish(stmt)
        rows = index.candidates(self.db, "sources", 0, 5000, [1, 2, 3, 4])
        self.assertEqual([r[1:] for r in rows],
                         [(1, 0, 0, 99), (3, 0, 2, 4499), (4, 2, 2, 4599)])
        self.assertEqual(index.candidates(self.db, "sources", 0, 100, [3]), [])
        self.assertEqual(index.candidates(self.db, "sources", 4500, 5000, [3]), [])
        self.assertEqual(index.candidates(self.db, "sources", 4499, 4500, [3]), [rows[1]])
        self.assertEqual(index.candidates(self.db, "outputs", 0, 5000, [1]), [])
        self.assertEqual(index.candidates(self.db, "sources", 0, 5000, []), [])
        rel = index.relation([rows[0][0]])
        self.assertEqual(self.db.execute(f"SELECT count(*) FROM {rel}").fetchall(), [(4600,)])

    def test_latest_and_partitioning(self):
        """Keep tied maxima and preserve the complete overlapping file list."""
        for name, values in [("a", "(1,1),(2,7)"), ("b", "(1,5),(2,7)"), ("c", "(1,9)")]:
            self.publish(self.prepare(name, f"SELECT * FROM (VALUES {values}) t(stream,event_time)",
                                      values.count("(")))
        rows = index.candidates(self.db, "sources", 0, 2**63-1, [1, 2], latest=True)
        self.assertEqual([(r[1], r[4]) for r in rows], [(2, 7), (2, 7), (1, 9)])
        self.assertEqual({k: len(v) for k, v in index.partitions(rows).items()},
                         {(1,): 1, (2,): 2})
        self.assertEqual(len(index.candidates(self.db, "sources", 0, 6, [1])), 2)
        with self.assertRaises(ValueError):
            index.candidates(self.db, "sources", 0, 6, [1], latest=True)

    def test_validation_and_empty(self):
        """Empty output files are valid. Incorrect key bounds and counts fail closed."""
        query = "SELECT 1 AS stream, 20 AS event_time"
        with self.assertRaises(ValueError):
            self.prepare("bad", query, 1, hi=20)
        with self.assertRaises(ValueError):
            self.prepare("short", query, 2)
        self.publish(self.prepare("empty", query + " WHERE false", 0))
        self.assertEqual(index.candidates(self.db, "sources", 0, 100, [1]), [])
        self.assertEqual(self.db.execute(f"SELECT * FROM {index.relation([])}").fetchall(), [])
        self.assertEqual(self.db.execute("SELECT n FROM segments").fetchall(), [(0,)])

    def test_replace_rollback_and_reopen(self):
        """Hold a physical generation until the old transaction releases it."""
        self.publish(self.prepare("old", "SELECT 1 AS stream, 1 AS event_time", 1))
        reader = self.db.cursor()
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        old = index.candidates(reader, "sources", 0, 100, [1])
        new = self.prepare("new", "SELECT 2 AS stream, 2 AS event_time", 1)
        file_id = self.db.execute("SELECT file_id FROM segments").fetchall()[0][0]
        swap = index.retire(file_id) + ";" + new
        self.db.execute(f"BEGIN; {swap}; ROLLBACK")
        self.assertEqual(index.candidates(self.db, "sources", 0, 100, [1, 2]), old)
        self.publish(swap)
        self.assertEqual(index.candidates(reader, "sources", 0, 100, [1, 2]), old)
        reader.execute("COMMIT")
        reader.close()
        Path(old[0][0]).unlink()
        self.db.close()
        self.db = duckdb.connect(str(self.catalog))
        current = index.candidates(self.db, "sources", 0, 100, [1, 2])
        self.assertEqual([row[1] for row in current], [2])
        self.assertEqual(self.db.execute("SELECT stream FROM stream_ranges").fetchall(), [(2,)])


if __name__ == "__main__":
    unittest.main()
