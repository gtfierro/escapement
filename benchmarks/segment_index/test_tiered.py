"""Snapshot and publication checks for the tiered source benchmark."""

from pathlib import Path
import tempfile
import unittest

import duckdb

import segment_index as index
import tiered


class TierTest(unittest.TestCase):
    """Use a private catalog, sorted Parquet files and a single mutable span."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = duckdb.connect(str(self.root / "test.duckdb"))
        self.addCleanup(self.db.close)
        self.db.execute("""
            CREATE TABLE segments(kind VARCHAR, lo BIGINT, hi BIGINT, path VARCHAR, n BIGINT);
            CREATE TABLE active(lo BIGINT, hi BIGINT);
            INSERT INTO active VALUES(10,20);
            CREATE TABLE hot_10(stream INTEGER, event_time BIGINT, value DOUBLE, text VARCHAR, since BIGINT);
            INSERT INTO hot_10 VALUES(1,10,10,NULL,1),(1,19,19,NULL,1);
            CREATE TABLE changes AS SELECT * FROM hot_10 WHERE false;
            CREATE TABLE history AS SELECT *,0::BIGINT AS ends FROM changes;
            CREATE TABLE generations(v BIGINT);
            INSERT INTO generations VALUES (0)
        """)
        index.initialize(self.db)
        stmt = self.prepare("cold", 0, 10, "SELECT 1 AS stream,9::BIGINT AS event_time,9::DOUBLE AS value,NULL::VARCHAR AS text,1::BIGINT AS since")
        self.db.execute("BEGIN;" + stmt + ";COMMIT")

    def prepare(self, name, lo, hi, query):
        """Prepare a test file without publishing the temporary index rows."""
        path = self.root / (name + ".parquet")
        size = self.db.execute(f"COPY ({query}) TO {index.literal(path)} (FORMAT PARQUET)").fetchall()[0][0]
        return index.stage(self.db, "sources", lo, hi, path, size)

    def read(self, epoch=10, streams=None, lo=0, hi=20, connection=None):
        """Read the same snapshot in a caller's transaction or an idle test catalog."""
        db = self.db if connection is None else connection
        rel, files, tables = tiered.snapshot(db, lo, hi, streams, epoch)
        rows = db.execute(f"SELECT stream,event_time,value,text,since FROM {rel} ORDER BY 1,2").fetchall()
        return rows, files, tables

    def test_crossing(self):
        """Both sides use the same half-open time and stream predicates."""
        self.assertEqual(self.read(lo=9, hi=11, streams=[1]),
                         ([(1, 9, 9, None, 1), (1, 10, 10, None, 1)], 1, 1))
        self.assertEqual(self.read(hi=10)[1:], (1, 0))
        self.assertEqual(self.read(lo=10)[1:], (0, 1))
        self.assertEqual(self.read(streams=[]), ([], 0, 0))
        self.assertEqual(self.read(lo=10, hi=10), ([], 0, 0))

    def test_log_only_keys_and_deletion(self):
        """Missing files must not suppress inserts, deletes or a text replacement."""
        self.db.execute("""
            INSERT INTO changes VALUES (2,5,42,NULL,2),(1,9,NULL,NULL,3),(1,9,NULL,'back',4)
        """)
        self.assertEqual(self.read(2, [2], hi=10), ([(2, 5, 42, None, 2)], 0, 0))
        self.assertEqual(self.read(3, [1], hi=10)[0], [])
        self.assertEqual(self.read(4, [1], hi=10)[0], [(1, 9, None, "back", 4)])

    def test_history_and_overlay(self):
        """The old payload ends when the next one begins, even in a mixed query."""
        self.db.execute("""
            INSERT INTO history SELECT *,3 FROM hot_10 WHERE event_time=10;
            UPDATE hot_10 SET value=33,since=3 WHERE event_time=10;
            INSERT INTO changes VALUES(1,10,44,NULL,4)
        """)
        self.assertEqual([self.read(e)[0][1][2] for e in (2, 3, 4)], [10, 33, 44])

    def test_pinned_swap(self):
        """A late change must outlive a swap and the old reader must retain its table."""
        reader = self.db.cursor()
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        prior = self.read(connection=reader)
        stmt = self.prepare("new", 10, 20, "SELECT * FROM hot_10")
        self.db.execute("INSERT INTO changes VALUES(1,10,22,NULL,2)")
        tiered.seal(self.db, 10, 20, [stmt])
        self.assertEqual(prior, self.read(connection=reader))
        self.assertEqual(self.read(1)[0], prior[0])
        self.assertEqual(self.read(2)[0][1][2], 22)
        self.assertEqual(self.read()[1:], (2, 0))
        reader.execute("COMMIT")

    def test_rollback(self):
        """A partial replacement leaves both the old table and index unchanged."""
        stmt = self.prepare("short", 10, 20, "SELECT * FROM hot_10 LIMIT 1")
        prior = self.read()
        with self.assertRaises(ValueError):
            tiered.seal(self.db, 10, 20, [stmt])
        self.assertEqual(self.read(), prior)
        self.assertEqual(self.db.execute("SELECT v FROM generations").fetchall(), [(0,)])
        self.assertEqual(self.db.execute("SELECT count(*) FROM stream_ranges").fetchall(), [(1,)])


if __name__ == "__main__":
    unittest.main()
