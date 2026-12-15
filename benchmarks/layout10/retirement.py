"""Compare the native retirement SQL on a fresh DuckDB file per trial.

The parent holds the replay lock while child processes use disposable copies
of one checkpointed fixture per size. A reader pins the original route until
the writer has committed. Only the SQL for the affected span is timed.
"""

import argparse
from contextlib import closing
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic_ns

import duckdb
import psutil

from evidence import benchmark_lock
from inputs import require


SCHEMA = """(stream INTEGER NOT NULL, event_time BIGINT NOT NULL, value DOUBLE,
    text VARCHAR, since BIGINT NOT NULL CHECK (since > 0),
    CHECK ((value IS NULL) <> (text IS NULL)), CHECK (value IS NULL OR isfinite(value)))"""
# All fixtures have equal stream lengths. Disperse the retiring IDs through
# the span so each fraction includes both early and late physical rows.
RANK = "(stream * 7193) % 10000"
CONFIG = {"threads": 4, "memory_limit": "2GB", "max_temp_directory_size": "1GB"}


def seed(path, rows, text):
    """Checkpoint a span with numeric or 32-byte text values, its route and stream inventory."""
    require(rows % 10000 == 0, "expected a multiple of 10,000 rows")
    with duckdb.connect(str(path), config=CONFIG) as db:
        db.execute("CREATE TABLE spans(kind VARCHAR, native_table VARCHAR UNIQUE)")
        db.execute("INSERT INTO spans VALUES ('derived', 'original')")
        db.execute(f"CREATE TABLE original {SCHEMA}")
        values = "NULL, md5(i::VARCHAR)" if text else "sin(i), NULL"
        db.execute(f"""
            INSERT INTO original SELECT i // {rows // 10000}, i, {values}, 1 + i % 97
            FROM range({rows}) t(i)""")
        db.execute(f"""CREATE TABLE streams AS SELECT stream AS id, 's' || stream AS name,
                       {RANK} AS rank FROM range(10000) s(stream)""")
        db.execute("CHECKPOINT")


def fingerprint(db, table, where=""):
    """Include the version stamp in both order-independent survivor checks."""
    return db.execute(f"""SELECT count(*), bit_xor(h), sum(h::HUGEINT)
        FROM (SELECT hash(stream,event_time,value,text,since) h FROM {table} {where})""").fetchone()


def prepare(db, fraction):
    """Each step builds a private list of eligible names as in Directory::reclaim."""
    db.execute("BEGIN")
    db.execute(f"CREATE TEMP TABLE expired AS SELECT id,name FROM streams WHERE rank < {fraction}")


def step(db, fraction, rebuild):
    """Return the affected row count after one committed step on the only span."""
    prepare(db, fraction)
    if rebuild:
        require(db.execute("""SELECT EXISTS (SELECT 1 FROM original t SEMI JOIN expired e
                              ON t.stream=e.id)""").fetchone()[0], "empty retirement")
        db.execute(f"CREATE TABLE replacement {SCHEMA}")
        kept = db.execute("""INSERT INTO replacement SELECT t.stream,t.event_time,t.value,t.text,t.since
                             FROM original t ANTI JOIN expired e ON t.stream=e.id""").fetchone()[0]
        moved = db.execute("""UPDATE spans SET native_table='replacement'
                            WHERE kind='derived' AND native_table='original'""").fetchone()[0]
        require(moved == 1, "lost route")
        db.execute("DROP TABLE original")
        count = kept
    else:
        count = db.execute("""DELETE FROM original WHERE rowid IN (
            SELECT t.rowid FROM original t SEMI JOIN expired e ON t.stream=e.id LIMIT 100000
        )""").fetchone()[0]
    db.execute("COMMIT")
    return count


def footprint(root):
    """Include WAL and spill files. Checkpoint can remove them between stat calls."""
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_file():
                total += path.stat().st_size
        except FileNotFoundError:
            pass
    return total


def trial(path, rows, fraction, rebuild):
    """Hold a pre-swap reader and check visibility before and after reopening."""
    process = psutil.Process()
    root = path.parent
    base_disk = footprint(root)
    samples = []
    stop = Event()

    def sample():
        """Sample up to every 5 ms. Synchronous boundary samples cover short trials."""
        while True:
            samples.append((process.memory_info().rss, footprint(root)))
            if stop.wait(0.005):
                return

    with duckdb.connect(str(path), config=CONFIG) as db:
        with closing(db.cursor()) as reader:
            reader.execute("BEGIN")
            route = "SELECT native_table FROM spans WHERE kind='derived'"
            require(reader.execute(route).fetchone() == ("original",), "missing old route")
            expired = rows * fraction // 10000
            steps = 1 if rebuild else (expired + 99999) // 100000
            rss = process.memory_info().rss
            watcher = Thread(target=sample)
            watcher.start()
            timings = []
            changed = 0
            try:
                for _ in range(steps):
                    start = monotonic_ns()
                    with closing(db.cursor()) as writer:
                        changed += step(writer, fraction, rebuild)
                    timings.append((monotonic_ns() - start) / 1e6)
            finally:
                stop.set()
                watcher.join()
                sample()
            require(changed == (rows - expired if rebuild else expired), "wrong affected count")
            require(reader.execute(route).fetchone() == ("original",), "snapshot lost old route")
            # Bind the scan after the final commit so a stale catalog name is observable.
            require(reader.execute("SELECT count(*) FROM original").fetchone() == (rows,),
                    "reader lost old rows")
            expected = fingerprint(reader, "original", f"WHERE {RANK} >= {fraction}")
            require(expected[0] == rows - expired, "wrong expected count")
            reader.execute("COMMIT")
        db.execute("CHECKPOINT")
        checkpoint = footprint(root)
    with duckdb.connect(str(path), config=CONFIG) as db:
        table = "replacement" if rebuild else "original"
        require(db.execute(route).fetchone() == (table,), "wrong surviving route")
        require(fingerprint(db, table) == expected, "survivor fingerprint mismatch")
    return dict(rows=rows, expired=expired, rebuild=rebuild, steps_ms=timings,
                rss_start=rss, rss_peak=max(r for r, _ in samples), disk_start=base_disk,
                disk_peak=max(d for _, d in samples), disk_checkpoint=checkpoint,
                samples=len(samples), fingerprint=expected)


def compare(root, sizes, fractions, repeats, text=False):
    """Alternate order per pair and use fresh interpreters for independent RSS samples."""
    for rows in sizes:
        with TemporaryDirectory(dir=root) as scratch:
            source = Path(scratch) / "source.duckdb"
            seed(source, rows, text)
            for fraction in fractions:
                for repeat in range(repeats):
                    # Time an exact count separately on the original copy.
                    # A selector pays for this scan even if it chooses deletes.
                    with duckdb.connect(str(source), config=CONFIG) as db:
                        prepare(db, fraction)
                        start = monotonic_ns()
                        count = db.execute("""SELECT count(*) FROM original t SEMI JOIN expired e
                                            ON t.stream=e.id""").fetchone()[0]
                        probe = (monotonic_ns() - start) / 1e6
                        db.execute("ROLLBACK")
                        require(count == rows * fraction // 10000, "wrong probe")
                    for rebuild in (repeat % 2, 1 - repeat % 2):
                        result = subprocess.check_output([
                            "uv", "run", "--no-cache", "--offline", "--no-project",
                            "--python", sys.executable, "python", "-B", __file__,
                            "--trial", str(source), str(rows), str(fraction), str(rebuild)
                        ], text=True)
                        print(json.dumps(dict(json.loads(result), repeat=repeat, text=text,
                                              probe_ms=probe, duckdb=duckdb.__version__)), flush=True)


def main():
    """Run an isolated matrix and emit one JSON record per verified trial."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--trial", nargs=4, help=argparse.SUPPRESS)
    parser.add_argument("--matrix", choices=("smoke", "main", "crossover", "text"), default="main")
    args = parser.parse_args()
    if args.trial:
        source, rows, fraction, rebuild = args.trial
        # No worker mutates its input, including when invoked outside the parent.
        with TemporaryDirectory(dir=Path(source).parent) as work:
            path = Path(work) / "trial.duckdb"
            shutil.copyfile(source, path)
            print(json.dumps(trial(path, int(rows), int(fraction), bool(int(rebuild)))))
        return
    require(args.scratch and args.scratch.is_dir(), "supply an existing scratch directory")
    require(shutil.disk_usage(args.scratch).free > 8 * 10**9, "insufficient free space")
    with benchmark_lock():
        if args.matrix == "smoke":
            compare(args.scratch, [300000], [5000], 1)
        elif args.matrix == "crossover":
            compare(args.scratch, [1000000, 8000000], [2500, 3000, 4000, 6000, 7500], 3)
        elif args.matrix == "text":
            compare(args.scratch, [1000000], [1000, 5000, 9000], 3, text=True)
        else:
            compare(args.scratch, [1000000, 8000000], [10, 100, 500, 1000, 2000, 5000, 9000], 3)


if __name__ == "__main__":
    main()
