"""Exercise the December 8 write backlog on two fresh stores.

Only read the frozen layout 8 file through SQL. Never start a service
on the archive or execute its pending catalog. Project the published
source image onto the exact keys touched by the five writes. Check each
request and reopen against a map, independently of the engine resolver.
This fixture has neither the full source data nor installed transforms.
"""

import argparse
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
from escapement import Engine

from evidence import benchmark_lock
from inputs import archive_reader, require


def read_tail(db, candidate):
    """Reject other archives, a missing receipt or an unsupported write shape."""
    state = db.execute(
        "SELECT layout, published, applied, accepted FROM legacy.store_state, legacy.log_state"
    ).fetchall()
    require(state == [(8, 18353, 238664, 238670)], "unexpected incident watermark")
    pending = db.execute(
        "SELECT seq, kind, source, request_id, payload FROM legacy.log WHERE seq > ? ORDER BY seq",
        [state[0][2]],
    ).fetchall()
    require([row[0] for row in pending] == list(range(238665, 238671)), "incomplete log")
    require(pending[0][1] == "catalog" and
            json.loads(pending[0][4])["catalog"]["plan"] == json.loads(candidate.read_bytes()),
            "unrecognized queued plan")
    writes = []
    for seq, kind, source, key, payload in pending[1:]:
        require(kind == "write", f"unexpected command {seq}")
        batch = pa.ipc.open_stream(payload).read_all()
        require(batch["end"].null_count == len(batch), "unexpected range delete")
        writes.append((seq, source, key, batch.select(["stream", "time", "number", "text"])))
    require(len(writes) == 5, "expected five source writes")
    return writes


def affected(db, writes):
    """Read only the published source rows matching at least one queued key."""
    keys = pa.concat_tables([batch.select(["stream", "time"]) for *_, batch in writes])
    db.register("keys_to_check", keys)
    found = db.sql("""
        SELECT DISTINCT k.stream, k.time, s.id
        FROM keys_to_check k JOIN legacy.streams s ON k.stream=s.name AND s.kind='source'
    """).to_arrow_table()
    require(len(found) == len(set(zip(keys["stream"].to_pylist(), keys["time"].to_pylist()))),
            "unregistered source in queue")
    db.register("affected", found)
    return db.sql("""
        SELECT k.stream, k.time, r.value AS number, r.text
        FROM legacy.readings r JOIN affected k ON k.id=r.stream AND k.time=r.event_time
        ORDER BY k.stream, k.time
    """).to_arrow_table()


def values(table):
    """Represent a point as a typed pair so numeric-looking text stays text."""
    for row in table.to_pylist():
        number, text = row["number"], row["text"]
        require((number is None) != (text is None), "unexpected delete or invalid point")
        yield (row["stream"], row["time"]), (number, text)


def compare(snapshot, expected):
    """Read every projected stream through the public Arrow API, retaining duplicates."""
    names = sorted({name for name, _ in expected})
    with pa.RecordBatchReader.from_stream(snapshot.read(names)) as reader:
        table = reader.read_all()
    table = table.set_column(table.schema.get_field_index("time"), "time", table["time"].cast(pa.int64()))
    actual = sorted(values(table))
    require(actual == sorted(expected.items()), "source mismatch")
    return actual


def exercise(path, base, writes, hybrid):
    """Interrupt after two requests and replay from the beginning, then verify reopening."""
    settings = {"seal_after": 0} if hybrid else {}
    initial = dict(values(base))
    require(len(initial) == len(base), "duplicate published key")
    offset = int(bool(initial))
    for limit in (2, len(writes)):
        expected = initial.copy()
        with Engine.open(path, **settings) as engine:
            if limit == 2 and initial:
                engine.snapshot(after=engine.write("fixture", "base", base), timeout=30)
            for index, (seq, source, key, batch) in enumerate(writes[:limit], 1):
                receipt = engine.write(source, key, batch)
                require(receipt.sequence == offset + index, f"wrong receipt for {seq}")
                expected.update(values(batch))
                # On retry the second request is already visible. Compare
                # only after the model catches up to the durable prefix.
                snapshot = engine.snapshot(after=receipt, timeout=30)
                if limit == 2 or index >= 2:
                    compare(snapshot, expected)
                del snapshot
            if hybrid:
                engine.flush()
                require(engine.status()["sealed_files"] > 0, "expected sealed rows")
    with Engine.open(path, **settings) as engine:
        status = engine.status()
        require(status["accepted"] == status["applied"] == offset + len(writes)
                and not status["fault"], "undrained write requests")
        actual = compare(engine.snapshot(), expected)
    # Both binaries carry the same package version. Verify the physical
    # layout of the closed fixture before attributing a result to either.
    catalog = path / "catalog.duckdb" if hybrid else path
    with duckdb.connect(str(catalog), read_only=True) as db:
        layout, = db.execute("SELECT layout FROM store_state").fetchone()
        require(layout == (10 if hybrid else 8), "unexpected engine layout")
    digest = sha256(json.dumps(actual, allow_nan=False).encode()).hexdigest()
    print(json.dumps(dict(layout=layout, writes=len(writes), submitted=sum(len(w[-1]) for w in writes),
                          streams=len({s for s, _ in expected}), existing=len(initial), final=len(expected),
                          changed=sum(expected[k] != v for k, v in initial.items()), sha256=digest)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--hybrid", action="store_true", help="use the layout 10 interpreter")
    args = parser.parse_args()
    with benchmark_lock(), TemporaryDirectory() as directory:
        root = Path(directory)
        with archive_reader(args.database, root / "spill") as db:
            writes = read_tail(db, args.candidate)
            base = affected(db, writes)
        exercise(root / ("store" if args.hybrid else "legacy.duckdb"), base, writes, args.hybrid)
