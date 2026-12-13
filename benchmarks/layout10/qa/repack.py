"""Measure offline reclamation on two disposable, deletion-heavy stores.

Use an interpreter with the candidate Escapement and PyArrow installed.
The only input is a fixed random seed. Compare the independently measured
filesystem allocation with the repack report and reopen both stores.
"""

import hashlib
import json
from pathlib import Path
import random
from tempfile import TemporaryDirectory

import pyarrow as pa
from escapement import Engine


def segments(root):
    """Return immutable file identities and digests for this small fixture."""
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (root / "segments").glob("*/*.parquet")
    }


def check(root, policy, epoch, measurement, expected):
    """Compare bytes before opening the directory can affect its checkpoint."""
    files = [p.stat() for p in root.rglob("*") if p.is_file()]
    assert sum(f.st_size for f in files) == measurement["file_bytes"]
    assert sum(f.st_blocks * 512 for f in files) == measurement["on_disk_bytes"]
    with Engine.open(root, **policy) as engine:
        snapshot = engine.snapshot()
        assert snapshot.epoch == epoch
        reader = pa.RecordBatchReader.from_stream(snapshot.read(["meter"]))
        assert reader.read_all()["text"].to_pylist() == expected


def trial(root, seal_after):
    """Force two checkpoints around a range delete and retain 1,000 readings."""
    rng = random.Random(101)
    source, target = root / "source", root / "packed"
    policy = dict(workers=1, retention=None, partition_interval=600, seal_after=seal_after)
    expected = []
    with Engine.open(source, **policy) as engine:
        for first in range(0, 30_000, 3_000):
            texts = [rng.randbytes(256).hex() for _ in range(3_000)]
            expected = texts[-1_000:]
            rows = pa.table({
                "stream": ["meter"] * len(texts),
                "time": list(range(first, first + len(texts))),
                "number": pa.nulls(len(texts), type=pa.float64()),
                "text": texts,
            })
            engine.snapshot(after=engine.write("load", str(first), rows))
        engine.flush()
    with Engine.open(source, **policy) as engine:
        receipt = engine.write("load", "cut", deletes=[("meter", 0, 29_000)])
        snapshot = engine.snapshot(after=receipt)
        engine.flush()
        assert engine.prune(snapshot.epoch) == snapshot.evaluated
        engine.flush()
        del snapshot
    original = segments(source)
    assert bool(original) == (seal_after == 0)
    report = Engine.repack(source, target)
    assert original == segments(source) == segments(target)
    for name, path in [("before", source), ("after", target)]:
        check(path, policy, report["epoch"], report[name], expected)
    return report


if __name__ == "__main__":
    for label, age in [("native", None), ("sealed", 0)]:
        with TemporaryDirectory(prefix="escapement-repack-") as directory:
            print(json.dumps({label: trial(Path(directory), age)}, sort_keys=True))
