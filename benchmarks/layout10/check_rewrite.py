"""Exercise multi-row-group settlement on an installed candidate wheel.

Use a fresh directory per policy. Force three separate publications into a
single owner so the final rewrite has to preserve 200,000 older readings.
Then expire 250,000 keys in one request and verify every earlier checkpoint.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from escapement import Engine

from evidence import benchmark_lock, check_wheel
from inputs import BATCH, Digests, require, rows, snapshot_digest


def trial(path, seal_after, wheel):
    """Confirm every key through the public reader before and after reopen."""
    settings = dict(stream_groups=1, seal_after=seal_after, retention=None, workers=1,
                    memory_limit="2GB", max_request_rows=BATCH, max_request_bytes=64 << 20)
    check_wheel(Engine, wheel, settings)
    stream = "rewrite"
    expected = {}
    digest = Digests()

    def verify(snapshot):
        """Reject missing or duplicated values at this exact publication epoch."""
        actual = snapshot_digest(snapshot, [stream])
        require(actual == expected[snapshot.epoch],
                f"epoch {snapshot.epoch}: expected {expected[snapshot.epoch]}, found {actual}")

    def points(start, end):
        """Use disjoint times and distinct values so replacement is observable."""
        return rows([stream] * (end - start), range(start, end), range(start, end))

    with Engine.open(path, **settings) as engine:
        for start in range(0, 3 * BATCH, BATCH):
            batch = points(start, start + BATCH)
            digest.add(batch)
            receipt = engine.write("fixture", str(start), batch)
            engine.snapshot(after=receipt)
            epoch = engine.epochs_of([receipt])[0]
            expected[epoch] = digest.finish()
            engine.flush()
            verify(engine.snapshot(epoch))
        require(engine.status()["sealed_files"] == int(seal_after is not None),
                "the fixture must retain one current owner")
        receipt = engine.write("fixture", "cut", deletes=[(stream, 0, 250_000)])
        engine.snapshot(after=receipt)
        epoch = engine.epochs_of([receipt])[0]
        remaining = Digests()
        remaining.add(points(250_000, 3 * BATCH))
        expected[epoch] = remaining.finish()
        engine.flush()
        for q in expected:
            verify(engine.snapshot(q))
    with Engine.open(path, **settings) as reopened:
        for q in expected:
            verify(reopened.snapshot(q))
        print(f"seal_after={seal_after} verified {[d[stream][0] for d in expected.values()]} on reopen")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    with benchmark_lock(), TemporaryDirectory() as scratch:
        trial(Path(scratch) / "native", None, args.wheel)
        trial(Path(scratch) / "sealed", 0, args.wheel)
