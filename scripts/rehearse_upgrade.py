"""Open a store the previous release left behind, as an upgrade in place does.

    python scripts/rehearse_upgrade.py LEGACY_PYTHON

Run this with the interpreter that has the candidate. LEGACY_PYTHON has the
previous escapement-db. It seeds a store with sealed readings, a derived
stream and a burst of writes, then exits without closing, so that many
accepted writes are still waiting in the inbox. The candidate must publish
every one of them once, recognize their retries, and go on from there.
"""

import json
import os
import pathlib
import subprocess
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import pyarrow as pa

import escapement
from escapement import Engine
from smoke_wheel import A, B, FUNCTION, MEAN, SECOND, mean, plan, readings

BURST = "urn:upgrade:burst"
WRITES, ROWS = 24, 50_000
# Small requests publish as fast as they arrive. These are large enough for
# the inbox to grow, and the default limits would refuse them.
LIMITS = dict(max_request_rows=ROWS, max_request_bytes=64 << 20)


def settings(directory):
    """Both releases must open the store with the same policy."""
    return dict(seal_after=0, retention=None, module_paths=[str(directory)], **LIMITS)


def burst(index):
    """Overlap each write with the next by half, so a wrong order shows."""
    first = index * ROWS // 2
    return pa.table({
        "stream": pa.repeat(BURST, ROWS),
        "time": pa.array(range(first, first + ROWS), type=pa.int64()),
        "number": pa.repeat(float(index), ROWS),
        "text": pa.nulls(ROWS, type=pa.string()),
    })


def seed(directory):
    """Run on the previous release. Exit with accepted writes unpublished."""
    engine = Engine.open(directory / "store", **settings(directory))
    engine.activate("deploy", plan())
    first = engine.write("gateway", "initial", readings((A, 1 * SECOND, 20.0), (B, 2 * SECOND, 30.0)))
    assert mean(engine.snapshot(after=first, built=True, timeout=60)) == [25.0]
    engine.flush()
    assert engine.status()["sealed_files"] > 0
    # Build the tables first: the writes must arrive faster than they publish.
    tables = [burst(index) for index in range(WRITES)]
    receipts = [engine.write("burst", str(index), table) for index, table in enumerate(tables)]
    status = engine.status()
    print(json.dumps({
        "version": escapement.__version__,
        "sequences": [receipt.sequence for receipt in receipts],
        "accepted": status["accepted"], "applied": status["applied"],
    }), flush=True)
    # A normal exit, or closing the engine, would publish what is waiting.
    os._exit(0)


def check(snapshot, value):
    """Each time holds the value of the last write that covers it."""
    table = pa.RecordBatchReader.from_stream(snapshot.read([BURST])).read_all()
    half = ROWS // 2
    expected = [float(index) for index in range(WRITES) for _ in range(half)]
    expected += [float(WRITES - 1)] * half
    times = table["time"].cast(pa.int64()).to_pylist()
    assert times == list(range(len(expected))), f"{len(times)} readings, expected {len(expected)}"
    assert table["number"].to_pylist() == expected, "a reading has the wrong value"
    assert mean(snapshot) == [value]


def upgrade(legacy, directory):
    """Run on the candidate, against the store the previous release left."""
    output = subprocess.run([legacy, "-BI", __file__, "--seed", str(directory)],
                            stdout=subprocess.PIPE, text=True, check=True).stdout
    old = json.loads(output)
    waiting = old["accepted"] - old["applied"]
    if old["version"] == escapement.__version__:
        raise SystemExit(f"LEGACY_PYTHON has escapement {old['version']}, the release being tested.")
    # Without waiting writes this would pass and not test the inbox.
    assert waiting > 1, f"the previous release left {waiting} writes waiting; raise WRITES or ROWS"

    with Engine.open(directory / "store", **settings(directory)) as engine:
        # Resend everything, as a client that lost the replies would.
        retries = [engine.write("burst", str(index), burst(index)) for index in range(WRITES)]
        assert [receipt.sequence for receipt in retries] == old["sequences"], "a retry was taken as a new write"
        assert engine.status()["accepted"] == old["accepted"]
        check(engine.snapshot(after=retries[-1], built=True, timeout=120), 25.0)
        corrected = engine.write("gateway", "correct", readings((B, 2 * SECOND, 10.0)))
        assert corrected.sequence == old["accepted"] + 1
        check(engine.snapshot(after=corrected, built=True, timeout=120), 15.0)
        engine.flush()

    with Engine.open(directory / "store", **settings(directory)) as engine:
        check(engine.snapshot(), 15.0)
    print(f"upgrade from {old['version']} to {escapement.__version__} passed with {waiting} writes waiting")


def main():
    """Seed in the old interpreter, or drive the rehearsal from the new one."""
    if len(sys.argv) == 3 and sys.argv[1] == "--seed":
        seed(pathlib.Path(sys.argv[2]))
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    with tempfile.TemporaryDirectory(prefix="escapement-upgrade-") as directory:
        directory = pathlib.Path(directory)
        (directory / "smoke_function.py").write_bytes(FUNCTION)
        upgrade(sys.argv[1], directory)


if __name__ == "__main__":
    main()
