"""Exercise an installed escapement-db wheel, outside the source tree.

    python scripts/smoke_wheel.py [EXPECTED_VERSION]

Start a Python worker, seal two streams, correct them, and reopen the store
and a verified backup using this interpreter.
"""

from datetime import timedelta
from hashlib import sha256
import pathlib
import sys
import tempfile

import pyarrow as pa

import escapement
from escapement import Engine

SECOND = 1_000_000_000
A, B, MEAN = "urn:smoke:a", "urn:smoke:b", "urn:smoke:mean"

FUNCTION = b'''
import polars as pl


def mean(frame, context):
    time = pl.Series([context["anchor_ns"]], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return {"mean": pl.DataFrame({"time": time, "value": [frame["value"].mean()]})}
'''


def plan():
    return {
        "templates": [{"id": "mean", "annotations": None, "definition": {
            "function": {"module": "smoke_function", "name": "mean",
                         "digest": sha256(FUNCTION).hexdigest(), "mode": "per_window"},
            "window": {"anchors": {"grid": {"origin": 0, "step": 10 * SECOND}}, "body": "bucket"},
            "roles": {"temperature": {"reach": {"span": {"before": 0, "after": 0}},
                                      "reads": "bound", "driving": True}},
            "ports": ["mean"],
            "freshness": "synchronous",
        }}],
        "instances": [{"template": "mean", "key": "both", "parameters": {}, "annotations": None,
                       "outputs": {"mean": MEAN}}],
        "bindings": [{"template": "mean", "instance": "both", "role": "temperature", "stream": stream,
                      "valid_from": None, "valid_to": None, "context": ""} for stream in (A, B)],
    }


def readings(*rows):
    return pa.table({
        "stream": [row[0] for row in rows],
        "time": pa.array([row[1] for row in rows], type=pa.int64()),
        "number": pa.array([row[2] for row in rows], type=pa.float64()),
        "text": pa.nulls(len(rows), type=pa.string()),
    })


def mean(snapshot):
    """Report a failed or incomplete build before indexing its output."""
    stream, = snapshot.describe([MEAN])
    assert stream["behind"] is None, stream
    table = pa.RecordBatchReader.from_stream(snapshot.read([MEAN])).read_all()
    assert table["time"][0].as_py().utcoffset() == timedelta(0)
    return table["number"].to_pylist()


def main():
    """Check the installed package with its declared dependencies."""
    if len(sys.argv) > 1:
        # The release workflow supplies the Cargo version of the commit.
        expected = sys.argv[1]
        assert escapement._native.__version__ == expected, (escapement._native.__version__, expected)
        assert escapement.__version__ == expected.replace("-alpha.", "a").replace("-beta.", "b").replace("-rc.", "rc")
    print("escapement", escapement.__version__, "from", pathlib.Path(escapement.__file__).parent)

    with tempfile.TemporaryDirectory(prefix="escapement-smoke-") as directory:
        directory = pathlib.Path(directory)
        (directory / "smoke_function.py").write_bytes(FUNCTION)
        database = directory / "store"
        backup = directory / "backup"
        policy = dict(seal_after=0, retention=None, module_paths=[str(directory)])

        with Engine.open(database, **policy) as engine:
            engine.activate("deploy", plan())
            first = engine.write("gateway", "initial", readings((A, 1 * SECOND, 20.0), (B, 2 * SECOND, 30.0)))
            # The activation and first write can be evaluated together.
            # Its new instance may still be backfilling at that epoch.
            assert mean(engine.snapshot(after=first, built=True, timeout=60)) == [25.0]
            engine.flush()
            assert engine.status()["sealed_files"] > 0
            generation = engine.status()["generation"]
            corrected = engine.write("gateway", "correct", readings((B, 2 * SECOND, 10.0)))
            assert mean(engine.snapshot(after=corrected, built=True, timeout=60)) == [15.0]

            engine.flush()
            status = engine.status()
            assert status["generation"] > generation and status["change_log"] == 0, status
            engine.backup(backup)

        for path in (database, backup):
            with Engine.open(path, **policy) as reopened:
                assert mean(reopened.snapshot()) == [15.0]
    print("smoke test passed")


if __name__ == "__main__":
    main()
