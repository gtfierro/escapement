"""Exercise an installed escapement-db wheel, outside the source tree.

    python scripts/smoke_wheel.py [EXPECTED_VERSION]

A native mean and a Python function over the same inputs, one correction, and a
reopen: the extension loads, DuckDB persists, and the worker pool starts with
this interpreter on this platform.
"""

import pathlib
import sys
import tempfile

import escapement
from escapement import Engine, FixedBucket, Input, Mutation, Operator, Plan, PythonFunction

SECOND = 1_000_000_000
A, B = "urn:smoke:a", "urn:smoke:b"
NATIVE, PYTHON = "urn:smoke:native-mean", "urn:smoke:python-max"

FUNCTION = '''
from escapement import emit


def maximum(frame, context):
    return {"max": emit(context, frame["value"].max())}
'''


def main():
    if len(sys.argv) > 1:
        assert escapement.__version__ == sys.argv[1], (escapement.__version__, sys.argv[1])
    print("escapement", escapement.__version__, "from", pathlib.Path(escapement.__file__).parent)

    with tempfile.TemporaryDirectory(prefix="escapement-smoke-") as directory:
        directory = pathlib.Path(directory)
        module = directory / "function.py"
        module.write_text(FUNCTION)
        inputs = [Input(A, "temperature"), Input(B, "temperature")]
        window = FixedBucket(width_ns=10 * SECOND)
        plan = Plan(id="smoke", operators=[
            Operator(id="native", inputs=inputs, outputs={"mean": NATIVE}, window=window,
                     function={"kind": "mean", "port": "mean", "per_stream": False}),
            Operator(id="python", inputs=inputs, outputs={"max": PYTHON}, window=window,
                     function=PythonFunction.from_file(module, "maximum")),
        ])
        database = directory / "smoke.duckdb"

        with Engine(database) as engine:
            engine.activate("deploy", plan)
            engine.ingest("gateway", "initial", [
                Mutation.put(A, 1 * SECOND, 20.0), Mutation.put(B, 2 * SECOND, 30.0),
            ])
            engine.step()
            snapshot = engine.snapshot()
            assert snapshot.value(NATIVE, 0) == 25.0, snapshot.value(NATIVE, 0)
            assert snapshot.value(PYTHON, 0) == 30.0, snapshot.value(PYTHON, 0)

            receipt = engine.ingest("gateway", "correct", [Mutation.put(B, 2 * SECOND, 10.0)])
            engine.step()
            corrected = engine.read_after(receipt)
            assert corrected.value(NATIVE, 0) == 15.0
            assert corrected.value(PYTHON, 0) == 20.0

        with Engine(database) as reopened:
            assert reopened.snapshot().value(NATIVE, 0) == 15.0
            assert reopened.snapshot().value(PYTHON, 0) == 20.0
    print("smoke test passed")


if __name__ == "__main__":
    main()
