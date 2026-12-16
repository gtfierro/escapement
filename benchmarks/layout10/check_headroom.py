"""Force a two-file rewrite to fail its space check through the installed wheel.

All mutations use public receipts. Generate independent hashes as each input
batch is created so a later read cannot accidentally define its own expected
result. Run only on a fresh temporary store under the shared benchmark lock.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from escapement import Engine, EscapementError

from evidence import benchmark_lock, check_wheel
from inputs import BATCH, Digests, require, rows, snapshot_digest

NAMES = ["pressure/a", "pressure/b"]
SIZE = 2_000_000
CUT = 1_250_000


def trial(path, wheel):
    """Preserve both snapshots through a refused flush, retry and final reopen."""
    settings = dict(workers=1, retention=None, stream_groups=2, settlement_rows=1_000_000,
                    max_request_rows=BATCH, max_request_bytes=64 << 20,
                    memory_limit="1GiB", spill_limit="2GiB", staging_reserve="64MiB")
    print(check_wheel(Engine, wheel, settings))
    before, after = Digests(), Digests()
    with Engine.open(path, seal_after=None, **settings) as engine:
        for name in NAMES:
            for start in range(0, SIZE, BATCH):
                times = range(start, start + BATCH)
                # Identical time grids with different types expose cross-file
                # routing mistakes that identical numeric streams could hide.
                if name == NAMES[0]:
                    batch = rows([name] * BATCH, times, times)
                else:
                    batch = rows([name] * BATCH, times, [None] * BATCH,
                                 [f"reading/μ/{t}" for t in times])
                before.add(batch)
                if start + BATCH > CUT:
                    after.add(batch.slice(max(0, CUT - start)))
                receipt = engine.write(name, str(start), batch)
                engine.snapshot(after=receipt)
        engine.flush()
        original = engine.status()["published"]
    settings["seal_after"] = 0
    with Engine.open(path, **settings) as engine:
        engine.flush()
        sealed = engine.status()
        require(sealed["sealed_files"] == 2, "expected two sealed groups")
        print("sealed", sealed["upkeep"])

    def verify(engine):
        """Check every sample, timestamp and type, including deleted history."""
        for epoch, expected in [(original, before), (corrected, after)]:
            require(snapshot_digest(engine.snapshot(epoch), NAMES) == expected.finish(),
                    f"unexpected readings at epoch {epoch}")

    # Exceed any possible filesystem size without consuming the host's space.
    blocked = Engine.open(path, **dict(settings, staging_reserve=2**64 - 1))
    try:
        receipt = blocked.write("cut", "both", deletes=[(name, 0, CUT) for name in NAMES])
        blocked.snapshot(after=receipt, timeout=120)
        corrected = blocked.epochs_of([receipt])[0]
        try:
            blocked.flush()
        except EscapementError as error:
            require("staging_reserve" in str(error), str(error))
        else:
            raise AssertionError("space check did not block the two-file rewrite")
        status = blocked.status()
        require(status["generation"] == sealed["generation"], "partial publication")
        require(status["change_log"] == 2 * CUT, "pending log changed")
        require("staging_reserve" in status["upkeep_fault"], "missing status fault")
        print("refused", status["upkeep_fault"])
        verify(blocked)
    finally:
        blocked.close(drain=False)

    with Engine.open(path, **settings) as engine:
        engine.flush()
        status = engine.status()
        stats = status["upkeep"]
        require(status["change_log"] == 0 and status["sealed_files"] == 2, "incomplete rewrite")
        require(stats["max_cut_rows"] == 2 * CUT, "split correction")
        require(stats["parquet_rows"] == 2 * (SIZE - CUT), "wrong surviving row count")
        require(stats["max_swap_bytes"] == stats["parquet_bytes"] > 0, "split file swap")
        print("retried", stats)
        verify(engine)
    with Engine.open(path, **settings) as engine:
        verify(engine)
        print("reopened", original, corrected, before.finish(), after.finish())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    with benchmark_lock(), TemporaryDirectory() as scratch:
        trial(Path(scratch) / "store", args.wheel)
