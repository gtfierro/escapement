"""Build a private copy of DuckDB's transaction unit with benchmark timers.

Use the exact bundled source tree and release configuration. Only the last
link of a disposable Python wheel uses the instrumented object. The normal
Cargo output and DuckDB sources are never patched.
"""
import argparse
import json
from pathlib import Path
import subprocess


# Measure monotonic wall time on each committing thread. A bounded array
# avoids logging, allocation and file I/O inside the WAL and commit locks.
TIMERS = r"""
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cerrno>
#include <unistd.h>
#include <time.h>
namespace {
struct Span { const char *name; long tid, start, end; };
Span spans[65536];
std::atomic<unsigned> used{0};
long now_ns() {
    timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000L + t.tv_nsec;
}
struct Timer {
    const char *name;
    long start = now_ns();
    ~Timer() {
        auto end = now_ns();
        unsigned i = used.fetch_add(1, std::memory_order_relaxed);
        if (i < 65536) spans[i] = {name, gettid(), start, end};
    }
};
__attribute__((destructor)) void save_times() {
    auto path = getenv("ESCAPEMENT_TRIAL_TIMES");
    if (!path) return;
    FILE *f = fopen(path, "wx");
    if (!f || used > 65536) {
        fprintf(stderr, "Cannot write a complete transaction trace to %s\n", path);
        if (f) fclose(f);
        return;
    }
    for (unsigned i = 0; i < used; ++i) {
        auto &s = spans[i];
        fprintf(f, "%s,%ld,%ld,%ld\n", s.name, s.tid, s.start, s.end);
    }
    if (fclose(f)) fprintf(stderr, "Failed to close transaction trace %s\n", path);
}
}
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd) {
    int result, err;
    {
        Timer timer{"sync"};
        result = __real_fsync(fd);
        err = errno;
    }
    errno = err;
    return result;
}
"""


def build(src, out):
    """Keep the original control flow and time only the selected statements."""
    out.mkdir()
    manager = (src / "src/transaction/duck_transaction_manager.cpp").read_text()
    for name, statement, count in (
        ("vacuum_lock", "return vacuum_lock.GetSharedLock();", 1),
        ("checkpoint_lock", "return checkpoint_lock.GetSharedLock();", 1),
        ("wal_lock", "held_wal_lock = storage_manager.GetWALLock();", 1),
        ("wal_write", "error = transaction.WriteToWAL(context, db, commit_state);", 2),
        ("commit", "error = transaction.Commit(db, info, std::move(commit_state));", 1),
        ("checkpoint", "storage_manager.CreateCheckpoint(context, options);", 2),
    ):
        if manager.count(statement) != count:
            raise ValueError(f"unexpected DuckDB source for {name}")
        manager = manager.replace(statement, '{ Timer timer{"' + name + '"}; ' + statement + ' }')
    unit = (src / "ub_src_transaction.cpp").read_text()
    include = '#include "src/transaction/duck_transaction_manager.cpp"'
    if unit.count(include) != 1:
        raise ValueError("unexpected DuckDB transaction unit")
    (out / "probe.cpp").write_text(TIMERS + unit.replace(include, manager))
    dirs = json.loads((src / "manifest.json").read_text())["base"]["include_dirs"]
    subprocess.run(["g++", "-std=c++17", "-O3", "-DNDEBUG", "-fPIC", "-ffunction-sections",
                    "-fdata-sections", "-I", str(src), *["-I" + str(src / d) for d in dirs],
                    "-c", "probe.cpp", "-o", "probe.o"], cwd=out, check=True)
    # Resolve the transaction unit before the static archive. The rest of
    # DuckDB comes from the unchanged release archive in the Rust build.
    linker = out / "linker"
    linker.write_text('#!/bin/sh\nexec cc "$(dirname "$0")/probe.o" -Wl,--wrap=fsync "$@"\n')
    linker.chmod(0o755)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("duckdb", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    build(args.duckdb.resolve(), args.output.resolve())
