# Why a paused DuckDB reader slows live writes

The [three reader controls](reader-controls-2026-12-15.md) isolated a
slowdown to a paused scan. Escapement keeps a DuckDB read transaction
open while a stream worker waits for the consumer. That transaction
prevents DuckDB from discarding undo entries for newer commits,
including updates to unrelated tables in the same database.

Two tiny tables are especially exposed. Each log append advances
`log_state.accepted`. Both source and derived publications update
`store_state`, including the published epoch. Every live write reads
these rows and updates them again. Reading the latest value requires
walking the retained updates of the requested columns. An update also
walks retained entries to check for conflicts.

## Cost in Escapement

One extra instrumented replay on Neutra measured the individual
statements in [DuckStore](../../crates/escapement/src/store/duck.rs).
After physical retirement and manual pruning ended, 500 writes ran
with the scan paused and 500 after release and a flush. These are mean
milliseconds per scheduled write, including late arrivals.

| Work on the source write path | Paused | Released | Extra time |
|---|---:|---:|---:|
| Read accepted and applied sequences at append | 6.17 | 0.91 | 5.26 |
| Update accepted sequence | 2.36 | 0.63 | 1.73 |
| Read state at publication | 9.07 | 0.70 | 8.38 |
| Update published, applied and evaluated | 7.91 | 0.74 | 7.17 |
| Wait for driver turn after admission became visible | 15.32 | 0.32 | 15.00 |
| Final source transaction commit | 7.15 | 7.09 | 0.07 |
| **Deadline to source commit, all stages** | **104.00** | **56.01** | **47.99** |

The four state statements accounted for 22.54 ms of the increase.
The driver and evaluator take turns publishing. Of the additional
15.00 ms waiting for the driver turn, 13.42 ms overlapped the evaluator
publishing, including 8.08 ms in the evaluator's state SELECT and
UPDATE. These overlap times are already included in the wait. Together,
the four statements and visible wait account for 78% of the gap.
The rest includes other SQL, scheduling and queue delays. The timers
measure elapsed time around SQL calls and adjacent validation. They
cannot assign every millisecond to an internal DuckDB function.

The cost grew before any manual pruning. From the first to the last
100 idle writes, mean source publication state SELECT rose from
0.80 to 3.91 ms and UPDATE from 0.84 to 3.60 ms. The first 100 writes
after release took 0.68 and 0.72 ms respectively.

Linux perf confirmed the code paths. Of 51,439 user CPU samples while
paused, 5,293 landed directly in `UpdateMergeFetch`, `UpdateSegment::Update`
or `UndoBufferPointer::Pin`. After release, 5 of 35,143 did. Another
1,522 and 20 samples respectively landed in the standard buffer manager's
pin and unpin functions, which also serve other operations. These counts
use the sampled instruction across the whole replay process tree. Stack
unwinding was incomplete, so no caller attribution is inferred for
generic mutex or allocator samples.

## Count the internal work

The [standalone probe](../../benchmarks/layout10/duckdb_reader_cost.cpp)
links the release DuckDB archive used by the engine. It counts calls
to `UndoBufferPointer::Pin` through a GNU linker wrapper. Each call
provides access to an undo buffer in memory. This count does not
measure disk reads or the number of old Parquet files held open.

One reader runs a SELECT on an unrelated table and leaves the
transaction open. Its result is fully consumed. A single writer commits
one append and two publications per simulated request. A second reader
starts after request 2,000. At request 2,500 the writer stops advancing
the state. Close the oldest reader, then the second. The rows and
committed writes stay fixed. The three stages differ in how much
history the oldest remaining transaction requires.

| History retained | Publication state SELECT pins | UPDATE pins | SELECT ms | UPDATE ms |
|---|---:|---:|---:|---:|
| All 2,500 requests | 12,502 | 20,009 | 2.177 | 3.536 |
| Last 500 requests | 2,503 | 4,010 | 0.501 | 0.716 |
| No old reader | 3 | 7 | 0.261 | 0.269 |

These are exact call counts and median times for the in-memory probe.
There is no WAL, Arrow stream, Parquet generation or Escapement
scheduler. Each measurement discards one warmup and uses 31 repetitions.
The probe rolls back its timed UPDATE outside the timer and verifies
the count on every repetition. Reading an untouched column in the same
row required zero undo pins at every depth.

The file-backed run matched all 48 counts. Its WAL remained exactly
1,891,045 bytes across both releases. The disk run overlapped archive
verification and builds, so use it for the fixed-WAL control only.
Neither WAL growth nor a blocked Arrow producer is necessary to
reproduce this cost. A paused scan still has separate effects on
checkpoint progress and file reclamation.

With the initial reader held for N simulated requests, the state
SELECT made 5N + 2 calls and the UPDATE made 8N + 9. The UPDATE
reads the published epoch for its predicate and checks three updated
columns. Each has two publication attempts per request. The first
assignment of zero to the evaluated epoch leaves it unchanged. This
explains the one-entry difference after the oldest reader closes.
Real replay requests can share publication epochs, so the formulas
apply only to this probe.

## Source trace

The bundled DuckDB reports v2.0.0, source `d54cbbe3df`. Paths below
are relative to the bundled `duckdb/src` directory.

* `transaction/duck_transaction_manager.cpp` — `SweepCommittedTransactions`
  stops at the oldest active visibility bound.
* `include/duckdb/transaction/update_info.hpp` — `UpdatesForTransaction`
  follows each next pointer and pins the entry before deciding whether
  the transaction needs the value.
* `storage/table/update_segment.cpp` — `CheckForConflicts` also
  traverses the chain during `UpdateSegment::Update`.
* `transaction/undo_buffer_allocator.cpp` — `UndoBufferPointer::Pin`
  goes through the buffer manager.

## Scope and reproduction

Follow the [profiling commands](../../benchmarks/layout10/README.md#locate-the-cost-of-a-paused-scan)
using the same closed archive, Python and settings as the three reader
controls. The release wheel built from `9480637` plus statement timers
and with symbols retained had SHA-256
`08788aa27fc4fd1ee0159edb24d039bc72484430a29229d50249701fde20caa3`.
Use `perf script -G --ns -F time,ip,sym,dso` with each matched window's
time bounds to count leaf samples. Raw files are under
`.claude/layout10-validation/reader-internals/` in the main checkout,
including `statements.json`, `replay.perf`, `replay/1-scan/` and
`micro/verified-{memory,disk}.csv`.

The replay verified all 3,000 writes, paused stream digest, native
inventory, archived input digests and restart state. It used 100,000-row
deletes and the 16 MiB checkpoint threshold. This is one diagnostic
trial. It establishes a mechanism for slow writes under a long-lived
transaction. The earlier runs also missed the live p99 target during
active cleanup without any paused reader. Track that separately.

The next experiment should bound how many publications a read transaction
can span while preserving the public snapshot. Include a fast consumer
to measure any extra sorting or rescanning. No production behavior
changed in this investigation.
