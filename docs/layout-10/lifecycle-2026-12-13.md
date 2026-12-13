# Progressive sealing during a paused import

[Design review](sealing-review.md) · [Python usage](../storage.md#historical-imports) · [Full baseline](validation-2026-12-13.md)

**Use progressive release for ordered historical imports. Keep the 1M
settlement target for the next validation.** Both tested budgets wrote
each historical reading to Parquet once with progressive release. The
largest group shrank from 1.6M rows to 300k. The longest exclusive swap
hold increased. Measure the effect on concurrent writes before changing
defaults or recommending rollout.

## Automatic engine trial on Eichler

The [release example](../../crates/escapement/examples/import_lifecycle.rs)
used the automatic engine, a 2 GB DuckDB limit, two CPU cores, a 1M wake
threshold and five fresh stores. Each received two old spans of 20 streams
with 100,000 readings per stream per span and 40 interleaved recent writes.
The loader flushed after five streams in each span and at each span end.
The progressive loader protected the remaining source range through each
pause. The automatic control used the new pending-log check alone. Once a
flush drains the log, the check alone cannot predict the next batch.

| Policy | Cut target | Cuts | Parquet rows | Parquet MB | Largest group | Longest swap hold | Elapsed |
|---|---:|---:|---:|---:|---:|---:|---:|
| Automatic | 1M | 9 | 7.1M | 13.45 | 1.6M | 101 ms | 10.88 s |
| Progressive | 1M | 9 | 4.0M | 7.61 | 300k | 233 ms | 10.06 s |
| Automatic | 4M | 9 | 6.8M | 12.87 | 1.6M | 103 ms | 10.44 s |
| Progressive | 4M | 10 | 4.0M | 7.61 | 300k | 252 ms | 9.94 s |
| Native | 1M | 9 | 0 | 0 | — | 226 ms | 8.87 s |

Each run drained the log and retirement queue. All 4,000,040 readings in
each store matched by stream, timestamp and value after reopening.
The 40 recent points stayed native. MB is decimal compressed output
including every committed replacement. Elapsed time includes generating
rows, admission, receipt waits and flushes. It excludes open and verification.

At 1M, progressive release reduced Parquet output by 43% in bytes.
The native control also had a long exclusive hold. This is consistent
with the native deletes and sorted inserts inside the swap callback.
These are single runs with interleaved probes. They cannot estimate
production p99 latency. No trial needed a full 4M cut. The larger target
does not demonstrate better throughput here.

## Implementation and checks

- First seals skip both unfinished imports and unsettled changes in the
  same kind and interval, including pending deletes. The registration
  survives backup and restart. One coordinated loader per kind advances
  a monotone exclusive boundary after all covering receipts and evaluation.
  Existing sealed groups still use atomic replacement.
- Independent wake and cut settings default to 1M rows. Oversized epochs
  advance alone. Each settlement and cleanup turn can collect 32 eligible
  files, respecting generation pins. A failed unlink leaves durable retry
  records and preserves the committed settlement boundary. Peak space
  still depends on file sizes and reader lifetimes.
- The new catalog requires `pending_imports`. Use a fresh store for
  migration and keep earlier experimental stores on their original
  binaries. No on-open migration is provided.
- The release suite passed 61 unit tests, 362 integration tests, one
  Parquet test and four policy tests. One unrelated fixture was ignored.
  The local release extension passed 32 binding tests. The replay harness
  passed 15 tests. Four additional synthetic import checks covered
  automatic and progressive release alongside live traffic, plus
  progressive and deferred bulk-only loads. Each verified the original
  and reopened source digests with no missing source or cursor observations.

The executable SHA-256 was
`82a8091b56aa936066e9e131434aafb11cc75349385882349d45ac20502338e3`.
The five trials ran from 21:24:02 to 21:24:57 UTC with
`nice -n 15 taskset -c 0,1 ./import_lifecycle`. Raw evidence is in
`../layout10-logs/lifecycle-eichler.log` from the Step 4 worktree.
After this trial, counter accounting was tightened for repeated manual
settlement requests and failed cuts. The trial used successful automatic
cuts throughout.

## Next comparison

Run the [replay](../../benchmarks/layout10/README.md) on the same new wheel
with automatic and progressive sealing, holding the trigger, cut target,
input order and live schedule constant. Compare through final flush,
digest verification and restart. Record peak space, cumulative output,
largest group, swap holds and paired live commit latency. Test aligned
input shards separately. The ongoing full baseline uses the previous
wheel and cannot validate these changes.
