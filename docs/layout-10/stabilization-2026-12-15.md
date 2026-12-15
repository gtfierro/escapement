# Layout 10 stabilization on Neutra

The controls start at `3b1a797`. Use the [benchmark commands](../../benchmarks/layout10/README.md)
to run a short admission or retirement comparison before a populated
replay. Local traces are under `.claude/layout10-validation/stabilization`
in the main checkout. The archive prefix and store copies stay local.

## Bulk and concurrent admission

Cache 256 Arrow batches from the first sorted, source-only shard.
Load the first 64 in every trial, including its short batches, for
3,932,160 rows. Keep the barrier policy and the progressive import
boundary fixed. With live traffic, schedule 50 independent 20-key
writes at 10 Hz. Compute commit delay only for the 48–49 live offers
scheduled between the first bulk offer and the last bulk commit.
Throughput includes the observer barrier and excludes the final flush.
Each pair reverses the order of the builds on its second run.

| Build | Live writes | Outstanding bulk receipts | Thousands of rows/s | Live median, ms | Live p90, ms |
|---|---:|---:|---:|---:|---:|
| Control | 0 | 16 | 469 / 522 | — | — |
| Fresh inserts | 0 | 16 | 580 / 551 | — | — |
| Control | 50 | 16 | 456 / 432 | 823 / 736 | 1,549 / 1,569 |
| Fresh inserts | 50 | 16 | 470 / 505 | 722 / 721 | 1,424 / 1,321 |
| Control | 50 | 4 | 343 / 343 | 344 / 320 | 649 / 581 |
| Fresh inserts | 50 | 4 | 380 / 366 | 264 / 337 | 531 / 588 |

All twelve trials drained and verified the source and live payloads on
reopen. The only engine change in the paired builds is in
[Changes::apply_rows](../../crates/escapement/src/series/changes.rs).
When no touched rows were published and no edits are pending, validate a
put-only request in full, then construct the ordered map once in request
order. The last put wins. Corrections and deletes use the general merge.
With isolated bulk traffic, total time in apply fell from 2.27 / 2.18 s
to 1.62 / 1.58 s. With four outstanding requests, time in apply improved
in only one of two trials. Keep the common-case optimization, with the
strongest evidence on pure imports.

Use four outstanding requests for mixed `replay.py` runs and 16 for
`--bulk-only`. Keep the explicit `--window` override. This changes the
benchmark producer only. The four-request policy gave up about 23% of
mixed throughput for a 58% drop in the mean of the two live medians on
the candidate. A two-request pilot gave little additional latency benefit
at 215k rows/s. Even with four requests the live median spans multiple
100 ms periods. These short runs do not establish a steady queue or p99.

## Stalled readers

The [DuckDB probe](reader-internals-2026-12-15.md) traces the slowdown
to retained updates of frequently used state rows. In its 512-write
`--compare` fixture, renewing the read transaction every 16 writes
reduced undo pins on the final publication update from 4,105 to 138.
The median time for that SQL statement went from 831 to 294 µs.
An append-only state table avoided pins but raised the latest-state
lookup to 785 µs, versus 294 µs with transaction renewal.

For an engine read, `Batches` keeps the requested epoch readable. When
the two-page queue stays full for 250 ms, the worker closes its DuckDB
transaction and releases the file generation. It delivers the pending
page, then waits for demand before planning the remaining streams
against the current manifest at the original epoch. The cursor excludes
the last delivered key in either time direction. A raw store read has
no engine lease and keeps its physical snapshot. The timeout is a
fixed tradeoff for now. Rapid consumers continue with one scan.

The Rust timing fixture reads 500,000 sealed rows, rotating the four
conditions for six rounds after warmup. Uninterrupted scans took a
median 33.9 ms for a raw reader and 36.4 ms for a leased reader.
With a single 400 ms pause, excluding sleep, medians were 30.7 and
50.5 ms respectively. Reopening the scan costs work, especially for
consumers that repeatedly stall. Every key and value was checked.

### One populated-store replay

On a private copy of the earlier full hybrid run, hold the first
65,536-row Arrow batch through retirement. Compare with the
[earlier three-run controls](reader-controls-2026-12-15.md). The new
wheel includes the fresh-insert change as well. This single run checks
the integrated behavior and cannot separate the two code changes.

| While the consumer was paused | Previous controls | Resumable scan |
|---|---:|---:|
| Median commit after cleanup | 102.20 ms | 52.00 ms |
| Commits over 100 ms after cleanup | 758 / 1,500 | 3 / 500 |
| Retired files after flush | 178 | 0 |
| Peak WAL | ~983 MiB | 26.85 MiB |

Retention remained at epoch 45,862. The consumer resumed and the
digest matched all 4,460,586 rows. After release the median was
51.24 ms with 4 of 500 over 100 ms. The paired 1,000 idle writes had
a 51.05 ms median. During the 1,000 scheduled pruning writes the
commit p99 was 184.84 ms against a 102.10 ms budget. Throughput was
10.00 writes/s and the last scheduled arrival drained in 70 ms.
The migration rehearsal overlapped the first few seconds of the idle
window. Release checks started after all four write windows ended.
Treat recovery timing under concurrent checks as diagnostic only.

Cleanup took 55.53 s. During its 44.11 s of native work, 83 of 441
offers missed budget. Of those misses, 23 were near observed WAL
transitions. Checkpoints alone cannot account for the pattern in
the recorded intervals. The entire pruning phase had 95 misses.
All 429 offers scheduled after cleanup met budget. Recovery verified
the 3,000 new writes and all 1,673,230,934 archived source rows across
14 shards. The private copy was then deleted. See `resumed.csv`
and `resumed/1-resume/events.jsonl`.

The paused scan stopped accumulating retired files and long write
delays. Active retirement still fails H4. Repeat the matched controls
on a quiet host before signing off.

## Active retirement

Keep the existing 16 MiB checkpoint threshold and 100,000-row native
deletes. The [nine short retirement trials](retirement-stabilization.md)
show why the optional grace period remains a profiling control. Neither
delay reliably protected live commits during cleanup.

## Correctness and durability

The [automatic upkeep test](../../crates/escapement/tests/store/layout10/durability.rs)
follows the five source checkpoints from H1. It holds a raw reader
between path resolution and opening the file, publishes Q4 after the
Q3 cut, requires two replacements and checks retained versions again
on reopen. Additional tests cover the generation registration race,
competing processes and path aliases, a backup during prune with a
pending receipt, and cancellation on a full queue. The [leased reader
tests](../../crates/escapement/tests/engine/slow_reader.rs) cross stream
boundaries in both time directions, including a second pause.

The Linux subprocess probe uses a 128 MiB DuckDB limit, a 100-row
settlement target and one 20,000-key correction crossing two sealed
groups. It diverts one positional write during the second Parquet COPY
to `/dev/full`, returns an error after a WAL sync, or exits immediately
after a successful sync. Reopen twice, check the generation, log,
files and both historical answers, then retry and write again.
The test exercises kernel ENOSPC without filling the shared disk.
It does not establish power-loss safety or a staging-space bound.

```sh
cargo test --locked --offline --release -p escapement --features bench --test escapement -- --ignored recover_file_errors --nocapture
```

## Release evidence

Escapement `5c8f1177e64b8c519227f4598aca379fdfe7266c` and Acquirium
`a3fc51ec9ad1b885f3115c3f3f5717aa2b6ed680`, CPython 3.12.14, Linux.
Engines were built before the final test-only edits. Both wheels
come from the same Rust implementation. Only the profiling wheel
includes the optional grace experiment, disabled for the reader trial.

| Artifact | SHA-256 |
|---|---|
| Release 0.4.5 | `b277597cafb4923cfe5a8e5d5ef6af1e59512509d6620d9c36ca94d024afbf64` |
| Integrated profiling wheel | `4452910494c95c99ebb26e7b76b78d2a4f1b670c72c311930ef98265e702b45f` |
| Admission control | `08788aa27fc4fd1ee0159edb24d039bc72484430a29229d50249701fde20caa3` |
| Admission candidate | `2d099b44b97582ec753b7c6c5d4f132a5a6c83616c43efa2de5779b49d97ad07` |
| Cached archive prefix | `5a0f2da62637054c0caac88fdcfaf728b1be551e942f2ba0ad865321001671ef` |

The release environment loads the native module from
`release/venv/lib/python3.12/site-packages/escapement/_native.abi3.so`
under the scratch root. It shares the existing Acquirium dependency
installation via a path file. The smoke script ran outside the checkout.

| Check | Result and local evidence |
|---|---|
| Rust release | 70 library, 372 integration, one bundled Parquet and four policy tests passed in `suite.log`. Benicia and the Linux fault probe passed in `ignored.log`. The separately timed reader fixture passed in `through.log` |
| Static checks | Formatting, diff checks and Clippy with warnings denied passed, including the profiling and rebuild configurations |
| Python | 32 binding tests, 47 replay tests, version check, tanks example and wheel smoke passed. See `bind.log`, `unit.log`, `tanks.log`, `wheel-smoke.log` |
| Replay smoke | `release/mixed` used four outstanding receipts and `release/bulk` used 16. Both reopened. The 250,000-key delete retained all prior answers under both sealing policies in `check-rewrite.log` |
| Acquirium | 1,538 passed across `verified-app-a.log`, `host-app-b.log` and `host-app-c.log`. Four optional cloudpickle and Pyomo tests skipped. Three migration rehearsals passed in `migrate-host.log`, including the isolated layout 8 source |

One Acquirium test originally read an empty bucket. Its saved epoch
reports showed the activation building at epoch 2, the initial input
at 3, the live pass at 4 and eight derived changes in the build at 5.
The bucket and version tests now wait for the initial plan build before
testing live writes. All 75 tests in that group passed on rerun. Other
groups and migration used the identical application code at `117bbd66`.

Run the workspace checks with `ESCAPEMENT_PYTHON` pointing at the
Python 3.12 environment with PyArrow and Polars. Run the timing fixture
alone under the shared benchmark lock.

```sh
cargo test --locked --offline --release --workspace --features escapement/bench -- --test-threads=4
cargo test --locked --offline --release -p escapement --features bench --test escapement -- --ignored recover_file_errors newest_readings_at_benicia_scale --test-threads=1
cargo test --locked --offline --release -p escapement --features bench --test escapement -- --ignored reader_throughput --nocapture
cargo clippy --locked --offline --release --workspace --all-targets --no-default-features --features escapement/bench -- -D warnings
```

The populated trial reuses a completed archive and checks recovery.
The extended 256-seed oracle, production-size staging headroom, a
deployment-scale migration rehearsal and full mixed-load acceptance
remain open. Keep PostgreSQL deferred. No deployment or promotion
of the experimental scheduler follows from these results.
