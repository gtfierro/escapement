# Phase 1 resource trial for a large sealed correction

A 2,500,000-key correction of a 4,000,000-row sealed group survived a
DuckDB spill failure and completed in a single swap after reopening with
more spill space. The settlement target remained 1,000,000 changes. The
failed attempt left the original generation and all pending changes
available to readers.

## Measurements

The [release probe](../../crates/escapement/tests/store/layout10/resources.rs)
ran on Neutra on December 15, 2026 with engine revision
`8b20e3e1720f9d0f23b384601030fce9163ac871`. The test held the shared
benchmark lock and used two DuckDB threads on CPUs 6–7. Both attempts
used a 256 MiB DuckDB buffer manager limit and a 64 MiB staging reserve.
Only the spill limit changed. The maintenance timings exclude fixture
construction, reopening and verification. The complete test took
17.11 seconds. The run log is in
`.claude/layout10-validation/phase1/resources/oversized.log` on Neutra.

| Spill limit | Result | Maintenance time | Sampled peak spill bytes | Sampled peak process RSS bytes | New Parquet bytes |
|---|---|---:|---:|---:|---:|
| 1 MiB | DuckDB refused a spill allocation | 0.61 s | 0 | 369,647,616 | 0 |
| 2 GiB | One complete settlement and swap | 3.05 s | 407,339,008 | 465,866,752 | 15,852,941 |

The original file occupied 15,805,286 bytes. After rename, both files
coexisted in the segment directory for a total of 31,658,227 bytes.
The probe checks the replacement length after file sync, after rename
and against committed Parquet accounting. The first two observations
measure the same file. Adding them would double count it. Neither the
catalog nor its WAL is included in these file lengths.

The sampler reads DuckDB's configured temporary directory and Linux
`VmRSS` every 5 ms during maintenance. The peaks can occur at different
times and brief spikes can fall between samples. For example, DuckDB
reported 800 KiB in use when it refused a further 256 KiB allocation
on the first attempt. The sampler missed that short-lived spill.
Process RSS includes allocations outside the DuckDB buffer manager.
The staging reserve checks free space on each side of a Parquet write.
A single write may cross the reserve before the second check. Leave
additional space for the catalog, WAL and old files held by readers.

## What the test covers

One stream contains deterministic numeric samples at distinct event
times. The correction negates the first 2.5 million values. Fixture
setup creates the epoch records through the public API, inserts the
corresponding log rows with SQL, and immediately reopens the store to
reconstruct the backlog. The measured steps use ordinary maintenance,
including prefix selection, settlement, staging and collection.

The probe checks all 6.5 million versions through the public store API
in five states. It checks the pending correction, the failed attempt,
the reopened store, the successful retry and a final reopen. Each check
compares stream, time, value and both lifetime boundaries in order.
After failure the first epoch remains settled and the entire second
epoch stays in the log. After retry the generation advances by one,
the log empties, and one sealed file remains.

This fixture exercises a large single-stream numeric rewrite. Text
values, corrections spanning many groups and long-lived reader pins
can have different resource requirements. The successful spill limit
is a tested setting for this input. The minimum required space and a
general deployment default remain unmeasured.

## Two groups through the public Python API

The [installed wheel check](../../benchmarks/layout10/check_headroom.py)
uses 40 public writes of 100,000 readings to create one numeric stream
and one UTF-8 text stream with identical timestamps. After a seal it
submits a single delete for the first 1,250,000 keys of each stream.
The 1 GiB buffer limit, 2 GiB spill limit and 1,000,000-row settlement
target stay fixed. Setting the reserve to the maximum unsigned 64-bit
integer forces a refusal without consuming host space.

The refusal surfaced in both `flush()` and `upkeep_fault`. The generation
stayed unchanged, all 2,500,000 changes remained pending and readers
could query both epochs. Reopening with a 64 MiB reserve produced a
single cut and a single swap covering two replacement files with a
combined length of 2,587,647 bytes. Each stream kept 750,000 readings.
Hashes of stream contents matched the independent input hashes for the
original and corrected snapshots after refusal, after retry and after
the final reopen. See `release/headroom.log` under the same evidence root.

This checks a refusal before writing. The Linux fault test separately
interrupts the second file during COPY. The reserve can be crossed by a
single in-progress write or a concurrent allocation. DuckDB spill and
the catalog can also consume free space outside these checks.

## Reproduction

Use an isolated scratch directory with the [acceptance headroom](acceptance.md)
and the shared lock on Neutra. Substitute the test executable path printed
by Cargo for `$TEST_BINARY`.

```sh
cargo test --locked --offline --release -p escapement --features bench --test escapement --no-run
flock -n /home/gabe/data/escapement-bench.lock taskset -c 6-7 "$TEST_BINARY" \
  --ignored oversized_sealed_correction_retries_after_spill_limit --nocapture --test-threads=1
```
