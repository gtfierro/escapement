# Layout 10 readiness check on Neutra

**Hold production cutover.** The packaged hourly cleaner now matches
the independently reconstructed output for every archived binding.
Backup and migration exercise different guarantees. An Escapement
backup preserves epochs and receipts. The external migration imports
current source readings and rebuilds derived data. Neither a backup of
the earlier replay nor a direct transform comparison exercises a full
migration with the corrected cleaner.

## Layout and interfaces

The candidate uses the engine and binding sources from Escapement
`8b20e3e1720f9d0f23b384601030fce9163ac871`. This review fixes the
following layout and interfaces for that candidate. It supersedes the
proposed names in the [initial handoff](contract.md). No production code
or settings changed in this check.

| Area | Reviewed implementation |
|---|---|
| Catalog | [Publisher tables](../../crates/escapement/src/store/duck.rs), [routing and lifecycle tables](../../crates/escapement/src/store/duck/catalog.rs) and [segment tables](../../crates/escapement/src/store/duck/segments.rs) define 23 fixed tables plus one generated table per native span. Open checks the layout, singleton rows, ID high water, lifetimes, partition policy, spans, manifest and range coverage before collection. |
| State | `store_state` holds layout 10, P, R, applied sequence and G. `log_state` tracks accepted sequence independently. `upkeep_state` holds S and a directory-wide V. The engine computes eligibility and tracks its oldest in-flight log pin in [upkeep](../../crates/escapement/src/upkeep.rs). Retired names remain addressable by immutable ID. |
| Storage | A null native table in `spans` denotes sealed coverage, even when empty. `segments` owns file identities and `stream_ranges` owns the sparse index. The two cleanup queues preserve file identity across failed swaps and pending removal. History holds closed versions. The ordered change log can contain tombstones. |
| Reads and swaps | [Generations](../../crates/escapement/src/store/duck/generation.rs) takes the shared gate, establishes the database snapshot, then registers V. The directory writer stages files before taking the exclusive gate. Its swap commits the index, retirement records and caller's logical changes together. Release uses only the pin map. Retention and file pins remain separate. |
| Maintenance | `Upkeep::maintain_once` reports progress. `physical` and `backlog` expose state. `settle`, `seal` and `collect_retired` are available on DuckStore. The rewrite primitive is internal. Offline repack creates a separate directory. It does not implement a public tool for arbitrary time repartitioning. |
| Policy | [StoragePolicy](../../crates/escapement/src/store/policy.rs) persists width and Monday origin. Defaults are 56 days each for width and seal age, eight groups, one million changes for the trigger and settlement target, and 30 days of retention. Whole epochs can exceed the target. The proposed four-million-row rewrite cap is absent. Spill and staging reserve are separate opt-in controls. |
| Packaging | The Rust default feature set is empty. Python disables Rust defaults. DuckDB bundles Parquet and JSON, and runtime extension auto-install and auto-load are off. PostgreSQL remains on layout 9. The Rust dev dependencies still include PostgreSQL clients. All-features CI, TimescaleDB and platform jobs outside Linux remain unverified. |

The [initial baseline](integration.md#first-dispatch-verification-on-neutra)
had 18 DuckDB contract tests. The current suite has 19. The release
codec test uses an empty extension directory, both payload kinds,
Zstandard, actual footer metadata and a readback. Policy tests cover
nondefault widths, boundary times, eligibility, invalid options and
refusal of PostgreSQL URLs.

## Independent physical checks

The [new fixture](../../crates/escapement/tests/store/layout10/physical.rs)
compares every retained epoch after physical transitions to a map of
source snapshots. It independently enumerates native and active Parquet
rows with duplicates intact, history intervals and the entire unsettled
suffix. Pruning can advance ahead of settlement. A forced error after
log deletion must roll the swap back. Reopening before retry must still
show the original generation's rows and newer pending changes.

The [regrouping test](../../crates/escapement/src/store/duck/hybrid_tests.rs)
swaps two sealed stream groups into three time ranges. A reader opens
the old files after the swap. A correction published during preparation
then changes only the affected range. Reopen verifies the original
version starts, both retained epochs and both unchanged files. This
uses internal staging and swap helpers under controlled test ownership.

The final run verified 96 of 96 combinations, seeds 0–31 with sealing
disabled, immediate and delayed. Each replay has ten epochs, five
hand-written and five generated. This complements the earlier
[76,800 source checkpoints](phase1-correctness.md). The separate
lifecycle run below combines plan changes with stream retirement.

## Stream retirement and failure recovery

The [lifecycle tests](../../crates/escapement/tests/engine/retirement/lifecycle.rs)
passed all 96 traces across seeds 0–31 and three layouts (native,
sealed and mixed). Eight workers took 58 seconds on Neutra. Each trace
keeps one sum live, changes its bucket width and retires a second sum
three times. The name returns twice as a derived stream and finally as
a source. That gives 288 ownership changes. The order of corrections
and revisions, correction values, flushes and restarts vary by seed.

- Retained snapshots preserved the old owner and the gap before reuse.
  After releasing them and pruning, the old snapshot was rejected.
  Reissuing the request returned the same receipt. A separate map
  computed expected sums, and a direct scan of the active Parquet files
  and native tables checked every ID, timestamp and value after cleanup,
  preserving duplicates.
- Cleanup returned an injected error before unlink, after one unlink
  and after directory sync. Both cleanup records survived all three
  cases. Retry cleared the fault and records without another swap.
- Three child processes exited just before the first swap committed,
  just after commit and after the first unlink. The first open saw
  zero, one and two committed swaps respectively. Two opens and a
  subsequent correction verified the new owner, receipt and sums.
  Cleanup preserved unrelated files and the source manifest.
- The regrouping fixture verified Snappy input and Zstandard output
  in every column chunk. It rejected a byte-identical replacement
  inode and a second install with a stale generation. Startup refused
  missing, truncated, substituted and digest-mismatched live files
  before collecting retired files.

These short manual traces use four input timestamps and a fixed plan
family. They complement the longer source oracle and the concurrent
build tests. Process exits and injected I/O errors exercise recovery
without establishing hardware power-loss behavior.

## Hourly and application checks

Acquirium `31c932eec870c528df03f983a506a7202ec96e0f` passed all
49 selected tests. These include both migration rehearsals, failure
recovery, the batch adapter, Escapement core and manager value kinds.
The sandbox run stalled in the first legacy endpoint test and was
stopped. The successful local run used the Phase 1 release environment
and isolated legacy interpreter. All fixtures were disposable.

The [packaged adapter](../../benchmarks/layout10/check_hourly.py) processed
1,673,230,934 archive readings in 203.5 seconds with eight processes
and one Polars thread per process. All 30,079 outputs matched the
[audit predictions](hourly-audit-2026-12-16.md), with 1,661,503,839
readings in 28,734 nonempty streams and 1,345 empty streams. The
comparison checks counts and ordered digests. The audit shares Polars
reductions with the application. This is not a full scalar comparison
or a timing of engine scheduling, persistence and publication.

## Backup and fallback

The [backup rehearsal](../../benchmarks/layout10/qa/restore.py) used a
private copy of the closed [Phase 2 store](phase2-2026-12-15.md) and the
installed candidate. The copy held 42,062,584,991 bytes. The backup held
15,421,152,415 bytes before the first new write. The difference includes
reusable catalog space. Both directories must fit during a restore.
The rehearsal used a 16 GB DuckDB limit and disabled time-based pruning
to keep the reference epoch available. Its 326 seconds include copying,
backup, verification, two opens and disposal. Other tests ran concurrently.

- At epoch 80,494 the source and restore had identical row counts, XOR
  and summed DuckDB hashes in all 27 tables. These included 250,596,637
  native rows, 46,302 request identities and 626,892 stream ranges.
  Both copies independently matched every manifest SHA-256 for 470
  Parquet files. The history and pending queues were empty, so separate
  small fixtures cover those nonempty cases.
- With the original private path unavailable, a write on the relocated
  restore produced receipt 46,303 and reached epoch 80,496. The second
  open returned the same receipt for the same request with no advance.
  Both passes verified the payload and its absence at the backup epoch.
- The small external migration tests keep the legacy service fenced,
  verify source data and rebuilt values, then apply the acknowledged
  correction to the fallback before trusting it again. This covers one
  controlled delta. No production data, service or routing changed.

## Operating envelope and decision

In the earlier full replay the peak sampled workspace was 49.1 GB,
including a peak of 1.87 GB of spill. Peak process-tree RSS was 37.9 GB.
Import took about 82 minutes. The full run, including two builds and
verification, took about 6 h 56 min. These observations are planning
inputs for that replay shape only. Reserve room separately for the
legacy backup, staged destination, verification copy, spill and WAL.

During each plan build, live source observations had medians of 178 and
109 ms respectively. Waiting for fully built results took about 149
and 121 minutes at the median. Do not promise fresh derived results
until the builds finish. Afterward the 6,000-write steady interval and
all nine 1,000-write idle, settlement and pruning intervals sustained
10 Hz, with at most 87 ms catch-up after the final offer. The short
[checkpoint study](checkpoint-cycles-2026-12-16.md) gives separate
native commit timings.

| Gate | Decision for the local DuckDB candidate |
|---|---|
| H0 | PASS for the reviewed schema, interfaces, baseline and bundled codec on Linux |
| H1 | PASS carried forward for both crossing tests |
| H2 | PASS for the local lifecycle, physical row, source oracle and concurrency checks |
| H3 | PASS for the tested Linux recovery, recompression, cleanup, backup, repack and consumer fixtures. See the platform limits above |
| H4 | OPEN for end-to-end verification with the corrected transform and independent comparison. The archived store still contains the previous implementation |
| H5 | HOLD. The [rollback rehearsal](rollback-2026-12-16.md) passed locally. The frozen legacy archive has six unpublished requests. A deployment rehearsal still needs a drained backup and verified fence |

The next large run should use the corrected packaged cleaner and compare
the full engine output against the frozen prediction. Preserve the old
service and capture any writes past the migration watermark. If there
is no verified way to replay every acknowledged delta, stop writes and
restore the new store instead of serving the stale fallback.

## Evidence and reproduction

Local evidence is in `.claude/layout10-validation/readiness` in the
main checkout on Neutra, December 16, 2026, starting at 08:43 MST.
The harness builds on `4fa1e85`. The wheel SHA-256 is
`a90cc4ecc77d8dcd3ee980ed9516aac24d1c48e65e1bc2651cc190d26f8b0021`.
The installed module hash is recorded in `backup.log`. The final Rust
integration binary SHA-256 is
`a9d25b731b06994452c4b9cc4e839cf5b3cd59880653559ffde47b24fe27cdb5`.
The DuckDB contract run used the initial binary before moving the seed
parser into the shared fixture to preserve standalone compilation.

Use the [QA commands](../../benchmarks/layout10/qa/README.md) for the
physical checks, adapter and backup. Use the [candidate instructions](phase1-candidate.md#reproduction)
for the wheel and consumer environment. Run the two rehearsal files
alongside `test_batch_transforms.py`, `test_escapement_core.py` and
`test_manager_value_kinds.py` under `tests/unit` for the selected consumer
suite. The local Rust commands use the locked offline release profile,
`-p escapement --no-default-features --features bench`.

| Evidence | Result |
|---|---|
| `adapter.log`, `all.jsonl` | All adapter comparisons passed. Output SHA-256 `228c8e5be160d57959530ff38c593924f9bc4534bfa494b2c6b8e09b0ae500d7` |
| `backup.log`, `backup/{source,restored}.json` | Both inventories have SHA-256 `b97d2d6d5817f4f2875bd3960de97da8e3331f9ab09ed80f8bb605df958eaee4` |
| `lib-all.log`, `duckdb-contract.log`, `policy.log` | 71 library, 19 DuckDB contract, four policy and one Parquet test passed |
| `final/physical-*.log`, `final/related.log` | 96 policy replays and 32 related integration checks passed. Two opt-in tests ran separately |
| `final/io.log`, `final/oversized.log` | Linux ENOSPC and ambiguous sync recovery, then oversized sealed correction and retry |
| `bind.log`, `wheel-smoke.log`, `app-host.log` | 34 binding tests, external wheel smoke and 49 consumer tests passed |
| `replay.log`, `sampling.log`, `repack.log` | 51 replay tests, four sampling tests and both repack fixtures passed |
| `clippy-all.log` | All Rust crate targets passed Clippy with warnings denied |

### Reproducing the lifecycle checks

The local QA run used the test changes in this revision on top of
`f6c1ed16e11d5f15418b86740342e2451523ae3e` with the same engine sources.
Logs are under `.claude/layout10-validation/lifecycle/final` in the main
checkout on Neutra, December 16, 09:06–09:11 MST. The integration runner
SHA-256 was `f9f2f98c0f14d050a54ff2aa68c629eccc491d4100fbf98e60e28d5e47b224e8`.
This Rust-only follow-up used disposable stores. The wheel, consumer
and archive results above are carried forward.

```sh
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib -- --test-threads=3
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement --no-run
# Set runner to the integration executable printed by Cargo.
ESCAPEMENT_LAYOUT10_PROFILE=short "$runner" --exact engine::retirement::lifecycle::revisions_preserve_each_owner_across_retirement --nocapture
"$runner" engine::retirement engine::plan_change engine::lease_race engine::duration engine::overlap engine::staggered --test-threads=3
"$runner" store::layout10 engine::layout10_crash engine::backup --test-threads=3
"$runner" --ignored --exact store::layout10::durability::io::recover_file_errors --nocapture
"$runner" --ignored --exact store::layout10::resources::oversized_sealed_correction_retries_after_spill_limit --nocapture
```

The short command above runs seeds serially. The timed run set
`ESCAPEMENT_LAYOUT10_SEEDS` to eight disjoint ranges from `0..4`
through `28..32`. Each `seed-*.log` had all 12 expected completions
in order. See `matrix.log` for elapsed time and `lifecycle.log` for
crash phases. The library, related engine and durability runs passed
71, 14 and 25 tests respectively (`lib.log`, `related.log`,
`durability.log`). Both opt-in cases passed separately (`io.log`
and `oversized.log`), including a retry of 2.5 million corrections
after a spill limit failure. Formatting and Clippy passed.
