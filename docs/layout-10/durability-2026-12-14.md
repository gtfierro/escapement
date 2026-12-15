# Layout 10 durability review · 2026-12-14

Base `dc8a5d1`, changes `3c9a103` and `f339033`. This review covers
DuckDB directory stores and disposable Rust fixtures. It leaves H2 and H3
open. [Acceptance criteria](acceptance.md) require separate evidence for
a release candidate.

## Ownership and ordering

At the base revision, GC could unlink any regular file found at a retired
name. An interruption after unlink and a different file at that name on
restart were enough. A failed COPY could also drop a temporary path that
had changed owners. The regression tests in
[hybrid_tests.rs](../../crates/escapement/src/store/duck/hybrid_tests.rs)
exercise both paths.

* **Preparation.** A second connection commits the staging identity before
  COPY. The journal owns cleanup from then on. The writer syncs the file,
  checks ordered keys and footer counts, hashes the bytes, installs a
  unique name without replacement, then syncs the destination and staging
  directories. It checks the input and output identities again before
  acquiring the generation gate.
* **Publication.** The swap checks the expected generation and input IDs.
  Its transaction pairs each retirement with its observed identity in
  `staged_segments`. It installs the manifest and index, removes new-file
  tickets and commits any settlement history, native edits, prefix deletion
  and cursor update together. Readers register under the shared gate.
  A commit error authorizes no immediate deletion.
* **Recovery.** Open validates the catalog and live files before cleanup.
  Orphan collection excludes all active and retired IDs. GC waits for
  older generations to drain, checks the identity again, syncs affected
  directories and forgets the paired records in one transaction.
  A legacy retirement without an identity or a replacement with a
  different identity leaves the bytes in place and drains the record.
  Such bytes may need manual review. No catalog migration is required.
* **Backup and repack.** The copy pins a single snapshot, syncs each
  referenced file, strips both cleanup queues, checkpoints and detaches
  the catalog, then reopens the copy. Repack also compares tables. The
  writer syncs the catalog and directories before publishing the name,
  then syncs the parent. A final parent sync failure can leave a verified
  destination with uncertain durability. An interrupted copy may leave
  a private sibling directory.

## Evidence and open checks

| Gate | Evidence in the Rust fixtures | Still open |
|---|---|---|
| H1 | `crossing_stream_survives_replacement_and_relocation` holds the old path through two swaps and checks the Q4 suffix. `held_reader_survives_two_replacements_and_reopen` now invokes orphan collection while both retirements are pinned. | Repeat the full held-reader trace under automatic maintenance. |
| H2 | `settlement_budget_is_independent_of_the_wake_threshold` lets a two-row epoch exceed a one-row target. The large rewrite test covers 300,000 old rows. | [prepare_delta](../../crates/escapement/src/store/duck/settle.rs) materializes a whole prefix, and each touched cold group is materialized in full. No staging byte cap or disk headroom check follows from the row budget. Exercise a large single epoch under constrained memory and disk with crash and retry. |
| H3 | The replacement test exits at seven staging, five swap and three GC points. It reopens twice before retry, checks S, V, the log and retained values, then writes and rewrites again. A returned storage-full error after the second COPY tests rollback across groups. The backup test exits at four points and verifies independent restore. Backup and repack both exercise an outstanding retirement. | A simulated error after COPY does not fill a device. Exercise real ENOSPC, ambiguous commit I/O, cross-process lock contention, a swap during pin registration, cancellation on a full stream channel, and concurrent backup with swap and retention. |

The single-owner assumption excludes concurrent external mutation of the
directory. Linux and macOS cleanup opens parent directories without
following links. File identity uses device, inode and birth time where
available. Inode reuse without birth time and a racing leaf replacement
between the last identity check and unlink remain risks. Identity checks
do not detect in-place edits. Startup verifies the live file digests.
Process exits cannot establish power-loss behavior. Windows directory sync
and no-replace rename semantics outside Linux and macOS remain unverified.

## Reproduction

The integration branch took the changes as `f184c37` and `e099fd4`.
All 67 release library tests, 366 integration tests (including a separate
run of the ignored Benicia fixture), one bundled Parquet test and four
policy tests passed. The [integration report](closeout-2026-12-14.md)
records the exact revisions and evidence. Formatting and diff checks passed.

```sh
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib store::duck
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement store::layout10
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement engine::layout10_crash
```
