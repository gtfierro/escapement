# SQLite storage experiment for Escapement 0.2

**Yes.** A SQLite-backed store can dispense with Escapement’s archive-file
leases and block-directory syncing while preserving the snapshot contract.
The replacement Parquet blocks must retain every version a supported
snapshot can read. The Linux run verified that an epoch-1 snapshot could
read its values for the first time after another process replaced both
blocks, returned their pages to SQLite’s freelist, and truncated the WAL.

## What the experiment exercised

- Process A published `(10, 20)`, captured an unread snapshot, and closed
  its engine. Process B accepted the correction and prepared `(11, 22)`.
  Fresh readers still saw `(10, 20)` during preparation and immediately
  before commit.
- B committed both replacement blocks, their directory entries, deletion of
  the old blocks, and epoch 2’s applied inbox position together. With B
  still open, the test verified that both old BLOB rows were gone and
  SQLite had freed their pages. A then read `(10, 20)` from epoch 1 while
  a fresh epoch-2 reader saw `(11, 22)`.
- Killing B before commit left epoch 1 visible and the correction pending.
  Reopening and publishing applied it once. Killing B just after commit
  recovered epoch 2 and an applied position of 2, with no pending work.
  Both cuts recovered a complete source and derived pair.
- A separate subprocess test verified that an idle owner excludes a
  second engine while snapshots remain readable. A further check rejected
  a different database created at the same path.

## Lifetime and platform details

The prototype uses the existing Parquet codec for two streams with one slot
each and computes the synchronous value as twice the source value. A
snapshot keeps the canonical path, a persisted database token, and its
epoch. Each read fetches the current block BLOBs in a short read-only
transaction, then decodes them after releasing the transaction. Holding an
idle snapshot therefore consumes no SQLite connection or WAL reader slot.

Bundled SQLite uses WAL with `synchronous=FULL` and `fullfsync=ON`, which
requests `F_FULLFSYNC` where macOS supports it. SQLite owns the WAL and
shared-memory sidecars. The prototype uses the same `.owner.lock` and
`File::try_lock` pattern as DuckDB for scheduler ownership. The Rust code
uses the same path on all platforms. The crash tests disable automatic
checkpointing so the parent controls the post-commit checkpoint boundary.
They exercise process termination. [SQLite durability and sync settings](https://sqlite.org/pragma.html#synchronous)

## Verification

Linux x86-64 passed all five checks and the worker entry point with
`cargo test --locked --lib store::sqlite_experiment::tests`. The existing
recovery suite also passed all 17 entries with
`cargo test --locked --test recovery`.

Windows and macOS were unavailable. Run the focused command on those
systems or check the existing `Test (windows-latest)` and `Test (macos-15)`
CI jobs, whose Rust suite includes these tests.
