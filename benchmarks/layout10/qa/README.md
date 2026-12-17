# Layout 10 failure schedule

These cases pin down the order of events and the durable side of each
boundary in a layout 10 store. A callback unit test verifies the harness
only; a check needs the named events in an actual store. The
[acceptance matrix](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/acceptance.md) used for Escapement 0.5
is kept at commit `08a82cd`.

## Running the checks

### Offline disk reclamation

Use a Python environment with the rebuilt Escapement extension and PyArrow.
The following check creates two disposable stores, each with 30,000 text
readings. It checkpoints, removes the first 29,000, prunes their history
and repacks. It runs once with native spans and once with immediate
sealing. It verifies both copies, including the exact Parquet filenames
and digests, all surviving values and the filesystem allocation reported
in bytes. Run on a POSIX filesystem with block accounting.

```sh
uv run --offline --no-project --python "$PY" python -B benchmarks/layout10/qa/repack.py
```

The two JSON records report independent results. Compare
`before.on_disk_bytes` with `after.on_disk_bytes` for the effect of
switching to the replacement. Both copies occupy disk until an operator
retires the original. The fixture intentionally has high deletion volume
and does not predict the savings of a real deployment.

### Logical replay

The standalone source oracle is independent of Escapement and DuckDB.
It checks the five hand-derived checkpoints, 32 deterministic histories
of 100 source batches, and reconstruction of each intervening state.

```sh
rustc --edition 2024 --test -D warnings crates/escapement/tests/store/layout10_oracle.rs -o /tmp/escapement-layout10-oracle
/tmp/escapement-layout10-oracle
```

Use the integrated branch for engine tests. The default replay is a
small disk smoke test. The short and extended profiles exercise the same
ordered operations against all three sealing policies, with reopens at
the midpoint and the end. The seed, step count and policy are printed
on failure. Keep the failing trace and reduce it to a regression.

```sh
cargo test --locked --release -p escapement --no-default-features --features bench --test escapement layout10
ESCAPEMENT_LAYOUT10_PROFILE=short cargo test --locked --release -p escapement --no-default-features --features bench --test escapement common::fixture::layout10::disk_history_matches_hand_and_seeded_traces -- --exact
ESCAPEMENT_LAYOUT10_PROFILE=extended cargo test --locked --release -p escapement --no-default-features --features bench --test escapement common::fixture::layout10::disk_history_matches_hand_and_seeded_traces -- --exact
```

The short profile uses 32 seeds, the extended profile 256. Both use 100
checkpoints per seed. A successful logical replay does not demonstrate
that any files sealed. Verify the physical assertions separately.

## Where the callbacks belong

Use one callback per store through `Options::hooks` on the bench build.
Call `pause(name)` in `tests/engine/layout10_crash.rs` for a one-shot
barrier. Install the returned callback before opening the worker store.
Use `gate.wait()`, perform the concurrent operation, then `gate.resume()`.
Arm only after setup traffic, or install the callback on reopen.
For a returned error use `fail_once(name, kind)` and keep it installed
through retry. Never block a worker while awaiting progress that itself
requires a lock the worker must hold.

| Phase | Arm and wait | Competing operation and required evidence |
|---|---|---|
| `read.snapshot` | Immediately after the state SELECT inside the shared generation gate, before registering V | Have a prepared swap attempt exclusive acquisition. Prove the gate is busy with a try-lock or a deterministic acquisition witness. Release the reader, then verify the old file stays protected |
| `read.paths` | After registering V and selecting immutable paths, outside the gate, before opening the files | Swap an unrelated group at V+1, then replace the selected path at V+2. Check the old path still exists and reads correctly. Drain the reader, retire and verify eventual removal |
| `stream.full` | After filling the bounded output channel, before a blocking send | Cancel the consumer. Release the callback from another thread. Bound the join and check the physical pin is released |
| `settle.cut` | After selecting S′ through Q3, before physical preparation | Publish Q4. Let the Q3 settlement commit. Inspect the exact remaining log and recheck all retained Q values |
| `build.pinned` | Hold A immediately after registering its eligibility pin | Let B at a newer E finish first. Drive live changes and force settlement. Check S ≤ A's pin, release A, then verify drain. Repeat after fault and discard |
| `lease.admit` | In the floor-admission critical section after validating an old epoch | Race a floor move with this admission. Release the admission and verify the acquired epoch stays readable until release. Reverse the order and require rejection below the committed floor |
| `backup.pinned` | After the catalog snapshot and file pin are fixed | Publish, swap, then move retention. Resume the copy, move the backup elsewhere and check the pinned state with the source inaccessible |

## Subprocess exit cases

Create a new disposable store for each phase. Never point the crash
worker at a service directory. Save expected receipt identity, epoch,
sequence, prefix S, generation V, paths, checksums and source versions
in the parent. A test child must exit with the designated code at the
selected event. A panic, timeout, missing event or zero-test filter fails.
Reopen twice **before** retry and assert a single complete state. Retry
the original request, then make an unrelated write and physical rewrite.
The publication test already drives this protocol for source commits.
The replacement and backup tests in `tests/store/layout10.rs` exercise
the file boundaries below. The [durability review](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/durability-2026-12-14.md)
lists additional race and platform checks that remain open.

| Exact event | Expected recovery |
|---|---|
| `publish.before_commit` | Old epoch and applied sequence. Pending payload available and receipt has no epoch |
| `publish.committed` | New epoch and applied sequence before cache updates. Receipt identifies that epoch and retry never duplicates it |
| `stage.before`, `stage.registered`, `stage.written`, `stage.synced`, `stage.renamed`, `stage.dest_synced`, `stage.dir_synced` | Old S and V, old manifest and entire log. Unreferenced files may be collected. Repeat on the second file of a multi-file replacement, simulating a full filesystem |
| `swap.history`, `swap.index`, `swap.log_deleted`, `swap.before_commit` | Transaction rolled back. Old S and V, manifest, index, history and log match the pre-swap image |
| `swap.committed` | New S and V, or unchanged S for a pure rewrite. All replacements and index rows visible. Exactly the suffix remains. No cleanup may remove a committed path |
| `gc.before_unlink`, `gc.unlinked`, `gc.dir_synced` | The retired path can be present or already gone. Repeated cleanup preserves every current file. Inject PermissionDenied on the first unlink, observe the fault and verify retry |
| `backup.pinned`, `backup.copied`, `backup.before_publish` | Source intact, destination absent. A private staging directory cannot masquerade as a completed backup |
| `backup.published` | Independently reopenable destination with its own catalog and exact pinned files. The original may continue to advance |

A process exit exercises recovery from a dead owner. The durability
review must still check file and directory sync ordering under power loss.

### Physical rows under retention and retry

The [physical replay](../../../crates/escapement/tests/store/layout10/physical.rs)
uses the same seed selection as the logical replay. Every seed has five
fixed epochs and five generated epochs. Keep the histories short here
because each new cut, floor, successful seal and reopen triggers checks
of every retained epoch. The inspector reads every active native table
and manifest file directly, without filtering through the sparse index.
It compares multiplicities, values and original version stamps. It also
reconstructs both the history and the exact unsettled log, including
deletions. A rolled-back prefix must survive reopen with its suffix.

```sh
ESCAPEMENT_LAYOUT10_PROFILE=short cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement store::layout10::physical -- --nocapture
```

For eight workers, build the executable once, then run the same filter
in eight processes with `ESCAPEMENT_LAYOUT10_PROFILE=short` and disjoint
`ESCAPEMENT_LAYOUT10_SEEDS` ranges from `0..4` through `28..32`.
Require a passing test and three distinct completion markers per seed.

### Full packaged hourly comparison

Use the two [audit exports and predictions](https://github.com/gtfierro/escapement/blob/08a82cd4f276c1ada8eaea35054ccc90c9418333/docs/layout-10/hourly-audit-2026-12-16.md)
from the completed mixed replay. Set `APP` to the matching Acquirium
checkout and `PY` to the release environment. Use a fresh output path.
The script loads trusted local transform code. The output records the
digest or empty result of each output, plus its source row count.

```sh
export PYTHONPATH="$APP/src:$APP:$PWD/benchmarks/layout10"
POLARS_MAX_THREADS=1 OPENBLAS_NUM_THREADS=1 uv run --offline --no-project --python "$PY" python -B benchmarks/layout10/check_hourly.py \
  --audit "$PHASE2/hourly-audit" --script "$APP/scripts/transforms/hourly_outliers.py" --output "$SCRATCH/all.jsonl"
```

This runs the packaged batch function outside the engine. A partial JSONL
file can survive an error. Require exit code zero and the verified totals.

### Recover a backup of the mixed replay

Set `PHASE2` to the validation directory containing `full-hybrid` and
`WHEEL` to the release artifact installed in `PY`. Keep the Python path
from above. Allow space for two private copies plus at least 65 GB.
The input must be a trusted, closed replay with a fully drained log.
The backup command operates on a private copy under the benchmark lock.

```sh
uv run --offline --no-project --python "$PY" python -B benchmarks/layout10/qa/restore.py \
  --source "$PHASE2/full-hybrid" --wheel "$WHEEL" --output "$SCRATCH/backup"
```

This script compares all table counts and order-independent fingerprints
plus every segment's SHA-256. The source and backup change names before
the restored engine opens. Retention is disabled for this rehearsal to
keep the recorded historical epoch readable. Both private stores are
temporary. Keep the two inventory JSON files and the command log.
