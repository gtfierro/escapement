# Layout 10 integration ledger

[Dispatch](../../IMPLEMENTATION.md) · [Contract](contract.md) · [Gates](acceptance.md)

## Directory-store integration · 2026-12-13 · Neutra

**Current scope.** The public DuckDB store uses layout 10 in this worktree.
Open a fresh directory whose parent exists. Never point it at the original
archive. The PostgreSQL schema stays at 9. The shared transition count now
counts a replacement once per key and epoch. This integrates the QA
expectations from `e1c120b`.

**H1 manual crossing.** The physical implementation starts at `6ca5e4b`.
The Rust test `store::layout10::crossing_stream_survives_replacement_and_relocation`
applies Q1–Q5 through the public store using an explicit evaluated cursor.
It compares retained ranges, numeric edge searches and versions to the
independent oracle. Q1 verifies a real Parquet footer, stream range and native
row. The Q1 stream pauses after path selection, Q4 publishes during the Q3
settlement and a second swap precedes reader release. The old file remains
readable, then collection reclaims both retired files. The backup and renamed
original both reopen with the full retained history.

The physical tests also exercise empty derived groups, unmodified neighboring
files, failed transactions, corrupted bytes, missing index rows and interrupted
collection. A separate process exits after file rename, before swap commit
and after commit. Each reopen must find one complete generation and the
expected log suffix. No production configuration enables these test hooks.

**Driver check.** `manual_driver_crosses_sealed_and_native_spans` repeats
the trace using real request receipts and the durable evaluator cursor after
each manual step. It checks the independent model on both sides of explicit
maintenance and again after reopening.

### Verification

The Rust storage implementation under test is
`b461b1d698894d04f340cec559caa48a90e13a68`. The additional driver test is
`7996c786fbab56e07040bdf8db7b7f1d3094ccd8`. The integration target is
`.claude/layout10-target` under the original checkout. The worker interpreter
is the Step 5 Python environment. Logs below are relative to
`../layout10-logs/` from this worktree.

| Run | Evidence |
|---|---|
| `full10e.log` | 54 unit, 344 integration, 1 bundled Parquet and 4 policy tests passed. The 14.5-million-reading Benicia fixture was ignored by default |
| `driver10.log` | All 11 layout 10 integration tests passed with the added driver fixture. This overlaps the preceding run |
| `bind10b.log`, `python10c.log` | 27 tests passed with the locally built extension and current Python source. Polars issued one FutureWarning. No wheel was tested |
| `clippy10.log`, `checkpg10.log` | Clippy clean with warnings denied. PostgreSQL feature compile check only |
| `h1-tree.txt`, `h1-python-tree.txt` | Both feature trees contain bundled JSON and Parquet support |

```sh
export ESCAPEMENT_PYTHON="$(realpath ../step-5/crates/python/.venv)/bin/python"
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib --test escapement --test layout10_parquet --test layout10_policy
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement layout10
cargo clippy --locked --offline --release -p escapement --no-default-features --features bench --lib --tests -- -D warnings
cargo check --locked --offline --release -p escapement --features postgres,bench --lib --tests
cargo build --locked --offline --release --workspace --no-default-features --features escapement/bench --lib --tests
export PYTHONPATH="$(mktemp -d)"
mkdir "$PYTHONPATH/escapement"
cp crates/python/python/escapement/__init__.py "$PYTHONPATH/escapement/"
cp "${CARGO_TARGET_DIR:-target}/release/lib_native.so" "$PYTHONPATH/escapement/_native.so"
uv run --no-cache --offline --no-project --python "$ESCAPEMENT_PYTHON" python -m pytest -q crates/python/tests
```

**Remaining gates.** H0 still needs the final engine interfaces and schema
review. Repeat H1 through automatic upkeep in H2. The manual store calls
require the caller to protect in-flight build cursors. An ordinary engine
currently accumulates changes without automatically settling them. Next,
register both build passes before choosing a cut, run upkeep on a separate
connection and test `flush` with a delayed evaluator and a pinned build.
Then implement stream retirement and duration retention. Keep H3–H5 open.
Unreferenced files left by interrupted staging still need safe reclamation.
Recovery testing, repack, the packaged wheel, consumer migration and full
bulk and mixed replay evidence remain incomplete. The test run gives no
throughput or storage savings estimate.

## Earlier work

The following dispatch describes the first build, before the layout switch.

## First dispatch · 2026-12-13

The starting SHA is `58f540f3a089fd10a04de3f82677949291b7c9c8`.
LEAD integrates on `scaling/step-4`. FILES, QA and REPLAY work in
sibling worktrees on `layout10/files`, `layout10/qa` and
`layout10/replay`. The initial Rust build uses the release profile and
integration-only target at `.claude/layout10-target` under the original checkout.
Each additional worktree needs its own target directory. The first
shared-target rerun used the FILES library without the integration
publication callbacks. Discard the results in `kickoff.log`. The
integration rebuild cleared Escapement artifacts while retaining bundled
dependencies. Feature inventories and test logs are in `../layout10-logs/` relative
to the integration worktree. Do not run timed workloads during builds.

The first build still opens the Step 5 schema. The policy and interfaces
below precede the layout switch. The H1 disk test must run on a fresh
layout 10 directory. Use the gate ledger in acceptance.md for signoff.

## Shared interfaces

- LEAD owns `store::Options.storage` of type `StoragePolicy` and
  `Options.hooks` of type `Hooks`. Rust durations here are UTC
  nanoseconds. Use `span(time)` only for previously unrouted times.
  Existing catalog boundaries always take precedence. Check
  `can_seal(span, now, flush)` only after the span has settled.
- QA and producers share a per-store callback `Hooks::at(phase)`.
  Under the bench feature, `Hooks::new(clock, phase)` takes two shared
  closures. The default clock is the engine clock. Hooks are never
  configured by an environment variable in the engine. Publication
  pauses at `publish.before_commit` and `publish.committed`. The latter
  is after durable commit and before the cache notification. Only the
  first can abort the transaction.
- FILES owns `duck::segments::TABLES` with `segments` and
  `stream_ranges`, and the helpers `segments::stage_sorted`,
  `segments::install` and `index::plan_scan`. Use the trusted input
  columns `stream INTEGER, event_time BIGINT, value DOUBLE, text VARCHAR,
  since BIGINT`. SegmentSpec uses kind, half-open event-time interval,
  inclusive first_stream and last_stream and target groups. The caller
  owns the encompassing transaction and the file retirement queue.
  CATALOG owns span coverage, including sealed spans with zero files.
  A newly occupied ID gap must not overlap either adjacent group.
- DURABLE creates `staging/`, `segments/sources/` and
  `segments/derived/` before staging, and owns recovery. FILES emits
  `stage.before`, `stage.written`, `stage.synced`, `stage.renamed`
  and `stage.dir_synced`. Read pauses are `read.snapshot` before pin
  registration and `read.paths` after lookup but before file open.
  Publication of replacements emits `swap.history`, `swap.index`,
  `swap.log_deleted`, `swap.before_commit` and `swap.committed` at
  applicable boundaries.
- QA's `tests/store/layout10_oracle.rs` provides `hand_trace(boundary)`,
  `seeded_trace(seed, steps)` and `Oracle::apply(epoch, ops)`. Use the
  actual receipt epochs. Compare key transitions, counting a same-epoch
  replacement once. Verify the query both before and after settlement.
- API and REPLAY use Python keyword arguments `partition_interval`,
  `stream_groups`, `seal_after`, `retention`, `change_log_rows`
  and `max_request_bytes`. Python durations use seconds. Preserve the
  4 MiB default request byte limit. Full replay can explicitly raise
  this to fit long stream names in 100k-row requests. Implement
  `engine.flush()` and expose `published`, `evaluated`, `eligible`,
  `settled`, `retention`, `generation`, `change_log` (rows),
  `sealed_files` and `upkeep_fault` in status alongside existing fields.
  These bindings are dependencies for real replay. Do not time an older
  wheel and attribute its results to the candidate.

## Build coverage

The default backend and binding select bundled DuckDB with JSON and
Parquet. PostgreSQL remains opt-in. The development dependency on the
PostgreSQL test server can still compile without enabling that backend.
`make test`, CI's workspace lint and tests, and the MSRV job still use
all features. The TimescaleDB job explicitly enables postgres. The
DuckDB-only release test commands in acceptance.md are the independent
layout 10 gate. Record results of all-feature jobs separately.

## H1 integration order

1. CATALOG defines the new initialization SQL alongside the existing
   request, epoch, plan and record tables. Use `upkeep_state` with
   `settled` and `generation`, `spans` with `kind, lo, hi, native_table`
   (NULL native_table denotes sealed), `change_log` with the same five
   columns as the segment input, and `retired_segments` with
   `file_id, path, kind, retired_at`. A tombstone has no value payload.
   Include `segments::TABLES` in the creation transaction. Store layout,
   routing width and origin independently from runtime policy. Keep the
   PG layout number unchanged. Change the accepted DuckDB layout only
   together with its new schema and directory opener.
2. DURABLE owns the generation gate and the retirement transaction.
   Take the maintenance writer before preparing a swap. Readers acquire
   the existing retention gate before the generation gate when both are
   needed. Within the generation gate establish the DuckDB snapshot,
   read V, then take the pin map mutex to register. A swap takes the
   generation gate exclusively and never waits for an engine lock.
   Release pins using the map mutex alone. Copy eligible retirement
   candidates while protected and unlink outside both gates. Never wait
   for an old reader inside a swap.
3. READ consumes `index::plan_scan` on the caller's pinned connection,
   binding `ScanPlan.paths` in order. WRITE and SETTLE reuse the same
   snapshot resolver and never open another transaction in it. Freeze
   the ordered publication result and Store maintenance signatures with
   the three owners before editing those callers.
4. The H1 fixture must observe sealed file IDs, pinning across an actual
   replacement, the retained Q1–Q5 histories, survival of a concurrent
   suffix and independent reopen. Reuse the QA helper functions and
   [phase schedule](../../benchmarks/layout10/qa/README.md).

## Outstanding at the first dispatch

- The DuckDB file path and layout 9 publication path remain active until
  the directory switch. The FILES code is exercised directly in Rust
  tests but has no engine callers yet. Expect unused-code warnings until
  READ, SETTLE and DURABLE are connected. Do not mask the warnings.
- Linux directory sync is the tested path. DURABLE must address Windows
  directory durability and verify it independently before claiming
  platform coverage.
- No candidate wheel, migration rehearsal, full replay or rollout has
  occurred. Leave H0 open until shared schema and all Rust interfaces
  are integrated. The default layout cannot pass H1 yet.

## First-dispatch verification on Neutra

The Rust source for these checks is at `96e204d`. Tests ran in the
release profile with locked offline dependencies. The full integration
log is `../layout10-logs/integration-only.log`. Reproduce with a fresh
target directory owned by this worktree.

```sh
cargo test --locked --offline --release -p escapement --no-default-features --features bench --lib store::duck
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test layout10_parquet
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test layout10_policy
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement layout10
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement store::contract::duckdb
```

The seven segment tests include a 500,031-row fixture checked both ways
against the input after reopen. The offline Rust codec test verifies
Zstandard, real footer metadata and both payload types. Four policy tests
cover routing, eligibility, validation and DSN refusal. Six QA tests
include a manual-engine disk replay and subprocess termination on both
sides of publication. The 18 existing contract checks cover the Step 5
DuckDB implementation.

The first dispatch left `e1c120b` pending for the SQL and trait change.
It deliberately failed the old replacement-count rule if picked alone.

All 36 focused Rust checks passed in the clean integration rerun on
Neutra. The tests exercise the Parquet helpers and existing engine
separately. The real native plus sealed crossing test remains outstanding.

Nine independent replay tests and a metadata-only preflight passed
at `698fc5e`. The preflight used CPython 3.12.14, recorded the local
asset inventory in `../layout10-logs/preflight.json` and did not open
the archive. Run the helper tests independently of a candidate wheel.

```sh
cd benchmarks/layout10
uv run --offline --no-project --no-cache --python /home/gabe/data/escapement-exp-2026-12-10/venv312/bin/python python -B -m unittest test_replay
```
