# Layout 10 integration ledger

[Dispatch](../../IMPLEMENTATION.md) · [Contract](contract.md) · [Gates](acceptance.md)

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

The QA branch has a pending commit `e1c120b` for transition counts.
Integrate it with the SQL and trait change. It would deliberately fail
the old replacement-count rule if picked alone.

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
