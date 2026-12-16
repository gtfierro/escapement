# Phase 1 extended correctness on Neutra

The [Phase 1 ledger](phase1-2026-12-15.md) tracks release readiness.
The [H2 and H3 criteria](acceptance.md) remain open. The extended run
covers randomized **source histories**. Separate tests control the races
and crash points.

## Pinned run

On 2026-12-15 at 19:13:14 MST the user service
`escapement-phase1-oracle-final` started eight workers on CPUs 0–7.
Each worker uses a separate temporary DuckDB directory for every replay.
The launcher verified the SHA-256 of `rust/final-bin` against the candidate
at `8b20e3e1720f9d0f23b384601030fce9163ac871`. Evidence is under
`.claude/layout10-validation/phase1/oracle/final` in the main checkout.
The five earlier workers in its parent directory used the baseline
engine at `b7e32e0` with test sharding. All five exited successfully
by 19:26:57, covering 768 of 768 policy replays. Their binary hash was
`c4dfc6052326b44562501146a5c527521522796c9807c0df85bf65ce30cf21e4`.
Exclude those results from the candidate count.

**Passed.** The pinned run finished at 20:23:57 MST after 70 min 42 s.
All eight workers passed, covering all 256 seeds and 768 policy replays.
Run the following check from the step-4 worktree to verify the logs.
The local checker validates the ordered policy completions for each
half-open range, exact coverage of seeds 0 through 255, all eight zero
exit statuses and a passing Rust test result from each worker. The
`layout10 source replay` message marks the start of a replay. Count
`layout10 passed` lines only.

```sh
OUT=$(realpath ../../layout10-validation/phase1/oracle)
PY=$(realpath ../../layout10-validation/stabilization/release/venv/bin/python)
uv run --no-cache --offline --no-project --python "$PY" python -B "$OUT/coverage.py" "$OUT/final"
```

The recorded launcher is `$OUT/final/run.sh`. To reproduce independently
in a fresh worktree, use the full command below. For a single worker,
set `ESCAPEMENT_LAYOUT10_SEEDS=0..32` or the next disjoint 32-seed range
up to `224..256`. For a single seed use its one-element range.

```sh
export ESCAPEMENT_LAYOUT10_PROFILE=extended
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement common::fixture::layout10::disk_history_matches_hand_and_seeded_traces -- --exact --nocapture
```

## What the extended run checks

The [generator and independent model](../../crates/escapement/tests/store/layout10_oracle.rs)
operate on one source with times −8 through 8. Writes include overlapping
range deletes, repeated keys, signed zero, numbers and text. Each
checkpoint submits one to five separate requests. The
[engine adapter](../../crates/escapement/tests/common/fixture.rs)
uses the receipts to identify the common application epoch and checks
the net changed key count. It compares complete rows, newest numeric
value, version intervals and changed times before and after flush.
Reopens at steps 50 and 100 recheck every source checkpoint including
epoch zero and the latest evaluator head.

| Completed work | Count across the three policies |
|---|---:|
| 256 seeded traces with sealing disabled, immediate and delayed | 768 |
| Source checkpoints | 76,800 |
| Individual write requests | 230,256 |
| Flushes | 26,112 |
| Reopens | 1,536 |
| Full comparisons of the four read shapes | 221,184 |

These totals exclude one hand trace per worker. Each 100-step replay
makes 100 initial comparisons, 34 post-flush comparisons and 51 + 101
historical comparisons plus two head checks after reopening. A small
standalone count using the same generator (`oracle/count.rs`) found
76,752 requests per policy, including 28,941 deletes.

The generator randomizes operations only. Flush and reopen points follow
a fixed schedule. With sealing enabled the adapter checks logical
answers. Other fixtures must prove that files changed and physical rows
are unique. The profile does not randomize floor moves, activation,
retirement, fault injection, pure rewrites or retries. It does not check
every past epoch immediately after every physical transition.

## Cost of the test

A diagnostic copy of the Rust fixture timed seed 0 and the hand trace
with two workers sharing CPUs 8–9 during other validation. The default
run took 180.72 s. Comparing four answer shapes accounted for 84.80 s,
publishing for 54.30 s and flushing for 39.53 s. Setting the scratch
DuckDB connection to one thread gave 162.12 s in the same trial.
See `oracle/pair.log` and `oracle/profile-*.log`. This used an
instrumented scratch binary and one pair of runs under contention.
Keep default connection settings. Disjoint seed ranges preserve the
checks and support quick reproduction of a failure.

## Concurrency and recovery

**Passed.** The targeted Cargo release run of the test in `1f57b77`
passed both orders in 8.19 s on Neutra. Three more runs passed in
3.72, 4.02 and 4.05 seconds. The engine sources match `8b20e3e`.
See `oracle/overlap-cargo.log` and `oracle/overlap-repeat-*.log`.
This test was compiled separately from the pinned extended-run executable.

The [new overlap test](../../crates/escapement/tests/engine/overlap.rs)
opens a disposable directory, seals two inputs and waits for two
independent builds to enter their executors. It releases one, applies
a correction to both inputs, and waits for the sibling's live result.
A forced flush must stop at the held pin, leaving four changes. The
child records the receipt, applying epoch, published and settled cuts,
generation and log size outside the store, then exits without closing.
The parent checks both manual reopens before replaying the same receipt,
finishing the interrupted root and verifying the corrected sums and the
pre-crash historical read. The test reverses which root it holds.

```sh
export CARGO_TARGET_DIR=$(realpath ../../layout10-target) CARGO_BUILD_JOBS=3
export ESCAPEMENT_PYTHON=$(realpath ../../layout10-validation/stabilization/release/venv/bin/python)
taskset -c 0-7 cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement engine::overlap::interrupted_build_replays_beside_a_committed_sibling -- --exact --nocapture
```

### Additional concurrency checks

At 19:33–19:35 MST on Neutra, the three new tests in `62968c9` passed
ten focused runs each, including one serial run. The same cases passed
again among 85 related tests. Six additional tests using the fault
wrapper also passed. Formatting and Clippy with warnings denied passed.
The test executable used CPUs 8–15, separate from the running source
oracle. No production sources changed.

| Test | Controlled ordering | Result |
|---|---|---|
| [Staggered builds](../../crates/escapement/tests/engine/staggered.rs) | One of two initial builds finishes, allowing a third build to start at a later eligible epoch. Release each remaining build first in separate trials | Settlement stopped at the oldest still-held epoch. Five changes remained with the older build held and four with the younger one held. Live corrections survived, all changes drained, and the delayed output had only one version |
| [Historical reader](../../crates/escapement/tests/engine/lease_race.rs) | Pause after a version reader samples retention or after the writer chooses a new floor, then start the other operation | A reader admitted first kept the old version readable through lazy consumption. A prune admitted first caused an exact `BeforeRetention` error. Both paths retained the correct floor version |
| [Plan replacement](../../crates/escapement/tests/engine/plan_change.rs) | Block the five-unit bucket build, then activate instant windows on the same output ID | The original ten-unit sum stayed readable until the instant build committed. No obsolete five-unit output appeared in history. Both receipts and all version boundaries survived reopening |

The [test wrapper](../../crates/escapement/tests/common/faulty.rs)
forwards upkeep and exposes the retention calls only when explicitly
enabled. These checks exercise the engine's actual locks and a disk
store. They use bounded waits for specific events. The logs under
`phase1/concurrency/` are `initial.log`, `repeat-1.log` through
`repeat-9.log`, `related.log`, `other-faulty.log`, and `clippy.log`.
The SHA-256 of the separate release test executable was
`37a970da37a1d7bfb8d735b771722861da3ffdef3579ba9d607b9c1bd5ee75b6`.

```sh
taskset -c 8-15 cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement -- engine::lease_race:: engine::staggered:: engine::plan_change:: --test-threads=3
```

### Retention and failures during plan changes

The [duration test](../../crates/escapement/tests/engine/duration.rs)
stamps six successive source and evaluator pairs at 100, 110, 110, 140,
120 and 150. With expiry disabled, all history remains readable even
at the maximum clock value. With a duration of 20, the floor advances
to epoch 2 at time 120. At 130 the tied commits are eligible together.
An open snapshot limits the floor to 3 until released, then it reaches
6. The fifth write, stamped 120, cannot bypass the fourth, stamped 140.
Restarting at time 119 leaves the floor at 6. At 160 and 170 it reaches
10 and 11, respecting the evaluator cursor. The test reads every
retained data epoch, checks the original version intervals and checks
that the epoch below each positive floor is refused.

The [plan tests](../../crates/escapement/tests/engine/plan_change.rs)
exercise two distinct failures.

- Fail the replacement swap immediately before catalog commit and keep
  the fault active through shutdown. The generation and settlement
  boundary stay fixed, both sealed files remain active and three changes
  survive reopening. Retry drains them without changing version boundaries
  or activation receipts.
- Pause a running total over raw samples, then revise it to read the
  output of a bucket sum. The scheduler excludes the upstream sum while
  its downstream reader still owns the old build. Fail the sum when
  it starts. The error and the hold on the total survive restart.
  Retrying restores totals of 30 and 60. Correcting only the first
  bucket gives 35 and 65, including propagation through the previous
  total. A second reopen checks the failed snapshot and both versions
  at each anchor. No raw-sample anchor was published.

All four focused tests passed ten times and again in the related
suite of 107 tests. Formatting and Clippy with warnings denied passed.
The separate release test executable had SHA-256
`221cbd57ccffb4119d575ebedc106509d6cb7bc68918b05e6b8196f5a8f92d8f`.
The final logs are `phase1/edges/initial.log`, `repeat-1.log` through
`repeat-9.log`, `related.log` and `clippy.log`. The earlier
`unsupported-order.log` and `preview.log` document two fixture mistakes.
The first expected dependent builds to run simultaneously. The second
assumed the self-read would make a single call. The final fixture gates
the parent by name after releasing the old reader.

```sh
cargo test --locked --offline --release -p escapement --no-default-features --features bench --test escapement -- engine::duration:: engine::plan_change:: --test-threads=3
```

### Remaining scope

The randomized source run still uses the fixed lifecycle schedule
described above. The new races and fault cases cover specific orderings.
Broader randomized lifecycle coverage and independent physical row
enumeration remain open under H2.

[Directory durability](../../crates/escapement/tests/store/layout10/durability.rs)
already exercises a backup held through concurrent admission, swap
and pruning, then restores it with the original unavailable. It also
tests competing owners and cancelling a full channel. The Linux
failure probe exercises selected writes and WAL sync outcomes. Process
exits cannot establish power-loss durability, every filesystem failure
mode, or safe behavior against concurrent external directory mutations.
