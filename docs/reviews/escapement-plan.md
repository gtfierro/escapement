# Escapement work plan

See the [release readiness review](release-readiness.md) for the December 18 stabilization results and release gates.

**Current work · [Section J](#j--interactive-feedback-and-operational-observability)**. J1–J3d are implemented. See the [stabilization results](#section-j-stabilization--21-december-2026) and [release gates](release-readiness.md).

**[Section I](#i--performance-and-recovery)**. I1–I9 are implemented locally. See [measurements and remaining acceptance](#i10--local-implementation-and-measurements-20-december-2026). Deployment acceptance remains open.

**A through G implemented.** [Temporal control](#a6--implementation-record), [rebuild impact and progress](#b5--implementation-record), [the stream lifecycle](#c6--implementation-record), [explicit recomputation](#d4--implementation-record), [resource isolation and iteration speed](#e4--implementation-record), [read-only calculation trials](#f5--implementation-record) and [beta usability and diagnostics](#g10--implementation-record) are implemented. See [H](#h--distribution) for distribution status. [G11](#g11--final-stabilization-review) records the build shutdown, unit recovery and declaration replacement fixes.

This plan tracks work from the [Acquirium feedback review](2026-12-16-acquirium-feedback.md). Use the review IDs to find the original requests. The [book](../index.md) describes shipped behavior. Update this page as decisions land, with a date, the decision, and a link to the change or verification before marking work complete.

## Priorities

| Work | Review IDs | Release intent | Status and next step |
|---|---|---|---|
| A · Temporal control | 1.1, 1.4 | Target this release | **Implemented and verified** on local branches ([A6](#a6--implementation-record)) · See [H](#h--distribution) |
| B · Rebuild impact and progress | 1.2, 2.5, 3.1, 3.3 | Target this release | **Implemented and verified** on local branches ([B5](#b5--implementation-record)) · See [H](#h--distribution) |
| C · Stream lifecycle | 4.1, 4.2 | Target this release | **Implemented and verified** on local branches ([C6](#c6--implementation-record)) · See [H](#h--distribution). PostgreSQL refuses source retirement (deferred with storage expansion) |
| D · Explicit recomputation | 1.5 | Target this release | **Implemented and verified** on local branches ([D4](#d4--implementation-record)) · See [H](#h--distribution). PostgreSQL refuses recomputation (deferred with storage expansion) |
| Code identity | 2.1–2.4 | Keep automatic invalidation | Implemented with B ([B5](#b5--implementation-record)) · Manual equivalence rejected |
| E · Resource isolation and iteration speed | 3.4, 6.3, 7.3 | Incremental | **Implemented and verified** on local branches ([E4](#e4--implementation-record)) · See [H](#h--distribution). PostgreSQL refuses pauses (deferred with storage expansion) |
| F · Read-only calculation trials | 3.2, 6.1 | Acquirium first | **Implemented and verified** on local branches ([F5](#f5--implementation-record)) · See [H](#h--distribution). Direct external table integration remains deferred. |
| G · Beta usability and diagnostics | 3.5, 4.3, 4.4, 5.1, 6.1, 6.3–6.5 | Target the beta | **Implemented and verified** on local branches ([G10](#g10--implementation-record)) · See [H](#h--distribution). G6 deferred. See [G11](#g11--final-stabilization-review) for final stabilization |
| H · Distribution | 6.4 | Independent versions | Escapement published, Acquirium private |
| I · Performance and recovery | Eichler migration | Validate at deployment scale | [Implemented locally, acceptance pending](#i--performance-and-recovery) |
| J · Interactive feedback and observability | Developer and operator workflows | Acquirium first | [Watch intervals implemented, investigation ongoing](#j--interactive-feedback-and-operational-observability) |
| Storage backends | 7.1, 7.2 | Keep the local layout (11 after A), defer S3 and PostgreSQL expansion | Track deployment-specific evidence separately per [developer guidance](../../AGENTS.md) |

## A · Temporal control

### A1 · What does a start date mean?

**Decision** — Each instance has optional, persistent event-time bounds named `active_from` and `active_until`. The same eligibility rule applies to historical builds, live arrivals, late corrections and retries, including after restart. Narrowing the interval retracts excluded results from the current view. Retained snapshots preserve their earlier results.

For example, moving a daily sensor's start from October 1 to October 15 retracts October 1–14 once repaired. Recomputing selected dates without changing the sensor's lifetime belongs in D.

### A2 · Where do the boundaries fall?

**Decision** — Test each window's anchor against `active_from <= t < active_until`. Either end can be open. Omitted bounds preserve existing behavior.

Suppose a daily PCA score begins October 1 at midnight UTC with 30 days of look-back. The first score includes its full training context.

| Event | Expected result |
|---|---|
| Activate on a six-year archive | Start at the October 1 anchor. That calculation can read back to September 1. Earlier score windows never run. |
| Correct a September 20 reading | Revisit eligible October scores whose read intervals contain that reading. Produce no September scores. |
| Correct an August reading | No score reads it under this 30-day rule. |
| Set an exclusive end of November 1 | October 31 is the last daily anchor. Allow normal look-ahead across the end if requested. |
| Restart or retry | Apply the same interval. The existing build frontier records progress within the eligible work. |

- Keep the grid origin and step fixed. A start between two rolling anchors admits the next one. Instant windows follow eligible driving timestamps. The usual [window existence rules](../windows.md#existence) still apply.
- For fixed buckets, use option A. Admit the whole bucket when its start is eligible. With a 10:30 UTC lower bound, the default hourly grid first admits 11:00. With `aq.FixedBucket("1h", origin="2026-10-01T10:30:00Z")` on that date, it first admits 10:30, then 11:30. Changing bounds keeps the grid fixed. A bucket starting before the exclusive end can emit rows past that end.
- Preserve the full read interval of every eligible anchor, including look-back, look-ahead and latest-value inputs. Input binding validity still applies. The PCA calculation decides whether it has enough training samples and whether to exclude the sample being scored.

### A3 · How do changes and state work?

- **Decision** — The first eligible sequential window sees no previous output. The calculation supplies its usual initial value, optionally from instance parameters. Earlier source readings remain available through look-back. Moving the start in either direction can change later results, so repair forward until state converges or the interval ends. Preview this potential work.
- Moving only the end earlier retracts excluded results. Extending it resumes from the last eligible state, using the normal initial value if there is no previous output.
- For an independent instance with only a bounds change, aim to build newly included windows and retract excluded outputs. Preserve the overlap. Show removals in preview. Keep earlier snapshots readable under the ordinary retention policy.
- Carry actual differences downstream. Check consumers whose own windows straddle a boundary, including held readers and canonical fallback.

### A4 · How should bounds be validated?

**Decision** — Accept absolute timestamps only for this release. Acquirium parses each supplied bound into Escapement's existing nanosecond event-time representation. Either or both bounds may be omitted. When both are present, require `active_from < active_until` before activation. A future start or a valid interval with no eligible readings is allowed. Relative expressions such as “30 days ago” are deferred.

### A5 · Implementation order

Work through these steps on one feature branch. Expose bounded activation only once storage, preview and execution agree. Record the commit and test result beside each completed step.

1. **Plan compatibility.** Start with a fixture created by the unmodified 0.5 candidate. Include an unbounded instance, a retained snapshot and an accepted activation to retry. Trace the [instance model](../../crates/escapement/src/plan/model.rs), [canonical rows](../../crates/escapement/src/plan/rows.rs) and [request encoding](../../crates/escapement/src/series/log.rs). Reuse the engine's interval type internally and omit absent fields in canonical JSON. Confirm the old plan encodes identically, returns its original receipt on retry and previews as unchanged.
2. **Persist the interval.** The [DuckDB catalog](../../crates/escapement/src/store/duck.rs) stores versioned instance rows with no activity columns. Choose a backward-compatible representation before enabling writes. Test old-store open, bound changes across retained epochs, backup and reopen. Verify older readers cannot silently run a bounded instance over all history. Check the [PostgreSQL adapter](../../crates/escapement/src/store/pg.rs) for the same risk and reject unsupported plans before admission.
3. **Compare plans once.** Track activity changes separately from calculation changes in [plan comparison](../../crates/escapement/src/plan/compare.rs). A digest change alone currently triggers a full rebuild. For independent windows, reuse interval subtraction to find added and removed anchors. Include binding changes inside the overlap. A simultaneous code change rebuilds the new eligible range and still retracts excluded outputs.
4. **Share eligibility between preview and execution.** Apply bounds to [anchor sets](../../crates/escapement/src/repair/anchors.rs) before enumeration in [preview](../../crates/escapement/src/repair/preview.rs), [build sizing](../../crates/escapement/src/repair/build.rs) and [live and build repair](../../crates/escapement/src/repair/instance.rs). Compute reads from eligible anchors with their full context. Compute retractions from old window bodies, including any bucket rows past the new end. Verify empty and future intervals finish without leaving a stalled frontier.
5. **Exercise state and recovery.** For a sequential start change, exclude prior state outside the new interval and repair until state converges. Test an end extension after a gap, a late warm-up correction, a held reader, retry after failure and a bounds change during an in-flight build. Compare against a fresh build under the final plan and check retained snapshots for stale publications.
6. **Connect Acquirium.** Pass absolute bounds through declarations, compilation, reload and inspection. Test the installed Python wheel with both an older unbounded configuration and a bounded PCA example. Update the [window rules](../windows.md), [plan documentation](../model.md) and Python examples alongside the implementation.

### Delivery checklist

- [x] Acquirium — define timestamp parsing, defaults and scope overrides. Show resolved bounds in preview and inspection.
- [x] Both — check omitted and one-sided bounds, a future start, an interval without readings and equal or reversed endpoints. Verify Acquirium rejects relative expressions and absolute bounds survive reload and restart. (`engine::temporal`, the Python bindings test, and Acquirium's `test_activity_bounds_*`.)
- [x] Escapement — specify [instance](../../crates/escapement/src/plan/model.rs) representation, validation, persisted plan round trips and [comparison](../../crates/escapement/src/plan/compare.rs). Check that loading an older unbounded plan causes no rebuild. (Checked against 0.5.0a4 stores in step 1; since the final pass, those stores are refused rather than read.)
- [x] Escapement — apply eligibility before enumerating historical work and consistently in preview, live repair, builds and retries. Verify a short look-back over years of data avoids scanning unrelated history.
- [x] Both — compare bounded results with the matching slice of an unbounded independent calculation. Exercise exact endpoints, gaps, corrections, deletions, widening, narrowing, interrupted builds and reopen. (The repair laws compare every epoch with the oracle under random bounds, writes, deletes and bound edits, including during builds and across DuckDB reopens. `engine::temporal` compares with fresh builds, including after a process exit mid-build: `a_bounded_build_survives_process_exit`.)
- [x] Both — demonstrate one building, 30 days of context and one day of scores. Record rows read, windows executed, time to first result and peak memory.

### A6 · Implementation record

Branch `temporal/control` in Escapement, from `main` at `66159de`. `main` differs from the 0.5.0a4 candidate `cf3ef9d` only in documentation and test comments. Acquirium work branches from `escapement-0.5-changes` at `d4be86b6`, which is `8bfc98ad` plus two migration fixes.

**Design** (2026-12-16) — Eligibility joins window existence. A window anchored outside `[active_from, active_until)` does not exist, so the existing retraction, comparison and propagation rules apply unchanged.

- **Plan** — `Instance.active` is an engine `Interval`, `ALL` when both bounds are omitted. Instance rows carry `active_from` and `active_until` like binding rows, and canonical JSON omits absent bounds. Bounds are outside the definition digest. Validation refuses an empty interval.
- **Comparison** — An activity change with the same definition is `rebound`, alongside binding changes, so it keeps the existing classification. The comparison keeps each changed instance's old and new intervals. Their symmetric difference joins the dirty anchors.
- **Repair** — Each turn intersects its dirty anchors with the active interval before enumerating or reading. Anchors that were eligible at the instance's cut and no longer are retract their old bodies without reading inputs, through the existing `gone` path of build slices. An instance that reads its own output enumerates from the first dirty or retracted anchor, so the existing carry repairs forward until outputs agree. Build slices start no earlier than `active_from` and stop at `active_until`. Caps consider only eligible anchors.
- **Storage** — DuckDB layout 11 is layout 10 with two nullable instance columns, `active_from` and `active_until`. Every new store is created at layout 11, and stores of earlier layouts are refused on open. PostgreSQL (layout 9) refuses bounded plans at admission, preview and publication.

**Storage format decision (final, 2026-12-17)** — Escapement has no installations to preserve, so this is a breaking development release. Layout 11 is the only DuckDB layout this build creates or opens. A layout 10 store is refused with the usual message ("is a store of layout 10; this build reads layout 11 only and does not upgrade stores"); its readings must be copied into a new store. Request encodings and digests need not match 0.5.0a4's. They stay deterministic within this version: unbounded fields are omitted, so `null` and an absent bound encode and digest alike.

The first implementation kept unbounded stores at layout 10 and upgraded a store to layout 11 when it first admitted or published a bounded plan, so that 0.5.0a4 could still open stores that never used bounds. The final pass removed that upgrade, the layout-dependent plan reads and appends, their tests, and the golden test of 0.5.0a4's digest. Steps 1 and 2 below record that first version.

| Step | Status | Commit | Verification |
|---|---|---|---|
| 1 · Plan compatibility | Done, then superseded | step 1–2 commit | Fixture from the 0.5.0a4 wheel (`deploy-1`, readings, retained epoch 5, `deploy-2`, a correction). The new bindings read both plans as identical text, return receipt 3 for `deploy-2`, preview every instance `unchanged` with zero windows, publish nothing on reopen and leave layout 10. Golden test pins the candidate's `deploy-2` digest `bd282ead…`. Null bounds encode as omitted bounds. |
| 2 · Persist the interval | Done, then superseded | step 1–2 commit | Layout stays 10 for unbounded plans. Admission moves it to 11 before the driver applies the request. Bounds survive reopening, plan history across three epochs and backup. A publication without admission upgrades too. A layout 11 catalog without its columns is refused. 0.5.0a4 reopens a store the new build has used unbounded and refuses it once bounded (`layout 11; this build reads layout 10 only`). PostgreSQL refuses bounded plans at admission and preview. Rust suite: 391 passed, 4 ignored. |
| 3 · Compare plans | Done | eligibility commit | A bounds change with the same definition is `rebound`. `Comparison::activity` keeps both intervals and `reactivated` gives the anchors made eligible and ineligible, which join the dirty set. Preview counts them. |
| 4 · Apply eligibility | Done | eligibility commit | `Work::eligible` splits every turn's dirty anchors (live, slice, retry) into evaluated windows and retractions. Own-port carry scopes from the first dirty or retracted anchor. Slices start at `active_from` and stop at `active_until`. Caps count eligible readers only. Live retractions are counted against the budget or postponed to builds. The memory and DuckDB laws (function, maintenance, frontier, concurrent builds with a new `Bound` change, runs and shared reads invisible, preview bounds) now generate bounds; five reruns pass. Mutation check: removing retraction fails four laws. The own-port scope and the cap mutants survived the laws, so targeted tests now catch them (`a_running_total_follows_its_bounds`, `a_reader_is_held_only_from_its_bounds`). Dropping the filter in `eligible` alone changes no value, since `prepare` also intersects its scope. Rust suite: 394 passed, 4 ignored; clippy clean. |
| 5 · Bindings, docs, evidence | Done | docs commit | Python: bounds round-trip through plan JSON, `preview` reports a narrowing as `rebound` with the output it retracts, and an empty interval is refused (`test_activity_bounds_select_windows_and_round_trip`). Chapters: `docs/windows.md` "Activity bounds", `docs/model.md` Instance relation and definition rules, `docs/storage.md` layout 11, `docs/python.md` plan fields. |

**Bounded historical evaluation, measured.** DuckDB store through the Python bindings, one source stream at five-minute intervals from 2022 to 2026 (420,768 readings), an hourly bucket mean. Each variant runs in its own process on a copy of the seeded store.

| Variant | `pass_rows` | Passes | Windows | Input rows | Built | First result | Peak RSS |
|---|---|---|---|---|---|---|---|
| Unbounded | 500,000 | — | 35,064 | 420,768 | 2.91 s | 0.27 s | 202 MB |
| March 2024 only | 500,000 | — | 744 | 8,928 | 0.42 s | 0.28 s | 149 MB |
| Unbounded | 20,000 | 184 | 35,064 | 420,768 | 13.1 s | 0.27 s | 293 MB |
| March 2024 only | 20,000 | 5 | 744 | 8,928 | 0.44 s | 0.28 s | 151 MB |
| Narrow built unbounded → March 2024 | 20,000 | 5 | 0 | 0 | 0.31 s | — | — |

The bounded build reads exactly the month's 744 × 12 readings, however small the pass budget. Narrowing evaluates and reads nothing and leaves exactly the month's 744 outputs; with the small budget, its retraction of 34,320 rows is postponed from the live pass to build passes. A correction in June 2022 evaluates nothing and reads nothing; one inside March evaluates one window and reads its 12 rows.

| Step | Status | Commit | Verification |
|---|---|---|---|
| Review fix | Done | failure-frontier commit | Review found that a live turn which retracts windows leaving the bounds and also fails without naming a window (a limit, crash or timeout) kept nothing but set its frontier after the retraction, leaving stale outputs on the built side. `finish` now moves the frontier back to the first dirty or retracted anchor, as `postpone` does. `a_failed_turn_keeps_its_retraction_to_do` reproduced it (outputs at 0, 10, 20 survived a retry) and now passes. |
| 6 · Connect Acquirium | Done | Acquirium `temporal/control`: `a02d7563`, `96253e03` (from `d4be86b6`) | `aq.Transform(active_from=, active_until=, scope_active=)` takes ISO text, datetimes or nanoseconds and refuses relative text. Declarations validate every resolved interval, omit unbounded fields (stored 0.4.3 declarations read back unchanged), and refuse bounds on replacement ports. Compilation puts resolved bounds on plan rows, and preview reports an `active` change. Inspection shows each instance's bounds. New tests: per-scope bounds with a sequential restart, validation and declaration compatibility, restart and reload without a rebuild. Full Acquirium suite on the branch wheel: 1,858 passed, 48 skipped, 2 failed. Both failures predate this work: the ledger transaction test fails identically on `d4be86b6` with the published 0.5.0a4 wheel, and the legacy-store test passes alone with either wheel. |

**Design adjustment.** Acquirium refuses bounds on replacement (canonical) ports. A canonical stage stands in for its measurement for every reader, so a bounded one would hide the measurement outside its bounds.

**Building PCA, measured.** Acquirium in process, branch wheel. One building, four sensors at fifteen minutes from 2024 through 2025 (280,704 readings), an hourly rolling PCA score over 30 days of look-back, bounded to 1 October 2025 (`examples/building_pca`). Data loaded first, then the transform installed.

| Variant | Windows | Rows passed to windows | First result | All results |
|---|---|---|---|---|
| Bounded to one day | 24 | 276,576 | 1.0 s | 1.0 s |
| Unbounded | 18,264 | 198,386,536 | 0.9 s | 345.9 s |

Rows passed to windows count each window's 30-day frame, so overlapping windows count shared rows again. Peak RSS of the bounded server process was 787 MB, of which 701 MB was already reached by loading the data. The unbounded run's peak was not captured, because the measuring script's wait never ended and it was stopped after its last result. The 24 bounded scores rise from about 0.03 before the injected noon fault to above 1 after it.

**Final correctness and simplification pass** (2026-12-17).

| Item | Commit | Result |
|---|---|---|
| Postponed live work, A → B → A | `047fad3` | Not a bug. A postponed live turn keeps the record's older `reflects`, so the stale side may hold windows computed at any cursor since. Build passes evaluate every window whose inputs had a version begin or end since `reflects`, which includes a change that was later undone. `a_correction_undone_while_postponed_in_{memory,duckdb}` reproduces the sequence with a constrained pass budget and checks every pass against the oracle. Advancing `reflects` on postponement makes it fail at once, and so does detecting changes by net difference. The random writes now include toggles, puts of 1 or 2 at eight times, which make A, B, A histories common. With them, the laws caught net-difference detection in 3 of 3 runs of 1,000 cases, against 1 of 3 without. |
| Harness defects the toggles found | `047fad3`, `deca68b` | Both predate bounds and reproduce on `66159de`. The DuckDB law compared raw log rows of a retired output with `Store::versions`, which leaves them out. The engine laws' `everything` listed today's streams when reading an older epoch, so a retired output disappeared from a retained epoch read again after pruning. Both are test fixes; no engine change. |
| Layout 11 only | `25d4aa4` | See the storage decision above. Removed: the upgrade on first bounded admission or publication, layout-dependent plan reads and appends, three storage tests and the golden 0.5.0a4 digest. Request properties now generate bounded activations. `a_layout_10_store_is_refused` checks the error. |
| Process exit mid-build | `1b3c426` | `a_bounded_build_survives_process_exit`: a child process steps a store whose bucketed sum and running total move from [150, 250) to [100, 200). It exits inside its third or fifth publication, before or after the commit. Reopened, the store is mid-build (records present). Settled, nothing remains outside [100, 200), the retractions from 200 are complete, the running total restarts at 100, and both outputs equal a fresh build. It reuses the existing crash-worker pattern (`Faulty::with_publisher`, `publish_with`). |
| Simplicity review | `b9d791c` | Eligibility is applied once per path: `Work::eligible` (live, slice, retry), `prepare` for the own-port carry, `cap` for holds, `Planner::size` for slices, and `Counter::count` for preview. Each uses the instance's `active` interval and the comparison's `reactivated` sets. PostgreSQL publication now calls the same `check_bounds` as admission and preview. Removed: `Instance::during` and `Request::plan`, which were left unused. Comments say why a live turn splits at the cursor and not at `reflects`. |
| PostgreSQL tests | `0e1636f` | Eight store contract tests and the PostgreSQL query law fail identically at `66159de`: after some activations the stream catalog disagrees with the reference. PostgreSQL work is deferred, so they are ignored with that reason. They still run by name. |

**Verification** (2026-12-17, `501a635`).

- Rust: `cargo test --locked --release --workspace --features escapement/bench,escapement/replay-rebuild` gives 395 passed and 4 ignored in the main target, plus 71, 1 and 4 in the others. Clippy with all targets and features under `-D warnings` is clean, and `cargo fmt --check` is clean. With `--features postgres`, the PostgreSQL tests give 40 passed and 9 ignored. One run of the full suite saw `store::contract::duckdb::reopening` fail once. It passed six times out of six alone on this branch and on `66159de`, and in the next full run.
- Python bindings: 35 passed on this branch's build.
- Acquirium (`temporal/control` with a wheel built from `501a635`, installed over the pin): 1,860 passed, 48 skipped, 3 failed. All three predate this work. On `d4be86b6` with the published 0.5.0a4 wheel, the same full suite gives 2 failed: the ledger transaction test, and the legacy-store test that fails only in a full run. The third, `test_config_installs_the_sine_driver_and_python_threshold`, races the wall clock. Run alone it failed 3 times in 6 on the branch and 4 in 6 on the base.
- Performance: the multi-year benchmark in one environment, the build from before this pass against the build after it, alternated twice. Unbounded took 3.06–3.09 s before and 3.08–3.12 s after; bounded took 0.68–0.69 s before and 0.66–0.67 s after. Windows and rows read are unchanged (35,064 / 420,768 and 744 / 8,928). The PCA benchmark was not repeated: repair code is unchanged apart from comments.

**Remaining limitations.**

- PostgreSQL refuses bounds, and the nine PostgreSQL tests that fail on `main` are ignored until that work resumes.
- Bounds are absolute. Relative expressions are deferred.
- Canonical (replacement) transforms refuse bounds.
- The unbounded PCA run's peak memory was not measured.

**Coordinated release requirements.**

1. Publish Escapement from this branch as a new version: today's crates and wheel still say `0.5.0-alpha.4` / `0.5.0a4`. The DuckDB layout is 11, and stores from 0.5.0a4 are refused, so release notes must say that existing directories need their readings copied into new stores.
2. Raise Acquirium's `escapement-db` pin to that version and regenerate `uv.lock` from the index. Until then, Acquirium's `temporal/control` branch must not be released. With 0.5.0a4 installed, a bounded plan is accepted and its bounds are silently dropped.
3. The `examples/building_pca` README's `uv run --locked` instruction works once the pin and lock name the new release.


## B · Rebuild impact and progress

### B1 · Who explains a rebuild?

**Decision** — Escapement reports all applicable structured reasons and affected ranges per instance. Preserve the existing change classification and distinguish direct work from possible downstream effects. Acquirium compares the proposed plan with the installed plan at the preview's base epoch to display old and new values, changed files and named bindings.

#### B1a · How specific are the reasons?

**Decision** — Escapement returns all applicable categories in `reasons`. A change to both a window and a parameter can produce `window_changed` and `parameters_changed` together. Acquirium shows the individual fields and their old and new values. Reserve `function_changed` for changes in calculation identity. A window change alone can alter the generated Python wrapper without changing the user's function.

#### B1b · Which upstream changes could trigger work?

**Decision** — Keep `may_change` and add `affected_by` with the immediate upstream instance IDs that could trigger work. For Cleaning → HourlyMean → PCAScore, an edit to Cleaning puts HourlyMean in PCAScore's `affected_by`. Acquirium can follow those links to Cleaning. Direct reasons and upstream exposure can coexist on one instance. Downstream execution still depends on actual output changes.

#### B1c · What identifies a calculation?

**Decision** — Design fingerprinting and preview together. Keep complete executable source separate from the per-transform computational fingerprint. This lets several transforms share a file without tying all their rebuilds to every edit.

| Responsibility | Design |
|---|---|
| Execution | Acquirium captures complete, immutable source files and helpers. Keep the exact deployed code available to workers and verify its integrity. |
| Rebuilds | Acquirium computes a deterministic fingerprint from the transform and its relevant dependencies. Escapement uses that identity alongside its existing definition checks when deciding what to rebuild. |
| Explanation | Acquirium compares dependency manifests at the preview base to name the changed definitions behind `function_changed`. |

**Acceptance cases** — Editing an unrelated transform in the same file leaves Cleaning's fingerprint unchanged. Editing an imported helper used by Cleaning, even through another helper, changes its fingerprint and preview names the dependency. Repeating capture in a fresh process with identical inputs gives the same result. A late correction must agree with a fresh build under the installed plan.

#### B1d · What happens when unrelated source changes?

**Decision** — Reuse the installed immutable wrapper and its captured source for each unchanged transform. If only PCAScore changes in a shared file, publish a new wrapper for PCAScore alone. Other transforms can keep earlier snapshots of that file. Keep their installed manifests paired with the code they actually run, including after restart and during late corrections.

Acquirium should make this decision before generating a replacement wrapper. Preserve existing checks for runtime and wrapper configuration changes. Verify that an unrelated edit leaves the installed function reference intact and triggers no direct rebuild. Normal downstream propagation still applies.

#### B1e · What if a dependency cannot be resolved?

**Decision** — Preview and deployment use the same automatic rules, with no settings or overrides.

1. Track individual definitions when their dependencies are clear.
2. If the module is known but the definition is uncertain, track the whole module and its dependencies. Use existing full-source capture if that is the smallest safe fallback available. Preview names the expanded scope and explains why.
3. If even full capture cannot establish a reproducible dependency set, reject deployment. Preview and deployment identify the unresolved reference and suggest a concrete fix.

For example, `getattr(helpers, self.method)` tracks all of `helpers`. A dynamic import whose possible targets cannot be captured requires an explicit import. See the [historical correctness rule](#code-identity-and-historical-correctness).

#### B1f · Which source edits trigger a rebuild?

**Decision** — Fingerprint the normalized Python syntax trees of tracked definitions, excluding source locations. Ordinary comments, whitespace and formatter edits that leave the tree unchanged cause no rebuild. Moving an independent definition within a file is harmless if its dependencies and execution semantics stay the same. Preserve meaningful statement order, especially when tracking a whole module.

Renaming a local variable, rewriting a loop as a comprehension or changing an expression triggers a rebuild. Do not attempt to prove equivalent behavior. Keep the original source bytes for execution and integrity checks.

### B2 · How much range detail should preview return?

The [preview implementation](../../crates/escapement/src/repair/preview.rs) already computes disjoint dirty anchor intervals for binding changes. New and redefined instances start with an unbounded interval. The [public preview](../api.md#enginepreview) returns counts and a downstream flag.

**Decision** — Reuse Escapement's [IntervalSet](../../crates/escapement/src/geometry/interval.rs) and return all merged ranges per instance, with no configurable cap. Derive calculation ranges from the sensor's window rules, activity bounds and available input extents. Report output retractions separately. Merge overlapping or touching ranges within each category and preserve gaps. Keep downstream effects conditional until evaluation.

Ranges describe potential work. The existing estimates use first and last readings, so gaps in the data can fall inside a range. A continuous six-year hourly rebuild can fit in one range. Separate binding changes can produce multiple ranges when the windows they affect remain disjoint. Measure response size on a large plan before considering limits.

#### B2a · What should the deployment preview show?

**Decision** — Acquirium leads with a summary, then shows direct changes by instance and lists possible downstream work separately. Show calculation and retraction ranges, upper bounds on windows and input rows, and existing output rows in scope. Omit execution-time estimates this release.

Example layout for hourly windows in UTC. Ranges exclude the end timestamp. The counts describe direct work only.

```text
Deployment preview
  1 redefined · 1 rebound · 2 potentially affected downstream · 8 unchanged

Cleaning / Engineering Hall
  Function changed     helpers.py → remove_outliers()
  Recalculate          2025-01-01 – 2025-02-01
  Windows              ≤ 744
  Input rows           ≤ 8,928
  Existing output rows   744

PCAScore / Engineering Hall
  active_from          2024-01-01 → 2025-01-01
  Retract              2024-01-01 – 2025-01-01
  Recalculate          None
  Existing output rows   8,784

Potential downstream work
  HourlyMean           depends on Cleaning
  FaultAlarm           depends on PCAScore
```

#### B2b · Should preview flag expensive individual windows?

**Decision** — Keep per-instance estimates and existing limit diagnostics. Defer peak-window detection and additional historical scans. Treat `within_limits` as advisory. A large total can span many passes, and an individual window can exceed the soft `pass_rows` budget. Narrowing activity bounds reduces the number of eligible windows while preserving each window's full input context.

### B3 · How should Acquirium show live progress?

**Decision** — Acquirium will use existing inspection data for the first release. Group outputs by instance at one snapshot. Show how many instances are current at the evaluated epoch, the first unbuilt anchor for each lagging instance and any upstream holds or failures. Keep engine-wide pass counts separate from sensor progress. A pass can finish while a sensor still has more history to build.

#### B3a · How far along is a backfill?

**Decision** — Omit percentage completion. Show the next unbuilt window, the relevant time range when known and when progress was last observed. Gaps, new corrections and sequential work make elapsed time within a range an unreliable measure of work completed.

**Implementation note** — [Snapshot.describe](../api.md#snapshotdescribe) exposes the first unbuilt anchor through `behind.frontier`. It supplies no wall-clock timestamp for the instance's last advance. Keep the window timestamp separate from the time a viewer observed progress. Leave unknown times blank.

#### B3b · Where does live progress come from?

**Decision** — Acquirium's live status display compares successive snapshots within one viewing session. The first snapshot establishes a baseline. Show “Last observed progress” only after an instance's frontier advances. Reset the baseline when the instance is replaced or its frontier moves backward. Closing the viewer discards this state. Escapement needs no new timestamps or storage.

**CLI decision** — Keep the existing one-shot commands as the default. Add live viewing through both commands.

```bash
acquirium transform list --watch
acquirium transform inspect PCAScore --watch
```

Refresh every two seconds. List all instances by transform and scope, or only the named transform's instances for `inspect`. Show status counts, next windows, last observed progress, blocking dependencies and failure messages where applicable. Ctrl+C stops only the viewer. Calculations continue on the server.

### B4 · Implementation and verification checklist

- [x] **Acquirium** — Test B1c–f with two transforms in one file, a transitive helper edit, formatting changes and dynamic lookup. Verify wrapper reuse across restart and late correction.
- [x] **Escapement** — Extend preview and its Python bindings. Test simultaneous direct reasons and upstream effects, disjoint calculation ranges, activity retractions and conditional propagation. Check that preview runs no calculations and writes nothing.
- [x] **Acquirium** — Compare against the preview base epoch. Verify the B2a display separates direct and potential work and explains changed dependencies. Check preview against actual deployment on the same inputs.
- [x] **Acquirium** — Exercise both watch commands across successive snapshots, including a blocked instance, a failure and a frontier reset. Check Ctrl+C leaves the build running and existing one-shot commands still work.

### B5 · Implementation record

Branch `rebuild/impact` in Escapement, from `temporal/control` at `4eac4ff`. Acquirium branch `rebuild/impact`, from `temporal/control` at `96253e03`.

**Design** (2026-12-17).

- **Escapement reasons** — `Comparison::reasons` compares each instance's template and instance fields between the two plans: function, window, roles, parameters, outputs, bindings and activity. Escapement compares only what the plans hold. A caller that generates its function module from the rest of the template sees `function_changed` beside what it embeds, and refines it itself.
- **Escapement ranges** — `calculate` is the anchor set preview already counted (`scope ∩ reached`), turned into anchor ranges: on a grid, each run is `[first, last + step)`; instant anchors keep their extent intervals. `retract` is the output owners, the body readers of each output stream's stored hull, within the anchors that leave the bounds, the dirty anchors that no driving reading reaches any more, or a removed instance's old interval. Both are `IntervalSet`s, so overlapping and touching ranges merge and gaps remain. Nothing is truncated, and everything comes from extents, without scans.
- **Escapement upstream causes** — `affected_by` is the DAG sources of an instance that are themselves changing, plus removed instances it was bound to. It reuses the traversal that set `may_change`, so `may_change ⇔ affected_by ≠ ∅`.
- **Acquirium identity** — Capture still bundles the whole file and local modules, which the worker runs byte for byte. A separate fingerprint (`acquirium/fingerprint.py`) hashes the normalized ASTs of the definitions the class reaches, together with the names of the distributions those definitions use. Load-time code counts conservatively (see the correctness review below): top-level statements other than a plain `__main__` guard count for every transform that loads the module. A definition whose load-time code can reach bundle objects counts for every transform that tracks something it reaches. Order counts once a tracked name is rebound or a tracked statement has load-time effects. The wrapper, bundle and runtime manifest stay installed while the fingerprint and wrapper settings (window, roles, outputs) are unchanged. The runtime manifest now pins only the distributions the calculation uses. The fingerprint manifest is stored in the template annotations (`code`), with per-definition digests for preview.
- **Acquirium preview** — It reads the plan at Escapement's preview base epoch. `function_changed` is kept only when the fingerprint or runtime changed; window, role and output changes are named as themselves. Each instance gets old and new parameters and bounds. Each transform gets changed fields, changed definitions (`file → name`), distribution versions and widening notes. `views.deployment_preview` renders the B2a layout.
- **Acquirium watch** — `views.Progress` compares successive frontiers in the viewer. The first sight is a baseline. A new instance version or a frontier that moves back resets it, and becoming current counts as progress. Statuses come from the inspection's `failure` (Escapement's `describe().behind`).

**Departures from the design.**

- An ended binding retracts. B2 named retractions for bounds and removal only, but narrowing a binding deletes the output of windows left without a driving reading. Preview had reported zero windows and no retraction for that. Those anchors now join `retract`, and the preview law checks that every row an activation deletes lies in `calculate ∪ retract`.
- `rebound_spans` was quadratic. It scanned every changed binding row for each instance. It now reads the instance's own sorted range. This was found by the large-plan measurement and predates Section B.
- Fallback ladder. "Track the definition, else the module, else full capture, else reject." In practice, a whole module of the bundle is the widest unit: the bundle *is* the full capture, so "widen to the module" and "full capture" coincide for local code. A computed dynamic import is refused, because no capture can know its target. A literal `import_module("x")` is captured and followed.

| Item | Commit | Verification |
|---|---|---|
| Escapement reasons, ranges, upstream causes | `364df1a` | `tests/engine/impact.rs`: a chain where the redefined head and a rebound third stage name their immediate upstream; every applicable reason together; disjoint and touching rebinds; widening and narrowing bounds in memory and DuckDB; a removed instance; a sequential instance. Each checks that preview publishes nothing and leaves the plan unchanged, then activates. The `preview_bounds_what_an_activation_evaluates` law checks reasons against the class, `windows ↔ calculate`, `may_change ↔ affected_by`, that every evaluated anchor lies in `calculate`, and retractions. Python bindings expose the fields (`test_bindings.py`). |
| Ended bindings retract; linear `rebound_spans` | `ea09a53` | `a_binding_that_ends_retracts_what_it_no_longer_reaches`. The law now requires every deleted row to lie in `calculate ∪ retract`; without the fix it fails within 512 cases (`t0/k1 retracts 0 outside {}`). |
| Escapement docs | `af46185` | Docstring and generated `docs/api.md`, `docs/python.md`, CHANGELOG. |
| Acquirium fingerprint and wrapper reuse | Acquirium `d1627ac3` | `test_fingerprint.py`: 13 edits against the acceptance table, the manifest contents, a fresh subprocess, `getattr` and `globals()` widening, a refused computed import, and top-level effects. `test_transform_identity.py`: three transforms in one file and a helper module. An unrelated edit keeps the others' plan function and file digest, which then survive a restart. A late correction after the edits equals a fresh calculation. A helper edit redefines only its user, with the reader as potential downstream work. A window change is `window_changed` only. A numpy version change redefines only the transform that uses numpy. |
| Acquirium deployment preview | Acquirium `27ece0ad` | In `test_transform_identity.py`, preview's `calculate`, windows and output rows match the deployment that follows, and the rendered text is checked. `test_transforms_api.py` checks the bounds-change preview (retract and calculate per scope, old and new bounds, rendering) before installing the same declarations. `test_cli_preview.py` checks the B2a text and `--json`. |
| Acquirium watch | Acquirium `3b867fa2` | `test_cli_watch.py`: three snapshots through the real CLI with a held instance, a failure with its windows, advancing frontiers, a frontier moving back, a replaced instance, Ctrl+C after three reads with no write requests, `inspect --watch` with bounds, and one-shot `transform list` unchanged. |
| Acquirium docs | Acquirium `b21a474e` | Transform class "What a calculation is", deploying "Previewing a change", the how-to (a helper edit across transforms sharing a file, a dry-run example, `--watch`), CLI references, HTTP API, CHANGELOG. |

**Fingerprint correctness review** (2026-12-17). An independent review reproduced three changes in behavior with an unchanged fingerprint:
- an assignment moved past a rebinding (`X = 1; VALUE = X; X = 2`);
- code under `if __name__ != "__main__":`, which `_main_guard` matched without checking the operator or the `else` branch;
- an assignment whose value mutates another object (`other = X.append(2)`).

Six related cases collided too: a mutation through an alias, a registering decorator, a load-time call to a function assigning a `global`, a mutating class body, a mutating default argument, and a construction hook. The cause was shared. Statements were tracked only when they bound a name a transform reads, and grouped by name, so neither what load-time code changes nor statement order reached the fingerprint.

The fix keeps to conservative rules rather than deeper analysis:

| Rule | Effect |
|---|---|
| Main guard | Only `if __name__ == "__main__":` without `else` is excluded; every other `if` is an ordinary top-level statement, tracked for every transform that loads the module. |
| Load-time reach | A definition's load-time code (value, class body, decorators, defaults, annotations) reaches the objects passed to calls in it, the receivers of its method calls, what local functions, decorators and constructors it calls can reach (`global` declarations count as uses), and what it stores into. That reach is found by running the same tracker from those starting points. The definition is tracked for a transform when its reach shares a statement other than an import with the transform's tracked set, repeated to a fixed point. Library calls are assumed to change only their arguments. Constructing a local class reaches nothing unless it or a local base has a construction hook, a decorator or a class keyword. |
| Order | When a transform tracks a rebound name, a top-level effect or a definition with load-time reach, its modules hash their tracked statements in source order, with the imports that load its local modules. Otherwise each definition is hashed alone, so moving it changes nothing. The manifest adds `(statement order)` so a preview can name a reordering. |
| Side-effect imports | A non-runtime library imported but never read anywhere in its module (nor listed in `__all__`) is pinned for every transform that loads the module. A library some definition reads stays pinned only where it is read. |
| Namespace reads | `vars()`, `locals()`, `__dict__` and `sys.modules` widen to the module, like `globals()`. |

Regression tests cover all nine cases, reordering with and without a rebound name, the side-effect import, and namespace reads. A file with two classes sharing numpy and a constant, windows in class bodies, a query and instance declarations still rebuilds only the edited class. Editing an instance declaration or the query rebuilds neither. All earlier acceptance cases pass unchanged. Acquirium commit `f82a691d`.

Remaining boundaries, by design:
- State a library call made from a definition changes inside the library is not followed; such calls belong in statements of their own, which count everywhere.
- Files read at load time (`joblib.load("model.pkl")`) are environment assets, as before.
- A class reached twice through bases counts as having hooks.

**Measured.**

- Preview, 8,000 instances (2,000 four-stage chains, 500 readings each, in-memory store, release build). Redefining every head takes 219 ms and gives 2,000 ranges and 1.4 MiB of JSON. Rebinding every head on 50 disjoint spans takes 455 ms (3.0 s before the `rebound_spans` fix) and gives 100,000 ranges and 2.5 MiB. Re-run with `cargo test --release --test escapement preview_of_a_large_plan -- --ignored --nocapture`.
- Fingerprint, one 1,663-line module with 300 helpers and constants and 40 transforms: 165 ms cold for all 40, then about 3.1 ms per transform once parsed (73 ms and 1.3 ms before the correctness review; the difference is the scan for load-time reach). Each transform tracks only its own six definitions.

**Verification** (2026-12-17).

- Rust: `cargo test --locked --release --workspace --features escapement/bench,escapement/replay-rebuild` gives 403 passed and 5 ignored in the main target (the measurement plus Section A's four), and 71, 1 and 4 in the others. Clippy with all targets and features under `-D warnings` is clean, and `cargo fmt --check` is clean. In a debug build, `revised_self_read_waits_for_failed_parent_across_restart` times out. It does the same at `4eac4ff`, and it passes three times out of three in release, the profile the suite is verified in.
- Python bindings: 35 passed on a wheel built from `af46185`.
- Acquirium (`rebuild/impact` at `b21a474e`, with a wheel built from `af46185`): 1,886 passed, 48 skipped, 2 failed. Both failures predate this work and match A6: the ledger transaction test, and the legacy-store test that fails only in a full run. The wall-clock `sine_driver` test passed this run. ruff's pyflakes rules are clean on the changed files. After the fingerprint review, at `7205a532` with the same wheel: 1,908 passed, 48 skipped, and the same 2 failed. The 22 added tests are the new fingerprint cases.

**Remaining limitations.**

- The first reload after upgrading redefines every Python transform once. Installed templates have no `code` manifest, and their runtime pins every imported distribution rather than those used.
- The analysis does not run code. State that a library call inside a definition changes within the library, and state one distribution changes in another, are not followed. A module looked up dynamically counts as a whole. Reordering a module that has load-time effects or rebound names rebuilds the transforms that track them.
- `client.preview` returns reports only for the declarations passed. The server's report also covers removed and downstream transforms, which `reload --dry-run` shows.
- Preview counts are upper bounds from extents. Watch progress is local to one viewer and has no rate or ETA, by design.

**Coordinated release requirements.** The same as A6, with one addition: the Acquirium preview needs an Escapement build that has `reasons`, `calculate`, `retract` and `affected_by`, that is, this branch or later.

## C · Stream lifecycle

### C1 · What should deleting a source do?

**Decision** — One Acquirium delete operation removes the source stream from the knowledge graph and retires its active Escapement identity. After completion, current queries and the catalog contain no stream or readings under that identity. Recreating the same name starts empty with a fresh engine ID.

Acquirium removes the registration, stream metadata, external reference links and any generated point used only by that stream. Preserve independently modeled plant properties and other streams attached to them.

#### C1a · What happens to historical readings?

**Decision** — Retire the source identity when deletion completes. Current queries immediately lose access to the old readings and the name is available for reuse. Retained snapshots from before deletion still resolve the original identity and readings, even after the name is reused.

Reuse Escapement's existing retention and reclamation mechanisms. Deletion removes all current readings. Ordinary maintenance reclaims the storage once retained history and open snapshots no longer need the data. Undelete never restores those readings. Deletion promises no cleanup deadline. Verify that a pre-deletion snapshot, the current catalog and a newly registered stream with the same name each expose the expected data.

#### C1b · Can a derived stream be deleted directly?

**Decision** — Reject direct deletion of an output owned by a transform. Identify the owning transform and tell the user to modify or remove it to retire the output. Leave the transform, all its outputs, readings and graph registrations intact. Recalculation belongs to Section D.

Verify that attempting to delete one output of a multi-output transform leaves every output and its downstream bindings unchanged.

#### C1c · How do canonical replacements affect deletion?

**Decision** — Preview and delete target the explicitly identified stream. Never follow a canonical or raw read mapping to choose a different deletion target. Preview identifies the raw source, the canonical replacement chain and the affected transforms.

Deleting the raw source triggers normal dependency reconciliation. Direct deletion of a replacement output follows C1b. Removing its owning transform restores the raw measurement as the canonical view if no other replacement stages remain.

Verify that the same source ID is previewed and retired when a replacement is active. Attempting to delete the replacement output must leave the raw source intact.

### C2 · What happens to dependent sensors?

**Decision** — Acquirium previews deletion and uses ordinary graph reconciliation to recompile bindings with the stream removed. Keep transform declarations. Collections with remaining inputs recalculate, missing required inputs leave the instance waiting and scopes that disappear lose their outputs. Escapement retires the source only once the resulting plan has no bindings to it. Test downstream retractions, continued operation of unrelated sensors and automatic rebinding on re-registration.

#### C2a · What does deletion preview show?

**Decision** — Acquirium previews the graph without the source, compiles the resulting plan and reuses Section B's Escapement preview. Leave the live graph, plan and readings untouched. Show source identity, reading count and history, graph removals and preserved properties, changed bindings, missing required inputs, calculation and retraction ranges, and conditional downstream work.

#### C2b · How does a user confirm deletion?

**Decision** — The interactive CLI displays the preview before asking for confirmation. Declining or cancelling leaves the source intact.

| Command | Behavior |
|---|---|
| `acquirium stream delete temperature-01 --dry-run` | Show the preview only. |
| `acquirium stream delete temperature-01` | Show the preview and ask for confirmation. |
| `acquirium stream delete temperature-01 --yes` | Delete without prompting, including in scripts. |

The Python API provides a separate read-only preview method. An explicit deletion call executes directly without prompting.

#### C2c · What if the preview becomes stale?

**Decision** — Record the target stream identity, graph revision and installed plan revision or digest with the preview. Release the lock while the user reviews it. Under Acquirium's existing semantic lock, recheck all three before establishing the pending deletion and write block. A different stream under the same name invalidates the request. Never redirect it to the new owner.

If the graph or plan changed, even for unrelated metadata, refresh the interactive preview and ask again. Ordinary readings and backfill progress do not invalidate confirmation. Avoid comparing impact reports or using an engine epoch as a metadata revision. Noninteractive deletion uses current impact and the same identity protection without prompting.

### C3 · Concurrent writes and re-registration

**Decision** — Process admitted writes before retirement. Acquirium rejects new writes and registrations for that stream during deletion. After completion, reject ordinary writes and suspend automatic driver registration for that source and stream until undelete. Preview should identify the affected driver when known.

[Engine.write](../api.md#enginewrite) creates a source on first use. Test the race between Acquirium validating registration and submitting a write. Apply the retry rules in C4b to protect any new owner.

#### C3a · How do drivers handle mixed batches?

**Decision** — Keep ingestion requests atomic. Apply one policy to polling, event and file drivers. Only a definitive rejection identifying a completed deletion authorizes discarding that stream's observations. Suspend collection for that registration, report the suspension and skipped observations, and retry the remaining rows of the rejected request with a fresh request ID. Advance file cursors and message acknowledgments only after all remaining observations have been accepted. Never treat a timeout, pending deletion or generic registration error as permission to discard data.

Deletion preview must explain that observations skipped during suspension leave a gap. Replaying an external source is separate from undelete.

#### C3b · What does undelete do?

**Decision** — Undelete lifts the suspension so a driver can report observations again. The driver uses ordinary registration with its current declaration. A newly registered stream starts empty under a fresh identity. Never overwrite a new owner.

Undelete does not restore historical readings, recover deleted graph metadata, rewind file cursors or replay skipped messages. It works independently of snapshot retention. Retained snapshots keep their original view under C1a.

Verify that the driver can report again after undelete, that the current stream contains only newly submitted observations and that no automatic backfill occurs.

#### C3c · Does suspension survive a restart?

**Decision** — Acquirium persists the suspension by source and stream name across driver and server restarts. Restore it before drivers can register. Automatic registration must respect it until explicit undelete. Keep this record separate from the deleted graph registration and the temporary block during deletion.

Verify deletion removes all readings from current queries and the registration from the graph. Restart both server and driver and confirm the stream stays absent. Undelete and submit one new reading. Current queries must return only that reading. An old deletion retry must never suspend a new owner.

#### C3d · How do users discover suspended streams?

**Decision** — Acquirium lists current suspensions directly from the persistent records in C3c. No separate trash catalog is needed.

| Command | What it shows |
|---|---|
| `acquirium stream list --deleted` | Source, stream name, deletion time and driver when known, including suspensions with no running driver. |
| `acquirium driver list` | Mark a running driver with suspended streams as degraded. |
| `acquirium driver inspect NAME` | Identify suspended streams, the reason, when suspension began and skipped observations when known. Explain how to resume collection. |

Verify the listing survives restart and ordinary history expiry. Undeleting removes the suspension from the listing independently of when the driver next reports data.

### C4 · Recovery after interruption

**Decision** — Acquirium records the pending deletion and original stream identity durably before the first destructive step. On restart, restore the affected stream's write and registration block before accepting traffic. Check existing receipts and the published plan, then resume unfinished graph cleanup, reconciliation and retirement. Lift the temporary deletion block once graph removal and retirement are confirmed. Keep the driver suspension in force until undelete. Let downstream repairs continue under ordinary freshness reporting.

Verify restart between steps, lost acknowledgements and a retry after name reuse. Check how long the original result remains retrievable given the engine's finite request history.

Keep the same-name restart check from 4.1 as a regression case. Consider exposing logical and physical storage usage.

#### C4a · How do users see and retry interrupted deletions?

**Decision** — Include pending and failed deletions alongside completed suspensions in `acquirium stream list --deleted`. Show `Deleting` while work is pending, `Failed` with the reason when recovery fails, and `Deleted` once graph removal and retirement are confirmed. Only `Deleted` allows undelete.

Resume incomplete operations automatically on startup. Repeating `acquirium stream delete NAME` for a failed operation resumes its recorded steps against the original identity. Keep writes and registration blocked until completion. Verify recovery after graph removal but before retirement and a failed retry followed by success.

#### C4b · What if a retry arrives after name reuse?

**Decision** — Bind the deletion request ID to the stream name and original identity. A retry carries the same target through every step, including recovery. Return the original result for a matching completed request while its record is retained. Reject reuse of a request ID with different contents.

If the result has expired, verify the original identity before making any change. Reject a stale retry if the target is gone, has changed or cannot be verified. Never resolve an old request to a new owner by name. Deleting the replacement requires a new request targeting its current identity. Completed receipts need no indefinite retention.

### C5 · Implementation and verification checklist

- [x] **Escapement** — Verify raw source retirement, safe identity reuse and eventual reclamation across supported stores. Test retained snapshots, reopen, shared Parquet files and unrelated streams. ([C6](#c6--implementation-record), stage 1)
- [x] **Acquirium** — Preview graph cleanup and dependency impact using Section B. Cover cancellation, stale confirmations, canonical replacements, derived output rejection and a registration with no readings yet. ([C6](#c6--implementation-record), stage 2)
- [x] **Both** — Exercise concurrent writes and registration, including a write validated before deletion but submitted afterward. Check dependent retractions, waiting instances and automatic rebinding. ([C6](#c6--implementation-record), stages 1–2)
- [x] **Acquirium** — Test mixed batches for polling, event and file drivers. Verify retry IDs, acknowledgments, cursors, suspension reporting, restart and fresh collection after undelete. ([C6](#c6--implementation-record), stage 3)
- [x] **Both** — Interrupt deletion between steps and recover. Lose the completion acknowledgment, undelete, register again and write a new reading. Retry the old request before and after receipt expiry. Verify the new registration, readings, graph links and driver status remain intact. ([C6](#c6--implementation-record), stages 1–3)

### C6 · Implementation record

Branch `stream/lifecycle` in Escapement, from `7aa62ba`. Acquirium branch `escapement-integration`, from `fb10d2d3`.

**Stage 1 · Escapement source retirement** (2026-12-17).

- **Request** — `Engine.retire(request_id, {name: stream_id})` appends `Request::Retire`. Each name carries the ID the caller means, as `Snapshot.describe` reports it in `id`. The request is deduplicated like any other: resending it returns its receipt, and the same request ID with other contents is refused.
- **Admission** — The request is refused whole, and nothing changes, if a name is an output (naming the instance, `"out" is an output of t/a: change or remove that instance to retire it`), if the plan in force after the requests before it binds the name, or if the name does not have that ID. Admission tracks names whose lifetime a pending request ends, with that request's sequence, and drops entries once the driver applies them. This lets an unbinding activation queue directly ahead of the retirement, and it refuses a second retirement of the same ID while the first is pending. A put queued after a pending retirement creates a new stream with no published ID, so nothing can retire it until it publishes.
- **Epoch** — A retirement takes a source epoch of its own, like an activation. Writes admitted before it publish first, under the old ID. The epoch note lists `retired`.
- **Store** — DuckDB ends the catalog row (`streams.until`) after checking again that no binding is active and the stream is a current source. Reads, `changed_since` and settlement already work on IDs, so the old ID stays readable at earlier epochs and the name is free afterwards. The test memory store follows the same rules. PostgreSQL (layout 9) keeps no lifetimes and refuses at admission (`this store cannot retire streams`).
- **Reclamation** — `retire.rs` reclaimed only derived streams. It now reclaims any ended stream, of either kind, through the same steps: rewrite a shared sealed file one at a time, delete native rows in batches, then drop the catalog row and keep the ID in `retired_names`. No new maintenance, purge or trash.

**Departures from the design.** None in behavior. "Retry after the receipt expired" needs no expiry tracking: once the name has another ID, or none, the identity check refuses the request.

**Stage 2 · Acquirium deletion** (2026-12-17).

- **Record** — A deletion is a row in the ledger's `stream_deletions` table: request ID, stream URI, source, name, engine ID, status (`deleting`, `failed`, `deleted`, `undeleted`, `withdrawn`), last step, error and times. It is written before the first step and survives restarts. Every transition bumps a per-row revision, and the lifecycle revision is the largest of them. `GET /graph_version` reports it as `stream_lifecycle`. The in-memory gate (`Storage/stream_lifecycle.py`) is loaded from the table before the server accepts traffic.
- **Steps** — Under the semantic lock, check `expect`, then record the deletion. That blocks writes and registration of the URI. Wait until writes admitted before the block are accepted and published, then read the engine ID again. A registration that was never written adopts an ID that appeared meanwhile; any other change withdraws the deletion with nothing done. Then remove the registration from the graph, reconcile the plan without the stream (`Transforms.submit`), retire the recorded ID in Escapement and mark the record `deleted`. The block stays as the suspension until undelete. A step that raises leaves the record `failed`, still blocking. Repeating the delete, or the next startup, resumes it from its recorded step against the recorded ID.
- **Graph** — `stream_registration` finds the reference's own triples and inbound `hasExternalReference` links, plus the generated `__point` when no other stream or node uses it. It reports each point and why it stays. Plant properties keep everything except the link. Metadata left orphaned is pruned as after any removal.
- **Preview** — It stages the graph without the registration and compiles the plan against it (`Transforms.preview_graph`). It reuses Section B's preview and the deployment view, and adds readings, graph removals, the canonical chain through `replaces`, the drivers of the source and the gap notice. `expect` holds the engine ID, the graph revision (`source_version` and the lifecycle revision) and the plan digest. A changed graph or plan returns `deletion_preview_stale` with the fresh preview; the CLI shows it and asks again. A changed identity returns `stream_identity_changed`. Readings never count.
- **Refusals** — Transform outputs name their transform. Streams under `derived:` and `experiment/` sources are refused. A bare name several sources share lists them. Writes and registrations of a held stream return 409 with a structured body: `stream_deleting` (resend unchanged) or `stream_deleted` (listing the deleted streams).
- **Undelete** — Only a `deleted` record can be undeleted. A `deletion` argument naming another record is refused (`stale_lifecycle_request`), and the request ID makes resends idempotent. A deletion request ID used again returns its record, even after undelete (`undeleted`), so an old retry never touches a new owner.

**Stage 3 · Drivers** (2026-12-17).

- **One policy** — `IngestDriver._submit`, shared by polling, event and file drivers. Only `stream_deleted` lets the driver drop rows. It suspends the named streams, drops their rows and sends the rest under `<request id>~<sha256 of the streams left out>[:16]`. The same rows left out give the same ID, so a resend after a lost reply is deduplicated. The original ID is never reused for a smaller payload. Callbacks (broker acknowledgements) and file cursors advance only on acceptance. A request left with no rows counts as accepted. `stream_deleting`, timeouts and other errors keep the rows. While suspended, `add` drops readings and counts them, and registration skips the stream.
- **Refresh** — Drivers read `GET /streams/deleted` at setup, before registering. The runner reads it again whenever `stream_lifecycle` moves, checked with the graph every `graph_poll_interval`. An undeleted stream leaves the suspended set and registers again on the next insert. A refusal made at a revision older than the last refresh suspends nothing new, so a late refusal cannot undo an undelete.
- **Health** — The runner writes `{"health": ...}` lines on its status pipe when the driver's health changes: sources, active and total streams, and each suspended stream with since, deletion and skipped count. The supervisor keeps the latest per driver, in memory only. `driver list` shows `degraded` and `streams=active/total`, and `driver inspect NAME` the suspended streams. Previews and `stream list --deleted` name the running drivers whose health lists the source.

**Departures from the design.**

- Raw graph edits are checked by what they name, not access-controlled (see the correctness pass below). Before that pass they were not gated at all.
- Experiment streams are refused like outputs. Experiments own their streams' lifetime.
- Undelete restores the right to register, not a registration. A driver re-registers with its current declaration. A user without a driver registers again by hand.
- A refused withdrawal keeps its row as `withdrawn` instead of deleting it, so the lifecycle revision never goes backwards.
- A resent retirement after history pruned its epoch returned `Refused` from the snapshot wait. Acquirium now takes the latest snapshot in that case. Escapement documents the refusal, so nothing changed there.
- The deletion preview needed staged base graphs. `_SelectionSnapshot` answered queries with staged transform sources from the published graph alone. It now keeps staged base sources too.
- The driver health report is one JSON line per change on the existing status pipe. It adds no endpoint in the driver and no health history.

**Correctness pass** (2026-12-17). Three driver and graph cases, reproduced against `a37a2d04`.

- **A deletion and undelete between two driver checks.** Nothing was left to suspend, so the driver kept the registration the deletion had removed, and its next insert failed with 400 until the stream was registered by some other means. `GET /streams/deleted?since=<revision>` now also returns `changed`: every deletion record written after that revision, of any status. A refresh registers those streams again. The revisions are the ones the lifecycle already keeps per record, and the registration is ordinary. An insert that fails while the revision has moved refreshes and sends again once, so recovery does not wait for the next check. Readings the driver read in that window go to the new stream, because it never decided to drop them.
- **A resend after undelete brought dropped readings back.** Each resend recomputed what to drop from the suspensions of the moment, so after an undelete the original request went out whole. Its earlier refusal had kept it out of Escapement's history, so it was accepted, and the new stream started with a reading from the deletion window (`[1.0, 2.0]` instead of `[2.0]`). Now each source's part of a pending delivery keeps the streams it dropped (`_Delivery.dropped`, which only grows) and the reply of a part already accepted. Every resend drops the same rows under the same derived ID, and an accepted part is not sent again. Entries live as long as the delivery and are removed when it is accepted whole. A file page whose insert failed is now kept and sent again as it was, under its request ID, where it used to be read again under a new UUID. A `collect()` frame is kept until accepted; it used to be lost on any failure, including `stream_deleting`, which loses healthy rows. Decisions stay in memory: after a driver restart, a page read again or a broker's redelivered messages start over. That is the same as a driver that missed the deletion, and no persistent driver state was added.
- **Raw graph writes.** Importing a source graph exported before a deletion put the registration back. Queries listed the stream again while every write was refused, and repeating the delete returned `deleted` without touching the graph. `insert_graph` now passes the parsed triples, and `sparql_update` the ground terms of its `INSERT DATA` and `INSERT` templates, to the registration gate first (`Manager._refuse_held_streams`). A held stream or its `__point` refuses the whole write with the structured 409. Removals pass. A template variable bound by `WHERE`, or a `LOAD`, cannot be seen in advance; for those, a repeated `delete` of a completed deletion removes the registration again and reconciles. This is not access control: other graph content is unaffected.
- The gate intersects the held set with the incoming terms before sorting, so checking a large model import costs a set intersection.

**Measurements** (2026-12-17, laptop, DuckDB, in-process server unless noted). A stream with 5 million readings and a neighbour with 500,000 were sealed into two shared Parquet files. An unrelated source wrote 10 rows every 20 ms throughout.

| Measure | Result |
|---|---|
| Preview, 5M-reading stream, no transforms installed | 50 ms (200k: 33 ms) |
| Delete, record to retired | 251 ms (200k: 206 ms). Current reads return nothing when the call returns |
| Unrelated inserts, median and max | before 20.9 / 51.6 ms, during 27.9 / 39.2 ms, after 20.3 / 52.1 ms |
| Reclamation after prune and flush | 0.4 s. 2 files and 19.2 MB became 1 file and 1.75 MB, with the neighbour's 500,000 readings intact |
| Driver child process, real server, 0.2 s ticks | preview 17 ms, delete 127 ms, driver `degraded` 1.0 s after delete, reporting resumed 7.4 s after undelete (default 10 s graph check) |

| Item | Commit | Verification |
|---|---|---|
| Source retirement, reclamation, bindings, docs | `0fc0cc4` | `tests/engine/retirement/sources.rs`. Native, sealed and mixed sources in a file shared with an unrelated stream: catalog, current reads and `extent` lose the stream; `changed_since` reports the whole timeline; an earlier snapshot keeps the ID and readings across reopen and maintenance; the name restarts empty with a higher ID; once the snapshot is released, maintenance removes every old row (counted from the native tables and Parquet files directly) and rewrites the shared file with the other stream intact; the reclaimed ID is never reassigned after reopen. Also: an emptied source; stale and resent retirements after name reuse; refused outputs and bound sources with nothing changed, then an unbinding activation queued ahead of the retirement and automatic rebinding to a new, empty source; writes admitted before and after in separate epochs; four threads writing 200 requests around a retirement, each landing wholly under the old or the new ID by admission order; the memory store; crashes before and after the retirement commits and a failed file rewrite retried by the next flush. `retirement_law`: seeded writes, retirements, resent and stale requests, held snapshots, flushes, prunes and reopens on native and sealed layouts, checked against an oracle and against the physical rows. `postgres_refuses_source_retirement`. The request-log proptest includes `Retire`, and a golden test fixes its encoding. Python: `test_retired_source_starts_again_and_stale_retirement_is_refused`. |
| Acquirium deletion: record, gate, graph cleanup, preview, CLI, HTTP, client | Acquirium `e78ee966` | `tests/unit/test_stream_deletion.py`. A preview changes nothing (graph, plan digest, readings) and shows tank 1's instance removed and waiting while tank 2 is unchanged. Delete then reconcile: current reads, catalog and graph lose the stream; tank 1 waits; tank 2 keeps its outputs; writes and registration are refused with the structured 409; undelete, register again and rebind with an empty stream. Both outputs of a two-output transform refused, with values, graph and plan unchanged; a canonical replacement refused while the raw stream under it is previewed with its chain and deleted. A registration never written, deleted with its generated point; an ambiguous bare name. Stale confirmations: a graph or plan change returns a fresh preview, a reused name is refused, a stale undelete refused. A write validated before the block (a slow ingest on another thread) lands before the retirement while later writes are refused. CLI dry run, decline, a stale re-prompt, list and undelete, a refused output. |
| Interruption and resend after expiry | Acquirium `e78ee966`, `1bfd4907` | `test_an_interrupted_deletion_keeps_the_block_across_restart_and_resumes`, failing after the graph, plan and retire steps in turn. The record is `failed` and writes are refused with `stream_deleting`, across a server restart; recovery finishes against the original ID, and the neighbour's readings are intact. A lost acknowledgment resends and returns the same record. Undelete, register again and write a new reading, then resend the old request: `undeleted`, nothing changed. The old retirement itself is resent while Escapement retains its receipt, after history is pruned past it, and as a request Escapement never saw. The new registration, readings and graph links stay intact each time. |
| Drivers: mixed batches, suspension, health | Acquirium `6efcb3f5` | `tests/unit/test_driver_deletion.py`. Polling: a mixed tick keeps the other stream, acknowledges once, counts skips, survives a driver restart (suspended before registering) and resumes on refresh after undelete with an empty stream. Event: a network failure keeps both rows and runs no acknowledgment; the retry acknowledges after acceptance, and a batch of only the deleted stream is acknowledged without looping. A lost reply resent under the derived ID is deduplicated by the engine. A stream still being deleted is never dropped. File: the cursor holds on a network failure and advances after the rest is accepted, including for a page of only the deleted stream. The runner refreshes on a lifecycle change and reports health. `tests/integration/test_driver_deletion_runtime.py`: a driver child process under a real server goes `degraded`, `driver inspect` lists the suspension and skips, the other stream keeps reporting, and undelete resumes without a restart. |
| Docs and changelog | Acquirium `a37a2d04` | `docs/explanation/stream-lifecycle.md` "Deleting a stream", `docs/explanation/drivers.md` "Deleted streams", the CLI, HTTP and client references. The client example's output was checked against a server. |
| Correctness pass: missed deletions, resend decisions, raw graph writes | Acquirium `2dfad736`, `da0b5b48` | `tests/unit/test_driver_deletion.py`, seven tests, all failing at `a37a2d04`. A deletion and undelete missed between polls, recovered both by refresh and by the failing insert. A lost reply resent after undelete: the same receipt, the acknowledgment once, then `[2.0]`, not `[1.0, 2.0]`. Delete, undelete, delete and undelete again, keeping the first decision. The same for an event driver with its acknowledgment, and for a file page with its cursor. Two sources, where the accepted part is not sent again. A `collect()` frame kept while a stream is being deleted. `test_raw_graph_writes_cannot_register_a_deleted_stream_again`: an exported registration imported again and an `INSERT DATA` link are refused with nothing written; removals and unrelated edits pass; a `WHERE`-bound template's registration is removed by a repeated delete. Full Acquirium suite at `2dfad736`: 1933 passed, 48 skipped, the same 3 pre-existing failures. |
| Full suites | — | Escapement at `0fc0cc4`: release build 413 passed, 5 ignored, and the other targets; `cargo fmt --check`, clippy with `-D warnings`, `scripts/check_release.py`; Python bindings 36 passed; `examples/tanks`. Acquirium at `a37a2d04`: 1925 passed, 48 skipped, 3 failed. All three also fail at `fb10d2d3`, before this work: `test_recording_commits_before_publication_and_reads_at_the_recorded_epoch[duckdb]`, `test_managed_runtime_refuses_legacy_store_before_making_runtime_dir`, and `test_config_installs_the_sine_driver_and_python_threshold`, a race between the driver's newest reading and its derived value (4 of 5 runs failed at `fb10d2d3`). pyflakes reports nothing new in the changed files. |

## D · Explicit recomputation

### D1 · What does a requested date range select?

**Decision** — Accept multiple half-open anchor ranges per request. Merge overlapping and touching ranges with `IntervalSet`, preserve gaps and intersect the result with each selected healthy instance's active interval. Omit `ranges` to request the entire eligible history. Mark the selected windows dirty even when their inputs are unchanged.

Use the installed definition, normal input context and previous state. Preserve the instance bounds. Propagate actual differences normally, including sequential effects beyond the requested end. Keep speculative execution without publication in the read-only trial work.

#### D1a · What can a user target?

**Decision** — The transform instance is the smallest unit of recomputation. Evaluate all its output ports together. Users can select a named transform across all scopes or restrict it to specific scopes, with optional time ranges in either case. Acquirium resolves the selection to explicit Escapement instance identities.

For example, `client.recompute("PCAScore")` selects all eligible history across all scopes. Adding `scopes=["urn:building:engineering"]` limits the request to Engineering Hall. The CLI exposes the same selection through `acquirium transform recompute PCAScore --scope urn:building:engineering`.

#### D1b · How are time ranges supplied?

**Decision** — Use a single optional Python argument, `ranges`, containing a sequence of `(start, end)` pairs. Use the same shape for one interval or several. Omit it to select all eligible history. There are no separate `start` and `end` keywords. The CLI uses one `--range START END` per interval.

```python
client.recompute("PCAScore", ranges=[("2025-03-01", "2025-03-08")])
client.recompute("PCAScore", ranges=[
    ("2025-03-01", "2025-03-08"),
    ("2025-09-01", "2025-09-08"),
])
```

#### D1c · How are open endpoints and invalid ranges handled?

**Decision** — Reuse Section A's absolute timestamp parsing and half-open intervals. A start is inclusive and an end is exclusive. Use `None` for either open endpoint. Omitting `ranges` and passing `[(None, None)]` both select all eligible history.

Reject `ranges=[]` and any pair with equal or reversed finite endpoints before merging. Merge overlapping or touching intervals, preserve gaps and clip to each instance's active bounds.

#### D1d · What if there are no eligible windows?

**Decision** — A valid selection with no eligible windows succeeds without running the transform. Report zero windows and explain when the request falls outside the instance's active bounds or lacks driving observations. If only some selected instances have eligible windows, recompute those and report the others separately. Preview may only have an estimate when input extents contain gaps.

Reject an unknown transform, an unknown explicitly requested scope or an invalid range. Never silently broaden an invalid selection to all instances or all history.

#### D1e · What if a selected instance has failed?

**Decision** — Recompute healthy instances and report each skipped failure with its instance, reason and guidance to retry. Leave the existing failure in place. If the user explicitly targets only a failed instance, return an error directing them to retry it. Keep retry separate from recomputation.

#### D1f · What if an instance is already backfilling?

**Decision** — Apply the same recomputation semantics whether an instance is current or backfilling. Merge requested ranges into the existing work. Force reevaluation of previously completed eligible windows. Let pending work satisfy the request when it actually evaluates the requested windows against the applicable plan and inputs. Merely moving a frontier past an unchanged window cannot count as evaluation. Preserve unrelated backfill and avoid duplicate evaluation for overlapping work.

**Reporting** — Preview and acknowledgment identify the requested ranges per instance and distinguish previously built windows that need reevaluation from work that overlaps a pending backfill. Label estimates. During execution, distinguish the request's remaining work from the instance's overall backfill. Report completed, skipped, failed and superseded work separately. Never report completion solely because a request was admitted or a pass finished.

**Verification** — Request January through May while an hourly backfill has reached March. Verify January and February run again, pending March through May windows count once, and ordinary June work continues. Compare results to a fresh build and check that progress remains accurate across restart.

#### D1g · How does a caller follow a request?

**Decision** — Submit asynchronously by default. In Python, `request = client.recompute(...)` returns a handle with `request.status()` and `request.wait()`. The CLI returns the accepted request ID and a summary of scheduled work. Add `--wait` to wait for that request. Reuse Escapement receipts and Section B's live display where possible.

Report completion against the requested work. A request can finish while unrelated backfill continues. Verify that status and waiting agree when this happens.

#### D1h · Does completion include downstream repairs?

**Decision** — Python `request.wait()` and CLI `--wait` wait for the requested instances' work only. Report successful completion once the requested eligible windows have been evaluated and their results published, including evaluations that yield no differences. A valid no-op can complete immediately. Normal value-change propagation continues independently.

Show downstream freshness separately using Section B inspection data. A downstream instance can still be backfilling, waiting or failed when the request succeeds. Its current status alone does not establish which request caused its outstanding work.

Verify that waiting for Cleaning returns after its requested results are visible even when HourlyMean is still repairing. Check that status and the CLI distinguish both outcomes.

#### D1i · What happens when requests overlap?

**Decision** — Share pending evaluations that satisfy both requests. Keep a separate receipt, progress and completion status for each request. An evaluation completed before a new request was submitted cannot satisfy that new request. Reuse interval and scheduling mechanisms to combine pending work while retaining each request's coverage.

For example, one request covers January through March and another covers March through May. Evaluate pending March windows once for both. Reevaluate March windows already completed before the second request. The first request can finish without waiting for April or May. An April failure does not invalidate the first request.

Verify both arrival orders, a partially completed overlap and a restart with shared work pending. Check each receipt against its own requested ranges.

#### D1j · What happens if a requested evaluation fails?

**Decision** — Preserve published results and outstanding forced ranges. Record the error and failed window when known. Let unrelated instances continue. If requested work fails, `request.wait()` raises an exception carrying the request ID and progress. Show completed, failed and remaining work in the CLI.

Use the existing instance retry mechanism to resume unfinished work under the same request. Preserve progress across restart. Verify that a failure in July leaves completed January–June results intact and that retry finishes the request without repeating completed work solely because of the failure.

#### D1k · What if the caller stops waiting?

**Decision** — A timeout raises an exception and Ctrl+C ends the CLI wait. Neither action nor closing the client cancels server work. Keep the request ID available so callers can reconnect, inspect progress and wait again.

**Future quality-of-life feature** — Defer explicit cancellation this release. A future design should let users stop an accidental large recomputation while preserving published results, work shared with other requests and ordinary backfill. Plan changes still follow D2.

#### D1l · How do users preview and confirm recomputation?

**Decision** — Reuse Section B's impact estimates and Section C's confirmation conventions. Show selected instances, requested and eligible ranges, overlap with pending work, estimated windows and input rows, skipped instances with reasons and potential downstream effects. Preview runs no calculations and submits no work.

| Interface | Behavior |
|---|---|
| `acquirium transform recompute PCAScore --dry-run` | Preview only. |
| `acquirium transform recompute PCAScore` | Preview and ask for confirmation before submitting. |
| `--yes` | Submit without prompting. |
| `--wait` | Wait after submission, with or without `--yes`. |
| `client.preview_recompute(...)` | Preview the same selection accepted by `client.recompute(...)`. |
| `client.recompute(...)` | Submit directly without prompting. |

### D2 · What if the plan changes during recomputation?

**Decision** — The active plan takes precedence. Continue requested work for unchanged instances. A redefinition supersedes pending work for that instance with its normal rebuild. Removal ends that instance's work. Report superseded work separately from successful completion. Never transfer an old request to a new owner that reuses the name.

#### D2a · What if bounds or bindings change during recomputation?

**Decision** — The installed plan governs outstanding work. When bounds narrow, continue pending work that remains eligible and report newly ineligible pending ranges as superseded, with the reason. Apply ordinary retractions to outputs that leave the bounds. Keep completed evaluations distinct from work superseded before it ran.

When bindings change, evaluate remaining windows against the new bindings. Ordinary reconciliation repairs any additional affected windows. Never retain an obsolete plan solely to finish a request.

Verify a request for 2024 when the start moves to July 1 during processing. Check that pending anchors before July are superseded, earlier outputs retract and eligible work continues. Also test rebinding during a partially completed request.

#### D2b · What if the plan changes between preview and confirmation?

**Decision** — Reuse Section C's revision checks. Remember the preview's target identities, graph revision and installed plan revision or digest. Release the lock while the user reviews the preview. Revalidate before submission. Reject the stale request if a target was removed or replaced, even when a new instance has the same name. Otherwise, if the graph or plan changed, refresh the preview and ask again. Ordinary readings and backfill progress do not require another confirmation.

For `--yes` and direct Python submissions, resolve against the current installed plan at submission. Once admitted, follow D2 and D2a.

### D3 · Implementation and verification checklist

The [build path](../../crates/escapement/src/repair/instance.rs) can skip independent windows when their inputs and definition are unchanged. A frontier alone loses which disjoint ranges were forced. Reuse the request log and receipts. Verify that unfinished ranges survive pass limits and restart, completed work stays complete, and concurrent corrections still propagate. Include a two-range case with an untouched gap and a restart after the first range.

- [x] **Escapement** — Verify forced evaluations with unchanged inputs, full look-back, disjoint and open ranges, active bounds and sequential propagation beyond the end. Compare results to a fresh build. Check that unchanged outputs trigger no downstream repairs. ([D4](#d4--implementation-record), stages 1–2)
- [x] **Escapement** — Exercise overlapping requests and pending backfill with small pass budgets. Restart between ranges and during shared work. Check independent receipt progress and completion, preserving gaps and completed work. ([D4](#d4--implementation-record), stage 2)
- [x] **Both** — Verify failure reporting, retry, waiting, timeout and reconnection. Check that requested results are visible at successful completion while unrelated backfill and downstream repairs can continue. ([D4](#d4--implementation-record), stages 2–4)
- [x] **Both** — Change bounds and bindings mid-request, redefine or remove an instance and reuse its name. Verify completed, pending and superseded ranges against each original selection. ([D4](#d4--implementation-record), stage 2)
- [x] **Acquirium** — Test scope selection, invalid inputs, no-ops and skipped failures. Verify read-only preview, cancellation at the prompt, direct submission and CLI waiting. Expand a previewed selection from 30 to 130 instances and require fresh confirmation. Test replacement under the same name separately. ([D4](#d4--implementation-record), stage 4)

### D4 · Implementation record

Branch `transform/recompute` in Escapement, from `9d7bc94`. Acquirium branch `escapement-integration`, from `da0b5b48`.

**Stage 1 · The Escapement request** (2026-12-17).

- **Request** — `Engine.recompute(request_id, instances, ranges)` appends `Request::Recompute`. Ranges are half-open anchor intervals with either end open, and leaving them out means all of history. The request is deduplicated like any other.
- **Admission** — Refused whole: an empty list of ranges, an empty or reversed range, no instance, an instance the plan in force after the requests before it does not have, and a store that cannot recompute (PostgreSQL, layout 9). The engine refuses a request that names only a failed instance and points to retry.
- **Epoch** — The source epoch that applies the request writes one row per instance to the new `recomputations` table (layout 11): the request, the applying epoch, and the requested, remaining and superseded anchors, with a reason. Ranges are merged and cut to the instance's active interval. An instance that has failed, or whose active interval the ranges miss, is skipped with the reason and leaves no work. An epoch ends before an activation that follows a recompute request, so the request resolves against the plan it was admitted under. The note key `recompute` makes the evaluator reload its rows.

**Stage 2 · Forced execution** (2026-12-17).

- **Where it runs** — In build passes, the existing path for work at a fixed cursor. Remaining anchors before an instance's frontier form a forced root. The planner gives it a chunk sized like a slice, which is evaluated as live work on the built side without moving the frontier. Anchors at or past the frontier are evaluated by the slices that pass them, so a request over a backfill evaluates each window once.
- **Values** — A forced window that returns the same values publishes nothing, and nothing downstream runs. A reader whose built side changed takes a turn where outputs changed. A sequential instance goes on past the range while its results change.
- **Read point** — An evaluation counts toward a row only if it read the applying epoch or a later one (`Forced::evaluated`). An evaluation made before a request was applied never satisfies it. One made after counts for every request that wants the window.
- **Commit** — Rows change in the pass's own transaction. Reconcile claims the anchors a turn evaluated and drops turns whose rows a concurrent live pass changed.
- **Failures** — Rows keep their remaining anchors. A request is `failed` while remaining work sits behind a failed instance's frontier, or is held by failed upstream instances. Retry resumes the work without repeating completed anchors.
- **Plan changes** — Replanned live passes apply D2:

  | Change | Result |
  |---|---|
  | Unrelated change | Continue |
  | Rebinding | Continue |
  | Widened bounds | Continue |
  | Narrowed bounds | Supersede the anchors that left them, with the reason |
  | Redefinition | Supersede the rest; its rebuild evaluates every window |
  | Removal | Supersede the rest |
  | A new instance under the name | Never takes up the old rows |
- **Budgets** — A build pass's turns on built sides are never postponed or fitted to the budget (`Dirty::built_side`). The randomized laws found the problem this rule fixes. Postponed, such a turn made a record that reflected the build's cursor, which hides build epochs' changes from later slices. A reader under a four-row budget then passed every window without evaluating one. The turn is still bounded by the planned chunk and the outputs that changed. The final review narrowed this for instances that read their own output (below).
- **Restart** — Opening resumes build passes while forced rows remain. Before this fix, forced work stopped at reopen.

**Stage 3 · Status, waiting and preview** (2026-12-17).

- **Status** — `Engine.recomputation(id)` and `recomputation_of(receipt)` report `admitted` while the request is in the log, then `pending`, `complete` or `failed`. Each instance is `pending`, `complete`, `superseded`, `skipped` or `failed`, with requested, completed, remaining and superseded anchors and window counts, a reason, an error and the instances holding it. Status reads the rows, then the log, then the rows again, because the driver can apply the request between the first two reads. Acquirium's CLI test found that race.
- **Waiting** — `wait_recomputation(id, timeout)` waits on publications. `Timeout` leaves the work running, and any caller can wait again by ID.
- **Retention** — Prune keeps every row of a request while any of its rows has work remaining (the final review fixed per-row pruning). A finished request's rows go together once retention passes the epoch that applied it, and status then says so.
- **Preview** — `preview_recompute(instances, ranges)` reads one snapshot and evaluates nothing. Per instance, it reports:
  - requested and effective ranges;
  - anchors evaluated again, and anchors already pending;
  - windows and pending windows;
  - input and output rows;
  - what was skipped, and why;
  - whether the instance is sequential;
  - downstream instances;
  - whether the work fits one pass's limits.

  Counts are upper bounds from stored extents. There are no time estimates or percentages.
- **Bindings** — Python `Engine.recompute`, `preview_recompute`, `recomputation` and `wait_recomputation`.

**Stage 4 · Acquirium** (2026-12-17).

- **Selection** — `Server/recompute.py` resolves a transform name and optional scopes to instances of the adopted plan. An unknown transform or scope is refused, and so are empty scopes.
- **Confirmation** — `expect` holds the graph revision, the plan digest and an identity per instance: a digest of its template's definition and its own row, without annotations. Under the transforms lock, an instance that was removed or replaced under the same name refuses the request with 409 `recompute_target_changed`, and nothing is admitted. Any other graph or plan change returns 409 `recompute_preview_stale` with a fresh preview.
- **Interfaces** — Python: `client.recompute(name, scopes=, ranges=)` returns a `Recomputation` with `status()` and `wait(timeout=)`; `preview_recompute` and `recomputation(request_id)`. CLI: `transform recompute NAME --scope --range START END --dry-run --yes --wait --json` and `transform recompute-status ID`. HTTP: `POST /transforms/recompute/preview`, `POST /transforms/recompute`, `GET /transforms/recompute/{request_id}?wait=`.
- **Waiting** — The server waits at most 30 s per call, and the client calls again. `RecomputationTimeout` and `RecomputationFailed` carry the request ID and progress. Ctrl+C ends only the CLI's wait.

**Departures from the design.**

- An instance whose active interval the ranges miss is reported as `skipped`, with the reason, rather than as a zero-window success. The request still completes.
- Reconnection by request ID lasts until retention passes a finished request's applying epoch. Unfinished requests are always kept.
- Acquirium's per-instance identity is its own digest of the installed definition. Escapement's instance identity is the name, which a replacement keeps.
- PostgreSQL refuses recomputation, deferred with storage expansion. Cancellation is deferred, as D1k planned.
- Built-side turns are never postponed in build passes. Except for instances that read their own output, they also run whatever the pass budget. This changes Section 4's budget rule for build passes.

**Measurements** (2026-12-17, laptop, DuckDB). An hourly instance over two years of readings (17,520 windows), with two 7-day ranges, measured through the Python bindings.

| Measure | Result |
|---|---|
| Initial build | 1.48 s |
| Preview | 130 ms: 336 windows |
| Recompute and wait | 326 ms: 336 windows completed, state `complete` |
| Status | 53 ms |
| Rust test `two_weeks_of_hourly_windows_force_336` | 1.2 s including the build; the function runs exactly 336 times |

| Item | Commit | Verification |
|---|---|---|
| Request, rows, forced execution, status, preview | `47d2710`, `e0196b7` | `tests/engine/recompute.rs`, 20 tests and a crash worker. Two disjoint ranges force exactly their windows and none between, with default and small budgets, and unchanged values change nothing downstream. Changed results repair the reader where they changed. Omitted ranges cover all history. A sequential instance propagates past the range. Ranges are cut to the active interval, and a miss is skipped. Refusals. Deduplication, and status after reopening. A failure holds work, `wait` times out, and retry resumes it. Plan changes per D2, rebinding mid-request, and redefinition. Overlapping requests in either order, and partly completed overlap across a restart with shared work pending. A request over a backfill evaluates each window once and matches a fresh build. Real process exits before and after a commit at three points, and between two ranges with the gap untouched. A four-row budget. 336 windows. `recomputation_laws`: random ranges with open ends, overlaps and gaps, against random budgets. The request-log golden test includes `Recompute`. |
| Python bindings | `18194df` | `test_recompute_previews_waits_and_reports_by_request_id` |
| Docs | `e4cafb4` | `docs/freshness.md` "Recomputation", with a table comparing repair, retry, recompute, preview and simulation. `docs/execution.md` "Build passes". `docs/storage.md` "Recomputations". `docs/api.md` regenerated. Changelog. |
| Acquirium selection, confirmation, client, CLI, HTTP | Acquirium `b91ab1b9` | `tests/unit/test_recompute.py`, 7 tests. A preview changes nothing, then evaluates only the requested window of one scope, and the request is followed and resent by ID. All scopes and all history by default. A preview of 30 instances refused once the selection grows to 130, then confirmed fresh. Replacement under the same name and removal are refused, while an unrelated graph change asks again. Refusals. `wait` raises with the request and its progress. CLI dry run, decline, `--yes --wait --json` and `recompute-status`. |
| Acquirium docs | Acquirium `9391c165` | The how-to "Recompute history", and the CLI, client and HTTP references. Changelog. |
| Full suites | — | Escapement: release build 434 passed, 5 ignored, 74 unit and the other targets; `cargo fmt --check`, clippy with `-D warnings`, `scripts/check_release.py`, a type check with the `postgres` feature; Python bindings 37 passed; `examples/tanks`. Acquirium at `9391c165`: 1940 passed, 48 skipped, 3 failed in 31 min. Two are the known failures recorded in C6 (`test_recording_commits_before_publication_and_reads_at_the_recorded_epoch[duckdb]`, `test_managed_runtime_refuses_legacy_store_before_making_runtime_dir`). The third was the new CLI test: in the full suite a log handler another test left on a closed stream wrote to stderr, which `CliRunner` mixes into `output`. It now parses `stdout` (`75f8fdf3`), and the module passes, 7 tests. The sine driver race recorded in C6 passed this run. pyflakes reports nothing new in the changed files. |

**Final review** (2026-12-17). A targeted correctness and performance review of the D4 work.

- **Completed statistics changed afterwards** — Confirmed. Window counts came from `Reach::count` over the stored extents at the current epoch, a hull that counts every grid anchor between the first and last reading. A 1-second grid with readings at 0 and 3 reported 4 windows, and 1001 after a reading at 1000. Each row now stores `evaluated`, the windows its evaluations brought to the read point, counted when the pass commits them, never twice (`Forced::evaluated`). The status reports `windows: {evaluated, remaining}`: `evaluated` is exact and fixed once nothing remains, and `remaining` is at most that many left, an estimate from extents that is computed only while work remains (zero after, `None` when it cannot be estimated). Preview counts stay estimates and are labeled as upper bounds. Acquirium's client, CLI and HTTP show "N windows evaluated, at most M left". Test `a_finished_request_keeps_what_it_did`: sparse readings at 0 and 30. A finished request's status is identical after an insert at 1000, a correction that reruns the instance, a deletion, narrowed bounds, removal of every instance and reopening.
- **A confirmation did not bind its selection** — Confirmed: an `expect` from a preview of one scope and one hour admitted all scopes and all history. `expect` now carries the normalized selection: transform, sorted unique scopes (`None` for all) and merged ranges (touching and overlapping ranges joined, all history as `None`). A different selection is refused with 409 `recompute_selection_mismatch` (`RecomputeSelectionMismatch`), and nothing is admitted. The same selection spelled differently is accepted, and submission without `expect` is unchanged. Each instance's identity now includes its row's `since`, so removal and recreation under the same name with an identical definition (same plan digest) is refused as `recompute_target_changed`. Tests `test_a_confirmation_covers_only_its_selection` (seven other selections and another transform refused, an equivalent spelling accepted, direct submission) and the recreation case in the replacement test.
- **Build-pass budget** — Measured with the ignored harness `recompute_stress`. Hourly windows over two years: one week of `t/a` is recomputed in mid-history at three budgets while another thread ingests every 25 ms. Four downstream shapes: 50 readers (fan-out), a 30-day rolling sum, a running total that reads its own output (sequential), and 8 × 8 readers in two levels. Every run's values match a computation from the readings (`wrong=0`). Ingestion latency stayed at a median of 140–210 ms and a maximum of 190–310 ms throughout, so unrelated processing was unaffected. The exemption was material for one shape. A built-side turn of an instance that reads its own output carried the change through the rest of the history in one pass, and after each run its carry read the stored output of every change the turn had made. One pass at a 2,000-row budget charged 38.4 million rows, held 176 MiB more and took 13 minutes. Two changes, both with existing mechanisms:
  - A build pass's built-side turn of such an instance counts its reads as a live turn does (`Work::fit_reads`) and stops at a cut, at least one bucket. Its frontier moves back to where the carry stopped (`Work::rewound`), and its slices in later build passes evaluate every window from there, so nothing depends on the record's `reflects`. Retractions are not counted, so the turn is never postponed. Test `a_carry_behind_a_recomputation_spreads_over_build_passes`: under a four-row budget the reader advances a few windows a pass, evaluates each window once and matches the expected totals. Without the change it fails.
  - After each run the carry looks only at the run's bodies (`Work::carry`). Earlier runs' carried anchors stay pending until evaluated, and a later change brings the windows that read it, so the pending set is the same.

  Other shapes stay exempt: their work is the chunk times the readers that read it, and the measurements bound it.

  | Scenario | Budget | Rows charged in the largest build pass, before → after | Input rows sent in a pass | RSS growth (MiB), before → after | Request complete (s), before → after |
  |---|---|---|---|---|---|
  | Sequential | 2,000 | 38,434,838 → 13,395 | 8,928 → 1,800 | 176 → 74–125 | 790 → 131 |
  | Sequential | 20,000 | 4,311,719 → 47,064 | 8,928 | 121 → 30–46 | 87 → 75 |
  | Sequential | 500,000 | 198,455 → 44,739 | 8,928 | 32 → 28–42 | 3.8 → 3.5 |
  | Fan-out, 50 readers | 2,000 | 15,456 | 8,568 | 65 → 82 | 12.7 |
  | Fan-out, 50 readers | 500,000 | 10,248 | 8,568 | 19 → 32 | 0.8 |
  | Rolling 30 days | 2,000 | 2,832 | 640,416 | 19 → 18 | 9.4 → 10.3 |
  | Rolling 30 days | 500,000 | 2,832 | 3,936 | 20 | 0.4 |
  | Two levels, 8 × 8 | 2,000 | 23,520 | 12,264 | 27 → 93 | 19.9 → 20.4 |
  | Two levels, 8 × 8 | 500,000 | 15,456 | 12,264 | 31 → 27 | 0.8 |

  RSS growth is the change in peak resident memory over the whole run, ingestion included, and varies by tens of MiB from run to run; ranges give two runs. The sequential rows after the change are from the final code.
- **Retention of partly completed requests** — Confirmed: DuckDB pruned finished rows one by one, so a request whose other instance still had work lost the finished instance's row, and its status lost that instance. Prune now deletes a request's rows together, once none has work remaining and the request was applied before the retention point; the test store does the same. Test `retention_keeps_a_request_whole_while_work_remains`: one instance completes while the other is held, retention passes the applying epoch, the held instance fails, is retried after a restart and completes, and the request stays whole throughout. Only once every row is finished does a prune remove it. With the old SQL the test fails.
- **Found during the review** — A retry applied but not yet evaluated left the failed record's error in place, so `wait_recomputation` returned `failed` at once. Status now reports a failure only once live passes have evaluated every applied request.

| Item | Commit | Verification |
|---|---|---|
| Exact window counts, whole-request retention, failure after retry | `ff61c85` | `a_finished_request_keeps_what_it_did`, `retention_keeps_a_request_whole_while_work_remains`, `recomputation_laws` (now also checking `evaluated`), the `Forced` unit tests, and the bindings test of the `windows` dict |
| Bounded carry in build passes | `c82ad03` | `a_carry_behind_a_recomputation_spreads_over_build_passes`, `a_reader_follows_a_recomputation_under_a_tiny_budget`, `recompute_stress` |
| Docs | `821487b` | `docs/freshness.md` "Recomputation", `docs/execution.md` "Build passes", `docs/storage.md` "Recomputations", changelog |
| Acquirium selection binding and identical recreation | Acquirium `8bdb6d03`, `3c2819aa` | `tests/unit/test_recompute.py`, 8 tests. The how-to, client and HTTP references, changelog |
| Full suites | — | Escapement release build: 437 passed, 6 ignored, 74 unit and the other targets; `cargo fmt`, clippy with `-D warnings`, `scripts/check_release.py`, a check with the `postgres` feature; Python bindings 37 passed after `docs/api.md` was regenerated; `examples/tanks`. Acquirium with the new wheel: 1942 passed, 48 skipped, 2 failed in 34 min. Both failures are the known ones recorded in C6, and the CLI test fixed in `75f8fdf3` passes in the full suite. |

**Limitations after the final review.**

- In build passes, built-side readers that do not read their own output still run whatever the budget. A pass's reads are the chunk's readers' windows: 23,520 rows at a 2,000-row budget for two levels of 8 readers. This is bounded by the recomputed range and the fan-out, not by history.
- Small budgets make small build runs (`pass_rows / 2048` windows, at least one). A carry then runs a window or a few at a time, each run reading its stored output and carry separately: 8,760 windows took 75 s at 20,000 rows and about 12 minutes to build downstream at 2,000, against 3.5 s at the default. Ingestion was unaffected.
- With small runs, a wide look-back sends its whole look-back with every run: 640,416 rows sent for 2,832 read with a 30-day window at 2,000 or 20,000 rows. Each run is bounded; the total time grows.
- `remaining` is an estimate from stored extents, so gaps between sparse readings count.
- The stress harness is `#[ignore]` and takes about 18 minutes: `cargo test --release -p escapement --test escapement -- --ignored --nocapture recompute_stress` (`STRESS_SCENARIO`, `STRESS_BUDGETS`).

## Code identity and historical correctness

**Decision · 2.4** — Reject manual version equivalence. Keep automatic calculation identity and rebuild affected instances when their definition changes. A version label or deployment-time assertion cannot bypass that check.

A late correction should give the same result as rebuilding from the current plan and source readings. Even a change in summation order or null handling can break that guarantee. If old results survive an implementation change, two windows with identical inputs could produce different values solely because one was repaired later.

Acquirium should narrow fingerprints to exclude unrelated edits while retaining dependencies. A future read-only comparison could run both implementations on the same sample and show changed outputs. Agreement on a sample gives developers feedback while normal invalidation still applies at deployment.

## E · Resource isolation and iteration speed

### E1 · Which resource controls should Acquirium expose?

**Decision** — Use Acquirium's existing server configuration to expose the engine controls. Preserve current defaults. In Acquirium 0.4.3b4, `Server/manager.py` passes `engine_workers` as `workers` to `Core`, which forwards settings to [Engine.open](../api.md#engineopen).

| Setting | Current behavior | Proposed Acquirium behavior |
|---|---|---|
| `engine_workers` | Defaults to 2 live Python workers. A separate build pool inherits this count. | Rename to `live_workers` and document both pools. |
| `build_workers` | Escapement accepts a positive count. Acquirium omits it. | Forward an optional override so a laptop can run two live workers and one build worker. |
| `pass_rows` | Escapement budgets about 500,000 rows read per live or build pass, including inputs and stored outputs read for comparison. Acquirium omits it. | Expose `evaluation_row_budget` as an optional override. |
| `memory_limit` | Acquirium already forwards the DuckDB buffer manager limit. | Rename to `duckdb_memory_limit` and document its scope. |

#### E1a · How should users configure the worker pools?

**Decision** — In Acquirium's `[server]` configuration, rename `engine_workers` to `live_workers` and expose `build_workers` separately. Keep the live default of two. When omitted, `build_workers` inherits the configured live count. The build pool starts on demand and handles backfill, recomputation and deferred work. Both pools share the machine's cores.

```toml
[server]
live_workers = 2
build_workers = 1
```

Verify the default, inheritance with a nondefault live count and an explicit override. Forward the counts to Escapement's existing `workers` and `build_workers` arguments.

#### E1b · How should users tune evaluation work?

**Decision** — Expose `evaluation_row_budget` as an advanced optional Acquirium server setting. Leave `# evaluation_row_budget = 500000` commented out in the example configuration. When omitted, inherit Escapement's default. Forward an explicit value as `pass_rows`. The same setting applies independently to each live or build pass. It is an approximate target for rows read, including stored outputs read for comparison.

Up to two [build passes](../execution.md#build-passes) can run concurrently. They share the build worker pool and each has its own approximate row budget. A single large window, output differences and Python allocations can exceed what a user might infer from the budget. Reducing build workers limits concurrent Python calculations while both passes can still hold data.

#### E1c · What memory does the limit cover?

**Decision** — Rename Acquirium's `[server]` setting `memory_limit` to `duckdb_memory_limit`. Pass the value to Escapement's existing `memory_limit` argument. Leave the example commented out and preserve the existing default when omitted.

The limit covers DuckDB's buffer manager only. Python workers, transform calculations and other allocations can use additional memory. No server-wide memory cap is planned for this release.

#### E1d · How do environment variables map to server settings?

**Decision** — Use the same names in Acquirium's TOML and environment configuration. Remove the old Acquirium keys `engine_workers` and `memory_limit` and their environment variables `ACQUIRIUM_ENGINE_WORKERS` and `ACQUIRIUM_MEMORY_LIMIT` in this development release. Keep no aliases or deprecation period. Preserve the existing configuration precedence and Escapement API.

| Acquirium `[server]` key | Environment variable | Escapement argument |
|---|---|---|
| `live_workers` | `ACQUIRIUM_LIVE_WORKERS` | `workers` |
| `build_workers` | `ACQUIRIUM_BUILD_WORKERS` | `build_workers` |
| `evaluation_row_budget` | `ACQUIRIUM_EVALUATION_ROW_BUDGET` | `pass_rows` |
| `duckdb_memory_limit` | `ACQUIRIUM_DUCKDB_MEMORY_LIMIT` | `memory_limit` |

### E2 · What needs new behavior?

| Request | Recommendation |
|---|---|
| Pause and resume | Pause all evaluation for a named transform and preserve pending work. See E2a. |
| Prioritize one instance | Keep the [existing ordering](../../crates/escapement/src/repair/build.rs) by direct reader count, then dependency depth, then ID. Defer manual overrides (E2f). |
| Per-window resource estimates | Preview currently estimates per-instance totals. Keep these and label their scope. Averages can hide a dense window. Defer additional scans for peak estimates. |
| Sequential repair warnings | Extend the recomputation warning to deployment and deletion previews (E2g). |

#### E2a · What does pause stop?

**Decision** — Pause the entire named transform across its instances. Continue accepting source readings and corrections. While paused, run no live calculations, backfill, repairs or explicit recomputation for that transform. Unrelated transforms continue. Preserve published outputs and outstanding requests. Pause leaves the installed plan and activity bounds unchanged and causes no retractions.

Track work that becomes stale while paused, including corrections before the previous frontier. Use normal freshness and upstream hold rules for dependent readers. On resume, catch up through ordinary repair and build processing, including outstanding forced ranges. A pause does not cancel a recomputation.

#### E2b · Does pause survive a restart?

**Decision** — Restore the pause before scheduling work after restart. A paused transform stays paused until explicitly resumed, with no expiration or schedule. Removing the transform clears its pause state. A new transform reusing the name starts unpaused.

Show the transform as paused in Section B's status display. When a dependent instance is held by the pause, identify the paused upstream transform. Verify that restart preserves pending recomputation and that resume catches up on new readings and historical corrections.

#### E2c · What happens when a paused transform is redeployed?

**Decision** — Keep the pause across reloads, definition changes, activity-bound edits and rebinding. Newly added scopes inherit the transform's pause. Install the updated plan and show pending work in status. On resume, evaluate only the latest installed definition under the current plan. Apply Section D's supersession rules to outstanding requests.

Verify that several edits while paused trigger no calculations, that new scopes remain paused and that resume uses only the final definition. Explicit removal clears the pause even if a later declaration reuses the name.

#### E2d · What happens to calculations already running?

**Decision** — Pause gracefully. Once the pause takes effect, stop scheduling new evaluations for the transform. Let in-flight calculations finish and publish valid results through the usual checks. Show `Pausing` while work drains and `Paused` once no evaluation or publication remains in flight for that transform. Preserve unfinished work for resume. Do not terminate workers or offer a force-pause option.

Verify with a long-running calculation that no new work starts while draining, the valid result is published before the status becomes `Paused`, and unrelated transforms keep running.

#### E2e · How do users pause and resume?

**Decision** — `acquirium transform pause PCAScore` and `client.pause("PCAScore")` return on acceptance. Add `--wait` or `wait=True` to wait for the graceful pause to finish. Use `acquirium transform resume PCAScore` or `client.resume("PCAScore")` to reenable scheduling. Both commands apply to the entire transform. Repeating the current state succeeds without additional work. Reject unknown names. No scope selection, confirmation prompt or dry run.

**Deferred · Emergency stop and worker diagnostics** — Keep graceful pause as the only pause mode this release. Defer both `pause --force` and displaying worker PIDs in detailed status. If an operator needs to interrupt a stuck calculation, consider an engine-managed forced pause. Verify the worker still owns the intended run before interrupting it, prevent automatic retry until resume and preserve unpublished work. A pooled worker can change assignments between displaying a PID and signaling it. A crash can also trigger retry. Treat a PID as diagnostic information only if exposed. See [execution](../execution.md) and [worker pool](../../crates/escapement/src/exec/pool.rs).

#### E2f · Can users prioritize a transform or instance?

**Decision** — Defer manual scheduling priorities. Keep Escapement's dependency-based build ordering. For a quick check, select a single scope or a short time range. Section F covers trying a calculation without publishing its results.

#### E2g · When should preview warn about sequential repair?

**Decision** — In deployment and deletion previews, flag affected sequential transforms as in recomputation preview. Show the earliest affected anchor when known. Explain that later windows may need repair until results converge. Reuse plan and preview data without scanning history to predict convergence.

#### E2h · How much impact should preview summarize?

**Decision** — Focus on pre-execution impact for deployment, deletion and recomputation. Defer new post-execution summaries. Preserve existing request progress and completion reporting.

Escapement should propagate potential effects of recalculations and retractions through the dependency graph using existing window geometry, bindings, activity bounds and interval sets. Acquirium should summarize affected transforms, instances, streams and time ranges. Keep direct work separate from conditional downstream work. Merge overlapping paths per instance before counting. Show window estimates where supported and label uncertainty, especially for sequential propagation.

Do not run user code or scan historical readings to build the summary. Verify rolling windows, disjoint ranges, converging dependency paths and sequential readers. Measure incremental preview cost against the Section B benchmarks.

#### E2i · How should the CLI present impact?

**Decision** — Share Acquirium's summary and formatting across deployment, deletion and recomputation previews. Preserve each operation's specific warnings and confirmation behavior.

| Output | Detail |
|---|---|
| Default | Summary followed by a transform-level breakdown of direct and potential downstream effects, affected ranges and estimated windows. |
| `--verbose` | Add individual instances, scopes, dependency explanations and all disjoint ranges. |
| `--json` | Return the complete structured results regardless of the default display's grouping. |

### E3 · Implementation and verification checklist

- [x] **Acquirium** — Verify TOML and environment mappings, default worker counts, inheritance and explicit overrides. Update configuration examples and document the renamed settings and memory limit scope.
- [x] **Both** — Test graceful pause during live work, backfill and recomputation. Confirm in-flight results publish before pause completes, pending requests survive restart and unrelated transforms continue.
- [x] **Both** — Check paused status and downstream holds. Exercise new readings, historical corrections, scope changes, redeployment, removal and name reuse. Compare resumed results with a fresh build.
- [x] **Escapement** — Verify potential downstream ranges for rolling and sequential readers, retractions, disjoint intervals and converging paths. Compare preview with actual repairs and measure added cost.
- [x] **Acquirium** — Check default, verbose and JSON output for all three operations. Verify summaries agree with instance details and clearly distinguish estimates from confirmed changes.

**Verification proposal** — On the same workshop laptop and dataset, compare the default two live and two build workers with two live and one build worker, holding `pass_rows` fixed. During a historical rebuild, measure live write and derived freshness latency, peak process-tree memory, time to first usable result and total build time. Vary only `pass_rows` in a second trial if memory remains a concern. Also time the first query, reload and same-name reuse.

### E4 · Implementation record

Branch `resource/control` in Escapement, from `61f10a4`. Acquirium branch `escapement-integration`, from `3c2819aa`.

**Stage 1 · Resource configuration** (2026-12-17, Acquirium only).

- **Settings** — The `[server]` table and the environment take `live_workers` (`ACQUIRIUM_LIVE_WORKERS`, default 2), `build_workers` (`ACQUIRIUM_BUILD_WORKERS`), `evaluation_row_budget` (`ACQUIRIUM_EVALUATION_ROW_BUDGET`) and `duckdb_memory_limit` (`ACQUIRIUM_DUCKDB_MEMORY_LIMIT`). The environment overrides the file.
- **Inheritance** — `build_workers` and the row budget reach `Engine.open` only when given. An omitted build pool inherits the live count, and an omitted budget is Escapement's 500,000 rows a pass.
- **Renames** — `engine_workers` and `memory_limit` are gone without aliases. A server that still sets one refuses to start and names the replacement. Counts and the budget must be positive integers; DuckDB parses the memory limit.
- **Memory scope** — The limit covers DuckDB's buffer manager only, not the Python worker processes. The configuration reference says so.

**Stage 2 · Pause and resume** (2026-12-17).

- **Request** — `Engine.pause(request_id, template)` and `resume` append `Request::Pause` and `Request::Resume`. Admission refuses a template the plan in force after the requests before it does not have, and a store that cannot pause (PostgreSQL). Pausing a paused template and resuming a running one succeed and change nothing.
- **Persistence** — The source epoch that applies a request writes the versioned `pauses` table (`template`, `since`, `until`), so a pause is part of the epoch and pruned with history. Opening restores the paused set before the evaluator starts. An activation that removes the template ends its pause in the same epoch, so a template installed again under the name starts running.
- **Taking effect** — An in-process registry holds the paused templates and counts the passes evaluating each. Each pass takes an admission guard and asks it before every turn. A paused template's turns are refused from the epoch that applies the pause; turns already admitted finish and publish. The template is `pausing` until its count reaches zero, then `paused`, and `wait_paused` waits for that.
- **While paused** — Build planning leaves out paused roots. A live pass postpones a paused instance's dirty windows, moving its frontier back, with status `paused`. A build pass postpones a paused instance whose built side changed. Its readers are held behind it, as behind a failure. Writes, plan changes, rebinds and new instances are accepted. `describe` reports `paused` with its epoch, and a recomputation's instance held by a pause reports `paused`.
- **Resume** — A resume takes effect in passes planned after it. The build passes then bring the paused instances from their frontiers through every write, then their readers, each dirty window once.
- **Waiting** — `snapshot(built=True)` does not wait for a paused template: no build pass plans its work, so a pause ends the wait as a failure does (`a3518ab`).
- **Acquirium** — `Server/pause.py`, `client.pause(name, wait=)`, `resume` and `pause_status`, `transform pause NAME [--wait]` and `transform resume`, and `POST /transforms/{name}/pause`, `GET …/pause` and `POST …/resume`. `transform list`, `inspect` and `--watch` show paused transforms and the readers waiting on them, apart from failures.
- **Lock** — Measurement found that a pause sent while a reload waited for its build waited too: the install holds `Transforms.lock` until its build ends, and `Pauses` took the same lock. Pauses and resumes now go straight to Escapement, whose admission orders them against the install's activation, and its refusal of an unknown template becomes `LookupError` (`283f6e29`).

**Stage 3 · Impact previews** (2026-12-17).

- **Propagation** — `preview` and `preview_recompute` share one walk in DAG order (`repair/preview.rs`). Each instance whose output may change passes on its output times: the bodies of its direct, retracted and potential anchors. A removed instance passes on where it retracts. Each reader takes `readers` of those times within each binding's span, the same geometry as a live pass. It merges them over every changing input, carries them to the end of time if it reads its own output, and cuts them to its active interval. Its direct anchors are subtracted, with a sequential instance's carried scope, so nothing is counted twice.
- **Counts** — Potential work is counted from stored extents, like direct work, so the counts are upper bounds. `uncertain` marks a reader driven by an input that may get output where none is stored (a new instance, a moved window). The preview reads no readings and runs no function.
- **Interfaces** — Each `InstancePreview` gains `potential` (`anchors`, `windows`, `input_rows`, `uncertain`), `sequential` and `earliest`. `RecomputePreview` gains `downstream`, each reader it reaches with its `potential`, `sequential`, `earliest` and `via`. Each recomputed instance gains `potential`, which includes a sequential carry past the ranges, and `earliest`. These are exposed in the Python bindings.
- **Acquirium** — Deployment, stream deletion and recomputation previews share one layout (`views._impact`). It shows totals, then per transform the direct work and, apart, the potential downstream work with the earliest affected time. Warnings cover sequential carries with no known end, uncertain counts, limits and skipped scopes. `--verbose` lists every instance with all its ranges, output streams and dependencies. `--json` returns the whole document, now with each instance's output streams by port and the recomputation's `downstream` and `potential_windows`. Each operation keeps its own header, reasons, checks and confirmation.

**Departures from the design.**

- Default previews moved from per-instance blocks to a transform-level breakdown, and the per-instance blocks moved to `--verbose`, as E2i specifies. Scripts that parsed the old text need `--json`.
- A sequential reader's potential work runs from its first exposed window to the last its driving readings reach. Where it actually stops depends on results, which a preview cannot know.
- Preview cost about doubles against B5 at 8,000 instances, since every downstream instance is now counted, not only named.
- In a deletion preview, a reader of a collection transform that shrinks to one member is rebound, not just exposed. Its binding's `context` gains the remaining member's aliases. This is Acquirium's existing context rule. The preview reports the reader's direct work correctly and counts no potential work on top. It is worth revisiting with the context rule, outside E.
- PostgreSQL refuses pauses, deferred with storage expansion. Forced pause, worker PIDs, cancellation, manual priorities, global memory limits, peak scans, forecasts, percentages and post-execution summaries stay deferred.

**Measurements** (2026-12-17, laptop, 16 cores, DuckDB). An in-process Acquirium server with 16 tanks of one-minute readings over 30 days (691,200 readings). `big` is an hourly mean per tank (11,520 windows), and `live` copies a separate gauge per minute. While `fresh`, a two-hour mean per tank (5,760 windows), builds over the whole history, a gauge reading is written every 250 ms and timed until `live`'s output for it is readable. The script is `perf_e.py`, kept outside the repository.

| Measure | 2 live + 2 build | 2 live + 1 build |
|---|---|---|
| Initial build of `big` and `live` | 5.6 s | 9.2 s |
| `fresh` build: first usable result | 2.9 s | 4.6 s |
| `fresh` build: total | 4.0 s | 6.5 s |
| Peak process-tree RSS during it | 1,301 MiB | 1,088 MiB |
| Live freshness during it, p50 / p95 / max | 184 / 252 / 275 ms | 190 / 238 / 253 ms |
| Live freshness idle, p50 / p95 | 210 / 223 ms | 215 / 243 ms |
| Pause during a build: applied | 45 ms | 52 ms |
| Pause during a build: `paused` (passes in flight published) | 1.9 s | 3.2 s |
| Rows of the paused build, at pause and 17 s later | 4,320 of 5,760, unchanged | 4,320 of 5,760, unchanged |
| Live freshness while paused, p50 / p95 | 189 / 254 ms | 206 / 217 ms |
| CPU of the process tree over 10 s idle while paused | 0.01 s | 0.01 s |
| Resume to built (the remaining 1,440 windows) | 1.15 s | 1.77 s |
| Reload of the same configuration | 53 ms | 93 ms |
| Same-name reuse: `fresh` removed, then installed and built | 3.6 s | 6.0 s |
| Reopen, then first query (720 rows) | 3.1 s, then 0.3 s | 3.2 s, then 0.4 s |

The second build worker cuts the build by about 40% for about 210 MiB more peak memory. Live freshness is the same either way, since live passes have their own workers. Before the lock fix, the same pause waited 2.5 s, until the build had finished.

Preview against B5's 8,000-instance benchmark (`preview_of_a_large_plan`):

| Change | B5 | E |
|---|---|---|
| Redefine every first instance | 219 ms, 2,000 ranges | 496 ms: 2,000 direct and 6,000 potential ranges, 1,000,000 direct and 3,000,000 potential windows, 2.3 MiB as JSON |
| Rebind every first instance on 50 spans | 455 ms, 100,000 ranges | 869 ms: 100,000 direct and 300,000 potential ranges, 2,700,000 potential windows, 6.8 MiB as JSON |

D4's stress harness (`recompute_stress`) shows no regression. Fan-out at 2,000, 20,000 and 500,000 rows, sequential at 20,000 and 500,000, and rolling at 500,000 give the same charged, sent and turn sizes as D4, with `wrong=0`. Times are within noise: sequential at 20,000 took 77.1 s against 79.6 s.

| Item | Commit | Verification |
|---|---|---|
| Resource settings | Acquirium `18845f66` | `tests/unit/test_resource_settings.py`, 15 tests: defaults reach `Engine.open` untouched, explicit settings are forwarded, the environment overrides the file, invalid and renamed settings are refused, DuckDB sizes parse, and the build pool inherits or overrides the live count (counted from the workers Escapement starts). |
| Pause and resume | `6230d9a`, `a3518ab`, `4135740` | `tests/engine/pause.rs`, 11 tests and an exit worker. Admission and idempotence. A paused template evaluates nothing until resumed, then matches a fresh build. A pause during a build waits for the pass in flight (`pausing`, then `paused`), while the request's other instance completes. It survives reopening with a recomputation admitted while paused, which completes after the resume with each window evaluated once, and survives a process exit after accepted writes. Redefinition, rebinding, a new scope and narrower bounds keep it, then match a fresh build. Removal ends it, and the name starts running. A failed instance stays failed. A paused reader keeps what its input changed. A backfill stops while paused, a build wait still returns, and the resume completes it. Request-log golden tests, and `describe`'s `paused` reason. |
| Pause in Acquirium | Acquirium `4849b646`, `283f6e29` | `tests/unit/test_pause.py`, 7 tests. Corrections, new hours and a reversed correction while paused evaluate nothing, then catch up once each, and the reader runs only where the mean changed. A pause reaches the build an install is waiting for. Idempotence and refusals. Reloads and redefinition keep the pause, removal ends it, and name reuse runs. It survives a restart. CLI pause, list and resume, and the watch view. |
| Potential work in previews | `43f4085` | `tests/engine/impact.rs`: a look-back, a look-ahead and a reconverging reader over two disjoint rebinds. The ranges are exact, the paths merge (6 windows, not 8), and every window whose output changed lies in the preview. The same rebinding onto equal readings previews potential work and evaluates nothing. Retractions reach readers, including a reader that retracts directly too, which counts only what lies beyond its own work. New output is `uncertain`. Over sparse readings the counts stay upper bounds. `tests/engine/recompute.rs`: a reader's potential work, with nothing run when results are equal and only inside it when they change. A sequential carry is counted as potential work, and execution stays inside it. Preview publishes nothing and leaves no work. `preview_bounds_what_an_activation_evaluates` now also requires every window evaluated outside a held or uncertain instance to lie in its direct or potential ranges, and the two never to overlap (2,000 cases). Python bindings. |
| Shared preview layout | Acquirium `8d8e7201` | `tests/unit/test_cli_preview.py`: default and verbose deployment text, and JSON. `test_recompute.py`: a reader an hour back is previewed as two potential windows via the recomputed scope, is not evaluated when results are equal, and changes only inside the preview when they differ. `test_stream_deletion.py`: a reader with its own direct work counts no potential work, in default and verbose text. `test_transform_identity.py`, `test_transforms_api.py`: potential work and the sequential warning against a real server. |
| Docs | `6230d9a`, `43f4085`, `a3518ab`; Acquirium `18845f66`, `4849b646`, `8d8e7201`, `283f6e29` | `docs/execution.md` "Previews", `docs/freshness.md` "Pausing" and "Recomputation", `docs/storage.md` "Pauses", `docs/python.md`, `docs/api.md` regenerated, and the changelog. Acquirium: deploying, the CLI, client and HTTP references, the deploy how-to, stream lifecycle, and the changelog. |
| Full suites | — | Escapement release build: 456 passed, 6 ignored, 75 unit and the other targets; `cargo fmt --check`, clippy with `-D warnings` with and without the `postgres` feature, `scripts/check_release.py`; Python bindings 38 passed after `docs/api.md` was regenerated; `examples/tanks`. The pause module passes again after `4135740` (11 tests). Acquirium with the new wheel: 1966 passed, 48 skipped, 3 failed in 32 min. Two are the known failures recorded in C6. The third is the sine driver race C6 recorded, `test_config_installs_the_sine_driver_and_python_threshold`, where the derived value lags the driver's newest readings; at `3c2819aa`, before E, it failed 2 of 3 runs with the same wheel. |

## F · Read-only calculation trials

**Goal** — Let an analyst execute proposed transform code against real readings and inspect the actual output before deployment. Keep `client.preview(...)` and `reload --dry-run` as cost and binding checks that never execute user code.

**Decision** — Support both server readings and locally supplied DataFrames. Local simulation must work offline without starting a server, resolving a graph or registering streams.

**Proposed API** — Use two entry points into one local calculation path for an independent transform and one scope.

- `client.simulate(transform, scope=..., ranges=...)` resolves bindings and reads the required context from one server snapshot. Use that snapshot for any comparison with stored results.
- `HourlyMean.simulate(inputs={"temperature": frame}, ranges=...)` takes local readings keyed by declared input label (see F1c for collections). The caller supplies readings in the calculation's expected units, including any look-back and look-ahead. Validate required labels and columns locally. Apply the time bounds to output anchors so earlier training data remains available.

### F1 · Local input frames

**Decision** — Accept pandas or Polars independently for each input. Follow Acquirium's existing `pl.from_pandas` convention in `ExperimentValues.py` and convert each pandas frame once before windowing. Keep Polars throughout calculation and output. Verify that pandas, Polars and mixed inputs give the same timestamps and values.

**Agreed defaults** — Ordinary inputs need timestamps and either `value` or `text`. Use an explicit `time` column when present. Otherwise, for pandas frames with a `DatetimeIndex`, copy the index into `time` before conversion. Fill the missing value column with typed nulls and default a missing `stream` to the input label. Preserve explicit stream identities.

Test named and unnamed pandas datetime indexes, a `time` column that differs from the index, and rejection when neither timestamp source is present.

Reuse Acquirium's `functions.calculation` adapter for both paths. Return Polars frames keyed by output port. Check that equivalent local and server inputs produce identical results, including the first window's training context. Exercise the local path with network access disabled.

Verify that a trial produces the same timestamps and values as deployment on a fixture with unit conversion and a boundary-crossing look-back. Check that success and failure leave the server plan, graph and readings untouched and trigger no downstream work. Local user code can have its own side effects. Defer sequential trials until the initial state policy is explicit.

#### F1a · How do users run a transform offline?

**Decision** — Expose offline simulation as a class method inherited from `aq.Transform`. Calling `HourlyMean.simulate(inputs={"temperature": df})` runs the class directly without constructing a deployment declaration. Support classes defined in a notebook. Keep `client.simulate(...)` for server-backed trials and share the calculation path. No standalone simulation function is needed.

#### F1b · How do simulation parameters work?

**Decision** — Accept optional `parameters` on both simulation entry points. Offline, `PCAScore.simulate(inputs={"sensors": df}, parameters={"components": 5})` passes the supplied values through `context["parameters"]`. For server-backed trials, first resolve the declaration defaults and scope-specific parameters as in deployment, then apply simulation overrides by key. Preserve all other resolved values.

Overrides apply only to that call. Verify that a subsequent trial without overrides sees the original values and that the installed declaration is unchanged. Use ordinary Python loops for parameter sweeps.

#### F1c · Which offline collection formats are supported?

**Decision** — Accept all three forms for each declared collection input. Ordinary inputs still take one DataFrame per label.

| Form | Stream identity |
|---|---|
| Long DataFrame | The `stream` column identifies the sensor for each reading. |
| Wide DataFrame | Each sensor column name identifies a stream. |
| Dictionary of DataFrames | Each key names a stream. Its frame supplies that stream's readings at its own timestamps. |

Normalize to the same long Polars representation before windowing and reuse the deployment calculation adapter. Preserve independent sampling times without resampling or requiring a shared time grid. Verify equivalent PCA inputs in all three forms produce matching outputs, including mixed pandas and Polars frames in one dictionary.

#### F1d · How are collection formats detected?

**Decision** — Detect the collection format automatically. A dictionary supplies one frame per stream. After resolving timestamps under F1, a frame with `stream` and either `value` or `text` is long. In an unambiguous wide frame, each non-time column names a sensor. Reject ambiguous schemas with guidance to supply a long frame or a dictionary. No format flag is needed.

Omit missing observations when converting wide frames. Three timestamps with three temperature readings and two humidity readings yield five observations. Do not interpolate, forward-fill or synchronize streams.

#### F1e · How are duplicate and unsorted readings handled?

**Decision** — Accept unsorted frames. Within each input, preserve the original row order through normalization so the last supplied observation wins for each stream and timestamp. Then sort by stream and time before windowing. Reuse Acquirium's `latest_per_key` behavior. Simultaneous observations from distinct streams remain separate.

Verify that an out-of-order correction to one sensor leaves a second sensor at the same timestamp untouched. Compare the trial with deployment after ingesting the same batch.

#### F1f · How are timestamps interpreted?

**Decision** — Reuse Acquirium's timestamp utilities for simulation inputs and bounds. Convert timezone-aware datetimes to UTC and interpret naive datetimes and ISO 8601 text without an offset as UTC. Integers always represent UTC nanoseconds. Never infer a unit from magnitude. Return UTC timestamps.

Prefer an explicit `time` column over a pandas `DatetimeIndex`. Reject missing or invalid reading timestamps with an actionable error. Verify equivalent instants with different offsets normalize to the same key before deduplication.

#### F1g · What if a window has only partial input coverage?

**Decision** — Apply deployment's window existence and input selection rules unchanged. For each eligible window that exists, pass the available observations and the normal window boundaries to the calculation. Let the transform decide whether it has enough data. Do not warn, reject, pad or skip a window solely because its look-back or look-ahead extends beyond the supplied readings.

Verify that a 30-day rolling transform with only seven days of readings matches deployment on the same inputs, including the earliest eligible window, gaps and any results the transform returns as `None`.

### F2 · How do users select a simulation period?

**Decision** — Both simulation entry points accept the same optional `ranges` argument as recomputation (D1b–c). Omission selects all eligible windows. Use half-open anchor intervals, allow open endpoints, reject empty lists and invalid intervals, merge touching or overlapping ranges and preserve gaps. Reuse existing validation and interval logic.

Select output anchors first. Read the full context each window needs, including look-back and look-ahead outside the requested ranges. Verify two disjoint weeks against separate trials for each week, including their first and last windows.

#### F2a · How should large server-backed trials run?

**Decision** — Fetch inputs incrementally from one server snapshot and execute calculations locally. Reuse overlapping context across batches, releasing readings once later windows no longer need them. Preserve full look-back and look-ahead at batch boundaries. Keep batching automatic and defer a public result iterator. Return the accumulated Polars frames by output port.

Document that a single window's working data and the final results must fit in client memory. Verify a rolling PCA trial across batch boundaries against an equivalent local trial. Check that overlapping training history is reused and that concurrent writes cannot change the trial's snapshot.

#### F2b · How is a scope selected?

**Decision** — Simulate one scope per call. For server-backed trials, resolve an omitted scope automatically only when exactly one exists. If several match, request an explicit scope and include examples. Let callers enumerate all scopes and loop over them themselves. Offline, use the optional scope as `context["scope"]` and default to the transform class name without graph resolution.

#### F2c · How do users discover scopes?

**Decision** — Return all resolved scope identifiers by default. Accept a proposed declaration with `client.scopes(pca_score)` or an installed transform name with `client.scopes("PCAScore")`. Support `ready_only=True` for both forms. Reuse the existing binding readiness rules. Exclude scopes with missing or ambiguous inputs when filtering. Readiness describes input bindings, independent of execution progress.

Verify both forms with ready, waiting and ambiguous scopes. Users can iterate without requesting a multi-scope simulation.

```python
for scope in client.scopes(pca_score, ready_only=True):
    results = client.simulate(pca_score, scope=scope, ranges=[("2025-03-01", "2025-03-08")])
```

#### F2d · Can simulation use readings already stored in Acquirium?

**Decision** — Yes. Pass a local transform declaration to `client.simulate(pca_score, scope=building, ranges=...)`. Acquirium resolves the declared inputs against the graph and supplies readings from one snapshot, including window context. The client runs the proposed Python code locally and returns results without installing the transform or publishing outputs. No manual export is needed. For external frames, use `PCAScore.simulate(inputs=...)` offline.

For this release, defer simulation by installed name and downloading executable code. Scope discovery still accepts installed names. Deployment preview (`client.preview` or `acquirium reload --dry-run`) reports impact without executing the calculation.

#### F2e · Can a trial compare proposed results with stored outputs?

**Decision** — Add optional `compare=True` to `client.simulate(...)`. Compare the proposed calculation with the corresponding stored outputs for the selected scope and period. Read stored outputs from the same snapshot as the inputs. Keep the result keyed by output port. Show stored and simulated values side by side by timestamp, with numeric difference defined as simulated minus stored.

Default simulation still returns only calculated outputs. Comparison runs locally and publishes nothing. Agreement over the selected period cannot override deployment fingerprint checks.

#### F2f · How are multiple outputs compared?

**Decision** — Return one Polars DataFrame per port in the union of installed and proposed outputs. Within each port, align the union of stored and simulated timestamps for the selected period. Each port keeps its own time axis. A missing timestamp on both sides produces no row.

Use columns `time`, `stored`, `simulated`, `difference` and `status`. Classify matching timestamps as `unchanged` or `changed` using Escapement's value equality rules. A simulated-only reading is `added` and a stored-only reading is `removed`. Apply the same rules to every reading of a newly introduced or removed port. Leave missing values null. Compute the difference only for paired numeric values. Text comparisons and one-sided rows have a null difference.

Test a transform with numeric and text ports on different schedules, including a new port, a removed port and a missing observation within a retained port.

#### F2g · Which installed outputs form the comparison baseline?

**Decision** — Use `compare=False` by default for simulated outputs only. With `compare=True`, match the local declaration's name and selected scope to the installed transform. With `compare="production_pca"`, use that installed transform at the same scope. The local declaration always supplies the calculation code.

Resolve the baseline in the trial snapshot. Raise a clear error if the requested transform or scope does not exist. For an existing baseline with no stored readings in the selected period, mark simulated readings as `added`. Test both matching modes and distinguish a missing baseline from an empty one.

#### F2h · What if the stored results are behind?

**Decision** — Compare immediately against the stored readings in the trial snapshot. Use the snapshot's existing output freshness information. Warn only if a selected range includes anchors whose results may be incomplete. Leave the comparison frames and classifications unchanged.

When the first unbuilt anchor is known, include its date and time in the warning. For example, “Stored results for production_pca may be incomplete from 2025-03-05 00:00 UTC onward.” If no anchor is current, warn for the entire selected period. Test both cases and verify that a backfill entirely after the selected ranges produces no warning.

### F3 · Simulation failures

**Decision** — Both simulation entry points stop at the first calculation error. Include the transform name, scope and failing window's UTC anchor in the error and preserve the original Python traceback. Release any open snapshot even on failure. Return no partial frames and evaluate no later windows. A caller can isolate the failing window with `ranges`.

### F4 · Implementation checklist

- [x] Verify offline and server-backed trials against deployment using the same calculation adapter. Cover mixed frames, collections, scope selection, parameter overrides, partial windows and disjoint ranges.
- [x] Verify that batched reads share a snapshot and preserve rolling context across boundaries. Check comparisons across ports, baseline selection and freshness warnings.
- [x] Make a middle window raise on both paths. Check the error context and traceback, verify later windows never run and rerun the failing window alone. Confirm success and failure leave server state unchanged and trigger no downstream work.
- [x] Document offline simulation, stored inputs, scope iteration, comparison and debugging with a single window. Explain memory limits and how simulation differs from deployment preview.

### F5 · Implementation record

**2026-12-18.** Acquirium `escapement-integration` started at `283f6e29`.
Escapement `transform/simulation` started at `d8f735b`. Section F needs
only this record in Escapement. Its existing snapshot, plan, stream extent,
Arrow read and output freshness APIs suffice. No changes to the engine,
worker protocol, storage layout or configuration were needed.

| Acquirium commits | Implementation and verification |
| --- | --- |
| `372a6e7f` | `Transform.simulate` and `CanonicalTransform.simulate` accept notebook classes. `Client/simulation_inputs.py` converts pandas once per frame and normalizes local observations with the ingest timestamp, value and last-correction rules. `tests/unit/test_offline_simulation.py` exercises mixed frames, named and unnamed datetime indexes, independent clocks, sparse and ambiguous collections, time zones, invalid readings and outputs, and a middle failure. One test forbids sockets, engine construction and source capture. |
| `d3a8af60` | `client.scopes` and `client.simulate`, backed by `POST /transforms/scopes` and `POST /transforms/simulation`. `BindingSpec` separates the graph fields of a declaration from its deployable source bundle. The server uses the same compiler, graph selection view, readiness checks, replacement stages, units, scope defaults and activity bounds as deployment. `tests/unit/test_transforms_api.py` checks aliases, missing and ambiguous bindings, scoped overrides that last one call, canonical stages and unsupported targets. |
| `e60e0140`, `74cb2d5d`, `95183a3d` | Comparisons use the named installed instance at the same scope. `tests/unit/test_simulation.py` covers a missing instance versus an empty period, a retired port with a reader, a new port, sparse numeric and text schedules, exact equality including signed zero and a one-ULP difference, a type change and mixed canonical values in a whole fixed bucket. A pause gives stale readings or no current anchor. A comparison returns during installation while a real worker waits in its second build pass. March 4 was current. March 5 warned from midnight UTC and was `added` until built. |
| `4fdfa24c`, `74cb2d5d` | A socket test publishes a correction after the first window and before later input and baseline reads. Both reads see the old epoch and the next trial sees the correction. A graph revision change during binding resolution returns 409. A missing baseline and a calculation failure with a response still open both release the pin. The original exception and traceback survive, with name, scope and a UTC anchor. Replaying `[anchor, anchor + 1 ns)` runs only that window. Both paths stop in the middle and return nothing on failure. |
| `634739cd` | Rechunk each window to match the worker's contiguous input. A 510-sample mean had differed by `6.94e-18` across a page boundary, enough for a false `changed`. The deployed, offline and stored-input means agree exactly at 512-, 64- and 17-row page limits. |
| `4509958a` | Simulation and recomputation share the same HTTP range type. The client rejects sequential calculations before resolving query text. The server refuses executable fields in a proposal. |
| `3ae2d072` | Normalize pandas object columns containing several time zones or a mixture of numbers and fault text with the batch ingest helpers. Arrow had rounded two adjacent nanoseconds down to the same time. A canonical bucket now matches the worker with readings at 1 and 2 ns, an out-of-order correction in a different zone and a text fault. Numeric NaN beside text gives the same observation in pandas and Polars. |
| `939c44bb`, `cd92b7b0`, `b7db5804`, `2f20107b` | `examples/building_pca/run.py` checks 24 scores on 280,704 fifteen-minute readings and compares a one-component model. Removing the bounds previews up to 18,240 windows without calling the calculation. `benchmarks/simulation.py` measures the denser archive below. The how-to, class, client and HTTP references, example and changelog describe the workflow. The Python cells in `docs/how-to/simulate-transforms.md` ran in order, including the error and replay. |
| `58c4e1d7` | Test setup only. Drain pending storage maintenance before comparing the full engine status around a stream deletion preview. The preview and the assertion are unchanged. |

#### Shared calculation and read-only behavior

`internals/ranges.py` shares Section D's validation and interval merging.
`WindowShape` is the grid, body and reach used by plan compilation.
For Acquirium's independent transforms every input drives and has the
same span. A trial can therefore find the next existing window from the
next reading, skipping empty stretches. Pointwise uses the input instant,
rolling includes both endpoints, and a selected bucket owns its complete
half-open body. Only anchors are clipped. The client calls
`functions.calculation` per window, including conversion, input frames,
context, scalar or frame normalization and port validation. Acquirium
checks final timestamps, uniqueness and finite values locally because the
worker's last row checks are internal to Escapement. Trials use the
per-window method even when an independent bucket provides an optional
`calculate_batch` optimization. The two methods must agree.

A single Arrow response owns a published snapshot. Acquirium resolves the
proposal from the plan at that epoch without adopting it, taking the install
lock or waiting for backfill. The graph has no historical reads. Its
monotonic source revision must remain stable across the pin and compilation.
A request with a racing graph edit can be retried. The existing graph
compiler drops its private selection view on exit. Explicit downstream
readers are left out of the trial, so removing a port can be compared.
Deployment preview still checks the whole plan.

The server expands the selected anchors by the read margins and merges
the **input** spans separately from the requested **anchor** ranges.
Overlapping training history crosses the wire once.
The server bisects oversized spans using `snapshot.extent` and the existing
read batch size, keeping simultaneous observations together. It reads the
bound physical streams, including fault text. The client indexes pages
by role, stream and time and discards pages left of the next window.
Comparison reads the installed ports from that same snapshot and checks
`snapshot.describe` for the first unbuilt anchor. The client joins the
union of ports and, within each port, the union of timestamps. Only paired
numbers have a difference, simulated minus stored. There is no server-side
trial record, temporary installation or user code transfer.

Before and after success, failure, preview and reload dry run, tests compare
the accepted sequence, published epoch, catalog revision, current and
versioned plans, stream descriptions, stored readings, transform identities,
graph revision and derived triples. Worker markers show no invocation
of the installed calculation or its reader. A one-nanosecond replay
still has its full input context.

#### Equivalence and fault injection

The PCA fixture in `tests/unit/test_simulation.py` compares two disjoint
weeks against each week alone and the deployed worker, exactly by timestamp
and value. It includes a correction on the first training boundary, mixed
pandas and Polars inputs and all three collection forms. With 512-row pages
over 51 days, the live page indexes stayed within a 30-day window plus
two pages. A separate fixture uses Celsius-to-Fahrenheit conversion,
two sensor clocks and an ordinary input, scope parameters, bounds, seven
days of sparse observations for a 30-day look-back, the exact look-ahead
endpoint and a later observation. Numeric and text ports with missing
results match deployment.

An additional integration check used a one-row batch limit, negative and
positive timestamps and shifted origins. Two roles shared a physical
stream and a third role had an independent clock. A fixed-bucket worker
ran `calculate_batch` on 48 windows. Pointwise, rolling, ordinary and
optimized buckets all agreed with the two per-window trial paths for
the full selection and three disjoint intervals, 922 output rows in all.
Only the worker invoked the batch method. No physical reading was sent
twice within a call and no timestamp was split.

Three isolated mutations all failed the intended checks. Excluding the
leftmost nanosecond broke the PCA comparison with the worker. Taking the
first duplicate returned 77 instead of 1. Reopening the snapshot per
page mixed epochs 9 and 11 during the gated correction. A separate
enumeration of 2,000 pointwise, fixed and rolling cases matched all
6,728 windows and 10,058 transferred rows across 3,744 pages, including
negative times, shifted origins, gaps and open bounds.

#### Historical analysis

Run `python -m benchmarks.simulation` from Acquirium with
`POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1`.
Linux, Intel Core Ultra 7 255H, Python 3.12.14, Polars 1.44.2, NumPy
2.5.3, PyArrow 23.0.1. The building example has four sensors sampled
every five minutes over 2024 and 2025, 842,112 readings, two retained
components, an hourly step and a 30-day look-back. The reference worker
built October 2025. The two selected weeks start on October 1 and 15.
A further control spreads 31 scoring days every 20 days across 601 days.
Each pair of consecutive scoring days shares training history. This
holds the number of scores constant while increasing the amount of
distinct input by a factor of ten.

Each of three runs started a disposable server and a fresh client for
each call. The table gives median elapsed time and the highest peak
client RSS across the runs. Timing starts at normalization or the HTTP
request and ends when the frames return. It excludes startup, generating
or loading the offline frame, ingestion and deployment. Linux `VmHWM`
includes imports, native allocations and the offline frame when supplied.
It excludes the server and worker.

Inputs count observations supplied locally or physical input rows
transferred over HTTP. Pages count HTTP input batches. Stored rows are
additional comparison reads. For each period the script checks the exact
input and output counts and compares the bytes of the timestamps and
scores. For comparisons it requires `unchanged` on every row against
the worker.

| Period | Method | Seconds | Peak MiB | Inputs | Pages | Peak indexed rows | Stored | Windows / outputs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Short archive, day | Stored inputs | 0.738 | 167.8 | 35,668 | 1 | 35,668 | 0 | 24 / 24 |
| Day | Offline | 0.267 | 157.7 | 35,668 | 0 | 35,668 | 0 | 24 / 24 |
| Day | Stored inputs | 0.578 | 167.0 | 35,668 | 1 | 35,668 | 0 | 24 / 24 |
| Day | Compare | 0.539 | 166.9 | 35,668 | 1 | 35,668 | 24 | 24 / 24 |
| October | Offline | 7.883 | 169.2 | 70,228 | 0 | 70,228 | 0 | 744 / 744 |
| October | Stored inputs | 12.450 | 176.4 | 70,228 | 2 | 70,228 | 0 | 744 / 744 |
| October | Compare | 12.320 | 176.9 | 70,228 | 2 | 70,228 | 744 | 744 / 744 |
| Two weeks | Offline | 3.602 | 166.4 | 58,708 | 0 | 58,708 | 0 | 336 / 336 |
| Two weeks | Stored inputs | 5.682 | 173.1 | 58,708 | 2 | 58,708 | 0 | 336 / 336 |
| Two weeks | Compare | 5.745 | 173.8 | 58,708 | 2 | 58,708 | 336 | 336 / 336 |
| 31 days spread out | Offline | 8.008 | 367.3 | 726,868 | 0 | 726,868 | 0 | 744 / 744 |
| 31 days spread out | Stored inputs | 12.341 | 183.6 | 726,868 | 16 | 90,860 | 0 | 744 / 744 |

The short archive has 70,272 readings for September and October. Growing
it to 842,112 readings kept the same 35,668 rows on the wire, a single
page and the same 24 scores. The short-archive call was first after
installation. The small timing differences between stored trials with
and without comparisons should not be taken as a speedup. The starting
RSS across fresh HTTP clients was 130.5–130.7 MiB. Offline it ranged
from 132.6 to 146.9 MiB with the input frame already loaded.

Each score used 34,564 observations, including both endpoints. October
used 25,715,616 observations across all windows, 366 times the 70,228
distinct rows sent. The two weeks used 11,613,504 with 58,708 sent,
including their shared training history once. The spread trial transferred
726,868 distinct readings across 16 pages, yet only 90,860 rows were
in live page indexes at once. Weak references count those rows separately
from process RSS, which includes buffers and temporary arrays too. With
the output fixed at 744 scores, peak client RSS rose from 176.4 to
183.6 MiB with stored inputs and from 169.2 to 367.3 MiB offline.

#### Checks and limits

- **Final Acquirium suite at `58c4e1d7`** — 2,004 passed, 48 skipped
  and three failed in 33 min 34 s. All 27 offline and 11 server-backed
  simulation tests passed. The failures match E4 exactly. The installed
  native library matched the Linux wheel built from `d8f735b` byte for
  byte.
- The first full suite had 2,002 passes, 48 skips and the same three
  failures in 35 min 4 s. After adding two regression tests for page
  alignment and a live backfill, the next run had 2,003 passes, 48 skips
  and four failures in 33 min 47 s.
- The additional failure in the second run was
  `test_preview_counts_what_readers_may_do`.
  After waiting for a build it compared the entire engine status while
  background settlement advanced. Only `generation`, `change_log`,
  `settled` and `upkeep` changed in that run. Waiting one maintenance
  interval before preview reproduced this on `283f6e29`. With a flush
  in the fixture, both preview tests and three additional checks passed,
  including two with the delay. The test also passed in the final suite.
- All three E4 failures reproduced with the starting Acquirium source
  (`283f6e29`) and the same wheel. The sine driver's derived output lagged
  the newest input in two of three runs of
  `test_config_installs_the_sine_driver_and_python_threshold`. The
  DuckDB ledger test
  `test_recording_commits_before_publication_and_reads_at_the_recorded_epoch`
  saw applied sequence 3 while expecting 1.
  `test_managed_runtime_refuses_legacy_store_before_making_runtime_dir`
  passed alone. After `test_server_reads_return_saved_metadata` started
  the shared server, it hit the already-initialized error before the
  migration check.
- All 97 focused tests passed, including simulation, transform APIs,
  input value kinds, recomputation, declarations and batch adapters.
  The packaged Acquirium wheel also ran an offline rolling calculation
  with network operations forbidden. Ruff's Pyflakes checks on changed
  files reported only six pre-existing findings, four related to the
  wildcard import in `Client/client.py` and two unused imports in
  `Server/app.py`.
- Jupyter Book rebuilt all pages successfully. Four existing warnings
  remain, three heading levels in `server/configuration.md` and an
  unlisted historical rehearsal page.
- Escapement passed `cargo test --locked --release --workspace --features
  escapement/bench,escapement/replay-rebuild` with 75 unit, 455 engine
  and five other tests passing and six ignored. The bindings passed all
  38 tests and `examples/tanks` ran. Formatting, Clippy with warnings as
  errors on default and all features, and a no-default-features check
  passed. `scripts/check_release.py`, the three release bundle tests and
  `scripts/validate_release.py` passed, including isolated wheel checks
  on CPython 3.11 through 3.14.

The readings and temporary arrays for one window, active input pages
and accumulated output rows must fit in client memory. A timestamp
with more readings than a batch stays intact. Comparisons also hold the
selected stored results and alignment, and offline trials normalize their
supplied frames in memory. Supply offline readings in calculation units.
Use stored inputs for graph aliases and automatic conversions. Local Python
can have its own side effects. Sequential trials, fetching executable
code, automatic multi-scope execution, external tables, persistent results,
a public iterator, manual fingerprint equivalence and continuing after
errors remain out of scope.

Stored trials need a client and server with these endpoints. A coordinated
release still needs the A–E Escapement build and Acquirium dependency update.
A dry run of `uv sync --locked` would replace the local wheel with the
published build. `uv run --no-sync python run.py` in `examples/building_pca`
passed against the local build. Section F adds no new dependency.

## G · Beta usability and diagnostics

### G1 · Declaration conflicts on shared servers

**Decision** — For transforms and actors, compare the configured declaration location (`file.py:target`) with the last accepted location for that name and kind. Persist this information across restarts separately from calculation identity. A move alone must not trigger a historical rebuild. New names and normal edits at the same location follow the existing workflow.

Show all conflicts with kind, name and both locations in dry-run, reload diagnostics and server logs. Refuse the entire conflicting installation before any changes unless the caller explicitly uses `acquirium reload --allow-replacement` or `client.reload(allow_replacement=True)`. Still warn on an override. It applies once. Update the remembered locations only on successful installation. Duplicate names within one proposed set remain invalid even with the flag.

### G1a · Startup recovery after a declaration conflict

**Decision** — Keep the server available and recover the previously installed transforms. Leave all configured actors stopped, including those without a conflict. Preserve their checkpoints and timers. The server loads executable actor declarations from configuration, so a checkpoint alone cannot restart the previous code.

Report the conflict and the stopped actors in startup status and logs. An operator can restore the accepted locations and reload normally or explicitly accept replacements on reload. A rejected reload on a running server leaves existing actors running. Verify both paths, checkpoint preservation, successful reload and a second restart.

### G2 · Invalid declaration diagnostics

**Decision** — Stop at the first error. For transforms and actors, identify the declaration by configuration entry (`file.py:target`) and name when available. Include the underlying error and source line when known. For binding failures, identify the affected scope and input and explain what was expected. Offer a specific remedy when the cause is clear.

Report what remains installed and running. Distinguish rejection before changes, work already accepted or pending publication, and failures after changes began. Only claim that nothing changed when confirmed. Preserve any available receipt. At startup, report recovered transforms and stopped actors accurately under G1a.

Verify the first of two invalid declarations, a binding failure, startup recovery and a pending installation. Check that the CLI, JSON diagnostics and server logs agree on the cause and deployment state.

### G3 · Version diagnostics

**Decision** — Provide an offline `acquirium --version` and a connected `acquirium doctor` with `--json`. Show client and server Acquirium and Python versions, the server's Escapement version and storage layout, and a concise status summary for transforms, actors and drivers. Report unavailable information explicitly.

#### G3a · Client and server version differences

**Decision** — When the Acquirium versions differ, warn once per client session, name both versions and allow operations to proceed. Use existing server contact to obtain the version. Preserve skipped health checks and offline operation. Keep warnings out of JSON stdout. A missing server version is unknown.

Verify matching and differing versions, repeated calls in a session, a fresh session, missing version metadata, and offline use.

#### G3b · Identifying development builds

**Decision** — Use installed package versions for diagnostics and mismatch warnings. Omit Git revision capture and runtime repository checks. Give distinct local candidates their own package versions before sharing or installing them for paired testing. Never reuse a published version for changed artifacts. Keep the Acquirium dependency pin and lock aligned with the intended Escapement candidate and verify the installed versions in a clean environment. Identical version strings cannot distinguish unversioned edits to an editable checkout.

### G4 · Unit corrections

#### G4a · Correct unused experiment variables through declaration

**Decision** — Use the existing scalar and time-series declarations for all unit edits. Follow the model adapters' `UNSET` convention. A supplied unit sets or changes it, explicit `unit=None` clears it and omission preserves the existing unit. Omission on a new declaration keeps the existing creation defaults. Preserve the distinction through normalization and the client/server request. No separate `set_unit` method is needed.

Allow a change without `relabel=True` only when the variable has no observations across the study. Check compatibility with references for every change. G4b covers recorded observations. Keep all other declaration checks strict. Repeating an equivalent declaration remains valid. Check eligibility atomically with the edit so a concurrent first observation cannot be relabeled.

Verify set, change, clear and omission on both kinds, including cached variable handles and a reopened study. Test incompatible references, observations in an earlier run and a concurrent first write. A rejected change must leave the declaration and data intact.

#### G4b · Correct unit metadata while preserving raw observations

**Decision** — Use the same rule for experiment variables and ordinary numeric streams. Adding, changing or clearing a unit on recorded data requires explicit `relabel=True`. For example, use `study.output("pressure").scalar(unit="kPa", relabel=True)` when the instrument has always reported kPa and the original label was wrong. Omission preserves the unit, an equivalent declaration is a no-op and explicit `unit=None` clears the annotation. An absent unit does not imply a dimensionless quantity.

The correction applies to the full history of the stream or every run of the study variable and to future readings. Preserve raw numbers and timestamps exactly. Do not rewrite historical values or introduce automatic conversion at ingestion. Check reference compatibility, record the correction and invalidate affected calculations when their interpretation changes.

For a different presentation unit, use query-time conversion or the property's preferred display unit. For persistent normalization, use a canonical transform that produces derived observations while retaining the original readings.

Verify both kinds of data with and without acknowledgment, including clearing, concurrent writes, restart and downstream effects. Check that a display preference leaves the storage unit intact and that normalization preserves raw readings.

#### G4c · Conflicting driver re-registration

**Decision** — Preserve the user's explicit unit correction when a driver registers the same stream again with a conflicting unit, including after a restart. Respect an explicitly cleared annotation. Continue collecting raw readings unchanged. Report the stream, driver-supplied unit and retained unit in driver status. Make clear that collection continues. Keep the stream in the active count and separate this warning from suspensions for deleted streams.

Verify that a conflicting registration after restart preserves the correction and accepts readings. Check that the warning clears when the driver registration agrees and that repeated registration cannot undo an explicit clear.

### G5 · From historical analysis to continuous monitoring

**Decision** — Give readers one concise starting guide linked from Acquirium's README and documentation landing page. Use the building PCA example to show where to start with an existing local archive, when to try stored readings and when continuous deployment is useful. Make clear that local analysis and offline simulation can stand alone.

Reuse the existing simulation walkthrough and link to the query, preview, deployment and consumption guides. Keep runnable examples in the existing PCA project. Link [Riffing on soft sensors in Acquirium](https://gtf.fyi/posts/tools/acquirium/acquirium_soft_sensor/) as optional narrative reading. Keep release-specific instructions in the maintained documentation. A new notebook is outside this release.

### G6 · Workshop ownership

**Deferred** — Revisit workshop arrangements and ownership guidance during workshop planning. No G6 work is required for the beta.

### G7 · General and targeted feedback reports

**Decision** — `acquirium doctor --report` produces copyable Markdown with the G3 version and health summary, operating system, resource settings, failed, paused and degraded components, and fields for reproduction steps, expected behavior and actual behavior.

Accept one optional target, either `--transform NAME` or `--driver NAME`. Reuse existing inspection results for relevant status, errors, bindings and progress where available. Select report fields explicitly and exclude credentials, connection strings and measurement data, including from error details. Print locally without submitting the report.

Test general and targeted reports, missing targets and sensitive content in diagnostic fields.

### G8 · Resource guidance

**Decision** — Extend Acquirium's server configuration guide with practical troubleshooting advice. Keep the current defaults. Add no budget thresholds or diagnostic warnings to `doctor`.

Start with the default `evaluation_row_budget` of 500,000. Explain why smaller passes can slow sequential recomputation and downstream catch-up. Use the stabilization measurements as workload-specific examples, distinguishing request completion from downstream completion. Describe the budget as an approximate row target.

For backfill memory pressure, try reducing `build_workers` first. Explain that `duckdb_memory_limit` covers DuckDB's buffer manager only. For an expensive transform, explain when to pause it and investigate a small range with simulation. Note that simulation currently supports independent calculations only.

### G9 · Implementation checklist

- [x] G1 · Refuse a transform or actor whose configured location (`file.py:target`) differs from the accepted one. List every conflict in dry runs, refused reloads and the log. Accept once with `--allow-replacement`. Duplicate names stay invalid.
- [x] G1a · After a refused startup configuration, recover transforms, keep every configured actor stopped with checkpoints and timers, and report why in `/startup`, `aq.init` and the log. A successful reload resumes them.
- [x] G2 · Report the first failing entry with file, spec, source line, error and remedy, plus input, scope and expectation for a binding failure. Say whether nothing changed, and list what remains installed and running.
- [x] G3 · `acquirium --version` offline, and `acquirium doctor [--json]` with both ends' versions, the engine's storage layout, health, startup, resources and components needing attention.
- [x] G3a · Warn once per client session on an Acquirium version difference, using responses already made.
- [x] G3b · Package versions only. No version, pin or artifact changed in this assignment (see limitations).
- [x] G4a · Correct, keep or clear an experiment variable's unit by declaring it again.
- [x] G4b · `relabel=True` for recorded data, for variables and streams; raw values preserved; downstream recalculation.
- [x] G4c · Keep an explicit correction through a conflicting driver registration; warn in driver status; keep collecting.
- [x] G5 · Acquirium's `docs/how-to/from-analysis-to-monitoring.md`, linked from its README, documentation landing page and how-to index.
- [ ] G6 · Deferred by decision.
- [x] G7 · `acquirium doctor --report [--transform NAME | --driver NAME]`, local only, scrubbed.
- [x] G8 · Resource guidance in Acquirium's server configuration reference.

### G10 · Implementation record

**2026-12-18.** Escapement `beta/usability` from `main` at `289dd45` (the Section G design). Acquirium `escapement-integration` from `49cd14c4`. Nothing was pushed, published or merged, and no package version, dependency pin or lock changed.

| Repository · commit | Items | Implementation and verification |
| --- | --- | --- |
| Acquirium `e4a62da4` | G1, G1a, G2 | Locations are kept outside calculation identity: a transform's in its plan template annotation (`location`; annotations recompute nothing, `docs/model.md`, "Definitions"), an actor's in `actor-state/<name>/declaration.json`. Moving a file therefore rebuilds nothing. A reload compares each configured entry with the accepted location and refuses the whole set (`declaration_conflict`, HTTP 409) before any change, unless `allow_replacement` is set for that call. Two entries for one name are `duplicate_declaration` (400) even with the flag. Refused reloads raise `ReloadError` with a `DeploymentError` report: code, stage (`rejected` or `failed`), declaration (entry, config, file, line, code, error, input, scope, expected, remedy), conflicts, changes and the deployment still installed. A server that starts with a refused configuration recovers its transforms and starts no actor; `/startup` and `aq.init` say why. `tests/unit/test_declaration_conflicts.py` covers moves, duplicates, the flag applying once, a pending installation, restart with actors stopped and checkpoints kept, a successful reload, a second restart, and agreement between CLI text, JSON and log. |
| Acquirium `3d85e232` | G3, G3a, G5, G7, G8 | `internals/versions.py` reads installed package versions. Every response carries `X-Acquirium-Version`; `GET /diagnostics` adds versions, Python and OS, the engine's `layout`, resources with their defaults, and engine faults. The client's response hook warns once per session with `VersionMismatchWarning`, shared by the connections the session opens, without extra requests; a skipped health check moves the check to the first request, and a missing header is unknown. `acquirium.diagnostics` builds `doctor`, its JSON and the Markdown report from existing routes. Reports select fields, keep only the first line of free text, and remove connection strings, URL credentials, `password=`-style values, authorization headers and standalone numbers; nothing is sent. `tests/unit/test_version_diagnostics.py` (14) covers matching, different and missing versions, fresh sessions, offline `--version`, unreachable servers, general and targeted reports, missing targets, both targets (exit 2) and sensitive content in error text. |
| Escapement `d396d39` | G3 | `Store::layout()`, recorded by DuckDB (`store_state.layout`, 11) and PostgreSQL (9) at open, reported in `Status.layout` and Python `status()["layout"]`, so `doctor` can tell this build's layout 11 from published 0.5.0a4's 10 although both report version 0.5.0a4. `docs/storage.md` and `CHANGELOG.md` describe it. Tests: `store::log::duckdb_replays_pending_requests_after_restart` and `test_status_reports_the_layout_the_store_recorded`. |
| Acquirium `ffff5d84` | G4a, G4b, G4c | See below. `tests/unit/test_unit_corrections.py` (13). |
| Acquirium `e326b30c` | G4a | `declare_from` refreshes cached handles from the server's result, as builder declarations do, so an adapter's unit-only redeclaration of an unused variable shows on handles returned earlier. Found by the full suite: `test_model_adapters` still expected a unit-only difference to be refused, which G4a reverses; it keeps that check with a metadata difference. |
| Acquirium `15138c37` | G2 | Test only: the simulation test's stand-in for `LoadedConfig` gains `path=None`, which the reload route now reads for diagnostics. |
| Acquirium `b33b7b7f` | G3, G4c, G7 | Report rows become Markdown bullets and the server's Python implementation is shown. `docs/reference/server/cli.md` shows output from a real server, including the unit conflict lines of `driver list` and `driver inspect`. |

#### Unit corrections

A correction changes what stored numbers mean, for their whole history and later readings. It never rewrites a value or converts at ingest. Presentation in another unit stays a read option (`convert_to`, or a property unit the stream's unit converts to), and persistent normalization stays a canonical transform with `unit=`.

- **Experiment variables.** `scalar` and `timeseries` take `unit=UNSET`; omission keeps the unit and `None` clears it. `relabel` is a per-call field of the declaration request and is never stored. Under the experiment writer lock the server recounts the variable's observations and runs, refuses a change to recorded data without `relabel`, checks every referenced stream's unit converts, and commits the declaration with a metadata outbox patch for each run stream's point (`HAS_UNIT` and its raw text). A recording that read the definitions before a correction committed rebuilds its stream metadata under the lock (`_unit_revisions`), so a concurrent first observation cannot keep the old unit. Cached handles and reopened studies read the new declaration. A unit from an adapter's `source_unit` is corrected in the model.
- **Streams and properties.** `Acquirium.correct_unit(target, unit, relabel=False)`, `insert_metadata` with `unit` on a property with streams or a `Stream`, and `POST /units/correct` (`acquirium.Server.units`). A stream registered alone has its unit written on its generated point; a stream on a shared or plant property gets its own storage unit, which must convert to the property's and cannot be cleared while the property has one; a property correction covers the streams reading its unit, and those with a unit of their own keep it if it still converts. Plant-model units are refused. The old unit is removed from every graph that asserted it, the registration's included, so it cannot return when an overlay is removed. Each changed stream reference records `acq:unitCorrection` (unit or `acq:NoUnit`), `acq:unitCorrectedFrom` and `acq:unitCorrectedAt` in the metadata graph. The check for stored readings holds the streams' write gate (`StreamLifecycle.holding`): admitted writes reach the engine first and new ones wait, so a first reading is seen by the check or written after the correction. Corrections run under the transforms lock and `semantic_update` recompiles, so a canonical converting the stream recalculates. Any other key in the same `insert_metadata` call is validated before the correction writes.
- **Drivers.** The `Registrar` drops a supplied unit that disagrees with a stream's correction (a clear included), registers the rest, warns, and returns `unit_conflicts` with `source_id`, `stream_name`, `supplied` and `retained`. `register_streams` returns this result instead of `None`. An ingest driver keeps the conflicts in `health()`; `/drivers/list` counts `unit_warnings` without making the driver `degraded`; `driver inspect`, `driver list` and `doctor` name them; the stream stays active and its readings are stored as sent. A registration that agrees clears the warning. The runner's graph poll calls `_graph_changed`, which registers conflicting streams again so a later correction to the driver's unit clears it while the driver runs.

Regression checks were made by disabling each fix: without `_keep_correction` the registration and driver tests fail; without the wait in `admitting` the hold test fails; with the correction written only to the metadata graph the clear test sees the registration's unit come back; without the revision check in `_write_recording` the in-process race test records PA instead of KiloPA.

#### Verification

- Acquirium focused suites: 434 of 440 passed in the first run of the touched modules. The six failures were tests of `insert_metadata` and `Stream.insert_metadata` written for the old call shape; the mocked clients now model nodes without streams (404 `unit_target_without_streams`), and all 117 of the unit, metadata and registration tests pass.
- Acquirium full suite at `ffff5d84` with the candidate wheel and no PostgreSQL or MQTT services: 2,049 passed, 47 skipped, 2 failed in 39 min 41 s (baseline 2,015 passed, 48 skipped). The two failures are fixed by `e326b30c` and `15138c37`. At `b33b7b7f`: 2,051 passed, 47 skipped, none failed in 36 min 37 s. The extended suite was not run: it needs the PostgreSQL and MQTT services (`ACQUIRIUM_TEST_PG_DSN`, `ACQUIRIUM_TEST_MQTT`), which were not available.
- Building PCA example with the candidate wheel at `b33b7b7f`: `run.py` completed in 24 s and `workshop.py` in 74 s (load 8.8 s, offline 0.18 s, trial 0.48 s, first deployed result 2.0 s), both exiting 0.
- Escapement: `make verify` passed release metadata, `cargo fmt --check`, all-feature Clippy with warnings as errors, 75 unit tests, 454 of 461 in the main binary with six ignored, and, run separately, the Parquet (1) and policy (4) binaries, 39 bindings tests and the tanks example. Default-feature Clippy and the PostgreSQL feature check passed at `d396d39`, as did `make check` and `make release-check` with the wheel below (clean installs, `uv pip check` and the smoke test on CPython 3.11, 3.12, 3.13 and 3.14). The remaining main-binary test, `engine::staggered::settlement_tracks_the_oldest_remaining_build`, hung under load; see the defect below.
- Wheel: `uv build --wheel --python 3.11 crates/python` at `d396d39` (uncommitted tree identical to the commit), `escapement_db-0.5.0a4-cp311-abi3-linux_x86_64.whl`, SHA-256 `b7f0c89b6efcd06109172703dedb32033f489c1827236316c1f259d9cc9b94d5`. Installed with `--no-deps` into the test environment only.
- CLI on a real server (the transformation example on port 18731): `--version`; `doctor` reporting layout 11; `--json`; `--report` with `--transform`, `--driver` and a missing target; both targets (exit 2); an unreachable server (exit 1); a dry run and a refused reload naming both locations (exit 1); `--allow-replacement` once, with the log warning; a following normal reload; and an invalid declaration in text and JSON.
- Documentation: both books build. Acquirium's three warnings are the existing heading levels in `server/configuration.md` (present at `49cd14c4`).

#### Defect found: a build flight that ends without marking itself done

Under load, `engine::staggered::settlement_tracks_the_oldest_remaining_build` can hang forever. It reproduced on the unmodified `289dd45` (2 of 80 runs at 16-way concurrency; 4 of 96 under gdb) and on `d396d39` (3 of 80, 0 of 80, 1 of 96), alone it passed 30 of 30. In every captured hang the test thread is in `Engine::close` → `shutdown(drain)`, the evaluator waits in `evaluator::build` for a flight to be `done`, and no thread is running a build or an executor. A flight's thread therefore ended without setting `done`, as happens when `build.run` panics, because the flag is set only after it returns. One candidate is the test's gated executor, which panics after waiting 10 s for its release; with 60 s the hang still occurred once in 80, so that timeout is not the only cause. Whatever fails first stays hidden behind the hang. A scratch build that sets `done` from a drop guard on unwind passed 96 of 96. **Not fixed here**: it predates Section G and is engine work. Proposed: mark the flight done on unwind and return the panic as a fault, then find the hidden assertion.

#### Decisions made during implementation

- **Escapement change.** Only the layout report; the engine had no way to say which layout it opened, which G3 requires.
- **Correction record.** The graph keeps the latest correction per stream; there is no metadata history to version earlier ones. Experiment corrections are logged by the server.
- **Running drivers.** A driver reports a conflict when it next registers the stream: at restart, or after a graph change for streams already in conflict. A correction made while a driver runs is not flagged until the driver restarts, which is when its declaration is applied again.
- **Names installed before this release** have no recorded location and need `--allow-replacement` on their first reload.
- **Doctor and reports** show the installed package versions; the local candidate and the published 0.5.0a4 are told apart by layout and artifact hash.

#### Limitations at G10

[G11](#g11--final-stabilization-review) resolves the first two.

- A correction's graph writes are ordered updates of separate source graphs, as registration's are. A crash between them can leave a stream without its old unit before the new one is written; correcting again repairs it.
- A same-stem file in another directory as an installed transform fails on a running server and works after a restart.
- Experiment variables cannot correct a unit that a model adapter's `source_unit` set; change the model.
- G3b: this build and published Escapement 0.5.0a4 share a version string. Section H must give the candidate its own version before sharing it.

### G11 · Final stabilization review

The local pair started at Escapement `5450dfd` on `beta/usability` and Acquirium `b33b7b7f` on `escapement-integration`. The findings below supersede the hang and the first two limitations in G10. Versions, pins and the release process are unchanged.

#### Build progress and shutdown

Two production defects interacted. The staggered test holds one build until another publishes. In 3 of 96 runs at 16-way concurrency the original test timed out. The first panic was the held executor's 10-second receive in `engine/epochs.rs`, followed by a send to a closed channel in `engine/staggered.rs`. In two instrumented stalls captured under gdb, the released build had finished its only instance but could not return from its Rayon scope. A worker waiting in that scope could run the held sibling's work from the shared pool. Each build then needed the other to proceed. The test gate made this scheduling dependency visible. A real long-running sibling could delay publication in the same way.

- `b35a113` catches unwinding from the admitted run, reports the panic through `evaluator_fault` and signals completion under the state lock. The failed pass publishes nothing. The evaluator joins outstanding work and discards its results on fault, releases admissions and pins and uses the existing retry path. The panic test checks the message, absent output, live progress and bounded close. Without the catch the test failed.
- `3778ccd` lends each concurrent pass its own Rayon pool. A pool returns on scope exit or unwind. The cache retains peak concurrent demand for each size. The one-thread regression reproduced the scheduling dependency even with panic handling in place. No production wait gained a timeout. `c512e6a` documents both fixes.

At 16-way concurrency the unchanged settlement test passed 320/320, the instrumented stall check 480/480, the panic test 160/160 and the independent progress test 160/160. These runs and the deterministic tests explain the captured failure. They cannot identify the first panic in every older trace or guarantee shutdown if an executor never returns.

#### Durable interpretation and derived results

Acquirium `9ae1f0bb` applies all owner removals, the replacement annotation and every affected stream's correction record in one graph-qualified Oxigraph update. A clear records `NoUnit`. The existing transforms lock serializes registration and graph changes, and the stream gate orders the recorded-data check against writes. A recorded stream still requires `relabel=True`. Changing the interpretation leaves samples alone.

Plan reconciliation follows the graph commit. A retry reconciles even when the graph already has the requested unit. Startup reconciles before the first read and reads also check the revision. Experiment delivery uses the existing durable outbox.

- A failing final SPARQL operation rolled back the preceding delete and insert. A failed correction left the prior unit and no new record. A deliberate clear survived as an explicit record.
- Child processes exited at the write boundary and after commit before reconciliation. On reopen the old interpretation gave 100 °C from 212 °F, or the committed correction gave 212 °C. The plan matched the graph before querying. Retry converged in both cases. Interrupting experiment delivery also recovered on restart.
- Restoring separate graph writes or bypassing retry or startup reconciliation broke the corresponding checks. The process exits bracket the store call. The rollback test injects failure inside the transaction.

#### Same-filename replacements

Acquirium `32d4a8ee` and `c4a76bc2` let file declarations replace a prior declaration module by stem while protecting installed modules. The server resolves sibling Python files during loading and restores declaration imports and added paths on dry runs and pre-install refusals. The integration test moves actors and transforms between Fletcher and Mete in both directions with distinct helpers, tests refusal and acknowledgment, checks an unrelated transform, reloads and restarts, and moves equivalent code without rebuilding. The old loader rejected the preview. Without sibling selection the new actor used the old helper.

Python still has one global import table. Existing bound references survive, but a later dynamic import can see the last loaded module. Use distinct package names for package-relative imports or code that imports conflicting helpers at runtime. Reload cannot undo arbitrary side effects from executing declaration code.

#### Verification on 18–19 December 2026

The Linux cp311-abi3 wheel built from Escapement `c512e6a` has SHA-256 `df5233b6c71d08e648000d7181efdbe0be30e87ab5a73efdd6d4fa17fd543d11`. The Acquirium environment's installation record points to this wheel.

| Check | Outcome |
| --- | --- |
| Escapement `make verify` | Passed without hanging. Formatting, all-feature Clippy, release checks, 75 unit tests, 457 main tests, one Parquet test, four other tests, 39 Python tests and tanks. One Polars Arrow future warning. |
| Separate checks | Default Clippy with warnings denied, PostgreSQL feature compilation and wheel release checks on CPython 3.11–3.14 passed. Of six ignored tests, large preview, recomputation stress (12 cases, zero wrong results) and file error recovery passed separately. Benicia, reader throughput and the oversized spill fixture remain outside this run. |
| Acquirium `c4a76bc2` standard | 2,060 passed, 47 skipped in 39m50s. The nine additional tests account for the increase from G10. Skips comprise 42 PostgreSQL, three MQTT and two unit fixtures. |
| Extended | 2,105 passed, two skipped in 40m24s with disposable loopback PostgreSQL 16 ledger and Mosquitto 2.0.18, and cloudpickle 3.1.3. All 45 service cases passed. The model has neither a unitless alias nor a MilliL-PER-MIN alias. The increase from the earlier 2,062 includes 43 additional passing tests across G. |
| Documentation and acceptance | `20eb84ca` fixed the three heading warnings. The Acquirium book built cleanly. Both building PCA scripts passed. The workshop loaded 280,704 readings, checked the deployment and reopened the store in a second process in a 72.9 s run. |

Both full Python runs reported 352 warnings, mainly deprecations. Two conversion warnings exposed a test weakness. A raw measurement query can still apply the property's display conversion, and the in-process transport lacked the expected response attribute. Test-only `1c484664` compares the stream's raw time and value columns directly. All three affected cases passed with conversion warnings promoted to errors. The full runs used the prior assertions. Production code was unchanged.

Proceed to Section H planning. Distribution still requires distinct versions, a matching pin and verified artifacts as described in the [release checklist](release-readiness.md#coordinated-release-checklist).

## H · Distribution

Escapement 0.5.0b1 was published from `e826dae`. Acquirium 0.4.3b5 remains a private candidate pending PR review. Keep versions independent. The fixes below postdate those builds.

## I · Performance and recovery

### I1–I2 · Local fixes

- **I1 · Escapement** (`868ee09`). Batch whole-stream extent queries for deployment previews. The DuckDB test `preview_many_sources` took 17.18 s before and 65 ms after for 1,000 sources. The optimized run took 1.45 s for 30,000 sources. Two readings per source exercise query overhead. Archive-scale performance remains open.
- **I2 · Acquirium** (`6a2375ed`). Resume migration with installed transforms. Compare physical readings even when a canonical transform changes their displayed values. All 13 migration and CLI tests passed. The separate client is staged on Eichler.

### I3–I5 · Acquirium startup recovery

**Implemented locally 2026-12-20.** Make verification inexpensive and repeatable. Keep the installed Escapement plan authoritative. On Eichler a startup sample caught `Transforms._adopt` copying a stored transform graph into RDFLib. Measure the other phases before attributing the full delay to that copy.

- [x] **I3 · Measure recovery.** Time plan loading, expected graph construction, graph comparison, binding resolution, compilation and configuration reconciliation. Compare elapsed time and peak memory before and after on the same deployment.
- [x] **I4 · Compare directly.** In `project_transform_sources`, avoid copying each existing graph into RDFLib just to compare it. Preserve literal normalization, repair missing or changed graphs and remove obsolete ones. Leave matching graphs and the source revision untouched.
- [x] **I5 · Remove duplicate work.** Within one recovery, reuse a verified projection if the plan and relevant graph revision still match. Preserve reconciliation after edits, pending publications and driver registration. Measure remaining compilation time before considering any broader shortcut.

Verify unchanged restarts, changed bindings, missing and obsolete output metadata, equivalent string literals and interruption between plan publication and graph projection. Check that an unchanged restart avoids duplicate projection work and that interrupted recovery restores the same graph as a clean install.

No new persistent identifier. The catalog digest covers stream resolution, not every output triple. The graph generation is written separately from graph contents. Neither alone proves a projection survived a crash. Defer persistent caching and unconditional graph rewrites.

### I6a · Startup and deployment preview progress

**Implemented locally 2026-12-20.** Use the existing logger. Announce meaningful stages before work starts and report elapsed time at completion. For long steps with known totals, periodically report completed and total items. Reuse counts already available. Skip time estimates, extra counting passes and interactive displays. Keep CLI JSON output parseable.

### I6b · Validate configuration structure before startup

**Implemented locally 2026-12-20.** Reuse the existing structural checks immediately after parsing server configuration, before opening storage or starting workers. Refuse invalid structure and identify the file, offending entry and keys. For server settings under `[[transforms]]` or `[[actors]]`, direct the user to `[server]`. Keep Python imports and dependency resolution under the existing declaration recovery policy.

Test that misplaced resource settings prevent startup before the store opens, valid settings reach the server, and a structurally valid declaration with an import error still follows the existing recovery policy.

### I7a · Verify larger chunks than we write

**Implemented locally 2026-12-20.** Keep the source stationary for the run. Verify every received reading against the physical destination by timestamp, type and value, honoring explicit conflict choices. Rerun migration to reconcile subsequent changes.

- Retain a bounded chunk per worker, initially targeting ten times the existing 10,000-row request limit. Split writes at that limit. Wait for publication, read back the chunk's range and compare with the retained rows before advancing. Flush the final partial chunk. Avoid a separate source verification pass.
- Reuse the typed Arrow batches, range bounds, comparisons, conflict preflight and retry logic. Stream the destination through the comparison even if a sparse source range contains many destination-only readings. Preserve those extra readings. Preserve blank and null handling, source count checks and the distinction between kept conflicts and exact matches.
- Use one logical verification range per chunk. The existing API can require separate numeric and text reads. Discuss the wire format in I7b. No new tuning option, checksums or persistent progress records.
- Keep the current implementation as a baseline until the candidate proves faster and equally correct. Compare fresh copies and resumes on identical inputs and worker counts. Record wall time, transferred rows, request counts and peak memory. Verify mixed types, chunk boundaries, lost acknowledgments, restart after partial writes, all conflict policies and detection of incorrect stored values.

### I7b · Typed export

**Implemented locally 2026-12-20.** Expose `value_mode="typed"` on time-series reads. A stream DataFrame has `time`, nullable `number` (Float64) and nullable `text` (String). Each reading populates exactly one value column. Preserve the schema for empty and single-type results. Preserve existing time and stream identifiers on the wire and keep existing modes unchanged.

Use one Arrow response for both types at one snapshot. Migration should use this mode where supported and retain the existing two reads for older servers. Determine support independently at each end. Surface unrelated errors. Verify mixed readings including numeric 1.0, text "1.0" and fault codes, range endpoints and batch boundaries.

### I8 · Memory during migration and backfill

**Measured locally 2026-12-20.** Eichler exhausted swap and the kernel killed the destination on December 20. The process totals alone do not identify which operation drove memory growth.

- [x] Measure ingestion alone, backfill alone and both together. Record idle, peak, steady-state and post-run memory alongside throughput and live freshness. Repeat with more stored history while holding the active workload fixed, then vary worker counts with history fixed. Separate the source, migration client, destination and workers.
- [x] Extend `acquirium doctor` and its JSON output with current server and worker memory where available. Reuse the existing server peak from `/engine/status`. Label process scope and distinguish current from peak. Individual peaks may occur at different times and summed RSS can double-count shared pages.
- [x] Investigate retained allocations and unnecessary copies where measurements show growth. Recheck results and memory on the same workloads after each change. Revisit defaults only with evidence.

Keep concurrent operation and explicit pause/resume. Defer automatic suspension, a global memory budget and new tuning parameters.

### I9 · Performance regression tests across both systems

**Implemented locally 2026-12-20.** Use three tiers. Keep machine-dependent time and memory thresholds out of regular CI.

- [x] **Regular tests.** Check results and count expensive operations on small deterministic fixtures. Extend the Escapement `preview_many_sources` case to count calls to the store's extent operation during preview only. For 1,000 distinct populated sources driving new unbounded instances with full coverage, one grouped call should suffice. Cross the 1,024-stream batch boundary and check that calls grow by batch, with no per-stream follow-up for fully covered ranges. Check partial overlaps separately against exact counts. In Acquirium, verify that unchanged recovery avoids repeated projection and that chunk verification avoids a second source pass.
- [x] **Opt-in benchmarks.** Reuse existing benchmark runners and deterministic generators. Compare the same workloads before and after each change, checking results as well as cost.
- [ ] **Deployment acceptance.** Rehearse on Eichler before production cutover. Record the actual archive size, settings, verification results and resource use. Track this separately from library release checks.

| Synthetic workload | Shape | Measure |
| --- | --- | --- |
| Wide | 30,000 streams with short histories | Graph projection, compilation, preview and restart |
| Deep | Hundreds of millions of readings across fewer streams | Migration, range reads, storage and recomputation |
| Concurrent | Historical ingestion, live writes and backfill together | Throughput, live freshness, memory and completion of background work |

Emit machine-readable results using the existing reporting mechanisms. Include revisions, workload parameters and seed, hardware, settings, elapsed time, memory scope and units, applicable throughput or latency metrics, and correctness checks. Keep results comparable across releases without adding a benchmarking service.

### I10 · Local implementation and measurements, 20 December 2026

Escapement `95e1000` extends I1 using the counting store already used for
fault tests. Counting begins immediately before preview. On DuckDB, 1,000
sources took one call and 1,025 took two. At 30,000 sources, 30 calls took
1.444 s in preview (4.89 s including fixture setup, 451,100 KiB process peak).
The bounded instance sharing an unbounded driver's sparse history counted
two of three rows. The pinned epoch, gap handling and uncertainty rules are
unchanged. See [Previews](../execution.md#previews).

Acquirium `2e96e96e`, `5c9828eb` and `01682d1f` implement I3–I5. Recovery
reads the published plan, converts output records to expected Oxigraph
quads one graph at a time and scans stored quads under the store lock.
Membership and cardinality together detect extra and missing triples.
Simple strings and typed strings compare in storage form. Changed graphs
are replaced and obsolete graphs cleared. Restart verifies again even
when catalog and graph generations survived an interruption. Reconciliation
can reuse that check only with the same adopted state, unchanged source
generation and identical compiled plan. Pending publications still settle
through adoption. Staged selections exclude published outputs without
materializing retained RDFLib graphs. Inference reuses the source snapshot
when refreshing dependencies and holds immutable shapes by reference.

I6 in `cdd9929a` and `01682d1f` separates the six readiness phases from
post-health driver and declaration installation. Progress uses elapsed
time and existing collection lengths. Invalid declaration tables stop
startup before the manager opens storage. Python import failures still
leave the installed plan available. Loading the reference index first could
validate broken derived metadata before recovery had repaired it. The
server now projects first and ensures the index is current before serving.

I7 in `4225d1e6`, `2a8d8184` and `0cff3b10` retains I2's physical view on
both ends. A typed stream read returns UTC nanosecond time and separate
nullable number and text columns. Each endpoint explicitly advertises
typed export through engine status. Absent support selects two legacy
reads. Actual export errors propagate. The merge verifies up to 100,000
retained readings per worker against a streaming destination range.
Only conflicts already observed under keep can retain another value.
The earlier verification treated a newly corrupted write as another
conflict to keep. Exact nanosecond bounds also avoid fetching neighboring
readings on typed servers. Rehearsals in `f6383ab7` cover both the archived
copier and the current one, including a lost reply within a chunk.

#### Wide deployment

Linux x86-64, 16 logical CPUs, about 93.6 GiB RAM, CPython 3.12.14,
Acquirium 0.4.3b5, local Escapement 0.5.0b1, Polars 1.44.2 and PyOxigraph
0.5.11. Runs used four Polars threads and one OpenBLAS and OpenMP thread.
These are individual measurements on a shared host. The Acquirium
benchmark used a disposable DuckDB directory with 30,000 instances and
two readings per input. It checked the full plan and all 60,000 output
readings after restart. The rehearsal omits bundled ontologies and
embedding construction. The peak includes an independently loaded plan
and verification in the same Python process.

| Phase | Acquirium 6a2375ed | Revised |
|---|---:|---:|
| Open manager | 21.40 s | 16.31 s |
| Independent plan read | 0.75 s | 0.84 s |
| Restart including graph indexing, after open | 108.92 s | 48.42 s |
| Unchanged deployment preview | 25.68 s | 4.48 s |
| Reapply same configured declaration | 37.35 s | 2.02 s |
| Projection calls across these stages | 3 | 1 |
| Process peak RSS | 2,882 MiB | 2,543 MiB |

The original three adoptions spent 21.87 s constructing expected RDFLib
graphs and 49.17 s projecting them. The new single projection took 3.46 s
including construction. Before moving indexing after adoption, a control
with indexing first spent 38.32 s preparing the query graph and references
and 9.83 s recovering. Binding resolution including compilation across
restart, preview and reapplication fell from 43.06 s to 9.89 s in that
control. Compilation itself took 9.96 s and 9.88 s respectively. In the
final order the first binding query pays for cold inference, so its
inclusive compilation timer also includes graph preparation. This leaves
real costs in opening storage, rebuilding inferred graphs and compiling
selections. No persistent cache or new generation was introduced.

#### Historical copy

Two loopback servers, one migration worker, 250,001 numeric readings one
nanosecond apart. The resume removed one reading in the middle. The
archived I2 module and the replacement used the same server APIs and
generator. Counts below are Arrow reads on source and target. Peaks are
sampled RSS in MiB, in source, migration client and destination order.

| Case | Seconds | Source requests / rows | Destination requests / rows | Write requests | Peaks |
|---|---:|---:|---:|---:|---|
| Fresh I2 | 4.71 | 4 / 500,002 | 2 / 250,001 | 27 | 771 / 261 / 749 |
| Fresh I7 | 3.31 | 1 / 250,001 | 3 / 250,001 | 26 | 753 / 278 / 785 |
| Resume I2 | 1.21 | 6 / 252,001 | 6 / 251,999 | 1 | 794 / 267 / 789 |
| Resume I7 | 0.84 | 2 / 250,002 | 3 / 250,001 | 1 | 759 / 271 / 832 |

An intermediate implementation waited on every 10,000-row request and
took 6.14 s fresh. The existing Arrow client splits each column and waits
on its last receipt, covering preceding admissions. Reusing that behavior
restored throughput. The baseline count of 27 writes comes from the HTTP
log because its eight client calls included internal splits. The final
runner counts receipts. Retaining chunks costs memory. The fresh client
peak rose by 17 MiB. A full preflight still reads matching rows on resume.

#### Memory and concurrency

Acquirium `88599919` reports server current and lifetime peak RSS separately.
Doctor also samples current RSS for each visible descendant, including
workers. There is no process-tree peak. Shared pages can appear under more
than one PID. Status inspection does not enumerate workers on each poll.

In the following loopback runs each server used a 512 MB DuckDB setting.
The copy used two streams with 100,001 rows each. Recomputation worked on
100,001 other readings in one-second buckets. Its independent expected
means and every sampled live read were checked. History adds unrelated
stored rows. Worker counts apply to migration, live and build pools, with
one worker per pool unless stated. The measurement interval was 100 ms.
The middle column is median RSS during the middle half of the phase.
All memory columns are MiB. Per-process samples are in the linked results.

| Work | Elapsed (s) | Destination idle / middle / peak / end | Source peak | Client peak | Observed worker peaks | Longest live write to read |
|---|---:|---|---:|---:|---|---|
| Copy | 3.12 | 542 / 721 / 767 / 739 | 694 | 270 | none | — |
| Recompute | 1.94 | 668 / 689 / 699 / 677 | 660 | 234 | 209 | — |
| Together | 11.48 | 675 / 747 / 816 / 763 | 724 | 270 | 208 | 1.83 s |
| Recompute, 400k history | 1.04 | 776 / 760 / 778 / 764 | 682 | 234 | 208 | — |
| Together, 400k history | 2.72 | 766 / 811 / 887 / 857 | 742 | 270 | 208 | 0.433 s |
| Recompute, 400k history, two workers | 0.88 | 837 / 784 / 837 / 783 | 661 | 234 | 208 each | — |
| Together, 400k history, two workers | 1.90 | 762 / 805 / 868 / 868 | 724 | 271 | 208 each | 0.462 s |

Additional history raised the idle resident set in these runs. A second
Python worker added another roughly 208 MiB process. Client peaks remained
near 270 MiB under concurrent load. On one stream of 1,000,001 rows the
copy took 11.23 s at 89,057 rows/s, with 101 write requests, 11 destination
reads and a single source read. Source, client and destination peaked at
962, 282 and 870 MiB. Repairing one gap took 1.11 s. Read amplification
fell but the server can retain data after copying. A DuckDB buffer setting
cannot bound the server RSS or the worker processes. Background tests
overlapped these measurements, especially the first concurrency run. Do
not attribute latency differences to the amount of history alone.

Repeating the no-history concurrent case took 2.88 s with seven live reads
and a 405 ms maximum delay. In a separate sustained test, each of 80
repairs deleted the same single destination timestamp. Each repair read
250,002 source and 250,001 destination rows. After the initial copy and
again after the last repair, client RSS was 256 and 259 MiB. The stationary
source grew from 706 to 1,702 MiB and the target from 758 to 1,675 MiB.
This shows growth with operations even at fixed archive size.

To isolate this effect, repeat individual requests on the same server.
Health, engine status, registration queries and single-row lookups were
roughly flat. Unbounded full-stream reads reproduced the growth even
without writes. On 302 such reads server RSS climbed from 766 MiB to
2,676 MiB. Growth slowed after about 150 reads. Linux glibc `mallinfo2`
showed allocated arena bytes rising from 206 to 209 MiB and free arena
space from 316 to 2,551 MiB. Python collection and a diagnostic trim
did not restore the baseline in a separate run. This implicates allocator
retention. It establishes neither a fixed upper bound nor the cause of
the site incident.

As a control, launching the same 80-repair workload with the existing
glibc environment setting `MALLOC_ARENA_MAX=4` gave final RSS of 667 MiB
on the source and 675 MiB on the target. Median repair time was 0.90 s
versus 0.80 s with defaults, under different background load. A separate
trial encoding full storage pages directly into Arrow without moving them
through the row queue still reached 1,798 and 1,727 MiB. That change was
discarded. Neither process-wide allocator policy nor server defaults were
changed. Test any allocator choice separately on the deployment hardware,
including the effect on live latency and concurrent writers.

[Machine-readable results](../../benchmarks/results/section-i.jsonl) include
the wide comparisons, engine-only preview, paired migration runs, workload
matrix and every tenth repair. `harness_base` is the checkout under which
the runner executed. `acquirium` identifies the implementation being
measured, including archived code or changes committed after measurement.
The engine-only run uses the counting test from `95e1000`. Acquirium
`05d2b346` adds `--resumes` for repeat runs. Use `--rows 250001 --resumes 80`
with one stream and one worker to repeat the allocator comparison.

#### Larger concurrent rehearsal

At 5,000,001 rows per stream with two archive streams and an independent
5,000,001-row backfill, the 512 MB setting proved insufficient. Isolated
recomputation succeeded in 103.87 s. During overlap the live reader saw
an empty Arrow response after headers were sent. The server log identified
a DuckDB allocation failure at the 488.2 MiB limit. Shutdown reported
a failed block pin. The benchmark failed and the store was set aside.
Do not treat an incomplete Arrow stream as an empty result.

Acquirium `485a48bf` records the existing DuckDB limit in the benchmark.
On fresh stores with `ACQUIRIUM_DUCKDB_MEMORY_LIMIT=2GB` on both servers,
isolated recomputation took 45.65 s. The concurrent run finished in
113.35 s, verifying 10,000,002 rows at 88,225 rows/s with two source
reads, 1,002 writes and 102 destination reads. Every mean and all 199 live
checks passed. The longest observed delay was 1.001 s. Peak RSS was
1,300 MiB on the source, 288 MiB in the client, 3,185 MiB on the destination
and 208 MiB in its worker. Destination RSS ended at 1,710 MiB. Host load
also changed between runs. This is evidence for testing explicit limits
at the intended scale. It does not establish a safe default.

#### Verification tiers and reproduction

Small CI checks exercise grouped and partial extents, graph repair,
projection counts, early validation, typed schema and readback boundaries.
The new recovery test fails on `6a2375ed` with three projections instead
of one. Acquirium `f2247328` documents the opt-in workloads in
`benchmarks/README.md`. Use a new scratch directory, record the exact wheel
hash and checkout, and run the same parameters on both revisions. Run the
wide case twice against the same directory. History cases require a fresh
directory each time. For engine-only preview, use the release test with
`PREVIEW_SOURCES=30000` and `--nocapture`. The JSON line reports the number
of sources, seconds and extent calls. Use the normal release features
`bench,replay-rebuild`. Keep machine-specific thresholds out of CI.

#### Local verification

These checks used the local Linux cp311-abi3 wheel built from `b58df62`,
SHA-256 `936cfcb1505bef248384cddd8566b50ef308796a4e3c294a9bdf37a0c240e8c3`.
The Escapement changes since that build are tests and documentation.
The local pair retains the published version strings. Identify it by
commit and artifact hash before comparing results.

- Escapement `make check` and `make verify` passed. This includes release
  metadata and bundle checks, formatting, all-feature Clippy, 75 unit and
  459 main integration cases, one Parquet and four policy cases, 39
  bindings tests and the tanks example. The six ignored main cases all
  passed separately, including Benicia, preview, reader throughput,
  recomputation stress, file faults and spill recovery. Default Clippy,
  PostgreSQL feature compilation and `make release-check` also passed,
  including wheel smoke tests on CPython 3.11–3.14. One repeat build
  for the discarded experiment filled the temporary build filesystem.
  Both Clippy configurations passed again on a larger scratch filesystem.
- Experimental `make test-postgres` with embedded PostgreSQL 18.7.0 passed
  524 main cases and ignored 15. The existing `engine::queries::backends_agree`
  failure reproduced. A snapshot at applied sequence zero describes five
  source and five derived streams in PostgreSQL. The other backends return
  none. See [release readiness](release-readiness.md). No TimescaleDB
  service was configured. This is separate from Acquirium's experiment
  ledger and the supported DuckDB release checks.
- The first Acquirium service run passed 2,102 cases, failed six and skipped
  two. The standard run passed 2,062, failed five and skipped 47 including
  the 45 service cases. The startup test exposed an extra two stages
  counted before readiness. The other five failures compared volatile
  process RSS when checking rejected integer admissions. Keep the engine
  state assertion and exclude the process sample. Focused reruns passed.
  The final full run against loopback PostgreSQL 16 and Mosquitto 2.0.18
  passed 2,112 cases with two skips and 351 warnings in 50m18s. All 45
  service cases passed. The skipped model fixtures require a unitless
  alias and a MilliL-PER-MIN alias.
- All five archived layout 8 and 10 rehearsals passed after updating the
  harness for migration ownership and injecting a lost response after
  one actual request. Both documentation sites, both building PCA scripts
  including the 280,704-reading workshop, simulation and package smoke
  checks passed. Acquirium used an isolated environment with the local
  Escapement wheel, MQTT and Pyomo extras and cloudpickle.
- Section H still applies. These changes require review, distinct build
  identities and compatible dependencies before distribution. Recheck
  clean installs and the rehearsal against the actual release artifacts.
  The local synthetic runs do not certify an archive of hundreds of
  millions of readings or the Eichler deployment.

#### Foreground Eichler acceptance, pending separate authorization

1. Before the rehearsal, record hardware, disk and swap headroom, original
   versions, a complete backup and a tested restore. Count streams, rows,
   covered time, corrections and gaps. Keep the original reader with its
   store. Fence source writes, drain accepted operations and record the
   watermark. Use isolated copies with live drivers and external actor
   side effects disabled. Check both TOML files, unique ports and separate
   graph, ledger and engine paths. Keep `recreate = false`.
2. Start each server in its own foreground terminal with
   `acquirium server --config FILE`. Save timestamped logs. Check
   `acquirium doctor --json --config FILE`, layout, faults, configured
   settings and startup installation. Record time to health separately
   from declaration installation. Sample host available memory, swap
   activity, disk and per-PID RSS throughout. Agree on stop conditions
   for pressure, live delay, error rates and disk headroom before loading.
3. Run `acquirium migrate --from source.toml --to target.toml --dry-run`.
   Resolve registration or value conflicts before copying. Start with one
   worker and the default failure policy. Record rows, requests, throughput
   and any skipped blanks. Interrupt only the rehearsal client partway,
   restart the destination cleanly and rerun. Check every source reading
   via the migration comparison, including text, exact timestamps and
   corrections. Check destination-only rows separately.
4. Measure ingestion alone, backfill alone and both with an independent
   synthetic live stream. Keep migrated inputs stationary. Record observed
   live delay, backlog, completion, worker memory and host pressure. Vary
   one explicit setting at a time. Pause or resume expensive transforms
   explicitly if required. Verify cleaner outputs by independent replay
   and canonical versus stored results. Repeat the unchanged preview,
   restart and compare identities, bindings, projected metadata and values.
5. Preserve logs, JSON and discrepancies. Verify a fenced restore and
   rollback with ordered replay of any accepted deltas, including deletes
   and replacements. H4 still requires the full corrected-cleaner replay.
   Require a separate H5 cutover decision. No site actions were taken here.

## J · Interactive feedback and operational observability

### J1 · Watch intervals

**Implemented locally 21 December 2026.** Every watch interface should accept
a refresh interval in seconds. Acquirium `8e1b9634` covers both existing CLI
watches. Escapement has no corresponding watch command.

```sh
acquirium transform list --watch -n 10
acquirium transform inspect cleaning --watch --interval 0.5
```

The first read is immediate. Wait after each completed frame, with a default
delay of two seconds. A slow read cannot start another overlapping request.
The header reports the chosen delay. Ctrl+C stops the viewer and leaves
server work alone. Reject zero, negative and nonfinite values and an interval
without a watch. Use `interval=` in future Python watch interfaces. Leave
server wait timeouts and driver collection intervals independent.

Six tests failed before the change. All 48 CLI unit tests, including the
ten watch tests, passed afterwards. The Acquirium book built successfully.

### J2 · On-demand recomputation status

**Direction, 21 December 2026.** Rerunning a cell to refresh is sufficient. Keep the handle lightweight and fetch status and retained details on demand. Clarify which history is available and how long it is retained. Defer automatic updates unless a simple approach works across Jupyter and marimo. The live display notes below are exploratory.

**Investigated 21 December 2026. Proposed for Acquirium.** Start with
`acq.recompute(...)`. It returns a `Recomputation` immediately after admission.
`acq.recomputation(request_id)` reattaches after a restart. The server already
returns the request ID, sequence, applied frontier, epoch, state and instance
details. Use `status()` for a fresh observation and `wait(timeout=...)` for
synchronization. Keep ordinary Python representation free of network calls.

A temporary IPython kernel probe used a real `Recomputation` subclass with a
scripted status source. It emitted one initial display and three updates with
the same display ID. A second cell ran between updates. This demonstrates
nonblocking kernel output with the existing IPython dependency. It did not
test a notebook frontend, network failures or cell disposal.

If live display is revisited:

- Start observation only when a handle is displayed in a supported notebook.
  Show a compact static snapshot elsewhere. Allow explicit
  `job.watch(interval=5)` to select a delay. Keep the last observation time
  and server epoch visible. Refresh by replacing the displayed snapshot,
  leaving previously returned Python values unchanged.
- Use a separate client connection for background reads. Keep one read in
  flight, avoid multiplying watchers on redisplay and release the session
  on exit. A failed read should mark the observation stale and allow manual
  reconnection. It cannot establish that a calculation failed.
- Stop on completion, failure, explicit viewer cancellation or a bounded
  viewing lifetime. Clearing cell output alone cannot be relied upon to
  stop a kernel task. A paused job can stay pending indefinitely. Preserve
  access to skipped, superseded and held instances. Label remaining windows
  as an upper bound. Avoid deriving a completion percentage from it.
- Test normal completion, reattachment, held work, retry after failure,
  disconnect, duplicate display, cancellation and resource cleanup. Verify
  actual rendering in Jupyter and VS Code before enabling automatic updates.
  Prefer a static snapshot if reliable cleanup requires extra infrastructure.

### J3 · Cost of observation and unattended operation

**Investigation.** `Transforms._inspect` selects outputs and reads failures
at an engine snapshot, then builds instance descriptions with bindings and
version digests. The CLI keeps its own history of frontier movement in
`views.Progress`. Doctor collects several reports and summarizes transform
details on the client. These observations can span different epochs.
`acq.reload()` returns a configuration report. It carries no durable
per-deployment completion handle. A global wait for outstanding builds
can include unrelated work.

A local probe repeated the minimal active instance from
`tests/unit/test_cli_watch.py` with unique scopes. For 30,000 instances,
compact JSON took 3,600,065 bytes and the rendered table took 1,560,143
UTF-8 bytes. This measured client payload shape only. Real bindings,
failures, server inspection and transport were excluded.

- Measure server time, bytes and client rendering for real wide inspection
  and recomputation before choosing a summary endpoint. Keep detail available
  on demand. Avoid repeated full inspections solely to render a few counts.
- For unattended operation, inventory `engine_status()`, `engine_snapshot()`,
  startup, driver, actor and transform reports alongside doctor. Distinguish
  sampled health from guarantees about a specific write or request.
  Prefer one-shot summaries with explicit watching for long-lived resources.
- Keep alerts about collection gaps separate from engine faults. A silent
  change-of-value point needs different expectations from a periodic meter.
  No monitoring database or server-side polling service is proposed.

### J3a · Compact summaries and lazy transform inspection

**Agreed 21 December 2026, implementation pending.** Start with one server-side summary per transform. Count scopes by status, including unmatched or ambiguous inputs. Avoid building detailed bindings, outputs and version digests for every scope just to count them. Measure server cost and response size on a wide plan.

```python
transforms = acq.list_transforms()
cleaning = transforms["cleaning"]
cleaning.status()
cleaning.instances(status="failed")
cleaning.instance("urn:building:hall")
cleaning.history()
```

Indexing the returned collection and displaying a handle use the summary already fetched. Explicit calls fetch fresh observations on demand. No hidden reads in ordinary representations, background polling or live mutation of previously returned results. Keep direct inspection by transform name, status filter or scope convenient. Full scope detail includes bindings, outputs, parameters, activity bounds, frontier, failures, holds and installed definition.

**History by purpose · Agreed 21 December 2026.** Use existing retained records and support time filters where applicable. Show the available history boundary, including when older records have expired. Avoid a separate audit store.

| Call | Question | Existing source |
|---|---|---|
| `transform.status()` | What is happening now? | Current inspection |
| `transform.history()` | What changed in the deployment, definition, instances or bindings? | `Snapshot.plan_versions()` |
| `transform.activity()` | What evaluation, failure and recovery activity was recorded? | `Engine.epochs()` and retained reports |
| `instance.outputs[port].history()` | How did the stored readings change? | `Snapshot.versions()` |

**Name reuse · Agreed 21 December 2026.** A transform handle refers to a name on a server. Fresh observations resolve the current installation. While absent, status reports absence and retained history remains available. Show removal and reinstallation as distinct events in that name's history. Keep existing identity checks for mutations and request IDs for tracking specific operations. Previously returned snapshots stay unchanged.

### J3b · Deployment and backfill tracking

**Agreed 21 December 2026, implementation pending.** Return a lightweight deployment report from `acq.reload()`. Preserve the receipt when available and the original breakdown of added, removed, changed and unchanged names. Expose name-based transform handles through `deployment.transforms`. Explicit `status()` and `wait()` use live observations. Report failures, pauses and replacements. Reuse existing mechanisms without a durable deployment registry.

**Wait scope · Agreed 21 December 2026.** `deployment.wait(timeout=...)` covers directly changed instances and affected downstream readers through the deployment's input epoch. Later writes do not move that target. Exclude unrelated builds and avoid forcing work where values stayed unchanged. A single transform handle can wait for just that transform. Report failure, pause or replacement promptly when it blocks completion. A later installation under the same name cannot satisfy an earlier deployment's wait.

Escapement's `snapshot_built` uses the oldest build across the server. Reuse its epoch semantics, checking only the relevant instances. Test with an unrelated earlier backfill, continuing ingestion, unchanged intermediate results and replacement during a wait.

**Reload timing · Agreed 21 December 2026.** By default, `acq.reload()` and `acquirium reload` return once the configuration is validated and installed. Historical processing continues in the background. Distinguish admission, published installation and catch-up in the API, CLI and documentation. A receipt alone cannot establish installation. Use `acq.reload().wait()` or `acquirium reload --wait` for catch-up through the deployment epoch. Test that an unfinished backfill does not block ordinary reload.

### J3c · Operational health

**Agreed 21 December 2026, implementation pending.** Use `acq.status()` and `acquirium status` for routine monitoring. Return a structured, timestamped observation with server availability, uptime, memory, pending writes, evaluation and build progress, driver, actor and transform summaries, and items needing attention. Support `--json` and explicit `--watch -n 5` using J1's interval convention. Keep `doctor` for troubleshooting, configuration, versions and bug reports. Share compact summaries and avoid full instance inspections, persistent monitoring services and implicit polling.

**Unattended checks · Agreed 21 December 2026.** Report facts and structured issues with severity, component and explanation. Expose `status.issues` and `status.errors`. Failed instances are errors, unit conflicts are warnings and intentional pauses are informational. Ordinary backfill and pending writes are progress. Leave overall health policy to operators.

Ordinary `acquirium status` succeeds when it retrieves a report containing operational errors. For `acquirium status --check`, return 0 for a complete observation without errors, 1 for operational errors, 2 for invalid arguments and 3 when the server is unreachable or required observations are unavailable. Preserve available details when a report is incomplete.

### J3d · Collection freshness

**Agreed 21 December 2026, implementation pending.** Report observations and leave reporting expectations to the operator. A quiet change-of-value point and a missed periodic reading can look identical. Silence alone should not produce an error or fail `status --check`.

- Expose driver activity through `acq.drivers[name]` and the status interfaces. Include `last_attempt`, `last_success`, `last_write` and `last_error`. Distinguish a successful collection with no new readings from an acknowledged write. A runner tick alone does not establish successful contact with the source. Use the existing driver health channel and report unavailable observations as unknown.
- Offer `stream.latest_timestamp()` and `stream.age()` plus an efficient batch read for selected streams. Reuse the time-series bounds at a common snapshot and measure age against a common observation time. Identify streams with no readings explicitly. Keep these reads on demand so routine status avoids scanning the entire archive.
- Keep event time separate from driver activity. A backfill today can write observations from years ago. A driver's recent write says nothing about when each individual stream last reported.
- Verify empty and mixed-age streams, successful empty polls, event-driven silence, failed collection, retry, backfill and driver restart. Defer configured intervals, silence thresholds and automatic gap alerts.

### Section J implementation record · 21 December 2026

Implemented on the integration branches starting at Escapement `e81134a`
and Acquirium `8e1b9634`. The design notes above record the decisions at
the time they were made. See Acquirium `docs/how-to/observe.md` for the
operator workflow and Escapement `docs/freshness.md` for the barrier.

- **J1 and J2.** The same immediate, serial CLI refresh loop serves list,
  inspection and status. Exiting closes the viewer session. Python stores
  compact admission or reattachment text for a recomputation. Explicit reads
  return independent reports, including skipped and superseded ranges, holds
  and upper bounds on remaining work. No notebook session or polling task.
- **J3a.** Acquirium counts input readiness at adoption and uses the sparse
  maintenance map on each inspection. The ordinary list no longer expands
  details or computes per-instance versions. Name handles resolve again on
  reads. Their wait targets stay pinned. Scope and status filters run before
  expansion. History groups retained beginnings and endings, including a
  bounded example per direction. Activity counts recorded outcomes, which
  cannot establish every successful evaluation. The pages cover 32 epochs
  by default, at most 256. Reading versions use the physical stream lifetime,
  an explicit time range and a response row cap.
- **J3b.** A receipt establishes admission. Installation additionally requires
  publication, adoption and actor reconciliation. If publication times out,
  the receipt remains usable and retrying reload completes reconciliation.
  New actor output registrations leave reconciliation to the install, so a
  refresh of the old plan cannot hide a binding edit or wait on global builds.
  A successful installation returns a fixed epoch, the actual receipt when
  submitted, summaries and generation tokens for affected names.
- **J3c.** One status request samples components independently. A missing
  section is reported alongside the remaining facts. Current and peak server
  RSS and current descendant RSS have different scopes. Check exits are 0
  for a complete observation without errors, 1 for operational errors, 2
  for invalid options and 3 for incomplete observations or lost contact.
- **J3d.** Driver health distinguishes source attempts, successful polls
  including zero rows, failures and acknowledged submissions. A lost reply
  leaves acceptance unknown. Polling hooks must raise on failure
  and confirm an empty poll with an empty frame or explicit result. A quiet
  event tick leaves source contact unknown. These observations reset on restart.
  Bounds for selected streams share a published snapshot and observation
  time. A pending handle's receipt is honored within the batch request.
  No per-stream freshness scan runs in routine status.

#### Synchronization and limits

At adoption compare runnable instances, definitions and bindings and follow
physical outputs to downstream readers. Store only the current affected
scopes and generation per transform. At a pinned observation first compare
identity, then require the evaluation cursor to reach the input epoch and
check relevant unfinished records for older `reflects` values. Inspect holds
for failed or paused roots. No work is scheduled by observing it. Later writes
cannot extend the target. A subsequent change to any affected name, even
another scope, conservatively invalidates its barrier. Removal and restart
also invalidate previous targets. An unchanged reload has no changed work.
Use the original report for catch-up. A timeout leaves admitted work intact.

A local reproduction blocked one calculation inside a build pass. An
independent new installation published at epoch 11 and evaluation reached
11. After 15 seconds its **own** initial build record was still outstanding.
Previously built scopes could return immediately. A scoped predicate
excludes unrelated records but cannot reserve execution capacity or bypass
a shared pass. Independent scheduling would require a separate design.
The existing global built wait remains available.

Escapement `d77e262` adds Rust and Python `Snapshot.behind()` and filters
Python plan versions by template before JSON conversion. `61da3f4` skips
idle instance walks and reads epoch headers without large DuckDB pass notes.
No new store layout, durable deployment registry or audit log. Active
maintenance can still require an engine graph walk and one record per
unfinished instance. Wide single activations and pass notes can be expensive
even for a small history response. Before the retention floor the first
readable snapshot can contain more plan changes than the returned page.
The version response cap does not bound every underlying storage read.

#### Observation measurements

Acquirium `python -m benchmarks.recovery DIRECTORY --streams 30000 --inspect`
on a local recovered Section I fixture with 30,000 ready scopes and no
readings. Replayed the starting Acquirium `_inspect` on the same manager and
wheel. Each sample models one API request in process. Server times exclude
HTTP, client times cover JSON decoding and, for list, table formatting.
List, status and starting list use medians of three successive samples.
Other rows are single observations. Concurrent tests affected timings.

| Operation | Server ms | JSON encode ms | Client ms | Compact bytes |
|---|---:|---:|---:|---:|
| Starting list | 409.711 | 42.836 | 98.893 | 13,055,746 |
| Summary list | 4.739 | 0.016 | 0.038 | 301 |
| Status | 5.921 | 0.036 | 0.035 | 1,225 |
| Full inspection | 457.853 | 43.100 | 98.095 | 13,055,754 |
| Failed filter, no matches | 20.155 | 0.024 | 0.056 | 242 |
| One scope | 10.402 | 0.027 | 0.060 | 638 |
| Activity | 129.601 | 0.036 | 0.029 | 665 |
| History | 916.559 | 0.035 | 0.028 | 411 |
| All output bounds | 1,442.780 | 11.658 | 20.748 | 2,970,001 |

A second comparison under different load measured 1,129.647, 6.797 and
7.224 ms respectively for the first three rows. The unmodified baseline
measured 987 ms. RSS during the last three list/status pairs ranged from
1,899,249,664 to 1,900,580,864 bytes including the open store. Whole-run
peak was 2,534,821,888 bytes. A refresh uses one snapshot maintenance query,
one live pause read and one request-to-epoch lookup for nonzero applied
sequences, with no recompile or scope hashing. Batch bounds use one
information call for the resolved keys. No SQL statement trace or
production-scale historical throughput measurement was collected.

The PCA example agreed offline, against stored inputs and after deployment.
The local workshop loaded 280,704 readings. Installation took 0.180 s,
the initial state was activating, a concurrent write took 0.036 s and
first deployment completion took 2.260 s. Peak server and client RSS
were 794.1 and 201.3 MiB respectively. This exercises overlapping work
without measuring isolated causality or sustained ingestion slowdown.

A second workshop with the final engine wheel measured 0.163 s to install,
0.032 s for the concurrent write and 1.821 s to first deployment completion.
Server and client peaks were 838.5 and 209.9 MiB. A separate real CLI probe
loaded a pointwise threshold on a disposable server. An input with unsupported
timestamp precision (123456789 ns) blocked with one failed instance and
exit 1. With a microsecond-aligned input (123456000 ns) reload reported
installation and catch-up at target 7. Status at epoch 9 showed one current
instance and no pending writes. The empty server check emitted parseable JSON.

#### Verification and outstanding gates

- Escapement release-mode tests passed (75 and 459 unit tests, one Parquet
  and four policy tests). Six opt-in measurements, stress and fault fixtures
  were ignored. Formatting, all-feature Clippy, release metadata checks,
  tanks and the MyST book passed. The binding reference initially needed
  regeneration. Two concurrent binding tests timed out on initial activation.
  All 39 passed on rerun with one Polars deprecation warning. The local
  abi3 wheel passed the release validation script on Python 3.11–3.14.
- Acquirium `a2819e12` includes the operator guide, CLI and API reference.
  The Jupyter Book built without warnings. Focused runs on isolated wheels
  passed, including 62 deployment, conflict and watch tests, 18 integration
  and observation checks, 36 driver and status tests and 23 migration,
  pause and recomputation tests. These sets overlap. The migration runs
  used disposable stores and the archived layout 8 interpreter. Both
  current and pinned copiers passed. The added CLI admission, wait and
  timeout test passed alongside the other lightweight status checks.
- The service-backed run with local PostgreSQL 16 and Mosquitto 2.0.18
  collected 2,122 cases on an earlier working tree. It finished with
  2,117 passed, three failed, two skipped and 352 warnings in 44m37s.
  Both skips were absent unit-conversion fixture cases (an alias without
  units and MilliL-PER-MIN). The restart test reused a closed server port,
  a reader asserted the previous stale label instead of held, and the
  summary lost the pause annotation. Reconnected the test to the running
  server with the original target, checked the explicit held state, and
  restored the pause details. All three passed on the updated checkout
  together with all ten operational tests (13 passed). Only the earlier
  run covered the entire suite. The local services
  were stopped. The final integrated Escapement test rerun passed.

The wide tests and service runs use local synthetic data. No production
system was contacted. Before release repeat the full service suite with the
exact packaged pair, measure active campus-width backfills under ingestion
and run the remaining release-readiness gates. These results do not change
the package pins, release requirements or site acceptance decision.

### Section J stabilization · 21 December 2026

Started at Escapement `02b3ebe` and Acquirium `a2819e12`. This review
updates the original Section J findings above. All measurements used local
disposable stores. The two package versions and published pin are unchanged.

#### Corrections and synchronization

- Reproduced false supersession on DuckDB. Change East's start, install,
  then change West's end. A transform-wide generation invalidated East.
  Acquirium `ff7e3b0e` keeps a token per disjoint group of scopes touched
  together in each transform. Changing any member retires that entire
  target. The disjoint groups occupy at most the current runnable scope
  count. No deployment log or per-request instance list is needed.
  A new definition, parameter, output, binding or bound follows physical
  output edges to affected readers. Shared readers invalidate overlapping
  targets even if the reader's definition stayed unchanged. An independent
  branch survives. Metadata alone leaves calculation identity intact.
  Removal, recreation, A → B → A and restart cannot revive a token.
  A transform wait covers all runnable scopes. Ordinary reads follow names.
- A receipt precedes publication. The serialized install waits for publication
  without waiting for evaluation, adopts the plan and captures its input
  epoch and tokens. A pending receipt remains admitted. Check publication
  and retry reload for actor reconciliation. The original receipt cannot
  establish installation. An unchanged or actor-only reload and a removal
  with no runnable changes have an empty barrier even during an earlier
  build. Keep the original handle to await that work.
- Progress takes plan state and a pinned snapshot together. Check identity
  and evaluation through the fixed target before testing relevant records
  with older `reflects`. A frontier alone cannot prove completion. Later
  input does not move the target. Holds point to failed or paused upstream
  calculations. Observing never forces an unchanged downstream value.
- Reproduced a successful response five simulated seconds into a one-second
  wait and a delayed first reply on loopback. Acquirium `e61f30f4` budgets
  HTTP requests and sleeps with the remaining monotonic time. It accepts
  terminal replies at the deadline and rejects late ones. This includes
  transform and deployment waits, CLI catch-up after installation and
  recomputation. Zero requests one ordinary read. None leaves the overall
  budget open. DNS, connect, separate read inactivity limits and decoding
  preclude a hard wall-clock bound. Transport failures stay distinct.
  Repeated waits leave server work intact. The older global receipt wait
  still uses its server-side timeout contract.
- Pending publication had masked failures. A real failed instance and a
  pending publication now retain the actionable failure in counts and
  details. A malformed driver row previously broke issue collection.
  `bfd632b8` isolates malformed sections and bounds plan pages even before
  the reading floor. Seven new client and barrier cases and two real engine
  regressions failed on the starting code. Focused corrected runs passed.
- Escapement `7d0d2c3` reuses the validated dependency graph. With no
  pending activation `behind()` considers only recorded instances. With an
  activation it can still walk the plan. DuckDB filters templates, instances
  and bindings by template and epoch before decoding, alongside the stream
  dictionary read. The Python and Rust page endpoints are documented in
  [Freshness](../freshness.md#checking-a-subset-of-builds). Scope filtering
  still happens in Acquirium. Activity can decode whole pass notes. Version
  limits bound the response, so select event time ranges for large streams.
  A separate DuckDB probe compared one-epoch pages, including empty pages,
  with full pages before and after pruning, checked four versions of a
  corrected value and saw install, remove and reinstall. Pruning reached
  the requested evaluated epoch 21. The probe retained its plan history.

#### Execution capacity

The evaluator can commit either of two disjoint flights first. If planning
a second flight finds no work, it waits for a flight to finish before
planning again. A later independent install can wait behind a blocked
pass even with spare workers. This is head-of-line blocking. It is distinct
from waiting for an unrelated maintenance record. It also differs from the
G11 lost completion signal after panic. No scheduler change.

Acquirium `c36f76f4` adds `python -m benchmarks.build_capacity`. An
already-current barrier completed on its first read in all six cases.
The cheap initial build was outstanding during all 24 live writes, whose
derived results were verified. Under load the median admission was 64 ms
and median verified visibility 407 ms, with a cold maximum of 4.27 s.
One live and one build worker and two live and three build workers both
recovered after release. A paused source held its reader until resume.
Python raise, exit 17 and timeout blocked the reader and allowed the
independent build to finish. A short close returned false and reopening
recovered all four calculations.

The initial 75-second probe timed out. A timestamped replay showed the
30-second allowance plus per-window time applies per attempt. A timeout
or crash gets one retry. Installing the independent calculation discarded
the first pass. Four attempts began at 0, 29.6, 60.9 and 92.4 seconds
relative to first function entry. The repeated wait saw a recorded timeout
at 123.9 seconds. No deadlock or indefinite starvation appeared under a
stable plan. Repeated plan invalidations can keep discarding work. There is
no finite fairness or deployment latency bound under arbitrary changes.

#### Active observations and memory

[Machine-readable evidence](../../benchmarks/results/section-j-stabilization.jsonl)
includes source revisions, wheel hashes, installed versions, frame samples,
worker attempts and memory measurements. See Acquirium `benchmarks/README.md`
for commands and field definitions. Linux x86-64, 16 logical CPUs, 93.6 GiB
RAM. Timings are local observations under changing host load, with no CI
threshold. CPU seconds include the process's concurrent engine work and
in-process viewer, excluding worker children. These probes count HTTP
requests. They did not instrument every internal storage statement.

For 30,000 scopes, four frames per phase, median milliseconds. Each frame
takes an independent snapshot and behind query, a server summary listing
and one real HTTP status read. The partial and broad samples hold the
transform paused while seeding one reading per selected scope. Resume
observes actual maintenance. The comparison uses the starting pair and
the final wheels. The starting run exceeded the 10-second drain on teardown
after sampling. The final harness explicitly drains the build.

| Phase | Behind before / after | List before / after | HTTP before / after | Final decode and render |
|---|---:|---:|---:|---:|
| Current | 13.2 / 16.4 | 11.0 / 15.6 | 77.9 / 60.0 | 0.33 |
| 3,000 records | 63.9 / 22.1 | 53.1 / 13.6 | 115.0 / 69.0 | 0.28 |
| 30,000 records | 80.8 / 97.5 | 99.1 / 91.4 | 106.2 / 109.3 | 0.21 |
| Resumed | 96.0 / 81.5 | 98.4 / 97.9 | 158.7 / 141.6 | 0.11 |

The main benefit was sparse maintenance. Broad work remains proportional
to outstanding records. Resumed status was about 1.5 kB. Tail latency
matters. The starting partial run included 6.34 s and the corrected broad
run 0.81 s. Repeating during compilation and stress gave a 950 ms resumed
median. Peak RSS was about 3.15 GB in both comparison runs.

A separate 30,000-scope run reserved one live scope, verifying each derived
reading while 29,999 built. The first trial overlapped heavy compilation
and took 175.1 s without monitoring and 67.9 s with it as load fell.
The repeat took 62.1 and 70.5 s (483 and 425 scopes/s), 498 and 594 CPU
seconds, and 3.01 and 3.12 GB ending RSS (3.44 GB overall peak).
Median engine admission was 21.2 ms in both phases, verified visibility
256 and 258 ms over 132 and 147 writes. The 114 HTTP status requests,
spaced 0.5 s after each completion, took median 112 ms, maximum 176 ms.
Median size was 1,637 bytes and decode and render took 0.136 ms.
The second build adds an anchor to the existing archive. Warm-up, archive
growth and concurrent tests prevent assigning the difference to polling.

The deeper run checked all 5,001 bucket means from 500,001 readings.
Four full repairs without, with, with and without a viewer took 10.53,
14.32, 15.60 and 10.91 s under contention. Under lighter load the same
sequence took 4.72, 4.27, 3.95 and 3.68 s. The two monitored phases issued
31 status requests each (31 and 26 ms medians). Median HTTP admission
ranged from 23 to 28 ms and verified visibility from 243 to 262 ms.
After repair, 810 requests at fixed size left server RSS at 900 MB from
903 MB, client RSS near 242 MB, 59 server and nine client descriptors,
no additional threads and zero sampled client Arrow bytes.

Twenty in-process cycles on the reopened wide archive gave median server
times of 9.6 ms for summaries (303 bytes), 22.1 ms for status, 272 ms
for detail (13.06 MB), 14.6 ms for failed-only and 14.7 ms for one scope.
Activity took 321 ms, an empty history page 63 ms and batch freshness
4.37 s (4.95 MB). These are explicit operations. RSS rose from 1.615 to
1.881 GB after warm-up, with the last four cycles within 5 MB. A diagnostic
glibc trim reduced it to 1.823 GB. Descriptors and threads stayed at 41
and 197. GC-tracked counts rose by two per retained benchmark sample.
Separate runs of 200 status reads before and after bulk reads showed
stable post-trim RSS. Activity added about 62 MB and freshness about
78 MB including a one-time rise of about 60,000 tracked objects that
stayed level over subsequent batches. This is consistent with caching and
native allocation retention. It does not rule out longer-term growth.
No allocator or resource default changed.

#### Packaged pair and verification

Built Linux x86-64 wheels from Escapement `3b191f3` and Acquirium
`bfd632b8`. Subsequent commits contain documentation, probes and evidence.
The first engine wheel included stale 3.12 and 3.14 bytecode. Added an
archive check that rejected it, excluded caches and rebuilt. Installed
both explicit files into a clean CPython 3.12.14 environment. Verified
the import roots and all 117 installed package files byte for byte.
`uv pip check` passed. Full resolution is in the artifact record.

| Artifact | SHA-256 |
|---|---|
| `escapement_db-0.5.0b1-cp311-abi3-linux_x86_64.whl` | `13ddb1224401369dcb78fa034343e20dd3b8c6e00abb913c9dbb582255c588d9` |
| `acquirium-0.4.3b5-py3-none-any.whl` | `a20caf9357965e2f4b0cb723477866d5c5990edbf0fca84d4bfd09a6ae24a044` |

- Formatting, locked all-feature Clippy with warnings denied, PostgreSQL
  feature compilation, release metadata and three bundle tests passed.
  Local wheel validation passed on CPython 3.11–3.14. Both documentation
  builds passed. The experimental PostgreSQL time-series catalog discrepancy
  remains separate from the verified PostgreSQL experiment ledger.
- The first supported release suite ran alongside stress and compilation.
  Two timing assumptions failed. The driver interleaving fixture observed
  `sspspspspspsspp` (five intervening passes where six were expected).
  The pause fixture timed out on its initial build before pausing.
  Repeated `make test` independently with no changes. All 75 and 459 Rust
  tests plus one Parquet and four policy tests passed, six ignored.
  All 39 binding tests passed with one Polars warning. Tanks returned the
  expected earlier and later values and reread the earlier epoch.
- Opt-in recomputation stress, large-plan preview and file error recovery
  passed. The reader timing fixture initially missed the lease pause signal
  during a stalled scan when incorrectly run alongside other work. All 28
  scan permutations passed alone under the shared benchmark lock. The
  14.5-million-reading Benicia and 4-million-row spill fixtures remained
  opt-in and were not run. No timeout or assertion changed.
- The final wheels passed the full Acquirium standard suite (2,095 passed,
  47 skipped, 360 warnings, 51m04s) and disposable PostgreSQL 16 and
  Mosquitto 2.0.18 suite (2,140 passed, two skipped, 360 warnings,
  52m39s). The standard run skipped 42 PostgreSQL cases and three MQTT
  cases in addition to two missing conversion fixtures shared by both
  runs (alias without units and MilliL-PER-MIN). All three prior failures
  passed in the full service run. Both services shut down. Layout 8 and
  10 rehearsals passed all five cases, 36 warnings. Real loopback CLI
  status checks, installation, history, activity and output reads passed.
- The building PCA example passed. Under simultaneous Rust suites,
  compilation and wide benchmarks, the workshop's existing 30 s global
  receipt wait on the 250.0 correction timed out at sequence 338. Load
  exceeded 100 on 16 logical CPUs. The unchanged workshop passed under
  lighter load in 84.26 s including installation in 0.192 s, a concurrent
  write in 0.029 s and first deployment completion in 2.027 s. Server and
  client peaks were 810 and 210 MiB.
- Rebuilt the archived `02b3ebe` engine tests separately. Both supported
  timing cases and the isolated reader fixture passed. The archived
  `a2819e12` workshop also passed with the earlier local engine in 82.48 s.
  Exact concurrent overload was not replayed, so attribution to contention
  is plausible rather than proven.

Prepare Escapement 0.5.0b2 and a private Acquirium 0.4.3b6 candidate.
No supported correctness failure remains reproducible in these checks.
Keep distribution gated on a distinct engine version, correct consumer
pin, new artifact hashes, supported platform CI, migration and rollback
checks. The published 0.5.0b1 cannot substitute for the tested build.
See [release readiness](release-readiness.md) for the hardware rehearsal
and H4/H5 gates. No production system was queried or changed.

## Follow-up decisions

- **Historical driver backfill · Acquirium (deferred)** — Use the existing Niagara history reader for one-off migration gaps or outage recovery as needed. Revisit a shared driver API for reading a specified interval without advancing the live checkpoint if this becomes a recurring need.
- **Model training (1.3) · Acquirium** — Document a training actor that fits a model on its own schedule and an inference transform that scores readings independently. For example, train weekly and score hourly. Keep training policy and model handling in Acquirium. The proposed handoff uses timestamped, immutable model versions. How the transform accesses the applicable version remains open. Verify that correcting a March reading in December uses the model effective in March.
- **Application work** — Keep graph edits and canonical presentation (4.5, 6.2), version diagnostics (6.4), units, namespaces and actor graph callbacks in Acquirium. Use existing engine interfaces where possible.

## Decision log

| Date | Decision | Next discussion |
|---|---|---|
| 2026-12-16 | Start with temporal control. Target A and B, investigate C and D, retain the other proposals for follow-up. | A1 · Persistent eligibility versus a one-time backfill limit |
| 2026-12-16 | A1 · Use persistent instance bounds for backfill and live data. Retract results outside narrowed bounds. | A2 · Endpoint inclusion, input context and bucket alignment |
| 2026-12-16 | A2 · Use inclusive start and exclusive end on anchors. Preserve full input context, grid origin and whole buckets. | A3 · Initial state and changes to the start |
| 2026-12-16 | A3 · Start sequential state at the first eligible window. Moving the start repairs forward until state converges or the interval ends. | A4 · Validation and relative dates |
| 2026-12-16 | A4 · Accept absolute timestamps only. Require ordered bounds when both are present. Allow future starts and intervals without readings. | B · Rebuild impact and progress |
| 2026-12-16 | B1 · Escapement reports structured reasons and ranges. Acquirium compares old and new values at the preview base. | B2 · Range detail |
| 2026-12-16 | B2 · Reuse existing interval sets and expose all merged calculation and retraction ranges separately. | B3 · Live progress |
| 2026-12-16 | B3 · Acquirium presents live progress using existing engine APIs. Revisit engine fields when a concrete gap appears. | C1 · Source deletion |
| 2026-12-16 | C1 · Delete the graph registration and retire the source identity in one user operation. | C2 · Dependent sensors |
| 2026-12-16 | C2 · Preview deletion and reconcile dependent sensors through existing graph semantics. Retain transform declarations for automatic rebinding. | C3 · Concurrent writes and recovery |
| 2026-12-16 | C3 · Order accepted writes before retirement, reject writes during deletion and allow fresh registration afterward. Protect a new owner from old deletion retries. | C4 · Recovery after interruption |
| 2026-12-16 | C4 · Resume pending deletions automatically. Release the name after graph removal and source retirement, while downstream repairs continue. | D1 · Date-range recomputation |
| 2026-12-16 | D1 · Accept multiple anchor ranges, default to all eligible history when omitted and propagate actual differences normally. | D2 · Plan changes during recomputation |
| 2026-12-16 | D2 · The active plan takes precedence. Continue unchanged instances, supersede redefined ones and stop removed ones. | Verify durable repair and plan changes |
| 2026-12-16 | E · Expose existing resource controls through Acquirium configuration. | F · Read-only calculation trials |
| 2026-12-16 | F · Support server-backed and fully offline DataFrame simulation. | Local frame schema and defaults |
| 2026-12-16 | F1 · Accept pandas and Polars together. Use the pandas datetime index when `time` is absent, fill missing columns and return Polars frames. | Verify local and server results agree |
| 2026-12-16 | 2.4 · Reject manual equivalence overrides to preserve reproducibility across historical repairs. | Resource isolation and execution costs |
| 2026-12-16 | B1a–b · Return category-level reasons and immediate upstream causes in preview. | B1c · Code identity |
| 2026-12-16 | B1c · Separate immutable executable source from the calculation fingerprint. Design dependency tracking and preview together. | B1d · Artifact reuse |
| 2026-12-16 | B1d · Reuse the installed wrapper, source and manifest for unchanged transforms. | B1e · Unresolved dependencies |
| 2026-12-16 | B1e · Widen tracking automatically when needed. Reject unresolved dependencies that full capture cannot cover. | Verify preview and deployment agree. |
| 2026-12-17 | B1f · Ignore formatting and source locations. Rebuild when tracked syntax changes. | B2 · Presenting affected ranges |
| 2026-12-17 | B2a · Show deployment impact by instance with ranges and work counts. Omit time estimates this release. | B2b · Limit warnings |
| 2026-12-17 | B2b · Keep aggregate diagnostics and defer peak-window detection. Track actor training and transform inference under Acquirium 1.3. | B3 · Live progress display |
| 2026-12-17 | B3a · Show the next window and known range without percentages. | B3b · Observing progress across refreshes |
| 2026-12-17 | B3b · Track observed progress in the Acquirium viewer for the current session. | Confirm CLI watch behavior. |
| 2026-12-17 | B3b · Add two-second watch mode to transform list and inspect. Ctrl+C stops the viewer only. | B4 · Implement and verify Section B |
| 2026-12-17 | B5 · Section B implemented: reasons, ranges and upstream causes in Escapement; fingerprinted identity, the deployment preview and watch mode in Acquirium. An ended binding's windows count as retracted. | Coordinated release of A and B |
| 2026-12-17 | Fingerprint review · Load-time code that can reach what a transform reads counts for it, order counts where it can matter, only a plain `__main__` guard is excluded, and libraries imported for their effect are pinned everywhere. Library-internal state from calls in definitions stays out. | Coordinated release of A and B |
| 2026-12-17 | C1a · Retire sources immediately on completion and reclaim storage through ordinary maintenance. Preserve retained snapshots. | C1b · Deleting transform outputs |
| 2026-12-17 | C1b · Reject direct deletion of derived streams and identify the owning transform. | C1c · Raw source deletion and canonical replacements |
| 2026-12-17 | C1c · Delete the explicitly named stream. Show canonical replacements and affected transforms in preview. | C2a · Dependency impact in deletion previews |
| 2026-12-17 | C2a–b · Reuse Section B for deletion preview. Confirm in the interactive CLI and support explicit noninteractive deletion. | C2c · Changes between preview and confirmation |
| 2026-12-17 | C2c · Recheck target identity and graph and plan revisions before deletion. | C3a · Mixed-stream writes during deletion |
| 2026-12-17 | C3a–b · Suspend deleted streams across driver types. Undelete allows reporting again without restoring history. | Driver restarts |
| 2026-12-17 | C3c · Persist driver suspension across restarts. Deletion removes current readings and undelete starts empty. | C1a confirmed · Retain earlier snapshots until expiry and reclaim storage through ordinary maintenance. |
| 2026-12-17 | C3d · List persistent suspensions and surface affected drivers in the CLI. | C4a · Visibility of interrupted deletions |
| 2026-12-17 | C4a · Show deletion status, resume interrupted work and allow undelete only after completion. | C4b · Retries after request history expires |
| 2026-12-17 | C4b · Bind deletion retries to the original identity even after receipt expiry. | C5 · Verify feasibility and implement stream lifecycle |
| 2026-12-17 | C6 · Section C implemented: source retirement by identity in Escapement; durable deletion with preview, write block, recovery and undelete in Acquirium; one driver policy for deleted streams with degraded health. PostgreSQL refuses retirement. | Coordinated release of A, B and C |
| 2026-12-17 | D1a · Recompute all outputs of each selected instance together. | D1b · Specifying multiple ranges |
| 2026-12-17 | D1b · Use one ranges argument for both single and multiple intervals. | D1c · Open endpoints and validation |
| 2026-12-17 | D1c · Allow open endpoints and reject empty lists and invalid intervals. | D1d · Valid requests with no eligible windows |
| 2026-12-17 | D1d · Valid selections with no eligible windows succeed without evaluation. Reject invalid targets. | D1e · Failed instances |
| 2026-12-17 | D1e · Skip and report failed instances in mixed requests. Direct a single failed target to retry. | D1f · Instances already backfilling |
| 2026-12-17 | D1f · Merge forced ranges into pending builds and report request progress separately from overall backfill. | D1g · Request status and waiting |
| 2026-12-17 | D1g · Submit asynchronously by default and support request-specific status and waiting. | D1h · Downstream completion |
| 2026-12-17 | D1h · Wait for requested results to publish and show downstream freshness separately. | D1i · Overlapping requests |
| 2026-12-17 | D1i · Share pending evaluations across overlapping requests and track each receipt independently. | D1j · Failures during recomputation |
| 2026-12-17 | D1j · Preserve partial progress and resume unfinished work through instance retry. | D1k · Timeouts and interrupted waits |
| 2026-12-17 | D1k · Interrupted waits leave server work running. Defer explicit cancellation as a quality-of-life feature. | D1l · Preview before submission |
| 2026-12-17 | D1l · Preview and confirm CLI requests by default. Support dry runs, direct submission and optional waiting. | D2a · Bounds and binding changes during recomputation |
| 2026-12-17 | D2a · Continue eligible pending work under current bounds and bindings. Report superseded ranges separately. | D2b · Changes between preview and confirmation |
| 2026-12-17 | D2b · Reconfirm changed previews and reject replaced targets. Resolve direct requests at submission. | D3 · Implementation and verification |
| 2026-12-17 | D4 · Section D implemented: recompute requests with durable per-instance rows, forced build work counted by the read-point rule, status, waiting and preview in Escapement; selection, confirmation with per-instance identities, client, CLI and HTTP in Acquirium. Built-side turns in build passes run whatever the budget. PostgreSQL refuses recomputation. | Coordinated release of A, B, C and D |
| 2026-12-17 | D4 · Final review: window counts are exact and stored, retention keeps a request whole, a confirmation binds its normalized selection and identical recreation is refused, and a carry behind a recomputation is bounded by the build budget. Measured with `recompute_stress`. | Coordinated release of A, B, C and D |
| 2026-12-17 | E1a · Use live_workers and build_workers in Acquirium. Preserve defaults and inheritance. | E1b · Evaluation row budget |
| 2026-12-17 | E1b · One optional evaluation row budget applies per live or build pass. Inherit the engine default. | E1c · DuckDB memory limit |
| 2026-12-17 | E1c · Use `duckdb_memory_limit` for the DuckDB buffer manager setting. | E1d · Environment variable names |
| 2026-12-17 | E1d · Align TOML keys and environment variables. Remove old Acquirium names without aliases. | E2a · Pause and resume |
| 2026-12-17 | E2a · Pause whole transforms while ingestion continues. Preserve outputs and pending work. | E2b · Persistence across restarts |
| 2026-12-17 | E2b · Persist pauses across restarts and show paused dependencies in status. Clear pause on removal. | E2c · Redeployment while paused |
| 2026-12-17 | E2c · Preserve pause through redeployment and scope changes. Resume with the latest installed definition. | E2d · In-flight calculations |
| 2026-12-17 | E2d · Drain in-flight calculations and publish valid results before reporting Paused. | E2e · Pause command and waiting |
| 2026-12-17 | E2e · Accept whole-transform pause and resume, with optional waiting for pause. | Defer forced pause and worker PID display. Next discuss build priority. |
| 2026-12-17 | E2f · Keep automatic build ordering and defer manual priorities. | E2g · Sequential repair warnings |
| 2026-12-17 | E2g · Explain sequential propagation in deployment and deletion previews. | Scope of the impact summary |
| 2026-12-17 | E2h · Prioritize pre-execution summaries with potential downstream ranges. Defer new post-execution reporting. | E2i · Preview presentation |
| 2026-12-17 | E2i · Share default, verbose and JSON preview formats across all three operations. | E3 · Implementation and verification |
| 2026-12-17 | E3 · Implemented and verified on local branches ([E4](#e4--implementation-record)). Pauses go to Escapement without Acquirium's transforms lock, so a pause reaches a build an install is waiting for. A pause ends a build wait as a failure does. | Coordinated release |
| 2026-12-17 | F1a · Use a transform class method for offline simulation and the client for server-backed trials. | F1b · Simulation parameters |
| 2026-12-17 | F1b · Apply simulation parameters for one call, after declaration and scope defaults. | F1c · Collection inputs |
| 2026-12-17 | F1c · Accept long frames, wide frames and dictionaries of per-stream frames for offline collections. | F1d · Ambiguous collection columns |
| 2026-12-17 | F1d · Detect collection formats automatically and omit missing wide-frame observations. | F1e · Duplicate timestamps |
| 2026-12-17 | F1e · Keep the last supplied reading per stream and timestamp, then sort. | F1f · Timestamp handling |
| 2026-12-17 | F1f · Reuse UTC timestamp conventions and interpret integers as nanoseconds. | F1g · Partial window coverage |
| 2026-12-17 | F1g · Apply deployment semantics to partial windows without extra warnings. | F2 · Simulation time selection |
| 2026-12-17 | F2 · Use Section D ranges for local and server-backed simulation. | F2a · Large server-backed trials |
| 2026-12-17 | F2a · Batch server inputs automatically, reuse overlapping context and collect results locally. | F2b · Selecting a scope |
| 2026-12-17 | F2b · Simulate one scope at a time and allow explicit iteration. | F2c · Discovering scopes |
| 2026-12-17 | F2c · List scopes for declarations and installed names, optionally filtering by input readiness. | F2d · Simulation targets |
| 2026-12-17 | F2d · Run local code against stored readings or external frames. Defer simulation by installed name. | Comparing trial and stored outputs |
| 2026-12-17 | F2e · Compare proposed and stored results on one snapshot with `compare=True`. | F2f · Missing readings and text comparisons |
| 2026-12-17 | F2f · Compare the union of ports and align readings independently by timestamp per port. | F2g · Selecting the installed comparison target |
| 2026-12-17 | F2g · Compare with the same installed name or an explicitly named transform at the selected scope. | F2h · Baseline freshness |
| 2026-12-17 | F2h · Compare immediately and warn when the selected baseline may be incomplete, including the date when known. | F3 · Simulation failures |
| 2026-12-17 | F3 · Stop on the first calculation error and preserve the traceback and window context. | F4 · Implementation and verification |
| 2026-12-18 | F4–F5 · Implemented and verified [read-only calculation trials](#f5--implementation-record) in Acquirium through `58c4e1d7`. The existing Escapement snapshot supports both reads. The worker and both trial paths agree, and rolling history is reused across batches. | Coordinate the A–F release. Direct external tables and sequential trials remain deferred. |
| 2026-12-18 | G1 · Require explicit acknowledgment for a changed transform or actor declaration location. Keep the server available on startup conflicts. | Actor recovery on startup |
| 2026-12-18 | G1a · On startup conflicts, recover transforms and keep all actors stopped with checkpoints intact. | G2 · Invalid declaration diagnostics |
| 2026-12-18 | G2 · Report the first declaration error with source context and accurate deployment state. | G3 · Version diagnostics |
| 2026-12-18 | G3a · Warn once per client session on Acquirium version differences and continue. | G3b · Identifying development builds |
| 2026-12-18 | G3b · Use package versions only and bump distinct local candidates. | G4 · Unit corrections |
| 2026-12-18 | G4a · Correct unused experiment units through redeclaration. Omission preserves the unit and explicit None clears it. | G4b · Variables with recorded observations |
| 2026-12-18 | G4b · Require relabel=True for metadata corrections on recorded data. Use query conversion for display and canonical transforms for normalization. | G4c · Conflicting driver re-registration |
| 2026-12-18 | G4c · Preserve explicit corrections on conflicting driver registration, warn and keep collecting. | G5 · Historical analysis guide |
| 2026-12-18 | G5 · Provide a short workflow guide using existing PCA materials and optional narrative reading. | G6 · Workshop ownership |
| 2026-12-18 | G6 · Defer workshop ownership guidance. | G7 · Feedback reports |
| 2026-12-18 | G7 · Add general and targeted Markdown reports to doctor using existing inspection data. | G8 · Resource guidance |
| 2026-12-18 | G8 · Document resource trade-offs and troubleshooting without runtime warnings. | Section G implementation |
| 2026-12-18 | G9–G10 · Implemented and verified [Section G](#g10--implementation-record) in Acquirium through `b33b7b7f` and Escapement `d396d39`. Corrections keep only the latest unit per stream; a running driver reports a conflict at its next registration. | Coordinate the A–G release. Fix the build flight hang first. |
| 2026-12-19 | G11 · [Final stabilization](#g11--final-stabilization-review) verified build progress, fault handling, interruption-safe corrections and running-server replacements. | Discuss paired versions and distribution. |
| 2026-12-20 | [I3–I5](#i3i5--acquirium-startup-recovery) · Compare graphs directly and eliminate duplicate projection within recovery. Keep restart verification and add no persistent state. | I6 · Startup progress and diagnostics |
| 2026-12-20 | I6a · Use timed log messages and available counts during startup and deployment previews. | I6b · Misplaced resource settings |
| 2026-12-20 | I6b · Refuse invalid configuration structure before opening storage. Preserve declaration recovery for Python errors. | I7 · Migration throughput |
| 2026-12-20 | I7a · Verify from retained source chunks larger than individual writes. Benchmark against the existing implementation before replacing it. | I7b · Typed export |
| 2026-12-20 | I7b · Expose typed reads and use them for migration where available. | I8 · Memory during migration and backfill |
| 2026-12-20 | I8 · Measure isolated and concurrent workloads and improve memory reporting before changing controls. | I9 · Performance regression tests |
| 2026-12-20 | I9 · Test operation counts in CI, measure large synthetic cases separately and retain Eichler acceptance before cutover. | Section I implementation |
| 2026-12-20 | [I10](#i10--local-implementation-and-measurements-20-december-2026) · Local implementation, verification and measured limits. Keep explicit resource controls. | Separate deployment acceptance |
| 2026-12-21 | [J1](#j1--watch-intervals) · Support a configurable delay in seconds everywhere a viewer watches progress. Investigate live notebook updates with a static fallback. | J2 · Recomputation display lifecycle |
| 2026-12-21 | J2 and J3a · Favor explicit refresh across notebooks and lightweight transform handles backed by compact server summaries. | J3a · Retained history |
| 2026-12-21 | J3a · Separate deployment history, recorded activity, current status and output reading versions. | J3a · Name reuse |
| 2026-12-21 | J3a · Follow names for observation, preserving mutation safeguards and request-specific tracking. | J3b · Deployment and backfill tracking |
| 2026-12-21 | J3b · Use a lightweight deployment report with live transform references. | J3b · Wait scope |
| 2026-12-21 | J3b · Wait for direct and downstream work through a fixed deployment epoch, excluding unrelated backfills. | J3b · Reload return timing |
| 2026-12-21 | J3b · Return on installation by default. Wait for catch-up explicitly in Python or with CLI `--wait`. | J3c · Operational health |
| 2026-12-21 | J3c · Separate routine status from diagnostics, sharing the underlying observations. | J3c · Unattended checks |
| 2026-12-21 | J3c · Report classified issues and use explicit `--check` exit codes for scripts. | J3d · Collection freshness |
| 2026-12-21 | J3d · Expose driver activity and stream event times separately. Leave reporting expectations to operators. | Section J implementation |
| 2026-12-21 | Section J · Use snapshot maintenance, fixed deployment epochs and volatile generations. Keep observation explicit. Shared build capacity still governs scheduling. | Verify packaged pair and measure active wide workloads |
| 2026-12-21 | Section J stabilization · Track disjoint scope groups, preserve fixed barriers and budget observation time. Verified local wheels and active workloads. | Prepare distinct paired candidates and verify on deployment hardware |
