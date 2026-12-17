# Escapement work plan

**Current work · A — Temporal control.** Start with [plan compatibility](#a5--implementation-order). A–D design decisions are recorded. E uses Acquirium configuration. F covers server readings and local DataFrames. Implementation and verification are pending. C and D still need feasibility checks before release commitments.

This plan tracks work from the [Acquirium feedback review](2026-12-16-acquirium-feedback.md). Use the review IDs to find the original requests. The [book](../index.md) describes shipped behavior. Update this page as decisions land, with a date, the decision, and a link to the change or verification before marking work complete.

## Priorities

| Work | Review IDs | Release intent | Status and next step |
|---|---|---|---|
| A · Temporal control | 1.1, 1.4 | Target this release | **Implementation planned** · Start with A5 step 1 |
| B · Rebuild impact and progress | 1.2, 2.5, 3.1, 3.3 | Target this release | **Design agreed** · Implementation and verification pending (B4) |
| C · Stream lifecycle | 4.1, 4.2 | Investigate before committing | C1–C4 agreed · Verify feasibility of recovery across stores |
| D · Explicit recomputation | 1.5 | Investigate before committing | D1–D2 agreed · Verify durable repair and plan changes |
| Code identity | 2.1–2.4 | Keep automatic invalidation | Part of [B1c](#b1c--what-identifies-a-calculation) · Manual equivalence rejected |
| E · Resource isolation and iteration speed | 3.4, 6.3, 7.3 | Incremental | Use Acquirium configuration · Setting name proposed below |
| F · Read-only calculation trials | 3.2, 6.1 | Acquirium first | Both input sources agreed. Direct external table integration remains deferred. |
| Storage backends | 7.1, 7.2 | Keep local layout 10, defer S3 and PostgreSQL expansion | Track deployment-specific evidence separately per [developer guidance](../../AGENTS.md) |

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
- [x] Escapement — specify [instance](../../crates/escapement/src/plan/model.rs) representation, validation, persisted plan round trips and [comparison](../../crates/escapement/src/plan/compare.rs). Check that loading an older unbounded plan causes no rebuild.
- [x] Escapement — apply eligibility before enumerating historical work and consistently in preview, live repair, builds and retries. Verify a short look-back over years of data avoids scanning unrelated history.
- [x] Both — compare bounded results with the matching slice of an unbounded independent calculation. Exercise exact endpoints, gaps, corrections, deletions, widening, narrowing, interrupted builds and reopen. (The repair laws compare every epoch with the oracle under random bounds, writes, deletes and bound edits, including during builds and across DuckDB reopens. `engine::temporal` compares with fresh builds. No test kills the process mid-build of a bounded plan; reopen is covered between passes.)
- [x] Both — demonstrate one building, 30 days of context and one day of scores. Record rows read, windows executed, time to first result and peak memory.

### A6 · Implementation record

Branch `temporal/control` in Escapement, from `main` at `66159de`. `main` differs from the 0.5.0a4 candidate `cf3ef9d` only in documentation and test comments. Acquirium work branches from `escapement-0.5-changes` at `d4be86b6`, which is `8bfc98ad` plus two migration fixes.

**Design** (2026-12-16) — Eligibility joins window existence. A window anchored outside `[active_from, active_until)` does not exist, so the existing retraction, comparison and propagation rules apply unchanged.

- **Plan** — `Instance.active` is an engine `Interval`, `ALL` when both bounds are omitted. Instance rows carry `active_from` and `active_until` like binding rows, and canonical JSON omits absent bounds. Bounds are outside the definition digest. Validation refuses an empty interval.
- **Comparison** — An activity change with the same definition is `rebound`, alongside binding changes, so it keeps the existing classification. The comparison keeps each changed instance's old and new intervals. Their symmetric difference joins the dirty anchors.
- **Repair** — Each turn intersects its dirty anchors with the active interval before enumerating or reading. Anchors that were eligible at the instance's cut and no longer are retract their old bodies without reading inputs, through the existing `gone` path of build slices. An instance that reads its own output enumerates from the first dirty or retracted anchor, so the existing carry repairs forward until outputs agree. Build slices start no earlier than `active_from` and stop at `active_until`. Caps consider only eligible anchors.
- **Storage** — DuckDB keeps layout 10 until a bounded plan is first admitted or published. That transaction adds two nullable instance columns and sets the layout to 11. Older builds refuse layout 11 instead of running bounded instances over all history. Stores that never use bounds remain readable by 0.5.0a4. PostgreSQL refuses bounded plans at admission.

**Storage format decision, flagged** — Layout 11 is a one-way change per store, made only when a bounded plan is first admitted. It is not a breaking change for existing stores: none is rewritten, and unbounded stores keep layout 10. It does mean a store that has used bounds cannot be rolled back to 0.5.0a4, even after its bounds are removed. Admission upgrades before the request is durable, so an older build never finds a bounded activation in the log either. The alternative, columns added on every open, would break 0.5.0a4's plan appender (it fills every column), and storing bounds in another JSON column would leave older builds silently unbounded.

| Step | Status | Commit | Verification |
|---|---|---|---|
| 1 · Plan compatibility | Done | step 1–2 commit | Fixture from the 0.5.0a4 wheel (`deploy-1`, readings, retained epoch 5, `deploy-2`, a correction). The new bindings read both plans as identical text, return receipt 3 for `deploy-2`, preview every instance `unchanged` with zero windows, publish nothing on reopen and leave layout 10. Golden test pins the candidate's `deploy-2` digest `bd282ead…`. Null bounds encode as omitted bounds. |
| 2 · Persist the interval | Done | step 1–2 commit | Layout stays 10 for unbounded plans. Admission moves it to 11 before the driver applies the request. Bounds survive reopening, plan history across three epochs and backup. A publication without admission upgrades too. A layout 11 catalog without its columns is refused. 0.5.0a4 reopens a store the new build has used unbounded and refuses it once bounded (`layout 11; this build reads layout 10 only`). PostgreSQL refuses bounded plans at admission and preview. Rust suite: 391 passed, 4 ignored. |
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

**Known limitations.** PostgreSQL stores refuse bounds (layout 9 has no columns for them). Once a DuckDB store admits a bounded plan it is layout 11 and cannot be reopened by 0.5.0a4, even after its bounds are removed. Bounds are absolute; relative expressions are deferred. The Acquirium pin still names `escapement-db==0.5.0a4`; the tests installed a wheel built from this branch over it, and a release must publish a new version and update the pin.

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

- [ ] **Acquirium** — Test B1c–f with two transforms in one file, a transitive helper edit, formatting changes and dynamic lookup. Verify wrapper reuse across restart and late correction.
- [ ] **Escapement** — Extend preview and its Python bindings. Test simultaneous direct reasons and upstream effects, disjoint calculation ranges, activity retractions and conditional propagation. Check that preview runs no calculations and writes nothing.
- [ ] **Acquirium** — Compare against the preview base epoch. Verify the B2a display separates direct and potential work and explains changed dependencies. Check preview against actual deployment on the same inputs.
- [ ] **Acquirium** — Exercise both watch commands across successive snapshots, including a blocked instance, a failure and a frontier reset. Check Ctrl+C leaves the build running and existing one-shot commands still work.

## C · Stream lifecycle

### C1 · What should deleting a source do?

**Decision** — One Acquirium delete operation removes the source stream from the knowledge graph and retires its active Escapement identity. After completion, current queries and the catalog contain no stream or readings under that identity. Recreating the same name starts empty with a fresh engine ID.

Acquirium removes the registration, stream metadata, external reference links and any generated point used only by that stream. Preserve independently modeled plant properties and other streams attached to them. Escapement should reuse the existing retirement and reclamation mechanisms. The proposed retention policy keeps prior snapshots readable until ordinary expiry.

### C2 · What happens to dependent sensors?

**Decision** — Acquirium previews deletion and uses ordinary graph reconciliation to recompile bindings with the stream removed. Keep transform declarations. Collections with remaining inputs recalculate, missing required inputs leave the instance waiting and scopes that disappear lose their outputs. Escapement retires the source only once the resulting plan has no bindings to it. Test downstream retractions, continued operation of unrelated sensors and automatic rebinding on re-registration.

### C3 · Concurrent writes and re-registration

**Decision** — Process admitted writes before retirement. Acquirium rejects new writes and registrations for that stream during deletion. After completion, ordinary writes fail the existing registration check until a client or driver registers the stream again. A driver restart can therefore recreate the stream under a fresh identity. Preview should identify a configured driver that may recreate the stream when known.

[Engine.write](../api.md#enginewrite) creates a source on first use. Test the race between Acquirium validating registration and submitting a write. Retrying the original deletion must return its original result and leave any new owner intact.

### C4 · Recovery after interruption

**Decision** — Acquirium records the pending deletion and original stream identity durably before the first destructive step. On restart, restore the affected stream's write and registration block before accepting traffic. Check existing receipts and the published plan, then resume unfinished graph cleanup, reconciliation and retirement. Release the name once graph removal and retirement are confirmed. Let downstream repairs continue under ordinary freshness reporting.

Verify restart between steps, lost acknowledgements and a retry after name reuse. Check how long the original result remains retrievable given the engine's finite request history.

Keep the same-name restart check from 4.1 as a regression case. Consider exposing logical and physical storage usage.

## D · Explicit recomputation

### D1 · What does a requested date range select?

**Decision** — Accept multiple half-open anchor ranges per request. Merge overlapping and touching ranges with `IntervalSet`, preserve gaps and intersect the result with each selected healthy instance's active interval. Omit `ranges` to request the entire eligible history. Mark the selected windows dirty even when their inputs are unchanged.

Use the installed definition, normal input context and previous state. Preserve the instance bounds. Propagate actual differences normally, including sequential effects beyond the requested end. Keep speculative execution without publication in the read-only trial work.

### D2 · What if the plan changes during recomputation?

**Decision** — The active plan takes precedence. Continue requested work for unchanged instances. A redefinition supersedes pending work for that instance with its normal rebuild. Removal ends that instance's work. Report superseded work separately from successful completion. Never transfer an old request to a new owner that reuses the name.

### Durable repair checks

The [build path](../../crates/escapement/src/repair/instance.rs) can skip independent windows when their inputs and definition are unchanged. A frontier alone loses which disjoint ranges were forced. Reuse the request log and receipts. Verify that unfinished ranges survive pass limits and restart, completed work stays complete, and concurrent corrections still propagate. Include a two-range case with an untouched gap and a restart after the first range.

## Code identity and historical correctness

**Decision · 2.4** — Reject manual version equivalence. Keep automatic calculation identity and rebuild affected instances when their definition changes. A version label or deployment-time assertion cannot bypass that check.

A late correction should give the same result as rebuilding from the current plan and source readings. Even a change in summation order or null handling can break that guarantee. If old results survive an implementation change, two windows with identical inputs could produce different values solely because one was repaired later.

Acquirium should narrow fingerprints to exclude unrelated edits while retaining dependencies. A future read-only comparison could run both implementations on the same sample and show changed outputs. Agreement on a sample gives developers feedback while normal invalidation still applies at deployment.

## E · Resource isolation and iteration speed

### E1 · Which resource controls should Acquirium expose?

**Decision** — Use Acquirium's existing server configuration to expose the engine controls. Preserve current defaults. In Acquirium 0.4.3b4, `Server/manager.py` passes `engine_workers` as `workers` to `Core`, which forwards settings to [Engine.open](../api.md#engineopen).

| Setting | Current behavior | Proposed Acquirium behavior |
|---|---|---|
| `engine_workers` | Defaults to 2 live Python workers. A separate build pool inherits this count. | Keep the setting and document both pools. |
| `build_workers` | Escapement accepts a positive count. Acquirium omits it. | Forward an optional override so a laptop can run two live workers and one build worker. |
| `pass_rows` | Escapement budgets about 500,000 rows read per live or build pass, including inputs and stored outputs read for comparison. Acquirium omits it. | Proposed Acquirium name: `evaluation_row_budget`. Forward to Escapement as `pass_rows` for compatibility. |
| `memory_limit` | Acquirium already forwards the DuckDB buffer manager limit. | Document its scope. Python workers and other allocations consume additional memory. |

Up to two [build passes](../execution.md#build-passes) can run concurrently. They share the build worker pool and each has its own approximate row budget. A single large window, output differences and Python allocations can exceed what a user might infer from the budget. Reducing build workers limits concurrent Python calculations while both passes can still hold data.

### E2 · What needs new behavior?

| Request | Recommendation |
|---|---|
| Pause and resume | Defer until measured contention warrants a runtime control. Builds also handle overflow from live work. Pausing all builds can leave current sensors behind. |
| Prioritize one instance | Keep the [existing ordering](../../crates/escapement/src/repair/build.rs) by direct reader count, then dependency depth, then ID. Try a single scope in the sample workflow before adding scheduling overrides. |
| Per-window resource estimates | Preview currently estimates per-instance totals. Keep these and label their scope. Averages can hide a dense window. Defer additional scans for peak estimates. |
| Sequential repair warnings | Acquirium can flag sequential transforms in preview and show the earliest affected anchor from B2. Explain that later windows may need repair until the state converges. |

**Verification proposal** — On the same workshop laptop and dataset, compare the default two live and two build workers with two live and one build worker, holding `pass_rows` fixed. During a historical rebuild, measure live write and derived freshness latency, peak process-tree memory, time to first usable result and total build time. Vary only `pass_rows` in a second trial if memory remains a concern. Also time the first query, reload and same-name reuse.

## F · Read-only calculation trials

**Goal** — Let an analyst execute proposed transform code against real readings and inspect the actual output before deployment. Keep `client.preview(...)` and `reload --dry-run` as cost and binding checks that never execute user code.

**Decision** — Support both server readings and locally supplied DataFrames. Local simulation must work offline without starting a server, resolving a graph or registering streams.

**Proposed API** — Use two entry points into one local calculation path for an independent transform and one scope.

- `client.simulate(transform, scope=..., start=..., end=...)` resolves bindings and reads the required context from one server snapshot. Use that snapshot for any comparison with stored results.
- `aq.simulate(transform, inputs={"temperature": frame}, start=..., end=...)` takes one DataFrame per declared input label. The caller supplies readings in the calculation's expected units, including any look-back and look-ahead. Validate required labels and columns locally. Apply the time bounds to output anchors so earlier training data remains available.

### F1 · Local input frames

**Decision** — Accept pandas or Polars independently for each input. Follow Acquirium's existing `pl.from_pandas` convention in `ExperimentValues.py` and convert each pandas frame once before windowing. Keep Polars throughout calculation and output. Verify that pandas, Polars and mixed inputs give the same timestamps and values.

**Agreed defaults** — Ordinary inputs need timestamps and either `value` or `text`. Use an explicit `time` column when present. Otherwise, for pandas frames with a `DatetimeIndex`, copy the index into `time` before conversion. Fill the missing value column with typed nulls and default a missing `stream` to the input label. Preserve explicit stream identities.

Test named and unnamed pandas datetime indexes, a `time` column that differs from the index, and rejection when neither timestamp source is present.

Reuse Acquirium's `functions.calculation` adapter for both paths. Return Polars frames keyed by output port. Check that equivalent local and server inputs produce identical results, including the first window's training context. Exercise the local path with network access disabled.

Verify that a trial produces the same timestamps and values as deployment on a fixture with unit conversion and a boundary-crossing look-back. Check that success and failure leave the server plan, graph and readings untouched and trigger no downstream work. Local user code can have its own side effects. Defer sequential trials until the initial state policy is explicit.

## Follow-up decisions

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
