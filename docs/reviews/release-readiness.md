# Coordinated release readiness

Originally reviewed 18 December 2026 against the [original feedback](2026-12-16-acquirium-feedback.md), [A–F decisions](escapement-plan.md) and both implementations. Section G (beta usability and diagnostics) was implemented afterwards on the same day; its results are in the [G10 record](escapement-plan.md#g10--implementation-record) and the rows marked G below.

## Section J recommendation · 21 December 2026

**Prepare Escapement 0.5.0b2 and a private Acquirium 0.4.3b6 candidate.**
Keep distribution and site approval gated. The [stabilization record](escapement-plan.md#section-j-stabilization--21-december-2026)
identifies the Linux artifacts, archived failures, release checks and
workloads. The final service-backed suite passed 2,140 cases and skipped
only two conversion fixtures. The complete supported engine suite passed
separately from compilation and stress. Run timing fixtures in isolation.
Keep the experimental PostgreSQL time-series catalog limitation visible.

Acquirium currently pins `escapement-db==0.5.0b1`. The index build lacks
the integration APIs. Verify wheel hashes even when version strings match.
Before distributing, apply the checklist below to the newly versioned and
pinned artifacts. Repeat clean installation, compatibility, restore,
platform CI and workshop checks. Confirm client, server and workers use
the same pair. Local evidence only covers the identified artifacts.

The next controlled rehearsal should measure live acknowledgments and
derived visibility under broad repairs, repeated plan changes, long worker
runs, status polling and realistic correction rates. Measure tail latency,
memory headroom and spill I/O over time, including separate worker RSS,
full activity notes and selected stream extents. Test shutdown, recovery,
retention, restored values and fenced rollback. Keep heavy archive queries
out of routine monitoring. No change to the H4 replay and H5 approval gates.

## Historical recommendation · 18 December 2026

**Recommendation — stage a paired beta after packaging, and keep public distribution on hold.** The bounded analyst workflow works on disposable data. A normal Acquirium install still resolves the published Escapement 0.5.0a4, which lacks the required APIs and uses layout 10. The locally built wheel has the same version string and uses layout 11. Mixing them invalidates the test evidence. Give workshop participants isolated writable servers. There is no per-user deployment boundary. Full-scale Eichler cutover is a separate decision.

## Final Section G review

On 19 December the [G11 review](escapement-plan.md#g11--final-stabilization-review) closed all three correctness findings on the local pair. Escapement `c512e6a` passed release verification and stress testing. Acquirium `c4a76bc2` passed 2,060 standard and 2,105 service-backed tests against that wheel. The two extended skips depend on absent model fixtures. Follow-up `1c484664` strengthened raw sample checks only. All three affected cases passed. The earlier hashes and results below describe their original builds.

The pair is ready for version and distribution decisions. Keep the experimental PostgreSQL time-series snapshot limitation separate from the verified PostgreSQL experiment ledger. Packaging, clean installation, migration rehearsal and site approval remain open.

## Baseline and reproduction

The root was on `main` at `d8f735b` with an existing untracked `.claude/`. Its only tracked delta to `transform/simulation` at `b278080` was the F5 work-plan record. Local main fast-forwarded to that commit. The existing temporal-control worktree switched to `release/stabilization`. The engine suite used `7114d46` (test-only change from the wheel source at `b278080`). Acquirium stayed on `escapement-integration`, starting at `58c4e1d7` and ending at `49cd14c4` (artifacts from `681ed6d7`, followed only by the documentation navigation fix). No published version or pin changed.

Linux x86-64, 16 logical CPUs available, 93 GiB host memory, Rust and Cargo 1.100.0, uv 0.13.0, CPython 3.12.14, pytest 9.1.1. Acquirium 0.4.3b4+migration.2, local escapement-db 0.5.0a4, DuckDB 2.0.0, Polars 1.44.2, PyArrow 23.0.1, NumPy 2.5.3, pandas 2.3.3, FastAPI 0.141.1, PyOxigraph 0.5.11. The optional service run also used cloudpickle 3.1.3. Other dependencies follow the two checked-in locks. These SHA-256 values identify the actual local artifacts and do not predict the hashes of future builds.

| Artifact | SHA-256 |
|---|---|
| Linux cp311-abi3 Escapement wheel | `2c61d4a442a386eb4781c865212f306e69c8d6db06e3b52e8da36530c645094b` |
| Acquirium Python wheel | `0de8a81a1f3a38cb2a97410ee1ba4417d9f985cd57aa8167c679170398e598e9` |
| Acquirium source archive | `4b7bda1582e12809751cf90e12aaa453ddeef8320fbeaa61aa4170fa007b9f91` |

Run in Bash from the Escapement root. Keep the override in its own environment. A later dependency sync can silently replace the engine with the published build.

```bash
set -eu
E="$PWD/.claude/worktrees/temporal-control"
A="$PWD/.claude/worktrees/acquirium-temporal"
D="$(mktemp -d)"
export POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
cd "$E"
uv build --wheel crates/python -o "$D"
wheel=$(echo "$D"/escapement_db-*.whl)
make check
make verify
cargo check --locked -p escapement --features postgres
cargo clippy --workspace --all-targets --locked -- -D warnings
make release-check WHEEL="$wheel"
cargo test --locked --release -p escapement --features bench,replay-rebuild \
  --test escapement -- --ignored --nocapture --test-threads=1 preview_of_a_large_plan recompute_stress
cd "$A"
UV_PROJECT_ENVIRONMENT="$D/env" uv sync --locked --all-groups --extra mqtt --extra pyomo
uv pip install --python "$D/env" --no-deps --reinstall "$wheel"
# For the service-backed run also set ACQUIRIUM_TEST_PG_DSN and
# ACQUIRIUM_TEST_MQTT to private disposable services.
uv pip install --python "$D/env" --no-deps cloudpickle==3.1.3
"$D/env/bin/python" -m pytest -ra --tb=short
"$D/env/bin/python" -m benchmarks.simulation
UV_PROJECT_ENVIRONMENT="$D/docenv" make docs
uv build -o "$D/dist"
UV_PROJECT_ENVIRONMENT="$D/clean" uv sync --locked --no-dev --no-install-project --no-install-package escapement-db
uv pip install --python "$D/clean" --no-deps "$D"/dist/*.whl "$wheel"
uv pip check --python "$D/clean"
"$D/clean/bin/python" -I tests/smoke_test.py
(cd examples/building_pca && "$D/clean/bin/python" run.py && "$D/clean/bin/python" workshop.py)
```

For the migration checks, archive Acquirium `2fd4e651` into a temporary directory with `src/acquirium`, `tests/{epoch_helpers,transform_helpers,transform_calculations}.py`, `pyproject.toml`, `uv.lock`, README, license and changelog. Run `uv sync --locked --python 3.12 --extra mqtt` there with a separate environment. Put the archive root on its site-packages path via a .pth file for the isolated child. That lock selects Escapement 0.4.5. Set `LEGACY_PYTHON` to that interpreter and run `make release-compat WHEEL="$wheel" ACQUIRIUM="$A"` in Escapement. All stores used for this review were temporary.

## Independent findings and fixes

Each row describes an observed failure before the change. Acquirium test paths are under `tests/`. The engine test path is under `crates/escapement/tests/`.

| Severity and reproduction | Required behavior and change | Evidence |
|---|---|---|
| High, stale results. Assign a list to an alias, mutate it with `+=` and derive a scale from the original. Changing 2 to 3 invalidated no calculation. | B1 requires tracking load-time effects. Treat an augmented name target as reading its prior object when tracking aliases. Only Hourly now changes. | `6daffc8d`, `unit/test_fingerprint.py::test_in_place_update_through_load_time_alias`, 42 fingerprint tests passed. |
| Critical, wrong deletion. Confirm a populated stream with an idle stream's preview on the same graph. The missing engine ID acted as a wildcard. | C2c requires the previewed target. Include the URI in the confirmation and still allow the same registration to acquire its first reading. | `dc10be49`, `unit/test_stream_deletion.py::test_confirmation_of_idle_stream_does_not_authorize_another_stream`. The other stream keeps 99. |
| Critical, retry deletes new data. Delete with ID A, repeat with B, undelete, write 99, restart, retry B. B retired the replacement. | C4b binds every acknowledged retry to its original identity. Persist additional IDs before replying or continuing a failed step. The ledger migration adds `stream_deletion_aliases` and recreate clears it. | `dc10be49`, same module, `test_second_delete_request_cannot_retire_replacement_after_restart`. Retry returns the old undeleted record. Keep the returned canonical ID for undelete. |
| Medium, misleading estimates. Install a replacement between selection and recompute estimation, or add a reader just before deletion preview compiles. A new estimate could carry an old plan token. | C2c and D2b require one plan for target and cost. Check adopted state and graph revision after estimation. Deletion retries and recompute surfaces a revision conflict. | `a0e3935a`, forced interleavings in `unit/test_recompute.py` and `unit/test_stream_deletion.py`. Both failed before the fix. 47 surrounding tests passed. |
| High, blocked source. Install a failed reader with an explicit Stream handle and delete its source. The SPARQL BIND still matched without graph triples. Retirement failed after plan submission because the input remained bound. | C2 requires reconciliation for every input. The compiler excludes suspended references before readiness and stages the target in deletion preview. It also recompiles when deletion finds no graph change. | `ff022c3c`, `unit/test_simulation.py::test_compare_failed_baseline_then_retire_its_input`. Failure warns without admission, the input waits through reinstall and trial, then sees only 42 after re-registration. |
| High, retry safety. An explicit empty string as the deletion ID generated a new UUID for each call. Retrying after recreation could target new history. Undelete had the same substitution. | Generate only when omitted. Server validation rejects empty keys with 422 before either operation. | `681ed6d7`, `test_empty_request_id_cannot_become_a_fresh_lifecycle_operation` initially deleted the stream without raising. It now checks both refusals and unchanged state. |
| Test configuration, optional SQL backend. With a PostgreSQL DSN the restart test failed before initialization because it passed a URL as the engine path. Three documentation pages also described the old configuration. | Python uses a directory for readings. Select PostgreSQL with `experiments_path`. Correct the fixture and pages. | `e760f3bd`, 37 passed and one failed in the first subset. All 46 PostgreSQL and MQTT cases passed on isolated services after the fix. |
| Test synchronization, Rust. In a full run the retention test saw Pending for t/a when v/c reached anchor 100. The original passed 25 isolated retries. | Two independent build passes can finish in either order. Wait for t/a's state while holding v/c and retain all count, prune, retry and recovery checks. | `7114d46`, `engine/recompute.rs::retention_keeps_a_request_whole_while_work_remains`, full suite and eight further passes. |

### The three pre-existing Acquirium failures

- **Sine driver, timing and invalid epoch assumption.** Reproduced a last positive sample missing from the derived series at the same epoch. A published source epoch can lead evaluation. The fixture emits two complete cycles and waits for their accepted sequence with builds before comparing every row at one epoch. It retains the waveform, threshold, request-count and startup checks. See `318297cb`, `integration/test_native_runtime.py`.
- **DuckDB experiment ledger, invalid test assumption.** Reproduced applied sequence 3 versus expected 1. The worker blocks derived evaluation while the source publisher continues. Wait for the source-only receipt, verify a later sample was accepted and both ledger calls returned before evaluation reached that source, then check both stored streams at the recorded epoch and the scalar's absent epoch. See `f444f9b7`, `test_experiment_ledger_transactions.py`.
- **Managed legacy store, test isolation.** Passed alone. Running `test_server_reads_return_saved_metadata` first produced the different-session error before path validation. Use the existing `separate_server` fixture and keep the exact untouched-directory assertion. The ordered pair passed. See `79efe133`, `unit/test_manager_experiment_reset.py`.

All three passed together six consecutive times. The optional PostgreSQL ledger parameter was unconfigured during those repetitions and passed in a separate service-backed run. These cases required no production timing changes.

## Verification by section

| Section | What was exercised | Residual boundary |
|---|---|---|
| A. Temporal control | Rust `engine/temporal.rs` and `engine/impact.rs`, interval and repair laws, Acquirium per-scope tests and the PCA trial. Moving [150,250) to [100,200) across process exits before and after build commits agrees with fresh independent and sequential builds. Narrowing retracts, widening reads context. | Eligibility uses anchors. Whole buckets and earlier input context can cross bounds. Sequential state starts at the first eligible window. Replacement outputs cannot be bounded. |
| B. Identity and progress | Captured wrappers and versions, imported and transitive helpers, module order, side effects, redefinition versus unrelated edits, preview and worker agreement. See `test_capture`, `test_fingerprint`, `test_transform_identity`, `test_cli_watch` and workshop. | Syntax tracking cannot establish equivalence or detect arbitrary external file changes. Restart processes configured code again. Progress describes current work, without a completion percentage. |
| C. Lifecycle | Rust `engine/retirement/sources.rs` checks writer ordering, old receipts, identity reuse, retained reads, reclamation and interrupted retirement. Acquirium injects failures around graph, plan and retirement and exercises polling, event, file, mixed retries, paused and failed readers. | Deletion is multi-step. A failed step blocks writes pending recovery. Historical snapshots and backups can retain data. No guarantee of immediate physical erasure. |
| D. Recompute | Rust `engine/recompute.rs` covers disjoint and overlapping requests, corrections, changes to bounds and plans, carry, downstream equality, retention and crashes. Acquirium tests selection and replacement checks. `1b47bb3d` deletes one of two paused scopes, recreates it and corrects the other. Old scope superseded with zero windows, other scope completed three. | Completion is for requested results. Downstream freshness is separate. Pruning can eventually remove a completed receipt. |
| E. Resource controls | Pause during build, pending install, correction, resume, removal and restart, held readers, worker inheritance, invalid settings, memory parsing, preview range merging and stress runs. | Graceful pause drains work. Per-pass rows are a target and can be exceeded by a single window or fan-out. DuckDB's limit excludes Python, Polars and other process memory. |
| F. Simulation | Offline, HTTP and deployed paths, sparse grids and missing ports, text and numeric data, exact reductions across pages, concurrent corrections and graph edits, failed, paused and building baselines, traceback and stream closure. The new seeded test checks 600 combinations against direct membership over 4,351 windows, including negative origins, overlapping ranges and page boundaries. | Single independent scope. Trials call scalar `calculate`. A worker can call `calculate_batch` on independent fixed buckets. The supplied adapters have equivalence tests. A user's divergent implementation can still yield different results. Returned frames accumulate locally. Arbitrary user Python can have its own side effects. |
| G. Beta usability and diagnostics | Declaration moves, duplicates, the one-time flag, startup with actors stopped and checkpoints kept, reload diagnostics in CLI text, JSON and log; version header, once-per-session warning, offline `--version`, `doctor` with layout 11 from a real server, general and targeted reports with scrubbed error text; unit corrections of unused and recorded variables and streams, a shared property, a clear without resurrection, a first-write race for each, downstream recalculation, restart, and driver re-registration that keeps collecting. Acquirium `b33b7b7f`: 2,051 passed, 47 skipped; both PCA scripts pass. Escapement `d396d39`: wheel SHA-256 `b7f0c89b…94d5`, release smoke test on CPython 3.11–3.14. See [G10](escapement-plan.md#g10--implementation-record). | Only the latest correction is recorded. A running driver flags a conflict at its next registration. G11 made the graph update atomic and verified reconciliation on retry and restart. This candidate and published 0.5.0a4 share a version string; `doctor` tells them apart by layout. |

### Verification ledger

- **Escapement.** `make check` passed release metadata, three bundle tests and the policy/Parquet tests. `make verify` passed formatting, all-feature Clippy, 75 Rust unit tests, 455 in the main integration binary with six ignored, one Parquet and four policy tests, 38 Python tests and the tanks example. Default Clippy and the PostgreSQL feature check passed separately. The E4 record reports 456 in its release count. This run reports each target separately. No test was removed. Python wheel checks passed in clean 3.11, 3.12, 3.13 and 3.14 environments.
- **Acquirium.** The final full suite with local PostgreSQL 16 for the ledger, Mosquitto 2.0.18 on loopback and cloudpickle 3.1.3 passed **2,062 with two skips and 334 warnings in 39 min 03 s**. No failures. `tests/test_unit_conversion.py` skipped line 222 because the model had no eligible unitless alias and line 274 because no alias matched the expected MilliL-PER-MIN entry. These remain coverage gaps. Use explicit fixtures for both in a follow-up. Warnings include NumPy timedelta deprecations. The preceding standard run without those optional dependencies and before the empty-ID test passed 2,015 with 48 skips in 41 min 31 s. F5 at `58c4e1d7` recorded 2,004 passes, 48 skips and three failures. The final run includes nine added tests, the three repaired tests and 46 previously skipped cases.
- **Migration.** Both current-directory rehearsals passed, as did the separate layout 8 copy and rollback rehearsal. The consumer check at `a0e3935a` passed 1,743 tests including rehearsals. Its minimal environment lacked cloudpickle and skipped one test. In a separate temporary variant of `tests/rehearse_layout8.py`, the child used archived Acquirium `8bfc98ad` with its published 0.5.0a4 pin and its own built-receipt wait in `_seed`. Checked `escapement/catalog.duckdb` for layout 10 before opening the source. The parent used the current `acquirium.migration.migrate_readings`. Dry run, lost acknowledgment, restart and copy of 20,035 readings over three streams, rebuild, backup and fenced five-operation rollback passed (legacy sequences 10–15, destination 8–13). This exercises a genuine old layout on synthetic data. No production-store restore was attempted.
- **Artifacts.** A fresh environment with the two wheels passed `uv pip check` (94 packages), the 14-export smoke check and both PCA scripts. Reinstalling Acquirium from the freshly built source archive passed the same smoke check. The Jupyter Book build initially warned about an unlisted rehearsal. After `49cd14c4` it built without warnings. Notebook execution is disabled in the book build.
- **Optional probes.** Two additional release tests passed for Linux file fault recovery and a spill-limit failure and retry with four million rows and 2.5 million corrections. Use the same ignored-test command above with `recover_file_errors oversized_sealed_correction_retries_after_spill_limit` and isolated scratch. The slow-reader timing and 14.5-million-reading Benicia fixture were not run. TimescaleDB and non-Linux platforms were not exercised.

### Experimental PostgreSQL exception

`make test-postgres` with embedded PostgreSQL 18.7.0 passed 75 unit tests, then reported **520 passed, 1 failed, 15 ignored** in the main integration binary. Reproduced independently with `cargo test --locked --release -p escapement --all-features --test escapement -- engine::queries::backends_agree --exact`. The deterministic history queries a snapshot with applied sequence zero after activation. PostgreSQL describes five sources and five derived streams. Memory and DuckDB report none. This is an additional active failing law beyond the nine already ignored PostgreSQL cases noted in A6. No test was weakened or newly ignored.

Under `crates/escapement`, the shared catalog publishes PostgreSQL names with creation epoch zero (`src/store/current.rs`, `Streams::add`). Reopening also initializes every name at zero (`src/store/pg.rs`, `Streams::new`). Layout 9 has no lifetime columns, as described in [the model](../model.md#stream-identity). This affects historical catalog visibility in the experimental backend. It blocks a claim of PostgreSQL parity. It does not affect the DuckDB wheel or the separate Acquirium PostgreSQL ledger. Keep PostgreSQL experimental for this release. For backend expansion, persist creation epochs and use the same epoch-aware catalog for load and publication, or explicitly choose a different catalog contract. Changing only the cache would make results differ after restart. A storage change requires separate review under the agreed deferral.

### Cost and scale

The opt-in `preview_of_a_large_plan` used the in-memory backend, 2,000 scopes, four stages and a million source readings. Redefining the first stage took 460 ms for the estimate, with 1 million direct and 3 million potential windows, 2,318 KiB JSON. Rebinding disjoint spans took 897 ms with 100,000 direct and 300,000 potential ranges, 6,775 KiB JSON. Rendering and network cost are additional.

The Linux `recompute_stress` harness recomputed one week midway through two years of hourly readings with the Rust reference executor. All twelve combinations completed and matched fresh calculations. The last three columns measure unrelated writes through live evaluation, including publication, with a 25 ms interval after each result. Peak growth includes those writes. The marker waits for builds after the requested instance is complete. Small sample counts and concurrent jobs limit timing comparisons.

| Reader shape | Pass target | Max rows charged | Max rows sent | Request ms | Through marker ms | RSS growth MiB | Median ms | Max ms | Samples |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fan-out | 2000 | 15456 | 8568 | 15678 | 15897 | 81.9 | 150 | 315 | 88 |
| fan-out | 20000 | 10248 | 8568 | 886 | 1175 | 14.7 | 258 | 305 | 5 |
| fan-out | 500000 | 10248 | 8568 | 550 | 731 | 24.8 | 201 | 230 | 4 |
| rolling | 2000 | 2832 | 640416 | 12604 | 12844 | 19.0 | 155 | 277 | 70 |
| rolling | 20000 | 2832 | 640416 | 12424 | 12648 | 18.5 | 183 | 439 | 57 |
| rolling | 500000 | 2832 | 3936 | 574 | 810 | 24.3 | 236 | 272 | 4 |
| sequential | 2000 | 13395 | 1800 | 160356 | 1264340 | 100.8 | 210 | 1210 | 4575 |
| sequential | 20000 | 47064 | 8928 | 91447 | 91713 | 44.7 | 188 | 299 | 427 |
| sequential | 500000 | 44739 | 8928 | 3848 | 4219 | 24.3 | 172 | 327 | 20 |
| levels | 2000 | 23520 | 12264 | 22563 | 22814 | 80.0 | 144 | 295 | 134 |
| levels | 20000 | 15456 | 12264 | 780 | 999 | 27.1 | 174 | 254 | 5 |
| levels | 500000 | 15456 | 12264 | 678 | 1046 | 23.2 | 172 | 299 | 5 |

The largest charges match the corresponding D4 results. At 2,000 rows the 50 readers charged 15,456, the two levels of eight charged 23,520 and overlapping rolling windows sent 640,416 input rows despite charging 2,832. The sequential run limited a pass to 1,800 input rows but needed ten build passes. Its requested result took 160 s versus D4's 131 s. The marker took 1,264 s from submission and unrelated evaluation reached 1.21 s, above the earlier reported 310 ms maximum. Other suites overlapped. There is no unloaded control to isolate the cause. At the default 500,000 target the same sequential request and marker finished in 3.85 and 4.22 s. Start at the default for the workshop and inspect downstream progress separately. Recheck latency under isolated load before choosing a smaller site budget. A lower target can increase work and cannot enforce a memory ceiling.

## Workshop acceptance

Run `examples/building_pca/workshop.py` as above. The script asserts each transition and exits on failure. The clean-wheel run used a disposable exact-only server, one live worker, one build worker, four 15-minute channels across 2024–25 and a separate two-channel polling driver. A second server process reopened the same temporary directory. Other tests were running on this host. These figures are observations from a single run, without a throughput guarantee.

| Steps | Observations |
|---|---|
| 1–5 | Registered and loaded 280,704 observations in 10.64 s before deployment. Local DataFrame trial 0.186 s. Scope discovery found HQ. Stored trial 0.505 s. For 24 hourly anchors on October 1, 2025, each with 30 days of context, exactly 11,892 input rows crossed the wire. Scores at 11, 12 and 13 UTC were 0.021732, 0.296125 and 1.569833. |
| 6–8 | Preview matched 24 score windows and 11,892 rows. First nonempty deployed read 2.298 s from reload. Sampled build progress reached 24 then 48 windows including the reader. All score timestamps and values agreed exactly. The separate example estimated 18,240 windows without bounds. |
| 9–13 | Replaced the noon reading. Earlier scores stayed fixed and the downstream double followed the new values. Unused edit previewed zero work and kept the version. Scaling helper edit previewed 24 windows, changed the version and doubled all scores. Original proposal versus deployed comparison agreed exactly with that factor. |
| 14–17 | Two disjoint ranges completed five windows. A paused correction held the score and reader until resume. A deliberate sibling exception left scoring responsive to the next correction. Removing the set left an empty output and all power readings. Same-name reinstall reproduced the scores. |
| 18–20 | Deleting the left channel left the right reporting. Undelete produced only later timestamps. A pause, correction and new recomputation survived restart. Resume finished five windows and the reader caught up. The earlier completed request's statistics stayed identical. |

Total 94.63 s including startup and restart through final checks. Peak RSS was 213.3 MiB client and 851.0 MiB server (larger server process peak, excluding driver and worker children). One unrelated write admitted after sampling an active build took 30.3 ms. Four correction acknowledgments took 21.9–53.0 ms before waiting for evaluation. An earlier installed pair at `ecf3a724` took 83.32 s. The earlier editable run took 111.28 s, with 0.213 s offline and 0.669 s stored. The harness gained additional progress and admission checks between runs. None of the runs models six years or 1.6 billion readings.

### Additional simulation measurements

The existing five-minute `benchmarks.simulation` agreed byte for byte across the available paths in all 12 measurements. Growing the archive from 70,272 to 842,112 observations left the day trial at 35,668 rows, one page and 24 outputs. Stored trial times were 1.407 and 1.205 s respectively. These reproduce F5's counts. One October trial with 744 outputs used 25,715,616 logical input rows and transferred only 70,228. Two disjoint weeks transferred 58,708 rows for 336 outputs. Spreading 744 anchors across 601 days transferred 726,868 rows over 16 pages with 90,860 at peak in live page indexes. Monthly and spread peaks were 233.4 and 229.4 MiB for the HTTP client, 217.7 and 412.6 MiB offline. The HTTP process started near 174 MiB here versus 131 MiB in F5. Compare row counts and retention separately from absolute RSS. The spread case lacked a complete deployed baseline and compares only the two simulation paths.

## Feedback reconciliation

Of 32 items, seven are complete and verified, twelve complete with limitations, six have small pre-release recommendations, five are deferred, one is intentionally unsupported and one blocks distribution. These dispositions apply to the local pair.

A denotes Acquirium, E denotes Escapement. Effort estimates are engineering days for the recommended next action, excluding external approvals and hardware. A dash means no scheduled work. Test names refer to the suites above. A code inspection or policy decision is identified explicitly where it is the only evidence.

| Original feedback ID | User problem | Responsible repository | Current implementation | Verification evidence | Remaining limitations and recommendation | Recommended disposition | Estimated effort |
|---|---|---|---|---|---|---|---|
| 1.1 | Train on a month and score daily | Both | Rolling lookback and independent step | Temporal laws and PCA month with hourly step | Set step to 1d for daily scoring. Enforce minimum history and exclude the target from fitting in user code. | Complete with documented limitations | — |
| 1.2 | Break long histories into batches | Both | Window grouping, paged reads and pass budgets | Stress and preview measurements above | Budget for one complete window and downstream expansion. | Complete with documented limitations | — |
| 1.3 | Train once, reuse for inference | A | Actor checkpoints can retain state. PCA fits per anchor. | Actor deployment tests and PCA code inspection | Define artifact identity and retraining before adding a frozen model example. | Defer to a subsequent release | 4–8 |
| 1.4 | Start recently with earlier context | Both | Inclusive start and exclusive end on anchors | Temporal recovery tests and 24-window deployment | Earlier input remains readable as intended. | Complete and verified | — |
| 1.5 | Recompute selected dates | Both | Persisted, scoped ranges with preview and receipts | Recompute tests and five-window restart | Include carry and possible downstream work when planning. | Complete and verified | — |
| 2.1 | Edit one of several sensors independently | A | Per-calculation dependency fingerprint | Workshop edits and fingerprint suite | Opaque module effects can conservatively invalidate. | Complete with documented limitations | — |
| 2.2 | Track imported helpers | A | Recursive local capture and distribution versions | Capture suite and alias regression | Keep external artifacts immutable and versioned. | Complete with documented limitations | — |
| 2.3 | Keep installed code stable after edits | Both | Captured module bytes by digest | Identity and capture tests | A restart can reload the configured set. | Complete and verified | — |
| 2.4 | Override rebuild after optimization | Both | Automatic invalidation only | Agreed decision and helper-edit rebuild | Use sample comparison for confidence. No equivalence bypass. | Intentionally unsupported | — |
| 2.5 | Avoid rebuilding every reader | Both | Propagate actual changes | Recompute equality tests and edited PCA reader | Independent rebinding or code changes can still trigger work. | Complete and verified | — |
| 3.1 | Estimate deployment | Both | Dry run, direct and potential ranges, rows and scopes | Measured plans, workshop and concurrent preview tests | Estimates can age. They omit execution time and Python memory. | Complete with documented limitations | — |
| 3.2 | Inspect actual trial outputs independently | A | Local frames, scope discovery and stored simulation | Differential test, failed baseline and workshop | Independent scope only. Check batch parity separately. | Complete with documented limitations | — |
| 3.3 | Understand freshness and lag | Both | Per-instance versions, build state and holds | Progress and watch tests, workshop samples | Read per-instance status and wait for builds when necessary. | Complete and verified | — |
| 3.4 | Isolate calculation failures | Both | Failed branch holds its readers | Deliberate workshop exception while PCA updated | CPU and memory remain shared. | Complete with documented limitations | — |
| 3.5 | Prevent a bad declaration blocking others | A | Prior plan survives rejected proposed set | Semantic transform invalid-cycle regression | Include source path and retained plan in errors. Keep atomic reload. | Small improvement recommended before release | 1–2 |
| 4.1 | Reuse an output name | Both | Removal retires its identity | Same-name workshop reinstall and retirement tests | Remove or update readers together. | Complete and verified | — |
| 4.2 | Unregister a raw stream with data | Both | Preview, block, detach, retire, optional undelete | Driver isolation and identity regressions | Old snapshots and backups can survive. Undelete enables new writes only. | Complete with documented limitations | — |
| 4.3 | Clear erroneous stream units | A | Overlay deletion is source-specific | PSI probe below | Show the owning source and a safe correction recipe. Defer a general clear operation. | Small improvement recommended before release | 1 for guidance, 3–5 for API |
| 4.4 | Clear experiment units in place | A | Variable redeclaration checks metadata | HTTP 400 on empty study below | Separate unused edits from recorded history. | Defer to a subsequent release | 3–5 unused, 10+ recorded |
| 4.5 | Edit the graph without re-ingestion | Both | Source edits and binding reconciliation | Membership, removal and rebind tests | Changed membership can trigger expensive repair. Preview it. | Complete with documented limitations | — |
| 5.1 | Avoid collisions with colleagues | A | Duplicate names rejected in one set, shared replacements possible | Configuration loader inspection and same-name exercise | Prefix names, serialize writers and show replacement paths. | Small improvement recommended before release | 1–2 |
| 5.2 | Identify the deployer | A | Logical source, plan and digest available | Status and route inspection | Record a maintainer and revision in workshop instructions. Authenticated audit needs identity policy. | Small improvement recommended before release | 1 coordination, 5+ audit |
| 5.3 | Restrict access by reader or point | A | Proxy credentials and separate deployments possible | HTTP route inspection | Use isolated servers. Design cross-query authorization separately. | Defer to a subsequent release | 15+ |
| 6.1 | Explore an existing archive without copying it | Both | Local DataFrames avoid server import for trials | Offline workshop and stored comparison | Add a short guide from bounded DuckDB query to simulation. Direct table adoption remains deferred. | Small improvement recommended before release | 1 |
| 6.2 | See the benefit of canonical streams | Both | Cleaned views with ready fallback and raw access | Replacement fallback, failure and conversion tests | Show the served stage when investigating lag. | Complete and verified | — |
| 6.3 | Iterate at workshop speed | Both | Scope and time bounds, reusable history | Two measured workshop runs | Rehearse on participant hardware. No large-site guarantee. | Complete with documented limitations | 1 rehearsal |
| 6.4 | Use one consistent beta | Both | Local pair works. Published pin selects older engine. | Fresh installs and layout inspection | Assign new versions, pin the engine and distribute verified hashes together. | Release blocker | 2–4 |
| 6.5 | Get early actionable feedback | A | Reproducible failure and recovery exercise | Workshop steps 15–20 | Name the triage contact and publish a short report template. | Small improvement recommended before release | 0.5 |
| 7.1 | Recover hybrid storage after interruptions | E | Layout 11 catalog, spans and Parquet segments | Release recovery, policy and backup tests | Full site replay outstanding before cutover. | Complete with documented limitations | Site dependent |
| 7.2 | Use S3 or PostgreSQL for readings | E | Experimental Rust PostgreSQL. Directory required by Python. | Storage guard and Rust checks | Validate each new backend's crash and recovery semantics separately. | Defer to a subsequent release | 20+ per backend |
| 7.3 | Prevent dependency loops | Both | Cycle rejection and controlled sequential carry | Invalid-cycle tests and sequential repair | A valid correction may still propagate far forward. | Complete with documented limitations | — |
| 7.4 | React to graph changes and publish inferred facts | A | Membership callbacks and checkpointed reading outputs | Actor tests and API inspection | Use a state stream today. Define replay, ownership and loop rules for graph writes. | Defer to a subsequent release | 10+ |

### Decisions and practical mitigations

**Units (4.3–4.4).** *Resolved by Section G ([G10](escapement-plan.md#unit-corrections)): `correct_unit` and redeclaration with `relabel=True` correct or clear units without rewriting readings, and a driver's re-registration keeps the correction. The probe below records the behavior before it.* On a disposable server, register a numeric property with PSI as its registration unit. Register another with no unit and set PSI with `insert_metadata` on its stream. Write 42 to each. Calling `client.insert_metadata(stream, {"unit": None})` removed the overlay, including the raw metadata text. The registration's PSI URI and raw label survived. Re-registering a unit-bearing property also left a unit on the stream itself. Both samples remained 42. Distinguish the measurement's storage unit, the property's display unit and the annotation owner in diagnostics. Clear only facts owned by the chosen source, preview affected conversions and keep samples unchanged. Never delete the stream to repair a label.

Declare `study.output("pressure").scalar(unit="PSI")`, then declare it with `unit=None` before any observation. The server returned HTTP 400, already declared differently. Declaration normalization treats this as conflicting metadata. Prefer an explicit correction on an unused variable after checking references, preserving validation against a known input unit. For recorded observations, version the declaration or add a successor variable with provenance. Quietly relabeling historical values is unsafe. Confirm which kind of variable the researcher used before promising that remedy.

**Graph and collections (4.5).** Edit the specific source graph, keep registration identities stable and preview the revised bindings. Existing samples remain available. A collection shrinking from two members to one can cause direct work at its reader. In `src/acquirium/transforms.py`, `_rows` passes aliases and any otherwise missing unit through a direct output when there is exactly one upstream binding. The condition also applies to collections. The delete preview regression `test_preview_counts_what_readers_may_do` shows the reader becomes rebound and avoids counting that work twice. Declare output units explicitly today. Decide whether collection outputs should always have stable, explicitly declared metadata or continue inheriting the singleton context. Prefer stable metadata for collections while retaining canonical pass-through. Check aliases, conversion and rebind work on a 2→1→2 round trip before making that change.

**Sharing (3.5, 5.1–5.3).** *Section G refuses declaration takeovers between files and reports the first failing entry with what remains installed ([G10](escapement-plan.md#g10--implementation-record)); per-user boundaries remain open.* The loader rejects duplicate names in a proposal. A later whole-set reload can replace a colleague's definition with the same name or omit it entirely. A kept name says nothing about code equality. Use separate writable servers per participant or one configuration maintainer with project prefixes. Show previous and proposed paths, versions, removals and retained plan on rejection. Longer term, require the reviewed plan digest on apply and record the principal from a trusted identity provider. A project label is only a coordination aid. Test a read-only proxy by explicit route and method, including POST reads. Per-point access also needs a rule for inferred data, graph discovery and exports.

**Analysis and training (1.3, 6.1–6.3).** Put the three entry points on one page. Start with a bounded local SELECT and DataFrame simulation for an existing archive. Use scopes and simulation for server history. Deploy a bounded transform for continuing correction and late-data handling. For occasional training, compare a separately fitted immutable model with checkpointed actor state. Prefer the former for reproducible inference. Pin its content digest in the captured definition and verify the bytes before use. A mutable path is insufficient. Specify retraining triggers and whether a new model should apply retrospectively before designing an artifact API.

**Distribution and triage (6.4–6.5).** *Section G adds `acquirium --version`, `acquirium doctor` and `doctor --report`, which supply most of this manifest; the shared channel and responder remain a process decision.* Record the wheel hashes, package versions on both ends, engine layout and plan digest in a shared workshop manifest. Health alone cannot establish client compatibility. Use one issue channel with a named responder. Ask for the manifest, redacted scope, interval in UTC, preview, current status, expected and actual values, elapsed time and the last successful step. Rehearse the deliberate failure and safe recovery before admitting participants.

## Review plan for Acquirium

The local comparison is against `origin/develop` at merge base `2fd4e651`. No local develop branch was required. At intake there were 90 commits and 215 changed files (+23,584 / −4,575). At `49cd14c4` there are 103 commits including 19 merges and 221 files (+24,230 / −4,587). This is a proposal by content. The commits already mix integration history and topic work. No history was rewritten.

| Proposed PR | Depends on | Representative commits and review focus |
|---|---|---|
| 1. Reading and storage contract | Paired engine artifact for CI | `04bd2f3a`, `e9e32e15`, `84910ed5`, `4cc759f2`. Review multi-stream consistency, change feed removal, directory guards, publication versus evaluation and canonical fallback. Include the three test synchronization and isolation fixes and `e760f3bd`. |
| 2. Migration and rollback | 1 | `368317e7`, `29540583`, `97476b4c`, `71bcb7de`, `d4be86b6`, `49cd14c4`. Check conflict choices, retries, overwrite safety, sealing and the rollback journal. |
| 3. Actors and driver batching | 1 | `fc481b24`, `cdccba8a`, `f6aed9c7`. Review checkpoint visibility, event acknowledgment and shutdown. Separate actor supervisor changes from event batching if reviewed by different owners. |
| 4. Independent bucket batching | 1 | `92932c09`, `164b6948`, `f5b8ca72`, `31c932ee`. Preserve scalar parity, nulls and floating-point behavior across chunks. |
| 5. Activity bounds | 1, 4 | `a02d7563`, `96253e03`. Check epoch conversion, lookback inclusion, exclusions and generated bindings. |
| 6. Identity and progress | 5 | `d1627ac3`, `f82a691d`, `6daffc8d` for code capture. Review preview and watch UX (`27ece0ad`, `3b867fa2`) as a follow-on if needed. A false negative leaves stale data. |
| 7. Stream lifecycle | 2, 3, 6 | Split `e78ee966` into ledger and recovery, then server, client and CLI. Keep `1bfd4907`, `dc10be49`, `681ed6d7` and the compiler guard in `ff022c3c` with their contracts. Follow with driver changes `6efcb3f5`, `2dfad736`. Review lost replies, fresh identities, graph writes and retries across restart. |
| 8. Historical recomputation | 6, 7 | `b91ab1b9`, `8bdb6d03`. Split the two preview checks in `a0e3935a` between 7 and 8. Verify target identity and estimates under races. |
| 9. Resource controls and pause | 7, 8 | `18845f66`, `4849b646`, `8d8e7201`, `283f6e29`, `1b47bb3d`. Check renamed keys, draining, held readers, progress and overlapping direct costs. |
| 10. Simulation | 4–9 | Review offline adapter (`372a6e7f`), streaming and scope resolution (`d3a8af60`), then comparison (`e60e0140` through `58c4e1d7`). Include the remaining trial tests from `ff022c3c`. Check snapshot release and numerical parity. |
| 11. Documentation, workshops and distribution | 1–10 | Review the surviving rename and examples from `99d2ea0c` through `36c8f563`, `d2f1ab1a`, `ecf3a724` and the eventual paired pin. Keep topic-specific guidance with each PR. Drop superseded beta packaging from the proposed diff. |

In particular, avoid reviewing first-parent merges `a0366a70` (81 files) and `fb10d2d3` (189 files) as single feature patches. Map their conflict resolutions to the relevant PR and compare the combined result against the integration tree. Review the final pin separately from behavior changes.

## Coordinated release checklist

These are release-owner actions after approval. No publication, tagging or deployment was performed.

- [ ] **Freeze the pair.** Record exact candidate commits and CI results, including the explicit scope of experimental PostgreSQL. Use [RELEASING.md](../../RELEASING.md) and each repository's release workflow. Update both changelogs and the installation page together. Describe the identity and deletion fixes, breaking keys, new storage and simulation limits.
- [x] **Stabilize Section G locally.** Verified independent build progress and unwind handling, atomic correction and downstream recovery, same-filename replacements and service-backed tests. See [G11](escapement-plan.md#g11--final-stabilization-review).
- [ ] **Prepare Escapement.** Assign a distinct workspace prerelease in Cargo.toml, update with `cargo update -w` and `uv lock --project crates/python`, verify Python version translation and release metadata. Rerun check, verify, wheel and compatibility jobs. After review and green supported CI, use the prepare dispatch on the versioned main commit. Verify seven cp311-abi3 wheels (glibc and musl on x64 and ARM64, both Mac architectures, Windows x64), source archive rebuild, smoke results, notes, commit, artifact ID and SHA-256 manifest. Download the tested bundle and rerun consumer compatibility on its Linux wheel. Only the approved matching preparation run should feed the explicit trusted publish dispatch.
- [ ] **Pair Acquirium.** Select its next public version without a local `+migration.2` suffix. Pin the new engine exactly and refresh the lock against the intended index. Check both wheel and sdist in clean environments without a local override. Verify imports, `uv pip check`, version and storage checks, full tests and documentation. A `v*` push triggers TestPyPI and publishing a GitHub release triggers PyPI. The tag must equal the project version. Treat both as explicit publication actions.
- [ ] **Align clients and servers.** Check both ends with `acquirium doctor` (versions and layout 11) and attach `doctor --report` to issues. Reinstall both ends and worker environments from the same bundle. Test discovery, calculation trial, progress, preview, confirmation, pause and deletion together. Do not mix an old server with new routes or an old client with the stronger confirmation fields. No reliable protocol negotiation was demonstrated. Use `scripts/build_beta.py` for locked CPython 3.12 Linux x64, Windows x64 and Apple Silicon bundles, check hashes and run offline install and PCA smoke checks on each target.
- [ ] **Review configuration.** Move `engine_workers` to `live_workers` and `memory_limit` to `duckdb_memory_limit`. Rename the matching uppercase `ACQUIRIUM_*` variables. No aliases. Review inherited `build_workers`, optional `evaluation_row_budget` and memory headroom for child processes. Remove obsolete `timeseries_backend`, `duckdb_path` and `pg_dsn` settings and environment equivalents. Review old App imports, transform declarations and clients of the removed change feed.
- [ ] **Gate on storage.** Use a complete layout 11 directory, including activity columns and pause and recomputation tables. Old files, published layout 10 and incomplete development layouts cannot be upgraded in place. No intermediate-layout shim. For migration use new data, engine, graph and ledger paths with `recreate = false`. Keep the stopped original, binary, config, graph, ledger, WAL and complete engine directory together. Verify a restore separately. A PostgreSQL URL can select the experiment ledger only in the Python pair.
- [ ] **Rehearse on a copy.** Fence writes, drain accepted operations and record watermarks. Serve the old data with its original reader. Review `acquirium migrate --dry-run` for registered raw streams. Default to conflict failure and choose keep or overwrite only after inspection. Verify counts, values, text, nanoseconds, corrections and missing ranges. Reload graph sources and reinstall declarations separately. A current-reading copy omits old versions, deleted data, deployment state, actors, experiment and logbook history. Plan their preservation explicitly. Verify rebuilt and canonical results before admitting new writes. Keep an ordered journal of every accepted delta, including deletes and replacements. Replay and verify the entire journal before rollback after writes resume.
- [ ] **Workshop and site gates.** Rebuild the book, rerun tanks and both PCA scripts from artifacts and provide a pinned notebook environment, diagnostics and isolated servers. Repeat timing and memory measurements on participant machines. Before Eichler cutover complete H4 full-scale replay with the corrected cleaner, validate capacity, restore and fenced rollback against site copies, then seek a separate H5 decision. Do not infer site readiness from the local beta.
