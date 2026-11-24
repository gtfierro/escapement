# Escapement milestone 3 query and acceptance report

Snapshots expose Arrow readings, extents, stream descriptions, plans,
changed intervals, reading versions, and plan versions. The query laws
check pinned epochs, agreement across memory, DuckDB and PostgreSQL, and
reconstruction from the feeds in a second store. The acceptance migration
translated 99 of the 125 original cases and records the disposition of
the other 26 below.

Preview uses the repair rules to count direct activation work. It reports
the old output a change can replace or retract, flags downstream
instances, and leaves the engine's state untouched. The output count includes
retractions when a rebind leaves zero windows. The limit flag compares
the window and input bounds with the corresponding limits. The output
limit applies to rows a function returns, which preview cannot count.
Preview now accepts new streams the activation would create, using the
same stream rules as publication.

Long-form readings carry the stream name, UTC nanosecond timestamp, and
number or text. Large reads page by event time within a pinned epoch and
respect the configured batch size even when the readings are clustered.
Reading-version batches are assembled one stream at a time. The stream
catalog is shared across epochs, so an earlier snapshot can resolve a
stream registered later while seeing no readings or owner for it then.
`Snapshot::store()` was removed after its last caller moved to
`Snapshot::read`.

The Arrow crates were already approved in build-plan decision 13. They
use the same pinned versions as the series crate. The lockfile lists the
two additional dependencies of the engine and keeps the existing
package versions. DuckDB now guards against opening a file twice in one
process, including through a symlink, because each store owns its own
published and retention counters. `Status::admissions` counts committed
admission transactions so the concurrency cases can verify group commit.

## Newest readings on DuckDB

The fixture has 112 streams sampled every minute for 90 days
(14,515,200 readings). Engine times include name resolution and
consuming the Arrow batches. The table compares warmed medians of 20
calls with the SQL timings in the design's Cost table. The Rust fixture
uses one publication per day with uniform timestamps.

| Query | Design SQL | Engine before changes | Engine after changes | Store edges after changes |
| --- | ---: | ---: | ---: | ---: |
| One newest reading per stream, looking back one day | 1.8 ms | 38 ms | 11 ms | 9.22 ms |
| Three newest readings per stream, unbounded | 24 ms | 331 ms | 17 ms | 14 ms |

`Store::range` took 18 ms to return the 161,280 readings of the day.
The engine uses the existing `Store::edges` call. DuckDB batches stream
name lookup, uses a top-N aggregate for uniform small requests, and
starts open-ended searches from the stored time extrema across current
and historical rows. The aggregate preserves the sign of zero in the
returned values. The bounded query still exceeds the 1.8 ms SQL
reference. Fixture and database setup differences also affect this
comparison.

Reproduce the measurement with
`cargo test --locked --release -p escapement-engine --test read_cost -- --ignored --nocapture`.

## Acceptance cases omitted

| File | Original cases | Reason |
| --- | --- | --- |
| `processor.rs` | `background_seals_by_bytes_and_by_age`, `background_seal_retries_while_publication_continues` | Publication takes place in database transactions. Sealing is gone. |
| `recovery.rs` | `seal_rewrites_a_corrected_day_without_losing_versions_or_pending_requests`, `reopen_reads_sealed_days_on_demand_and_reports_missing_blocks`, `pinned_sealed_file_survives_resealing_and_reopen`, `point_reads_and_writes_skip_unrelated_row_groups_in_the_same_day`, `a_failed_sealed_read_during_evaluation_keeps_the_epoch_pending`, `seal_crash_worker`, `seal_recovers_on_both_sides_of_the_directory_commit` | The block and day-file layer is gone. Database commit and failed storage calls have separate acceptance cases. |
| `contracts.rs` | `python_flags_are_omitted_when_false_so_existing_plans_keep_their_form` | New plans have a function mode and explicit own-ports roles. The earlier wire flags are gone. |
| `contracts.rs` | `native_max_min_and_count_cover_a_window_and_retract_when_it_empties` | The native aggregation API is gone. Window retraction is covered in other cases. |
| `epochs.rs`, `rolling.rs`, `sequential.rs` | `explain_recomputes_the_inputs_each_reading_was_computed_from`, `explain_returns_the_whole_span_a_rolling_output_read`, `explain_shows_the_state_a_total_carried` | The snapshot API omits `explain`. |
| `staged.rs` | `redefined_operator_stages_and_publishes_with_unchanged_consumer`, `staged_rebuild_matches_memory_and_reopens_across_seals`, `crash_worker`, `staged_rebuild_crashes_recover_on_both_sides_of_commit` | A synchronous rebuild publishes in one epoch. Staging remains for asynchronous refresh, with its own crash tests. |
| `python.rs` | `worker_address_space_limit_applies_to_pooled_and_isolated_workers` | Worker memory is tested by `exec::the_memory_ceiling_holds`. The legacy isolated executor is gone. |
| `python.rs` | `warm_workers_reuse_module_across_entrypoints_and_reap_on_close` | Module reuse and worker shutdown are tested in `exec`, including `contexts_and_modules_are_sent_once`. |
| `python.rs` | `pool_replication_is_bounded_under_wide_native_scheduling` | Native scheduling is gone. The pool's capacity and contention are tested in `exec`. |
| `python.rs` | `worker_job_and_age_limits_recycle_warm_instances` | Replaced by `exec::workers_retire_by_runs_and_age`. |
| `python.rs` | `warm_cache_never_bypasses_artifact_validation`, `new_artifact_versions_evict_old_modules_under_the_same_resident_bound` | Versions are loaded by digest. The `exec` reload and module-source tests cover worker behavior, and the engine test checks stored bytes after editing the file and reopening. |
| `python.rs` | `fresh_execution_remains_available_for_control_measurements` | The old fresh executor mode is gone. |
| `python.rs` | `failed_model_initialization_is_counted_without_leaking_registry_or_slot` | The legacy model registry and its counters are gone. Function load failures are covered by the execution tests. |

## Acceptance cases with changed expectations

The translations preserve the original test names. Many exercise the
new interfaces through equivalent fixtures, such as reference closures
for native functions or own-ports roles for sequential functions.

| File | Original cases | New assertion |
| --- | --- | --- |
| `admission.rs` | `a_batch_gives_each_request_the_result_it_would_get_alone_in_one_transaction` | Concurrent admissions replace `submit_many`. A later put to the same key in one request wins. |
| `admission.rs` | `an_activation_is_admitted_alone_and_later_requests_see_its_streams`, `a_retry_generation_can_rotate_inside_a_batch_and_survives_reopening`, `a_failed_transaction_admits_none_of_its_requests` | An activation can share an admission transaction, identities expire individually, and a failed admission surfaces as a fault. |
| `processor.rs` | `background_replays_pending_requests_and_drains_bounded_epochs`, `failed_prefix_pauses_without_publication_and_retries_after_repair`, `failed_drain_joins_worker_and_keeps_pending_work_for_restart`, `retry_reaches_a_repair_accepted_beyond_one_epoch` | The engine owns the driver. Store faults pause publication and retry after backoff, and waiting for a still-pending receipt can time out. The backlog case clears a store fault and checks that the queued activation eventually applies. |
| `processor.rs` | `timing_reports_are_bounded_monotonic_and_independent_of_counters`, `range_queries_preserve_boundaries_order_samples_and_snapshot_epoch` | The bounded epoch query reads durable timestamps and work counts. Read keys use stream and time, with the extreme timestamps reserved for open bounds. |
| `recovery.rs` | `changed_ranges_include_deletions_and_respect_the_pinned_epoch`, `replay_preserves_version_intervals_and_derives_the_original_feed`, `paged_feed_matches_full_feed_after_reopen` | Changed intervals use valid timestamps. Feed cursors are epochs and rows have `since` and `until` fields. |
| `recovery.rs` | `unified_log_replays_source_commands_and_derived_versions_without_execution`, `seals_reclaim_applied_request_payloads`, `retry_identities_are_kept_for_a_bounded_window` | Opening reads stored source and derived versions. Publication clears applied payloads and expires identities individually. |
| `recovery.rs` | `process_exit_before_and_after_commit_recovers_one_complete_epoch`, `history_pages_resume_from_any_epoch_after_restart` | The durable records contain request bounds and a work summary. Legacy execution counters give way to the epoch report. |
| `isolation.rs` | `sequential_recovery_rebuilds_state_and_discards_partial_attempts`, `a_join_waits_for_every_failed_ancestor_before_recovery`, `failures_preserve_outputs_and_provenance_while_independent_branches_advance` | A sequential instance reads its own output. Snapshot descriptions identify the failed ancestors through holds and give the epoch retained output reflects. |
| `cached.rs` | `live_writes_advance_during_refresh_and_downstream_publishes_with_it`, `redefinition_supersedes_a_queued_run_and_retains_the_previous_publication`, `refresh_publication_is_recovered_once_on_either_side_of_commit`, `a_completed_manifest_survives_an_interrupted_admission` | The engine reports pinned refreshes and freshness, keeps staged rows in the store, and applies requests in sequence. A redefinition ahead of a stale refresh in the log supersedes it. |
| `cached.rs` | `a_failing_consumer_keeps_the_refresh_epoch_pending` | The refresh request is applied with a rejection record naming its failing reader. The previous output survives, and a later input change lets the refresher try again. |
| `contracts.rs` | `admission_identity_limits_and_reserved_ownership_are_durable`, `request_and_computation_limits_fail_without_partial_publication` | Duplicate keys within a write take the last value. Computation limits record instance failures and publish the source data atomically with that record. |
| `contracts.rs` | `plan_rebuild_clears_old_geometry_and_removed_outputs`, `operator_versions_name_definitions_not_inputs`, `operator_parameters_are_part_of_its_immutable_definition` | Removed outputs retract. Template geometry and parameter edits are new definitions even with the same function digest. Binding edits are rebinds. |
| `contracts.rs` | `stream_stats_follow_writes_deletes_and_reopening`, `arrow_queries_match_reading_queries`, `feed_reads_accept_any_limit` | Extent supplies stream counts and bounds. Arrow uses the long-form schema, and the version feed is read by epoch cursor. |
| `contracts.rs` | `one_to_many_results_replace_complete_groups_across_ports`, `a_range_delete_removes_one_streams_half_open_span_in_request_order` | Distinct event times identify the multiple results on one port. Range deletes precede rows within a request, and inverted ranges are empty. |
| `contracts.rs` | `roles_name_input_sets_and_a_stream_may_take_two_roles`, `preview_reports_each_operators_direct_work_without_accepting_the_plan`, `operators_whose_inputs_did_not_change_report_no_groups` | The output verifies role multiplicity, preview counts retained output rows at risk, and the work summary omits current instances. |
| `epochs.rs` | `ingestion_during_work_is_deferred_and_reads_pin_previous_epoch`, `rollback_preserves_frontier_feed_outbox_and_replay`, `no_op_epochs_keep_revisions_stable_across_restart`, `a_request_sequence_maps_to_the_epoch_that_published_it` | Publication and receipt visibility are tested through snapshot and history queries. A no-op preserves version intervals, and sequence zero has no receipt epoch. |
| `as_of.rs` | `randomized_as_of_reads_match_a_full_recompute`, `an_as_of_change_repairs_the_groups_that_read_it`, `as_of_roles_are_validated_and_part_of_the_definition` | A binding clips the latest role's read interval. The dirty rule evaluates a conservative set of anchors through the maximum age. |
| `rolling.rs` | `deleting_the_last_reading_retracts_every_window_that_read_it` | The fixture uses integer ticks on the grid. It checks both included endpoints and retraction of every affected window. |
| `sequential.rs` | `a_correction_replays_to_the_end_of_its_reset_period`, `a_repair_stops_once_the_total_is_unchanged`, `moving_an_input_rebuilds_the_total_from_where_it_moved`, `preview_counts_every_group_a_repair_may_replay`, `plans_reject_sequential_functions_they_cannot_order` | A function implements carry and reset using earlier output. Preview bounds the work, and plan checks apply to own-ports roles and calling modes. |
| `python.rs` | `polars_pipeline_matches_native_on_corrections_and_graph_repair`, `batch_python_matches_per_window_python_and_native_on_rolling_repairs` | Python results are compared with reference functions, and both Python modes exercise incremental repair. |
| `python.rs` | `malformed_python_results_never_publish_source_or_frontier`, `worker_timeout_and_changed_artifact_block_epoch_without_losing_receipt`, `worker_output_row_and_byte_limits_are_enforced`, `failed_warm_epochs_discard_processes_and_retry_without_partial_publication` | Instance failures publish with source data and receipts while keeping the prior output. Worker bytes and repair rows have separate limits, and editing the deployed file leaves stored code in effect. |
| `postgres.rs` | `a_missing_schema_is_an_error`, `retry_identities_and_payloads_are_bounded` | The check uses a connection whose search path has no current schema. The explicit schema option can create a schema. The log keeps a bounded number of identities and clears applied payloads. |

## Verification

The release tests for all seven engine crates passed. Formatting and
Clippy in both feature configurations also passed.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo clippy --all-targets --no-default-features --locked -- -D warnings
make test-engine
```

The PostgreSQL cases use the embedded server. The optional TimescaleDB
cases were skipped because `ESCAPEMENT_TEST_TIMESCALE` was unset. The
newest-reading measurement uses DuckDB, matching the backend in the
design's Cost table.
