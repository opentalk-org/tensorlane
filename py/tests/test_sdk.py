"""Client tests use the same local tl executable as interactive sessions."""

import json
import os
import subprocess

import pytest

import tensorlane as tl
from scenarios.edits.receipts import (
    test_edits_require_bound_repo_relative_table, test_edit_by_id_preserves_sparse_membership,
    test_editable_table_roundtrip_and_reject_derived_edits, test_edit_receipt_spans_decoded_batches_and_requires_publication,
)
from scenarios.parent_changes import (
    test_selected_parent_page_progress, test_selected_parents_and_initial_consumer, test_selected_siblings,
    test_failed_expansion_cannot_promote_a_prefix,
)
from scenarios.optional_pick import (
    test_optional_pick, test_optional_pick_only, test_optional_pick_invalid, test_pick_rename_and_swap, test_pick_rename_invalid,
)
from scenarios.pick import (
    test_pick_mixed_writers, test_pick_pinned_alias, test_pick_computed_pin, test_pick_keywords_and_ids, test_pick_extend_and_sql,
    test_omit_temp, test_omit_typed_empty, test_project_each_writer, test_pick_and_widen, test_pick_edit_history,
    test_pick_indirect_inputs, test_omit_redefine, test_bad_projection, test_pick_reorder_nullable,
    test_reorder_spread_edit_narrow_cache,
)
from scenarios.regressions import (
    test_many_small_pages_fill_one_collection, test_iterator_groups_keep_their_order_beyond_the_marker_budget,
    test_several_outputs_of_a_table_that_lost_every_row, test_a_dropped_table_of_files_is_rebuilt,
    test_temporary_tables_feed_and_leave_actors, test_a_temporary_actor_call_hands_on_its_state,
    test_a_result_can_hold_the_broadcast_list, test_refreshing_an_external_table_says_why_it_cannot,
    test_latest_waits_for_a_computed_column, test_keep_cannot_replace_the_rows_of_another_table,
)
from scenarios.monorepo import mono, test_monorepo_projects_run_independently, test_monorepo_mount_and_nesting
from scenarios.spread_reuse import (
    test_spread_add_remove_writer, test_spread_reorder_and_repeat, test_spread_input_edits_match_the_plain_op,
    test_spread_cache_programs_reach_each_writer, test_spread_edit_below_a_null_or_cast_column,
    test_temporary_ports_over_a_converting_spread, test_lists_join_written_and_computed_values,
    test_a_spread_joins_nested_times_and_bytes_of_every_origin,
)
from scenarios.streams import (
    test_mixed_collections_consume_temporary_producers, test_row_map_consumes_live_pages,
    test_temporary_row_map_preserves_literal_domain, test_three_sources_reversed, test_one_source_reverse_arguments,
    test_ready_windows_pair_two_producers, test_ready_order_holds_large_joined_completions,
    test_an_unchanged_sibling_leaves_a_temporary_table_its_reader,
)
from scenarios.streaming.tuple_keys import (
    test_paired_filter_and_extension, test_paired_key_identity_survives_equal_map_values, test_paired_key_edit_reuses_unchanged_port,
)
from scenarios.streaming.expansion import (
    test_open_expansion, test_open_keyed_expansion, test_open_pair_keys, test_retry_preserves_empty_parent_and_interrupted_expansion,
)
from scenarios.streaming.cogroup import (
    test_signed_zero_through_worker_and_sql, test_later_key_uses_independent_spilled_projections, test_open_cogroup,
    test_cogroup_domain_order, test_open_sampled_cogroup,
)
from scenarios.streaming.sessions import test_row_sessions_span_pages_but_never_assignments, test_worker_exit_precedes_publication
from scenarios.streaming.windows import (
    test_partitioned_side_inputs, test_first_key_window, test_group_replay_after_key_move, test_cogroup_replay_rebinds_every_domain,
    test_rank_zero_streams_and_later_ranks_keep_unread_rows, test_rank_zero_ready_map_uses_first_completion_of_its_own_rank,
)
from scenarios.streaming.records import test_generated_list_records_roundtrip, test_large_byte_values_are_stored_out_of_block_and_read_back
from scenarios.streaming.port_sides import test_open_port_sides
from scenarios.streaming.files import (
    test_tensor_input_axes_and_nulls, test_nullable_record_projection, test_file_tensor, test_file_tensor_list, test_file_blob_layout,
    test_file_parquet_tensor_elements_are_dense, test_file_worker_blob_ranges_and_output_scope, test_file_worker_blob_or_inline_path,
    test_file_input, test_a_spread_reads_parquet_lists, test_file_empty_and_streamed, test_file_failure_is_atomic,
)
from scenarios.streaming.urls import (
    test_file_remote_version, test_file_remote_sample, test_file_local_version, test_file_worker_directory_roundtrip,
    test_file_large_parquet_blobs, test_file_worker_blob_inline_threshold,
)
from scenarios.streaming.siblings import (
    test_existing_sibling_cannot_stall_fresh_reader, test_crossed_sources_before_release, test_sample_does_not_hold_a_cpu,
    test_one_reader_has_a_separate_branch, test_staggered_crossing,
)
from scenarios.edits.groups import (
    test_a_text_column_read_as_an_iterator_keeps_other_groups, test_large_bytes_inside_a_list_keep_other_groups,
    test_records_from_an_edit_and_a_function_share_a_list_column,
    test_groups_of_several_blocks_keep_lists_of_every_size,
)
from scenarios.streaming.capacity import test_a_small_reader_never_starves_its_large_writer
from scenarios.streaming.cohorts import (
    cohort_affinity, test_mixed_port_parents, test_edit_port_parent, test_temporary_spread, test_side_sql_admission,
    test_provisional_early_return,
)
from scenarios.streaming.live_ports import test_materialized_temporary_ports, test_open_ports, test_open_routes, test_open_row_ports
from scenarios.fanout import (
    test_shared_sample_fanout, test_slow_sibling_and_fast_iterator, test_parallel_map_subscribers,
    test_retained_fanout_before_producer_exit,
)
from scenarios.descendants import test_fanout_descendants_and_one_slot_retry, test_unequal_temporary_branches_rejoin
from scenarios.live_sql import (
    test_temporary_inline_source, test_temporary_join_projection, test_sql_before_source_eof,
    test_sql_sparse_membership_after_live_filter, test_temporary_sql_lookups,
)
from scenarios.cache.clean import test_projected_predicate_clean_history
from scenarios.cache.subqueries import (
    test_predicate_subquery, test_predicate_subquery_visible_alias, test_predicate_subquery_from_commit,
    test_predicate_subquery_children, test_predicate_subquery_from_derived, test_predicate_subquery_editable_conflict,
)
from scenarios.refresh import (
    test_refresh_and_undo_across_storage_blocks, test_ordered_refresh_and_selective_undo, test_refresh_across_gaps_after_delete,
    test_refresh_filters_extended_tables_by_any_column, test_whole_refresh_replays_the_actor_without_a_sparse_base, test_wide_undo,
)
from scenarios.refresh_expand import (
    test_refresh_expand_resize, test_refresh_expand_ports, test_refresh_expand_union_undo, test_refresh_expand_order_and_empty_parents,
    test_refresh_expand_aligned_siblings, test_refresh_expand_new_consumer, test_refresh_expand_many_restored_parents,
    test_refresh_expand_projected_sibling, test_refresh_expand_large_retained_sources,
)
from scenarios.sql.subqueries import (
    test_views_agree_with_sqlite, test_a_view_cannot_store_a_system_column, test_a_query_can_return_only_nulls,
    test_check_refuses_a_subquery_the_engine_cannot_run, test_a_file_can_hold_many_views,
)
from scenarios.sql.catalog import test_query_catalog, test_sql_worker_output
from scenarios.queries import (
    test_sql_nested_volatile_inputs_force_recomputation, test_sql_stored_row_metadata, test_sql_parent_and_emission_proof,
    test_sql_historical_spread_writers, test_shaped_tensor, test_dynamic_tensor_worker_language_bridge,
    test_uninitialized_editable_sources, test_retry_sealed_result_over_empty_input_after_sibling_edit,
    test_seed_cannot_replace_newer_editable_input, test_sql_stream_with_positional_and_named_parameters,
    test_query_failure_is_observable_and_client_recovers,
)
from scenarios.sql.spellings import (
    test_a_literal_may_stand_on_either_side, test_a_sort_may_read_no_column,
    test_a_view_reads_a_column_called_user, test_distinct_on_reads_an_output_first,
)
from scenarios.sql.partitions import test_key_partition_replay
from scenarios.sql.alignment import (
    test_filter_gathers_ancestor_cells_in_either_argument_order,
    test_extension_fields_reach_python_and_sql_with_shared_and_empty_inputs,
)
from scenarios.sql.delta import (
    test_query_multiple_revisions, test_projected_sql_input_order, test_filter_changes_compact_survivors_and_stop_equal_rows,
    test_one_filter_input_page_can_change_two_output_pages, test_projected_sql_masks_narrow_at_each_frontier,
    test_projected_sql_changes_across_rename_and_expression, test_equal_projected_values_stop_propagation,
    test_multiple_sql_projection_pages_and_allocated_positions, test_filter_changes_do_not_use_output_ordinals_as_input_ordinals,
)
from scenarios.loop_sql import (
    test_a_loop_state_has_the_type_of_its_spread,
    test_sql_loop_captured_ancestor, test_sql_feedback_pin_and_stop, test_sql_loop_tuple_aggregate,
    test_sql_loop_masked_ancestor_after_edit, test_sql_loop_until_cardinality, test_sql_loop_retry_sealed_previous,
    test_sql_loop_owner_loss_after_seal, test_sql_history_both_captures, test_sql_multiple_aliases_and_masks,
    test_sql_late_error_keeps_prior_seal,
)
from scenarios.loop_roots import test_loop_actor_import_roots
from scenarios.loop_actors import (
    test_loop_actor_outer_chain, test_loop_actor_empty_import, test_loop_attempt_restores_only_failed_declaration,
    test_loop_actor_calls, test_loop_actor_retry, test_loop_actors_separate,
    test_a_nested_loop_keeps_the_state_of_its_actor,
    test_three_nested_loops_and_a_nested_loop_with_several_tables,
)
from scenarios.loops import (
    test_loop_states_read_each_others_previous_rows,
    test_loop_feedback_and_changed_stop, test_loop_retry_last_sealed_snapshot, test_loop_stop_requires_exact_boolean_even_at_bound,
    test_loop_inline_and_tuple, test_loop_checkpoint_limit_and_exports, test_a_loop_reads_outside_tables_and_exports_several, test_equal_nested_loops, test_a_later_iteration_reads_a_temp_table_outside_the_loop_state, test_temp_tables_in_loops, test_a_loop_shares_an_operation_with_the_graph_around_it,
    test_a_loop_with_a_nested_loop_stops_sooner,
)
from scenarios.shared_actors import (
    test_actor_automatic_attempt_restores_before_mutation, test_actor_shared_calls_serialized_once_in_source_order,
    test_actor_result_only_changes_when_previous_hidden_state_changes, test_actor_cached_parent_changed_tail_and_constructor_once,
    test_actor_shared_late_failure_and_retry, test_actor_waiting_does_not_block_independent_and_no_early_successor,
    test_actor_empty_calls_preserve_state, test_actor_rejects_lossy_or_aliased_state,
    test_actor_shared_import_alias_and_feedback_argument, test_actor_explicit_state_restored_exactly,
    test_actor_no_driver_once_and_maps, test_actor_dataclass_state,
)
from scenarios.actor_streams import test_actor_streams_values_both_ways
from scenarios.actor_rpc import (
    test_actor_rpc_kill_after_ack_and_restore, test_actor_rpc_sealed_replay_and_new_lifetime,
    test_actor_rpc_prior_reply_does_not_wait_on_blocked_call, test_actor_rpc_peer_auth, test_actor_rpc_peer_rejects_lossy_arguments,
    test_actor_rpc_callback_can_wait_for_next_call, test_actor_rpc_cancel_blocked_constructor, test_actor_rpc_instance_methods,
    test_actor_rpc_requires_complete_state_codec, test_actor_rpc_lossless_data, test_actor_rpc_fifo_and_error, test_actor_rpc_timeout,
    test_actor_rpc_missing_and_death, test_actor_rpc_temporary_method_only_handle,
)
from scenarios.actor_cancel import test_moved_head_stops_held_actor_only
from scenarios.actors import (
    test_actor_pages_and_equal_constructors, test_actor_state_recorded_calls_and_deterministic_cache,
    test_changed_deterministic_actor_replays_prefix_instead_of_skipping_cached_rows, test_actor_bundle_continuity,
    test_actor_expansion_continuity, test_actor_collection_continuity, test_actor_generators_continue_and_class_state_is_refused,
)
from scenarios.streaming.fanin import (
    test_a_ready_reader_shares_a_temporary_column_with_a_concurrent_map,
    test_iterator_boundaries_and_continuations, test_open_consumer_advances_before_source_eof,
    test_cogroup_pulls_one_source_while_another_is_blocked, test_parallel_producers_before_fan_in, test_ready_retry_after_producer_seal,
)
from scenarios.streaming.shapes import (
    test_vector_actor_boundaries, test_vector_actor_expansion, test_cogroup_actor_key_order, test_loop_actor_expansions,
    test_vector_actor_failure_replay, test_composite_cogroup_keys,
)
from scenarios.cache.value_cutoff import (
    test_a_tuple_call_reuses_equal_inputs,
    test_unused_literal_column_edit_is_a_full_hit, test_code_fix_with_equal_output_stops_downstream,
    test_equal_columns_with_different_membership_compute, test_equal_arguments_in_other_lists_are_reused,
    test_external_row_edit_keeps_keyed_children, test_moved_data_file_is_a_full_hit, counter,
)
from scenarios.map_edits import (
    test_cell_edit_propagates_only_changed_results_across_three_maps, test_appended_map_tail_preserves_existing_ids_and_allocation_gaps,
    test_mixed_upsert_and_multiple_appends_do_exact_work, test_live_chain_follows_partial_parent_blocks_after_a_middle_delete,
)
from scenarios.cache.identity import (
    test_groups_by_timestamp_follow_every_edit, test_equal_values_of_different_types_are_separate_calls,
    test_sql_star_options_follow_the_named_column, test_sql_reads_large_bytes_after_an_edit,
)
from scenarios.edits.temporary import (
    test_edit_beside_a_temporary_group, test_stored_table_that_became_temporary, test_temporary_row_map_over_uneven_blocks,
    test_temporary_chain_into_a_later_actor_call, test_a_temporary_spread_that_became_stored, test_a_stored_column_over_temporary_rows,
    test_a_stored_alias_of_a_temporary_column, test_a_column_beside_an_outdated_one_is_readable,
    test_a_repeated_temporary_table_updates_its_other_readers, test_a_temporary_table_keeps_its_reader_when_workers_are_short,
)
from scenarios.streaming.replays import (
    test_retry_after_much_verified_output, test_generator_actor_restarts_from_its_last_state,
    test_generator_that_hangs_after_a_row_is_tried_again, test_archives_and_mixed_sizes_reach_the_reader,
    test_linked_retry_reads_only_appended_rows, test_a_retry_keeps_a_finished_actor_and_its_reader,
    test_a_retry_repeats_a_temporary_table_for_its_failed_reader,
)
from scenarios.edits.refreshed import (
    test_a_selected_refresh_ignores_an_edit_that_already_ran,
    test_edits_and_undos_run_only_their_rows, test_a_retry_runs_only_the_readers_of_refreshed_rows,
    test_a_whole_refresh_follows_an_edit_of_a_refreshed_table, test_a_table_with_rows_takes_new_names_but_not_new_types,
    test_the_original_code_never_serves_rows_of_kept_code, test_an_undo_of_selected_rows_needs_no_temporary_input,
    test_kept_actor_state_continues_under_new_code,
)
from scenarios.edits.pending import (
    test_edits_between_runs_run_only_their_groups, test_a_filter_accepts_rows_with_another_byte_layout,
    test_a_retry_after_an_edit_finishes_and_runs_only_the_changed_rows,
)
from scenarios.edits.answers import test_an_edit_keeps_refreshed_answers, test_each_branch_and_code_keeps_its_answers
from scenarios.edits.answers import test_another_query_above_a_call_keeps_refreshed_answers, test_a_whole_result_is_not_taken_from_before_a_refresh, test_a_refresh_leaves_equal_rows_of_its_readers_alone, test_a_retried_refresh_never_returns_to_earlier_answers
from scenarios.edits.scopes import (
    test_an_edit_calls_only_the_changed_groups_and_windows,
    test_kept_groups_follow_refreshes_failures_and_code,
)
from scenarios.edits.tuples import test_an_edit_runs_only_its_rows_of_a_tuple_call
from scenarios.edits.files import test_a_file_table_can_change_its_columns, test_a_spread_joins_a_file_with_large_nested_bytes
from scenarios.workers.rust import (
    test_a_rust_panic_fails_only_its_row, test_rust_groups_by_a_timestamp_and_returns_a_plain_tensor,
    test_a_rust_stream_is_tried_again,
)
from scenarios.workers.actor_order import (
    test_actor_calls_keep_source_order_when_the_first_one_waits, test_actor_columns_keep_source_order,
)
from async_ready import (
    test_ready_async_map_replays_exact_publication, test_ready_map_bounds_leading_gap_and_replays_vectors,
    test_ready_temporary_parent_and_its_map_share_one_clock,
    test_ready_whole_refresh_preserves_temporary_parent_history,
)
from cli_shapes import test_shape_keys_survive_insertion_and_reorder, test_shape_late_duplicate_prevents_publication
from cli_shapes import test_cli_shape_cold_and_cached, test_shape_changes_keep_unaffected_children
from sdk_project import pipeline, repo, test_deep_store_uses_its_own_host_socket, finish
from sdk_project import test_doctor_checks_edit_source, test_error_codes_map_to_distinct_exported_exceptions
from sdk_project import test_edit_file_and_directory_snapshots, test_mixed_blob_projection, test_temporary_file_handoff, test_streamed_attachments_share_one_edit
from sdk_sides import test_expansion_identity_after_earlier_parent_changed_and_deleted, test_side_inputs
from sdk_sides import test_live_sides, test_broadcast_temp_boundaries
from sdk_sides import test_latest_retries_with_same_sample, test_side_delivery_roles, test_keyed_side_before_end
from sdk_sides import test_closed_groups_with_live_side
from sdk_retry import invoke
from sdk_retry import (
    test_reject_retry_without_a_failed_run,
    test_retry_recomputes_ephemeral_parent,
    test_one_worker_replays_temporary_data,
    test_retry_retains_sealed_descendant_of_temporary_output,
    test_retry_conflict_is_denied_before_capture, test_retry_carries_sibling_across_blocked_descendants,
    test_retry_filtered_root_keeps_its_subtree_pending,
    test_retry_reopens_failed_tree_and_reuses_completed_stages,
)


def test_run_rejects_removed_follow_option_before_launch(tmp_path):
    with pytest.raises(TypeError, match="follow"):
        tl.connect(tmp_path).run("flow.tlane:records", follow=True)


def test_detached_source_map_cache_and_git_identity(repo):
    pipeline(repo, """
from "leaf.py" import numbers, double
let samples = numbers(3)
let result = samples extend {
  score = double(samples.value)
}
""", """
from typing import Iterator

def numbers(n: int) -> Iterator[int]:
    yield from range(n)

def double(n: int) -> int:
    return n * 2
""")
    db, target = tl.connect(repo), "flow.tlane:result"
    plan = db.plan(target)
    assert plan["plan_hash"]
    queued = db.run(target, plan=plan["plan_hash"], message="SDK run")
    assert queued.info["state"] == "queued"
    completed = queued.wait(timeout=20)
    assert completed["state"] == "succeeded"
    assert completed["run_message"] == "SDK run"
    assert invoke(repo, "status", queued.id, "--workers")["status"] == "succeeded"
    assert db.sql('select score from "flow.tlane:result" order by score').all() == [
        {"score": 0}, {"score": 2}, {"score": 4}]
    again = finish(db.run(target))
    assert again["git_sha"] != completed["git_sha"]
    assert db.plan(target, cache="REFRESH flow.tlane:result")["stages"]


def test_timeout_and_cancel_propagate_structured_wait_results(repo):
    pipeline(repo, """
from "leaf.py" import delay
let nums = [1, 2]
let blocked = nums extend {
  delayed = delay(nums.value)
}
""", """
import time
def delay(x: int) -> int:
    time.sleep(20)
    return x
""")
    run = tl.connect(repo).run("flow.tlane:blocked")
    assert run.wait(timeout=0.005)["state"] in {"queued", "running"}
    assert invoke(repo, "wait", run.id, "--timeout", "5ms", status=2)["timed_out"] is True
    watch = subprocess.Popen([os.environ["TL_BIN"], "status", run.id, "--workers", "--watch", "--json"],
                             cwd=repo, stdout=subprocess.PIPE)
    updates = map(json.loads, watch.stdout)
    first = next(updates)
    assert first["run_id"] == run.id and first["status"] in {"queued", "running"}
    assert first["live"]["pending_stages"] > 0
    worker, = first["live"]["nodes"].values()
    usage = worker["usage"]
    assert usage["resident_bytes"] > 0 and usage["free_disk_bytes"] > 0
    assert usage["pending_uploads"] >= 0 and usage["upload_wait_ms"] >= 0
    assert not first["live"]["stalled"] and first["live"]["rows_per_s_5m"] >= 0
    fetched = first if first["prefetched_rows"] else next(item for item in updates if item["prefetched_rows"])
    assert "input_rows" not in fetched["live"]["nodes"][next(iter(first["live"]["nodes"]))]["usage"]
    assert fetched["live"]["pending_stages"] > 0
    assert run.cancel()
    terminal = list(updates)[-1]
    assert terminal["sequence"] > first["sequence"]
    assert terminal["status"] == "cancelled" and not terminal["workers"]
    assert watch.wait(5) == 0
    with pytest.raises(tl.ExecutionError, match="was cancelled") as cancelled:
        run.wait(timeout=5)
    assert cancelled.value.code == "cancelled" and cancelled.value.run == run.id
    assert invoke(repo, "wait", run.id, "--timeout", "5s", status=1)["status"] == "cancelled"


def test_plan_is_read_only_and_resolves_sdk_options(repo):
    db = tl.connect(repo, branch="experiment")
    preview = db.plan("pipeline.tlane:samples")
    assert preview["branch"] == "experiment"
    assert preview["seed"] is None
    assert preview["plan_hash"] == db.plan(["pipeline.tlane:samples"])["plan_hash"]
    refreshed = db.plan("pipeline.tlane:samples", cache="REFRESH pipeline.tlane:samples WHERE _pos = 1")
    assert refreshed["plan_hash"] != preview["plan_hash"]
    assert refreshed["nodes"][0]["reasons"] == ["RefreshSlice"]
    with pytest.raises(tl.VersionGone, match="no published branch or commit missing") as missing:
        db.plan("pipeline.tlane:samples", from_="missing")
    assert isinstance(missing.value, tl.TensorlaneError) and missing.value.code == "VersionGone"
    assert db.plan("pipeline.tlane:samples") == preview
    assert not subprocess.check_output(["git", "for-each-ref"], cwd=repo)


def test_stale_plan_reports_a_typed_error_without_publication(repo):
    db = tl.connect(repo)
    pipeline(repo, "let nums = [1]")
    preview = db.plan("flow.tlane:nums")
    pipeline(repo, "let nums = [2]")
    with pytest.raises(tl.PlanStale) as stale:
        db.run("flow.tlane:nums", plan=preview["plan_hash"])
    assert stale.value.code == "PlanStale"
    assert invoke(repo, "run", "flow.tlane:nums", "--plan", preview["plan_hash"], status=1)["error"] == "PlanStale"
    assert db.plan("flow.tlane:nums")["destination"] is None


def test_status_grouping_preserves_row_ids(repo):
    pipeline(repo, """
from "leaf.py" import probe
let data = [1, 2, 3, 4]
let result = probe(data.value)
""", """
def probe(n: int) -> int:
    if n % 2 == 0:
        raise ValueError(f"even {n}")
    return n
""")
    db = tl.connect(repo)
    finish(db.run("flow.tlane:data"))
    partial = db.run("flow.tlane:result")
    assert partial.wait()["state"] == "partial"
    failed = db.sql(f"SELECT _id FROM errors WHERE job = '{partial.id}'").all()
    status = invoke(repo, "status", partial.id, "--errors", "--group-by", "_id")
    assert status["groups"] == {r["_id"]: 1 for r in failed}
    assert len(status["errors"]) == 2
    assert {r["_id"] for r in status["error_details"]} == set(status["groups"])
    assert all(r["worker"] and r["attempts"] for r in status["error_details"])
    assert list(invoke(repo, "status", partial.id, "--group-by", "op")["groups"].values()) == [2]
    retried = partial.retry(only_errors=True, workers=1, filter="message LIKE '%even 4%'").wait()
    assert retried["state"] == "partial" and retried["retry_of"] == partial.id
