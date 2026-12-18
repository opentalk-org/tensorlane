"""Client tests use the same local tl executable as interactive sessions."""

import subprocess

import pytest

import tensorlane as tl
from cli_shapes import test_shape_keys_survive_insertion_and_reorder, test_shape_late_duplicate_prevents_publication
from cli_shapes import test_cli_shape_cold_and_cached, test_shape_changes_keep_unaffected_children
from scenarios.optional_pick import test_optional_pick, test_optional_pick_only, test_optional_pick_invalid
from scenarios.pick import test_pick_mixed_writers, test_pick_pinned_alias, test_pick_computed_pin
from scenarios.pick import test_pick_keywords_and_ids, test_pick_extend_and_sql
from scenarios.pick import test_omit_temp, test_omit_typed_empty
from scenarios.pick import test_project_each_writer, test_pick_and_widen
from scenarios.pick import test_pick_edit_history, test_pick_indirect_inputs
from scenarios.pick import test_omit_redefine, test_bad_projection
from scenarios.pick import test_pick_reorder_nullable, test_reorder_spread_edit_narrow_cache
from scenarios.streams import test_mixed_collections_consume_temporary_producers
from scenarios.streams import test_row_map_consumes_live_pages
from scenarios.fanout import test_slow_sibling_and_fast_iterator, test_parallel_map_subscribers
from scenarios.descendants import test_fanout_descendants_and_one_slot_retry, test_unequal_temporary_branches_rejoin
from scenarios.streams import test_temporary_row_map_preserves_literal_domain
from scenarios.streams import test_three_sources_reversed, test_one_source_reverse_arguments
from scenarios.live_sql import test_sql_before_source_eof, test_sql_sparse_membership_after_live_filter
from scenarios.refresh import (
    test_refresh_and_undo_across_storage_blocks,
    test_ordered_refresh_and_selective_undo,
    test_refresh_across_gaps_after_delete,
    test_whole_refresh_replays_the_actor_without_a_sparse_base,
)
from scenarios.queries import (
    test_sql_stream_with_positional_and_named_parameters,
    test_query_failure_is_observable_and_client_recovers,
)
from scenarios.sql_delta import (
    test_filter_changes_compact_survivors_and_stop_equal_rows,
    test_one_filter_input_page_can_change_two_output_pages,
    test_projected_sql_masks_narrow_at_each_frontier,
    test_projected_sql_changes_across_rename_and_expression,
    test_equal_projected_values_stop_propagation,
    test_multiple_sql_projection_pages_and_allocated_positions,
    test_filter_changes_do_not_use_output_ordinals_as_input_ordinals,
)
from scenarios.loop_sql import (
    test_sql_loop_captured_ancestor,
    test_sql_feedback_pin_and_stop,
    test_sql_loop_tuple_aggregate,
    test_sql_loop_masked_ancestor_after_edit,
    test_sql_loop_until_cardinality,
    test_sql_loop_retry_sealed_previous,
    test_sql_loop_owner_loss_after_seal,
    test_sql_history_both_captures,
    test_sql_multiple_aliases_and_masks,
    test_sql_late_error_keeps_prior_seal,
)
from scenarios.loops import (
    test_loop_feedback_and_changed_stop,
    test_loop_retry_last_sealed_snapshot,
    test_loop_stop_requires_exact_boolean_even_at_bound,
    test_loop_inline_and_tuple,
    test_loop_checkpoint_limit_and_exports,
)
from scenarios.shared_actors import (
    test_actor_shared_calls_serialized_once_in_source_order,
    test_actor_result_only_changes_when_previous_hidden_state_changes,
    test_actor_cached_parent_changed_tail_and_constructor_once,
    test_actor_shared_late_failure_and_retry,
    test_actor_waiting_does_not_block_independent_and_no_early_successor,
    test_actor_empty_calls_preserve_state,
    test_actor_rejects_lossy_or_aliased_state,
    test_actor_shared_import_alias_and_feedback_argument,
    test_actor_explicit_state_restored_exactly,
    test_actor_no_driver_once_and_maps,
)
from scenarios.actor_rpc import test_actor_rpc_kill_after_ack_and_restore, test_actor_rpc_sealed_replay_and_new_lifetime
from scenarios.actor_rpc import test_actor_rpc_prior_reply_does_not_wait_on_blocked_call, test_actor_rpc_peer_auth
from scenarios.actor_rpc import test_actor_rpc_callback_can_wait_for_next_call, test_actor_rpc_cancel_blocked_constructor
from scenarios.actor_rpc import test_actor_rpc_instance_methods, test_actor_rpc_requires_complete_state_codec, test_actor_rpc_lossless_data
from scenarios.actor_rpc import test_actor_rpc_fifo_and_error, test_actor_rpc_timeout
from scenarios.actor_rpc import test_actor_rpc_missing_and_death, test_actor_rpc_temporary_method_only_handle
from scenarios.actor_cancel import test_moved_head_stops_held_actor_only
from scenarios.actors import (
    test_actor_pages_and_equal_constructors,
    test_actor_state_recorded_calls_and_deterministic_cache,
    test_changed_deterministic_actor_replays_prefix_instead_of_skipping_cached_rows,
)
from sdk_fanin import test_iterator_boundaries_and_continuations, test_open_consumer_advances_before_source_eof
from sdk_fanin import test_cogroup_pulls_one_source_while_another_is_blocked
from sdk_fanin import test_parallel_producers_before_fan_in
from sdk_project import edit_maps, pipeline, repo, test_deep_store_uses_its_own_host_socket
from sdk_sides import test_expansion_identity_after_earlier_parent_changed_and_deleted, test_side_inputs
from sdk_retry import (
    test_reject_retry_without_a_failed_run,
    test_retry_recomputes_ephemeral_parent,
    test_one_worker_replays_temporary_data,
    test_retry_retains_sealed_descendant_of_temporary_output,
    test_retry_conflict_is_denied_before_capture,
    test_retry_reopens_failed_tree_and_reuses_completed_stages,
)


def test_run_rejects_removed_follow_option_before_launch(tmp_path):
    client = tl.Client(tmp_path, table="flow.tlane:records")
    with pytest.raises(TypeError, match="follow"):
        client.run(follow=True)


def test_edits_require_bound_repo_relative_table(repo):
    client = tl.open(f"{repo}:pipeline.tlane:records")
    assert client.table == "pipeline.tlane:records"
    assert client.repo == repo
    with pytest.raises(ValueError):
        tl.open(f"{repo}:../pipeline.tlane:records")
    with pytest.raises(ValueError):
        tl.open(repo).append([{"id": 1}])


def test_editable_table_roundtrip_and_reject_derived_edits(repo):
    pipeline(repo, """
type Entry {
  key id: str
  text: str
}
external records: Entry
let fixed = [1, 2]
""")
    address = f"{repo}:flow.tlane:records"
    client = tl.open(address)
    client.append([{"id": "a", "text": "first"}, {"id": "b", "text": "second"}])
    query = 'select id, text from "flow.tlane:records" order by id'
    assert client.sql(query) == [{"id": "a", "text": "first"}, {"id": "b", "text": "second"}]
    tl.upsert(address, {"id": "b", "text": "updated"})
    tl.delete(address, {"id": "a"})
    assert client.sql(query) == [{"id": "b", "text": "updated"}]
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        tl.append(address, {"id": "b", "text": "again"})
    with pytest.raises(tl.TensorlaneError, match="editable"):
        tl.open(f"{repo}:flow.tlane:fixed").append({"value": 2})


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
    client = tl.open(f"{repo}:flow.tlane:result")
    plan = client.plan()
    assert plan["plan_hash"]
    queued = client.run(plan=plan["plan_hash"], message="SDK run", detach=True)
    assert queued["status"] == "queued"
    completed = client.wait(queued["run_id"], timeout="20s")
    assert completed["status"] == "succeeded"
    assert completed["run_message"] == "SDK run"
    assert client.status(queued["run_id"], workers=True)["status"] == "succeeded"
    assert client.sql('select score from "flow.tlane:result" order by score') == [
        {"score": 0}, {"score": 2}, {"score": 4}]
    again = client.run()
    assert again["git_sha"] != completed["git_sha"]
    assert client.plan(cache="REFRESH flow.tlane:result")["stages"]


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
    client = tl.open(f"{repo}:flow.tlane:blocked")
    run_id = client.run(detach=True)["run_id"]
    with pytest.raises(tl.TensorlaneError) as timeout:
        client.wait(run_id, timeout="5ms")
    assert timeout.value.status == 2
    assert timeout.value.result["timed_out"] is True
    assert client.cancel(run_id)["cancelled"]
    with pytest.raises(tl.TensorlaneError) as cancelled:
        client.wait(run_id, timeout="5s")
    assert cancelled.value.status == 1
    assert cancelled.value.result["status"] == "cancelled"


def test_plan_is_read_only_and_resolves_sdk_options(repo):
    client = tl.open(f"{repo}:pipeline.tlane:samples", branch="experiment")
    preview = client.plan()
    assert preview["branch"] == "experiment"
    assert preview["seed"] is None
    assert preview["plan_hash"] == client.plan("pipeline.tlane", "samples")["plan_hash"]
    refreshed = client.plan(cache="REFRESH pipeline.tlane:samples WHERE _pos = 1")
    assert refreshed["plan_hash"] != preview["plan_hash"]
    assert refreshed["nodes"][0]["reasons"] == ["RefreshSlice"]
    with pytest.raises(tl.TensorlaneError, match="VersionGone"):
        client.plan(from_="missing")
    assert client.plan() == preview
    assert not subprocess.check_output(["git", "for-each-ref"], cwd=repo)


def test_filter_gathers_ancestor_cells_in_either_argument_order(repo):
    pipeline(repo, """
from "leaf.py" import combine
type Point { x: int, y: int }
let raw: Point = [{x:0,y:6},{x:4,y:7},{x:1,y:8},{x:2,y:7},{x:0,y:9},{x:3,y:9},{x:4,y:7}]
let picked = sql`SELECT y FROM ${raw} WHERE x > 1`
let first = combine(raw.x, picked.y)
let second = combine(picked.y, raw.x)
let narrower = sql`SELECT y FROM ${picked} WHERE y < 9`
let nested = combine(raw.x, narrower.y)
let no_rows = sql`SELECT x FROM ${raw} WHERE x > 10`
let empty = combine(no_rows.x, raw.y)
""", """
def combine(x: int, y: int) -> int:
    return x * 100 + y
""")
    client = tl.open(repo)
    targets = ("flow.tlane", "first", "second", "nested", "empty")
    cold = client.run(*targets)
    assert cold["status"] == "succeeded"
    ids = client.sql('select _id from "flow.tlane:raw" order by _pos')
    assert len({r["_id"] for r in ids}) == 7
    for name, positions, outputs in [
        ("first", [1, 3, 5, 6], [407, 207, 309, 407]),
        ("second", [1, 3, 5, 6], [704, 702, 903, 704]),
        ("nested", [1, 3, 6], [407, 207, 407]),
        ("empty", [], []),
    ]:
        rows = client.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos')
        assert rows == [
            dict(ids[pos], _pos=pos, value=value)
            for pos, value in zip(positions, outputs, strict=True)
        ]
    assert client.run(*targets)["leases"] == 0


def test_extension_fields_reach_python_and_sql_with_shared_and_empty_inputs(repo):
    pipeline(repo, """
from "leaf.py" import transform, add
let raw = [1, 2, 3]
let derived = raw extend { y = transform(raw.value) }
let via_python = transform(derived.y)
let via_sql = sql`SELECT y FROM ${derived}`
let shared = [7]
let scalar = transform(shared.value)
let both = add(shared.value, raw.value)
let empty: int = []
let mapped = transform(empty.value)
""", """
def transform(x: int) -> int:
    return x * 2 + 1

def add(x: int, y: int) -> int:
    return x + y
""")
    client = tl.open(repo)
    expected = {"via_python": [7, 11, 15], "via_sql": [3, 5, 7], "scalar": [15],
                "both": [8, 9, 10], "empty": [], "mapped": []}
    targets = ("flow.tlane", *expected)
    for cold in (True, False):
        result = client.run(*targets)
        assert result["status"] == "succeeded"
        assert (result["leases"] > 0) == cold
        for name, values in expected.items():
            field = "y" if name == "via_sql" else "value"
            rows = client.sql(f'select {field} from "flow.tlane:{name}" order by _pos')
            assert rows == [{field: v} for v in values]


def test_cell_edit_propagates_only_changed_results_across_three_maps(repo):
    source, answer = edit_maps(repo)
    data = [dict(id=i, x=i-2, label="same") for i in range(7)]
    source.append(data)
    ids = source.sql('select _id, _pos from "flow.tlane:records" order by _pos')
    revisions = set()

    def compare(count, leases):
        result = answer.run()
        assert result["status"] == "succeeded"
        assert (result["completed_rows"], result["leases"]) == (count, leases)
        assert result["git_sha"] not in revisions
        revisions.add(result["git_sha"])
        rows = answer.sql('select _id, _pos, value from "flow.tlane:answer" order by _pos')
        assert rows == [dict(row, value=abs(record["x"])+14)
                        for row, record in zip(ids, data, strict=True)]
        assert answer.plan()["stages"] == []

    compare(21, 3)
    compare(0, 0)
    data[2]["label"] = "different"
    source.upsert(data[2])
    compare(0, 0)
    data[0]["x"] = 2
    source.upsert(data[0])
    compare(1, 1)
    data[3]["x"] = 77
    source.upsert(data[3])
    compare(3, 3)
    data[0]["x"] = -2
    data[5]["x"] = -11
    source.upsert([data[0], data[5]])
    compare(4, 3)
    compare(0, 0)


@pytest.mark.parametrize("prefix", [4, 2048, 2052])
def test_appended_map_tail_preserves_existing_ids_and_allocation_gaps(repo, prefix):
    pipeline(repo, """
from "leaf.py" import shift
external records: { key id: int, x: int }
let m = shift(records.x)
let answer = shift(m.value)
""", """
def shift(x: int) -> int:
    return x + 7
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:answer")
    data = [dict(id=i, x=i-2) for i in range(prefix+1)]
    source.append(data)
    original = source.sql('select _id from "flow.tlane:records" order by _pos')
    source.delete({"id": data.pop()["id"]})
    known = [row["_id"] for row in original]

    def compare(count):
        result = answer.run()
        assert (result["status"], result["completed_rows"], result["leases"]) == (
            "succeeded", count * 2, 2 if count else 0)
        inputs = source.sql('select _id, _pos from "flow.tlane:records" order by _pos')
        ids = [row["_id"] for row in inputs]
        assert ids[:prefix] == known[:prefix]
        assert known[prefix] not in ids
        assert [row["_pos"] for row in inputs] == [i + (i >= prefix) for i in range(len(data))]
        assert len(set(ids)) == len(data)
        for name, add in (("m", 7), ("answer", 14)):
            rows = answer.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos')
            assert rows == [dict(_id=ids[i], _pos=i + (i >= prefix), value=row["x"]+add)
                            for i, row in enumerate(data)]
        assert answer.plan()["stages"] == []
        return ids

    compare(prefix)
    data.extend([dict(id=prefix+8, x=9), dict(id=prefix+10, x=2)])
    source.append(data[-2:])
    ids = compare(2)
    assert compare(0) == ids
    data.append(dict(id=prefix+19, x=9))
    source.upsert(data[-1])
    next_ids = compare(1)
    assert next_ids[:-1] == ids
    data[prefix]["x"] = 91
    source.upsert(data[prefix])
    assert compare(1) == next_ids
    assert compare(0) == next_ids


def test_mixed_upsert_and_multiple_appends_do_exact_work(repo):
    source, answer = edit_maps(repo)
    data = [dict(id=i, x=i+2, label="same") for i in range(9)]
    source.append(data)

    def verify(expected):
        result = answer.run()
        assert result["status"] == "succeeded"
        assert result["completed_rows"] == expected
        inputs = source.sql('select _id, _pos from "flow.tlane:records" order by _pos')
        for name, add in (("m", 0), ("n", 7), ("answer", 14)):
            rows = answer.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos')
            assert rows == [dict(meta, value=abs(row["x"])+add)
                            for meta, row in zip(inputs, data, strict=True)]
        assert answer.plan()["stages"] == []

    verify(27)
    for i in [31, 32]:
        data.append(dict(id=i, x=42, label="new"))
        source.append(data[-1])
    verify(6)
    data[2]["x"] *= -1
    data[0]["x"] += 4
    data.append(dict(id=33, x=-70, label="last"))
    source.upsert([data[0], data[2], data[-1]])
    verify(7)
    data[4]["x"] = 121
    data[-1]["x"] *= -1
    source.upsert([data[4], data[-1]])
    verify(4)
    verify(0)
