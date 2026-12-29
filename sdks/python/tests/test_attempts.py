"""An external observer counts real user calls, including attempts killed by a timeout."""
from concurrent.futures import ThreadPoolExecutor
import socket
import time

import pytest

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke, rejected
from scenarios.retry_selection import test_a_retry_keeps_rows_below_a_repeated_temporary_table
from scenarios.retry_selection import (
    test_a_filtered_retry_may_leave_an_earlier_row_failed,
    test_a_retry_of_large_results_keeps_what_earlier_attempts_finished,
)
from scenarios.retry_selection import test_a_vector_holds_its_rows_until_every_piece_ends
from scenarios.retry_selection import test_retry_cannot_skip_a_fatal_assignment
from scenarios.retry_selection import test_retry_retains_successful_rows_inside_failed_map
from scenarios.retry_selection import test_retry_selects_one_failed_assignment_without_promoting_its_sibling
from scenarios.retry_selection import test_retry_after_one_replica_timed_out, test_replicas_share_a_concurrent_map
from scenarios.workers.iterator_retries import test_an_iterator_call_is_repeated_after_its_timeout
from scenarios.workers.iterator_retries import test_an_iterator_call_is_repeated_after_it_failed_sooner
from scenarios.workers.iterator_retries import test_an_iterator_call_is_repeated_after_many_live_pages
from scenarios.workers.iterator_retries import test_calls_with_files_are_repeated
from scenarios.loop_states import (
    test_a_loop_state_is_not_taken_from_another_table_with_its_rows,
    test_a_nested_loop_tells_its_state_from_the_outer_one,
)
from scenarios.workers.waits import (
    test_a_nested_loop_waits_for_the_outer_stop_decision, test_a_temporary_actor_call_before_a_temporary_chain,
    test_retries_follow_a_temporary_table_that_differs_each_time, test_a_refresh_of_a_temporary_table_reaches_its_readers,
    test_errors_only_after_a_failure_that_nothing_needs, test_a_continuous_run_misses_no_edit,
    test_a_continuous_run_from_a_clean_checkout_follows_its_changes, test_a_continuous_run_of_one_column_follows_edits,
)
from scenarios.cleanup import (
    test_a_cleanup_leaves_kept_results_and_loop_iterations_alone,
    test_a_cleanup_leaves_tables_that_the_last_run_did_not_select, test_a_data_edit_leaves_what_a_cleanup_considers,
    test_large_values_of_two_versions_go_with_the_second,
)
from scenarios.edits.partial import (
    test_a_failing_row_of_an_edit_keeps_the_others, test_a_failing_row_of_a_refresh_keeps_the_others,
    test_a_failing_refresh_of_one_call_leaves_other_tables, test_a_retry_leaves_out_a_failed_row_of_another_block,
    test_a_retry_selects_some_failed_rows_of_an_edit, test_another_edit_after_a_failed_one_uses_none_of_its_rows,
)
from scenarios.edits.restored import (
    test_a_whole_undo_restores_groups_windows_and_actors, test_an_undo_behind_a_temporary_table_compares_its_rows,
    test_refresh_of_rows_that_a_filter_pairs_with_its_source, test_a_refresh_reaches_calls_over_historical_rows,
    test_a_cache_rule_reaches_a_call_over_a_spread_from_its_reader,
)


@pytest.mark.parametrize("kind", ["recover", "exhaust", "timeout", "single", "once"])
def test_worker_attempts(repo, kind):
    attempts = 1 if kind == "single" else 2 if kind == "timeout" else 3
    fails = kind in {"exhaust", "single"}
    once = kind == "once"
    params, body = ("", "4") if once else ("x: int", "x")
    expr = "attempt()" if once else "attempt(data.value)"
    deadline = " timeout=1s" if kind == "timeout" else ""
    target = "flow.tlane:answer"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(0.1)
        pipeline(repo, f"""
from "leaf.py" import attempt
let data = [2, 4, 6]
let answer = {expr}
tune answer {{ retries={attempts}{deadline} }}
""", f"""
import socket

def attempt({params}) -> int:
    value = {body}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.settimeout(4)
        channel.sendto(bytes([value]), {witness.getsockname()!r})
        if channel.recv(1) != b"y":
            raise ValueError("controlled failure in attempt")
    return value * 2
""")
        seen, markers = [], []
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(invoke, repo, "run", target, status=3 if fails else 0)
            while not result.done():
                try:
                    data, addr = witness.recvfrom(4)
                except TimeoutError:
                    continue
                seen.append(data[0])
                if data == bytes([4]):
                    markers.append(time.monotonic())
                    if kind == "timeout" and len(markers) == 1:
                        continue
                    if fails or len(markers) < attempts:
                        witness.sendto(b"n", addr)
                        continue
                witness.sendto(b"y", addr)
        run = result.result()
        # An exhausted row is recorded as failed. Its siblings still run.
        expected = [4] * attempts
        if not once:
            expected = [2, *expected, 6]
        assert seen == expected
        for index, (left, right) in enumerate(zip(markers, markers[1:])):
            assert right - left >= (1 if deadline else 0) + 0.1 * (1 << index)
        if fails:
            # The three literal data rows also complete in this run.
            assert run["status"] == "partial" and run["failed_rows"] == 1
            assert run["completed_rows"] == 3 + 2
            assert "controlled failure in attempt" in run["error"]
            assert run["commit"] and invoke(repo, "branch") == []
            kill_isolated_host(repo)
            assert invoke(repo, "status", run["run_id"]) == run
            return
        assert run["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert output == [{"value": n} for n in ([8] if once else [4, 8, 12])]
        kill_isolated_host(repo)
        assert invoke(repo, "run", target)["leases"] == 0
        witness.setblocking(False)
        with pytest.raises(BlockingIOError):
            witness.recv(1)


def test_sync_map_overlaps_calls_and_preserves_input_order(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        pipeline(repo, """
from "leaf.py" import step
let data = [1, 2, 3, 4]
let result = step(data.value)
tune result { concurrency=2 }
""", f"""
import socket

def step(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(6)
        gate.sendto(bytes([x]), {control.getsockname()!r})
        assert gate.recv(4) == b"go"
    return x + 5
""")
        run = invoke(repo, "run", "flow.tlane:result", "--detach")
        peers = dict(control.recvfrom(4) for _ in range(2))
        assert set(peers) == {b"\x01", b"\x02"}
        # Input 1 stays blocked until the other slot has processed 2, 3 and 4.
        for i in (2, 3):
            control.sendto(b"go", peers[bytes([i])])
            data, addr = control.recvfrom(4)
            assert data == bytes([i + 1])
            peers[data] = addr
        for i in (4, 1):
            control.sendto(b"go", peers[bytes([i])])
        assert invoke(repo, "wait", run["run_id"])["status"] == "succeeded"
        output = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:result" ORDER BY _pos')
        assert output == [{"value": i} for i in (6, 7, 8, 9)]


def test_failed_leaf_preserves_independent_target_until_filtered_retry(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import guarded, other
let blocked = guarded()
let good = other()
""", f"""
import socket
import time

def guarded() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind({gate.getsockname()!r})
    return 17

def other() -> int:
    time.sleep(0.25)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto(b"complete", {witness.getsockname()!r})
    return 23
""")
            run = invoke(repo, "run", "flow.tlane", "blocked", "good", "--detach")
            result = invoke(repo, "wait", run["run_id"], status=3)
            assert result["status"] == "partial"
            assert result["failed_rows"] == result["completed_rows"] == 1
            assert witness.recv(64) == b"complete"
            assert invoke(repo, "branch") == []
        kill_isolated_host(repo)
        assert invoke(repo, "wait", run["run_id"], status=3) == result
        fresh = invoke(repo, "retry", "--only-errors", "--filter", "message LIKE '%OSError%'")
        assert fresh["status"] == "succeeded" and fresh["leases"] == 1
        assert fresh["retry_of"] == result["run_id"]
        for name, value in [("good", 23), ("blocked", 17)]:
            assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": value}]
        witness.setblocking(False)
        with pytest.raises(BlockingIOError):
            witness.recv(64)


def test_timed_out_rows_are_failures_and_siblings_still_publish(repo):
    """A deadline is a failed attempt. It never stops an independent branch."""
    pipeline(repo, """
from "leaf.py" import slow, square, other
let data = [1, 2, 3]
let answer = square(data.value)
let stuck = slow()
let good = other()
tune answer, stuck { retries=2, timeout=1s }
""", """
import time

def square(x: int) -> int:
    if x == 2:
        time.sleep(30)
    return x * x

def slow() -> int:
    time.sleep(30)
    return 1

def other() -> int:
    return 23
""")
    started = time.monotonic()
    result = invoke(repo, "run", "flow.tlane", "answer", "stuck", "good", status=3)
    assert time.monotonic() - started < 20
    assert result["status"] == "partial"
    # Three literal data rows, two answer rows and good. A row and stuck fail.
    assert result["failed_rows"] == 2 and result["completed_rows"] == 3 + 2 + 1
    assert "timed out" in result["error"]
    assert invoke(repo, "branch") == []


def test_concurrent_retried_map_overlaps_and_retries_only_failed_rows(repo):
    """concurrency=N still overlaps calls when retries and a deadline apply."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(0.1)
        pipeline(repo, """
from "leaf.py" import fetch
let data = [0, 1, 2, 3, 4, 5, 6, 7]
let answer = fetch(data.value)
tune answer { concurrency = 8, retries = 2, timeout = 2s }
""", f"""
import socket
import time

def fetch(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(8)
        sock.sendto(bytes([x]), {witness.getsockname()!r})
        verdict = sock.recv(1)
    if verdict == b"f":
        raise ValueError("transient")
    if verdict == b"s":
        time.sleep(10)
    time.sleep(0.5)
    return x * 10
""")
        # The observer decides each attempt. A timed-out attempt kills its
        # process, so worker-local state cannot mark the first attempt.
        calls = []
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(invoke, repo, "run", "flow.tlane:answer")
            while not result.done():
                try:
                    data, addr = witness.recvfrom(1)
                except TimeoutError:
                    continue
                calls.append(data[0])
                first = calls.count(data[0]) == 1
                witness.sendto({3: b"f", 5: b"s"}.get(data[0], b"y") if first else b"y", addr)
            run = result.result()
        elapsed = time.monotonic() - started
    assert run["status"] == "succeeded", run
    # Eight overlapped calls, then one retry each for the raised and timed-out rows.
    assert sorted(calls) == [0, 1, 2, 3, 3, 4, 5, 5, 6, 7]
    assert sorted(calls[:8]) == list(range(8))
    assert elapsed < 8
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer" ORDER BY _pos')
    assert rows == [{"value": x * 10} for x in range(8)]


@pytest.mark.parametrize("both_raise", [True, False])
def test_closed_failures_without_valid_partial_are_fatal(repo, both_raise):
    pipeline(repo, """
from "leaf.py" import left, right
let a = left()
let b = right()
""", f"""
def left() -> int:
    {"raise ValueError('first')" if both_raise else "return 7"}

def right() -> int:
    {"raise ValueError('second')" if both_raise else "return 'invalid output'"}
""")
    result = invoke(repo, "run", "flow.tlane", "a", "b", status=1)
    assert result["status"] == "failed" and invoke(repo, "branch") == []
    if both_raise:
        assert result["failed_rows"] == 2 and result["completed_rows"] == 0
        rejected(repo, "retry", "--only-errors", "--filter", "op IS NULL")
        again = invoke(repo, "retry", "--only-errors", "--filter", "op IS NOT NULL", status=1)
        assert again["failed_rows"] == 2 and again["leases"] == 2


def test_literal_refresh_applies_predicate_before_sealing(repo):
    pipeline(repo, "let nums = [3, 5, 7, 9]\n")
    target = "flow.tlane:nums"
    invoke(repo, "run", target)
    for action, expr in [("REFRESH", "_pos < 2"), ("UNREFRESH", "value = 7")]:
        fresh = invoke(repo, "run", target, "--cache", f"{action} {target} WHERE {expr}")
        assert fresh["status"] == "succeeded"
        assert invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos') == [
            {"value": value} for value in (3, 5, 7, 9)
        ]
    branch = invoke(repo, "branch")
    # A runtime SQL error proves the literal path evaluates the selection.
    failed = invoke(repo, "run", target, "--cache", f"REFRESH {target} WHERE 1 / (_pos - 1) = 2", status=1)
    assert failed["status"] == "failed"
    assert invoke(repo, "branch") == branch


def test_excess_diagnostics_still_leave_a_durable_failure(repo):
    pipeline(repo, """
from "leaf.py" import broken
let a = broken(1)
let b = broken(2)
let c = broken(3)
""", """
def broken(x: int) -> int:
    raise RuntimeError(str(x) * 30000)
""")
    failed = invoke(repo, "run", "flow.tlane", "a", "b", "c", status=1)
    assert "diagnostics exceed run limit" in failed["error"]
    kill_isolated_host(repo)
    assert invoke(repo, "status", failed["run_id"]) == failed
    assert invoke(repo, "branch") == []


def test_refresh_of_shared_singleton_and_undo(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import probe
let data = [1]
let answer = probe(data.value)
""", f"""
import socket

def probe(n: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.bind({gate.getsockname()!r})
        except OSError:
            return 42
    return n
""")
        target = "flow.tlane:answer"
        invoke(repo, "run", target)
        assert invoke(repo, "run", target, "--cache", f"KEEP {target}")["leases"] == 0
    for action, expr, value in [("REFRESH", "FALSE", 42), ("REFRESH", "_pos < 1", 1),
                                ("UNREFRESH", "value = 1", 42), ("REFRESH", None, 1),
                                ("UNREFRESH", None, 42)]:
        suffix = "" if expr is None else f" WHERE {expr}"
        invoke(repo, "run", target, "--cache", f"{action} {target}{suffix}")
        assert invoke(repo, "sql", f'SELECT value FROM "{target}"') == [{"value": value}]


def test_worker_lease_enforces_scratch_budget_on_active_call(repo):
    pipeline(repo, """
from "leaf.py" import overfill
let answer = overfill()
""", """
import tempfile
import time

def overfill() -> int:
    with tempfile.NamedTemporaryFile() as output:
        # Sparse: charged by length, beyond any node's free scratch share.
        output.truncate(1 << 40)
        time.sleep(4)
    return 17
""")
    failed = invoke(repo, "run", "flow.tlane:answer", status=1)
    assert "worker exceeded assigned scratch space" in failed["error"]
    assert invoke(repo, "branch") == []
