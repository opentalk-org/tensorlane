"""Finite feedback, conditional termination and sealed recovery through the CLI."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke, tree
from scenarios.loop_nesting import refuse_nested_loops


def history(repo, stop, *, seed=1, keep=1, python="def total(xs: list[int]) -> int: return sum(xs)"):
    pipeline(repo, f"""
from "leaf.py" import total
let seed = [{seed}]
let series = loop{stop} {{
    let history = [...seed, ...next_value]
    let next_value = total(history.value group all)
    return history
}}
tune series {{ keep_checkpoints = {keep} }}
""", python)


def results(repo):
    rows = invoke(repo, "sql", 'select value from "flow.tlane:series" order by _pos')
    return [r["value"] for r in rows]


def test_loop_feedback_and_changed_stop(repo):
    target = "flow.tlane:series"
    for stop, seed, expected in [
        ("(max_iters = 3)", 1, [1, 3]),
        ("(max_iters = 8) until next_value.value >= 2", 1, [1, 2]),
        (" until (next_value.value + 1) * 2 > 9", 1, [1, 4]),
        ("(max_iters = 5) until next_value.value > 3", 2, [2, 4]),
    ]:
        history(repo, stop, seed=seed)
        cold = invoke(repo, "run", target)
        assert cold["leases"] > 0
        assert results(repo) == expected
        hot = invoke(repo, "run", target)
        assert hot["leases"] == hot["completed_rows"] == 0
        assert hot["git_sha"] != cold["git_sha"]
        assert results(repo) == expected


def test_loop_retry_last_sealed_snapshot(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as log:
        log.bind(("127.0.0.1", 0))
        log.settimeout(3)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as block:
            block.bind(("127.0.0.1", 0))
            history(repo, "(max_iters=4)", python=f"""
import socket

def total(xs: list[int]) -> int:
    result = sum(xs)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes([result]), {log.getsockname()!r})
        if result == 3:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
                gate.bind({block.getsockname()!r})
    return result
""")
            failed = invoke(repo, "run", "flow.tlane:series", status=1)
            assert failed["status"] == "failed"
            assert [log.recv(1)[0] for _ in range(3)] == [1, 2, 3]
        assert retained(repo, failed)==[2]
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        retried = invoke(repo, "retry", "--workers", "1")
        assert retried["retry_of"] == failed["run_id"]
        assert [log.recv(1)[0] for _ in range(2)] == [3, 4]
        log.setblocking(False)
        assert tree(repo, retried["git_sha"]) == tree(repo, failed["git_sha"])
        assert results(repo) == [1, 4]
        with pytest.raises(BlockingIOError):
            log.recv(1)


def test_loop_stop_requires_exact_boolean_even_at_bound(repo):
    pipeline(repo, """
from "leaf.py" import positive
let seed = [1, 2]
let series = loop(max_iters=1) until flags.value {
    let flags = positive(seed.value)
    return flags
}
""", "def positive(x:int) -> bool: return x > 0")
    failed = invoke(repo, "run", "flow.tlane:series", status=1)
    assert "until" in str(failed)


def retained(repo, run):
    """Read live checkpoint links through the run record, independently of planner or resume."""
    from contextlib import closing
    import json
    import sqlite3

    path = repo / ".tensorlane/catalog/catalog.sqlite"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        def read(table, key):
            (body,) = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchone()
            return json.loads(body)

        record = read("runs", run["run_id"])
        ((unit, root),) = read("pages", record["loops"])["Leaf"].items()
        ring = read("pages", root)
        seals = [read("pages", key) for key in read("pages", ring["slots"])["Leaf"].values()]
        for seal in seals:
            assert seal["unit"] == unit
            assert set(seal["roots"]) == {"0", "1"}
            assert seal["roots"]["0"]["rows"] == 2 and seal["roots"]["1"]["rows"] == 1
        iterations = sorted(seal["iteration"] for seal in seals)
        assert ring["sealed"] == iterations[-1]
        return iterations


def test_loop_checkpoint_limit_and_exports(repo):
    history(repo, "(max_iters=5)", keep=2)
    cold = invoke(repo, "run", "flow.tlane:series")
    assert results(repo) == [1, 5]
    assert retained(repo, cold) == [3, 4]
    hot = invoke(repo, "run", "flow.tlane:series")
    assert hot["leases"] == 0
    assert retained(repo, cold) == [3, 4]


def test_loop_inline_and_tuple(repo):
    pipeline(repo, """
let run = loop(max_iters=4) until (x.value == 7 && ok.value) {
    let x = [7]
    let ok = [true]
    return (x, ok)
}
""")
    cold = invoke(repo, "run", "flow.tlane", "run.x", "run.ok")
    assert cold["leases"] == 1
    assert invoke(repo, "sql", 'select value from "flow.tlane:run.x"') == [{"value": 7}]
    assert invoke(repo, "sql", 'select value from "flow.tlane:run.ok"') == [{"value": True}]
    assert invoke(repo, "run", "flow.tlane", "run.x", "run.ok")["leases"] == 0


def test_a_loop_shares_an_operation_with_the_graph_around_it(repo):
    # The shared call was planned twice, which stopped the planner. A loop that
    # ends early must also leave the calls that others still need.
    pipeline(repo, """
from "leaf.py" import inc, total
let start = [3, 4]
let grown = loop(max_iters = 2) {
    let state = [...start, ...next]
    let next = inc(state.value)
    return next
}
let once = inc(start.value)
let sum = total(start.value group all)
let brief = loop(max_iters = 4) until next.value > 0 {
    let state = [...start, ...next]
    let next = total(state.value group all)
    return next
}
let long = loop(max_iters = 4) until next.value > 20 {
    let state = [...start, ...next]
    let next = total(state.value group all)
    return next
}
let grouped = [...start, ...sum]
let again = total(grouped.value group all)
let final = loop(max_iters = 2) {
    temp let state = [...start, ...next]
    let next = total(state.value group all)
    return next
}
""", """
def inc(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return sum(xs)
""")
    run = invoke(repo, "run", "flow.tlane")
    assert run["status"] == "succeeded", run
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    expected = {
        "grown": [4, 5, 5, 6], "once": [4, 5], "sum": [7], "again": [14],
        "brief": [7], "long": [21], "final": [14],
    }
    for name, rows in expected.items():
        found = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in found] == rows, name


def test_a_loop_reads_outside_tables_and_exports_several(repo):
    pipeline(repo, """
from "leaf.py" import inc, total, scale
let left = [1, 2]
let right = [10]
let both = loop(max_iters = 2) {
    let rows = [...left, ...right]
    let sum = total(rows.value group all)
    return (rows, sum)
}
let once = loop(max_iters = 1) {
    let rows = [...left, ...right]
    let sum = total(rows.value group all)
    return sum
}
let scaled = loop(max_iters = 3) until sum.value >= 1000 {
    let state = [...left, ...next]
    let next = scale(state.value, latest(right.value))
    let sum = total(next.value group all)
    return next
}
let steps = loop(max_iters = 3) {
    let state = [...left, ...a]
    let a = inc(state.value)
    let b = inc(a.value)
    return (a, b)
}
""", """
def inc(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return sum(xs)

def scale(x: int, by: int) -> int:
    return x * by
""")
    # A whole file with a loop that returns two tables had no sealed target.
    assert invoke(repo, "run", "flow.tlane:steps")["status"] == "succeeded"
    # Iteration 2 with `until` and `latest` ended in `PlanStale`.
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    state, a = [1, 2], None
    for _ in range(3):
        a = [x + 1 for x in state]
        state = [1, 2, *a]
    rows, scaled = [1, 2], None
    for _ in range(3):
        scaled = [x * 10 for x in rows]
        rows = [1, 2, *scaled]
    expected = {
        # Without a writer in the body, iteration 1 read only `left`.
        "both.rows": [1, 2, 10], "both.sum": [13], "once": [13],
        "scaled": scaled, "steps.a": a, "steps.b": [x + 1 for x in a],
    }
    for name, values in expected.items():
        found = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in found] == values, name


LOOP_LEAF = """
def inc(x: int) -> int:
    return x + 1

def largest(xs: list[int]) -> int:
    return max(xs)
"""


def test_equal_nested_loops(repo):
    # The second loop replaced the nested loop that the first one was running.
    # Loops inside loops are refused now.
    body = """
    let state = [...start, ...inner]
    let top = largest(state.value group all)
    let inner = loop(max_iters = 2) {
        let values = [...top, ...next]
        let best = largest(values.value group all)
        let next = inc(best.value)
        return next
    }
    return top
}"""
    refuse_nested_loops(repo, f"""
from "leaf.py" import inc, largest
let start = [0]
let low = loop(max_iters = 4) until top.value >= 3 {{{body}
let high = loop(max_iters = 4) until top.value >= 5 {{{body}
""", LOOP_LEAF)


def test_temp_tables_in_loops(repo):
    # `temp` tables waited for a reader that never came.
    pipeline(repo, """
from "leaf.py" import inc, largest
let seeds = [9, 17]
temp let raised = inc(seeds.value)
let outer = loop(max_iters = 2) {
    let state = [...raised, ...next]
    let top = largest(state.value group all)
    let next = inc(top.value)
    return next
}
let unread = loop(max_iters = 3) until top.value >= 18 {
    let state = [...seeds, ...next]
    temp let top = largest(state.value group all)
    let next = inc(top.value)
    temp let spare = inc(state.value)
    return next
}
""", LOOP_LEAF)
    run = invoke(repo, "run", "flow.tlane")
    assert run["status"] == "succeeded", run
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    for name, value in {"outer": 20, "unread": 19}.items():
        assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": value}], name


def test_a_later_iteration_reads_a_temp_table_outside_the_loop_state(repo):
    # The table does not depend on the loop, so only iteration 1 computes it.
    # With `until` it was gone before iteration 2 was planned.
    pipeline(repo, """
from "leaf.py" import inc, add
let start = [1]
let out = loop(max_iters = 9) until sum.value >= 9 {
    let state = [...start, ...sum]
    temp let base = inc(start.value)
    let sum = add(base.value, state.value cogroup all)
    return sum
}
""", """
def inc(x: int) -> int:
    return x + 1

def add(base: list[int], xs: list[int]) -> int:
    return sum(base) + sum(xs)
""")
    run = invoke(repo, "run", "flow.tlane")
    assert run["status"] == "succeeded", run
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"') == [{"value": 9}]


def test_loop_states_read_each_others_previous_rows(repo):
    # A state that spread another one read its rows of the same iteration,
    # but only when that one was declared first.
    first, second = "let a = [...one, ...next]", "let b = [...hundred, ...a]"
    body = "let next = inc(a.value)\n    return (a, b)"
    pipeline(repo, f"""
from "leaf.py" import inc
let one = [1]
let hundred = [100]
let forward = loop(max_iters = 2) {{
    {first}
    {second}
    {body}
}}
let reverse = loop(max_iters = 2) {{
    {second}
    {first}
    {body}
}}
let crossed = loop(max_iters = 2) {{
    let a = [...one, ...b]
    let b = [...hundred, ...a]
    return (a, b)
}}
""", "def inc(x: int) -> int: return x + 1")
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    for name, a, b in [
        ("forward", [1, 2, 3], [100, 1, 2]),
        ("reverse", [1, 2, 3], [100, 1, 2]),
        ("crossed", [1, 100, 1], [100, 1, 100]),
    ]:
        for port, expected in [("a", a), ("b", b)]:
            rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}.{port}" ORDER BY _pos')
            assert [row["value"] for row in rows] == expected, (name, port)


@pytest.mark.parametrize("stateful", [False, True])
def test_a_loop_with_a_nested_loop_stops_sooner(repo, stateful):
    # The nested loops of the iterations beyond the new stop stayed in the
    # plan, and the run failed. Loops inside loops are refused now.
    call = "acc" if stateful else "after"
    actor = "deterministic actor acc = After()" if stateful else ""
    refuse_nested_loops(repo, f"""
from "leaf.py" import after, After
{actor}
let zero = [0]
let out = loop(max_iters = 8) until deep.value >= 5 {{
    let state = [...zero, ...deep]
    let deep = loop(max_iters = 2) {{
        let v = {call}(state.value group all)
        return v
    }}
    return deep
}}
""", """
def after(xs: list[int]) -> int:
    return max(xs) + 1

class After:
    def __call__(self, xs: list[int]) -> int:
        return max(xs) + 1
""")
