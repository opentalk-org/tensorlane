"""Which table a loop state is."""
import pytest

from sdk_project import pipeline
from sdk_retry import invoke
from scenarios.loop_nesting import refuse_nested_loops


@pytest.mark.parametrize("shown", ["negate", "label"])
def test_a_loop_state_is_not_taken_from_another_table_with_its_rows(repo, shown):
    # Both tables spread the same rows. The state read the columns of the
    # first one: 1, 0, 1, 2 without any error.
    pipeline(repo, f"""
from "leaf.py" import inc, {shown}
let start = [1]
let out = loop(max_iters = 3) {{
    let report = [...start, ...grown] extend {{ shown = {shown}(report.value) }} pick {{ shown }}
    let state = [...start, ...grown]
    let grown = inc(state.value)
    return (report, state)
}}
""", """
def inc(x: int) -> int:
    return x + 1

def negate(x: int) -> int:
    return -x

def label(x: int) -> str:
    return f"n{x}"
""")
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    state = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out.state" ORDER BY _pos')
    assert [row["value"] for row in state] == [1, 2, 3, 4]
    report = invoke(repo, "sql", 'SELECT shown FROM "flow.tlane:out.report" ORDER BY _pos')
    assert [row["shown"] for row in report] == [-x if shown == "negate" else f"n{x}" for x in (1, 2, 3, 4)]


@pytest.mark.parametrize("seed", ["start", "other"])
@pytest.mark.parametrize("called", [False, True])
def test_a_nested_loop_tells_its_state_from_the_outer_one(repo, seed, called):
    # Equal seeds made both states one table: the sum was 3, of `own`. Loops
    # inside loops are refused now, also behind a function.
    inner = f"""loop(max_iters = 2) {{
        let own = [...{seed}, ...next_own]
        let next_own = inc(own.value)
        let seen = total(state.value group all)
        return seen
    }}"""
    # The same through a function, whose scope lies between the loops.
    function = f"fn sums(state) {{\n    let inner = {inner}\n    return inner\n}}" if called else ""
    refuse_nested_loops(repo, f"""
from "leaf.py" import inc, total
let start = [1]
let other = [1]
{function}
let out = loop(max_iters = 3) {{
    let state = [...start, ...grown]
    let grown = inc(state.value)
    let inner = {"sums(state)" if called else inner}
}}
""", """
def inc(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return sum(xs)
""")
