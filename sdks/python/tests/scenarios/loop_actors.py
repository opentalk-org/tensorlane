"""Actor state and exported ports must advance at the same loop barrier."""

import pytest

from scenarios.shared_actors import COUNT, control, counted, recorded, values
from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke, tree
from scenarios.loop_nesting import refuse_nested_loops


def program(prefix, stop=40):
    return f"""
from "leaf.py" import Count
{prefix}actor count = Count(base=3)
let result = loop(max_iters=8) until second.value >= {stop} {{
    let inc = [2]
    let first = count(inc.value)
    let second = count(first.value)
    return (first, second)
}}
tune result {{ keep_checkpoints = 2 }}
"""


RUN = ("run", "flow.tlane", "result.second", "result.first")


@pytest.mark.parametrize("deterministic", [False, True])
def test_loop_actor_calls(repo, deterministic):
    prefix = "deterministic " if deterministic else ""
    with control() as log:
        source = counted(log)
        for stop in (40, 15):
            pipeline(repo, program(prefix, stop), source)
            current = 3
            expected = [0]
            while current < stop:
                first = current + 2
                current = first * 2
                expected.extend([2, first])
            cold = invoke(repo, *RUN)
            recorded(log, expected)
            assert values(repo, "result.first") == [first]
            assert values(repo, "result.second") == [current]
            warm = invoke(repo, *RUN)
            assert cold["git_sha"] != warm["git_sha"]
            assert (warm["leases"] == warm["completed_rows"] == 0) == deterministic
            recorded(log, [] if deterministic else expected)


def test_loop_actor_retry(repo):
    with control() as log:
        with control() as gate:
            fault = f"""if self.counter == 52:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.bind({gate.getsockname()!r})
        return self.counter"""
            source = counted(log).replace("return self.counter", fault)
            pipeline(repo, program("deterministic "), source)
            failed = invoke(repo, *RUN, status=1)
            assert failed["status"] == "failed"
            recorded(log, [0, 2, 5, 2, 12, 2, 26])
        kill_isolated_host(repo)
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        retried = invoke(repo, "retry", failed["run_id"])
        assert tree(repo, retried["git_sha"]) == tree(repo, failed["git_sha"])
        recorded(log, [2, 26])
        assert values(repo, "result.first") == [26]
        assert values(repo, "result.second") == [52]


def test_loop_actors_separate(repo):
    pipeline(repo, """
from "leaf.py" import Count
deterministic actor a = Count(base=5)
deterministic actor b = Count(base=5)
let result = loop(max_iters=3) {
    let raw = [1, 2]
    let unused_rows: int = []
    let empty = a(unused_rows.value)
    let first = a(raw.value)
    let second = b(first.value)
    return (first, second, empty)
}
""", COUNT)
    args = (*RUN, "result.empty")
    assert invoke(repo, *args)["leases"] > 0
    a = b = 5
    for _ in range(3):
        first, second = [], []
        for v in [1, 2]:
            a += v
            first.append(a)
            b += a
            second.append(b)
    assert values(repo, "result.first") == first
    assert values(repo, "result.second") == second
    assert values(repo, "result.empty") == []
    assert invoke(repo, *args)["leases"] == 0


def test_loop_actor_outer_chain(repo):
    with control() as log:
        source = counted(log)
        prefix = """
from "leaf.py" import Count
deterministic actor a = Count(base=2)
deterministic actor b = Count(base=2)
let inc = [3]
let start = a(inc.value)
let other = b(start.value)
let result = loop(max_iters=2) {
    let first = a(inc.value)
    let second = b(first.value)
    return (first, second)
}
"""
        pipeline(repo, prefix, source)
        invoke(repo, *RUN)
        assert values(repo, "result.first") == [11]
        assert values(repo, "result.second") == [26]
        recorded(log, [0, 3, 0, 5, 3, 8, 3, 11])
        kill_isolated_host(repo)
        pipeline(repo, prefix + """
let next = a(inc.value)
let last = b(next.value)
""", source)
        args = ("run", "flow.tlane:last")
        assert invoke(repo, *args)["leases"] == 2
        assert values(repo, "next") == [14]
        assert values(repo, "last") == [40]
        recorded(log, [3, 14])
        assert invoke(repo, *args)["leases"] == 0
        recorded(log, [])


def test_loop_actor_empty_import(repo):
    with control() as log:
        pipeline(repo, """
from "leaf.py" import Count
external records: { key id:int, x:int }
deterministic actor count = Count(base=3)
let pre = count(records.x)
let result = loop(max_iters=2) {
    let seed = [2]
    let first = count(seed.value)
    let second = count(records.x)
    return (first,second)
}
let after = count(result.first.value)
""", counted(log))
        args = ("run", "flow.tlane", "after", "pre", "result.first", "result.second")
        assert invoke(repo, *args)["leases"] == 3
        assert values(repo, "pre") == values(repo, "result.second") == []
        assert values(repo, "result.first") == [7]
        assert values(repo, "after") == [14]
        recorded(log, [0, 2, 2, 7])
        kill_isolated_host(repo)
        assert invoke(repo, *args)["leases"] == 0
        recorded(log, [])


def test_loop_attempt_restores_only_failed_declaration(repo):
    with control() as log, control() as gate:
        source = counted(log).replace("return self.counter", f"""
        if x == 9:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.settimeout(4)
                probe.sendto(bytes([self.counter]), {gate.getsockname()!r})
                if probe.recv(1) != b"y":
                    raise RuntimeError("failed after sibling advanced")
        return self.counter""")
        pipeline(repo, """
from "leaf.py" import Count
deterministic actor a = Count(base=5)
deterministic actor b = Count(base=10)
let result = loop(max_iters=3) {
    let item = [2]
    let first = a(item.value)
    let second = b(first.value)
    return (first, second)
}
tune result.second { retries=2 }
""", source)
        task = invoke(repo, *RUN, "--detach")
        for reply in [b"n", b"y"]:
            value, peer = gate.recvfrom(4)
            assert value == bytes([26])
            gate.sendto(reply, peer)
        done = invoke(repo, "wait", task["run_id"])
        assert done["status"] == "succeeded", done
        recorded(log, [0, 2, 0, 7, 2, 9, 9, 2, 11])
        assert values(repo, "result.first") == [11]
        assert values(repo, "result.second") == [37]


def test_a_nested_loop_keeps_the_state_of_its_actor(repo):
    # Every outer iteration started the inner loop from a new actor. Loops
    # inside loops are refused now.
    leaf = """
class Sum:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total
"""
    refuse_nested_loops(repo, """
from "leaf.py" import Sum
deterministic actor acc = Sum(start = 0)
let one = [1]
let pre = acc(one.value)
let out = loop(max_iters = 2) {
  let deep = loop(max_iters = 2) {
    let v = acc(one.value)
    return v
  }
  return deep
}
let post = acc(one.value)
""", leaf)


def test_three_nested_loops_and_a_nested_loop_with_several_tables(repo):
    # The innermost loop read the middle one's calls of the first outer
    # iteration, and a nested loop with several tables had no port itself.
    refuse_nested_loops(repo, """
from "leaf.py" import Sum, inc, total
deterministic actor acc = Sum(start = 0)
let one = [1]
let calls = loop(max_iters = 4) until sum.value >= 3 {
    let mid = loop(max_iters = 1) {
        let a = acc(one.value)
        let deep = loop(max_iters = 1) {
            let v = inc(a.value)
            return v
        }
        return deep
    }
    let sum = total(mid.value group all)
    return sum
}
let fed = loop(max_iters = 3) {
    let state = [...one, ...mid]
    let mid = loop(max_iters = 1) {
        let a = inc(state.value)
        let deep = loop(max_iters = 1) {
            let v = inc(a.value)
            return v
        }
        return deep
    }
    return state
}
let several = loop(max_iters = 3) until mid.b.value >= 100 {
    let mid = loop(max_iters = 1) {
        let a = inc(one.value)
        let b = inc(a.value)
        return (a, b)
    }
    let last = inc(mid.b.value)
}
let after = inc(several.mid.b.value)
let picked = loop(max_iters = 1) {
    let mid = loop(max_iters = 1) {
        let a = inc(one.value)
        let b = inc(a.value)
    }
    return mid
}
""", """
class Sum:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total

def inc(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return sum(xs)
""")
