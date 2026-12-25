"""Invocation shapes: actors over physical vectors, cogroups and loop expansions,
composite emitted keys and empty ports.

Each case compares actual rows and, where the store exposes it, the state
journal behind the proof. Physical vector width must never change results,
transition identity or cache hits; only its boundaries record states.
"""
import socket

import pytest

from scenarios.actors import journals
from scenarios.shared_actors import control, values
from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke

RUNNING = """
class Running:
    def __init__(self, base: int):
        self.total = base

    def __call__(self, xs: list[int]) -> list[int]:
        out = []
        for x in xs:
            self.total += x
            out.append(self.total)
        return out
"""


def vector_program(prefix, width):
    return f"""
from "leaf.py" import Running
{prefix}actor running = Running(base=10)
let data = [1, 2, 3, 4, 5, 6, 7]
let totals = running(data.value, @batch<={width})
let later = running(data.value, @batch<=4)
"""


def boundaries(repo, commit):
    found = {}
    for _, states in journals(repo / ".tensorlane", commit):
        found[states[0]["total"]] = [s and s["total"] for s in states]
    return found


@pytest.mark.parametrize("deterministic", [False, True])
def test_vector_actor_boundaries(repo, deterministic):
    prefix = "deterministic " if deterministic else ""
    pipeline(repo, vector_program(prefix, 3), RUNNING)
    run = ("run", "flow.tlane", "totals", "later")
    cold = invoke(repo, *run)
    assert cold["status"] == "succeeded"
    expected = [11, 13, 16, 20, 25, 31, 38]
    assert values(repo, "totals") == expected
    # The second call site continues from the first site's final state.
    assert values(repo, "later") == [39, 41, 44, 48, 53, 59, 66]
    assert boundaries(repo, cold["commit"]) == {
        10: [10, None, None, 16, None, None, 31, 38],
        38: [38, None, None, None, 48, None, None, 66],
    }
    # Width is physical: retuning keeps identities, results and cache hits.
    pipeline(repo, vector_program(prefix, 2), RUNNING)
    warm = invoke(repo, *run)
    assert warm["status"] == "succeeded"
    assert values(repo, "totals") == expected
    assert (warm["leases"] == warm["completed_rows"] == 0) == deterministic
    if not deterministic:
        assert boundaries(repo, warm["commit"])[10] == [10, None, 13, None, 20, None, 31, 38]


def test_vector_actor_expansion(repo):
    pipeline(repo, """
from "leaf.py" import Stamp
deterministic actor stamp = Stamp()
let counts = [2, 0, 1, 3]
let children = stamp(counts.value, @batch<=3)
""", """
class Stamp:
    def __init__(self):
        self.seq = 0

    def __call__(self, counts: list[int]) -> list[list[int]]:
        out = []
        for count in counts:
            self.seq += 1
            out.append([self.seq] * count)
        return out
""")
    cold = invoke(repo, "run", "flow.tlane:children")
    assert cold["status"] == "succeeded"
    assert values(repo, "children") == [1, 1, 3, 4, 4, 4]
    (_, states), = journals(repo / ".tensorlane", cold["commit"])
    assert [s and s["seq"] for s in states] == [0, None, None, 3, 4]
    kill_isolated_host(repo)
    assert invoke(repo, "run", "flow.tlane:children")["leases"] == 0


def test_cogroup_actor_key_order(repo):
    pipeline(repo, """
from "leaf.py" import Ledger
let orders = [{owner: "ada", amount: 4}, {owner: "ben", amount: 1}, {owner: "ada", amount: 2}]
let pays = [{uid: "cam", amount: 10}, {uid: "ada", amount: 3}]
deterministic actor ledger = Ledger()
let balances = ledger(orders.amount, pays.amount cogroup by orders.owner == pays.uid)
""", """
from typing import Iterator

class Ledger:
    def __init__(self):
        self.total = 0

    def __call__(self, orders: list[int], pays: Iterator[int]) -> int:
        self.total += sum(orders) - sum(pays)
        return self.total
""")
    cold = invoke(repo, "run", "flow.tlane:balances")
    assert cold["status"] == "succeeded"
    rows = invoke(repo, "sql", 'select owner, value from "flow.tlane:balances" order by _pos')
    assert [(r["owner"], r["value"]) for r in rows] == [("ada", 3), ("ben", 4), ("cam", -6)]
    (_, states), = journals(repo / ".tensorlane", cold["commit"])
    assert [s["total"] for s in states] == [0, 3, 4, -6]
    assert invoke(repo, "run", "flow.tlane:balances")["leases"] == 0


SPLIT = """
from typing import Iterator

class Split:
    def __init__(self):
        self.seq = 0

    def __call__(self, n: int) -> list[int]:
        self.seq += 1
        return [self.seq] * n


class Batched:
    def __init__(self):
        self.seq = 0

    def __call__(self, ns: list[int]) -> list[list[int]]:
        out = []
        for n in ns:
            self.seq += 1
            out.append([self.seq] * n)
        return out


class Tick:
    def __init__(self):
        self.seq = 0

    def __call__(self) -> Iterator[int]:
        self.seq += 1
        yield from [self.seq] * 2
"""


@pytest.mark.parametrize("vector", [False, True])
def test_loop_actor_expansions(repo, vector):
    op, call = ("Batched", "split(sizes.value, @batch<=2)") if vector else ("Split", "split(sizes.value)")
    pipeline(repo, f"""
from "leaf.py" import {op}, Tick
deterministic actor split = {op}()
deterministic actor tick = Tick()
let result = loop(max_iters=3) {{
    let sizes = [3, 0, 1]
    let parts = {call}
    let ticks = tick()
    return (parts, ticks)
}}
""", SPLIT)
    run = ("run", "flow.tlane", "result.parts", "result.ticks")
    cold = invoke(repo, *run)
    assert cold["status"] == "succeeded"
    # Three calls per iteration emit four rows (one parent is empty), and one
    # source call emits two rows. Emitted rows never stand in for calls.
    assert values(repo, "result.parts") == [7, 7, 7, 9]
    assert values(repo, "result.ticks") == [3, 3]
    kill_isolated_host(repo)
    warm = invoke(repo, *run)
    assert warm["leases"] == warm["completed_rows"] == 0


def test_vector_actor_failure_replay(repo):
    with control() as gate:
        code = RUNNING.replace("        return out", f"""        import socket
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
            channel.settimeout(4)
            channel.sendto(bytes([xs[0]]), {gate.getsockname()!r})
            if channel.recv(1) != b"y":
                raise ValueError("after mutation")
        return out""")
        pipeline(repo, """
from "leaf.py" import Running
deterministic actor running = Running(base=10)
let data = [1, 2, 3, 4, 5]
let totals = running(data.value, @batch<=2)
tune totals { retries = 2 }
""", code)
        task = invoke(repo, "run", "flow.tlane:totals", "--detach")
        seen = []
        # Fail the second vector once, after it has mutated the actor.
        while len(seen) < 16:
            try:
                actual, endpoint = gate.recvfrom(1)
            except socket.timeout:
                break
            seen.append(actual[0])
            gate.sendto(b"n" if actual[0] == 3 and seen.count(3) == 1 else b"y", endpoint)
        assert seen.count(3) == 2 and seen[-1] == 5, seen
        done = invoke(repo, "wait", task["run_id"])
        assert done["status"] == "succeeded"
        # Rows and journal equal a clean run: no half-applied vector survives.
        assert values(repo, "totals") == [11, 13, 16, 20, 25]
        (_, states), = journals(repo / ".tensorlane", done["commit"])
        assert [s and s["total"] for s in states] == [10, None, 13, None, 20, 25]


KEYED = """
from collections.abc import Iterator
from ops._types import Edge

def build_edges(tos: list[str], weights: Iterator[int]) -> list[Edge]:
    weight = sum(weights)
    return [Edge(src=to, dst=to + "!", weight=weight) for to in tos]

def partition(xs: list[int]) -> tuple[list[int], list[int]]:
    return [x for x in xs if x >= 0], [x for x in xs if x < 0]
"""


KEYED_PROGRAM = """
from "leaf.py" import build_edges, partition
type Edge { src: str, dst: str, weight: int }
external links: { key lid: int, id: str, to: str }
let owners = [{owner: "x", w: 2}, {owner: "y", w: 3}]
let edges = build_edges(links.to, owners.w cogroup by links.id == owners.owner, @key=["src", "dst"])
let numbers = [3, 0, 8]
let (kept, negative) = partition(numbers.value group all)
"""


def rows(repo, query):
    return invoke(repo, "sql", query)


def test_composite_cogroup_keys(repo):
    import tensorlane as tl

    pipeline(repo, KEYED_PROGRAM, KEYED)
    links = tl.connect(repo).table("flow.tlane:links")
    links.append([dict(lid=0, id="x", to="y"), dict(lid=1, id="x", to="z"), dict(lid=2, id="q", to="y")])
    run = ("run", "flow.tlane", "edges", "kept", "negative")
    cold = invoke(repo, *run)
    assert cold["status"] == "succeeded"
    edges = rows(repo, 'select _id, id, src, dst, weight from "flow.tlane:edges" order by _pos')
    # Keys start with the leftmost grouping column. Two invocations may emit
    # the same (src, dst); the missing left side of "y" emits nothing.
    assert [(r["id"], r["src"], r["dst"], r["weight"]) for r in edges] == [
        ("x", "y", "y!", 2), ("x", "z", "z!", 2), ("q", "y", "y!", 0),
    ]
    assert len({r["_id"] for r in edges}) == 3
    assert [r["value"] for r in rows(repo, 'select value from "flow.tlane:kept" order by _pos')] == [3, 0, 8]
    # A verified empty port is a table with zero rows, not a missing result.
    assert rows(repo, 'select value from "flow.tlane:negative"') == []
    kill_isolated_host(repo)
    warm = invoke(repo, *run)
    assert (warm["leases"], warm["completed_rows"]) == (0, 0)

    # Reordering a group's members keeps each keyed child's identity, and an
    # unchanged group keeps its children too.
    links.delete([dict(lid=0)])
    links.append([dict(lid=3, id="x", to="y")])
    assert invoke(repo, *run)["status"] == "succeeded"
    moved = rows(repo, 'select _id, id, src from "flow.tlane:edges" order by _pos')
    before = {(r["id"], r["src"]): r["_id"] for r in edges}
    assert {(r["id"], r["src"]): r["_id"] for r in moved} == before, (moved, edges)

    # One invocation emitting the same composite key twice fails the run.
    links.append([dict(lid=4, id="x", to="y")])
    failed = invoke(repo, *run, status=1)
    assert failed["status"] == "failed"
