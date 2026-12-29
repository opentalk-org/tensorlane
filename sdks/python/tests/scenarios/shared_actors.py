"""One declaration, multiple ordered call sites. Compare actual journals and row values."""
import socket

import pytest
import tensorlane as tl

from scenarios.actors import journals
from sdk_project import pipeline, repo
from sdk_retry import invoke


COUNT = """
class Count:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
"""


def values(repo, name):
    return [r["value"] for r in invoke(repo, "sql", f'select value from "flow.tlane:{name}" order by _pos')]


@pytest.mark.parametrize("deterministic", [False, True])
def test_actor_shared_calls_serialized_once_in_source_order(repo, deterministic):
    prefix = "deterministic " if deterministic else ""
    pipeline(repo, f"""
from "leaf.py" import Count
{prefix}actor count = Count(base=5)
{prefix}actor separate = Count(base=5)
let numbers = [1,2,3]
let more = [7,11]
let first = count(numbers.value)
let independent = separate(numbers.value)
let second = count(more.value)
let again = count(numbers.value)
let alias = second
""", COUNT)
    args = ("run", "flow.tlane", "again", "alias", "second", "first", "independent")
    cold = invoke(repo, *args)
    assert cold["status"] == "succeeded", cold
    assert values(repo, "first") == values(repo, "independent") == [6, 8, 11]
    assert values(repo, "second") == values(repo, "alias") == [18, 29]
    assert values(repo, "again") == [30, 32, 35]
    events = list(journals(repo / ".tensorlane", cold["commit"]))
    assert len({k for k, _ in events}) == 2 and len(events) == 4
    expected = [[5, 6, 8, 11], [5, 6, 8, 11], [11, 18, 29], [29, 30, 32, 35]]
    assert sorted([[s["counter"] for s in log] for _, log in events]) == expected
    other = invoke(repo, *args)
    work = (other["leases"], other["completed_rows"])
    assert work == ((0, 0) if deterministic else (4, 11)), other
    assert values(repo, "again") == [30, 32, 35]


def test_actor_result_only_changes_when_previous_hidden_state_changes(repo):
    pipeline(repo, """
from "leaf.py" import Count
deterministic actor counter = Count(base=5)
external records: { key id: str, x: int }
let control = [100,100]
let hidden = counter(records.x)
let final = counter(control.value)
""", COUNT.replace("return self.counter", "return self.counter if x == 100 else 0"))
    src = tl.connect(repo).table("flow.tlane:records")
    src.append({"id": "test", "x": 1})
    args = ("run", "flow.tlane:final")
    invoke(repo, *args)
    assert values(repo, "final") == [106, 206]
    assert values(repo, "hidden") == [0]
    src.upsert({"id": "test", "x": 7})
    invoke(repo, "run", "flow.tlane:hidden")
    invoke(repo, *args)
    assert values(repo, "hidden") == [0]
    assert values(repo, "final") == [112, 212]
    hit = invoke(repo, *args)
    assert (hit["leases"], hit["completed_rows"]) == (0, 0)


def control():
    stream = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    stream.bind(("127.0.0.1", 0))
    stream.settimeout(4)
    return stream


def counted(log):
    return f"""
import socket

def observed(x: int) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.sendto(bytes([x]), {log.getsockname()!r})
""" + COUNT.replace("self.counter = base", "observed(0)\n        self.counter = base").replace(
        "self.counter += x", "observed(x)\n        self.counter += x")


def recorded(stream, expected):
    assert [stream.recv(2)[0] for _ in expected] == expected
    stream.setblocking(False)
    with pytest.raises(BlockingIOError):
        stream.recv(2)
    stream.settimeout(4)


def test_actor_cached_parent_changed_tail_and_constructor_once(repo):
    with control() as log:
        pipeline(repo, """
from "leaf.py" import Count
deterministic actor count = Count(base=6)
let start = [2,3]
external rows: { key id: str, x: int }
let first = count(start.value)
let next = count(rows.x)
let ignored = count(start.value)
""", counted(log))
        src = tl.connect(repo).table("flow.tlane:rows")
        src.append([{"id": "test", "x": 7}, {"id": "keep", "x": 13}])
        invoke(repo, "run", "flow.tlane:first")
        recorded(log, [0, 2, 3])
        for x in [7, 17]:
            if x == 17:
                src.upsert({"id": "test", "x": 17})
            info = invoke(repo, "run", "flow.tlane:next")
            assert (info["leases"], info["completed_rows"]) == (1, 2), info
            assert values(repo, "next") == [11 + x, 24 + x]
            recorded(log, [x, 13])
            assert invoke(repo, "run", "flow.tlane:next")["leases"] == 0
            recorded(log, [])


def test_actor_shared_late_failure_and_retry(repo):
    with control() as log, control() as stop:
        code = counted(log).replace("observed(x)", f"""if x == 11:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
                gate.bind({stop.getsockname()!r})
        observed(x)""")
        pipeline(repo, """
from "leaf.py" import Count
deterministic actor count = Count(base=1)
let numbers = [2,3]
let more = [7,11]
let first = count(numbers.value)
let next = count(more.value)
""", code)
        task = invoke(repo, "run", "flow.tlane:next", status=1)
        assert task["status"] == "failed" and invoke(repo, "branch") == [], task
        recorded(log, [0, 2, 3, 7])
        stop.close()
        (repo / "leaf.py").write_text("raise RuntimeError('wrong source')\n")
        retry = invoke(repo, "retry", task["run_id"])
        assert retry["status"] == "succeeded" and retry["retry_of"] == task["run_id"]
        assert (retry["leases"], retry["completed_rows"]) == (1, 2), retry
        recorded(log, [7, 11])
        assert values(repo, "first") == [3, 6]
        assert values(repo, "next") == [13, 24]


def test_actor_waiting_does_not_block_independent_and_no_early_successor(repo):
    with control() as active:
        pipeline(repo, """
from "leaf.py" import Count, sibling
actor sum = Count(base=1)
let x = [2,3]
let y = [6,7]
let first = sum(x.value)
let other = sibling(y.value)
let last = sum(y.value)
""", f"""
import socket

def signal(value: int) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(bytes([value]), {active.getsockname()!r})
        if value == 2:
            if gate.recv(1) != b"Y":
                raise RuntimeError("aborted")

def sibling(x: int) -> int:
    signal(2*x)
    return x*x
""" + COUNT.replace("self.counter += x", "signal(x)\n        self.counter += x"))
        job = invoke(repo, "run", "flow.tlane", "last", "other", "--detach")
        signals = {}
        try:
            for _ in range(3):
                value, peer = active.recvfrom(4)
                signals[value[0]] = peer
            assert set(signals) == {2, 12, 14}
            assert invoke(repo, "status", job["run_id"])["status"] == "running"
            assert invoke(repo, "branch") == []
        finally:
            if 2 in signals:
                active.sendto(b"Y", signals[2])
        result = invoke(repo, "wait", job["run_id"], "--timeout", "8s")
        assert result["status"] == "succeeded", result
        recorded(active, [3, 6, 7])
        assert values(repo, "other") == [36, 49]
        assert values(repo, "last") == [12, 19]


@pytest.mark.parametrize("leading_empty", [True, False])
def test_actor_empty_calls_preserve_state(repo, leading_empty):
    start = "empty_input" if leading_empty else "numbers"
    pipeline(repo, f"""
from "leaf.py" import Count
deterministic actor counter = Count(base=3)
let numbers = [1,2]
let empty_input: int = []
let first = counter({start}.value)
let empty = counter(empty_input.value)
let final = counter(numbers.value)
""", COUNT)
    task = invoke(repo, "run", "flow.tlane:final")
    assert task["status"] == "succeeded"
    assert values(repo, "empty") == []
    assert values(repo, "final") == ([4, 6] if leading_empty else [7, 9])
    assert invoke(repo, "run", "flow.tlane:final")["leases"] == 0


@pytest.mark.parametrize("extra", [
    "self.bad = (1, 2)",
    "self.bad = {1: 'x'}",
    "self.left = self.right = []",
])
def test_actor_rejects_lossy_or_aliased_state(repo, extra):
    pipeline(repo, """
from "leaf.py" import Count
actor counter = Count(base=1)
let numbers = [4,5]
let first = counter(numbers.value)
let final = counter(numbers.value)
""", COUNT.replace("self.counter = base", "self.counter = base\n        " + extra))
    task = invoke(repo, "run", "flow.tlane:final", status=1)
    assert task["status"] == "failed" and invoke(repo, "branch") == [], task


def test_actor_shared_import_alias_and_feedback_argument(repo):
    (repo / "actors.tlane").write_text("""
from "leaf.py" import Count
deterministic actor counter = Count(base=1)
""")
    pipeline(repo, """
import "actors.tlane" as a
import "actors.tlane" as b
let numbers = [2,3]
let first = a.counter(numbers.value)
let next = b.counter(first.value)
""", COUNT)
    task = invoke(repo, "run", "flow.tlane:next")
    assert task["status"] == "succeeded", task
    assert values(repo, "first") == [3, 6]
    assert values(repo, "next") == [9, 15]
    assert invoke(repo, "run", "flow.tlane:next")["leases"] == 0


@pytest.mark.parametrize("good", [True, False])
def test_actor_explicit_state_restored_exactly(repo, good):
    pipeline(repo, """
from "leaf.py" import Count
deterministic actor counter = Count(base=3)
let numbers = [2,3]
let first = counter(numbers.value)
let final = counter(numbers.value)
""", COUNT + f"""
    def state_dict(self):
        return {{"values": [self.counter]}}

    def load_state_dict(self, data):
        self.counter = data["values"][0] + {0 if good else 1}
""")
    task = invoke(repo, "run", "flow.tlane:final", status=int(not good))
    if good:
        assert task["status"] == "succeeded" and values(repo, "final") == [10, 13]
    else:
        assert task["status"] == "failed" and invoke(repo, "branch") == [], task


@pytest.mark.parametrize("argument", ["100", "item.value", "first.value"])
def test_actor_no_driver_once_and_maps(repo, argument):
    pipeline(repo, f"""
from "leaf.py" import Count
deterministic actor counter = Count(base=3)
let numbers = [2,3]
let item = [100]
let first = counter(11)
let next = counter({argument})
let more = counter(numbers.value)
let last = counter(2)
""", COUNT)
    task = invoke(repo, "run", "flow.tlane:last")
    expected = 28 if argument == "first.value" else 114
    assert task["status"] == "succeeded", task
    assert values(repo, "first") == [14]
    assert values(repo, "next") == [expected]
    assert values(repo, "more") == [expected + 2, expected + 5]
    assert values(repo, "last") == [expected + 7]
    assert invoke(repo, "run", "flow.tlane:last")["leases"] == 0


def test_actor_automatic_attempt_restores_before_mutation(repo):
    with control() as log, control() as gate:
        code = counted(log).replace("return self.counter", f"""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
            channel.settimeout(4)
            channel.sendto(bytes([x, self.counter]), {gate.getsockname()!r})
            if channel.recv(1) != b"y":
                raise ValueError("after mutation")
        return self.counter""")
        pipeline(repo, """
from "leaf.py" import Count
deterministic actor counter = Count(base=1)
let numbers = [2,3,7]
let result = counter(numbers.value)
tune result { retries=2 }
""", code)
        task = invoke(repo, "run", "flow.tlane:result", "--detach")
        for payload, response in [([2, 3], b"n"), ([2, 3], b"y"), ([3, 6], b"n"),
                                  ([3, 6], b"y"), ([7, 13], b"y")]:
            actual, endpoint = gate.recvfrom(4)
            assert actual == bytes(payload)
            gate.sendto(response, endpoint)
        done = invoke(repo, "wait", task["run_id"])
        assert done["status"] == "succeeded"
        recorded(log, [0, 2, 2, 3, 3, 7])
        assert values(repo, "result") == [3, 6, 13]
        (_, states), = journals(repo / ".tensorlane", done["commit"])
        assert [s["counter"] for s in states] == [1, 3, 6, 13]


def test_actor_dataclass_state(repo):
    pipeline(repo, """
from "leaf.py" import Count
deterministic actor counter = Count(base=1)
let numbers = [2,3]
let first = counter(numbers.value)
let final = counter(numbers.value)
""", """
from dataclasses import dataclass

@dataclass
class Entry:
    total: int

class Count:
    def __init__(self, base: int):
        self.by_id = {"total": [Entry(base)]}
        self.visited = set()

    def __call__(self, x: int) -> int:
        entry = self.by_id["total"][0]
        if not isinstance(self.visited, set):
            raise TypeError("lost set state")
        self.visited.add(str(x))
        entry.total += x
        return entry.total
""")
    command = ("run", "flow.tlane:final")
    assert invoke(repo, *command)["status"] == "succeeded"
    assert values(repo, "first") == [3, 6]
    assert values(repo, "final") == [8, 11]
    assert invoke(repo, *command)["leases"] == 0
