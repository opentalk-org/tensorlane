"""Live worker rendezvous and publication over the detached CLI."""

from concurrent.futures import ThreadPoolExecutor
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


def test_parallel_producers_before_fan_in(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        pipeline(repo, """
from "leaf.py" import left, right, combine
let a = left()
let b = right()
let result = combine(a.value, b.value cogroup all)
""", f"""
import socket

def rendezvous(label: bytes) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(10)
        gate.sendto(label, {control.getsockname()!r})
        return int(gate.recv(8))

def left() -> list[int]:
    return [rendezvous(b"left"), 2]

def right() -> list[int]:
    return [rendezvous(b"right")]

def combine(a: list[int], b: list[int]) -> int:
    return sum(a) * sum(b)
""")
        args = ("run", "flow.tlane:result")
        with ThreadPoolExecutor(max_workers=1) as pool:
            moving = pool.submit(invoke, repo, *args)
            # No producer can return before both have reached the gate.
            peers = dict(control.recvfrom(16) for _ in range(2))
            assert peers.keys() == {b"left", b"right"}
            assert peers[b"left"] != peers[b"right"]
            active = invoke(repo, "status")
            assert active["status"] == "running" and active["leases"] == 2, active
            control.sendto(b"5", peers[b"right"])
            control.sendto(b"3", peers[b"left"])
            info = moving.result(timeout=15)
        assert info["status"] == "succeeded" and info["leases"] == 3, info
        assert invoke(repo, "sql", 'select value from "flow.tlane:result"') == [{"value": 25}]
        assert invoke(repo, *args)["leases"] == 0


def _objects(repo):
    return {f.name for f in (repo / ".tensorlane/objects").iterdir() if f.is_file()}


@pytest.mark.parametrize("kind", ["direct", "double", "mutable", "window", "late", "early"])
def test_open_consumer_advances_before_source_eof(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        route = "temp let twice = double(rows.value group all)" if kind == "double" else ""
        call = {
            "double": "total(twice.value group all)",
            "window": "window(rows.value, @batch=2)",
            "mutable": "nested(rows.value group all)",
        }.get(kind, "total(rows.value group all)")
        element = "list[int]" if kind == "mutable" else "int"
        pipeline(repo, f"""
from "leaf.py" import source, double, total, nested, window
temp let rows = source()
{route}
let answer = {call}
""", f"""
from collections.abc import Iterator
import socket

control = {control.getsockname()!r}
kind = {kind!r}

def source() -> Iterator[{element}]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        value = [11]
        yield value if kind=="mutable" else 11
        value[0] = 12
        if kind=="window":
            yield 12
        gate.sendto(b"blocked", control)
        if gate.recv(4) != b"go":
            raise ValueError("invalid release")
        if kind=="late":
            raise RuntimeError("deliberate late failure")
        if kind=="early":
            yield from range(12, 3091)
        elif kind=="window":
            yield 13
        else:
            yield value if kind=="mutable" else 12

def double(values: Iterator[int]) -> Iterator[int]:
    for value in values:
        yield value*2

def notify(value):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.sendto(str(value).encode(), control)

def total(values: Iterator[int]) -> int:
    first = next(values)
    notify(first)
    return first if kind=="early" else first+sum(values)

def nested(values: Iterator[list[int]]) -> int:
    first = next(values)
    notify(first[0])
    return first[0]+next(values)[0]

def window(values: list[int]) -> int:
    if len(values)==2:
        notify(sum(values))
    return sum(values)
""")
        run = ("run", "flow.tlane:answer")
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(invoke, repo, *run, status=int(kind == "late"))
            messages = dict(control.recvfrom(32) for _ in range(2))
            first = {"double": b"22", "window": b"23"}.get(kind, b"11")
            assert set(messages) == {b"blocked", first}, messages
            active = invoke(repo, "status")
            assert active["status"] == "running"
            assert active["leases"] == (3 if kind == "double" else 2)
            assert invoke(repo, "branch") == []
            control.sendto(b"go", messages[b"blocked"])
            done = future.result(timeout=15)
        if kind == "late":
            assert done["status"] == "failed" and "deliberate late failure" in done["error"]
            assert invoke(repo, "branch") == []
            return
        assert done["status"] == "succeeded", done
        # The only payload object belongs to the final result.
        objects = _objects(repo)
        assert len(objects) == 1
        query = 'select value from "flow.tlane:answer" order by _pos'
        values = {"double": [46], "window": [23, 13], "early": [11]}.get(kind, [23])
        assert invoke(repo, "sql", query) == [{"value": value} for value in values]
        hit = invoke(repo, *run)
        assert (hit["leases"], hit["completed_rows"]) == (0, 0)
        assert _objects(repo) == objects


@pytest.mark.parametrize("n", [0, 1, 1023, 1024, 1025])
def test_iterator_boundaries_and_continuations(repo, n):
    pipeline(repo, """
from "leaf.py" import source, summary
temp let rows = source()
let out = summary(rows.value group all)
""", f"""
from collections.abc import Iterator

def source() -> Iterator[int]:
    yield from range({n})

def summary(rows: Iterator[int]) -> int:
    return sum((i + 1) * (v + 1) for i, v in enumerate(rows))
""")
    run = ("run", "flow.tlane:out")
    assert invoke(repo, *run)["completed_rows"] == n + 1
    expected = n * (n + 1) * (2 * n + 1) // 6
    assert invoke(repo, "sql", 'select value from "flow.tlane:out"') == [{"value": expected}]
    assert len(_objects(repo)) == 1
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("reverse,late,temporary", [
    (True, False, False),
    (False, False, True),
    (True, True, True),
])
def test_cogroup_pulls_one_source_while_another_is_blocked(repo, reverse, late, temporary):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(5)
        prefix = "temp " if temporary else ""
        pipeline(repo, f"""
from "leaf.py" import left, right, combine
{prefix}let a = left()
{prefix}let b = right()
let result = combine(a.value, b.value cogroup all)
""", f"""
from collections.abc import Iterator
import socket

control = {control.getsockname()!r}

def barrier(tag: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(tag, control)
        if gate.recvfrom(4) != (b"go", control):
            raise RuntimeError("incorrect barrier")

def left() -> Iterator[int]:
    if {reverse}:
        barrier(b"slow")
    yield 11
    if not {reverse}:
        barrier(b"fast")
    yield 12

def right() -> Iterator[int]:
    if not {reverse}:
        barrier(b"slow")
    yield 7
    if {reverse}:
        barrier(b"fast")
    if {late}:
        raise RuntimeError("late right failure")
    yield 8
    yield 9

def combine(a: Iterator[int], b: Iterator[int]) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        first = next(b if {reverse} else a)
        channel.sendto(str(first).encode(), control)
        second = next(a if {reverse} else b)
        channel.sendto(str(second).encode(), control)
        if {late}:
            return -1
        return (sum(a) + (second if {reverse} else first))*100 + sum(b) + (first if {reverse} else second)
""")
        args = ("run", "flow.tlane:result")
        run = invoke(repo, *args, "--detach")["run_id"]
        observed = {}
        try:
            for _ in range(3):
                tag, sender = control.recvfrom(32)
                observed[tag] = sender
            assert set(observed) == {b"fast", b"slow", b"7" if reverse else b"11"}
            assert invoke(repo, "status", run)["leases"] == 3
            control.sendto(b"go", observed.pop(b"slow"))
            assert control.recv(32) == (b"11" if reverse else b"7")
            assert invoke(repo, "branch") == []
        except TimeoutError:
            pytest.fail(f"missing progress from independent iterator, received {sorted(observed)}")
        finally:
            for tag in [b"slow", b"fast"]:
                if tag in observed:
                    control.sendto(b"go", observed[tag])
        done = invoke(repo, "wait", run, "--timeout", "15s", status=int(late))
        if late:
            assert done["status"] == "failed" and "late right failure" in done["error"]
            assert invoke(repo, "branch") == []
        else:
            assert done["status"] == "succeeded", done
            assert len(_objects(repo)) == (1 if temporary else 3)
            assert invoke(repo, "sql", 'select * from "flow.tlane:result"') == [{"value": 2324}]
            assert invoke(repo, *args)["leases"] == 0
