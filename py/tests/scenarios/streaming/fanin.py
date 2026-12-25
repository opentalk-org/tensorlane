"""Live worker rendezvous and publication over the detached CLI."""

from concurrent.futures import ThreadPoolExecutor
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


delivery_order = pytest.mark.parametrize("order", ["", ', @order="ready"'], ids=["input", "ready"])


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
@delivery_order
def test_open_consumer_advances_before_source_eof(repo, kind, order):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        route = "temp let twice = double(rows.value group all)" if kind == "double" else ""
        call = {
            "double": f"total(twice.value group all{order})",
            "window": f"window(rows.value, @batch=2{order})",
            "mutable": f"nested(rows.value group all{order})",
        }.get(kind, f"total(rows.value group all{order})")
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
            messages = {}
            try:
                for _ in range(2):
                    message, peer = control.recvfrom(32)
                    messages[message] = peer
            except TimeoutError:
                if b"blocked" in messages:
                    control.sendto(b"go", messages[b"blocked"])
                pytest.fail(f"missing live progress, received {sorted(messages)}")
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
@delivery_order
def test_iterator_boundaries_and_continuations(repo, n, order):
    pipeline(repo, f"""
from "leaf.py" import source, summary
temp let rows = source()
let out = summary(rows.value group all{order})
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
@delivery_order
def test_cogroup_pulls_one_source_while_another_is_blocked(repo, reverse, late, temporary, order):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(5)
        prefix = "temp " if temporary else ""
        pipeline(repo, f"""
from "leaf.py" import left, right, combine
{prefix}let a = left()
{prefix}let b = right()
let result = combine(a.value, b.value cogroup all{order})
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


def test_ready_retry_after_producer_seal(repo):
    from time import monotonic
    from sdk_project import kill_isolated_host

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        code = f"""
from collections.abc import Iterator
import socket

def hold(tag: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(15)
        gate.sendto(tag, {control.getsockname()!r})
        assert gate.recv(4) == b"go"

def source() -> Iterator[int]:
    yield from range(9)
    hold(b"source")
    yield from range(9,1025)

def consume(a: Iterator[int], b: Iterator[int]) -> int:
    assert [next(a) for _ in range(9)] == list(range(9))
    assert next(b) == 0
    hold(b"9/1")
    result = sum(i*v for i,v in enumerate(a,9)) + sum(i*v for i,v in enumerate(b,1))
    hold(b"eof")
    return result
"""
        pipeline(repo, """
from "leaf.py" import source, consume
let rows = source()
let out = consume(rows.value, rows.value group all, @order="ready")
""", code)
        args = ("run", "flow.tlane:out")
        uid = invoke(repo, *args, "--detach")["run_id"]
        signals = dict(control.recvfrom(32) for _ in range(2))
        assert set(signals) == {b"source", b"9/1"}
        control.sendto(b"go", signals[b"source"])
        control.sendto(b"go", signals[b"9/1"])
        assert control.recv(32) == b"eof"
        deadline = monotonic() + 6
        while (status := invoke(repo, "status", uid))["completed_rows"] != 1025:
            assert monotonic() < deadline, status
        kill_isolated_host(repo)
        assert invoke(repo, "status", uid)["status"] == "failed"
        assert invoke(repo, "branch") == []
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        with ThreadPoolExecutor(max_workers=1) as pool:
            retry = pool.submit(invoke, repo, "retry", uid, "--workers", "1")
            tag, peer = control.recvfrom(32)
            assert tag == b"9/1"
            control.sendto(b"go", peer)
            tag, peer = control.recvfrom(32)
            assert tag == b"eof"
            control.sendto(b"go", peer)
            info = retry.result()
        assert info["retry_of"] == uid and info["status"] == "succeeded", info
        assert (info["leases"], info["completed_rows"]) == (1, 1)
        query = 'select value from "flow.tlane:out"'
        expected = 2 * sum(i*i for i in range(1025)) - sum(i*i for i in range(9))
        assert invoke(repo, "sql", query) == [{"value": expected}]
        (repo / "leaf.py").write_text(code)
        assert invoke(repo, *args)["leases"] == 0


def test_a_ready_reader_shares_a_temporary_column_with_a_concurrent_map(repo):
    count = 40
    cases = {"every": "group all", "keyed": "group by base.k", "ranked": "@ranks=4", "windowed": "@batch=7"}
    lets = "\n".join(
        f"let {name} = pairs(slow.value, base.x1{' ' if 'group' in how else ', '}{how}, @order=\"ready\")"
        for name, how in cases.items())
    pipeline(repo, f"""
from "leaf.py" import inc, late, pairs
let rows = [{", ".join(f"{{ k: {i % 3}, x: {i} }}" for i in range(count))}]
let base = rows extend {{ temp x1 = inc(rows.x) }}
let slow = late(base.x1)
{lets}
tune slow {{ concurrency = 6 }}
""", """
import time

def inc(x: int) -> int:
    return x + 1

def late(x: int) -> int:
    time.sleep(x * 7 % 5 * 0.004)
    return x * 10

def pairs(xs: list[int], ys: list[int]) -> int:
    assert all(x == y * 10 for x, y in zip(xs, ys, strict=True)), (xs, ys)
    return sum(ys)
""")
    # The reader waited for the map, the map for the column and the column
    # for the reader.
    for name in cases:
        run = invoke(repo, "run", f"flow.tlane:{name}")
        assert run["status"] == "succeeded", (name, run)
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"')
        assert sum(row["value"] for row in rows) == sum(range(1, count + 1)), name
