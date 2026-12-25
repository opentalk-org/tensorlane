"""A provisional reuse decision on one sibling cannot stall a fresh iterator."""
import socket

import pytest
import tensorlane as tl

from sdk_project import pipeline, repo
from sdk_retry import invoke
from scenarios.streaming.cohorts import cohort_affinity


@pytest.mark.parametrize("value", [5, 6])
def test_existing_sibling_cannot_stall_fresh_reader(repo, value):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        pipeline(repo, """
from "leaf.py" import emit, total, first
external raw: { key id:int, x:int }
temp let (a,b) = emit(raw.x)
let old = total(b.value group all)
let fresh = first(a.value group all)
""", f"""
from collections.abc import Iterator
import socket
gate = {signal.getsockname()!r}

def emit(x: int) -> Iterator[tuple[int,int]]:
    yield (x, x % 2)
    if x > 4:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.settimeout(12)
            peer.sendto(b"holding", gate)
            assert peer.recv(5) == b"go"

def total(xs: Iterator[int]) -> int:
    return sum(xs)

def first(xs: Iterator[int]) -> int:
    x = next(xs)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
        sender.sendto(str(x).encode(), gate)
    return x + sum(xs)
""")
        table = tl.connect(repo).table("flow.tlane:raw")
        table.append([{"id": 0, "x": 3}, {"id": 1, "x": 2}, {"id": 2, "x": 1}])
        assert invoke(repo, "run", "flow.tlane:old")["leases"] == 2
        table.upsert([{"id": 0, "x": value}])
        before = invoke(repo, "branch")
        run = ("run", "flow.tlane", "old", "fresh")
        uid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            signals.update(signal.recvfrom(32) for _ in range(2))
            assert set(signals) == {b"holding", str(value).encode()}
            assert invoke(repo, "status", uid, "--workers")["leases"] == 2
            assert invoke(repo, "branch") == before
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", uid, "--workers"))))
        finally:
            if b"holding" in signals:
                signal.sendto(b"go", signals[b"holding"])
        assert invoke(repo, "wait", uid)["leases"] == (2 if value == 5 else 3)
        for name, result in [("old", value % 2 + 1), ("fresh", value + 3)]:
            assert invoke(repo, "sql", f'select value from "flow.tlane:{name}"') == [{"value": result}]
        assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("staged,consumer,temporary,held", [
    (False, "cogroup", True, False),
    (False, "broadcast", True, False),
    (True, "cogroup", True, False),
    (True, "broadcast", True, False),
    (True, "broadcast", True, True),
    (True, "broadcast", False, True),
    (True, "sql", False, True),
    (True, "single", False, True),
    (True, "single", True, True),
])
def test_one_reader_has_a_separate_branch(repo, staged, consumer, temporary, held):
    single = consumer == "single"
    broadcast, barrier = consumer == "broadcast" or single, consumer == "sql"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        middle = "let mid = copy(items.x)" if staged else ""
        input_x = "mid.value" if staged else "items.x"
        branch = "broadcast(side.value) group all" if broadcast else "side.value cogroup all"
        both = f"join(b.value, {branch})"
        if barrier:
            both = ("sql`SELECT COUNT(l.value) AS value FROM ${b} l CROSS JOIN ${side} r "
                    "WHERE l.value > r.value AND r.value < 12`")
        pipeline(repo, f"""
from "leaf.py" import emit, {"copy, " if staged else ""}inc, total{"" if barrier else ", join"}
external items: {{ key id:int, x:int }}
{"temp " if temporary else ""}let (a,b) = emit()
{middle}
let side = inc({input_x})
{"" if single else "let alone = total(a.value group all)"}
let both = {both}
""", f"""
import socket
from collections.abc import Iterator
gate = {signal.getsockname()!r}

def pause(tag: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.bind(gate)
        except OSError:
            s.settimeout(12)
            s.sendto(tag, gate)
            assert s.recv(4) == b"go"

def emit() -> Iterator[tuple[int,int]]:
    yield (1, 21)
    pause(b"holding")
    yield (2, 22)

def copy(x: int) -> int:
    if {held!r} and x == 2:
        pause(b"mid")
    return x

def inc(x: int) -> int:
    return x + 1

def send(n: int):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
        tx.sendto(str(n).encode(), gate)

def total(xs: Iterator[int]) -> int:
    first = next(xs)
    send(first)
    return first + sum(xs)

def join(xs: Iterator[int], ys: {"list[int]" if broadcast else "Iterator[int]"}) -> int:
    first = next(xs) + sum(ys)
    send(first)
    return first + sum(xs)
""")
        run = ("run", "flow.tlane:both") if single else ("run", "flow.tlane", "alone", "both")
        source = tl.connect(repo).table("flow.tlane:items")
        source.append([{"id": i, "x": i * 2} for i in [1, 2, 3]])
        before = invoke(repo, "branch")
        uid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            signals.update(signal.recvfrom(32) for _ in range(2 if single else 3))
            if held:
                expected = {b"holding", b"mid"} if single else {b"holding", b"1", b"mid"}
                assert set(signals) == expected
                signal.sendto(b"go", signals.pop(b"mid"))
                if not barrier:
                    assert signal.recv(32) == b"36"
            else:
                assert set(signals) == {b"holding", b"1", b"36"}
            assert invoke(repo, "branch") == before
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", uid, "--workers"))))
        finally:
            for tag in [b"holding", b"mid"]:
                if tag in signals:
                    signal.sendto(b"go", signals[tag])
        assert invoke(repo, "wait", uid)["leases"] == 4 + staged - single

    def answers(expected):
        tables = []
        expected_rows = [("both", expected)] if single else [("alone", 3), ("both", expected)]
        for name, value in expected_rows:
            row, = invoke(repo, "sql", f'select _id, _pos, value from "flow.tlane:{name}"')
            assert (row["_pos"], row["value"]) == (0, value)
            tables.append(row["_id"])
        assert invoke(repo, *run)["leases"] == 0
        return tables

    ids = answers(6 if barrier else 58)
    source.upsert([{"id": 2, "x": 17}])
    changed = invoke(repo, *run)
    assert changed["leases"] == 2 + staged + temporary
    assert ids == answers(4 if barrier else 71)


@pytest.mark.parametrize("kind,consumer", [
    ("stored", "latest"),
    ("stored", "broadcast"),
    ("stored", "iterator"),
    ("temporary", "broadcast"),
    ("temporary", "iterator"),
    ("one", "broadcast"),
    ("one", "iterator"),
])
@pytest.mark.parametrize("temporary", [True, False])
def test_staggered_crossing(repo, kind, temporary, consumer, cohort_affinity):
    mode = "temp " if temporary else ""
    stage = "" if kind == "stored" else "temp "
    argument = {
        "latest": "latest(shift{}.value) group all",
        "broadcast": "broadcast(shift{}.value) group all",
        "iterator": "shift{}.value cogroup all",
    }[consumer]
    annotation = {"latest": "int", "broadcast": "list[int]", "iterator": "Iterator[int]"}[consumer]
    extra = "side" if consumer == "latest" else "sum(side)"
    pipeline(repo, f"""
from "leaf.py" import left, right, inc, attach
{mode}let a = left()
{mode}let b = right()
{stage}let shiftA = inc(a.value)
{stage}let shiftB = inc(b.value)
let x = attach(a.value, {argument.format('B')})
let y = attach(b.value, {argument.format('A')})
""", f"""
from collections.abc import Iterator
def left() -> Iterator[int]:
    yield 1
    yield 2
def right() -> Iterator[int]:
    yield 10
    yield 20
def inc(x: int) -> int:
    return x + 1
def attach(xs: Iterator[int], side: {annotation}) -> int:
    return sum(xs) * 100 + {extra}
""")
    run = ("run", "flow.tlane", "x", "y")
    result = invoke(repo, *run)
    assert result["status"] == "succeeded" and result["leases"] == 6
    expect = (321, 3003) if consumer == "latest" else (332, 3005)
    cold = {}
    for name, value in zip(("x", "y"), expect):
        query = f'select _id, _pos, value from "flow.tlane:{name}"'
        row, = invoke(repo, "sql", query)
        assert (row["_pos"], row["value"]) == (0, value)
        cold[query] = [row]
    assert invoke(repo, *run)["leases"] == 0
    if not temporary and kind == "stored":
        # Close both maps in another store before assigning either reader.
        closed = ("--store", str(repo.parent / "closed"))
        assert invoke(repo, *closed, "run", "flow.tlane", "shiftA", "shiftB")["leases"] == 4
        assert invoke(repo, *closed, *run)["leases"] == 2
        for query, answer in cold.items():
            assert invoke(repo, *closed, "sql", query) == answer


@pytest.mark.parametrize("roots,maps,fail", [
    (True, True, False), (True, True, True),
    (True, False, False), (False, True, False), (False, False, False),
])
def test_crossed_sources_before_release(repo, roots, maps, fail):
    source, stage = ("temp " if temp else "" for temp in (roots, maps))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        pipeline(repo, f"""
from "leaf.py" import left, right, inc, attach
{source}let a = left()
{source}let b = right()
{stage}let shiftA = inc(a.value)
{stage}let shiftB = inc(b.value)
let x = attach(a.value, shiftB.value cogroup all)
let y = attach(b.value, shiftA.value cogroup all)
""", f"""
from collections.abc import Iterator
import socket
gate = {signal.getsockname()!r}

def pause(label: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(12)
        s.sendto(label, gate)
        if s.recv(16) != b"go":
            raise ValueError("late crossed input")

def left() -> Iterator[int]:
    yield 1
    pause(b"left")
    yield 2

def right() -> Iterator[int]:
    yield 10
    pause(b"right")
    yield 20

def inc(x: int) -> int:
    return x + 1

def attach(xs: Iterator[int], side: Iterator[int]) -> int:
    a, b = next(xs), next(side)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
        tx.sendto(f"{{a}},{{b}}".encode(), gate)
    return (a + sum(xs)) * 100 + b + sum(side)
""")
        run = ("run", "flow.tlane", "x", "y")
        before = invoke(repo, "branch")
        uid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            signals.update(signal.recvfrom(32) for _ in range(4))
            assert set(signals) == {b"left", b"right", b"1,11", b"10,2"}
            assert invoke(repo, "status", uid, "--workers")["leases"] == 6
            assert invoke(repo, "branch") == before
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", uid, "--workers"))))
        finally:
            for tag in [b"left", b"right"]:
                if tag in signals:
                    signal.sendto(b"fail" if fail and tag == b"right" else b"go", signals[tag])
        if fail:
            result = invoke(repo, "wait", uid, status=1)
            assert result["status"] == "failed" and "late crossed input" in result["error"]
            assert invoke(repo, "branch") == before
            return
        assert invoke(repo, "wait", uid)["leases"] == 6
    for name, value in [("x", 332), ("y", 3005)]:
        assert invoke(repo, "sql", f'select value from "flow.tlane:{name}"') == [{"value": value}]
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("release", [b"a", b"b"])
def test_sample_does_not_hold_a_cpu(repo, release):
    import os

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        pipeline(repo, """
from "leaf.py" import left, right, sample
let a = left()
let b = right()
let x = sample(latest(a.value))
let y = sample(latest(b.value))
""", f"""
from collections.abc import Iterator
import socket
gate = {signal.getsockname()!r}

def pause(label: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.settimeout(12)
        peer.sendto(label, gate)
        assert peer.recv(8) == b"go"

def left() -> Iterator[int]:
    yield 11
    pause(b"a")
    yield 29

def right() -> Iterator[int]:
    yield 17
    pause(b"b")
    yield 53

def sample(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.sendto(str(x).encode(), gate)
    return x + 1
""")
        run = ("run", "flow.tlane", "x", "y")
        affinity = os.sched_getaffinity(0)
        try:
            os.sched_setaffinity(0, sorted(affinity)[:2])
            assert len(os.sched_getaffinity(0)) == 2
            uid = invoke(repo, *run, "--detach")["run_id"]
        finally:
            os.sched_setaffinity(0, affinity)
        held = {}
        try:
            held.update(signal.recvfrom(32) for _ in range(2))
            assert set(held) == {b"a", b"b"}
            assert invoke(repo, "status", uid, "--workers")["leases"] == 2
            signal.sendto(b"go", held.pop(release))
            assert signal.recv(32) == (b"29" if release == b"a" else b"53")
            assert invoke(repo, "branch") == []
        except TimeoutError:
            status = invoke(repo, "status", uid, "--workers")
            invoke(repo, "cancel", uid)
            pytest.fail(f"a ready producer lost its CPU to a waiting sample {held} {status}")
        finally:
            for peer in held.values():
                signal.sendto(b"go", peer)
        assert invoke(repo, "wait", uid)["leases"] == 4
    for name, value in [("x", 30), ("y", 54)]:
        assert invoke(repo, "sql", f'select value from "flow.tlane:{name}"') == [{"value": value}]
    assert invoke(repo, *run)["leases"] == 0
