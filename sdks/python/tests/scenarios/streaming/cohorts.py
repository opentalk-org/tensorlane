"""One subscription per input edge even where only one sibling joins another source."""
import os
import socket

import pytest
import json
import tensorlane as tl

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.fixture
def cohort_affinity(kind):
    if kind != "one":
        yield
        return
    original = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, {min(original)})
        assert len(os.sched_getaffinity(0)) == 1
        yield
    finally:
        os.sched_setaffinity(0, original)


@pytest.mark.parametrize("kind", ["direct", "temp", "one", "cached", "reversed"])
def test_mixed_port_parents(repo, kind, cohort_affinity):
    held = kind in ("direct", "temp", "reversed")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        first = "" if kind == "direct" else "temp "
        second = "" if kind in ("direct", "cached") else "temp "
        declarations = [f"{first}let (a,b) = source()", f"{second}let extra = other()"]
        if kind == "reversed":
            declarations.reverse()
        pipeline(repo, f"""
from "leaf.py" import source, other, merge, total
{declarations[0]}
{declarations[1]}
let x = total(a.value group all)
let y = merge(b.value,extra.value cogroup all)
""", f"""
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def source() -> Iterator[tuple[int,int]]:
    yield (11,101)
    if {held}:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
            link.settimeout(12)
            link.sendto(b"holding", gate)
            assert link.recv(2) == b"go"
    yield (12,102)

def other() -> Iterator[int]:
    yield 7
    yield 8
    yield 9

def signal(n):
    if {held}:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
            link.sendto(str(n).encode(), gate)

def merge(xs: Iterator[int], ys: Iterator[int]) -> int:
    first = next(ys) + next(xs)
    signal(first)
    return first + sum(xs) + sum(ys)

def total(xs: Iterator[int]) -> int:
    first = next(xs)
    signal(first)
    return first + sum(xs)
""")
        if kind == "cached":
            assert invoke(repo, "run", "flow.tlane:extra")["leases"] == 1
        run = ("run", "flow.tlane", "x", "y")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        if held:
            try:
                for _ in range(3):
                    tag, peer = control.recvfrom(32)
                    signals[tag] = peer
                assert set(signals) == {b"holding", b"11", b"108"}
                assert invoke(repo, "branch") == []
                assert invoke(repo, "status", rid, "--workers")["leases"] == 4
            except TimeoutError:
                pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
            finally:
                if b"holding" in signals:
                    control.sendto(b"go", signals[b"holding"])
        done = invoke(repo, "wait", rid, "--timeout", "8s")
        assert done["leases"] == 4 - (kind == "cached")
    for name, value in (("x", 23), ("y", 227)):
        query = f'select value from "flow.tlane:{name}"'
        assert invoke(repo, "sql", query) == [{"value": value}]
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("kind", ["map", "expand", "stored", "one", "child_map"])
def test_edit_port_parent(repo, kind, cohort_affinity):
    temp = "" if kind == "stored" else "temp "
    operation = "expand" if kind == "expand" else "split"
    sinks = ("copy(a.value)", "copy(b.value)") if kind == "child_map" else (
        "total(a.value group all)", "total(b.value group all)")
    pipeline(repo, f"""
from "leaf.py" import split, expand, total, copy
external items: {{ key id:int, x:int }}
{temp}let (a,b) = {operation}(items.x)
let left = {sinks[0]}
let right = {sinks[1]}
""", """
from collections.abc import Iterator

def split(x: int) -> tuple[int,int]:
    return x, x % 2

def expand(x: int) -> Iterator[tuple[int,int]]:
    yield split(x)

def total(xs: Iterator[int]) -> int:
    return sum(xs)

def copy(x: int) -> int:
    return x
""")
    run = ("run", "flow.tlane", "left", "right")
    rows = [{"id": i, "x": i+1} for i in range(3)]
    source = tl.connect(repo).table("flow.tlane:items")
    source.append(rows)
    cold = invoke(repo, *run)
    assert cold["leases"] == 3 and invoke(repo, *run)["leases"] == 0
    before = {}
    for value, leases in [(4, 2), (5, 3)]:
        rows[1]["x"] = value
        source.upsert([rows[1]])
        result = invoke(repo, *run)
        assert result["leases"] == leases
        closed = ("--store", str(repo.parent / f"clean{value}"))
        invoke(repo, *closed, "edit", source.address, "append", stdin="\n".join(map(json.dumps, rows)))
        assert invoke(repo, *closed, *run)["leases"] == 3
        for target in ("left", "right"):
            query = f'select _id, _pos, value from "flow.tlane:{target}" order by _pos'
            expected = [r["x"] if target == "left" else r["x"] % 2 for r in rows]
            actual = invoke(repo, "sql", query)
            assert [r["value"] for r in actual] == (expected if kind == "child_map" else [sum(expected)])
            assert actual == invoke(repo, *closed, "sql", query)
            ids = [r["_id"] for r in actual]
            assert before.setdefault(target, ids) == ids
        assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("kind,writers,expected", [
    ("singleton", "...private", "TF"),
    ("typed", "...private, ...known", "TFN"),
    ("literal", "...private, ...known2", "TFF"),
    ("durable", "...known2, ...known", "FN"),
    ("repeated", "...private, ...known, ...private", "TFNTF"),
    ("optional", "...private, ...plain, ...private", "TFNTF"),
    ("one", "...plain, ...private, ...plain, ...private", "NTFNTF"),
    ("warm", "...known2, ...private, ...known2", "FTFF"),
])
def test_temporary_spread(repo, kind, writers, expected, cohort_affinity):
    marker = "?" if kind in {"optional", "one"} else ""
    pipeline(repo, f"""
from "leaf.py" import mark, label
let ids = [{{id: 3}}, {{id: 4}}]
let private = ids extend {{ temp aug = mark(ids.id) }}
let plain = [{{id: 8}}]
type Nullable {{ id: int, aug: bool? }}
let known: Nullable = [{{id: 5, aug: none}}]
let known2 = [{{id: 6, aug: false}}]
temp let mixed = [{writers}] pick {{id, aug{marker}}}
let out = label(mixed.aug)
""", """
def mark(v: int) -> bool:
    return v == 3

def label(v: bool | None) -> str:
    return "N" if v is None else "T" if v else "F"
""")
    if kind == "warm":
        assert invoke(repo, "run", "flow.tlane:known2")["leases"] == 1
    run = ("run", "flow.tlane:out")
    result = invoke(repo, *run)
    assert result["status"] == "succeeded", result
    query = 'SELECT _id, _pos, value FROM "flow.tlane:out" ORDER BY _pos'
    rows = invoke(repo, "sql", query)
    assert [r["value"] for r in rows] == list(expected)
    assert [r["_pos"] for r in rows] == list(range(len(expected)))
    assert len({r["_id"] for r in rows}) == len(expected)
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("kind", ["filter", "latest", "stored", "aggregate", "open", "temporary", "reverse"])
def test_side_sql_admission(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        sampled = kind in ("latest", "aggregate")
        lookup = "let raw = [2,3,7]"
        if kind == "open":
            lookup = "let raw = supply()"
        select = "SELECT value FROM ${raw} WHERE value > 2"
        if kind == "aggregate":
            select = "SELECT COUNT(value) AS value FROM ${raw}"
        temp = "temp " if kind == "temporary" else ""
        left = "let data = source()" if kind == "stored" else "temp let data = source()"
        right = f"{lookup}\n{temp}let filtered = sql`{select}`"
        lines = f"{right}\n{left}" if kind == "reverse" else f"{left}\n{right}"
        consume = "combine(data.value,latest(filtered.value)" if sampled else "attach(data.value,broadcast(filtered.value)"
        side = 3 if kind == "aggregate" else 7 if sampled else 10
        pipeline(repo, f"""
from "leaf.py" import source, supply, combine, attach
{lines}
let out = {consume} group all)
""", f"""
from collections.abc import Iterator
import socket
addr = {signal.getsockname()!r}

def source() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(b"holding", addr)
        assert gate.recv(8) == b"go"
    yield 12

def supply() -> Iterator[int]:
    yield 2
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(b"lookup", addr)
        assert gate.recv(8) == b"go"
    yield from (3, 7)

def combine(rows: Iterator[int], side: int) -> int:
    result = next(rows) + side
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
        tx.sendto(str(result).encode(), addr)
    return result + sum(rows)

def attach(rows: Iterator[int], values: list[int]) -> int:
    return combine(rows, sum(values))
""")
        run = ("run", "flow.tlane:out")
        rid = invoke(repo, *run, "--detach")["run_id"]
        observed = {}
        try:
            observed.update(signal.recvfrom(32) for _ in range(2))
            if kind == "open":
                assert set(observed) == {b"holding", b"lookup"}, observed
                signal.sendto(b"go", observed.pop(b"lookup"))
                event, sender = signal.recvfrom(32)
                observed[event] = sender
            assert set(observed) == {b"holding", str(11 + side).encode()}, observed
            assert invoke(repo, "branch") == []
        except TimeoutError:
            status = invoke(repo, "status", rid, "--workers")
            if status["status"] == "running":
                assert invoke(repo, "cancel", rid)["cancelled"]
            pytest.fail(f"side SQL blocked before second driver value, {observed}, {status}")
        finally:
            if b"holding" in observed:
                signal.sendto(b"go", observed[b"holding"])
        done = invoke(repo, "wait", rid, "--timeout", "8s")
        assert done["status"] == "succeeded" and done["leases"] == 4, done
        if kind == "temporary":
            assert len([p for p in (repo / ".tensorlane/objects").iterdir() if p.is_file()]) == 2
        assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"') == [{"value": 23 + side}]
        assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("temporary,outcome,sibling", [
    (False, "complete", None), (True, "complete", None), (True, "late", None), (True, "cancel", None),
    (False, "complete", "shared"), (True, "complete", "shared"),
    (False, "complete", "bx"), (True, "complete", "bx"), (False, "complete", "xb"), (True, "complete", "xb"),
])
def test_provisional_early_return(repo, temporary, outcome, sibling):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as signal:
        signal.bind(("127.0.0.1", 0))
        signal.settimeout(4)
        mode = "temp " if temporary else ""
        shared = sibling == "shared"
        other = "shift" if shared else ("done" if sibling else "right")
        call = "shift(a.value group all)" if shared else f"{other}()"
        pipeline(repo, f"""
from "leaf.py" import left, {other}, head
{mode}let a = left()
{mode if not sibling else ''}let b = {call}
let x = head(a.value group all)
{"" if sibling else "let y = head(b.value group all)"}
""", f"""
from collections.abc import Iterator
import socket
gate = {signal.getsockname()!r}

def pause(label: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.settimeout(12)
        peer.sendto(label, gate)
        if peer.recv(8) != b"go":
            raise ValueError("late after head")

def left() -> Iterator[int]:
    yield 11
    pause(b"a")
    yield 29

def shift(rows: Iterator[int]) -> int:
    assert next(rows) == 11
    return done()

def done() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.sendto(b"b", gate)
    return 17

def right() -> Iterator[int]:
    yield 17
    pause(b"b")
    yield 53

def head(rows: Iterator[int]) -> int:
    x = next(rows)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.sendto(str(x).encode(), gate)
    return x + 1
""")
        run = ("run", "flow.tlane", *("xb" if shared else sibling or "xy"))
        affinity = os.sched_getaffinity(0)
        try:
            os.sched_setaffinity(0, sorted(affinity)[:2])
            assert len(os.sched_getaffinity(0)) == 2
            uid = invoke(repo, *run, "--detach")["run_id"]
        finally:
            os.sched_setaffinity(0, affinity)
        held = {}
        try:
            held.update(signal.recvfrom(32) for _ in range(3))
            assert {b"a", b"b"} <= held.keys()
            first = b"a" if b"11" in held else b"b"
            assert b"11" in held or b"17" in held
            status = invoke(repo, "status", uid, "--workers")
            assert status["leases"] == 3
            if sibling:
                assert b"11" in held and status["completed_rows"] <= int(not shared)
            else:
                assert sum(status["workers"].values()) == 2 and status["completed_rows"] == 0
            assert invoke(repo, "branch") == []
            if outcome == "cancel":
                import time
                start = time.monotonic()
                assert invoke(repo, "cancel", uid)["cancelled"]
                done = invoke(repo, "wait", uid, "--timeout", "2s", status=1)
                assert done["status"] == "cancelled" and done["completed_rows"] == 0
                assert time.monotonic() - start < 2 and invoke(repo, "branch") == []
                return
            signal.sendto(b"fail" if outcome == "late" else b"go", held.pop(first))
        except TimeoutError:
            status = invoke(repo, "status", uid, "--workers")
            if status["status"] == "running":
                assert invoke(repo, "cancel", uid)["cancelled"]
            pytest.fail(f"early reader blocked an independent producer {held} {status}")
        finally:
            for tag in [b"a", b"b"]:
                if tag in held and not (sibling and tag == b"b"):
                    signal.sendto(b"go", held[tag])
        done = invoke(repo, "wait", uid, status=int(outcome == "late"))
        if outcome == "late":
            assert done["status"] == "failed" and "late after head" in done["error"]
            assert invoke(repo, "branch") == []
            return
        assert (done["leases"], done["completed_rows"]) == ((3, 4) if sibling else (4, 6))
    for name, value in [("x", 12), ("b", 17) if sibling else ("y", 18)]:
        assert invoke(repo, "sql", f'select value from "flow.tlane:{name}"') == [{"value": value}]
    assert invoke(repo, *run)["leases"] == 0
