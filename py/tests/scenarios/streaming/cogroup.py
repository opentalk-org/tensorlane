"""The last argument must advance while every domain is still open."""
import math
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("kind", [
    "three", "left_empty", "missing", "last_empty", "idle", "mixed", "detach", "failure", "empty",
])
def test_open_cogroup(repo, kind):
    left = [(3, 5, 1), (2, 4, 2), (3, 5, 1), (3, 1, 3)]
    middle = [(3, 5, 5), (7, 8, 4), (3, 5, 7)]
    right = [(3, 5, 9), (3, 1, 5), (1, 5, 7), (3, 5, 8)]
    if kind in ("empty", "left_empty"):
        left = []
    if kind in ("empty", "missing"):
        middle = []
    if kind == "mixed":
        middle.reverse()
        middle[0], middle[1] = middle[1], middle[0]
    if kind in ("empty", "last_empty"):
        right = []
    inputs = [left, middle, right]
    ops = repo / "ops"
    ops.mkdir()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(7)
        (ops / "leaf.py").write_text(f"""
from ._types import Item
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def stream(rows, label):
    for i, (k, n, v) in enumerate(rows):
        parked = {kind == "idle"} and label == b"B" and i == 0
        if not parked:
            yield Item(k=k, n=n, v=v)
        if i == 0:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
                try:
                    tx.bind(gate)
                except OSError:
                    tx.settimeout(15)
                    tx.sendto(label, gate)
                    assert tx.recv(2) == b"go"
        if parked:
            yield Item(k=k, n=n, v=v)
    if {kind == 'failure'} and label == b"C":
        raise RuntimeError("late cogroup failure")

def left() -> Iterator[Item]:
    yield from stream({left!r}, b"A")

def middle() -> Iterator[Item]:
    yield from stream({middle!r}, b"B")

def right() -> Iterator[Item]:
    yield from stream({right!r}, b"C")

def combine(a: Iterator[int], b: Iterator[int], c: Iterator[int]) -> int:
    z = next(c, 0)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx:
        rx.sendto(str(z).encode(), gate)
    if {kind == 'detach'}:
        return z
    out = [z, 0, 0]
    for i, it in enumerate((c, b, a)):
        for v in it:
            out[i] = 10 * out[i] + v
    return out[0] + 100 * out[1] + 10000 * out[2]
""")
        pipeline(repo, """
from "ops/leaf.py" import left, middle, right, combine
type Item { k:int, n:int, v:int }
let a = left()
let b = middle()
let c = right()
let answer = combine(a.v, b.v, c.v cogroup by a.k == b.k == c.k and a.n == b.n == c.n)
""".replace("b.v, c.v", "b=b.v, c=c.v" if kind == "mixed" else "b.v, c.v"))
        run = ("run", "flow.tlane:answer")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        waiting = {tag for tag, rows in zip([b"A", b"B", b"C"], inputs) if rows}
        if waiting:
            try:
                for _ in range(len(waiting) + 1):
                    signal, addr = control.recvfrom(32)
                    signals[signal] = addr
                assert set(signals) == waiting | {b"9" if right else b"0"}
                assert invoke(repo, "branch") == []
                assert invoke(repo, "status", rid)["status"] == "running"
            except TimeoutError:
                pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
            finally:
                for label in waiting & signals.keys():
                    control.sendto(b"go", signals[label])
        done = invoke(repo, "wait", rid, status=int(kind == "failure"))
        if kind == "failure":
            assert "late cogroup failure" in done["error"]
            assert invoke(repo, "branch") == []
            return
        assert done["status"] == "succeeded"

    query = 'select _id, _pos, k, n, value from "flow.tlane:answer" order by _pos'
    live = invoke(repo, "sql", query)
    keys = dict.fromkeys((k, n) for rows in inputs for k, n, _ in rows)
    expected = []
    for i, (k, n) in enumerate(keys):
        parts = ["".join(str(v) for x, y, v in rows if (x, y) == (k, n)) for rows in inputs]
        value = sum(weight * int("0" + part) for part, weight in zip(parts, [10000, 100, 1]))
        if kind == "detach":
            value = int((parts[2] + "0")[0])
        expected.append((i, k, n, value))
    assert [(r["_pos"], r["k"], r["n"], r["value"]) for r in live] == expected
    assert len({r["_id"] for r in live}) == len(expected)
    assert invoke(repo, *run)["leases"] == 0
    closed = ("--store", str(repo.parent / "closed"))
    for name in "abc":
        invoke(repo, *closed, "run", f"flow.tlane:{name}")
    assert invoke(repo, *closed, *run)["leases"] == 1
    assert invoke(repo, *closed, "sql", query) == live


@pytest.mark.parametrize("count", [2, 11])
def test_cogroup_domain_order(repo, count):
    names = [f"t{i}" for i in range(count)]
    params = ", ".join(f"x{i}: Iterator[int]" for i in range(count))
    body = " + ".join(f"sum(x{i})" for i in range(count))
    sources = "\n".join(
        f"let {name}: Item = [{{k:{100-i}, v:{i}}}, {{k:{100-i}, v:{i+1}}}]"
        for i, name in enumerate(names)
    )
    fields = [f"{name}.v" for name in names]
    if count == 2:
        fields[1] = "x1=" + fields[1]
    chain = " == ".join(f"{name}.k" for name in names)
    pipeline(repo, f"""
from "leaf.py" import fold
type Item {{ k:int, v:int }}
{sources}
let out = fold({", ".join(fields)} cogroup by {chain})
""", f"""
from collections.abc import Iterator
def fold({params}) -> int:
    return {body}
""")
    run = ("run", "flow.tlane:out")
    assert invoke(repo, *run)["status"] == "succeeded"
    query = 'select _pos, k, value from "flow.tlane:out" order by _pos'
    rows = invoke(repo, "sql", query)
    assert [(r["k"], r["value"]) for r in rows] == [(100-i, 2*i+1) for i in range(count)]
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("kind", ["both", "early", "aligned", "list", "list_first", "list_empty", "list_other"])
def test_open_sampled_cogroup(repo, kind):
    material = kind.startswith("list")
    aligned = kind == "aligned"
    detached = kind == "early"
    left = [(3, 5), (9, 6), (3, 2), (5, 1)]
    right = [(3, 7), (1, 4), (3, 8)] if kind != "list_other" else [(1, 4), (5, 7)]
    if kind == "list_empty":
        right = []
    b = "list[int]" if material else "Iterator[int]"
    if kind == "list_first":
        left, right = right, left
        args, params = "b.v, a.v", "y: list[int], x: Iterator[int]"
    else:
        args, params = "a.v, b.v", f"x: Iterator[int], y: {b}"
    if aligned:
        args += ", a.k"
        params += ", keys: Iterator[int]"
    (repo / "ops").mkdir()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        (repo / "ops/leaf.py").write_text(f"""
from ._types import Item
from collections.abc import Iterator
import socket

def signal(event, hold=False):
    gate = {control.getsockname()!r}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.bind(gate)
        except OSError:
            s.settimeout(15)
            s.sendto(event, gate)
            if hold:
                assert s.recv(2) == b"go"

def left() -> Iterator[Item]:
    for i, (k, v) in enumerate({left!r}):
        yield Item(k=k, v=v)
        if i == 0:
            signal(b"A", True)

def right() -> Iterator[Item]:
    for i, (k, v) in enumerate({right!r}):
        yield Item(k=k, v=v)
        if i == 0:
            signal(b"B", True)

def source() -> Iterator[int]:
    yield 11
    signal(b"S", True)
    yield from (4, 9)

def sum_key({params}, values: list[int], last: int) -> int:
    k = {("next(keys, 0)" if aligned else "0")}
    v = next(x, 0)
    y0 = {("sum(y)" if material else "next(y, 0)")}
    result = k + v * 10 + y0 * 100 + 1000 * sum(values) + 100000 * last
    signal(str(result).encode())
    return result + {("0" if detached else "10 * sum(x)")}{("" if material or detached else " + 100 * sum(y)")}{(" + sum(keys)" if aligned else "")}
""")
        pipeline(repo, f"""
from "ops/leaf.py" import left, right, source, sum_key
type Item {{ k:int, v:int }}
let a = left()
let b = right()
let s = source()
let out = sum_key({args}, broadcast(s.value), latest(s.value) cogroup by a.k == b.k)
""")
        run = ("run", "flow.tlane:out")
        run_id = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            required = {b"A", b"S"} | ({b"B"} if right else set())
            for _ in required:
                label, sender = control.recvfrom(32)
                signals[label] = sender
            assert set(signals) == required
            control.sendto(b"go", signals.pop(b"S"))
            if material and right:
                control.sendto(b"go", signals.pop(b"B"))
            ack = control.recv(32)
            first_y = [v for k, v in right if k == 3]
            y0 = sum(first_y) if material else first_y[0]
            assert ack == str(924000 + 10 * left[0][1] + 100 * y0 + 3 * aligned).encode()
            assert invoke(repo, "branch") == []
        except TimeoutError:
            status = invoke(repo, "status", run_id, "--workers")
            if status["status"] == "running":
                assert invoke(repo, "cancel", run_id)["cancelled"]
            pytest.fail(f"keyed consumer blocked on open iterators, {signals}, {status}")
        finally:
            for peer in signals.values():
                control.sendto(b"go", peer)
        done = invoke(repo, "wait", run_id, "--timeout", "8s")
        assert done["status"] == "succeeded" and done["leases"] == 4, done
    ordered = right + left if kind == "list_first" else left + right
    expected = []
    for key in dict.fromkeys(k for k, _ in ordered):
        x = [v for k, v in left if k == key]
        y = [v for k, v in right if k == key]
        if detached:
            x, y = x[:1], y[:1]
        value = 924000 + 10 * sum(x) + 100 * sum(y) + key * len(x) * aligned
        expected.append((key, value))
    query = 'SELECT _id, _pos, k, value FROM "flow.tlane:out" ORDER BY _pos'
    rows = invoke(repo, "sql", query)
    assert [(r["k"], r["value"]) for r in rows] == expected
    assert invoke(repo, *run)["leases"] == 0
    closed = ("--store", str(repo.parent / "closed"))
    for name in "abs":
        invoke(repo, *closed, "run", f"flow.tlane:{name}")
    assert invoke(repo, *closed, *run)["leases"] == 1
    assert invoke(repo, *closed, "sql", query) == rows


def test_signed_zero_through_worker_and_sql(repo):
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from ._types import Item
from collections.abc import Iterator
def left() -> Iterator[Item]:
    yield Item(k=-0.0, v=9)
    yield Item(k=8.0, v=3)
    yield Item(k=+0.0, v=4)

def right() -> Iterator[Item]:
    yield Item(k=+0.0, v=2)
    yield Item(k=9.0, v=5)

def combine(x: Iterator[int], y: list[int]) -> int:
    return sum(x) - sum(y)
""")
    pipeline(repo, """
from "ops/leaf.py" import left, right, combine
type Item { k:float, v:int }
let a = left()
let b = right()
let out = combine(a.v, b.v cogroup by a.k == b.k)
""")
    target = ("run", "flow.tlane:out")
    query = 'SELECT _id, _pos, k, value FROM "flow.tlane:out" ORDER BY _pos'
    closed = ("--store", str(repo.parent / "closed"))
    for name in "ab":
        invoke(repo, *closed, "run", f"flow.tlane:{name}")
    assert invoke(repo, *closed, *target)["leases"] == 1
    old = invoke(repo, *closed, "sql", query)
    assert invoke(repo, *target)["leases"] == 3
    live = invoke(repo, "sql", query)
    assert live == old
    assert invoke(repo, *target)["leases"] == 0
    assert [(r["k"], r["value"]) for r in live] == [(0, 11), (8, 3), (9, -5)]
    assert [math.copysign(1, rows[0]["k"]) for rows in (old, live)] == [-1, -1]


def test_later_key_uses_independent_spilled_projections(repo):
    ops = repo / "ops"
    ops.mkdir()
    (ops / "leaf.py").write_text("""
from ._types import Item
from collections.abc import Iterator

def source() -> Iterator[Item]:
    for i, key in enumerate([8, 3, 5, 3, 5, 5, 8, 3, 3, 5, 3, 3, 3, 5]):
        yield Item(k=key, n=i, data=bytes([i]) * (1 << 20))

def read(a: Iterator[int], b: Iterator[bytes]) -> int:
    seen = []
    for item in b:
        assert len(item) == 1 << 20
        seen.append(item[0])
    assert list(a) == seen
    return sum(seen)
""")
    pipeline(repo, """
from "ops/leaf.py" import source, read
type Item { k:int, n:int, data:bytes }
temp let items = source()
let out = read(items.n,items.data group by items.k)
""")
    invoke(repo, "run", "flow.tlane:out")
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:out" ORDER BY _pos') == [
        {"k": 8, "value": 6}, {"k": 3, "value": 52}, {"k": 5, "value": 33},
    ]
    assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
