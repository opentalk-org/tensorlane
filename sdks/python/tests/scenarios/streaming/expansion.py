"""Variable outputs from an open row stream retain their parent identities."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("kind", ["list", "iterator", "vector", "filtered", "temp", "early",
                                  "empty", "zero", "late", "cancel"])
def test_open_expansion(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(6)
        temporary = "temp " if kind == "temp" else ""
        values = [] if kind == "empty" else [0]*3 if kind == "zero" else [2, 0, 2, 1]
        filter_sql = 'let chosen = sql`select value from ${raw} where value % 2 = 0`' if kind == "filtered" else ""
        field = "chosen.value" if filter_sql else "raw.value"
        call = {"list": "spread(raw.value)", "vector": "batch(raw.value, @batch<=3)"}.get(kind, f"emit({field})")
        pipeline(repo, f"""
from "leaf.py" import source, spread, emit, batch, total
{temporary}let raw = source()
{filter_sql}
{temporary}let expanded = {call}
let answer = total(expanded.value group all)
""", f"""
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def source() -> Iterator[int]:
    for i, x in enumerate({values}):
        yield x
        if i == 0:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
                try:
                    link.bind(gate)
                except OSError:
                    link.settimeout(12)
                    link.sendto(b"holding", gate)
                    if link.recv(8) != b"go":
                        raise RuntimeError("controlled failure after the first child")

def spread(x: int) -> list[int]:
    return [10*x + i for i in range(x)]

def emit(x: int) -> Iterator[int]:
    yield from spread(x)

def batch(xs: list[int]) -> list[list[int]]:
    return [spread(x) for x in xs]

def total(rows: Iterator[int]) -> int:
    first = next(rows, None)
    if first is None:
        return 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(str(first).encode(), gate)
    return first if {kind == 'early'} else first + sum(rows)
""")
        run = ("run", "flow.tlane:answer")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            if values:
                for _ in range(1 if kind == "zero" else 2):
                    tag, peer = control.recvfrom(32)
                    signals[tag] = peer
                assert set(signals) == ({b"holding"} if kind == "zero" else {b"holding", b"20"})
                status = invoke(repo, "status", rid, "--workers")
                assert status["leases"] == sum(status["workers"].values()) == 3 + bool(filter_sql), status
                assert invoke(repo, "branch") == []
                if kind == "cancel":
                    assert invoke(repo, "cancel", rid)["cancelled"]
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals and kind != "cancel":
                control.sendto(b"fail" if kind == "late" else b"go", signals[b"holding"])
        done = invoke(repo, "wait", rid, status=int(kind in ("cancel", "late")))
        if kind in ("cancel", "late"):
            assert invoke(repo, "branch") == []
            assert done["completed_rows"] == 0
            if kind == "cancel":
                assert done["status"] == "cancelled"
                return
            assert done["status"] == "failed"
    if kind == "late":
        done = invoke(repo, "retry", rid, "--workers", "1")
        assert done["retry_of"] == rid
    assert done["status"] == "succeeded", done
    expected = [10*x+i for x in values if not filter_sql or x % 2 == 0 for i in range(x)]
    result = expected[0] if kind == "early" else sum(expected)
    assert invoke(repo, "sql", 'select * from "flow.tlane:answer"') == [{"value": result}]
    if temporary:
        assert all(f.stat().st_size < 4096 for f in (repo/".tensorlane/objects").rglob("*") if f.is_file())
    else:
        query = 'select _id, _pos, value from "flow.tlane:expanded" order by _pos'
        rows = invoke(repo, "sql", query)
        assert [x["value"] for x in rows] == expected
        assert [x["_pos"] for x in rows] == list(range(len(expected)))
        assert len({x["_id"] for x in rows}) == len(expected)
        closed = ("--store", str(repo.parent / "closed"))
        driver = "chosen" if filter_sql else "raw"
        assert invoke(repo, *closed, "run", f"flow.tlane:{driver}")["leases"] == 1 + bool(filter_sql)
        assert invoke(repo, *closed, *run)["leases"] == 2
        assert invoke(repo, *closed, "sql", query) == rows
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0


@pytest.mark.parametrize("kind", ["iterator", "list", "duplicate", "indexed"])
def test_open_keyed_expansion(repo, kind):
    import json
    import tensorlane as tl

    duplicate = {"duplicate": 1025, "indexed": 2049}.get(kind, 0)
    ops = repo / "ops"
    ops.mkdir()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(5)
        code = f"""
from collections.abc import Iterator
from ._types import Child
import socket
gate = {control.getsockname()!r}

def source(xs: Iterator[int]) -> Iterator[int]:
    yield next(xs)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        try:
            link.bind(gate)
        except OSError:
            link.settimeout(12)
            link.sendto(b"holding", gate)
            assert link.recv(2) == b"go"
    yield from xs

def emit(x: int) -> Iterator[Child]:
    if x == 3 and {duplicate}:
        for i in range({duplicate}):
            yield Child(step=i, amount=i)
        yield Child(step=0, amount=-1)
    else:
        for i in (range(x) if x >= 0 else reversed(range(-x))):
            yield Child(step=i, amount=10*abs(x)+i)

def spread(x: int) -> list[Child]:
    return list(emit(x))

def total(rows: Iterator[int]) -> int:
    first = next(rows)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(str(first).encode(), gate)
    return first + sum(rows)
"""
        leaf = ops / "defs.py"
        leaf.write_text(code)
        language = f"""
from "ops/defs.py" import source, {"spread" if kind == "list" else "emit"}, total
type Child {{ step:int, amount:int }}
external items: {{ key id:int, x:int }}
let raw = source(items.x group all)
let out = {"spread" if kind == "list" else "emit"}(raw.value, @key="step")
let answer = total(out.amount group all)
"""
        pipeline(repo, language)
        table = tl.connect(repo).table("flow.tlane:items")
        inputs = [dict(id=i, x=x) for i, x in enumerate([2, 0, 3])]
        table.append(inputs)
        before = invoke(repo, "branch")
        run = ("run", "flow.tlane:answer")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            for _ in range(2):
                tag, peer = control.recvfrom(32)
                signals[tag] = peer
            assert set(signals) == {b"holding", b"20"}
            assert invoke(repo, "branch") == before
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals:
                control.sendto(b"go", signals[b"holding"])
        done = invoke(repo, "wait", rid, status=int(bool(duplicate)))
        if duplicate:
            assert done["status"] == "failed"
            assert "duplicate" in done["error"]
            assert invoke(repo, "branch") == before
            return
    assert done["status"] == "succeeded"
    query = 'select _id, _pos, step, amount from "flow.tlane:out" order by _pos'
    original = invoke(repo, "sql", query)
    assert [r["amount"] for r in original] == [20, 21, 30, 31, 32]
    assert len({r["_id"] for r in original}) == 5
    assert invoke(repo, *run)["leases"] == 0
    closed = ("--store", str(repo.parent / "closed"))
    invoke(repo, *closed, "edit", table.address, "append", stdin="\n".join(map(json.dumps, inputs)))
    assert invoke(repo, *closed, "run", "flow.tlane:raw")["leases"] == 1
    assert invoke(repo, *closed, *run)["leases"] == 2
    assert invoke(repo, *closed, "sql", query) == original

    # Keep both the parent and emission definitions pinned across the edit.
    table.upsert([dict(id=i, x=x) for i, x in enumerate([-3, -1, -4])])
    assert invoke(repo, *run)["status"] == "succeeded"
    updated = invoke(repo, "sql", query)
    assert [r["amount"] for r in updated] == [32, 31, 30, 10, 43, 42, 41, 40]
    assert len({r["_id"] for r in updated}) == 8
    for new, old in zip((2, 1, 7, 6, 5), original):
        assert updated[new]["_id"] == old["_id"]


@pytest.mark.parametrize("kind", ["crossed", "equal", "independent", "duplicate"])
def test_open_pair_keys(repo, kind):
    """The pair ordinal aligns values even if the two key sequences differ."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        ops = repo / "ops"
        ops.mkdir()
        (ops / "defs.py").write_text(f"""
from ._types import Amber, Blue
from collections.abc import Iterator
import socket
gate = {control.getsockname()!r}

def source() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        try:
            link.bind(gate)
        except OSError:
            link.settimeout(12)
            link.sendto(b"holding", gate)
            assert link.recv(2) == b"go"
    yield 0
    yield 12

def pair(x: int) -> list[tuple[Amber,Blue]]:
    if x == 0:
        return []
    steps = (1, 2) if {kind == 'equal'} else (2, 1)
    if {kind == 'duplicate'} and x == 12:
        steps = (2, 2)
    return [(Amber(x=x+i, step=i+1), Blue(y=x+90+i, step=step))
            for i, step in enumerate(steps)]

def split(x: int) -> tuple[list[Amber],list[Blue]]:
    return ([a for a, _ in pair(x)], [Blue(y=x+90, step=1)])

def signal(n):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(str(n).encode(), gate)

def combine(x: int, y: int) -> int:
    if x == 11:
        signal(x+y)
    return x+y

def total(xs: Iterator[int]) -> int:
    first = next(xs)
    signal(first)
    return first + sum(xs)
""")
        single = kind != "independent"
        use = "let result = combine(a.x,b.y)" if single else """
let left = total(a.x group all)
let right = total(b.y group all)
"""
        pipeline(repo, f"""
from "ops/defs.py" import source, pair, split, combine, total
type Amber {{ x:int, step:int }}
type Blue {{ y:int, step:int }}
let raw = source()
let (a,b) = {"pair" if single else "split"}(raw.value, @key="step")
{use}
""")
        targets = ["result"] if single else ["left", "right"]
        run = ("run", "flow.tlane", *targets)
        rid = invoke(repo, *run, "--detach")["run_id"]
        wanted = {b"holding", b"112"} if single else {b"holding", b"11", b"101"}
        signals = {}
        try:
            for _ in wanted:
                tag, peer = control.recvfrom(32)
                signals[tag] = peer
            assert set(signals) == wanted
            assert invoke(repo, "branch") == []
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", rid, "--workers"))))
        finally:
            if b"holding" in signals:
                control.sendto(b"go", signals[b"holding"])
        done = invoke(repo, "wait", rid, status=int(kind == "duplicate"))
        if kind == "duplicate":
            assert "duplicate" in done["error"] and invoke(repo, "branch") == []
            return
        assert done["leases"] == 2 + len(targets)
    closed = ("--store", str(repo.parent / "closed"))
    assert invoke(repo, *closed, "run", "flow.tlane:raw")["leases"] == 1
    assert invoke(repo, *closed, *run)["leases"] == 1 + len(targets)
    results = [[112, 114, 114, 116]] if single else [[48], [293]]
    for target, expected in zip(targets, results, strict=True):
        query = f'select _id, _pos, value from "flow.tlane:{target}" order by _pos'
        rows = invoke(repo, "sql", query)
        assert [r["value"] for r in rows] == expected
        assert rows == invoke(repo, *closed, "sql", query)
    keys = [2, 1, 2, 1] if kind == "crossed" else [1, 2, 1, 2] if single else [1, 1, 1]
    expected = [101, 102, 102, 103] if single else [101, 90, 102]
    for port, field, values, steps in [("a", "x", [11, 12, 12, 13], [1, 2, 1, 2]),
                                      ("b", "y", expected, keys)]:
        query = f'select _id, _pos, {field}, step from "flow.tlane:{port}" order by _pos'
        rows = invoke(repo, "sql", query)
        assert [r["step"] for r in rows] == steps
        assert [r[field] for r in rows] == values
        assert len({r["_id"] for r in rows}) == len(rows)
        assert rows == invoke(repo, *closed, "sql", query)
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0


def test_retry_preserves_empty_parent_and_interrupted_expansion(repo):
    from sdk_project import kill_isolated_host

    target = "flow.tlane:answer"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as shift:
        shift.bind(("127.0.0.1", 0))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as failure:
            failure.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import expand
let data = [1,2,3]
let answer = expand(data.value)
""", f"""
from collections.abc import Iterator
import socket

def blocked(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return True
    return False

def expand(x: int) -> Iterator[int]:
    fail = blocked({failure.getsockname()[1]})
    move = not fail and blocked({shift.getsockname()[1]})
    if x == (1 if move else 2):
        yield 7
    if x == 3:
        yield 8
        if fail:
            raise RuntimeError("interrupted expansion")
        yield 9
""")
            invoke(repo, "run", "flow.tlane:data")
            branch = invoke(repo, "branch")
            failed = invoke(repo, "run", target, status=1)
            assert "interrupted expansion" in failed["error"]
        kill_isolated_host(repo)
        changed = invoke(repo, "retry", "--only-errors", status=1)
        assert "expansion parent boundary" in changed["error"]
        assert invoke(repo, "branch") == branch
    kill_isolated_host(repo)
    assert invoke(repo, "retry", "--only-errors")["status"] == "succeeded"
    rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
    assert rows == [{"value": i} for i in (7, 8, 9)]
