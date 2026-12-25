import socket

import pytest
import tensorlane as tl
from sdk_project import repo, pipeline
from sdk_retry import invoke


def sql(repo, columns, name="out"):
    return invoke(repo, "sql", f'select {columns} from "flow.tlane:{name}" order by _pos')


def run(repo, name="out"):
    result = invoke(repo, "run", f"flow.tlane:{name}")
    assert result["status"] == "succeeded", result
    return result


def test_expansion_identity_after_earlier_parent_changed_and_deleted(repo):
    pipeline(
        repo,
        """
from "leaf.py" import spread, double
external records: { key id:int, x:int }
let expanded = spread(records.x)
let transformed = double(expanded.value)
let out = sql`select value from ${transformed} where value > 10`
""",
        """
def spread(x:int)->list[int]:
    return [x*10+i for i in range(x)]

def double(x:int)->int:
    return 2*x
""",
    )
    records = tl.connect(repo).table("flow.tlane:records")
    records.append([{"id": 1, "x": 1}, {"id": 2, "x": 2}, {"id": 3, "x": 2}])

    def check(values):
        run(repo)
        rows = sql(repo, "value,_id")
        ids = [r["_id"] for r in rows]
        assert [r["value"] for r in rows] == values
        assert len(set(ids)) == len(ids)
        for name in ("expanded", "transformed"):
            assert [r["_id"] for r in sql(repo, "_id", name)] == ids
        assert run(repo)["leases"] == 0
        return ids

    a = check([20, 40, 42, 40, 42])
    records.upsert({"id": 1, "x": 3})
    b = check([60, 62, 64, 40, 42, 40, 42])
    assert b[0] == a[0]
    assert b[3:] == a[1:]
    records.delete({"id": 1})
    assert check([40, 42, 40, 42]) == a[1:]


@pytest.mark.parametrize(
    "kind",
    ["broadcast", "latest", "broadcast_empty", "latest_empty", "broadcast_group", "latest_group"],
)
def test_side_inputs(repo, kind):
    fn = kind.split("_")[0]
    empty = kind.endswith("empty")
    group = kind.endswith("group")
    lookup = "[]" if empty else "[7,9,10]"
    if fn == "broadcast":
        ty, expr = "list[int]", "sum(ys)"
        expected = 0 if empty else 26
    else:
        ty, expr = "int", "ys"
        expected = 10
    xarg = "list[int]" if group else "int"
    xexpr = "sum(x)" if group else "x"
    suffix = " group all" if group else ""
    pipeline(
        repo,
        f"""
from "leaf.py" import combine
let original = [1,2,3,4]
let lookup:int = {lookup}
let out = combine(original.value,{fn}(lookup.value){suffix})
""",
        f"""
def combine(x:{xarg},ys:{ty})->int:
    return {xexpr}+{expr}
""",
    )
    if kind == "latest_empty":
        failed = invoke(repo, "run", "flow.tlane:out", status=1)
        assert failed["status"] == "failed", failed
        assert not invoke(repo, "log")
        return
    run(repo)
    assert sql(repo, "value") == [
        dict(value=i + expected) for i in ([10] if group else [1, 2, 3, 4])
    ]
    assert run(repo)["leases"] == 0


@pytest.mark.parametrize("kind", [
    "broadcast", "sample", "shared", "temp", "source", "computed", "closed", "late",
    "map", "expand", "window", "empty", "lookup", "stored",
])
def test_live_sides(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(6)
        sampled = kind in ("sample", "computed", "closed")
        temporary = kind in ("temp", "source", "empty", "late")
        lookup = "supply()" if kind in ("temp", "computed", "empty", "late", "lookup") else "[7,9,10]"
        if kind == "shared":
            lookup = "[17]"
        arg = "latest(lookup.value)" if sampled else "broadcast(lookup.value)"
        side = {"empty": 0, "shared": 17}.get(kind, 10 if sampled else 26)
        function = "combine" if sampled or kind == "shared" else "joined"
        prefix = "temp " if kind in ("temp", "empty", "late", "lookup") else ""
        driver = "temp " if temporary else ""
        suffix = " group all"
        if kind in ("map", "expand", "window"):
            function = kind + "_side"
            suffix = ", @batch=1" if kind == "window" else ""
        pipeline(repo, f"""
from "leaf.py" import supply, source, combine, joined, map_side, expand_side, window_side
{driver}let data = source()
{prefix}let lookup = {lookup}
let out = {function}(data.value, {"lookup.value" if kind == "shared" else arg}{suffix})
""", f"""
from collections.abc import Iterator
import socket
addr = {control.getsockname()!r}

def supply() -> Iterator[int]:
    if {kind == "empty"}:
        return
    yield 7
    yield 9
    yield 10

def source() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(b"holding", addr)
        if gate.recvfrom(128) != (b"go", addr):
            raise RuntimeError("unapproved release")
    if {kind == "late"}:
        raise ValueError("late driver failure")
    yield 12

def combine(rows: Iterator[int], value: int) -> int:
    result = next(rows) + value
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as event:
        event.sendto(str(result).encode(), addr)
    return result + sum(rows)

def joined(rows: Iterator[int], values: list[int]) -> int:
    return combine(rows, sum(values))

def map_side(row: int, values: list[int]) -> int:
    return joined(iter([row]), values)

def expand_side(row: int, values: list[int]) -> list[int]:
    return [map_side(row, values), row]

def window_side(rows: list[int], values: list[int]) -> int:
    return joined(iter(rows), values)
""")
        prebuilt = kind in ("closed", "stored")
        if prebuilt:
            run(repo, "lookup")
        run_id = invoke(repo, "run", "flow.tlane:out", "--detach")["run_id"]
        observed = {}
        try:
            for _ in range(2):
                event, sender = control.recvfrom(128)
                observed[event] = sender
            assert set(observed) == {b"holding", str(11 + side).encode()}
            info = invoke(repo, "status", run_id)
            assert info["leases"] == (2 if prebuilt else 3), info
            assert bool(invoke(repo, "branch")) == prebuilt
        except TimeoutError:
            pytest.fail(f"consumer blocked, {observed}, {invoke(repo, 'status', run_id)}")
        finally:
            if b"holding" in observed:
                control.sendto(b"go", observed[b"holding"])
        info = invoke(repo, "wait", run_id, "--timeout", "8s", status=int(kind == "late"))
        if kind == "late":
            assert info["status"] == "failed" and "late driver failure" in info["error"], info
            assert not invoke(repo, "branch")
            return
        assert info["status"] == "succeeded", info
        expected = [23 + side]
        if kind in ("map", "window"):
            expected = [11 + side, 12 + side]
        if kind == "expand":
            expected = [11 + side, 11, 12 + side, 12]
        assert sql(repo, "value") == [dict(value=v) for v in expected]
        if kind == "map":
            assert sql(repo, "_id") == sql(repo, "_id", "data")
        if temporary and prefix:
            assert len([p for p in (repo / ".tensorlane/objects").iterdir() if p.is_file()]) == 1
        cached = run(repo)
        assert cached["completed_rows"] == cached["leases"] == 0


@pytest.mark.parametrize("n", [0, 1, 1023, 1024, 1025])
def test_broadcast_temp_boundaries(repo, n):
    pipeline(repo, """
from "leaf.py" import supply, source, combine
temp let lookup = supply()
temp let data = source()
let out = combine(data.value, broadcast(lookup.value) group all)
""", f"""
from collections.abc import Iterator

def source() -> Iterator[int]:
    yield 11
    yield 12

def supply() -> Iterator[int]:
    for i in range({n}):
        yield (17 * i) % 211

def combine(rows: Iterator[int], lookup: list[int]) -> int:
    return sum(rows) + sum((index + 1) * x for index, x in enumerate(lookup))
""")
    info = run(repo)
    assert info["completed_rows"] == n + 3
    expected = 23 + sum(j * ((j - 1) * 17 % 211) for j in range(1, n + 1))
    assert sql(repo, "value") == [dict(value=expected)]
    assert len([p for p in (repo / ".tensorlane/objects").iterdir() if p.is_file()]) == 1
    assert run(repo)["leases"] == 0


def test_latest_retries_with_same_sample(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control, \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as failure:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        failure.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import supply, source, consume
temp let data = source()
let lookup = supply()
let out = consume(data.value, latest(lookup.value) group all)
""", f"""
from collections.abc import Iterator
import socket
addr = {control.getsockname()!r}

def source() -> Iterator[int]:
    yield 11
    yield 12

def supply() -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as event:
        event.sendto(b"sampled", addr)
    yield from (7, 9, 10)

def consume(rows: Iterator[int], sampled: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as event:
        event.sendto(str(sampled).encode(), addr)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        try:
            gate.bind({failure.getsockname()!r})
        except OSError:
            raise ValueError("failed after sample")
    return sum(rows) + sampled
""")
        failed = invoke(repo, "run", "flow.tlane:out", status=1)
        assert failed["status"] == "failed" and failed["completed_rows"] >= 3, failed
        assert "failed after sample" in failed["error"]
        assert [control.recv(128), control.recv(128)] == [b"sampled", b"10"]
        assert not invoke(repo, "branch")
        failure.close()
        done = invoke(repo, "retry", "--workers", "1")
        assert done["retry_of"] == failed["run_id"] and done["status"] == "succeeded", done
        assert control.recv(128) == b"10"
        assert sql(repo, "value") == [dict(value=33)]
        assert run(repo)["leases"] == 0


@pytest.mark.parametrize("kind", ["inline", "stored", "once", "dual", "both"])
def test_side_delivery_roles(repo, kind):
    expression = {
        "once": "only(broadcast(t.value))",
        "dual": "combine(t.value,broadcast(t.value) group all)",
        "both": "mix(rows.value,broadcast(t.value),latest(t.value) group all)",
    }.get(kind, "combine(rows.value,broadcast(t.value) group all)")
    temp = "" if kind == "both" else "temp "
    pipeline(repo, f"""
from "leaf.py" import supply, only, combine, mix
let rows = [11,12]
{temp}let t = supply()
let out = {expression}
""", """
from collections.abc import Iterator

def supply() -> Iterator[int]:
    yield from (7,9,10)

def only(t: list[int]) -> int:
    return sum(t)

def combine(x: Iterator[int], t: list[int]) -> int:
    return sum(x) + 2 * sum(t)

def mix(x: Iterator[int], t: list[int], value: int) -> int:
    return combine(x,t) + 100 * value
""")
    if kind == "stored":
        run(repo, "rows")
    run(repo)
    expected = {"once":26, "dual":78, "both":1075}.get(kind, 75)
    assert sql(repo, "value") == [dict(value=expected)]
    assert run(repo)["leases"] == 0


def test_keyed_side_before_end(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(6)
        (repo / "ops").mkdir()
        (repo / "ops/leaf.py").write_text(f"""
from ._types import Item
from collections.abc import Iterator
import socket
addr = {control.getsockname()!r}

def source() -> Iterator[Item]:
    yield Item(k=8, x=11)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(b"holding", addr)
        assert gate.recvfrom(128) == (b"go", addr)
    yield Item(k=4, x=12)
    yield Item(k=8, x=13)

def combine(rows: Iterator[int], side: list[int]) -> int:
    result = next(rows) + sum(side)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as message:
        message.sendto(str(result).encode(), addr)
    return result + sum(rows)
""")
        pipeline(repo, """
from "ops/leaf.py" import source, combine
type Item { k:int, x:int }
temp let data = source()
let lookup = [7,9,10]
let out = combine(data.x, broadcast(lookup.value) group by data.k)
""")
        run_id = invoke(repo, "run", "flow.tlane:out", "--detach")["run_id"]
        observed = {}
        try:
            for _ in range(2):
                event, sender = control.recvfrom(128)
                observed[event] = sender
            assert set(observed) == {b"holding", b"37"}
        except TimeoutError:
            pytest.fail(f"keyed consumer blocked, {observed}, {invoke(repo, 'status', run_id)}")
        finally:
            if b"holding" in observed:
                control.sendto(b"go", observed[b"holding"])
        assert invoke(repo, "wait", run_id, "--timeout", "8s")["status"] == "succeeded"
        assert sql(repo, "k, value") == [dict(k=8, value=50), dict(k=4, value=38)]
        assert run(repo)["leases"] == 0


@pytest.mark.parametrize("option, expected", [
    ("group by data.k", [50,38]),
    ("group by data.k, @batch=1", [37,39,38]),
    (", @ranks=4", [37,38,39,26]),
])
def test_closed_groups_with_live_side(repo, option, expected):
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from ._types import Item
from collections.abc import Iterator

def source() -> Iterator[Item]:
    for k,v in ((8,11),(4,12),(8,13)):
        yield Item(k=k, x=v)

def combine(rows: list[int], side: list[int]) -> int:
    return sum(rows) + sum(side)
""")
    pipeline(repo, f"""
from "ops/leaf.py" import source, combine
type Item {{ k:int, x:int }}
temp let data = source()
let lookup = [7,9,10]
let out = combine(data.x, broadcast(lookup.value) {option})
""")
    run(repo)
    assert sql(repo, "value") == [dict(value=v) for v in expected]
    assert run(repo)["leases"] == 0
