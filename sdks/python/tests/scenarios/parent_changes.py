"""Selected parent replacement with independent observable calls, values and identities."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


def test_selected_parents_and_initial_consumer(repo):
    from sdk_project import kill_isolated_host
    import tensorlane as tl

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import expand, increment
external data: { key id:int, x:int, label:int }
let out = expand(data.x, @batch<=128)
let transformed = increment(out.value)
""", f"""
import socket

def expand(xs: list[int]) -> list[list[int]]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes(xs), {witness.getsockname()!r})
    return [[20*x+j for j in range(x)] for x in xs]

def increment(x: int) -> int:
    return x + 1
""")
        source = tl.connect(repo).table("flow.tlane:data")
        witness.setblocking(False)
        values = {i: i % 4 for i in range(2051)}
        identities = {}
        computed = set()

        def check(selected, first_reader=False):
            target = "flow.tlane:transformed" if first_reader else "flow.tlane:out"
            plan = invoke(repo, "plan", target)
            if selected:
                assert plan["stages"][0]["volume"]["Exact"]["rows_upper_bound"] == len(selected)
            result = invoke(repo, "run", target, "--plan", plan["plan_hash"])
            actual = bytearray()
            while True:
                try:
                    actual.extend(witness.recv(4096))
                except BlockingIOError:
                    break
            # Only selected parents are called, and every value never computed
            # before is computed. A value computed earlier may be reused by
            # measured cost instead (docs/storage.md, "Value reuse").
            wanted = [values[i] for i in selected]
            assert set(actual) <= set(wanted) and len(actual) <= len(wanted), (actual, wanted)
            assert set(wanted) - computed <= set(actual), (actual, wanted)
            computed.update(actual)
            assert result["leases"] == int(bool(selected)) + int(first_reader)
            expected = [((i, j), 20*x+j) for i, x in values.items() for j in range(x)]
            assert result["completed_rows"] == sum(values[i] for i in selected) + first_reader * len(expected)
            query = 'SELECT _pos,_id,value FROM "{}" ORDER BY _pos'
            rows = invoke(repo, "sql", query.format("flow.tlane:out"))
            assert len({r["_id"] for r in rows}) == len(expected)
            for pos, (row, (key, value)) in enumerate(zip(rows, expected, strict=True)):
                assert row == dict(_pos=pos, _id=identities.setdefault(key, row["_id"]), value=value)
            if first_reader:
                assert invoke(repo, "sql", query.format(target)) == [
                    dict(row, value=row["value"]+1) for row in rows
                ]
            assert invoke(repo, "run", target)["leases"] == 0

        source.append([dict(id=i, x=x, label=0) for i, x in values.items()])
        check(values)
        values[0] = 3
        source.upsert(dict(id=0, x=3, label=0))
        check([0], True)
        values[2051] = 7
        source.append(dict(id=2051, x=7, label=0))
        check([2051])
        values.update({0: 0, 2048: 2, 2051: 0})
        source.upsert([dict(id=i, x=values[i], label=0) for i in (0, 2048, 2051)])
        kill_isolated_host(repo)
        check([0, 2048, 2051])
        source.upsert(dict(id=1, x=1, label=17))
        check([])
        source.delete([dict(id=1)])
        del values[1]
        check(values)
        values[2049] = 5
        source.upsert(dict(id=2049, x=5, label=0))
        check([2049])


@pytest.mark.parametrize("kind", ["aligned", "independent", "routes"])
def test_selected_siblings(repo, kind):
    import tensorlane as tl
    from sdk_project import kill_isolated_host

    signature, left, body = {
        "aligned": ("Iterator[tuple[int,int]]", "(a,b)", "for i in range(x): yield i,x"),
        "independent": ("tuple[list[int],list[int]]", "(a,b)", "return list(range(x)),[x]"),
        "routes": ("list[A|B]", "(a:A,b:B)", "return [A(k=i) if i%2==0 else B(k=x) for i in range(x)]"),
    }[kind]
    prefix = {"aligned": "from collections.abc import Iterator", "routes": "from ._types import A,B"}
    (repo/"ops").mkdir()
    (repo/"ops"/"calls.py").write_text(f"""
{prefix.get(kind, "")}
def expand(x: int) -> {signature}:
    {body}
""")
    pipeline(repo, f"""
from "ops/calls.py" import expand
type A {{ k:int }}
type B {{ k:int }}
external data: {{key id:int,x:int}}
let {left} = expand(data.x)
""")
    inputs = [2, 3, 0, 1, 1]
    source = tl.connect(repo).table("flow.tlane:data")
    source.append([dict(id=i, x=x) for i, x in enumerate(inputs)])
    memo = {"a": {}, "b": {}}
    for size in (None, 3, 0, 1, 5):
        if size is not None:
            inputs[0] = size
            source.upsert(dict(id=0, x=size))
        kill_isolated_host(repo)
        result = invoke(repo, "run", "flow.tlane:a")
        selected = inputs if size is None else [size]
        assert result["completed_rows"] == sum(
            x * (2 if kind == "aligned" else 1) + (kind == "independent") for x in selected
        )
        expected = {"a": [], "b": []}
        for i, x in enumerate(inputs):
            for j in range(x):
                if kind != "routes" or j % 2 == 0:
                    expected["a"].append(((i, j), j))
                if kind == "aligned" or kind == "routes" and j % 2:
                    expected["b"].append(((i, j), x))
            if kind == "independent":
                expected["b"].append(((i, 0), x))
        for port, values in expected.items():
            field = "k" if kind == "routes" else "value"
            sql = f'SELECT _pos, _id, {field} FROM "flow.tlane:{port}" ORDER BY _pos'
            rows = invoke(repo, "sql", sql)
            for pos, (row, (key, value)) in enumerate(zip(rows, values, strict=True)):
                assert row[field] == value and row["_pos"] == pos
                assert memo[port].setdefault(key, row["_id"]) == row["_id"]
        assert invoke(repo, "run", "flow.tlane:b")["leases"] == 0
        if kind == "aligned":
            assert memo["a"] == memo["b"]
        else:
            assert set(memo["a"].values()).isdisjoint(memo["b"].values())


def test_failed_expansion_cannot_promote_a_prefix(repo):
    from sdk_project import kill_isolated_host
    import tensorlane as tl

    pipeline(repo, """
from "leaf.py" import explode
external data: {key id:int,x:int}
let out = explode(data.x, @batch<=128)
""", """
def explode(xs: list[int]) -> list[list[int]]:
    if -11 in xs:
        raise ValueError("late parent")
    return [[x]*x for x in xs]
""")
    source = tl.connect(repo).table("flow.tlane:data")
    source.append([dict(id=i, x=0) for i in range(4097)])
    assert invoke(repo, "run", "flow.tlane:out")["completed_rows"] == 0
    source.upsert([dict(id=0, x=3), dict(id=4096, x=-11)])
    old = invoke(repo, "branch")
    failed = invoke(repo, "run", "flow.tlane:out", status=1)
    assert failed["completed_rows"] == 3 and "late parent" in failed["error"]
    kill_isolated_host(repo)
    assert invoke(repo, "branch") == old
    assert invoke(repo, "status", failed["run_id"]) == failed
    retry = invoke(repo, "retry", failed["run_id"], status=1)
    assert retry["status"] == "failed" and "late parent" in retry["error"]
    assert invoke(repo, "branch") == old
    source.upsert(dict(id=4096, x=2))
    assert invoke(repo, "run", "flow.tlane:out")["completed_rows"] == 5
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out" ORDER BY _pos')
    assert [r["value"] for r in rows] == [3, 3, 3, 2, 2]


def test_selected_parent_page_progress(repo):
    from sdk_project import kill_isolated_host
    import tensorlane as tl

    pipeline(repo, """
from "leaf.py" import emit
external raw:{ key id:int, x:int }
let out=emit(raw.x)
""", """
def emit(x:int)->list[int]:
    if x < 0:
        raise ValueError("late selected page")
    return [x]*x
""")
    source = tl.connect(repo).table("flow.tlane:raw")
    for i in range(65):
        source.append(dict(id=i, x=1))
    target = "flow.tlane:out"
    assert invoke(repo, "run", target)["completed_rows"] == 65
    source.upsert([dict(id=i, x=2 if i < 64 else -1) for i in range(65)])
    head = invoke(repo, "branch")
    query = 'SELECT value FROM "flow.tlane:out" ORDER BY _pos'
    for command in [("run", target), ("retry",)]:
        result = invoke(repo, *command, status=1)
        assert result["status"] == "failed" and "late selected page" in result["error"]
        assert result["leases"] == 2 and result["completed_rows"] == 128
        kill_isolated_host(repo)
        assert invoke(repo, "status", result["run_id"]) == result
        assert invoke(repo, "branch") == head
    source.upsert(dict(id=64, x=3))
    done = invoke(repo, "run", target)
    assert done["leases"] == 2 and done["completed_rows"] == 131
    assert [r["value"] for r in invoke(repo, "sql", query)] == [2]*128+[3]*3
    assert invoke(repo, "run", target)["leases"] == 0
