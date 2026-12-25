"""Refreshing whole invocations with sibling or variable-length outputs."""

import pytest

import tensorlane as tl
from scenarios.refresh import payloads
from sdk_project import pipeline, repo, finish


def test_refresh_expand_resize(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2]
let out = f(input.value)
""", f"""
def f(x: int) -> list[int]:
    return [100 * x + i for i in range(x + {n})]
""")
    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    select = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    finish(db.run(name))
    original = db.sql(select).all()
    assert [r["value"] for r in original] == [200,201,300,301,302,200,201]
    source(2)
    result = finish(db.run(name, cache=f"KEEP {name}; REFRESH {name} WHERE _pos=3"))
    assert result["completed_rows"] == 5
    new = db.sql(select).all()
    assert [r["value"] for r in new] == [200,201,300,301,302,303,304,200,201]
    assert [r["_id"] for r in new[:5]+new[-2:]] == [r["_id"] for r in original]
    assert finish(db.run(name))["leases"] == 0
    assert finish(db.run(name, cache=f"UNREFRESH {name} WHERE value=304"))["completed_rows"] == 0
    assert db.sql(select).all() == original


def test_refresh_expand_ports(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2]
let (a,b) = f(input.value)
""", f"""
def f(x: int) -> tuple[list[int],list[int]]:
    return [100 * x + i for i in range(x - {n})], [x + {n}]
""")
    source(0)
    name = "flow.tlane:a"
    other = "flow.tlane:b"
    db = tl.connect(repo)
    def rows(table):
        return db.sql(f'SELECT _pos, _id, value FROM "{table}" ORDER BY _pos').all()
    finish(db.run(name))
    original = rows(name), rows(other)
    assert [r["value"] for r in original[1]] == [2,0,3,2]
    source(2)
    result = finish(db.run(name, cache=f"KEEP {name}; REFRESH {name} WHERE _pos=0"))
    assert result["completed_rows"] == 1
    assert [r["value"] for r in rows(name)] == [300,301,302,200,201]
    assert [r["value"] for r in rows(other)] == [4,0,3,2]
    assert finish(db.run(name))["leases"] == 0
    assert finish(db.run(name, cache=f"UNREFRESH {other} WHERE value=4"))["completed_rows"] == 0
    assert (rows(name), rows(other)) == original


@pytest.mark.parametrize("expand", [False, True])
def test_refresh_expand_union_undo(repo, expand):
    from sdk_project import kill_isolated_host

    path = repo / "ops"
    path.mkdir()

    def source(replace):
        ty = "Positive | Zero"
        pos = "Positive(amount=x)"
        neg = f"Zero(reason=x + {100 if replace else 0})"
        if expand:
            ty = f"list[{ty}]"
            pos = "[Positive(amount=x), Zero(reason=9), Positive(amount=x+10)]"
            neg = f"[{neg}]"
        (path / "defs.py").write_text(f"""
from ._types import Positive, Zero

def f(x: int) -> {ty}:
    return {pos} if x > {2 if replace else 0} else {neg}
""")
        pipeline(repo, """
from "ops/defs.py" import f
type Positive { amount: int }
type Zero { reason: int }
let t = [2,0,3,2]
let (z: Zero,p: Positive) = f(t.value)
""")

    left = "flow.tlane:p"
    right = "flow.tlane:z"
    db = tl.connect(repo)

    def rows():
        return tuple(db.sql(f'SELECT _pos, _id, {field} FROM "{port}" ORDER BY _pos').all()
                     for port, field in [(left, "amount"), (right, "reason")])

    source(False)
    finish(db.run(left))
    original = rows()
    assert [r["amount"] for r in original[0]] == ([2, 12, 3, 13, 2, 12] if expand else [2, 3, 2])
    assert [r["reason"] for r in original[1]] == ([9, 0, 9, 9] if expand else [0])
    source(True)
    select = f"KEEP {left}; REFRESH {left} WHERE _pos=0"
    other = f"KEEP {left}; REFRESH {right} WHERE _pos=0"
    plan = db.plan(left, cache=select)
    assert plan["plan_hash"] != db.plan(left, cache=other)["plan_hash"]
    assert finish(db.run(left, cache=select, plan=plan["plan_hash"]))["completed_rows"] == 1
    changed = rows()
    assert changed[0] == [dict(row, _pos=i) for i, row in enumerate(original[0][2 if expand else 1:])]
    assert [r["reason"] for r in changed[1]] == ([102, 0, 9, 9] if expand else [102, 0])
    assert changed[1][1:] == [
        dict(row, _pos=i+1) for i, row in enumerate(original[1][1 if expand else 0:])
    ]
    kill_isolated_host(repo)
    assert finish(db.run(left))["leases"] == 0
    assert rows() == changed
    assert finish(db.run(left, cache=f"UNREFRESH {right} WHERE reason=102"))["completed_rows"] == 0
    assert rows() == original
    assert finish(db.run(left, cache="UNREFRESH *"))["leases"] == 0


def test_refresh_expand_order_and_empty_parents(repo):
    inputs = [2, 0, 3, 2]

    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2]
let out = f(input.value)
""", f"""
def f(x: int) -> list[int]:
    return [100 * x + i + 10 * {n} for i in range(x + {n})]
""")

    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    select = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    finish(db.run(name))
    original = db.sql(select).all()

    def verify(program, counts, work):
        expected = [100 * x + 10 * n + i for x, n in zip(inputs, counts) for i in range(x + n)]
        result = finish(db.run(name, cache=program))
        assert result["completed_rows"] == work
        records = db.sql(select).all()
        assert [r["value"] for r in records] == expected
        assert [r["_pos"] for r in records] == list(range(len(expected)))
        assert len({r["_id"] for r in records}) == len(expected)
        assert finish(db.run(name))["leases"] == 0

    source(1)
    verify(f"KEEP {name}; REFRESH {name} WHERE _pos in (0,1,3); UNREFRESH {name} WHERE _pos=2",
           [1, 0, 0, 0], 3)
    verify(f"UNREFRESH {name} WHERE _pos=1; REFRESH {name} WHERE value IN (210,211,301)",
           [1, 0, 1, 0], 7)
    verify(f"REFRESH {name} WHERE TRUE", [1, 0, 1, 1], 10)
    verify(f"REFRESH {name}", [1, 1, 1, 1], 11)
    before = payloads(repo)
    verify(f"UNREFRESH {name} WHERE _pos=3", [1, 0, 1, 1], 0)
    verify(f"UNREFRESH {name} WHERE _pos=0", [0, 0, 1, 1], 0)
    verify(f"UNREFRESH {name} WHERE value=311", [0, 0, 0, 1], 0)
    assert payloads(repo) == before
    verify("UNREFRESH *", [0] * 4, 0)
    assert db.sql(select).all() == original


def test_refresh_expand_aligned_siblings(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2]
let (a,b) = f(input.value)
""", f"""
def f(x: int) -> tuple[int,int]:
    return x + {n}, x * {n}
""")
    source(2)
    a, b = "flow.tlane:a", "flow.tlane:b"
    db = tl.connect(repo)

    def rows():
        return tuple(db.sql(f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos').all()
                     for name in (a, b))

    finish(db.run(a))
    original = rows()
    source(3)
    result = finish(db.run(a, cache=f"KEEP {a}; REFRESH {b} WHERE _pos IN (1,2); UNREFRESH {a} WHERE value=2"))
    assert result["completed_rows"] == 2
    assert rows() == tuple([dict(row, value=v) if i == 2 else row for i, row in enumerate(out)]
                           for out, v in zip(original, [6, 9]))
    assert finish(db.run(a, cache=f"UNREFRESH {a} WHERE value=6"))["completed_rows"] == 0
    assert rows() == original


def test_refresh_expand_new_consumer(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f, increment
let input = [2,0,3,2]
let out = f(input.value)
let after = increment(out.value)
""", f"""
def f(x: int) -> list[int]:
    return [100 * x + i for i in range(x + {n})]

def increment(x: int) -> int:
    return x + 1
""")
    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    finish(db.run(name))
    source(2)
    where = f"REFRESH {name} WHERE _pos=3"
    result = finish(db.run("flow.tlane:after", cache=f"KEEP {name}; {where}"))
    assert result["completed_rows"] == 5 + 9
    expected = [{"value": x} for x in [201, 202, 301, 302, 303, 304, 305, 201, 202]]
    query = 'SELECT value FROM "flow.tlane:after" ORDER BY _pos'
    assert db.sql(query).all() == expected
    assert finish(db.run("flow.tlane:after", cache=where))["completed_rows"] == 5
    assert db.sql(query).all() == expected
    assert finish(db.run("flow.tlane:after"))["leases"] == 0


@pytest.mark.parametrize("alternating", [False, True])
def test_refresh_expand_many_restored_parents(repo, alternating):
    def source(k):
        pipeline(repo, """
from "leaf.py" import f
external rows: { key id:int, x:int }
let out = f(rows.x)
""", f"""
def f(x: int) -> list[str]:
    return [str(x) + '{k}' * 128]
""")

    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    table = db.table("flow.tlane:rows")
    table.append([dict(id=i, x=i) for i in range(2048)])
    finish(db.run(name))
    query = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    original = db.sql(query).all()
    assert [r["value"] for r in original] == [str(i) + "0" * 128 for i in range(2048)]

    source(1)
    assert finish(db.run(name, cache=f"KEEP {name}; REFRESH {name}"))["completed_rows"] == 2048
    changed = [dict(row, value=str(i) + "1" * 128) for i, row in enumerate(original)]
    assert db.sql(query).all() == changed
    before = payloads(repo)
    selected = range(0, 2048, 2) if alternating else range(1, 2047)
    sql = "_pos % 2 = 0" if alternating else "_pos BETWEEN 1 AND 2046"
    assert finish(db.run(name, cache=f"UNREFRESH {name} WHERE {sql}"))["completed_rows"] == 0
    assert db.sql(query).all() == [
        original[i] if i in selected else row for i, row in enumerate(changed)
    ]
    assert finish(db.run(name, cache="UNREFRESH *"))["completed_rows"] == 0
    assert db.sql(query).all() == original
    assert payloads(repo) == before


@pytest.mark.parametrize("qualified", [False, True])
def test_refresh_expand_projected_sibling(repo, qualified):
    from sdk_project import kill_isolated_host

    path = repo / "ops"
    path.mkdir()

    def source(n, fields):
        (path / "project.py").write_text(f"""
from ._types import Detail, Count

def emit(x: int) -> tuple[list[Detail],list[Count]]:
    n = {n}
    return [Detail(extra=x, code=x*100+j, tag=j) for j in range(x+n)], [Count(extra=x, code=x+n)]
""")
        pipeline(repo, f"""
from "ops/project.py" import emit
type Detail {{ extra:int, code:int, tag:int }}
type Count {{ extra:int, code:int }}
let t = [2,3,1]
let (a,b) = emit(t.value)
let chosen = a pick {{ {fields} }}
let count = b omit {{ extra }}
""")
    name = "flow.tlane:chosen"
    other = "flow.tlane:count"
    db = tl.connect(repo)

    def rows():
        return tuple(db.sql(f'SELECT _pos, _id, code FROM "{table}" ORDER BY _pos').all()
                     for table in (name, other))

    source(0, "tag, code")
    finish(db.run(name))
    original = rows()
    assert [r["code"] for r in original[0]] == [200, 201, 300, 301, 302, 100]
    assert [r["code"] for r in original[1]] == [2, 3, 1]
    source(0, "code, tag")
    assert finish(db.run(name))["leases"] == 0
    source(2, "tag, code")
    with pytest.raises(tl.TensorlaneError, match="extra"):
        db.plan(name, cache=f"KEEP {name}; REFRESH {name} WHERE extra=2")
    field = f'"{name}".code' if qualified else 'code'
    rule = f"KEEP {name}; REFRESH {name} WHERE {field} = 201"
    preview = db.plan(name, cache=rule)
    assert finish(db.run(name, cache=rule, plan=preview["plan_hash"]))["completed_rows"] == 5
    new = rows()
    assert [r["code"] for r in new[0]] == [200, 201, 202, 203, 300, 301, 302, 100]
    assert [r["code"] for r in new[1]] == [4, 3, 1]
    kill_isolated_host(repo)
    assert finish(db.run(name))["leases"] == 0
    assert finish(db.run(name, cache=f"UNREFRESH {other} WHERE code=4"))["completed_rows"] == 0
    assert rows() == original


def test_refresh_expand_large_retained_sources(repo):
    """Reuse slices of two blocks which each exceed the idle reader allowance."""
    from sdk_project import kill_isolated_host

    n = 64
    size = 544 * 1024

    def source(mark):
        pipeline(repo, """
from "leaf.py" import f
external rows: { key id:int, x:int }
let out = f(rows.x)
""", f"""
def f(x: int) -> list[str]:
    return [str(x) + "{mark}" * {size}]
""")

    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    db.table("flow.tlane:rows").append([dict(id=i, x=i) for i in range(n)])
    assert finish(db.run(name))["completed_rows"] == n
    query = f'SELECT _pos, _id, length(value) AS n, right(value, 1) AS tail FROM "{name}" ORDER BY _pos'
    original = db.sql(query).all()
    assert [r["n"] for r in original] == [len(str(i)) + size for i in range(n)]
    assert [r["tail"] for r in original] == ["0"] * n
    source(1)
    assert finish(db.run(name, cache=f"KEEP {name}; REFRESH {name}"))["completed_rows"] == n
    assert db.sql(query).all() == [dict(row, tail="1") for row in original]
    before = payloads(repo)
    assert finish(db.run(name, cache=f"UNREFRESH {name} WHERE _pos % 2 = 0"))["completed_rows"] == 0
    kill_isolated_host(repo)
    assert finish(db.run(name))["leases"] == 0
    assert db.sql(query).all() == [dict(row, tail=str(i % 2)) for i, row in enumerate(original)]
    assert finish(db.run(name, cache="UNREFRESH *"))["completed_rows"] == 0
    assert db.sql(query).all() == original
    assert payloads(repo) == before
