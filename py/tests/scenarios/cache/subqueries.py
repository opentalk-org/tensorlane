"""Subqueries read only the archived columns pinned by the admitted plan."""

import pytest

import tensorlane as tl
from sdk_project import kill_isolated_host, pipeline, repo, finish


@pytest.mark.parametrize("kind", ["direct", "correlated", "renamed", "same_table", "qualified_inner"])
def test_predicate_subquery(repo, kind):
    target = "flow.tlane:out"
    lookup = "flow.tlane:lookup"
    name = "flow.tlane:rows" if kind == "direct" else lookup
    selector = 'value'
    table = name
    if kind in ("same_table", "qualified_inner"):
        table = target
        selector = 'value - 2' if kind == "same_table" else f'"{table}".value - 2'
    def source(offset, spelling):
        pipeline(repo, f"""
from "leaf.py" import f
let rows = [1,2,2,4,5]
let out = f(rows.value)
let {spelling} = rows pick {{ value }}
""", f"""
def f(x: int) -> int:
    return x + {offset}
""")

    source(2, "lookup")
    db = tl.connect(repo)
    assert finish(db.run(target))["completed_rows"] == 10
    query = f'SELECT _pos, _id, value FROM "{target}" ORDER BY _pos'
    original = db.sql(query).all()
    assert [r["value"] for r in original] == [3,4,4,6,7]
    assert [r["value"] for r in db.sql(f'SELECT value FROM "{lookup}" ORDER BY _pos').all()] == [1,2,2,4,5]
    kill_isolated_host(repo)
    source(20, "replaced" if kind == "renamed" else "lookup")
    if kind == "correlated":
        where = f'EXISTS (SELECT 1 FROM "{name}" AS s WHERE s.value = "{target}".value)'
    else:
        where = f'value IN (SELECT {selector} FROM "{table}")'
    program = f"KEEP {target}; REFRESH {target} WHERE {where}"
    plan = db.plan(target, cache=program)
    assert plan["stages"]
    result = finish(db.run(target, cache=program, plan=plan["plan_hash"]))
    assert result["completed_rows"] == 2
    assert db.sql(query).all() == [dict(row,value=22) if row["value"] == 4 else row for row in original]
    assert finish(db.run(target))["leases"] == 0
    assert finish(db.run(target, cache=f'UNREFRESH {target} WHERE value IN (SELECT value FROM "{target}")'))["completed_rows"] == 0
    assert db.sql(query).all() == original


def test_predicate_subquery_visible_alias(repo):
    def source(offset):
        pipeline(repo, """
from "leaf.py" import f
external rows: { key id:int, code:int, hidden:str }
let out = f(rows.code)
let visible = rows pick { code }
""", f"""
def f(x: int) -> int:
    return x + {offset}
""")

    name = "flow.tlane:out"
    source(2)
    tl.connect(repo).table("flow.tlane:rows").append([
        dict(id=i, code=x, hidden="private") for i, x in enumerate([1, 2, 2, 4, 5])
    ])
    db = tl.connect(repo)
    assert finish(db.run(name))["completed_rows"] == 5
    source(20)
    prefix = f"KEEP {name}; REFRESH {name} WHERE "
    with pytest.raises(tl.TensorlaneError, match="hidden"):
        db.plan(name, cache=prefix + "EXISTS (SELECT hidden FROM \"flow.tlane:visible\")")
    run = finish(db.run(name, cache=prefix + 'value IN (SELECT code FROM "flow.tlane:visible")'))
    assert run["completed_rows"] == 2
    assert db.sql(f'SELECT value FROM "{name}" ORDER BY _pos').all() == [
        dict(value=v) for v in [3,22,22,6,7]
    ]


def test_predicate_subquery_from_commit(repo):
    def source(offset, selected):
        pipeline(repo, f"""
from "leaf.py" import f
let rows = [1, 2, 2, 4, 5]
let out = f(rows.value)
let chosen = {selected}
""", f"""
def f(x: int) -> int:
    return x + {offset}
""")

    name = "flow.tlane:out"
    lookup = "flow.tlane:chosen"
    query = f'SELECT value FROM "{lookup}" ORDER BY _pos'
    source(2, [4, 5])
    db = tl.connect(repo)
    first = finish(db.run(["flow.tlane:out", "flow.tlane:chosen"]))
    assert first["completed_rows"] == 12
    assert db.sql(query).all() == [dict(value=4), dict(value=5)]
    source(2, [7, 8])
    assert finish(db.run(["flow.tlane:out", "flow.tlane:chosen"]))["completed_rows"] == 2
    assert db.sql(query).all() == [dict(value=7), dict(value=8)]
    kill_isolated_host(repo)
    source(20, [7, 8])
    where = f'value IN (SELECT value FROM "{lookup}")'
    program = f"KEEP {name}; REFRESH {name} WHERE {where}"
    selection = dict(from_=first["commit"], cache=program)
    preview = db.plan(name, **selection)
    result = finish(db.run(name, plan=preview["plan_hash"], **selection))
    assert result["completed_rows"] == 2
    assert db.sql(f'SELECT value FROM "{name}" ORDER BY _pos').all() == [
        dict(value=v) for v in [3, 22, 22, 6, 7]
    ]


@pytest.mark.parametrize("kind", [
    "ordered", "exists", "not_in", "coalesce", "aggregate",
    "left_null", "both_empty", "self_alias", "null_rhs", "empty_rhs",
    "not_exists_inner", "local_alias", "constant_in", "constant_exists", "local_cte",
    "literal_null",
])
def test_predicate_subquery_children(repo, kind):
    def source(mark):
        pipeline(repo, """
from "leaf.py" import f
let input = [2, 0, 3, 2, 1]
let out = f(input.value)
let blank: int = []
external allowed: {key id:int, flag:int?}
""", f"""
def f(x: int) -> list[int]:
    return [x + {mark}] * x
""")

    name = "flow.tlane:out"
    lookup = 'SELECT flag FROM "flow.tlane:allowed"'
    empty = 'SELECT value FROM "flow.tlane:blank"'
    source(2)
    tl.connect(repo).table("flow.tlane:allowed").append([
        dict(id=i, flag=x) for i, x in enumerate([4, None, 4])
    ])
    db = tl.connect(repo)
    finish(db.run(["flow.tlane:out", "flow.tlane:allowed", "flow.tlane:blank"]))
    read = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    original = db.sql(read).all()
    assert [r["value"] for r in original] == [4, 4, 5, 5, 5, 4, 4, 3]
    assert len({r["_id"] for r in original}) == 8
    assert db.sql(empty).all() == []
    assert db.sql(lookup + " ORDER BY _pos").all() == [dict(flag=x) for x in [4, None, 4]]
    kill_isolated_host(repo)
    source(20)
    pick = f"value IN ({lookup})"
    cases = {
        "left_null": (f'nullif(value, 4) NOT IN ({lookup} WHERE flag IS NOT NULL)', {2,3,4,7}),
        "both_empty": (f'nullif(value, 4) NOT IN ({empty})', set(range(8))),
        "self_alias": (f'EXISTS (SELECT 1 FROM "{name}" AS p WHERE p.value=4 AND p._pos="{name}"._pos)', {0,1,5,6}),
        "null_rhs": (f'(value IN ({lookup})) IS NULL', {2,3,4,7}),
        "empty_rhs": (f'coalesce(value IN ({empty}), true)', set()),
        "not_exists_inner": (f'NOT EXISTS (SELECT 1 FROM "flow.tlane:allowed" AS a WHERE a.flag="{name}".value)', {2,3,4,7}),
        "local_alias": (f'EXISTS (SELECT 1 FROM "{name}" AS __target WHERE __target.value=4 AND __target._pos="{name}"._pos)', {0, 1, 5, 6}),
        "constant_in": ('value IN (SELECT 4)', {0, 1, 5, 6}),
        "constant_exists": ('EXISTS (SELECT 1 WHERE value=4)', {0, 1, 5, 6}),
        "local_cte": ('value IN (WITH "flow.tlane:not_a_table" AS (SELECT 4 AS v) SELECT v FROM "flow.tlane:not_a_table")', {0, 1, 5, 6}),
        "literal_null": ('coalesce(value IN (SELECT cast(NULL AS BIGINT)), TRUE)', set(range(8))),
        "ordered": (f"{pick}; UNREFRESH {name} WHERE _pos=0; REFRESH {name} WHERE value IN ({empty})", {5, 6}),
        "exists": (f'NOT EXISTS ({empty})', set(range(8))),
        "not_in": (f'value NOT IN ({lookup})', set()),
        "coalesce": (f'coalesce({pick}, true)', set(range(8))),
        "aggregate": ('value = (SELECT max(flag) FROM "flow.tlane:allowed")', {0, 1, 5, 6}),
    }
    condition, affected = cases[kind]
    program = f"KEEP {name}; REFRESH {name} WHERE {condition}"
    plan = db.plan(name, cache=program)
    actual = finish(db.run(name, cache=program, plan=plan["plan_hash"]))
    assert actual["completed_rows"] == len(affected)
    assert db.sql(read).all() == [
        dict(row, value=row["value"] + 18) if i in affected else row
        for i, row in enumerate(original)
    ]
    assert finish(db.run(name))["leases"] == 0
    assert finish(db.run(name, cache="UNREFRESH *"))["completed_rows"] == 0
    assert db.sql(read).all() == original


def test_predicate_subquery_from_derived(repo):
    def source(offset):
        pipeline(repo, """
from "leaf.py" import f, selected
let rows = [1,2,2,4,5]
let out = f(rows.value)
external edited: { key id:int, code:int }
let chosen = selected(edited.code)
""", f"""
def selected(x: int) -> int:
    return x

def f(x: int) -> int:
    return x + {offset}
""")

    name = "flow.tlane:out"
    lookup = "flow.tlane:chosen"
    query = f'SELECT value FROM "{lookup}" ORDER BY _pos'
    source(2)
    db = tl.connect(repo)
    choices = db.table("flow.tlane:edited")
    choices.append([dict(id=i, code=x) for i,x in enumerate([4, 5])])
    first = finish(db.run(["flow.tlane:out", "flow.tlane:chosen"]))
    assert first["completed_rows"] == 12
    assert db.sql(query).all() == [dict(value=4), dict(value=5)]
    choices.upsert([dict(id=i, code=x) for i,x in enumerate([7, 8])])
    assert finish(db.run(["flow.tlane:out", "flow.tlane:chosen"]))["completed_rows"] == 2
    assert db.sql(query).all() == [dict(value=7), dict(value=8)]
    kill_isolated_host(repo)
    source(20)
    program = f'KEEP {name}; REFRESH {name} WHERE value IN (SELECT value FROM "{lookup}")'
    selection = dict(from_=first["commit"], cache=program)
    preview = db.plan(name, **selection)
    result = finish(db.run(name, plan=preview["plan_hash"], **selection))
    assert result["completed_rows"] == 2
    assert db.sql(f'SELECT value FROM "{name}" ORDER BY _pos').all() == [
        dict(value=v) for v in [3, 22, 22, 6, 7]
    ]


def test_predicate_subquery_editable_conflict(repo):
    def source(offset):
        pipeline(repo, """
from "leaf.py" import f
let rows = [1,2,2,4,5]
let out = f(rows.value)
external chosen: { key id:int, code:int }
""", f"""
def f(x: int) -> int:
    return x + {offset}
""")

    name = "flow.tlane:out"
    lookup = "flow.tlane:chosen"
    query = f'SELECT code FROM "{lookup}" ORDER BY _pos'
    source(2)
    db = tl.connect(repo)
    choices = db.table(lookup)
    choices.append([dict(id=i, code=x) for i,x in enumerate([4, 5])])
    first = finish(db.run(["flow.tlane:out", "flow.tlane:chosen"]))
    assert first["completed_rows"] == 10
    assert db.sql(query).all() == [dict(code=4), dict(code=5)]
    choices.upsert([dict(id=i, code=x) for i,x in enumerate([7, 8])])
    assert db.sql(query).all() == [dict(code=7), dict(code=8)]
    kill_isolated_host(repo)
    source(20)
    program = f'KEEP {name}; REFRESH {name} WHERE value IN (SELECT code FROM "{lookup}")'
    selection = dict(from_=first["commit"], cache=program)
    # docs/cli.md Local preview forbids selecting an edited input with a divergent --from seed.
    with pytest.raises(tl.PlanStale):
        db.plan(name, **selection)
    with pytest.raises(tl.PlanStale):
        finish(db.run(name, **selection))
    assert db.sql(query).all() == [dict(code=7), dict(code=8)]
