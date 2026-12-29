"""Finite local Python invocation cases through the real CLI and installed worker."""
from dataclasses import dataclass
import json
import re
import subprocess
from textwrap import indent

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@dataclass(frozen=True)
class Case:
    graph: str
    operator: str
    tables: dict
    inputs: dict
    aligned: tuple = ()


def values(*items):
    return [{"value": v} for v in items]


def grouped(*pairs):
    return [{"k": key, "value": v} for key, v in pairs]


DATA = "let t = [2,0,3,2]"
ROWS = {"t": values(2, 0, 3, 2)}
GROUPS = """
type Point { k: int, x: int }
let g: Point = [{k:2,x:3},{k:1,x:5},{k:2,x:7}]
"""
POINTS = {"g": [{"k": 2, "x": 3}, {"k": 1, "x": 5}, {"k": 2, "x": 7}]}
DOMAINS = GROUPS + """
type Other { uid: int, y: int }
let b: Other = [{uid:1,y:4},{uid:3,y:9},{uid:1,y:2}]
"""
BOTH = {**POINTS, "b": [{"uid": 1, "y": 4}, {"uid": 3, "y": 9}, {"uid": 1, "y": 2}]}
EVENTS = DATA + """
type Positive { amount: int }
type Zero { reason: int }
"""
CHILDREN = values(20, 21, 30, 31, 32, 20, 21)


def case(call, signature, body, expected, graph=DATA, inputs=ROWS, aligned=()):
    """Independent answers are fixed below, including first appearance of each grouping key."""
    if isinstance(expected, list):
        expected = {"out": expected}
    imports = 'from "ops/defs.py" import apply\n'
    prefix = "from collections.abc import Iterator\n" if "Iterator" in signature else ""
    if graph == EVENTS:
        prefix += "from ._types import Positive, Zero\n"
    operator = f"{prefix}\ndef apply{signature}:\n{indent(body, '    ')}\n"
    return Case(f"{imports}{graph}\nlet {call}\n", operator, expected, inputs, aligned)


LIST = "(xs: list[int]) -> int"
STREAM = "(xs: Iterator[int]) -> int"
FOLD = "return sum(xs)"
BOTH_ARGS = "(xs: list[int], ys: Iterator[int]) -> int"
TOTAL = "return 100 * sum(xs) + sum(ys)"
STREAM_BODY = "for i in range(x):\n    yield 10 * x + i"
SIDE = DATA + "\nlet s = [5,9]"
SIDES = {**ROWS, "s": values(5, 9)}
THREE = """
type A { k:int, d:int, x:int }
type B { uid:int, day:int, y:int }
type C { keyid:int, date:int, z:int }
let a:A = [{k:3,d:1,x:4},{k:1,d:1,x:8},{k:3,d:1,x:3}]
let b:B = [{uid:3,day:2,y:2},{uid:1,day:1,y:6}]
let c:C = [{keyid:3,date:1,z:9},{keyid:2,date:1,z:1},{keyid:3,date:2,z:9}]
"""
THREE_INPUTS = {
    "a": [dict(k=3, d=1, x=4), dict(k=1, d=1, x=8), dict(k=3, d=1, x=3)],
    "b": [dict(uid=3, day=2, y=2), dict(uid=1, day=1, y=6)],
    "c": [dict(keyid=3, date=1, z=9), dict(keyid=2, date=1, z=1), dict(keyid=3, date=2, z=9)],
}
CASES = {
    "ready": case('out = apply(t.value group all, @order="ready")', STREAM, FOLD, values(7)),
    "side_window": case('out = apply(t.value, latest(s.value), @batch=3, @order="ready")',
                        "(xs: Iterator[int], anchor: int) -> int", "return 10*sum(xs) + anchor",
                        values(59, 29), SIDE, SIDES),
    "side_rank": case('out = apply(t.value, broadcast(s.value), @ranks=5, @order="ready")',
                      "(xs: Iterator[int], bias: list[int]) -> int", "return sum(xs) + sum(bias)",
                      values(16, 14, 17, 16, 14), SIDE, SIDES),
    "side_tuple": case("(a,b) = apply(t.value, latest(s.value), @batch=3)",
                       "(xs: list[int], y: int) -> tuple[int,int]", "return sum(xs), y-len(xs)",
                       {"a": values(5, 2), "b": values(6, 8)}, SIDE, SIDES, aligned=("a", "b")),
    "co_three": case("out = apply(a.x,b.y,c.z cogroup by a.k == b.uid == c.keyid "
                     "and a.d == b.day == c.date)",
                     "(xs: list[int], ys: Iterator[int], zs: list[int]) -> int",
                     "return 10000*sum(xs) + 100*sum(ys) + sum(zs)",
                     [{"k": 3, "d": 1, "value": 70009}, {"k": 1, "d": 1, "value": 80600},
                      {"k": 3, "d": 2, "value": 209}, {"k": 2, "d": 1, "value": 1}],
                     THREE, THREE_INPUTS),
    "reverse_parent": case("out = apply(t.value, @batch<=3)",
                           "(xs: list[int]) -> Iterator[tuple[int,int]]",
                           "for j in range(max(xs)):\n    for i in reversed(range(len(xs))):\n"
                           "        if xs[i] > j:\n            yield i,10*xs[i]+j", CHILDREN),
    "scalar": case("out = apply(t.value)", "(x: int) -> int", "return 3*x - 1",
                   values(5, -1, 8, 5), aligned=("t", "out")),
    "vector": case("out = apply(t.value, @batch<=3)", "(xs: list[int]) -> list[int]",
                   "return [3*x-1 for x in xs]", values(5, -1, 8, 5), aligned=("t", "out")),
    "expand": case("out = apply(t.value)", "(x: int) -> list[int]",
                   "return [10*x+j for j in range(x)]", CHILDREN),
    "iterator": case("out = apply(t.value)", "(x: int) -> Iterator[int]", STREAM_BODY, CHILDREN),
    "empty_emit": case("out = apply(t.value)", "(x: int) -> Iterator[int]", STREAM_BODY, [],
                       "let t = [0,0]", {"t": values(0, 0)}),
    "group_all": case("out = apply(t.value group all)", LIST, FOLD, values(7)),
    "all_iter": case("out = apply(t.value group all)", STREAM, FOLD, values(7)),
    "all_empty": case("out = apply(t.value group all)", LIST, FOLD, values(0),
                      "let t: int = []", {"t": []}),
    "group_by": case("out = apply(g.x group by g.k)", LIST, FOLD,
                     grouped((2, 10), (1, 5)), GROUPS, POINTS),
    "group_iter": case("out = apply(g.x group by g.k)", STREAM, FOLD,
                       grouped((2, 10), (1, 5)), GROUPS, POINTS),
    "group_mixed": case("out = apply(g.x, g.k group by g.k)",
                        "(xs: Iterator[int], ks: list[int]) -> int",
                        "return sum(v*k for v,k in zip(xs, ks))",
                        grouped((2, 20), (1, 5)), GROUPS, POINTS),
    "many": case("out = apply(t.value group all)", "(xs: list[int]) -> list[int]",
                 "return [len(xs), sum(xs), xs[-1]]", values(4, 7, 2)),
    "many_iter": case("out = apply(g.x group by g.k)", "(xs: Iterator[int]) -> Iterator[int]",
                      "s = 0\nfor x in xs:\n    s += x\n    yield s",
                      grouped((2, 3), (2, 10), (1, 5)), GROUPS, POINTS),
    "window": case("out = apply(t.value, @batch=3)", LIST, FOLD, values(5, 2)),
    "window_group": case("out = apply(g.x group by g.k, @batch=1)", LIST, FOLD,
                         grouped((2, 3), (2, 7), (1, 5)), GROUPS, POINTS),
    "ranks": case("out = apply(t.value, @ranks=5)", LIST, FOLD, values(2, 0, 3, 2, 0)),
    "ranks_iter": case("out = apply(t.value, @ranks=3)", STREAM, FOLD, values(4, 0, 3)),
    "vector_expand": case("out = apply(t.value, @batch<=3)", "(xs: list[int]) -> list[list[int]]",
                          "return [[10*x+j for j in range(x)] for x in xs]", CHILDREN),
    "vector_iter": case("out = apply(t.value, @batch<=3)", "(xs: list[int]) -> Iterator[tuple[int,int]]",
                        "for i,x in enumerate(xs):\n    for j in range(x):\n        yield i,10*x+j", CHILDREN),
    "nested": case("out = apply(t.value)", "(x: int) -> list[list[int]]", "return [[], [x, x+1]]",
                   values([], [2, 3], [], [0, 1], [], [3, 4], [], [2, 3])),
    "list_cell": case("out = apply(t.value)", "(x: int) -> Iterator[list[int]]",
                      "yield [x, 2*x]", values([2, 4], [0, 0], [3, 6], [2, 4])),
    "tuple": case("(a,b) = apply(t.value)", "(x: int) -> tuple[int,int]", "return x*x, 1-x",
                  {"a": values(4, 0, 9, 4), "b": values(-1, 1, -2, -1)}, aligned=("t", "a", "b")),
    "tuple_stream": case("(a,b) = apply(t.value)", "(x: int) -> Iterator[tuple[int,int]]",
                         "for j in range(x):\n    yield x,j",
                         {"a": values(2, 2, 3, 3, 3, 2, 2), "b": values(0, 1, 0, 1, 2, 0, 1)},
                         aligned=("a", "b")),
    "tuple_independent": case("(a,b) = apply(t.value)", "(x: int) -> tuple[list[int],list[int]]",
                              "return [x], [x+j for j in range(x)]",
                              {"a": values(2, 0, 3, 2), "b": values(2, 3, 3, 4, 5, 2, 3)}),
    "tuple_nested": case("(a,b) = apply(t.value)", "(x: int) -> tuple[list[int],int]",
                         "return [x,x], x+1",
                         {"a": values([2, 2], [0, 0], [3, 3], [2, 2]), "b": values(3, 1, 4, 3)},
                         aligned=("t", "a", "b")),
    "co_all": case("out = apply(g.x,b.y cogroup all)", BOTH_ARGS, TOTAL,
                   values(1515), DOMAINS, BOTH),
    "co_by": case("out = apply(g.x,b.y cogroup by g.k == b.uid)", BOTH_ARGS, TOTAL,
                  grouped((2, 1000), (1, 506), (3, 9)), DOMAINS, BOTH),
    "union": case("(z: Zero,p: Positive) = apply(t.value)", "(x: int) -> Positive | Zero",
                  "return Positive(amount=x) if x else Zero(reason=9)",
                  {"p": [{"amount": x} for x in (2, 3, 2)], "z": [{"reason": 9}]}, EVENTS),
    "union_list": case("(p: Positive,z: Zero) = apply(t.value)", "(x: int) -> list[Positive | Zero]",
                       "return [Positive(amount=x), Zero(reason=x+1)] if x else []",
                       {"p": [{"amount": x} for x in (2, 3, 2)],
                        "z": [{"reason": x} for x in (3, 4, 3)]}, EVENTS),
}


def records(repo, name, expected):
    columns = list(expected[0]) if expected else ["value"]
    projection = ",".join(f'"{c}"' for c in columns)
    query = f'SELECT _id,_pos,{projection} FROM "flow.tlane:{name}" ORDER BY _pos'
    rows = invoke(repo, "sql", query)
    ids = [row.pop("_id") for row in rows]
    assert len(set(ids)) == len(expected)
    assert all(re.fullmatch("[a-f0-9]{32}", key) for key in ids)
    assert [row.pop("_pos") for row in rows] == list(range(len(expected)))
    # JSON comparison distinguishes numbers from Booleans even in nested cells.
    assert json.dumps(rows, sort_keys=True) == json.dumps(expected, sort_keys=True)
    return ids


def revisions(repo):
    raw = subprocess.check_output(
        ["git", "for-each-ref", "--format=%(refname) %(objectname)", "refs/tl/runs"], cwd=repo,
        text=True,
    )
    return dict(line.split() for line in raw.splitlines())


@pytest.mark.parametrize("name", CASES)
def test_cli_shape_cold_and_cached(repo, name):
    fixture = CASES[name]
    (repo / "ops").mkdir(exist_ok=True)
    (repo / "ops" / "defs.py").write_text(fixture.operator)
    pipeline(repo, fixture.graph)
    assert invoke(repo, "--locked", "check")["ok"]
    targets = ["flow.tlane", *fixture.tables]
    tables = fixture.inputs | fixture.tables
    expected_rows = sum(map(len, tables.values()))
    refs = {}
    previous = None
    for cold in (True, False):
        plan = invoke(repo, "--locked", "plan", *targets)
        assert revisions(repo) == refs
        assert bool(plan["stages"]) == cold
        info = invoke(repo, "run", *targets, "--plan", plan["plan_hash"])
        uid = info["run_id"]
        assert info["status"] == "succeeded"
        assert info["plan_hash"] == plan["plan_hash"]
        assert invoke(repo, "status", uid) == info
        assert info["leases"] == (len(fixture.inputs) + 1 if cold else 0)
        assert info["completed_rows"] == (expected_rows if cold else 0)
        ref = f"refs/tl/runs/{uid}"
        assert ref not in refs and info["git_sha"] not in refs.values()
        refs[ref] = info["git_sha"]
        assert revisions(repo) == refs
        ids = {key: records(repo, key, rows) for key, rows in tables.items()}
        for port in fixture.aligned:
            assert ids[port] == ids[fixture.aligned[0]]
        if cold:
            previous = (info, ids)
        else:
            assert previous[0]["commit"] == plan["destination"] != info["commit"]
            assert previous[1] == ids


def run_checked(repo, targets):
    plan = invoke(repo, "--locked", "plan", "flow.tlane", *targets)
    info = invoke(repo, "run", "flow.tlane", *targets, "--plan", plan["plan_hash"])
    assert info["status"] == "succeeded"
    assert invoke(repo, "status", info["run_id"]) == info
    return info


@pytest.mark.parametrize("suffix", [" WHERE value > 0", ""])
def test_shape_changes_keep_unaffected_children(repo, suffix):
    pipeline(repo, """
from "leaf.py" import expand, transform, aggregate
external rows: { key id:int, bucket:int, x:int }
let expanded = expand(rows.x)
let transformed = transform(expanded.value)
let renamed = sql`SELECT value AS y FROM ${transformed}__WHERE__`
let grouped = aggregate(rows.x group by rows.bucket)
""".replace("__WHERE__", suffix), """
def expand(x: int) -> list[int]:
    return [10*x + j for j in range(x)]

def transform(x: int) -> int:
    return x * 3 + 5

def aggregate(xs: list[int]) -> list[int]:
    return [sum(xs) + i for i in range(len(xs))]
""")
    edit(repo, "rows", "append", [dict(id=10, bucket=3, x=1), dict(id=11, bucket=3, x=2),
                   dict(id=12, bucket=1, x=2), dict(id=13, bucket=2, x=0)])
    targets = ("renamed", "grouped")

    def check(children, groups):
        assert run_checked(repo, targets)["leases"] > 0
        ids = records(repo, "expanded", values(*children))
        mapped = [v + v + v + 5 for v in children]
        assert records(repo, "transformed", values(*mapped)) == ids
        assert records(repo, "renamed", [{"y": v} for v in mapped]) == ids
        keys = records(repo, "grouped", [dict(bucket=k, value=v) for k, v in groups])
        hit = run_checked(repo, targets)
        assert hit["leases"] == hit["completed_rows"] == 0
        assert records(repo, "expanded", values(*children)) == ids
        return ids, dict(zip(groups, keys, strict=True))

    initial, old = check([10, 20, 21, 20, 21], [(3, 3), (3, 4), (1, 2), (2, 0)])
    edit(repo, "rows", "upsert", [dict(id=10, bucket=1, x=3)])
    changed, moved = check([30, 31, 32, 20, 21, 20, 21], [(1, 5), (1, 6), (3, 2), (2, 0)])
    assert initial[1:] == changed[3:]
    assert initial[0] == changed[0]
    assert old[3, 3] == moved[3, 2]
    assert old[1, 2] == moved[1, 5]
    assert old[2, 0] == moved[2, 0]
    edit(repo, "rows", "delete", [{"id": 10}])
    remaining, after = check([20, 21, 20, 21], [(3, 2), (1, 2), (2, 0)])
    assert remaining == initial[1:]
    assert old[1, 2] == after[1, 2] and old[2, 0] == after[2, 0]


def edit(repo, table, action, rows):
    invoke(repo, "--locked", "edit", f"flow.tlane:{table}", action, stdin="\n".join(map(json.dumps, rows)))


def keyed(repo):
    (repo / "ops").mkdir(exist_ok=True)
    (repo / "ops" / "defs.py").write_text("""
from collections.abc import Iterator
from ._types import Child

def emit(x: int) -> Iterator[Child]:
    if x < 0:
        for i in range(-x):
            yield Child(step=i, amount=i)
        yield Child(step=0, amount=x)
    else:
        for i in {1: [2,3], 2: [0,2,3], 3: [3,0,2]}[x]:
            yield Child(step=i, amount=100*x+i)
""")
    pipeline(repo, """
from "ops/defs.py" import emit
type Child { step:int, amount:int }
external rec: { key id:int, x:int }
let out = emit(rec.x, @key="step")
""")


def test_shape_keys_survive_insertion_and_reorder(repo):
    keyed(repo)
    edit(repo, "rec", "append", [dict(id=30, x=1), dict(id=40, x=1)])

    def check(expected):
        assert run_checked(repo, ("out",))["leases"] > 0
        ids = records(repo, "out", [dict(step=x % 100, amount=x) for x in expected])
        assert run_checked(repo, ("out",))["leases"] == 0
        return ids

    original = check([102, 103, 102, 103])
    edit(repo, "rec", "upsert", [dict(id=30, x=2)])
    inserted = check([200, 202, 203, 102, 103])
    edit(repo, "rec", "upsert", [dict(id=30, x=3)])
    moved = check([303, 300, 302, 102, 103])
    assert inserted[1:] == original
    assert moved == [inserted[i] for i in (2, 0, 1, 3, 4)]


@pytest.mark.parametrize("length", [1, 1024, 1025, 2049])
def test_shape_late_duplicate_prevents_publication(repo, length):
    keyed(repo)
    edit(repo, "rec", "append", [dict(id=30, x=1), dict(id=40, x=-length)])
    head = invoke(repo, "branch")
    for args in (("run", "flow.tlane:out"), ("retry",)):
        info = invoke(repo, *args, status=1)
        assert info["status"] == "failed"
        assert head == invoke(repo, "branch")
        assert "duplicate" in info["error"].lower()
        assert invoke(repo, "status", info["run_id"]) == info
    edit(repo, "rec", "upsert", [dict(id=40, x=2)])
    assert run_checked(repo, ("out",))["leases"] > 0
    records(repo, "out", [dict(step=x % 100, amount=x) for x in [102, 103, 200, 202, 203]])
    assert run_checked(repo, ("out",))["leases"] == 0
