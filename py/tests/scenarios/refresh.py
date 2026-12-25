"""Predicate refresh on immutable outputs with repeated values and KEEP."""

import pytest

import tensorlane as tl
from sdk_project import pipeline, repo, kill_isolated_host, finish


def payloads(repo):
    objects = repo / ".tensorlane/objects"
    return {f.name: f.stat().st_size for f in objects.iterdir() if f.is_file()}


def test_ordered_refresh_and_selective_undo(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2,6,8]
let out = f(input.value)
""", f"def f(x: int) -> int:\n    return x + {n}\n")

    source(10)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    select = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    assert finish(db.run(name))["completed_rows"] == 12
    base = [12, 10, 13, 12, 16, 18]
    ids = [row["_id"] for row in db.sql(select).all()]
    assert len(set(ids)) == 6

    def check(cache, expected, rows):
        plan = db.plan(name, cache=cache)
        result = finish(db.run(name, cache=cache, plan=plan["plan_hash"]))
        assert result["completed_rows"] == rows
        assert db.sql(select).all() == [
            {"_pos": i, "_id": ids[i], "value": v} for i, v in enumerate(expected)
        ]

    with pytest.raises(tl.TensorlaneError, match="absent"):
        db.plan(name, cache=f"REFRESH {name} WHERE absent=1")

    source(20)
    check(f"KEEP {name}; REFRESH {name} WHERE _pos=3", [12, 10, 13, 22, 16, 18], 1)
    assert finish(db.run(name))["leases"] == 0
    check(f"REFRESH {name} WHERE value >= 13 AND (value < 18 OR _pos=3); "
          f"UNREFRESH {name} WHERE _pos=3", [12, 10, 23, 12, 26, 18], 2)
    before = payloads(repo)
    check(f"UNREFRESH {name} WHERE value > 24", [12, 10, 23, 12, 16, 18], 0)
    assert payloads(repo) == before
    check(f"UNREFRESH {name}", base, 0)
    check(f"REFRESH {name} WHERE value>100", base, 0)
    check(f"REFRESH {name} WHERE value=12; UNREFRESH {name} WHERE _id='{ids[0]}'",
          [12, 10, 13, 22, 16, 18], 1)
    check("UNREFRESH *", base, 0)
    assert finish(db.run(name))["leases"] == 0
    check(f"REFRESH {name}", [22, 20, 23, 22, 26, 28], 6)
    check(f"UNREFRESH {name} WHERE _pos IN (1, 4)", [22, 10, 23, 22, 16, 28], 0)
    check("UNREFRESH *", base, 0)


def test_refresh_filters_extended_tables_by_any_column(repo):
    """A filter reads the whole stored table, whichever operation computed each column."""
    def source(n, columns=""):
        pipeline(repo, f"""
from "leaf.py" import double, label
external records: {{ key id: int, kind: str, x: int }}
let rows = records extend {{
  score = double(records.x)
  tag = label(records.kind){columns}
}}
let picked = sql`SELECT id FROM ${{rows}} WHERE kind = 'b'`
""", f"def double(x: int) -> int:\n    return x * 2 + {n}\n\n"
            "def label(kind: str) -> str:\n    return kind.upper()\n")

    source(0)
    db = tl.connect(repo)
    root = db.table("flow.tlane:records")
    root.append([dict(id=i, kind="abc"[i % 3], x=i) for i in range(8)])
    root.delete([dict(id=0), dict(id=4)])
    name = "flow.tlane:rows"
    finish(db.run(name))
    finish(db.run("flow.tlane:picked"))
    ids = [1, 2, 3, 5, 6, 7]

    def check(where, changed, undo=()):
        """The filter recomputes exactly `changed`, then each `undo` restores rows."""
        result = finish(db.run(f"{name}.score", cache=f"KEEP {name}.score; REFRESH {name}.score WHERE {where}"))
        assert result["completed_rows"] == len(changed), where
        for text, restored in undo:
            changed = changed - restored
            assert finish(db.run(f"{name}.score", cache=f"UNREFRESH {name}.score WHERE {text}"))["completed_rows"] == 0
        found = {r["id"]: r["score"] for r in db.sql(f'SELECT id, score FROM "{name}"').all()}
        assert found == {i: i * 2 + (100 if i in changed else 0) for i in ids}, where
        finish(db.run(f"{name}.score", cache="UNREFRESH *"))

    source(100)
    check("id IN (2, 5)", {2, 5})                           # the source of the table
    check("score >= 10", {5, 6, 7})                         # the refreshed column itself
    check("tag = 'B'", {1, 7})                              # another operation
    positions = {r["id"]: r["_pos"] for r in db.sql(f'SELECT id, _pos FROM "{name}"').all()}
    assert positions == {i: i for i in ids}  # deletes leave gaps
    check("score >= 10 AND kind = 'c' OR _pos = 1", {1, 5})  # several of them together
    check(f'"{name}".kind = \'a\'', {3, 6})
    check('id IN (SELECT id FROM "flow.tlane:picked")', {1, 7})
    check("id > 100", set())
    check("id > 2", {3, 5, 6, 7}, [("tag = 'A'", {3, 6}), ("id = 7", {7})])

    with pytest.raises(tl.TensorlaneError, match="absent"):
        db.plan(f"{name}.score", cache=f"REFRESH {name}.score WHERE absent = 1")
    # A column that the starting commit does not store cannot select its rows.
    source(100, "\n  size = double(records.id)")
    with pytest.raises(tl.TensorlaneError, match="no stored column size"):
        db.plan(f"{name}.score", cache=f"REFRESH {name}.score WHERE size > 1")


def test_refresh_across_gaps_after_delete(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
external records: { key id: int, x: int }
let out = f(records.x)
""", f"def f(x: int) -> int:\n    return x + {n}\n")

    source(10)
    db = tl.connect(repo)
    root = db.table("flow.tlane:records")
    root.append([dict(id=i, x=i) for i in range(7)])
    root.delete([dict(id=0), dict(id=3)])
    name = "flow.tlane:out"
    assert finish(db.run(name))["completed_rows"] == 5
    query = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    initial = db.sql(query).all()
    assert [r["_pos"] for r in initial] == [1, 2, 4, 5, 6]
    source(20)
    active = finish(db.run(name, cache=f"KEEP {name}; REFRESH {name} WHERE _pos IN (3, 4)"))
    assert active["completed_rows"] == 1
    assert db.sql(query).all() == [dict(row, value=24) if row["_pos"] == 4 else row for row in initial]
    undo = finish(db.run(name, cache=f"UNREFRESH {name} WHERE _pos = 4"))
    assert undo["completed_rows"] == 0
    assert db.sql(query).all() == initial


def test_whole_refresh_replays_the_actor_without_a_sparse_base(repo):
    pipeline(repo, """
from "leaf.py" import Rolling
deterministic actor a = Rolling(initial=7)
external events: { key id: int, x: int }
let out = a(events.x)
""", """
class Rolling:
    def __init__(self, initial: int):
        self.counter = initial

    def __call__(self, digit: int) -> int:
        self.counter = 3 * self.counter + digit
        return self.counter
""")
    db = tl.connect(repo)
    source = db.table("flow.tlane:events")
    source.append([dict(id=i, x=x) for i, x in enumerate([2, 0, 3])])
    assert finish(db.run("flow.tlane:out"))["completed_rows"] == 3
    assert finish(db.run("flow.tlane:out"))["leases"] == 0
    assert finish(db.run("flow.tlane:out", cache="REFRESH flow.tlane:out"))["completed_rows"] == 3
    assert db.sql('SELECT value FROM "flow.tlane:out" ORDER BY _pos').all() == [
        {"value": 23}, {"value": 69}, {"value": 210}
    ]


def test_refresh_and_undo_across_storage_blocks(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
external rows: { key id: int, x: int }
let result = f(rows.x)
""", f"def f(x: int) -> int:\n    return x + {n}\n")

    source(10)
    db = tl.connect(repo)
    data = db.table("flow.tlane:rows")
    data.append([dict(id=i, x=i % 23) for i in range(4111)])
    gaps = {8, 2058, 4100}
    data.delete([dict(id=i) for i in sorted(gaps)])
    name = "flow.tlane:result"
    positions = [i for i in range(4111) if i not in gaps]
    assert finish(db.run(name))["completed_rows"] == len(positions)
    query = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    original = db.sql(query).all()
    assert [r["_pos"] for r in original] == positions
    assert [r["value"] for r in original] == [i % 23 + 10 for i in positions]
    assert len({r["_id"] for r in original}) == len(positions)
    source(20)

    def verify(program, work, changed):
        job = finish(db.run(name, cache=program))
        assert job["completed_rows"] == work
        assert job["leases"] == 1
        assert db.sql(query).all() == [
            dict(row, value=row["value"] + (10 if row["_pos"] in changed else 0))
            for row in original
        ]
        assert finish(db.run(name))["leases"] == 0

    first = {0, 2047, 2048, 4095, 4096, 4110}
    verify(f"KEEP {name}; REFRESH {name} WHERE _pos IN (0,8,2047,2048,4095,4096,4100,4110)", 6, first)
    matched = {i for i in positions if i % 23 + (20 if i in first else 10) >= 25}
    verify(f"UNREFRESH {name} WHERE _pos >= 2047; REFRESH {name} WHERE value >= 25",
           len(matched), matched | {0})
    verify(f"UNREFRESH {name} WHERE _pos > 2047", 0, {i for i in matched | {0} if i <= 2047})
    verify(f"REFRESH {name} WHERE _pos < 0", 0, {i for i in matched | {0} if i <= 2047})
    verify("UNREFRESH *", 0, set())


def test_wide_undo(repo):
    """The same row choices apply to all 64 visible result columns."""
    n = 2048
    width = 64
    path = repo / "ops"
    path.mkdir()

    def source(mark):
        fields = ", ".join(f"c{i}:int" for i in range(width))
        emit = ", ".join(f"c{i}=x+{i}+{mark}" for i in range(width))
        (path / "wide.py").write_text(f"""
from ._types import Wide

def f(x: int) -> Wide:
    return Wide({emit})
""")
        pipeline(repo, f"""
from "ops/wide.py" import f
type Wide {{ {fields} }}
external rows: {{ key id:int, x:int }}
let out = f(rows.x)
""")

    source(0)
    name = "flow.tlane:out"
    db = tl.connect(repo)
    db.table("flow.tlane:rows").append([dict(id=i, x=i) for i in range(n)])
    assert finish(db.run(name))["completed_rows"] == n
    query = f'SELECT _pos, _id, * FROM "{name}" ORDER BY _pos'
    original = db.sql(query).all()

    def expected(i, mark):
        return {"_id": original[i]["_id"], "_pos": i,
                **{f"c{j}": i + j + mark for j in range(width)}}

    assert original == [expected(i, 0) for i in range(n)]
    source(10000)
    assert finish(db.run(name, cache=f"KEEP {name}; REFRESH {name}"))["completed_rows"] == n
    changed = [expected(i, 10000) for i in range(n)]
    assert db.sql(query).all() == changed
    before = payloads(repo)
    assert finish(db.run(name, cache=f"UNREFRESH {name} WHERE _pos % 2 = 0"))["completed_rows"] == 0
    kill_isolated_host(repo)
    assert finish(db.run(name))["leases"] == 0
    assert db.sql(query).all() == [original[i] if i % 2 == 0 else row for i, row in enumerate(changed)]
    assert finish(db.run(name, cache="UNREFRESH *"))["completed_rows"] == 0
    assert db.sql(query).all() == original
    assert payloads(repo) == before
