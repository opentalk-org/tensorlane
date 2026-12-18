"""Predicate refresh on immutable outputs with repeated values and KEEP."""

import pytest

import tensorlane as tl
from sdk_project import pipeline, repo


def test_ordered_refresh_and_selective_undo(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
let input = [2,0,3,2,6,8]
let out = f(input.value)
""", f"def f(x: int) -> int:\n    return x + {n}\n")

    source(10)
    name = "flow.tlane:out"
    client = tl.open(f"{repo}:{name}")
    select = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    assert client.run()["completed_rows"] == 12
    base = [12, 10, 13, 12, 16, 18]
    ids = [row["_id"] for row in client.sql(select)]
    assert len(set(ids)) == 6

    def check(cache, expected, rows):
        plan = client.plan(cache=cache)
        result = client.run(cache=cache, plan=plan["plan_hash"])
        assert result["completed_rows"] == rows
        assert client.sql(select) == [
            {"_pos": i, "_id": ids[i], "value": v} for i, v in enumerate(expected)
        ]

    with pytest.raises(tl.TensorlaneError, match="absent"):
        client.plan(cache=f"REFRESH {name} WHERE absent=1")

    source(20)
    check(f"KEEP {name}; REFRESH {name} WHERE _pos=3", [12, 10, 13, 22, 16, 18], 1)
    assert client.run()["leases"] == 0
    check(f"REFRESH {name} WHERE value >= 13 AND (value < 18 OR _pos=3); "
          f"UNREFRESH {name} WHERE _pos=3", [12, 10, 23, 12, 26, 18], 2)
    check(f"UNREFRESH {name} WHERE value > 24", [12, 10, 23, 12, 16, 18], 0)
    check(f"UNREFRESH {name}", base, 0)
    check(f"REFRESH {name} WHERE value>100", base, 0)
    check(f"REFRESH {name} WHERE value=12; UNREFRESH {name} WHERE _id='{ids[0]}'",
          [12, 10, 13, 22, 16, 18], 1)
    check("UNREFRESH *", base, 0)
    assert client.run()["leases"] == 0
    check(f"REFRESH {name}", [22, 20, 23, 22, 26, 28], 6)
    check(f"UNREFRESH {name} WHERE _pos IN (1, 4)", [22, 10, 23, 22, 16, 28], 0)
    check("UNREFRESH *", base, 0)


def test_refresh_across_gaps_after_delete(repo):
    def source(n):
        pipeline(repo, """
from "leaf.py" import f
external records: { key id: int, x: int }
let out = f(records.x)
""", f"def f(x: int) -> int:\n    return x + {n}\n")

    source(10)
    root = tl.open(f"{repo}:flow.tlane:records")
    root.append([dict(id=i, x=i) for i in range(7)])
    root.delete([dict(id=0), dict(id=3)])
    name = "flow.tlane:out"
    answer = tl.open(f"{repo}:{name}")
    assert answer.run()["completed_rows"] == 5
    query = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    initial = answer.sql(query)
    assert [r["_pos"] for r in initial] == [1, 2, 4, 5, 6]
    source(20)
    active = answer.run(cache=f"KEEP {name}; REFRESH {name} WHERE _pos IN (3, 4)")
    assert active["completed_rows"] == 1
    assert answer.sql(query) == [dict(row, value=24) if row["_pos"] == 4 else row for row in initial]
    undo = answer.run(cache=f"UNREFRESH {name} WHERE _pos = 4")
    assert undo["completed_rows"] == 0
    assert answer.sql(query) == initial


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
    source = tl.open(f"{repo}:flow.tlane:events")
    answer = tl.open(f"{repo}:flow.tlane:out")
    source.append([dict(id=i, x=x) for i, x in enumerate([2, 0, 3])])
    assert answer.run()["completed_rows"] == 3
    assert answer.run()["leases"] == 0
    assert answer.run(cache="REFRESH flow.tlane:out")["completed_rows"] == 3
    assert answer.sql('SELECT value FROM "flow.tlane:out" ORDER BY _pos') == [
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
    data = tl.open(f"{repo}:flow.tlane:rows")
    data.append([dict(id=i, x=i % 23) for i in range(4111)])
    gaps = {8, 2058, 4100}
    data.delete([dict(id=i) for i in sorted(gaps)])
    name = "flow.tlane:result"
    client = tl.open(f"{repo}:{name}")
    positions = [i for i in range(4111) if i not in gaps]
    assert client.run()["completed_rows"] == len(positions)
    query = f'SELECT _pos, _id, value FROM "{name}" ORDER BY _pos'
    original = client.sql(query)
    assert [r["_pos"] for r in original] == positions
    assert [r["value"] for r in original] == [i % 23 + 10 for i in positions]
    assert len({r["_id"] for r in original}) == len(positions)
    source(20)

    def verify(program, work, changed):
        job = client.run(cache=program)
        assert job["completed_rows"] == work
        assert job["leases"] == 1
        assert client.sql(query) == [
            dict(row, value=row["value"] + (10 if row["_pos"] in changed else 0))
            for row in original
        ]
        assert client.run()["leases"] == 0

    first = {0, 2047, 2048, 4095, 4096, 4110}
    verify(f"KEEP {name}; REFRESH {name} WHERE _pos IN (0,8,2047,2048,4095,4096,4100,4110)", 6, first)
    matched = {i for i in positions if i % 23 + (20 if i in first else 10) >= 25}
    verify(f"UNREFRESH {name} WHERE _pos >= 2047; REFRESH {name} WHERE value >= 25",
           len(matched), matched | {0})
    verify(f"UNREFRESH {name} WHERE _pos > 2047", 0, {i for i in matched | {0} if i <= 2047})
    verify(f"REFRESH {name} WHERE _pos < 0", 0, {i for i in matched | {0} if i <= 2047})
    verify("UNREFRESH *", 0, set())
