"""Edits of refreshed tables, which keep the original of every other row."""
import json

import pytest
import tensorlane as tl

from scenarios.cache.identity import rows
from scenarios.streaming.replays import fail_once
from sdk_project import pipeline, finish
from sdk_retry import invoke

OUT = "flow.tlane:out"


def test_edits_and_undos_run_only_their_rows(repo):
    # An edit recomputed every row of a refreshed table and forgot KEEP and
    # the originals. An undo recomputed every row of the readers.
    def source(version):
        pipeline(repo, """
from "leaf.py" import cell, size
external t: { key id: int, x: int }
let out = cell(t.x)
let read = size(out.value)
""", f"""
def cell(x: int) -> bytes:
    return f"{{x}}:v{version}/".encode() + b"x" * (70_000 if x % 5 == 4 else 9)

def size(data: bytes) -> str:
    label, padding = data.split(b"/")
    return f"{{label.decode()}}/{{len(padding)}}"
""")

    # Two blocks of rows, each with its input, original and current version.
    model = [[i, 1, 1] for i in range(2052)]
    db = tl.connect(repo)
    table = db.table("flow.tlane:t")

    def check(ran, cache=None):
        result = finish(db.run("flow.tlane:read", cache=cache))
        assert (result["state"], result["completed_rows"]) == ("succeeded", ran)
        found = [row["value"] for row in db.sql('SELECT value FROM "flow.tlane:read" ORDER BY _pos').all()]
        assert found == [f"{x}:v{now}/{70_000 if x % 5 == 4 else 9}" for x, _, now in model]

    def edit(position, x):
        table.upsert([{"id": position, "x": x}])
        model[position:position + 1] = [[x, 2, 2]]

    def refresh(*positions):
        for i in positions:
            model[i][2] = 2
        return f"REFRESH {OUT} WHERE _pos IN {positions}"

    source(1)
    table.append([{"id": i, "x": x} for i, (x, _, _) in enumerate(model)])
    check(2 * len(model))
    source(2)
    check(8, f"KEEP {OUT}; {refresh(0, 4, 2047, 2049)}")
    edit(4, 5004)
    check(2)
    edit(9, 5001)
    check(2)
    edit(2050, 5009)
    edit(len(model), 5003)
    check(4)
    # A refreshed row returns to its original, an edited row has only one.
    model[0][2] = 1
    check(1, f"UNREFRESH {OUT} WHERE _pos IN (0, 4, 9)")
    check(4, refresh(3, 2051))
    edit(3, 6000)
    check(2)
    for row in model:
        row[2] = row[1]
    check(3, "UNREFRESH *")
    edit(1, 7004)
    check(2)
    assert finish(db.run("flow.tlane:read"))["leases"] == 0


def test_a_retry_runs_only_the_readers_of_refreshed_rows(repo):
    # The retry kept the finished refresh, but not which rows it changed. Every
    # row of the reader ran again, with new code although KEEP held the old.
    first, second = "flow.tlane:first", "flow.tlane:second"
    with fail_once() as fails:
        def source(version):
            pipeline(repo, """
from "leaf.py" import one, two
external t: { key id: int, x: int }
let first = one(t.x)
let second = two(first.value)
""", fails + f"""
def one(x: int) -> str:
    return f"{{x}}:a{version}"

def two(text: str) -> str:
    if text.startswith("3:") and {version} > 1 and fails(text):
        raise ValueError("boom")
    return f"{{text}}:b{version}"
""")

        def check(program, now, then):
            assert "boom" in invoke(repo, "run", second, "--cache", program, status=3)["error"]
            assert invoke(repo, "retry")["completed_rows"] == 2
            found = db.sql(f'SELECT value FROM "{second}" ORDER BY _pos').all()
            assert [row["value"] for row in found] == [
                f"{x}:{now if x in (0, 3) else then}" for x in range(40)]

        source(1)
        db = tl.connect(repo)
        db.table("flow.tlane:t").append([{"id": x, "x": x} for x in range(40)])
        finish(db.run(second))
        source(2)
        refresh = f"REFRESH {first} WHERE _pos IN (0, 3)"
        check(f"KEEP {first}; KEEP {second}; {refresh}", "a2:b2", "a1:b1")
        check(f"UNREFRESH {first}", "a1:b2", "a1:b1")


def test_a_whole_refresh_follows_an_edit_of_a_refreshed_table(repo):
    # The refresh asked for the earlier result, which an edit had outdated.
    pipeline(repo, """
from "leaf.py" import size, parts
external t: { key id: int, x: int }
let one = size(t.x)
let many = parts(one.value)
""", """
def size(x: int) -> str:
    return "x" * x

def parts(text: str) -> list[str]:
    return [text, text]
""")
    db = tl.connect(repo)
    table = db.table("flow.tlane:t")
    table.append([{"id": x, "x": x} for x in range(4)])
    finish(db.run("flow.tlane:many"))
    lengths = [0, 1, 2, 3]
    for action in ("REFRESH", "REFRESH", "UNREFRESH", "REFRESH"):
        for targets in (("one",), ("many",), ("one", "many")):
            program = "; ".join(f"{action} flow.tlane:{name}" for name in targets)
            finish(db.run("flow.tlane:many", cache=program))
            lengths[1] += 1
            table.upsert([{"id": 1, "x": lengths[1]}])
            finish(db.run("flow.tlane:many", cache=program))
            found = db.sql('SELECT value FROM "flow.tlane:many" ORDER BY _pos').all()
            assert [len(row["value"]) for row in found] == [n for n in lengths for _ in range(2)]
    assert finish(db.run("flow.tlane:many"))["leases"] == 0


def test_a_table_with_rows_takes_new_names_but_not_new_types(repo):
    # A widened column was reported as stored, and then nothing could read it.
    def declare(columns, value):
        pipeline(repo, f"""
from "leaf.py" import inc
external t: {{ {columns} }}
let out = inc(t.{value})
""", """
def inc(x: int | None) -> int:
    return (x or 0) + 1
""")

    def edit(action, *found):
        text = "".join(json.dumps(row) + "\n" for row in found)
        return invoke(repo, "edit", "flow.tlane:t", action, stdin=text)

    def rows(name):
        return invoke(repo, "sql", f'SELECT * FROM "flow.tlane:{name}" ORDER BY _pos')

    declare("key id: int, x: int", "x")
    edit("append", {"id": 1, "x": 10}, {"id": 2, "x": 20})
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    declare("key n: int, y: int", "y")
    assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
    edit("append", {"n": 3, "y": 30})
    edit("upsert", {"n": 1, "y": 11})
    edit("delete", {"n": 2})
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    assert rows("t") == [{"n": 1, "y": 11}, {"n": 3, "y": 30}]
    assert [row["value"] for row in rows("out")] == [12, 31]
    for columns in ("key n: int, y: int?", "key n: int, y: int, z: str?"):
        declare(columns, "y")
        failed = invoke(repo, "run", "flow.tlane:out", status=1)
        assert "stored rows have { key n: int, y: int }" in failed["error"]
        with pytest.raises(AssertionError, match="stored rows have"):
            edit("append", {"n": 4, "y": 40})
    declare("key n: int, y: int", "y")
    assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
    assert rows("t") == [{"n": 1, "y": 11}, {"n": 3, "y": 30}]
    # An edit compared with the names of the last edit, not of the last run, so
    # two runs that move a name between columns blocked every later edit.
    for columns in ("key id: int, y: int", "key id: int, n: int"):
        declare(columns, columns.split(", ")[1].split(":")[0])
        assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
    edit("delete", {"id": 1})
    edit("upsert", {"id": 3, "n": 31})
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    assert rows("t") == [{"id": 3, "n": 31}]


def test_the_original_code_never_serves_rows_of_kept_code(repo):
    # Rows that new code computed after a KEEP counted as results of the old.
    def source(version):
        pipeline(repo, """
from "leaf.py" import tag, total
external t: { key id: int, x: int }
let out = tag(t.x)
let read = total(out.value)
""", f"""
def tag(x: int) -> int:
    return x * 100 + {version}

def total(x: int) -> int:
    return x
""")

    db = tl.connect(repo)
    table = db.table("flow.tlane:t")

    def check(ran, *expected, cache=None):
        result = finish(db.run("flow.tlane:read", cache=cache))
        assert (result["state"], result["completed_rows"]) == ("succeeded", ran)
        found = db.sql('SELECT value FROM "flow.tlane:read" ORDER BY _pos').all()
        assert [row["value"] for row in found] == list(expected)

    source(1)
    table.append([{"id": 1, "x": 1}, {"id": 2, "x": 2}])
    check(4, 101, 201)
    source(2)
    check(0, 101, 201, cache=f"KEEP {OUT}")
    # The new code computed nothing yet, so the old code can continue.
    source(1)
    check(0, 101, 201)
    source(2)
    table.upsert([{"id": 1, "x": 7}])
    check(2, 702, 201)
    check(0, 702, 201)
    source(1)
    check(4, 701, 201)
    check(0, 701, 201)
    source(2)
    check(0, 701, 201)


def test_an_undo_of_selected_rows_needs_no_temporary_input(repo):
    # The temporary producer ran although the undo reads none of its rows.
    pipeline(repo, """
from "leaf.py" import inc, draw
let n = [1, 2, 3]
temp let t = inc(n.value)
let out = draw(t.value)
""", """
import random

def inc(x: int) -> int:
    return x + 1

def draw(x: int) -> float:
    return x + random.random()
""")

    def run(*cache, status=0):
        result = invoke(repo, "run", OUT, *cache, status=status)
        found = invoke(repo, "sql", f'SELECT value FROM "{OUT}" ORDER BY _pos')
        return result, [row["value"] for row in found]

    _, first = run()
    _, second = run("--cache", f"REFRESH {OUT}")
    assert not set(first) & set(second)
    _, third = run("--cache", f"UNREFRESH {OUT} WHERE _pos < 2")
    assert third == first[:2] + second[2:]
    failed, _ = run("--cache", f"UNREFRESH {OUT}; REFRESH {OUT} WHERE _pos = 0", status=1)
    assert "is temporary" in failed["error"]


@pytest.mark.parametrize("column", ["x", "note"])
def test_a_selected_refresh_ignores_an_edit_that_already_ran(repo, column):
    # The edit of the last run met the refresh of this one in the same reader,
    # which then ran every row and lost what `KEEP` kept.
    def code(version):
        return f"""
def first(x: int) -> str: return f"{{x}}:{version}"
def second(a: str) -> str: return a + ":{version}"
def third(a: str, x: int) -> str: return f"{{a}}:{{x}}:{version}"
"""

    pipeline(repo, """
from "leaf.py" import first, second, third
external t: { key id: int, x: int, note: int }
let e = t extend {
    a = first(e.x)
    b = second(e.a)
    c = third(e.a, e.id)
}
""", code(1))

    def run(*cache):
        result = invoke(repo, "run", "flow.tlane:e", *cache)
        assert result["status"] == "succeeded", result
        return result["completed_rows"]

    table = tl.connect(repo).table("flow.tlane:t")
    rows = [{"id": i, "x": i, "note": 0} for i in range(6)]
    table.append(rows)
    assert run() == 18
    (repo / "leaf.py").write_text(code(2))
    assert run("--cache", "; ".join(f"KEEP flow.tlane:e.{name}" for name in "abc")) == 0
    rows[3][column] = 33
    table.upsert([rows[3]])
    run()
    assert run("--cache", "REFRESH flow.tlane:e.a WHERE _pos IN (0, 2)") == 6
    fresh = {0, 2, 3} if column == "x" else {0, 2}
    found = invoke(repo, "sql", 'SELECT x, a, b, c FROM "flow.tlane:e" ORDER BY _pos')
    for i, row in enumerate(found):
        version, x = 2 if i in fresh else 1, rows[i]["x"]
        a = f"{x}:{version}"
        assert row == {"x": x, "a": a, "b": f"{a}:{version}", "c": f"{a}:{i}:{version}"}, i


def test_kept_actor_state_continues_under_new_code(repo):
    # The new class has another identity, so the kept state was refused.
    def source(extra):
        pipeline(repo, """
from "leaf.py" import Total, plus
deterministic actor total = Total()
deterministic actor other = Total()
let early = [1, 2]
let late = [10, 20]
temp let more = plus(early.value)
let a = total(early.value)
let b = total(late.value)
let c = other(more.value)
""", f"""
def plus(x: int) -> int:
    return x + 1

class Total:
    def __init__(self) -> None:
        self.sum = 0

    def __call__(self, x: int) -> int:
        self.sum += x
        return self.sum + {extra}
""")

    source(0)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert (rows(repo, "a"), rows(repo, "b"), rows(repo, "c")) == ([1, 3], [13, 33], [2, 5])
    source(1000)
    run = invoke(repo, "run", "flow.tlane:b", "--cache", "KEEP flow.tlane:a")
    assert run["status"] == "succeeded", run
    assert (rows(repo, "a"), rows(repo, "b")) == ([1, 3], [1013, 1033])
    # A whole refresh over a temporary table was taken for a selection.
    run = invoke(repo, "run", "flow.tlane:c", "--cache", "REFRESH flow.tlane:c")
    assert run["status"] == "succeeded", run
    assert rows(repo, "c") == [1002, 1005]
