"""Multi-writer tables: `p.table(name, Table | Column)` writers at fixed ranks (core-model §2, contract
definitions.md "Naming tables and writers")."""

import dataclasses
import os
from collections.abc import Iterator

import pytest
from conftest import run_script

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


@dataclasses.dataclass
class Seen:
    n: int = 0
    total: int = 0


FRESH = Seen()


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def running(xs: Iterator[dict], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    """A running total per row read; checkpoints after every row."""
    note(log, f"start:{seen.n}")
    for r in xs:
        seen = Seen(seen.n + 1, seen.total + r["x"])
        yield {"id": f"r{seen.n}", "total": seen.total}
        yield seen


def rows(prefix: str, xs) -> list[dict]:
    return [{"id": f"{prefix}{i}", "x": x} for i, x in enumerate(xs)]


def ok(job):
    assert job.wait(60).status == "succeeded", job.status
    return job


def merged(p) -> list[tuple]:
    q = "SELECT _id, _source, x FROM merged ORDER BY _pos"
    return [(r["_id"], r["_source"], r["x"]) for r in p.sql(q).to_pylist()]


WRITER = """
src = p.table({source!r}, {rows!r})
out = p.table("merged", src)
assert out.name == "merged"
job = p.run(out).wait(60)
assert job.status == "succeeded", job.status
"""


def test_writers_from_two_scripts_keep_each_other_and_their_order(p, reopen, tmp_path):
    a, b = rows("a", [3, 1, 2]), rows("b", [9, 8])
    run_script(reopen + WRITER.format(source="a", rows=a), tmp_path / "one")
    run_script(reopen + WRITER.format(source="b", rows=b), tmp_path / "two")
    expected = [(f"a/a{i}", "a", x) for i, x in enumerate([3, 1, 2])] + [
        (f"b/b{i}", "b", x) for i, x in enumerate([9, 8])
    ]
    assert merged(p) == expected, "each writer's rows keep _source, in rank order"
    run_script(reopen + WRITER.format(source="a", rows=a), tmp_path / "again")
    assert merged(p) == expected, "running one writer again keeps the other's rows and the order"


def test_redefining_a_writer_replaces_only_its_rows(p):
    a, b = p.table("a", rows("a", [1, 2])), p.table("b", rows("b", [5]))
    out = p.table("merged", a)
    p.table("merged", b)
    ok(p.run(out))
    a = p.table("a", rows("a", [7]))
    out = p.table("merged", a)
    ok(p.run(out))
    assert merged(p) == [("a/a0", "a", 7), ("b/b0", "b", 5)], "writer a's rows are replaced, b's remain"
    p.drop("a")
    assert merged(p) == [("b/b0", "b", 5)], "dropping a source removes its rows from the writers' table"


def test_writer_type_conflict_fails_naming_both(p):
    a = p.table("a", rows("a", [1, 2]))
    c = p.table("c", [{"id": "c0", "x": "text"}])
    p.table("merged", a)
    with pytest.raises(ValueError, match=r"(?s)merged.*\bx\b") as e:
        p.table("merged", c)  # at definition, before any run
    assert "a" in str(e.value) and "c" in str(e.value), "the error names both writers"
    p.table("one", p.table("two"))
    with pytest.raises(ValueError, match="copies itself"):
        p.run(p.table("two", p.table("one")))


def test_copied_row_joins_back_to_its_source_by_parent(p):
    a = p.table("a", rows("a", [4, 5, 6]))
    ok(p.run(p.table("merged", a)))
    q = "SELECT a._id AS src, m._id AS copy, a.x AS x FROM merged m JOIN a ON m._parent = a._id ORDER BY m._pos"
    assert p.sql(q).to_pylist() == [
        {"src": f"a{i}", "copy": f"a/a{i}", "x": x} for i, x in enumerate([4, 5, 6])
    ]


def test_row_added_to_an_earlier_writer_restarts_a_reader_from_the_link_before_it(p, store, tmp_path):
    log = str(tmp_path / "log")
    a, b = p.table("a", rows("a", [1, 2])), p.table("b", rows("b", [10, 20]))
    p.table("merged", a)
    m = p.table("merged", b)
    totals = p.table("totals", fg.op(running, resume="seen")(m, log))
    ok(p.run(m, totals))
    assert lines(log) == ["start:0"]
    a.append([{"id": "a2", "x": 3}])
    ok(p.run(m, totals))
    assert lines(log) == ["start:0", "start:2"], "the reader restarts after the link before the new row"
    fresh = q = fg.project(p.name + "f", store=str(store) + "f")
    fa, fb = q.table("a", rows("a", [1, 2, 3])), q.table("b", rows("b", [10, 20]))
    q.table("merged", fa)
    fm = q.table("merged", fb)
    ok(q.run(fm, q.table("totals", fg.op(running, resume="seen")(fm, str(tmp_path / "f")))))
    query = "SELECT _id, total FROM totals ORDER BY _pos"
    assert (
        p.sql(query).to_pylist()
        == fresh.sql(query).to_pylist()
        == [{"_id": f"r{i + 1}", "total": t} for i, t in enumerate([1, 3, 6, 16, 36])]
    )


def clip(x: int, model: str) -> str:
    return f"{model}:{x}"


def test_column_writers_copy_their_views_rows_with_the_column_as_value(p):
    p.table("t", rows("r", [1, 2]))
    for x, model in ((1, "fast"), (2, "slow")):
        asked = p.view(model, f"SELECT _id, x FROM t WHERE x = {x}", store=False)
        spoken = p.table("spoken", fg.op(clip)(asked.x, model))
    q = "SELECT _id, _source, _parent, x, value FROM spoken ORDER BY _pos"
    want = [("fast/r0", "fast", "r0", 1, "fast:1"), ("slow/r1", "slow", "r1", 2, "slow:2")]
    for _ in range(2):  # a rerun replaces each writer's rows
        ok(p.run(spoken))
        assert [tuple(r.values()) for r in p.sql(q).to_pylist()] == want, "rank order; the column as value"
