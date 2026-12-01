"""Edits to listed inputs while a job runs (contract execution.md "Project.run", conformance.md)."""

import os
from collections.abc import Iterator

import pytest
from conftest import wait_until

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def gated(x: int, gate: str, log: str) -> int:
    """Row 10 waits for `gate`; every call is logged."""
    with open(log, "a") as f:
        f.write(f"{x}\n")
    if x == 10:
        wait_until(lambda: os.path.exists(gate), 60)
    return 2 * x


def total(ys: Iterator[int]) -> int:
    return sum(ys)


def pair_sum(a: Iterator[dict], b: Iterator[dict]) -> int:
    return sum(r["x"] for r in a) + sum(r["x"] for r in b)


def rows(n: int, start: int = 0) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(start, n)]


def logged(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def test_edits_during_a_run_reach_its_outputs(p, tmp_path):
    gate, log = tmp_path / "gate", str(tmp_path / "log")
    t = p.table("t", rows(20))
    t["y"] = fg.op(gated)(t.x, str(gate), log)
    job = p.run(t)
    wait_until(lambda: "10" in logged(log), deadline=30)
    t.update("3", x=100)
    t.delete("5")
    t.update("15", x=-1)
    gate.touch()
    assert job.wait(60).status == "succeeded"
    want = {str(i): 2 * i for i in range(20) if i != 5} | {"3": 200, "15": -2}
    got = {r["_id"]: r["y"] for r in p.sql("SELECT _id, y FROM t").to_pylist()}
    assert got == want, "the update and the delete show in the outputs, with no stale cell"
    assert p.get(t.y) == [want[str(i)] for i in range(20) if i != 5]


def test_append_then_view_and_n_to_1_never_read_a_null_cell(p, tmp_path):
    gate, log = tmp_path / "gate", str(tmp_path / "log")
    t = p.table("t", rows(12))
    t["y"] = fg.op(gated)(t.x, str(gate), log)
    v = p.view("v", "SELECT _id, y FROM t")
    s = fg.op(total)(t.y)
    job = p.run(t, v, s)
    wait_until(lambda: "10" in logged(log), deadline=30)
    t.append(rows(30, 12))
    gate.touch()
    assert job.wait(60).status == "succeeded"
    seen = p.sql("SELECT _id, y FROM v ORDER BY _pos").to_pylist()
    assert all(r["y"] is not None for r in seen), "a view row never comes before its cell"
    assert sorted(int(r["_id"]) for r in seen) == list(range(30))
    assert p.get(s) == sum(2 * i for i in range(30)), "the N→1 call read every appended row's cell"


def test_listed_table_read_directly_and_through_an_unlisted_op_is_refused(p):
    t = p.table("t", rows(4))
    m = p.table("m", t)
    assert p.run(m).wait(60).status == "succeeded"
    both = fg.op(pair_sum)(t, m)
    with pytest.raises(ValueError, match=r"reads live table t directly and through .*m") as e:
        p.run(t, both)
    assert "pair_sum" in str(e.value), "the error names the consumer"
    assert p.run(t, m, both).wait(60).status == "succeeded", "listing the path runs it"
    assert p.get(both) == 2 * sum(range(4))
