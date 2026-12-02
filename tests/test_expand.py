"""1→N ops: per-parent children in chunks (core-model §5 "Children", contract cache.md "Per-parent")."""

import asyncio
import os
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from conftest import wait_until, within

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def kids(x: int) -> Iterator[dict]:
    for i in range(x):
        yield {"v": 10 * x + i}


def keyed(x: int) -> Iterator[dict]:
    for i in range(x):
        yield {"id": f"k{x}-{i}", "v": i}


def named(name: str) -> Iterator[dict]:
    yield {"id": name, "v": 1}


def logged_kids(x: int, log: str) -> Iterator[dict]:
    note(log, f"old:{x}")
    for i in range(x):
        yield {"v": 10 * x + i}


def logged_kids_new(x: int, log: str) -> Iterator[dict]:
    note(log, f"new:{x}")
    for i in range(x):
        yield {"v": x * 10 + i}


def bumped(x: int, extra: str) -> Iterator[dict]:
    for i in range(x + int(Path(extra).read_text())):
        yield {"v": 100 * x + i}


def many(n: int, gate: str) -> Iterator[dict]:
    for i in range(n):
        if i == n - 10:
            wait_until(lambda: os.path.exists(gate), 60)
        yield {"v": i, "pad": "x" * 64}


def dies_near_the_end(n: int, log: str) -> Iterator[dict]:
    note(log, "start")
    for i in range(n):
        if i == n - 100 and not os.path.exists(log + ".died"):
            note(log + ".died", "x")
            os._exit(9)
        yield {"id": f"c{i}", "v": i}


def waits_on_a(name: str, gate: str) -> Iterator[dict]:
    if name == "a":
        wait_until(lambda: os.path.exists(gate), 60)
    for i in range(3):
        yield {"v": i}


IN_FLIGHT = [0]


async def gauged(x: int) -> AsyncIterator[dict]:
    IN_FLIGHT[0] += 1
    await asyncio.sleep(0.05)
    peak = IN_FLIGHT[0]
    IN_FLIGHT[0] -= 1
    for i in range(2):
        yield {"peak": peak, "i": i}


def double(v: int) -> int:
    return 2 * v


def parents(*xs: int) -> list[dict]:
    return [{"id": "abcdefgh"[i], "x": x, "name": "abcdefgh"[i]} for i, x in enumerate(xs)]


def slow_double(v: int) -> int:
    time.sleep(0.5)  # it ends well after the expansion that hit
    return 2 * v


def ok(job, deadline: float = 60):
    assert job.wait(deadline).status == "succeeded", job.status
    return job


def rows(p, q: str) -> list[dict]:
    return p.sql(q).to_pylist()


def rss_mb() -> float:
    return int(next(x for x in open("/proc/self/status") if x.startswith("VmRSS")).split()[1]) / 1024


def test_children_ids_parents_and_order(p):
    t = p.table("t", parents(2, 1, 3))
    o = p.table("o", fg.op(kids)(t.x))
    k = p.table("k", fg.op(keyed)(t.x))
    ok(p.run(o, k))
    pos = {r["_id"]: r["_pos"] for r in rows(p, "SELECT _id, _pos FROM t")}
    got = rows(p, "SELECT _id, _parent, _pos, v FROM o ORDER BY _pos")
    assert [(r["_id"], r["_parent"], r["v"]) for r in got] == [
        ("a/0", "a", 20),
        ("a/1", "a", 21),
        ("b/0", "b", 10),
        ("c/0", "c", 30),
        ("c/1", "c", 31),
        ("c/2", "c", 32),
    ]
    for r in got:
        i = int(r["_id"].split("/")[1])
        assert r["_pos"][-len(pos[r["_parent"]]) - 1 :] == pos[r["_parent"]] + [i], "_pos = P ++ [i]"
    assert [r["_id"] for r in rows(p, "SELECT _id FROM k ORDER BY _pos")] == [
        "k2-0",
        "k2-1",
        "k1-0",
        "k3-0",
        "k3-1",
        "k3-2",
    ], "key= gives _id"


def test_children_read_a_column_computed_in_the_same_run(p):
    t = p.table("t", [{"id": f"p{x}", "x": x} for x in range(1, 41)])
    t["y"] = fg.op(double)(t.x)
    o = p.table("o", fg.op(kids)(t.y))
    ok(p.run(t.y, o))
    got = rows(p, "SELECT count(*) AS n, count(v) AS nv, sum(v) AS s FROM o")[0]
    want = []
    for y in range(2, 81, 2):
        want.extend(10 * y + i for i in range(y))
    assert got == {"n": len(want), "nv": len(want), "s": sum(want)}, "each parent read its computed y"


def total(xs: Iterator[int]) -> int:
    return sum(xs)


def test_appended_parents_read_their_computed_column_beside_an_n_to_1(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    o = p.table("o", fg.op(kids)(t.y))
    tot = fg.op(total)(t.x)  # a second reader of t in the run (test_properties incremental_equals_fresh)
    ok(p.run(t, o, tot))
    t.append([{"id": "b", "x": 2}])
    job = p.run(t, o, tot).wait(60)
    assert job.status == "succeeded", rows(p, f"SELECT _id, message FROM fg.errors WHERE job = '{job.id}'")
    assert sorted(r["v"] for r in rows(p, "SELECT v FROM o")) == [20, 21, 40, 41, 42, 43]


def test_parents_read_their_computed_column_beside_an_n_to_1_that_hits(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    o = p.table("o", fg.op(kids)(t.y))
    tot = fg.op(total)(t.x)
    ok(p.run(tot))  # its chain hits in the next run, in the lease that computes t.y
    job = p.run(t, o, tot).wait(60)
    assert job.status == "succeeded", rows(p, f"SELECT _id, message FROM fg.errors WHERE job = '{job.id}'")
    assert sorted(r["v"] for r in rows(p, "SELECT v FROM o")) == [20, 21]


def test_children_read_a_column_beside_an_expansion_that_hits(p):
    t = p.table("t", [{"id": "a", "x": 2}])
    o = p.table("o", fg.op(kids)(t.x))
    ok(p.run(o))  # the expansion hits in the next run and ends first, in the lease that computes o.w
    o["w"] = fg.op(slow_double)(o.v)
    q = p.table("q", fg.op(kids)(o.w))
    job = p.run(o, q).wait(60)
    assert job.status == "succeeded", rows(p, f"SELECT _id, message FROM fg.errors WHERE job = '{job.id}'")
    assert len(rows(p, "SELECT v FROM q")) == 40 + 42


def test_parents_whose_values_changed_expand_again(p):
    p.table("t", [{"id": f"p{x}", "x": x} for x in range(1, 4)])
    ok(p.run(p.table("o", fg.op(kids)(p.table("t").x))))
    t = p.table("t", [{"id": f"p{x}", "x": x + 1} for x in range(1, 4)])  # same ids, new values
    ok(p.run(p.table("o", fg.op(kids)(t.x))))
    want = []
    for y in range(2, 5):
        want.extend(10 * y + i for i in range(y))
    assert sorted(r["v"] for r in rows(p, "SELECT v FROM o")) == sorted(want), (
        "no child of an old value stays"
    )


def test_calls_are_recorded_like_row_ops(p):
    t = p.table("t", [{"id": f"p{x}", "x": x % 3} for x in range(300)])
    ok(p.run(p.table("o", fg.op(kids)(t.x))))
    q = "SELECT count(*) AS n, sum(rows_in) AS rows_in, sum(rows_out) AS rows_out FROM fg.calls WHERE op = 'kids'"
    got = rows(p, q)[0]
    assert got["rows_in"] == 300 and got["rows_out"] == 300, got  # 100 parents of each 0, 1 and 2
    assert got["n"] < 300 / 4, "parents share calls"


def test_deleting_a_parent_removes_its_children(p):
    t = p.table("t", parents(2, 1, 3))
    o = p.table("o", fg.op(kids)(t.x))
    o["w"] = fg.op(double)(o.v)
    ok(p.run(o))
    t.delete("c")
    ok(p.run(o))
    assert rows(p, "SELECT _parent, v, w FROM o ORDER BY _pos") == [
        {"_parent": "a", "v": 20, "w": 40},
        {"_parent": "a", "v": 21, "w": 42},
        {"_parent": "b", "v": 10, "w": 20},
    ], "the children and their cells are gone"


def test_duplicate_child_id_fails_the_job_with_a_reason(p, capfd):
    t = p.table("t", [{"id": "a", "name": "x"}, {"id": "b", "name": "x"}])
    o = p.table("o", fg.op(named)(t["name"]))
    assert p.run(o).wait(60).status == "failed"
    err = capfd.readouterr().err
    assert "x" in err and "a" in err and "b" in err, f"the reason names the id and both parents: {err}"
    t.update("b", name="y")
    ok(p.run(o))
    t.append([{"id": "c", "name": "y"}])
    assert p.run(o).wait(60).status == "failed", "a new parent yielding an existing id"
    assert "y" in capfd.readouterr().err
    t.delete("b")
    ok(p.run(o))
    assert rows(p, "SELECT _id, _parent FROM o ORDER BY _pos") == [
        {"_id": "x", "_parent": "a"},
        {"_id": "y", "_parent": "c"},
    ], "a deleted parent's ids are free again"


@pytest.mark.embed_only  # measures this process, where the embedded node runs
def test_large_parent_streams_bounded_chunks_before_it_ends(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "big", "n": 200_000}])
    o = p.table("o", fg.op(many)(t.n, str(gate)))
    o["w"] = fg.op(double)(o.v)
    before = rss_mb()
    job = p.run(o)
    try:
        q = "SELECT count(w) AS n FROM o"
        wait_until(lambda: rows(p, q)[0]["n"] > 100_000, deadline=90)
        assert job.status == "running", "downstream rows commit before the parent returns"
        assert rss_mb() - before < 300, "node memory stays flat"
    finally:
        gate.touch()
    ok(job, 90)
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS ids, sum(w) AS w FROM o") == [
        {"n": 200_000, "ids": 200_000, "w": 200_000 * 199_999}
    ]


def test_interrupted_parent_keeps_its_chunks_and_restart_matches(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", [{"id": "p", "n": 5000}])
    o = p.table("o", fg.op(dies_near_the_end)(t.n, log))
    ok(p.run(o))
    assert lines(log) == ["start", "start"], "the partial parent is called again, never a hit"
    got = rows(p, "SELECT _id, v FROM o ORDER BY _pos")
    assert got == [{"_id": f"c{i}", "v": i} for i in range(5000)], "same children, same order, once each"
    ok(p.run(o))
    assert lines(log) == ["start", "start"], "the finished parent is a hit"


def test_keep_reuses_children_of_done_parents(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", parents(2, 1))
    o = p.table("o", fg.op(logged_kids, name="kids")(t.x, log))
    ok(p.run(o))
    new = fg.op(logged_kids_new, name="kids")
    t.append(parents(2, 1, 3)[2:])
    o = p.table("o", new(t.x, log))
    ok(p.run(o, keep=[new]))
    assert lines(log) == ["old:2", "old:1", "new:3"], "done parents reuse every child; new ones run new code"
    assert [r["v"] for r in rows(p, "SELECT v FROM o ORDER BY _pos")] == [20, 21, 10, 30, 31, 32]


def test_sliced_refresh_replaces_children_and_removes_obsolete_ones(p, tmp_path):
    extra = tmp_path / "extra"
    extra.write_text("1")
    t = p.table("t", parents(2, 1))
    op = fg.op(bumped)
    o = p.table("o", op(t.x, str(extra)))
    ok(p.run(o))
    assert [r["v"] for r in rows(p, "SELECT v FROM o ORDER BY _pos")] == [200, 201, 202, 100, 101]
    extra.write_text("0")
    ok(p.run(o, refresh={op: p.view("only_a", "SELECT _id FROM t WHERE _id = 'a'")}))
    assert rows(p, "SELECT _parent, v FROM o ORDER BY _pos") == [
        {"_parent": "a", "v": 200},
        {"_parent": "a", "v": 201},
        {"_parent": "b", "v": 100},
        {"_parent": "b", "v": 101},
    ], "only a recomputes, and its third child is gone"


def test_unchanged_rerun_reads_no_rows(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", parents(2, 1, 3))
    o = p.table("o", fg.op(logged_kids)(t.x, log))
    o["w"] = fg.op(double)(o.v)
    ok(p.run(o))
    job = ok(p.run(o))
    assert len(lines(log)) == 3, "no parent runs again"
    read = job.progress().to_pylist()
    assert sum(r["done"] + r["failed"] for r in read) == 0, f"nothing is computed: {read}"
    calls = rows(p, f"SELECT op, status, rows_in, rows_cached FROM fg.calls WHERE job = '{job.id}'")
    assert calls == [], f"nothing is read, not even as cache hits: {calls}"
    assert [r["w"] for r in rows(p, "SELECT w FROM o ORDER BY _pos")] == [40, 42, 20, 60, 62, 64]


def test_async_generator_is_one_to_n_with_concurrency(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(16)])
    o = p.table("o", fg.op(gauged, concurrency=4)(t.x))
    ok(p.run(o))
    got = rows(p, "SELECT _parent, i, peak FROM o ORDER BY _pos")
    assert [(r["_parent"], r["i"]) for r in got] == [(str(x // 2), x % 2) for x in range(32)]
    assert max(r["peak"] for r in got) == 4, "four parents in flight"


def test_slow_parent_holds_back_no_other_parent(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", parents(*range(8)))
    op = fg.op(waits_on_a)
    o = p.table("o", op(t["name"], str(gate)))
    p.worker("w", ops=[op], count=2)
    job = p.run(o)
    try:
        q = "SELECT count(*) AS n FROM o WHERE _parent <> 'a'"
        within(wait_until, lambda: rows(p, q) == [{"n": 21}], 30, deadline=40)
        assert job.status == "running"
    finally:
        gate.touch()
    ok(job)
    assert rows(p, "SELECT count(*) AS n FROM o") == [{"n": 24}]


def fails_until(x: int, flag: str) -> int:
    if not os.path.exists(flag):
        raise ValueError("fails until the flag is set")
    return x


def pair(name: str, c: int) -> Iterator[dict]:
    yield {"name": name, "c": c}


def test_a_covered_parent_is_skipped_before_its_arguments_are_keyed(p, tmp_path):
    t = p.table("t", [{"id": "r0", "x": 0}])
    t["a"] = fg.op(fails_until)(t.x, str(tmp_path / "flag"))
    t["b"] = fg.op(double)(t.x)
    t["c"] = fg.op(double)(t.b)
    out = p.table("out", fg.op(pair)(t.id, t.c))
    assert p.run(t, out).wait(60).status != "succeeded"  # `a` fails for r0; `out` covers r0
    (tmp_path / "flag").touch()
    assert p.run(t, out).wait(60).status == "succeeded"
