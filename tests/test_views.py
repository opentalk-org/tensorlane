import datetime
import inspect
import os
import time
from collections.abc import Iterator

import pytest
from conftest import run_script, wait_until

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def rows(p, query: str, params=None) -> list[dict]:
    return p.sql(query, params).to_pylist()


def gated(x: int, gate: str, last: int = -1) -> int:
    while x >= last and not os.path.exists(gate):
        time.sleep(0.01)
    return x


def double(x: int) -> int:
    return x * 2


def boom(x: int) -> int:
    raise ValueError(f"no {x}")


def nums(n: int, start: int = 0, g=lambda i: f"g{i % 3}") -> list[dict]:
    return [{"id": f"r{i}", "x": i, "g": g(i)} for i in range(start, start + n)]


def test_view_definition_rules_at_run(p):
    t = p.table("t", nums(3))
    dup = p.view("dup", "SELECT 'same' AS _id, x FROM t")
    assert p.run(dup).wait(10).status == "failed"
    with pytest.raises(ValueError, match="now"):
        p.view("stamped", "SELECT _id, now() AS at FROM t")
    live = p.view("live", "SELECT _id, x + 1 AS y FROM t", store=False)
    assert rows(p, "SELECT y FROM live ORDER BY _pos") == [{"y": 1}, {"y": 2}, {"y": 3}]
    t.append(nums(1, 3))
    assert rows(p, "SELECT count(*) AS n FROM live") == [{"n": 4}]
    with pytest.raises(Exception, match="live"):
        p.drop("t")
    assert live.name == "live"


def test_row_local_view_streams_and_inherits_positions(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", nums(4))
    t["y"] = fg.op(gated)(t.x, str(gate), last=3)
    both = p.view(
        "both", "SELECT _id, y FROM t WHERE x < 2 UNION ALL SELECT _id || '!' AS _id, y FROM t WHERE x < 2"
    )
    job = p.run(t.y, both)
    # Only the last row waits for the gate, so the view's rows commit before the input ends.
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM both")[0]["n"] == 4)
    gate.touch()
    assert job.wait(10).status == "succeeded"
    got = rows(p, "SELECT _id, _pos FROM both ORDER BY _pos")
    base = {r["_id"]: r["_pos"] for r in rows(p, "SELECT _id, _pos FROM t")}
    want = []
    for i in ("r0", "r1"):
        want += [{"_id": i, "_pos": base[i] + [0]}, {"_id": i + "!", "_pos": base[i] + [1]}]
    assert got == want


def test_order_by_view_positions_follow_query_order(p):
    p.table("t", nums(5))
    v = p.view("v", "SELECT _id, x FROM t ORDER BY x DESC")
    assert p.run(v).wait(10).status == "succeeded"
    assert [r["x"] for r in rows(p, "SELECT x FROM v ORDER BY _pos")] == [4, 3, 2, 1, 0]


def test_set_based_view_reads_committed_input_then_the_live_tail(p):
    t = p.table("t", nums(30))
    t["y"] = fg.op(double)(t.x)
    agg = p.view("agg", "SELECT g AS _id, sum(y) AS s, count(*) AS n FROM t GROUP BY g")
    assert p.run(t.y, agg).wait(20).status == "succeeded"
    want = rows(p, "SELECT g AS _id, sum(y) AS s, count(*) AS n FROM t GROUP BY g ORDER BY g")
    assert rows(p, "SELECT _id, s, n FROM agg ORDER BY _id") == want


def test_set_view_applies_deletes_and_updates_as_deltas(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", nums(9))
    t["y"] = fg.op(gated)(t.x, str(gate))
    agg = p.view("agg", "SELECT g AS _id, sum(x) AS s, count(*) AS n FROM t GROUP BY g")
    job = p.run(t, t.y, agg)  # listed, so the edits below are live (execution.md:17)
    t.update("r1", x=100)
    t.delete("r2")
    gate.touch()
    assert job.wait(20).status == "succeeded"
    want = rows(p, "SELECT g AS _id, sum(x) AS s, count(*) AS n FROM t GROUP BY g ORDER BY g")
    assert rows(p, "SELECT _id, s, n FROM agg ORDER BY _id") == want
    g0 = rows(p, "SELECT _pos FROM agg WHERE _id = 'g0'")
    assert len(g0) == 1  # an untouched group keeps its one row


def test_min_max_survive_deleting_the_extreme(p):
    t = p.table("t", nums(9))
    agg = p.view("mm", "SELECT g AS _id, min(x) AS lo, max(x) AS hi FROM t GROUP BY g")
    assert p.run(agg).wait(10).status == "succeeded"
    t.delete("r8")  # g2's max
    t.delete("r0")  # g0's min
    assert p.run(agg).wait(10).status == "succeeded"
    got = rows(p, "SELECT _id, lo, hi FROM mm ORDER BY _id")
    assert got == [
        {"_id": "g0", "lo": 3, "hi": 6},
        {"_id": "g1", "lo": 1, "hi": 7},
        {"_id": "g2", "lo": 2, "hi": 5},
    ]


def test_duplicate_view_ids_fail_and_are_recorded(p):
    t = p.table("t", nums(3))
    v = p.view("v", "SELECT g AS _id, x FROM t")
    assert p.run(v).wait(10).status == "succeeded"
    t.append([{"id": "r9", "x": 9, "g": "g0"}])
    job = p.run(v).wait(10)
    assert job.status == "failed"
    errors = rows(p, "SELECT message FROM fg.errors WHERE job = ?", [job.id])
    assert any("g0" in e["message"] for e in errors)


def test_parent_and_id_joins_of_live_inputs_stream(p):
    parents = p.table("parents", [{"id": f"p{i}", "x": i} for i in range(3)])
    kids = p.table("kids", [{"id": "k0", "parent": "p0"}, {"id": "k1", "parent": "p2"}])
    copies = p.table("copies", kids)
    parents["y"] = fg.op(double)(parents.x)
    joined = p.view(
        "joined",
        "SELECT p._id, p.y, c._id AS kid FROM parents p LEFT JOIN copies c ON c.parent = p._id",
    )
    assert p.run(parents.y, copies, joined).wait(20).status == "succeeded"
    got = rows(p, "SELECT _id, y, kid FROM joined ORDER BY _pos")
    # model.md:22: a writer qualifies its rows' ids with its name, as `writer/id` (test_writers.py:86).
    assert got == [
        {"_id": "p0", "y": 0, "kid": "kids/k0"},
        {"_id": "p1", "y": 2, "kid": None},
        {"_id": "p2", "y": 4, "kid": "kids/k1"},
    ]
    # model.md:29: a copied row's _parent is its source row's identity.
    assert rows(p, "SELECT _parent FROM copies ORDER BY _pos") == [{"_parent": "k0"}, {"_parent": "k1"}]


def test_lookup_join_rejoins_only_changed_ids(p):
    names = p.table("names", [{"id": "a", "name": "A"}, {"id": "b", "name": "B"}])
    t = p.table("t", [{"id": "1", "k": "a"}, {"id": "2", "k": "b"}])
    v = p.view("v", "SELECT t._id, n.name FROM t JOIN names n ON n._id = t.k")
    assert p.run(v).wait(10).status == "succeeded"
    before = {r["_id"]: r["_pos"] for r in rows(p, "SELECT _id, _pos FROM v")}
    names.update("a", name="AA")
    t.update("1", k="a")
    assert p.run(v).wait(10).status == "succeeded"
    got = rows(p, "SELECT _id, name, _pos FROM v ORDER BY _id")
    assert [(r["_id"], r["name"]) for r in got] == [("1", "AA"), ("2", "B")]
    assert got[1]["_pos"] == before["2"]


def test_view_params_enter_the_key_and_bind_dates(p):
    p.table("t", [{"id": "a", "d": "2024-01-02"}, {"id": "b", "d": "2024-03-04"}])
    since = "SELECT _id FROM t WHERE d >= :since"
    v = p.view("v", since, params={"since": datetime.date(2024, 2, 1)})
    assert p.run(v).wait(10).status == "succeeded"
    assert rows(p, "SELECT _id FROM v") == [{"_id": "b"}]
    v = p.view("v", since, params={"since": datetime.date(2024, 1, 1)})
    assert p.run(v).wait(10).status == "succeeded"
    assert rows(p, "SELECT _id FROM v ORDER BY _pos") == [{"_id": "a"}, {"_id": "b"}]


def test_unknown_view_column_fails_before_any_op_runs(p, tmp_path):
    t = p.table("t", nums(2))
    t["y"] = fg.op(boom)(t.x)
    v = p.view("v", "SELECT _id, nope FROM t")
    with pytest.raises(ValueError, match="nope"):
        p.run(t.y, v)
    assert rows(p, "SELECT count(*) AS n FROM fg.calls") == [{"n": 0}]


def test_views_over_system_tables(p):
    t = p.table("t", nums(2))
    t["y"] = fg.op(boom)(t.x)
    p.run(t.y).wait(10)
    failures = p.view("failures", "SELECT _id, message FROM fg.errors")
    calls = p.view("ops_called", "SELECT op AS _id, count(*) AS n FROM fg.calls GROUP BY op")
    assert p.run(failures, calls).wait(10).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM failures") == [{"n": 2}]
    assert rows(p, "SELECT _id FROM ops_called") == [{"_id": "boom"}]


def test_reformatting_a_view_is_not_a_change(p):
    p.table("t", nums(2))
    v = p.view("v", "SELECT _id, x FROM t")
    first = p.run(v).wait(10)
    v = p.view("v", "-- Rows of t.\nSELECT _id,\n       x  FROM t  -- all of them\n")
    second = p.run(v).wait(10)
    assert first.status == second.status == "succeeded"
    versions = rows(p, "SELECT job FROM fg.versions WHERE table_name = 'v'")
    assert second.id not in [r["job"] for r in versions]
    # definitions.md:67: a view has no doc unless given; a SQL comment is not one.
    assert rows(p, "SELECT doc FROM fg.tables WHERE name = 'v'") == [{"doc": None}]


def test_an_empty_view_keeps_its_columns(p):
    p.table("t", [{"id": "r0", "x": 0}])
    v = p.view("v", "SELECT _id, x AS z FROM t WHERE x > 2")
    assert p.run(v).wait(30).status == "succeeded"
    assert p.sql("SELECT z FROM v").to_pylist() == []  # its first run kept no row, but has z


def test_a_set_view_of_an_aggregate_without_retraction(p):
    p.table("t", [{"id": i, "x": i} for i in range(4)])  # first_value cannot retract
    v = p.view("v", 'SELECT _id, first_value("x") AS w FROM t GROUP BY _id')
    assert p.run(v).wait(30).status == "succeeded"
    assert sorted(r["w"] for r in p.sql("SELECT w FROM v").to_pylist()) == [0, 1, 2, 3]


def count_to(n: int):
    for i in range(n):
        yield {"id": f"t{i}", "i": i}


def again(xs: Iterator[dict]) -> Iterator[dict]:
    yield from xs


AGG = "SELECT CAST(i % 2 AS VARCHAR) AS _id, count(*) AS n FROM {} GROUP BY i % 2"


def test_a_view_runs_the_producer_of_a_table_with_no_rows_yet(p, reopen, tmp_path):
    # execution.md:12: unstored prerequisites, two deep, run inside the consuming job, from any process.
    p.table("ticks", fg.op(again)(p.table("base", fg.op(count_to)(5))))
    assert p.run(p.view("agg", AGG.format("ticks"))).wait(60).status == "succeeded"
    assert rows(p, "SELECT _id, n FROM agg ORDER BY _id") == [{"_id": "0", "n": 3}, {"_id": "1", "n": 2}]
    source = (
        "from collections.abc import Iterator\n\n" + inspect.getsource(count_to) + inspect.getsource(again)
    )
    (tmp_path / "src.py").write_text(source)
    define = (
        "from src import again, count_to\np.table('t2', fg.op(again)(p.table('b2', fg.op(count_to)(3))))\n"
    )
    run_script(reopen + define, tmp_path)
    run = reopen + f"v = p.view('agg2', {AGG.format('t2')!r})\nprint(p.run(v).wait(60).status)\n"
    assert run_script(run, tmp_path).split()[-1] == "succeeded"
    assert rows(p, "SELECT sum(n) AS n FROM agg2") == [{"n": 3}]


def test_a_rerun_of_a_current_stored_view_reads_nothing(p):
    t = p.table("t", [{"id": i, "x": i} for i in range(5)])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t WHERE x > 1")
    assert p.run(t, v).wait(30).status == "succeeded"
    again = p.run(t, v).wait(30)
    assert again.status == "succeeded"
    read = "SELECT count(*) AS n FROM fg.edges WHERE job = $job AND rows_in > 0"
    assert p.sql(read, params={"job": again.id}).to_pylist() == [{"n": 0}]
    t.update("4", x=0)
    third = p.run(t, v).wait(30)
    assert p.sql(read, params={"job": third.id}).to_pylist() != [{"n": 0}]
    assert sorted(r["y"] for r in p.sql("SELECT y FROM v").to_pylist()) == [4, 6]


def some_null(x: int) -> int | None:
    return None if x % 2 else x


def test_a_live_view_reads_an_op_column_holding_nulls(p):
    for i in range(4):  # a race: it hung about one run in three
        t = p.table(f"t{i}", [{"id": j, "x": j} for j in range(256)])
        t["w"] = fg.op(some_null)(t.x)
        v = p.view(f"v{i}", f"SELECT _id, w AS v FROM t{i}")
        assert p.run(t.w, v).wait(15).status == "succeeded", f"try {i}"
        assert p.sql(f"SELECT count(*) AS n, count(v) AS k FROM v{i}").to_pylist() == [{"n": 256, "k": 128}]
