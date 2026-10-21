"""SQL over everything (design section 3.7) and time travel (3.3)."""

import pathlib

import pytest

import fieldgraph as fg
from conftest import rows


def double(x: int) -> int:
    return 2 * x


def test_for_version_as_of_a_job(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j1 = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    j2 = p.run(t.y).wait()
    assert rows(p, f"SELECT _id, y FROM t FOR VERSION AS OF '{j1.id}' ORDER BY _id") == [{"_id": "a", "y": 2}]
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j2.id}'")) == 2
    new = rows(p, f"SELECT _id FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF '{j1.id}')")
    assert new == [{"_id": "b"}]
    assert rows(p, "SELECT _id FROM t FOR VERSION AS OF :j", {"j": j1.id}) == [{"_id": "a"}]


def test_version_of_a_running_job_is_an_error(p):
    import threading

    gate = threading.Event()

    def held(x: int) -> int:
        gate.wait(10)
        return x

    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(held)(t.x)
    j = p.run(t.y)
    with pytest.raises(Exception, match="still running"):
        rows(p, f"SELECT * FROM t FOR VERSION AS OF '{j.id}'")
    gate.set()
    j.wait()


def test_duckdb_reads_a_table_at_a_job_tag(p):
    import duckdb
    import lance

    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    t.append([{"id": "b", "x": 5}])
    p.run(t.y).wait()
    path = pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance"
    ds = lance.dataset(str(path), version=j.id)  # noqa: F841 - read by DuckDB below
    assert duckdb.sql("SELECT _id, y FROM ds").fetchall() == [("a", 2)]
    latest = lance.dataset(str(path))  # noqa: F841
    assert duckdb.sql("SELECT count(*) FROM latest").fetchall() == [(2,)]


def test_views_filter_and_rename(p):
    p.table("t", [{"id": str(i), "x": i} for i in range(6)])
    v = p.view("evens", "SELECT _id, x AS value FROM t WHERE x % 2 = :r", params={"r": 0})
    v["d"] = fg.op(double)(v.value)
    j = p.run(v, v.d).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, value, d FROM evens ORDER BY value") == [
        {"_id": "0", "value": 0, "d": 0},
        {"_id": "2", "value": 2, "d": 4},
        {"_id": "4", "value": 4, "d": 8},
    ]


def test_view_needs_an_id(p):
    p.table("t", [{"id": "a", "x": 1}])
    v = p.view("bad", "SELECT x FROM t")
    j = p.run(v).wait()
    assert j.status == "failed" and "_id" in j._error


def test_view_union_with_namespaced_ids_and_rerun_hit(p):
    p.table("a", [{"id": "1", "x": 1}])
    p.table("b", [{"id": "1", "x": 2}])
    v = p.view("both", "SELECT 'a:' || _id AS _id, x FROM a UNION ALL SELECT 'b:' || _id AS _id, x FROM b")
    p.run(v).wait()
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM both")) == ["a:1", "b:1"]
    version = p._runtime.table_version("both")
    p.run(v).wait()
    assert p._runtime.table_version("both") == version, "an unchanged view over unchanged inputs is a hit"


def test_views_over_system_tables(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    v = p.view("job_report", "SELECT id AS _id, status FROM fg.jobs")
    p.run(v).wait()
    assert {"_id": j.id, "status": "succeeded"} in rows(p, "SELECT * FROM job_report")


def test_now_needs_store_false(p):
    p.table("t", [{"id": "a"}])
    with pytest.raises(ValueError, match="store=False"):
        p.view("fresh", "SELECT _id, now() AS t FROM t")
    p.view("fresh", "SELECT _id, now() AS t FROM t", store=False)


SYSTEM_COLUMNS = {
    "jobs": "id name status submitted started finished git_commit git_dirty_hash client_host targets pinned inputs",
    "calls": "id job op op_key call_key partition worker attempt started finished status rows_in rows_out "
    "rows_cached cursor gpu_seconds",
    "ops": "name op_key code_hash packages reaches init args defined_in_job doc",
    "errors": "job op call _id attempt error_type message traceback time",
    "logs": "job op worker process time stream line",
    "workers": "name process host env cpu gpu memory ops transport started alive",
    "recipes": "table_name column op_key job defined",
}


def test_system_tables_have_the_frozen_columns_plus_id_and_pos(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    for name, cols in SYSTEM_COLUMNS.items():
        got = set(p.sql(f"SELECT * FROM fg.{name} LIMIT 0").to_arrow().column_names)
        assert got == set(cols.split()) | {"_id", "_pos"}, name
        assert p.sql(f"SELECT _id, _pos FROM fg.{name}").to_arrow().num_rows >= 0
    jobs = rows(p, "SELECT _id, id, _pos FROM fg.jobs")
    assert jobs[0]["_id"] == jobs[0]["id"] and jobs[0]["_pos"] == [0]


def test_result_streams_batches(p):
    p.table("t", [{"id": str(i), "x": i} for i in range(3000)])
    r = p.sql("SELECT x FROM t")
    batches = list(r)
    assert sum(b.num_rows for b in batches) == 3000
    assert r.to_pandas()["x"].sum() == sum(range(3000))
    assert len(r.to_pylist()) == 3000


def test_sql_never_starts_computation(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert rows(p, "SELECT * FROM t") == [{"_id": "a", "id": "a", "x": 1}], "defining a recipe runs nothing"
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]
