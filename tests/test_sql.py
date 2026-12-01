import datetime
import os
import re
import time
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest

import fieldgraph as fg

# Workers import this module from the job's bundle, which holds modules only, not docs.
DOC = Path(__file__).resolve().parent.parent / "docs/contract/system-tables.md"
SYSTEM = DOC.read_text() if DOC.exists() else ""
TABLES = {s.split("\n")[0]: s for s in SYSTEM.split("\n## fg.")[1:]}
STRUCTS = dict(re.findall(r"^- `(\w+)`: `\{(.*)\}`", SYSTEM, re.MULTILINE))
SCALARS = {
    "string": pa.string(),
    "bool": pa.bool_(),
    "int64": pa.int64(),
    "uint64": pa.uint64(),
    "uint32": pa.uint32(),
    "float64": pa.float64(),
    "timestamp[us, UTC]": pa.timestamp("us", tz="UTC"),
}


def arrow(t: str) -> pa.DataType:
    if t.startswith("list<"):
        return pa.list_(arrow(t[5:-1]))
    if t.startswith("map<"):
        return pa.map_(*(arrow(x) for x in t[4:-1].split(", ")))
    if t in STRUCTS:
        fields = (f.split(": ") for f in STRUCTS[t].split(", "))
        return pa.struct([pa.field(n, arrow(ty.rstrip("?")), ty.endswith("?")) for n, ty in fields])
    return SCALARS[t]


def double(x: int) -> int:
    return x * 2


def tally(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{x}\n")
    return x


def hold(x: int, gate: str) -> int:
    while not os.path.exists(gate):
        time.sleep(0.01)
    return x


def documented(x: int, k: int = 2) -> int:
    """Scale x by k."""
    return x * k


def rows(p, query: str, params=None) -> list[dict]:
    return p.sql(query, params).to_pylist()


def test_result_reopens_its_query_on_each_consumption(p):
    pd = pytest.importorskip("pandas")
    t = p.table("t", [{"id": "a", "x": 1}])
    result = p.sql("SELECT x FROM t ORDER BY _pos")
    assert all(isinstance(b, pa.RecordBatch) for b in result)
    assert result.to_pylist() == [{"x": 1}]
    t.append([{"id": "b", "x": 2}])
    assert result.to_pylist() == [{"x": 1}, {"x": 2}]
    assert result.to_arrow().to_pylist() == result.to_pandas().to_dict("records") == result.to_pylist()
    assert isinstance(result.to_pandas(), pd.DataFrame)


def test_params_bind_positionally_and_by_name(p):
    p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    assert rows(p, "SELECT _id FROM t WHERE x > ?", [1]) == [{"_id": "b"}]
    assert rows(p, "SELECT x FROM t WHERE _id = :id", {"id": "a"}) == [{"x": 1}]
    assert rows(p, "SELECT ? AS d", [datetime.date(2024, 1, 2)]) == [{"d": "2024-01-02"}]
    with pytest.raises(TypeError):
        p.sql("SELECT ? AS s", "ab")
    assert rows(p, "SELECT $1 AS d", [2**63 - 1]) == [{"d": 2**63 - 1}]  # exact, never a float
    for bad in (2**70, float("nan")):  # no exact SQL literal: refused when the query is built
        with pytest.raises(ValueError, match=r"parameter \$2"):  # names which one
            p.sql("SELECT $1 AS d", [1, bad])
    p.table("Users", [{"id": "u", "Age": 3}])  # names match as written: no folding to lowercase
    assert rows(p, "SELECT Age FROM Users") == [{"Age": 3}]
    assert (
        "_pos" not in p.sql("SELECT * FROM (SELECT * FROM t) JOIN t AS u USING (_id)").to_arrow().column_names
    )


@pytest.mark.parametrize(
    "statement", ["INSERT INTO t VALUES ('z', 'z', 9)", "DELETE FROM t", "CREATE TABLE u AS SELECT 1 AS x"]
)
def test_sql_is_read_only_and_starts_no_computation(p, tmp_path, statement):
    log = tmp_path / "calls.log"
    t = p.table("t", [{"id": "a", "x": 1}])
    with pytest.raises(Exception, match="(?i)read.only"):
        p.sql(statement).to_pylist()
    t["d"] = fg.op(tally)(t.x, str(log))
    assert rows(p, "SELECT d FROM t") == [{"d": None}]
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}] and not log.exists()


def test_version_as_of_number_and_job(p, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t.append([{"id": "b", "x": 2}])
    t["d"] = fg.op(double)(t.x)
    job = p.run(t.d).wait(10)
    assert job.status == "succeeded"
    [first, *_] = rows(p, 'SELECT "version" FROM fg.versions WHERE table_name = ? ORDER BY "version"', ["t"])
    assert rows(p, f"SELECT x FROM t FOR VERSION AS OF {first['version']}") == [{"x": 1}]
    with pytest.raises(KeyError, match="version 99 of table t"):  # errors.md: a version that never was
        rows(p, "SELECT x FROM t FOR VERSION AS OF 99")
    assert rows(p, f"SELECT d FROM t FOR VERSION AS OF '{job.id}' ORDER BY _pos") == [{"d": 2}, {"d": 4}]
    t["d"] = fg.op(documented)(t.x, 3)  # an edited op: the earlier job still reads its own cells
    assert p.run(t.d).wait(10).status == "succeeded"
    assert rows(p, "SELECT d FROM t ORDER BY _pos") == [{"d": 3}, {"d": 6}]
    assert rows(p, f"SELECT d FROM t FOR VERSION AS OF '{job.id}' ORDER BY _pos") == [{"d": 2}, {"d": 4}]
    gate = tmp_path / "gate"
    t["h"] = fg.op(hold)(t.x, str(gate))
    running = p.run(t.h)
    with pytest.raises(Exception):  # noqa: B017 - no documented type for reading a running job
        rows(p, f"SELECT h FROM t FOR VERSION AS OF '{running.id}'")
    gate.touch()
    assert running.wait(10).status == "succeeded"


@pytest.mark.parametrize("table", TABLES)
def test_system_tables_expose_frozen_columns(p, table):
    columns = re.findall(r"^\| `(\w+)` \| `([^`]+)` \| (yes|no) \|", TABLES[table], re.MULTILINE)
    names = ", ".join(f'"{c}"' for c, _, _ in columns)
    schema = p.sql(f"SELECT {names} FROM fg.{table} LIMIT 0").to_arrow().schema
    assert [(f.name, f.type, f.nullable) for f in schema] == [
        (c, arrow(t), n == "yes") for c, t, n in columns
    ]


def test_fg_ops_and_recipes_record_definitions(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(documented)(t.x, k=3)
    job = p.run(t.y).wait(10)
    assert job.status == "succeeded"
    [op] = rows(p, "SELECT * FROM fg.ops WHERE name = 'documented'")
    assert op["code_hash"] and any("documented=" in r for r in op["reaches"])
    assert op["doc"] == "Scale x by k." and op["current"] and op["defined_in_job"] == job.id
    [recipe] = rows(p, "SELECT * FROM fg.recipes WHERE table_name = 't' AND \"column\" = 'y'")
    assert (recipe["op_key"], recipe["job"], recipe["current"]) == (op["op_key"], job.id, True)


def test_get_reads_columns_in_pos_order(p):
    t = p.table("t", [{"id": f"r{9 - i}", "x": i} for i in range(10)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait(10).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(10)]
    with pytest.raises(ValueError):
        p.get(fg.op(double)(t.x))
    with pytest.raises(ValueError, match=r"t\.x\.foo"):  # a field of a column is no whole column
        p.get(t.x.foo)
    with pytest.raises(TypeError):
        p.get(42)


def test_fg_versions_and_information_schema(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t.append([{"id": "b", "x": 2}])
    t["d"] = fg.op(double)(t.x)
    job = p.run(t.d).wait(10)
    assert job.status == "succeeded"
    # A job may commit in several rounds (one per node): its versions' rows add up; each edit is one version.
    q = """SELECT job, sum("rows") AS "rows" FROM fg.versions WHERE table_name = ?
           GROUP BY job, CASE WHEN job IS NULL THEN "version" END ORDER BY min("version")"""
    versions = rows(p, q, ["t"])
    assert versions == [{"job": None, "rows": 1}, {"job": None, "rows": 1}, {"job": job.id, "rows": 2}]
    names = {r["table_name"] for r in rows(p, "SELECT table_name FROM information_schema.tables")}
    assert "t" in names


def pair(x: int) -> Iterator[dict]:
    yield from ({"id": f"{x}.{i}", "k": i} for i in range(2))


def test_fg_tables_rows_ops_and_names_are_the_current_definitions(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(300)])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t WHERE y >= 0")
    kids = p.table("kids", fg.op(pair)(t.x))
    for n in (300, 301):
        assert p.run(t, v, kids).wait(60).status == "succeeded"
        got = {r["name"]: r for r in rows(p, "SELECT name, op, columns, rows FROM fg.tables")}
        assert sorted(got) == ["kids", "t", "v"], "no table of a derived name (_<hash>)"
        assert [got[x]["rows"] for x in ("t", "v", "kids")] == [n, n, 2 * n], "rows at the head"
        assert got["kids"]["op"] == "pair", "the op writing its rows"
        assert {c["name"]: c["op"] for c in got["t"]["columns"]}["y"] == "double", "the column's op"
        if n == 300:
            t.append([{"id": "300", "x": 300}])


def always_fails(x: int) -> int:
    raise ValueError(f"no value for {x}")


def test_a_column_whose_rows_all_failed_has_its_declared_type(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(always_fails, retries=1)(t.x)
    assert p.run(t.y).wait(60).status == "failed"
    assert pa.types.is_int64(p.sql("SELECT y FROM t").to_arrow().schema.field("y").type)
    assert rows(p, "SELECT sum(y) AS s FROM t") == [{"s": None}], "SUM over all NULLs is NULL"


def labelled(x: int) -> str:
    return str(x)


def test_fg_ops_reaches_lists_the_op_itself_first(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(labelled)(t.x)
    assert p.run(t.y).wait(30).status == "succeeded"
    [r] = rows(p, "SELECT reaches[1] AS first FROM fg.ops WHERE name = 'labelled'")
    assert r["first"].partition("=")[0].endswith(".labelled"), r
