import dataclasses
import datetime
import os
import re
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

import fieldgraph as fg


def double(x: int) -> int:
    return x * 2


def same(v):
    return v


def tally(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{x}\n")
    return x * 2


def lines(log: Path) -> int:
    return len(log.read_text().splitlines()) if log.exists() else 0


@dataclasses.dataclass
class Point:
    x: int
    y: float


@dataclasses.dataclass
class Shape:
    name: str
    corner: Point


@dataclasses.dataclass
class Reading:
    value: int
    note: str | None


def reading(x: int) -> Reading:
    return Reading(x, None)


def versions(p, table: str) -> list[dict]:
    query = 'SELECT "version", job FROM fg.versions WHERE table_name = ? ORDER BY "version"'
    return p.sql(query, [table]).to_pylist()


def ids(p, table: str) -> list[str]:
    return [r["_id"] for r in p.sql(f"SELECT _id FROM {table} ORDER BY _pos").to_pylist()]


def table_names(p) -> set[str]:
    return {r["name"] for r in p.sql("SELECT name FROM fg.tables").to_pylist()}


def test_literal_sync_follows_the_supplied_rows(p):
    rows = [{"id": i, "x": n} for n, i in enumerate("abc")]
    p.table("t", rows)
    first = len(versions(p, "t"))
    p.table("t", rows[::-1])
    assert ids(p, "t") == ["c", "b", "a"]
    p.table("t", rows)
    assert ids(p, "t") == ["a", "b", "c"]
    assert len(versions(p, "t")) == first + 2


def test_a_literal_over_the_request_cap_syncs_like_any_other(p):
    # storage.md:7: literal redefinition syncs to the supplied rows; unchanged data makes no version.
    cell = os.urandom(1 << 20)
    rows = [{"id": f"k{i}", "b": cell[i:] + cell[:i]} for i in range(100)]  # 100 MiB
    p.table("big", rows)
    got = p.sql("SELECT _id, b FROM big ORDER BY _pos").to_pylist()
    assert [(r["_id"], r["b"]) for r in got] == [(r["id"], r["b"]) for r in rows]
    first = len(versions(p, "big"))
    p.table("big", rows)
    assert len(versions(p, "big")) == first
    p.table("big", [*rows[:7], {"id": "k7", "b": b"new"}, *rows[8:]])
    assert len(versions(p, "big")) == first + 1
    assert p.sql("SELECT b FROM big WHERE _id = 'k7'").to_pylist() == [{"b": b"new"}]
    assert p.sql("SELECT count(*) AS n FROM big").to_pylist() == [{"n": 100}]


def test_edits_are_immediate_versions_outside_jobs(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    assert t.append([{"id": "b", "x": 2}]) is None
    assert t.update("a", x=5) is None
    assert t.delete("b") is None
    t.append([])
    assert [v["job"] for v in versions(p, "t")] == [None] * 4
    assert p.sql("SELECT _id, x, _job FROM t").to_pylist() == [{"_id": "a", "x": 5, "_job": None}]


def test_duplicate_literal_ids_fail_with_evidence(p):
    with pytest.raises(ValueError, match="dup-id"):
        p.table("t", [{"id": "dup-id", "x": 1}, {"id": "ok", "x": 2}, {"id": "dup-id", "x": 3}])


def test_append_of_a_stored_id_fails_naming_it(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    before = versions(p, "t")
    with pytest.raises(ValueError, match="'b'|\"b\""):
        t.append([{"id": "c", "x": 3}, {"id": "b", "x": 9}])
    assert versions(p, "t") == before and p.get(t.x) == [1, 2]


def test_reserved_names_in_rows_are_refused(p):
    for row in ({"id": 1, "_id": "zz"}, {"id": 1, "_pos": 5}, {"id": 1, "__fg_h": b"h"}):
        with pytest.raises(ValueError, match="reserved"):
            p.table("s", [row])
    t = p.table("s", [{"id": 1, "x": 1}])
    with pytest.raises(ValueError, match="reserved"):
        t.append([{"id": 2, "_pos": 1}])
    with pytest.raises(ValueError, match="reserved"):
        t.update("1", _id="y")
    assert p.sql("SELECT _id, id, x FROM s").to_pylist() == [{"_id": "1", "id": 1, "x": 1}]


def test_literal_sync_follows_the_supplied_columns(p):
    t = p.table("r", [{"id": 1, "x": 1}, {"id": 2, "x": 2}])
    p.table("r", [{"id": 2}, {"id": 3}])  # x dropped
    assert p.sql("SELECT * FROM r ORDER BY _pos").to_pylist() == [
        {"_id": "2", "id": 2},
        {"_id": "3", "id": 3},
    ]
    p.table("r", [{"id": 2, "z": "a"}])  # z added
    t.append([{"id": 4}])  # z missing: null
    rows = p.sql("SELECT _id, z FROM r ORDER BY _pos").to_pylist()
    assert rows == [{"_id": "2", "z": "a"}, {"_id": "4", "z": None}]
    p.table("r", [])
    assert p.sql("SELECT count(*) AS n FROM r").to_pylist() == [{"n": 0}]


def test_select_star_is_id_and_user_columns(p):
    p.table("t", [{"id": "a", "x": 1}])
    assert sorted(p.sql("SELECT * FROM t").to_arrow().column_names) == ["_id", "id", "x"]
    schema = p.sql("SELECT _pos, _job FROM t").to_arrow().schema
    assert schema.field("_pos").type == pa.list_(pa.int64())


ROUND_TRIPS = {
    "int": lambda: 7,
    "float": lambda: 1.5,
    "str": lambda: "text",
    "bool": lambda: True,
    "None": lambda: None,
    "datetime": lambda: datetime.datetime(2024, 1, 2, 3, 4, 5, 6, tzinfo=datetime.UTC),
    "bytes": lambda: b"\x00\xff",
    "list": lambda: [1, 2, 3],
    "dict as map": lambda: {"k": 1, "j": 2},
    "nested dataclass": lambda: Shape("unit", Point(1, 0.5)),
    "numpy array": lambda: np.arange(6, dtype=np.float32).reshape(2, 3),
    "torch tensor": lambda: pytest.importorskip("torch").arange(4),
    "pyarrow scalar": lambda: pa.scalar(7, pa.int16()),
}


@pytest.mark.parametrize("case", ROUND_TRIPS)
def test_values_round_trip_through_storage(p, case):
    value = ROUND_TRIPS[case]()
    want = value.as_py() if isinstance(value, pa.Scalar) else value
    t = p.table("t", [{"id": "a", "v": value}])
    t["out"] = fg.op(same)(t.v)
    assert p.run(t.out).wait(10).status == "succeeded"
    for [got] in (p.get(t.v), p.get(t.out)):
        if hasattr(want, "shape"):
            assert type(got) is type(want) and got.shape == want.shape and bool((got == want).all())
        else:
            assert type(got) is type(want) and got == want


def test_declared_schema_holds_for_empty_and_null_outputs(p):
    declared = pa.struct([("value", pa.int64()), ("note", pa.string())])
    for name, ids in (("empty", ["a"]), ("nulls", ["a", "b"])):
        t = p.table(name, [{"id": i, "x": 1} for i in ids])
        if name == "empty":
            t.delete("a")
        t["r"] = fg.op(reading)(t.x)
        assert p.run(t.r).wait(10).status == "succeeded"
        assert p.sql(f"SELECT r FROM {name}").to_arrow().schema.field("r").type == declared


def halves(xs: list[int]) -> list:
    return [x // 2 if x % 2 == 0 else x / 2 for x in xs]  # an int for even x, a float for odd


@pytest.mark.parametrize("rows_per_call", [1, 1024])
def test_ints_widen_to_floats_in_literals_and_op_outputs(p, rows_per_call):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 0.5}, {"id": "c", "x": np.float64(2)}])
    assert p.get(t.x) == [1.0, 0.5, 2.0] and all(type(x) is float for x in p.get(t.x))
    lists = p.table("l", [{"id": "a", "v": [1, 0.5]}, {"id": "b", "v": [np.float64(1), 2.0]}])
    assert p.get(lists.v) == [[1.0, 0.5], [1.0, 2.0]]
    n = p.table("n", [{"id": f"{i:02}", "x": i} for i in range(8)])
    n["y"] = fg.op(halves, batch=fg.Batch(max_items=rows_per_call))(n.x)
    assert p.run(n.y).wait(30).status == "succeeded"
    assert p.get(n.y) == [i / 2 for i in range(8)] and all(type(y) is float for y in p.get(n.y))


def test_a_column_widens_across_jobs_and_appends(p):
    n = p.table("n", [{"id": "0", "x": 0}])
    n["y"] = fg.op(halves, batch=fg.Batch(max_items=1))(n.x)
    for x in (0, 1, 2):  # an int, then a float, then an int, each in its own job's cells
        n.append([{"id": str(x), "x": x}]) if x else None
        assert p.run(n.y).wait(30).status == "succeeded"
    assert p.get(n.y) == [0.0, 0.5, 1.0] and all(type(y) is float for y in p.get(n.y))
    n.append([{"id": "3", "x": 3.5}])  # a float appended to a stored int column widens it
    assert p.get(n.x) == [0.0, 1.0, 2.0, 3.5]


def test_type_conflict_fails_naming_both_sides(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    before = versions(p, "t")
    with pytest.raises(Exception, match="int") as err:
        t.append([{"id": "b", "x": "seven"}])
    assert "seven" in str(err.value)
    assert versions(p, "t") == before


def test_column_rename_and_delete(p, tmp_path):
    log = tmp_path / "calls.log"
    t = p.table("t", [{"id": "a", "x": 1, "z": 0}])
    t["d"] = fg.op(tally)(t.x, str(log))
    assert p.run(t.d).wait(10).status == "succeeded"
    t.rename("d", "dd")
    assert p.sql("SELECT dd FROM t").to_pylist() == [{"dd": 2}]
    del t["dd"]
    assert "dd" not in p.sql("SELECT * FROM t").to_arrow().column_names
    t["dd"] = fg.op(tally)(t.x, str(log))
    assert p.run(t.dd).wait(10).status == "succeeded"
    assert lines(log) == 1
    assert p.sql("SELECT dd FROM t").to_pylist() == [{"dd": 2}]
    del t["z"]
    assert sorted(p.sql("SELECT * FROM t").to_arrow().column_names) == ["_id", "dd", "id", "x"]


def test_an_input_rename_recomputes_its_readers_and_theirs(p):
    t = p.table("t", [{"id": "a", "x": 1, "z": 10}])
    t["o"] = fg.op(double)(t.x)
    t["q"] = fg.op(double, name="quadruple")(t.o)
    assert p.run(t.o, t.q).wait(30).status == "succeeded"
    for old, new in (("x", "y"), ("z", "x"), ("y", "z")):  # swaps x and z
        t.rename(old, new)
    assert p.run(t.o, t.q).wait(30).status == "succeeded"
    assert p.sql("SELECT x, z, o, q FROM t").to_pylist() == [{"x": 10, "z": 1, "o": 20, "q": 40}]


def test_project_rename_and_drop(p):
    p.table("t", [{"id": "a", "x": 1}])
    u = p.rename("t", "u")
    assert u.name == "u"
    assert p.sql("SELECT x FROM u").to_pylist() == [{"x": 1}]
    assert table_names(p) == {"u"}
    old = versions(p, "u")[-1]["version"]
    p.drop("u")
    assert table_names(p) == set()
    p.table("u", [{"id": "b", "x": 2}])
    assert p.sql("SELECT _id, x FROM u").to_pylist() == [{"_id": "b", "x": 2}]
    assert p.sql(f"SELECT _id, x FROM u FOR VERSION AS OF {old}").to_pylist() == [{"_id": "a", "x": 1}]


def test_stored_tables_open_without_fieldgraph(p, store):
    lance = pytest.importorskip("lance")
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["d"] = fg.op(double)(t.x)
    assert p.run(t.d).wait(10).status == "succeeded"
    via_sql = sorted(p.sql("SELECT _id, x FROM t").to_pylist(), key=lambda r: r["_id"])
    # Each table is one dataset under `tables/<stable id>/` (architecture §5): plain lance opens them all.
    datasets = [lance.dataset(str(d)) for d in (store / "tables").iterdir()]
    direct = [
        sorted(d.to_table(columns=["_id", "x"]).to_pylist(), key=lambda r: r["_id"])
        for d in datasets
        if "x" in d.schema.names
    ]
    assert direct == [via_sql]
    # Its Lance versions are the table's versions (a column's cells may add one with no manifest).
    (direct,) = (d for d in datasets if "x" in d.schema.names)
    versions = p.sql("SELECT version FROM fg.versions WHERE table_name = 't'").to_pylist()
    assert {1} <= {v["version"] for v in direct.versions()} <= {v["version"] for v in versions}


def test_edits_need_an_editable_table_and_keep_ids(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    v = p.view("v", "SELECT _id, id, x FROM t")
    assert p.run(v).wait(30).status == "succeeded"
    for edit in (lambda: v.append([{"id": "b", "x": 2}]), lambda: v.update("a", x=2), lambda: v.delete("a")):
        with pytest.raises(ValueError, match="not editable"):
            edit()
    with pytest.raises(ValueError, match="id"):
        t.update("a", id="b")  # `id` names the row; an update keeps it
    assert p.sql("SELECT _id, id, x FROM t").to_pylist() == [{"_id": "a", "id": "a", "x": 1}]
    # An empty literal after a non-empty one empties the table.
    p.table("t", [])
    assert p.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 0}]


def plus_one(y: int) -> int:
    return y + 1


@pytest.mark.embed_only
def test_disk_cache_setting_persists_and_serves_reads(s3, monkeypatch):
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    store, gets = s3.bucket("dcache"), {}
    for name, cached, base in (("c", True, 0), ("u", False, 1000)):
        fg.project("dc", store=store).table(
            name, [{"id": i, "x": base + i} for i in range(50)], disk_cache=cached
        )
        p = fg.project("dc", store=store)
        t = p.table(name)  # reopened, without the option: the stored one holds
        t["y"] = fg.op(double)(t.x)
        assert p.run(t.y).wait(60).status == "succeeded"
        s3.log.clear()
        t["z"] = fg.op(plus_one)(t.y)
        assert p.run(t.z).wait(60).status == "succeeded"
        runs = [r[1] for r in s3.log if r[0] == "G" and re.search(r"/data/c\d+\.lance", r[1])]
        gets[name] = runs  # cell runs (`c<id>.lance`; Lance names its own files by hex)
    assert gets["c"] == [], "a disk-cached table's outputs are read from node disk"
    assert gets["u"], "without it, outputs leave the node once uploaded"


def triple(x: int) -> int:
    return 3 * x


def test_a_redefinition_before_a_resync_is_the_one_that_runs(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t).wait(30).status == "succeeded"
    t["y"] = fg.op(triple)(t.x)  # local until a run
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    assert p.run(t).wait(30).status == "succeeded"
    assert p.get(t.y) == [3, 6]
