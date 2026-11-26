"""SQL over everything (design section 3.7) and time travel (3.3)."""

import dataclasses
import enum
import json
import pathlib
import re
import runpy
import tarfile
import textwrap
import time
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import fg_cli, progress, rows, table_version, wait_for


def double(x: int) -> int:
    return 2 * x


def count_rows(rows: Iterable[int]) -> int:
    return sum(1 for _ in rows)


def test_a_view_computed_to_no_rows_is_an_empty_table_later_runs_read(p):
    p.table("t", [{"id": "a", "x": 1}])
    empty = p.view("empty", "SELECT _id, x FROM t WHERE x > 5")
    j = p.run(empty).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n FROM empty") == [{"n": 0}]
    assert any(r["job"] == j.id for r in rows(p, "SELECT job FROM fg.versions WHERE table_name = 'empty'"))
    # A step reading it unlisted reads it as computed, not as never run.
    n = fg.op(count_rows, stream=["rows"])(empty.x)
    j = p.run(n).wait()
    assert j.status == "succeeded", j._error
    assert p.get(n) == 0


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


def held(x: int, gate: str) -> int:
    """Returns once the file `gate` exists, as a worker in any process sees it."""
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    return x


def test_version_of_a_running_job_is_an_error(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(held)(t.x, gate=str(gate))
    j = p.run(t.y)
    with pytest.raises(Exception, match="still running"):
        rows(p, f"SELECT * FROM t FOR VERSION AS OF '{j.id}'")
    gate.touch()
    assert j.wait(60).status == "succeeded", j._error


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
    # Rule: an option that cannot work fails at definition time, before any work starts.
    p.table("t", [{"id": "a", "x": 1}])
    for sql in ["SELECT x FROM t", "SELECT _id, x FROM t UNION ALL SELECT x, x FROM t"]:
        with pytest.raises(ValueError, match="_id"):
            p.view("bad", sql)
    p.view("ok", "SELECT t.*, 1 AS one FROM t")
    # A duplicate _id is only known from the rows.
    v = p.view("dup", "SELECT 'same' AS _id, x FROM t UNION ALL SELECT 'same' AS _id, x FROM t")
    j = p.run(v).wait()
    assert j.status == "failed" and "duplicate _id" in j._error


def test_a_set_based_view_is_written_in_batches(p):
    # The result reaches the table batch by batch; unchanged rows keep the job that wrote them.
    t = p.table("t", [{"id": str(i), "x": i} for i in range(20000)])
    v = p.view("evens", "SELECT _id, max(x) AS x FROM t GROUP BY _id HAVING max(x) % 2 = 0")
    first = p.run(v).wait()
    assert first.status == "succeeded"
    t.update("4", x=5)
    t.delete("6")
    second = p.run(v).wait()
    assert second.status == "succeeded"
    got = {r["_id"]: r for r in rows(p, "SELECT _id, x, _job FROM evens")}
    assert len(got) == 9998 and "4" not in got and "6" not in got
    assert {r["_job"] for r in got.values()} == {first.id}
    # 20000 rows are three batches; each _id is unique within one, so only the whole result shows it.
    j = p.run(p.view("wrapped", "SELECT CAST(x % 10000 AS VARCHAR) AS _id, x FROM t ORDER BY x")).wait()
    assert j.status == "failed" and "duplicate _id" in j._error


def test_view_union_with_namespaced_ids_and_rerun_hit(p):
    p.table("a", [{"id": "1", "x": 1}])
    p.table("b", [{"id": "1", "x": 2}])
    v = p.view("both", "SELECT 'a:' || _id AS _id, x FROM a UNION ALL SELECT 'b:' || _id AS _id, x FROM b")
    p.run(v).wait()
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM both")) == ["a:1", "b:1"]
    version = table_version(p, "both")
    p.run(v).wait()
    assert table_version(p, "both") == version, "an unchanged view over unchanged inputs is a hit"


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
    "jobs": "id name status submitted started finished git_commit git_dirty_hash bundle client_host targets pinned inputs",
    "calls": "id job op op_key call_key partition worker attempt started finished status rows_in rows_out "
    "rows_cached cursor gpu_seconds wait_s blob_s worker_s transfer_s bytes_in bytes_out args",
    "ops": "name op_key code_hash packages reaches init args defined_in_job doc current keeps",
    "errors": "job op call _id attempts error_type message traceback time",
    "logs": "job op worker process time stream line",
    "workers": "name process host env cpu gpu memory ops transport started alive status reason",
    "recipes": "table_name column op_key job defined current",
    "tables": "name kind doc op columns rows bytes defined_in_job defined project org shared",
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


def triple(x: int) -> int:
    """Three times x."""
    return 3 * x


def quadruple(x: int) -> int:
    return 4 * x


def word_rows(text: str) -> Iterator[dict]:
    """One row per word."""
    for w in text.split():
        yield {"word": w}


def test_fg_tables_lists_the_current_tables_with_their_docs_columns_and_ops(p):
    t = p.table("t", [{"id": "a", "x": 1, "text": "a b"}], doc="Inputs, one per id.")
    t["y"] = fg.op(double)(t.x)
    t["z"] = fg.op(triple)(t.x)
    words = p.table("words", fg.op(word_rows)(t.text))
    v = p.view("big", "SELECT _id, y FROM t WHERE y > 0", doc="Rows with a positive y.")
    assert p.run(t.y, t.z, words, v).wait().status == "succeeded"
    got = {r["name"]: r for r in rows(p, "SELECT name, kind, doc, op, columns, rows FROM fg.tables")}
    assert {n: (r["kind"], r["doc"], r["op"], r["rows"]) for n, r in got.items()} == {
        "t": ("editable", "Inputs, one per id.", None, 1),
        "words": ("op", "One row per word.", "word_rows", 2),
        "big": ("view", "Rows with a positive y.", None, 1),
    }
    cols = {c["name"]: c for c in got["t"]["columns"]}
    assert cols["x"]["type"] == "Int64" and cols["x"]["op"] is None
    assert (cols["z"]["op"], cols["z"]["doc"]) == ("triple", "Three times x.")

    del t["z"]
    t["y"] = fg.op(quadruple)(t.x)
    p.table("t")
    assert p.run(t.y).wait().status == "succeeded"
    [r] = rows(p, "SELECT doc, columns FROM fg.tables WHERE name = 't'")
    assert r["doc"] == "Inputs, one per id.", "reopening without doc= keeps the doc"
    assert "z" not in {c["name"] for c in r["columns"] if c["op"]}, "a removed recipe is not current"
    assert rows(p, "SELECT \"column\", current FROM fg.recipes WHERE table_name = 't' ORDER BY defined") == [
        {"column": "y", "current": False},
        {"column": "z", "current": False},
        {"column": "z", "current": False},
        {"column": "y", "current": True},
    ]
    ops = rows(p, "SELECT name, current FROM fg.ops ORDER BY name")
    assert {o["name"]: o["current"] for o in ops} == {
        "double": False,
        "word_rows": True,
        "quadruple": True,
        "big": True,
        "triple": False,
    }


def test_drop_removes_a_table_from_the_definitions_and_its_name_starts_clean(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    old = p.table("old", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    old["y"] = fg.op(double)(old.x)
    v = p.view("v", "SELECT _id, y FROM old")
    j = p.run(t, old.y, v).wait()
    assert j.status == "succeeded", j._error
    with pytest.raises(ValueError, match="v read it"):
        p.drop("old")
    p.drop("v")
    p.drop("old")
    with pytest.raises(KeyError, match="no table or view"):
        p.drop("old")
    assert [r["name"] for r in rows(p, "SELECT name FROM fg.tables")] == ["t"]
    drawn = json.loads(fg_cli(p, "graph").stdout)
    assert [b["key"] for b in drawn["boxes"]] == ["t"], "dropped tables leave fg graph"
    assert rows(p, "SELECT current FROM fg.recipes WHERE table_name = 'old'") == [{"current": False}]
    assert rows(p, "SELECT current FROM fg.ops WHERE name = 'double'") == [{"current": False}]
    assert rows(p, "SELECT count(*) AS n FROM old") == [{"n": 0}]
    assert rows(p, f"SELECT count(*) AS n FROM old FOR VERSION AS OF '{j.id}'") == [{"n": 2}]
    again = p.table("old", [{"id": "c", "x": 3}])
    again["y"] = fg.op(double)(again.x)
    assert p.run(again.y).wait().status == "succeeded"
    assert rows(p, "SELECT _id, y FROM old") == [{"_id": "c", "y": 6}]
    assert sorted(r["name"] for r in rows(p, "SELECT name FROM fg.tables")) == ["old", "t"]
    assert rows(p, "SELECT current FROM fg.ops WHERE name = 'double'") == [{"current": True}]


def test_a_dropped_view_defined_again_computes_its_rows(p):
    p.table("t", [{"id": f"k{i}", "x": i} for i in range(5)])
    sql = "SELECT _id, x FROM t WHERE x >= 2"
    assert p.run(p.view("big", sql)).wait().status == "succeeded"
    p.drop("big")
    j = p.run(p.view("big", sql)).wait()
    assert j.status == "succeeded", j._error
    assert len(rows(p, "SELECT _id FROM big")) == 3


def test_fg_tables_lists_an_uploaded_table_before_any_job(p):
    p.table("plain", [{"id": "a", "x": 1}])
    [t] = rows(p, "SELECT name, kind, defined_in_job, rows FROM fg.tables")
    assert t == {"name": "plain", "kind": "editable", "defined_in_job": None, "rows": 1}
    p.drop("plain")
    assert rows(p, "SELECT name FROM fg.tables") == []
    p.table("plain", [{"id": "b", "x": 2}])
    assert [r["name"] for r in rows(p, "SELECT name FROM fg.tables")] == ["plain"]


def test_a_table_a_redefined_view_no_longer_reads_can_be_dropped(p):
    old = p.table("old", [{"id": "a", "x": 1}])
    new = p.table("new", [{"id": "a", "x": 2}])
    v = p.view("v", "SELECT _id, x FROM old")
    assert p.run(old, new, v).wait().status == "succeeded"
    with pytest.raises(ValueError, match="v read it"):
        p.drop("old")
    v = p.view("v", "SELECT _id, x FROM new")
    assert p.run(v).wait().status == "succeeded"
    p.drop("old")
    assert rows(p, "SELECT _id, x FROM v") == [{"_id": "a", "x": 2}]


def test_doc_enters_no_key(p):
    t = p.table("t", [{"id": "a", "x": 1}], doc="first")
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t", doc="first")
    p.run(t.y, v).wait()
    t = p.table("t", doc="second")
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t", doc="second")
    j = p.run(t.y, v).wait()
    assert progress(j)["double"]["cached"] == 1
    with pytest.raises(TypeError, match="doc="):
        p.table("u", doc="")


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
    assert rows(p, "SELECT * FROM t") == [{"_id": "a", "id": "a", "x": 1, "y": None}], (
        "defining a recipe runs nothing"
    )
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]


# ── views: streaming, waiting, maintenance ─────────────────────────────────────

SEEN: dict[str, list[float]] = {}


def produce(n: int) -> Iterator[dict]:
    """A source that notes when it yields each row, slow enough for readers to overlap it."""
    for i in range(n):
        if i % 64 == 0:
            time.sleep(0.01)
        SEEN.setdefault("source", []).append(time.monotonic())
        yield {"id": f"r{i:04d}", "x": i}


PRODUCE = fg.op(produce)


def noted(x: int) -> int:
    SEEN.setdefault("downstream", []).append(time.monotonic())
    return x * 10


@pytest.mark.in_process("records call order in this process")
def test_row_local_views_stream(p):
    SEEN.clear()
    src = p.table("src", PRODUCE(n=4 * 256))
    v = p.view("evens", "SELECT _id, x FROM src WHERE x % 2 = 0")
    v["y"] = fg.op(noted)(v.x)
    j = p.run(src, v, v.y).wait()
    assert j.status == "succeeded", j._error
    assert min(SEEN["downstream"]) < max(SEEN["source"]), (
        "the downstream op started before the source finished"
    )
    assert len(rows(p, "SELECT _id FROM evens")) == 2 * 256
    assert rows(p, "SELECT y FROM evens WHERE _id = 'produce:r0010'") == [{"y": 100}]


def test_row_local_views_inherit_positions(p):
    p.table("t", [{"id": f"k{i}", "x": i} for i in range(10)])
    v = p.view("odd", "SELECT _id, x * 2 AS y FROM t WHERE x % 2 = 1")
    p.run(v).wait()
    src = {r["_id"]: r["_pos"] for r in rows(p, "SELECT _id, _pos FROM t")}
    got = rows(p, "SELECT _id, _pos FROM odd ORDER BY _pos")
    assert [r["_id"] for r in got] == ["k1", "k3", "k5", "k7", "k9"]
    assert all(r["_pos"] == src[r["_id"]] for r in got)


def split_words(x: int) -> Iterator[dict]:
    yield {"word": str(x)}


def split_even(x: int) -> Iterator[dict]:
    if x % 2 == 0:
        yield {"word": str(x)}


@pytest.mark.in_process("records call order in this process")
def test_parent_joins_between_live_inputs_stream(p):
    SEEN.clear()
    docs = p.table("docs", PRODUCE(n=3 * 256))
    parts = p.table("parts", fg.op(split_words)(docs.x))
    v = p.view("joined", "SELECT c._id, c.word, d.x FROM parts c JOIN docs d ON c._parent = d._id")
    v["y"] = fg.op(noted)(v.x)
    j = p.run(docs, parts, v, v.y).wait()
    assert j.status == "succeeded", j._error
    assert len(rows(p, "SELECT _id FROM joined")) == 3 * 256
    assert rows(p, "SELECT word, x FROM joined WHERE _id = 'docs:produce:r0005:0'") == [{"word": "5", "x": 5}]
    assert min(SEEN["downstream"]) < max(SEEN["source"])


@pytest.mark.in_process("records call order in this process")
def test_id_joins_with_an_upstream_live_input_stream(p):
    SEEN.clear()
    src = p.table("src", PRODUCE(n=3 * 256))
    evens = p.view("evens", "SELECT _id, x FROM src WHERE x % 2 = 0")
    v = p.view("back", "SELECT s._id, s.x FROM src s JOIN evens e ON e._id = s._id")
    v["y"] = fg.op(noted)(v.x)
    j = p.run(src, evens, v, v.y).wait()
    assert j.status == "succeeded", j._error
    assert len(rows(p, "SELECT _id FROM back")) == 3 * 128
    assert rows(p, "SELECT y FROM back WHERE _id = 'produce:r0010'") == [{"y": 100}]
    assert min(SEEN["downstream"]) < max(SEEN["source"])


def test_a_query_streams_past_its_window_and_a_dropped_reader_ends_it(p):
    # On a cluster the node sends 8 batches ahead of the client's acks.
    p.table("big", [{"id": f"r{i}", "x": i} for i in range(200_000)])
    batches = list(p.sql("SELECT x FROM big"))
    assert len(batches) > 8 and sum(b.num_rows for b in batches) == 200_000
    reader = iter(p.sql("SELECT x FROM big"))
    next(reader)
    del reader
    assert rows(p, "SELECT count(*) AS n FROM big") == [{"n": 200_000}]


def test_union_all_of_live_inputs_takes_their_commit_order(p):
    # design 3.3: timing, not the order of the arms, picks the order of a UNION ALL.
    late = p.table("late", PRODUCE(n=3))
    early = p.table("early", [{"id": f"e{i}", "x": i} for i in range(3)])
    v = p.view(
        "both", "SELECT 'late:' || _id AS _id FROM late UNION ALL SELECT 'early:' || _id AS _id FROM early"
    )
    j = p.run(late, early, v).wait()
    assert j.status == "succeeded", j._error
    got = [r["_id"].split(":")[0] for r in rows(p, "SELECT _id FROM both ORDER BY _pos")]
    assert got == ["early"] * 3 + ["late"] * 3


def test_joins_of_two_live_inputs_wait_for_both(p):
    import lance

    a = p.table("a", PRODUCE(n=3 * 256))
    b = p.table("b", fg.op(produce, name="produce_b")(n=3 * 256))
    v = p.view("ab", "SELECT a._id, a.x, b.x AS y FROM a JOIN b ON a.x = b.x")
    j = p.run(a, b, v).wait()
    assert j.status == "succeeded", j._error
    store = pathlib.Path(p._runtime.store_uri) / "tables"

    def stamps(t):
        return [v["timestamp"] for v in lance.dataset(str(store / f"{t}.lance")).versions()]

    assert min(stamps("ab")) >= max(max(stamps("a")), max(stamps("b")))
    assert len(rows(p, "SELECT _id FROM ab")) == 3 * 256


def test_set_based_views_wait_for_complete_inputs(p):
    import duckdb
    import lance

    src = p.table("src", PRODUCE(n=3 * 256))
    g = p.view(
        "by_mod", "SELECT CAST(x % 7 AS VARCHAR) AS _id, count(*) AS n, sum(x) AS s FROM src GROUP BY x % 7"
    )
    j = p.run(src, g).wait()
    assert j.status == "succeeded", j._error
    store = pathlib.Path(p._runtime.store_uri) / "tables"
    last_input = max(v["timestamp"] for v in lance.dataset(str(store / "src.lance")).versions())
    first_output = min(v["timestamp"] for v in lance.dataset(str(store / "by_mod.lance")).versions())
    assert first_output >= last_input
    ds = lance.dataset(str(store / "src.lance")).to_table()  # noqa: F841
    want = duckdb.sql(
        "SELECT CAST(x % 7 AS VARCHAR) AS _id, count(*) AS n, sum(x) AS s FROM ds GROUP BY 1 ORDER BY 1"
    )
    got = rows(p, "SELECT _id, n, s FROM by_mod ORDER BY _id")
    assert got == [dict(zip(("_id", "n", "s"), r, strict=True)) for r in want.fetchall()]


def test_order_by_gives_positions(p):
    p.table("t", [{"id": f"k{i}", "score": (i * 37) % 11} for i in range(11)])
    v = p.view("ranked", "SELECT _id, score FROM t ORDER BY score DESC")
    p.run(v).wait()
    scores = [r["score"] for r in rows(p, "SELECT score FROM ranked ORDER BY _pos")]
    assert scores == sorted(scores, reverse=True)


def test_a_column_no_job_computed_yet_reads_as_null(p):
    # Design 3.3: rows not yet computed read as NULL, before any job too.
    t = p.table("t", [{"id": "a", "x": 2}])
    t["y"] = fg.op(double)(t.x)
    assert rows(p, "SELECT x, y FROM t") == [{"x": 2, "y": None}]
    p.run(t.y).wait()
    assert rows(p, "SELECT x, y FROM t") == [{"x": 2, "y": 4}]


def test_params_enter_the_key_and_are_values(p):
    p.table("t", [{"id": str(i), "split": "train" if i % 3 else "test"} for i in range(9)])
    v = p.view("part", "SELECT _id, split FROM t WHERE split = :s", params={"s": "train"})
    p.run(v).wait()
    assert len(rows(p, "SELECT _id FROM part")) == 6
    v = p.view("part", "SELECT _id, split FROM t WHERE split = :s", params={"s": "test"})
    p.run(v).wait()
    assert {r["split"] for r in rows(p, "SELECT split FROM part")} == {"test"}
    v = p.view("part", "SELECT _id, split FROM t WHERE split = :s", params={"s": "' OR 1=1 --"})
    j = p.run(v).wait()
    assert j.status == "succeeded" and rows(p, "SELECT _id FROM part") == []
    v = p.view("part", "SELECT _id, split FROM t WHERE split = :s", params={"s": "train"})
    j = p.run(v).wait()
    assert {r["split"] for r in rows(p, "SELECT split FROM part")} == {"train"}
    # Design 3.7: switching back to an earlier value is a hit on that run's result.
    assert (progress_of(j, "part")["done"], progress_of(j, "part")["cached"]) == (0, 6)


def test_params_take_dates_in_views_and_queries(p):
    import datetime

    p.table("t", [{"id": str(i), "d": datetime.datetime(2020, 1, 1 + i)} for i in range(3)])
    after = {"d": datetime.datetime(2020, 1, 2)}
    for store in (True, False):
        v = p.view("later", "SELECT _id, d FROM t WHERE d > :d", params=after, store=store)
        j = p.run(v).wait()
        assert j.status == "succeeded", j._error
        assert rows(p, "SELECT _id FROM later") == [{"_id": "2"}]
    assert rows(p, "SELECT _id FROM t WHERE d > ?", [datetime.datetime(2020, 1, 2)]) == [{"_id": "2"}]


def test_a_view_naming_an_unknown_column_fails_before_any_op_runs(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(double)(t.x)
    p.table("s", [{"id": "a", "x": 1}])
    v = p.view("v", "SELECT _id, nope FROM s")
    j = p.run(t.y, v).wait()
    assert j.status == "failed" and "nope" in j._error, j._error
    assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE op = 'double'") == [{"n": 0}]


def test_a_views_leading_comments_are_its_description(p):
    p.table("t", [{"id": "a", "ok": True}])
    v = p.view("good", "-- Good rows only.\n-- Second line.\nSELECT _id FROM t WHERE ok")
    p.run(v).wait()
    assert rows(p, "SELECT doc FROM fg.ops WHERE name = 'good'") == [{"doc": "Good rows only.\nSecond line."}]


def test_sql_is_read_only(p):
    p.table("t", [{"id": "a"}])
    for q in ("INSERT INTO t VALUES ('b')", "CREATE TABLE u (a INT)", "DROP TABLE t"):
        with pytest.raises(Exception, match="read-only"):
            p.sql(q).to_arrow()


def test_store_false_views_are_computed_when_read(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    p.view("big", "SELECT _id, x FROM t WHERE x >= 3", store=False)
    v2 = p.view("bigger", "SELECT _id, x FROM big WHERE x >= 4")
    j = p.run(v2).wait()
    assert j.status == "succeeded", j._error
    assert not (pathlib.Path(p._runtime.store_uri) / "tables" / "big.lance").exists()
    assert rows(p, "SELECT _id FROM big ORDER BY x") == [{"_id": "3"}, {"_id": "4"}]
    t.append([{"id": "9", "x": 9}])
    assert len(rows(p, "SELECT _id FROM big")) == 3, "recomputed when read"
    assert rows(p, "SELECT _id FROM bigger ORDER BY _id") == [{"_id": "4"}]


def test_a_store_false_view_read_through_sql_is_computed_once(p):
    p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    p.view("big", "SELECT _id, x FROM t WHERE x >= 3", store=False)
    v = p.view("by_parity", "SELECT CAST(x % 2 AS VARCHAR) AS _id, count(*) AS n FROM big GROUP BY x % 2")
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, n FROM by_parity ORDER BY _id") == [
        {"_id": "0", "n": 1},
        {"_id": "1", "n": 1},
    ]
    assert progress_of_or_none(j, "big") in (None, 0), "its reader computes it when read: no stage of its own"


def progress_of_or_none(job, op):
    row = {r["op"]: r for r in job.progress().to_pylist()}.get(op)
    return None if row is None else row["done"]


def test_duplicate_ids_in_a_view_fail_and_are_recorded(p):
    p.table("t", [{"id": str(i), "g": i % 2} for i in range(4)])
    v = p.view("dups", "SELECT CAST(g AS VARCHAR) AS _id FROM t")
    j = p.run(v).wait()
    assert j.status == "failed" and "duplicate _id" in j._error
    errs = rows(p, "SELECT op, message FROM fg.errors WHERE job = ?", [j.id])
    assert errs and errs[0]["op"] == "dups" and "duplicate _id" in errs[0]["message"]


COUNT: dict[str, int] = {}


def counted(x: int) -> int:
    COUNT["n"] = COUNT.get("n", 0) + 1
    return x + 1


def counted_text(s: str) -> int:
    COUNT["n"] = COUNT.get("n", 0) + 1
    return len(s)


@pytest.mark.in_process("records calls in this process")
def test_row_local_views_flow_only_changed_rows(p):
    COUNT.clear()
    t = p.table("t", [{"id": f"k{i}", "x": i} for i in range(50)])
    v = p.view("pos", "SELECT _id, x FROM t WHERE x >= 0")
    v["y"] = fg.op(counted)(v.x)
    p.run(v, v.y).wait()
    assert COUNT["n"] == 50
    COUNT.clear()
    t.append([{"id": f"n{i}", "x": 100 + i} for i in range(5)])
    j = p.run(v, v.y).wait()
    assert COUNT.get("n", 0) == 5 and progress_of(j, "pos")["done"] == 5
    COUNT.clear()
    t.update("k1", x=1001)
    t.update("k2", x=1002)
    j = p.run(v, v.y).wait()
    assert COUNT.get("n", 0) == 2 and progress_of(j, "pos")["done"] == 2
    t.delete("k3")
    p.run(v, v.y).wait()
    assert rows(p, "SELECT _id FROM pos WHERE _id = 'k3'") == []
    assert len(rows(p, "SELECT _id FROM pos")) == 54


@pytest.mark.in_process("records calls in this process")
def test_lookup_joins_rejoin_only_changed_ids(p):
    COUNT.clear()
    p.table("events", [{"id": f"e{i}", "user": f"u{i % 100}"} for i in range(5000)])
    users = p.table("users", [{"id": f"u{i}", "name": f"name{i}"} for i in range(100)])
    v = p.view("named", "SELECT e._id, e.user, u.name FROM events e JOIN users u ON e.user = u._id")
    v["n"] = fg.op(counted_text)(v["name"])
    p.run(v, v.n).wait()
    assert COUNT["n"] == 5000
    COUNT.clear()
    for k in ("u1", "u2", "u3"):
        users.update(k, name=f"renamed {k}")
    j = p.run(v, v.n).wait()
    assert j.status == "succeeded", j._error
    assert COUNT.get("n", 0) == 150, "only the rows joined to the 3 changed users recompute"
    assert progress_of(j, "named")["done"] == 150
    assert rows(p, "SELECT name FROM named WHERE _id = 'e101'") == [{"name": "renamed u1"}]


def test_a_row_changed_in_both_joined_inputs_stays_one_row(p):
    a = p.table("a", [{"id": f"k{i}", "x": i} for i in range(10)])
    b = p.table("b", [{"id": f"k{i}", "y": i} for i in range(10)])
    v = p.view("ab", "SELECT a._id, a.x, b.y FROM a JOIN b ON a._id = b._id")
    p.run(v).wait()
    a.update("k1", x=100)
    b.update("k1", y=200)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT x, y FROM ab WHERE _id = 'k1'") == [{"x": 100, "y": 200}]
    assert len(rows(p, "SELECT _id FROM ab")) == 10


def test_a_view_over_an_aggregate_subquery_recomputes_every_row(p):
    t = p.table("t", [{"id": f"k{i}", "g": i % 2, "x": i} for i in range(10)])
    sql = "SELECT s._id, s.x - m.top AS below FROM t s JOIN (SELECT g, max(x) AS top FROM t GROUP BY g) m ON m.g = s.g"
    v = p.view("below_top", sql)
    p.run(v).wait()
    t.update("k9", x=100)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    query = "SELECT _id, below FROM {} ORDER BY _id"
    assert rows(p, query.format("below_top")) == rows(p, query.format(f"({sql})"))


def test_a_view_with_an_in_subquery_in_its_select_list_sees_the_whole_subquery(p):
    p.table("t", [{"id": f"k{i}", "x": i} for i in range(3)])
    u = p.table("u", [{"id": "k1", "x": 1}])
    v = p.view("v", "SELECT _id, CASE WHEN x IN (SELECT x FROM u) THEN 1 ELSE 0 END AS f FROM t")
    assert p.run(v).wait().status == "succeeded"
    u.append([{"id": "k2", "x": 2}])
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert [r["f"] for r in rows(p, "SELECT f FROM v ORDER BY _id")] == [0, 1, 1]


@pytest.mark.in_process("counts calls in this process")
def test_set_based_views_recompute_with_early_cutoff(p):
    COUNT.clear()
    t = p.table("t", [{"id": str(i), "g": i % 3, "x": i} for i in range(30)])
    g = p.view("groups", "SELECT CAST(g AS VARCHAR) AS _id, max(g) AS g FROM t GROUP BY g")
    g["k"] = fg.op(counted)(g.g)
    p.run(g, g.k).wait()
    assert COUNT["n"] == 3
    COUNT.clear()
    t.append([{"id": "100", "g": 1, "x": 100}])
    j = p.run(g, g.k).wait()
    assert j.status == "succeeded", j._error
    assert COUNT.get("n", 0) == 0, "the groups' values did not change: downstream hits"


def test_a_stored_view_before_its_first_commit_reads_empty(p, module, tmp_path):
    """Read while its job still computes the cells it selects, a stored view shows no rows,
    never rows with those cells NULL."""
    gate = tmp_path / "gate"
    m = module(
        f"""
        import os, time

        def up(x: str) -> str:
            deadline = time.monotonic() + 60
            while not os.path.exists({str(gate)!r}) and time.monotonic() < deadline:
                time.sleep(0.02)
            return x.upper()
        """
    )
    samples = p.table("samples", [{"id": f"r{i}", "audio": f"a{i}"} for i in range(3)])
    samples["transcript"] = fg.op(m.up)(samples.audio)
    p.table("fixes", [{"id": "r0", "text": "FIXED"}])
    train = p.view(
        "train",
        "SELECT s._id, coalesce(f.text, s.transcript) AS text FROM samples s LEFT JOIN fixes f ON s._id = f._id",
    )
    job = p.run(samples, train)
    try:
        assert rows(p, "SELECT _id, text FROM train") == []
    finally:
        gate.touch()
    assert job.wait(60).status == "succeeded", job._error
    assert rows(p, "SELECT _id, text FROM train ORDER BY _id") == [
        {"_id": "r0", "text": "FIXED"},
        {"_id": "r1", "text": "A1"},
        {"_id": "r2", "text": "A2"},
    ]


def test_edits_to_a_listed_editable_table_reach_a_stored_view(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}, {"id": "c", "x": 3}])
    v = p.view("v", "SELECT _id, x FROM t WHERE x > 0")
    j = p.run(t, v).wait()
    assert j.status == "succeeded", j._error
    t.update("a", x=10)
    t.delete("b")
    t.append([{"id": "d", "x": 4}])
    j = p.run(t, v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, x FROM v ORDER BY _id") == [
        {"_id": "a", "x": 10},
        {"_id": "c", "x": 3},
        {"_id": "d", "x": 4},
    ]


def test_a_streamed_view_catches_up_with_its_fixed_arm(p):
    # `u` is not listed: its arm is read at a fixed version, and its appends and deletes
    # since the view's last run reach the view while `t` streams.
    t = p.table("t", [{"id": "a", "x": 1}])
    u = p.table("u", [{"id": "b", "x": 2}])
    v = p.view("v", "SELECT 't:' || _id AS _id, x FROM t UNION ALL SELECT 'u:' || _id AS _id, x FROM u")
    assert p.run(t, v).wait().status == "succeeded"
    u.append([{"id": "c", "x": 3}])
    u.delete("b")
    t.append([{"id": "d", "x": 4}])
    j = p.run(t, v).wait()
    assert j.status == "succeeded", j._error
    assert [r["_id"] for r in rows(p, "SELECT _id FROM v ORDER BY _id")] == ["t:a", "t:d", "u:c"]


def test_a_redefined_streamed_view_keeps_only_its_new_rows(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(6)])
    assert p.run(t, p.view("v", "SELECT _id, x FROM t WHERE x < 4")).wait().status == "succeeded"
    j = p.run(t, p.view("v", "SELECT _id, x FROM t WHERE x >= 2")).wait()
    assert j.status == "succeeded", j._error
    assert [r["_id"] for r in rows(p, "SELECT _id FROM v ORDER BY _id")] == ["2", "3", "4", "5"]


def test_an_unchanged_rerun_sends_a_stored_view_no_rows_and_edits_still_reach_it(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["d"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, d FROM t WHERE x > 1")
    u = p.view("u", "SELECT 'a:' || _id AS _id, d FROM t UNION ALL SELECT 'b:' || _id AS _id, d FROM t")
    assert p.run(t, v, u).wait().status == "succeeded"
    j = p.run(t, v, u).wait()
    assert j.status == "succeeded", j._error
    pr = progress(j)
    assert (pr["v"]["rows_in"], pr["u"]["rows_in"]) == (0, 0), "covered: no fragment is sent again"
    t.append([{"id": "new", "x": 50}])
    t.update("5", x=7)
    t.delete("6")
    assert p.run(t, v, u).wait().status == "succeeded"
    got = {r["_id"]: r["d"] for r in rows(p, "SELECT _id, d FROM v")}
    assert (got["new"], got["5"], "6" in got, len(got)) == (100, 14, False, 998)
    assert rows(p, "SELECT count(*) AS n FROM u") == [{"n": 2000}]
    assert rows(p, "SELECT d FROM u WHERE _id = 'b:5'") == [{"d": 14}]


def test_a_duplicate_id_made_by_a_later_run_fails_the_view(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    v = p.view("v", "SELECT CAST(x AS VARCHAR) AS _id FROM t")
    assert p.run(t, v).wait().status == "succeeded"
    t.append([{"id": "b", "x": 1}])
    j = p.run(t, v).wait()
    assert j.status == "failed" and "duplicate _id" in j._error


def test_a_left_join_on_parent_keeps_parents_without_children(p):
    docs = p.table("docs", PRODUCE(n=3 * 256))
    parts = p.table("parts", fg.op(split_even, key=None)(docs.x))
    v = p.view("joined", "SELECT d._id, d.x, c.word FROM docs d LEFT JOIN parts c ON c._parent = d._id")
    j = p.run(docs, parts, v).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT _id, x, word FROM joined ORDER BY x")
    assert got == [
        {"_id": f"produce:r{i:04d}", "x": i, "word": str(i) if i % 2 == 0 else None} for i in range(3 * 256)
    ]


def test_a_self_join_is_maintained_from_version_diffs(p):
    t = p.table("t", [{"id": "a", "nxt": "b", "x": 1}, {"id": "b", "nxt": "a", "x": 2}])
    v = p.view("pairs", "SELECT s._id, s.x, n.x AS nx FROM t s JOIN t n ON s.nxt = n._id")
    p.run(v).wait()
    t.update("b", x=20)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, x, nx FROM pairs ORDER BY _id") == [
        {"_id": "a", "x": 1, "nx": 20},
        {"_id": "b", "x": 20, "nx": 1},
    ]


def test_reordered_rows_reach_a_view(p):
    p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    v = p.view("v", "SELECT _id, x FROM t WHERE x > 0")
    p.run(v).wait()
    p.table("t", [{"id": "b", "x": 2}, {"id": "a", "x": 1}])
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert [r["_id"] for r in rows(p, "SELECT _id FROM v ORDER BY _pos")] == ["b", "a"]


def test_for_version_as_of_in_views_and_sql_agree(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j1 = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    p.run(t.y).wait()
    q = f"SELECT _id, y FROM t FOR VERSION AS OF '{j1.id}'"
    v = p.view("old_t", q)
    p.run(v).wait()
    assert rows(p, "SELECT _id, y FROM old_t") == rows(p, q) == [{"_id": "a", "y": 2}]


def test_polars_and_pandas_read_tables(p):
    import lance
    import polars as pl

    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    ds = lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance"))
    assert sorted(pl.from_arrow(ds.to_table()).get_column("y").to_list()) == [0, 2, 4, 6]
    assert sorted(ds.to_table().to_pandas()["y"].tolist()) == [0, 2, 4, 6]


def progress_of(job, op):
    return {r["op"]: r for r in job.progress().to_pylist()}[op]


# ── external tables at a snapshot ──────────────────────────────────────────────


def _parquet_dir(tmp_path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    d = tmp_path / "events"
    d.mkdir(exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), d / "part-0.parquet")
    return d


def _current_parquet_snapshot(p, d):
    with pytest.raises(Exception, match="current snapshot is") as e:
        p.sql(f'SELECT * FROM parquet."{d}" FOR VERSION AS OF 1').to_arrow()
    return int(str(e.value).rsplit("current snapshot is ", 1)[1].split()[0].strip(".,)\"'"))


def test_parquet_snapshots(p, tmp_path):
    d = _parquet_dir(tmp_path, [{"k": "a", "v": 1}, {"k": "b", "v": 2}])
    snap = _current_parquet_snapshot(p, d)
    v = p.view("ev", f'SELECT k AS _id, v FROM parquet."{d}" FOR VERSION AS OF {snap}')
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, v FROM ev ORDER BY _id") == [{"_id": "a", "v": 1}, {"_id": "b", "v": 2}]
    [job] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [j.id])
    assert {"node": job["inputs"][0]["node"], "table": f"parquet.{d}", "version": snap} in job["inputs"]
    _parquet_dir(tmp_path, [{"k": "c", "v": 3}])
    with pytest.raises(Exception, match="changed since snapshot"):
        p.sql(f'SELECT * FROM parquet."{d}" FOR VERSION AS OF {snap}').to_arrow()


def test_delta_versions(p, tmp_path):
    import pyarrow as pa
    from deltalake import write_deltalake

    path = str(tmp_path / "delta_t")
    write_deltalake(path, pa.Table.from_pylist([{"k": "a", "v": 1}]))
    write_deltalake(path, pa.Table.from_pylist([{"k": "b", "v": 2}]), mode="append")
    v0 = p.view("d0", f'SELECT k AS _id, v FROM delta."{path}" FOR VERSION AS OF 0')
    v1 = p.view("d1", f'SELECT k AS _id, v FROM delta."{path}" FOR VERSION AS OF 1')
    j = p.run(v0, v1).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id FROM d0") == [{"_id": "a"}]
    assert rows(p, "SELECT _id FROM d1 ORDER BY _id") == [{"_id": "a"}, {"_id": "b"}]


def _iceberg(tmp_path):
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    wh = tmp_path / "warehouse"
    wh.mkdir()
    uri = f"sqlite:///{tmp_path / 'catalog.db'}"
    cat = SqlCatalog("local", uri=uri, warehouse=f"file://{wh}")
    cat.create_namespace("db")
    first = pa.Table.from_pylist([{"k": "a", "v": 1}])
    t = cat.create_table("db.events", schema=first.schema)
    t.append(first)
    s1 = t.current_snapshot().snapshot_id
    t.append(pa.Table.from_pylist([{"k": "b", "v": 2}]))
    s2 = t.current_snapshot().snapshot_id
    return uri, s1, s2


@pytest.mark.in_process("configures the Iceberg catalog in this process's environment")
def test_iceberg_snapshots(p, tmp_path, monkeypatch):
    uri, s1, s2 = _iceberg(tmp_path)
    monkeypatch.setenv("FG_ICEBERG_CATALOG", uri)
    v = p.view("ice", f"SELECT k AS _id, v FROM iceberg.db.events FOR VERSION AS OF {s1}")
    v["w"] = fg.op(double)(v.v)
    j = p.run(v, v.w).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, w FROM ice") == [{"_id": "a", "w": 2}]
    assert rows(p, f"SELECT count(*) AS n FROM iceberg.db.events FOR VERSION AS OF {s2}") == [{"n": 2}]
    COUNT.clear()
    count = fg.op(counted)
    v = p.view("ice", f"SELECT k AS _id, v FROM iceberg.db.events FOR VERSION AS OF {s1}")
    v["w"] = count(v.v)
    p.run(v, v.w).wait()
    p.run(v, v.w).wait()
    assert COUNT["n"] == 1, "the same snapshot is a hit"
    v = p.view("ice", f"SELECT k AS _id, v FROM iceberg.db.events FOR VERSION AS OF {s2}")
    v["w"] = count(v.v)
    p.run(v, v.w).wait()
    assert COUNT["n"] == 2, "a new snapshot computes only the new row"


@pytest.mark.in_process("configures the external catalog in this process's environment")
def test_lookup_against_an_external_snapshot_streams(p, tmp_path, monkeypatch):
    uri, s1, _ = _iceberg(tmp_path)
    monkeypatch.setenv("FG_ICEBERG_CATALOG", uri)
    SEEN.clear()
    src = p.table("src", PRODUCE(n=3 * 256))
    v = p.view(
        "with_ext",
        f"SELECT s._id, s.x, e.v FROM src s LEFT JOIN iceberg.db.events FOR VERSION AS OF {s1} e ON e.k = 'a'",
    )
    v["y"] = fg.op(noted)(v.x)
    j = p.run(src, v, v.y).wait()
    assert j.status == "succeeded", j._error
    assert min(SEEN["downstream"]) < max(SEEN["source"])
    assert rows(p, "SELECT v FROM with_ext WHERE _id = 'produce:r0001'") == [{"v": 1}]


def test_unversioned_external_reads_need_store_false(p, tmp_path):
    d = _parquet_dir(tmp_path, [{"k": "a", "v": 1}])
    v = p.view("live_ev", f'SELECT k AS _id, v FROM parquet."{d}"')
    with pytest.raises(Exception, match="without a snapshot") as e:
        p.run(v).wait()
    snapshot = int(str(e.value).split("its current snapshot is ")[1].split(";")[0])
    pinned = p.view("pinned", f'SELECT k AS _id, v FROM parquet."{d}" FOR VERSION AS OF {snapshot}')
    assert p.run(pinned).wait().status == "succeeded"
    v = p.view("live_ev", f'SELECT k AS _id, v FROM parquet."{d}"', store=False)
    v2 = p.view("over", "SELECT _id, v FROM live_ev")
    j = p.run(v2).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id FROM over") == [{"_id": "a"}]


def test_fg_sql_matches_p_sql(p):
    import csv
    import io
    import json

    t = p.table("t", [{"id": str(i), "x": i, "s": f"v{i}"} for i in range(5)])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    q = "SELECT _id, x, y, s FROM t ORDER BY _id"
    want = rows(p, q)
    got = list(csv.DictReader(io.StringIO(fg_cli(p, "sql", q, FG_SQL_FORMAT="csv").stdout)))
    assert [{k: str(v) for k, v in r.items()} for r in want] == got
    lines = fg_cli(p, "sql", q, FG_SQL_FORMAT="json").stdout.splitlines()
    assert [json.loads(line) for line in lines] == want
    assert "y" in fg_cli(p, "sql", q).stdout


# ── use cases of design section 9 that are SQL ─────────────────────────────────


def test_rows_added_after_a_date(p):
    docs = p.table("docs", [{"id": "old", "x": 1}])
    audio = p.table("audio", fg.op(split_words)(docs.x))
    j1 = p.run(audio).wait()
    [since] = rows(p, "SELECT finished FROM fg.jobs WHERE id = ?", [j1.id])
    docs.append([{"id": "new", "x": 2}])
    j2 = p.run(audio).wait()
    assert j2.status == "succeeded", j2._error
    assert rows(p, "SELECT _job FROM audio WHERE _parent = 'new'") == [{"_job": j2.id}]
    p.view(
        "recent",
        "SELECT _id FROM audio WHERE _job IN (SELECT id FROM fg.jobs WHERE finished > :since)",
        params={"since": str(since["finished"])},
        store=False,
    )
    assert rows(p, "SELECT _id FROM recent") == [{"_id": "docs:new:0"}]


def post_alert(op: str, n: int) -> str:
    return f"{op}: {n} errors"


def test_cost_report_and_alert_views(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(double)(t.x)
    t["bad"] = fg.op(fail_always, retries=1)(t.x)
    j = p.run(t.y, t.bad).wait()
    cost = p.view(
        "cost",
        "SELECT op || ':' || job AS _id, op, job, sum(gpu_seconds) AS gpu_seconds, count(*) AS calls "
        "FROM fg.calls GROUP BY op, job",
    )
    alerts = p.view(
        "alerts", "SELECT op || ':' || job AS _id, op, count(*) AS n FROM fg.errors GROUP BY op, job"
    )
    alerts["sent"] = fg.op(post_alert)(alerts.op, alerts.n)
    k = p.run(cost, alerts, alerts.sent).wait()
    assert k.status == "succeeded", k._error
    assert {r["op"] for r in rows(p, "SELECT op FROM cost WHERE job = ?", [j.id])} >= {
        "double",
        "fail_always",
    }
    assert [r["sent"] for r in rows(p, "SELECT sent FROM alerts")] == ["fail_always: 4 errors"]


def alert(message: str) -> str:
    return f"ALERT {message}"


def test_views_over_system_tables_stream_in_continuous_jobs(p):
    errs = p.view("errs", "SELECT _id, message FROM fg.errors WHERE op = 'fail_always'")
    errs["sent"] = fg.op(alert)(errs.message)
    job = p.run(errs, errs.sent, follow=True)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["bad"] = fg.op(fail_always, retries=1)(t.x)
    assert p.run(t.bad).wait().status == "failed"
    wait_for(
        lambda: rows(p, "SELECT * FROM errs") == [{"_id": "a", "message": "bad 1", "sent": "ALERT bad 1"}],
        timeout=30,
        what="the alert of an error committed after the job started",
    )
    assert job.status == "running"
    job.cancel()
    assert job.wait(30).status == "cancelled"


def test_freshness_view_compares_with_now(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    p.view(
        "freshness",
        "SELECT 't' AS _id, (SELECT max(finished) FROM fg.jobs) > now() - INTERVAL '1 hour' AS fresh",
        store=False,
    )
    assert rows(p, "SELECT fresh FROM freshness") == [{"fresh": True}]


def count_stale(rows: Iterable[dict]) -> int:
    return sum(1 for r in rows if r["stale"])


def test_an_alert_over_the_clock_is_never_a_cache_hit(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    fr = p.view(
        "freshness",
        "SELECT 't' AS _id, (SELECT max(finished) FROM fg.jobs) < now() - INTERVAL '2 seconds' AS stale",
        store=False,
    )
    alert = fg.op(count_stale)(fr)
    assert p.run(alert).wait().status == "succeeded"
    assert p.get(alert) == 0
    wait_for(
        lambda: rows(p, "SELECT stale FROM freshness") == [{"stale": True}], what="the view to turn stale"
    )
    assert p.run(alert).wait().status == "succeeded"
    assert p.get(alert) == 1, "the view changed with the clock, so its reader ran again"


def test_human_labelling_review_queue(p):
    cands = p.table("candidates", [{"id": str(i), "text": f"utterance {i}"} for i in range(4)])
    reviews = p.table("reviews")
    queue = p.view(
        "review_queue",
        "SELECT c._id, c.text FROM candidates c WHERE c._id NOT IN (SELECT _id FROM reviews)",
        store=False,
    )
    assert cands.name and queue.name
    reviews.append([{"id": "1", "label": "good"}, {"id": "2", "label": "bad"}])
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM review_queue")) == ["0", "3"]
    dataset = p.view(
        "labelled",
        "SELECT c._id, c.text, r.label FROM candidates c JOIN reviews r ON c._id = r._id WHERE r.label = 'good'",
    )
    j = p.run(dataset).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, label FROM labelled") == [{"_id": "1", "label": "good"}]


def fail_always(x: int) -> int:
    raise ValueError(f"bad {x}")


@dataclasses.dataclass
class Processed:
    transcript: str
    words: int


def process(x: int) -> Processed:
    return Processed(transcript=f"text {x}", words=x)


def test_dataclasses_are_structs_and_paths_are_hashes(p, tmp_path):
    f = tmp_path / "a.wav"
    f.write_bytes(b"RIFF....")
    t = p.table("t", [{"id": "a", "x": 2, "audio": f}])
    t["processed"] = fg.op(process)(t.x)
    p.run(t.processed).wait()
    assert rows(p, "SELECT processed.transcript AS tr, processed.words AS w FROM t") == [
        {"tr": "text 2", "w": 2}
    ]
    [r] = rows(p, "SELECT audio FROM t")
    assert len(r["audio"]) == 64 and all(c in "0123456789abcdef" for c in r["audio"])
    v = p.view("texts", "SELECT _id, processed.transcript AS transcript FROM t WHERE processed.words > 1")
    p.run(v).wait()
    assert rows(p, "SELECT transcript FROM texts") == [{"transcript": "text 2"}]


@pytest.mark.in_process("sets object-store credentials in this process's environment")
def test_external_tables_in_an_object_store(p, tmp_path, monkeypatch):
    import io
    import socket
    import subprocess
    import sys

    import boto3
    import pyarrow as pa
    import pyarrow.parquet as pq

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = subprocess.Popen(
        [sys.executable, "-m", "moto.server", "-p", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        endpoint = f"http://127.0.0.1:{port}"
        for k, v in {
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT": endpoint,
            "AWS_ALLOW_HTTP": "true",
        }.items():
            monkeypatch.setenv(k, v)
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
        deadline = time.monotonic() + 30
        while True:
            try:
                s3.create_bucket(Bucket="warehouse")
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([{"k": "a", "v": 1}, {"k": "b", "v": 2}]), buf)
        s3.put_object(Bucket="warehouse", Key="events/part-0.parquet", Body=buf.getvalue())
        snap = _current_parquet_snapshot(p, "s3://warehouse/events/")
        v = p.view(
            "s3_events", f'SELECT k AS _id, v FROM parquet."s3://warehouse/events/" FOR VERSION AS OF {snap}'
        )
        j = p.run(v).wait()
        assert j.status == "succeeded", j._error
        assert rows(p, "SELECT _id, v FROM s3_events ORDER BY _id") == [
            {"_id": "a", "v": 1},
            {"_id": "b", "v": 2},
        ]
    finally:
        server.terminate()
        server.wait()


def ref_target(p, view):
    """The reference metadata of a stored view, or None when it holds rows."""
    import lance

    ds = lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "tables" / f"{view}.lance"))
    meta = {k.decode(): v.decode() for k, v in (ds.schema.metadata or {}).items()}
    return (ds, meta) if "fg.ref.table" in meta else None


@pytest.mark.in_process("reads the store's datasets directly")
def test_a_filter_view_over_long_runs_is_kept_as_position_references(p):
    # Design 8: a stored filter view whose rows form long runs of its input stores
    # references; one whose rows are spread is materialized. Both read the same through SQL.
    import lance

    t = p.table("t")
    for lo in range(0, 40_000, 10_000):
        t.append([{"id": f"r{i:05d}", "x": i, "s": f"s{i}"} for i in range(lo, lo + 10_000)])
    t.delete("r00100")
    head = p.view("head", "SELECT _id, x AS y, s FROM t WHERE x >= 5000 AND x < 30000")
    evens = p.view("evens", "SELECT _id, x AS y, s FROM t WHERE x % 2 = 0")
    assert p.run(head, evens).wait().status == "succeeded"
    assert ref_target(p, "evens") is None, "spread rows are materialized"
    refs, meta = ref_target(p, "head")
    assert meta["fg.ref.table"] == "t"
    want = rows(p, "SELECT _id, x AS y, s FROM t WHERE x >= 5000 AND x < 30000 ORDER BY _id")
    assert rows(p, "SELECT _id, y, s FROM head ORDER BY _id") == want
    assert rows(p, "SELECT * FROM head ORDER BY _id") == want
    assert rows(p, "SELECT count(*) AS n FROM head WHERE y < 6000") == [{"n": 1000}]
    assert rows(p, "SELECT _pos FROM head WHERE _id = 'r05000'") == rows(
        p, "SELECT _pos FROM t WHERE _id = 'r05000'"
    )

    # Outside readers: the referenced version of the input, fragment by fragment.
    base = lance.dataset(
        str(pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance"), version=int(meta["fg.ref.version"])
    )
    names = [tuple(c) for c in json.loads(meta["fg.ref.columns"])]
    outside = []
    for run in refs.to_table().to_pylist():
        part = base.get_fragment(run["fragment"]).to_table(
            columns=["_id"] + [c for c, _ in names], offset=run["offset"], limit=run["rows"]
        )
        outside.extend(part.to_pylist())
    assert (
        sorted(({"_id": r["_id"], **{v: r[c] for c, v in names}} for r in outside), key=lambda r: r["_id"])
        == want
    )

    # Edits of the input after the view ran do not change it until it runs again.
    t.delete("r05000")
    assert len(rows(p, "SELECT _id FROM head")) == len(want)
    assert p.run(head).wait().status == "succeeded"
    assert len(rows(p, "SELECT _id FROM head")) == len(want) - 1


@pytest.mark.in_process("compacts the store's datasets directly")
def test_p_gc_of_a_table_leaves_only_its_latest_version_readable(p):
    import lance

    t = p.table("t", [{"id": "a", "x": 1}])
    t.append([{"id": "b", "x": 2}])
    t.append([{"id": "c", "x": 3}])
    path = str(pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance")
    before = [v["version"] for v in lance.dataset(path).versions()]
    assert len(before) >= 3, before
    report = p.gc("t")
    assert report["versions_removed"] >= 2, report
    after = [v["version"] for v in lance.dataset(path).versions()]
    assert len(after) == 1 and after[0] >= before[-1], (before, after)
    assert rows(p, "SELECT x FROM t ORDER BY x") == [{"x": 1}, {"x": 2}, {"x": 3}]


def test_gc_and_compaction_keep_the_version_references_point_into(p):
    # Design 8: GC keeps the input version a kept reference view version names; compaction
    # of the input changes neither what the view reads nor an older pinned version of it.
    import lance

    t = p.table("t")
    for lo in range(0, 30_000, 10_000):
        t.append([{"id": f"r{i:05d}", "x": i} for i in range(lo, lo + 10_000)])
    head = p.view("head", "SELECT _id, x FROM t WHERE x < 20000")
    j1 = p.run(head).wait()
    assert j1.status == "succeeded" and ref_target(p, "head")
    j1.pin()
    first = rows(p, "SELECT _id, x FROM head ORDER BY _id")
    t.delete("r00007")
    t.append([{"id": "r99999", "x": 1}])
    j2 = p.run(head).wait()
    assert j2.status == "succeeded"
    second = rows(p, "SELECT _id, x FROM head ORDER BY _id")
    assert len(second) == len(first), "one row deleted, one added"
    t.append([{"id": "r99998", "x": 2}])  # the input moves on; the view does not run
    path = str(pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance")
    lance.dataset(path).optimize.compact_files()
    fg_cli(p, "gc", FG_RETENTION="0")
    lance.dataset(path).optimize.compact_files()
    fg_cli(p, "gc", FG_RETENTION="0")
    assert rows(p, "SELECT _id, x FROM head ORDER BY _id") == second
    assert rows(p, f"SELECT _id, x FROM head FOR VERSION AS OF '{j1.id}' ORDER BY _id") == first
    versions = {v["version"] for v in lance.dataset(path).versions()}
    assert len(versions) <= 4, f"only referenced and latest versions stay: {sorted(versions)}"
    fg_cli(p, "gc", "t")
    assert rows(p, "SELECT _id, x FROM head ORDER BY _id") == second, "gc of the input alone"
    assert rows(p, f"SELECT _id, x FROM head FOR VERSION AS OF '{j1.id}' ORDER BY _id") == first


def test_a_set_based_view_sees_columns_computed_in_the_same_job(p):
    # Design 3.4: listed nodes stream into each other. The view waits for its input's
    # column and reads the rows with this job's cells, not the version from the job start.
    t = p.table("t", [{"id": str(i), "x": i, "k": i % 2} for i in range(4)])
    t["y"] = fg.op(double, name="double_for_view")(t.x)
    grouped = p.view("grouped", "SELECT CAST(k AS VARCHAR) AS _id, sum(y) AS s FROM t GROUP BY k")
    j = p.run(t.y, grouped).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, s FROM grouped ORDER BY _id") == [{"_id": "0", "s": 4}, {"_id": "1", "s": 8}]


def test_star_over_a_view_computed_when_read(p):
    p.table("t", [{"id": "a", "x": 1}])
    p.view("live", "SELECT _id, x + 1 AS y FROM t", store=False)
    assert rows(p, "SELECT * FROM live") == [{"_id": "a", "y": 2}]


def describe_text(path: pathlib.Path) -> str:
    """The length of a file's text."""
    print("reading", path.name)
    return f"{len(path.read_text())} chars"


_SKILL_LOCAL = pathlib.Path(__file__).resolve().parents[1] / "skills/fieldgraph"
SKILL = _SKILL_LOCAL if _SKILL_LOCAL.exists() else pathlib.Path(__file__).resolve().parents[2] / "skills/fieldgraph"
SKILL_FILES = [
    "SKILL.md",
    "references/sql.md",
    "references/new-data.md",
    "references/edit-op.md",
    "references/pipeline.md",
    "references/review.md",
    "references/training.md",
    "references/debug.md",
    "references/slow.md",
]


def test_the_agent_skill_runs_as_written(p, tmp_path):
    """Every SQL and Python block of the skill, in reading order, on one project. Each block
    runs with a new `Project`, as an agent's next script or `fg sql` would; a script block
    runs as its own `__main__`."""

    def opened():
        return (
            fg.project(p.name, cluster=p._cluster)
            if p._cluster
            else fg.project(p.name, store=p._runtime.store_uri)
        )

    assert sorted(str(f.relative_to(SKILL)) for f in SKILL.rglob("*.md")) == sorted(SKILL_FILES)
    (tmp_path / "a.txt").write_text("hello")
    (tmp_path / "main.mp3").write_text("new file!")
    clips = p.table("clips", [{"id": "a", "audio": tmp_path / "a.txt"}], doc="Audio clips.")
    clips["text"] = fg.op(describe_text)(clips.audio)
    j = p.run(clips.text).wait()
    assert j.status == "succeeded", j._error
    samples = p.table("samples", clips)
    samples["text"] = fg.op(describe_text)(samples.audio)
    assert p.run(samples).wait().status == "succeeded"
    fill = {
        "<table>": "clips",
        "<job>": j.id,
        "<earlier_job>": j.id,
        "<op>": "describe_text",
        "<file>": str(tmp_path / "main.mp3"),
    }
    out: dict[str, list] = {}
    for name in SKILL_FILES:
        fill["<job>"] = j.id
        found = re.findall(r"```(sql|python)\n(.*?)\n *```", (SKILL / name).read_text(), re.S)
        assert found, name
        for n, (lang, code) in enumerate(found):
            code = re.sub("|".join(fill), lambda m: fill[m[0]], textwrap.dedent(code))
            code = code.replace('fg.project("<name>", store="<store>")', "PROJECT")
            assert not re.search(r"<[a-z_]+>", code), f"{name} block {n}: {code}"
            if lang == "sql":
                out.setdefault(name, []).append(opened().sql(code).to_pylist())
                continue
            script = tmp_path / f"{name.replace('/', '_')}_{n}.py"
            script.write_text(code)
            ran = runpy.run_path(str(script), init_globals={"PROJECT": opened()}, run_name="__main__")
            if "job" in ran:
                assert ran["job"].status == "succeeded", (name, n, ran["job"]._error)
                out.setdefault(name, []).append(ran["job"])
                if name != "SKILL.md":
                    fill["<job>"] = ran["job"].id  # a later `<job>` of the file names this one

    q = opened()
    [tables] = out["SKILL.md"]
    assert [(t["name"], t["kind"], t["doc"], t["rows"]) for t in tables] == [
        ("clips", "editable", "Audio clips.", 1),
        ("samples", "op", None, 1),
    ]
    assert [(c["name"], c["op"]) for c in tables[0]["columns"]] == [
        ("id", None),
        ("audio", None),
        ("text", "describe_text"),
    ]
    ops, versions, columns, jobs, source = out["references/sql.md"]
    assert [(o["name"], o["doc"]) for o in ops] == [
        ("describe_text", "The length of a file's text."),
        ("samples", None),
    ]
    assert {"name": "describe_text", "versions": 1, "current": True} in versions
    assert [c["name"] for c in columns] == ["id", "audio", "text"] and jobs[1]["id"] == j.id
    assert tarfile.is_tarfile(q.get(source[0]["bundle"]))
    new_data, added = out["references/new-data.md"]
    ran = progress(new_data)["describe_text"]
    assert (ran["done"], ran["cached"]) == (1, 1), "rows computed before are cache hits"
    ran = progress(added)["describe_text"]
    assert (ran["done"], ran["cached"]) == (0, 2), "the new writer's file was computed before"
    _, compared = out["references/edit-op.md"]
    assert {r["_id"]: (r["text"], r["before"]) for r in compared} == {"a": ("1 words", "5 chars")}
    assert rows(q, "SELECT _id, text FROM clips ORDER BY _pos") == [
        {"_id": "a", "text": "1 words"},
        {"_id": "main", "text": "2 words"},
    ]
    assert rows(q, "SELECT _id, _source FROM samples ORDER BY _pos") == [
        {"_id": "clips:a", "_source": "clips"},
        {"_id": "more_clips:main", "_source": "more_clips"},
    ]
    names = {t["name"] for t in rows(q, "SELECT name FROM fg.tables")}
    assert {"docs", "words", "fixes", "final_text", "metrics", "checkpoints"} <= names
    assert "long_words" not in names, "pipeline.md drops it"
    assert rows(q, "SELECT text FROM final_text WHERE _id = 'main'") == [{"text": "two words"}]
    assert rows(q, "SELECT count(*) AS n FROM metrics") == [{"n": 30}]
    limits, split = out["references/slow.md"]
    assert [r["op"] for r in limits] == ["describe_text"] and limits[0]["saturated_s"] >= 0
    assert [(r["op"], r["rows"]) for r in split] == [("describe_text", 1)] and split[0]["worker"] > 0
    errors, logs, calls, _ = out["references/debug.md"][:4]
    assert errors == [] and logs[0]["line"].startswith("reading ") and calls[0]["op"] == "describe_text"


def test_reformatting_a_views_sql_is_not_a_code_change(p):
    p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    v = p.view("big", "SELECT _id, x FROM t WHERE x > 1")
    v["y"] = fg.op(double)(v.x)
    assert p.run(v, v.y).wait().status == "succeeded"
    v = p.view("big", "select _id,\n       x   -- the value\n  from t /* all rows */ where x>1")
    v["y"] = fg.op(double)(v.x)
    again = p.run(v.y).wait()
    assert again.status == "succeeded", again._error
    assert progress(again)["double"]["done"] == 0
    v = p.view("big", "SELECT _id, x FROM t WHERE x > 2")
    v["y"] = fg.op(double)(v.x)
    with pytest.raises(Exception, match="changed since job"):
        p.run(v.y)
    changed = p.run(v, v.y).wait()
    assert changed.status == "succeeded", changed._error
    assert rows(p, "SELECT _id, y FROM big ORDER BY _pos") == [{"_id": "3", "y": 6}, {"_id": "4", "y": 8}]


def test_fg_versions_lists_each_version_with_its_job_and_reads_back_with_version_as_of(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    job = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    vs = rows(p, "SELECT version, job, rows FROM fg.versions WHERE table_name = 't' ORDER BY version")
    assert len(vs) >= 3, vs
    assert any(v["job"] == job.id for v in vs), vs
    assert rows(p, f"SELECT count(*) AS n FROM t FOR VERSION AS OF '{job.id}'") == [{"n": 1}]
    assert rows(p, "SELECT count(*) AS n FROM t") == [{"n": 2}]


class _JoinPlatform(enum.Enum):
    CLICKHOUSE = "clickhouse"


class _JoinContentType(enum.Enum):
    SPEECH = "speech"


@dataclasses.dataclass
class _JoinLanguage:
    code: str


def test_stored_view_replays_unchanged_rows_to_retry_failed_downstream(p, tmp_path):
    """Unchanged rows of a stored view still flow downstream in non-follow jobs (limit and try_maintain)."""
    gate = tmp_path / "allow.flag"

    def expand_files(name: str):
        if not gate.exists():
            raise RuntimeError("transient downstream failure")
        yield {"file_id": f"{name}-1"}
        yield {"file_id": f"{name}-2"}

    expand_files_op = fg.op(expand_files)
    p.table("import_datasets", [{"id": "ds1", "name": "ESD"}, {"id": "ds2", "name": "MEAD"}])
    allowed = p.view(
        "import_datasets_allowed",
        "SELECT * FROM import_datasets WHERE NOT regexp_like(name, 'BAD')",
        store=True,
    )
    files = p.table("import_files", expand_files_op(allowed["name"]))

    # limit=1 (`replace` path): view commits ds1, downstream fails on ds1.
    j1 = p.run(allowed, files, limit=1).wait()
    assert j1.status == "failed"
    assert rows(p, "SELECT _id, name FROM import_datasets_allowed") == [{"_id": "ds1", "name": "ESD"}]

    # Re-running limit=1 (with or without refresh) must replay ds1 downstream without duplicating the view row.
    gate.write_text("ok")
    j2 = p.run(allowed, files, limit=1, refresh=[expand_files_op]).wait()
    assert j2.status == "succeeded", j2._error
    assert rows(p, "SELECT _id, name FROM import_datasets_allowed") == [{"_id": "ds1", "name": "ESD"}]
    assert rows(p, "SELECT file_id FROM import_files ORDER BY file_id") == [
        {"file_id": "ESD-1"},
        {"file_id": "ESD-2"},
    ]

    # Raising to limit=2 keeps ds1's outputs and computes ds2.
    j3 = p.run(allowed, files, limit=2).wait()
    assert j3.status == "succeeded", j3._error
    assert rows(p, "SELECT file_id FROM import_files ORDER BY file_id") == [
        {"file_id": "ESD-1"},
        {"file_id": "ESD-2"},
        {"file_id": "MEAD-1"},
        {"file_id": "MEAD-2"},
    ]


def test_incremental_view_maintain_replays_unchanged_rows_for_failed_downstream(tmp_path):
    """Non-limit `try_maintain` replays unchanged view rows both when inputs are unchanged and on deltas."""
    gate = tmp_path / "allow.flag"

    def expand_one(name: str):
        if not gate.exists():
            raise RuntimeError("transient downstream failure")
        yield {"file_id": f"{name}-1"}

    proj = fg.project("p_maintain", store=str(tmp_path / "store"))
    ds = proj.table("import_datasets", [{"id": "ds1", "name": "ESD"}])
    allowed = proj.view(
        "import_datasets_allowed",
        "SELECT * FROM import_datasets WHERE NOT regexp_like(name, 'BAD')",
        store=True,
    )
    files = proj.table("import_files", fg.op(expand_one)(allowed["name"]))

    j1 = proj.run(allowed, files).wait()
    assert j1.status == "failed"
    assert rows(proj, "SELECT _id, name FROM import_datasets_allowed") == [{"_id": "ds1", "name": "ESD"}]

    # Inputs unchanged (`changed_tables.is_empty()`): ds1 must still replay to retry `expand_one`.
    gate.write_text("ok")
    j2 = proj.run(allowed, files).wait()
    assert j2.status == "succeeded", j2._error
    assert rows(proj, "SELECT file_id FROM import_files ORDER BY file_id") == [{"file_id": "ESD-1"}]

    # Append a second row (`diffs` non-empty): ds1 stays intact (cached) and ds2 runs.
    ds.append([{"id": "ds2", "name": "MEAD"}])
    j3 = proj.run(allowed, files).wait()
    assert j3.status == "succeeded", j3._error
    assert rows(proj, "SELECT file_id FROM import_files ORDER BY file_id") == [
        {"file_id": "ESD-1"},
        {"file_id": "MEAD-1"},
    ]


def test_set_based_join_view_with_struct_and_enum_columns_passes_projection_pushdown(tmp_path):
    """Multi-input view joining live batches with Lance-stored Struct/Enum columns does not leak `__fg_input`."""
    store = str(tmp_path / "store")
    p1 = fg.project("p_join", store=store)
    p1.table(
        "import_datasets",
        [
            {
                "id": f"d{i}",
                "name": f"DS{i}",
                "platform": _JoinPlatform.CLICKHOUSE,
                "content_type": _JoinContentType.SPEECH,
                "language": _JoinLanguage(code="en"),
            }
            for i in range(4)
        ],
    )

    p2 = fg.project("p_join", store=store)
    allowed = p2.view(
        "import_datasets_allowed", "SELECT * FROM import_datasets WHERE name != 'X'", store=True
    )

    def gen_files(name: str):
        for k in range(2):
            yield {
                "file_id": f"{name}_f{k}",
                "origin_id": None,
                "language": _JoinLanguage(code="en"),
            }

    files = p2.table("import_files", fg.op(gen_files)(allowed["name"]))
    chosen = p2.view(
        "import_chosen",
        """
        SELECT 'import:' || f._id AS _id, f.file_id, f.origin_id,
               f.language AS file_language, s.id AS dataset_id,
               s.platform, s.content_type, s.language AS dataset_language
        FROM import_files f
        JOIN import_datasets s ON f._parent = s._id
        """,
        store=True,
    )
    j = p2.run(allowed, files, chosen, limit=2).wait()
    assert j.status == "succeeded", j._error
    got = rows(
        p2,
        "SELECT file_id, dataset_id, file_language, dataset_language FROM import_chosen ORDER BY file_id",
    )
    assert len(got) == 4
    assert got[0] == {
        "file_id": "DS0_f0",
        "dataset_id": "d0",
        "file_language": {"code": "en"},
        "dataset_language": {"code": "en"},
    }


@dataclasses.dataclass
class _FetchedRow:
    ok: bool
    label: str


def test_stored_view_op_column_recovers_from_all_failed_null_to_dataclass(p):
    """After an op column on a stored view fails on every row (storing Null), retrying with a
    dataclass return type succeeds without TypeConflict and does not skip the op on view restore."""
    p.table("src", [{"id": f"r{i}", "x": i} for i in range(5)])
    sql = "SELECT _id, x FROM src WHERE x >= 0"

    def fetch_fail(x: int) -> _FetchedRow:
        raise RuntimeError(f"boom {x}")

    q = p.view("smoke_queue", sql, store=True)
    q["fetched"] = fg.op(fetch_fail, name="fetch_audio")(q.x)
    j1 = p.run(q).wait()
    assert j1.status == "failed"

    def fetch_ok(x: int) -> _FetchedRow:
        return _FetchedRow(ok=True, label=f"v{x}")

    q2 = p.view("smoke_queue", sql, store=True)
    q2["fetched"] = fg.op(fetch_ok, name="fetch_audio")(q2.x)
    j2 = p.run(q2).wait()
    assert j2.status == "succeeded", j2._error
    got = rows(p, "SELECT _id, fetched FROM smoke_queue ORDER BY _id")
    assert len(got) == 5
    assert got[0] == {"_id": "r0", "fetched": {"ok": True, "label": "v0"}}
    assert got[4] == {"_id": "r4", "fetched": {"ok": True, "label": "v4"}}


def test_dropped_stored_view_and_duplicate_sql_view_with_op_column(p):
    """`p.drop()` on a stored view with an op column recomputes both view and op cleanly, and a
    brand-new stored view with identical SQL does not try to restore the old view's version."""
    p.table("src", [{"id": f"r{i}", "x": i} for i in range(5)])
    sql = "SELECT _id, x FROM src WHERE x >= 0"

    def fetch_ok(x: int) -> _FetchedRow:
        return _FetchedRow(ok=True, label=f"ok:{x}")

    q = p.view("smoke_r2_queue", sql, store=True)
    q["fetched"] = fg.op(fetch_ok, name="fetch_audio")(q.x)
    j1 = p.run(q).wait()
    assert j1.status == "succeeded", j1._error
    assert len(rows(p, "SELECT _id, fetched FROM smoke_r2_queue")) == 5

    # Drop and re-run the same stored view + op column: must recompute both (not skip op with rows_in=0).
    p.drop("smoke_r2_queue")
    q2 = p.view("smoke_r2_queue", sql, store=True)
    q2["fetched"] = fg.op(fetch_ok, name="fetch_audio")(q2.x)
    j2 = p.run(q2).wait()
    assert j2.status == "succeeded", j2._error
    got2 = rows(p, "SELECT _id, fetched FROM smoke_r2_queue ORDER BY _id")
    assert len(got2) == 5
    assert all(r["fetched"] is not None and r["fetched"]["ok"] is True for r in got2), got2

    # Brand-new view with identical SQL must NOT try to restore smoke_r2_queue's version.
    q3 = p.view("smoke_r2_v2", sql, store=True)
    q3["fetched"] = fg.op(fetch_ok, name="fetch_audio")(q3.x)
    j3 = p.run(q3).wait()
    assert j3.status == "succeeded", j3._error
    got3 = rows(p, "SELECT _id, fetched FROM smoke_r2_v2 ORDER BY _id")
    assert len(got3) == 5
    assert got3[0] == {"_id": "r0", "fetched": {"ok": True, "label": "ok:0"}}


def test_downstream_stored_view_recomputes_after_upstream_drop_and_growth(p):
    """Dropping/recreating an upstream stored view and growing an intermediate table must not leave
    a downstream stored view stuck at its pre-drop version."""
    p.table(
        "import_datasets",
        [{"id": f"d{i}", "name": f"ds{i}", "keep": i < 2} for i in range(5)],
    )
    allowed = p.view(
        "import_datasets_allowed",
        "SELECT * FROM import_datasets WHERE keep",
        store=True,
    )

    @fg.op
    def expand_files(ds_name: str) -> Iterator[dict]:
        for k in range(3):
            yield {"file_name": f"{ds_name}_{k}"}

    files = p.table("import_files", expand_files(allowed["name"]))
    chosen_sql = (
        "SELECT 'c:' || f._id AS _id, f.file_name, d.name AS ds "
        "FROM import_files f JOIN import_datasets d ON f._parent = d._id"
    )
    chosen = p.view("import_chosen", chosen_sql, store=True)

    j1 = p.run(allowed, files, chosen).wait()
    assert j1.status == "succeeded", j1._error
    assert len(rows(p, "SELECT _id FROM import_datasets_allowed")) == 2
    assert len(rows(p, "SELECT _id FROM import_files")) == 6
    assert len(rows(p, "SELECT _id FROM import_chosen")) == 6

    # Drop and broaden the upstream view so import_files grows from 6 -> 15 rows while
    # import_chosen was NOT dropped.
    p.drop("import_datasets_allowed")
    allowed2 = p.view(
        "import_datasets_allowed",
        "SELECT * FROM import_datasets",
        store=True,
    )
    files2 = p.table("import_files", expand_files(allowed2["name"]))
    j2 = p.run(allowed2, files2).wait()
    assert j2.status == "succeeded", j2._error
    assert len(rows(p, "SELECT _id FROM import_files")) == 15

    # Now run downstream stored view import_chosen: must recompute to 15 rows (not stay stale at 6).
    chosen2 = p.view("import_chosen", chosen_sql, store=True)
    j3 = p.run(chosen2).wait()
    assert j3.status == "succeeded", j3._error
    assert len(rows(p, "SELECT _id FROM import_chosen")) == 15


def test_set_view_with_column_op_after_drop_and_partial_update(p):
    """After dropping a stored GROUP BY view with a column op, subsequent partial updates (where
    existing rows live in fragment id > 0) must keep their real fragment id and never fail with
    `Storage: no fragment 0`."""
    raw = p.table(
        "proxy_raw",
        [
            {"id": "c1", "endpoint": "e1", "proto": "http"},
            {"id": "c2", "endpoint": "e2", "proto": "http"},
            {"id": "c3", "endpoint": "e3", "proto": "http"},
        ],
    )
    uniq_sql = (
        "SELECT endpoint AS _id, endpoint, min(proto) AS proto "
        "FROM proxy_raw GROUP BY endpoint"
    )
    good_sql = "SELECT _id, endpoint, chk FROM proxy_uniq WHERE chk > 0"

    @fg.op
    def check_ep(endpoint: str) -> int:
        return int(endpoint[1:])

    def build():
        u = p.view("proxy_uniq", uniq_sql, store=True)
        u["chk"] = check_ep(u.endpoint)
        return u, p.view("proxies_out", good_sql, store=True)

    # First run creates fragment 0.
    j1 = p.run(*build()).wait()
    assert j1.status == "succeeded", j1._error
    assert len(rows(p, "SELECT _id FROM proxies_out")) == 3

    # Drop both views so the recreated proxy_uniq gets a fragment id > 0 (no fragment 0).
    p.drop("proxies_out")
    p.drop("proxy_uniq")
    j2 = p.run(*build()).wait()
    assert j2.status == "succeeded", j2._error
    assert len(rows(p, "SELECT _id FROM proxies_out")) == 3

    # Partial update: delete e1, keep e2 & e3 unchanged (in fragment id > 0), add e4 & e5.
    raw.delete("c1")
    raw.append(
        [
            {"id": "c4", "endpoint": "e4", "proto": "http"},
            {"id": "c5", "endpoint": "e5", "proto": "http"},
        ]
    )
    j3 = p.run(*build()).wait()
    assert j3.status == "succeeded", j3._error
    got = rows(p, "SELECT _id, chk FROM proxies_out ORDER BY _id")
    assert got == [
        {"_id": "e2", "chk": 2},
        {"_id": "e3", "chk": 3},
        {"_id": "e4", "chk": 4},
        {"_id": "e5", "chk": 5},
    ]
