"""Step 0 of the redesign (redesign.md §5): reported problems that reproduce on main in test mode.

Each test states the wanted behaviour and is marked xfail(strict=True) while main fails it;
when a fix lands the test passes and its mark goes. Items that no longer reproduce have no
test here. Results and causes: redesign-step0.md.
"""

import dataclasses
import importlib
import json
import pathlib
import subprocess
import uuid
from collections.abc import Iterator

import pytest

import fieldgraph as fg
from conftest import fg_cli, rows, wait_for
from fieldgraph._native import FieldgraphError


@pytest.fixture
def p(tmp_path):
    """Test mode only: one process, a temporary store."""
    return fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))


def ok(job):
    assert job.status == "succeeded", job._error
    return job


def double(x: int) -> int:
    return 2 * x


def xfail(reason, raises=AssertionError):
    return pytest.mark.xfail(strict=True, reason=reason, raises=raises)


# ── B. op keys ──────────────────────────────────────────────────────────────────


@xfail("B: op key follows the client's packages, not the worker env's (keys.py:128, project.py:896)")
def test_the_op_key_follows_the_worker_env_not_the_client(p, tmp_path, monkeypatch, module):
    import numpy

    m = module("""
import numpy as np

def mean(x: float) -> float:
    return float(np.mean([x]))
""")
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "client"\nversion = "0"\n')
    env = tmp_path / "envs" / "w"
    env.mkdir(parents=True)
    (env / "pyproject.toml").write_text('[project]\nname = "w"\nversion = "0"\n')
    other = "1.0.0" if numpy.__version__ != "1.0.0" else "2.0.0"
    (env / "uv.lock").write_text(f'version = 1\n\n[[package]]\nname = "numpy"\nversion = "{other}"\n')
    monkeypatch.chdir(tmp_path)
    t = p.table("t", [{"id": "a", "x": 1.0}])
    op = fg.op(m.mean)
    t["m"] = op(t.x)
    p.worker("w", ops=[op], env="envs/w")
    # Rule 2: the key names the numpy the worker runs. Today it names the client's, and
    # planning refuses the env ("was keyed with numpy X, but env ... locks numpy Y").
    assert op._packages["numpy"] == other


def _package(root, name):
    pkg = root / name
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "audio.py").write_text(
        "def load(x, rate=16000):\n    return x * rate\n\n\ndef score(x: int) -> int:\n    return load(x)\n"
    )


@xfail("B: a repo move re-keys ops: default-argument labels carry the module name (keys.py:358)")
def test_the_same_code_under_a_moved_package_keeps_its_key(tmp_path, monkeypatch):
    _package(tmp_path, "old_benchmark")
    _package(tmp_path, "tts_bench_moved")
    monkeypatch.syspath_prepend(str(tmp_path))
    a = importlib.import_module("old_benchmark.audio")
    b = importlib.import_module("tts_bench_moved.audio")
    assert fg.op(a.score, name="score")._op_key == fg.op(b.score, name="score2")._op_key


# ── I. visibility ───────────────────────────────────────────────────────────────


def fails_on_two(x: int) -> int:
    if x == 2:
        raise ValueError(f"cannot score row with x={x}")
    return x


@xfail("I: a failed row's message needs a second query (see fg.errors)")
def test_a_failed_row_shows_its_message_without_a_second_query(p, capfd):
    t = p.table("t", [{"id": f"k{i}", "x": i} for i in range(3)])
    t["y"] = fg.op(fails_on_two, retries=1)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "partial"
    out = capfd.readouterr()
    assert "cannot score row with x=2" in out.err + out.out + (j._error or "")


@xfail("I: no fg --version", raises=subprocess.CalledProcessError)
def test_fg_version(p):
    import importlib.metadata

    assert importlib.metadata.version("fieldgraph") in fg_cli(p, "--version").stdout


@xfail("I: no fg.versions table", raises=KeyError)
def test_fg_versions_lists_table_versions(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = ok(p.run(t.y).wait())
    got = rows(p, "SELECT * FROM fg.versions WHERE \"table\" = 't'")
    assert any(r["job"] == j.id for r in got)


@xfail("I: information_schema does not work", raises=FieldgraphError)
def test_information_schema_lists_tables(p):
    p.table("t", [{"id": "a", "x": 1}])
    assert {"table_name": "t"} in rows(p, "SELECT table_name FROM information_schema.tables")


@xfail("I: fg.edges names a column writer's box after the table it reads, not the table it writes")
def test_fg_edges_names_a_column_writer_by_its_table(p):
    p.table("requests", [{"id": "a", "x": 1}])
    reqs = p.view("ming_requests", "SELECT _id, x FROM requests")
    takes = p.table("takes", fg.op(double)(reqs.x))
    ok(p.run(reqs, takes).wait())
    got = rows(p, "SELECT upstream, downstream FROM fg.edges WHERE op = 'double'")
    assert got and all(r["downstream"] == "takes" for r in got), got


@xfail("I: fg sql JSON output drops null keys (apps/fg/src/lib.rs:726)")
def test_fg_sql_json_keeps_null_keys(p):
    p.table("t", [{"id": "a", "x": None}, {"id": "b", "x": 2}])
    out = fg_cli(p, "sql", "SELECT _id, x FROM t ORDER BY _id", FG_SQL_FORMAT="json").stdout
    first = json.loads(out.splitlines()[0])
    assert "x" in first and first["x"] is None, first


# ── J. one row fails its batch ──────────────────────────────────────────────────


def batch_fails_on_two(xs: list[int]) -> list[int]:
    if 2 in xs:
        raise ValueError("row x=2 is bad")
    return xs


@xfail("J: one row's exception fails its whole batch")
def test_one_bad_row_fails_only_itself_in_a_batch(p):
    t = p.table("t", [{"id": f"k{i}", "x": i} for i in range(6)])
    t["y"] = fg.op(batch_fails_on_two, batch=fg.Batch(max_items=8, max_wait_ms=500), retries=1)(t.x)
    j = p.run(t.y).wait()
    failed = rows(p, f"SELECT _id FROM fg.errors WHERE job = '{j.id}'")
    assert [r["_id"] for r in failed] == ["k2"], failed
    assert rows(p, "SELECT count(y) AS n FROM t") == [{"n": 5}]


# The message ONNX Runtime gave in the benchmark (Nov 17), shortened.
ONNX_OOM = (
    "[ONNXRuntimeError] : 6 : RUNTIME_EXCEPTION : Non-zero status code returned while running Conv node. "
    "Status Message: /onnxruntime_src/onnxruntime/core/framework/bfc_arena.cc:360 "
    "void* onnxruntime::BFCArena::AllocateRawInternal(size_t, bool, onnxruntime::Stream*) "
    "Failed to allocate memory for requested buffer of size 104988672"
)


def onnx_oom_above_two(xs: list[int]) -> list[int]:
    if len(xs) > 2:
        raise RuntimeError(ONNX_OOM)
    return xs


@xfail("J: ONNX out-of-memory is not split (workers/inprocess.py:342)")
def test_an_onnx_out_of_memory_batch_is_split(p):
    t = p.table("t", [{"id": f"k{i}", "x": i} for i in range(8)])
    t["y"] = fg.op(onnx_oom_above_two, batch=fg.Batch(max_items=8, max_wait_ms=500), retries=1)(t.x)
    ok(p.run(t.y).wait())
    assert rows(p, "SELECT count(y) AS n FROM t") == [{"n": 8}]


# ── K. SQL engine gaps ──────────────────────────────────────────────────────────


@xfail("K: no map_concat", raises=FieldgraphError)
def test_map_concat(p):
    assert rows(p, "SELECT map_concat(map(['a'], [1]), map(['b'], [2])) AS m")


@xfail("K: no any_value", raises=FieldgraphError)
def test_any_value(p):
    p.table("t", [{"id": "a", "x": 1}])
    assert rows(p, "SELECT any_value(x) AS v FROM t") == [{"v": 1}]


@xfail("K: InSubquery inside a CASE is not supported", raises=FieldgraphError)
def test_in_subquery_inside_case(p):
    p.table("t", [{"id": f"k{i}", "x": i} for i in range(3)])
    p.table("u", [{"id": "k1", "x": 1}])
    got = rows(p, "SELECT _id, CASE WHEN x IN (SELECT x FROM u) THEN 1 ELSE 0 END AS f FROM t ORDER BY _id")
    assert [r["f"] for r in got] == [0, 1, 0]


@xfail("K: a list column whose literal rows are all None is stored as Utf8; array_has fails on it")
def test_array_has_over_a_list_column_that_is_all_null(p):
    p.table("adapters", [{"id": "a", "cloned": None}, {"id": "b", "cloned": None}])
    p.table("voices", [{"id": "v", "speaker": "s"}])
    v = p.view(
        "req",
        "SELECT a._id || v._id AS _id FROM adapters a JOIN voices v "
        "ON (a.cloned IS NULL OR array_has(a.cloned, v.speaker))",
    )
    ok(p.run(v).wait())
    assert len(rows(p, "SELECT _id FROM req")) == 2


# ── L. schema changes ───────────────────────────────────────────────────────────


@dataclasses.dataclass
class Seg:
    id: str
    n: int


def segments(x: int) -> Iterator[Seg]:
    yield Seg(f"s{x}", x)


def held_segments(x: int, gate: str) -> Iterator[Seg]:
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    yield Seg(f"s{x}", x)


@xfail("L: a declared op table has no columns while its first job runs", raises=FieldgraphError)
def test_an_op_table_has_its_columns_before_its_first_commit(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "a", "x": 1}])
    segs = p.table("segs", fg.op(held_segments)(t.x, gate=str(gate)))
    j = p.run(segs)
    try:
        assert rows(p, "SELECT n FROM segs") == []
    finally:
        gate.touch()
        ok(j.wait(60))


@xfail("L: a declared op table defined but never run is not found", raises=FieldgraphError)
def test_an_op_table_defined_but_never_run_has_its_columns(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    p.table("segs", fg.op(segments)(t.x))
    assert rows(p, "SELECT n FROM segs") == []
