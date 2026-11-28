"""Per-cell cache and op keys (design section 4; section 12 step 1 tests)."""

import json
import os
import pathlib
import socket
import subprocess
import sys
import tarfile
import warnings
from collections.abc import Iterator

import pytest

import fieldgraph as fg
from conftest import FG, Cluster, fg_cli, git_package, progress, rows, stored_blobs, wait_for

CODE = """
SCALE = {scale}

def helper(x):
    return x * SCALE

def score(text: str) -> int:
    # a comment
    return helper(len(text))

def other(text: str) -> str:
    return text.upper()
"""


def test_rerun_recomputes_nothing(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(20)])
    docs["score"] = fg.op(m.score)(docs.text)
    j1 = p.run(docs.score).wait()
    assert j1.status == "succeeded"
    assert progress(j1)["score"]["done"] == 20
    j2 = p.run(docs.score).wait()
    assert progress(j2)["score"]["done"] == 0
    assert progress(j2)["score"]["cached"] == 20
    assert [r["score"] for r in rows(p, "SELECT score FROM docs ORDER BY _pos")] == list(range(20))


def test_code_change_recomputes_only_dependents(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(5)])
    docs["score"] = fg.op(m.score)(docs.text)
    docs["upper"] = fg.op(m.other)(docs.text)
    p.run(docs.score, docs.upper).wait()
    m = module(CODE.format(scale=10))  # a constant the op reaches through helper()
    docs["score"] = fg.op(m.score)(docs.text)
    docs["upper"] = fg.op(m.other)(docs.text)
    j = p.run(docs.score, docs.upper).wait()
    pr = progress(j)
    assert pr["score"]["done"] == 5
    assert pr["other"]["done"] == 0 and pr["other"]["cached"] == 5
    assert [r["score"] for r in rows(p, "SELECT score FROM docs ORDER BY _pos")] == [0, 10, 20, 30, 40]


def test_reaches_names_each_followed_function_with_its_hash(p, module):
    def reaches(m):
        docs = p.table(f"docs_{len(seen)}", [{"id": "a", "text": "x"}])
        seen.append(docs)
        docs["score"] = fg.op(m.score)(docs.text)
        assert p.run(docs.score).wait().status == "succeeded"
        [op] = rows(p, "SELECT reaches FROM fg.ops WHERE op_key = ?", [fg.op(m.score)._op_key])
        return dict(r.split("=") for r in op["reaches"])

    seen = []
    m = module(CODE.format(scale=1))
    first = reaches(m)
    assert sorted(first) == [f"{m.__name__}.helper", f"{m.__name__}.score"]
    m = module(CODE.format(scale=2))  # a constant helper() reads
    second = reaches(m)
    assert second[f"{m.__name__}.score"] == first[f"{m.__name__}.score"]
    assert second[f"{m.__name__}.helper"] != first[f"{m.__name__}.helper"]


def test_formatting_and_comments_keep_the_key(module):
    a = fg.op(module(CODE.format(scale=1)).score)
    b = fg.op(
        module(
            CODE.format(scale=1)
            .replace("# a comment", "# changed")
            .replace("return helper(len(text))", "return   helper( len(text) )")
        ).score
    )
    assert a._op_key == b._op_key
    c = fg.op(module(CODE.format(scale=2)).score)
    assert c._op_key != a._op_key


def test_renaming_a_local_keeps_the_key_and_renaming_a_parameter_does_not(module):
    src = """
        def words(text: str) -> int:
            parts = text.split()
            return len([w for w in parts])
        """
    a = fg.op(module(src).words)
    b = fg.op(module(src.replace("parts", "tokens").replace("w for w", "t for t")).words)
    assert a._op_key == b._op_key
    c = fg.op(module(src.replace("text", "body")).words)
    assert c._op_key != a._op_key


def test_disk_cache_stays_out_of_the_keys_and_needs_stored_rows(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(3)])
    docs["score"] = fg.op(m.score)(docs.text)
    assert p.run(docs.score).wait().status == "succeeded"
    kept = p.table("kept", fg.op(m.score)(docs.text), disk_cache=True)
    assert progress(p.run(kept).wait())["score"]["cached"] == 3, "disk_cache= is in no key"
    with pytest.raises(ValueError, match="store=False"):
        p.view("v", "SELECT * FROM docs", store=False, disk_cache=True)
    with pytest.raises(TypeError, match="disk_cache"):
        p.table("t", [{"id": "a"}], disk_cache="yes")


def test_unreached_code_keeps_the_key(module):
    a = fg.op(module(CODE.format(scale=1)).other)
    b = fg.op(module(CODE.format(scale=3)).other)
    assert a._op_key == b._op_key


def test_ops_sharing_helpers_read_their_source_once(module, monkeypatch):
    import inspect

    m = module("""
LIMIT = 3


class Helper:
    SCALE = 2

    def apply(self, x):
        return x * Helper.SCALE + LIMIT


def helper(x):
    return Helper().apply(x)


def make(i):
    def step(x: int) -> int:
        return helper(x) + i

    return step
""")
    reads = []
    getsource = inspect.getsource

    def counted(obj):
        reads.append(obj)
        return getsource(obj)

    monkeypatch.setattr(inspect, "getsource", counted)
    first = fg.op(m.make(0), name="step0")
    shared = [r for r in reads if r in (m, m.Helper, m.helper)]
    assert shared, "the first op reads the helpers' source"
    reads.clear()
    keys = {fg.op(m.make(i), name=f"step{i}")._op_key for i in range(1, 25)}
    assert [r for r in reads if r in (m, m.Helper, m.helper)] == [], "parsed once per process"
    assert len(keys) == 24 and first._op_key not in keys
    edited = module(inspect.getsource(m).replace("LIMIT = 3", "LIMIT = 40"))
    assert fg.op(edited.make(0), name="step0")._op_key != first._op_key, "a reloaded module's literal"


def test_callable_constants_are_hashed_by_type_and_state(module):
    from fieldgraph.cache.keys import value_hash

    m = module(
        """
        from typing import Iterator

        class Scale:
            def __init__(self, k):
                self.k = k
            def __call__(self, x):
                return self.k * x

        def words(text: str) -> Iterator[str]:
            yield text
        """
    )
    fg.op(m.words)  # `Iterator` is a callable constant the op reaches
    assert value_hash(m.Scale(2)) == value_hash(m.Scale(2))
    assert value_hash(m.Scale(2)) != value_hash(m.Scale(3))


def test_partials_are_hashed_by_code_and_arguments(module):
    import functools

    from fieldgraph.cache.keys import value_hash

    src = """
        def scale(x, k):
            # a comment
            return x * k
        """
    first = value_hash(functools.partial(module(src).scale, k=2))
    assert value_hash(functools.partial(module(src.replace("a comment", "edited")).scale, k=2)) == first
    assert value_hash(functools.partial(module(src).scale, k=3)) != first


def test_path_arguments_are_hashed_by_content(p, tmp_path):
    import os

    f = tmp_path / "in.bin"
    f.write_bytes(b"abc")
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(read_size)(t.x, f)
    assert progress(p.run(t.y).wait())["read_size"]["done"] == 1
    os.utime(f, ns=(f.stat().st_atime_ns, f.stat().st_mtime_ns + 10**9))
    t["y"] = fg.op(read_size)(t.x, f)
    assert progress(p.run(t.y).wait())["read_size"]["cached"] == 1, "touch keeps the key"
    st = f.stat()
    f.write_bytes(b"xyz")
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))
    t["y"] = fg.op(read_size)(t.x, f)
    assert progress(p.run(t.y).wait())["read_size"]["cached"] == 1, "same path, size and mtime"
    f.write_bytes(b"abcd")
    t["y"] = fg.op(read_size)(t.x, f)
    assert progress(p.run(t.y).wait())["read_size"]["done"] == 1
    assert rows(p, "SELECT y FROM t") == [{"y": 5}]


def read_size(x: int, f: pathlib.Path) -> int:
    return x + len(f.read_bytes())


def test_dynamic_access_warns(module):
    m = module("""
import importlib

def dyn(name: str) -> int:
    return getattr(importlib, name)
""")
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        fg.op(m.dyn)
    assert any("getattr" in str(x.message) for x in w)


def test_module_and_class_state_stay_out_of_the_key(module):
    src = """
_MASKS = {{}}
model = None
LIMIT = {limit}


class Cache:
    entries = []


def load():
    global model
    model = object()


def masked(n: int) -> int:
    _MASKS.setdefault(n, n * 2)
    Cache.entries.append(n)
    return _MASKS[n] + LIMIT + (model is None)
"""
    m = module(src.format(limit=1))
    first = fg.op(m.masked)._op_key
    m.masked(3)
    m.load()
    assert fg.op(m.masked)._op_key == first, "a filled cache and a rebound global are state"
    assert fg.op(module(src.format(limit=2)).masked)._op_key != first, "an edited literal is code"


def test_a_method_named_eval_does_not_warn(module):
    m = module("""
def run(model: str) -> str:
    model.eval()
    return eval(model)
""")
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        fg.op(m.run)
    assert [str(x.message) for x in w if "is called" in str(x.message)] == [
        "op 'run': eval() is called; code reached only this way is invisible to its key"
    ]


def test_typing_aliases_and_callable_objects_in_reached_code(module):
    code = """
from typing import Iterator


class Scale:
    def __init__(self, k):
        self.k = k

    def __call__(self, x):
        return x * self.k


SCALE = Scale({k})


def parts(text: str) -> Iterator[dict]:
    for i, s in enumerate(text.split(".")):
        yield {{"id": i, "n": SCALE(len(s))}}
"""
    a = fg.op(module(code.format(k=2)).parts, name="parts_a")
    b = fg.op(module(code.format(k=2)).parts, name="parts_b")
    c = fg.op(module(code.format(k=3)).parts, name="parts_c")
    assert a._op_key == b._op_key
    assert c._op_key != a._op_key


def test_environment_and_stdlib_state_stay_out_of_the_key(module, monkeypatch):
    m = module("""
import os


def path_of(name: str) -> str:
    return os.environ.get("FG_TEST_ROOT", "/") + os.path.sep + name
""")
    a = fg.op(m.path_of, name="path_a")
    monkeypatch.setenv("FG_TEST_ROOT", "/elsewhere")
    monkeypatch.setenv("FG_UNRELATED", "changed")
    b = fg.op(m.path_of, name="path_b")
    assert a._op_key == b._op_key


ENV_OPS = """
import numpy as np

def a(x: float) -> float:
    return float(np.float64(x))

def b(x: float) -> float:
    return x + 1
"""


def _worker_env(root, numpy):
    env = root / "envs" / "w"
    env.mkdir(parents=True, exist_ok=True)
    (env / "uv.lock").write_text(f'version = 1\n\n[[package]]\nname = "numpy"\nversion = "{numpy}"\n')


def test_a_package_bump_in_a_worker_env_recomputes_only_the_ops_importing_it(tmp_path, monkeypatch, module):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "client"\nversion = "0"\n')
    monkeypatch.chdir(tmp_path)
    m = module(ENV_OPS)
    p = fg.project("envs", store=str(tmp_path / "store"))

    def run(numpy):
        _worker_env(tmp_path, numpy)
        t = p.table("t", [{"id": str(i), "x": float(i)} for i in range(5)])
        a, b = fg.op(m.a), fg.op(m.b)
        t["a"], t["b"] = a(t.x), b(t.x)
        p.worker("w", ops=[a, b], env="envs/w")
        job = p.run(t.a, t.b).wait()
        assert job.status == "succeeded", job._error
        return progress(job)

    run("1.0")
    pr = run("1.0.1")
    assert pr["a"]["done"] == 5, "the numpy its worker runs changed"
    assert pr["b"]["done"] == 0 and pr["b"]["cached"] == 5, "it imports nothing"


def test_a_new_image_digest_rekeys_only_the_ops_reaching_packages(module):
    m = module(ENV_OPS)
    a, b = fg.op(m.a), fg.op(m.b)
    keys = []
    for digest in ("1" * 64, "2" * 64):
        a._env = b._env = f"docker://img@sha256:{digest}"
        assert a._packages == {"numpy": f"image:{digest}"}
        keys.append((a._op_key, b._op_key))
    assert keys[0][0] != keys[1][0]
    assert keys[0][1] == keys[1][1], "system libraries stay out of keys"


MOVED = """
import dataclasses
from functools import cache

from {pkg}.util import scale

RATE = 16000


@dataclasses.dataclass
class Config:
    gain: int = 2


DEFAULT = Config()


@cache
def table():
    return [1, 2, 3]


def score(x: int, rate=RATE, *, cfg=DEFAULT, fn=lambda v: v + 1) -> int:
    from {pkg}.util import offset

    return scale(x) * cfg.gain + offset() + fn(0) + len(table()) + rate // 16000
"""


def _moved_package(root, pkg):
    (root / pkg).mkdir()
    (root / pkg / "__init__.py").write_text("")
    (root / pkg / "util.py").write_text("def scale(x):\n    return x * 10\n\n\ndef offset():\n    return 3\n")
    (root / pkg / "ops.py").write_text(MOVED.format(pkg=pkg))


def test_the_same_package_under_a_new_name_computes_nothing(tmp_path, monkeypatch):
    """A repo moves its package (tts-benchmark): defaults, keyword defaults, a dataclass
    constant, a `functools.cache` helper, a lambda and imports of its own modules keep their keys."""
    import importlib

    monkeypatch.syspath_prepend(str(tmp_path))
    p = fg.project("moved", store=str(tmp_path / "store"))
    out = []
    for pkg in ("old_bench", "new_bench"):
        _moved_package(tmp_path, pkg)
        ops = importlib.import_module(f"{pkg}.ops")
        t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
        t["s"] = fg.op(ops.score, name="score")(t.x)
        job = p.run(t.s).wait()
        assert job.status == "succeeded", job._error
        out.append(progress(job)["score"])
    assert out[0]["done"] == 4
    assert out[1]["done"] == 0 and out[1]["cached"] == 4


COVERED = """
from collections.abc import Iterator

def double(x: int) -> int:
    return 2 * x

def plus(x: int) -> int:
    return x + 1

def pair(a: int, b: int) -> int:
    return 10 * a + b

def first(a: int) -> int:
    return a

def total(rows: Iterator[dict]) -> int:
    return sum(r["x"] for r in rows)

def parts(x: int) -> Iterator[dict]:
    for i in range(2):
        yield {"id": f"{x}-{i}", "v": x + i}
"""


def _read(p, job):
    """Rows each op's stage read from storage (`fg.edges.read`)."""
    got = rows(p, "SELECT op, read FROM fg.edges WHERE job = ?", [job.id])
    return {r["op"]: r["read"] for r in got if r["op"] and r["read"] is not None}


def _ok(job):
    assert job.status == "succeeded", job._error
    return job


def test_a_rerun_reads_only_the_rows_appended_since(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    n = 200_000
    t = p.table("t", [{"id": str(i), "x": i} for i in range(n)])
    t["y"] = fg.op(m.double)(t.x)
    assert _read(p, _ok(p.run(t.y).wait())) == {"double": n}
    again = _ok(p.run(t.y).wait())
    assert _read(p, again) == {"double": 0}
    assert progress(again)["double"]["cached"] == n
    t.append([{"id": f"new{i}", "x": n + i} for i in range(1000)])
    grown = _ok(p.run(t.y).wait())
    assert _read(p, grown) == {"double": 1000}
    assert progress(grown)["double"]["done"] == 1000


def test_a_run_reads_only_the_fragments_edits_changed(tmp_path, module):
    """`t.update` rewrites the edited column's file of the fragment holding the row."""
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    for k in range(1, 5):
        t.append([{"id": str(i), "x": i} for i in range(1000 * k, 1000 * (k + 1))])
    t["y"] = fg.op(m.double)(t.x)
    _ok(p.run(t.y).wait())
    for i in range(10):
        t.update(str(i), x=-i)
    j = _ok(p.run(t.y).wait())
    assert _read(p, j) == {"double": 1000}
    assert progress(j)["double"]["done"] == 9, "x=0 was 0 already"
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos LIMIT 3")] == [0, -2, -4]


def test_another_ops_cells_in_the_same_fragments_change_no_coverage(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3000)])
    t["y"] = fg.op(m.double)(t.x)
    _ok(p.run(t.y).wait())
    t["z"] = fg.op(m.plus)(t.x)
    _ok(p.run(t.z).wait())
    assert _read(p, _ok(p.run(t.y).wait())) == {"double": 0}


def test_swapped_arguments_recompute_every_row(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "a": i, "b": i + 1} for i in range(3000)])
    t["c"] = fg.op(m.pair)(t.a, t.b)
    _ok(p.run(t.c).wait())
    t["c"] = fg.op(m.pair)(t.b, t.a)
    j = _ok(p.run(t.c).wait())
    assert progress(j)["pair"]["done"] == 3000
    assert rows(p, "SELECT c FROM t ORDER BY _pos LIMIT 1") == [{"c": 10}]


def test_a_retyped_sibling_field_rereads_the_fragment(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "s": {"a": i, "b": i}} for i in range(100)])
    t["y"] = fg.op(m.first)(t.s.a)
    _ok(p.run(t.y).wait())
    t.append([{"id": "f", "s": {"a": 700, "b": 0.5}}])
    j = _ok(p.run(t.y).wait())
    assert _read(p, j) == {"first": 101}, "the retype rewrote the struct column of the first fragment"
    assert progress(j)["first"]["done"] == 1
    assert rows(p, "SELECT y FROM t WHERE _id = 'f'") == [{"y": 700}]
    assert _read(p, _ok(p.run(t.y).wait())) == {"first": 0}


def _fragments(tmp_path, table):
    import lance

    return len(lance.dataset(str(tmp_path / "store" / "tables" / f"{table}.lance")).get_fragments())


def _coverage(tmp_path, table):
    import sqlite3

    with sqlite3.connect(tmp_path / "store" / "_catalog.sqlite") as db:
        return db.execute("SELECT consumer, fragment FROM coverage WHERE tbl = ?", [table]).fetchall()


def test_deleted_input_rows_leave_a_stored_view_and_a_source_arm(tmp_path):
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(100)])
    v = p.view("v", "SELECT _id, x FROM t WHERE x % 2 = 0")
    u = p.table("u", t)
    _ok(p.run(v, u).wait())
    for i in range(0, 10, 2):
        t.delete(str(i))
    for i in range(1, 4):
        t.update(str(i + 10), x=1001)
    _ok(p.run(v, u).wait())
    assert len(rows(p, "SELECT _id FROM v")) == 50 - 5 - 1, "x 12 left, x 11 and 13 stay odd"
    assert len(rows(p, "SELECT _id FROM u")) == 95


def test_a_purged_table_reads_no_rows_on_rerun(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": "0", "x": 0}])
    for k in range(99):
        t.append([{"id": f"{k}-{i}", "x": i} for i in range(200)])
    t["y"] = fg.op(m.double)(t.x)
    _ok(p.run(t.y).wait())
    fg_cli(p, "gc", FG_RETENTION="0")
    assert _fragments(tmp_path, "t") < 100, "gc compacted"
    assert _read(p, _ok(p.run(t.y).wait())) == {"double": 0}


def test_compaction_keeps_the_coverage_of_what_it_merges(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["y"] = fg.op(m.double)(t.x)
    _ok(p.run(t.y).wait())
    # Each step commits twice (the row, its cell): compaction runs about every 32 steps
    # and merges the 1,000 covered rows with the new ones.
    read = []
    for i in range(64):
        t.append([{"id": f"n{i}", "x": i}])
        read.append(_read(p, _ok(p.run(t.y).wait()))["double"])
    wait_for(lambda: _fragments(tmp_path, "t") < 5, 60, "compaction")
    read.append(_read(p, _ok(p.run(t.y).wait()))["double"])
    assert max(read) <= 64, read


def test_a_dropped_column_loses_its_coverage(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(m.double)(t.x)
    t["z"] = fg.op(m.plus)(t.x)
    _ok(p.run(t.y, t.z).wait())
    assert {c for c, _ in _coverage(tmp_path, "t")} == {"y", "z"}
    del t["y"]
    fg_cli(p, "gc", FG_RETENTION="0")
    assert {c for c, _ in _coverage(tmp_path, "t")} == {"z"}


def test_an_n_to_1_call_that_hits_reads_no_rows(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["y"] = fg.op(m.double)(t.x)
    tot = fg.op(m.total)(t)
    _ok(p.run(t.y, tot).wait())
    again = _ok(p.run(t.y, tot).wait())
    assert _read(p, again)["double"] == 0
    assert progress(again)["total"]["done"] == 0
    assert p.get(tot) == sum(range(1000))
    t.append([{"id": "n", "x": 5}])
    grown = _ok(p.run(t.y, tot).wait())
    assert _read(p, grown)["double"] == 1001, "the call misses: it reads every row"
    assert p.get(tot) == sum(range(1000)) + 5


def test_a_1_to_n_op_and_its_children_column_rerun_reading_no_rows(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["y"] = fg.op(m.double)(t.x)
    kids = p.table("kids", fg.op(m.parts)(t.x))
    kids["w"] = fg.op(m.plus)(kids.v)
    _ok(p.run(t.y, kids, kids.w).wait())
    count = "SELECT count(*) AS n, count(w) AS w FROM kids"
    assert rows(p, count) == [{"n": 2000, "w": 2000}]
    again = _ok(p.run(t.y, kids, kids.w).wait())
    assert _read(p, again)["double"] == 0
    assert {op: c["done"] for op, c in progress(again).items()} == {"double": 0, "parts": 0, "plus": 0}
    assert rows(p, count) == [{"n": 2000, "w": 2000}]
    t.append([{"id": "n", "x": 5000}])
    grown = _ok(p.run(t.y, kids, kids.w).wait())
    assert _read(p, grown)["double"] == 1
    assert progress(grown)["parts"]["done"] == 1 and progress(grown)["plus"]["done"] == 2
    assert rows(p, count) == [{"n": 2002, "w": 2002}]
    # A new children column rereads the parents: their children are sent again.
    kids["z"] = fg.op(m.first)(kids.v)
    added = _ok(p.run(t.y, kids, kids.w, kids.z).wait())
    assert progress(added)["first"]["done"] == 2002
    assert progress(added)["parts"]["done"] == 0


def test_limit_reads_as_before(tmp_path, module):
    m = module(COVERED)
    p = fg.project("cov", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["y"] = fg.op(m.double)(t.x)
    _ok(p.run(t.y).wait())
    j = _ok(p.run(t.y, limit=100).wait())
    assert _read(p, j) == {"double": 100}
    assert progress(j)["double"]["cached"] == 100


def test_packages_enter_the_key(module):
    m = module("""
import pyarrow

def to_arrow(x: int) -> int:
    return len(pyarrow.array([x]))
""")
    o = fg.op(m.to_arrow)
    assert "pyarrow" in o._packages


def installed_package(tmp_path, monkeypatch):
    """`fgtestlib`, imported from a site-packages directory, which code bundles do not ship."""
    site = tmp_path / "site-packages"
    site.mkdir()
    (site / "fgtestlib.py").write_text(
        "def double(x: int) -> int:\n    return 2 * x\n\n\ndef plus(x: int) -> int:\n    return x + 1\n"
    )
    monkeypatch.syspath_prepend(str(site))
    monkeypatch.delitem(sys.modules, "fgtestlib", raising=False)
    import fgtestlib

    return site, fgtestlib


def check_distinct_keys(p, fgtestlib):
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(5)])
    t["f"] = fg.op(fgtestlib.double, name="f")(t.x)
    assert p.run(t.f).wait().status == "succeeded"
    t["f"] = fg.op(fgtestlib.plus, name="f")(t.x)
    assert p.run(t.f).wait().status == "succeeded"
    assert [r["f"] for r in rows(p, "SELECT f FROM nums ORDER BY _pos")] == [1, 2, 3, 4, 5]


@pytest.mark.in_process("the installed package is on this process's path only")
def test_functions_of_one_installed_package_have_distinct_keys(p, tmp_path, monkeypatch):
    _, fgtestlib = installed_package(tmp_path, monkeypatch)
    check_distinct_keys(p, fgtestlib)


def test_functions_of_one_installed_package_have_distinct_keys_on_a_cluster(tmp_path, monkeypatch):
    site, fgtestlib = installed_package(tmp_path, monkeypatch)
    c = Cluster(tmp_path)
    try:
        path = os.pathsep.join(filter(None, [str(site), os.environ.get("PYTHONPATH")]))
        c.node(socket.gethostname(), PYTHONPATH=path)
        check_distinct_keys(c.project(monkeypatch), fgtestlib)
    finally:
        c.close()


def test_a_package_from_git_enters_the_key_with_its_commit(tmp_path, monkeypatch):
    a = fg.op(git_package(tmp_path, monkeypatch, "a" * 40).double)
    b = fg.op(git_package(tmp_path, monkeypatch, "b" * 40).double)
    assert a._packages["fggitlib"] == "0.1.0+git." + "a" * 40
    assert a._op_key != b._op_key


def test_a_locked_package_from_git_enters_the_key_with_its_commit(tmp_path):
    from fieldgraph.cache import keys

    lock = tmp_path / "uv.lock"
    lock.write_text(
        'version = 1\n\n[[package]]\nname = "fggitlib"\nversion = "0.1.0"\n'
        'source = { git = "https://example.com/fggitlib.git?rev=main#' + "c" * 40 + '" }\n'
    )
    assert keys.package_version("fggitlib", str(lock)) == ("fggitlib", "0.1.0+git." + "c" * 40)


def test_stdlib_and_builtin_functions_are_named_in_the_key():
    import json

    assert fg.op(json.dumps)._op_key != fg.op(json.loads)._op_key
    assert fg.op(len)._op_key != fg.op(abs)._op_key


def test_new_rows_compute_alone(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}])
    docs["score"] = fg.op(m.score)(docs.text)
    p.run(docs.score).wait()
    docs.append([{"id": "b", "text": "bbb"}, {"id": "c", "text": "c"}])
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 2
    assert progress(j)["score"]["cached"] == 1


def test_a_cell_computed_on_a_slice_hits_for_the_full_table(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "y" * i} for i in range(10)])
    recent = p.view("recent", "SELECT _id, text FROM docs WHERE length(text) >= 7")
    score = fg.op(m.score)
    recent["score"] = score(recent.text)
    j = p.run(recent, recent.score).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["score"]["done"] == 3
    docs["score"] = score(docs.text)
    j2 = p.run(docs.score).wait()
    assert progress(j2)["score"]["cached"] == 3
    assert progress(j2)["score"]["done"] == 7


def test_keep_survives_a_second_code_change(p, module):
    """Cells kept over one code change stay readable and cached over the next one."""
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "y" * i} for i in range(5)])
    docs["score"] = fg.op(m.score)(docs.text)
    assert p.run(docs.score).wait().status == "succeeded"
    for edit in ("return len(text) * SCALE", "return SCALE * len(text)"):
        m = module(CODE.format(scale=1).replace("return helper(len(text))", edit))
        score = fg.op(m.score)
        docs["score"] = score(docs.text)
        j = p.run(docs.score, keep=[score]).wait()
        assert j.status == "succeeded", j._error
        assert (progress(j)["score"]["done"], progress(j)["score"]["cached"]) == (0, 5)
        assert rows(p, "SELECT count(score) AS n FROM docs") == [{"n": 5}]


def test_keep_takes_the_code_that_computed_the_cells_not_the_last_defined(p, module):
    """Code a run defined without computing it (another column of the table was listed) is
    not what keep= keeps."""
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "y" * i} for i in range(5)])
    docs["score"] = fg.op(m.score)(docs.text)
    assert p.run(docs.score).wait().status == "succeeded"
    for edit in ("return len(text) * SCALE", "return SCALE * len(text)"):
        m = module(CODE.format(scale=1).replace("return helper(len(text))", edit))
        score = fg.op(m.score)
        docs["score"] = score(docs.text)
        docs["upper"] = fg.op(m.other)(docs.text)
        if edit.startswith("return len"):
            assert p.run(docs.upper).wait().status == "succeeded"
    j = p.run(docs.score, keep=[score]).wait()
    assert j.status == "succeeded", j._error
    assert (progress(j)["score"]["done"], progress(j)["score"]["cached"]) == (0, 5)
    assert rows(p, "SELECT count(score) AS n FROM docs") == [{"n": 5}]


def test_refresh_ignores_the_cache(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}])
    score = fg.op(m.score)
    docs["score"] = score(docs.text)
    p.run(docs.score).wait()
    j = p.run(docs.score, refresh=[score]).wait()
    assert progress(j)["score"]["done"] == 1


def test_keep_carries_the_cache_over_a_code_change_into_later_runs(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "y" * i} for i in range(5)])
    docs["score"] = fg.op(m.score)(docs.text)
    docs["twice"] = fg.op(double)(docs.score)
    assert p.run(docs.score, docs.twice).wait().status == "succeeded"
    m = module(CODE.format(scale=1).replace("return helper(len(text))", "return len(text) * SCALE"))
    score = fg.op(m.score)
    docs["score"] = score(docs.text)
    docs["twice"] = fg.op(double)(docs.score)
    j = p.run(docs.score, docs.twice, keep=[score]).wait()
    assert j.status == "succeeded", j._error
    assert (progress(j)["score"]["done"], progress(j)["score"]["cached"]) == (0, 5)
    assert progress(j)["double"]["cached"] == 5
    docs.append([{"id": "5", "text": "yyyyy"}])
    j = p.run(docs.score, docs.twice).wait()
    assert (progress(j)["score"]["done"], progress(j)["score"]["cached"]) == (1, 5), "kept without keep="
    ops = rows(p, "SELECT op_key, keeps, current FROM fg.ops WHERE name = 'score' ORDER BY current")
    assert ops[1]["keeps"] == ops[0]["op_key"] and ops[0]["keeps"] is None
    m = module(CODE.format(scale=2))
    docs["score"] = fg.op(m.score)(docs.text)
    docs["twice"] = fg.op(double)(docs.score)
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 6, "a later edit without keep= recomputes"
    assert rows(p, "SELECT max(score) AS s FROM docs")[0]["s"] == 10


def test_keep_names_an_op_with_earlier_code(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}])
    score = fg.op(m.score)
    docs["score"] = score(docs.text)
    with pytest.raises(ValueError, match="never ran with other code"):
        p.run(docs.score, keep=[score])
    with pytest.raises(ValueError, match="keep= and refresh= both"):
        p.run(docs.score, keep=[score], refresh=[score])


def test_refresh_a_slice_recomputes_only_its_rows_and_what_reads_them(p, module):
    m = module(CODE.format(scale=1))
    rows_in = [{"id": "a", "text": "aa", "lang": "pl"}, {"id": "b", "text": "bbb", "lang": "en"},
               {"id": "c", "text": "c", "lang": "pl"}, {"id": "d", "text": "dddd", "lang": "en"}]
    docs = p.table("docs", rows_in)
    docs["score"] = fg.op(m.score)(docs.text)
    docs["twice"] = fg.op(double)(docs.score)
    p.run(docs).wait()
    m = module(CODE.format(scale=10))  # a fix that changes only Polish rows, in effect
    score = fg.op(m.score)
    docs["score"] = score(docs.text)
    docs["twice"] = fg.op(double)(docs.score)
    pl = p.view("pl", "SELECT _id FROM docs WHERE lang = 'pl'", store=False)
    j = p.run(docs, keep=[score], refresh={score: pl}).wait()
    assert j.status == "succeeded"
    assert progress(j)["score"]["done"] == 2, "only the slice's rows compute"
    assert progress(j)["double"]["done"] == 2, "and the cells that read them"
    got = {r["_id"]: (r["score"], r["twice"]) for r in rows(p, "SELECT _id, score, twice FROM docs")}
    assert got == {"a": (20, 40), "b": (3, 6), "c": (10, 20), "d": (4, 8)}, "other rows keep theirs"
    with pytest.raises(TypeError, match="refresh=.op: slice."):
        p.run(docs, refresh={score: "pl"})


def test_editing_a_row_recomputes_only_it(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}, {"id": "b", "text": "b"}])
    docs["score"] = fg.op(m.score)(docs.text)
    p.run(docs.score).wait()
    docs.update("a", text="aaaa")
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 1
    assert {r["_id"]: r["score"] for r in rows(p, "SELECT _id, score FROM docs")} == {"a": 4, "b": 1}


# ── retention and fg gc ────────────────────────────────────────────────────────


def double(x: int) -> int:
    return 2 * x


DOUBLE = fg.op(double)


def test_gc_keeps_latest_and_pinned_versions(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    j1 = p.run(t.y).wait()
    j1.pin()
    t.append([{"id": "b", "x": 2}])
    j2 = p.run(t.y).wait()
    t.append([{"id": "c", "x": 3}])
    j3 = p.run(t.y).wait()
    out = fg_cli(p, "gc", FG_RETENTION="0").stdout
    assert "collected" in out
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j1.id}'")) == 1, "pinned"
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j3.id}'")) == 3, "latest"
    assert len(rows(p, "SELECT _id FROM t")) == 3
    with pytest.raises(fg.VersionGone, match=j2.id):
        rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j2.id}'")
    v = p.view("old", f"SELECT _id FROM t FOR VERSION AS OF '{j2.id}'")
    with pytest.raises(fg.VersionGone, match=j2.id):
        p.run(v)
    assert rows(p, "SELECT id FROM fg.jobs WHERE id = ?", [j2.id]) == [], "its history went with it"


def test_gc_removes_the_history_of_jobs_nothing_kept_needs(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    defines = p.run(t.y).wait()
    u = p.table("u", [{"id": "a", "x": 1}])
    u["y"] = DOUBLE(u.x)
    pinned = p.run(u.y).wait()
    pinned.pin()
    t.append([{"id": "b", "x": 2}])
    old = p.run(t.y).wait()
    t.append([{"id": "c", "x": 3}])
    latest = p.run(t.y).wait()
    for j in (defines, pinned, old, latest):
        assert j.status == "succeeded", j._error

    def history(table):
        return {r["job"] for r in rows(p, f"SELECT DISTINCT job FROM {table}")}

    assert old.id in history("fg.calls")
    out = fg_cli(p, "gc", FG_RETENTION="0").stdout
    assert "with their history" in out
    jobs = {r["id"] for r in rows(p, "SELECT id FROM fg.jobs")}
    assert old.id not in jobs, "neither a definition nor a kept version needs it"
    assert {pinned.id, latest.id} <= jobs, "pinned, and the latest version's job"
    assert old.id not in history("fg.calls") | history("fg.logs") | history("fg.errors")
    assert old.id not in {r["job"] for r in rows(p, "SELECT job FROM fg.edges")}
    with pytest.raises(fg.VersionGone, match=old.id):
        rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{old.id}'")
    assert rows(p, "SELECT name, current FROM fg.ops") == [{"name": "double", "current": True}]
    assert len(rows(p, "SELECT _id, y FROM t")) == 3
    again = p.run(t.y).wait()
    assert progress(again)["double"]["cached"] == 3, "the cache of the latest version stays"


def test_drop_a_job_removes_its_history_and_gc_of_it_its_versions(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    first = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    t["y"] = fg.op(triple)(t.x)
    latest = p.run(t.y).wait()
    with pytest.raises(ValueError, match="current definition of t comes from it"):
        p.drop(latest.id)
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{first.id}'")) == 1
    p.drop(first.id)
    assert rows(p, "SELECT id FROM fg.jobs WHERE id = ?", [first.id]) == []
    assert first.id not in {r["job"] for r in rows(p, "SELECT job FROM fg.calls")}
    with pytest.raises(fg.VersionGone, match=first.id):
        rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{first.id}'")
    with pytest.raises(KeyError, match="no job"):
        p.drop("job-000000000000")
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY x")] == [3, 6]
    t["y"] = DOUBLE(t.x)
    p.run(t.y).wait()
    out = fg_cli(p, "gc", latest.id).stdout
    assert out.startswith("collected"), out
    assert rows(p, "SELECT id FROM fg.jobs WHERE id = ?", [latest.id]) == []


def test_gc_of_a_table_removes_its_old_versions_now(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    kept = p.run(t.y).wait()
    kept.pin()
    t.append([{"id": "b", "x": 2}])
    old = p.run(t.y).wait()
    t.append([{"id": "c", "x": 3}])
    p.run(t.y).wait()
    fg_cli(p, "gc", "t")
    with pytest.raises(fg.VersionGone, match=old.id):
        rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{old.id}'")
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{kept.id}'")) == 1, "pinned"
    assert len(rows(p, "SELECT _id FROM t")) == 3
    assert rows(p, "SELECT id FROM fg.jobs WHERE id = ?", [old.id]) == [{"id": old.id}], (
        "inside the window its history stays"
    )
    with pytest.raises(subprocess.CalledProcessError):
        fg_cli(p, "gc", "nothing")


def test_drop_an_op_cache_makes_its_next_reader_compute(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = DOUBLE(t.x)
    p.run(t.y).wait()
    u = p.table("u", [{"id": str(i), "x": i} for i in range(3)])
    u["y"] = DOUBLE(u.x)
    assert progress(p.run(u.y).wait())["double"]["cached"] == 3, "the cache is shared"
    p.drop("cache:double")
    v = p.table("v", [{"id": str(i), "x": i} for i in range(3)])
    v["y"] = DOUBLE(v.x)
    assert progress(p.run(v.y).wait())["double"]["done"] == 3
    with pytest.raises(KeyError, match="no op"):
        p.drop("cache:nothing")


def test_project_rm_removes_a_local_project(tmp_path):
    store = tmp_path / "proj"
    p = fg.project("proj", store=str(store))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    p.run(t.y).wait()
    env = {**os.environ, "FG_STORE": str(store)}
    other = subprocess.run([str(FG), "project", "rm", "other"], env=env, capture_output=True, text=True)
    assert other.returncode != 0 and "store of proj" in other.stderr, other.stderr
    assert len(rows(p, "SELECT _id FROM t")) == 1
    assert [r["name"] for r in rows(p, "SELECT name FROM fg.projects")] == ["proj"]
    subprocess.run([str(FG), "project", "rm", "proj"], env=env, check=True, capture_output=True)
    assert not store.exists()


def test_fg_gc_on_a_cluster_applies_retention_on_the_coordinator(shared_cluster, monkeypatch):
    p = shared_cluster.project(monkeypatch)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    j1 = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    j2 = p.run(t.y).wait()
    env = {
        **os.environ,
        "FG_CLUSTER": shared_cluster.address,
        "FG_CA": shared_cluster.ca,
        "FG_PROJECT": p.name,
        "FG_RETENTION": "0",
    }
    env.pop("FG_STORE", None)
    out = subprocess.run([str(FG), "gc"], env=env, capture_output=True, text=True, check=True).stdout
    assert out.startswith("collected 2 jobs"), out
    with pytest.raises(fg.VersionGone, match=j1.id):
        rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j1.id}'")
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j2.id}'")) == 2


def test_gc_keeps_the_code_bundle_of_every_job(p, tmp_path, monkeypatch):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (tmp_path / "settings.py").write_text("LR = 1\n")
    monkeypatch.chdir(tmp_path)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    j1 = p.run(t.y).wait()
    (tmp_path / "settings.py").write_text("LR = 2\n")
    p.run(t.y).wait()
    fg_cli(p, "gc", FG_RETENTION="0")
    [job] = rows(p, "SELECT bundle FROM fg.jobs WHERE id = ?", [j1.id])
    assert job["bundle"] in stored_blobs(p._runtime.store_uri)
    with tarfile.open(p.get(job["bundle"])) as tar:
        assert tar.extractfile("settings.py").read() == b"LR = 1\n"


def blocked(x: int, gate: str) -> int:
    """Returns once the file `gate` exists, as a worker in any process sees it."""
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    return x


def test_a_run_from_a_directory_too_big_for_a_project_fails_naming_it(p, tmp_path, monkeypatch):
    from fieldgraph.workers import bundle

    monkeypatch.setattr(bundle, "MAX_ENTRIES", 10)
    for i in range(20):
        (tmp_path / f"f{i}.txt").write_text("")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", [""])
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    with pytest.raises(ValueError, match="pyproject.toml"):
        p.run(t.y)


def test_a_bundle_uploaded_for_a_refused_run_is_uploaded_again(p, tmp_path, monkeypatch):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (tmp_path / "settings.py").write_text("LR = 1\n")
    monkeypatch.chdir(tmp_path)
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(blocked)(t.x, gate=str(gate))
    j = p.run(t.y)
    (tmp_path / "settings.py").write_text("LR = 2\n")
    t["y"] = DOUBLE(t.x)
    with pytest.raises(fg.RecipeConflict):
        p.run(t.y)
    gate.touch()
    assert j.wait(60).status == "succeeded"
    # No job names the refused run's bundle, so gc erases it.
    fg_cli(p, "gc", FG_RETENTION="0")
    j2 = p.run(t.y).wait()
    [job] = rows(p, "SELECT bundle FROM fg.jobs WHERE id = ?", [j2.id])
    assert job["bundle"] in stored_blobs(p._runtime.store_uri)
    with tarfile.open(p.get(job["bundle"])) as tar:
        assert tar.extractfile("settings.py").read() == b"LR = 2\n"


def shout(path: str) -> pathlib.Path:
    out = pathlib.Path(path).with_suffix(".out")
    out.write_text(pathlib.Path(path).read_text().upper())
    return out


def first_size(f: pathlib.Path) -> int:
    return len(f.read_bytes())


def size_after_gc(f: pathlib.Path, started: str, gate: str) -> int:
    """Creates the file `started`, then returns once the file `gate` exists."""
    pathlib.Path(started).touch()
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    return len(f.read_bytes())


def test_gc_beside_a_job_keeps_the_blobs_of_cache_entries_it_hits(p, tmp_path):
    started, gate = tmp_path / "started", tmp_path / "gate"

    src = tmp_path / "a.txt"
    src.write_text("hello")
    files = p.table("files", [{"id": "a", "path": str(src)}])
    # Named elsewhere, so stored; this call site is unnamed, its value only in the op cache.
    shout_op = fg.op(shout, name="shout")
    p.table("shouted", shout_op(files.path))
    shouted = shout_op(files.path)
    files["n"] = fg.op(first_size)(shouted)
    assert p.run(files.n).wait().status == "succeeded"
    before = stored_blobs(p._runtime.store_uri)
    files["m"] = fg.op(size_after_gc)(shouted, started=str(started), gate=str(gate))
    j = p.run(files.m)
    wait_for(started.exists, 60, "the op to start")
    fg_cli(p, "gc", FG_RETENTION="0")
    gate.touch()
    assert j.wait(60).status == "succeeded", j._error
    assert progress(j)["shout"]["cached"] == 1
    assert rows(p, "SELECT m FROM files") == [{"m": 5}]
    assert before <= stored_blobs(p._runtime.store_uri), "a blob the running job hit was erased"


def test_gc_keeps_versions_within_the_retention_window(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = DOUBLE(t.x)
    j1 = p.run(t.y).wait()
    t.append([{"id": "b", "x": 2}])
    p.run(t.y).wait()
    fg_cli(p, "gc", FG_RETENTION="1d")
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{j1.id}'")) == 1


def test_gc_drops_removed_columns_and_their_cache(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(5)])
    docs["score"] = fg.op(m.score)(docs.text)
    p.run(docs.score).wait()
    del docs["score"]
    with pytest.raises(Exception, match="score"):
        rows(p, "SELECT score FROM docs")
    docs["score"] = fg.op(m.score)(docs.text)
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 0, "cached values stay until GC"
    del docs["score"]
    p.run(docs).wait()
    fg_cli(p, "gc", FG_RETENTION="0")
    docs["score"] = fg.op(m.score)(docs.text)
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 5, "after GC the removed column recomputes"


def triple(x: int) -> int:
    return x * 3


@pytest.mark.parametrize("pinned", [True, False])
def test_switching_back_to_a_recipe_after_gc_never_reads_another_recipes_value(p, pinned):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1, 4)])
    t["y"] = DOUBLE(t.x)
    p.run(t.y).wait()
    refreshed = p.run(t.y, refresh=[DOUBLE]).wait()
    assert progress(refreshed)["double"]["done"] == 3, "refresh= rewrites every cell"
    if pinned:
        refreshed.pin()
    t["y"] = fg.op(triple)(t.x)
    p.run(t.y).wait()
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY x")] == [3, 6, 9]
    fg_cli(p, "gc", FG_RETENTION="0")
    t["y"] = DOUBLE(t.x)
    back = p.run(t.y).wait()
    assert back.status == "succeeded"
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY x")] == [2, 4, 6]
    assert progress(back)["double"]["done"] == (0 if pinned else 3), (
        "a kept version is a hit; a collected one recomputes"
    )


@pytest.mark.parametrize("n", [1000, 10_000])
def test_reruns_do_not_store_copies(p, n):
    def size(under="tables"):
        # An op cache's key index of the first job's entries is built beside that job's end
        # (on a cluster, after its reply): it is that job's, not a rerun's, whenever it lands.
        return sum(
            f.stat().st_size
            for f in (pathlib.Path(p._runtime.store_uri) / under).rglob("*")
            if f.is_file() and not ("cache" in f.parts and "_indices" in f.parts)
        )

    def data():
        return size() + size("cache")

    t = p.table("t", [{"id": f"r{i}", "x": i, "pad": "p" * 200} for i in range(n)])
    t["y"] = DOUBLE(t.x)
    p.run(t.y).wait()
    base, whole = size(), size(".")
    data0, system0 = data(), size("system")
    for _ in range(3):
        p.run(t.y).wait()
    # Each rerun keeps its job's record, whatever the table's size (requirement 3): a tag
    # on each table version it read, one fg.calls commit (its records in a calls_recent
    # version, spec 5.50) and its catalog rows (an 8 KB SQLite page every few jobs).
    assert data() - data0 <= 3 * 1024, "reruns add no copies of tables or cache entries"
    assert size("system") - system0 <= 3 * 8192, "one call row per listed op, not one per batch"
    calls = rows(p, "SELECT count(*) AS n FROM fg.calls WHERE rows_in = rows_cached")[0]["n"]
    assert calls == 3, "one hits-only call per rerun"
    assert size(".") - whole <= 3 * 16 * 1024, "the store grows by job records, not by its rows"
    t.append([{"id": "new", "x": -1, "pad": "q"}])
    p.run(t.y).wait()
    assert size() - base <= 16 * 1024, "a new row stores the row and one commit, not a copy of the table"


def test_gc_shrinks_a_recomputed_columns_cache_back_to_one_recipe(p):
    import lance

    cache = pathlib.Path(p._runtime.store_uri) / "cache" / "y.lance"

    def size():
        # The entries' files: the key index is folded beside a job's end, so its size
        # depends on when this runs.
        return sum(f.stat().st_size for f in (cache / "data").rglob("*") if f.is_file())

    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(20_000)])
    t["y"] = fg.op(double, name="y")(t.x)
    p.run(t.y).wait()
    first = size()
    t["y"] = fg.op(triple, name="y")(t.x)
    p.run(t.y).wait()
    assert lance.dataset(str(cache)).count_rows() == 40_000
    out = fg_cli(p, "gc", FG_RETENTION="0").stdout
    assert "20000 cache entries" in out, out
    assert lance.dataset(str(cache)).count_rows() == 20_000
    assert size() < 1.1 * first, (size(), first)
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY x LIMIT 3")] == [0, 3, 6]
    j = p.run(t.y).wait()
    assert progress(j)["y"]["done"] == 0, "the kept recipe's entries still hit"


def fail_always(x: int) -> int:
    raise ValueError("this row is bad " + "and this message is long " * 20)


def test_each_distinct_traceback_is_stored_once(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(2000)])
    t["y"] = fg.op(fail_always, retries=1)(t.x)
    p.run(t.y).wait()
    tb = rows(p, "SELECT traceback FROM fg.errors LIMIT 1")[0]["traceback"]
    assert len(rows(p, "SELECT _id FROM fg.errors")) == 2000
    system = pathlib.Path(p._runtime.store_uri) / "system" / "tracebacks.lance"
    stored = sum(f.stat().st_size for f in system.rglob("*") if f.is_file())
    assert stored < 20 * len(tb), "the traceback text is stored once, not 2000 times"


def test_takedown_erases_a_row_and_its_blob(p, tmp_path):
    # Not a literal: the job's code bundle holds this file.
    gone = os.urandom(1000)
    secret = tmp_path / "takedown.bin"
    secret.write_bytes(gone)
    keep = tmp_path / "keep.bin"
    keep.write_bytes(b"keep me")
    t = p.table(
        "files", [{"id": "gone", "f": secret, "note": "SECRETNOTE"}, {"id": "kept", "f": keep, "note": "k"}]
    )
    t["n"] = fg.op(file_size)(t.f)
    v = p.view("shouts", "SELECT _id, upper(note) AS shout FROM files")
    p.run(t.n, v).wait()
    t.delete("gone")
    p.run(t.n, v).wait()
    fg_cli(p, "gc", FG_RETENTION="0")
    import lance

    store = pathlib.Path(p._runtime.store_uri)
    for path in (store / "tables").glob("*.lance"):
        ds = lance.dataset(str(path))
        for v in ds.versions():
            ids = (
                lance.dataset(str(path), version=v["version"])
                .to_table(columns=["_id"])
                .column("_id")
                .to_pylist()
            )
            assert "gone" not in ids, f"{path.name} version {v['version']}"
    jobs = rows(p, "SELECT id, bundle FROM fg.jobs")
    code = {r["bundle"] for r in jobs} | {json.loads(p._runtime.job_code(r["id"]))["entry"] for r in jobs}
    assert len(stored_blobs(store) - code) == 1 and rows(p, "SELECT n FROM files") == [{"n": 7}]
    left = [f for f in store.rglob("*") if f.is_file() and gone in f.read_bytes()]
    assert left == [], "the deleted blob's bytes are erased, not only hidden by a deletion vector"
    left = [f for f in (store / "tables").rglob("*") if f.is_file() and b"SECRETNOTE" in f.read_bytes()]
    assert left == [], "no kept version references a data file that holds the deleted row"


def file_size(f: pathlib.Path) -> int:
    return f.stat().st_size


def test_a_rerun_of_a_column_on_children_writes_nothing(p):
    from collections.abc import Iterator

    import lance

    def halves(x: int) -> Iterator[dict]:
        yield {"half": x // 2}
        yield {"half": x - x // 2}

    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(50)])
    parts = p.table("parts", fg.op(halves, key=None)(t.x))
    parts["p1"] = fg.op(lambda half: half + 1, name="plus_one")(parts.half)
    assert p.run(parts, parts.p1).wait().status == "succeeded"
    path = str(pathlib.Path(p._runtime.store_uri) / "tables" / "parts.lance")
    before = lance.dataset(path).version
    job = p.run(parts, parts.p1).wait()
    assert job.status == "succeeded"
    assert lance.dataset(path).version == before, "the rerun committed to parts"
    # Coverage says nothing changed: no row is read, so none is even counted as cached.
    assert {op: (c["done"], c["cached"]) for op, c in progress(job).items()} == {
        op: (0, 0) for op in progress(job)
    }


def kids_of(x: int) -> Iterator[dict]:
    for i in range(x % 4):
        yield {"k": x * 10 + i}


def test_an_unchanged_1_to_n_rerun_finds_its_children_in_the_output_table(p):
    import lance

    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(40)])
    kids = p.table("kids", fg.op(kids_of, name="kids_of", key=None)(t.x))
    assert p.run(kids).wait().status == "succeeded"
    want = rows(p, "SELECT _id, _parent, k FROM kids ORDER BY _pos")
    lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "cache" / "kids_of.lance")).delete("true")
    job = p.run(kids).wait()
    assert job.status == "succeeded", job._error
    # The stored children are covered, so losing the op cache costs nothing: no parent is read.
    assert (progress(job)["kids_of"]["done"], progress(job)["kids_of"]["cached"]) == (0, 0)
    assert rows(p, "SELECT _id, _parent, k FROM kids ORDER BY _pos") == want


def test_1_to_n_reruns_after_changed_parents_keep_every_child_once(p):
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(40)])
    kids = p.table("kids", fg.op(kids_of, name="kids_of", key=None)(t.x))
    kids["k2"] = fg.op(lambda k: k * 2, name="twice")(kids.k)
    assert p.run(kids, kids.k2).wait().status == "succeeded"
    # Changed parents get their children rewritten at the end of the table; parents gone and
    # new ones change which children exist.
    for row_id, x in (("r5", 105), ("r21", 122), ("r30", 132)):
        t.update(row_id, x=x)
    t.delete("r9")
    t.delete("r10")
    t.append([{"id": "r40", "x": 43}])
    xs = {f"r{i}": i for i in range(41) if i not in (9, 10)} | {"r5": 105, "r21": 122, "r30": 132, "r40": 43}
    want = sorted(
        (f"nums:{r}:{i}", r, x * 10 + i, (x * 10 + i) * 2) for r, x in xs.items() for i in range(x % 4)
    )
    sql = "SELECT _id, _parent, k, k2 FROM kids"
    # The second, unchanged rerun reads no parent at all (coverage).
    for done, cached in ((4, 35), (0, 0)):
        job = p.run(kids, kids.k2).wait()
        assert job.status == "succeeded", job._error
        assert (progress(job)["kids_of"]["done"], progress(job)["kids_of"]["cached"]) == (done, cached)
        assert sorted(tuple(r.values()) for r in rows(p, sql)) == want


def test_a_refreshed_1_to_n_parent_keeps_only_its_new_children(p, tmp_path):
    flag = tmp_path / "fewer"

    def some(x: int) -> Iterator[dict]:
        for i in range(1 if flag.exists() else 3):
            yield {"k": x * 10 + i}

    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(4)])
    op = fg.op(some, name="some", key=None)
    kids = p.table("kids", op(t.x))
    assert p.run(kids).wait().status == "succeeded"
    flag.touch()
    assert p.run(kids, refresh=[op]).wait().status == "succeeded"
    for _ in range(2):
        assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM kids")) == [f"nums:r{i}:0" for i in range(4)]
        assert p.run(kids).wait().status == "succeeded"


def test_refresh_replaces_the_cache_entries_of_the_cells_it_computes(p, tmp_path):
    import lance

    flag = tmp_path / "fewer"

    def some(x: int) -> Iterator[dict]:
        for i in range(1 if flag.exists() else 3):
            yield {"k": x * 10 + i}

    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(4)])
    twice = fg.op(double, name="twice")
    t["y"] = twice(t.x)
    some_op = fg.op(some, name="some", key=None)
    kids = p.table("kids", some_op(t.x))
    assert p.run(t.y, kids).wait().status == "succeeded"
    flag.touch()
    for _ in range(2):
        assert p.run(t.y, kids, refresh=[twice, some_op]).wait().status == "succeeded"
    cache = pathlib.Path(p._runtime.store_uri) / "cache"
    assert lance.dataset(str(cache / "twice.lance")).count_rows() == 4, "one entry per cell, not one per run"
    assert lance.dataset(str(cache / "some.lance")).count_rows() == 4, "only the refreshed children"
    other = p.table("other", [{"id": f"o{i}", "x": i} for i in range(4)])
    more = p.table("more", some_op(other.x))
    job = p.run(more).wait()
    assert progress(job)["some"]["cached"] == 4
    assert rows(p, "SELECT count(*) AS n FROM more") == [{"n": 4}], "a hit reads the refreshed children"


def test_gc_keeps_only_the_newest_entries_of_a_key_computed_twice(p, tmp_path):
    if p._cluster is not None:
        pytest.skip("writes the store behind the coordinator, which commits a cluster's store")
    import lance
    import pyarrow.compute as pc

    def some(x: int) -> Iterator[dict]:
        for i in range(3):
            yield {"k": x * 10 + i}

    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(4)])
    t["y"] = fg.op(double, name="twice")(t.x)
    some_op = fg.op(some, name="some", key=None)
    assert p.run(t.y, p.table("kids", some_op(t.x))).wait().status == "succeeded"
    # A store holding a second computation of every key appended after the first: one child
    # instead of three with other values, and the same cells named again.
    cache = pathlib.Path(p._runtime.store_uri) / "cache"
    some_cache, twice_cache = str(cache / "some.lance"), str(cache / "twice.lance")
    newer = lance.dataset(some_cache).to_table(filter="__fg_index = 0")
    at = newer.schema.get_field_index("k")
    lance.write_dataset(
        newer.set_column(at, newer.schema.field(at), pc.add(newer["k"], 1000)), some_cache, mode="append"
    )
    lance.write_dataset(lance.dataset(twice_cache).to_table(), twice_cache, mode="append")
    out = fg_cli(p, "gc", FG_RETENTION="0").stdout
    assert "16 cache entries" in out, out
    assert lance.dataset(some_cache).count_rows() == 4
    assert lance.dataset(twice_cache).count_rows() == 4
    other = p.table("other", [{"id": f"o{i}", "x": i} for i in range(4)])
    job = p.run(p.table("more", some_op(other.x))).wait()
    assert progress(job)["some"]["cached"] == 4
    assert sorted(r["k"] for r in rows(p, "SELECT k FROM more")) == [1000 + 10 * i for i in range(4)]


def test_a_rerun_through_a_store_false_column_is_all_hits_downstream(p):
    # A store=False column read by a 1→N op is computed on every run; its values are the same, so the
    # children made from it and a join view over them are hits on an unchanged rerun.
    def words(text: str) -> Iterator[dict]:
        for w in text.split():
            yield {"w": w}

    docs = p.table("docs", [{"id": str(i), "text": f"A b {i}", "x": i} for i in range(5)])
    cleaned = fg.op(lambda text: text.lower(), name="lower")(docs.text)
    parts = p.table("parts", fg.op(words, key=None)(cleaned))
    joined = p.view("joined", "SELECT c._id, c.w, d.x FROM parts c JOIN docs d ON c._parent = d._id")
    assert p.run(parts, joined).wait().status == "succeeded"
    j = p.run(parts, joined).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["joined"]["done"] == 0
    assert progress(j)["joined"]["cached"] == 15


def test_an_op_output_is_stored_when_named(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(5)])
    unnamed = fg.op(m.score)(docs.text)
    kept = p.table("kept", fg.op(m.other)(docs.text), doc="other of each doc")
    for done in (5, 5):
        assert progress(p.run(unnamed).wait())["score"]["done"] == done
    assert [progress(p.run(kept).wait())["other"]["done"] for _ in range(2)] == [5, 0]
    assert set(rows(p, "SELECT * FROM docs")[0]) == {"_id", "id", "text"}, "docs gets no column"
    assert set(rows(p, "SELECT * FROM kept")[0]) == {"_id", "id", "text", "value"}
    assert len(rows(p, "SELECT value FROM kept WHERE value IS NOT NULL")) == 5

    # Named anywhere in the project: the unnamed call site is stored too.
    docs["score"] = fg.op(m.score)(docs.text)
    p.run(docs.score).wait()
    assert progress(p.run(unnamed).wait())["score"]["cached"] == 5


def test_a_named_op_output_table_is_stored_by_default(p):
    def words(text: str) -> Iterator[dict]:
        for w in text.split():
            yield {"w": w}

    docs = p.table("docs", [{"id": str(i), "text": f"a b {i}"} for i in range(4)])
    split = fg.op(words, name="words", key=None)
    parts = p.table("parts", split(docs.text))
    assert [progress(p.run(parts).wait())["words"]["done"] for _ in range(2)] == [4, 0]
    assert len(rows(p, "SELECT _id FROM parts")) == 12


def test_ops_take_no_storage_options(p):
    def words(text: str) -> Iterator[dict]:
        yield {"w": text}

    for option in ({"store": False}, {"store": "s3://b/x"}, {"disk_cache": True}):
        with pytest.raises(TypeError, match="unexpected keyword"):
            fg.op(words, **option)


def test_resume_and_named_yields_store_a_call_by_default(p, tmp_path):
    from test_streaming import Seen, keyed, make_dedup, reads

    t = keyed(p, 20)
    resumed = fg.op(make_dedup(tmp_path / "resumed.txt"), name="resumed", resume="seen")(t)
    named = fg.op(make_dedup(tmp_path / "named.txt"), name="named")(t)
    p.table("unique", named.of(dict))
    unnamed = fg.op(make_dedup(tmp_path / "unnamed.txt"), name="unnamed")(t)
    for targets in ([resumed, named, unnamed], [resumed, named.of(Seen), unnamed]):
        assert p.run(*targets).wait().status == "succeeded"
    # A stored call hits, through its other yield types too; an unnamed one runs again.
    assert len(reads(tmp_path / "resumed.txt")) == 20
    assert len(reads(tmp_path / "named.txt")) == 20
    assert len(reads(tmp_path / "unnamed.txt")) == 40


def test_a_rerun_after_an_append_reads_only_the_new_rows(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": str(i), "text": "x" * i} for i in range(50)])
    docs["score"] = fg.op(m.score)(docs.text)
    first = progress(p.run(docs.score).wait())["score"]
    assert (first["rows_in"], first["done"]) == (50, 50)
    docs.append([{"id": str(i), "text": "x" * i} for i in range(50, 60)])
    again = progress(p.run(docs.score).wait())["score"]
    assert (again["rows_in"], again["done"], again["cached"]) == (10, 10, 50), "only the new rows are read"
    idle = progress(p.run(docs.score).wait())["score"]
    assert (idle["rows_in"], idle["done"], idle["cached"]) == (0, 0, 60)
    assert [r["score"] for r in rows(p, "SELECT score FROM docs ORDER BY _pos")] == list(range(60))
    docs.update("3", text="y" * 30)
    edited = progress(p.run(docs.score).wait())["score"]
    assert (edited["rows_in"], edited["done"]) == (50, 1), "an edit rereads the fragment holding the row"
    assert rows(p, "SELECT score FROM docs WHERE _id = '3'")[0]["score"] == 30
    m2 = module(CODE.format(scale=2))
    docs["score"] = fg.op(m2.score)(docs.text)
    changed = progress(p.run(docs.score).wait())["score"]
    assert (changed["rows_in"], changed["done"]) == (60, 60), "a changed op reads every row"


def test_gc_reclaims_old_versions_of_a_dropped_table(p):
    # `p.drop` removes a table from `fg.tables` while leaving its Lance dataset on disk;
    # `fg gc <name>` and retention GC must still visit it and reclaim its old versions.
    t = p.table("dropped_src", [{"id": f"r{i}", "payload": "x" * 2048} for i in range(40)])
    t.append([{"id": f"r{i}", "payload": "y" * 2048} for i in range(40, 80)])
    p.drop("dropped_src")
    assert rows(p, "SELECT name FROM fg.tables WHERE name = 'dropped_src'") == []
    out = fg_cli(p, "gc", "dropped_src").stdout
    assert "0 versions" not in out, out
    out2 = fg_cli(p, "gc", "dropped_src").stdout
    assert "0 versions" in out2, out2


def test_cache_recast_after_null_to_struct_widen_with_constant_ints(p):
    # Reproduces a shifted field-ID collision when `recast_file` rewrites a narrower
    # cache batch onto a cache whose `value` column widened from Null (sentinel) to a
    # struct holding Utf8 and constant-encoded Int64 fields.
    def fetch_clips(label: str, mode: str) -> Iterator[dict]:
        if mode == "empty":
            return
        if mode == "full":
            for i in range(4):
                yield {
                    "id": f"{label}:{i}",
                    "codec": "OPUS",
                    "container": "OGG",
                    "sample_rate": 48000,
                    "channels": 1,
                    "text": f"hello {i}",
                    "bundle": 1,
                }
        else:
            for i in range(4):
                yield {
                    "id": f"{label}:{i}",
                    "codec": "OPUS",
                    "container": "OGG",
                    "sample_rate": 48000,
                    "channels": 1,
                    "text": None,
                    "bundle": 1,
                }

    src = p.table("src", [{"id": "d0", "label": "d0", "mode": "empty"}])
    clips = p.table("clips", fg.op(fetch_clips, name="fetch_clips", key="id")(src.label, src.mode))
    assert p.run(clips).wait().status == "succeeded"

    src.append([{"id": "d1", "label": "d1", "mode": "full"}])
    assert p.run(clips).wait().status == "succeeded"

    src.append([{"id": "d2", "label": "d2", "mode": "partial"}])
    j = p.run(clips).wait()
    assert j.status == "succeeded", j._error
    assert len(rows(p, "SELECT _id FROM clips")) == 8
    assert len(rows(p, 'SELECT _id FROM "cache:fetch_clips"')) == 9


def test_partial_expand_with_retries_finishes_and_records_fg_errors(p):
    """A 1→N op with retries=2 where 5 rows fail and 5 succeed finishes as partial with 5 fg.errors."""

    def half_fail(x: int) -> Iterator[dict]:
        if x % 2 == 1:
            raise ValueError(f"odd {x}")
        yield {"id": f"k{x}", "v": x}

    src = p.table("src", [{"id": f"r{i}", "x": i} for i in range(10)])
    out = p.table("out", fg.op(half_fail, name="half_fail", key="id", retries=2)(src.x))
    j = p.run(out).wait(60)
    assert j.status == "partial", j._error
    st = progress(j)["half_fail"]
    assert (st["done"], st["failed"]) == (5, 5), st
    errs = rows(p, "SELECT _id, error_type FROM fg.errors WHERE job = ?", [j.id])
    assert len(errs) == 5, errs


def test_large_small_blob_burst_packs_directly_and_commits_cleanly(p, tmp_path):
    """A burst of >2 MiB of small (<=256 KiB) blobs packs directly on the node without blowing
    the inline Publish frame cap."""

    def emit_many(n: int) -> Iterator[dict]:
        import pathlib
        import tempfile

        d = pathlib.Path(tempfile.mkdtemp(prefix="fg_burst_"))
        for i in range(n):
            f = d / f"clip_{i}.bin"
            # 128 KiB each (<= 256 KiB INLINE_BLOB); 30 clips = 3.75 MiB (> 2 MiB direct-pack threshold).
            f.write_bytes(bytes([(i * 31 + j) & 0xFF for j in range(128)]) * 1024)
            yield {"id": f"clip_{i}", "audio": f}

    src = p.table("src", [{"id": "s0", "n": 30}])
    clips = p.table("clips", fg.op(emit_many, name="emit_many", key="id")(src.n))
    j = p.run(clips).wait(120)
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT _id, audio FROM clips ORDER BY _id")
    assert len(got) == 30
    sample = pathlib.Path(p.get(got[0]["audio"])).read_bytes()
    assert len(sample) == 128 * 1024
    j2 = p.run(clips).wait(60)
    assert j2.status == "succeeded", j2._error


def test_expand_over_unstored_view_after_prior_drop_keeps_cached_parents_and_cleans_real_orphans(p):
    """When a view was previously stored and dropped before becoming `store=False`, a 1→N op
    reading it must never open the stale 0-row dropped dataset during orphan cleanup and wipe
    cached parents when the underlying table grows; real deletes must still clean orphans."""

    def expand_items(label: str) -> Iterator[dict]:
        for i in range(3):
            yield {"id": f"{label}:{i}", "v": i}

    ds = p.table("ds", [{"id": "d1", "label": "a"}, {"id": "d2", "label": "b"}])
    # First create `allowed` as store=True and run it, then drop it so catalog holds a Drop v2 (0 rows).
    allowed_stored = p.view("allowed", "SELECT * FROM ds WHERE label <> 'blocked'", store=True)
    assert p.run(allowed_stored).wait(60).status == "succeeded"
    p.drop("allowed")

    # Redefine `allowed` as store=False and expand from it into `items`.
    allowed = p.view("allowed", "SELECT * FROM ds WHERE label <> 'blocked'", store=False)
    items = p.table("items", fg.op(expand_items, name="expand_items", key="id")(allowed.label))
    j1 = p.run(items).wait(60)
    assert j1.status == "succeeded", j1._error
    assert len(rows(p, "SELECT _id FROM items")) == 6

    # Append 2 new parent rows; all 4 parents (2 cached + 2 new) must be present in `items`.
    ds.append([{"id": "d3", "label": "c"}, {"id": "d4", "label": "d"}])
    j2 = p.run(items).wait(60)
    assert j2.status == "succeeded", j2._error
    parents_after_append = sorted(
        {r["_parent"] for r in rows(p, "SELECT _parent FROM items")}
    )
    assert parents_after_append == ["d1", "d2", "d3", "d4"]
    assert len(rows(p, "SELECT _id FROM items")) == 12

    # Real delete of d1 must remove d1's orphans while keeping d2, d3, d4 intact.
    ds.delete("d1")
    j3 = p.run(items).wait(60)
    assert j3.status == "succeeded", j3._error
    parents_after_delete = sorted(
        {r["_parent"] for r in rows(p, "SELECT _parent FROM items")}
    )
    assert parents_after_delete == ["d2", "d3", "d4"]
    assert len(rows(p, "SELECT _id FROM items")) == 9


def test_expand_shrink_over_unstored_view_deletes_stale_tail_rows_on_miss_and_hit(p, module):
    """When a 1→N op reading a `store=False` view changes code and shrinks a parent's child
    count (e.g. 3→2, 2→1, 2→0) — or reverts to an earlier smaller cached version — stale tail
    children must be deleted."""
    v1_code = (
        "from collections.abc import Iterator\n"
        "def discover(label: str) -> Iterator[dict]:\n"
        "    counts = {'a': 3, 'b': 2, 'c': 2}\n"
        "    for i in range(counts[label]):\n"
        "        yield {'id': f'{label}:{i:05d}', 'k': f'v1:{i}'}\n"
    )
    v2_code = (
        "from collections.abc import Iterator\n"
        "def discover(label: str) -> Iterator[dict]:\n"
        "    counts = {'a': 2, 'b': 1, 'c': 0}\n"
        "    for i in range(counts[label]):\n"
        "        yield {'id': f'{label}:{i:05d}', 'k': f'v2:{i}'}\n"
    )

    p.table(
        "ds",
        [
            {"id": "a", "label": "a", "enabled": True},
            {"id": "b", "label": "b", "enabled": True},
            {"id": "c", "label": "c", "enabled": True},
        ],
    )
    enabled = p.view("ds_enabled", "SELECT * FROM ds WHERE enabled", store=False)

    # Run v1 (3 + 2 + 2 = 7 rows).
    m = module(v1_code)
    shards = p.table("shards", fg.op(m.discover, name="discover", key="id")(enabled.label))
    assert p.run(shards).wait(60).status == "succeeded"
    assert sorted(r["id"] for r in rows(p, "SELECT id FROM shards")) == [
        "a:00000",
        "a:00001",
        "a:00002",
        "b:00000",
        "b:00001",
        "c:00000",
        "c:00001",
    ]

    # Edit code to v2 (cache MISS: a shrinks 3→2, b shrinks 2→1, c shrinks 2→0 => 3 rows).
    m = module(v2_code)
    shards = p.table("shards", fg.op(m.discover, name="discover", key="id")(enabled.label))
    j2 = p.run(shards).wait(60)
    assert j2.status == "succeeded", j2._error
    assert sorted(r["id"] for r in rows(p, "SELECT id FROM shards")) == [
        "a:00000",
        "a:00001",
        "b:00000",
    ]

    # Switch back to v1 (cache HIT: grows back to 7 rows), then back to v2 (cache HIT: shrinks 7→3).
    m = module(v1_code)
    shards = p.table("shards", fg.op(m.discover, name="discover", key="id")(enabled.label))
    assert p.run(shards).wait(60).status == "succeeded"
    assert len(rows(p, "SELECT id FROM shards")) == 7

    m = module(v2_code)
    shards = p.table("shards", fg.op(m.discover, name="discover", key="id")(enabled.label))
    j4 = p.run(shards).wait(60)
    assert j4.status == "succeeded", j4._error
    assert sorted(r["id"] for r in rows(p, "SELECT id FROM shards")) == [
        "a:00000",
        "a:00001",
        "b:00000",
    ]


def test_expand_large_cache_hit_and_mega_parent_chunks_without_overflow(p):
    """A 1→N op whose cache hits exceed TAKE_ROWS_CHUNK (8,192) — both across many parents and
    within a single mega-parent — must chunk cache reads and materialization cleanly, preserve
    exact child counts/ordering, and never emit false shrink ranges on multi-batch mega-parents."""

    def big_expand(tag: str, count: int) -> Iterator[dict]:
        for i in range(count):
            yield {"id": f"{tag}:{i:05d}", "payload": f"p-{tag}-{i}"}

    # 10 parents * 1,000 children + 1 mega-parent * 9,000 children = 19,000 children (> 2 * 8,192).
    parent_rows = [{"id": f"p{k:02d}", "tag": f"p{k:02d}", "count": 1000} for k in range(10)]
    parent_rows.insert(5, {"id": "mega", "tag": "mega", "count": 9000})
    parents = p.table("big_parents", parent_rows)
    kids = p.table(
        "big_kids",
        fg.op(big_expand, name="big_expand", key="id")(parents.tag, parents.count),
    )

    j1 = p.run(kids).wait(120)
    assert j1.status == "succeeded", j1._error
    assert rows(p, "SELECT count(*) AS n FROM big_kids")[0]["n"] == 19_000

    # Update one parent (forces cache probe across all 11 parents in the same fragment: 10 hits
    # spanning 18,000 cached children including the 9,000-child mega-parent + 1 miss).
    parents.update("p09", count=50)
    j2 = p.run(kids).wait(120)
    assert j2.status == "succeeded", j2._error
    assert progress(j2)["big_expand"]["cached"] == 10
    assert progress(j2)["big_expand"]["done"] == 1
    assert rows(p, "SELECT count(*) AS n FROM big_kids")[0]["n"] == 18_050
    assert rows(p, "SELECT count(*) AS n FROM big_kids WHERE _parent = 'mega'")[0]["n"] == 9_000
    assert rows(p, "SELECT count(*) AS n FROM big_kids WHERE _parent = 'p09'")[0]["n"] == 50

    # Drop only the output table (keeping cache:big_expand) and re-run: all 11 parents must
    # reconstruct all 18,050 children strictly from cache in bounded chunks with exact ordering.
    p.drop("big_kids")
    kids = p.table(
        "big_kids",
        fg.op(big_expand, name="big_expand", key="id")(parents.tag, parents.count),
    )
    j3 = p.run(kids).wait(120)
    assert j3.status == "succeeded", j3._error
    assert progress(j3)["big_expand"]["cached"] == 11
    assert progress(j3)["big_expand"]["done"] == 0
    assert rows(p, "SELECT count(*) AS n FROM big_kids")[0]["n"] == 18_050
    assert rows(p, "SELECT count(*) AS n FROM big_kids WHERE _parent = 'mega'")[0]["n"] == 9_000
    edge = rows(
        p,
        "SELECT id FROM big_kids WHERE _parent = 'mega' ORDER BY _pos LIMIT 1",
    )
    tail = rows(
        p,
        "SELECT id FROM big_kids WHERE _parent = 'mega' ORDER BY _pos DESC LIMIT 1",
    )
    assert edge[0]["id"] == "mega:00000"
    assert tail[0]["id"] == "mega:08999"
