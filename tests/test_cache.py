"""Per-cell cache and op keys (design section 4; section 12 step 1 tests)."""

import warnings

import fieldgraph as fg
from conftest import progress, rows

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


def test_unreached_code_keeps_the_key(module):
    a = fg.op(module(CODE.format(scale=1)).other)
    b = fg.op(module(CODE.format(scale=3)).other)
    assert a._op_key == b._op_key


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


def test_packages_enter_the_key(module):
    m = module("""
import pyarrow

def to_arrow(x: int) -> int:
    return len(pyarrow.array([x]))
""")
    o = fg.op(m.to_arrow)
    assert "pyarrow" in o._packages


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


def test_refresh_ignores_the_cache(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}])
    score = fg.op(m.score)
    docs["score"] = score(docs.text)
    p.run(docs.score).wait()
    j = p.run(docs.score, refresh=[score]).wait()
    assert progress(j)["score"]["done"] == 1


def test_editing_a_row_recomputes_only_it(p, module):
    m = module(CODE.format(scale=1))
    docs = p.table("docs", [{"id": "a", "text": "aa"}, {"id": "b", "text": "b"}])
    docs["score"] = fg.op(m.score)(docs.text)
    p.run(docs.score).wait()
    docs.update("a", text="aaaa")
    j = p.run(docs.score).wait()
    assert progress(j)["score"]["done"] == 1
    assert {r["_id"]: r["score"] for r in rows(p, "SELECT _id, score FROM docs")} == {"a": 4, "b": 1}
