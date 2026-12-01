import functools
import json
import threading
import types
import weakref
from collections.abc import Iterable, Iterator

import pyarrow as pa
import pytest
from conftest import ROOT

import fieldgraph as fg
from fieldgraph import bind, codec, ir


def row(x, k=1):
    return x


def gen(x):
    yield x


def gen2(x):
    yield x + 1


def red(xs: Iterator[int]):
    return 1


def sgen(xs: Iterable[int]):
    yield 1


def rs(x, xs: Iterator[int]):
    return x


def rsgen(x, xs):
    yield x


def star(*xs):
    return 1


def call(a, b, c, k=1, **kw):
    return a


async def aio(x):
    return x


class Model:
    def __init__(self, w, state: dict | None = None):
        self.w = w

    def __call__(self, x):
        return x


@pytest.fixture
def p():
    p = fg.Project("p", None)
    p._conn._rt = types.SimpleNamespace(check=lambda *a: None)  # a definition is checked at once
    return p


def test_shape_follows_callable_and_bindings(p):
    t, u = fg.Table(p._conn, name="t", editable=True), fg.Table(p._conn, name="u", editable=True)
    cases = [
        (fg.op(row)(t.x), fg.Column, "row"),
        (fg.op(gen)(t.x), fg.Table, "expand"),
        (fg.op(red)(u), fg.Value, "reduce"),
        (fg.op(sgen)(u.y), fg.Table, "stream"),
        (fg.op(rs)(t.x, u), fg.Column, "row_stream"),
        (fg.op(rsgen, stream=["xs"])(t.x, u), fg.Table, "expand_stream"),
        (fg.op(row)(3, k=fg.op(red)(u)), fg.Value, "value"),
        (fg.op(gen)(3), fg.Table, "source"),
        (fg.op(row)([t.x, {"k": t.y}]), fg.Column, "row"),
    ]
    for ref, kind, shape in cases:
        assert type(ref) is kind and ref._node.shape == shape, shape
    sources = [ir.source(fg.op(f, name="g")(c))[0] for f, c in ((gen, t.x), (gen2, t.x), (gen, t.y))]
    assert sources[0] == sources[1] != sources[2], "an unnamed source is named by its call site, not code"


OPTIONS = [
    (row, {"init": {"w": 1}}, ValueError),
    (gen, {"batch": fg.Batch()}, ValueError),
    (red, {"batch": fg.Batch()}, ValueError),
    (row, {"batch": 32}, TypeError),
    (row, {"by": "x"}, ValueError),
    (row, {"key": "name"}, ValueError),
    (red, {"stream": "xs"}, TypeError),
    (row, {"stream": ["no"]}, ValueError),
    (row, {"concurrency": 2}, ValueError),
    (aio, {"concurrency": 0}, ValueError),
    (row, {"retries": 0}, ValueError),
    (row, {"timeout": 0}, ValueError),
    (gen, {"resume": "nope"}, ValueError),
    (gen, {"resume": "x"}, ValueError),
    (star, {}, TypeError),
    (3, {}, TypeError),
    (row, {"profile": "tpu"}, ValueError),
]


@pytest.mark.parametrize(("fn", "options", "error"), OPTIONS)
def test_op_option_validation(fn, options, error):
    with pytest.raises(error):
        fg.op(fn, **options)


def test_reference_rules(p):
    t, u = fg.Table(p._conn, name="t", editable=True), fg.Table(p._conn, name="u", editable=True)
    assert (t.x._name, t["x"]._name, t.x.a.b._fields) == ("x", "x", ("a", "b"))
    v = fg.op(red)(t)
    assert v.field._fields == ("field",) and bool(t) is True
    for bad in (lambda: t.__nope__, lambda: t.x.__nope__, lambda: v.__nope__):
        pytest.raises(AttributeError, bad)
    for ref in (t.x, v):
        pytest.raises(TypeError, bool, ref)
        pytest.raises(AttributeError, setattr, ref, "a", 1)
    pytest.raises(AttributeError, setattr, t, "a", 1)
    col = fg.op(row)(t.x)
    t["y"] = col
    assert t.y._node is col._node
    for name, value in [
        ("z", t.x.a),
        ("z", t.x),
        ("z", fg.op(row)(u.x)),
        ("_z", fg.op(row)(t.x)),
        ("z", col),
    ]:
        pytest.raises(ValueError, t.__setitem__, name, value)


def test_binding_rules(p, native):
    t, u = fg.Table(p._conn, name="t", editable=True), fg.Table(p._conn, name="u", editable=True)
    pytest.raises(ValueError, fg.op(row), t.x, u.x).match("one table")
    for bad in ([t], {"a": fg.op(red)(t)}):
        pytest.raises(TypeError, fg.op(row), bad).match("'x'")
    pytest.raises(TypeError, fg.op(row), t.x, k=threading.Lock()).match("lock")
    pytest.raises(native.PlanningError, fg.op(row), t.x, k=lambda v: v).match("'k'")
    kw = fg.op(lambda x, **kw: x, name="kw")
    assert {k: c._name for k, c in kw(t.x, y=t.y)._node.args.items()} == {"x": "x", "y": "y"}, (
        "**kwargs bind as named"
    )
    pytest.raises(TypeError, fg.op(row), {1: t.x}).match("str keys")
    assert kw(t.x, w=t.y, k=3)._node.constants == kw(t.x, k=3, w=t.y)._node.constants, "**kwargs in any order"


def test_graph_ir_matches_golden_shared_with_rust(p, monkeypatch):
    monkeypatch.setattr(bind.Op, "key", lambda self, lock, ranks=1: bytes([len(self.name)]) * 16)
    monkeypatch.setattr(bind.Op, "entry", property(lambda self: f"m:{self.name}"))
    t = fg.Table(p._conn, name="t", editable=True)
    p._conn._rt = types.SimpleNamespace(check=lambda *a: None, define_writer=lambda *a: None)
    total = fg.op(red, name="total")(t)
    t["y"] = fg.op(call, name="call")(t.x.a, [t["é"], 2], {"k": t.z}, k=5, w=total.n)
    t["u"] = fg.op(row, name="double")(fg.op(row, name="inc")(t.x, k=2))
    t["r"] = fg.op(row, name="r")(t.x, k=fg.op(gen, name="src")(3).result)  # Rows, Result
    m = p.table("m", fg.op(gen, name="kids", key=None)(t.x).of(dict))  # Rows over t, .of view, writer
    c = p.table(
        "c",
        fg.op(row, name="c", batch=fg.Batch(max_cost=2, cost=row), timeout=1.5, profile="gpu")(
            t.x, k=fg.secret("HF")
        ),
    )
    s = fg.op(sgen, name="s", by="y")(m)  # Stream, by=
    got = ir.graph_ir([p.view("v", "SELECT _id, y FROM t"), t, m, c, s], None)
    assert got == (ROOT / "crates/fg-logic/src/tests/testdata/ir.json").read_bytes().rstrip()
    k = pa.ipc.open_stream(bytes.fromhex(t.y._node.params["k"].value)).read_next_batch()  # K11
    assert codec.decode(k) == [{"k": 5}], "the worker reads a constant from its IPC bytes"


def test_entry_point_validation(p):
    t, op, cls = fg.Table(p._conn, name="t", editable=True), fg.op(row), fg.op(Model, init={"w": 1})
    assert (op.name, fg.op(row, name=None).name, fg.op(row, name="r").name) == ("row", "row", "r")
    cases = {
        TypeError: [
            lambda: fg.project(1),
            lambda: fg.op(row, name=3),
            lambda: p.table("a", fg.op(red)(t)),
            lambda: p.run(3),
            lambda: p.table("a", index="xy"),
            lambda: p.table("a", disk_cache="yes"),
            lambda: p.run(t, limit=1.5),
            lambda: p.run(t, refresh={op: t}),
            lambda: p.worker("w", ops=[3]),
            lambda: fg.Batch(max_items=1.5),
            lambda: fg.Batch(cost=3),
            lambda: fg.secret(1),
            lambda: fg.op(row, retries=True),
            lambda: fg.op(row, retries=2.0),
            lambda: fg.op(row, concurrency=True),
            lambda: fg.op(row, timeout="1"),
            lambda: p.actor("a", op),
        ],
        ValueError: [
            lambda: fg.op(row, name=""),
            lambda: fg.project(""),
            lambda: fg.project("a/b"),
            lambda: fg.project(".."),
            lambda: fg.project("."),
            lambda: fg.project("a\\b"),
            lambda: p.table(""),
            lambda: p.table("a.b"),
            lambda: p.run(),
            lambda: p.table("_a"),
            lambda: p.table("a", store=False),
            lambda: p.table("a", store=""),
            lambda: p.view("v", ""),
            lambda: p.table("a", index=["x", "x"]),
            lambda: p.table("a", index=[""]),
            lambda: p.table("a", doc=" "),
            lambda: p.view("v", "SELECT now() AS _id"),
            lambda: p.view("v", "SELECT 1", store=False, index=["a"]),
            lambda: p.view("v", "SELECT 1", store=False, disk_cache=True),
            lambda: p.run(t, limit=0),
            lambda: p.run(t, refresh=[op], keep=[op]),
            lambda: p.worker("w", ops=[op], count=0),
            lambda: p.worker("w", ops=[op], cpu=-1),
            lambda: p.worker("w", ops=[op], gpu=-1),
            lambda: p.worker("w", ops=[op], env="docker://img:latest"),
            lambda: fg.Batch(max_items=0),
            lambda: fg.Batch(max_cost=1.0),
            lambda: fg.Batch(max_wait_ms=-1),
            lambda: fg.Batch(max_cost=0, cost="c"),
            lambda: fg.secret(""),
            lambda: fg.op(row, timeout=float("nan")),
            lambda: fg.op(row, timeout=float("inf")),
            lambda: t.__setitem__("", op(t.x)),
            lambda: t.__setitem__("x", op(t.x)),
            lambda: t.__setitem__("x", op(fg.op(row, name="inner")(t.x))),
            lambda: p.actor("a", cls, idle="5x"),
            lambda: p.actor("a", cls, idle="-1m"),
            lambda: p.actor("a", cls, idle=""),
        ],
    }
    for error, calls in cases.items():
        for call in calls:
            pytest.raises(error, call)
    assert p.worker("w", ops=[op, "row"], hosts="h1") is None and p.actor("a", cls, idle=None)


def add_k(x, k):
    return x + k


add_two = functools.partial(add_k, k=2)


def test_a_partial_op_is_named_by_its_function_and_ships():
    held, inline = fg.op(add_two), fg.op(functools.partial(add_k, k=3))
    assert (held.name, inline.name) == ("add_k", "add_k")
    # a worker's bundled script blanks the call that made `add_two`, so the entry also carries it pickled
    assert [bind.load(o.entry).fn(1) for o in (held, inline)] == [3, 4]
    assert "pickle=" in held.entry and held.entry.startswith(f"{__name__}:add_two?")


def learner(samples: Iterator[dict]) -> Iterator[dict]:
    yield from samples


def test_a_feedback_loop_defined_twice_builds_one_graph(p, monkeypatch):
    monkeypatch.setattr(bind.Op, "key", lambda self, lock, ranks=1: bytes(16))
    p._conn._rt = types.SimpleNamespace(
        check=lambda *a: None, define_writer=lambda *a: None, declare=lambda *a: None
    )
    for _ in range(2):  # a script run again in one session: `p.table("o")` already has its writer
        p.table("o_p", fg.op(learner, name="o_l")(p.table("o")))
        out = p.table("o", fg.op(learner, name="o")(p.table("o_p")))
    got = ir.graph_ir([out], None).decode()
    assert got.count('{"Writer":{"table"') == 2, got  # o and o_p, each once


def test_a_loop_listed_by_any_member_includes_every_writer(p, monkeypatch):
    monkeypatch.setattr(bind.Op, "key", lambda self, lock, ranks=1: bytes(16))
    p._conn._rt = types.SimpleNamespace(
        check=lambda *a: None, define_writer=lambda *a: None, declare=lambda *a: None
    )
    samples = p.table("samples")  # the trainer reads this object, given its writer only later
    policy = p.table("policy", fg.op(learner, name="trainer")(samples))
    p.table("samples", fg.op(learner, name="actor")(policy))
    got = ir.graph_ir([policy], None).decode()
    assert got.count('{"Writer":{"table"') == 2, got  # listing policy reaches samples' writer


def test_a_view_read_by_an_op_enters_the_graph_with_its_sql(p, monkeypatch):
    monkeypatch.setattr(bind.Op, "key", lambda self, lock, ranks=1: bytes(16))
    p._conn._rt = types.SimpleNamespace(
        check=lambda *a: None, define_writer=lambda *a: None, declare=lambda *a: None
    )
    recent = p.view("recent", "SELECT * FROM samples")  # unrun: the reader's job defines it
    got = ir.graph_ir([p.table("o", fg.op(learner, name="o")(recent))], None).decode()
    assert '{"View":{"sql":"SELECT * FROM samples"' in got, got


def test_a_value_argument_brings_its_value_into_the_graph(p):
    t = fg.Table(p._conn, name="t", editable=True)
    total = fg.op(red, name="total")(t.x)
    t["y"] = fg.op(row)(t.x, k=total)
    nodes = [n[0] for n in json.loads(ir.graph_ir([t.y], None))["nodes"]]
    assert {"Value": "total"} in nodes, "a consumer in the same job waits for it"


def test_a_kept_query_result_does_not_keep_its_project_open():
    p = fg.Project("p", None)
    closed = weakref.finalize(p, lambda: None)
    result = p.sql("SELECT 1")
    del p
    assert not closed.alive, "the project closes (its workers exit) though its result is kept"
    assert result._query == "SELECT 1"
