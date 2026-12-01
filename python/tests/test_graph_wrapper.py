import json

import pytest

import fieldgraph as fg
from fieldgraph import ir


def double(x):
    return x * 2


@pytest.fixture
def p():
    p, p.calls = fg.Project("p", None), []
    p._conn._rt = type("Rt", (), {"__getattr__": lambda self, name: lambda *a: p.calls.append((name, *a))})()
    return p


def test_graph_rejects_input_mutation(p):
    t = fg.Table(p._conn, name="t", editable=True)
    t["y"] = fg.op(double)(t.x)
    before, calls = dict(t._columns), list(p.calls)  # defining y checks it at once
    mutations = [
        lambda table: table.__setitem__("z", fg.op(double)(table.x)),
        lambda table: table.rename("y", "w"),
        lambda table: table.__setitem__("y", fg.op(double, name="other")(table.x)),
        lambda table: table.__delitem__("y"),
    ]
    for mutate in mutations:
        with pytest.raises(ValueError, match="input"):
            fg.graph(mutate)(t)
        assert t._columns == before and p.calls == calls

    @fg.graph
    def raises_later(table):
        with pytest.raises(ValueError):
            table["z"] = fg.op(double)(table.x)
        raise KeyError("later")

    with pytest.raises(KeyError):
        raises_later(t)
    assert t._columns == before, "unchanged even when the wiring function raises later"
    t["z"] = fg.op(double)(t.x)  # the table is writable again after the graph


def test_graph_returns_the_wiring_result(p):
    @fg.graph
    def wiring(table, k=2):
        inner = p.table("inner")
        inner["y"] = fg.op(double)(inner.x)
        inner["z"] = fg.op(double, name="z")(inner.y)
        return {"y": fg.op(double)(table.x), "inner": inner}, (k,)

    (out, rest) = wiring(fg.Table(p._conn, name="t", editable=True), k=3)
    assert (
        rest == (3,) and isinstance(out["y"], fg.Column) and wiring._fg_graph and wiring.__name__ == "wiring"
    )
    g, col = (
        json.loads(ir.graph_ir([out["inner"].z], None)),
        lambda c: {"Column": {"table": "inner", "column": c}},
    )
    assert g["groups"] == [[f"{wiring.__qualname__}#1", [col("y"), col("z")]]], "every node it defined"
    assert [n for n, _ in g["nodes"]] == [col("y"), col("z")], "a member enters with the group"
    assert "groups" not in json.loads(ir.graph_ir([fg.Table(p._conn, name="u")], None)), "omitted when empty"
    again = wiring(fg.Table(p._conn, name="t", editable=True))[0]["inner"].z  # each call is its own group
    assert json.loads(ir.graph_ir([again], None))["groups"][0][0] == f"{wiring.__qualname__}#2"
