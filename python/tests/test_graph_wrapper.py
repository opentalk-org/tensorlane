import pytest

import fieldgraph as fg


def double(x):
    return x * 2


@pytest.fixture
def p():
    p, p.calls = fg.Project("p", None), []
    p._rt = type("Rt", (), {"__getattr__": lambda self, name: lambda *a: p.calls.append((name, *a))})()
    return p


def test_graph_rejects_input_mutation(p):
    t = fg.Table(p, name="t", editable=True)
    t["y"] = fg.op(double)(t.x)
    before = dict(t._columns)
    mutations = [
        lambda table: table.__setitem__("z", fg.op(double)(table.x)),
        lambda table: table.__setitem__("y", fg.op(double, name="other")(table.x)),
        lambda table: table.__delitem__("y"),
        lambda table: table.rename("y", "w"),
    ]
    for mutate in mutations:
        with pytest.raises(ValueError, match="input"):
            fg.graph(mutate)(t)
        assert t._columns == before and p.calls == []

    @fg.graph
    def raises_later(table):
        try:
            table["z"] = fg.op(double)(table.x)
        except ValueError:
            pass
        raise KeyError("later")

    with pytest.raises(KeyError):
        raises_later(t)
    assert t._columns == before, "unchanged even when the wiring function raises later"
    t["z"] = fg.op(double)(t.x)
    assert "z" in t._columns, "the table is writable again after the graph"


def test_graph_returns_the_wiring_result(p):
    @fg.graph
    def wiring(table, k=2):
        inner = p.table("inner")
        inner["y"] = fg.op(double)(inner.x)
        return {"y": fg.op(double)(table.x), "inner": inner}, (k,)

    (out, rest) = wiring(fg.Table(p, name="t", editable=True), k=3)
    assert rest == (3,) and isinstance(out["y"], fg.Column) and "y" in out["inner"]._columns
    assert wiring._fg_graph and wiring.__name__ == "wiring"
