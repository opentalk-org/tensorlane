import dataclasses
from collections.abc import Iterator

import pytest

import fieldgraph as fg

RUNNING: list = []


def double(x: int) -> int:
    return x * 2


def plus_one(x: int) -> int:
    return x + 1


def negate(x: int) -> int:
    return -x


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


@dataclasses.dataclass
class Weights:
    w: float


def train(xs: Iterator[int]):
    w = 0.0
    for i, x in enumerate(xs):
        w += x
        yield Metric(i, 1.0 / (1 + w))
    yield Weights(w)
    return w


def rows(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def calls(p, op: str) -> int:
    """Rows `op` computed: a call can carry several rows (system-tables.md fg.calls `rows_in`)."""
    q = "SELECT coalesce(sum(rows_in), 0) AS n FROM fg.calls WHERE op = ? AND status = 'succeeded'"
    return p.sql(q, [op]).to_pylist()[0]["n"]


@fg.graph
def inner(t):
    out = p_of(t).table("inner_out", t)
    out["y"] = fg.op(plus_one)(out.x)
    return out


@pytest.fixture(autouse=True)
def _running(p):
    RUNNING[:] = [p]


def p_of(t: fg.Table):
    """The project the graphs here make their tables on: the running test's (a table holds no Project)."""
    return RUNNING[0]


@fg.graph
def branches(t):
    left, right = p_of(t).table("left", t), p_of(t).table("right", t)
    left["a"] = fg.op(double)(left.x)
    right["b"] = fg.op(negate)(right.x)
    return {"left": left, "right": right, "nested": inner(t)}, (left.a,)


def test_graph_output_runs_only_the_inner_steps_it_reads(p):
    t = p.table("t", rows(5))
    out, (a,) = branches(t)
    assert p.run(a).wait(10).status == "succeeded"
    assert p.get(a) == [2 * i for i in range(5)]
    assert (calls(p, "double"), calls(p, "negate"), calls(p, "plus_one")) == (5, 0, 0), "one branch only"
    assert p.run(out["nested"].y).wait(10).status == "succeeded"
    assert p.get(out["nested"].y) == [i + 1 for i in range(5)]
    assert (calls(p, "negate"), calls(p, "plus_one")) == (0, 5), "the nested graph's chain only"


def test_graph_returns_dicts_and_tuples_and_is_one_box(p):
    t = p.table("t", rows(3))
    out, (a,) = branches(t)
    assert isinstance(out, dict) and isinstance(out["right"], fg.Table) and isinstance(a, fg.Column)
    assert p.run(out["left"], out["right"]).wait(10).status == "succeeded"
    assert p.get(out["right"].b) == [0, -1, -2]

    @fg.graph
    def changed(t):  # the same graph with one inner step changed
        left, right = p_of(t).table("left", t), p_of(t).table("right", t)
        left["a"] = fg.op(double)(left.x)
        right["b"] = fg.op(plus_one, name="negate")(right.x)
        return left, right

    left, right = changed(t)
    assert p.run(left, right).wait(10).status == "succeeded"
    assert p.get(right.b) == [1, 2, 3] and calls(p, "double") == 3, "only the changed step recomputes"
    ops = p.sql("SELECT name FROM fg.ops WHERE current ORDER BY name").to_pylist()
    assert {"double", "negate"} <= {r["name"] for r in ops}


def test_op_in_a_graph_and_as_a_column_runs_once_per_row(p):
    t = p.table("t", rows(4))
    doubled = fg.op(double)

    @fg.graph
    def wiring(t):
        out = p_of(t).table("wired", t)
        out["y"] = doubled(out.x)
        return out

    wired = wiring(t)
    t["y"] = doubled(t.x)
    assert p.run(t.y, wired).wait(10).status == "succeeded"
    assert p.get(t.y) == p.get(wired.y) == [0, 2, 4, 6]
    assert calls(p, "double") == 4, "one cell per row across both uses"


def test_trainer_in_a_graph_fills_its_named_yields_when_its_result_is_listed(p):
    t = p.table("t", rows(4))

    @fg.graph
    def trainer(t):
        steps = fg.op(train)(t.x)
        p.table("metrics", steps.of(Metric))
        p.table("weights", steps.of(Weights))
        return steps.result

    final = trainer(t)
    assert p.run(final).wait(10).status == "succeeded"
    assert p.get(final) == 6.0
    metrics = p.sql("SELECT step, loss FROM metrics ORDER BY _pos").to_pylist()
    assert [m["step"] for m in metrics] == [0, 1, 2, 3] and metrics[-1]["loss"] == 1 / 7
    assert p.sql("SELECT w FROM weights").to_pylist() == [{"w": 6.0}]
