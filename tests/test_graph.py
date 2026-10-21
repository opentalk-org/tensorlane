"""Op shapes, classes, batching, async, secrets and @fg.graph (design 3.1, 3.2, 3.6)."""

import asyncio
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import progress, rows

INITS = []


class Scale:
    def __init__(self, factor: int):
        INITS.append(factor)
        self.factor = factor

    def __call__(self, x: int) -> int:
        return x * self.factor


def test_class_loads_once_per_process(p):
    INITS.clear()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["y"] = fg.op(Scale, init={"factor": 3})(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [0, 3, 6, 9, 12]
    assert INITS == [3]


def test_init_enters_the_key():
    a = fg.op(Scale, init={"factor": 2}, name="s2")
    b = fg.op(Scale, init={"factor": 3}, name="s3")
    assert a._op_key != b._op_key
    with pytest.raises(ValueError, match="distinct name"):
        fg.op(Scale, init={"factor": 4}, name="s2")


BATCHES = []


def batched(x: list[int]) -> list[int]:
    BATCHES.append(len(x))
    return [v + 100 for v in x]


def test_batch_receives_lists(p):
    BATCHES.clear()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(batched, batch=fg.Batch(max_items=4))(t.x)
    p.run(t.y).wait()
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [i + 100 for i in range(10)]
    assert sorted(BATCHES) == [2, 4, 4]


def costed(x: list[int]) -> list[int]:
    BATCHES.append(sorted(x))
    return x


def test_batch_cost_packs_by_max_cost(p):
    BATCHES.clear()
    t = p.table("t", [{"id": str(i), "x": c} for i, c in enumerate([5, 1, 9, 2, 3])])
    t["y"] = fg.op(costed, batch=fg.Batch(max_items=10, max_cost=6, cost="x"))(t.x)
    p.run(t.y).wait()
    assert sorted(BATCHES) == [[1, 2, 3], [5], [9]], "sorted by cost; a row too big alone runs alone"


def test_batch_options_do_not_change_keys():
    a = fg.op(batched, batch=fg.Batch(max_items=4), name="b1")
    b = fg.op(batched, batch=fg.Batch(max_items=64), name="b2")
    c = fg.op(batched, retries=9, timeout=3, name="b3")
    assert a._op_key == b._op_key == c._op_key


async def fetch(x: int) -> int:
    await asyncio.sleep(0.01)
    return -x


def test_async_with_concurrency(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(20)])
    t["y"] = fg.op(fetch, concurrency=8)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert sorted(r["y"] for r in rows(p, "SELECT y FROM t")) == sorted(-i for i in range(20))


def uses_secret(x: int, token: str) -> str:
    return f"{x}:{len(token)}"


def test_secrets_resolve_on_the_worker_and_are_never_stored(p, monkeypatch):
    monkeypatch.setenv("FG_TEST_TOKEN", "s3cr3t-value")
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(uses_secret)(t.x, token=fg.secret("FG_TEST_TOKEN"))
    j = p.run(t.y).wait()
    assert rows(p, "SELECT y FROM t") == [{"y": "1:12"}]
    dumped = (
        str(rows(p, "SELECT * FROM fg.ops"))
        + str(rows(p, "SELECT * FROM fg.jobs"))
        + str(rows(p, "SELECT * FROM fg.calls"))
    )
    assert "s3cr3t" not in dumped
    monkeypatch.setenv("FG_TEST_TOKEN", "another")
    j2 = p.run(t.y).wait()
    assert progress(j2)["uses_secret"]["cached"] == 1, "only the secret's name is hashed"
    assert j.status == "succeeded"


def words(text: str) -> int:
    return len(text.split())


def split(text: str) -> Iterator[dict]:
    for i, s in enumerate(text.split(".")):
        if s.strip():
            yield {"id": i, "text": s.strip()}


def test_graph_runs_every_inner_node(p):
    count = fg.op(words)
    splitter = fg.op(split, key=None)

    @fg.graph
    def prepare(docs):
        parts = p.table("parts", splitter(docs.text))
        parts["n"] = count(parts.text)
        return parts

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}])
    parts = prepare(docs)
    j = p.run(parts).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT text, n FROM parts ORDER BY _pos") == [
        {"text": "One two", "n": 2},
        {"text": "Three", "n": 1},
    ]


def test_unnamed_columns_compute_when_consumed(p):
    t = p.table("t", [{"id": "a", "x": 2}])
    hidden = fg.op(lambda x: x * 10, name="times10")(t.x)
    t["y"] = fg.op(lambda v: v + 1, name="plus1")(hidden)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT * FROM t") == [{"_id": "a", "id": "a", "x": 2, "y": 21}]
    j2 = p.run(t.y).wait()
    assert progress(j2)["plus1"]["cached"] == 1


def total(xs: Iterable[int]) -> int:
    return sum(xs)


def test_unimplemented_shapes_fail_loudly(p):
    t = p.table("t", [{"id": "a", "x": 2}])
    with pytest.raises(NotImplementedError):
        fg.op(total)(t)
    with pytest.raises(NotImplementedError):
        p.run(t, follow=True)
    with pytest.raises(NotImplementedError):
        fg.project("x", cluster="fg://localhost:1")


def test_columns_from_two_tables_are_an_error(p):
    a = p.table("a", [{"id": "1", "x": 1}])
    b = p.table("b", [{"id": "1", "x": 1}])
    with pytest.raises(ValueError, match="one table"):
        fg.op(lambda x, y: x + y, name="add")(a.x, b.x)


def test_run_takes_refs_not_ops(p):
    op = fg.op(words)
    with pytest.raises(TypeError, match="not the op"):
        p.run(op)


def test_workers_name_known_ops(p):
    t = p.table("t", [{"id": "a", "text": "x y"}])
    count = fg.op(words)
    t["n"] = count(t.text)
    p.worker("gpu", ops=[count], gpu=1)
    p.worker("bad", ops=["no_such_op"])
    with pytest.raises(ValueError, match="unknown op"):
        p.run(t.n)
