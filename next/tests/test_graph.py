"""Op shapes, classes, batching, async, secrets and @fg.graph (design 3.1, 3.2, 3.6)."""

import asyncio
import json
import os
import pathlib
import secrets
import subprocess
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import FG, git_package, progress, rows, wait_for

INITS = []


class Scale:
    def __init__(self, factor: int):
        INITS.append(factor)
        self.factor = factor

    def __call__(self, x: int) -> int:
        return x * self.factor


@pytest.mark.in_process("counts __init__ calls in this process")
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


@pytest.mark.in_process("records batches in this process")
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


@pytest.mark.in_process("records batches in this process")
def test_batch_cost_packs_by_max_cost(p):
    BATCHES.clear()
    t = p.table("t", [{"id": str(i), "x": c} for i, c in enumerate([5, 1, 9, 2, 3])])
    t["y"] = fg.op(costed, batch=fg.Batch(max_items=10, max_cost=6, cost="x"))(t.x)
    p.run(t.y).wait()
    assert sorted(BATCHES) == [[1, 2, 3], [5], [9]], "sorted by cost; a row too big alone runs alone"


def labels(x: list[str]) -> list[str]:
    return x


def test_batch_cost_naming_a_parameter_of_other_values_fails_at_definition():
    with pytest.raises(
        TypeError, match=r"op 'labels': Batch\(cost='x'\) names a parameter whose values are str"
    ):
        fg.op(labels, batch=fg.Batch(max_items=4, cost="x"))


@pytest.mark.parametrize("cost", ["nope", "label"])
def test_batch_cost_naming_no_numeric_column_fails_before_any_op_runs(p, cost):
    t = p.table("t", [{"id": str(i), "x": i, "label": "l"} for i in range(3)])
    t["y"] = fg.op(lambda x: x + 1, name="inc")(t.x)
    t["z"] = fg.op(costed, batch=fg.Batch(max_items=4, max_cost=6, cost=cost))(t.x)
    j = p.run(t.y, t.z).wait()
    assert j.status == "failed", j._error
    want = {
        "nope": 'op costed: Batch(cost="nope") names no argument or column of table "t" (arguments: x; columns: id, x, label',
        "label": 'op costed: Batch(cost="label") names a column of type Utf8, not a number',
    }[cost]
    assert want in j._error, j._error
    assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE op = 'inc'") == [{"n": 0}]


def test_batch_cost_naming_a_column_none_so_far_runs(p):
    t = p.table("t", [{"id": str(i), "x": i, "w": None} for i in range(3)])
    t["z"] = fg.op(costed, batch=fg.Batch(max_items=4, max_cost=6, cost="w"))(t.x)
    j = p.run(t.z).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT z FROM t ORDER BY _pos") == [{"z": i} for i in range(3)]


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


@pytest.mark.in_process("sets the secret in this process's environment")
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
    assert rows(p, "SELECT args FROM fg.ops WHERE name = 'uses_secret'") == [
        {"args": "[\"token=secret('FG_TEST_TOKEN')\"]"}
    ]
    assert rows(p, "SELECT DISTINCT args['token'] AS token FROM fg.calls WHERE op = 'uses_secret'") == [
        {"token": "secret('FG_TEST_TOKEN')"}
    ]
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


def test_a_graph_output_runs_the_inner_steps_it_reads(p):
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
    assert set(progress(j)) == {"split", "words"}, "a table target runs its columns"
    assert rows(p, "SELECT text, n FROM parts ORDER BY _pos") == [
        {"text": "One two", "n": 2},
        {"text": "Three", "n": 1},
    ]


def test_a_returned_table_of_a_graph_runs_its_columns(p):
    @fg.graph
    def stage(src):
        v = p.view("v", f"SELECT _id, x FROM {src.name}")
        v["d"] = fg.op(times_ten)(v.x)
        w = p.view("w", f"SELECT _id, x FROM {v.name} WHERE x > 1")
        w["t"] = fg.op(plus_one)(w.x)
        return v

    src = p.table("src", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    v = stage(src)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"v", "times_ten"}, "w is not part of v"
    assert rows(p, "SELECT _id, d FROM v ORDER BY _id") == [{"_id": "a", "d": 10}, {"_id": "b", "d": 20}]


def plus_one(x: int) -> int:
    return x + 1


def times_ten(x: int) -> int:
    return x * 10


def letters(text: str) -> Iterator[dict]:
    for i, c in enumerate(text.replace(" ", "")):
        yield {"id": i, "c": c}


def test_listing_one_branch_of_a_graph_runs_only_that_branch(p):
    @fg.graph
    def branches(x):
        return fg.op(plus_one)(x), fg.op(times_ten)(x)

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["l"], t["r"] = branches(t.x)
    j = p.run(t.l).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"plus_one"}
    assert rows(p, "SELECT l, r FROM t ORDER BY _pos") == [{"l": i + 1, "r": None} for i in range(3)]


def test_a_graph_output_runs_its_chain_and_not_the_side_tables(p):
    @fg.graph
    def chain(docs):
        parts = p.table("parts", fg.op(split, key=None)(docs.text))
        parts["n"] = fg.op(words)(parts.text)
        parts["n10"] = fg.op(times_ten)(parts.n)
        side = p.table("side", fg.op(letters, key=None)(parts.text))
        return parts.n10, side

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}])
    n10, side = chain(docs)
    j = p.run(n10).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"split", "words", "times_ten"}
    assert rows(p, "SELECT n10 FROM parts ORDER BY _pos") == [{"n10": 20}, {"n10": 10}]
    assert rows(p, "SELECT count(*) AS n FROM side") == [{"n": 0}]
    j = p.run(side).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"split", "letters"}
    assert progress(j)["split"]["cached"] == 1
    assert rows(p, "SELECT count(*) AS n FROM side") == [{"n": 11}]


def test_columns_a_graph_adds_to_the_rows_it_returns_are_the_named_tables(p):
    # Story S1: `p.table("common", speech(...))` where the graph adds columns to its rows.
    @fg.graph
    def chain(docs):
        parts = fg.op(split, key=None)(docs.text)
        parts["n"] = fg.op(words)(parts.text)
        parts["n10"] = fg.op(times_ten)(parts.n)
        return parts

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}])
    common = p.table("common", chain(docs))
    j = p.run(common).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"split", "words", "times_ten"}
    assert rows(p, "SELECT text, n, n10 FROM common ORDER BY _pos") == [
        {"text": "One two", "n": 2, "n10": 20},
        {"text": "Three", "n": 1, "n10": 10},
    ]
    j = p.run(common).wait()
    assert j.status == "succeeded", j._error
    assert all(v["done"] == 0 for v in progress(j).values()), progress(j)


def test_listing_one_nested_graph_output_runs_only_that_inner_graph(p):
    @fg.graph
    def x_stage(x):
        return fg.op(times_ten)(fg.op(plus_one)(x))

    @fg.graph
    def y_stage(y):
        return fg.op(words)(y)

    @fg.graph
    def outer(t):
        return x_stage(t.x), y_stage(t.y)

    t = p.table("t", [{"id": "a", "x": 1, "y": "one two"}])
    t["xs"], t["ys"] = outer(t)
    j = p.run(t.xs).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"plus_one", "times_ten"}
    assert rows(p, "SELECT xs, ys FROM t") == [{"xs": 20, "ys": None}]
    j = p.run(t.ys).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"words"}
    assert rows(p, "SELECT xs, ys FROM t") == [{"xs": 20, "ys": 2}]


def test_a_graph_output_recomputes_the_inner_steps_whose_inputs_changed(p):
    @fg.graph
    def scored():
        labels = p.table("labels", [{"id": "a", "x": 1, "text": "a"}, {"id": "b", "x": 2, "text": "b"}])
        labels["l"] = fg.op(plus_one)(labels.x)
        labels["l10"] = fg.op(times_ten)(labels.l)
        labels["side"] = fg.op(words)(labels.text)
        return labels.l10, labels

    l10, labels = scored()
    assert p.run(l10).wait().status == "succeeded"
    labels.update("b", x=5)
    labels.append([{"id": "c", "x": 7, "text": "c"}])
    j = p.run(l10).wait()
    assert j.status == "succeeded", j._error
    prog = progress(j)
    assert set(prog) == {"plus_one", "times_ten"}, "the side step is not read"
    assert (prog["plus_one"]["done"], prog["plus_one"]["cached"]) == (2, 1), (
        "the stored inner column recomputes the changed rows, not its job-start version"
    )
    assert rows(p, "SELECT _id, l10, side FROM labels ORDER BY _id") == [
        {"_id": "a", "l10": 20, "side": None},
        {"_id": "b", "l10": 60, "side": None},
        {"_id": "c", "l10": 80, "side": None},
    ]


def test_a_trainer_inside_a_graph_fills_its_named_yields_when_its_result_is_listed(p):
    @fg.graph
    def training(t):
        run = fg.op(count_batches)(fg.op(batches_of)(t, size=2))
        p.table("batch_counts", run.of(dict))
        return run.result

    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    j = p.run(training(t)).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT n FROM batch_counts") == [{"n": 3}]


def test_unnamed_columns_compute_when_consumed(p):
    t = p.table("t", [{"id": "a", "x": 2}])
    hidden = fg.op(lambda x: x * 10, name="times10")(t.x)
    t["y"] = fg.op(lambda v: v + 1, name="plus1")(hidden)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT * FROM t") == [{"_id": "a", "id": "a", "x": 2, "y": 21}]
    j2 = p.run(t.y).wait()
    assert progress(j2)["plus1"]["cached"] == 1


def test_an_op_as_a_column_and_inside_a_graph_in_one_run(p):
    double = fg.op(lambda x: x * 2, name="double")
    plus = fg.op(lambda x: x + 1, name="plus")

    @fg.graph
    def double_plus(x: int) -> int:
        return plus(double(x))

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["d"] = double(t.x)
    t["g"] = double_plus(t.x)
    j = p.run(t.d, t.g).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT d, g FROM t ORDER BY _pos") == [
        {"d": 0, "g": 1},
        {"d": 2, "g": 3},
        {"d": 4, "g": 5},
    ]


CALLS: list[int] = []


def counted_double(x: int) -> int:
    CALLS.append(x)
    return x * 2


@pytest.mark.in_process("counts calls in this process")
def test_an_op_inside_a_graph_runs_once_per_row(p):
    CALLS.clear()
    double = fg.op(counted_double)
    plus = fg.op(lambda x: x + 1, name="plus")

    @fg.graph
    def double_plus(x: int) -> int:
        return plus(double(x))

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["g"] = double_plus(t.x)
    j = p.run(t.g).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT g FROM t ORDER BY _pos") == [{"g": 1}, {"g": 3}, {"g": 5}]
    assert sorted(CALLS) == [0, 1, 2]


@pytest.mark.in_process("counts calls in this process")
def test_an_op_as_a_column_and_inside_a_graph_runs_once_per_row(p):
    CALLS.clear()
    double = fg.op(counted_double)
    plus = fg.op(lambda x: x + 1, name="plus")

    @fg.graph
    def double_plus(x: int) -> int:
        return plus(double(x))

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["d"] = double(t.x)
    t["g"] = double_plus(t.x)
    j = p.run(t.d, t.g).wait()
    assert j.status == "succeeded", j._error
    assert sorted(CALLS) == [0, 1, 2]


@pytest.mark.in_process("counts calls in this process")
def test_an_op_inside_a_graph_over_a_table_runs_once_per_row(p):
    CALLS.clear()
    double = fg.op(counted_double)

    @fg.graph
    def doubled(docs):
        out = p.table("doubled", fg.op(split, key=None)(docs.text))
        out["d"] = double(fg.op(words)(out.text))
        return out

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}])
    out = doubled(docs)
    j = p.run(out.d).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT d FROM doubled ORDER BY _pos") == [{"d": 4}, {"d": 2}]
    assert sorted(CALLS) == [1, 2]


def test_editable_tables_inside_a_graph_that_a_continuous_job_reads_are_read_live(p):
    @fg.graph
    def labelled():
        labels = p.table("labels", [{"id": "a", "label": "good"}])
        return labels, p.view("joined", "SELECT _id, label FROM labels")

    labels, joined = labelled()
    job = p.run(joined, follow=True)
    try:
        wait_for(lambda: rows(p, "SELECT _id FROM joined"), what="the first row")
        [rec] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])
        assert {"node": "labels", "table": "labels"}.items() <= next(
            i for i in rec["inputs"] if i["table"] == "labels"
        ).items(), rec["inputs"]
        labels.append([{"id": "b", "label": "bad"}])
        wait_for(lambda: len(rows(p, "SELECT _id FROM joined")) == 2, what="the appended label")
        assert job.status == "running"
    finally:
        job.cancel()
    job.wait(30)


def test_a_cluster_nobody_serves_fails_loudly(tmp_path, monkeypatch):
    ca = tmp_path / "ca.pem"
    ca.write_text("")
    monkeypatch.setenv("FG_CA", str(ca))
    with pytest.raises(Exception, match="tls|connecting"):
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


# ── dynamic batching in the node runtime (design §7) ───────────────────────────


def by_cost(x: list[int]) -> list[int]:
    BATCHES.append(sorted(x))
    return x


@pytest.mark.in_process("records calls in this process")
def test_batch_cost_function_is_called_with_the_row(p):
    BATCHES.clear()
    t = p.table("t", [{"id": str(i), "x": c} for i, c in enumerate([5, 1, 9, 2, 3])])
    t["y"] = fg.op(by_cost, batch=fg.Batch(max_items=10, max_cost=6, cost=lambda x: x))(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert sorted(BATCHES) == [[1, 2, 3], [5], [9]]


def tagged(x: list[str]) -> list[str]:
    BATCHES.append(sorted(x))
    return x


@pytest.mark.in_process("records batches in this process")
def test_rows_of_several_tables_share_one_queue(p):
    BATCHES.clear()
    op = fg.op(tagged, batch=fg.Batch(max_items=32, max_wait_ms=2000))
    tables = [p.table(n, [{"id": str(i), "x": f"{n}{i}"} for i in range(3)]) for n in ("a", "b", "c")]
    for t in tables:
        t["y"] = op(t.x)
    j = p.run(*(t.y for t in tables)).wait()
    assert j.status == "succeeded", j._error
    assert len(BATCHES) == 1, BATCHES
    assert {v[0] for v in BATCHES[0]} == {"a", "b", "c"}


class OutOfMemoryError(RuntimeError):
    pass


def fits_five(x: list[int]) -> list[int]:
    BATCHES.append(len(x))
    if len(x) > 5:
        raise OutOfMemoryError("CUDA out of memory")
    return [v * 2 for v in x]


@pytest.mark.in_process("records batches in this process")
def test_out_of_memory_splits_the_batch_in_half(p):
    BATCHES.clear()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(32)])
    t["y"] = fg.op(fits_five, batch=fg.Batch(max_items=32), retries=1)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [i * 2 for i in range(32)]
    assert BATCHES[:3] == [32, 16, 8], "halves are retried, without spending retries"
    assert sorted(BATCHES).count(4) == 8
    assert rows(p, "SELECT count(*) AS n FROM fg.errors")[0]["n"] == 0


def alone_too_big(x: list[int]) -> list[int]:
    if 99 in x:
        raise MemoryError("out of memory")
    return x


def test_a_row_that_does_not_fit_alone_is_an_error(p):
    t = p.table("t", [{"id": str(i), "x": v} for i, v in enumerate([1, 2, 99, 4])])
    t["y"] = fg.op(alone_too_big, batch=fg.Batch(max_items=4), retries=2)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "partial", j._error
    assert rows(p, "SELECT _id, y FROM t ORDER BY _pos") == [
        {"_id": "0", "y": 1},
        {"_id": "1", "y": 2},
        {"_id": "2", "y": None},
        {"_id": "3", "y": 4},
    ]
    errs = rows(p, "SELECT _id, attempts, error_type FROM fg.errors")
    assert errs == [{"_id": "2", "attempts": 2, "error_type": "MemoryError"}]


CALLS = []


def counted(x: list[int]) -> list[int]:
    CALLS.append(len(x))
    return x


@pytest.mark.in_process("records batches in this process")
def test_batched_rows_never_go_one_by_one(p):
    CALLS.clear()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1000)])
    t["y"] = fg.op(counted, batch=fg.Batch(max_items=50))(t.x)
    p.run(t.y).wait()
    assert sum(CALLS) == 1000
    assert len(CALLS) <= 1000 // 50 + 4, CALLS


# ── async, classes with init Values ─────────────────────────────────────────────

ACTIVE = {"now": 0, "max": 0}


async def tracked(x: int) -> int:
    ACTIVE["now"] += 1
    ACTIVE["max"] = max(ACTIVE["max"], ACTIVE["now"])
    await asyncio.sleep(0.02)
    ACTIVE["now"] -= 1
    return x


@pytest.mark.in_process("counts concurrent calls in this process")
def test_async_concurrency_is_the_limit(p):
    ACTIVE.update(now=0, max=0)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(40)])
    t["y"] = fg.op(tracked, concurrency=4)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    assert ACTIVE["max"] == 4


async def async_split(text: str) -> Iterator[dict]:
    for w in text.split():
        await asyncio.sleep(0)
        yield {"w": w}


def test_async_generators_are_1_to_n(p):
    t = p.table("t", [{"id": "a", "text": "x y z"}])
    words_t = p.table("words", fg.op(async_split, key=None)(t.text))
    assert p.run(words_t).wait().status == "succeeded"
    assert [r["w"] for r in rows(p, "SELECT w FROM words ORDER BY _pos")] == ["x", "y", "z"]


def fit(factor: int) -> Iterator[dict]:
    yield {"step": 1}
    return {"factor": factor}


class Model:
    def __init__(self, model: dict):
        INITS.append(model)
        self.factor = model["factor"]

    def __call__(self, x: int) -> int:
        return x * self.factor


@pytest.mark.in_process("records __init__ arguments in this process")
def test_init_values_are_resolved_before_the_class_loads(p):
    INITS.clear()
    trained = p.table("trained", fg.op(fit)(factor=3))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    model = fg.op(Model, init={"model": trained.result}, name="model_3")
    t["y"] = model(t.x)
    j = p.run(trained, t.y).wait()
    assert j.status == "succeeded", j._error
    assert INITS == [{"factor": 3}], "the Value, not a ref, reaches __init__"
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [0, 3, 6]

    # Unlisted: the committed value is used and the trainer does not run.
    j2 = p.run(t.y).wait()
    assert progress(j2)["model_3"]["cached"] == 3

    # A retrained model (another arg) has another op key, and its cells recompute.
    retrained = p.table("trained", fg.op(fit)(factor=4))
    model4 = fg.op(Model, init={"model": retrained.result}, name="model_4")
    assert model4._op_key != model._op_key
    t["y"] = model4(t.x)
    j3 = p.run(retrained, t.y).wait()
    assert j3.status == "succeeded", j3._error
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [0, 4, 8]


def count_xs(xs: Iterable[int]) -> dict:
    return {"factor": sum(1 for _ in xs)}


def scale_by(x: int, model: dict) -> int:
    return x * model["factor"]


def test_a_column_waiting_for_a_value_computed_from_its_own_table_is_a_planning_error(p):
    # A table sends its rows to readers once their cells are computed; a cell waiting for a
    # Value computed from those rows in the same job would wait forever. Committed first,
    # the Value is read as committed.
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    counted = fg.op(count_xs)(t.x)
    t["y"] = fg.op(Model, init={"model": counted}, name="model_n")(t.x)
    t["z"] = fg.op(scale_by)(t.x, model=counted)
    for target in (t.y, t.z):
        with pytest.raises(Exception, match=r"count_xs.*computed from table \"t\""):
            p.run(counted, target)
    assert p.run(counted).wait().status == "succeeded"
    j = p.run(t.y, t.z).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT y, z FROM t ORDER BY _pos") == [{"y": 3 * i, "z": 3 * i} for i in range(3)]


def test_one_definition_in_two_projects_is_not_a_name_clash(tmp_path):
    # Op names are unique per project; the same definition in another project, with an
    # init Value from that project's data, is not a second op of that name.
    for n in (3, 4):
        p = fg.project(f"names{n}", store=str(tmp_path / str(n)))
        t = p.table("t", [{"id": str(i), "x": i} for i in range(n)])
        counted = fg.op(count_xs)(t.x)
        t["y"] = fg.op(Model, init={"model": counted}, name="model_per_project")(t.x)
        assert p.run(counted).wait().status == "succeeded"
        assert p.run(t.y).wait().status == "succeeded"
        assert rows(p, "SELECT y FROM t WHERE _id = '1'") == [{"y": n}]


# ── arguments ───────────────────────────────────────────────────────────────────


def pack(pair: list, extra: dict) -> str:
    return f"{pair[0]}-{pair[1]}-{extra['c']}-{extra['k']}"


def test_columns_inside_lists_and_dicts_are_per_row(p):
    t = p.table("t", [{"id": "a", "x": 1, "y": 2, "z": 3}, {"id": "b", "x": 4, "y": 5, "z": 6}])
    t["s"] = fg.op(pack)([t.x, t.y], {"c": t.z, "k": "const"})
    j = p.run(t.s).wait()
    assert j.status == "succeeded", j._error
    assert [r["s"] for r in rows(p, "SELECT s FROM t ORDER BY _pos")] == ["1-2-3-const", "4-5-6-const"]
    assert progress(p.run(t.s).wait())["pack"]["cached"] == 2


def with_lock(x: int, lock: object) -> int:
    return x


def test_an_unhashable_argument_fails_at_the_call(p):
    import threading

    t = p.table("t", [{"id": "a", "x": 1}])
    with pytest.raises(TypeError, match="lock"):
        fg.op(with_lock)(t.x, lock=threading.Lock())


def test_key_is_for_ops_that_yield():
    with pytest.raises(ValueError, match="key="):
        fg.op(words, key="name")


# ── store=False ─────────────────────────────────────────────────────────────────

NORMS = []


def norm(x: int) -> int:
    NORMS.append(x)
    return x * 10


@pytest.mark.in_process("counts calls in this process")
def test_store_false_runs_inside_its_readers(p):
    NORMS.clear()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    norm_op = fg.op(norm)
    n = norm_op(t.x)
    t["a"] = fg.op(lambda v: v + 1, name="plus_one")(n)
    t["b"] = fg.op(lambda v: v + 2, name="plus_two")(n)
    j = p.run(t.a, t.b).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT a, b FROM t ORDER BY _pos") == [
        {"a": 10 * i + 1, "b": 10 * i + 2} for i in range(4)
    ]
    assert sorted(NORMS) == [0, 1, 2, 3], "computed once for both readers"
    store = pathlib.Path(p._runtime.store_uri.removeprefix("file://"))
    assert not (store / "cache" / "norm.lance").exists(), "no cache entry"
    j2 = p.run(t.a, t.b).wait()
    assert progress(j2)["plus_one"]["cached"] == 4
    assert len(NORMS) == 4, "its readers hit, keyed by its cell keys: it does not run"
    t.append([{"id": "4", "x": 4}])
    j3 = p.run(t.a, t.b).wait()
    assert j3.status == "succeeded", j3._error
    assert NORMS[4:] == [4], "it runs for the rows its readers miss"
    assert rows(p, "SELECT a FROM t WHERE _id = '4'") == [{"a": 41}]
    j4 = p.run(t.a, t.b, refresh=[norm_op]).wait()
    assert j4.status == "succeeded", j4._error
    assert sorted(NORMS[5:]) == [0, 1, 2, 3, 4]
    assert progress(j4)["plus_one"]["done"] == 5, "refresh= reaches the cells computed from it"
    j5 = p.run(t.a, t.b).wait()
    assert progress(j5)["plus_one"]["cached"] == 5 and len(NORMS) == 10, "same keys: hits again"


# ── secrets ─────────────────────────────────────────────────────────────────────


def test_an_unset_secret_fails_naming_it(p, monkeypatch):
    monkeypatch.delenv("FG_NOT_SET", raising=False)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(uses_secret)(t.x, token=fg.secret("FG_NOT_SET"))
    p.run(t.y).wait()
    errs = rows(p, "SELECT error_type, message FROM fg.errors")
    assert errs and errs[0]["error_type"] == "SecretNotSet"
    assert "FG_NOT_SET" in errs[0]["message"]


def test_stored_secrets_are_sealed_everywhere(p, monkeypatch, tmp_path):
    # Not a literal: the job's code bundle holds this file.
    value = secrets.token_hex(16)
    monkeypatch.setenv("FG_SECRET_KEY_FILE", str(tmp_path / "keys" / "secret.key"))
    monkeypatch.delenv("FG_STORED", raising=False)
    p._runtime.set_secret("FG_STORED", value)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(uses_secret)(t.x, token=fg.secret("FG_STORED"))
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT y FROM t") == [{"y": f"1:{len(value)}"}]
    store = pathlib.Path(p._runtime.store_uri.removeprefix("file://"))
    for f in store.rglob("*"):
        if f.is_file():
            assert value.encode() not in f.read_bytes(), f


def test_secret_placeholders_show_only_their_name(monkeypatch):
    monkeypatch.delenv("NEVER_SET", raising=False)
    s = fg.secret("NEVER_SET")
    assert "NEVER_SET" in repr(s) and "NEVER_SET" in str(s)


# ── @fg.graph ───────────────────────────────────────────────────────────────────


def test_a_graph_never_adds_columns_to_its_inputs(p):
    count = fg.op(words)

    @fg.graph
    def tag(docs):
        docs["n"] = count(docs.text)
        return docs

    docs = p.table("docs", [{"id": "a", "text": "x y"}])
    with pytest.raises(ValueError, match="never adds columns"):
        tag(docs)
    assert "n" not in docs._columns


def test_a_graph_returns_dicts_and_tuples_and_is_one_node_in_fg_ops(p):
    count = fg.op(words)
    splitter = fg.op(split, key=None)

    @fg.graph
    def stage(docs):
        """Splits documents and counts words."""
        parts = p.table("parts", splitter(docs.text))
        parts["n"] = count(parts.text)
        return {"parts": parts}, parts.n

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}])
    out, n = stage(docs)
    assert isinstance(out["parts"], fg.Table) and isinstance(n, fg.Column)
    j = p.run(n).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT n FROM parts ORDER BY _pos") == [{"n": 2}, {"n": 1}], "every inner node ran"
    ops = rows(p, "SELECT name, op_key, doc FROM fg.ops WHERE name LIKE '%stage'")
    assert len(ops) == 1 and ops[0]["doc"] == "Splits documents and counts words."


def test_nested_graphs_compose_and_fuse(p):
    count = fg.op(words)
    splitter = fg.op(split, key=None)

    @fg.graph
    def cut(docs):
        return p.table("parts", splitter(docs.text))

    @fg.graph
    def prepare(docs):
        parts = cut(docs)
        parts["n"] = count(parts.text)
        return parts

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}, {"id": "b", "text": "Four."}])
    parts = prepare(docs)
    p.worker("fused", ops=[prepare])
    j = p.run(parts.n).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT n FROM parts ORDER BY _pos") == [{"n": 2}, {"n": 1}, {"n": 1}], (
        "every nested node ran"
    )
    names = {r["name"].rsplit(".", 1)[-1] for r in rows(p, "SELECT name FROM fg.ops")}
    assert {"cut", "prepare"} <= names, "each graph call is its own node"
    if p._cluster:
        [served] = rows(p, "SELECT ops FROM fg.workers WHERE name = 'fused' AND alive")
        assert sorted(served["ops"]) == ["split", "words"], (
            "the outer graph's worker serves the inner graph's ops"
        )
    notes = [n for b in graph(p)["boxes"] for n in b["notes"]]
    assert any("@graph prepare › cut" in n for n in notes), notes


def test_an_inner_graph_on_its_own_worker_is_not_fused_into_the_outer(p):
    count = fg.op(words)
    splitter = fg.op(split, key=None)

    @fg.graph
    def cut(docs):
        return p.table("parts", splitter(docs.text))

    @fg.graph
    def prepare(docs):
        parts = cut(docs)
        parts["n"] = count(parts.text)
        return parts

    parts = prepare(p.table("docs", [{"id": "a", "text": "One two."}]))
    p.worker("outer", ops=[prepare])
    p.worker("inner", ops=[cut])
    assert p.run(parts.n).wait().status == "succeeded"
    assert rows(p, "SELECT n FROM parts") == [{"n": 2}]
    if p._cluster:
        served = {r["name"]: r["ops"] for r in rows(p, "SELECT name, ops FROM fg.workers WHERE alive")}
        assert served["outer"] == ["words"] and served["inner"] == ["split"]


def run_prepare(p):
    count = fg.op(words)
    splitter = fg.op(split, key=None)

    @fg.graph
    def prepare(docs):
        parts = p.table("parts", splitter(docs.text))
        parts["n"] = count(parts.text)
        return parts

    docs = p.table("docs", [{"id": "a", "text": "One two. Three."}, {"id": "b", "text": "Four."}])
    parts = prepare(docs)
    return prepare, parts


def _dataset(p, table):
    import lance

    store = pathlib.Path(p._runtime.store_uri.removeprefix("file://"))
    return lance.dataset(str(store / "tables" / f"{table}.lance"))


def test_fusion_is_placement_only(tmp_path):
    results = []
    for fused in (False, True):
        p = fg.project("fusion", store=str(tmp_path / f"store{fused}"))
        prepare, parts = run_prepare(p)
        if fused:
            p.worker("fused", ops=[prepare])
        j = p.run(parts.n).wait()
        assert j.status == "succeeded", j._error
        results.append(
            (
                rows(p, "SELECT * FROM parts ORDER BY _pos"),
                rows(p, "SELECT name, op_key FROM fg.ops ORDER BY name"),
                sorted(_dataset(p, "parts").to_table(columns=["_id", "__fg_key_n"]).to_pylist(), key=str),
            )
        )
        if fused:
            served = rows(p, "SELECT ops FROM fg.workers WHERE name = 'fused'")
            assert served and "words" in served[0]["ops"] and "split" in served[0]["ops"]
    assert results[0] == results[1]


def batches_of(rows: Iterable[dict], size: int) -> Iterator[list]:
    batch = []
    for r in rows:
        batch.append(r["x"])
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def count_batches(batches: Iterable[list]) -> Iterator[dict]:
    yield {"id": "n", "n": len(list(batches))}


def test_fusing_a_stage_into_a_ddp_worker_keeps_the_results(tmp_path):
    results = []
    for fused in (False, True):
        p = fg.project("ddpfusion", store=str(tmp_path / f"store{fused}"))
        t = p.table("t", [{"id": f"r{i:02d}", "x": i} for i in range(40)])

        @fg.graph
        def stage(rows):
            return fg.op(batches_of)(rows, size=8)

        trainer = fg.op(count_batches)
        p.worker("ddp", ops=[trainer, stage] if fused else [trainer], count=2)
        out = p.table("out", trainer(stage(t)))
        assert p.run(out).wait().status == "succeeded"
        results.append(rows(p, "SELECT n FROM out"))
    assert results[0] == results[1] == [{"n": 2}], "5 batches dealt to 2 ranks: 2 each"


def test_a_fused_op_needs_its_packages_in_the_env(p, tmp_path):
    env = tmp_path / "env"
    env.mkdir()
    (env / "uv.lock").write_text('version = 1\n\n[[package]]\nname = "six"\nversion = "1.0"\n')
    import pyarrow

    def arrow_len(x: int) -> int:
        return len(pyarrow.array([x]))

    t = p.table("t", [{"id": "a", "x": 1}])
    op = fg.op(arrow_len)
    t["y"] = op(t.x)
    p.worker("w", ops=[op], env=str(env))
    with pytest.raises(ValueError, match="pyarrow"):
        p.run(t.y)


def test_an_env_locking_a_git_package_keys_the_op_with_that_commit(tmp_path, monkeypatch):
    op = fg.op(git_package(tmp_path, monkeypatch, "a" * 40).double)
    env = tmp_path / "env"
    env.mkdir()
    keys = []
    for commit in ("a" * 40, "b" * 40):
        (env / "uv.lock").write_text(
            'version = 1\n\n[[package]]\nname = "fggitlib"\nversion = "0.1.0"\n'
            'source = { git = "https://example.com/fggitlib.git?rev=main#' + commit + '" }\n'
        )
        op._env = str(env)
        assert op._packages["fggitlib"] == f"0.1.0+git.{commit}"
        keys.append(op._op_key)
    assert keys[0] != keys[1]


def prints_secret(x: int, token: str) -> int:
    print(f"token={token}")
    return x


@pytest.mark.in_process("sets the secret in this process's environment")
def test_printed_secrets_reach_the_logs_as_printed(p, monkeypatch):
    monkeypatch.setenv("FG_PRINTED", "printed-value")
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(prints_secret)(t.x, token=fg.secret("FG_PRINTED"))
    p.run(t.y).wait()
    assert rows(p, "SELECT line FROM fg.logs") == [{"line": "token=printed-value"}]


def graph(p, *args):
    """`fg graph` for the project of `p`, in its mode."""
    where = ["--cluster", p._cluster] if p._cluster else ["--store", p._runtime.store_uri]
    out = subprocess.run(
        [str(FG), "graph", *where, "--project", p.name, *args],
        env=os.environ,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(out.stdout)


def box(g, title):
    """The box of `g` titled `title`."""
    [b] = [b for b in g["boxes"] if b["title"] == title]
    return b


class LoadsAModel:
    """Fails if anything builds it: p.diagram loads no model."""

    def __init__(self, path: str):
        raise AssertionError("p.diagram loaded the model")

    def __call__(self, text: str) -> str:
        return text


def test_p_diagram_gives_the_definitions_without_running_them(p):
    samples = p.table("samples", None)
    samples["heard"] = fg.op(LoadsAModel, init={"path": "asr.bin"})(samples.text)
    samples["n"] = fg.op(words)(samples.heard)
    g = p.diagram(samples.n)
    titles = {b["title"] for b in g["boxes"]}
    assert {"editable table `samples`", "op `LoadsAModel`", "op `words`"} <= titles, titles
    assert "→ samples.n" in box(g, "op `words`")["notes"]
    assert all("run" not in b for b in g["boxes"]), "a plan has no runs"
    assert rows(p, "SELECT id FROM fg.jobs") == []


def test_p_diagram_is_the_plan_as_fg_graph_gives_it(p):
    count = fg.op(words)

    @fg.graph
    def stage(column):
        return count(column)

    docs = p.table("docs", [{"id": "a", "text": "one two. three"}, {"id": "b", "text": "four"}])
    docs["words"] = stage(docs.text)
    parts = p.table("parts", fg.op(split, key=None)(docs.text))
    planned = p.diagram(docs.words, parts)
    assert rows(p, "SELECT id FROM fg.jobs") == [], "the plan submits nothing"
    [group] = planned["groups"]
    assert group["name"].endswith("stage") and group["parent"] is None
    assert {b["key"] for b in planned["boxes"]} >= set(group["members"]) and group["members"]
    j = p.run(docs.words, parts).wait()
    assert j.status == "succeeded", j._error
    drawn = graph(p, j.id)
    again = p.diagram(docs.words, parts)
    assert {k: again[k] for k in ("boxes", "edges", "groups")} == {
        k: drawn[k] for k in ("boxes", "edges", "groups")
    }
    assert planned["edges"] == drawn["edges"] and planned["groups"] == drawn["groups"]


def test_fg_graph_gives_the_definitions_and_what_a_job_ran(p):
    docs = p.table("docs", [{"id": "a", "text": "one two. three"}, {"id": "b", "text": "four"}])
    docs["words"] = fg.op(words)(docs.text)
    parts = p.table("parts", fg.op(split, key=None)(docs.text))
    long = p.view("long", "SELECT _id, text FROM parts WHERE length(text) > 4")
    j = p.run(docs.words, parts, long).wait()
    assert j.status == "succeeded", j._error
    g = graph(p)
    assert graph(p) == g, "the same project gives the same graph"
    assert box(g, "editable table `docs`")["columns"] == ["id", "text", "_id"]
    assert box(g, "editable table `docs`")["rows"] == [["a", "one two. three", "a"], ["b", "four", "b"]]
    words_box = box(g, "op `words`")
    assert "→ docs.words" in words_box["notes"] and words_box["counters"] == "words"
    assert words_box["run"]["job"] == j.id and words_box["run"]["status"] == "succeeded"
    assert words_box["run"]["progress"]["done"] == 2
    assert box(g, "view `long`")["run"]["job"] == j.id
    assert "run" not in box(g, "editable table `docs`"), "an editable table has no run"
    ran = graph(p, j.id, "--rows", "0")
    assert ran["status"] == "succeeded" and ran["ops"]["words"]["done"] == 2, ran
    assert all(b["rows"] == [] for b in ran["boxes"]), "--rows 0 samples nothing"
    del docs["words"]
    notes = [n for b in graph(p)["boxes"] for n in b["notes"]]
    assert "→ docs.words" not in notes, "a removed recipe is no longer shown"


def test_fg_graph_shows_what_never_ran(p):
    assert graph(p) == {"boxes": [], "edges": [], "groups": []}, "an empty project"
    docs = p.table("docs", [{"id": "a", "text": "one two. three"}])
    p.view("short", "SELECT _id, text FROM docs WHERE length(text) < 5", store=False)
    g = graph(p)
    assert box(g, "editable table `docs`")["rows"] == [["a", "one two. three", "a"]]
    assert box(g, "view `short`")["columns"] == ["text", "_id"]
    assert {"from": "docs", "to": "short", "label": []} in g["edges"]
    docs["n"] = fg.op(words)(docs.text)
    parts = p.table("parts", fg.op(split, key=None)(docs.text))
    j = p.run(parts).wait()
    assert j.status == "succeeded", j._error
    g = graph(p)
    assert box(g, "op `split`")["run"]["job"] == j.id
    assert box(g, "op `words`")["run"] is None, "an op no job ran never ran"
    assert "view `short`" in {b["title"] for b in g["boxes"]}


def test_fg_graph_keeps_the_writers_other_scripts_added(p):
    for source in ["a_req", "b_req"]:  # two scripts, each adding a writer into clips
        t = p.table(source, [{"id": "x", "text": "one two"}])
        clips = p.table("clips", fg.op(words)(t.text))
        j = p.run(clips).wait()
        assert j.status == "succeeded", j._error
    edges = {(e["from"], e["to"]) for e in graph(p)["edges"]}
    assert {("op:a_req.~words@words", "clips"), ("op:b_req.~words@words", "clips")} <= edges, edges


def test_fg_edges_hold_the_graph_fg_graph_gives(p):
    docs = p.table("docs", [{"id": "a", "text": "one two. three"}, {"id": "b", "text": "four"}])
    docs["words"] = fg.op(words)(docs.text)
    parts = p.table("parts", fg.op(split, key=None)(docs.text))
    long = p.view("long", "SELECT _id, text FROM parts WHERE length(text) > 4")
    j = p.run(docs.words, parts, long).wait()
    assert j.status == "succeeded", j._error
    edges = rows(
        p,
        "SELECT upstream, downstream, op, label, rows_in, queued FROM fg.edges WHERE job = ? ORDER BY _pos",
        [j.id],
    )
    assert edges == [
        {
            "upstream": "docs",
            "downstream": "parts",
            "op": "split",
            "label": ["1→N (yield)", "split(text)", "on default"],
            "rows_in": 2,
            "queued": 0,
        },
        {
            "upstream": "parts",
            "downstream": "long",
            "op": "long",
            "label": ["SQL"],
            "rows_in": 3,
            "queued": 0,
        },
        {
            "upstream": "docs",
            "downstream": "docs",
            "op": "words",
            "label": ["1→1 (return)", "words(text)", "on default"],
            "rows_in": 2,
            "queued": 0,
        },
    ]
    # Each row's op is a box of `fg graph <job>` with the row's call, and a view's row is
    # the view's box; the edges run through the op boxes.
    drawn = graph(p, j.id, "--rows", "0")
    notes = {b["title"]: b["notes"] for b in drawn["boxes"]}
    for e in edges:
        if e["label"] == ["SQL"]:
            assert f"view `{e['op']}`" in notes, (e, drawn)
        else:
            assert e["label"][1] in notes[f"op `{e['op']}`"], (e, drawn)
    assert "→ docs.words" in notes["op `words`"] and "→ parts" in notes["op `split`"]
    assert len(drawn["edges"]) == 4, drawn["edges"]
