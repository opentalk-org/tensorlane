"""Regression tests for Round 3 Batches 5-7: feedback loops, workers, init, timeouts, views & store."""

import dataclasses
import os
import threading
from collections.abc import Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)


@dataclasses.dataclass
class Weights:
    w: int


FRESH = Weights(0)


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def ok(job):
    assert job.wait(30).status == "succeeded", job.status
    return job


def ws(p, table: str) -> list[int]:
    return [r["w"] for r in p.sql(f"SELECT w FROM {table} WHERE w IS NOT NULL ORDER BY _pos").to_pylist()]


def double(x: int) -> int:
    return x * 2


def plus_one(x: int) -> int:
    return x + 1


def score(w: int) -> int:
    return w * 10


def trainer(samples: Iterator[dict], steps: int = 3, w: Weights = FRESH):
    yield {"id": f"p{w.w}", "w": w.w}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            w = Weights(w.w + 1)
            yield {"id": f"p{w.w}", "w": w.w}
            yield w
            if w.w >= steps:
                return w.w


def actor(policy: Iterator[dict]) -> Iterator[dict]:
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "w": pol["w"]}


def seed_actor(policy: Iterator[dict], seed: Iterator[dict], log: str) -> Iterator[dict]:
    note(log, "actor")
    bias = sum(r["bias"] for r in seed)
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "w": pol["w"], "b": bias}


def resume_no_reyield(samples: Iterator[dict], log: str, steps: int = 4, die: int = 2, w: Weights = FRESH):
    note(log, f"t:{w.w}")
    if w.w == 0:
        yield {"id": "p0", "w": 0}
    seen = 0
    for s in samples:
        if s["w"] != w.w:
            continue
        seen += 1
        if seen < 2:
            continue
        seen = 0
        nxt = Weights(w.w + 1)
        if nxt.w == die and not os.path.exists(log + ".died"):
            note(log + ".died", "x")
            os._exit(9)
        w = nxt
        yield {"id": f"p{w.w}", "w": w.w}
        yield w
        if w.w >= steps:
            return w.w


def failing_trainer(samples: Iterator[dict], w: Weights = FRESH):
    yield {"id": f"p{w.w}", "w": w.w}
    for _ in samples:
        raise ValueError("boom in resume loop")


def sum_all(xs: Iterator[int]) -> int:
    return sum(xs)


class Adder:
    def __init__(self, m: int):
        self.m = m

    def __call__(self, x: int) -> int:
        return x + self.m


def slow_stream(xs: Iterator[int]) -> int:
    threading.Event().wait(1.5)
    return sum(xs)


def slow_batch(xs: list[int]) -> list[int]:
    threading.Event().wait(0.5)
    return [x + 1 for x in xs]


class SlowActor:
    def hang(self) -> int:
        threading.Event().wait(1.5)
        return 1


class PolyActor:
    def get(self, x: int):
        return {"v": x} if x % 2 == 0 else x


def test_loop_computed_col_read_by_view(p):
    scored = p.view("scored", "SELECT _id, w, score FROM samples")
    policy = p.table("policy", fg.op(trainer, resume="w")(scored, steps=3))
    samples = p.table("samples", fg.op(actor)(policy))
    samples["score"] = fg.op(score)(samples.w)
    ok(p.run(policy))
    assert ws(p, "policy") == [0, 1, 2, 3]
    assert p.get(policy.result) == 3
    rows = p.sql("SELECT w, score FROM scored ORDER BY _pos").to_pylist()
    assert rows and all(r["score"] == 10 * r["w"] for r in rows)


def test_loop_two_views_no_silent_eof(p):
    p.table("samples")
    v_samples = p.view("v_samples", "SELECT _id, w FROM samples")
    policy = p.table("policy", fg.op(trainer, resume="w")(v_samples, steps=3))
    v_policy = p.view("v_policy", "SELECT _id, w FROM policy")
    p.table("samples", fg.op(actor)(v_policy))
    ok(p.run(policy))
    assert ws(p, "policy") == [0, 1, 2, 3]
    assert p.get(policy.result) == 3


def test_loop_external_seed_cache_and_invalidation(p, tmp_path):
    log = str(tmp_path / "seed.log")
    seed = p.table("seed", [{"id": "0", "bias": 10}])
    samples = p.table("samples")
    policy = p.table("policy", fg.op(trainer, resume="w")(samples, steps=2))
    p.table("samples", fg.op(seed_actor)(policy, seed, log))
    ok(p.run(policy))
    assert {r["b"] for r in p.sql("SELECT b FROM samples").to_pylist()} == {10}
    first = len(lines(log))
    ok(p.run(policy))
    assert len(lines(log)) == first, "zero-change rerun should be a 100% cache hit"
    seed.update("0", bias=25)
    ok(p.run(policy))
    assert len(lines(log)) > first, "mutating external seed should invalidate and recompute loop"
    assert {r["b"] for r in p.sql("SELECT b FROM samples").to_pylist()} == {25}
    assert ws(p, "policy") == [0, 1, 2]


def test_loop_multi_writer_with_computed_col_and_view(p):
    seed = p.table("seed", [{"id": "s0", "w": 0}])
    samples = p.table("samples", seed)
    samples["score"] = fg.op(score)(samples.w)
    v = p.view("v_mw", "SELECT _id, w, score FROM samples")
    policy = p.table("policy", fg.op(trainer, resume="w")(v, steps=3))
    p.table("samples", fg.op(actor)(policy))
    ok(p.run(policy))
    rows = p.sql("SELECT w, score, _pos FROM samples ORDER BY _pos").to_pylist()
    assert len(rows) >= 7
    assert all(r["score"] == 10 * r["w"] for r in rows)
    assert ws(p, "policy") == [0, 1, 2, 3]


def test_loop_resume_without_reyield_replays_lance_rows(p, tmp_path):
    log = str(tmp_path / "resume.log")
    samples = p.table("samples")
    policy = p.table("policy", fg.op(resume_no_reyield, resume="w")(samples, log, steps=4, die=2))
    p.table("samples", fg.op(actor)(policy))
    ok(p.run(policy))
    assert p.get(policy.result) == 4
    assert ws(p, "policy") == [0, 1, 2, 3, 4]
    starts = [line for line in lines(log) if line.startswith("t:")]
    assert starts[0] == "t:0" and starts[1] == "t:1"


def test_loop_resume_worker_error_recorded_in_fg_errors(p):
    samples = p.table("samples")
    policy = p.table("policy", fg.op(failing_trainer, resume="w", retries=1)(samples))
    p.table("samples", fg.op(actor)(policy))
    job = p.run(policy).wait(30)
    assert job.status in ("failed", "partial")
    errs = p.sql("SELECT error_type, message FROM fg.errors WHERE job = ?", [job.id]).to_pylist()
    assert errs and any(
        e["error_type"] == "ValueError" and "boom in resume loop" in e["message"] for e in errs
    )


def test_table_update_type_widening(p):
    t = p.table("t", [{"id": "0", "v": None}, {"id": "1", "v": None}])
    t.update("0", v=3)
    t.update("0", v=3.5)
    t.update("1", v=7)
    rows = p.sql("SELECT _id, v FROM t ORDER BY _pos").to_pylist()
    assert rows == [{"_id": "0", "v": 3.5}, {"_id": "1", "v": 7.0}]


def test_rename_rejects_table_read_by_stored_or_unstored_view(p):
    p.table("ts", [{"id": "0", "x": 1}])
    vs = p.view("vs", "SELECT _id, x FROM ts", store=True)
    ok(p.run(vs))
    with pytest.raises((ValueError, RuntimeError)):
        p.rename("ts", "ts2")
    p.table("tu", [{"id": "0", "x": 1}])
    p.view("vu", "SELECT _id, x FROM tu", store=False)
    with pytest.raises((ValueError, RuntimeError)):
        p.rename("tu", "tu2")


def test_worker_graph_routing_and_narrower_override(p):
    op_a = fg.op(double, name="op_a")
    op_b = fg.op(plus_one, name="op_b")

    @fg.graph
    def my_graph(t):
        out = p.table("g_out", t)
        out["a"] = op_a(out.x)
        out["b"] = op_b(out.a)
        return out

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    out = my_graph(t)
    p.worker("graph_pool", ops=[my_graph])
    p.worker("narrow", ops=[op_b])
    ok(p.run(out))
    assert p.get(out.b) == [1, 3, 5]

    def pool_ops(name: str) -> set[str]:
        ops: set[str] = set()
        for r in p.sql(f"SELECT ops FROM fg.workers WHERE name = '{name}'").to_pylist():
            ops.update(r["ops"])
        return ops

    gp, nr = pool_ops("graph_pool"), pool_ops("narrow")
    assert "op_a" in gp and "op_b" not in gp
    assert "op_b" in nr


def test_op_init_injects_computed_value(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    total = fg.op(sum_all)(t.x)
    t["y"] = fg.op(Adder, init={"m": total})(t.x)
    ok(p.run(total, t.y))
    assert p.get(total) == 6
    assert p.get(t.y) == [6, 7, 8, 9]


def test_timeouts_stream_actor_and_batch(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    sval = fg.op(slow_stream, timeout=0.2, retries=1)(t.x)
    j_stream = p.run(sval).wait(15)
    assert j_stream.status == "failed"
    assert p.sql("SELECT message FROM fg.errors WHERE job = ?", [j_stream.id]).to_pylist()

    with p.actor("slow_a", fg.op(SlowActor, timeout=0.2)) as a, pytest.raises((TimeoutError, RuntimeError)):
        a.hang().result(5)

    t["b"] = fg.op(slow_batch, batch=fg.Batch(max_items=4, max_wait_ms=10), timeout=0.2, retries=1)(t.x)
    j_batch = p.run(t.b).wait(15)
    assert j_batch.status == "failed"
    assert p.sql("SELECT message FROM fg.errors WHERE job = ?", [j_batch.id]).to_pylist()


def test_pipelined_actor_polymorphic_returns(p):
    with p.actor("poly", fg.op(PolyActor)) as a:
        futs = [a.get(i) for i in range(4)]
        assert [f.result(10) for f in futs] == [{"v": 0}, 1, {"v": 2}, 3]


def test_unstored_view_over_unrun_computed_col(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["d"] = fg.op(double)(t.x)
    v = p.view("v_unrun", "SELECT _id, d FROM t", store=False)
    ok(p.run(t.d))
    assert p.sql("SELECT d FROM v_unrun ORDER BY _pos").to_pylist() == [{"d": 0}, {"d": 2}, {"d": 4}]
    assert v.name == "v_unrun"


def test_diagram_preserves_graph_groups_across_cold_reopen(p, store):
    @fg.graph
    def grp(t):
        out = p.table("grp_out", t)
        out["d"] = fg.op(double)(out.x)
        return out

    t = p.table("t", [{"id": "0", "x": 2}])
    out = grp(t)
    ok(p.run(out))
    q = fg.project(p.name, store=str(store))
    d = q.diagram(q.table("grp_out"))
    assert any("grp" in str(g) for g in d["groups"]), d["groups"]


def test_for_version_as_of_gcd_job_raises_version_gone(p):
    t = p.table("t", [{"id": "0", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j1 = ok(p.run(t.y))
    t["y"] = fg.op(plus_one)(t.x)
    ok(p.run(t.y))
    p.gc(j1.id)
    with pytest.raises(fg.VersionGone):
        p.sql(f"SELECT y FROM t FOR VERSION AS OF '{j1.id}'").to_pylist()
