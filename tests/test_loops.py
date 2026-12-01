"""Feedback loops: members of a strongly connected component run as one chain (core-model §5)."""

import dataclasses
import os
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


def trainer(samples: Iterator[dict], log: str, steps: int = 6, die: int = -1, w: Weights = FRESH):
    """Publishes a policy, then a policy and a checkpoint per 2 samples; returns after `steps`."""
    note(log, f"trainer:{w.w}")
    yield {"id": f"p{w.w}", "w": w.w}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            w = Weights(w.w + 1)
            if w.w == die and not os.path.exists(log + ".died"):
                note(log + ".died", "x")
                os._exit(9)
            yield {"id": f"p{w.w}", "w": w.w}
            yield w
            if w.w >= steps:
                return w.w


def actor(policy: Iterator[dict], log: str) -> Iterator[dict]:
    """Two samples per policy read."""
    note(log, "actor")
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "w": pol["w"]}


def score(w: int) -> int:
    return w * 10


def rl(p, log: str, **kw):
    samples = p.table("samples")
    policy = p.table("policy", fg.op(trainer, resume="w")(samples, log, **kw))
    p.table("samples", fg.op(actor)(policy, log))
    return policy, p.table("samples")


def ok(job):
    assert job.wait(60).status == "succeeded", job.status
    return job


def ws(p, table: str) -> list[int]:
    return [r["w"] for r in p.sql(f"SELECT w FROM {table} WHERE w IS NOT NULL ORDER BY _pos").to_pylist()]


def test_rl_loop_runs_as_one_node_and_ends_when_the_trainer_returns(p, tmp_path):
    log = str(tmp_path / "log")
    policy, samples = rl(p, log)
    ok(p.run(samples))
    assert ws(p, "policy") == [0, 1, 2, 3, 4, 5, 6], "listing one member runs the whole component"
    assert len(ws(p, "samples")) >= 12
    assert p.get(policy.result) == 6
    before = len(lines(log))
    ok(p.run(policy))
    assert len(lines(log)) == before, "a rerun is a hit"


def test_loop_closed_through_sql_by_name_has_the_same_key(p, tmp_path, store):
    log = str(tmp_path / "log")  # one argument value: the log path is a constant of the key
    policy, _ = rl(p, log)
    ok(p.run(policy))
    q = fg.project(p.name + "v", store=str(store) + "v")
    view = q.view("recent", "SELECT * FROM samples")
    q.table("policy", fg.op(trainer, resume="w")(view, log))
    q.table("samples", fg.op(actor)(q.table("policy"), log))
    ok(q.run(q.table("policy")))
    assert ws(q, "policy") == ws(p, "policy"), "the loop through the view ran to the trainer's end"
    key = "SELECT call_key FROM fg.calls WHERE op = 'trainer' ORDER BY call_key"
    assert p.sql(key).to_pylist() == q.sql(key).to_pylist()


def test_killed_loop_restarts_from_its_last_link(p, tmp_path):
    log = str(tmp_path / "log")
    policy, _ = rl(p, log, die=4)
    ok(p.run(policy))
    trainer_starts = [line for line in lines(log) if line.startswith("trainer")]
    assert trainer_starts[0] == "trainer:0" and trainer_starts[1] in ("trainer:2", "trainer:3")
    assert lines(log).count("actor") == 2, "every member restarted from the loop's last link"
    assert ws(p, "policy")[-1] == 6 and sorted(set(ws(p, "policy"))) == ws(p, "policy"), (
        "no member's restart duplicated another's rows"
    )


def other(samples: Iterator[dict], log: str, w: Weights = FRESH):
    note(log, f"other:{w.w}")
    yield {"id": f"q{w.w}", "w": w.w}
    for s in samples:
        if s["w"] >= w.w:  # one past the other's latest: both start at 0, so each read moves one
            w = Weights(s["w"] + 1)
            yield {"id": f"q{w.w}", "w": w.w}
            yield w
            if w.w >= 3:
                return w.w


def test_co_training_trainers_read_each_other(p, tmp_path):
    log = str(tmp_path / "log")
    b = p.table("b")
    a = p.table("a", fg.op(other, resume="w")(b, log))
    p.table("b", fg.op(other, name="other2", resume="w")(a, log))
    ok(p.run(a))
    assert p.get(a.result) == 3 and p.get(p.table("b").result) == 3, "both end"


def test_per_row_op_reads_a_live_stream_inside_a_loop(p, tmp_path):
    _, samples = rl(p, str(tmp_path / "log"))
    samples["score"] = fg.op(score)(samples.w)  # a per-row op binds columns (a Table only to streams)
    ok(p.run(samples.score))
    assert p.get(samples.score) == [10 * w for w in ws(p, "samples")]


@pytest.mark.cluster_only
def test_loop_finishes_on_a_node_with_little_memory(p, tmp_path):
    policy, _ = rl(p, str(tmp_path / "log"), steps=200)
    p.worker("small", ops=[trainer, actor], memory="512MB")
    ok(p.run(policy))
    assert ws(p, "policy")[-1] == 200


def children(policy: Iterator[dict]) -> Iterator[dict]:
    for pol in policy:
        for j in range(3):
            yield {"id": f"c{pol['w']}-{j}", "w": pol["w"], "j": j}


def test_loop_children_order_by_production(p, tmp_path):
    samples = p.table("samples")
    p.table("policy", fg.op(trainer, resume="w")(samples, str(tmp_path / "log"), steps=3))
    p.table("samples", fg.op(children)(p.table("policy")))
    ok(p.run(p.table("policy")))
    rows = p.sql("SELECT w, j, _pos FROM samples ORDER BY _pos").to_pylist()
    assert [(r["w"], r["j"]) for r in rows] == sorted((r["w"], r["j"]) for r in rows)
    assert all(len(r["_pos"]) == 3 for r in rows), (
        "rows written inside a loop are at [rank, block, i]"
    )  # writer's rank
