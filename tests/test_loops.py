"""Feedback loops (design 3.10): a table declared by name and filled downstream of its
readers; the loop runs as one node, reads live, ends when its returning calls return, and
is cached as a whole."""

import dataclasses
import os
import pathlib
import signal
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import Cluster, rows


@dataclasses.dataclass
class Policy:
    step: int


@dataclasses.dataclass
class Episode:
    id: str
    player: int
    policy_step: int
    rewards: list


@dataclasses.dataclass
class Loss:
    step: int
    loss: float


class Latest:
    """Follows a stream in a background thread; .value is the newest item so far."""

    def __init__(self, stream, first):
        self.value = first
        threading.Thread(target=self._follow, args=(stream,), daemon=True).start()

    def _follow(self, stream):
        for item in stream:
            self.value = item


def play(player: dict, checkpoints: Iterable[Policy], initial: Policy) -> Iterator[Episode]:
    policy = Latest(checkpoints, initial)
    n = 0
    while True:
        yield Episode(f"{player['id']}:{n}", player["id"], policy.value.step, [1.0, 0.5])
        n += 1
        time.sleep(0.01)


def advantage(rewards: list) -> float:
    return sum(rewards)


def batches(rows: Iterable[dict], size: int) -> Iterator[list]:
    batch = []
    for row in rows:
        batch.append(row["adv"])
        if len(batch) == size:
            yield batch
            batch = []


def make_train(log):
    def train(batches: Iterable[list], initial: Policy, learning_rate: float, steps: int):
        with open(log, "a") as f:
            f.write(f"start {initial.step}\n")
        step = initial.step
        for batch in batches:
            step += 1
            yield Loss(step, learning_rate * sum(batch))
            if step % 3 == 0:
                yield Policy(step)
            if step == steps:
                return Policy(step)

    return train


def rl(p, log, learning_rate=0.1, steps=10, by_name=False):
    player = fg.op(play)
    adv = fg.op(advantage)
    batcher = fg.op(batches, store=False)
    trainer = fg.op(make_train(log), name="train", resume="initial")
    ckpts = p.table("policy_ckpts")
    players = p.table("players", [{"id": i} for i in range(2)])
    read = p.view("ckpts_by_name", "SELECT * FROM policy_ckpts") if by_name else ckpts
    episodes = p.table("episodes", player(players, checkpoints=read, initial=Policy(0)))
    episodes["adv"] = adv(episodes.rewards)
    view = p.view("train_rows", "SELECT _id, adv, policy_step FROM episodes")
    run = trainer(batcher(view, size=2), initial=Policy(0), learning_rate=learning_rate, steps=steps)
    p.table("policy_ckpts", run.of(Policy))
    metrics = p.table("metrics", run.of(Loss))
    return run, ckpts, episodes, metrics


def test_rl_loop_runs_as_one_node_and_ends_when_the_trainer_returns(p, tmp_path):
    log = tmp_path / "train.txt"
    run, _, _, metrics = rl(p, log)
    job = p.run(run, metrics).wait(60)
    assert job.status == "succeeded", job._error
    assert p.get(run.result) == Policy(10)
    steps = [r["policy_step"] for r in rows(p, "SELECT policy_step FROM episodes")]
    assert max(steps) > 0, "players picked up checkpoints the trainer yielded during the run"
    assert len(rows(p, "SELECT * FROM metrics")) == 10
    players = rows(p, "SELECT status FROM fg.calls WHERE op = 'play'")
    assert len(players) == 2 and {r["status"] for r in players} <= {"cancelled", "succeeded"}
    cursors = rows(p, "SELECT _cursor FROM metrics LIMIT 1")
    assert cursors[0]["_cursor"][0]["param"] == "batches"
    # Design 8: past the store=False batcher, the cursor points at the rows trained on.
    last = rows(p, "SELECT _cursor FROM metrics ORDER BY _pos")[-1]["_cursor"]
    assert [(e["table"], e["offset"]) for e in last[1:]] == [("train_rows", 20)]


def test_listing_any_node_of_the_loop_runs_it_and_a_rerun_is_a_hit(tmp_path):
    store = str(tmp_path / "store")
    p = fg.project("loops", store=store)
    log = tmp_path / "train.txt"
    run, ckpts, episodes, _ = rl(p, log)
    job = p.run(episodes).wait(60)
    assert job.status == "succeeded", job._error
    assert log.read_text().count("start") == 1
    p.run(ckpts).wait(60)
    assert log.read_text().count("start") == 1
    p2 = fg.project("loops", store=store)
    run2, _, _, _ = rl(p2, log, learning_rate=0.2)
    job = p2.run(run2).wait(60)
    assert job.status == "succeeded", job._error
    assert log.read_text().count("start") == 2


def test_a_loop_closed_through_sql_by_name_has_the_same_key(tmp_path):
    # Design 3.10: "a loop written through SQL names is the same thing"; fg.calls shows its key.
    store = str(tmp_path / "store")
    log = str(tmp_path / "train.txt")  # a Path would be hashed by content, which training changes
    p = fg.project("loops", store=store)
    run, _, _, _ = rl(p, log)
    assert p.run(run).wait(60).status == "succeeded"
    p2 = fg.project("loops", store=store)
    run2, _, _, _ = rl(p2, log, by_name=True)
    job = p2.run(run2).wait(60)
    assert job.status == "succeeded", job._error
    assert open(log).read().count("start") == 1
    loops = rows(p2, "SELECT call_key, rows_cached FROM fg.calls WHERE op = 'loop' ORDER BY started")
    assert [r["rows_cached"] for r in loops] == [0, 1]
    assert loops[0]["call_key"] == loops[1]["call_key"]


def test_a_killed_loop_resumes_the_trainer_from_a_checkpoint(tmp_path):
    store, log = tmp_path / "store", tmp_path / "train.txt"
    client = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(pathlib.Path(__file__).parent)!r})
        import fieldgraph as fg
        from test_loops import rl

        p = fg.project("resumed", store={str(store)!r})
        run, _, _, _ = rl(p, {str(log)!r}, steps=300)
        p.run(run).wait()
    """)
    proc = subprocess.Popen([sys.executable, "-c", client])

    def checkpoints():
        try:
            return rows(fg.project("resumed", store=str(store)), "SELECT step FROM policy_ckpts")
        except Exception:  # the table does not exist before the first checkpoint
            return []

    deadline = time.monotonic() + 120
    while len(checkpoints()) < 2:
        assert proc.poll() is None and time.monotonic() < deadline, "no checkpoints"
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()
    p = fg.project("resumed", store=str(store))
    steps = {r["step"] for r in rows(p, "SELECT step FROM policy_ckpts")}
    episodes = {r["_id"] for r in rows(p, "SELECT _id FROM episodes")}
    run, _, _, _ = rl(p, str(log), steps=300)  # a str: a Path argument is hashed by content
    job = p.run(run).wait(120)
    assert job.status == "succeeded", job._error
    first, again = log.read_text().split("\n")[:2]
    assert first == "start 0"
    assert again != "start 0" and int(again.split()[1]) in steps, "resumed from a checkpoint"
    assert p.get(run.result) == Policy(300)
    assert episodes <= {r["_id"] for r in rows(p, "SELECT _id FROM episodes")}


def test_waits_inside_a_loop_are_rejected(p):
    def total(xs: Iterable[dict]) -> int:
        return len(list(xs))

    def echo(xs: Iterable[dict], n: int) -> Iterator[dict]:
        for i, _ in enumerate(xs):
            yield {"id": str(i)}

    loop_in = p.table("feedback")
    s = fg.op(total)(loop_in)
    out = fg.op(echo)(loop_in, n=s)
    p.table("feedback", out)
    with pytest.raises(Exception, match="feedback loop"):
        p.run(out)


def test_co_training_two_trainers_read_each_other(p):
    def make(name):
        def train(other: Iterable[Policy], steps: int) -> Iterator[Policy]:
            seen = Latest(other, Policy(0))
            for s in range(1, steps + 1):
                yield Policy(s * 10 + seen.value.step % 10)
                time.sleep(0.005)
            return None

        return fg.op(train, name=name)

    a_ckpts = p.table("a_ckpts")
    b_ckpts = p.table("b_ckpts")
    a = make("train_a")(b_ckpts, steps=5)
    b = make("train_b")(a_ckpts, steps=5)
    p.table("a_ckpts", a.of(Policy))
    p.table("b_ckpts", b.of(Policy))
    job = p.run(a).wait(60)
    assert job.status == "succeeded", job._error
    assert len(rows(p, "SELECT * FROM a_ckpts")) == 5
    assert len(rows(p, "SELECT * FROM b_ckpts")) == 5


def test_an_agent_talks_to_a_tool_through_a_loop(p):
    def agent(answers: Iterable[dict], rounds: int) -> Iterator[dict]:
        it = iter(answers)
        for i in range(rounds):
            yield {"id": f"q{i}", "question": i}
            reply = next(it)
            assert reply["answer"] == i * i

    def tool(question: int) -> int:
        return question * question

    requests = p.table("requests")
    out = fg.op(agent)(requests, rounds=10)
    p.table("requests", out)
    out["answer"] = fg.op(tool)(out.question)
    job = p.run(out).wait(60)
    assert job.status == "succeeded", job._error
    assert len(rows(p, "SELECT answer FROM requests")) == 10


def test_nothing_inside_a_loop_is_cached_on_its_own(tmp_path):
    store = str(tmp_path / "store")
    log = tmp_path / "train.txt"
    calls = tmp_path / "adv.txt"

    def counted_advantage(rewards: list) -> float:
        with open(calls, "a") as f:
            f.write("x\n")
        return sum(rewards)

    def build(learning_rate):
        p = fg.project("cached", store=store)
        run, _, episodes, _ = rl(p, log, learning_rate=learning_rate)
        episodes["adv"] = fg.op(counted_advantage, name="advantage")(episodes.rewards)
        return p, run

    p, run = build(0.1)
    assert p.run(run).wait(60).status == "succeeded"
    first = len(calls.read_text().split())
    assert first > 0
    p, run = build(0.2)  # only the trainer's argument changes: the loop runs again
    job = p.run(run).wait(60)
    assert job.status == "succeeded", job._error
    assert len(calls.read_text().split()) > first, "advantage recomputed inside the new loop run"


def test_a_per_row_op_reads_a_live_stream_inside_a_loop(p):
    def agent(answers: Iterable[dict], rounds: int) -> Iterator[dict]:
        it = iter(answers)
        for i in range(rounds):
            yield {"id": f"q{i}", "question": i}
            reply = next(it)
            assert reply["seen"] == i + 1, reply

    def coach(questions: Iterable[dict]) -> Iterator[dict]:
        for q in questions:
            yield {"id": f"h{q['question']}", "question": q["question"]}

    def tool(question: int, history: Iterable[dict]) -> int:
        # reads the live questions up to its own: possible only while the agent still runs,
        # since the agent waits for this answer before asking the next question
        for n, row in enumerate(history, 1):
            if row["question"] == question:
                return n
        raise AssertionError("own question never arrived")

    answers = p.table("answers")
    questions = p.table("questions", fg.op(agent)(answers, rounds=5))
    hints = fg.op(coach)(questions)
    p.table("answers", hints)
    hints["seen"] = fg.op(tool)(hints.question, history=questions)
    job = p.run(questions).wait(60)
    assert job.status == "succeeded", job._error
    assert [r["seen"] for r in rows(p, "SELECT seen FROM answers ORDER BY _pos")] == [1, 2, 3, 4, 5]


def test_a_per_row_op_reading_its_own_table_live_is_rejected(p):
    def agent(answers: Iterable[dict]) -> Iterator[dict]:
        yield {"id": "q0", "question": 0}
        next(iter(answers))

    def tool(question: int, history: Iterable[dict]) -> int:
        return len(list(history))

    requests = p.table("requests")
    out = fg.op(agent)(requests)
    p.table("requests", out)
    out["seen"] = fg.op(tool)(out.question, history=requests)
    with pytest.raises(Exception, match="wait for itself"):
        p.run(out)


def test_a_loop_finishes_on_a_node_with_little_memory(tmp_path, monkeypatch):
    # Design 7: every edge keeps its floor of 4 batches, so the loop's edges move with the
    # least buffer memory a node has (a 1 GB node, a 300 MB worker).
    c = Cluster(tmp_path)
    try:
        c.node("small", args=("--memory", "1GB"))
        p = c.project(monkeypatch)
        run, _, _, metrics = rl(p, tmp_path / "train.txt")
        p.worker("loop", ops=["play", "advantage", "batches", "train"], memory="300MB")
        job = p.run(run, metrics).wait(180)
        assert job.status == "succeeded", job._error
        assert p.get(run.result) == Policy(10)
    finally:
        c.close()
