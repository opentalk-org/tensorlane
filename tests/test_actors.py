"""Actors: a class instance serving calls in order, logged at `[block, seq]` (contract/actors.md)."""

import dataclasses
import json
import os
import pathlib
import signal
import threading

import pytest
from conftest import start_script, wait_until, within

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)


@dataclasses.dataclass
class Total:
    n: int


class Counter:
    """Adds to a total; `save` replies with a checkpoint."""

    def __init__(self, start: int = 0, log: str = "", resume: Total | None = None):
        self.n = resume.n if resume else start
        self.log = log
        if log:
            with open(log, "a") as f:
                f.write(f"init:{self.n}\n")

    def add(self, k: int) -> int:
        self.n += k
        return self.n

    def save(self) -> Total:
        return Total(self.n)

    def fail(self, msg: str) -> int:
        self.n += 1000
        raise ValueError(msg)

    def pid(self) -> int:
        return os.getpid()

    def path(self, p: str) -> pathlib.Path:
        out = pathlib.Path(p).with_suffix(".out")
        out.write_text(str(self.n))
        return out

    def wait(self, flag: str) -> int:
        wait_until(lambda: os.path.exists(flag), 60)
        return self.n

    def size(self, b: bytes) -> int:
        return len(b)


class Flaky:
    def __init__(self, log: str):
        self.log = log

    def go(self) -> int:
        with open(self.log, "a") as f:
            f.write("attempt\n")
        raise RuntimeError("always")


DRIVE = "from test_actors import Counter\np.actor('c', fg.op(Counter, init={'log': ''})).add(1).result(30)\n"


def counter(p, name="c", log="", **kw):
    return p.actor(name, fg.op(Counter, init={"log": log}), **kw)


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def lines(path) -> list[str]:
    return open(path).read().split() if os.path.exists(path) else []


def test_actor_is_lazy(p, tmp_path):
    log = str(tmp_path / "log")
    a = counter(p, log=log)
    assert lines(log) == [], "nothing starts before the first call"
    assert a.add(1).result(30) == 1 and lines(log) == ["init:0"]


def test_a_session_builds_its_open_request_once(p, tmp_path, monkeypatch):
    from fieldgraph import ir

    built, real = [], ir.actor_ir
    monkeypatch.setattr(ir, "actor_ir", lambda *a: built.append(1) or real(*a))
    a = counter(p, log=str(tmp_path / "log"))
    sent = [a.add(1) for _ in range(50)]
    assert sent[-1].result(30) == 50
    assert len(built) == 1, f"the actor IR is built once per session, not per call: {len(built)}"


def test_actor_name_of_another_table_is_refused(p):
    p.table("t", [{"id": "a"}])
    with pytest.raises(ValueError, match="t"):
        counter(p, "t")
    counter(p, "c")
    with pytest.raises(ValueError, match="c"):
        counter(p, "c")


def test_calls_run_in_order_and_futures_decode(p, tmp_path):
    a = counter(p)
    futures = [a.add(k) for k in range(1, 6)]
    assert [f.result(30) for f in futures] == [1, 3, 6, 10, 15]
    out = a.path(str(tmp_path / "x.in")).result(30)
    assert isinstance(out, pathlib.Path) and out.read_text() == "15", "blobs come back as Paths"
    with pytest.raises(ValueError, match="boom"):
        a.fail("boom").result(30)
    assert a.add(0).result(30) == 3015, "the instance keeps its state after each of 3 raising attempts"
    flag = tmp_path / "flag"
    slow = a.wait(str(flag))
    with pytest.raises(TimeoutError):
        slow.result(0.2)
    flag.touch()
    assert slow.result(30) == 3015, "a timeout leaves the call running"


def count_log(xs) -> int:
    return sum(1 for _ in xs)


def test_call_log_is_a_table_at_its_committed_version(p):
    a = counter(p)
    for k in (1, 2, 3):
        a.add(k).result(30)
    a.stop()
    rows = p.sql("SELECT method, seq, _pos FROM c ORDER BY _pos").to_pylist()
    assert [(r["method"], r["seq"]) for r in rows] == [("add", 0), ("add", 1), ("add", 2)]
    assert len({r["_pos"][0] for r in rows}) == 1, "one block per session, [block, seq]"
    first = p.sql("SELECT args, reply FROM c ORDER BY _pos LIMIT 1").to_pylist()
    assert first == [{"args": "{k: 1}", "reply": "1"}], "arguments and replies read as text in SQL"
    assert p.sql("SELECT count(*) AS n FROM fg.calls WHERE op = 'Counter'").to_pylist()[0]["n"] >= 1
    other = fg.op(count_log, stream=["xs"])(p.table("c").seq)
    assert p.run(other).wait(30).status == "succeeded" and p.get(other) == 3


def test_at_most_64_unanswered_sends_and_64_mib_of_arguments(p, tmp_path):
    a, flag = counter(p), tmp_path / "flag"
    first = a.wait(str(flag))
    for i in range(63):  # alternating methods: each call is a send of its own
        (a.pid if i % 2 else lambda: a.add(1))()
    blocked = threading.Event()
    threading.Thread(target=lambda: (a.pid(), blocked.set()), daemon=True).start()
    assert not blocked.wait(1), "the 65th send blocks until a reply"
    flag.touch()
    assert first.result(30) == 0 and blocked.wait(30)
    many = [a.add(1) for _ in range(10_000)]  # one method: batches of calls, far fewer sends
    assert many[-1].result(60) == many[0].result(60) + 9_999
    assert a.size(b"x" * (80 << 20)).result(60) == 80 << 20, "one oversized call proceeds alone"


def test_attempts_follow_retries(p, tmp_path):
    log = str(tmp_path / "log")
    a = p.actor("f", fg.op(Flaky, init={"log": log}, retries=2))
    with pytest.raises(RuntimeError, match="always"):
        a.go().result(30)
    assert lines(log) == ["attempt", "attempt"]


def test_actor_crash_raises_in_flight_calls_and_restarts_from_its_last_link(p, tmp_path):
    log, flag = str(tmp_path / "log"), tmp_path / "flag"
    a = p.actor("c", fg.op(Counter, init={"log": log}, resume="resume"))
    a.add(5).result(30)
    a.save().result(30)
    a.add(100).result(30)
    pid = a.pid().result(30)
    in_flight = [a.wait(str(flag)), a.add(1)]
    os.kill(pid, signal.SIGKILL)
    for f in in_flight:
        with pytest.raises(RuntimeError, match="died"):
            within(f.result, 30)
    assert a.add(1).result(30) == 6, "restarted from the last checkpoint; later changes are lost"
    assert lines(log) == ["init:0", "init:5"]
    seqs = [r["seq"] for r in p.sql("SELECT seq FROM c ORDER BY _pos").to_pylist()]
    assert len(seqs) == len(set(seqs)), "no log id repeats"
    plain = counter(p, "plain")
    plain.add(5).result(30)
    os.kill(plain.pid().result(30), signal.SIGKILL)

    def fresh():  # a call sent before the node saw the death is in flight at the crash
        try:
            return plain.add(0).result(30) == 0
        except RuntimeError as e:
            assert "died" in str(e)
            return False

    wait_until(fresh, 30)


def test_resume_reply_commits_before_it_returns(p):
    a = p.actor("c", fg.op(Counter, resume="resume"))
    a.add(2).result(30)
    a.save().result(30)
    rows = p.sql("SELECT method FROM c ORDER BY _pos").to_pylist()
    assert [r["method"] for r in rows] == ["add", "save"]


def test_a_stopped_actor_starts_again_from_its_last_checkpoint(p, tmp_path):
    log = str(tmp_path / "log")
    a = p.actor("c", fg.op(Counter, init={"log": log}, resume="resume"))
    a.add(5).result(30)
    a.save().result(30)
    a.stop()
    assert a.add(1).result(30) == 6, "the next call starts it from its last checkpoint, not from init"
    assert lines(log) == ["init:0", "init:5"]
    a.save().result(30)
    a.stop()
    ids = [r["_id"] for r in p.sql("SELECT _id FROM c").to_pylist()]
    assert len(ids) == 4 == len(set(ids)), "each session logs in a block of its own: no log id repeats"


def test_stop_answers_sent_calls_and_names_unsaved_ones(p):
    a = p.actor("c", fg.op(Counter, resume="resume"))
    futures = [a.add(1), a.save()]
    a.stop()
    assert futures[0].result(5) == 1 and futures[1].result(5), "stop answered the calls sent before it"
    a.add(1)
    with pytest.raises(RuntimeError, match="add"):
        a.stop()
    live = "SELECT count(*) AS n FROM fg.workers WHERE array_has(ops, 'Counter2') AND alive"
    with p.actor("d", fg.op(Counter, name="Counter2")) as b:
        pid = b.pid().result(30)
        # fg.workers follows node beats: the row lands within a beat or two
        assert wait_until(lambda: p.sql(live).to_pylist() == [{"n": 1}], 10), (
            "the actor's process is a worker"
        )
    wait_until(lambda: not alive(pid), 30)
    wait_until(lambda: p.sql(live).to_pylist() == [{"n": 0}])


def test_idle_stop_only_after_a_checkpoint(p):
    a = p.actor("c", fg.op(Counter, resume="resume"), idle="1s")
    pid = a.pid().result(30)
    a.add(1).result(30)
    with pytest.raises(AssertionError):
        wait_until(lambda: not alive(pid), 3)
    a.save().result(30)
    wait_until(lambda: not alive(pid), 10)
    keep = p.actor("k", fg.op(Counter, name="Keep"), idle=None)
    kpid = keep.pid().result(30)
    with pytest.raises(AssertionError):
        wait_until(lambda: not alive(kpid), 3)


def test_calls_in_flight_take_no_thread_each(p, monkeypatch):
    a = p.actor("t", fg.op(Counter, name="Threads"), idle="10s")
    a.add(0).result(30)
    started, start = [], threading.Thread.start
    monkeypatch.setattr(threading.Thread, "start", lambda t: (started.append(t), start(t))[1])
    sent = [a.add(1) for _ in range(300)]
    assert sent[-1].result(30) == 300
    assert len(started) <= 3, "one thread waits for an idle actor's last call"


def test_a_handle_keeps_only_the_calls_stop_still_needs(p):
    a = p.actor("m", fg.op(Counter, name="Kept"))
    for _ in range(300):
        last = a.add(1)
    assert last.result(30) == 300 and a.add(0).result(30) == 300
    assert len(a._sent) <= 2, "answered calls are not held"
    r = p.actor("r", fg.op(Counter, name="Resumed", resume="resume"))
    for _ in range(300):
        r.add(1)
    r.save().result(30)
    assert r.add(1).result(30) == 301 and len(r._sent) <= 2, "only the calls since the last checkpoint"
    pytest.raises(RuntimeError, r.stop).match("would be lost: add")


def test_one_handle_drives_an_actor(p, reopen, tmp_path):
    a = counter(p)
    a.add(1).result(30)
    other = start_script(reopen + DRIVE, tmp_path / "other", {"PYTHONPATH": os.path.dirname(__file__)})
    assert other.wait(30) != 0, "a second driving handle is refused"
    assert p.sql("SELECT count(*) AS n FROM c").to_pylist() == [{"n": 1}], "readers of the log are not"


@pytest.mark.cluster_only
def test_calls_go_straight_to_the_node_and_relay_when_unreachable(p, monkeypatch):
    a = counter(p)
    assert a.add(1).result(30) == 1
    monkeypatch.setenv("FG_TEST_BLOCK_NODE_PORT", "1")
    assert a.add(1).result(30) == 2, "calls relay through the coordinator"


def test_count_k_actor_runs_every_call_on_every_rank(p, tmp_path):
    log = str(tmp_path / "log")
    op = fg.op(Counter, init={"log": log}, resume="resume")
    p.worker("ranks", ops=[op], count=2)
    a = p.actor("c", op)
    assert a.add(3).result(30) == 3, "rank 0 replies"
    wait_until(lambda: lines(log).count("init:0") == 2, 30)  # rank 1 runs it too, maybe after
    os.kill(a.pid().result(30), signal.SIGKILL)
    wait_until(lambda: lines(log).count("init:0") == 4, 30)


class Rank:
    """Records the rank environment it starts with."""

    def __init__(self, log: str):
        names = ("RANK", "WORLD_SIZE", "PEERS")
        with open(log, "a") as f:
            f.write(json.dumps({k: os.environ.get(k) for k in names}) + "\n")

    def rank(self) -> int:
        return int(os.environ["RANK"])


def test_count_k_actor_ranks_are_a_rank_group(p, tmp_path):
    log = str(tmp_path / "log")
    op = fg.op(Rank, init={"log": log})
    p.worker("ranks", ops=[op], count=2)
    assert p.actor("r", op).rank().result(30) == 0, "rank 0 replies"

    def records():
        return [json.loads(x) for x in pathlib.Path(log).read_text().splitlines()]

    wait_until(lambda: os.path.exists(log) and len(records()) == 2, 30)
    recs = sorted(records(), key=lambda r: r["RANK"])
    assert [(r["RANK"], r["WORLD_SIZE"]) for r in recs] == [("0", "2"), ("1", "2")]
    assert recs[0]["PEERS"] and recs[0]["PEERS"] == recs[1]["PEERS"], "every rank sees the group"


def test_cancel_fails_calls_in_flight_and_a_dead_client_leaves_calls_committed(p, reopen, tmp_path):
    code = reopen + DRIVE.replace(".result(30)", ".result(30), flush=True)").replace(
        "p.actor", "print(p.actor"
    )
    script = start_script(
        code + "import os\nos._exit(9)\n", tmp_path / "client", {"PYTHONPATH": os.path.dirname(__file__)}
    )
    assert script.stdout.readline().strip() == "1"
    script.wait(30)
    wait_until(lambda: p.sql("SELECT count(*) AS n FROM c").to_pylist() == [{"n": 1}], 30)
    a, flag = counter(p, "d"), tmp_path / "flag"
    assert a.add(1).result(30) == 1
    slow = a.wait(str(flag))
    # only a checkpoint reply commits before it returns; other log rows commit within an interval
    wait_until(lambda: p.sql("SELECT count(*) AS n FROM d").to_pylist() == [{"n": 1}], 30)
    [job] = p.sql("SELECT id FROM fg.jobs WHERE status = 'running'").to_pylist()
    p.job(job["id"]).cancel()
    with pytest.raises(RuntimeError, match="cancelled"):
        within(slow.result, 30)
    assert p.sql("SELECT method FROM d").to_pylist() == [{"method": "add"}], "answered calls stay"


def test_a_batch_answers_each_call_with_its_own_value_or_error(p):
    a = p.actor("c", fg.op(Counter, init={"log": ""}, retries=1))  # `fail` adds 1000, then raises
    got = [a.add(1), a.fail("line one\nline two"), a.fail("x"), a.add(1)]
    assert got[0].result(30) == 1 and got[3].result(30) == 2002
    with pytest.raises(ValueError) as e:
        got[1].result(30)
    assert str(e.value) == "line one\nline two", "a multi-line message comes back whole"
    fails = [a.fail(str(i)) for i in range(100)] + [a.add(1)]
    for i, f in enumerate(fails[:-1]):
        with pytest.raises(ValueError, match=f"^{i}$"):
            f.result(30)
    assert fails[-1].result(30) == 102003
    a.stop()
    rows = p.sql("SELECT seq, error FROM c ORDER BY seq").to_pylist()
    assert [r["seq"] for r in rows] == list(range(105)) and "line one\nline two" in rows[1]["error"]
