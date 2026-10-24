"""Actors (design 3.11): `p.actor`, method calls as Futures, the call log, replay and rewind,
recovery through `resume=`, DDP groups and the lifecycle."""

import dataclasses
import inspect
import os
import pathlib
import random
import shutil
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Iterable

import pytest

import fieldgraph as fg
from conftest import MODES, Cluster, rows, wait_for


@dataclasses.dataclass
class State:
    total: int


class Counter:
    """`add(x)` returns the running total; `save()` returns the state (`resume=`)."""

    def __init__(self, ec: str, state: State | None = None):
        self.ec = ec
        self.total = state.total if state else 0
        self._line("init", self.total)

    def _line(self, *parts):
        with open(self.ec, "a") as f:
            f.write(" ".join(str(p) for p in [os.environ.get("RANK", "0"), *parts, os.getpid()]) + "\n")

    def add(self, x):
        self._line("add", x)
        self.total += x
        return self.total

    def save(self) -> State:
        self._line("save")
        return State(self.total)

    def boom(self):
        self._line("boom")
        raise ValueError("boom")

    def wait_file(self, path):
        self._line("wait", path)
        while not os.path.exists(path):
            time.sleep(0.01)
        return "ok"

    def slow(self, x, seconds=0.05):
        self._line("slow-start", x, time.time())
        time.sleep(seconds)
        self._line("slow-end", x, time.time())
        return x

    def nothing(self):
        return None

    def length(self, text):
        return len(text)

    def rand(self):
        self._line("rand")
        return random.random()

    def print_it(self, msg):
        print(msg)
        return msg

    def rank(self):
        return int(os.environ.get("RANK", "0"))

    def die(self):
        self._line("die")
        os._exit(1)

    def nap_once(self, flag, seconds):
        """Sleeps the first time only (the flag file remembers)."""
        self._line("nap")
        if not os.path.exists(flag):
            open(flag, "w").close()
            time.sleep(seconds)
        return "awake"

    def all_reduce(self):
        import torch
        import torch.distributed as dist

        if not dist.is_initialized():
            dist.init_process_group("gloo")
        t = torch.tensor([float(dist.get_rank())])
        dist.all_reduce(t)
        self._line("reduced", t.item(), os.environ.get("FG_HOST_ID", ""))
        return t.item()


def ec_lines(path, kind=None):
    if not os.path.exists(path):
        return []
    lines = [ln.split() for ln in open(path).read().splitlines()]
    return [ln for ln in lines if kind is None or ln[1] == kind]


@pytest.fixture
def ec(tmp_path):
    return str(tmp_path / "ec.txt")


def counter(ec, **kw):
    """The toy op; named after its EC file, so tests that differ only in `init` do not clash."""
    kw.setdefault("name", op_name(ec))
    return fg.op(Counter, init={"ec": ec}, resume="state", **kw)


def op_name(ec):
    return "Counter_" + pathlib.Path(ec).parent.name.replace("-", "_").replace("[", "_").replace("]", "")


# ── API ─────────────────────────────────────────────────────────────────────


def test_idle_is_keyword_only_with_default_ten_minutes(p, ec):
    op = counter(ec)
    with pytest.raises(TypeError):
        p.actor("a", op, "10m")
    assert inspect.signature(fg.Project.actor).parameters["idle"].default == "10m"


def test_p_actor_starts_nothing(p, ec):
    t = p.actor("acc", counter(ec))
    assert ec_lines(ec) == []
    assert rows(p, "SELECT id FROM fg.jobs WHERE name = 'acc'") == []
    assert t.add(1).result() == 1
    assert len(rows(p, "SELECT id FROM fg.jobs WHERE name = 'acc'")) == 1
    t.stop()


class Gen:
    def walk(self):
        yield 1


class WithStop:
    def stop(self):
        pass


class WithEnter:
    def __enter__(self):
        return self


class Callable_:
    """A class `fg.op` takes `by=` and `stream=` on (its `__call__` reads a stream)."""

    def __call__(self, rows: Iterable[dict]) -> int:
        return 0


class AsyncCallable:
    async def __call__(self, x: int) -> int:
        return x


def plain(x):
    return x


@pytest.mark.parametrize(
    "make, match",
    [
        (lambda: fg.op(plain), "wraps a class"),
        (lambda: fg.op(AsyncCallable, batch=fg.Batch(), name="ab"), "batch="),
        (lambda: fg.op(Callable_, by="k", name="cb"), "by="),
        (lambda: fg.op(Callable_, stream=["rows"], name="cs"), "stream="),
        (lambda: fg.op(AsyncCallable, store=False, name="as"), "store=False"),
        (lambda: fg.op(AsyncCallable, concurrency=2, name="ac"), "concurrency"),
        (lambda: fg.op(Gen), "walk is a generator"),
        (lambda: fg.op(WithStop), "defines stop"),
        (lambda: fg.op(WithEnter), "defines __enter__"),
    ],
)
def test_definition_errors_at_p_actor(p, ec, make, match):
    op = make()
    with pytest.raises(ValueError, match=match):
        p.actor("bad", op)
    assert ec_lines(ec) == []


@pytest.mark.parametrize("idle", ["10", "ten minutes", "-1m", 10])
def test_malformed_idle(p, ec, idle):
    with pytest.raises(ValueError, match="idle"):
        p.actor("a", counter(ec), idle=idle)


def test_a_name_of_another_table_is_an_error(p, ec):
    p.table("taken", [{"id": "a"}])
    with pytest.raises(ValueError, match="not an actor's call log"):
        p.actor("taken", counter(ec))


# ── calls ───────────────────────────────────────────────────────────────────


def test_a_call_returns_a_future_at_once(p, ec, tmp_path):
    t = p.actor("w", counter(ec))
    t.add(0).result()  # started
    flag = tmp_path / "go"
    start = time.monotonic()
    f = t.wait_file(str(flag))
    assert time.monotonic() - start < 0.1
    with pytest.raises(TimeoutError):
        f.result(timeout=0.2)
    flag.write_text("")
    assert f.result() == "ok"
    assert len(ec_lines(ec, "wait")) == 1
    t.stop()


@dataclasses.dataclass
class Report:
    name: str
    file: pathlib.Path


class Writer:
    def __init__(self, out: str):
        self.out = out

    def write(self, text):
        path = pathlib.Path(self.out) / "r.txt"
        path.write_text(text)
        return Report("r", path)


def test_files_in_a_reply_come_back_as_paths(p, tmp_path):
    t = p.actor("writer", fg.op(Writer, init={"out": str(tmp_path)}, name=f"Writer_{tmp_path.name}"))
    r = t.write("hello").result()
    assert isinstance(r.file, pathlib.Path) and r.file.read_text() == "hello"
    t.stop()


def test_a_method_that_raises_keeps_the_state(p, ec):
    t = p.actor("r", counter(ec))
    assert t.add(1).result() == 1
    with pytest.raises(ValueError, match="boom"):
        t.boom().result()
    assert t.add(1).result() == 2
    t.stop()
    assert len(ec_lines(ec, "init")) == 1
    errs = rows(p, "SELECT _id, error_type FROM fg.errors WHERE op = ?", [op_name(ec)])
    assert errs == [{"_id": "1", "error_type": "ValueError"}]
    log = rows(p, "SELECT _id, method, reply FROM r ORDER BY _pos")
    assert [r["method"] for r in log] == ["add", "boom", "add"]
    assert log[1]["reply"] is None


def test_calls_run_in_order_one_at_a_time(p, ec):
    t = p.actor("o", counter(ec))
    fs = [t.add(i) for i in range(200)]
    assert [f.result() for f in fs] == [sum(range(i + 1)) for i in range(200)]
    assert [int(ln[2]) for ln in ec_lines(ec, "add")] == list(range(200))
    t.stop()


def test_slow_calls_never_overlap(p, ec):
    t = p.actor("s", counter(ec))
    fs = [t.slow(i, 0.02) for i in range(10)]
    [f.result() for f in fs]
    t.stop()
    starts = [float(ln[3]) for ln in ec_lines(ec, "slow-start")]
    ends = [float(ln[3]) for ln in ec_lines(ec, "slow-end")]
    assert all(ends[i] <= starts[i + 1] for i in range(9))


def test_the_call_log_is_a_table(p, ec):
    t = p.actor("lg", counter(ec))
    for i in range(10):
        t.add(i)
    t.stop()
    got = rows(p, "SELECT _id, method, _job FROM lg ORDER BY _pos")
    assert [r["_id"] for r in got] == [str(i) for i in range(10)]
    assert {r["method"] for r in got} == {"add"}
    job = rows(p, "SELECT id FROM fg.jobs WHERE name = 'lg'")[0]["id"]
    assert {r["_job"] for r in got} == {job}
    assert rows(p, "SELECT args.x AS x, reply.value AS v FROM lg WHERE _id = '3'") == [{"x": 3, "v": 6}]


def test_a_node_reads_the_log_at_its_committed_version(p, ec):
    t = p.actor("rd", counter(ec))
    for i in range(5):
        t.add(i).result()
    t.save().result()  # a resume= reply commits before it returns
    v = p.view("rd_v", "SELECT * FROM rd")
    job = p.run(v).wait()
    assert job.status == "succeeded", job._error
    assert len(rows(p, "SELECT _id FROM rd_v")) == 6
    inputs = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])[0]["inputs"]
    assert [i["table"] for i in inputs] == ["rd"]
    t.stop()


def test_at_most_64_unanswered_calls(p, ec, tmp_path):
    t = p.actor("q", counter(ec))
    t.add(0).result()
    flag = tmp_path / "go"
    fs = [t.wait_file(str(flag)) for _ in range(64)]
    sent = threading.Event()

    def more():
        fs.append(t.add(1))
        sent.set()

    th = threading.Thread(target=more)
    th.start()
    assert not sent.wait(1.0)
    flag.write_text("")
    assert sent.wait(30)
    th.join()
    assert [f.result() for f in fs[-1:]] == [1]
    t.stop()


# ── replay, rewind, recovery ────────────────────────────────────────────────


def script(p, name, ec, calls, *, resume=True, stop=True, op=None):
    op = op or (counter(ec) if resume else fg.op(Counter, init={"ec": ec}, name=op_name(ec) + "_nr"))
    t = p.actor(name, op)
    out = []
    for c in calls:
        out.append(t.save() if c == "save" else t.add(c))
    got = [f.result() for f in out]
    if stop:
        t.stop()
    return got


def test_a_rerun_with_the_same_calls_is_all_hits(p, ec):
    calls = list(range(100))
    first = script(p, "h", ec, calls)
    n = len(ec_lines(ec))
    again = script(p, "h", ec, calls)
    assert again == first
    assert len(ec_lines(ec)) == n


def run1_calls():
    return [1] * 50 + ["save"] + [1] * 49  # 100 calls, save at 50


def test_a_rerun_past_the_log_catches_up_from_the_last_resume_value(p, ec, tmp_path):
    script(p, "c", ec, run1_calls())
    before = len(ec_lines(ec, "add"))
    got = script(p, "c", ec, run1_calls() + [2] * 10)
    assert len(ec_lines(ec, "add")) - before == 49 + 10
    ec2 = str(tmp_path / "ec2")
    fresh = script(p, "c_fresh", ec2, run1_calls() + [2] * 10, op=counter(ec2, name=op_name(ec) + "_2"))
    assert got == fresh


def test_a_different_call_rewinds(p, ec, tmp_path):
    script(p, "rw", ec, run1_calls())
    job1 = rows(p, "SELECT id FROM fg.jobs WHERE name = 'rw' ORDER BY submitted")[0]["id"]
    run2 = run1_calls()
    run2[70] = 5
    before = ec_lines(ec, "add")
    script(p, "rw", ec, run2)
    after = ec_lines(ec, "add")[len(before) :]
    assert len(after) == 19 + 30
    ec2 = str(tmp_path / "ec2")
    script(p, "rw_fresh", ec2, run2, op=counter(ec2, name=op_name(ec) + "_2"))
    q = "SELECT _id, _pos, method, reply FROM {} ORDER BY _pos"
    assert rows(p, q.format("rw")) == rows(p, q.format("rw_fresh"))
    old = rows(p, f"SELECT _id FROM rw FOR VERSION AS OF '{job1}'")
    assert len(old) == 100


def test_a_changed_init_is_a_rewind_at_row_zero(p, ec):
    script(p, "ik", ec, [1, 2, 3])
    n = len(ec_lines(ec, "add"))
    op = fg.op(Counter, init={"ec": ec, "state": State(100)}, resume="state", name=op_name(ec) + "_100")
    got = script(p, "ik", ec, [1, 2, 3], op=op)
    assert got == [101, 103, 106]
    assert len(ec_lines(ec, "add")) - n == 3


def test_without_resume_catch_up_replays_from_init(p, ec):
    script(p, "nr", ec, run1_calls(), resume=False)
    inits = len(ec_lines(ec, "init"))
    before = len(ec_lines(ec, "add"))
    script(p, "nr", ec, run1_calls() + [2] * 10, resume=False)
    assert len(ec_lines(ec, "init")) == inits + 1
    assert len(ec_lines(ec, "add")) - before == 99 + 10


def test_catch_up_keeps_logged_replies(p, ec):
    t = p.actor("rnd", counter(ec))
    t.save().result()
    vals = [t.rand().result() for _ in range(5)]
    t.stop()
    t = p.actor("rnd", counter(ec))
    t.save().result()
    for _ in range(4):
        t.rand().result()
    t.add(1).result()  # diverges at 5: catch-up reruns rand 1..4
    t.stop()
    log = rows(p, "SELECT reply.value AS v FROM rnd ORDER BY _pos")
    assert [r["v"] for r in log[1:5]] == vals[:4]


def test_a_resume_reply_commits_before_it_returns(p, ec, monkeypatch):
    t = p.actor("cm", counter(ec))
    t.add(1).result()
    t.save().result()
    assert len(rows(p, "SELECT _id FROM cm WHERE method = 'save'")) == 1
    t.stop()


# ── lifecycle ───────────────────────────────────────────────────────────────


def jobs_of(p, name):
    return rows(p, "SELECT id, status FROM fg.jobs WHERE name = ? ORDER BY submitted", [name])


def test_idle_stops_and_the_next_call_restarts(p, ec):
    t = p.actor("idle", counter(ec), idle="1s")
    t.add(1).result()
    t.save().result()
    t.add(1).result()
    wait_for(lambda: jobs_of(p, "idle")[0]["status"] == "succeeded", 30, "idle stop")
    assert t.add(1).result() == 3
    assert len(jobs_of(p, "idle")) == 2
    assert ec_lines(ec, "init")[-1][2] == "1"  # restored from the save
    t.stop()


def test_stop_answers_the_calls_sent_before(p, ec):
    t = p.actor("st", counter(ec))
    fs = [t.slow(i, 0.02) for i in range(20)]
    t.stop()
    assert [f.result() for f in fs] == list(range(20))
    wait_for(lambda: jobs_of(p, "st")[0]["status"] == "succeeded", 30, "the job's end")
    assert t.add(1).result() == 1
    assert len(jobs_of(p, "st")) == 2
    t.stop()


def test_with_calls_stop(p, ec):
    with p.actor("wi", counter(ec)) as t:
        t.add(1).result()
    wait_for(lambda: jobs_of(p, "wi")[0]["status"] == "succeeded", 30, "the job's end")
    with pytest.raises(KeyError):
        with p.actor("wi2", counter(ec)) as t:
            t.add(1).result()
            raise KeyError("inside")
    wait_for(lambda: jobs_of(p, "wi2")[0]["status"] == "succeeded", 30, "the job's end")


def test_cancel_fails_the_calls_in_flight(p, ec):
    t = p.actor("cn", counter(ec))
    t.add(0).result()
    fs = [t.slow(i, 0.3) for i in range(10)]
    job = jobs_of(p, "cn")[0]["id"]
    p.job(job).cancel()
    p.job(job).wait()
    assert p.job(job).status == "cancelled"
    outcomes = []
    for f in fs:
        try:
            f.result(timeout=30)
            outcomes.append("ok")
        except Exception:  # noqa: BLE001 - cancelled calls fail
            outcomes.append("failed")
    # The calls answered before the cancel stand; every later one fails, and none runs again.
    first = outcomes.index("failed")
    assert first <= 2 and outcomes[first:] == ["failed"] * (10 - first), outcomes
    assert len(jobs_of(p, "cn")) == 1


def test_idle_is_in_no_key(p, ec):
    t = p.actor("ik2", counter(ec), idle="1m")
    [t.add(i) for i in range(3)][-1].result()
    t.stop()
    n = len(ec_lines(ec))
    t = p.actor("ik2", counter(ec), idle="5m")
    [t.add(i) for i in range(3)][-1].result()
    t.stop()
    assert len(ec_lines(ec)) == n
    keys = rows(p, "SELECT DISTINCT call_key FROM fg.calls WHERE op = ?", [op_name(ec)])
    assert len(keys) == 1


def test_history_in_system_tables(p, ec):
    t = p.actor("hs", counter(ec))
    t.print_it("hello from the actor").result()
    assert t.add(2).result() == 2  # an int reply after a str one
    t.stop()
    job = jobs_of(p, "hs")[0]["id"]
    calls = rows(p, "SELECT id, cursor FROM fg.calls WHERE job = ?", [job])
    assert len({c["id"] for c in calls}) == 1
    assert '"offset":2' in calls[-1]["cursor"].replace(" ", "")
    logs = rows(p, "SELECT line FROM fg.logs WHERE job = ?", [job])
    assert any("hello from the actor" in r["line"] for r in logs)


# ── DDP ─────────────────────────────────────────────────────────────────────


def test_a_ddp_actor_runs_every_call_on_every_rank(p, ec):
    """`count=4`: one instance per rank, every call on every rank, rank 0 replies."""
    op = counter(ec)
    p.worker("ranks", ops=[op], count=4)
    t = p.actor("ddp", op)
    assert [t.rank().result() for _ in range(3)] == [0, 0, 0]
    for i in range(5):
        t.add(i)
    assert t.add(0).result() == 10
    t.stop()
    inits = ec_lines(ec, "init")
    assert sorted(ln[0] for ln in inits) == ["0", "1", "2", "3"]
    for r in "0123":
        assert [ln[2] for ln in ec_lines(ec, "add") if ln[0] == r] == ["0", "1", "2", "3", "4", "0"]
    # `count` is in the op key (design §1 rule 5): fg.calls shows the key fg.ops records.
    name = op_name(ec)
    calls = {r["op_key"] for r in rows(p, "SELECT op_key FROM fg.calls WHERE op = ?", [name])}
    ops = {r["op_key"] for r in rows(p, "SELECT op_key FROM fg.ops WHERE name = ?", [name])}
    assert len(calls) == 1 and calls == ops, (calls, ops)


def test_methods_with_replies_of_different_types_replay(p, ec):
    def run():
        t = p.actor("mix", counter(ec))
        got = [
            t.print_it("text").result(),
            t.add(2).result(),
            t.print_it(["a", 1]).result(),
            t.save().result(),
        ]
        t.stop()
        return got

    first = run()
    n = len(ec_lines(ec))
    assert run() == first == ["text", 2, ["a", 1], State(2)]
    assert len(ec_lines(ec)) == n
    # SQL sees the type the log met first; the int reply after it is kept whole, unread by SQL.
    assert rows(p, "SELECT reply.value AS v FROM mix ORDER BY _pos")[:2] == [{"v": "text"}, {"v": None}]


# ── on a local cluster: processes, crashes, other clients ───────────────────

TESTS = str(pathlib.Path(__file__).parent)


@pytest.fixture
def cluster(tmp_path):
    made = []

    def make(nodes=("h1",), **env):
        c = Cluster(tmp_path / f"cluster{len(made)}", **env)
        made.append(c)
        for h in nodes:
            c.node(h)
        return c

    yield make
    for c in made:
        c.close()


def pids(p, name="default"):
    return {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE name = ? AND alive", [name])}


def client_script(c, project, body, tmp_path):
    """Another client process on the cluster; its stdout lines."""
    src = tmp_path / f"client_{len(list(tmp_path.glob('client_*')))}.py"
    src.write_text(
        textwrap.dedent(
            f"""
            import sys
            sys.path.insert(0, {TESTS!r})
            import fieldgraph as fg
            from test_actors import counter, State
            p = fg.project({project!r}, cluster={c.address!r})
            """
        )
        + textwrap.dedent(body)
    )
    return subprocess.Popen(
        [sys.executable, str(src)],
        env={**os.environ, "FG_CA": c.ca},
        stdout=subprocess.PIPE,
        stdin=subprocess.PIPE,
        text=True,
    )


def test_one_handle_drives_an_actor(cluster, tmp_path, monkeypatch, ec):
    c = cluster()
    p = c.project(monkeypatch)
    first = client_script(
        c,
        p.name,
        f"""
        t = p.actor("one", counter({ec!r}))
        print(t.add(1).result(), flush=True)
        sys.stdin.readline()
        """,
        tmp_path,
    )
    assert first.stdout.readline().strip() == "1"
    t = p.actor("one", counter(ec))
    with pytest.raises(fg.PermissionDenied, match="another handle, from client " + os.uname().nodename):
        t.add(1).result()
    first.kill()
    first.wait()
    t2 = p.actor("one", counter(ec))
    # Its call 0 is the logged one: a hit.
    assert wait_for(lambda: _try(lambda: t2.add(1).result()), 60, "the second handle to drive") == 1
    assert t2.add(1).result() == 2
    t2.stop()


def test_a_client_that_reaches_the_node_never_relays(cluster, monkeypatch, ec):
    """The code bundle upload, the actor's calls and a query all go straight to the node."""
    c = cluster(FG_LOG="warn,fg_jobs=info")
    p = c.project(monkeypatch)
    t = p.actor("near", counter(ec))
    assert t.add(1).result() == 1
    t.stop()
    assert len(rows(p, "SELECT _id FROM near")) == 1
    assert not [ln for ln in c.server.lines if "relaying" in ln]


def _try(f):
    try:
        return f()
    except fg.PermissionDenied:
        return None


def test_a_killed_process_resends_without_duplicates(cluster, monkeypatch, ec):
    c = cluster()
    p = c.project(monkeypatch)
    t = p.actor("crash", counter(ec))
    t.add(0).result()
    fs = [t.save() if i % 100 == 99 else t.add(1) for i in range(1, 1000)]
    victim = wait_for(lambda: next((int(ln[-1]) for ln in ec_lines(ec, "add")[550:]), None), 120, "call 550")
    os.kill(victim, 9)
    got = [f.result(timeout=180) for f in fs]
    t.stop()
    adds = [g for g in got if not isinstance(g, State)]
    assert adds == list(range(1, 990))
    ids = [r["_id"] for r in rows(p, "SELECT _id FROM crash ORDER BY _pos")]
    assert ids == [str(i) for i in range(1000)]
    job = jobs_of(p, "crash")[0]["id"]
    attempts = rows(p, "SELECT DISTINCT id, attempt FROM fg.calls WHERE job = ?", [job])
    assert len({a["id"] for a in attempts}) == 1 and max(a["attempt"] for a in attempts) >= 2


def test_a_killed_node_restarts_the_actor(cluster, monkeypatch, ec):
    c = cluster(())
    node = c.node("h1")
    p = c.project(monkeypatch)
    t = p.actor("nodecrash", counter(ec))
    t.add(0).result()
    fs = [t.save() if i % 100 == 99 else t.add(1) for i in range(1, 1000)]
    wait_for(lambda: len(ec_lines(ec, "add")) > 550, 120, "call 550")
    node.kill()
    c.node("h2")
    got = [f.result(timeout=300) for f in fs]
    t.stop()
    assert [g for g in got if not isinstance(g, State)] == list(range(1, 990))
    ids = [r["_id"] for r in rows(p, "SELECT _id FROM nodecrash ORDER BY _pos")]
    assert ids == [str(i) for i in range(1000)]


def test_retries_are_attempts_per_call(cluster, monkeypatch, ec):
    c = cluster()
    p = c.project(monkeypatch)
    t = p.actor("dies", counter(ec, retries=2))
    assert t.add(1).result() == 1
    with pytest.raises(Exception, match="failed 2 times"):
        t.die().result(timeout=120)
    assert len(ec_lines(ec, "die")) == 2
    assert t.add(1).result() == 2
    t.stop()
    errs = rows(p, "SELECT attempt FROM fg.errors WHERE op = ? AND _id = '1' ORDER BY attempt", [op_name(ec)])
    assert [e["attempt"] for e in errs] == [1, 2]


def test_a_call_past_its_timeout_is_retried(cluster, monkeypatch, ec, tmp_path):
    c = cluster()
    p = c.project(monkeypatch)
    t = p.actor("naps", counter(ec, timeout=1))
    assert t.nap_once(str(tmp_path / "napped"), 5).result(timeout=120) == "awake"
    assert len(ec_lines(ec, "nap")) == 2
    t.stop()


def test_a_client_that_dies_leaves_its_calls_committed(cluster, tmp_path, monkeypatch, ec):
    c = cluster()
    p = c.project(monkeypatch)
    other = client_script(
        c,
        p.name,
        f"""
        t = p.actor("orphan", counter({ec!r}))
        fs = [t.add(1) for _ in range(100)]
        print(fs[-1].result(), flush=True)
        sys.stdin.readline()
        """,
        tmp_path,
    )
    assert other.stdout.readline().strip() == "100"
    other.kill()
    other.wait()
    wait_for(lambda: len(rows(p, "SELECT _id FROM orphan")) == 100, 60, "100 committed calls")


def test_idle_none_and_the_worker_idle_time_keep_the_actor(cluster, monkeypatch, ec):
    c = cluster(FG_WORKER_IDLE_MS="1000")
    p = c.project(monkeypatch)
    keep = p.actor("keep", counter(ec), idle=None)
    keep.add(1).result()
    before = pids(p)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        assert jobs_of(p, "keep")[0]["status"] == "running"
        assert pids(p) == before
        time.sleep(0.5)
    keep.stop()


def test_stop_ends_the_job_and_its_processes(cluster, monkeypatch, ec):
    c = cluster(FG_WORKER_IDLE_MS="600000")
    p = c.project(monkeypatch)
    t = p.actor("frees", counter(ec))
    t.add(1).result()
    t.save().result()
    assert pids(p)
    t.stop()
    wait_for(lambda: jobs_of(p, "frees")[0]["status"] == "succeeded", 30, "the job's end")
    wait_for(lambda: not pids(p), 30, "its processes to exit")
    assert t.add(1).result() == 2
    assert ec_lines(ec, "init")[-1][2] == "1"  # restored from the save, in a new job
    t.stop()


def test_a_ddp_actor_over_two_nodes(cluster, monkeypatch, ec):
    c = cluster(("h1", "h2"))
    p = c.project(monkeypatch)
    op = counter(ec)
    p.worker("ranks", ops=[op], count=4, cpu=3)
    t = p.actor("ddp2", op)
    assert t.all_reduce().result(timeout=120) == 6.0
    assert [t.add(i).result() for i in range(3)] == [0, 1, 3]
    hosts = rows(p, "SELECT host, count(*) AS n FROM fg.workers WHERE name = 'ranks' AND alive GROUP BY host")
    assert sorted(r["n"] for r in hosts) == [2, 2]
    reduced = ec_lines(ec, "reduced")
    assert sorted(ln[0] for ln in reduced) == ["0", "1", "2", "3"] and {ln[2] for ln in reduced} == {"6.0"}
    t.stop()


def test_a_dead_rank_restarts_the_whole_group(cluster, monkeypatch, ec):
    c = cluster()
    p = c.project(monkeypatch)
    op = counter(ec)
    p.worker("ranks", ops=[op], count=4)
    t = p.actor("group", op)
    assert t.add(1).result() == 1
    t.save().result()
    before = {ln[0]: ln[-1] for ln in ec_lines(ec, "init")}
    os.kill(int(before["2"]), 9)
    assert t.add(1).result(timeout=120) == 2
    after = {ln[0]: ln[-1] for ln in ec_lines(ec, "init")[4:]}
    assert sorted(after) == ["0", "1", "2", "3"]
    assert not set(after.values()) & set(before.values())
    t.stop()


def test_a_token_of_another_project_reaches_no_actor(tmp_path, monkeypatch, ec):
    from test_auth import token

    c = Cluster(tmp_path / "auth")
    try:
        node_tok = token(c, "--node", "--hosts", "cpu")
        node = c.node("h1", FG_TOKEN=node_tok)
        ta, tb = token(c, "--project", "pa"), token(c, "--project", "pb")
        monkeypatch.setenv("FG_CA", c.ca)
        monkeypatch.setenv("FG_TOKEN", ta)
        pa = fg.project("pa", cluster=c.address)
        t = pa.actor("guarded", counter(ec))
        assert t.add(1).result() == 1
        n = len(ec_lines(ec))
        addr = node.line_containing("peers to ").split("peers to ")[1].split(",")[0]
        from fieldgraph import _native

        # Its data port answers a token instead of a data ticket with an error alone.
        with pytest.raises(fg.PermissionDenied):
            _native.Client("pa", addr, pathlib.Path(c.ca).read_text(), tb, str(tmp_path / "cache"))
        monkeypatch.setenv("FG_TOKEN", tb)
        with pytest.raises(fg.PermissionDenied):
            fg.project("pa", cluster=c.address).actor("guarded", counter(ec)).add(1).result()
        assert len(ec_lines(ec)) == n
        t.stop()
    finally:
        c.close()


# ── commits behind the calls ────────────────────────────────────────────────


@pytest.fixture(params=MODES)
def slow_commits(request, cluster, tmp_path, monkeypatch):
    """A project whose node commits every 10 minutes only (FG_COMMIT_INTERVAL_MS)."""
    if request.param == "lc":
        return cluster(FG_COMMIT_INTERVAL_MS="600000").project(monkeypatch)
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "600000")
    return fg.project("slow", store=str(tmp_path / "slow-store"))


def test_calls_run_before_their_rows_commit(slow_commits, ec):
    p = slow_commits
    t = p.actor("ahead", counter(ec))
    assert [t.add(1).result() for _ in range(10)] == list(range(1, 11))
    assert _count(p, "ahead") == 0
    t.save().result()
    assert _count(p, "ahead") == 11  # a resume= reply commits with the rows before it
    t.stop()


def _count(p, table):
    try:
        return rows(p, f"SELECT count(*) AS n FROM {table}")[0]["n"]
    except Exception as e:  # noqa: BLE001 - a log with no commit yet is no table
        if "not found" in str(e) or "table" in str(e).lower():
            return 0
        raise


def test_kept_calls_are_bounded(slow_commits, ec, tmp_path):
    p = slow_commits
    t = p.actor("kept", counter(ec))
    t.add(0).result()
    payload = "x" * 1_000_000
    for _ in range(100):  # 100 MB of arguments: more than the 64 MB a handle keeps
        t.print_it(payload)
    assert t.add(1).result() == 1
    assert _count(p, "kept") > 0  # a full buffer made the node commit
    t.stop()


# ── use cases (design 9) ────────────────────────────────────────────────────


@dataclasses.dataclass
class EnvState:
    seed: int
    t: int
    pos: int


class Env:
    """An RL environment stepped from outside: reset(seed), step(action)."""

    def __init__(self, snapshot: EnvState | None = None):
        self.s = snapshot or EnvState(0, 0, 0)

    def reset(self, seed):
        self.s = EnvState(seed, 0, seed % 7)
        return self.s.pos

    def step(self, action):
        self.s.t += 1
        self.s.pos += action
        return {"obs": self.s.pos, "reward": float(-abs(self.s.pos)), "done": self.s.t >= 50}

    def snapshot(self) -> EnvState:
        return dataclasses.replace(self.s)


def test_rl_environments_logs_read_as_tables(p):
    env = fg.op(Env, resume="snapshot")
    names = []
    for run in range(2):
        actors = [p.actor(f"env_{run}_{i}", env) for i in range(4)]
        names += [f"env_{run}_{i}" for i in range(4)]
        for i, a in enumerate(actors):
            a.reset(seed=i)
        for step in range(50):
            fs = [a.step(1 if step % 2 else -1) for a in actors]
            [f.result() for f in fs]
        for a in actors:
            a.stop()
    union = " UNION ALL ".join(f"SELECT _id, '{n}' AS env, method FROM {n}" for n in names)
    v = p.view(
        "episodes", f"SELECT env || ':' || _id AS _id, env, method FROM ({union}) WHERE method = 'step'"
    )
    assert p.run(v).wait().status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM episodes") == [{"n": 400}]


@dataclasses.dataclass
class Files:
    contents: dict[str, str]


class Sandbox:
    """Tools an agent calls; `snapshot()` returns the directory (its `resume=` value)."""

    def __init__(self, root: str, ec: str, files: Files | None = None):
        self.root, self.ec = pathlib.Path(root), ec
        shutil.rmtree(self.root, ignore_errors=True)
        self.root.mkdir(parents=True)
        for name, text in (files.contents if files else {}).items():
            (self.root / name).write_text(text)

    def run(self, name, text):
        with open(self.ec, "a") as f:
            f.write(f"0 run {name} {os.getpid()}\n")
        (self.root / name).write_text(text)
        return sorted(x.name for x in self.root.iterdir())

    def snapshot(self) -> Files:
        return Files({x.name: x.read_text() for x in self.root.iterdir()})


def test_an_agent_tool_loop_replays_and_rewinds_to_its_snapshot(p, tmp_path, ec):
    box = fg.op(
        Sandbox, init={"root": str(tmp_path / "box"), "ec": ec}, resume="files", name=op_name(ec) + "_box"
    )

    def agent(diverge):
        t = p.actor("sandbox", box)
        for step in range(10):
            if step == 5:
                t.snapshot().result()
            name = f"s{step}" if not (diverge and step == 7) else "other"
            t.run(name, f"step {step}").result()
        t.stop()

    agent(False)
    n = len(ec_lines(ec))
    agent(False)
    assert len(ec_lines(ec)) == n  # all hits
    agent(True)
    reran = [ln[2] for ln in ec_lines(ec)[n:]]
    # restored from the snapshot at call 5 (s0..s4), call 6 (s5) runs again, then 7.. new
    assert reran[:2] == ["s5", "s6"] and reran[2] == "other"
    assert sorted(x.name for x in (tmp_path / "box").iterdir()) == sorted(
        [f"s{i}" for i in range(7)] + ["other", "s8", "s9"]
    )


@pytest.mark.sim
def test_a_client_that_cannot_reach_the_node_is_relayed(sim, ec):
    """On simulated machines the client is outside the fabric: it reaches the coordinator
    only, so its calls go through the coordinator's relay."""
    s = sim(1)
    p = s.project()
    t = p.actor("relayed", counter(ec))
    fs = [t.add(i) for i in range(100)]
    assert [f.result(timeout=120) for f in fs] == [sum(range(i + 1)) for i in range(100)]
    t.stop()
    job = jobs_of(p, "relayed")[0]["id"]
    assert len({r["id"] for r in rows(p, "SELECT id FROM fg.calls WHERE job = ?", [job])}) == 1
    assert len(rows(p, "SELECT _id FROM relayed")) == 100


def client_peak_kb(c, p, tmp_path, ec, n, size):
    """Peak RSS of a client sending `n` calls with `size`-byte arguments."""
    proc = client_script(
        c,
        p.name,
        f"""
        t = p.actor("bm{n}x{size}", counter({ec!r}))
        arg = "x" * {size}
        for i in range({n}):
            f = t.length(arg)
            if i % 1000 == 999:
                f.result()
        f.result()
        t.stop()
        print(next(l for l in open("/proc/self/status") if l.startswith("VmHWM")).split()[1], flush=True)
        """,
        tmp_path,
    )
    out, _ = proc.communicate(timeout=900)
    assert proc.returncode == 0
    return int(out.split()[-1])


def test_a_client_holds_bounded_memory(cluster, tmp_path, monkeypatch, ec):
    """300 and 3000 calls of 64 KB under 10-minute commits: unbounded, the larger run would
    keep 170 MB more; the kept calls are bounded (64 MB)."""
    c = cluster(FG_COMMIT_INTERVAL_MS="600000")
    p = c.project(monkeypatch)
    small, large = (client_peak_kb(c, p, tmp_path, ec, n, 64 << 10) for n in (300, 3000))
    assert large - small < 96 << 10, (small, large)


@pytest.mark.sim
def test_a_client_holds_bounded_memory_over_many_calls(cluster, tmp_path, monkeypatch, ec):
    """Peak RSS of a client sending 5k and 50k calls of 1 KB under 10-minute commits: the
    kept calls are bounded (64 MB), so the larger run peaks within 1.5x of the smaller."""
    c = cluster(FG_COMMIT_INTERVAL_MS="600000")
    p = c.project(monkeypatch)
    small, large = (client_peak_kb(c, p, tmp_path, ec, n, 1000) for n in (5_000, 50_000))
    assert large < 1.5 * small, (small, large)


def test_calls_go_straight_to_the_node(cluster, monkeypatch, ec):
    """A handle that reaches the node calls it directly: with the coordinator gone, calls
    still run and answer."""
    c = cluster()
    p = c.project(monkeypatch)
    t = p.actor("direct", counter(ec))
    assert t.add(1).result() == 1
    c.kill_server()
    assert [t.add(1).result(timeout=30) for _ in range(5)] == [2, 3, 4, 5, 6]
