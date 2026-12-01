"""Messy failures (docs/tests.md "Robustness: messy failures"): a hung worker, a worker killed
mid-batch, a full disk, a throttling store, two clients running one job, and a coordinator killed
while it commits a round. Calls are counted by the row ids each call appends to a log file."""

import ctypes
import errno
import itertools
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

import pytest
from conftest import Cluster, start_script, wait_until, within

import fieldgraph as fg

pytestmark = pytest.mark.mvp(5)

TESTS = str(Path(__file__).parent)
PERIODIC = re.compile(r"_coordinator\.lock|/_catalog/(snapshots/|head\.json)")
NOSPACE = ("No space left on device", "ENOSPC", "os error 28")


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().splitlines() if os.path.exists(log) else []


def rows(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return Path(f"/proc/{pid}/stat").read_text().split()[2] != "Z"


def errors(p, op: str) -> list[dict]:
    q = f"SELECT _id, error_type, message FROM fg.errors WHERE op = '{op}' ORDER BY _id"
    return p.sql(q).to_pylist()


def sevenfold(x: int) -> int:
    return 7 * x


def sevenfold_logged(x: int, log: str) -> int:
    note(log, str(x))
    return 7 * x


def slow_sevenfold(xs: list[int], log: str) -> list[int]:
    for x in xs:
        note(log, str(x))
    time.sleep(0.1 * len(xs))  # the work of a call, not a wait for a condition
    note(log + ".done", "\n".join(map(str, xs)))
    return [7 * x for x in xs]


def hangs_in_batch(xs: list[int], log: str) -> list[int]:
    note(log, f"{os.getpid()} {','.join(map(str, xs))}")
    if 2 in xs:
        r, _ = os.pipe()
        os.read(r, 1)  # hangs forever in a C call: only killing the process ends it
    return [10 * x for x in xs]


def dies_mid_batch(xs: list[int], log: str, how: str, died: str) -> list[int]:
    pid = os.getpid()
    note(log + ".batches", f"{pid} {','.join(map(str, xs))}")
    for x in xs:
        note(log, f"{pid} {x}")
        if x == 6 and not os.path.exists(died):
            note(died, str(pid))
            if how == "sigkill":
                os.kill(pid, signal.SIGKILL)
            ctypes.string_at(0)  # a segfault
    return [x + 100 for x in xs]


def test_a_hung_worker_is_timed_out_and_its_rows_retried(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(8))
    op = fg.op(hangs_in_batch, timeout=1.0, batch=fg.Batch(max_items=4, max_wait_ms=500))
    t["y"] = op(t.x, log)
    job = within(lambda: p.run(t.y).wait(50), deadline=55)
    assert job.status == "partial", "the job ends with the hung row failed"
    assert p.get(t.y) == [None if i == 2 else 10 * i for i in range(8)]
    calls = []
    for pid, xs in map(str.split, lines(log)):
        calls.append((int(pid), list(map(int, xs.split(",")))))
    first = next(xs for _, xs in calls if 2 in xs)
    assert len(first) > 1, f"row 2 hung inside a batch, so its siblings were at stake: {calls}"
    [e] = errors(p, "hangs_in_batch")
    assert e["_id"] == "2" and "imeout" in e["error_type"] + e["message"], e
    hung = {pid for pid, xs in calls if 2 in xs}
    wait_until(lambda: not any(alive(pid) for pid in hung), deadline=10)


@pytest.mark.parametrize("how", ["sigkill", "segfault"])
def test_a_worker_killed_mid_batch_retries_only_its_batch(p, tmp_path, how):
    log, died = str(tmp_path / "log"), str(tmp_path / "died")
    t = p.table("t", rows(16))
    t["y"] = fg.op(dies_mid_batch, batch=fg.Batch(max_items=4, max_wait_ms=500))(t.x, log, how, died)
    job = within(lambda: p.run(t.y).wait(50), deadline=55)
    assert job.status == "succeeded"
    assert p.get(t.y) == [i + 100 for i in range(16)]
    q = "SELECT count(*) AS n, count(DISTINCT _id) AS ids FROM t"
    assert p.sql(q).to_pylist() == [{"n": 16, "ids": 16}], "every row committed once"
    [dead] = lines(died)
    batches = [(pid, set(xs.split(","))) for pid, xs in map(str.split, lines(log + ".batches"))]
    batch = next(xs for pid, xs in batches if pid == dead and "6" in xs)
    assert len(batch) > 1, "the worker died in a batch, not on a lone row"
    ran = Counter(x for _, x in map(str.split, lines(log)))
    assert set(ran) == {str(i) for i in range(16)}
    rerun = {x for x, n in ran.items() if n > 1}
    assert rerun <= batch and max(ran.values()) == 2, f"only the dead batch reran once: {ran}"
    assert [pid for pid, x in map(str.split, lines(log)) if x == "6"][-1] != dead, "on a fresh worker"


DISK = """
import json, os, shutil, subprocess, sys
phase, root = sys.argv[1], sys.argv[2]
full = os.path.join(root, "full")
os.makedirs(full)
subprocess.run(["mount", "-t", "tmpfs", "-o", "size=32m,nr_inodes=4096", "tmpfs", full], check=True)
for var in ("TMPDIR", "XDG_CACHE_HOME"):
    os.makedirs(os.environ[var], exist_ok=True)
import fieldgraph as fg
from test_messy_failures import fill, sevenfold
p = fg.project("disk", store=os.path.join(full if phase == "store" else root, "store"))
t = p.table("t", [{"id": str(i), "x": i} for i in range(20)])
t["y"] = fg.op(sevenfold)(t.x)
filler, text, status = fill(full), "", None
try:
    status = p.run(t.y).wait(40).status
    text = " ".join(r["message"] for r in p.sql("SELECT message FROM fg.errors").to_pylist())
except Exception as e:
    status, text = ("raised" if status is None else status), text + repr(e)
try:
    held = p.sql("SELECT count(y) AS n, sum(x) AS s FROM t").to_pylist()[0]
except ValueError as e:  # y's definition never committed either: nothing of y is
    assert "No field named y" in str(e), e
    held = {"n": 0, **p.sql("SELECT sum(x) AS s FROM t").to_pylist()[0]}
shutil.rmtree(filler)
again = p.run(t.y).wait(40).status
print(json.dumps({"status": status, "text": text, "held": held, "again": again, "y": p.get(t.y)}))
"""


def fill(root: str) -> str:
    """Fills the filesystem of `root`, its blocks and then its inodes, until it answers ENOSPC;
    returns the directory that holds the filling."""
    held = os.path.join(root, "filler")
    os.mkdir(held)
    fd = os.open(os.path.join(held, "blocks"), os.O_WRONLY | os.O_CREAT)
    try:
        while True:
            os.write(fd, bytes(1 << 20))
    except OSError as e:
        assert e.errno == errno.ENOSPC, e
    finally:
        os.close(fd)
    for i in itertools.count():
        try:
            os.mkdir(os.path.join(held, str(i)))
        except OSError as e:
            assert e.errno == errno.ENOSPC, e
            return held


def test_a_full_disk_fails_loudly_and_recovers(tmp_path):
    """Each phase runs in its own user and mount namespace, where a small tmpfs needs no root."""
    probe = tmp_path / "probe"
    probe.mkdir()
    made = shutil.which("unshare") and subprocess.run(
        ["unshare", "-rm", "mount", "-t", "tmpfs", "-o", "size=1m", "tmpfs", str(probe)],
        capture_output=True,
        check=False,
    )
    if not made or made.returncode != 0:
        pytest.skip("no unprivileged user and mount namespaces: no small tmpfs without root")
    procs = {}
    for phase in ("tmp", "store"):
        root = tmp_path / phase
        root.mkdir()
        (root / "script.py").write_text(DISK)
        full = root / "full"
        env = {"PYTHONPATH": TESTS, "FG_COMMIT_INTERVAL_MS": "200"}
        if phase == "tmp":
            env |= {"TMPDIR": str(full / "tmp"), "XDG_CACHE_HOME": str(full / "cache")}
        else:
            env |= {"TMPDIR": str(root / "tmp"), "XDG_CACHE_HOME": str(root / "cache")}
        cmd = ["unshare", "-rm", sys.executable, "script.py", phase, str(root)]
        pipes = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE, "text": True}
        procs[phase] = subprocess.Popen(cmd, cwd=root, env={**os.environ, **env}, **pipes)
    try:
        outs = {phase: proc.communicate(timeout=58) for phase, proc in procs.items()}
    finally:
        for proc in procs.values():
            if proc.poll() is None:
                proc.kill()
    for phase, (out, err) in outs.items():
        assert procs[phase].returncode == 0, f"{phase}: {err[-3000:]}"
        got, said = json.loads(out), json.loads(out)["text"] + err
        assert got["status"] in ("failed", "raised"), f"{phase}: a full disk fails the job: {got}"
        assert any(s in said for s in NOSPACE), f"{phase}: the failure names ENOSPC: {said[-3000:]}"
        assert str(tmp_path / phase / "full") in said, f"{phase}: the failure names the path: {said[-3000:]}"
        assert got["held"] == {"n": 0, "s": sum(range(20))}, f"{phase}: nothing is half-committed"
        assert (got["again"], got["y"]) == ("succeeded", [7 * i for i in range(20)]), phase


class Store:
    """Wraps the moto S3 app. Counts the requests of an action (periodic lease and snapshot
    requests aside); while `throttle`, answers 3 requests in 10 with `503 SlowDown` and holds the
    others 500 ms; with `kill` set, SIGKILLs that pid at the `nth` manifest PUT and fails the PUT."""

    def __init__(self, s3):
        self.app, s3.server.app = s3.server.app, self
        self.lock, self.killed = threading.Lock(), threading.Event()
        self.counted = self.seen = self.slowed = 0
        self.throttle, self.kill, self.nth = False, None, 0

    def __call__(self, environ, start_response):
        path, put, kill = environ["PATH_INFO"], environ["REQUEST_METHOD"] == "PUT", None
        with self.lock:
            self.counted += not PERIODIC.search(path)
            self.seen += 1
            slow_down = self.throttle and self.seen % 10 in (0, 3, 6)
            self.slowed += slow_down
            if self.kill and put and path.endswith(".manifest"):
                self.nth -= 1
                if self.nth == 0:
                    kill, self.kill = self.kill, None
        if kill:
            os.kill(kill, signal.SIGKILL)
            self.killed.set()
        if slow_down or kill:
            start_response("503 Slow Down", [("Content-Type", "application/xml")])
            return [b"<Error><Code>SlowDown</Code><Message>injected</Message></Error>"]
        if self.throttle:
            time.sleep(0.5)  # the store's latency, not a wait for a condition
        return self.app(environ, start_response)


def s3_cluster(s3, tmp_path, monkeypatch) -> Cluster:
    store = s3.bucket(f"m{uuid.uuid4().hex[:8]}") + "/root"
    monkeypatch.setenv("FG_CA", str(tmp_path / "s3c" / "server" / ".fieldgraph/server/ca.pem"))
    return Cluster(tmp_path / "s3c", store=store)


def test_s3_throttling_slows_but_never_fails(p, mode, s3, tmp_path, monkeypatch):
    cluster = s3_cluster(s3, tmp_path, monkeypatch) if mode == "cluster" else None
    root = None if cluster else s3.bucket(f"m{uuid.uuid4().hex[:8]}") + "/root"
    fake = Store(s3)

    def action() -> tuple[str, list]:
        name = f"p{uuid.uuid4().hex[:8]}"
        q = cluster.project(name) if cluster else fg.project(name, store=f"{root}/{name}")
        t = q.table("t", rows(10))
        t["y"] = fg.op(sevenfold)(t.x)
        return q.run(t.y).wait(45).status, q.get(t.y)

    try:
        fake.counted = 0
        clean, plain = action(), fake.counted
        fake.counted, fake.throttle = 0, True
        slowed = within(action, deadline=50)
        fake.throttle, throttled = False, fake.counted
    finally:
        fake.throttle = False
        if cluster:
            cluster.close()
    assert clean == ("succeeded", [7 * i for i in range(10)])
    assert slowed == clean, "throttling never fails the job nor changes a value"
    assert fake.slowed > 0, "the store did answer SlowDown"
    assert throttled <= 2 * plain, f"retries back off: {throttled} requests throttled, {plain} not"


TWO = """
import json, os, time
import fieldgraph as fg
from test_messy_failures import sevenfold_logged
{open}
t = p.table("t")
t["y"] = fg.op(sevenfold_logged)(t.x, {log!r})
open({ready!r}, "w").close()
end = time.monotonic() + 30
while not os.path.exists({gate!r}) and time.monotonic() < end:
    time.sleep(0.005)
job = p.run(t.y).wait(45)
print(json.dumps([job.status, p.get(t.y)]))
"""


def test_two_clients_running_the_same_job_do_the_work_once(p, reopen, tmp_path):
    log, gate = str(tmp_path / "log"), str(tmp_path / "gate")
    p.table("t", rows(20))
    ready = [str(tmp_path / f"ready{n}") for n in range(2)]
    code = [TWO.format(open=reopen, log=log, ready=r, gate=gate) for r in ready]
    procs = [start_script(c, tmp_path / f"c{n}", {"PYTHONPATH": TESTS}) for n, c in enumerate(code)]
    try:
        wait_until(
            lambda: all(map(os.path.exists, ready)) or any(c.poll() is not None for c in procs), deadline=30
        )
        Path(gate).touch()
        outs = [proc.communicate(timeout=55) for proc in procs]
    finally:
        Path(gate).touch()
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
    assert all(proc.returncode == 0 for proc in procs), [err[-2000:] for _, err in outs]
    want = ["succeeded", [7 * i for i in range(20)]]
    assert [json.loads(out) for out, _ in outs] == [want, want], "both see succeeded and the same values"
    assert sorted(lines(log), key=int) == [str(i) for i in range(20)], "every row's op ran exactly once"


def test_a_coordinator_killed_mid_commit_reruns_only_uncommitted_calls(request, s3, tmp_path, monkeypatch):
    if "cluster" not in request.config.getoption("modes").split(","):
        pytest.skip("kills `fg server`: runs with --modes cluster")
    cluster, log, n = s3_cluster(s3, tmp_path, monkeypatch), str(tmp_path / "log"), 64
    fake = Store(s3)
    op = fg.op(slow_sevenfold, batch=fg.Batch(max_items=4))
    try:
        p = cluster.project()
        t = p.table("t", rows(n))
        t["y"] = op(t.x, log)
        job = p.run(t.y)
        done = "SELECT count(y) AS n FROM t"
        wait_until(lambda: p.sql(done).to_pylist()[0]["n"] > 0, deadline=30)  # a round is durable
        fake.nth, fake.kill = 1, cluster.procs["server"].pid  # the next manifest PUT kills it
        wait_until(fake.killed.is_set, deadline=30)
        begun, finished = len(lines(log)), set(lines(log + ".done"))  # at the kill
        cluster.restart("server")  # with its nodes: it fails running jobs (core-model.md §3 step 7)
        q = cluster.project(p.name)
        old = q.job(job.id).wait(30)
        versions = "SELECT max(rows) AS n FROM fg.versions WHERE table_name = 't' AND job = ?"
        rnd = q.sql(versions, [job.id]).to_pylist()[0]["n"] or 0  # the killed job's largest round
        kept = {str(r["x"]) for r in q.sql("SELECT x FROM t WHERE y IS NOT NULL").to_pylist()}
        u = q.table("t")
        u["y"] = op(u.x, log)
        # The client resubmits; committed work is a cache hit (core-model.md, MVP 5 decisions).
        again = old if old.status == "succeeded" else q.run(u.y).wait(40)
        assert again.status == "succeeded"
        assert q.get(u.y) == [7 * i for i in range(n)], "values equal a clean run"
    finally:
        fake.kill = None
        cluster.close()
    ran, redone = Counter(lines(log)), len(lines(log)) - n
    seen = f"{redone} redone; at the kill {begun} begun, {len(finished)} done; {len(kept)} kept; round {rnd}"
    assert set(ran) == {str(i) for i in range(n)} and kept and rnd > 0, seen
    assert all(ran[x] == 1 for x in kept), f"committed rows never rerun: {seen}"
    # Lost: the round whose commit was killed, and the parts done while it committed (an interval each).
    assert len(finished - kept) <= 2 * rnd, f"work done but not committed is two rounds at most: {seen}"
    assert redone <= begun - len(kept), f"only calls begun before the kill and not committed rerun: {seen}"
