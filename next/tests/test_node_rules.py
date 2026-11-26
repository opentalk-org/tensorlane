"""Node rules (spec part 7; spec §9's node tests: open-fixes 4f-E, 4f-F, 4f-I, C-QUAL-031,
C-SYS-013, 4i.12-14 and the 4g table): workers start on misses and are released at the
end of their input, die with their node, GPU seconds, DDP dealing, failed rows, secrets."""

import json
import os
import pathlib
import threading

import pytest

import fieldgraph as fg
from conftest import Cluster, progress, rows, wait_for


@pytest.fixture
def cluster(tmp_path):
    c = Cluster(tmp_path)
    yield c
    c.close()


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


def _alive(pid: int) -> bool:
    """Kept from tests/test_workers.py: a zombie counts as gone."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    with open(f"/proc/{pid}/stat") as f:
        return f.read().split(") ", 1)[1][0] != "Z"


# One module of ops for the tests below; `EC_PATH` becomes the counter's path, and the gate
# file lives beside it (the test's tmp_path, which every local node sees).
OPS = """
import json, os, pathlib, subprocess, time
from typing import Iterable, Iterator

EC = EC_PATH
DIR = pathlib.Path(EC).parent


def note(**kv):
    with open(EC, "a") as f:
        f.write(json.dumps({**kv, "host": os.environ.get("FG_HOST_ID"), "pid": os.getpid(),
                            "t": time.time()}) + "\\n")


def wait_gate(name="gate"):
    deadline = time.monotonic() + 300
    while not (DIR / name).exists() and time.monotonic() < deadline:
        time.sleep(0.01)


def inc(x: int) -> int:
    note(op="inc", x=x)
    return x + 1


def first(x: int) -> int:
    note(op="first", x=x)
    return x + 1


def hold(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"y": r["y"]}
    note(op="hold_waits")
    wait_gate()


def spawn(x: int) -> int:
    child = subprocess.Popen(["sleep", "600"])
    note(op="spawn", x=x, child=child.pid)
    wait_gate()
    return x


def slow_first(x: int) -> int:
    note(op="start", x=x)
    if x < 4:
        time.sleep(5)
    note(op="end", x=x)
    return x


def ranked(rows: Iterable[dict]) -> Iterator[dict]:
    n = sum(1 for _ in rows)
    note(op="ranked", rank=os.environ["RANK"], n=n)
    yield {"n": n}


def explode(rows: Iterable[dict]) -> int:
    for _ in rows:
        pass
    raise RuntimeError("the N to 1 call failed")


def show(x: int, value: str) -> str:
    return value


def picky(x: int) -> int:
    if x == 2:
        raise ValueError("two is refused")
    return 10 * x


def split(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {"w": w, "n": i}


def plain(x: int) -> int:
    return x


def on_cuda(x: int) -> float:
    import torch

    a = torch.randn(2048, 2048, device="cuda")
    for _ in range(20):
        a = a @ a
        a = a / a.norm()
    torch.cuda.synchronize()
    return float(x)
"""


def ops(module, counter):
    return module(OPS.replace("EC_PATH", repr(counter.path)))


def broken_env(tmp_path, monkeypatch) -> str:
    """A client project with a worker env that can never build (kept from
    tests/test_workers.py `test_a_worker_env_that_does_not_build_fails_the_job_with_a_reason`)."""
    proj = tmp_path / "proj"
    env = proj / "envs" / "broken"
    env.mkdir(parents=True)
    (env / "pyproject.toml").write_text('[project]\nname = "broken"\nversion = "0"\nrequires-python = ">=99"\n')
    (env / "uv.lock").write_text('version = 1\nrequires-python = ">=99"\n')
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(proj)
    return "envs/broken"


def test_a_fully_cached_op_builds_no_env(cluster, monkeypatch, module, counter, tmp_path):
    """7.21, 6.39 (`Placement.start`), open-fixes 4f-E rule 1 and I18: envs and workers start
    only for misses; a fully covered op starts nothing, so a rerun whose op is placed on a
    worker with an env that cannot build still succeeds, and the env is built (and fails)
    only once a row misses."""
    cluster.node("h1")
    env = broken_env(tmp_path, monkeypatch)
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(20)])
    inc = fg.op(m.inc)
    t["y"] = inc(t.x)
    assert p.run(t.y).wait(300).status == "succeeded"
    # `inc` imports no package: the env is in no key, so its rows stay cached (design 3.2).
    p.worker("broken", ops=[inc], env=env)
    job = p.run(t.y).wait(300)
    assert job.status == "succeeded", job._error
    assert progress(job)["inc"]["done"] == 0
    assert rows(p, "SELECT process FROM fg.workers WHERE name = 'broken'") == [], "a worker started"
    t.append([{"id": "20", "x": 20}])
    missed = p.run(t.y).wait(300)
    assert missed.status == "failed", "a miss builds the env, which fails"


def test_a_worker_is_released_when_its_input_ends(module, counter, tmp_path, monkeypatch):
    """7.21, open-fixes 4f-E rule 3: a worker process is released when every op it serves
    ended its input with no open call, not at job end; a released process closes after
    `FG_WORKER_IDLE_MS`. The fast op's process exits while the same job's consumer still
    holds its call open."""
    c = Cluster(tmp_path)
    try:
        c.node("h1", FG_WORKER_IDLE_MS="500")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(20)])
        first, hold = fg.op(m.first), fg.op(m.hold)
        t["y"] = first(t.x)
        out = p.table("out", hold(t))
        p.worker("fast", ops=[first])
        p.worker("slow", ops=[hold])
        job = p.run(t.y, out)
        wait_for(lambda: any(e["op"] == "hold_waits" for e in counter()), 120, "the consumer to read every row")
        pids = {e["pid"] for e in counter() if e["op"] == "first"}
        assert len(pids) == 1, pids
        [pid] = pids
        wait_for(lambda: not _alive(pid), 30, "the fast worker to be released and close")
        assert p.job(job.id).status == "running"
        (tmp_path / "gate").touch()
        assert job.wait(120).status == "succeeded", job._error
        assert rows(p, "SELECT count(*) AS n FROM out")[0]["n"] == 20
    finally:
        (tmp_path / "gate").touch()
        c.close()


def test_a_killed_node_leaves_no_worker_process(module, counter, tmp_path, monkeypatch):
    """7.25, open-fixes 4f-F rule 2: every worker runs in its own process group with
    `PR_SET_PDEATHSIG = SIGKILL`, so it dies with its node; the node records the groups in
    `<run_dir>/pids` and kills them at its next start, so a child the worker spawned (in the
    worker's group, not covered by the death signal) goes too."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="600000")
    try:
        node_dir = str(tmp_path / "node-a")
        node = c.node("a", FG_NODE_DIR=node_dir)
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(4)])
        t["y"] = fg.op(m.spawn)(t.x)
        job = p.run(t.y)
        wait_for(lambda: any(e["op"] == "spawn" for e in counter()), 120, "a worker to spawn its child")
        [e] = [e for e in counter() if e["op"] == "spawn"][:1]
        worker, child = e["pid"], e["child"]
        assert _alive(worker) and _alive(child)
        node.kill()
        wait_for(lambda: not _alive(worker), 15, "the worker to die with its node")
        assert _alive(child), "the worker's child outlives the death signal"
        c.node("a", FG_NODE_DIR=node_dir)
        wait_for(lambda: not _alive(child), 30, "the restarted node to kill the recorded group")
        job.cancel()
        job.wait(60)
    finally:
        (tmp_path / "gate").touch()
        c.close()


# plan gap: the plan gives no way to make a stage task panic from a test (no fault hook, no
# input known to panic a stage), so the test cannot inject the panic it checks
@pytest.mark.skip(reason="plan gap: no hook makes a stage task panic")
def test_a_panicking_stage_fails_its_job_and_the_next_job_runs(cluster, monkeypatch, module, counter):
    """7.25, open-fixes 4f-F rule 1: locks are `parking_lot` (they do not poison) and a task
    panic is caught at the task boundary (`caught()`): it fails that lease, and so its job,
    with the panic text, and the node runs the next job."""
    cluster.node("h1")
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(m.inc)(t.x)
    job = p.run(t.y).wait(120)  # the panic would be injected into this job's stage
    assert job.status == "failed" and "panic" in job._error, job._error
    u = p.table("next", [{"id": str(i), "x": i} for i in range(10)])
    u["y"] = fg.op(m.plain)(u.x)
    after = p.run(u.y).wait(120)
    assert after.status == "succeeded", after._error
    assert rows(p, "SELECT count(*) AS n FROM next WHERE y = x")[0]["n"] == 10


# plan gap: the plan gives no way to make the batching queue's task exit with an error from a
# test (open-fixes 4f-I rule 3 names the stored error, not what stops the queue)
@pytest.mark.skip(reason="plan gap: no hook stops a batching queue")
def test_a_stopped_batching_queue_says_why(cluster, monkeypatch, module, counter):
    """7.25, open-fixes 4f-I rule 3: the batching queue keeps its task's exit error in a
    `OnceLock`, and every later submit fails with "batching queue stopped: <its error>"."""
    cluster.node("h1")
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(64)])
    t["y"] = fg.op(m.plain, batch=fg.Batch(max_items=8))(t.x)
    job = p.run(t.y).wait(120)  # the queue's task would be stopped during this job
    assert job.status in ("partial", "failed")
    messages = [r["message"] for r in rows(p, "SELECT message FROM fg.errors WHERE job = ?", [job.id])]
    assert messages and all(msg.startswith("batching queue stopped: ") for msg in messages), messages
    assert all(len(msg) > len("batching queue stopped: ") for msg in messages), "the error says why"


def rss_peak(pid, run):
    """The highest resident set of process `pid` while `run()` runs, sampled every 50 ms."""
    status = pathlib.Path(f"/proc/{pid}/status")
    most, stop = [0], threading.Event()

    def sample():
        while not stop.is_set():
            for ln in status.read_text().splitlines():
                if ln.startswith("VmRSS:"):
                    most[0] = max(most[0], int(ln.split()[1]) * 1024)
            stop.wait(0.05)

    sampler = threading.Thread(target=sample)
    sampler.start()
    try:
        out = run()
    finally:
        stop.set()
        sampler.join()
    return most[0], out


# plan gap: open-fixes C-QUAL-031 bounds the recompute's memory at "RSS bound 2 × batch"
# without a byte figure for a batch; the test bounds each recompute's peak against the
# first compute's by 128 MiB (2 × a 64 MiB batch), where a 1M-entry `_id` set would not fit
def test_recomputing_a_1m_row_view_keeps_memory_flat(module, counter, tmp_path, monkeypatch):
    """7.24, open-fixes C-QUAL-031 rules 2-3: a recomputed set-based view writes its new
    result as new fragments and deletes the old ones by `DeleteRows::Job`, never by an
    in-memory `_id` set; no stage holds a set of ids that grows with the table, so the
    node's memory while recomputing a 1M-row view stays at what one compute needs."""
    c = Cluster(tmp_path)
    try:
        node = c.node("h1")
        p = c.project(monkeypatch)
        n = 1_000_000
        p.table("big", ({"id": f"r{i}", "x": i} for i in range(n)))

        def ranked(k):
            # A window function: set-based, recomputed in full on each change (4.8).
            return p.view("ranked", "SELECT _id, x, rank() OVER (ORDER BY x) + :k AS r FROM big", params={"k": k})

        peaks = []
        for k in range(3):
            v = ranked(k)
            peak, job = rss_peak(node.p.pid, lambda v=v: p.run(v).wait(900))
            assert job.status == "succeeded", job._error
            peaks.append(peak)
            assert rows(p, "SELECT count(*) AS n, min(r) AS lo FROM ranked") == [{"n": n, "lo": 1 + k}]
        bound = 128 << 20
        assert max(peaks[1:]) <= peaks[0] + bound, [pk >> 20 for pk in peaks]
    finally:
        c.close()


def test_a_gpu_call_reports_gpu_seconds(cluster, monkeypatch, module, counter):
    """7.26, open-fixes C-SYS-013: a `gpu=` worker measures each call's GPU time
    (`torch.cuda.Event`, else wall × NVML utilisation, else wall) and returns it as
    `RowsResponse.gpu_seconds`, written to `fg.calls.gpu_seconds`; a worker without `gpu=`
    reports 0."""
    torch = pytest.importorskip("torch")
    if not torch.cuda.is_available():
        pytest.skip("needs a CUDA GPU")
    cluster.node("gpu-1")
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(8)])
    on_cuda, plain = fg.op(m.on_cuda), fg.op(m.plain)
    t["g"] = on_cuda(t.x)
    t["c"] = plain(t.x)
    p.worker("gpu", ops=[on_cuda], gpu=1)
    job = p.run(t.g, t.c).wait(300)
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT op, gpu_seconds FROM fg.calls WHERE job = ? AND op IN ('on_cuda', 'plain')", [job.id])
    assert {r["op"] for r in got} == {"on_cuda", "plain"}, got
    assert all(r["gpu_seconds"] > 0 for r in got if r["op"] == "on_cuda"), got
    assert all(r["gpu_seconds"] == 0 for r in got if r["op"] == "plain"), got


def test_four_slow_batches_do_not_stall_the_other_workers(cluster, monkeypatch, module, counter):
    """3 `WorkerBatch`, 3.1, open-fixes 4i.12-14: `Config.inflight_batches` is gone; each
    process's `Pipe<WorkerBatch>` window is 2 × rate × dispatch latency, at least 2 batches,
    so four slow batches hold only their own processes while the free ones take the rest
    of the stage's rows."""
    cluster.node("h1")
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    n = 400
    t = p.table("nums", [{"id": f"r{i:03d}", "x": i} for i in range(n)])
    op = fg.op(m.slow_first)
    t["y"] = op(t.x)
    p.worker("pool", ops=[op], count=6)
    job = p.run(t.y).wait(180)
    assert job.status == "succeeded", job._error
    ends = {e["x"]: e["t"] for e in counter() if e["op"] == "end"}
    assert sorted(ends) == list(range(n))
    slow_end = min(ends[x] for x in range(4))
    early = sum(1 for x, t_ in ends.items() if x >= 4 and t_ < slow_end)
    assert early >= 0.9 * (n - 4), f"{early} of {n - 4} fast rows finished before the slow ones"


def test_ddp_with_more_ranks_than_rows_gives_rank_zero_a_row(p, module, counter):
    """7.22, open-fixes 4g: DDP deals rows round-robin by `_pos` from rank 0; ranks with no
    row still start and get the end marker. Eight ranks over three rows: ranks 0-2 get one
    each, rank 0's yields are the output."""
    m = ops(module, counter)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    ranked = fg.op(m.ranked)
    out = p.table("out", ranked(t))
    p.worker("ddp", ops=[ranked], count=8, memory="256MB")
    job = p.run(out).wait(300)
    assert job.status == "succeeded", job._error
    seen = {e["rank"]: e["n"] for e in counter() if e["op"] == "ranked"}
    assert sorted(seen, key=int) == [str(r) for r in range(8)], seen
    assert seen["0"] == 1 and sum(seen.values()) == 3, seen
    assert rows(p, "SELECT n FROM out") == [{"n": 1}]


def test_a_failing_n_to_1_call_writes_one_error_row(p, module, counter):
    """7.22, open-fixes 4g: an N→1 call that fails writes one `fg.errors` row for the call
    (`_id` = the call id), not one per input row."""
    m = ops(module, counter)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(50)])
    total = fg.op(m.explode, retries=1)(t)
    job = p.run(total).wait(120)
    assert job.status == "failed"
    [call] = rows(p, "SELECT id FROM fg.calls WHERE job = ? AND op = 'explode'", [job.id])
    errors = rows(p, "SELECT _id, op, message FROM fg.errors WHERE job = ?", [job.id])
    assert len(errors) == 1, errors
    assert errors[0]["_id"] == call["id"] and errors[0]["op"] == "explode"
    assert "the N to 1 call failed" in errors[0]["message"]


def test_a_cluster_op_reads_its_secret(cluster, monkeypatch, module, counter):
    """6.47, 7.22, open-fixes 4g: secrets reach workers only through `LeaseSpec.secrets`
    (sealed to the node); a set secret is read by the op on the node, a missing one fails
    its rows with "secret <name> not granted"."""
    cluster.node("h1")
    m = ops(module, counter)
    p = cluster.project(monkeypatch)
    p._runtime.set_secret("API_KEY", "s3cr3t")
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["s"] = fg.op(m.show)(t.x, value=fg.secret("API_KEY"))
    t["u"] = fg.op(m.show, name="unset")(t.x, value=fg.secret("FG_TEST_NEVER_SET"))
    job = p.run(t.s).wait(120)
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT s FROM t ORDER BY _id") == [{"s": "s3cr3t"}] * 3
    # Every row of `unset` fails: the job is failed (`Job.status`).
    missing = p.run(t.u).wait(120)
    assert missing.status == "failed"
    assert rows(p, "SELECT u FROM t ORDER BY _id") == [{"u": None}] * 3
    messages = [r["message"] for r in rows(p, "SELECT message FROM fg.errors WHERE job = ?", [missing.id])]
    assert messages and all("secret FG_TEST_NEVER_SET not granted" in msg for msg in messages), messages


def test_ddp_call_counts_its_rows_in(p, module, counter):
    """7.22, open-fixes 4g: `fg.calls.rows_in` of a DDP group counts the rows dealt to all its
    ranks, summed at the group's end record."""
    m = ops(module, counter)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    ranked = fg.op(m.ranked)
    out = p.table("out", ranked(t))
    p.worker("ddp", ops=[ranked], count=2, memory="256MB")
    job = p.run(out).wait(300)
    assert job.status == "succeeded", job._error
    calls = rows(p, "SELECT rows_in FROM fg.calls WHERE job = ? AND op = 'ranked'", [job.id])
    assert calls and max(r["rows_in"] for r in calls) == 3, calls
    assert rows(p, "SELECT n FROM out") == [{"n": 2}], "rank 0's share of three rows over two ranks"


def test_a_failing_column_keeps_a_sibling_one_to_n_table(p, module, counter):
    """7.22, open-fixes 4g (failed-row rule): a failed row of one op writes NULL in its cell
    only; the other ops' outputs of that row, a 1→N table among them, commit."""
    m = ops(module, counter)
    t = p.table("t", [{"id": f"r{i}", "x": i, "text": f"a{i} b{i}"} for i in range(5)])
    t["bad"] = fg.op(m.picky, retries=1)(t.x)
    words = p.table("words", fg.op(m.split, key=None)(t.text))
    job = p.run(t.bad, words).wait(120)
    assert job.status == "partial", job._error
    assert rows(p, "SELECT _id, bad FROM t ORDER BY _id") == [
        {"_id": f"r{i}", "bad": None if i == 2 else 10 * i} for i in range(5)
    ]
    assert rows(p, "SELECT count(*) AS n FROM words")[0]["n"] == 10
    assert rows(p, "SELECT count(*) AS n FROM words WHERE _parent = 'r2'")[0]["n"] == 2
    assert len(rows(p, "SELECT _id FROM fg.errors WHERE job = ?", [job.id])) == 1
