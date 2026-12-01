"""Operations views: fg.edges, progress, diagrams and the status commands (MVP 5)."""

import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
from collections.abc import Iterator
from operator import itemgetter
from pathlib import Path

import pytest
from conftest import FG, wait_until
from env_ops import cpus, gathered
from test_cache import column, table

import fieldgraph as fg

pytestmark = pytest.mark.mvp(5)


def test_edges_count_what_reruns_and_appends_read(p, tmp_path):
    t = table(p, tmp_path / "calls.log")
    rerun = p.run(t).wait(10)
    assert set(column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{rerun.id}' AND op IS NOT NULL")) == {0}
    t.append([{"id": "3", "x": 3, "z": 0}, {"id": "4", "x": 4, "z": 0}])
    job = p.run(t.a).wait(10)
    assert column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{job.id}' AND op = 'first'") == [2]


def stage(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write("stage\n")
    return x + 1


def stage_v2(x: int, log: str) -> int:
    return x + 2


def boxes(d: dict) -> dict:
    return {b["id"]: b for b in d["boxes"]}


def test_diagram_draws_without_running(p, tmp_path):
    log = str(tmp_path / "calls.log")
    u = p.table("u", [{"id": str(i), "x": i} for i in range(5)])
    u["a"] = fg.op(stage, name="ua")(u.x, log)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["a"] = fg.op(stage, name="ta")(t.x, log)
    t["c"] = fg.op(stage, name="tc")(t.x, log)
    assert p.run(u, t).wait(10).status == "succeeded"
    t.append([{"id": "9", "x": 9}])  # t.a now lags its rows
    t["c"] = fg.op(stage_v2, name="tc")(t.x, log)  # t.c now lags its code
    v = p.view("v", "WITH w AS (SELECT _id, a FROM u) SELECT * FROM w")
    calls, workers = (tmp_path / "calls.log").read_text(), column(p, "SELECT count(*) FROM fg.workers")
    d = p.diagram(u, t, v)
    assert (tmp_path / "calls.log").read_text() == calls, "no op ran"
    assert column(p, "SELECT count(*) FROM fg.workers") == workers, "no worker started"
    b = boxes(d)
    assert {k: b[k]["state"] for k in ("u.a", "t.a", "t.c")} == {
        "u.a": "current",
        "t.a": "data-behind",
        "t.c": "code-behind",
    }
    assert "w" not in b and all(e["from"] != "w" for e in d["edges"]), "a CTE gets no box"
    assert {("u", "u.a"), ("t", "t.a")} <= {(e["from"], e["to"]) for e in d["edges"]}
    assert 1 <= len(b["u"]["preview"]) <= 2 and set(b["u"]["preview"][0]) >= {"_id", "x"}
    assert isinstance(d["groups"], list)
    # A 500-step graph draws in under a second.
    big = p.table("big", [{"id": "0", "x": 0}])
    prev = big.x
    for i in range(500):
        big[f"c{i}"] = prev = fg.op(stage, name=f"s{i}")(prev, log)
    start = time.monotonic()
    assert len(p.diagram(big)["boxes"]) > 500
    assert time.monotonic() - start < 1.0


def test_a_long_chain_checks_only_assignments_that_read_outside_it(p, tmp_path, monkeypatch):
    checks, rt = [], p._conn._rt

    class Counted:
        def __getattr__(self, name):
            return getattr(rt, name)

        def check(self, ir):
            checks.append(ir)
            return rt.check(ir)

    monkeypatch.setitem(vars(p._conn), "_rt", Counted())
    big, start = p.table("big", [{"id": "0", "x": 0}]), time.monotonic()
    prev = big.x
    for i in range(500):
        big[f"c{i}"] = prev = fg.op(stage, name=f"s{i}")(prev, str(tmp_path / "log"))
    assert len(checks) == 1, "only c0 reads a column the handle does not define (big.x)"
    assert time.monotonic() - start < 5.0  # a generous bound: each assignment is O(1), not O(chain)
    with pytest.raises(ValueError, match="neither an input column nor computed"):
        big["late"] = fg.op(stage, name="late")(big.missing, "log")


def sized(x: int) -> int:
    return x


def doubled(x: int) -> int:
    return 2 * x


def test_profile_never_changes_keys_and_explicit_workers_win(p, tmp_path):
    n = cpus(p)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(min(128, 2 * n))])
    key = "SELECT op_key FROM fg.ops WHERE name = '{}' AND current"
    # Each stage's calls wait until all its slots run: a slot starts its worker only when the others
    # are busy. One job per profile, as io alone fills the process's worker cap (workers.md).
    stages = [("a", "plain", None, n), ("b", "io", "io", min(128, 2 * n)), ("c", "cpu", "cpu", n)]
    for c, name, profile, k in stages:
        (tmp_path / c).mkdir()
        t[c] = fg.op(gathered, name=name, profile=profile)(t.x, str(tmp_path / c), k)
        assert p.run(t[c]).wait(30).status == "succeeded"
    procs = "SELECT count(DISTINCT process) FROM fg.workers WHERE array_has(ops, '{}')"
    io, cpu = column(p, procs.format("io"))[0], column(p, procs.format("cpu"))[0]
    assert cpu >= 1 and io == min(128, 2 * cpu), "io: two processes per CPU; cpu: one"
    plain = "SELECT count(DISTINCT process) FROM fg.workers WHERE name = 'python'"
    assert column(p, plain) == [cpu], "no profile: the default placement, one process per CPU"
    # The same op under another profile keeps its key: rerun hits every cell.
    plain = column(p, key.format("plain"))
    t["a"] = fg.op(gathered, name="plain", profile="io")(t.x, str(tmp_path / "a"), n)
    assert column(p, key.format("plain")) == plain
    job = p.run(t.a).wait(10)
    assert column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{job.id}' AND op = 'plain'") == [0]
    # An explicit worker wins over the profile.
    p.worker("one", ops=["io"], count=1)
    t["d"] = fg.op(doubled)(t.x)  # new inputs: the io op runs again, now on the explicit worker
    t["b"] = fg.op(sized, name="io", profile="io")(t.d)
    assert p.run(t.d, t.b).wait(30).status == "succeeded"
    assert column(p, "SELECT count(DISTINCT process) FROM fg.workers WHERE name = 'one'") == [1]


def with_secret(x: int, key: str) -> int:
    return x


def test_preflight_fails_before_launch(p, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(with_secret)(t.x, fg.secret("never-set"))
    started = time.monotonic()
    with pytest.raises(ValueError, match="never-set"):
        p.run(t.y)
    assert time.monotonic() - started < 1, "a missing secret fails before any lease"
    assert column(p, "SELECT count(*) FROM fg.workers") == [0], "no worker started"
    gone = tmp_path / "env-removed"
    p.worker("w", ops=["sized"], env=str(gone))
    t["z"] = fg.op(sized)(t.x)
    with pytest.raises(ValueError, match="env-removed"):
        p.run(t.z)  # at preflight, not as a job that fails installing the env


def hog(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{os.getpid()}\n")
    ballast = bytearray(400 << 20)  # 400 MB against memory="200MB"
    time.sleep(5)
    return len(ballast)


@pytest.mark.cluster_only
def test_memory_is_enforced_without_writable_cgroups(p, cluster, tmp_path):
    cluster.signal("node-b", signal.SIGKILL)  # back with a budget; test hosts have no writable cgroup
    env = cluster.env("node-b", FG_STORE=cluster.store)
    cluster.spawn("node-b", [FG, "node", "--connect", cluster.nodes, "--memory", "2GB"], env)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(hog)(t.x, str(tmp_path / "pids"))
    p.worker("small", ops=[hog], memory="200MB", hosts="node-b")
    assert p.run(t.y).wait(60).status == "failed"
    [error] = column(p, "SELECT error_type FROM fg.errors")
    assert error == "OutOfMemory", "the monitor killed the worker tree over memory="


def tmpdir_then_wait(x: int, gate: str, dirs: str) -> int:
    with open(dirs, "a") as f:
        f.write(tempfile.gettempdir() + "\n")  # the call's own directory
    while not os.path.exists(gate):
        time.sleep(0.05)
    if x == 0:
        os.kill(os.getpid(), signal.SIGKILL)  # a worker that dies mid-call
    return x


def test_call_temp_dirs_are_removed_after_cancel_and_worker_death(p, tmp_path, request):
    held = []
    for x, name in ((0, "dies"), (1, "cancelled")):
        gate, dirs = tmp_path / f"gate-{x}", tmp_path / f"dirs-{x}"
        t = p.table(name, [{"id": "a", "x": x}])
        t["y"] = fg.op(tmpdir_then_wait)(t.x, str(gate), str(dirs))
        job = p.run(t.y)
        wait_until(lambda dirs=dirs: dirs.exists() and dirs.read_text())
        held.append(Path(dirs.read_text().split()[0]))
        assert held[-1].is_dir(), "an active call keeps its dir"
        if x == 0:
            gate.touch()  # its worker dies: the dir goes with its call
        else:
            job.cancel()
            job.wait(30)
        wait_until(lambda d=held[-1]: not d.exists(), 30)
    if p._cluster:  # what a node left behind goes when it starts again
        orphan = held[0].parent / "call-orphan"
        orphan.mkdir()
        for node in ("node-a", "node-b"):
            request.getfixturevalue("cluster").restart(node)
        wait_until(lambda: not orphan.exists(), 30)


def fg_cmd(p, *args: str, stdin: str | None = None) -> subprocess.CompletedProcess:
    """`fg ARGS` where `p` is (cli.md "Location and credentials")."""
    where = {"FG_CLUSTER": p._cluster} if p._cluster else {"FG_STORE": str(p._store)}
    env = {**os.environ, "FG_PROJECT": p.name, **where}
    return subprocess.run(
        [FG, *args], env=env, capture_output=True, text=True, input=stdin, timeout=120, check=False
    )


def boom(x: int) -> int:
    if x % 3 == 0:
        raise KeyError(f"row {x}")
    if x % 3 == 1:
        raise ValueError(f"row {x}")
    return x


def test_progress_shows_known_totals_before_prefetch(p, tmp_path):
    from test_jobs import gated

    n = 23_112
    t = p.table("t", [{"id": str(i), "x": i % 10} for i in range(n)])  # x >= 5 waits for the gate
    gate = tmp_path / "gate"
    t["y"] = fg.op(gated)(t.x, str(gate), str(tmp_path / "pids"))
    job = p.run(t.y)
    wait_until(lambda: job.progress().to_pylist()[0]["done"] > 0, 60)
    [row] = job.progress().to_pylist()
    assert row["rows_in"] == n, "the known total, before every row was read"
    status = json.loads(fg_cmd(p, "status", job.id, "--json").stdout)
    [op] = status["ops"]
    assert op["total"] == n and op["rate_5m"] is not None and op["rate_15m"] is not None, op
    assert "eta_s" in op, "the measured ETA: null until a rate is measured"
    gate.touch()
    assert job.wait(120).status == "succeeded"


def test_status_top_nodes_leases_errors_are_sql_views(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(9)])
    t["y"] = fg.op(boom)(t.x)
    job = p.run(t.y).wait(60)
    assert job.status == "partial"
    for cmd in (["status", job.id], ["top", job.id], ["nodes"], ["leases"], ["errors", job.id]):
        text, js = fg_cmd(p, *cmd), fg_cmd(p, *cmd, "--json")
        assert text.returncode == 0 and text.stdout.strip(), (cmd, text.stderr)
        assert js.returncode == 0 and json.loads(js.stdout) is not None, (cmd, js.stderr)
    out = fg_cmd(p, "errors", job.id, "--group-by", "exception", "--limit", "1", "--json")
    [group] = json.loads(out.stdout)
    assert group["exception"] in ("KeyError", "ValueError") and group["count"] == 3, group
    by_set = json.loads(fg_cmd(p, "errors", job.id, "--group-by", "dataset", "--json").stdout)
    assert [(g["dataset"], g["count"]) for g in by_set] == [("t", 6)]


def test_fg_graph_and_fg_edges_show_what_a_job_ran(p, tmp_path):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(stage)(t.x, str(tmp_path / "log"))
    job = p.run(t.y).wait(60)
    out = fg_cmd(p, "graph", job.id, "--json")
    assert out.returncode == 0, out.stderr
    edges = json.loads(out.stdout)
    q = f"SELECT upstream, downstream, op, rows_in, starved_s, saturated_s, blocked_s FROM fg.edges WHERE job = '{job.id}'"
    keys = itemgetter("upstream", "downstream", "op", "rows_in")
    assert list(map(keys, edges)) == list(map(keys, p.sql(q).to_pylist())), "fg graph is fg.edges of the job"
    [edge] = [e for e in edges if e["op"] == "stage"]
    assert edge["rows_in"] == 4, "job counters"
    for k in ("starved_s", "saturated_s", "blocked_s"):
        assert edge[k] is not None and edge[k] >= 0, f"{k}: where the time went"
    assert fg_cmd(p, "graph", "--json").stdout == out.stdout, "the latest job by default"


@pytest.mark.skipif(not shutil.which("fusermount3") or not Path("/dev/fuse").exists(), reason="no FUSE")
def test_fuse_mount_serves_filename_reads(p, tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(os.urandom(1 << 20))
    t = p.table("t", [{"id": "a", "blob": f}])
    t["n"] = fg.op(read_back)(t.blob)
    assert p.run(t.n).wait(60).status == "succeeded"
    assert p.get(t.n) == [1 << 19]


def read_back(blob) -> int:
    """Seeks into a blob by its path (a FUSE file when mounted), then `mmap`s it."""
    import mmap

    with open(blob, "rb") as f:
        f.seek(1 << 19)
        rest = len(f.read())
        assert len(mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)) == rest + (1 << 19)
    return rest


def halves(x: int) -> Iterator[dict]:
    yield from ({"id": f"{x}.{i}", "h": x / 2} for i in range(2))


def summed(xs: Iterator[int]) -> int:
    return sum(xs)


def test_edges_count_one_to_n_and_n_to_one_reads_under_op_names(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    kids, total = p.table("kids", fg.op(halves)(t.x)), fg.op(summed)(t.x)
    job = p.run(kids, total).wait(60)
    assert job.status == "succeeded" and p.get(total) == 6
    q = f"SELECT upstream, downstream, op, rows_in FROM fg.edges WHERE job = '{job.id}'"
    edges = p.sql(q).to_pylist()
    names = ({e["upstream"] for e in edges} | {e["downstream"] for e in edges}) - {None}
    assert not [n for n in names if n.startswith("_") or "<_" in n], f"no derived (_<hash>) names: {edges}"
    by_op = {e["op"]: e["rows_in"] for e in edges if e["op"]}
    assert by_op.get("halves") == 4 and by_op.get("summed") == 4, edges
    out, js = fg_cmd(p, "graph", job.id), fg_cmd(p, "graph", job.id, "--json")
    assert out.returncode == 0 and json.loads(out.stdout) == json.loads(js.stdout), "fg graph prints JSON"
