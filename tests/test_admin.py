"""Operations views: fg.edges, progress, diagrams and the status commands (MVP 5)."""

import os
import signal
import tempfile
import time
from pathlib import Path

import pytest
from conftest import FG, wait_until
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


def sized(x: int) -> int:
    return x


def test_profile_never_changes_keys_and_explicit_workers_win(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    key = "SELECT op_key FROM fg.ops WHERE name = '{}' AND current"
    t["a"] = fg.op(sized, name="plain")(t.x)
    t["b"] = fg.op(sized, name="io", profile="io")(t.x)
    t["c"] = fg.op(sized, name="cpu", profile="cpu")(t.x)
    assert p.run(t).wait(30).status == "succeeded"
    procs = "SELECT count(DISTINCT process) FROM fg.workers WHERE array_has(ops, '{}')"
    io, cpu = column(p, procs.format("io"))[0], column(p, procs.format("cpu"))[0]
    assert cpu >= 1 and io == min(128, 2 * cpu), "io: two processes per CPU; cpu: one"
    # The same op under another profile keeps its key: rerun hits every cell.
    plain = column(p, key.format("plain"))
    t["a"] = fg.op(sized, name="plain", profile="io")(t.x)
    assert column(p, key.format("plain")) == plain
    job = p.run(t.a).wait(10)
    assert column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{job.id}' AND op = 'plain'") == [0]
    # An explicit worker wins over the profile.
    p.worker("one", ops=["io"], count=1)
    t["b"] = fg.op(sized, name="io", profile="io")(t.x * 2)
    assert p.run(t.b).wait(30).status == "succeeded"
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
