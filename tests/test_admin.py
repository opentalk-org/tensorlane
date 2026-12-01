"""Operations views: fg.edges, progress, diagrams and the status commands (MVP 5)."""

import base64
import getpass
import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import zipfile
from operator import itemgetter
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
    t = p.table("t", [{"id": str(i), "x": i % 5} for i in range(n)])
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


@pytest.mark.cluster_only
def test_joined_and_ssh_nodes_serve_jobs(p, cluster, sshd, tmp_path):
    out = fg_cmd(p, "cluster", "token")
    assert out.returncode == 0 and out.stdout.startswith("fg-join:"), out.stderr
    uri = out.stdout.strip()
    joined = cluster.spawn("node-joined", [FG, "node", "join", uri], cluster.env("node-joined"))
    try:
        wait_until(lambda: cluster.sql_nodes() == 3, 60)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(30)])
        t["y"] = fg.op(stage)(t.x, str(tmp_path / "log"))
        assert p.run(t.y).wait(60).status == "succeeded"
    finally:
        joined.terminate()
    bad = uri[:-4] + ("AAAA" if not uri.endswith("AAAA") else "BBBB")  # another CA pin
    wrong = subprocess.run(
        [FG, "node", "join", bad], env=cluster.env("node-bad"), capture_output=True, timeout=30, check=False
    )
    assert wrong.returncode != 0, "a wrong pin is refused"
    url, home = sshd
    before = {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()}
    env = {**os.environ, "HOME": str(home), "FG_PROJECT": p.name, "FG_CLUSTER": p._cluster}
    added = subprocess.run(
        [FG, "cluster", "add", url], env=env, capture_output=True, text=True, timeout=110, check=False
    )
    assert added.returncode == 0, added.stderr
    ssh_nodes = lambda: {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()} - before
    wait_until(lambda: len(ssh_nodes()) == 1, 60)
    [node] = ssh_nodes()
    t2 = p.table("t2", [{"id": str(i), "x": i} for i in range(30)])
    t2["y"] = fg.op(stage)(t2.x, str(tmp_path / "log2"))
    assert p.run(t2.y).wait(60).status == "succeeded"
    assert subprocess.run([FG, "cluster", "rm", node], env=env, timeout=30, check=False).returncode == 0
    wait_until(lambda: not ssh_nodes(), 60)  # it drains, and its tunnel ends with it


@pytest.fixture
def sshd(tmp_path):
    """A rootless sshd on a free port whose sessions get a HOME of their own, and a client HOME
    whose ssh config holds the client key and a fresh known_hosts: `(ssh:// URL, client HOME)`."""
    d = tmp_path / "sshd"
    d.mkdir(mode=0o700)
    for key in ("host_key", "client_key"):
        cmd = ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(d / key)]
        subprocess.run(cmd, check=True, timeout=30)
    remote, client = d / "remote", d / "client"
    remote.mkdir()
    (client / ".ssh").mkdir(parents=True)
    (d / "authorized_keys").write_text(f'environment="HOME={remote}" ' + (d / "client_key.pub").read_text())
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    (d / "cfg").write_text(
        f"Port {port}\nListenAddress 127.0.0.1\nHostKey {d / 'host_key'}\n"
        f"AuthorizedKeysFile {d / 'authorized_keys'}\nPidFile {d / 'pid'}\nUsePAM no\nStrictModes no\n"
        "PasswordAuthentication no\nKbdInteractiveAuthentication no\nPermitUserEnvironment yes\n"
    )
    (client / ".ssh" / "config").write_text(
        f"Host 127.0.0.1\n  IdentityFile {d / 'client_key'}\n  UserKnownHostsFile {d / 'known_hosts'}\n"
        "  StrictHostKeyChecking accept-new\n  BatchMode yes\n"
    )
    proc = subprocess.Popen(
        [shutil.which("sshd"), "-f", str(d / "cfg"), "-D", "-e"], stderr=subprocess.DEVNULL
    )
    try:
        wait_until(lambda: socket.socket().connect_ex(("127.0.0.1", port)) == 0, 10)
        yield f"ssh://{getpass.getuser()}@127.0.0.1:{port}", client
    finally:
        proc.kill()
        proc.wait(timeout=10)


@pytest.mark.cluster_only
def test_a_removed_node_cannot_join_again(cluster, monkeypatch):
    owner = cluster.token("--owner")  # the cluster now admits only tokens
    env = {**cluster.env("owner"), "FG_CLUSTER": cluster.clients, "FG_PROJECT": "r"}
    fg_ = lambda *a: subprocess.run(
        [FG, *a], env=env, capture_output=True, text=True, timeout=30, check=False
    )
    uri = fg_("cluster", "token").stdout.strip()
    assert uri.startswith("fg-join:tok-"), "a join URI of a cluster with tokens carries a node token"
    monkeypatch.setenv("FG_TOKEN", owner["secret"])
    p = fg.project("r", cluster=cluster.clients)
    joined = cluster.spawn("node-joined", [FG, "node", "join", uri], cluster.env("node-joined"))
    alive = lambda: {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()}
    wait_until(lambda: "node-joined" in alive(), 60)
    assert fg_("cluster", "rm", "node-joined").returncode == 0
    assert joined.wait(60) == 0, "a removed node drains and leaves"
    again = subprocess.run(
        [FG, "node", "join", uri],
        env=cluster.env("node-joined"),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert again.returncode != 0 and "revoked" in again.stderr, again.stderr
    wait_until(lambda: "node-joined" not in alive(), 30)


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


@pytest.mark.cluster_only
def test_fg_update_moves_the_cluster_version(p, cluster, tmp_path):
    wheel, now, nxt = next_release(tmp_path)
    versions = lambda: {
        r["version"]
        for r in cluster.project(p.name).sql("SELECT version FROM fg.nodes WHERE alive").to_pylist()
    }
    assert versions() == {now}
    out = fg_cmd(p, "update", str(wheel))
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == {"version": nxt, "coordinator": now}, "installed; it restarts next"
    wait_until(lambda: versions() == {nxt} and cluster.sql_nodes() == 2, 120)
    again = fg_cmd(p, "update", str(wheel))
    assert json.loads(again.stdout) == {"version": nxt, "coordinator": nxt}, "the coordinator restarted on it"
    t = cluster.project(p.name).table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(stage)(t.x, str(tmp_path / "log"))
    assert cluster.project(p.name).run(t.y).wait(60).status == "succeeded", "the updated cluster runs jobs"


def next_release(tmp_path: Path) -> tuple[Path, str, str]:
    """A wheel of the next patch version of `fieldgraph`: this build's `fg` with its version
    bumped (same length, so the binary stays valid) as the wheel's script."""
    now = subprocess.run([FG, "--version"], capture_output=True, text=True, check=True).stdout.split()[1]
    major, minor, patch = now.split(".")
    nxt = f"{major}.{minor}.{int(patch) + 1}"
    assert len(nxt) == len(now)
    name = f"fieldgraph-{nxt}"
    files = {
        f"{name}.data/scripts/fg": Path(FG).read_bytes().replace(now.encode(), nxt.encode()),
        f"{name}.dist-info/METADATA": f"Metadata-Version: 2.1\nName: fieldgraph\nVersion: {nxt}\n".encode(),
        f"{name}.dist-info/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    digest = lambda b: base64.urlsafe_b64encode(hashlib.sha256(b).digest()).rstrip(b"=").decode()
    record = [f"{k},sha256={digest(v)},{len(v)}" for k, v in files.items()] + [f"{name}.dist-info/RECORD,,"]
    wheel = tmp_path / f"{name}-py3-none-any.whl"
    with zipfile.ZipFile(wheel, "w") as z:
        for k, v in files.items():
            info = zipfile.ZipInfo(k)
            info.external_attr = 0o755 << 16
            z.writestr(info, v)
        z.writestr(f"{name}.dist-info/RECORD", "\n".join(record) + "\n")
    return wheel, now, nxt
