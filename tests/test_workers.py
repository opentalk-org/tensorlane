"""Workers on a local cluster: `fg server` and `fg node` processes on this machine, Python
worker processes speaking FGP, transports, placement, restarts and failures."""

import json
import os
import pathlib
import signal
import subprocess
import sys
import threading
import time
import uuid

import pytest

import fieldgraph as fg
from conftest import rows

REPO = pathlib.Path(__file__).resolve().parent.parent
FG = REPO / "target" / "debug" / "fg"


def wait_for(cond, timeout=60.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = cond()
        if v:
            return v
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


class Proc:
    """A child process whose stdout lines are collected."""

    def __init__(self, argv, env):
        self.p = subprocess.Popen(
            argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True
        )
        self.lines = []
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.p.stdout:
            self.lines.append(line.rstrip("\n"))

    def line(self, prefix, timeout=60.0):
        return wait_for(
            lambda: (
                next((ln for ln in self.lines if ln.startswith(prefix)), None)
                or (self.p.poll() is not None and pytest.fail("exited:\n" + "\n".join(self.lines)))
            ),
            timeout,
            f"{prefix!r} from {self.p.args[1]}",
        )

    def kill(self):
        if self.p.poll() is None:
            os.killpg(self.p.pid, signal.SIGKILL)
            self.p.wait()


class Cluster:
    def __init__(self, tmp: pathlib.Path, catalog: str | None = None):
        assert FG.exists(), f"build the fg binary first: cargo build -p fg ({FG})"
        self.tmp = tmp
        self.procs = []
        self.base = {
            **os.environ,
            "FG_STATE_DIR": str(tmp / "state"),
            "FG_LISTEN": "127.0.0.1:0",
            "FG_PYTHON": sys.executable,
            "FG_CACHE_ROOT": str(tmp / "machine-cache"),
            "FG_COMMIT_INTERVAL_MS": "200",
            "FG_NODE_LISTEN": "127.0.0.1:0",
            "RUST_LOG": "warn",
        }
        if catalog:
            self.base["FG_CATALOG"] = catalog
        server = self._start([str(FG), "server", "--store", str(tmp / "store")], {})
        line = server.line("fg server on ")
        self.address = line.split()[3].rstrip(",")
        self.ca = line.rsplit("CA ", 1)[1]
        self.base["FG_CA"] = self.ca
        self.nodes = {}

    def _start(self, argv, env):
        p = Proc(argv, {**self.base, **env})
        self.procs.append(p)
        return p

    def node(self, host, labels=(), **env):
        n = self._start(
            [str(FG), "node", "--connect", self.address],
            {
                "FG_HOST_ID": host,
                "FG_HOST_LABELS": ",".join(labels),
                "FG_NODE_DIR": str(self.tmp / f"node-{host}-{uuid.uuid4().hex[:6]}"),
                **env,
            },
        )
        line = n.line("fg node ")
        n.socket = line.split("unix://")[1].split(",")[0]
        self.nodes[host] = n
        return n

    def project(self, monkeypatch):
        monkeypatch.setenv("FG_CA", self.ca)
        return fg.project(f"c{uuid.uuid4().hex[:8]}", cluster=self.address)

    def close(self):
        for p in reversed(self.procs):
            p.kill()


@pytest.fixture
def cluster(tmp_path):
    c = Cluster(tmp_path)
    yield c
    c.close()


def free_port():
    import socket as s

    with s.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def postgres(tmp_path):
    """A throwaway Postgres server; its URL."""
    data = tmp_path / "pg"
    subprocess.run(["initdb", "-D", str(data), "--auth=trust", "-U", "fg"], check=True, capture_output=True)
    port = free_port()
    subprocess.run(
        [
            "pg_ctl",
            "-D",
            str(data),
            "-w",
            "-l",
            str(tmp_path / "pg.log"),
            "-o",
            f"-k {tmp_path} -p {port} -h 127.0.0.1",
            "start",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    yield f"postgres://fg@127.0.0.1:{port}/postgres"
    subprocess.run(["pg_ctl", "-D", str(data), "-m", "immediate", "stop"], capture_output=True)


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


def counted_ops(module, ec_path, extra=""):
    return module(
        f"""
        import json, os, socket
        from typing import Iterator

        EC = {ec_path!r}

        def note(what, x):
            with open(EC, "a") as f:
                f.write(json.dumps({{"op": what, "x": x, "pid": os.getpid(),
                                    "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

        def double(x: int) -> int:
            note("double", x)
            return 2 * x

        def split(text: str) -> Iterator[dict]:
            note("split", text)
            for i, w in enumerate(text.split()):
                yield {{"id": f"{{i}}", "word": w}}

        class Scale:
            def __init__(self, factor):
                self.factor = factor
                note("init", factor)

            def __call__(self, x: int) -> int:
                return self.factor * x
        {extra}
        """
    )


def build(p, m):
    t = p.table("nums", [{"id": str(i), "x": i, "text": f"w{i} v{i}"} for i in range(20)])
    t["d"] = fg.op(m.double)(t.x)
    t["s"] = fg.op(m.Scale, init={"factor": 3})(t.x)
    words = p.table("words", fg.op(m.split, key=None)(t.text))
    return t, words


@pytest.mark.parametrize("catalog", ["sqlite", "postgres"])
def test_cluster_runs_like_test_mode(catalog, request, monkeypatch, module, counter, tmp_path):
    url = request.getfixturevalue("postgres") if catalog == "postgres" else None
    cluster = Cluster(tmp_path / "cluster", url)
    request.addfinalizer(cluster.close)
    cluster.node("h1")
    m = counted_ops(module, counter.path)
    expected = {}
    for mode, p in (
        ("tm", fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "s"))),
        ("lc", cluster.project(monkeypatch)),
    ):
        t, words = build(p, m)
        start = len(counter())
        job = p.run(t.d, t.s, words)
        assert job.wait(120).status == "succeeded", job._error
        expected[mode] = (
            rows(p, "SELECT _id, x, d, s FROM nums ORDER BY _pos"),
            rows(p, "SELECT _id, _parent, word FROM words ORDER BY _pos"),
        )
        if mode == "lc":
            before = len(counter())
            assert p.run(t.d, t.s, words).wait(120).status == "succeeded"
            assert len(counter()) == before, "rerun computes nothing"
            workers = rows(p, "SELECT name, host, transport, alive, gpu FROM fg.workers")
            assert {"name": "default", "host": "h1", "transport": "shm", "alive": True, "gpu": 0.0} in workers
            pids = {e["pid"] for e in counter()[start:] if e["op"] == "double"}
            assert os.getpid() not in pids, "ops ran in worker processes"
    assert expected["tm"] == expected["lc"]
    assert expected["lc"][0][3]["d"] == 6 and expected["lc"][0][3]["s"] == 9


def test_count_starts_processes_and_hosts_place_them(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(
        module,
        counter.path,
        extra="""
        import time
        def double(x: int) -> int:
            note("double", x)
            time.sleep(0.0005)
            return 2 * x
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(5000)])
    double = fg.op(m.double)
    t["d"] = double(t.x)
    p.worker("bee", ops=[double], count=3, hosts="b")
    assert p.run(t.d).wait(180).status == "succeeded"
    ec = [e for e in counter() if e["op"] == "double"]
    assert {e["host"] for e in ec} == {"b"}
    assert len({e["pid"] for e in ec}) == 3
    alive = rows(p, "SELECT process, host FROM fg.workers WHERE name = 'bee' AND alive")
    assert len(alive) == 3 and {r["host"] for r in alive} == {"b"}
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 5000


def test_ops_on_other_machines_go_over_tls(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(50)])
    double, scale = fg.op(m.double), fg.op(m.Scale, init={"factor": 3})
    t["d"] = double(t.x)
    t["s"] = scale(t.x)
    p.worker("on_a", ops=[double], hosts="a")
    p.worker("on_b", ops=[scale], hosts=["b"])
    assert p.run(t.d, t.s).wait(180).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x AND s = 3 * x")[0]["n"] == 50
    hosts = {r["name"]: r["host"] for r in rows(p, "SELECT name, host FROM fg.workers WHERE alive")}
    assert hosts["on_a"] == "a" and hosts["on_b"] == "b"
    assert {e["host"] for e in counter() if e["op"] == "double"} == {"a"}


def test_placement_errors_fail_at_run(cluster, monkeypatch, module, counter):
    cluster.node("a", ["cpu"])
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    double = fg.op(m.double)
    t["d"] = double(t.x)
    p.worker("gpu_worker", ops=[double], gpu=1)
    with pytest.raises(Exception, match=r"gpu_worker.*no host with gpu"):
        p.run(t.d)
    p.worker("gpu_worker", ops=[double], hosts="nowhere")
    with pytest.raises(Exception, match=r"gpu_worker.*no host labelled"):
        p.run(t.d)


def test_killed_worker_restarts_and_rows_commit_once(cluster, monkeypatch, module, counter, tmp_path):
    cluster.node("h1")
    gate = tmp_path / "gate"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import pathlib
        def slow(x: int) -> int:
            note("slow", x)
            while not pathlib.Path({str(gate)!r}).exists():
                import time; time.sleep(0.01)
            return x + 1
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(30)])
    t["y"] = fg.op(m.slow)(t.x)
    job = p.run(t.y)
    first = wait_for(lambda: [e for e in counter() if e["op"] == "slow"], what="first row")[0]
    os.kill(first["pid"], signal.SIGKILL)
    wait_for(
        lambda: {e["pid"] for e in counter() if e["op"] == "slow"} - {first["pid"]},
        what="a restarted worker",
    )
    gate.touch()
    assert job.wait(180).status == "succeeded", job._error
    got = rows(p, "SELECT _id, y FROM nums ORDER BY _pos")
    assert [r["y"] for r in got] == [i + 1 for i in range(30)]
    assert len({r["_id"] for r in got}) == 30
    alive = rows(p, "SELECT process FROM fg.workers WHERE name = 'default' AND alive")
    assert str(first["pid"]) not in {r["process"] for r in alive}


def test_killed_node_is_replaced_without_duplicates(cluster, monkeypatch, module, counter, tmp_path):
    first = cluster.node("h1")
    gate = tmp_path / "gate"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import pathlib, time
        def slow(x: int) -> int:
            note("slow", x)
            if x >= 1500:
                while not pathlib.Path({str(gate)!r}).exists():
                    time.sleep(0.01)
            return x + 1
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(3000)])
    t["y"] = fg.op(m.slow)(t.x)
    job = p.run(t.y)
    wait_for(lambda: any(e["op"] == "slow" and e["x"] >= 1500 for e in counter()), what="second batch")
    first.kill()
    gate.touch()
    cluster.node("h2")
    assert job.wait(180).status == "succeeded", job._error
    got = rows(p, "SELECT _id, y FROM nums ORDER BY _pos")
    assert len(got) == 3000 and len({r["_id"] for r in got}) == 3000
    assert all(r["y"] == int(r["_id"]) + 1 for r in got)


def test_cancel_stops_a_worker_blocked_in_user_code(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def forever(x: int) -> int:
            note("forever", x)
            import time
            while True:
                time.sleep(1)
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    t["y"] = fg.op(m.forever)(t.x)
    job = p.run(t.y)
    pid = wait_for(lambda: [e for e in counter() if e["op"] == "forever"], what="the call")[0]["pid"]
    job.cancel()
    assert job.wait(60).status == "cancelled"
    wait_for(lambda: not pathlib.Path(f"/proc/{pid}").exists(), 30, "the worker to exit")


def test_unix_socket_when_shared_memory_is_off(cluster, monkeypatch, module, counter):
    cluster.node("h1", FG_TRANSPORTS="unix,tcp")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t, words = build(p, m)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert {r["transport"] for r in rows(p, "SELECT transport FROM fg.workers WHERE alive")} == {"unix"}
    assert rows(p, "SELECT d FROM nums ORDER BY _pos")[5]["d"] == 10


def test_hand_started_worker_adds_a_process(cluster, monkeypatch, module, counter):
    node = cluster.node("h1")
    gate_ops = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(4000)])
    double = fg.op(gate_ops.double)
    t["d"] = double(t.x)
    p.worker("w", ops=[double])
    hand = cluster._start(
        [str(FG), "worker", "w", "--connect", f"unix://{node.socket}"],
        {"FG_PROJECT": p.name, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert p.run(t.d).wait(180).status == "succeeded"
    pids = {e["pid"] for e in counter() if e["op"] == "double"}
    assert hand.p.pid in pids or len(pids) == 2
    names = rows(p, "SELECT process FROM fg.workers WHERE name = 'w' AND alive")
    assert str(hand.p.pid) in {r["process"] for r in names}


def test_class_loads_once_per_process(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(1000)])
    scale = fg.op(m.Scale, init={"factor": 3})
    t["s"] = scale(t.x)
    p.worker("two", ops=[scale], count=2)
    assert p.run(t.s).wait(120).status == "succeeded"
    inits = [e for e in counter() if e["op"] == "init"]
    assert len(inits) == 2 and len({e["pid"] for e in inits}) == 2
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE s = 3 * x")[0]["n"] == 1000


def test_fused_graph_runs_every_step_of_a_row_in_one_process(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def tag(word: str) -> str:
            note("tag", word)
            return word.upper()
        """,
    )
    p = cluster.project(monkeypatch)
    double, split, tag = fg.op(m.double), fg.op(m.split, key=None), fg.op(m.tag)

    @fg.graph
    def stage(t):
        words = p.table("words", split(t.text))
        words["tag"] = tag(words.word)
        return double(t.x), words

    t = p.table("nums", [{"id": str(i), "x": i, "text": f"a{i} b{i}"} for i in range(3000)])
    d, words = stage(t)
    t["d"] = d
    p.worker("fused", ops=[stage], count=4)
    assert p.run(t.d, words).wait(180).status == "succeeded"
    pid_of = {}
    for e in counter():
        root = {"double": lambda x: str(x), "split": lambda x: x.split()[0][1:], "tag": lambda x: x[1:]}[
            e["op"]
        ](e["x"])
        pid_of.setdefault(root, set()).add(e["pid"])
    assert len(pid_of) == 3000
    assert all(len(pids) == 1 for pids in pid_of.values()), "one process per row"
    assert len({pid for pids in pid_of.values() for pid in pids}) == 4
    hosts = {r["host"] for r in rows(p, "SELECT host FROM fg.workers WHERE name = 'fused' AND alive")}
    assert hosts == {"a", "b"}
    assert rows(p, "SELECT count(*) AS n FROM words WHERE tag = upper(word)")[0]["n"] == 6000


def test_batch_costs_are_computed_by_the_worker(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def lengths(text: list) -> list:
            note("batch", len(text))
            return [len(s) for s in text]
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("txt", [{"id": str(i), "text": "x" * (i % 7 + 1)} for i in range(50)])
    t["n"] = fg.op(m.lengths, batch=fg.Batch(max_items=50, max_cost=20, cost=lambda text: len(text)))(t.text)
    assert p.run(t.n).wait(120).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM txt WHERE n = length(text)")[0]["n"] == 50
    assert max(e["x"] for e in counter() if e["op"] == "batch") < 50, "max_cost split the rows"


def uv_project(d: pathlib.Path, deps: list[str]) -> pathlib.Path:
    d.mkdir(parents=True, exist_ok=True)
    (d / "pyproject.toml").write_text(
        f'[project]\nname = "env-{d.name}"\nversion = "0"\nrequires-python = ">=3.11"\ndependencies = {json.dumps(deps)}\n'
    )
    subprocess.run(["uv", "lock", "--project", str(d)], check=True, capture_output=True)
    return d


def test_env_dir_builds_a_uv_env_once_per_machine(cluster, monkeypatch, module, counter, tmp_path):
    cluster.node("h1")
    proj = tmp_path / "proj"
    uv_project(proj / "envs" / "six", ["six==1.17.0"])
    uv_project(proj / "envs" / "six2", ["six==1.17.0", "packaging==24.1"])
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(proj)
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def six_version(x: int) -> str:
            import six, sys
            note("six", [six.__version__, six.__file__, sys.executable])
            return six.__version__
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(3)])
    a, b = fg.op(m.six_version, name="six_a"), fg.op(m.six_version, name="six_b")
    t["a"], t["b"] = a(t.x), b(t.x)
    p.worker("sixer", ops=[a], env="envs/six", count=2)
    p.worker("sixer2", ops=[b], env="envs/six2")
    assert p.run(t.a, t.b).wait(300).status == "succeeded"
    assert {r["a"] for r in rows(p, "SELECT a FROM nums")} == {"1.17.0"}
    root = (
        tmp_path / "cluster" / "machine-cache"
        if (tmp_path / "cluster").exists()
        else tmp_path / "machine-cache"
    )
    envs = sorted((root / "envs").iterdir())
    built = [e for e in envs if e.is_dir()]
    assert len(built) == 2, "one env per lockfile, shared by the processes of a worker"
    files = {pathlib.Path(e["x"][1]).resolve() for e in counter() if e["op"] == "six"}
    assert all(any(f.is_relative_to(b) for b in built) for f in files)
    # Both envs hard-link six from the machine's uv cache: one inode.
    inodes = {(b / "lib").glob("python*/site-packages/six.py").__next__().stat().st_ino for b in built}
    assert len(inodes) == 1
    assert (root / "uv").is_dir()
    # The project's own module is not installed into the env.
    assert not list(built[0].glob("lib/python*/site-packages/proj*"))


def test_process_workers_get_cgroup_limits(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def cpu_max(x: int) -> str:
            path = open("/proc/self/cgroup").read().strip().split("::")[1]
            return open(f"/sys/fs/cgroup{path}/cpu.max").read().strip()

        def hog(x: int) -> int:
            note("hog", x)
            block = bytearray(512 << 20)
            for i in range(0, len(block), 4096):
                block[i] = 1
            return len(block)
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 0, "text": "w"}])
    cpu, hog = fg.op(m.cpu_max), fg.op(m.hog, retries=0)
    t["cpu"], t["hog"] = cpu(t.x), hog(t.x)
    p.worker("two_cpus", ops=[cpu], cpu=2)
    p.worker("small", ops=[hog], memory="64MB")
    job = p.run(t.cpu, t.hog)
    assert job.wait(120).status == "succeeded"
    assert rows(p, "SELECT cpu FROM nums")[0]["cpu"].startswith("200000 ")
    errors = rows(p, "SELECT op, error_type FROM fg.errors WHERE job = ?", [job.id])
    assert {"op": "hog", "error_type": "OutOfMemory"} in errors
