"""Shared helpers for the Python integration tests (docs/tests.md, "Shared helpers").

`p` runs in the modes given by `--modes`: `embed` (local `fg.project`, MVP 1) and `cluster`
(MVP 2). Tests import `wait_until`, `within`, `run_script`, `start_script` and `requires_gpu` from here.
"""

import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

import fieldgraph as fg

MODES = ("embed", "cluster")
UV_CACHE = os.environ.get("UV_CACHE_DIR", str(Path.home() / ".cache" / "uv"))
LOCATION_VARS = ("FG_TOKEN", "FG_CA", "FG_CLUSTER", "FG_STORE", "FG_PROJECT", "FG_NO_REGISTRY")


def pytest_addoption(parser):
    parser.addoption("--modes", default="embed", help=f"comma-separated deployments of `p`: {MODES}")


def pytest_configure(config):
    for marker in (
        "embed_only: observes this process; runs only in embed mode",
        "cluster_only: needs several processes; runs only in cluster mode",
        "mvp(n): needs MVP n; skipped while n > FG_MVP (default 5: every MVP)",
        "soak: runs for minutes (tests/test_hygiene.py); select it alone with -m soak",
    ):
        config.addinivalue_line("markers", marker)
    if getattr(config.option, "maxschedchunk", None) is None and hasattr(config.option, "maxschedchunk"):
        config.option.maxschedchunk = 1  # hand out one test at a time so slow tests spread across workers


SLOW_FIRST = (
    "test_hygiene.py",
    "test_properties.py",
    "test_faults.py",
    "test_requests_scale.py",
    "test_robustness.py",
    "test_gc.py",
)


def pytest_collection_modifyitems(config, items):
    reached = int(os.environ.get("FG_MVP", "5"))
    for item in items:
        mark = item.get_closest_marker("mvp")
        if mark and mark.args[0] > reached:
            item.add_marker(pytest.mark.skip(reason=f"needs MVP {mark.args[0]}"))
    order = {name: i + 1 for i, name in enumerate(SLOW_FIRST)}
    items.sort(key=lambda i: 0 if i.get_closest_marker("soak") else order.get(Path(i.fspath).name, 9))
    # xdist's initial chunk is 2 items per worker: interleave the 4 slowest with fast tail items.
    if len(items) > 16:
        slow, rest = items[:4], items[4:]
        head = []
        for s in slow:
            head.extend((s, rest.pop()))
        items[:] = head + rest


def pytest_generate_tests(metafunc):
    if "p" not in metafunc.fixturenames:
        return
    modes = metafunc.config.getoption("modes").split(",")
    assert set(modes) <= set(MODES), f"unknown mode in {modes}"
    if metafunc.definition.get_closest_marker("embed_only"):
        modes = [m for m in modes if m == "embed"]
    if metafunc.definition.get_closest_marker("cluster_only"):
        modes = [m for m in modes if m == "cluster"]
    metafunc.parametrize("mode", modes)


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch) -> Path:
    """An empty HOME and XDG cache per test, so no test sees real stores, registries or tokens."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CACHE_HOME", str(home / ".cache"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(home / ".config"))
    monkeypatch.setenv("FG_SEAL_KEY_FILE", str(home / ".config" / "fieldgraph" / "seal.key"))
    monkeypatch.setenv("UV_CACHE_DIR", UV_CACHE)
    monkeypatch.setenv("PATH", f"{Path(FG).parent}{os.pathsep}{os.environ['PATH']}")  # the `fg` under test
    for name in LOCATION_VARS:
        monkeypatch.delenv(name, raising=False)
    return home


@pytest.fixture
def store(request, tmp_path, name) -> Path:
    """The project's store root: `<cluster store>/<project>` in cluster mode."""
    if getattr(getattr(request.node, "callspec", None), "params", {}).get("mode") == "cluster":
        return Path(request.getfixturevalue("cluster").store) / name
    return tmp_path / "store"


FG = os.environ.get("FG_BIN") or str(Path(__file__).parents[1] / "target" / "debug" / "fg")


class Cluster:
    """`fg server` on free loopback ports and its `fg node`s, each node with its own HOME and
    `FG_HOST`; test-mode intervals. Processes are stopped by their own pids."""

    def __init__(
        self, root: Path, nodes=("node-a", "node-b"), store: str | None = None, env: dict | None = None
    ):
        self.root, self.procs, self.homes, self.name = root, {}, {}, f"p{uuid.uuid4().hex[:8]}"
        self.owner, self.extra, self.node_token = (
            {},
            env or {},
            None,
        )  # node_token: how nodes join once tokens exist
        self.store = store or str(root / "store")
        self.spawned: list[subprocess.Popen] = []  # every process, replaced or not, for close()
        try:
            self.server()
            for name in nodes:
                self.start(name)
            wait_until(lambda: self.sql_nodes() >= len(nodes), deadline=20)
        except BaseException:
            self.close()
            raise

    def spawn(self, name: str, cmd: list[str], env: dict[str, str], **kw) -> subprocess.Popen:
        """Starts `cmd` as process `name`; close() stops it even after a later one replaces it."""
        proc = subprocess.Popen(cmd, env=env, **kw)
        self.spawned.append(proc)
        self.procs[name] = proc
        return proc

    def env(self, name: str, **extra) -> dict[str, str]:
        home = self.homes.setdefault(name, self.root / name)
        home.mkdir(parents=True, exist_ok=True)
        base = {"HOME": str(home), "FG_HOST": name, "FG_COMMIT_INTERVAL_MS": "200"}
        if name == "owner" and self.owner:
            base["FG_TOKEN"] = self.owner["secret"]
        return {**os.environ, **base, **self.extra, **extra}

    def server(self, *flags: str) -> None:
        env = self.env("server", FG_LISTEN="127.0.0.1:0")
        cmd = [FG, "server", "--store", self.store, *flags]
        proc = self.spawn("server", cmd, env, stderr=subprocess.PIPE, text=True)
        line = within(proc.stderr.readline, deadline=20)
        found = re.search(r"clients on (\S+), nodes on (\S+)", line)
        assert found, f"fg server said {line!r}"
        self.clients, self.nodes = found.groups()
        threading.Thread(target=proc.stderr.read, daemon=True).start()

    def start(self, name: str) -> subprocess.Popen:
        token = {"FG_TOKEN": self.node_token} if self.node_token else {}
        return self.spawn(
            name, [FG, "node", "--connect", self.nodes], self.env(name, FG_STORE=self.store, **token)
        )

    def signal(self, name: str, sig: int) -> None:
        os.kill(self.procs[name].pid, sig)
        if sig == signal.SIGKILL:
            self.procs[name].wait(timeout=10)

    def restart(self, name: str, *flags: str) -> None:
        self.signal(name, signal.SIGKILL)
        if name != "server":
            return self.start(name)
        self.server(*flags)
        self.rejoin()

    def rejoin(self) -> None:
        """Restarts the nodes on a new server's node address (a server binds free ports)."""
        nodes = [n for n in self.procs if n != "server"]
        for n in nodes:
            self.signal(n, signal.SIGKILL)
            self.start(n)
        wait_until(lambda: self.sql_nodes() >= len(nodes), deadline=20)

    def project(self, name: str | None = None) -> "fg.Project":
        return fg.project(name or self.name, cluster=self.clients)

    def token(self, *flags: str) -> dict:
        """`fg token create FLAGS`: `{"id", "secret"}`. The first call also makes `self.owner`, the
        owner token the later ones (and `fg` commands that pass `self.env("owner")`) present."""
        if not self.owner:
            self.owner = self.create_token("--owner")
        return self.create_token(*flags)

    def create_token(self, *flags: str) -> dict:
        cmd = [FG, "token", "create", *flags, "--cluster", self.clients, "--json"]
        out = subprocess.run(
            cmd, env=self.env("owner"), capture_output=True, text=True, timeout=30, check=False
        )
        assert out.returncode == 0, out.stderr
        return json.loads(out.stdout)

    def sql_nodes(self) -> int:
        p = self.project("probe")
        return p.sql("SELECT count(*) AS n FROM fg.nodes WHERE alive").to_pylist()[0]["n"]

    def close(self) -> None:
        for proc in {id(p): p for p in [*self.spawned, *self.procs.values()]}.values():
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGCONT)
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster" / "server" / ".fieldgraph/server/ca.pem"))
    c = Cluster(tmp_path / "cluster")
    try:
        yield c
    finally:
        c.close()


@pytest.fixture
def name() -> str:
    return f"p{uuid.uuid4().hex[:8]}"


@pytest.fixture
def p(request, mode, store, name, monkeypatch):
    if mode == "cluster":
        project = request.getfixturevalue("cluster").project(name)
    else:
        monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")  # test mode, as the cluster's processes run
        project = fg.project(name, store=str(store))
    yield project
    project._conn.close()  # now, not when a test's own cycles (a `pytest.raises` traceback) are collected


@pytest.fixture
def reopen(request, p, store) -> str:
    """Python source that opens the project of `p` from another process as `p`."""
    if "cluster" in request.fixturenames:
        c = request.getfixturevalue("cluster")
        return f"import fieldgraph as fg\n\np = fg.project({p.name!r}, cluster={c.clients!r})\n"
    return f"import fieldgraph as fg\n\np = fg.project({p.name!r}, store={str(store)!r})\n"


class S3:
    """A local S3 server (moto) counting requests by method and the bytes it sends. `log` holds
    `(kind, path, start, end)` per request, kind as docs/requests.md counts it (G H L P D); each
    request is held `delay` seconds, so requests that overlap ran in parallel (`sequential`)."""

    def __init__(self):
        from moto.server import DomainDispatcherApplication, create_backend_app
        from werkzeug.serving import make_server

        self.requests, self.sent, self.log, self.delay = {}, 0, [], 0.0
        app = DomainDispatcherApplication(create_backend_app)

        def counted(environ, start_response):
            method, query, start = (
                environ["REQUEST_METHOD"],
                environ.get("QUERY_STRING", ""),
                time.monotonic(),
            )
            self.requests[method] = self.requests.get(method, 0) + 1
            time.sleep(self.delay)  # the store's latency, not a wait for a condition
            body = b"".join(app(environ, start_response))
            self.sent += len(body)
            where = " ".join(filter(None, (environ["PATH_INFO"], environ.get("HTTP_RANGE"))))
            self.log.append((s3_kind(method, query), where, start, time.monotonic()))
            return [body]

        self.server = make_server("127.0.0.1", 0, counted, threaded=True)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def bucket(self, name: str) -> str:
        import urllib.request

        urllib.request.urlopen(urllib.request.Request(f"{self.url}/{name}", method="PUT")).read()
        return f"s3://{name}"


def s3_kind(method: str, query: str) -> str:
    if method == "GET":
        return "L" if "list-type" in query or "prefix=" in query else "G"
    if method == "POST":
        return "D" if "delete" in query else "P"  # multipart create and complete are PUTs
    return {"HEAD": "H", "PUT": "P", "DELETE": "D"}[method]


def sequential(intervals) -> int:
    """The longest chain of requests that each start after the previous one ended."""
    n, end = 0, float("-inf")
    for start, stop in sorted(intervals, key=lambda i: i[1]):
        if start >= end:
            n, end = n + 1, stop
    return n


class Relay:
    """Forwards 127.0.0.1:`port` to `target` (`host:port`), counting the bytes in both directions."""

    def __init__(self, target: str):
        import socket

        self.bytes, (host, port) = 0, target.rsplit(":", 1)
        self.server = socket.create_server(("127.0.0.1", 0))
        self.addr = f"127.0.0.1:{self.server.getsockname()[1]}"

        def pipe(a, b):
            try:
                while data := a.recv(1 << 16):
                    self.bytes += len(data)
                    b.sendall(data)
            except OSError:
                pass
            b.close()

        def accept():
            while True:
                conn, _ = self.server.accept()
                up = socket.create_connection((host, int(port)))
                threading.Thread(target=pipe, args=(conn, up), daemon=True).start()
                threading.Thread(target=pipe, args=(up, conn), daemon=True).start()

        threading.Thread(target=accept, daemon=True).start()


@pytest.fixture
def s3(monkeypatch):
    server = S3()
    env = {
        "AWS_ENDPOINT": server.url,
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    yield server
    server.server.shutdown()


def wait_until(cond, deadline: float = 10.0, interval: float = 0.02):
    """Return the first truthy `cond()`; fail when `deadline` seconds pass without one."""
    end = time.monotonic() + deadline
    while not (value := cond()):
        if time.monotonic() > end:
            raise AssertionError(f"not true within {deadline} s: {cond.__qualname__}")
        time.sleep(interval)
    return value


def within(fn, *args, deadline: float = 10.0):
    """Return `fn(*args)` or raise what it raised, run on a daemon thread; fail when it takes
    longer than `deadline` seconds."""
    out: queue.Queue = queue.Queue()

    def run():
        try:
            out.put((fn(*args), None))
        except BaseException as e:  # noqa: BLE001 (raised again on the caller's thread)
            out.put((None, e))

    threading.Thread(target=run, daemon=True).start()
    try:
        value, raised = out.get(timeout=deadline)
    except queue.Empty:
        raise AssertionError(f"{fn.__qualname__} did not return within {deadline} s") from None
    if raised is not None:
        raise raised
    return value


def start_script(code: str, cwd: Path, env: dict[str, str] | None = None, args=()) -> subprocess.Popen:
    """Start `code` as `script.py args...` in `cwd` with a fresh interpreter; stdout is a text pipe."""
    cwd.mkdir(parents=True, exist_ok=True)
    (cwd / "script.py").write_text(code)
    return subprocess.Popen(
        [sys.executable, "script.py", *args],
        cwd=cwd,
        env={**os.environ, **(env or {})},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def run_script(code: str, cwd: Path, env: dict[str, str] | None = None, timeout: float = 60, args=()) -> str:
    """Run `code` in a fresh interpreter in `cwd` and return its stdout; fail on a nonzero exit."""
    proc = start_script(code, cwd, env, args)
    out, err = proc.communicate(timeout=timeout)
    assert proc.returncode == 0, f"script exited {proc.returncode}:\n{err}"
    return out


def gpu_visible() -> bool:
    if shutil.which("nvidia-smi") is None or os.environ.get("CUDA_VISIBLE_DEVICES") == "":
        return False
    return subprocess.run(["nvidia-smi", "-L"], check=False, capture_output=True).returncode == 0


requires_gpu = pytest.mark.skipif(not gpu_visible(), reason="no CUDA device visible")
