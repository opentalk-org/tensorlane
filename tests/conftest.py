import atexit
import ctypes
import importlib
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
import uuid

import pytest

import fieldgraph as fg

MODES = os.environ.get("FG_TEST_MODES", "tm,lc").split(",")


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "in_process(reason): the test observes this process (counters in its memory, its "
        "environment, objects that cannot leave it), so it runs in test mode only",
    )
    config.addinivalue_line(
        "markers",
        "sim: runs on simulated machines (benches/cluster_sim.py) and takes minutes; "
        "selected only by `-m sim`",
    )


def pytest_collection_modifyitems(config, items):
    """Tests marked `in_process` run in test mode only; their cluster variant is deselected
    (the behavior they check has a cluster counterpart)."""
    keep, drop = [], []
    for item in items:
        mode = getattr(getattr(item, "callspec", None), "params", {}).get("p")
        (drop if mode == "lc" and item.get_closest_marker("in_process") else keep).append(item)
    if "sim" not in (config.option.markexpr or ""):
        skip = pytest.mark.skip(reason="simulated machines run only with -m sim")
        for item in keep:
            if item.get_closest_marker("sim"):
                item.add_marker(skip)
    if drop:
        config.hook.pytest_deselected(items=drop)
        items[:] = keep


@pytest.fixture(scope="session")
def shared_cluster(tmp_path_factory):
    """One local cluster (`fg server` + one `fg node` on this host) for the whole session."""
    c = Cluster(tmp_path_factory.mktemp("cluster"))
    c.node(socket.gethostname())
    yield c
    c.close()


@pytest.fixture(params=MODES)
def p(request, tmp_path, monkeypatch):
    """A project in test mode (in-process, a temporary store) and on a local cluster."""
    if request.param == "lc":
        return request.getfixturevalue("shared_cluster").project(monkeypatch)
    return fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))


@pytest.fixture
def module(tmp_path, monkeypatch):
    """Write Python source to an importable module; calling again rewrites and reloads it."""
    monkeypatch.syspath_prepend(str(tmp_path))
    name = f"m{uuid.uuid4().hex[:8]}"

    def write(source: str):
        (tmp_path / f"{name}.py").write_text(textwrap.dedent(source))
        # A rewrite within the same second and of the same size would reload stale bytecode.
        shutil.rmtree(tmp_path / "__pycache__", ignore_errors=True)
        importlib.invalidate_caches()
        if name in sys.modules:
            return importlib.reload(sys.modules[name])
        return importlib.import_module(name)

    return write


@pytest.fixture
def sim(tmp_path, monkeypatch):
    """Simulated machines: `sim(machines, link=..., **env)` starts a cluster of them
    (`benches/cluster_sim.py`). `tmp_path` is the client project, so the code bundle
    carries the test's modules to every machine."""
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "benches"))
    import cluster_sim

    why = cluster_sim.available()
    if why:
        pytest.skip(why)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "client"\nversion = "0"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FG_CA", "")
    monkeypatch.setenv("FG_TOKEN", "")
    made = []

    def make(machines=4, **kw):
        made.append(cluster_sim.Sim(tmp_path / f"sim{len(made)}", machines, **kw))
        return made[-1]

    make.Link = cluster_sim.Link
    yield make
    for s in made:
        s.close()


def rows(p, sql, params=None):
    return p.sql(sql, params).to_pylist()


def progress(job):
    return {r["op"]: r for r in job.progress().to_pylist()}


FG = pathlib.Path(__file__).resolve().parents[1] / "target" / "debug" / "fg"


def fg_cli(p, *args, **env):
    """Run the `fg` binary against a test-mode project's store."""
    full = {**os.environ, "FG_PROJECT": p.name, "FG_STORE": p._runtime.store_uri, **env}
    return subprocess.run([str(FG), *args], env=full, capture_output=True, text=True, check=True)


def free_port():
    import socket as s

    with s.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stored_blobs(store, **storage_options):
    """Hex hashes of the blobs in a store's `blobs.lance` (the reading contract, design 8)."""
    import lance

    try:
        ds = lance.dataset(f"{store}/blobs.lance", storage_options=storage_options or None)
    except (FileNotFoundError, ValueError):
        return set()
    return {h.hex() for h in ds.to_table(columns=["hash"]).column("hash").to_pylist()}


def wait_for(cond, timeout=60.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = cond()
        if v:
            return v
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


_LIBC = ctypes.CDLL(None, use_errno=True)
PR_SET_PDEATHSIG = 1
_children: list = []


def _own_group_dies_with_us():
    """In the child: its own process group (killed as one), and SIGKILL when the test
    process dies, however it dies, so an interrupted run leaves nothing behind."""
    os.setsid()
    _LIBC.prctl(PR_SET_PDEATHSIG, signal.SIGKILL)


@atexit.register
def _kill_children():
    for proc in _children:
        proc.kill()


class Proc:
    """A child process whose stdout lines are collected."""

    def __init__(self, argv, env):
        self.p = subprocess.Popen(
            argv,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            preexec_fn=_own_group_dies_with_us,
        )
        _children.append(self)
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

    def line_containing(self, text, timeout=60.0):
        return wait_for(
            lambda: next((ln for ln in self.lines if text in ln), None),
            timeout,
            f"{text!r} from {self.p.args[1]}",
        )

    def kill(self):
        if self.p.poll() is None:
            try:
                os.killpg(self.p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.p.wait()


class Cluster:
    def __init__(self, tmp: pathlib.Path, catalog: str | None = None, store: str | None = None, **env):
        assert FG.exists(), f"build the fg binary first: cargo build -p fg ({FG})"
        self.tmp = tmp
        self.store = store or str(tmp / "store")
        self.procs = []
        self.base = {
            **os.environ,
            "FG_STATE_DIR": str(tmp / "state"),
            # A fixed port, so a restarted server is where its nodes and clients left it.
            "FG_LISTEN": f"127.0.0.1:{free_port()}",
            "FG_PYTHON": sys.executable,
            "FG_CACHE_ROOT": str(tmp / "machine-cache"),
            "FG_COMMIT_INTERVAL_MS": "200",
            "FG_WORKER_IDLE_MS": "1000",
            "FG_NODE_LISTEN": "127.0.0.1:0",
            "RUST_LOG": "warn",
        }
        if catalog:
            self.base["FG_CATALOG"] = catalog
        self.base.update(env)
        self.start_server()
        self.base["FG_CA"] = self.ca
        self.nodes = {}

    def start_server(self):
        """Start `fg server` (again, after `kill_server`: same port, state and catalog)."""
        self.server = self._start([str(FG), "server", "--store", self.store], {})
        line = self.server.line("fg server on ")
        self.address = line.split()[3].rstrip(",")
        self.ca = line.rsplit("CA ", 1)[1]

    def kill_server(self):
        self.server.kill()

    def _start(self, argv, env):
        p = Proc(argv, {**self.base, **env})
        self.procs.append(p)
        return p

    def node(self, host, labels=(), args=(), prefix=(), **env):
        """Start `fg node` as host `host`; `prefix` runs it under a wrapper command (e.g.
        a mount namespace where a path is another directory, as on another machine)."""
        # Test workers keep the default memory="4GB"; a node limit above this machine's lets
        # the many workers of one test run at once (memory tests pass their own --memory).
        if "--memory" not in args:
            args = ("--memory", "1TB", *args)
        n = self._start(
            [*prefix, str(FG), "node", "--connect", self.address, *args],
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
