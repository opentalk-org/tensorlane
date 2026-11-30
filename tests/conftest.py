"""Shared helpers for the Python integration tests (docs/tests.md, "Shared helpers").

`p` runs in the modes given by `--modes`: `embed` (local `fg.project`, MVP 1) and `cluster`
(MVP 2). Tests import `wait_until`, `within`, `run_script`, `start_script` and `requires_gpu` from here.
"""

import os
import queue
import shutil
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
        "mvp(n): needs MVP n; skipped while n > FG_MVP (default 1)",
    ):
        config.addinivalue_line("markers", marker)


def pytest_collection_modifyitems(config, items):
    reached = int(os.environ.get("FG_MVP", "1"))
    for item in items:
        mark = item.get_closest_marker("mvp")
        if mark and mark.args[0] > reached:
            item.add_marker(pytest.mark.skip(reason=f"needs MVP {mark.args[0]}"))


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
    monkeypatch.setenv("UV_CACHE_DIR", UV_CACHE)
    for name in LOCATION_VARS:
        monkeypatch.delenv(name, raising=False)
    return home


@pytest.fixture
def store(tmp_path) -> Path:
    return tmp_path / "store"


@pytest.fixture
def p(mode, store):
    if mode == "cluster":
        pytest.skip("cluster mode arrives with MVP 2")
    return fg.project(f"p{uuid.uuid4().hex[:8]}", store=str(store))


@pytest.fixture
def reopen(p, store) -> str:
    """Python source that opens the project of `p` from another process as `p`."""
    return f"import fieldgraph as fg\n\np = fg.project({p.name!r}, store={str(store)!r})\n"


def wait_until(cond, deadline: float = 10.0, interval: float = 0.02):
    """Return the first truthy `cond()`; fail when `deadline` seconds pass without one."""
    end = time.monotonic() + deadline
    while not (value := cond()):
        if time.monotonic() > end:
            raise AssertionError(f"not true within {deadline} s: {cond.__qualname__}")
        time.sleep(interval)
    return value


def within(fn, *args, deadline: float = 10.0):
    """Return `fn(*args)`, run on a daemon thread; fail when it takes longer than `deadline` seconds."""
    out: queue.Queue = queue.Queue()
    threading.Thread(target=lambda: out.put(fn(*args)), daemon=True).start()
    try:
        return out.get(timeout=deadline)
    except queue.Empty:
        raise AssertionError(f"{fn.__qualname__} did not return within {deadline} s") from None


def start_script(code: str, cwd: Path, env: dict[str, str] | None = None) -> subprocess.Popen:
    """Start `code` as `script.py` in `cwd` with a fresh interpreter; stdout is a text pipe."""
    cwd.mkdir(parents=True, exist_ok=True)
    (cwd / "script.py").write_text(code)
    return subprocess.Popen(
        [sys.executable, "script.py"],
        cwd=cwd,
        env={**os.environ, **(env or {})},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def run_script(code: str, cwd: Path, env: dict[str, str] | None = None, timeout: float = 60) -> str:
    """Run `code` in a fresh interpreter in `cwd` and return its stdout; fail on a nonzero exit."""
    proc = start_script(code, cwd, env)
    out, err = proc.communicate(timeout=timeout)
    assert proc.returncode == 0, f"script exited {proc.returncode}:\n{err}"
    return out


def gpu_visible() -> bool:
    if shutil.which("nvidia-smi") is None or os.environ.get("CUDA_VISIBLE_DEVICES") == "":
        return False
    return subprocess.run(["nvidia-smi", "-L"], check=False, capture_output=True).returncode == 0


requires_gpu = pytest.mark.skipif(not gpu_visible(), reason="no CUDA device visible")
