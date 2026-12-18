"""Isolated Git projects shared by the SDK scenarios."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest

import tensorlane as tl


@pytest.fixture
def repo(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    binary = os.environ.get("TL_BIN") or root / "target/debug/tl"
    if not Path(binary).exists() and not shutil.which(str(binary)):
        subprocess.run(["cargo", "build", "--bin", "tl"], check=True, cwd=root)
    monkeypatch.setenv("TL_BIN", str(binary))
    monkeypatch.delenv("TL_STORE", raising=False)
    monkeypatch.delenv("TL_BRANCH", raising=False)
    path = tmp_path / "example"
    subprocess.run(["git", "init", "-q", path], check=True)
    subprocess.run([binary, "init"], cwd=path, check=True)
    return path


def pipeline(repo, language, python=None):
    if python is not None:
        (repo / "leaf.py").write_text(python)
    (repo / "flow.tlane").write_text(language)
    subprocess.run([os.environ["TL_BIN"], "check", "--codegen", "--update-lock"], cwd=repo, check=True)


def edit_maps(repo):
    pipeline(repo, """
from "leaf.py" import magnitude, shift
external records: { key id: int, x: int, label: str }
let m = magnitude(records.x)
let n = shift(m.value)
let answer = shift(n.value)
""", """
def magnitude(x: int) -> int:
    return abs(x)

def shift(x: int) -> int:
    return x + 7
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:answer")
    return source, answer


def test_deep_store_uses_its_own_host_socket(repo):
    from sdk_retry import invoke

    deep = repo.parent / ("δ" * 75) / "nested"
    deep.parent.mkdir()
    repo.rename(deep)
    pipeline(deep, "let rows = [41, 42]")
    socket = deep / ".tensorlane/host.sock"
    assert len(bytes(socket)) > 108
    cold = invoke(deep, "run", "flow.tlane:rows")
    assert cold["status"] == "succeeded"
    assert socket.is_socket()
    inode = socket.stat().st_ino
    rows = invoke(deep, "sql", 'SELECT value FROM "flow.tlane:rows" ORDER BY _pos')
    assert rows == [{"value": 41}, {"value": 42}]
    assert invoke(deep, "run", "flow.tlane:rows")["leases"] == 0
    assert socket.stat().st_ino == inode


def kill_isolated_host(repo):
    """Stop only a host serving this fixture, with no PID reuse window."""
    import select
    import signal
    import socket
    import struct

    store = repo / ".tensorlane"
    with socket.socket(socket.AF_UNIX) as link:
        link.settimeout(4)
        directory = os.open(store, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            link.connect(f"/proc/self/fd/{directory}/host.sock")
        finally:
            os.close(directory)
        pid, uid, _ = struct.unpack("3i", link.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        fd = os.pidfd_open(pid)
        try:
            proc = Path("/proc") / str(pid)
            if (pid <= 1 or uid != os.getuid() or not (proc / "cwd").samefile(repo)
                    or not (proc / "exe").samefile(shutil.which(os.environ["TL_BIN"]))):
                raise RuntimeError("unrecognized test host")
            signal.pidfd_send_signal(fd, signal.SIGKILL)
            assert select.select([fd], [], [], 5)[0]
        finally:
            os.close(fd)
