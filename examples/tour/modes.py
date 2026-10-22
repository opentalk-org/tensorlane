"""Where the tour runs. `test`: everything in this process over a temporary store.
`cluster`: a local cluster started here (`fg server` and one `fg node`, with tokens), the
client in this process."""

import contextlib
import ctypes
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import threading
import time

import fieldgraph as fg

ROOT = pathlib.Path(__file__).resolve().parents[2]
FG = os.environ.get("FG_BIN") or str(ROOT / "target" / "debug" / "fg")


def wait_for(cond, timeout=60.0, what="condition"):
    deadline = time.monotonic() + timeout
    while (v := cond()) is None or v is False:
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)
    return v


@contextlib.contextmanager
def raises(kind: type[BaseException], match: str | None = None):
    """The block must raise `kind`, with `match` in its message."""
    try:
        yield
    except kind as e:
        if match and not re.search(match, str(e)):
            raise AssertionError(f"{kind.__name__} without {match!r}: {e}") from e
        return
    raise AssertionError(f"expected {kind.__name__}")


def fg_cli(*args: str, env: dict, stdin: str | None = None) -> str:
    """Run the `fg` binary; its stdout."""
    out = subprocess.run([FG, *args], env={**os.environ, **env}, input=stdin, capture_output=True, text=True)
    if out.returncode:
        raise RuntimeError(f"fg {' '.join(args)} failed:\n{out.stderr}")
    return out.stdout


class TestMode:
    name = "test"

    def __init__(self, tmp: pathlib.Path):
        self.tmp = tmp

    def project(self, name: str) -> fg.Project:
        return fg.project(name, store=str(self.tmp / name))

    def env(self, p: fg.Project) -> dict:
        """What `fg sql`, `fg gc` and `fg secret set` read to find the project."""
        return {"FG_PROJECT": p.name, "FG_STORE": str(self.tmp / p.name)}

    def where(self, p: fg.Project) -> list[str]:
        return ["--store", str(self.tmp / p.name), "--project", p.name]

    def close(self):
        pass


_LIBC = ctypes.CDLL(None, use_errno=True)


def _dies_with_us():
    os.setsid()
    _LIBC.prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG: killed when the tour exits


class _Proc:
    def __init__(self, argv: list[str], env: dict):
        self.p = subprocess.Popen(
            argv,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            preexec_fn=_dies_with_us,
        )
        self.lines: list[str] = []
        threading.Thread(
            target=lambda: self.lines.extend(ln.rstrip() for ln in self.p.stdout), daemon=True
        ).start()

    def line(self, prefix: str) -> str:
        return wait_for(
            lambda: (
                next((ln for ln in self.lines if ln.startswith(prefix)), None)
                or (self.p.poll() is not None and sys.exit("\n".join(self.lines)))
            ),
            what=f"{prefix!r}",
        )

    def kill(self):
        if self.p.poll() is None:
            os.killpg(self.p.pid, signal.SIGKILL)
            self.p.wait()


class LocalCluster:
    name = "cluster"

    def __init__(self, tmp: pathlib.Path):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.base = {
            **os.environ,
            "FG_STATE_DIR": str(tmp / "state"),
            "FG_LISTEN": f"127.0.0.1:{port}",
            "FG_PYTHON": sys.executable,
            "FG_CACHE_ROOT": str(tmp / "machine-cache"),
            "FG_COMMIT_INTERVAL_MS": "200",
            "FG_NODE_LISTEN": "127.0.0.1:0",
            "RUST_LOG": "warn",
        }
        self.server = _Proc([FG, "server", "--store", str(tmp / "store")], self.base)
        line = self.server.line("fg server on ")
        self.address = line.split()[3].rstrip(",")
        self.ca = line.rsplit("CA ", 1)[1]
        os.environ["FG_CA"] = self.ca
        node_token = fg_cli("token", "create", "--node", "--hosts", "local", env=self.base).strip()
        self.node = _Proc(
            [FG, "node", "--connect", self.address],
            {
                **self.base,
                "FG_CA": self.ca,
                "FG_TOKEN": node_token,
                "FG_HOST_LABELS": "local",
                "FG_NODE_DIR": str(tmp / "node"),
            },
        )
        self.socket = self.node.line("fg node ").split("unix://")[1].split(",")[0]
        self.tokens: dict[str, str] = {}

    def token(self, project: str) -> str:
        if project not in self.tokens:
            self.tokens[project] = fg_cli("token", "create", "--project", project, env=self.base).strip()
        return self.tokens[project]

    def project(self, name: str, token: str | None = None) -> fg.Project:
        os.environ["FG_TOKEN"] = token or self.token(name)
        return fg.project(name, cluster=self.address)

    def hand_worker(self, p: fg.Project, worker: str) -> _Proc:
        """`fg worker NAME`: one more process of a defined worker, started by hand."""
        return _Proc(
            [FG, "worker", worker, "--connect", f"unix://{self.socket}"],
            {**self.base, "FG_PROJECT": p.name, "PYTHONPATH": os.pathsep.join(sys.path)},
        )

    def env(self, p: fg.Project) -> dict:
        return {
            "FG_PROJECT": p.name,
            "FG_CLUSTER": self.address,
            "FG_CA": self.ca,
            "FG_TOKEN": self.token(p.name),
        }

    def where(self, p: fg.Project) -> list[str]:
        return ["--cluster", self.address, "--project", p.name]

    def close(self):
        self.node.kill()
        self.server.kill()
