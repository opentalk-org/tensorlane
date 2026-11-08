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
ORG = "tour"  # the organization of the tour's projects on a local cluster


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

    def __init__(self, tmp: pathlib.Path, **env: str):
        """`env`: more settings of the coordinator (e.g. its own AWS credentials)."""
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.tmp = tmp
        self.base = {
            **os.environ,
            "FG_STATE_DIR": str(tmp / "state"),
            "FG_LISTEN": f"127.0.0.1:{port}",
            "FG_PYTHON": sys.executable,
            "FG_CACHE_ROOT": str(tmp / "machine-cache"),
            "FG_COMMIT_INTERVAL_MS": "200",
            "FG_NODE_LISTEN": "127.0.0.1:0",
            "RUST_LOG": "warn",
            **env,
        }
        self.procs: list[_Proc] = []
        server = self._start([FG, "server", "--store", str(tmp / "store")], {})
        line = server.line("fg server on ")
        self.address = line.split()[3].rstrip(",")
        self.ca = line.rsplit("CA ", 1)[1]
        os.environ["FG_CA"] = self.ca
        self.socket = self.node("local")
        self.tokens: dict[str, str] = {}

    def _start(self, argv: list[str], env: dict) -> _Proc:
        self.procs.append(_Proc(argv, {**self.base, **env}))
        return self.procs[-1]

    def node(self, label: str, *args: str, org: str = ORG, **env: str) -> str:
        """Start `fg node` of organization `org` with host label `label` (and `args`, e.g.
        `--policy FILE`); its Unix socket. Nodes other than the first get the host id `label`."""
        token = fg_cli(
            "token", "create", "--node", "--org", org, "--hosts", label, *args, env=self.base
        ).strip()
        node = self._start(
            [FG, "node", "--connect", self.address, *args],
            {
                "FG_CA": self.ca,
                "FG_TOKEN": token,
                "FG_HOST_LABELS": label,
                **({"FG_HOST_ID": label} if self.procs[1:] else {}),
                "FG_NODE_DIR": str(self.tmp / f"node-{label}"),
                **env,
            },
        )
        return node.line("fg node ").split("unix://")[1].split(",")[0]

    def token(self, org: str = ORG) -> str:
        """A client token of organization `org`."""
        if org not in self.tokens:
            self.tokens[org] = fg_cli("token", "create", "--org", org, env=self.base).strip()
        return self.tokens[org]

    def project(self, name: str, token: str | None = None) -> fg.Project:
        os.environ["FG_TOKEN"] = token or self.token()
        return fg.project(name, cluster=self.address)

    def hand_worker(self, p: fg.Project, worker: str) -> _Proc:
        """`fg worker start NAME`: one more process of a defined worker, started by hand."""
        return self._start(
            [FG, "worker", "start", "--connect", f"unix://{self.socket}", worker],
            {"FG_PROJECT": p.name, "PYTHONPATH": os.pathsep.join(sys.path)},
        )

    def env(self, p: fg.Project) -> dict:
        return {
            "FG_PROJECT": p.name,
            "FG_CLUSTER": self.address,
            "FG_CA": self.ca,
            "FG_TOKEN": self.token(),
        }

    def where(self, p: fg.Project) -> list[str]:
        return ["--cluster", self.address, "--project", p.name]

    def close(self):
        for proc in reversed(self.procs):
            proc.kill()
