"""The hosted-sqlite-r2 deployment: `tl server` (SQLite catalog, payloads on the stub) and one
joined `tl node`, over TLS pinned by the server's bootstrap identity, each with its own
filesystem root. The client,
the node and the server reach each other through the server port, which the lab shapes like
the storage port, so every link pays the profile's RTT.

`HostedProject` offers the calls the harness makes on a local `tlproj.Project`."""

import json
import os
import selectors
import signal
import subprocess
import time
from pathlib import Path

import measure
from tlproj import TL, Project, RunFailed



def _daemon(args, env, cwd, stream: str) -> tuple[subprocess.Popen, str]:
    """Starts a tl daemon in its own session and returns it with its first status line."""
    # The other stream goes to a log beside the daemon's state, for failure diagnosis.
    with open(Path(cwd) / f"{Path(args[-1]).stem or 'daemon'}.{os.getpid()}.log", "a") as log:
        proc = subprocess.Popen(["setpriv", "--pdeathsig", "TERM", *args], env=env, cwd=cwd, start_new_session=True,
                                text=True, stdout=subprocess.PIPE if stream == "stdout" else log,
                                stderr=subprocess.PIPE if stream == "stderr" else log)
    pipe = proc.stdout if stream == "stdout" else proc.stderr
    with selectors.DefaultSelector() as selector:
        selector.register(pipe, selectors.EVENT_READ)
        if not selector.select(60):
            _stop(proc)
            raise RunFailed(f"{args[1]} did not start within 60 s")
        line = pipe.readline().strip()
    if not line:
        raise RunFailed(f"{args[1]} exited during startup (code {proc.wait()})")
    return proc, line


def _stop(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(10)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


class HostedProject(Project):
    """A checkout whose store is `lab:example` on a private server with one joined node."""

    def __init__(self, root: Path, stub, bucket: str, cores: str, topology: dict | None = None):
        """`topology`: {"pools": {name: [labels]}, "nodes": [extra env per node], "shape_all": bool};
        the default is one unlabeled node and one `cpu` pool."""
        super().__init__(root, stub, bucket, cores)
        topology = topology or {"pools": {"parity": ["cpu"]}, "nodes": [{}]}
        self.shape_all = topology.get("shape_all", False)
        self.server_root = root / "server"
        self.server_root.mkdir(parents=True, exist_ok=True)
        (self.server_root / "server.toml").write_text(
            'root = "state"\nlisten = "127.0.0.1:0"\n\n[project.example]\norg = "default"\ndurability = "local"\n\n'
            + "".join(f"[worker.{name}]\nlabels = {json.dumps(labels)}\n\n"
                      for name, labels in topology["pools"].items()))
        # Only the server holds the storage credentials; client and node get scoped grants.
        server_env = {**self.env, "HOME": str(self.server_root), "TMPDIR": str(self.server_root)}
        for key in [k for k in self.env if k.startswith("TL_R2_")]:
            del self.env[key]
        self.server, line = _daemon(["taskset", "-c", cores, str(TL), "server", "--config", "server.toml"],
                                    server_env, self.server_root, "stderr")
        if not line.startswith("listening on "):
            _stop(self.server)
            raise RunFailed(f"server: {line}")
        address = line.split()[-1]
        self.port = int(address.rsplit(":", 1)[1])
        self.cli("auth", "--name", "lab", "login", f"https://{address}", "--token-file",
                 str(self.server_root / "state/bootstrap.token"))
        self.nodes: list[tuple[subprocess.Popen, dict]] = []
        self.node_home = 0
        for extra in topology["nodes"]:
            self.start_node(extra)

    @property
    def ports(self) -> list[int] | None:
        return None if self.shape_all else [self.port]

    def start_node(self, extra: dict) -> None:
        command = ["taskset", "-c", self.cores, str(TL), "--json", "auth", "--name", "lab", "token", "create", "node",
                   "--preset", "worker"]
        ticket = subprocess.run(command, cwd=self.checkout, env=self.env, capture_output=True, text=True, check=True)
        token = self.root / "node.token"
        token.write_text(ticket.stdout)
        token.chmod(0o600)
        self.node_home += 1
        home = self.root / f"node-{self.node_home}"
        home.mkdir()
        env = {**self.env, "HOME": str(home), "TMPDIR": str(home), **extra}
        # A node prints nothing once joined: wait until the server answers SQL through one.
        with open(home / "node.log", "a") as log:  # kept for failure diagnosis
            node = subprocess.Popen(["setpriv", "--pdeathsig", "TERM", "taskset", "-c", self.cores, str(TL), "node",
                                     "--join-token-file", str(token)], env=env, cwd=home, start_new_session=True,
                                    stdout=log, stderr=log)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if node.poll() is not None:
                raise RunFailed(f"node exited during startup (code {node.returncode})")
            # Joined = this process holds a session to the server port and the server answers
            # SQL through a node. The `nodes` table stays empty here, so it cannot say which.
            if not self.connected(node.pid):
                time.sleep(0.2)
                continue
            try:
                self.cli("sql", "SELECT COUNT(*) AS n FROM nodes", store=True)
                self.nodes.append((node, extra))
                return
            except RunFailed as error:
                if "no available joined SQL node" not in str(error):
                    raise
            time.sleep(0.2)
        raise RunFailed("node did not join within 60 s")

    def commit(self) -> None:
        """Hosted runs publish only clean Git revisions, so every change is committed."""
        git = ["git", "-C", str(self.checkout), "-c", "user.name=parity", "-c", "user.email=parity@example.test"]
        subprocess.run([*git, "add", "-A"], check=True)
        subprocess.run([*git, "commit", "-qm", "trial", "--allow-empty"], check=True)

    def connected(self, pid: int) -> bool:
        """Whether any process of `pid`'s session has an established TCP link to the server."""
        out = subprocess.run(["ss", "-tnpH", "state", "established", "dst", f"127.0.0.1:{self.port}"],
                             capture_output=True, text=True).stdout
        session = os.getsid(pid)
        for found in __import__("re").findall(r"pid=(\d+)", out):
            try:
                if os.getsid(int(found)) == session:
                    return True
            except ProcessLookupError:
                continue
        return False

    def write(self, files: dict[str, str]) -> None:
        super().write(files)
        self.commit()

    def check(self) -> None:
        super().check()  # codegen and lock files
        self.commit()

    def cli(self, *args: str, timeout: float = 3600, stdin: str | None = None, store: bool = False):
        hosted = ("--store", "lab:example", "--branch", "main") if store else ()
        command = ["taskset", "-c", self.cores, str(TL), "--json", *args, *hosted]
        start = time.perf_counter()
        proc = subprocess.run(command, cwd=self.checkout, env=self.env, input=stdin, capture_output=True,
                              text=True, timeout=timeout)
        wall = time.perf_counter() - start
        if proc.returncode:
            raise RunFailed(f"tl {' '.join(args)} exited {proc.returncode}: {(proc.stderr + proc.stdout).strip()[-2000:]}")
        out = proc.stdout.strip()
        if not out:
            return None, wall
        lines = out.splitlines()
        return (json.loads(out) if len(lines) == 1 else [json.loads(x) for x in lines]), wall

    def stop(self) -> None:
        """A hosted client keeps no local state, so a cold client needs no restart."""

    def clear_residency(self) -> None:
        """Loss of disposable node state: replace every node with one on an empty home."""
        nodes, self.nodes = self.nodes, []
        for node, extra in nodes:
            _stop(node)
            self.start_node(extra)

    def local_state(self) -> dict:
        """The server's catalog and every live node's residency cache."""
        return {"catalog_bytes": measure.du(self.server_root / "state"),
                "cache_bytes": sum(measure.du(self.root / f"node-{i}" / ".cache" / "tensorlane")
                                   for i in range(1, self.node_home + 1))}

    def close(self) -> None:
        for node, _ in self.nodes:
            _stop(node)
        _stop(self.server)
