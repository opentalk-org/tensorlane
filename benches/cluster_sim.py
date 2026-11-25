"""Simulated machines: one `fg server` and N `fg node` machines, each as isolated as a real
host. Every machine is a network, mount and UTS namespace inside one unprivileged user
namespace (the fabric), wired to a bridge by a veth pair whose two ends `tc netem` shapes.
A machine has its own IP, host name, `/etc/hosts`, `/dev/shm`, disk (a private tmpfs) and
CPU cores (`taskset`). The store is a moto S3 server on its own machine, the catalog a
Postgres on the coordinator's machine; nodes reach both, and each other, over the shaped
network only (TCP with TLS). The client is this process, outside the fabric, reaching the
coordinator through a relay as a client on the internet would.

Faults: `Machine.kill()` (kill -9 of every process on it), `stop()` / `cont()` (SIGSTOP and
SIGCONT), `cut(*others)` (drop every packet to and from them, or all) and `heal()`.

The benchmark runs a CPU-bound per-row op (1 ms per row) on 1, 2 and 4 machines over
0.5 ms links and reports wall time, speedup, coordinator CPU per row and peak RSS,
object-store requests per second and bytes over the network per row.

    uv run --project python python benches/cluster_sim.py [rows, default 20000] [machines, default 1,2,4]
"""

from __future__ import annotations

import contextlib
import ctypes
import dataclasses
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
FG = ROOT / "target" / "debug" / "fg"
NET = "10.77.0"
COORD_PORT, PG_PORT, S3_PORT = 7333, 5432, 9000

_LIBC = ctypes.CDLL(None, use_errno=True)
_children: list[subprocess.Popen] = []


def _dies_with_us():
    """In the child: its own process group, and SIGKILL when this process dies."""
    os.setsid()
    _LIBC.prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG


MACHINE_HEADROOM_MB = 3000
# Each machine's node limit (`fg node --memory`): room for a few workers of the default
# memory="4GB" of which tests use a fraction. Without cgroups (FG_NO_CGROUP) it is only
# admission accounting.
MACHINE_MEMORY = "6GB"


def available_memory_mb() -> int:
    meminfo = pathlib.Path("/proc/meminfo").read_text().splitlines()
    return next(int(ln.split()[1]) for ln in meminfo if ln.startswith("MemAvailable")) // 1024


def available() -> str | None:
    """Why the simulation cannot run here, or None."""
    if not FG.exists():
        return f"build the fg binary first: cargo build -p fg ({FG})"
    for tool in ("unshare", "nsenter", "ip", "tc", "taskset", "postgres", "initdb"):
        if subprocess.run(["which", tool], capture_output=True).returncode:
            return f"{tool} is not installed"
    if subprocess.run(["unshare", "-rn", "true"], capture_output=True).returncode:
        return "unprivileged user and network namespaces are not allowed"
    return None


def wait_for(cond, timeout=60.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = cond()
        if v:
            return v
        time.sleep(0.05)
    raise TimeoutError(f"timed out waiting for {what}")


class Proc:
    """A child process whose output lines are collected."""

    def __init__(self, argv, env, pass_fds=()):
        self.p = subprocess.Popen(
            argv,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            pass_fds=pass_fds,
            preexec_fn=_dies_with_us,
        )
        _children.append(self.p)
        self.lines: list[str] = []
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        # FG_SIM_PROC_LOG: every child's output, time-stamped, in one file (with FG_SIM_FG_LOG
        # as the children's FG_LOG, e.g. `fg_node=debug`), to see where a case waits.
        path = os.environ.get("FG_SIM_PROC_LOG")
        out = open(path, "a", buffering=1) if path else None
        name = pathlib.Path(str(self.p.args[-1] if self.p.args else "")).name[:24]
        for line in self.p.stdout:
            self.lines.append(line.rstrip("\n"))
            if out:
                out.write(f"{time.time():.3f} {self.p.pid} {name}: {line}")

    def line(self, prefix, timeout=60.0):
        return self._first(lambda ln: ln.startswith(prefix), timeout, repr(prefix))

    def line_containing(self, text, timeout=60.0):
        return self._first(lambda ln: text in ln, timeout, repr(text))

    def _first(self, match, timeout, what):
        def found():
            hit = next((ln for ln in self.lines if match(ln)), None)
            if hit is None and self.p.poll() is not None:
                raise RuntimeError(f"{self.p.args} exited:\n" + "\n".join(self.lines[-30:]))
            return hit

        return wait_for(found, timeout, f"{what} from {self.p.args}")

    def kill(self):
        if self.p.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.p.pid, signal.SIGKILL)
            self.p.wait()

    def cpu_seconds(self) -> float:
        fields = pathlib.Path(f"/proc/{self.p.pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")

    def peak_rss_mb(self) -> float:
        status = pathlib.Path(f"/proc/{self.p.pid}/status").read_text().splitlines()
        return next(int(ln.split()[1]) for ln in status if ln.startswith("VmHWM")) / 1024


@dataclasses.dataclass(frozen=True)
class Link:
    """Every machine's link to the switch. `rtt_ms` is the round trip between two
    machines: each of the four veth ends on the way adds a quarter of it."""

    rtt_ms: float = 0.5
    rate: str = "10gbit"

    def netem(self) -> list[str]:
        return ["delay", f"{self.rtt_ms / 4}ms", "rate", self.rate, "limit", "100000"]


def _netns(pid: int) -> str:
    return os.readlink(f"/proc/{pid}/ns/net")


def _pids_in(netns: str, skip: int) -> list[int]:
    out = []
    for d in pathlib.Path("/proc").iterdir():
        if d.name.isdigit() and int(d.name) != skip:
            with contextlib.suppress(OSError):
                if os.readlink(d / "ns" / "net") == netns:
                    out.append(int(d.name))
    return out


class Fabric:
    """The user namespace every machine lives in, and the switch connecting them."""

    def __init__(self, tmp: pathlib.Path, link: Link):
        self.tmp, self.link = tmp, link
        # Machine roots stay short: Unix socket paths inside them have a 107-byte limit.
        self.roots = pathlib.Path(tempfile.mkdtemp(prefix="fgm-"))
        self.holder = Proc(
            ["unshare", "-r", "-n", "-m", "sh", "-c", "echo up; exec sleep infinity"], os.environ
        )
        self.holder.line("up")
        self.pid = self.holder.p.pid
        self.machines: dict[str, Machine] = {}
        self.run("ip", "link", "set", "lo", "up")
        self.run("ip", "link", "add", "br0", "type", "bridge")
        self.run("ip", "addr", "add", f"{NET}.1/24", "dev", "br0")
        self.run("ip", "link", "set", "br0", "up")

    def enter(self, pid: int | None = None, uts: bool = False) -> list[str]:
        argv = ["nsenter", "-t", str(pid or self.pid), "-U", "-n", "-m", "--preserve-credentials"]
        return argv + (["-u"] if uts else [])

    def run(self, *argv: str) -> str:
        out = subprocess.run(self.enter() + list(argv), capture_output=True, text=True)
        if out.returncode:
            raise RuntimeError(f"{' '.join(argv)}: {out.stderr.strip()}")
        return out.stdout

    def hosts_file(self) -> pathlib.Path:
        """`/etc/hosts` of every machine: every machine's name, as DNS would give it."""
        path = self.tmp / "hosts"
        lines = ["127.0.0.1 localhost"] + [f"{m.ip} {m.name}" for m in self.machines.values()]
        path.write_text("\n".join(lines) + "\n")
        return path

    def machine(self, name: str, cores: str) -> Machine:
        m = Machine(self, name, f"{NET}.{10 + len(self.machines)}", cores)
        self.machines[name] = m
        self.hosts_file()
        return m

    def bytes(self) -> dict[str, int]:
        """Bytes each machine sent plus received, counted at the switch."""
        out = {}
        for link in json.loads(self.run("ip", "-j", "-s", "link", "show")):
            name = link["ifname"]
            if name.startswith("v-"):
                s = link["stats64"]
                out[name[2:]] = s["rx"]["bytes"] + s["tx"]["bytes"]
        return out

    def relay(self, machine: Machine, port: int) -> int:
        """A port on this host's loopback that reaches `machine`'s port through the
        switch: a listening socket made here, served by a process inside the fabric."""
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sock.listen(64)
        Proc(
            self.enter() + [sys.executable, "-c", RELAY, str(sock.fileno()), machine.ip, str(port)],
            os.environ,
            pass_fds=(sock.fileno(),),
        )
        local = sock.getsockname()[1]
        sock.close()
        return local

    def close(self):
        for m in self.machines.values():
            m.kill()
            m.holder.kill()
        self.holder.kill()
        subprocess.run(["rm", "-rf", str(self.roots)])


RELAY = """
import asyncio, socket, sys

fd, host, port = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])

async def pipe(r, w):
    try:
        while data := await r.read(1 << 16):
            w.write(data)
            await w.drain()
    except OSError:
        pass
    finally:
        w.close()

async def handle(r, w):
    try:
        r2, w2 = await asyncio.open_connection(host, port)
    except OSError:
        w.close()
        return
    await asyncio.gather(pipe(r, w2), pipe(r2, w))

async def main():
    server = await asyncio.start_server(handle, sock=socket.socket(fileno=fd))
    await server.serve_forever()

asyncio.run(main())
"""


class Machine:
    """One simulated host: its own network, mounts, host name, disk and cores."""

    def __init__(self, fabric: Fabric, name: str, ip: str, cores: str):
        self.fabric, self.name, self.ip, self.cores = fabric, name, ip, cores
        self.root = fabric.roots / name
        self.root.mkdir()
        nss = fabric.tmp / "nsswitch.conf"
        nss.write_text("hosts: files\n")
        setup = "; ".join(
            [
                "set -e",
                f"hostname {name}",
                "mount -t tmpfs -o mode=1777 tmpfs /dev/shm",
                "mount -t tmpfs tmpfs /run/nscd",
                f"mount --bind {fabric.tmp / 'hosts'} /etc/hosts",
                f"mount --bind {nss} /etc/nsswitch.conf",
                f"mount -t tmpfs -o mode=0755 tmpfs {self.root}",
                f"mkdir {self.root}/home {self.root}/tmp",
                "ip link set lo up",
                "echo up",
                "exec sleep infinity",
            ]
        )
        fabric.hosts_file()
        self.holder = Proc(fabric.enter() + ["unshare", "-n", "-m", "-u", "sh", "-c", setup], os.environ)
        self.holder.line("up")
        self.pid = self.holder.p.pid
        self.netns = _netns(self.pid)
        self.veth = f"v-{name}"
        fabric.run(
            "ip", "link", "add", self.veth, "type", "veth", "peer", "name", "eth0", "netns", str(self.pid)
        )
        fabric.run("ip", "link", "set", self.veth, "master", "br0", "up")
        self.run("ip", "addr", "add", f"{ip}/24", "dev", "eth0")
        self.run("ip", "link", "set", "eth0", "up")
        for dev, run in (("eth0", self.run), (self.veth, fabric.run)):
            # Band 1:2 carries traffic through the link's netem; band 1:1 drops (cuts).
            run(
                "tc",
                "qdisc",
                "add",
                "dev",
                dev,
                "root",
                "handle",
                "1:",
                "prio",
                "bands",
                "3",
                "priomap",
                *["1"] * 16,
            )
            run("tc", "qdisc", "add", "dev", dev, "parent", "1:1", "handle", "10:", "netem", "loss", "100%")
            run(
                "tc",
                "qdisc",
                "add",
                "dev",
                dev,
                "parent",
                "1:2",
                "handle",
                "20:",
                "netem",
                *fabric.link.netem(),
            )
        self.procs: list[Proc] = []

    def enter(self) -> list[str]:
        return self.fabric.enter(self.pid, uts=True)

    def run(self, *argv: str) -> str:
        out = subprocess.run(self.enter() + list(argv), capture_output=True, text=True)
        if out.returncode:
            raise RuntimeError(f"{self.name}: {' '.join(argv)}: {out.stderr.strip()}")
        return out.stdout

    def start(self, argv: list[str], env: dict, user: bool = False) -> Proc:
        """Run `argv` on this machine's cores, in `cwd` /. `user`: as a non-root user
        (Postgres refuses to run as root)."""
        wrap = ["unshare", "-U", "--map-user=1000", "--map-group=100"] if user else []
        p = Proc(self.enter() + ["--wd=/", "taskset", "-c", self.cores, *wrap, *argv], env)
        self.procs.append(p)
        return p

    def pids(self) -> list[int]:
        return _pids_in(self.netns, self.pid)

    def _signal(self, sig):
        for pid in self.pids():
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, sig)

    def kill(self):
        """Power cut: kill -9 of every process on the machine (its disk stays)."""
        self._signal(signal.SIGKILL)
        for p in self.procs:
            p.p.wait()
        self.procs = []

    def stop(self):
        self._signal(signal.SIGSTOP)

    def cont(self):
        self._signal(signal.SIGCONT)

    def cut(self, *others: Machine):
        """Drop every packet between this machine and `others` (default: every machine)."""
        others = others or tuple(m for m in self.fabric.machines.values() if m is not self)
        for o in others:
            match = ["protocol", "ip", "prio", "1", "u32", "match", "ip"]
            self.run(
                "tc",
                "filter",
                "add",
                "dev",
                "eth0",
                "parent",
                "1:",
                *match,
                "dst",
                f"{o.ip}/32",
                "flowid",
                "1:1",
            )
            self.fabric.run(
                "tc",
                "filter",
                "add",
                "dev",
                self.veth,
                "parent",
                "1:",
                *match,
                "src",
                f"{o.ip}/32",
                "flowid",
                "1:1",
            )

    def heal(self):
        with contextlib.suppress(RuntimeError):
            self.run("tc", "filter", "del", "dev", "eth0", "parent", "1:", "prio", "1")
        with contextlib.suppress(RuntimeError):
            self.fabric.run("tc", "filter", "del", "dev", self.veth, "parent", "1:", "prio", "1")


STORE = """
import collections, io, json, os, sys, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from moto.server import DomainDispatcherApplication, create_backend_app

app = DomainDispatcherApplication(create_backend_app)
counts = collections.Counter()
lock = threading.Lock()
LOG = os.environ.get("FG_SIM_STORE_LOG")

def counted(environ, start_response):
    if environ["PATH_INFO"] == "/_sim/stats":
        with lock:
            body = json.dumps(counts).encode()
        start_response("200 OK", [("Content-Type", "application/json")])
        return [body]
    with lock:
        counts[environ["REQUEST_METHOD"]] += 1
    t0 = time.time()
    out = app(environ, start_response)
    # FG_SIM_STORE_LOG: one line per request (time, machine, method, key, body bytes, range,
    # ms in the store), to tell which code path makes the requests a case counts.
    if LOG:
        with lock, open(LOG, "a") as f:
            f.write(f"{t0:.3f} {environ['REMOTE_ADDR']} {environ['REQUEST_METHOD']} "
                    f"{environ['PATH_INFO']}?{environ['QUERY_STRING']} {environ.get('CONTENT_LENGTH') or 0} {environ.get('HTTP_RANGE', '-').replace(' ', '')} {(time.time() - t0) * 1000:.0f}ms\\n")
    return out


class Handler(BaseHTTPRequestHandler):
    # Keep-alive, as S3 and R2 do: one connection per client, not one per request
    # (werkzeug's server closes every connection).
    protocol_version = "HTTP/1.1"
    # A response's headers and body go in separate writes: with Nagle on, the body waits
    # for the headers' ACK, one round trip S3 does not add.
    disable_nagle_algorithm = True

    def serve(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n)
        path, _, query = self.path.partition("?")
        environ = {
            "REQUEST_METHOD": self.command,
            "SCRIPT_NAME": "",
            "PATH_INFO": urllib.parse.unquote_to_bytes(path).decode("latin1"),
            "QUERY_STRING": query,
            "SERVER_NAME": "s3",
            "SERVER_PORT": str(self.server.server_address[1]),
            "SERVER_PROTOCOL": "HTTP/1.1",
            "REMOTE_ADDR": self.client_address[0],
            "REMOTE_PORT": self.client_address[1],
            "CONTENT_LENGTH": str(n),
            "CONTENT_TYPE": self.headers.get("Content-Type", ""),
            "wsgi.version": (1, 0),
            "wsgi.url_scheme": "http",
            "wsgi.input": io.BytesIO(body),
            "wsgi.errors": sys.stderr,
            "wsgi.multithread": True,
            "wsgi.multiprocess": False,
            "wsgi.run_once": False,
        }
        for k, v in self.headers.items():
            key = k.upper().replace("-", "_")
            if key not in ("CONTENT_TYPE", "CONTENT_LENGTH"):
                environ["HTTP_" + key] = v
        started = []
        chunks = []

        def start_response(status, headers, exc_info=None):
            started[:] = [status, headers]
            return chunks.append

        result = counted(environ, start_response)
        try:
            chunks.extend(result)
        finally:
            getattr(result, "close", lambda: None)()
        data = b"".join(chunks)
        status, headers = started
        code, _, reason = status.partition(" ")
        self.send_response(int(code), reason)
        for k, v in headers:
            if k.lower() not in ("connection", "transfer-encoding", "content-length"):
                self.send_header(k, v)
        if self.command == "HEAD":
            length = next((v for k, v in headers if k.lower() == "content-length"), "0")
            self.send_header("Content-Length", length)
        else:
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = serve

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    # As S3 does, take every connection a client opens at once: the default backlog of 5
    # drops the SYNs of parallel uploads, which then wait seconds for a retry.
    request_queue_size = 1024

    def handle_error(self, request, client_address):
        pass  # a client that hung up


server = Server(("0.0.0.0", int(sys.argv[1])), Handler)
print("store up", flush=True)
server.serve_forever()
"""


class Sim:
    """A cluster of simulated machines: `s3` (the object store), `coord` (`fg server` and
    its Postgres catalog) and `m1`…`mN` (`fg node`). Cores: the coordinator, the store and
    this process share core 0; machines take cores 1.. in turn."""

    def __init__(
        self,
        tmp: pathlib.Path,
        machines: int = 0,
        link: Link | None = None,
        **env: str,
    ):
        self.tmp = tmp
        tmp.mkdir(parents=True, exist_ok=True)
        self.fabric = Fabric(tmp, link or Link())
        self.cores = list(range(os.cpu_count() or 1))
        self.base = {
            **{k: v for k, v in os.environ.items() if not k.startswith(("FG_", "AWS_"))},
            "AWS_ACCESS_KEY_ID": "fg",
            "AWS_SECRET_ACCESS_KEY": "fg",
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_ENDPOINT_URL": f"http://s3:{S3_PORT}",
            "FG_PYTHON": sys.executable,
            "FG_NO_CGROUP": "1",
            "FG_COMMIT_INTERVAL_MS": "200",
            "FG_LOG": os.environ.get("FG_SIM_FG_LOG", "warn"),
        }
        self.base.update(env)
        self.s3 = self.fabric.machine("s3", "0")
        self.coord = self.fabric.machine("coord", "0")
        log = {k: v for k, v in os.environ.items() if k == "FG_SIM_STORE_LOG"}
        self.store_proc = self.s3.start([sys.executable, "-c", STORE, str(S3_PORT)], self._env(self.s3, **log))
        self.store_proc.line("store up")
        self.s3_port = self.fabric.relay(self.s3, S3_PORT)
        self.s3_url = f"http://127.0.0.1:{self.s3_port}"
        wait_for(lambda: self._store_answers(), 30, "the object store")
        self.boto().create_bucket(Bucket="fgsim")
        self.store = "s3://fgsim/root"
        self._start_postgres()
        self.start_server()
        self.client_port = self.fabric.relay(self.coord, COORD_PORT)
        self.address = f"fg://127.0.0.1:{self.client_port}"
        self.nodes: dict[str, Proc] = {}
        self.machines: dict[str, Machine] = {}
        for _ in range(machines):
            self.add_machine()

    def _env(self, m: Machine, **extra: str) -> dict:
        home = m.root / "home"
        return {**self.base, "HOME": str(home), "TMPDIR": str(m.root / "tmp"), **extra}

    def _store_answers(self) -> bool:
        with contextlib.suppress(OSError):
            urllib.request.urlopen(f"{self.s3_url}/_sim/stats", timeout=2).read()
            return True
        return False

    def boto(self):
        import boto3

        return boto3.client(
            "s3",
            endpoint_url=self.s3_url,
            region_name="us-east-1",
            aws_access_key_id="fg",
            aws_secret_access_key="fg",
        )

    def store_requests(self) -> dict[str, int]:
        return json.loads(urllib.request.urlopen(f"{self.s3_url}/_sim/stats", timeout=10).read())

    def _start_postgres(self):
        data = self.coord.root / "pg"
        env = self._env(self.coord)
        init = self.coord.start(["initdb", "-D", str(data), "--auth=trust", "-U", "fg"], env, user=True)
        init.p.wait()
        if init.p.returncode:
            raise RuntimeError("initdb failed:\n" + "\n".join(init.lines))
        self.coord.run("sh", "-c", f"echo 'host all all {NET}.0/24 trust' >> {data}/pg_hba.conf")
        pg = self.coord.start(
            ["postgres", "-D", str(data), "-k", "", "-p", str(PG_PORT), "-h", "0.0.0.0"],
            env,
            user=True,
        )
        wait_for(lambda: "ready to accept" in "\n".join(pg.lines) or pg.p.poll() is not None, 30, "postgres")
        if pg.p.poll() is not None:
            raise RuntimeError("postgres exited:\n" + "\n".join(pg.lines))

    def start_server(self):
        """Start `fg server` on `coord` (again, after `kill_server`: same state and catalog)."""
        env = self._env(
            self.coord,
            FG_STATE_DIR=str(self.coord.root / "state"),
            FG_LISTEN=f"0.0.0.0:{COORD_PORT}",
            FG_CATALOG=f"postgres://fg@coord:{PG_PORT}/postgres",
        )
        self.server = self.coord.start([str(FG), "server", "--store", self.store], env)
        self.server.line("fg server on ")
        ca = self.coord.run("cat", str(self.coord.root / "state" / "tls" / "ca.pem"))
        self.ca = self.tmp / "ca.pem"
        self.ca.write_text(ca)

    def token(self, *args: str) -> str:
        """`fg token create ARGS`, run where `fg server` runs."""
        env = {**self._env(self.coord), "FG_STATE_DIR": str(self.coord.root / "state")}
        out = subprocess.run(
            self.coord.enter() + [str(FG), "token", "create", *args], env=env, capture_output=True, text=True
        )
        if out.returncode:
            raise RuntimeError(f"fg token create {' '.join(args)}: {out.stderr}")
        return out.stdout.strip()

    def kill_server(self):
        self.server.kill()
        self.coord.procs.remove(self.server)

    def add_machine(self, name: str | None = None, **env: str) -> Machine:
        name = name or f"m{len(self.machines) + 1}"
        free = available_memory_mb()
        if free < MACHINE_HEADROOM_MB:
            # The host's OOM killer picks from every process of the user, its session
            # services too: a run that starves the host stops here instead.
            raise MemoryError(f"{free} MB available, a machine needs {MACHINE_HEADROOM_MB} MB")
        spare = self.cores[1:] or self.cores
        m = self.fabric.machine(name, str(spare[len(self.machines) % len(spare)]))
        self.machines[name] = m
        self.start_node(m, **env)
        return m

    def start_node(self, m: Machine, **env: str) -> Proc:
        n = m.start(
            [str(FG), "node", "--connect", f"fg://coord:{COORD_PORT}", "--memory", MACHINE_MEMORY],
            self._env(
                m,
                FG_CA=str(self.ca),
                FG_HOST_ID=m.name,
                FG_HOST_LABELS=m.name,
                FG_TOKEN=self.token("--node", "--org", "sim", "--hosts", m.name),
                FG_NODE_DIR=str(m.root / "node"),
                FG_CACHE_ROOT=str(m.root / "cache"),
                **env,
            ),
        )
        n.line("fg node ")
        self.nodes[m.name] = n
        return n

    def project(self, name: str | None = None):
        import fieldgraph as fg

        name = name or f"s{uuid.uuid4().hex[:8]}"
        os.environ["FG_CA"] = str(self.ca)
        os.environ["FG_TOKEN"] = self.token("--org", "sim")
        return fg.project(name, cluster=self.address)

    def close(self):
        self.fabric.close()


# The benchmark.

OPS = """
import time

def burn(x: int) -> int:
    end = time.thread_time() + 0.001
    h = x
    while time.thread_time() < end:
        h = (h * 1103515245 + 12345) % 2**31
    return h
"""


def client_project(tmp: pathlib.Path, source: str, name: str):
    """A client project directory holding `source` as module `name`, made the working
    directory so the code bundle carries it to every machine; the module."""
    import importlib

    root = tmp / "client"
    root.mkdir(exist_ok=True)
    (root / "pyproject.toml").write_text('[project]\nname = "client"\nversion = "0"\n')
    (root / f"{name}.py").write_text(textwrap.dedent(source))
    os.chdir(root)
    sys.path.insert(0, str(root))
    return importlib.import_module(name)


def measure(n: int, machines: int, m) -> dict:
    import fieldgraph as fg

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-sim-"))
    sim = Sim(tmp, machines, Link(0.5, "10gbit"), FG_COMMIT_INTERVAL_MS="2000")
    try:
        p = sim.project()
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
        t["y"] = fg.op(m.burn)(t.x)
        net, cpu, req = sim.fabric.bytes(), sim.server.cpu_seconds(), sim.store_requests()
        start = time.monotonic()
        job = p.run(t.y).wait(3600)
        wall = time.monotonic() - start
        assert job.status == "succeeded", job._error
        got = p.sql("SELECT count(*) AS n FROM nums WHERE y IS NOT NULL").to_pylist()[0]["n"]
        assert got == n, got
        net2 = sim.fabric.bytes()
        return {
            "wall": wall,
            "coord_us_per_row": (sim.server.cpu_seconds() - cpu) / n * 1e6,
            "coord_mb": sim.server.peak_rss_mb(),
            "store_req_per_s": (sum(sim.store_requests().values()) - sum(req.values())) / wall,
            "net_bytes_per_row": sum(net2[k] - net.get(k, 0) for k in net2 if k.startswith("m")) / n,
        }
    finally:
        sim.close()
        subprocess.run(["rm", "-rf", str(tmp)])


def main(n: int, counts: list[int]) -> None:
    sys.path.insert(0, str(ROOT / "benches"))
    from _common import hardware

    why = available()
    if why:
        sys.exit(why)
    m = client_project(pathlib.Path(tempfile.mkdtemp(prefix="fg-sim-client-")), OPS, "sim_ops")
    print(f"machine: {hardware()}; {n} rows of a 1 ms CPU op; links 0.5 ms RTT, 10 Gbit")
    print(
        f"{'machines':>8} {'wall s':>7} {'speedup':>7} {'coord us/row':>12} {'coord MB':>8} {'store req/s':>11} {'net B/row':>9} {'load':>5}"
    )
    one = None
    for k in counts:
        r = measure(n, k, m)
        one = r["wall"] if k == 1 else one
        print(
            f"{k:8} {r['wall']:7.1f} {one / r['wall'] if one else float('nan'):7.2f} {r['coord_us_per_row']:12.1f} "
            f"{r['coord_mb']:8.0f} {r['store_req_per_s']:11.1f} {r['net_bytes_per_row']:9.0f} {os.getloadavg()[0]:5.1f}",
            flush=True,
        )


if __name__ == "__main__":
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 20000
    machines = [int(x) for x in sys.argv[2].split(",")] if len(sys.argv) > 2 else [1, 2, 4]
    main(rows, machines)
