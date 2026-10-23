"""Machines as containers: one `fg server`, a Postgres catalog, a moto S3 store and N
`fg node` machines, each a rootless Docker container with 1 vCPU (`--cpus=1`), its own
memory limit, disk (a volume), `/dev/shm`, host name and address on one Docker network.
The containers run Debian trixie with this host's `/nix`, uv Python and worktree mounted
read-only, so they run the debug `fg` binary and the Python venv as built here. Clients
connect to node runtimes' data ports (queries, uploads), which only the Docker network
reaches: this process sets the machines up and runs each client in a container of its own
on that network (`Cluster.client`), which runs this file's `inside` half.

Runs: (1) a 1 ms CPU op over 30k rows at 1, 2, 3 and 6 machines, 3 times each, and a fit
of the Universal Scalability Law projected to 10, 50 and 100 machines; (2) a `by=` dedup
on 6 machines; (3) a DDP group of 6 ranks, one per machine; (4) `docker kill` of 2 of 6
machines mid-job; (5) a 1→1 op on 3 machines streaming into a consumer on a 4th: the
first row's latency, the output against test mode, and `docker kill` of a producer;
(6) uploads by 3 clients at once through 1 or 3 machines.

    export DOCKER_HOST=unix:///run/user/1000/docker.sock
    uv run --project python python benches/cluster_docker.py speedup [rows] [machines] [repeats]
    # FG_BIN=target/release/fg runs a release fg server and fg node
    uv run --project python python benches/cluster_docker.py by|ddp|kill|xstream|ingest

It starts only with 6 GB available, and a watchdog removes every container of the run as
soon as less than 2 GB is available.
"""

from __future__ import annotations

import contextlib
import json
import os
import pathlib
import shutil
import statistics
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
FG = pathlib.Path(os.environ.get("FG_BIN") or ROOT / "target" / "debug" / "fg")
IMAGE = "docker.io/library/debian:trixie-slim"
UV_PYTHON = pathlib.Path.home() / ".local" / "share" / "uv" / "python"
START_MB, FLOOR_MB = 6000, 2000
NODE_MEMORY, WORKER_MEMORY = "1GB", "256MB"
COORD_PORT, S3_PORT, PG_PORT = 7333, 9000, 5432


def available_mb() -> int:
    meminfo = pathlib.Path("/proc/meminfo").read_text().splitlines()
    return next(int(ln.split()[1]) for ln in meminfo if ln.startswith("MemAvailable")) // 1024


def wait_for(cond, timeout=120.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = cond()
        if v:
            return v
        time.sleep(0.2)
    raise TimeoutError(f"timed out waiting for {what}")


def docker(*args: str, check=True) -> str:
    """The `docker` CLI against `DOCKER_HOST` (rootless dockerd); stdout, with stderr for
    `logs`."""
    out = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and out.returncode:
        raise RuntimeError(f"docker {' '.join(args[:3])}: {out.stderr.strip()}")
    return out.stdout + (out.stderr if args[0] == "logs" else "")


STORE = """
import collections, json, sys, threading
from moto.server import DomainDispatcherApplication, create_backend_app
from werkzeug.serving import run_simple

app = DomainDispatcherApplication(create_backend_app)
counts = collections.Counter()
lock = threading.Lock()

def counted(environ, start_response):
    if environ["PATH_INFO"] == "/_sim/stats":
        with lock:
            body = json.dumps(counts).encode()
        start_response("200 OK", [("Content-Type", "application/json")])
        return [body]
    with lock:
        counts[environ["REQUEST_METHOD"]] += 1
    return app(environ, start_response)

run_simple("0.0.0.0", 9000, counted, threaded=True)
"""


class Cluster:
    """Containers on one Docker network, named `<run>-<role>`."""

    def __init__(self, tmp: pathlib.Path):
        if available_mb() < START_MB:
            raise MemoryError(f"{available_mb()} MB available; the run starts with {START_MB} MB")
        self.tmp, self.run = tmp, f"fgc{uuid.uuid4().hex[:6]}"
        self.net = self.run
        self.machines: list[str] = []
        self.stopped = threading.Event()
        docker("network", "create", self.net)
        threading.Thread(target=self._watchdog, daemon=True).start()
        try:
            self._start_services()
        except BaseException:
            self.close()
            raise

    def _start_services(self):
        env = {
            "AWS_ACCESS_KEY_ID": "fg",
            "AWS_SECRET_ACCESS_KEY": "fg",
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_ENDPOINT_URL": f"http://{self.run}-s3:{S3_PORT}",
            "FG_PYTHON": sys.executable,
            # The image has no CA bundle; HTTP clients refuse to build without one.
            "SSL_CERT_FILE": os.path.realpath("/etc/ssl/certs/ca-certificates.crt"),
            "FG_NO_CGROUP": "1",
            "FG_COMMIT_INTERVAL_MS": "2000",
            "FG_LOG": "warn",
            "HOME": "/m/home",
            "TMPDIR": "/m/tmp",
        }
        self.env = env
        self.s3_port = self._start("s3", [sys.executable, "-c", STORE], publish=S3_PORT, cpus=None)
        wait_for(lambda: self._answers(f"http://127.0.0.1:{self.s3_port}/_sim/stats"), what="the store")
        import boto3

        boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{self.s3_port}",
            region_name="us-east-1",
            aws_access_key_id="fg",
            aws_secret_access_key="fg",
        ).create_bucket(Bucket="fgsim")
        # Postgres refuses to run as root: the container's root prepares /m/pg for uid 1000.
        as_pg = "setpriv --reuid=1000 --regid=100 --clear-groups"
        initdb, postgres = (os.path.realpath(shutil.which(b)) for b in ("initdb", "postgres"))
        pg = (f"echo 'pg:x:1000:100::/m:/bin/sh' >> /etc/passwd && mkdir -p /m/pg && chown 1000:100 /m/pg && {as_pg} {initdb} -D /m/pg --auth=trust -U fg >/dev/null"
              f" && echo 'host all all 0.0.0.0/0 trust' >> /m/pg/pg_hba.conf"
              f" && exec {as_pg} {postgres} -D /m/pg -k '' -h 0.0.0.0")  # fmt: skip
        self._start("pg", ["sh", "-c", pg], cpus=None)
        wait_for(lambda: "ready to accept" in docker("logs", f"{self.run}-pg", check=False), what="postgres")
        self.start_server()
        self.address = f"fg://127.0.0.1:{self.coord_port}"

    def _answers(self, url: str) -> bool:
        with contextlib.suppress(OSError):
            urllib.request.urlopen(url, timeout=2).read()
            return True
        return False

    def _watchdog(self):
        while not self.stopped.is_set():
            if available_mb() < FLOOR_MB:
                print(f"watchdog: {available_mb()} MB available; removing the run", flush=True)
                self.close()
                os._exit(3)
            time.sleep(0.5)

    def _start(self, role, argv, publish=None, cpus="1", memory="1500m", env=None) -> int | None:
        name = f"{self.run}-{role}"
        mounts = ["-v", "/nix:/nix:ro", "-v", f"{UV_PYTHON}:{UV_PYTHON}:ro", "-v", f"{ROOT}:{ROOT}:ro"]
        mounts += ["-v", f"{self.tmp}:{self.tmp}", "--mount", "type=volume,dst=/m"]
        args = ["run", "-d", "--rm", "--name", name, "--hostname", name, "--network", self.net]
        args += ["--memory", memory, "--shm-size", "256m", *mounts, "-w", "/m"]
        args += ["--cpus", cpus] if cpus else []
        args += [*(["-p", f"127.0.0.1::{publish}"] if publish else [])]
        for k, v in {**self.env, **(env or {})}.items():
            args += ["-e", f"{k}={v}"]
        prep = 'mkdir -p /m/home /m/tmp && chmod 777 /m && exec "$@"'
        docker(*args, IMAGE, "sh", "-c", prep, "sh", *argv)
        if publish:
            return int(docker("port", name, f"{publish}/tcp").split()[0].rsplit(":", 1)[1])
        return None

    def start_server(self):
        env = {"FG_STATE_DIR": "/m/state", "FG_LISTEN": f"0.0.0.0:{COORD_PORT}",
               "FG_CATALOG": f"postgres://fg@{self.run}-pg:{PG_PORT}/postgres"}  # fmt: skip
        self.coord_port = self._start(
            "coord", [str(FG), "server", "--store", "s3://fgsim/root"], publish=COORD_PORT, cpus=None, env=env
        )
        wait_for(lambda: "fg server on" in docker("logs", f"{self.run}-coord", check=False), what="fg server")
        self.ca = self.tmp / "ca.pem"
        self.ca.write_text(docker("exec", f"{self.run}-coord", "cat", "/m/state/tls/ca.pem"))

    def token(self, *args: str) -> str:
        return docker(
            "exec", "-e", "FG_STATE_DIR=/m/state", f"{self.run}-coord", str(FG), "token", "create", *args
        ).strip()

    def add_machine(self) -> str:
        name = f"m{len(self.machines) + 1}"
        env = {"FG_CA": str(self.ca), "FG_HOST_ID": name, "FG_HOST_LABELS": name,
               "FG_TOKEN": self.token("--node", "--hosts", name), "FG_NODE_DIR": "/m/node",
               "FG_CACHE_ROOT": "/m/cache"}  # fmt: skip
        argv = [str(FG), "node", "--connect", f"fg://{self.run}-coord:{COORD_PORT}", "--memory", NODE_MEMORY]
        self._start(name, argv, env=env)
        wait_for(lambda: "fg node " in docker("logs", f"{self.run}-{name}", check=False), what=name)
        self.machines.append(name)
        return name

    def client(self, what: str, *args, ec: pathlib.Path | None = None, wait=True):
        """Run `inside(what, *args)` in a client container on the cluster's network, as a
        new project; its JSON result. `wait=False`: the started `subprocess.Popen`."""
        name = f"p{uuid.uuid4().hex[:8]}"
        env = {"FG_CA": str(self.ca), "FG_TOKEN": self.token("--project", name)}
        role = f"client-{uuid.uuid4().hex[:4]}"
        argv = [sys.executable, str(pathlib.Path(__file__).resolve()), "inside", what,
                json.dumps([f"fg://{self.run}-coord:{COORD_PORT}", name, str(ec or self.tmp / "ec.jsonl"), *args])]  # fmt: skip
        mounts = ["-v", "/nix:/nix:ro", "-v", f"{UV_PYTHON}:{UV_PYTHON}:ro", "-v", f"{ROOT}:{ROOT}:ro"]
        mounts += ["-v", f"{self.tmp}:{self.tmp}"]
        cmd = ["docker", "run", "--rm", "--name", f"{self.run}-{role}", "--network", self.net, *mounts]
        cmd += ["--memory", "2g", "-w", str(self.tmp)]
        for k, v in {**self.env, **env, "HOME": str(self.tmp / role), "TMPDIR": str(self.tmp)}.items():
            cmd += ["-e", f"{k}={v}"]
        cmd += [IMAGE, *argv]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if not wait:
            return proc
        return client_result(proc)

    def kill(self, machine: str):
        docker("kill", f"{self.run}-{machine}")

    def project(self):
        import fieldgraph as fg

        name = f"p{uuid.uuid4().hex[:8]}"
        os.environ["FG_CA"] = str(self.ca)
        os.environ["FG_TOKEN"] = self.token("--project", name)
        return fg.project(name, cluster=self.address)

    def catalog_rows(self) -> dict[str, int]:
        """Rows of the catalog tables that grow with commits."""
        psql = os.path.realpath(shutil.which("psql"))
        q = "SELECT (SELECT count(*) FROM logs), (SELECT count(*) FROM table_versions), (SELECT count(*) FROM leases)"
        out = docker(
            "exec", f"{self.run}-pg", psql, "-h", "127.0.0.1", "-U", "fg", "-d", "postgres", "-tA", "-c", q
        )
        logs, versions, leases = (int(x) for x in out.strip().split("|"))
        return {"logs": logs, "versions": versions, "leases": leases}

    def store_requests(self) -> int:
        url = f"http://127.0.0.1:{self.s3_port}/_sim/stats"
        return sum(json.loads(urllib.request.urlopen(url, timeout=10).read()).values())

    def coord_stats(self) -> tuple[float, float]:
        """The coordinator's CPU seconds and peak RSS (MB), from its container's cgroup."""
        out = docker("exec", f"{self.run}-coord", "sh", "-c",
                     "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak")  # fmt: skip
        lines = out.split()
        cpu = int(lines[lines.index("usage_usec") + 1]) / 1e6
        return cpu, int(lines[-1]) / 2**20

    def close(self):
        self.stopped.set()
        names = docker("ps", "-a", "--format", "{{.Names}}", check=False).split()
        mine = [n for n in names if n.startswith(self.run)]
        if mine:
            docker("rm", "-f", "-v", *mine, check=False)
        docker("network", "rm", "-f", self.net, check=False)


OPS = """
import json, os, time
from dataclasses import dataclass, field
from typing import Iterable, Iterator

EC = {ec!r}

def note(**kv):
    with open(EC, "a") as f:
        f.write(json.dumps({{**kv, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def burn(x: int) -> int:
    end = time.thread_time() + 0.001
    h = x
    while time.thread_time() < end:
        h = (h * 1103515245 + 12345) % 2**31
    return h

def slow_double(x: int) -> int:
    note(op="double", x=x)
    if os.environ.get("FG_HOST_ID"):
        time.sleep(0.01)
    return 2 * x

@dataclass
class Seen:
    keys: list = field(default_factory=list)

def dedup(rows: Iterable[dict], seen: Seen) -> Iterator[object]:
    keys = set(seen.keys)
    for i, r in enumerate(rows):
        note(op="dedup", key=r["k"])
        if r["k"] not in keys:
            keys.add(r["k"])
            yield {{"id": r["k"], "first": r["id"]}}
        if i % 3 == 2:
            yield Seen(sorted(keys))

def stream_double(x: int) -> int:
    note(op="double", x=x, t=time.time())
    time.sleep(0.005)
    return 2 * x

def consume(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        note(op="consume", x=r["x"], t=time.time())
        yield {{"x": r["x"], "d": r["d"]}}

def train(rows: Iterable[dict]) -> Iterator[dict]:
    import torch
    import torch.distributed as dist
    dist.init_process_group("gloo")
    total = torch.tensor([float(dist.get_rank())])
    dist.all_reduce(total)
    note(op="rank", rank=dist.get_rank(), sum=total.item())
    n = sum(1 for _ in rows)
    dist.destroy_process_group()
    yield {{"n": n, "sum": total.item()}}
"""


def client_module(tmp: pathlib.Path, ec: pathlib.Path):
    import importlib

    root = tmp / "client"
    root.mkdir(exist_ok=True)
    (root / "pyproject.toml").write_text('[project]\nname = "client"\nversion = "0"\n')
    name = f"dock_ops_{uuid.uuid4().hex[:6]}"
    (root / f"{name}.py").write_text(textwrap.dedent(OPS.format(ec=str(ec))))
    os.chdir(root)
    sys.path.insert(0, str(root))
    return importlib.import_module(name)


def client_result(proc: subprocess.Popen):
    out, _ = proc.communicate()
    if proc.returncode:
        raise RuntimeError(f"client exited {proc.returncode}: {out[-2000:]}")
    return json.loads(out.strip().splitlines()[-1])


def signal_file(ec: pathlib.Path, name: str) -> pathlib.Path:
    return ec.parent / f"{ec.name}.{name}"


def handshake(ec: pathlib.Path, name: str, timeout=900.0):
    """Client side: say `name` is reached, then wait for the host's go."""
    signal_file(ec, name).touch()
    wait_for(lambda: signal_file(ec, f"{name}.go").exists(), timeout, f"go after {name}")


def host_step(ec: pathlib.Path, name: str, timeout=900.0):
    """Host side: wait for the client to reach `name`; the caller acts, then `go`."""
    wait_for(lambda: signal_file(ec, name).exists(), timeout, name)


def go(ec: pathlib.Path, name: str):
    signal_file(ec, f"{name}.go").touch()


def client_project(address: str, name: str):
    import fieldgraph as fg

    return fg.project(name, cluster=address)


def with_cluster(machines: int, run):
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-dock-"))
    ec = tmp / "ec.jsonl"
    ec.touch()
    os.chmod(tmp, 0o777)
    os.chmod(ec, 0o666)
    c = Cluster(tmp)
    try:
        for _ in range(machines):
            c.add_machine()
        return run(c, ec)
    finally:
        c.close()
        subprocess.run(["rm", "-rf", str(tmp)])


def events(ec: pathlib.Path) -> list[dict]:
    return [json.loads(ln) for ln in ec.read_text().splitlines()]


def inside_throughput(address, name, ec, n):
    import fieldgraph as fg

    m = client_module(pathlib.Path(ec).parent, pathlib.Path(ec))
    p = client_project(address, name)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
    burn = fg.op(m.burn)
    t["y"] = burn(t.x)
    p.worker("burn", ops=[burn], memory=WORKER_MEMORY, count=1, hosts="*")
    handshake(pathlib.Path(ec), "start")
    start = time.monotonic()
    job = p.run(t.y).wait(3600)
    wall = time.monotonic() - start
    assert job.status == "succeeded", job._error
    handshake(pathlib.Path(ec), "end")
    assert p.sql("SELECT count(*) AS n FROM nums WHERE y IS NOT NULL").to_pylist()[0]["n"] == n
    return {"wall": wall}


def throughput(n: int, machines: int) -> dict:
    def run(c: Cluster, ec):
        proc = c.client("throughput", n, ec=ec, wait=False)
        host_step(ec, "start")
        cpu, _ = c.coord_stats()
        req, cat = c.store_requests(), c.catalog_rows()
        go(ec, "start")
        host_step(ec, "end", 3600)
        cpu2, rss = c.coord_stats()
        cat2, req2 = c.catalog_rows(), c.store_requests()
        go(ec, "end")
        wall = client_result(proc)["wall"]
        return {"wall": wall, "rows_s": n / wall, "coord_us_row": (cpu2 - cpu) / n * 1e6, "coord_mb": rss,
                "store_rps": (req2 - req) / wall, "load": os.getloadavg()[0],
                "logs_s": (cat2["logs"] - cat["logs"]) / wall,
                "versions_s": (cat2["versions"] - cat["versions"]) / wall}  # fmt: skip

    return with_cluster(machines, run)


def fit_usl(points: dict[int, float]) -> tuple[float, float, float, float]:
    """λ, σ, κ and the RMS relative error of X(N) = λN / (1 + σ(N−1) + κN(N−1)), by a grid
    over σ and κ with λ solved in closed form for each."""
    ns = sorted(points)
    best = None
    for si in range(0, 1001):
        s = si / 1000
        for ki in range(0, 201):
            k = ki / 2000
            shape = {n: n / (1 + s * (n - 1) + k * n * (n - 1)) for n in ns}
            lam = sum(points[n] * shape[n] for n in ns) / sum(shape[n] ** 2 for n in ns)
            err = (sum(((lam * shape[n] - points[n]) / points[n]) ** 2 for n in ns) / len(ns)) ** 0.5
            if best is None or err < best[3]:
                best = (lam, s, k, err)
    return best


def speedup(n: int, counts: tuple[int, ...] = (1, 2, 3, 6), repeats: int = 3) -> None:
    sys.path.insert(0, str(ROOT / "benches"))
    from _common import hardware

    print(f"machine: {hardware()}; {FG}; containers with 1 vCPU each; {n} rows of a 1 ms CPU op", flush=True)
    runs: dict[int, list[dict]] = {}
    for k in counts:
        runs[k] = []
        for _ in range(repeats):
            r = throughput(n, k)
            runs[k].append(r)
            print(f"  {k} machine(s): {r['wall']:.1f} s, {r['rows_s']:.0f} rows/s, coordinator "
                  f"{r['coord_us_row']:.1f} us/row {r['coord_mb']:.0f} MB, store {r['store_rps']:.1f} req/s, "
                  f"logs {r['logs_s']:.2f}/s, versions {r['versions_s']:.2f}/s, load {r['load']:.1f}",
                  flush=True)  # fmt: skip
    med = {k: {f: statistics.median(r[f] for r in v) for f in v[0]} for k, v in runs.items()}
    if set(counts) != {1, 2, 3, 6}:
        return
    lam, s, kap, err = fit_usl({k: v["rows_s"] for k, v in med.items()})
    print(f"USL: lambda {lam:.0f} rows/s, sigma {s:.3f}, kappa {kap:.5f}, RMS error {err:.1%}")

    def usl(k: int) -> float:
        return lam * k / (1 + s * (k - 1) + kap * k * (k - 1))

    for k in (1, 2, 3, 6, 10, 50, 100):
        seen = f"measured {med[k]['rows_s']:.0f}" if k in med else "projected"
        print(f"  N={k:3}: {seen} -> fit {usl(k):.0f} rows/s, speedup {usl(k) / med[1]['rows_s']:.2f}")
    six = med[6]
    for k in (10, 50, 100):
        print(f"  N={k}: coordinator {six['coord_us_row'] * usl(k) / 1e6:.2f} cores at {six['coord_us_row']:.1f} us/row;"
              f" commit logs {six['logs_s'] / 6 * k:.1f}/s; versions {six['versions_s'] / 6 * k:.1f}/s;"
              f" store {six['store_rps'] / 6 * k:.0f} req/s")  # fmt: skip


def dedup_job(p, mod):
    import fieldgraph as fg

    t = p.table("events", [{"id": f"e{i:04d}", "k": f"k{i % 60}"} for i in range(1200)])
    op = fg.op(mod.dedup, by="k", resume="seen", retries=5)
    out = op(t, seen=mod.Seen())
    firsts = p.table("firsts", out.of(dict))
    p.worker("dedup", ops=[op], count=6, hosts="*", memory=WORKER_MEMORY)
    return p.run(out, firsts)


def inside_by(address, name, ec):
    import fieldgraph as fg

    ec = pathlib.Path(ec)
    mod = client_module(ec.parent, ec)
    ref = fg.project("ref", store=str(ec.parent / f"tm-{name}"))
    assert dedup_job(ref, mod).wait(600).status == "succeeded"
    want = ref.sql("SELECT _id, first FROM firsts ORDER BY _id").to_pylist()
    ec.write_text("")
    p = client_project(address, name)
    job = dedup_job(p, mod).wait(600)
    assert job.status == "succeeded", job._error
    got = p.sql("SELECT _id, first FROM firsts ORDER BY _id").to_pylist()
    hosts = sorted({e["host"] for e in events(ec) if e["op"] == "dedup"})
    return [got == want and len(want) == 60, hosts]


def by_dedup() -> None:
    """(2) A `by=` dedup on 6 machines against the same job in test mode."""
    equal, hosts = with_cluster(6, lambda c, ec: c.client("by", ec=ec))
    print(f"by= dedup on 6: equals test mode {equal}; machines used {hosts}; load {os.getloadavg()[0]:.1f}")


def inside_ddp(address, name, ec):
    import fieldgraph as fg

    ec = pathlib.Path(ec)
    mod = client_module(ec.parent, ec)
    p = client_project(address, name)
    t = p.table("t", [{"id": str(i)} for i in range(60)])
    train = fg.op(mod.train, retries=1)
    out = p.table("out", train(t))
    p.worker("ddp", ops=[train], count=6, hosts="*", memory="512MB")
    job = p.run(out).wait(600)
    assert job.status == "succeeded", job._error
    ranks = {e["rank"]: (e["host"], e["sum"]) for e in events(ec) if e["op"] == "rank"}
    return [ranks, p.sql("SELECT n, sum FROM out").to_pylist()]


def ddp() -> None:
    """(3) A DDP group of 6 ranks, one per machine; gloo all_reduce of the ranks."""
    ranks, out = with_cluster(6, lambda c, ec: c.client("ddp", ec=ec))
    print(f"DDP count=6: ranks {ranks}; out {out} (sum 0+..+5 = 15); load {os.getloadavg()[0]:.1f}")


def inside_kill(address, name, ec):
    import fieldgraph as fg

    ec = pathlib.Path(ec)
    mod = client_module(ec.parent, ec)
    p = client_project(address, name)
    rows_n = 6000
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(rows_n)])
    op = fg.op(mod.slow_double)
    t["d"] = op(t.x)
    p.worker("dbl", ops=[op], count=1, hosts="*", memory=WORKER_MEMORY)
    start = time.monotonic()
    job = p.run(t.d)
    wait_for(lambda: sum(e["host"] in ("m5", "m6") for e in events(ec)) > 100, 300, "m5, m6 under way")
    handshake(ec, "kill")
    assert job.wait(900).status == "succeeded", job._error
    got = p.sql(
        "SELECT count(*) AS n, count(DISTINCT _id) AS u, sum(CAST(d = 2 * x AS INT)) AS ok FROM nums"
    ).to_pylist()[0]
    return [got, time.monotonic() - start]


def kill() -> None:
    """(4) `docker kill` of 2 of 6 machines mid-job."""

    def run(c, ec):
        proc = c.client("kill", ec=ec, wait=False)
        host_step(ec, "kill", 400)
        c.kill("m5")
        c.kill("m6")
        go(ec, "kill")
        return client_result(proc)

    got, took = with_cluster(6, run)
    print(f"kill of 2 of 6: {got} (of 6000) in {took:.1f} s; load {os.getloadavg()[0]:.1f}")


XSTREAM_ROWS = 3000


def xstream_job(p, double, consume):
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(XSTREAM_ROWS)])
    t["d"] = double(t.x)
    return t, p.table("out", consume(t))


def inside_xstream(address, name, ec, kill):
    import fieldgraph as fg

    ec = pathlib.Path(ec)
    mod = client_module(ec.parent, ec)
    double, consume = fg.op(mod.stream_double), fg.op(mod.consume)
    ref = fg.project("ref", store=str(ec.parent / f"tm-{name}"))
    t, out = xstream_job(ref, double, consume)
    assert ref.run(t.d, out).wait(600).status == "succeeded"
    want = ref.sql("SELECT x, d FROM out ORDER BY _pos").to_pylist()
    p = client_project(address, name)
    p.worker("cpu", ops=[double], count=3, hosts=["m1", "m2", "m3"], memory=WORKER_MEMORY)
    p.worker("trainer", ops=[consume], hosts="m4", memory=WORKER_MEMORY)
    # Workers started and warm: a first job over other rows.
    warm = p.table("warm", [{"id": f"w{i}", "x": i} for i in range(30)])
    warm["d"] = double(warm.x)
    assert p.run(warm.d, p.table("wout", consume(warm))).wait(600).status == "succeeded"
    ec.write_text("")
    t, out = xstream_job(p, double, consume)
    start = time.time()
    job = p.run(t.d, out)
    if kill:
        under_way = lambda: sum(e["host"] == "m2" for e in events(ec) if e["op"] == "double") > 200  # noqa: E731
        wait_for(under_way, 300, "m2 under way")
        handshake(ec, "kill")
    assert job.wait(900).status == "succeeded", job._error
    took = time.time() - start
    got = p.sql("SELECT x, d FROM out ORDER BY _pos").to_pylist()
    consumed = [e for e in events(ec) if e["op"] == "consume"]
    hosts = sorted({e["host"] for e in events(ec) if e["op"] == "double"})
    return {
        "first_row_s": consumed[0]["t"] - start if consumed else None,
        "took_s": took,
        "rows_s": XSTREAM_ROWS / took,
        "equal_to_test_mode": got == want,
        "consumed_in_order_once": [e["x"] for e in consumed] == list(range(XSTREAM_ROWS)),
        "producer_hosts": hosts,
        "consumer_hosts": sorted({e["host"] for e in consumed}),
        "rows_out": len(got),
        "consumed": len(consumed),
        "missing": sorted(set(range(XSTREAM_ROWS)) - {r["x"] for r in got})[:10],
        "calls": p.sql(
            "SELECT op, worker, status, attempt, rows_in, started, finished FROM fg.calls WHERE id IN (SELECT call FROM fg.errors)"
        ).to_pylist(),
        "errors": p.sql(
            "SELECT e.call, count(*) AS n, min(e._id) AS lo, max(e._id) AS hi, min(c.worker) AS w"
            " FROM fg.errors e LEFT JOIN fg.calls c ON c.id = e.call GROUP BY e.call"
        ).to_pylist(),
    }


def xstream() -> None:
    """(5) 3 producer machines into a consumer on a 4th; then the same with `docker kill`
    of a producer mid-job."""

    def run(kill):
        def go_run(c, ec):
            proc = c.client("xstream", kill, ec=ec, wait=False)
            if kill:
                host_step(ec, "kill", 600)
                c.kill("m2")
                go(ec, "kill")
            r = client_result(proc)
            # The warm-up job and this one each ran as 3 partition leases, all done.
            r["done_leases"] = int(docker("exec", f"{c.run}-pg", os.path.realpath(shutil.which("psql")), "-h",
                                          "127.0.0.1", "-U", "fg", "-d", "postgres", "-tA", "-c",
                                          "SELECT count(*) FROM leases WHERE status = 'done'").strip())  # fmt: skip
            return r

        return with_cluster(4, go_run)

    for kill in [k for k in (False, True) if os.environ.get("XSTREAM_ONLY", str(k)) == str(k)]:
        r = run(kill)
        print(
            f"xstream{' with kill of m2' if kill else ''}: {json.dumps(r)}; load {os.getloadavg()[0]:.1f}",
            flush=True,
        )


INGEST_FILES, INGEST_BYTES, INGEST_CLIENTS = 60, 1 << 20, 3


def inside_ingest(address, name, ec, k):
    ec = pathlib.Path(ec)
    files = ec.parent / f"files-{name}"
    files.mkdir()
    paths = []
    for i in range(INGEST_FILES):
        f = files / f"{i}.bin"
        f.write_bytes(os.urandom(INGEST_BYTES))
        paths.append(f)
    p = client_project(address, name)
    handshake(ec, f"ingest{k}")
    start = time.monotonic()
    p.table("files", [{"id": str(i), "f": f} for i, f in enumerate(paths)])
    took = time.monotonic() - start
    n = p.sql("SELECT count(*) AS n FROM files").to_pylist()[0]["n"]
    return {"seconds": took, "files": n}


def ingest() -> None:
    """(6) 3 clients at once each upload 60 files of 1 MiB, through 1 machine and through 3:
    the clients' data nodes are the project's machines in turn. One disk holds every
    container's volume and the store."""
    for machines in (1, 3):

        def run(c, ec):
            procs = []
            for k in range(INGEST_CLIENTS):
                procs.append(c.client("ingest", k, ec=ec, wait=False))
            for k in range(INGEST_CLIENTS):
                host_step(ec, f"ingest{k}", 300)
            start = time.monotonic()
            for k in range(INGEST_CLIENTS):
                go(ec, f"ingest{k}")
            results = [client_result(proc) for proc in procs]
            wall = time.monotonic() - start
            return wall, results

        wall, results = with_cluster(machines, run)
        mb = INGEST_CLIENTS * INGEST_FILES * INGEST_BYTES / 2**20
        print(f"ingest through {machines} machine(s): {mb:.0f} MiB from {INGEST_CLIENTS} clients in {wall:.1f} s "
              f"= {mb / wall:.1f} MiB/s; per client {[round(r['seconds'], 1) for r in results]} s; "
              f"load {os.getloadavg()[0]:.1f}", flush=True)  # fmt: skip


def inside(what: str, args: list):
    """The client half of a run, in its own container on the cluster's network."""
    result = globals()[f"inside_{what}"](*args)
    print(json.dumps(result, default=str), flush=True)


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "speedup"
    if what == "inside":
        inside(sys.argv[2], json.loads(sys.argv[3]))
    elif what == "speedup":
        rows = int(sys.argv[2]) if len(sys.argv) > 2 else 30000
        counts = tuple(int(k) for k in sys.argv[3].split(",")) if len(sys.argv) > 3 else (1, 2, 3, 6)
        speedup(rows, counts, int(sys.argv[4]) if len(sys.argv) > 4 else 3)
    else:
        {"by": by_dedup, "ddp": ddp, "kill": kill, "xstream": xstream, "ingest": ingest}[what]()
