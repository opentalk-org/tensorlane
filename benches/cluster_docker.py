"""Machines as containers: one `fg server`, a Postgres catalog, a moto S3 store and N
`fg node` machines, each a rootless Docker container with 1 vCPU (`--cpus=1`), its own
memory limit, disk (a volume), `/dev/shm`, host name and address on one Docker network.
The containers run Debian trixie with this host's `/nix`, uv Python and worktree mounted
read-only, so they run the debug `fg` binary and the Python venv as built here. The client
is this process, on the host, through published ports.

Runs: (1) a 1 ms CPU op over 30k rows at 1, 2, 3 and 6 machines, 3 times each, and a fit
of the Universal Scalability Law projected to 10, 50 and 100 machines; (2) a `by=` dedup
on 6 machines; (3) a DDP group of 6 ranks, one per machine; (4) `docker kill` of 2 of 6
machines mid-job.

    export DOCKER_HOST=unix:///run/user/1000/docker.sock
    uv run --project python python benches/cluster_docker.py speedup [rows] [machines] [repeats]
    # FG_BIN=target/release/fg runs a release fg server and fg node
    uv run --project python python benches/cluster_docker.py by|ddp|kill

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


def throughput(m, n: int, machines: int) -> dict:
    import fieldgraph as fg

    def run(c: Cluster, ec):
        p = c.project()
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
        burn = fg.op(m.burn)
        t["y"] = burn(t.x)
        p.worker("burn", ops=[burn], memory=WORKER_MEMORY, count=1, hosts="*")
        cpu, _ = c.coord_stats()
        req, cat = c.store_requests(), c.catalog_rows()
        start = time.monotonic()
        job = p.run(t.y).wait(3600)
        wall = time.monotonic() - start
        assert job.status == "succeeded", job._error
        assert p.sql("SELECT count(*) AS n FROM nums WHERE y IS NOT NULL").to_pylist()[0]["n"] == n
        cpu2, rss = c.coord_stats()
        cat2 = c.catalog_rows()
        return {"wall": wall, "rows_s": n / wall, "coord_us_row": (cpu2 - cpu) / n * 1e6, "coord_mb": rss,
                "store_rps": (c.store_requests() - req) / wall, "load": os.getloadavg()[0],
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

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-dock-client-"))
    m = client_module(tmp, tmp / "unused.jsonl")
    print(f"machine: {hardware()}; {FG}; containers with 1 vCPU each; {n} rows of a 1 ms CPU op", flush=True)
    runs: dict[int, list[dict]] = {}
    for k in counts:
        runs[k] = []
        for _ in range(repeats):
            r = throughput(m, n, k)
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


def by_dedup() -> None:
    """(2) A `by=` dedup on 6 machines against the same job in test mode."""
    import fieldgraph as fg

    def run(c, ec):
        mod = client_module(c.tmp, ec)
        ref = fg.project("ref", store=str(c.tmp / "tm"))
        assert dedup_job(ref, mod).wait(600).status == "succeeded"
        want = ref.sql("SELECT _id, first FROM firsts ORDER BY _id").to_pylist()
        ec.write_text("")
        p = c.project()
        job = dedup_job(p, mod).wait(600)
        assert job.status == "succeeded", job._error
        got = p.sql("SELECT _id, first FROM firsts ORDER BY _id").to_pylist()
        hosts = sorted({e["host"] for e in events(ec) if e["op"] == "dedup"})
        return got == want and len(want) == 60, hosts

    equal, hosts = with_cluster(6, run)
    print(f"by= dedup on 6: equals test mode {equal}; machines used {hosts}; load {os.getloadavg()[0]:.1f}")


def ddp() -> None:
    """(3) A DDP group of 6 ranks, one per machine; gloo all_reduce of the ranks."""
    import fieldgraph as fg

    def run(c, ec):
        mod = client_module(c.tmp, ec)
        p = c.project()
        t = p.table("t", [{"id": str(i)} for i in range(60)])
        train = fg.op(mod.train, retries=1)
        out = p.table("out", train(t))
        p.worker("ddp", ops=[train], count=6, hosts="*", memory="512MB")
        job = p.run(out).wait(600)
        assert job.status == "succeeded", job._error
        ranks = {e["rank"]: (e["host"], e["sum"]) for e in events(ec) if e["op"] == "rank"}
        return ranks, p.sql("SELECT n, sum FROM out").to_pylist()

    ranks, out = with_cluster(6, run)
    print(f"DDP count=6: ranks {ranks}; out {out} (sum 0+..+5 = 15); load {os.getloadavg()[0]:.1f}")


def kill() -> None:
    """(4) `docker kill` of 2 of 6 machines mid-job."""
    import fieldgraph as fg

    def run(c, ec):
        mod = client_module(c.tmp, ec)
        p = c.project()
        rows_n = 6000
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(rows_n)])
        op = fg.op(mod.slow_double)
        t["d"] = op(t.x)
        p.worker("dbl", ops=[op], count=1, hosts="*", memory=WORKER_MEMORY)
        start = time.monotonic()
        job = p.run(t.d)
        wait_for(lambda: sum(e["host"] in ("m5", "m6") for e in events(ec)) > 100, 300, "m5, m6 under way")
        c.kill("m5")
        c.kill("m6")
        assert job.wait(900).status == "succeeded", job._error
        got = p.sql(
            "SELECT count(*) AS n, count(DISTINCT _id) AS u, sum(CAST(d = 2 * x AS INT)) AS ok FROM nums"
        ).to_pylist()[0]
        return got, time.monotonic() - start

    got, took = with_cluster(6, run)
    print(f"kill of 2 of 6: {got} (of 6000) in {took:.1f} s; load {os.getloadavg()[0]:.1f}")


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "speedup"
    if what == "speedup":
        rows = int(sys.argv[2]) if len(sys.argv) > 2 else 30000
        counts = tuple(int(k) for k in sys.argv[3].split(",")) if len(sys.argv) > 3 else (1, 2, 3, 6)
        speedup(rows, counts, int(sys.argv[4]) if len(sys.argv) > 4 else 3)
    else:
        {"by": by_dedup, "ddp": ddp, "kill": kill}[what]()
