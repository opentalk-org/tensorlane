"""Where the per-row CPU of a cheap 1→1 Python op goes on a local cluster (checklist
C-PERF-004): `fg server` + one `fg node`, the op on a process worker over shared memory.

CPU per row of each process: the client (sends the graph, waits), the coordinator, the node
runtime (stages, keys, probe, commits, the transport) and the worker processes. With py-spy
installed, workers start under it (`FG_PYTHON` names a wrapper, so py-spy is their parent and
may sample them), and the worker's CPU is split by sampled stacks into decode, encode, the
user function, and the rest of the worker loop (bookkeeping and the FGP link). The warm-up op
that commits the source table runs on its own worker, so it is not in the samples.

    uv run --project python python benches/row_cost_cluster.py [N] [path to fg]

`FG_BENCH_SPY=0` runs the workers without py-spy (its sampling costs the worker CPU).
"""

import os

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

import collections
import dataclasses
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from _common import hardware

import fieldgraph as fg

ROOT = pathlib.Path(__file__).resolve().parent.parent


@dataclasses.dataclass
class Point:
    x: int
    y: float


def identity(v):
    return v


def identity_batch(v: list) -> list:
    return v


VALUES = {
    "int": lambda n: list(range(n)),
    "str": lambda n: [f"row {i}" for i in range(n)],
    "struct": lambda n: [Point(i, i * 0.5) for i in range(n)],
}


def cpu_seconds(pid: int) -> float:
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def children(pid: int) -> list[int]:
    out = []
    for task in os.listdir(f"/proc/{pid}/task"):
        with open(f"/proc/{pid}/task/{task}/children") as f:
            out += [int(c) for c in f.read().split()]
    return out


class Proc:
    def __init__(self, argv, env):
        self.p = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.lines: list[str] = []
        threading.Thread(
            target=lambda: [self.lines.append(ln.rstrip()) for ln in self.p.stdout], daemon=True
        ).start()

    def line(self, prefix: str) -> str:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            for ln in self.lines:
                if ln.startswith(prefix):
                    return ln
            if self.p.poll() is not None:
                raise RuntimeError("\n".join(self.lines))
            time.sleep(0.05)
        raise TimeoutError(prefix)


def python_under_spy(tmp: pathlib.Path) -> str:
    """A Python that runs worker processes under `py-spy record` (raw stacks per process)."""
    wrapper = tmp / "python"
    wrapper.write_text(
        "#!/bin/sh\n"
        'case "$*" in *fieldgraph.workers*)\n'
        f'  exec py-spy record --format raw --rate 500 --output "{tmp}/spy-$$.txt" -- {sys.executable} "$@";;\n'
        "esac\n"
        f'exec {sys.executable} "$@"\n'
    )
    wrapper.chmod(0o755)
    return str(wrapper)


def start(tmp: pathlib.Path, fg_bin: str) -> tuple[Proc, Proc, str]:
    spy = shutil.which("py-spy") is not None and os.environ.get("FG_BENCH_SPY", "1") == "1"
    base = {
        **os.environ,
        "FG_STATE_DIR": str(tmp / "state"),
        "FG_LISTEN": "127.0.0.1:0",
        "FG_PYTHON": python_under_spy(tmp) if spy else sys.executable,
        "FG_CACHE_ROOT": str(tmp / "machine-cache"),
        "FG_NODE_LISTEN": "127.0.0.1:0",
        "RUST_LOG": os.environ.get("RUST_LOG", "warn"),
    }
    server = Proc([fg_bin, "server", "--store", str(tmp / "store")], base)
    line = server.line("fg server on ")
    address, ca = line.split()[3].rstrip(","), line.rsplit("CA ", 1)[1]
    base["FG_CA"] = ca
    node = Proc(
        [fg_bin, "node", "--connect", address],
        {**base, "FG_HOST_ID": socket.gethostname(), "FG_NODE_DIR": str(tmp / "node")},
    )
    node.line("fg node ")
    os.environ["FG_CA"] = ca
    return server, node, address


def worker_split(spy_file: pathlib.Path) -> dict[str, float]:
    """Shares of a worker's `call_rows` samples in decode, encode, the user function and the rest."""
    shares: collections.Counter[str] = collections.Counter()
    for line in spy_file.read_text().splitlines():
        stack, _, count = line.rpartition(" ")
        if "call_rows" not in stack:
            continue
        if "identity" in stack:
            key = "call"
        elif "decode" in stack:
            key = "decode"
        elif "encode" in stack:
            key = "encode"
        else:
            key = "bookkeeping"
        shares[key] += int(count)
    total = sum(shares.values()) or 1
    return {k: v / total for k, v in shares.items()}


def workers_of(node: Proc, project: str, worker: str) -> dict[int, int]:
    """The processes of one worker of a project under the node: {pid: pid of its py-spy
    (or itself)}."""
    out = {}
    for c in children(node.p.pid):
        with open(f"/proc/{c}/cmdline") as f:
            pids = children(c) if "py-spy" in f.read() else [c]
        for pid in pids:
            with open(f"/proc/{pid}/environ") as f:
                env = dict(kv.split("=", 1) for kv in f.read().split("\0") if "=" in kv)
            if env.get("FG_PROJECT") == project and env.get("FG_WORKER_NAME") == worker:
                out[pid] = c
    return out


def case(address: str, node: Proc, server: Proc, kind: str, n: int, batched: int | None, tmp: pathlib.Path):
    p = fg.project(f"bench{uuid.uuid4().hex[:8]}", cluster=address)
    t = p.table("rows", [{"id": str(i), "v": v} for i, v in enumerate(VALUES[kind](n))])
    warm = fg.op(lambda v: 0, name=f"warm_{kind}_{batched or 1}")
    p.worker("warmup", ops=[warm])
    t["warm"] = warm(t.v)
    assert p.run(t.warm).wait().status == "succeeded"  # commits the source table first
    op = fg.op(
        identity_batch if batched else identity,
        name=f"ident_{kind}_{batched or 1}",
        batch=fg.Batch(max_items=batched) if batched else None,
    )
    t["out"] = op(t.v)
    pre = p.table("pre", [{"id": "pre", "v": VALUES[kind](1)[0]}])
    pre["out"] = op(pre.v)
    assert p.run(pre.out).wait().status == "succeeded"  # the op's worker process is up
    new = workers_of(node, f"local.{p.name}", "default")
    pids = [os.getpid(), node.p.pid, server.p.pid]
    before = {pid: cpu_seconds(pid) for pid in pids}
    started = {w: cpu_seconds(w) for w in new}
    wall = time.perf_counter()
    job = p.run(t.out).wait()
    wall = time.perf_counter() - wall
    assert job.status == "succeeded", job
    cpu = {pid: cpu_seconds(pid) - before[pid] for pid in pids}
    worker = sum(cpu_seconds(w) - started[w] for w in new)
    shares = {}
    for w, spy in new.items():
        if spy != w:
            os.kill(spy, 2)  # py-spy writes its stacks on SIGINT
            deadline = time.monotonic() + 30
            f = tmp / f"spy-{spy}.txt"
            while not f.exists() and time.monotonic() < deadline:
                time.sleep(0.1)
            shares = worker_split(f) if f.exists() else {}
    us = 1e6 / n
    return {
        "client": cpu[os.getpid()] * us,
        "server": cpu[server.p.pid] * us,
        "node": cpu[node.p.pid] * us,
        "worker": worker * us,
        **{f"w.{k}": v * worker * us for k, v in shares.items()},
        "rows/s": n / wall,
    }


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 50_000
    fg_bin = sys.argv[2] if len(sys.argv) > 2 else str(ROOT / "target" / "release" / "fg")
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-rowcost-lc-"))
    server, node, address = start(tmp, fg_bin)
    try:
        print(f"# row_cost_cluster on {hardware()}, {n} rows, µs CPU per row")
        cols = [
            "client",
            "server",
            "node",
            "worker",
            "w.decode",
            "w.encode",
            "w.call",
            "w.bookkeeping",
            "rows/s",
        ]
        print(f"{'type':<7} {'batch':>6} " + " ".join(f"{c:>13}" for c in cols))
        for kind in VALUES:
            for batched in (None, 1024):
                r = case(address, node, server, kind, n, batched, tmp)
                print(
                    f"{kind:<7} {batched or 1:>6} " + " ".join(f"{r.get(c, 0.0):>13.2f}" for c in cols),
                    flush=True,
                )
    finally:
        for proc in (node, server):
            proc.p.kill()
            proc.p.wait()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
