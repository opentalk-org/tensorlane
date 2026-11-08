"""Scale-out on one machine: `fg server` plus 3 `fg node` processes with distinct host ids
over TCP+TLS, sharing a local store. A 1→1 op, a 1→N op and a column on its children run
as partition leases; a row-local view and a `by=` dedup follow in a second job. Reports
wall time, coordinator and node peak RSS, catalog rows (independent of row count), commit
logs written per node per second, an all-hit rerun, and recovery after `kill -9` of a node.

    uv run --project python python benches/scale_out.py 200000 [nodes, default 3]
"""

import os
import pathlib
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import uuid

from _common import hardware

import fieldgraph as fg

ROOT = pathlib.Path(__file__).resolve().parents[1]
FG = ROOT / "target" / "debug" / "fg"

OPS = """
from typing import Iterable, Iterator

def double(x: int) -> int:
    return 2 * x

def halves(x: int) -> Iterator[dict]:
    yield {"half": x // 2, "n": 0}
    yield {"half": x - x // 2, "n": 1}

def plus_one(half: int) -> int:
    return half + 1

def first_per_key(rows: Iterable[dict]) -> Iterator[dict]:
    seen = set()
    for r in rows:
        if r["k"] not in seen:
            seen.add(r["k"])
            yield {"id": r["k"], "first": r["id"]}
"""


class Proc:
    def __init__(self, argv, env):
        self.p = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.lines = []
        threading.Thread(target=lambda: [self.lines.append(ln) for ln in self.p.stdout], daemon=True).start()

    def wait_line(self, prefix, timeout=60):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for ln in self.lines:
                if ln.startswith(prefix):
                    return ln
            time.sleep(0.05)
        raise RuntimeError(f"no {prefix!r}: {self.lines[-5:]}")

    def peak_rss_mb(self):
        with open(f"/proc/{self.p.pid}/status") as f:
            return next(int(ln.split()[1]) for ln in f if ln.startswith("VmHWM")) / 1024


def cluster(tmp: pathlib.Path, nodes: int):
    port = 20000 + uuid.uuid4().int % 20000
    env = {
        **os.environ,
        "FG_STATE_DIR": str(tmp / "state"),
        "FG_LISTEN": f"127.0.0.1:{port}",
        "FG_PYTHON": sys.executable,
        "FG_CACHE_ROOT": str(tmp / "machine"),
        "FG_NODE_LISTEN": "127.0.0.1:0",
        "FG_COMMIT_INTERVAL_MS": os.environ.get("FG_COMMIT_INTERVAL_MS", "2000"),
        "FG_LOG": os.environ.get("FG_LOG", "warn"),
    }
    server = Proc([str(FG), "server", "--store", str(tmp / "store")], env)
    line = server.wait_line("fg server on ")
    address, env["FG_CA"] = line.split()[3].rstrip(","), line.rsplit("CA ", 1)[1].strip()
    procs = []
    for i in range(nodes):
        n = Proc(
            [str(FG), "node", "--connect", address],
            {**env, "FG_HOST_ID": f"h{i}", "FG_NODE_DIR": str(tmp / f"node{i}")},
        )
        n.wait_line("fg node ")
        procs.append(n)
    os.environ["FG_CA"] = env["FG_CA"]
    return server, procs, address


def build(p, m, n):
    t = p.table("nums", [{"id": f"r{i}", "x": i, "k": f"k{i % 1000}"} for i in range(n)])
    t["d"] = fg.op(m.double)(t.x)
    parts = p.table("parts", fg.op(m.halves, key=None)(t.x))
    parts["p1"] = fg.op(m.plus_one)(parts.half)
    view = p.view("keyed", "SELECT _id, _id AS id, k FROM nums WHERE d >= 0")
    firsts = p.table("firsts", fg.op(m.first_per_key, by="k")(view))
    return t, parts, view, firsts


def main(n: int, nodes_n: int) -> None:
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-scale-"))
    (tmp / "ops_scale.py").write_text(textwrap.dedent(OPS))
    sys.path.insert(0, str(tmp))
    import ops_scale as m

    print(f"machine: {hardware()}; {n} rows, {nodes_n} node runtimes")
    server, nodes, address = cluster(tmp, nodes_n)
    try:
        p = fg.project(f"scale{uuid.uuid4().hex[:6]}", cluster=address)
        start = time.monotonic()
        t, parts, view, firsts = build(p, m, n)
        defined = time.monotonic() - start
        start = time.monotonic()
        job = p.run(t.d, parts, parts.p1).wait(3600)
        per_row = time.monotonic() - start
        assert job.status == "succeeded", job._error
        start = time.monotonic()
        job2 = p.run(view, firsts).wait(3600)
        streamed = time.monotonic() - start
        assert job2.status == "succeeded", job2._error
        start = time.monotonic()
        assert p.run(t.d, parts, parts.p1).wait(3600).status == "succeeded"
        rerun = time.monotonic() - start
        cat = sqlite3.connect(tmp / "store" / "local" / p.name / "_catalog.sqlite")
        counts = {
            tbl: cat.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
            for tbl in ("table_versions", "calls", "logs", "leases", "jobs")
        }
        logs = sorted((tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"))
        per_node = {
            d.name: len(list(d.glob("*.fglog")))
            for d in (tmp / "store" / "local" / p.name / "logs").iterdir()
        }
        print(f"define + sync literal rows      {defined:8.1f} s")
        print(
            f"per-row job ({nodes_n} node(s))     {per_row:8.1f} s  {3 * n / per_row:12,.0f} cells/s (d, parts, p1)"
        )
        print(f"view + by= dedup (one node)     {streamed:8.1f} s  {n / streamed:12,.0f} rows/s")
        print(f"rerun, all hits                 {rerun:8.1f} s")
        print(f"coordinator peak RSS            {server.peak_rss_mb():8.0f} MB")
        print("node peak RSS                   " + ", ".join(f"{x.peak_rss_mb():.0f}" for x in nodes) + " MB")
        print(f"catalog rows                    {counts}")
        print(
            f"commit logs                     {len(logs)} ({per_node}), {len(logs) / (per_row + streamed + rerun) / nodes_n:.2f} per node per second"
        )
    finally:
        server.p.kill()
        for x in nodes:
            x.p.kill()

    if nodes_n < 2:
        return
    # Recovery: kill -9 one node in the middle of the per-row job.
    tmp2 = pathlib.Path(tempfile.mkdtemp(prefix="fg-scale-"))
    server, nodes, address = cluster(tmp2, nodes_n)
    try:
        p = fg.project(f"scale{uuid.uuid4().hex[:6]}", cluster=address)
        t, parts, _, _ = build(p, m, n)
        start = time.monotonic()
        job = p.run(t.d, parts, parts.p1)
        time.sleep(per_row / 3)  # a third of the way into the job measured above
        os.kill(nodes[-1].p.pid, signal.SIGKILL)
        assert job.wait(3600).status == "succeeded", job._error
        took = time.monotonic() - start
        got = p.sql("SELECT count(*) AS n, count(DISTINCT _id) AS u FROM nums WHERE d = 2 * x").to_pylist()[0]
        assert got["n"] == got["u"] == n, got
        print(
            f"kill -9 of 1 of {nodes_n} nodes         {took:8.1f} s (vs {per_row:.1f} s), {n} rows, no duplicates"
        )
    finally:
        server.p.kill()
        for x in nodes:
            x.p.kill()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 100_000, int(sys.argv[2]) if len(sys.argv) > 2 else 3)
