"""Coordinator CPU at a paced commit rate (checklist C-PERF-006, C-PERF-012): `fg server`
plus N `fg node` processes over TCP+TLS run one async per-row op (all 1024 rows of a stage
batch in flight, each sleeping N x 100 ms) as partition leases, so the cluster commits
about 10 times a second whatever N; the rate is measured, not assumed. Uses
`target/release/fg` when it exists, else the debug build. Reports commits/s and the coordinator's CPU (utime + stime from
/proc, minus its idle CPU with the same nodes connected) as % of one core, per commit and per
commit log.

    uv run --project python python benches/coordinator_cpu.py 1,3,6 [seconds, default 20] [windows, default 1]

With several windows, each line also gives the commits before its window: the CPU per
commit as the job's tables grow.
"""

import os
import pathlib
import shutil
import sqlite3
import sys
import tempfile
import textwrap
import time
import uuid

import scale_out
from _common import hardware
from scale_out import cluster

import fieldgraph as fg

OPS = """
import asyncio

async def slow(x: int, seconds: float) -> int:
    await asyncio.sleep(seconds)
    return x
"""
TICK = os.sysconf("SC_CLK_TCK")


def cpu_seconds(pid: int) -> float:
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / TICK


def commits(store: pathlib.Path) -> tuple[int, int]:
    """The project's commit sequence (every commit takes the next number) and the commit
    logs built with an entry applied."""
    with sqlite3.connect(store / "_catalog.sqlite") as c:
        row = c.execute("SELECT value FROM counters WHERE name = 'commit'").fetchone()
        logs = c.execute("SELECT COUNT(*) FROM logs").fetchone()[0]
    return (row[0] if row else 0), logs


def measure(nodes_n: int, seconds: float, windows: int, m) -> None:
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-coord-"))
    os.environ["FG_COMMIT_INTERVAL_MS"] = "100"
    server, nodes, address = cluster(tmp, nodes_n)
    try:
        p = fg.project(f"cpu{uuid.uuid4().hex[:6]}", cluster=address)
        rows = int(12_000 * (seconds * windows + 10))  # ~10 batches of 1024 a second: outlasts the window
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(rows)])
        t["y"] = fg.op(m.slow, concurrency=1024)(t.x, seconds=0.1 * nodes_n)
        pid = server.p.pid
        c0, w0 = cpu_seconds(pid), time.monotonic()
        time.sleep(seconds)
        idle = (cpu_seconds(pid) - c0) / (time.monotonic() - w0)
        store = tmp / "store" / "local" / p.name
        first, _ = commits(store)
        job = p.run(t.y)
        time.sleep(5)  # leases out, workers started, commits flowing
        for _ in range(windows):
            (k0, l0), c0, w0 = commits(store), cpu_seconds(pid), time.monotonic()
            time.sleep(seconds)
            (k1, l1), c1, w1 = commits(store), cpu_seconds(pid), time.monotonic()
            assert job.status == "running", (job.status, job._error)
            rate = (k1 - k0) / (w1 - w0)
            logs = (l1 - l0) / (w1 - w0)
            busy = (c1 - c0) / (w1 - w0)
            print(
                f"{nodes_n} nodes  {k0 - first:5d} commits before  {rate:6.1f} commits/s  "
                f"{logs:5.1f} logs/s  coordinator {100 * busy:5.2f}% of a core "
                f"(idle {100 * idle:4.2f}%)  {1000 * (busy - idle) / rate:6.2f} ms CPU per "
                f"commit, {1000 * (busy - idle) / logs:6.2f} per log above idle",
                flush=True,
            )
        job.cancel()
    finally:
        for proc in [*nodes, server]:
            proc.p.kill()
        shutil.rmtree(tmp, ignore_errors=True)


def main(nodes: list[int], seconds: float, windows: int) -> None:
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-coord-ops-"))
    (tmp / "ops_coord.py").write_text(textwrap.dedent(OPS))
    sys.path.insert(0, str(tmp))
    import ops_coord as m

    release = scale_out.ROOT / "target" / "release" / "fg"
    if release.exists():
        scale_out.FG = release
    print(f"machine: {hardware()}; {seconds:.0f} s windows; {scale_out.FG}")
    for n in nodes:
        measure(n, seconds, windows, m)
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    seconds = float(sys.argv[2]) if len(sys.argv) > 2 else 20
    windows = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    main([int(x) for x in sys.argv[1].split(",")], seconds, windows)
