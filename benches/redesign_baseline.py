"""Baseline of the speed cases of redesign.md §4 on the simulated cluster (`cluster_sim`).

One invocation measures one case at one size, at each of the given link RTTs, on one
`Sim`: setup (loading rows, the first compute) runs at 0.2 ms, then every link's netem
delay is changed in place and the case is measured, RTT by RTT, results printed as JSON
lines as they come. Connections set up at 0.2 ms stay open (warm TCP).

    python/.venv/bin/python benches/redesign_baseline.py CASE ROWS [RTTS, default 0.2,20,150]

CASE: boot | rerun (also the 1,000-row append) | steps | throughput.
Every measured step has a deadline: the whole invocation stays under DEADLINE seconds.
"""

from __future__ import annotations

import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import cluster_sim
from cluster_sim import Link, Sim, client_project

DEADLINE = float(os.environ.get("BASELINE_DEADLINE", "108"))
T0 = time.monotonic()
COMMIT_MS = os.environ.get("BASELINE_COMMIT_MS", "10000")  # main's default (apps/fg/src/lib.rs)

OPS = """
import time

def stamp(x: int) -> float:
    return time.time()

def s1(x: int) -> float:
    return time.time()

def s2(a: float) -> float:
    return time.time()

def s3(b: float) -> float:
    return time.time()

def inc(x: list[int]) -> list[float]:
    t = time.time()
    return [t for _ in x]

def ident0(x: list[int]) -> list[int]:
    return [v + 0 for v in x]

def ident1(x: list[int]) -> list[int]:
    return [v + 1 for v in x]

def ident2(x: list[int]) -> list[int]:
    return [v + 2 for v in x]
"""


def left() -> float:
    return DEADLINE - (time.monotonic() - T0)


def emit(**kw) -> None:
    kw["load1"] = round(os.getloadavg()[0], 2)
    kw["elapsed"] = round(time.monotonic() - T0, 1)
    print(json.dumps(kw), flush=True)


def set_rtt(sim: Sim, rtt_ms: float) -> None:
    netem = ["netem", "delay", f"{rtt_ms / 4}ms", "rate", "10gbit", "limit", "100000"]
    for m in sim.fabric.machines.values():
        m.run("tc", "qdisc", "change", "dev", "eth0", "parent", "1:2", "handle", "20:", *netem)
        sim.fabric.run("tc", "qdisc", "change", "dev", m.veth, "parent", "1:2", "handle", "20:", *netem)


def reqs(sim: Sim) -> dict:
    return sim.store_requests()


def diff(a: dict, b: dict) -> dict:
    return {k: b.get(k, 0) - a.get(k, 0) for k in b if b.get(k, 0) - a.get(k, 0)}


def run(p, *targets):
    """p.run → wait; (submit wall, wall, job) or None at the deadline."""
    t_wall = time.time()
    start = time.monotonic()
    job = p.run(*targets)
    submitted = time.monotonic() - start
    job.wait(max(1.0, left()))
    wall = time.monotonic() - start
    if job.status in ("queued", "running"):
        job.cancel()
        return t_wall, submitted, None, job
    assert job.status == "succeeded", (job.status, getattr(job, "_error", None))
    return t_wall, submitted, wall, job


def job_times(p, job) -> dict:
    with_err = {}
    try:
        r = p.sql(f"SELECT submitted, started, finished FROM fg.jobs WHERE id = '{job.id}'").to_pylist()
        if r:
            with_err = {k: str(v) for k, v in r[0].items()}
    except Exception as e:  # noqa: BLE001 - diagnostic only
        with_err = {"error": str(e)[:200]}
    return with_err


def literal(n: int, lo: int = 0) -> list[dict]:
    return [{"id": f"r{i:09d}", "x": i} for i in range(lo, lo + n)]


def case_boot(sim, m, import_fg, n, rtts):
    fg = import_fg
    p = sim.project()
    t = p.table("t", literal(n))
    t["a"] = fg.op(m.stamp)(t.x)
    # Cold: first job on a fresh node (worker start included), at 0.2 ms.
    t_wall, sub, wall, job = run(p, t.a)
    first = min(r["a"] for r in p.sql("SELECT a FROM t").to_pylist()) - t_wall
    emit(case="boot-cold", rtt=0.2, rows=n, first_s=round(first, 3), done_s=wall and round(wall, 3), submit_s=round(sub, 3))
    workers0 = p.sql("SELECT name, host, started, alive FROM fg.workers").to_pylist()
    lo = n
    for rtt in rtts:
        set_rtt(sim, rtt)
        a0 = time.monotonic()
        t.append(literal(1, lo))
        append_s = time.monotonic() - a0
        r0 = reqs(sim)
        t_wall, sub, wall, job = run(p, t.a)
        if wall is None:
            emit(case="boot-warm", rtt=rtt, rows=1, timeout=f"> {DEADLINE:.0f} s total")
            return
        row = p.sql(f"SELECT a FROM t WHERE id = 'r{lo:09d}'").to_pylist()[0]
        emit(
            case="boot-warm", rtt=rtt, rows=1, first_s=round(row["a"] - t_wall, 3), done_s=round(wall, 3),
            submit_s=round(sub, 3), append_s=round(append_s, 3), store_reqs=diff(r0, reqs(sim)), job=job_times(p, job),
        )
        if os.environ.get("BASELINE_CALLS"):
            calls = p.sql(f"SELECT op, partition, started, finished FROM fg.calls WHERE job = '{job.id}'").to_pylist()
            emit(case="boot-calls", rtt=rtt, calls=[{k: str(v) for k, v in c.items()} for c in calls])
        lo += 1
    workers1 = p.sql("SELECT name, host, started, alive FROM fg.workers").to_pylist()
    emit(case="boot-workers", before=[str(w) for w in workers0], after=[str(w) for w in workers1])


def case_rerun(sim, m, fg, n, rtts):
    p = sim.project()
    a0 = time.monotonic()
    chunks = int(os.environ.get("BASELINE_CHUNKS", "1"))  # >1: load in that many appends (fragments)
    if chunks > 1:
        t = p.table("t")
        step = n // chunks
        for lo in range(0, n, step):
            t.append(literal(min(step, n - lo), lo))
    else:
        t = p.table("t", literal(n))
    t["y"] = fg.op(m.inc, batch=fg.Batch(max_items=4096))(t.x)
    load_s = time.monotonic() - a0
    t_wall, sub, wall, job = run(p, t.y)
    emit(case="rerun-setup", rtt=0.2, rows=n, chunks=chunks, load_s=round(load_s, 2), first_compute_s=wall and round(wall, 2))
    if wall is None:
        return
    lo = n
    for rtt in rtts:
        set_rtt(sim, rtt)
        r0 = reqs(sim)
        t_wall, sub, wall, job = run(p, t.y)
        if wall is None:
            emit(case="rerun", rtt=rtt, rows=n, timeout=f"> {DEADLINE:.0f} s total")
            return
        prog = job.progress().to_pylist()
        emit(
            case="rerun", rtt=rtt, rows=n, wall_s=round(wall, 3), submit_s=round(sub, 3),
            done=sum(r["done"] for r in prog), cached=sum(r["cached"] for r in prog),
            store_reqs=diff(r0, reqs(sim)), job=job_times(p, job),
        )
        if left() < 5:
            return
        a0 = time.monotonic()
        t.append(literal(1000, lo))
        append_s = time.monotonic() - a0
        r0 = reqs(sim)
        t_wall, sub, wall, job = run(p, t.y)
        if wall is None:
            emit(case="append1000", rtt=rtt, rows=n, append_s=round(append_s, 3), timeout=f"> {DEADLINE:.0f} s total")
            return
        ys = [r["y"] for r in p.sql(f"SELECT y FROM t WHERE id >= 'r{lo:09d}'").to_pylist()]
        emit(
            case="append1000", rtt=rtt, rows=n, append_s=round(append_s, 3), first_s=round(min(ys) - t_wall, 3),
            done_s=round(wall, 3), new=len(ys), store_reqs=diff(r0, reqs(sim)), job=job_times(p, job),
        )
        lo += 1000
        if left() < 5:
            return


def case_steps(sim, m, fg, n, rtts):
    p = sim.project()
    t = p.table("t", literal(1))
    o1, o2, o3 = fg.op(m.s1), fg.op(m.s2), fg.op(m.s3)
    hosts = list(sim.machines)
    for k, o in enumerate((o1, o2, o3)):
        p.worker(f"w{k + 1}", ops=[o], hosts=hosts[k % len(hosts)])
    t["a"] = o1(t.x)
    t["b"] = o2(t.a)
    t["c"] = o3(t.b)
    t_wall, sub, wall, job = run(p, t.a, t.b, t.c)
    emit(case="steps-cold", rtt=0.2, done_s=wall and round(wall, 3), machines=len(hosts))
    emit(case="steps-workers", workers=[str(w) for w in p.sql("SELECT name, host, ops, started FROM fg.workers").to_pylist()])
    lo = 1
    for rtt in rtts:
        set_rtt(sim, rtt)
        t.append(literal(1, lo))
        r0 = reqs(sim)
        t_wall, sub, wall, job = run(p, t.a, t.b, t.c)
        if wall is None:
            emit(case="steps", rtt=rtt, timeout=f"> {DEADLINE:.0f} s total")
            return
        r = p.sql(f"SELECT a, b, c FROM t WHERE id = 'r{lo:09d}'").to_pylist()[0]
        emit(
            case="steps", rtt=rtt, done_s=round(wall, 3), to_op1_s=round(r["a"] - t_wall, 3),
            op1_to_op2_s=round(r["b"] - r["a"], 3), op2_to_op3_s=round(r["c"] - r["b"], 3),
            op3_to_done_s=round(t_wall + wall - r["c"], 3), store_reqs=diff(r0, reqs(sim)), job=job_times(p, job),
        )
        lo += 1


def case_throughput(sim, m, fg, n, rtts):
    p = sim.project()
    a0 = time.monotonic()
    t = p.table("t", literal(n))
    emit(case="throughput-setup", rows=n, load_s=round(time.monotonic() - a0, 2))
    xs = list(range(n))
    c0 = time.perf_counter()
    for lo in range(0, n, 4096):
        m.ident0(xs[lo : lo + 4096])
    op_s = time.perf_counter() - c0
    fns = [m.ident0, m.ident1, m.ident2]
    for k, rtt in enumerate(rtts):
        set_rtt(sim, rtt)
        col = f"y{k}"
        t[col] = fg.op(fns[k % 3], batch=fg.Batch(max_items=4096))(t.x)
        net0, r0 = sim.fabric.bytes(), reqs(sim)
        t_wall, sub, wall, job = run(p, t[col])
        if wall is None:
            emit(case="throughput", rtt=rtt, rows=n, timeout=f"> {DEADLINE:.0f} s total")
            return
        net1 = sim.fabric.bytes()
        nbytes = sum(net1[h] - net0.get(h, 0) for h in net1)
        emit(
            case="throughput", rtt=rtt, rows=n, wall_s=round(wall, 3), submit_s=round(sub, 3), rows_per_s=round(n / wall),
            op_inprocess_s=round(op_s, 4), net_bytes=nbytes, store_reqs=diff(r0, reqs(sim)), job=job_times(p, job),
        )
        if left() < 10:
            return


CASES = {"boot": (case_boot, 1), "rerun": (case_rerun, 1), "steps": (case_steps, 3), "throughput": (case_throughput, 1)}


def main() -> None:
    case, n = sys.argv[1], int(sys.argv[2])
    rtts = [float(x) for x in sys.argv[3].split(",")] if len(sys.argv) > 3 else [0.2, 20.0, 150.0]
    why = cluster_sim.available()
    if why:
        sys.exit(why)
    fn, machines = CASES[case]
    signal.signal(signal.SIGTERM, lambda *a: sys.exit(124))
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-sim-"))
    client_tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-sim-client-"))
    sim = None
    try:
        m = client_project(client_tmp, OPS, "baseline_ops")
        import fieldgraph as fg

        sim = Sim(tmp, 0, Link(0.2, "10gbit"), FG_COMMIT_INTERVAL_MS=COMMIT_MS, FG_LOG=os.environ.get("BASELINE_FG_LOG", "warn"))
        for _ in range(machines):
            try:
                sim.add_machine()
            except MemoryError as e:
                emit(case=case, note=f"machine refused: {e}")
                break
        emit(case=case, note="sim up", machines=len(sim.machines), commit_ms=COMMIT_MS)
        fn(sim, m, fg, n, rtts)
    finally:
        if sim is not None:
            if os.environ.get("BASELINE_LOGS"):
                out = pathlib.Path(os.environ["BASELINE_LOGS"])
                out.write_text(
                    "== server\n" + "\n".join(sim.server.lines)
                    + "".join(f"\n== node {k}\n" + "\n".join(v.lines) for k, v in sim.nodes.items())
                )
            sim.close()
        subprocess.run(["rm", "-rf", str(tmp), str(client_tmp)])


if __name__ == "__main__":
    main()
