"""Volume run (checklist C-SCALE-014): N synthetic rows from a source op, then a batched 1→1
op, a 1→N op, a row-local view and a `by=` dedup over 64 keys, on 3 local node runtimes
(`--memory 4GB`, the default commit interval). Reports each process's peak RSS (anonymous
and file-backed), partition leases, catalog size and an all-hit rerun on fresh nodes, and per op
the rows computed and the rows found cached. The rerun computes nothing: its time is the
runtime's work on the cached rows, which with these trivial functions takes about as long as
the first run.

    uv run --project python python benches/volume.py N [first] [NODES]

`first` stops after the first run; NODES (default 3) node runtimes run it. `FG_BENCH_PRELOAD=<lib>` preloads an allocator into
`fg server` and `fg node` (the allocator comparison in README.md).
"""

import os
import pathlib
import shutil
import sqlite3
import sys
import tempfile
import textwrap
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))

from _common import hardware  # noqa: E402

import fieldgraph as fg  # noqa: E402
from conftest import Cluster  # noqa: E402

OPS = """
import time
from dataclasses import dataclass, field
from typing import Iterable, Iterator


def events(n: int, keys: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"e{i:09d}", "x": i, "k": f"k{i % keys}"}


def inc(xs: list[int]) -> list[int]:
    time.sleep(0.001)
    return [x + 1 for x in xs]


def split(x: int) -> Iterator[dict]:
    yield {"part": 0, "v": x}
    yield {"part": 1, "v": -x}


@dataclass
class Seen:
    keys: list = field(default_factory=list)


def dedup(rows: Iterable[dict], seen: Seen) -> Iterator[object]:
    keys = set(seen.keys)
    for n, r in enumerate(rows, 1):
        if r["k"] not in keys:
            keys.add(r["k"])
            yield {"id": r["k"], "first": r["id"]}
        if n % 50000 == 0:
            yield Seen(sorted(keys))
    yield Seen(sorted(keys))
"""


def memory(pid: int) -> dict[str, int]:
    with open(f"/proc/{pid}/status") as f:
        m = {
            ln.split(":")[0]: int(ln.split()[1]) >> 10
            for ln in f
            if ln.startswith(("VmHWM", "RssAnon", "RssFile"))
        }
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    m["cpu"] = (int(fields[11]) + int(fields[12])) // os.sysconf("SC_CLK_TCK")
    return m


def run(p, targets, procs) -> tuple[float, dict]:
    peaks: dict[str, dict[str, int]] = {}
    stop = threading.Event()

    def watch():
        while not stop.is_set():
            for name, pid in procs.items():
                m = memory(pid)
                old = peaks.setdefault(name, m)
                for k, v in m.items():
                    old[k] = max(old[k], v)
            stop.wait(0.5)

    th = threading.Thread(target=watch, daemon=True)
    th.start()
    start = time.monotonic()
    job = p.run(*targets).wait(7200)
    took = time.monotonic() - start
    stop.set()
    th.join()
    assert job.status == "succeeded", job._error
    ops = ", ".join(f"{r['op']} {r['done']}/{r['cached']}" for r in job.progress().to_pylist())
    print(f"  rows done/cached: {ops}")
    return took, peaks


def show(label: str, took: float, peaks: dict) -> None:
    print(f"{label:<14} {took:8.1f} s")
    for name, m in peaks.items():
        print(
            f"  {name:<6} peak RSS {m['VmHWM']:6d} MiB (anonymous {m['RssAnon']}, file {m['RssFile']}),"
            f" {m['cpu']} CPU s since it started"
        )


def main(n: int, first_only: bool, hosts: list[str]) -> None:
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-volume-"))
    (tmp / "ops_volume.py").write_text(textwrap.dedent(OPS))
    sys.path.insert(0, str(tmp))
    import ops_volume as m

    preload = os.environ.get("FG_BENCH_PRELOAD")
    if preload:
        start = Cluster._start
        Cluster._start = lambda self, argv, env: start(self, argv, {**env, "LD_PRELOAD": preload})
    print(f"machine: {hardware()}; {n} rows, {len(hosts)} node runtimes; preload {preload or 'none'}")
    c = Cluster(tmp / "c")
    c.base.pop("FG_COMMIT_INTERVAL_MS")
    try:
        nodes = {h: c.node(h, args=("--memory", "4GB")) for h in hosts}
        os.environ["FG_CA"] = c.ca
        p = fg.project("vol", cluster=c.address)
        source = fg.op(m.events)
        t = p.table("events", source(n=n, keys=64))
        inc = fg.op(m.inc, batch=fg.Batch(max_items=4096))
        t["y"] = inc(t.x)
        split = fg.op(m.split, key=None)
        parts = p.table("parts", split(t.y))
        view = p.view("pos", "SELECT _id, v FROM parts WHERE v >= 0")
        dedup = fg.op(m.dedup, by="k", resume="seen")
        stream = dedup(t, seen=m.Seen())
        firsts = p.table("firsts", stream.of(dict))
        p.worker("dd", ops=[dedup], count=3, memory="512MB")
        p.worker("rest", ops=[inc, source, split], memory="1GB")

        def procs():
            return {"coord": c.server.p.pid, **{h: x.p.pid for h, x in nodes.items()}}

        show("source job", *run(p, (t,), procs()))
        targets = (t.y, parts, view, stream, firsts)
        show("first run", *run(p, targets, procs()))
        db = tmp / "c" / "store" / "local" / "vol" / "_catalog.sqlite"
        with sqlite3.connect(db) as cat:
            leases = cat.execute("SELECT status, count(*) FROM leases GROUP BY status").fetchall()
        print(f"leases {dict(leases)}; catalog {os.path.getsize(db) >> 10} KiB")
        got = p.sql(
            "SELECT (SELECT count(*) FROM events WHERE y = x + 1) AS y, (SELECT count(*) FROM parts) AS parts,"
            " (SELECT count(*) FROM pos) AS pos, (SELECT count(*) FROM firsts) AS firsts"
        ).to_pylist()[0]
        assert got == {"y": n, "parts": 2 * n, "pos": n, "firsts": 64}, got
        if first_only:
            return
        for x in nodes.values():
            x.kill()
        nodes = {h: c.node(h, args=("--memory", "4GB")) for h in hosts}
        show("all-hit rerun", *run(p, targets, procs()))
    finally:
        c.close()
        shutil.rmtree(tmp)


if __name__ == "__main__":
    count = int(sys.argv[3]) if len(sys.argv) > 3 else 3
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000, sys.argv[2:3] == ["first"], "abcdefgh"[:count])
