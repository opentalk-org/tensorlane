"""Tensor hand-off between worker processes on one machine (design §6: queues pass handles).

A local cluster (`fg server` + one `fg node`) runs three workers: `make` produces a float32
row tensor, `keep` passes its input on, `total` sums it. Each op records, at entry and at
return, the time and the bytes its process has copied into frame bodies or named in place
(`WorkerLink.body_bytes`), and which shared-memory file its input lives in.

Variants:
- `shared`: `make` returns rows of a NumPy memmap of a `/dev/shm` file (already shareable)
- `private`: `make` allocates its rows (copied once into its Result)
- `unix`: `private` with shared memory off (`FG_TRANSPORTS=unix`): every hop copies the
  bytes through the sockets, as without handles. The byte counters count shared-memory
  bodies only, so this variant prints none.

Rows stream through the stages in batches, so a reader may start on the first rows before
the producer returns the last. A row's hop is from the producer's return of that row to the
reader's entry with it: the rest of its batch, the Result, the node's commit hand-off, cell
keys, probe and the next Batch. The bench prints the median hop over the rows. Needs the
`fg` binary: `cargo build -p fg`.

    uv run --project python python benches/tensor_handoff.py
"""

import json
import pathlib
import shutil
import statistics
import sys
import tempfile
import textwrap
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "tests"))

from _common import hardware  # noqa: E402

import fieldgraph as fg  # noqa: E402
from conftest import Cluster  # noqa: E402

OPS = """
import json, os, time
import numpy as np
from fieldgraph import _native

LOG = {log!r}
N = {elems}
ROWS = {rows}
_SHARED = None

def _backing(a):
    at = a.__array_interface__["data"][0]
    with open("/proc/self/maps") as f:
        for line in f:
            parts = line.split()
            lo, hi = (int(x, 16) for x in parts[0].split("-"))
            if lo <= at < hi:
                return parts[5] if len(parts) > 5 else None
    return None

def _note(op, n, edge, x=None):
    copied, named = _native.WorkerLink.body_bytes()
    with open(LOG, "a") as f:
        f.write(json.dumps({{"op": op, "n": n, "edge": edge, "t": time.time_ns(), "pid": os.getpid(),
                            "copied": copied, "named": named,
                            "file": _backing(x) if x is not None else None}}) + "\\n")

def private(n: int) -> np.ndarray:
    _note("make", n, "in")
    out = np.full(N, float(n), dtype=np.float32)
    _note("make", n, "out")
    return out

def shared(n: int) -> np.ndarray:
    global _SHARED
    _note("make", n, "in")
    if _SHARED is None:
        _SHARED = np.memmap(f"/dev/shm/fg-bench-{{os.getpid()}}", dtype=np.float32, mode="w+", shape=(ROWS, N))
    _SHARED[n] = float(n)
    _note("make", n, "out")
    return _SHARED[n]

def keep(x: np.ndarray, n: int) -> np.ndarray:
    _note("keep", n, "in", x)
    _note("keep", n, "out")
    return x

def total(x: np.ndarray, n: int) -> float:
    _note("total", n, "in", x)
    return float(x.sum())
"""


def run(variant: str, mb: int, rows: int) -> dict:
    """Three jobs over the same workers: a warm-up, the measured one, and one whose first
    entries read the byte counters the measured job's Results left."""
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-bench-handoff-"))
    env = {"FG_WORKER_IDLE_MS": "600000"}
    if variant == "unix":
        env["FG_TRANSPORTS"] = "unix,tcp"
    cluster = Cluster(tmp / "cluster")
    try:
        cluster.node("h1", ["h1"], **env)
        log = tmp / "log.jsonl"
        log.touch()
        mod = tmp / "handoff_ops.py"
        mod.write_text(textwrap.dedent(OPS.format(log=str(log), elems=mb * (1 << 18), rows=rows)))
        sys.path.insert(0, str(tmp))
        import importlib
        import os

        m = importlib.import_module("handoff_ops")
        os.environ["FG_CA"] = cluster.ca
        p = fg.project(f"handoff{variant}{mb}", cluster=cluster.address)
        t = p.table("items", [{"id": str(i), "n": i} for i in range(rows)])
        make = fg.op(m.shared if variant == "shared" else m.private, name="make")
        keep, total = fg.op(m.keep), fg.op(m.total)
        t["x"] = make(t.n)
        t["y"] = keep(t.x, t.n)
        t["s"] = total(t.y, t.n)
        p.worker("make", ops=[make])
        p.worker("keep", ops=[keep])
        p.worker("total", ops=[total])
        jobs = []
        for _ in range(3):
            start = len(log.read_text().splitlines())
            wall = time.perf_counter()
            job = p.run(t.x, t.y, t.s, refresh=[make, keep, total]).wait(600)
            assert job.status == "succeeded", job.status
            jobs.append((start, time.perf_counter() - wall))
        notes = [json.loads(ln) for ln in log.read_text().splitlines()]
        sys.path.remove(str(tmp))
        del sys.modules["handoff_ops"]
    finally:
        cluster.close()
        for f in pathlib.Path("/dev/shm").glob("fg-bench-*"):
            f.unlink()
        shutil.rmtree(tmp, ignore_errors=True)
    measured = notes[jobs[1][0] : jobs[2][0]]
    after = notes[jobs[2][0] :]

    def at(ns, op, edge):
        return [n for n in ns if n["op"] == op and n["edge"] == edge]

    def hop(producer, reader):
        out = {n["n"]: n["t"] for n in at(measured, producer, "out")}
        return statistics.median(n["t"] - out[n["n"]] for n in at(measured, reader, "in")) / 1e6

    hop1, hop2 = hop("make", "keep"), hop("keep", "total")

    def sent(op):
        first = min(at(measured, op, "in"), key=lambda n: n["t"])
        nxt = min(at(after, op, "in"), key=lambda n: n["t"])
        return nxt["copied"] - first["copied"], nxt["named"] - first["named"]

    return {
        "hop1": hop1,
        "hop2": hop2,
        "make": sent("make"),
        "keep": sent("keep"),
        "files": sorted({(n["file"] or "-").rsplit("/", 1)[-1][:9] for n in measured if n.get("file")}),
        "wall": jobs[1][1],
    }


def main() -> None:
    print(hardware())
    for mb, rows in ((1, 64), (64, 3)):
        for variant in ("shared", "private", "unix"):
            r = run(variant, mb, rows)
            total = rows * (mb << 20)
            if variant == "unix":
                sent = "socket bodies, not counted"
            else:
                sent = (
                    f"make {r['make'][0] / total:.2f}/{r['make'][1] / total:.2f},"
                    f" keep {r['keep'][0] / total:.2f}/{r['keep'][1] / total:.2f}"
                )
            print(
                f"{mb:>3} MB x {rows:<3} {variant:<8}"
                f" median hop make->keep {r['hop1']:8.2f} ms, keep->total {r['hop2']:8.2f} ms"
                f" | Result bytes copied/named per row byte: {sent}"
                f" | job {r['wall']:6.2f} s | inputs in {r['files']}"
            )


if __name__ == "__main__":
    main()
