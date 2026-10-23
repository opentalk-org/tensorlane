"""Where the per-row CPU of a cheap 1→1 Python op goes, in test mode (checklist C-PERF-004).

An identity op over N rows of one column type, run with `p.run`. Process CPU per row is split:
- conversion: `codec.decode_batch` (Arrow → Python) and `codec.encode` (Python → Arrow)
- call: the user function alone (`fn(**kwargs)` over the same rows in a tight loop)
- bookkeeping: the rest of `InProcessWorker.call_rows` (argument dicts, retries and timeout
  wrapper, log capture, error lists, reading the request)
- runtime: everything outside `call_rows` (Rust stages, cell keys, probe, commits, the
  hand-off into Python); `rerun` is the all-hit rerun of the same pipeline, the part of
  the runtime that does not depend on the worker.
A first run of another column commits the source table, so its write is not counted. The timers wrap whole batches, never single rows, so they cost nothing measurable.

    uv run --project python python benches/row_cost.py [N]
"""

import os

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")  # idle BLAS threads spin and bill CPU to the run

import dataclasses
import pathlib
import sys
import time
from collections import defaultdict

from _common import hardware, project

import fieldgraph as fg
from fieldgraph.tables import codec
from fieldgraph.workers import inprocess


@dataclasses.dataclass
class Point:
    x: int
    y: float


def identity(v):
    return v


def identity_batch(v: list) -> list:
    return v


def values(kind: str, n: int, tmp: pathlib.Path) -> list:
    if kind == "int":
        return list(range(n))
    if kind == "float":
        return [i * 0.5 for i in range(n)]
    if kind == "str":
        return [f"row {i}" for i in range(n)]
    if kind == "str 1KB":
        return [f"{i:08d}" + "x" * 1016 for i in range(n)]
    if kind == "struct":
        return [Point(i, i * 0.5) for i in range(n)]
    if kind == "path":
        tmp.mkdir(parents=True, exist_ok=True)
        out = []
        for i in range(n):
            f = tmp / f"{i}.txt"
            f.write_text(f"file {i}")
            out.append(f)
        return out
    raise ValueError(kind)


class Timers:
    """Batch-level CPU timers around the worker's conversion functions and `call_rows`."""

    def __init__(self):
        self.t = defaultdict(float)
        self.saved = []

    def wrap(self, owner, name, label):
        orig = getattr(owner, name)

        def timed(*a, **k):
            t0 = time.thread_time()
            try:
                return orig(*a, **k)
            finally:
                self.t[label] += time.thread_time() - t0

        self.saved.append((owner, name, orig))
        setattr(owner, name, timed)

    def __enter__(self):
        self.wrap(codec, "decode_batch", "decode")
        self.wrap(codec, "encode", "encode")
        self.wrap(inprocess.InProcessWorker, "call_rows", "call_rows")
        return self

    def __exit__(self, *exc):
        for owner, name, orig in reversed(self.saved):
            setattr(owner, name, orig)


def call_only(fn, vals: list, batched: int | None) -> float:
    """CPU seconds of the user function alone over the rows, called as the worker calls it."""
    t0 = time.thread_time()
    if batched:
        for i in range(0, len(vals), batched):
            fn(v=vals[i : i + batched])
    else:
        for x in vals:
            fn(v=x)
    return time.thread_time() - t0


def case(kind: str, n: int, batched: int | None, tmp: pathlib.Path) -> dict[str, float]:
    vals = values(kind, n, tmp / kind.replace(" ", "_"))
    p = project()
    t = p.table("rows", [{"id": str(i), "v": v} for i, v in enumerate(vals)])
    fn = identity_batch if batched else identity
    op = fg.op(
        fn,
        name=f"ident_{kind.replace(' ', '_')}_{batched or 1}",
        batch=fg.Batch(max_items=batched) if batched else None,
    )
    t["out"] = op(t.v)
    t["warm"] = fg.op(lambda v: 0, name=f"warm_{kind.replace(' ', '_')}_{batched or 1}")(t.v)
    assert p.run(t.warm).wait().status == "succeeded"  # commits the source table first
    with Timers() as tm:
        cpu = time.process_time()
        job = p.run(t.out).wait()
        cpu = time.process_time() - cpu
    assert job.status == "succeeded", (job, job._error)
    rerun = time.process_time()
    p.run(t.out).wait()
    rerun = time.process_time() - rerun
    call = call_only(fn, vals, batched)
    us = 1e6 / n
    worker = tm.t["call_rows"]
    decode, encode = tm.t["decode"], tm.t["encode"]
    return {
        "total": cpu * us,
        "decode": decode * us,
        "encode": encode * us,
        "call": call * us,
        "bookkeeping": max(0.0, worker - decode - encode - call) * us,
        "runtime": (cpu - worker) * us,
        "rerun": rerun * us,
    }


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    kinds = (
        sys.argv[2].split(",") if len(sys.argv) > 2 else ["int", "float", "str", "str 1KB", "struct", "path"]
    )
    import tempfile

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-rowcost-"))
    print(f"# row_cost on {hardware()}, {n} rows, µs CPU per row")
    cols = ["total", "decode", "encode", "call", "bookkeeping", "runtime", "rerun"]
    print(f"{'type':<9} {'batch':>6} " + " ".join(f"{c:>11}" for c in cols))
    for kind in kinds:
        rows = n if kind != "path" else min(n, 20_000)
        for batched in (None, 64, 1024):
            r = case(kind, rows, batched, tmp)
            print(f"{kind:<9} {batched or 1:>6} " + " ".join(f"{r[c]:>11.2f}" for c in cols), flush=True)


if __name__ == "__main__":
    main()
