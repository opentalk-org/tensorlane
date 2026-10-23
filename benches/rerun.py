"""An all-hit rerun of an unchanged pipeline (checklist C-PERF-009): N rows, a chain of 5
batched 1→1 ops, run once to fill the cache, then rerun. Every cell is a hit, so the rerun
is planning plus the cache probe.

    uv run --project python python benches/rerun.py [N] [test|cluster]
"""

import sys
import time

from _common import RUNS, hardware, project, report

import fieldgraph as fg


def inc(x: list[int]) -> list[int]:
    return [v + 1 for v in x]


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    mode = sys.argv[2] if len(sys.argv) > 2 else "test"
    print(f"# rerun on {hardware()}, {mode} mode")
    p = project(mode)
    t = p.table("nums", [{"id": str(i), "c0": i} for i in range(n)])
    ops = [fg.op(inc, name=f"inc{k}", batch=fg.Batch(max_items=4096)) for k in range(5)]
    for k, op in enumerate(ops):
        t[f"c{k + 1}"] = op(t[f"c{k}"])
    targets = [t[f"c{k + 1}"] for k in range(5)]
    start = time.perf_counter()
    job = p.run(*targets).wait()
    first = time.perf_counter() - start
    assert job.status == "succeeded", (job, job._error)
    print(f"rerun            first run (computes {5 * n} cells)              {first:.2f} s")
    walls = []
    for _ in range(RUNS):
        start = time.perf_counter()
        job = p.run(*targets).wait()
        walls.append(time.perf_counter() - start)
        prog = job.progress().to_pylist()
        assert sum(r["done"] for r in prog) == 0, prog
        assert sum(r["cached"] for r in prog) == 5 * n, prog
    report("rerun", f"{n} rows, 5 ops, all hits", "s", walls)


if __name__ == "__main__":
    main()
