"""Per-row overhead of a trivial Python 1→1 op in test mode (checklist C-PERF-004).

An identity op on an int column of N rows, end to end: read, probe, batch, worker call,
result, commit. CPU is the process's CPU time (every thread: runtime, worker, commits), so
the figure is all CPU per row. Unbatched and with `batch=fg.Batch(max_items=256)`.

    uv run --project python python benches/worker_overhead.py [N]
"""

import sys
import time

from _common import RUNS, hardware, project, report

import fieldgraph as fg


def identity(x: int) -> int:
    return x


def identity_batch(x: list[int]) -> list[int]:
    return x


def run(n: int, op) -> tuple[float, float]:
    p = project()
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(n)])
    t["y"] = op(t.x)
    cpu, wall = time.process_time(), time.perf_counter()
    job = p.run(t.y).wait()
    cpu, wall = time.process_time() - cpu, time.perf_counter() - wall
    assert job.status == "succeeded", (job, job._error)
    done = {r["op"]: r for r in job.progress().to_pylist()}
    assert sum(r["done"] for r in done.values()) == n
    return cpu / n * 1e6, n / wall


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    print(f"# worker_overhead on {hardware()}")
    for label, op in [
        ("unbatched", fg.op(identity, name="identity")),
        ("batch=256", fg.op(identity_batch, name="identity_batch", batch=fg.Batch(max_items=256))),
    ]:
        cpu, rate = zip(*(run(n, op) for _ in range(RUNS)), strict=True)
        report("worker_overhead", f"{n} rows, identity, {label}", "µs CPU/row", list(cpu))
        report("worker_overhead", f"{n} rows, identity, {label}", "rows/s", list(rate))


if __name__ == "__main__":
    main()
