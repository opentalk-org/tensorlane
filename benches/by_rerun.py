"""A rerun of a `by=` op after one new row: N rows over K keys, a `resume=` dedup, run once,
then a row with a new key is appended and the job runs again (RUNS times). Every old bucket
is unchanged, so the rerun replays their output and runs one new bucket.

    uv run --project python python benches/by_rerun.py [N] [K] [test|cluster]
"""

import dataclasses
import sys
import time
from collections.abc import Iterable, Iterator

from _common import RUNS, hardware, project, report

import fieldgraph as fg


@dataclasses.dataclass
class Seen:
    keys: list


def dedup(rows: Iterable[dict], seen: Seen | None = None) -> Iterator:
    seen = seen or Seen([])
    for n, r in enumerate(rows, 1):
        if r["key"] not in seen.keys:
            seen.keys.append(r["key"])
            yield {"id": r["key"], "x": r["x"]}
        if n % 10 == 0:
            yield Seen(list(seen.keys))


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 3000
    k = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
    mode = sys.argv[3] if len(sys.argv) > 3 else "test"
    print(f"# by_rerun on {hardware()}, {mode} mode")
    p = project(mode)
    t = p.table("events", [{"id": f"r{i:07d}", "x": i, "key": f"k{i % k}"} for i in range(n)])
    op = fg.op(dedup, by="key", resume="seen")
    p.worker("dedup", ops=[op], count=2)
    run = op(t)
    unique = p.table("unique", run.of(dict))
    start = time.perf_counter()
    job = p.run(run, unique).wait()
    first = time.perf_counter() - start
    assert job.status == "succeeded", (job, job._error)
    print(f"by_rerun         first run ({k} buckets)                         {first:.2f} s")
    walls = []
    for i in range(RUNS):
        t.append([{"id": f"new{i}", "x": -1, "key": f"new{i}"}])
        start = time.perf_counter()
        job = p.run(run, unique).wait()
        walls.append(time.perf_counter() - start)
        assert job.status == "succeeded", (job, job._error)
    report("by_rerun", f"{n} rows, {k} keys, 1 new key", "s", walls)


if __name__ == "__main__":
    main()
