"""Reading a `by=` output in table order (`docs/features/tables.md`, "Table order"): a `by=`
op yields N rows over 1 000 keys in test mode (200 ms commits, each spanning every bucket,
so their fragments overlap in `_pos`). Prints the job's wall time, the fragments and
chains (the most fragments that overlap, which a read merges) after it and after `fg gc`
compacts the table (and its peak RSS), and an all-hit rerun of a 1→1 op over the output
at each point: the scan of the table plus the cache probe.

    uv run --project python python benches/by_order.py [N]
"""

import os
import pathlib
import resource
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator

import lance
from _common import RUNS, hardware, project, report

import fieldgraph as fg


def tag(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"id": r["id"], "x": r["x"]}


def inc(x: list[int]) -> list[int]:
    return [v + 1 for v in x]


def layout(path: pathlib.Path) -> tuple[int, int]:
    """Fragments with rows, and chains: fragments sorted by first `_pos`, each in the first
    chain that ends before it starts."""
    spans = []
    for f in lance.dataset(str(path)).get_fragments():
        n = f.count_rows()
        if n:
            pos = f.take([0, n - 1], columns=["_pos"]).column("_pos").to_pylist()
            spans.append((pos[0], pos[1]))
    ends: list = []
    for first, last in sorted(spans):
        for i, end in enumerate(ends):
            if end < first:
                ends[i] = last
                break
        else:
            ends.append(last)
    return len(spans), len(ends)


def reruns(p, target, n: int, what: str) -> None:
    walls = []
    for _ in range(RUNS):
        start = time.perf_counter()
        job = p.run(target).wait()
        walls.append(time.perf_counter() - start)
        assert sum(r["cached"] for r in job.progress().to_pylist()) == n
    report("by_order", f"{n} rows, all-hit rerun, {what}", "s", walls)


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    print(f"# by_order on {hardware()}, test mode, {n} rows")
    p = project("test")
    store = pathlib.Path(p._bench_tmp.name) / "store"
    events = p.table("events", [{"id": f"r{i}", "x": i, "key": f"k{i % 1000}"} for i in range(n)])
    run = fg.op(tag, by="key")(events)
    tagged = p.table("tagged", run.of(dict))
    start = time.perf_counter()
    job = p.run(run, tagged).wait()
    assert job.status == "succeeded", job._error
    took = time.perf_counter() - start
    print(f"by_order         by= job {took:.2f} s")
    path = store / "tables" / "tagged.lance"
    frags, chains = layout(path)
    print(f"by_order         after the job: fragments {frags}, chains {chains}")
    tagged["y"] = fg.op(inc, batch=fg.Batch(max_items=4096))(tagged.x)
    start = time.perf_counter()
    assert p.run(tagged.y).wait().status == "succeeded"
    took = time.perf_counter() - start
    print(f"by_order         first run of y {took:.2f} s")
    reruns(p, tagged.y, n, "after the job")
    fg_bin = pathlib.Path(sys.executable).parent / "fg"
    env = {**os.environ, "FG_PROJECT": p.name, "FG_STORE": str(store), "FG_RETENTION": "0"}
    start = time.perf_counter()
    subprocess.run([str(fg_bin), "gc"], env=env, check=True, capture_output=True)
    took = time.perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
    print(f"by_order         fg gc {took:.2f} s, peak RSS {rss:.0f} MB")
    frags, chains = layout(path)
    print(f"by_order         after fg gc: fragments {frags}, chains {chains}")
    reruns(p, tagged.y, n, "after fg gc")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"by_order         peak RSS of the bench process {rss:.0f} MB")


if __name__ == "__main__":
    main()
