"""Reading a table made of several sources against one table of the same rows (design §3.3,
"Sources"): N rows in K editable tables of N/K rows, combined into one table with a 1→1
column, against one editable table of N rows with the same column. Prints, for each, the
first run (combining the rows and computing the column), an unchanged rerun, a rerun after
one row was appended to one source, a full scan and a filter through `p.sql`, a streaming
call reading every row in table order, and the bytes of the combined table's files after
the first run and after the appends.

    uv run --project python python benches/sources.py [N] [K] [single|sources|view]

`view` combines the K tables with a hand-written UNION ALL view.
"""

import pathlib
import sys
import time
from collections.abc import Iterable

from _common import RUNS, hardware, project, report
from storage import on_disk

import fieldgraph as fg


def inc(x: list[int]) -> list[int]:
    return [v + 1 for v in x]


def total(rows: Iterable[dict]) -> int:
    return sum(r["y"] for r in rows)


def build(p, mode: str, n: int, k: int):
    if mode == "single":
        return p.table("all", [{"id": str(i), "x": i} for i in range(n)]), "all"
    parts = []
    for s in range(k):
        rows = [{"id": str(i), "x": i} for i in range(s * n // k, (s + 1) * n // k)]
        parts.append(p.table(f"part{s}", rows))
    if mode == "view":
        arms = [f"SELECT 's{s}:' || _id AS _id, x FROM part{s}" for s in range(k)]
        return p.view("all", " UNION ALL ".join(arms)), "part0"
    t = p.table("all")
    for s in range(k):
        t.sources[f"s{s}"] = parts[s]
    return t, "part0"


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    k = int(sys.argv[2]) if len(sys.argv) > 2 else 4
    mode = sys.argv[3] if len(sys.argv) > 3 else "sources"
    print(f"# sources on {hardware()}, {mode}, {n} rows in {1 if mode == 'single' else k} tables")
    p = project("test")
    store = pathlib.Path(p._bench_tmp.name) / "store"
    t, grows = build(p, mode, n, k)
    t["y"] = fg.op(inc, name="inc", batch=fg.Batch(max_items=4096))(t.x)
    reader = fg.op(total, name="total")
    s = reader(t)
    start = time.perf_counter()
    job = p.run(t, s).wait()
    assert job.status == "succeeded", job._error
    print(
        f"sources          first run (combine, {n} cells, one stream)    {time.perf_counter() - start:.2f} s"
    )
    data = on_disk(store / "tables" / "all.lance")
    print(f"sources          table all.lance on disk                       {data / n:.1f} B/row")
    input_ = f"{n} rows, {mode}"
    samples: dict[str, list[float]] = {"rerun": [], "append": [], "scan": [], "filter": [], "stream": []}
    grow = p._tables[grows]
    for r in range(RUNS):
        t0 = time.perf_counter()
        assert p.run(t).wait().status == "succeeded"
        t1 = time.perf_counter()
        grow.append([{"id": f"new{r}", "x": r}])
        t2 = time.perf_counter()
        assert p.run(t).wait().status == "succeeded"
        t3 = time.perf_counter()
        p.sql('SELECT * FROM "all"').to_arrow()
        t4 = time.perf_counter()
        p.sql('SELECT count(*) FROM "all" WHERE y > 1000').to_arrow()
        t5 = time.perf_counter()
        assert p.run(s, refresh=[reader]).wait().status == "succeeded"
        t6 = time.perf_counter()
        samples["rerun"].append(t1 - t0)
        samples["append"].append(t3 - t2)
        samples["scan"].append(1e3 * (t4 - t3))
        samples["filter"].append(1e3 * (t5 - t4))
        samples["stream"].append(t6 - t5)
    data = on_disk(store / "tables" / "all.lance")
    print(f"sources          table all.lance after {RUNS} appends             {data / n:.1f} B/row")
    report("unchanged rerun", input_, "s", samples["rerun"])
    report("rerun +1 row", input_, "s", samples["append"])
    report("scan SELECT *", input_, "ms", samples["scan"])
    report("filter count", input_, "ms", samples["filter"])
    report("stream read", input_, "s", samples["stream"])


if __name__ == "__main__":
    main()
