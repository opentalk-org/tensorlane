"""Zone maps and `index=` on a metrics table (design §8): RUNS training runs, each a
generator call (1→N, one row of `runs` in) yielding ROWS/RUNS records (step int, time float,
value float, key str of 16 random hex digits) into one table. Run 0 is one job, the other
runs a second one, so `_job` selects run 0 alone.

    python benches/zone_maps.py gen STORE ROWS [RUNS, default 20] [key]
    python benches/zone_maps.py query STORE

`gen` prints each job's wall time; with `key`, the table is defined with `index=["key"]`.
`query` prints the median and p99 of RUNS runs of each query and the bytes of the table's
data files and index files (`_indices/`). Run it with the venv's python, not `uv run`, which
rebuilds `fieldgraph._native` when the Rust sources changed.
"""

import dataclasses
import pathlib
import random
import sys
import time
from collections.abc import Iterator

from _common import RUNS, hardware, report

import fieldgraph as fg


@dataclasses.dataclass
class Metric:
    step: int
    time: float
    value: float
    key: str


def train(run: dict) -> Iterator[Metric]:
    rng = random.Random(run["id"])
    t = 0.0
    for step in range(run["steps"]):
        t += 0.01
        yield Metric(step, t, rng.random(), f"{rng.getrandbits(64):016x}")


def define(store: str, index: list[str] | None):
    p = fg.project("zone_maps", store=store)
    runs = p.table("runs", None)
    out = fg.op(train)(runs)
    metrics = p.table("metrics", out) if index is None else p.table("metrics", out, index=index)
    return p, runs, metrics


def gen(store: str, rows: int, runs_n: int, index: list[str] | None) -> None:
    """Run 0 in one job, the other runs in a second one: a job's memory grows with the rows
    the table already holds, so the large job runs on a small table."""
    p, runs, metrics = define(store, index)
    per = rows // runs_n
    for job_runs in ([0], range(1, runs_n)):
        runs.append([{"id": f"run{i:03d}", "steps": per} for i in job_runs])
        start = time.perf_counter()
        job = p.run(metrics).wait()
        assert job.status == "succeeded", (job, job._error)
        print(
            f"zone_maps gen    {len(job_runs)} runs of {per} rows   {time.perf_counter() - start:.2f} s",
            flush=True,
        )


def du(path: pathlib.Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def query(store: str) -> None:
    p = fg.project("zone_maps", store=store)
    total = p.sql("SELECT count(*) AS n FROM metrics").to_pylist()[0]["n"]
    run, per = (
        p.sql("SELECT _job, count(*) AS n FROM metrics GROUP BY _job ORDER BY n LIMIT 1")
        .to_pylist()[0]
        .values()
    )
    width = max(per // 2000, 1)
    lo = per // 2
    key = p.sql(f"SELECT key FROM metrics WHERE _job = '{run}' AND step = {lo}").to_pylist()[0]["key"]
    queries = {
        "one run (_job =)": f"SELECT count(*), avg(value) FROM metrics WHERE _job = '{run}'",
        "step BETWEEN, 10k steps": (
            f"SELECT count(*), avg(value) FROM metrics WHERE step BETWEEN {lo} AND {lo + 9999}"
        ),
        "2000 buckets of one run": (
            f"SELECT step / {width} AS b, min(value), max(value) FROM metrics "
            f"WHERE _job = '{run}' GROUP BY step / {width}"
        ),
        "key = x": f"SELECT step, value FROM metrics WHERE key = '{key}'",
    }
    for name, sql in queries.items():
        p.sql(sql).to_arrow()
        samples = []
        for _ in range(RUNS):
            start = time.perf_counter()
            p.sql(sql).to_arrow()
            samples.append((time.perf_counter() - start) * 1000)
        report("zone_maps", f"{total} rows, {name}", "ms", samples)
    table = pathlib.Path(store) / "tables" / "metrics.lance"
    indices = du(table / "_indices")
    print(
        f"zone_maps bytes  data {du(table / 'data')}   indexes {indices}   "
        f"index bytes per row {indices / total:.2f}"
    )


def main() -> None:
    print(f"# zone_maps on {hardware()}")
    mode, store = sys.argv[1], sys.argv[2]
    if mode == "gen":
        rows = int(sys.argv[3])
        runs_n = int(sys.argv[4]) if len(sys.argv) > 4 else 20
        index = ["key"] if "key" in sys.argv[5:] else None
        gen(store, rows, runs_n, index)
    else:
        query(store)


if __name__ == "__main__":
    main()
