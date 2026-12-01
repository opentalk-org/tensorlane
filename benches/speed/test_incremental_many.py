"""MVP 3 speed: many appends, jobs, ops and versions, and wide rows and big cells (docs/tests.md
"Speed: what a user waits for"). Scaled counts are recorded with each check. Wide rows and big cells
run in fresh processes (`python test_incremental_many.py <kind> <store> inputs|run`), so their peak
RSS is that process's and its workers'."""

import json
import multiprocessing
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

import pytest
from _kit import MiB, record, timed, wait_until
from test_incremental import BATCH, Peak, cluster, kill, local, ok, plus, rows

import fieldgraph as fg

pytestmark = pytest.mark.speed
APPENDS = int(os.environ.get("FG_INCREMENTAL_APPENDS", "5000"))  # of 10k: one edit takes ~10 ms
VERSIONS = int(os.environ.get("FG_INCREMENTAL_VERSIONS", "5000"))  # of 100k, against 100
OPS, PER_JOB, WIDE, CELL, CELLS = 1000, 1000, 1000, 100 * MiB, 20


def step(x: int) -> int:
    return x + 1


def total(xs: list) -> int:
    return sum(xs)


def size(b: bytes) -> int:
    return len(b)


def test_many_small_appends_stay_fast(tmp_path, monkeypatch):
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    p = local(tmp_path, monkeypatch)
    many, latency = p.table("many"), []
    for i in range(APPENDS):
        start = time.perf_counter()
        many.append([{"id": f"k{i}", "x": i}])
        latency.append(time.perf_counter() - start)
    p.table("one").append(list(rows(APPENDS)))
    q = "SELECT status FROM fg.jobs WHERE name = 'compact many'"

    def compacted() -> bool:
        jobs = {r["status"] for r in p.sql(q).to_pylist()}
        return "succeeded" in jobs and not {"queued", "running"} & jobs

    wait_until(compacted, deadline=60)
    p50, p99 = statistics.median(latency), statistics.quantiles(latency, n=100)[98]
    pct = record("small appends: 2 × p50 / p99", 2 * p50, p99, unit="s", appends=APPENDS, p50=p50)
    assert pct >= 100, f"p99 {p99 * 1000:.1f} ms > 2 × p50 {p50 * 1000:.1f} ms"
    for kind, sql in (("scan", "SELECT * FROM {} ORDER BY _pos"), ("aggregate", "SELECT sum(x) FROM {}")):
        one = timed(lambda s=sql: p.sql(s.format("one")).to_arrow(), repeat=5)
        apart = timed(lambda s=sql: p.sql(s.format("many")).to_arrow(), repeat=5)
        record(f"small appends: {kind}, one append / {APPENDS}", one, apart, unit="s", bound=2)
        assert apart <= 2 * one, f"{kind}: {apart:.3f} s after {APPENDS} appends vs {one:.3f} s"


def concurrent(c, p, k: int, base: int) -> tuple[float, int, list[float]]:
    """`k` jobs over `k` new tables submitted at once: seconds, peak coordinator RSS, durations."""
    tables = []
    for j in range(k):
        t = p.table(f"j{base + j}", rows(PER_JOB, (base + j) * PER_JOB))
        t["y"] = fg.op(plus, batch=BATCH)(t.x)
        tables.append(t)
    peak, start = Peak(c.procs["server"].pid), time.perf_counter()
    jobs = [p.run(t.y, name=f"many{base}") for t in tables]
    for job in jobs:
        ok(job)
    secs, most = time.perf_counter() - start, peak.stop()
    q = "SELECT submitted, finished FROM fg.jobs WHERE name = ?"
    took = [(r["finished"] - r["submitted"]).total_seconds() for r in p.sql(q, [f"many{base}"]).to_pylist()]
    assert len(took) == k, f"{len(took)} of {k} jobs in fg.jobs"
    return secs, most, took


def test_many_concurrent_jobs(tmp_path, monkeypatch):
    c = cluster(tmp_path, monkeypatch)
    try:
        p = c.project()
        _, ten, _ = concurrent(c, p, 10, 0)  # also starts the workers
        secs, hundred, took = concurrent(c, p, 100, 1000)
        one = p.table("all", rows(100 * PER_JOB, 10_000 * PER_JOB))
        one["y"] = fg.op(plus, batch=BATCH)(one.x)
        start = time.perf_counter()
        ok(p.run(one.y))
        alone = time.perf_counter() - start
        pct = record("100 jobs: throughput vs one job", alone, secs, unit="s", rows=100 * PER_JOB)
        record("100 jobs: coordinator peak RSS 10 / 100 jobs", ten, hundred, unit="B")
        record("100 jobs: 3 × median / longest", 3 * statistics.median(took), max(took), unit="s")
        assert pct >= 75, f"100 jobs took {secs:.1f} s, one job over their rows {alone:.1f} s"
        assert max(took) <= 3 * statistics.median(took), f"longest {max(took):.1f} s, median {took}"
        assert hundred <= 1.2 * ten, f"coordinator peak RSS {hundred} B at 100 jobs vs {ten} B at 10"
    finally:
        c.close()


def test_a_graph_of_1000_ops_plans_fast(tmp_path, monkeypatch):
    """First lease: the job's first call start (fg.calls.started), from the definition's start."""
    p = local(tmp_path, monkeypatch)
    warm = p.table("warm", rows(10))
    warm["y"] = fg.op(step, name="warm")(warm.x)
    ok(p.run(warm.y))  # the workers are up
    began, start = time.time(), time.perf_counter()
    t = p.table("t", rows(10, 100))
    t["c0"] = fg.op(step, name="s0")(t.x)
    for i in range(1, OPS):  # a binary tree: chains of depth 10 that fan out by 2
        t[f"c{i}"] = fg.op(step, name=f"s{i}")(t[f"c{(i - 1) // 2}"])
    job = ok(p.run(t))
    defined = time.perf_counter() - start
    q = "SELECT min(started) AS s FROM fg.calls WHERE job = ?"
    first = p.sql(q, [job.id]).to_pylist()[0]["s"].timestamp() - began
    again = timed(lambda: ok(p.run(t)), repeat=3)
    record("1000 ops: definition to first lease", 1.0, first, unit="s", whole_run=defined)
    record("1000 ops: unchanged rerun", 1.0, again, unit="s")
    assert first <= 1.0, f"{first:.2f} s from definition to the first call"
    assert again <= 1.0, f"unchanged rerun of 1000 ops took {again:.2f} s"


def history(p, name: str, versions: int) -> list[float]:
    t = p.table(name, list(rows(10)))
    for v in range(versions - 1):
        t.update("k1", x=v)
    q = "SELECT min(version) AS lo, max(version) AS hi FROM fg.versions WHERE table_name = ?"
    span = p.sql(q, [name]).to_pylist()[0]
    reads = [f"SELECT * FROM {name} FOR VERSION AS OF {span['lo']}"]
    reads.append(f"SELECT * FROM {name} FOR VERSION AS OF {span['hi']}")
    reads.append(f"SELECT * FROM fg.versions WHERE table_name = '{name}' ORDER BY version DESC LIMIT 100")
    return [timed(lambda s=sql: p.sql(s).to_arrow(), repeat=5) for sql in reads]


def test_long_history_time_travel_is_flat(tmp_path, monkeypatch):
    """The history listing is its newest page (LIMIT 100): a whole listing grows with its rows."""
    p = local(tmp_path, monkeypatch)
    short, long = history(p, "short", 100), history(p, "long", VERSIONS)
    for kind, a, b in zip(("oldest version", "newest version", "history page"), short, long, strict=True):
        record(f"time travel {kind}: 100 / {VERSIONS} versions", a, b, unit="s", versions=VERSIONS)
        assert b <= 1.2 * a, f"{kind}: {b * 1000:.1f} ms at {VERSIONS} versions vs {a * 1000:.1f} ms"


# ── wide rows and big cells, each in fresh processes against a plain-script floor ────────────


def child(kind: str, store: str, phase: str) -> None:
    p = fg.project("wide", store=store)
    if phase == "inputs" and kind == "wide":
        t = p.table("t")
        names = [f"c{j}" for j in range(WIDE)]
        for lo in range(0, 10_000, 1000):
            t.append([{"id": i, **dict.fromkeys(names, i % 251)} for i in range(lo, lo + 1000)])
    elif phase == "inputs":
        t = p.table("t")
        for i in range(CELLS):
            t.append([{"id": i, "b": bytes([i]) * CELL}])
    else:
        t = p.table("t")
        if kind == "wide":
            t["y"] = fg.op(total)([t[f"c{j}"] for j in range(WIDE)])
        else:
            t["y"] = fg.op(size)(t.b)
        start = time.perf_counter()
        ok(p.run(t.y))
        print(json.dumps(time.perf_counter() - start))


def wide_chunk(args: tuple) -> list[int]:
    import pyarrow.parquet as pq

    path, lo, hi = args
    t = pq.read_table(path).slice(lo, hi - lo)
    return [sum(r.values()) for r in t.to_pylist()]


def plain(kind: str, tmp: Path) -> None:
    """The plain script: read the input, call the function per row, write one Parquet output."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if kind == "wide":
        chunks = [(str(tmp / "wide.parquet"), lo, lo + 2500) for lo in range(0, 10_000, 2500)]
        with multiprocessing.get_context("spawn").Pool(4) as pool:
            out = []
            for part in pool.map(wide_chunk, chunks):
                out += part
    else:
        out = [size((tmp / f"cell{i}").read_bytes()) for i in range(CELLS)]
    pq.write_table(pa.table({"y": out}), tmp / f"{kind}.out.parquet")


def measure(kind: str, tmp: Path, monkeypatch) -> tuple[float, int]:
    monkeypatch.setenv("HOME", str(tmp))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    cmd = [sys.executable, __file__, kind, str(tmp / f"{kind}-store")]
    subprocess.run([*cmd, "inputs"], check=True, timeout=100)
    proc = subprocess.Popen([*cmd, "run"], stdout=subprocess.PIPE, text=True)
    peak = Peak(proc.pid)
    try:
        out, _ = proc.communicate(timeout=100)
    finally:
        most = peak.stop()
        kill(proc.pid)
    assert proc.returncode == 0, f"{kind}: the run exited {proc.returncode}"
    return json.loads(out.strip().splitlines()[-1]), most


def test_wide_rows_and_big_cells(tmp_path, monkeypatch):
    """Peak RSS ≤ 3 cells + 256 MiB for both; a wide row's cell is its 1000 × 8 bytes."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    column = pa.array([i % 251 for i in range(10_000)])
    cols = {f"c{j}": column for j in range(WIDE)}
    pq.write_table(pa.table(cols), tmp_path / "wide.parquet")
    for i in range(CELLS):
        (tmp_path / f"cell{i}").write_bytes(bytes([i]) * CELL)
    for kind, cell in (("wide", WIDE * 8), ("cells", CELL)):
        floor = timed(lambda k=kind: plain(k, tmp_path), repeat=2)
        secs, most = measure(kind, tmp_path, monkeypatch)
        pct = record(f"{kind}: through a 1→1 op vs plain", floor, secs, unit="s", peak_rss=most)
        record(f"{kind}: peak RSS bound / measured", 3 * cell + 256 * MiB, most, unit="B")
        assert pct >= 75, f"{kind}: {secs:.2f} s vs the plain script's {floor:.2f} s"
        assert most <= 3 * cell + 256 * MiB, f"{kind}: peak RSS {most >> 20} MiB"


if __name__ == "__main__":
    child(*sys.argv[1:4])
