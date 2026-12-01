"""Throughput against this machine's floors, at 0 ms and at a 150 ms store link (benchmarks.md):
ingest against raw PUTs, scans and SQL against raw GETs, and per-row op overhead against a plain
multiprocessing script, each through the same proxy and S3 server."""

import multiprocessing
import os
import time
import uuid

import fieldgraph as fg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _kit import MiB, RTT, http, record, s3, s3_env, timed  # noqa: F401

pytestmark = pytest.mark.speed
ROWS, CELL = 256, 256 * 1024  # 64 MiB of binary cells
LINKS = {"0 ms": 0.0, "150 ms": RTT / 2}


def project(s3, monkeypatch, tmp_path):  # noqa: F811
    s3_env(monkeypatch, s3, tmp_path)
    s3.delay, bucket = 0.0, uuid.uuid4().hex[:12]
    http(s3, "PUT", bucket)
    return fg.project("speed", store=f"s3://{bucket}/p"), bucket


DATA = os.urandom(ROWS * CELL)  # incompressible, as the raw PUT's body


def big(base: int) -> list[dict]:
    return [{"id": f"k{base + i}", "b": DATA[i * CELL : (i + 1) * CELL]} for i in range(ROWS)]


@pytest.mark.parametrize("link", LINKS)
def test_ingest_reaches_put_floor(link, s3, monkeypatch, tmp_path):  # noqa: F811
    p, bucket = project(s3, monkeypatch, tmp_path)
    p.table("warm", big(0)[:2])
    body, n = DATA, iter(range(10**6))
    s3.delay = LINKS[link]
    put = ROWS * CELL / timed(lambda: http(s3, "PUT", f"{bucket}/raw/{next(n)}", body), repeat=2)
    rows = big(0)
    ingest = ROWS * CELL / timed(lambda: p.table(f"t{next(n)}", rows), repeat=2)
    pct = record(f"ingest {link}", ingest, put, unit="B/s", floor_is="one raw PUT of the same bytes")
    assert pct >= 75


@pytest.mark.parametrize("link", LINKS)
def test_scan_and_sql_reach_read_floor(link, s3, monkeypatch, tmp_path):  # noqa: F811
    p, bucket = project(s3, monkeypatch, tmp_path)
    p.table("t", big(0))
    http(s3, "PUT", f"{bucket}/raw", DATA)
    s3.delay = LINKS[link]
    get = ROWS * CELL / timed(lambda: http(s3, "GET", f"{bucket}/raw"), repeat=2)
    scan = ROWS * CELL / timed(lambda: p.sql("SELECT b FROM t ORDER BY _pos").to_arrow(), repeat=2)
    agg = ROWS * CELL / timed(lambda: p.sql("SELECT sum(length(b)) AS n FROM t").to_arrow(), repeat=2)
    pcts = [record(f"{k} {link}", v, get, unit="B/s", floor_is="one raw GET") for k, v in [("scan", scan), ("sql", agg)]]
    assert min(pcts) >= 80


def inc(xs: list[int]) -> list[int]:
    return [x + 1 for x in xs]


def plain(n: int, out: str) -> None:
    """The plain script: a 4-process pool maps `inc` over chunks and writes one Parquet file."""
    with multiprocessing.get_context("spawn").Pool(4) as pool:
        ys = pool.map(inc, [range(i, min(i + 4096, n)) for i in range(0, n, 4096)])
    pq.write_table(pa.table({"x": list(range(n)), "y": [y for c in ys for y in c]}), out)


def test_per_row_overhead_vs_plain_script(s3, monkeypatch, tmp_path):  # noqa: F811
    p, _ = project(s3, monkeypatch, tmp_path)
    n = 200_000
    t = p.table("t", [{"id": i, "x": i} for i in range(n)])
    t["y"] = fg.op(inc, batch=fg.Batch(max_items=4096))(t.x)
    start = time.perf_counter()
    assert p.run(t).wait().status == "succeeded"
    ours = n / (time.perf_counter() - start)
    script = n / timed(lambda: plain(n, str(tmp_path / "y.parquet")), repeat=1)
    pct = record("1→1 op rows/s", ours, script, unit="rows/s", rows=n, floor_is="plain 4-process script")
    assert pct >= 75
