"""Throughput against this machine's floors, at 0 ms and at a 150 ms store link (benchmarks.md):
ingest against raw PUTs, scans and SQL against raw GETs, and per-row op overhead against a plain
multiprocessing script, each through the same proxy and S3 server."""

import itertools
import multiprocessing
import os
import subprocess
import sys
import time
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _kit import RTT, MiB, client, record, s3, s3_env, timed  # noqa: F401

import fieldgraph as fg

pytestmark = pytest.mark.speed
ROWS, CELL = 256, 256 * 1024  # 64 MiB of binary cells
LINKS = {"0 ms": 0.0, "150 ms": RTT / 2}


def project(s3, monkeypatch, tmp_path):  # noqa: F811
    s3_env(monkeypatch, s3, tmp_path)
    s3.delay, bucket = 0.0, uuid.uuid4().hex[:12]
    client(s3).create_bucket(Bucket=bucket)
    return fg.project("speed", store=f"s3://{bucket}/p"), bucket


DATA = b""  # incompressible, as the raw PUT's body; made on first use (workers import this file)


def big(base: int) -> list[dict]:
    global DATA
    DATA = DATA or os.urandom(ROWS * CELL)
    return [{"id": f"k{base + i}", "b": DATA[i * CELL : (i + 1) * CELL]} for i in range(ROWS)]


@pytest.mark.parametrize("link", LINKS)
def test_ingest_reaches_put_floor(link, s3, monkeypatch, tmp_path):  # noqa: F811
    p, bucket = project(s3, monkeypatch, tmp_path)
    p.replace("warm", big(0)[:2])
    body, n = DATA, iter(range(10**6))
    s3.delay = LINKS[link]
    c = client(s3)
    put = ROWS * CELL / timed(lambda: c.put_object(Bucket=bucket, Key=f"raw/{next(n)}", Body=body), repeat=2)
    rows = big(0)
    ingest = ROWS * CELL / timed(lambda: p.replace(f"t{next(n)}", rows), repeat=2)
    pct = record(f"ingest {link}", ingest, put, unit="B/s", floor_is="one raw PUT of the same bytes")
    assert pct >= 75


@pytest.mark.parametrize("link", LINKS)
def test_scan_and_sql_reach_read_floor(link, s3, monkeypatch, tmp_path):  # noqa: F811
    p, bucket = project(s3, monkeypatch, tmp_path)
    p.replace("t", big(0))
    c = client(s3)
    c.put_object(Bucket=bucket, Key="raw", Body=DATA)
    s3.delay = LINKS[link]
    get = ROWS * CELL / timed(lambda: c.get_object(Bucket=bucket, Key="raw")["Body"].read(), repeat=2)
    scan = ROWS * CELL / timed(lambda: p.sql("SELECT b FROM t ORDER BY _pos").to_arrow(), repeat=2)
    agg = ROWS * CELL / timed(lambda: p.sql("SELECT max(b) AS m FROM t").to_arrow(), repeat=2)
    pcts = [
        record(f"{k} {link}", v, get, unit="B/s", floor_is="one raw GET")
        for k, v in [("scan", scan), ("sql", agg)]
    ]
    assert min(pcts) >= 80


def one(x: int) -> int:
    return x + 1


def inc(xs: range) -> list[int]:
    return [one(x) for x in xs]


def plain(n: int, out: str) -> None:
    """The plain script: a 4-process pool maps `inc` over chunks and writes one Parquet file."""
    with multiprocessing.get_context("spawn").Pool(4) as pool:
        ys = pool.map(inc, [range(i, min(i + 4096, n)) for i in range(0, n, 4096)])
    pq.write_table(pa.table({"x": list(range(n)), "y": list(itertools.chain.from_iterable(ys))}), out)


def test_per_row_overhead_vs_plain_script(monkeypatch, tmp_path):
    """Embed mode on local disk, scaled to 200k rows (the plan's 1M takes too long in debug)."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    p, n = fg.project("speed", store=str(tmp_path / "store")), 200_000
    (tmp_path / "ops.py").write_text("def one(x: int) -> int:\n    return x + 1\n")
    lane = tmp_path / "pipe.tlane"
    lane.write_text(
        'from python("./ops.py") import (one)\n'
        "type Row { id: str\n x: int }\n"
        "let t $~= Row {\n    y $= one(t.x)\n}\n"
    )
    p.replace("speed.pipe.t", [{"id": str(i), "x": i} for i in range(n)])
    start = time.perf_counter()
    assert p.run_lane(str(lane)).wait(120).status == "succeeded"
    ours = n / (time.perf_counter() - start)
    script = n / timed(lambda: plain(n, str(tmp_path / "y.parquet")), repeat=1)
    pct = record("1→1 op rows/s", ours, script, unit="rows/s", rows=n, floor_is="plain 4-process script")
    assert pct >= 75


UPLOAD = """import pathlib, resource, sys, time, fieldgraph as fg
p, start = fg.project("big", store=sys.argv[2]), time.perf_counter()
p.replace("f", [{"id": "a", "f": pathlib.Path(sys.argv[1])}])
print(time.perf_counter() - start, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss << 10)"""


def upload(tmp_path, gib: int) -> tuple[float, int, float]:
    """Seconds and peak RSS of a fresh process storing one `gib` GiB file, and of a copy with fsync."""
    path = tmp_path / f"f{gib}"
    with open(path, "wb") as f:
        f.writelines(os.urandom(64 * MiB) for _ in range(gib * 16))
    start = time.perf_counter()
    subprocess.run(["cp", path, f"{path}.c"], check=True)
    subprocess.run(["sync", "-f", f"{path}.c"], check=True)
    copy = time.perf_counter() - start
    cmd = [sys.executable, "-c", UPLOAD, str(path), str(tmp_path / f"s{gib}")]
    secs, rss = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=True).stdout.split()
    path.unlink(), (tmp_path / f"f{gib}.c").unlink()
    return float(secs), int(rss), copy


def test_a_large_file_uploads_with_flat_memory(tmp_path):
    """One file of 1 GiB and of `FG_BIG_FILE_GIB` (4): peak RSS flat, and bytes/s ≥ 75% of a copy
    with fsync (the local store's floor). Each upload is a fresh process on local disk."""
    gib = int(os.environ.get("FG_BIG_FILE_GIB", "4"))
    (_, small, _), (secs, rss, copy) = upload(tmp_path, 1), upload(tmp_path, gib)
    size = gib * 1024 * MiB
    rate = record(f"one {gib} GiB file upload", size / secs, size / copy, unit="B/s", floor_is="cp + fsync")
    record(f"one {gib} GiB file upload, peak RSS", small, rss, unit=f"peak RSS 1 / {gib} GiB")
    assert rss <= small + 256 * MiB, f"peak RSS {small >> 20} MiB at 1 GiB, {rss >> 20} MiB at {gib} GiB"
    assert rate >= 75
