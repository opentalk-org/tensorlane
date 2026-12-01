"""Link throughput against this machine's floors. The cluster check (TCP+TLS Link at a 150 ms
link against raw TCP through the same proxy) needs `fg server`/`fg node` from MVP 2; until then
this file measures the floors and the shared-memory Link a second local process dials."""

import json
import os
import subprocess
import sys
import time

import pytest
from _kit import RTT, MiB, Proxy, discard, memcpy_floor, record, tcp_floor, timed

import fieldgraph as fg

pytestmark = pytest.mark.speed
ROWS, CELL = 256, 256 * 1024
GET = """import fieldgraph as fg, json, sys, time
p = fg.project("speed", store=sys.argv[1])
t = p.table("t")
def once():
    start = time.perf_counter(); p.get(t.b); return time.perf_counter() - start
print(json.dumps(min(once() for _ in range(5))))
"""


def test_floors_of_this_machine(tmp_path):
    """memcpy, disk (write + fsync) and loopback TCP, raw and through the delay proxy."""
    record("floor memcpy", memcpy_floor(), 0, unit="B/s")
    data, path = os.urandom(256 * MiB), tmp_path / "disk"
    start = time.perf_counter()
    with open(path, "wb") as f:
        f.write(data)
        os.fsync(f.fileno())
    record("floor disk write+fsync", len(data) / (time.perf_counter() - start), 0, unit="B/s")
    path.unlink()
    sink = discard()
    raw = tcp_floor(sink)
    record("floor loopback TCP", raw, 0, unit="B/s")
    proxy = Proxy(sink)
    for delay in (0.0, RTT / 2):
        proxy.delay = delay
        record(f"floor proxy TCP {int(delay * 2000)} ms", tcp_floor(proxy.port), raw, unit="B/s")


def test_shared_memory_link_reaches_memcpy_floor(tmp_path, monkeypatch):
    """A second process dials the hosting process's socket (unix + memfd) and reads a 64 MiB
    column. Its time is held against the same read in the host (in-memory carrier) plus one memcpy
    of the bytes: the Link may cost at most one copy."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    store = str(tmp_path / "store")
    p = fg.project("speed", store=store)
    data = os.urandom(ROWS * CELL)
    t = p.table("t", [{"id": i, "b": data[i * CELL : (i + 1) * CELL]} for i in range(ROWS)])
    p.get(t.b)
    here = timed(lambda: p.get(t.b), repeat=5)
    out = subprocess.run(
        [sys.executable, "-c", GET, store], check=True, capture_output=True, text=True, timeout=60
    )
    there = json.loads(out.stdout.strip().splitlines()[-1])
    # The floor: the same read in the host plus one memcpy of the bytes (what one copy costs).
    floor = here + ROWS * CELL / memcpy_floor()
    pct = record("shared-memory Link", floor, there, unit="s, floor / dialer", host_s=here, dialer_s=there)
    assert pct >= 80
