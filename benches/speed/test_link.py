"""Link throughput against this machine's floors: the shared-memory Link a second local process
dials, and the TCP+TLS Link of a cluster client at 150 ms against raw TCP through the same proxy."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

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


def test_link_reaches_line_rate_at_150ms(tmp_path, monkeypatch):
    """A cluster client reads a 64 MiB column from `fg server` through the 150 ms proxy; the floor is
    one RTT plus the bytes at raw TCP's rate through the same proxy. 1% loss needs netem (root)."""
    sys.path.insert(0, str(Path(__file__).parents[2] / "tests"))
    from conftest import Cluster

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    check, data, c = "TCP+TLS Link at 150 ms", os.urandom(ROWS * CELL), None
    try:
        c = Cluster(tmp_path / "cluster")
        c.project().table("t", [{"id": i, "b": data[i * CELL : (i + 1) * CELL]} for i in range(ROWS)])
        proxy, sink = Proxy(int(c.clients.rsplit(":", 1)[1])), Proxy(discard())
        proxy.delay = sink.delay = RTT / 2
        q = fg.project(c.name, cluster=f"127.0.0.1:{proxy.port}")
        took = timed(lambda: q.get(q.table("t").b), repeat=2)
    except Exception as e:
        record(check, 0, 1, error=repr(e)[:300])
        raise
    finally:
        _ = c and c.close()
    pct = record(check, RTT + len(data) / tcp_floor(sink.port), took, unit="s, floor / Link", link_s=took)
    record(
        f"{check}, 1% loss", 0, 1, error="netem needs CAP_NET_ADMIN; a userspace proxy cannot drop packets"
    )
    assert pct >= 80, f"{check}: {pct:.0f}% of raw TCP; 1% loss not measured"
