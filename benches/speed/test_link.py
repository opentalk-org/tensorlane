"""Link throughput against this machine's floors: the shared-memory Link a second local process
dials, and the TCP+TLS Link of a cluster client at 150 ms (netem) against raw TCP on the same link."""

import json
import os
import socket
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from _kit import RTT, MiB, Proxy, discard, memcpy_floor, record, tcp_floor, timed

import fieldgraph as fg

pytestmark = pytest.mark.speed
ROWS, CELL = 256, 256 * 1024
SAMPLES = 5  # interleaved Link/raw pairs per loss rate; the median of each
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


def fetcher(n: int):
    """Raw TCP request/response on one warm connection: one byte asks, `n` bytes answer. Returns a
    call that times one exchange at the receiver (the bytes have to arrive)."""
    server, payload = socket.create_server(("127.0.0.1", 0)), bytes(n)

    def serve():
        conn = server.accept()[0]
        while conn.recv(1):
            conn.sendall(payload)

    threading.Thread(target=serve, daemon=True).start()
    c, buf = socket.create_connection(server.getsockname()), bytearray(4 * MiB)

    def once():
        c.sendall(b"x")
        got = 0
        while got < n:
            got += c.recv_into(buf)

    return lambda: timed(once, repeat=1)


def netem(home: str) -> dict:
    """Runs inside `unshare -rn` (root in a user and network namespace): a cluster on its own `lo`,
    then per loss rate `SAMPLES` interleaved pairs of a cluster client's read of 16 MiB and a raw
    TCP fetch of the same bytes, both through netem at 75 ms each way, after one warm-up pair.
    Returns the medians and samples in seconds per case."""
    sys.path.insert(0, str(Path(__file__).parents[2] / "tests"))
    from conftest import Cluster

    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    os.environ["FG_CA"] = f"{home}/cluster/server/.fieldgraph/server/ca.pem"
    c, data, out = Cluster(Path(home) / "cluster", nodes=()), os.urandom(64 * CELL), {}
    try:
        c.project().table("t", [{"id": i, "b": data[i * CELL : (i + 1) * CELL]} for i in range(64)])
        q, fetch = fg.project(c.name, cluster=c.clients), fetcher(len(data))
        col = q.table("t").b  # declaring is a definition RPC, outside the timed get
        for loss in ("0%", "0.5%"):  # 0.5% each way: about 1% of round trips lose a packet
            tc = f"tc qdisc replace dev lo root netem delay {int(RTT * 500)}ms loss {loss}"
            subprocess.run(tc.split(), check=True)
            link, tcp = [], []
            for k in range(SAMPLES + 1):  # the first pair warms up
                pair = timed(lambda: q.get(col), repeat=1), fetch()
                if k:
                    link.append(round(pair[0], 3))
                    tcp.append(round(pair[1], 3))
            out[loss] = {
                "link": statistics.median(link),
                "tcp": statistics.median(tcp),
                "links": link,
                "tcps": tcp,
            }
            subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"], check=True)
    finally:
        c.close()
    return out


def test_link_reaches_line_rate_at_150ms(tmp_path):
    """TCP+TLS Link at 150 ms (netem, in a user namespace) at 0% and 1% loss vs raw TCP on the same
    link, medians of interleaved samples. Floor (hardware only): a raw TCP request and its answer of
    the same bytes, timed where they arrive (no `Pipe` figure)."""
    cmd = ["unshare", "-rn", sys.executable, __file__, str(tmp_path)]
    run = subprocess.run(cmd, capture_output=True, text=True, timeout=100, check=False)
    lines = [x for x in run.stdout.splitlines() if x.startswith("{")]
    if run.returncode or not lines:
        record("TCP+TLS Link at 150 ms", 0, 1, error=run.stderr[-300:])
    pcts = [
        record(f"TCP+TLS Link at 150 ms, {k} loss", v["tcp"], v["link"], unit="s, raw TCP / Link", **v)
        for k, v in (json.loads(lines[-1]).items() if lines else [])
    ]
    assert len(pcts) == 2 and min(pcts) >= 80, (pcts, run.stderr[-500:])


if __name__ == "__main__":
    print(json.dumps(netem(sys.argv[1])))
