"""Link throughput against this machine's floors: the shared-memory Link a second local process
dials, and the TCP+TLS Link of a cluster client at 150 ms (netem) against raw TCP and the old `Pipe`
on the same link."""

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
SAMPLES = 3  # interleaved Link/raw/Pipe triples per loss rate; the median of each
PIPE = 16  # connections of the old `Pipe` figure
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


def fetcher(n: int, conns: int):
    """Raw TCP request/response on `conns` warm connections: one byte asks on each, `n / conns` bytes
    answer on each. Returns a call that times one exchange at the receiver (the bytes have to arrive)."""
    server, payload = socket.create_server(("127.0.0.1", 0), backlog=conns), bytes(n // conns)

    def serve(conn):
        while conn.recv(1):
            conn.sendall(payload)

    def accept():
        for _ in range(conns):
            threading.Thread(target=serve, args=(server.accept()[0],), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    socks = [socket.create_connection(server.getsockname()) for _ in range(conns)]

    def one(c):
        c.sendall(b"x")
        buf, got = bytearray(4 * MiB), 0
        while got < len(payload):
            got += c.recv_into(buf)

    def once():
        threads = [threading.Thread(target=one, args=(c,)) for c in socks]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    return lambda: timed(once, repeat=1)


def netem(home: str) -> dict:
    """Runs inside `unshare -rn` (root in a user and network namespace): a cluster on its own `lo`,
    then per loss rate `SAMPLES` interleaved triples of a cluster client's read of 64 MiB, a raw TCP
    fetch of the same bytes on one connection, and the same over `PIPE` connections, all through
    netem at 75 ms each way. Returns the medians and samples in seconds per case."""
    sys.path.insert(0, str(Path(__file__).parents[2] / "tests"))
    import conftest

    release = Path(__file__).parents[2] / "target-speed/release/fg"
    if os.environ.get("FG_SPEED_BUILD") == "release" and release.exists() and "FG_BIN" not in os.environ:
        conftest.FG = str(release)  # the release server for the release client
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    os.environ["FG_CA"] = f"{home}/cluster/server/.fieldgraph/server/ca.pem"
    c, data, out = conftest.Cluster(Path(home) / "cluster", nodes=()), os.urandom(ROWS * CELL), {}
    try:
        c.project().table("t", [{"id": i, "b": data[i * CELL : (i + 1) * CELL]} for i in range(ROWS)])
        q = fg.project(c.name, cluster=c.clients)
        col = q.table("t").b  # declaring is a definition RPC, outside the timed get
        q.get(col)  # warms the server's read; netem is not on yet
        runs = {"link": lambda: timed(lambda: q.get(col), repeat=1)}
        runs |= {"tcp": fetcher(len(data), 1), "pipe": fetcher(len(data), PIPE)}
        for loss in ("0%", "1%"):
            # netem's default queue (1,000 packets on `lo`) overflows at this BDP: the limit keeps loss `loss`
            tc = f"tc qdisc replace dev lo root netem delay {int(RTT * 500)}ms loss {loss} limit 100000"
            subprocess.run(tc.split(), check=True)
            samples = {k: [] for k in runs}
            for _ in range(SAMPLES):
                for k, run in runs.items():
                    samples[k].append(round(run(), 3))
            out[loss] = {k: statistics.median(v) for k, v in samples.items()} | {"samples": samples}
            subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"], check=True)
    finally:
        c.close()
    return out


def test_link_reaches_line_rate_at_150ms(tmp_path):
    """TCP+TLS Link reading 64 MiB at 150 ms (netem, in a user namespace) at 0% and 1% loss, against
    raw TCP of the same bytes on one connection and against the old `Pipe` figure; medians of
    interleaved samples, each timed where the bytes arrive. The old `Pipe` left with the old code:
    it striped a bulk read over parallel connections, one per 3 MiB of its window, so its figure is
    raw TCP over `PIPE` connections."""
    cmd = ["unshare", "-rn", sys.executable, __file__, str(tmp_path)]
    run = subprocess.run(cmd, capture_output=True, text=True, timeout=100, check=False)
    lines = [x for x in run.stdout.splitlines() if x.startswith("{")]
    if run.returncode or not lines:
        record("TCP+TLS Link at 150 ms", 0, 1, error=run.stderr[-300:])
    pcts = []
    for k, v in json.loads(lines[-1]).items() if lines else []:
        for f in ("tcp", "pipe"):
            pcts.append(
                record(
                    f"TCP+TLS Link at 150 ms, {k} loss vs {f}", v[f], v["link"], unit="s, floor / Link", **v
                )
            )
    assert len(pcts) == 4 and min(pcts) >= 80, (pcts, run.stderr[-500:])


if __name__ == "__main__":
    print(json.dumps(netem(sys.argv[1])))
