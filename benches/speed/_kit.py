"""Speed-suite helpers: a delay proxy, a local S3 server, the floors of this machine, timing and
the result record. Opt-in: `uv run --project python pytest benches/speed -m speed -p no:cacheprovider`.

The 150 ms links are a userspace TCP proxy (no root, so no netem): every chunk is forwarded
`rtt / 2` after it arrived, per direction, pipelined, so a request/response pays one RTT and
throughput is not capped by the delay. Loss is not simulated. With `FG_SPEED_BUILD=release` (a
release `fieldgraph` first on PYTHONPATH) every check name gets the suffix `_release`."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import numpy as np
import pytest

RTT = 0.150
RESULTS = Path(os.environ.get("FG_SPEED_RESULTS", "/tmp/fg-speed-results.jsonl"))
TSV = Path(os.environ.get("FG_SPEED_TSV", "/tmp/fg-speed.tsv"))  # `<unix_ts>\t<check>\t<pct>` per check
MiB = 1 << 20


class Proxy:
    """Forwards 127.0.0.1:`port` to `target`, holding each chunk `delay` seconds per direction."""

    def __init__(self, target: int):
        self.target, self.delay, self.loop = target, 0.0, asyncio.new_event_loop()
        self.log: list[str] = []  # the request lines of HTTP requests sent through
        ready = threading.Event()
        threading.Thread(target=self._serve, args=(ready,), daemon=True).start()
        ready.wait(10)

    def _serve(self, ready: threading.Event) -> None:
        asyncio.set_event_loop(self.loop)
        server = self.loop.run_until_complete(asyncio.start_server(self._accept, "127.0.0.1", 0))
        self.port = server.sockets[0].getsockname()[1]
        ready.set()
        self.loop.run_forever()

    async def _accept(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        r2, w2 = await asyncio.open_connection("127.0.0.1", self.target)
        await asyncio.gather(self._pipe(r, w2, self.log), self._pipe(r2, w), return_exceptions=True)

    async def _pipe(self, r: asyncio.StreamReader, w: asyncio.StreamWriter, log=None) -> None:
        q: asyncio.Queue = asyncio.Queue()

        async def send() -> None:
            while chunk := (await q.get()):
                due, data = chunk
                if (wait := due - time.monotonic()) > 0:
                    await asyncio.sleep(wait)
                w.write(data)
                await w.drain()
            w.close()

        sender = asyncio.ensure_future(send())
        while data := await r.read(MiB):
            if log is not None and data[:4] in (b"GET ", b"PUT ", b"HEAD", b"POST", b"DELE"):
                log.append(data[: data.find(b" HTTP/")].decode())
            q.put_nowait((time.monotonic() + self.delay, data))
        q.put_nowait(None)
        await sender


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(cond, deadline: float = 20.0) -> None:
    end = time.monotonic() + deadline
    while not cond():
        assert time.monotonic() < end, f"not met within {deadline}s"
        time.sleep(0.02)


def connects(port: int) -> bool:
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


@pytest.fixture(scope="session")
def s3():
    """A moto S3 server behind a delay proxy: yields the proxy; stopped by its own pid."""
    port = free_port()
    proc = subprocess.Popen([sys.executable, "-m", "moto.server", "-p", str(port)], stderr=subprocess.DEVNULL)
    try:
        wait_until(lambda: connects(port))
        yield Proxy(port)
    finally:
        proc.kill(), proc.wait(10)


def s3_env(monkeypatch, proxy: Proxy, home: Path) -> None:
    env = {
        "AWS_ENDPOINT": f"http://127.0.0.1:{proxy.port}",
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
    }
    env |= {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "HOME": str(home), "FG_NO_REGISTRY": "1"}
    env |= {"XDG_CACHE_HOME": str(home / "cache"), "FG_COMMIT_INTERVAL_MS": "3600000"}
    [monkeypatch.setenv(k, v) for k, v in env.items()]


def client(proxy: Proxy):
    """A boto3 S3 client through `proxy` (the plain script's client)."""
    import boto3
    from botocore.config import Config

    config = Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1})
    keys = {"aws_access_key_id": "x", "aws_secret_access_key": "x", "region_name": "us-east-1"}
    c = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{proxy.port}", config=config, **keys)
    # No `Expect: 100-continue`: a PUT is one round trip, as requests.md counts it.
    c.meta.events.register(
        "before-send.s3", lambda request, **_: request.headers.pop("Expect", None) and None
    )
    return c


def timed(fn, repeat: int = 3, setup=lambda: None) -> float:
    """The best wall time of `repeat` calls of `fn`, each after an untimed `setup`."""
    best = float("inf")
    for _ in range(repeat):
        setup()
        start = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - start)
    return best


def rtts(proxy: Proxy, fn, setup=lambda: None) -> float:
    """Sequential round trips of `fn` through `proxy`: `(t₁₅₀ − t₀) / 150 ms`, which cancels compute.
    `setup` runs untimed before each call (it starts each call from the same state)."""
    times = []
    for delay in (0.0, RTT / 2):
        proxy.delay = delay
        times.append(timed(fn, 2, setup))
    proxy.delay, extra = 0.0, (times[1] - times[0]) / RTT
    if extra < -0.1:  # the 0 ms baseline ran slower than the 150 ms run: noise, not a measurement
        raise RuntimeError(
            f"negative reading: {extra:.2f} RTT (0 ms {times[0]:.3f} s, 150 ms {times[1]:.3f} s)"
        )
    return max(extra, 0.0)


def memcpy_floor(n: int = 256 * MiB) -> float:
    src, dst = np.ones(n, dtype=np.uint8), np.empty(n, dtype=np.uint8)
    return n / timed(lambda: np.copyto(dst, src))


def discard() -> int:
    """A loopback server that reads and drops every byte; returns its port."""
    server = socket.create_server(("127.0.0.1", 0))

    def drain(conn: socket.socket) -> None:
        with conn:
            while conn.recv_into(buf := bytearray(4 * MiB)):
                del buf

    accept = lambda: [
        threading.Thread(target=drain, args=(server.accept()[0],), daemon=True).start() for _ in iter(int, 1)
    ]
    threading.Thread(target=accept, daemon=True).start()
    return server.getsockname()[1]


def tcp_floor(port: int, n: int = 256 * MiB) -> float:
    """Raw bytes/s of one TCP stream to `port` (a `discard` server or a proxy in front of one)."""
    with socket.create_connection(("127.0.0.1", port)) as s:
        chunk = memoryview(bytearray(4 * MiB))
        return n / timed(lambda: [s.sendall(chunk) for _ in range(n // len(chunk))], repeat=2)


def record(check: str, value: float, floor: float, **assumptions) -> float:
    """Prints and appends one result; returns `value / floor` as a percentage (none for a 0 floor)."""
    pct = 100 * value / floor if floor else float("nan")
    check += "_release" if os.environ.get("FG_SPEED_BUILD") == "release" else ""
    load = os.getloadavg()[0]  # the machine is shared: every result carries its 1-minute load
    row = {"check": check, "value": value, "floor": floor, "pct": round(pct, 1), "load": load, **assumptions}
    print(json.dumps(row))
    with RESULTS.open("a") as f:
        f.write(json.dumps(row) + "\n")
    with TSV.open("a") as f:
        f.write(f"{int(time.time())}\t{check}\t{pct:.1f}\t{load:.1f}\n")
    return pct
