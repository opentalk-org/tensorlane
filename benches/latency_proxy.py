"""A TCP latency proxy in front of an object store, counting HTTP requests.

    python benches/latency_proxy.py LISTEN_PORT UPSTREAM_PORT CONTROL_PORT

Every chunk in each direction is delivered RTT/2 after it arrives, pipelined (a timed queue
per direction), so the proxy adds latency without limiting bandwidth. The control port takes
one command per line: `rtt <ms>` -> `ok`, `stats` -> JSON counters, `log` -> JSON list of
`[conn, time, method, path]`, `reset` -> `ok`. Requests are counted by the HTTP request lines
in the client's chunks.
"""

import asyncio
import json
import re
import sys
import time

RTT = 0.0
LOG: list[tuple[int, float, str, str]] = []
OPEN = [0]
STATS: dict = {"peak_open": 0, "conns": 0, "requests": 0, "methods": {}, "up_bytes": 0, "down_bytes": 0}
REQUEST = re.compile(rb"(?:^|\r\n)(GET|PUT|POST|HEAD|DELETE) (/[^ \r\n]*) HTTP/1\.[01]\r\n")


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, upstream: bool, conn: int) -> None:
    q: asyncio.Queue = asyncio.Queue()

    async def deliver() -> None:
        while True:
            due, data = await q.get()
            delay = due - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            if data is None:
                try:
                    writer.write_eof()
                except (OSError, RuntimeError):
                    writer.close()
                return
            writer.write(data)
            await writer.drain()

    task = asyncio.create_task(deliver())
    try:
        while data := await reader.read(1 << 20):
            if upstream:
                STATS["up_bytes"] += len(data)
                for m in REQUEST.finditer(data):
                    method = m.group(1).decode()
                    STATS["requests"] += 1
                    STATS["methods"][method] = STATS["methods"].get(method, 0) + 1
                    LOG.append((conn, round(time.monotonic(), 4), method, m.group(2).decode()[:200]))
            else:
                STATS["down_bytes"] += len(data)
            q.put_nowait((time.monotonic() + RTT / 2, data))
    except OSError:
        pass
    q.put_nowait((time.monotonic() + RTT / 2, None))
    try:
        await task
    except OSError:
        pass


async def handle(cr: asyncio.StreamReader, cw: asyncio.StreamWriter, upstream_port: int) -> None:
    STATS["conns"] += 1
    OPEN[0] += 1
    STATS["peak_open"] = max(STATS["peak_open"], OPEN[0])
    try:
        ur, uw = await asyncio.open_connection("127.0.0.1", upstream_port)
    except OSError:
        cw.close()
        OPEN[0] -= 1
        return
    await asyncio.gather(pipe(cr, uw, True, id(cw)), pipe(ur, cw, False, id(cw)))
    OPEN[0] -= 1
    for w in (cw, uw):
        w.close()


async def control(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
    global RTT
    while line := await r.readline():
        cmd = line.decode().split()
        if cmd[:1] == ["rtt"]:
            RTT = float(cmd[1]) / 1000
            w.write(b"ok\n")
        elif cmd[:1] == ["stats"]:
            w.write(json.dumps(STATS).encode() + b"\n")
        elif cmd[:1] == ["log"]:
            w.write(json.dumps(LOG).encode() + b"\n")
        elif cmd[:1] == ["reset"]:
            LOG.clear()
            STATS.update(peak_open=OPEN[0], requests=0, methods={}, up_bytes=0, down_bytes=0, conns=0)
            w.write(b"ok\n")
        else:
            w.write(b"?\n")
        await w.drain()
    w.close()


async def main() -> None:
    listen, upstream, ctl = map(int, sys.argv[1:4])
    s = await asyncio.start_server(lambda r, w: handle(r, w, upstream), "127.0.0.1", listen)
    c = await asyncio.start_server(control, "127.0.0.1", ctl)
    print("proxy up", flush=True)
    async with s, c:
        await asyncio.gather(s.serve_forever(), c.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
