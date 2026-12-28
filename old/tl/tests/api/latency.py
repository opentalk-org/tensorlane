"""Round trips of SDK calls: their time through a proxy that adds a delay, less their time without one."""
import asyncio
import json
import sys
import threading
import time

ROUND_TRIP = 0.2
TABLE, TARGET = "sdk.tlane:clips", "sdk.tlane:result"


class Proxy:
    """Passes bytes to `port`, each `delay` seconds late in both directions."""

    def __init__(self, port):
        self.port, self.delay, self.loop = port, 0.0, asyncio.new_event_loop()
        listening = self.loop.run_until_complete(asyncio.start_server(self.serve, "127.0.0.1", 0))
        self.address = "http://127.0.0.1:%d" % listening.sockets[0].getsockname()[1]
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

    async def serve(self, reader, writer):
        there, back = await asyncio.open_connection("127.0.0.1", self.port)
        await asyncio.gather(self.pipe(reader, back), self.pipe(there, writer), return_exceptions=True)

    async def pipe(self, reader, writer):
        late = asyncio.Queue()

        async def read():
            data = True
            while data:
                data = await reader.read(1 << 16)
                late.put_nowait((time.monotonic() + self.delay, data))

        reading = asyncio.ensure_future(read())
        while True:
            due, data = await late.get()
            await asyncio.sleep(max(0, due - time.monotonic()))
            if not data:
                await reading
                return writer.close()
            writer.write(data)


def measure(window, project, branch):
    from tensorlane import sdk

    proxy = Proxy(int(window.rsplit(":", 1)[1]))
    db = sdk.connect(f"{proxy.address}/{project}", branch=branch)
    rows = iter({"id": 10_000 + i, "text": "late", "size": i, "sound": None} for i in range(100))
    calls = {
        "a query": (1, lambda: db.sql("SELECT 1 AS n").all()),
        "a page": (1, lambda: db.table(TABLE).rows(limit=1)),
        "an edit": (1, lambda: db.table(TABLE).append(next(rows))),
        "a cached run": (2, lambda: db.run(TARGET).wait()),
    }
    for name, (allowed, call) in calls.items():
        best = []
        for proxy.delay in (0.0, ROUND_TRIP / 2):
            call()  # opens the connection, and computes what the edits changed
            times = []
            for _ in range(3):
                started = time.monotonic()
                call()
                times.append(time.monotonic() - started)
            best.append(min(times))
        trips = (best[1] - best[0]) / ROUND_TRIP
        assert trips < allowed + 0.5, f"{name} took {trips:.1f} round trips, not {allowed}"
        print(f"{name}: {trips:.1f} round trips")


if __name__ == "__main__":
    measure(**json.loads(sys.argv[1]))
