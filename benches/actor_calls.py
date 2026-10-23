"""Actor calls (design 3.11): the round trip of an empty call, and steps per second with
queued Futures. Modes: test mode (in-process), a local cluster where the client calls the
node directly, and simulated machines where the client cannot reach the node and its calls
go through the coordinator (benches/cluster_sim.py: the client is outside the fabric).

    uv run --project python python benches/actor_calls.py [calls, default 2000] [modes, default test,direct]
    uv run --project python python benches/actor_calls.py 2000 relayed   # needs user namespaces
"""

import pathlib
import sys
import tempfile
import time

from _common import hardware, project, report

import fieldgraph as fg


class Empty:
    def ping(self):
        return None

    def step(self, x):
        return x + 1


def measure(p, mode: str, calls: int) -> None:
    op = fg.op(Empty, name="empty")
    t = p.actor(f"bench_{mode}", op)
    t.ping().result()  # started
    rtt = []
    for _ in range(calls):
        start = time.perf_counter()
        t.ping().result()
        rtt.append((time.perf_counter() - start) * 1000)
    report("actor rtt", f"{mode}: empty call, waited each", "ms", rtt)
    rates = []
    for _ in range(5):
        start = time.perf_counter()
        fs = [t.step(i) for i in range(calls)]
        [f.result() for f in fs]
        rates.append(calls / (time.perf_counter() - start))
    report("actor steps", f"{mode}: {calls} queued calls", "calls/s", rates)
    t.stop()


def main() -> None:
    calls = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
    modes = (sys.argv[2] if len(sys.argv) > 2 else "test,direct").split(",")
    print(hardware())
    for mode in modes:
        if mode == "test":
            measure(project("test"), mode, calls)
        elif mode == "direct":
            measure(project("cluster"), mode, calls)
        elif mode == "relayed":
            import cluster_sim

            why = cluster_sim.available()
            if why:
                print(f"relayed: skipped ({why})")
                continue
            with tempfile.TemporaryDirectory(prefix="fg-bench-") as tmp:
                sim = cluster_sim.Sim(pathlib.Path(tmp), 1)
                try:
                    measure(sim.project(), mode, calls)
                finally:
                    sim.close()


if __name__ == "__main__":
    sys.path.insert(0, str(pathlib.Path(__file__).parent))
    main()
