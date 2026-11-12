"""What a rerun costs after appending 10 rows to a table of K rows whose column is current,
in test mode: the rerun reads only the fragments added since the version at which every
row held its cell (design §7, "Reruns read the appended rows"). A wide column the op does
not read (a 64 KB payload per row) stands for audio: neither run reads it.

    uv run --project python python benches/append_rerun.py [K ...]
"""

import sys
import time

from _common import hardware, project

import fieldgraph as fg


def score(text: str) -> int:
    return len(text)


def main(sizes: list[int]) -> None:
    print(hardware())
    print(f"{'rows':>10} {'first s':>9} {'rerun +10 s':>12} {'rows read':>10} {'idle rerun s':>13}")
    for k in sizes:
        p = project("test")
        pad = "x" * 65_536
        t = p.table("docs", [{"id": str(i), "text": str(i), "payload": pad} for i in range(k)])
        t["score"] = fg.op(score)(t.text)
        start = time.perf_counter()
        p.run(t.score).wait()
        first = time.perf_counter() - start
        t.append([{"id": str(i), "text": str(i), "payload": pad} for i in range(k, k + 10)])
        start = time.perf_counter()
        job = p.run(t.score).wait()
        rerun = time.perf_counter() - start
        read = {r["op"]: r for r in job.progress().to_pylist()}["score"]["rows_in"]
        start = time.perf_counter()
        p.run(t.score).wait()
        idle = time.perf_counter() - start
        print(f"{k:>10} {first:>9.2f} {rerun:>12.3f} {read:>10} {idle:>13.3f}")


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:]] or [1_000, 10_000, 100_000])
