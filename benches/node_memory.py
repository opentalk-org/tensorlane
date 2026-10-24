"""Peak RSS of one node runtime and the coordinator for a per-row job at N rows: a source op
and a batched 1→1 op sleeping 2 ms per 1024 rows, on one `fg node --memory 4GB` with the
default commit interval; then the all-hit rerun on a fresh node runtime.

    uv run --project python python benches/node_memory.py N
"""

import os
import pathlib
import sys
import tempfile
import textwrap
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))

import fieldgraph as fg  # noqa: E402
from conftest import Cluster  # noqa: E402

OPS = """
import time
from typing import Iterator


def numbers(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"n{i:09d}", "x": i}


def slow_inc(xs: list[int]) -> list[int]:
    time.sleep(0.002)
    return [x + 1 for x in xs]
"""


def hwm(pid: int) -> int:
    with open(f"/proc/{pid}/status") as f:
        return next(int(ln.split()[1]) >> 10 for ln in f if ln.startswith("VmHWM"))


def main(n: int) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = pathlib.Path(tmp)
        (tmp / "nm_ops.py").write_text(textwrap.dedent(OPS))
        sys.path.insert(0, str(tmp))
        import nm_ops

        c = Cluster(tmp / "c")
        c.base.pop("FG_COMMIT_INTERVAL_MS")
        try:
            node = c.node("h1", args=("--memory", "4GB"))
            os.environ["FG_CA"] = c.ca
            p = fg.project("nm", cluster=c.address)
            src = fg.op(nm_ops.numbers)
            t = p.table("nums", src(n=n))
            op = fg.op(nm_ops.slow_inc, batch=fg.Batch(max_items=1024))
            t["y"] = op(t.x)
            p.worker("w", ops=[src, op], memory="1GB")
            for run in ("first run", "all-hit rerun"):
                if run == "all-hit rerun":
                    node.kill()
                    node = c.node("h1", args=("--memory", "4GB"))
                start = time.time()
                job = p.run(t, t.y).wait(7200)
                assert job.status == "succeeded", job._error
                print(
                    f"{n} rows, {run}: {time.time() - start:.1f} s, peak RSS MiB "
                    f"node {hwm(node.p.pid)}, coordinator {hwm(c.server.p.pid)}",
                    flush=True,
                )
        finally:
            c.close()


if __name__ == "__main__":
    main(int(sys.argv[1]))
