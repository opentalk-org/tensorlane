"""A chain of stream ops where the producer outruns its consumer (core-model §5, O-D5): a fast A
feeds a slow B over the live edge. A's lead over B is bounded by the edge's credit, peak memory
stays flat as the input grows, and B ends with every row a plain run gives."""

import json
import os
import threading
from pathlib import Path

import pytest
from conftest import start_script

pytestmark = pytest.mark.mvp(3)

ROWS = 2000  # 1×; the input grows to 10×
PAD = 4096  # bytes per row of A's output: 10× is past the 64 MiB edge credit
CREDIT = 64 << 20  # fg_link::STREAM_CREDIT

# Runs in its own process (so its peak RSS is the run's): A and B over `t<n>`; A logs each row it
# yields, B every 256th row it reads.
SCRIPT = """
import json, time
from collections.abc import Iterator
import fieldgraph as fg

def fast(rows: Iterator[dict], log: str) -> Iterator[dict]:
    for r in rows:
        with open(log, "a") as f:
            f.write(f"{{time.monotonic()}}\\n")
        yield {{"id": r["id"], "x": r["x"], "pad": "p" * {pad}}}

def slow(rows: Iterator[dict], log: str) -> Iterator[dict]:
    for i, r in enumerate(rows):
        if i % 256 == 0:
            with open(log, "a") as f:
                f.write(f"{{time.monotonic()}} {{i}}\\n")
            time.sleep(0.02)
        yield {{"id": r["id"], "y": 2 * r["x"]}}

t = p.table("t{n}", [{{"id": f"k{{i}}", "x": i}} for i in range({n})])
{place}
a = p.table("a{n}", fg.op(fast)(t, {alog!r}))
b = p.table("b{n}", fg.op(slow)(a, {blog!r}))
job = p.run(b).wait(180)
why = p.sql(f"SELECT * FROM fg.jobs WHERE id = '{{job.id}}'").to_pylist()
print(json.dumps({{"status": job.status, "why": {{k: str(v)[:400] for k, v in why[0].items() if v and k not in ("inputs", "outputs", "code", "config")}}}}))
"""


def tree(pid: int) -> list[int]:
    out = [pid]
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            for c in (task / "children").read_text().split():
                out += tree(int(c))
    except (FileNotFoundError, ProcessLookupError):
        pass
    return out


def rss(pid: int) -> int:
    try:
        return int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (FileNotFoundError, ProcessLookupError):
        return 0


def chained(p, reopen: str, tmp: Path, n: int, roots: list[int], place: str = "") -> dict:
    """Runs A → B over `n` rows in a fresh process; returns its status, peak RSS of that process
    and of `roots` (with their children), and the most rows A was ahead of B."""
    logs = {"A_LOG": str(tmp / f"a{n}.log"), "B_LOG": str(tmp / f"b{n}.log")}
    code = reopen + SCRIPT.format(n=n, pad=PAD, place=place, alog=logs["A_LOG"], blog=logs["B_LOG"])
    proc = start_script(code, tmp / f"run{n}")
    peak, done = [0], threading.Event()

    def sample() -> None:
        while not done.wait(0.01):
            total = 0
            for root in [proc.pid, *roots]:
                total += sum(rss(q) for q in tree(root))
            peak[0] = max(peak[0], total)

    threading.Thread(target=sample, daemon=True).start()
    try:
        out, err = proc.communicate(timeout=200)
    finally:
        done.set()
    assert proc.returncode == 0, err
    a = [float(x) for x in Path(logs["A_LOG"]).read_text().split()]
    lead = 0
    for line in Path(logs["B_LOG"]).read_text().splitlines():
        at, read = line.split()
        lead = max(lead, sum(x <= float(at) for x in a) - int(read))
    return json.loads(out.strip().splitlines()[-1]) | {"rss": peak[0], "lead": lead}


def check(p, reopen: str, tmp: Path, roots: list[int], place: str = "") -> None:
    small = chained(p, reopen, tmp, ROWS, roots, place)
    big = chained(p, reopen, tmp, 10 * ROWS, roots, place)
    assert (small["status"], big["status"]) == ("succeeded", "succeeded"), (small, big)
    got = [r["y"] for r in p.sql(f"SELECT y FROM b{10 * ROWS} ORDER BY _pos").to_pylist()]
    assert got == [2 * i for i in range(10 * ROWS)], "B caught up with every row, in order"
    numbers = (
        f"peak RSS {small['rss'] >> 20} MiB at 1×, {big['rss'] >> 20} MiB at 10×; A led by {big['lead']} rows"
    )
    # A is never held back by B (O-D5): what A sent ahead that B has not read stays within the
    # edge credit, so memory stays flat, and the rest B reads from committed fragments.
    assert big["rss"] - small["rss"] <= CREDIT and big["rss"] <= 1.2 * small["rss"], numbers


def test_a_slow_consumer_bounds_its_producer(p, reopen, tmp_path, request):
    cluster = request.getfixturevalue("cluster") if "cluster" in request.fixturenames else None
    roots = [proc.pid for proc in cluster.procs.values()] if cluster else []
    check(p, reopen, tmp_path, roots)


@pytest.mark.cluster_only
def test_a_slow_consumer_on_another_node_bounds_its_producer(p, reopen, tmp_path, cluster):
    place = 'p.worker("wa", ops=["fast"], hosts="node-a")\np.worker("wb", ops=["slow"], hosts="node-b")'
    check(p, reopen, tmp_path, [proc.pid for proc in cluster.procs.values()], place)
    nodes = {r["host"] for r in p.sql("SELECT host FROM fg.workers").to_pylist()}
    assert {"node-a", "node-b"} <= nodes, nodes
