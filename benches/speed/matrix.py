"""Bind the workload runner used by Fieldgraph's original shapes.py checks."""

import json
import os
import re
import threading
import time
from urllib.parse import urlsplit

from fixture import project


TYPES = """type Row {
  key id: str
  x: int
  k: str
}
type Small {
  key id: str
  x: int
}
type Pair {
  id: str
  v: int
}
type Sum {
  id: str
  s: int
}
let inputs = Row
let side = Small
"""
OPS = '''from typing import Iterator
from pathlib import Path
from ops._types import Row, Small, Pair, Sum

def one(x: int) -> int:
    return x + 1

def kids(x: int) -> Iterator[int]:
    yield x
    yield -x

def total(rows: Iterator[Row]) -> int:
    return sum(r.x for r in rows)

def pairs(rows: Iterator[Row]) -> Iterator[Pair]:
    for row in rows:
        yield Pair(row.id + "a", row.x)
        yield Pair(row.id + "b", -row.x)

def below(rows: Iterator[Row], side: Iterator[Small]) -> Iterator[int]:
    items = list(side)
    for row in rows:
        yield sum(s.x < row.x for s in items)

def matches(rows: Iterator[Row], side: Iterator[Small]) -> Iterator[int]:
    items = list(side)
    for row in rows:
        for s in items:
            if s.x == row.x % 10:
                yield s.x

def const(n: int) -> int:
    return n * 6

def count_to(n: int) -> Iterator[Pair]:
    for i in range(n):
        yield Pair(str(i), i)

def relay(rows: Iterator[Row]) -> Iterator[Row]:
    for r in rows:
        yield Row(r.id, r.x, r.k)

def running(rows: Iterator[Row]) -> Iterator[Sum]:
    acc = {}
    for r in rows:
        acc[r.k] = acc.get(r.k, 0) + r.x
        yield Sum(r.id, acc[r.k])

def ranked(xs: Iterator[int]) -> Iterator[Small]:
    import os
    for x in xs:
        yield Small(f"{os.environ.get('RANK', '0')}-{x}", x)

def halves(xs: Iterator[int]) -> Iterator[int]:
    values = list(xs)
    if len(values) > 1024:
        raise MemoryError("a batch over 1024 rows")
    yield from [x * 2 for x in values]

class Acc:
    def __init__(self) -> None:
        self.n = 0

    def __call__(self, x: int) -> int:
        self.n += x
        return self.n

def step(samples: Iterator[int]) -> int:
    return max(samples) + 1

def explore(w: int) -> Iterator[int]:
    yield w
    yield w

def file(i: int) -> Path:
    p = Path(f"blob{i}")
    p.write_bytes(bytes([i % 256]) * 4096)
    return p

def head(f: Path) -> int:
    with open(f, "rb") as h:
        return len(h.read(1024))
'''

MAP = "{ from inputs y = one(inputs.x) }"
SHAPES = {
    "row": MAP,
    "expand": "kids(inputs.x)",
    "reduce": "total(stream(inputs))",
    "stream": "pairs(stream(inputs))",
    "row_stream": "below(stream(inputs), stream(side))",
    "expand_stream": "matches(stream(inputs), stream(side))",
    "value": "const(N)",
    "source": "count_to(N)",
    "set_view": "sql`SELECT k AS _id, count(*) AS n FROM ${inputs} GROUP BY k`",
    "row_view": "sql`SELECT _id, x * 2 AS z FROM ${inputs}`",
    "live_join": """sql`SELECT t._id, t.x, s.x AS sx FROM ${inputs} t
        JOIN ${side} s ON s._id = t.k`""",
    "by": 'running(stream(inputs, by = "k"))',
    "ranks": "ranked(stream(inputs.x, ranks = 2))",
    "batch": "halves(stream(inputs.x, count = 1024))",
    "chain": "relay(stream(second))",
    "actor": "{ from inputs y = acc(inputs.x) }",
    "loop": """loop(max_iters = N) {
    let policy = step(stream(state))
    let samples = explore(policy.value)
    let state = [...seed, ...samples]
    return samples
}""",
    "blobs": "{ from files size = head(files.item) }",
    "follow": MAP,
}
EXTRA = {
    "chain": "let first = relay(stream(inputs))\nlet second = relay(stream(first))",
    "actor": "actor acc = Acc()",
    "loop": "let seed = [0]",
    "blobs": "let files = { from inputs item = file(inputs.x) }",
}


def pipeline(shape, n):
    body = EXTRA.get(shape, "") + "\nlet result = " + SHAPES[shape]
    body = re.sub(r"\bN\b", str(n // 2 if shape == "loop" else n), body)
    imports = [fn for fn in re.findall(r"^(?:def|class) (\w+)", OPS, re.M) if fn in body]
    header = 'from "ops/bench.py" import ' + ", ".join(imports) + "\n" if imports else ""
    return header + TYPES + body + "\n"


def append(cli, table, rows):
    for i in range(0, len(rows), 50000):
        data = "".join(json.dumps(dict(r, _id=r["id"])) + "\n" for r in rows[i:i + 50000])
        cli("edit", "pipeline.tlane:" + table, "append", branch="main", stdin=data)


def setup(cli, shape, n, tmp):
    import shapes
    rows = shapes.rows(n)
    if shape == "actor":
        for row in rows:
            row["x"] = 1
    append(cli, "inputs", rows)
    append(cli, "side", [{"id": str(i), "x": i} for i in range(shapes.S)])
    if shape == "blobs":
        for i in range(n):
            (tmp / f"blob{i}").write_bytes(bytes([i % 256]) * 4096)
        cli("run", "pipeline.tlane:files", branch="main", timeout=60)
    if shape == "follow":
        target = "pipeline.tlane:result"
        cli("run", target, branch="main")
        job = cli("run", target, "--follow", "--detach", branch="main")
        cli.live = job["run_id"]
        shapes.wait(lambda: epoch(cli) >= 1, deadline=45)


def epoch(cli):
    job = cli("status", cli.live, branch="main")
    assert job["status"] in {"queued", "running"} and not job.get("error"), job
    return job["epochs"]


def copied(trace, offset, shape):
    # Count inline worker response payloads. FD-passed batches are mmap'd.
    with trace.open() as stream:
        stream.seek(offset)
        text = stream.read()
    frames = re.findall(r'sendto\(\d+, "((?:\\x[0-9a-f]{2}){5})", 5,', text)
    inline = [bytes.fromhex(f.replace("\\x", "")) for f in frames if f.startswith("\\x42")]
    if shape not in {"set_view", "row_view", "live_join"}:
        descriptor = re.search(r'sendmsg\(.*?\\x46.*?SCM_RIGHTS.*?= 1$', text, re.M)
        assert descriptor or inline, "no worker transfer recorded"
    return sum(int.from_bytes(frame[1:], "big") for frame in inline)


def action(cli, shape, n):
    import shapes
    target = "pipeline.tlane:result"
    if shape != "follow":
        result = cli("run", target, branch="main", timeout=45)
        assert result["status"] == "succeeded" and result["total"] > 0
        return
    before = epoch(cli)
    try:
        append(cli, "inputs", shapes.rows(2*n)[n:])
        shapes.wait(lambda: epoch(cli) > before, deadline=45)
    finally:
        cli("cancel", cli.live, branch="main")


def measure(shape, n, store, tmp, env=None, ready=lambda: None, *, trace=False):
    import shapes
    endpoint = (env or {}).get("AWS_ENDPOINT")
    assert not shapes.B, "the default speed suite uses integer rows"
    bucket = urlsplit(store).netloc
    unrelated = set(shapes.tree(os.getpid()))
    with project(endpoint, bucket, pipeline(shape, n), OPS, trace=trace) as cli:
        setup(cli, shape, n, tmp)
        offset = cli.trace.stat().st_size if trace else 0
        ready()
        samples = []
        done = threading.Event()

        def sample():
            while not done.is_set():
                pids = set(shapes.tree(os.getpid())) - unrelated
                samples.append(shapes.rss(pids))
                done.wait(0.01)

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        start = time.perf_counter()
        try:
            action(cli, shape, n)
            seconds = time.perf_counter() - start
        finally:
            done.set()
            sampler.join()
        return dict(secs=seconds, rss=max(samples), copied=copied(cli.trace, offset, shape) if trace else None)
