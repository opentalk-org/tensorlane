"""The shapes of the speed matrix (docs/tests.md "Speed matrix"): their user functions, their
definitions, and the same work as a plain script. A run is `python shapes.py <shape> <n> <store>
<tmp> inputs|run`; `run` prints the timed action's seconds and Link copies. It imports no test framework, since
every worker of a run imports it as the user's module."""

import json
import os
import sys
import time
from collections import Counter
from collections.abc import Iterator
from itertools import chain
from pathlib import Path

S = 10  # rows of the second input `s`


def inc(xs: list[int]) -> list[int]:
    return [x + 1 for x in xs]


def kids(x: int) -> Iterator[dict]:
    yield {"v": x}
    yield {"v": -x}


def total(rows: Iterator[dict]) -> int:
    return sum(r["x"] for r in rows)


def pairs(rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"id": r["id"] + "a", "v": r["x"]}
        yield {"id": r["id"] + "b", "v": -r["x"]}


def below(x: int, rows: Iterator[dict]) -> int:
    return sum(r["x"] < x for r in rows)


def matches(x: int, rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] == x % S:
            yield {"v": r["x"]}


def const(n: int) -> int:
    return n * 6


def count_to(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": str(i), "v": i}


class Acc:
    def __init__(self):
        self.n = 0

    def add(self, k: int) -> int:
        self.n += k
        return self.n


def learner(samples: Iterator[dict], n: int) -> Iterator[dict]:
    yield {"id": "p0", "w": 0}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            yield {"id": f"p{seen // 2}", "w": seen // 2}
            if seen >= n:
                return


def explorer(policy: Iterator[dict]) -> Iterator[dict]:
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "w": pol["w"]}


def running(rows: Iterator[dict]) -> Iterator[dict]:
    acc: dict = {}
    for r in rows:
        acc[r["k"]] = acc.get(r["k"], 0) + r["x"]
        yield {"id": r["id"], "s": acc[r["k"]]}


def ranked(xs: Iterator[int]) -> Iterator[dict]:
    for x in xs:
        yield {"id": f"{os.environ.get('RANK', '0')}-{x}", "x": x}


def halves(xs: list[int]) -> list[int]:
    if len(xs) > 1024:
        raise MemoryError("a batch over 1024 rows")
    return [2 * x for x in xs]


def head(f: Path) -> int:
    with open(f, "rb") as h:
        return len(h.read(1024))


def rows(n: int) -> list[dict]:
    return [{"id": f"k{i}", "x": i, "k": f"g{i % 8}"} for i in range(n)]


def define(shape: str, p, n: int, tmp: Path):
    """Defines `shape` over the stored inputs `t` (`n` rows) and `s` (untimed); returns the action."""
    import fieldgraph as fg

    t, s = p.table("t"), p.table("s")
    run = lambda *targets: lambda: p.run(*targets).wait()
    if shape == "actor":
        a = p.actor("acc", fg.op(Acc))
        return lambda: [c.result() for c in list(map(a.add, [1] * n))]
    if shape == "follow":
        t["y"] = fg.op(inc, batch=fg.Batch(max_items=4096))(t.x)
        p.run(t.y).wait()
        job = p.run(t.y, follow=True)
        done = lambda: sum(r["done"] for r in job.progress().to_pylist())
        return lambda: (t.append(rows(2 * n)[n:]), wait(lambda: done() >= 2 * n), job.cancel())
    if shape == "loop":
        p.table("policy", fg.op(learner)(p.table("samples"), n))
        return run(p.table("samples", fg.op(explorer)(p.table("policy"))))
    if shape == "ranks":
        op = fg.op(ranked)
        p.worker("ranks", ops=[op], count=2)
        return run(p.table("ro", op(t.x)))
    if shape == "blobs":
        files = [tmp / f"blob{i}" for i in range(n)]
        [f.write_bytes(bytes([i % 256]) * 4096) for i, f in enumerate(files)]
        b = p.table("b", [{"id": str(i), "f": f} for i, f in enumerate(files)])
        b["head"] = fg.op(head)(b.f)
        return run(b.head)
    targets = {
        "row": lambda: t.__setitem__("y", fg.op(inc, batch=fg.Batch(max_items=4096))(t.x)) or t,
        "expand": lambda: p.table("o", fg.op(kids)(t.x)),
        "reduce": lambda: fg.op(total)(t),
        "stream": lambda: p.table("o", fg.op(pairs)(t)),
        "row_stream": lambda: t.__setitem__("z", fg.op(below)(t.x, s)) or t,
        "expand_stream": lambda: p.table("e", fg.op(matches)(t.x, s)),
        "value": lambda: fg.op(const)(n),
        "source": lambda: p.table("src", fg.op(count_to)(n)),
        "set_view": lambda: p.view("g", "SELECT k AS _id, count(*) AS n FROM t GROUP BY k"),
        "row_view": lambda: p.view("w", "SELECT _id, x * 2 AS z FROM t"),
        "live_join": lambda: p.view("j", "SELECT t._id, t.x, s.x AS sx FROM t JOIN s ON s._id = t.k"),
        "by": lambda: p.table("byo", fg.op(running, by="k")(t)),
        "batch": lambda: t.__setitem__("b", fg.op(halves, batch=fg.Batch(max_items=4096))(t.x)) or t,
    }
    return run(targets[shape]())


SHAPES = [
    "row",
    "expand",
    "reduce",
    "stream",
    "set_view",
    "live_join",
    "row_stream",
    "expand_stream",
    "value",
    "source",
    "actor",
    "loop",
    "row_view",
    "follow",
    "by",
    "ranks",
    "batch",
    "blobs",
]
STATEFUL = {"reduce", "stream", "value", "source", "actor", "loop", "follow", "by", "ranks"}
# Each shape's requests.md row: its local RTT target.
ROW = {
    "expand": "expand.cold",
    "expand_stream": "expand.cold",
    "follow": "follow.append",
    "set_view": "follow.views5",
    "row_view": "follow.views5",
    "live_join": "follow.views5",
    "actor": "actor.ckpt",
    "loop": "resume.append",
    "blobs": "blob.cold",
}


def wait(cond, deadline: float = 100.0) -> None:
    end = time.monotonic() + deadline
    while not cond():
        assert time.monotonic() < end, f"not met within {deadline}s"
        time.sleep(0.01)


def work(shape: str, ids: list[str], xs: list[int], ks: list[str]):
    """The useful work of `shape` on plain lists (the same user functions)."""
    s = [{"id": str(i), "x": i} for i in range(S)]
    recs = lambda: ({"id": i, "x": x, "k": k} for i, x, k in zip(ids, xs, ks, strict=True))
    acc = Acc()
    return {
        "row": lambda: inc(xs),
        "expand": lambda: list(chain.from_iterable(map(kids, xs))),
        "reduce": lambda: total(recs()),
        "stream": lambda: list(pairs(recs())),
        "row_stream": lambda: [below(x, iter(s)) for x in xs],
        "expand_stream": lambda: list(chain.from_iterable(matches(x, iter(s)) for x in xs)),
        "value": lambda: const(len(xs)),
        "source": lambda: list(count_to(len(xs))),
        "actor": lambda: [acc.add(1) for _ in xs],
        "loop": lambda: list(explorer(learner(iter(range(len(xs))), len(xs)))),
        "set_view": lambda: Counter(ks),
        "row_view": lambda: [x * 2 for x in xs],
        "live_join": lambda: [(i, x, s[int(k[1:]) % S]["x"]) for i, x, k in zip(ids, xs, ks, strict=True)],
        "follow": lambda: inc(xs),
        "by": lambda: list(running(recs())),
        "ranks": lambda: list(ranked(iter(xs))),
        "batch": lambda: halves(xs[:1024]) + halves(xs[1024:2048]),
        "blobs": lambda: [len(str(x).encode() * 300) for x in xs],
    }[shape]()


def chunk(args: tuple) -> object:
    shape, path, lo, hi = args
    import pyarrow.parquet as pq

    t = pq.read_table(path).slice(lo, hi - lo)
    return work(shape, t["id"].to_pylist(), t["x"].to_pylist(), t["k"].to_pylist())


def plain(shape: str, n: int, path: str) -> None:
    """The plain script: reads the Parquet input, does the work, writes one Parquet output."""
    import multiprocessing

    import pyarrow as pa
    import pyarrow.parquet as pq

    if shape in STATEFUL:
        out = [chunk((shape, path, 0, n))]
    else:
        with multiprocessing.get_context("spawn").Pool(4) as pool:
            out = pool.map(chunk, [(shape, path, lo, min(lo + 4096, n)) for lo in range(0, n, 4096)])
    pq.write_table(pa.table({"out": [repr(o) for o in out]}), path + ".out")


def child(shape: str, n: int, store: str, tmp: str, phase: str) -> None:
    """`inputs` stores `t` and `s`; `run` (a fresh process, so the inputs' literal rows are not in
    its peak RSS) defines the shape over them and times its action."""
    import fieldgraph as fg
    from fieldgraph import _native

    p = fg.project("matrix", store=store)
    if phase == "inputs":
        p.table("t", rows(n)), p.table("s", [{"id": str(i), "x": i} for i in range(S)])
        return
    act = define(shape, p, n, Path(tmp))
    copied = getattr(_native, "copied_bytes", lambda: -1)
    before, start = copied(), time.perf_counter()
    got = act()
    secs, after = time.perf_counter() - start, copied()
    assert getattr(got, "status", "succeeded") == "succeeded", got.status
    print(json.dumps({"secs": secs, "copied": after - before if before >= 0 else None}))


if __name__ == "__main__":
    child(sys.argv[1], int(sys.argv[2]), *sys.argv[3:6])
