"""The speed matrix (docs/tests.md "Speed matrix"): each shape's user functions, definition, plain
script and checks. A measured run is `python shapes.py <shape> <n> <store> <tmp> inputs|run`, a
fresh process, so its peak RSS (it and its workers, sampled every 10 ms) is its own. The plain script
(the floor: slower than memcpy and a Lance write) runs the same functions on the same Parquet input,
read once per process: stateless shapes over a second of work in a 4-process pool, others in one. Imports no test framework."""

import functools
import json
import multiprocessing
import os
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from itertools import chain
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

S = 10  # rows of the second input `s`
X = os.urandom(B := int(os.environ.get("FG_MATRIX_BYTES", "0")))  # row and batch: x is B bytes if B


def one(x: int) -> int:
    return x + 1


def same(x: bytes) -> bytes:
    return x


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


def relay(rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"id": r["id"], "x": r["x"], "k": r["k"]}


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
    return [{"id": f"k{i}", "x": X if B else i, "k": f"g{i % 8}"} for i in range(n)]


SHAPES_PY = str(Path(__file__).resolve())


def _write_lane(tmp: Path, name: str, tlane: str, trun: str | None = None) -> str:
    """Writes `<name>.tlane` (and optional `<name>.trun`) under `tmp`; returns the entry path."""
    tpath = tmp / f"{name}.tlane"
    tpath.write_text(tlane)
    if trun is None:
        return str(tpath)
    rpath = tmp / f"{name}.trun"
    rpath.write_text(trun)
    return str(rpath)


def define(shape: str, p, n: int, tmp: Path):
    """Defines `shape` over the stored inputs `t` (`n` rows) and `s` (untimed); returns the action."""
    x_ty = "bytes" if B else "int"
    row_ty = f"type Row {{\n  id: str\n  x: {x_ty}\n  k: str\n}}\n"
    small_ty = "type Small {\n  id: str\n  x: int\n}\n"
    imp = lambda *names: f'from python("{SHAPES_PY}") import ({", ".join(names)})\n'
    run_lane = lambda path, target=None: lambda: p.run_lane(path, target=target).wait(60)

    if shape == "actor":
        path = _write_lane(tmp, "shape", imp("Acc") + "actor acc = Acc()\n")
        assert p.run_lane(path).wait(60).status == "succeeded"
        a = p.actor("acc")
        a.add(0).result(30)  # calls/s of a running session
        return lambda: [c.result(30) for c in list(map(a.add, [1] * n))]
    if shape == "follow":
        path = _write_lane(tmp, "shape", imp("one") + row_ty + "let t $~= Row { y $= one(t.x) }\n")
        assert p.run_lane(path, target="t.y").wait(60).status == "succeeded"
        job = p.run_lane(path, target="t.y", follow=True)
        done = lambda: sum(r["done"] + r["cached"] for r in job.progress().to_pylist())
        return lambda: (
            p.append("matrix.shape.t", rows(2 * n)[n:]),
            wait(lambda: done() >= 2 * n),
            job.cancel(),
        )
    if shape == "loop":
        tlane = (
            imp("learner", "explorer")
            + "let lp = loop {\n"
            + f"  let policy $= {{ from learner(stream(samples), {n}) }}\n"
            + "  let samples $= { from explorer(stream(policy)) }\n"
            + "}\n"
        )
        return run_lane(_write_lane(tmp, "shape", tlane), target="samples")
    if shape == "ranks":
        tlane = imp("ranked") + row_ty + "let t $~= Row\nlet ro $= { from ranked(stream(t.x)) }\n"
        trun = "import ./shape.tlane\nworker ranks(ops = [ranked], count = 2)\nrun main(ro)\n"
        return run_lane(_write_lane(tmp, "shape", tlane, trun), target="main")
    if shape == "blobs":
        files = [tmp / f"blob{i}" for i in range(n)]
        [f.write_bytes(bytes([i % 256]) * 4096) for i, f in enumerate(files)]
        p.replace("matrix.shape.b", [{"id": str(i), "f": f} for i, f in enumerate(files)])
        tlane = (
            imp("head") + "type BlobRow {\n  id: str\n  f: path\n}\nlet b $~= BlobRow { head $= head(b.f) }\n"
        )
        return run_lane(_write_lane(tmp, "shape", tlane), target="b.head")
    if shape == "batch":
        tlane = imp("halves") + row_ty + "let t $~= Row { b $= halves(t.x) }\n"
        trun = "import ./shape.tlane\ntune halves(batch = Batch(max_items = 4096))\nrun main(t.b)\n"
        return run_lane(_write_lane(tmp, "shape", tlane, trun), target="main")

    row_fn = "same" if B else "one"
    specs = {
        "row": (imp(row_fn) + row_ty + f"let t $~= Row {{ y $= {row_fn}(t.x) }}\n", "t.y"),
        "expand": (imp("kids") + row_ty + "let t $~= Row\nlet o $= { from[key = none] kids(t.x) }\n", "o"),
        "reduce": (imp("total") + row_ty + "let t $~= Row\nlet total_val $= total(stream(t))\n", "total_val"),
        "stream": (imp("pairs") + row_ty + "let t $~= Row\nlet o $= { from pairs(stream(t)) }\n", "o"),
        "row_stream": (
            imp("below")
            + row_ty
            + small_ty
            + "let s $~= Small\nlet t $~= Row { z $= below(t.x, stream(s)) }\n",
            "t.z",
        ),
        "expand_stream": (
            imp("matches")
            + row_ty
            + small_ty
            + "let s $~= Small\nlet t $~= Row\nlet e $= { from[key = none] matches(t.x, stream(s)) }\n",
            "e",
        ),
        "value": (imp("const") + f"let v $= const({n})\n", "v"),
        "source": (imp("count_to") + f"let src $= {{ from count_to({n}) }}\n", "src"),
        "set_view": (
            row_ty + "let t $~= Row\nlet g $= sql`SELECT k AS _id, count(*) AS n FROM ${t} GROUP BY k`\n",
            "g",
        ),
        "row_view": (
            row_ty + "let t $~= Row\nlet w $= sql`SELECT _id, x * 2 AS z FROM ${t}`\n",
            "w",
        ),
        "live_join": (
            row_ty
            + small_ty
            + "let t $~= Row\nlet s $~= Small\n"
            + "let j $= sql`SELECT t._id, t.x, s.x AS sx FROM ${t} t JOIN ${s} s ON s._id = t.k`\n",
            "j",
        ),
        "by": (
            imp("running") + row_ty + 'let t $~= Row\nlet byo $= { from running(stream(t, by = "k")) }\n',
            "byo",
        ),
        "chain": (
            imp("relay")
            + row_ty
            + "let t $~= Row\n"
            + "let ca $= { from relay(stream(t)) }\n"
            + "let cb $= { from relay(stream(ca)) }\n"
            + "let cc $= { from relay(stream(cb)) }\n",
            "cc",
        ),
    }
    tlane, target = specs[shape]
    return run_lane(_write_lane(tmp, "shape", tlane), target=target)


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
    **dict.fromkeys(("expand", "expand_stream"), "expand.cold"),
    **dict.fromkeys(("set_view", "row_view", "live_join"), "follow.views5"),
    "follow": "follow.append",
    "actor": "actor.ckpt",
    "loop": "resume.append",
    "blobs": "blob.cold",
}


def wait(cond, deadline: float = 100.0) -> None:
    end = time.monotonic() + deadline
    while not cond():
        assert time.monotonic() < end, f"not met within {deadline}s"
        time.sleep(0.01)


def work(shape: str, col, root: Path):
    """The useful work of `shape` on plain lists (the same user functions); `col` reads a column."""
    s, xs = [{"id": str(i), "x": i} for i in range(S)], col("x")
    recs = lambda: ({"id": i, "x": x, "k": k} for i, x, k in zip(col("id"), xs, col("k"), strict=True))
    acc = Acc()
    return {
        "row": lambda: [(same if B else one)(x) for x in xs],
        "expand": lambda: list(chain.from_iterable(map(kids, xs))),
        "reduce": lambda: total(recs()),
        "stream": lambda: list(pairs(recs())),
        "row_stream": lambda: [below(x, iter(s)) for x in xs],
        "expand_stream": lambda: list(chain.from_iterable(matches(x, iter(s)) for x in xs)),
        "value": lambda: const(len(xs)),
        "source": lambda: list(count_to(len(xs))),
        "actor": lambda: [acc.add(1) for _ in xs],
        "loop": lambda: list(explorer(learner(iter(range(len(xs))), len(xs)))),
        "set_view": lambda: Counter(col("k")),
        "row_view": lambda: [x * 2 for x in xs],
        "live_join": lambda: [
            (i, x, s[int(k[1:]) % S]["x"]) for i, x, k in zip(col("id"), xs, col("k"), strict=True)
        ],
        "follow": lambda: [one(x) for x in xs],
        "by": lambda: list(running(recs())),
        "ranks": lambda: list(ranked(iter(xs))),
        "batch": lambda: list(chain.from_iterable(halves(xs[i : i + 1024]) for i in range(0, len(xs), 1024))),
        "blobs": lambda: [head(root / f"blob{x}") for x in xs],
    }[shape]()


@functools.cache  # once per process and column: a chunk is a slice of it in memory
def column(path: str, name: str) -> pa.ChunkedArray:
    return pq.read_table(path, columns=[name])[name]


def chunk(args: tuple) -> object:
    shape, path, lo, hi = args
    return work(shape, lambda name: column(path, name).slice(lo, hi - lo).to_pylist(), Path(path).parent)


def plain(shape: str, n: int, path: str) -> None:
    """The plain script: reads its columns once per process, works, writes one Parquet output."""
    column.cache_clear(), column(path, "x")
    if shape in STATEFUL or shape in {"set_view", "row_view", "live_join"}:
        out = [chunk((shape, path, 0, n))]
    else:
        step = max(1, min(65536, (n + 3) // 4))
        with multiprocessing.get_context("spawn").Pool(4) as pool:
            out = pool.map(chunk, [(shape, path, lo, min(lo + step, n)) for lo in range(0, n, step)])
    flat = list(chain.from_iterable(out)) if isinstance(out[0], list) else out
    raw = flat and isinstance(flat[0], (Counter, tuple))
    tbl = (
        pa.Table.from_pylist(flat)
        if flat and isinstance(flat[0], dict)
        else pa.table({"out": [repr(flat)] if raw else flat})
    )
    pq.write_table(tbl, path + ".out")


def child(shape: str, n: int, store: str, tmp: str, phase: str) -> None:
    """`inputs` stores `t` and `s`; `run` (a fresh process, so the inputs' literal rows are not in
    its peak RSS) defines the shape over them and times its action."""
    import fieldgraph as fg
    from fieldgraph import _native

    p = fg.project("matrix", store=store)
    if phase == "inputs":
        p.replace("matrix.shape.t", rows(n))
        p.replace("matrix.shape.s", [{"id": str(i), "x": i} for i in range(S)])
        return
    if shape in STATEFUL:  # its plain script runs in one process: time it with a worker running
        p.replace("matrix.warm.warm", [{"id": "w", "x": 0}])
        warm_lane = _write_lane(
            Path(tmp),
            "warm",
            f'from python("{SHAPES_PY}") import (one)\n'
            "type Warm {\n  id: str\n  x: int\n}\n"
            "let warm $~= Warm { y $= one(warm.x) }\n",
        )
        assert p.run_lane(warm_lane, target="warm.y").wait(60).status == "succeeded"
    act = define(shape, p, n, Path(tmp))
    copied = getattr(_native, "copied_bytes", lambda: -1)
    before, start = copied(), time.perf_counter()
    got = act()
    secs, after = time.perf_counter() - start, copied()
    assert getattr(got, "status", "succeeded") == "succeeded", got.status
    print(json.dumps({"secs": secs, "copied": after - before if before >= 0 else None}))


N = int(os.environ.get("FG_MATRIX_ROWS", "20000"))  # throughput scale; RSS compares N/10 with N


def tree(pid: int) -> list[int]:
    """`pid` and its descendants."""
    out = [pid]
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            for c in (task / "children").read_text().split():
                out += tree(int(c))
    except (FileNotFoundError, ProcessLookupError):
        pass
    return out


def rss(pids: list[int]) -> int:
    total = 0
    for p in pids:
        try:
            total += int(Path(f"/proc/{p}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        except (FileNotFoundError, ProcessLookupError):
            pass
    return total


def measure(shape: str, n: int, store: str, tmp: Path, env: dict | None = None, ready=lambda: None) -> dict:
    """Stores the inputs, calls `ready`, then runs `shape` over `n` rows in a fresh process: its
    action's seconds, copies and peak RSS."""
    cmd = [sys.executable, str(Path(__file__).with_name("shapes.py")), shape, str(n), store, str(tmp)]
    subprocess.run([*cmd, "inputs"], env=env, check=True, timeout=100)
    ready()
    proc = subprocess.Popen([*cmd, "run"], stdout=subprocess.PIPE, text=True, env=env)
    peak, done = [0], threading.Event()
    threading.Thread(
        target=lambda: any(
            peak.__setitem__(0, max(peak[0], rss(tree(proc.pid))))
            for _ in iter(lambda: done.wait(0.01), True)
        ),
        daemon=True,
    ).start()
    try:
        out, _ = proc.communicate(timeout=float(os.environ.get("FG_MATRIX_TIMEOUT", "45")))
    finally:
        done.set()
        for p in reversed(tree(proc.pid)):  # leaked workers of a failed run too, by pid
            try:
                os.kill(p, 9)
            except ProcessLookupError:
                pass
    assert proc.returncode == 0, f"{shape} over {n} rows failed"
    return json.loads(out.strip().splitlines()[-1]) | {"rss": peak[0]}


def throughput(shape, home):
    from _kit import record, timed

    got = measure(shape, N, str(home / "store"), home)
    path = str(home / "in.parquet")
    pq.write_table(pa.Table.from_pylist(rows(N)), path)
    floor = N / timed(lambda: plain(shape, N, path), repeat=2)
    name, mbs = f"speed_{shape}_throughput" + (f" {B} B rows" if B else ""), N * B / got["secs"] / 1e6
    pct = record(name, N / got["secs"], floor, unit="rows/s", rows=N, bytes=B, mbs=mbs)
    assert pct >= 75


def memory_bounded(shape, home, base=N // 10):
    from _kit import record

    small, big = (measure(shape, n, str(home / f"s{n}"), home)["rss"] for n in (base, 10 * base))
    record(f"speed_{shape}_memory_bounded", small, big, unit="peak RSS 1× / 10×", small=small, big=big)
    assert big <= 1.2 * small, f"{shape}: peak RSS {small >> 20} MiB at 1×, {big >> 20} MiB at 10×"


def copies(shape, home):
    from _kit import record

    got = measure(shape, N, str(home / "store"), home)
    assert got["copied"] is not None, "this _native has no copied_bytes (rebuild with uv sync)"
    per_byte = got["copied"] / (N * 24)  # input bytes: an 8-byte x, its `_id` and `k`, ~8 bytes each
    unit = "1 / Link bytes copied per input byte"
    record(f"speed_{shape}_copies", 1.0, max(per_byte, 1.0), unit=unit, per_byte=per_byte)
    assert per_byte <= 1.0, f"{shape}: {per_byte:.2f} Link bytes copied per input byte"


def link(shape, home, s3, monkeypatch):
    from _kit import RTT, client, record, s3_env
    from test_rtt import targets

    s3_env(monkeypatch, s3, home)
    if shape == "follow":
        monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "20")
    walls = []
    for delay in (0.0, RTT / 2):
        s3.delay, bucket = 0.0, uuid.uuid4().hex[:12]
        client(s3).create_bucket(Bucket=bucket)
        link = lambda d=delay: setattr(s3, "delay", d)
        walls.append(measure(shape, N // 10, f"s3://{bucket}/m", home, dict(os.environ), link)["secs"])
    s3.delay, rtts = 0.0, (walls[1] - walls[0]) / RTT
    want = targets(ROW.get(shape, "run.cold") + ".local")[0]
    got = max(want, 0.5) if rtts >= -0.1 else 0  # a negative reading is noise: an error, never a pass
    record(f"speed_{shape}_150ms", got, max(rtts, 0.5), unit="RTT target / measured", rtts=rtts)
    assert -0.1 <= rtts <= want + 0.5, f"{shape}: {rtts:.1f} RTT; want 0 to {want} + 0.5"


if __name__ == "__main__":
    child(sys.argv[1], int(sys.argv[2]), *sys.argv[3:6])
