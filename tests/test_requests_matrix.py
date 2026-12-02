"""Request matrix (docs/tests.md): every op shape runs once on the requests.md fixture, in embed mode
and on `fg server` with 2 nodes over TCP, against a moto S3 store. It counts client→coordinator
requests (`_native.requests`), store requests by kind, and sequential round trips: the longest chain
of store requests that do not overlap while each is held `HOLD` seconds, plus one per client request
in cluster mode. Each count must equal the row `shape.<shape>` of docs/requests.md "Shape matrix".
Periodic store-lease renewals and catalog snapshots are not part of an action and are not counted;
the catalog edit log (`_catalog/edits/`) is.
In cluster mode the node links run through a relay, which shows no rows pass the coordinator."""

import collections
import re
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from conftest import Cluster, Relay, sequential, wait_until

import fieldgraph as fg
from fieldgraph import _native

HOLD = 0.1
DOC = Path(__file__).parents[1] / "docs/requests.md"
PERIODIC = re.compile(r"_coordinator\.lock|/_catalog/(snapshots/|head\.json)")
PAD = 10_000  # bytes of `pad` per row of `t`: 1 MB of rows that must never pass the coordinator


def minimum(shape: str, cluster: bool) -> tuple[dict, float]:
    """Row `shape.<shape>`: its request counts and round trips in one mode (`local / cluster`)."""
    cells = re.search(rf"^\| `shape\.{shape}` \|(.*)$", DOC.read_text(), re.MULTILINE).group(1).split("|")
    requests, rtt = (c.split("/")[cluster if "/" in c else 0] for c in cells[2:4])
    counts = dict(re.findall(r"([CGPHLD])(\d+)", requests))
    return {k: int(counts.get(k, 0)) for k in "CGPHLD"}, float(rtt)


def f(x: int) -> int:
    return x + 1


def children(x: int) -> Iterator[dict]:
    for i in range(3):
        yield {"v": x * 10 + i}


def total(rows: Iterator[dict]) -> int:
    return sum(r["x"] for r in rows)


def pairs(rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] % 2 == 0:
            yield {"id": r["id"], "v": r["x"]}


def below(x: int, rows: Iterator[dict]) -> int:
    return sum(r["x"] < x for r in rows)


def matches(x: int, rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] == x % 10:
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


def learner(samples: Iterator[dict]) -> Iterator[dict]:
    yield {"id": "p0", "w": 0}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            yield {"id": f"p{seen // 2}", "w": seen // 2}
            if seen // 2 >= 3:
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
    import os

    for x in xs:
        yield {"id": f"{os.environ['RANK']}-{x}", "x": x}


def halves(xs: list[int]) -> list[int]:
    if len(xs) > 8:
        raise MemoryError("a batch over 8 rows")
    return [2 * x for x in xs]


def head(f: Path) -> int:
    with open(f, "rb") as h:
        return len(h.read(1024))


def run(p, *targets, **kw):
    return lambda: p.run(*targets, **kw).wait(120)


def follow(m):
    """`rows / 100` rows appended to `t` under a running `follow=True` job, with new `x` values; it
    settles when their derived rows commit."""
    m.t["y"] = fg.op(f)(m.t.x)
    job = m.p.run(m.t.y, follow=True)

    def done():
        assert job.status == "running", f"a follow=True job ended: {job.status}"
        n = 0
        for batch in job.progress():
            n += sum(r["done"] for r in batch.to_pylist())
        return n

    wait_until(lambda: done() >= m.rows, deadline=120)
    new = [{"id": f"new{i}", "x": 10 * m.rows + i, "k": "a", "pad": ""} for i in range(m.rows // 100)]

    def act():
        m.t.append(new)
        return lambda: wait_until(lambda: done() >= m.rows + len(new), deadline=60)

    return act


def actor(m):
    a, n = m.p.actor("acc", fg.op(Acc)), 3 * m.rows // 100

    def act():
        with a:
            calls = [a.add(i) for i in range(n)]  # all sent before any reply
            assert [c.result(60) for c in calls] == [i * (i + 1) // 2 for i in range(n)]

    return act


def loop(m):
    samples = m.p.table("samples")
    m.p.table("policy", fg.op(learner)(samples))
    return run(m.p, m.p.table("samples", fg.op(explorer)(m.p.table("policy"))))


def ranks(m):
    op = fg.op(ranked)
    m.p.worker("ranks", ops=[op], count=2)
    return run(m.p, m.p.table("ro", op(m.t.x)))


def blobs(m):
    paths = []
    for i in range(3):
        paths.append(m.tmp / f"blob{i}")
        paths[-1].write_bytes(bytes([i]) * (1 << 20))
    b = m.p.table("b", [{"id": str(i), "f": path} for i, path in enumerate(paths)])
    b["head"] = fg.op(head)(b.f)
    return run(m.p, b.head)


def column(m, name: str, op, *args):
    m.t[name] = op(*args)
    return run(m.p, m.t[name])


SHAPES = {
    "row": lambda m: column(m, "y", fg.op(f), m.t.x),
    "expand": lambda m: run(m.p, m.p.table("c", fg.op(children)(m.t.x))),
    "reduce": lambda m: run(m.p, fg.op(total)(m.t)),
    "stream": lambda m: run(m.p, m.p.table("o", fg.op(pairs)(m.t))),
    "row_stream": lambda m: column(m, "z", fg.op(below), m.t.x, m.s),
    "expand_stream": lambda m: run(m.p, m.p.table("e", fg.op(matches)(m.t.x, m.s))),
    "value": lambda m: run(m.p, fg.op(const)(7)),
    "source": lambda m: run(m.p, m.p.table("src", fg.op(count_to)(m.rows))),
    "actor": actor,
    "loop": loop,
    "set_view": lambda m: run(m.p, m.p.view("g", "SELECT k AS _id, count(*) AS n FROM t GROUP BY k")),
    "row_view": lambda m: run(m.p, m.p.view("w", "SELECT _id, x * 2 AS z FROM t")),
    "live_join": lambda m: run(
        m.p, m.p.view("j", "SELECT t._id, t.x, s.x AS sx FROM t JOIN s ON s._id = CAST(t.x % 10 AS VARCHAR)")
    ),
    "follow": follow,
    "by": lambda m: run(m.p, m.p.table("byo", fg.op(running, by="k")(m.t))),
    "ranks": ranks,
    "batch": lambda m: column(m, "b", fg.op(halves, batch=fg.Batch(max_items=32)), m.t.x),
    "blobs": blobs,
}


class Matrix:
    """The fixture: `t` (`rows` rows of `x`, `k` and `pad` in one fragment) and `s` (10 rows), in one mode."""

    def __init__(
        self,
        mode: str,
        s3,
        tmp: Path,
        monkeypatch,
        interval: str,
        rows: int = 100,
        pad: int = PAD,
        seed: bool = True,
    ):
        self.mode, self.s3, self.tmp, self.relay, self.rows = mode, s3, tmp, None, rows
        monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", interval)
        self.bucket = tmp.name.lower().replace("_", "-")[-40:]  # one store per test
        store = s3.bucket(self.bucket) + "/root"
        if mode.endswith("embed"):
            self.cluster, self.where = None, {"store": store}
        else:
            monkeypatch.setenv("FG_CA", str(tmp / "cluster" / "server" / ".fieldgraph/server/ca.pem"))
            self.cluster = Cluster(
                tmp / "cluster", nodes=(), store=store, env={"FG_COMMIT_INTERVAL_MS": interval}
            )
            self.relay = Relay(self.cluster.nodes)
            self.cluster.nodes = self.relay.addr
            for name in ("node-a", "node-b"):
                self.cluster.start(name)
            wait_until(lambda: self.cluster.sql_nodes() >= 2, deadline=30)
            self.where = {"cluster": self.cluster.clients}
        self.p = fg.project("m", **self.where)
        if seed:
            self.t = self.p.table(
                "t", [{"id": f"k{i}", "x": i, "k": "abc"[i % 3], "pad": "p" * pad} for i in range(rows)]
            )
            self.s = self.p.table("s", [{"id": str(i), "x": i} for i in range(10)])

    def measure(self, build, hold: float = HOLD) -> tuple[dict, int, list, int, float]:
        """`build`'s action, each store request held `hold` s: requests by kind (C: client→coordinator),
        round trips, this bucket's store log, the bytes node links carried, the wall time with the settle."""
        act = build(self)
        self.s3.log.clear()
        sent, linked = _native.requests(self.p._conn._rt._native), self.relay.bytes if self.relay else 0
        self.s3.delay, start = hold, time.monotonic()
        try:
            settle = act()
            requests = _native.requests(self.p._conn._rt._native) - sent
            if callable(settle):
                settle()  # polls until the action's effect commits; its requests are not counted
        finally:
            self.s3.delay, wall = 0.0, time.monotonic() - start
        ours = [r for r in self.s3.log if r[1].split("/")[1] == self.bucket and not PERIODIC.search(r[1])]
        store = sorted(ours, key=lambda r: r[2])
        kinds = collections.Counter(r[0] for r in store)
        got = {k: kinds[k] for k in "GPHLD"} | {"C": requests}
        rtt = sequential((r[2], r[3]) for r in store) + (got["C"] if self.cluster else 0)
        return got, rtt, store, self.relay.bytes - linked if self.relay else 0, wall

    def check(self, shape: str) -> None:
        got, rtt, store, carried, _ = self.measure(SHAPES[shape])
        want, least = minimum(shape, self.cluster is not None)
        line = f"shape.{shape} {self.mode}: {fmt(got)} RTT {rtt}, minimum {fmt(want)} RTT {least}"
        print(line)
        assert carried < 100 * PAD / 4, f"{line}: the coordinator's node links carried rows"
        assert (got, rtt) == (want, least), line + detail(store)

    def close(self) -> None:
        if self.cluster:
            self.cluster.close()


def fmt(counts: dict) -> str:
    return " ".join(f"{k}{counts[k]}" for k in "CGPHLD" if counts[k])


def detail(store: list) -> str:
    return "".join(f"\n  {r[0]} {r[1]} {r[2] - store[0][2]:.2f}..{r[3] - store[0][2]:.2f}" for r in store)


@pytest.fixture
def m(request, s3, tmp_path, monkeypatch):
    name = request.node.name
    interval = "1000" if "follow" in name else "3600000"  # one round, at job end, but under follow
    matrix = Matrix(name.rsplit("_", 1)[1], s3, tmp_path, monkeypatch, interval)
    yield matrix
    matrix.close()


class TestMatrix:
    """One planned test per shape and mode (docs/tests.md "Request matrix")."""

    def test_requests_row_embed(self, m):
        m.check("row")

    def test_requests_row_cluster(self, m):
        m.check("row")

    def test_requests_expand_embed(self, m):
        m.check("expand")

    def test_requests_expand_cluster(self, m):
        m.check("expand")

    def test_requests_reduce_embed(self, m):
        m.check("reduce")

    def test_requests_reduce_cluster(self, m):
        m.check("reduce")

    def test_requests_stream_embed(self, m):
        m.check("stream")

    def test_requests_stream_cluster(self, m):
        m.check("stream")

    def test_requests_row_stream_embed(self, m):
        m.check("row_stream")

    def test_requests_row_stream_cluster(self, m):
        m.check("row_stream")

    def test_requests_expand_stream_embed(self, m):
        m.check("expand_stream")

    def test_requests_expand_stream_cluster(self, m):
        m.check("expand_stream")

    def test_requests_value_embed(self, m):
        m.check("value")

    def test_requests_value_cluster(self, m):
        m.check("value")

    def test_requests_source_embed(self, m):
        m.check("source")

    def test_requests_source_cluster(self, m):
        m.check("source")

    def test_requests_actor_embed(self, m):
        m.check("actor")

    def test_requests_actor_cluster(self, m):
        m.check("actor")

    def test_requests_loop_embed(self, m):
        m.check("loop")

    def test_requests_loop_cluster(self, m):
        m.check("loop")

    def test_requests_set_view_embed(self, m):
        m.check("set_view")

    def test_requests_set_view_cluster(self, m):
        m.check("set_view")

    def test_requests_row_view_embed(self, m):
        m.check("row_view")

    def test_requests_row_view_cluster(self, m):
        m.check("row_view")

    def test_requests_live_join_embed(self, m):
        m.check("live_join")

    def test_requests_live_join_cluster(self, m):
        m.check("live_join")

    def test_requests_follow_embed(self, m):
        m.check("follow")

    def test_requests_follow_cluster(self, m):
        m.check("follow")

    def test_requests_by_embed(self, m):
        m.check("by")

    def test_requests_by_cluster(self, m):
        m.check("by")

    def test_requests_ranks_embed(self, m):
        m.check("ranks")

    def test_requests_ranks_cluster(self, m):
        m.check("ranks")

    def test_requests_batch_embed(self, m):
        m.check("batch")

    def test_requests_batch_cluster(self, m):
        m.check("batch")

    def test_requests_blobs_embed(self, m):
        m.check("blobs")

    def test_requests_blobs_cluster(self, m):
        m.check("blobs")
