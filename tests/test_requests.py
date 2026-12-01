"""Store requests of the `.cluster` rows of docs/requests.md shipped by MVP 2, plus `blob.*` and
`node.loss`, on `fg server` with two nodes against a moto S3 store: G/P/H/L/D as the moto log counts
them, against each row's `target` (catalog transactions and Link messages are asserted in Rust). No
row may exceed its target; rows below it are printed."""

import os
import re
import signal
import time
from pathlib import Path

import pytest
from conftest import Cluster, wait_until
from requests_ops import inc, kids

import fieldgraph as fg

pytestmark = pytest.mark.cluster_only
DOC = Path(__file__).parents[1] / "docs/requests.md"
PERIODIC = re.compile(r"_coordinator\.lock|/_catalog/(snapshots/|head\.json)")  # lease renewals, snapshots


def target(row: str) -> dict:
    cells = re.search(rf"^\| `{re.escape(row)}.cluster` \|(.*)$", DOC.read_text(), re.MULTILINE).group(1)
    return {k: int(n) for k, n in re.findall(r"\b([GPHLD])(\d+)", cells.split("|")[2])}


def f(x: int) -> int:
    return x + 1


def g(y: int) -> int:
    return y * 2


def h(x: int) -> int:
    return x - 1


def slow(x: int, at: str) -> int:
    if x == 0:
        with open(at, "a") as out:
            out.write(os.environ["FG_HOST"] + "\n")  # the node running the call
        time.sleep(3)
    return x


def head(path: Path) -> int:
    with open(path, "rb") as h:
        return len(h.read(1024))


def rows(n: int, x=0) -> list[dict]:
    return [{"id": f"k{i}", "x": i + x} for i in range(n)]


def test_cluster_requests_match_requests_md(s3, tmp_path, monkeypatch):
    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    store, env = s3.bucket("requests") + "/root", {"FG_COMMIT_INTERVAL_MS": "3600000"}
    cluster = Cluster(tmp_path / "cluster", nodes=("node-a",), store=store, env=env)  # placement pinned
    try:
        p, over, below = cluster.project(), [], []

        def fixture(name: str, x=0):  # `t`: 100 rows in one fragment, `y = f(x)`
            t = p.table(name, rows(100, x))
            t["y"] = fg.op(f)(t.x)
            return t

        def count(row: str, act, settle=lambda: None, only=r".", idle=True, base: str = "") -> None:
            """Counts `act`'s requests to keys matching `only`; `settle`'s are not counted. With `idle`,
            no job runs when it starts (a compaction an earlier round set off reads no row's files). The
            target adds `base`'s, a row whose act runs inside `act`."""
            idle and wait_until(
                lambda: not p.sql("SELECT id FROM fg.jobs WHERE finished IS NULL").to_pylist(), 60
            )
            s3.log.clear()
            act()
            log = list(s3.log)
            settle()
            got, seen = {}, []
            for kind, path, *_ in log:
                if not PERIODIC.search(path) and re.search(only, path):
                    got[kind], _ = got.get(kind, 0) + 1, seen.append(f"{kind} {path}")
            want = target(row)
            for k, n in (target(base) if base else {}).items():
                want[k] = want.get(k, 0) + n
            text = f"{row}.cluster: {got}, target {want}"
            if any(n > want.get(k, 0) for k, n in got.items()):
                said = [p.sql(f"SELECT * FROM fg.{t}").to_pylist()[-2:] for t in ("errors", "logs")]
                over.append(text + "".join(f"\n      {r}" for r in seen + said))  # for the owner
            elif got != want:
                below.append(text)

        def computed(name: str, w: int):  # C = 1: `y` reads `w`, which no edit changes: edits carry its cells
            table = p.table(name, [{**r, "w": r["x"] + w} for r in rows(100)])  # w: no hit in another table
            table["y"] = fg.op(inc)(table.w)
            p.run(table.y).wait(60)
            return table

        count("open", lambda: cluster.project())
        k = p.table("k", rows(10))
        count("table.op", lambda: p.table("o", fg.op(kids)(k.x)))  # its code bundle, stored once here
        count("table.create", lambda: p.table("c", rows(100)))
        count("table.same", lambda: p.table("c", rows(100)))
        computed("c", 10_000)
        literal = [{**r, "w": i + 10_000} for i, r in enumerate(rows(99) + [{"id": "k99", "x": -1}])]
        count("table.sync", lambda: p.table("c", literal))
        e = computed("e", 20_000)
        count("edit.append", lambda: e.append([{"id": "new", "x": 1}]))
        count("edit.update", lambda: e.update("k1", x=-1))
        count("edit.delete", lambda: e.delete("k2"))
        t = fixture("t")
        count("run.cold", lambda: p.run(t.y).wait(60))
        count("run.warm", lambda: p.run(t.y).wait(60))
        jobs = []
        s = fixture("s")
        count("run.submit", lambda: jobs.append(p.run(s.y)), lambda: jobs[0].wait(60))
        count("job.progress", lambda: list(jobs[0].progress()))
        count("job.wait", lambda: jobs[0].wait(60))
        t.append([{"id": "new", "x": 100}])  # 1% new rows
        count("run.1pct", lambda: p.run(t.y).wait(60))
        u = fixture("u", x=1000)  # cold: no cell of `t` answers it
        u["z"] = fg.op(g)(u.y)
        count("run.chain", lambda: p.run(u).wait(60))
        q = fixture("q", x=2000)  # files no earlier row read
        p.run(q.y).wait(60)
        count("sql.small", lambda: p.sql("SELECT x, y FROM q").to_pylist())  # a Result reads when consumed
        q2 = fixture("q2", x=3000)
        p.run(q2.y).wait(60)
        count("sql.id", lambda: p.sql("SELECT y FROM q2 WHERE _id = 'k5'").to_pylist())
        r = p.table("r", rows(100))  # requests.md fixture: F = 1, and the op's one cell run (R = 1)
        r["y"] = fg.op(h)(r.x)
        p.run(r.y).wait(60)
        count("get", lambda: p.get(r.y))
        blob = tmp_path / "blob"
        blob.write_bytes(b"b" * (1 << 20))
        b = p.table("b", [{"id": "a", "f": blob}])
        b["h"] = fg.op(head)(b.f)
        count("blob.cold", lambda: p.run(b.h).wait(60), base="run.cold")  # every request, any probe
        b["h2"] = fg.op(head, name="head2")(b.f)
        count("blob.cached", lambda: p.run(b.h2).wait(60), only="/blobs/")
        at = tmp_path / "at"
        cluster.start("node-b")  # a node to take over the lost one's lease
        wait_until(lambda: cluster.sql_nodes() >= 2, 20)
        lost = fixture("l")
        lost["w"] = fg.op(slow)(lost.x, str(at))
        job = p.run(lost.w)
        wait_until(lambda: at.exists() and at.read_text(), 30)
        dead = at.read_text().split()[0]
        count("node.loss", lambda: (cluster.signal(dead, signal.SIGKILL), job.wait(120)), idle=False)
        print("below target:", *below, sep="\n  ")
        assert not over, "\n  ".join(["rows above their requests.md target:", *over, "below:", *below])
    finally:
        cluster.close()
