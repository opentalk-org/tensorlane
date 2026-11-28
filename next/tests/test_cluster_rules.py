"""Rules of the protocol (spec part 3: links, ordered streams, striping) and the coordinator
(spec part 6: job refs, mutual waits, leases, re-lease, rebalance, hand-off, cancel,
external views; spec §9's coordinator tests from open-fixes §3-§4)."""

import io
import json
import os
import signal
import sqlite3
import subprocess
import threading
import time
import uuid

import pytest

import fieldgraph as fg
from conftest import Cluster, StoreProxy, progress, rows, table_version, wait_for

# ── helpers (copied from tests/test_partitions.py, which this file does not import) ──

CATALOG_TABLES = (
    "counters tables table_versions recipes ops jobs calls workers secrets views leases collected job_graphs"
).split()


def catalog(c, p, sql, params=()):
    """Rows of project `p` in the coordinator's catalog (`FG_CATALOG`, else the project's
    SQLite file). The query's first `?` is the project."""
    params = [f"local.{p.name}", *params]
    url = c.base.get("FG_CATALOG")
    if url is None:
        with sqlite3.connect(c.tmp / "store" / "local" / p.name / "_catalog.sqlite") as conn:
            return conn.execute(sql, params).fetchall()
    for v in params:
        sql = sql.replace("?", "'" + str(v).replace("'", "''") + "'", 1)
    out = subprocess.run(
        ["psql", url, "-At", "-F", "\t", "-c", sql], capture_output=True, text=True, check=True
    )
    return [
        tuple(int(x) if x.lstrip("-").isdigit() else x for x in ln.split("\t"))
        for ln in out.stdout.splitlines()
    ]


def catalog_write(c, p, sql, params=()):
    """Run one writing statement on project `p`'s SQLite catalog while the coordinator is
    stopped (a lost catalog transaction). The statement's first `?` is the project."""
    with sqlite3.connect(c.tmp / "store" / "local" / p.name / "_catalog.sqlite") as conn:
        conn.execute(sql, [f"local.{p.name}", *params])


def leases(c, p, job):
    """The catalog `leases` rows of `job` (spec 5.51), oldest generation first."""
    got = catalog(
        c,
        p,
        "SELECT generation, node, sets, status, started, finished FROM leases "
        "WHERE project = ? AND job = ? ORDER BY generation",
        [job],
    )
    keys = ("generation", "node", "sets", "status", "started", "finished")
    return [dict(zip(keys, r, strict=True)) for r in got]


def node_ids(p, host):
    """Every id `fg.nodes` lists for `host` (a restarted node process has a new id)."""
    return {r["id"] for r in rows(p, "SELECT id FROM fg.nodes WHERE host = ?", [host])}


def committed_rows(p, table):
    """Rows the versions of `table` wrote, from `fg.versions` (catalog-backed: it needs no
    node runtime, so it answers while a node is stopped)."""
    got = rows(p, "SELECT sum(rows) AS n FROM fg.versions WHERE table_name = ?", [table])
    return got[0]["n"] or 0


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


# One module of ops for the tests below. `EC_PATH` becomes the counter's path; the gate and
# stall files live beside it (the test's tmp_path, which every local node sees).
OPS = """
import json, os, pathlib, threading, time
from typing import Iterable, Iterator

EC = EC_PATH
DIR = pathlib.Path(EC).parent


def note(**kv):
    with open(EC, "a") as f:
        f.write(json.dumps({**kv, "host": os.environ.get("FG_HOST_ID"), "pid": os.getpid(),
                            "t": time.time()}) + "\\n")


def wait_gate(name="gate"):
    deadline = time.monotonic() + 300
    while not (DIR / name).exists() and time.monotonic() < deadline:
        time.sleep(0.01)


def double(x: int) -> int:
    note(op="double", x=x)
    return 2 * x


def slowly(x: int, delay: float) -> int:
    note(op="slowly", x=x)
    time.sleep(delay)
    return 2 * x


def paced(x: int, slow: str, delay: float) -> int:
    note(op="paced", x=x)
    if os.environ.get("FG_HOST_ID") == slow:
        time.sleep(delay)
    return 2 * x


def stall_on(x: int) -> int:
    # A host named in the file `stallers` holds the call until the gate opens, then
    # returns a value no other host returns.
    f = DIR / "stallers"
    if f.exists() and os.environ.get("FG_HOST_ID") in f.read_text().split():
        note(op="stalled", x=x)
        wait_gate()
        note(op="late", x=x)
        return -x
    note(op="stall_on", x=x)
    return 2 * x


def hot(x: int) -> int:
    # The row x == 1 holds the first two hosts that call it until the gate opens.
    if x == 1:
        f = DIR / "stalled_hosts"
        seen = f.read_text().split() if f.exists() else []
        me = os.environ.get("FG_HOST_ID")
        if me in seen or len(seen) < 2:
            if me not in seen:
                with open(f, "a") as out:
                    out.write(me + "\\n")
            note(op="stalled", x=x)
            wait_gate()
            note(op="late", x=x)
            return -x
    note(op="hot", x=x)
    return 2 * x


def held(x: int) -> int:
    note(op="held", x=x)
    wait_gate()
    return x


def numbers(n: int, pause: float = 0.0) -> Iterator[dict]:
    for i in range(n):
        if i % 20 == 0:
            time.sleep(pause)
        yield {"id": f"r{i}", "x": i}


def consume(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        note(op="consume", x=r["x"])
        yield {"x": r["x"], "d": r["d"]}


def make(n: int, size: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"r{i:05d}", "i": i, "pad": "p" * size}


def receive(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        note(op="receive", i=r["i"], size=len(r["pad"]))
        yield {"i": r["i"]}


def follow_rows(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        note(op="follow", x=r["x"])
        yield {"x": r["x"]}


class Latest:
    # Follows a stream in a background thread; .value is the newest item so far.
    def __init__(self, stream, first):
        self.value = first
        threading.Thread(target=self._follow, args=(stream,), daemon=True).start()

    def _follow(self, stream):
        for item in stream:
            self.value = item


def train_a(other: Iterable[dict], steps: int) -> Iterator[dict]:
    seen = Latest(other, {"step": 0})
    for s in range(1, steps + 1):
        note(op="train_a", step=s)
        yield {"step": s * 10 + seen.value["step"] % 10}
        time.sleep(0.05)
    return None


def train_b(other: Iterable[dict], steps: int) -> Iterator[dict]:
    seen = Latest(other, {"step": 0})
    for s in range(1, steps + 1):
        note(op="train_b", step=s)
        yield {"step": s * 10 + seen.value["step"] % 10}
        time.sleep(0.05)
    return None


def evens(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] % 2 == 0:
            yield {"x": r["x"]}


def emit(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"v": r["x"]}


def total(rows: Iterable[dict]) -> int:
    return sum(r["y"] for r in rows)


def fit(rows: Iterable[dict]) -> int:
    note(op="fit")
    return sum(r["x"] for r in rows)


def score(x: int, model: int) -> int:
    note(op="score", x=x)
    return x + model


def length(title: str) -> int:
    return len(title)
"""


def ops(module, counter):
    return module(OPS.replace("EC_PATH", repr(counter.path)))


# ── spec 3: links, striping and ordered streams ─────────────────────────────────


def established(machine, peer) -> int:
    """TCP connections between two simulated machines, as `ss` on `machine` lists them."""
    out = machine.run("ss", "-Htn", "state", "established")
    return sum(1 for ln in out.splitlines() if f"{peer.ip}:" in ln)


# plan gap: no hook delays or reorders one frame of an edge stream, so the test cannot force
# the end message to arrive before the batches: it relies on a 150 ms link striping 1 MiB
# batches over many bulk connections, where a small end frame on one connection can
# overtake large frames on the others
@pytest.mark.sim
def test_a_striped_edge_whose_end_arrives_first_loses_no_rows(sim, module, counter):
    """3.12, 3.17-3.19, 7.9: bulk frames of an edge go whole on one connection each (key mod
    k), and the receiver acts on them only in key order (`PipeRecv`). An end frame that
    reaches the consumer node before earlier batches waits for them: no row is lost or
    read out of order."""
    m = ops(module, counter)
    s = sim(2, link=sim.Link(rtt_ms=150))
    p = s.project()
    make, receive = fg.op(m.make), fg.op(m.receive)
    n = 96
    src = p.table("src", make(n=n, size=1 << 20))
    out = p.table("out", receive(src))
    p.worker("producer", ops=[make], hosts="m1")
    p.worker("consumer", ops=[receive], hosts="m2")
    job = p.run(src, out).wait(600)
    assert job.status == "succeeded", job._error
    got = [e for e in counter() if e["op"] == "receive"]
    assert [e["i"] for e in got] == list(range(n)), "every row reached the consumer once, in order"
    assert {e["host"] for e in got} == {"m2"}
    assert all(e["size"] == 1 << 20 for e in got)
    assert rows(p, "SELECT i FROM out ORDER BY _pos") == [{"i": i} for i in range(n)]


# plan gap: the plan gives no counter of the connections or frames of one edge; the test
# counts the TCP connections between the two machines while the edge carries data (19 path
# connections per peer pair, 3.9, so more than 19 means bulk connections, 3.10-3.12)
@pytest.mark.sim
def test_a_bounded_edge_across_nodes_is_striped(sim, module, counter):
    """3.10, 3.12, 7.10: a `Bounded` edge (an unstored producer read by a consumer on another
    node) is a `Pipe<EdgePush>` on the bulk connections like a `Stored` one, striped over k =
    ⌈BW_p × rtt / 3 MiB⌉ connections: at 10 Gbit/s and 150 ms, many."""
    m = ops(module, counter)
    s = sim(2, link=sim.Link(rtt_ms=150))
    p = s.project()
    make, receive = fg.op(m.make), fg.op(m.receive)
    n = 256
    # `make`'s output is named by no table: an unstored producer, its rows on a bounded edge.
    out = p.table("out", receive(make(n=n, size=1 << 20)))
    p.worker("producer", ops=[make], hosts="m1")
    p.worker("consumer", ops=[receive], hosts="m2")
    m1, m2 = s.machines["m1"], s.machines["m2"]
    most, stop = [0], threading.Event()

    def sample():
        while not stop.is_set():
            most[0] = max(most[0], established(m1, m2))
            stop.wait(0.2)

    sampler = threading.Thread(target=sample)
    job = p.run(out)
    sampler.start()
    try:
        assert job.wait(600).status == "succeeded", job._error
    finally:
        stop.set()
        sampler.join()
    assert [e["i"] for e in counter() if e["op"] == "receive"] == list(range(n))
    assert most[0] > 19, f"{most[0]} connections: the edge used no bulk connection beyond the 19 path ones"
    assert rows(p, "SELECT count(*) AS n FROM out")[0]["n"] == n


# plan gap: no hook sends two node-control messages out of order; the test relies on a
# 150 ms link where each notice (an edit's rows inline, ~200 KiB) is cut into chunks over
# the 19 path connections (3.9), so the second notice can arrive first
@pytest.mark.sim
def test_two_edit_notices_sent_reversed_reach_the_follower_in_commit_order(sim, module, counter):
    """6.17, 3.17 (node control: `Committed` of one table in commit order), 3.18-3.19: edits of
    one table commit one at a time in receive order, and their `Committed` notices travel on
    the ordered node-control stream. A follower acts on them in commit order even when the
    later notice's frames arrive first, so it reads every appended row, in `_pos` order."""
    m = ops(module, counter)
    s = sim(1, link=sim.Link(rtt_ms=150))
    p = s.project()
    pad = "p" * 200_000
    t = p.table("events", [{"id": "e0", "x": 0, "pad": pad}])
    follow = fg.op(m.follow_rows)
    out = p.table("seen", follow(t))
    job = p.run(out, follow=True)
    try:
        wait_for(lambda: any(e["op"] == "follow" for e in counter()), 120, "the follower's first row")

        def add(k):
            for i in range(10):
                t.append([{"id": f"e{k}-{i}", "x": 1000 * (k + 1) + i, "pad": pad}])

        adders = [threading.Thread(target=add, args=(k,)) for k in range(2)]
        for a in adders:
            a.start()
        for a in adders:
            a.join()
        wait_for(
            lambda: sum(e["op"] == "follow" for e in counter()) >= 21, 120, "the follower reading every row"
        )
    finally:
        job.cancel()
    job.wait(120)
    seen = [e["x"] for e in counter() if e["op"] == "follow"]
    in_order = [r["x"] for r in rows(p, "SELECT x FROM events ORDER BY _pos")]
    assert seen == in_order, "the follower read the edits in commit (`_pos`) order, none lost"


# ── spec 6: mutual waits and job refs ───────────────────────────────────────────


def test_a_loop_across_two_nodes_and_two_tables_commits_mutually_waiting_parts_in_one_round(
    tmp_path, monkeypatch, module, counter
):
    """6.16: two trainers on two nodes read each other's checkpoints live; each one's yields
    depend on rows of the other's (their `_cursor`s), across two publish streams and two
    tables. Such a set of parts waiting only on each other is taken in one round, so the
    loop commits and ends, and no wait is reported as a planning bug in `fg.errors`."""
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="1000")
    try:
        c.node("a", ["a"])
        c.node("b", ["b"])
        m = ops(module, counter)
        p = c.project(monkeypatch)
        ta, tb = fg.op(m.train_a), fg.op(m.train_b)
        a_ckpts = p.table("a_ckpts")
        b_ckpts = p.table("b_ckpts")
        a = ta(b_ckpts, steps=20)
        b = tb(a_ckpts, steps=20)
        p.table("a_ckpts", a.of(dict))
        p.table("b_ckpts", b.of(dict))
        p.worker("on_a", ops=[ta], hosts="a")
        p.worker("on_b", ops=[tb], hosts="b")
        start = time.monotonic()
        job = p.run(a).wait(180)
        took = time.monotonic() - start
        assert job.status == "succeeded", job._error
        hosts = {e["op"]: e["host"] for e in counter() if e["op"] in ("train_a", "train_b")}
        assert hosts == {"train_a": "a", "train_b": "b"}, hosts
        assert rows(p, "SELECT count(*) AS n FROM a_ckpts")[0]["n"] == 20
        assert rows(p, "SELECT count(*) AS n FROM b_ckpts")[0]["n"] == 20
        assert rows(p, "SELECT op, message FROM fg.errors WHERE job = ?", [job.id]) == []
        # Each trainer's last yield read the other's table: its cursor names it.
        [last_a] = rows(p, "SELECT _cursor FROM a_ckpts ORDER BY _pos DESC LIMIT 1")
        assert "b_ckpts" in {e["table"] for e in last_a["_cursor"]}, last_a
        # A held set would wait 3 × commit_interval per round; 20 steps take 1 s of work.
        assert took < 60, took
    finally:
        c.close()


def test_job_ref_resolves_each_table_to_the_jobs_last_version_there(p, module, counter):
    """6.19: `FOR VERSION AS OF '<job>'` names, per table the job wrote, its last version there
    (`fg.versions` row of that job), and per table it only read, its input version from
    `jobs.inputs`; later commits of either table do not move it."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i:02d}", "x": i, "text": f"a{i} b{i}"} for i in range(50)])
    other = p.table("other", [{"id": f"r{i:02d}", "y": -i} for i in range(50)])
    double = fg.op(m.double)
    t["d"] = double(t.x)
    words = p.table("words", fg.op(m.emit)(t))
    joined = p.view("joined", "SELECT n._id, n.x, o.y FROM nums n JOIN other o ON n._id = o._id")
    job = p.run(t.d, words, joined).wait(120)
    assert job.status == "succeeded", job._error
    t.append([{"id": f"r{i:02d}", "x": i, "text": f"a{i} b{i}"} for i in range(50, 60)])
    other.append([{"id": f"r{i:02d}", "y": -i} for i in range(50, 60)])
    later = p.run(t.d, words, joined).wait(120)
    assert later.status == "succeeded", later._error
    ref = f"FOR VERSION AS OF '{job.id}'"
    for table in ("nums", "words", "joined"):
        [last] = rows(
            p, "SELECT max(version) AS v FROM fg.versions WHERE table_name = ? AND job = ?", [table, job.id]
        )
        assert last["v"] is not None and last["v"] < table_version(p, table), (table, last)
    assert rows(p, f"SELECT count(*) AS n, count(d) AS c FROM nums {ref}") == [{"n": 50, "c": 50}]
    assert rows(p, f"SELECT count(*) AS n FROM nums {ref} WHERE d = 2 * x")[0]["n"] == 50
    assert rows(p, f"SELECT count(*) AS n FROM words {ref}")[0]["n"] == 50
    assert rows(p, f"SELECT count(*) AS n FROM joined {ref}")[0]["n"] == 50
    # `other` was only read: its input version.
    assert rows(p, f"SELECT count(*) AS n FROM other {ref}")[0]["n"] == 50
    [inputs] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])
    assert "other" in {e.get("table") for e in inputs["inputs"]}, inputs
    # The heads moved on.
    assert rows(p, "SELECT count(*) AS n FROM words")[0]["n"] == 60
    assert rows(p, "SELECT count(*) AS n FROM other")[0]["n"] == 60


def test_job_ref_after_a_lost_catalog_row_names_the_rebuilt_version(tmp_path, monkeypatch, module, counter):
    """6.33, 6.19: a lost catalog transaction (the job's `table_versions` rows and its
    `jobs.outputs`) is rebuilt from Lance at restart, every version naming its job in
    `fg.jobs`: the job ref names the same version as before the loss."""
    c = Cluster(tmp_path)
    try:
        c.node("a")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(100)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d).wait(120)
        assert job.status == "succeeded", job._error
        t.append([{"id": "late", "x": 1000}])
        query = f"SELECT _id, d FROM nums FOR VERSION AS OF '{job.id}' ORDER BY _id"
        before = rows(p, query)
        assert len(before) == 100
        versions = "SELECT table_name, version FROM fg.versions WHERE job = ? ORDER BY table_name, version"
        named = rows(p, versions, [job.id])
        assert ("nums" in {r["table_name"] for r in named}), named
        c.kill_server()
        # An unsynced transaction lost in a crash (5.54) loses the tail: every row from the
        # job's first one on, the later append's included.
        catalog_write(
            c,
            p,
            "DELETE FROM table_versions WHERE project = ? AND seq >= "
            "(SELECT min(seq) FROM table_versions WHERE project = ? AND jobs LIKE ?)",
            [f"local.{p.name}", f"%{job.id}%"],
        )
        catalog_write(c, p, "UPDATE jobs SET outputs = NULL WHERE project = ? AND id = ?", [job.id])
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert rows(p2, versions, [job.id]) == named, "the rebuilt rows name the same versions"
        assert rows(p2, query) == before
        assert rows(p2, "SELECT count(*) AS n FROM nums")[0]["n"] == 101
    finally:
        c.close()


# ── spec 6.26-6.34: leases, re-lease, rebalance, hand-off ──────────────────────


def test_a_node_process_restart_re_leases_its_job_and_loses_no_row(tmp_path, monkeypatch, module, counter):
    """6.26 (node process restarted), 6.27, 3.20: a restarted node has a new `process_start`;
    nothing of it is adopted, every generation of the job is fenced and the job is leased
    again from committed state: every row commits once, with its value."""
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="200")
    try:
        node_dir = str(tmp_path / "node-a")
        first = c.node("a", FG_NODE_DIR=node_dir)
        c.node("b")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        t["d"] = fg.op(m.slowly)(t.x, delay=0.01)
        old_a = node_ids(p, "a")
        job = p.run(t.d)
        wait_for(lambda: sum(e["host"] == "a" for e in counter()) > 100, 90, "node a to compute rows")
        first.kill()
        c.node("a", FG_NODE_DIR=node_dir)
        assert job.wait(180).status == "succeeded", job._error
        assert node_ids(p, "a") - old_a, "the restarted process joined under a new id"
        got = leases(c, p, job.id)
        old = [r for r in got if r["node"] in old_a]
        assert old and all(r["status"] == "moved" for r in old), got
        first_gen = min(r["generation"] for r in got)
        assert any(r["generation"] > first_gen and r["node"] not in old_a for r in got), (
            "the job was leased again under new generations"
        )
        got = rows(p, "SELECT _id, x, d FROM nums")
        assert len(got) == 600 and len({r["_id"] for r in got}) == 600
        assert all(r["d"] == 2 * r["x"] for r in got)
    finally:
        c.close()


def test_a_consumer_moved_by_node_loss_gets_every_uncommitted_row(tmp_path, monkeypatch, module, counter):
    """6.27 step 4, interfaces "Re-lease" 3-4: edge streams are per generation, so the
    consumer re-leased on another node reads its producers' new streams from the start of
    what is uncommitted; committed yields of the old one are replaced. It gets every row
    once, in table order."""
    # Commits come seconds apart: most rows the consumer read are uncommitted when it moves.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="2000", FG_REJOIN_GRACE_MS="2000")
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        home = c.node("t1", ["trainer"])
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(1500)])
        double, consume = fg.op(m.slowly), fg.op(m.consume)
        t["d"] = double(t.x, delay=0.005)
        out = p.table("out", consume(t))
        p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
        p.worker("trainer", ops=[consume], hosts="trainer")
        job = p.run(t.d, out)
        wait_for(lambda: sum(e["op"] == "consume" for e in counter()) > 200, 120, "rows at the consumer")
        home.kill()
        c.node("t2", ["trainer"])
        assert job.wait(300).status == "succeeded", job._error
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 1500
        moved = [e["x"] for e in counter() if e["op"] == "consume" and e["host"] == "t2"]
        # Without resume= the consumer restarts (6.46): it reads every row again, in order,
        # and its new yields replace the old lease's committed ones.
        assert moved == list(range(1500)), moved[:20]
    finally:
        c.close()


def test_a_stalled_lease_moves_to_an_idle_node_and_its_old_commits_are_refused(
    tmp_path, monkeypatch, module, counter
):
    """6.34, 6.27, 6.5: a lease with no progress for `FG_HANDOFF_MS` while a node of its stage
    set is idle is handed off: re-leased with its range on the idle node, its catalog row
    `moved`. The old holder still runs (it sends `Progress`) and computes its rows late; its
    publishes are of a fenced generation and refused."""
    c = Cluster(tmp_path, FG_HANDOFF_MS="2000")
    try:
        c.node("a")
        c.node("b")
        (tmp_path / "stallers").write_text("b")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(400)])
        t["d"] = fg.op(m.stall_on)(t.x)
        job = p.run(t.d).wait(180)
        assert job.status == "succeeded", job._error
        b_ids = node_ids(p, "b")
        got = leases(c, p, job.id)
        assert any(r["node"] in b_ids and r["status"] == "moved" for r in got), got

        def committed():
            got = rows(p, "SELECT _id, x, d FROM nums")
            assert len(got) == 400 and len({r["_id"] for r in got}) == 400
            assert all(r["d"] == 2 * r["x"] for r in got), [r for r in got if r["d"] != 2 * r["x"]][:5]

        committed()
        # b's calls end now and give values no other host gives; its lease is gone.
        (tmp_path / "gate").touch()
        wait_for(lambda: any(e["op"] == "late" for e in counter()), 60, "node b's late results")
        # plan gap: the plan names no node log line or counter for a refused publish, so the
        # test cannot wait for b's refusal; it lets a later job's commits go by first
        u = p.table("after", [{"id": "0", "x": 1}])
        u["d"] = fg.op(m.double)(u.x)
        assert p.run(u.d).wait(120).status == "succeeded"
        committed()
    finally:
        (tmp_path / "gate").touch()
        c.close()


# plan gap: the plan gives no hook to hold a lease without progress on one range only; the
# test holds the table's only row on the first two hosts that call it, and
# relies on a lease with no row to end at once with `lease_done` (the idle nodes)
def test_a_range_handed_off_twice_waits_twice_as_long(tmp_path, monkeypatch, module, counter):
    """6.34: the stall time of a range is `FG_HANDOFF_MS` × 2^h, h = hand-offs of that (job,
    stage set, lo, hi). The second holder of a handed-off range is stalled only after twice
    the time the first was."""
    handoff = 2.0
    c = Cluster(tmp_path, FG_HANDOFF_MS=str(int(handoff * 1000)))
    try:
        for h in ("a", "b", "c"):
            c.node(h)
        m = ops(module, counter)
        p = c.project(monkeypatch)
        # One row: no holder has 2 unread units, so no `Shrink` changes the range (6.31).
        t = p.table("nums", [{"id": "r0", "x": 1}])
        t["d"] = fg.op(m.hot)(t.x)
        job = p.run(t.d).wait(300)
        assert job.status == "succeeded", job._error
        assert rows(p, "SELECT d FROM nums") == [{"d": 2}]
        stalled = [e["host"] for e in counter() if e["op"] == "stalled"]
        assert len(set(stalled)) == 2, stalled
        [done] = [e["host"] for e in counter() if e["op"] == "hot"]
        assert done not in stalled
        moved = [r for r in leases(c, p, job.id) if r["status"] == "moved"]
        assert len(moved) == 2, moved
        first, second = moved
        assert first["sets"] == second["sets"], "the same range was handed off twice"
        held = [r["finished"] - r["started"] for r in (first, second)]
        assert 1.5 <= held[1] / held[0] <= 3.0, held
    finally:
        (tmp_path / "gate").touch()
        c.close()


# plan gap: no hook makes the holder's `lease_done` publish follow its `shrunk` publish at
# once; the holder here keeps few rows after it gives half, so its `lease_done` comes soon
# after, and the test checks the outcome 6.31 step 4 promises for any timing
def test_a_holders_lease_done_right_after_its_shrunk_leaves_the_given_units_to_the_idle_node(
    tmp_path, monkeypatch, module, counter
):
    """6.31 steps 3-5, 3.17 (publishes): `shrunk` rides the holder lease's own ordered publish
    stream, so the coordinator applies it (a `Lease` of the given units to the idle node)
    before it counts that lease's later `lease_done`. The given units run on the idle node,
    each row once; nothing is fenced and no lease is `moved`."""
    c = Cluster(tmp_path, FG_HANDOFF_MS="60000")
    try:
        c.node("fast")
        c.node("holder")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(300)])
        t["d"] = fg.op(m.paced)(t.x, slow="holder", delay=0.02)
        job = p.run(t.d).wait(180)
        assert job.status == "succeeded", job._error
        computed = [e for e in counter() if e["op"] == "paced"]
        assert sorted(e["x"] for e in computed) == list(range(300)), "each row computed once"
        got = leases(c, p, job.id)
        assert {r["status"] for r in got} == {"done"}, got
        fast = node_ids(p, "fast")
        assert sum(r["node"] in fast for r in got) >= 2, ("the idle node got the given units", got)
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 300
    finally:
        c.close()


def test_a_shrink_never_gives_rows_the_holder_already_handed_to_its_stages(
    tmp_path, monkeypatch, module, counter
):
    """6.31 (give only unread units), 7.5-7.6: a holder's reader stops before the given units
    under the lock that hands rows on, so a row handed to its stages runs there and only
    there. Rebalances happen (the fast nodes take several leases), and no row is ever
    computed by two hosts."""
    c = Cluster(tmp_path, FG_HANDOFF_MS="60000")
    try:
        for h in ("fast1", "fast2", "slow"):
            c.node(h)
        m = ops(module, counter)
        p = c.project(monkeypatch)
        # One literal table: one fragment, row mode (6.30).
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(900)])
        t["d"] = fg.op(m.paced)(t.x, slow="slow", delay=0.03)
        job = p.run(t.d).wait(300)
        assert job.status == "succeeded", job._error
        hosts = {}
        for e in counter():
            if e["op"] == "paced":
                hosts.setdefault(e["x"], []).append(e["host"])
        assert sorted(hosts) == list(range(900))
        twice = {x: h for x, h in hosts.items() if len(h) > 1}
        assert not twice, ("rows computed more than once", dict(list(twice.items())[:5]))
        got = leases(c, p, job.id)
        fast = node_ids(p, "fast1") | node_ids(p, "fast2")
        assert sum(r["node"] in fast for r in got) > 2, ("no rebalance happened", got)
        assert not [r for r in got if r["status"] == "moved"], got
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 900
    finally:
        c.close()


# ── spec 6.25: cancel ──────────────────────────────────────────────────────────


# plan gap: when a node's base file closes is rule 5.8, and the plan gives no hook to keep a
# producer's Append unpublished; node "two" here runs with a 10-minute commit interval and is
# stopped while its source still yields, so its Append is expected to be still pending
def test_cancel_with_a_silent_node_ends_after_the_deadline_and_drops_parts_waiting_on_it(
    tmp_path, monkeypatch, module, counter
):
    """6.25.5-7, 6.27 steps 1-2 (open-fixes §1): node "two" never answers `Cancel` and never
    publishes its source's Append; node "one" computed cells on those rows, whose op file
    waits on that Append. 30 s after `Cancel` the silent lease is fenced, the waiting parts
    are dropped, and the job ends `cancelled` within 30 s plus two cycles; no row of node
    "two" is committed."""
    # Node loss would take 10 minutes: the cancel deadline decides.
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="600000")
    try:
        c.node("one", ["one"])
        two = c.node("two", ["two"], FG_COMMIT_INTERVAL_MS="600000")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        source, double = fg.op(m.numbers), fg.op(m.double)
        src = p.table("src", source(n=1_000_000, pause=0.01))
        src["d"] = double(src.x)
        p.worker("producer", ops=[source], hosts="two")
        p.worker("cells", ops=[double], hosts="one")
        job = p.run(src, src.d)
        wait_for(lambda: sum(e["op"] == "double" for e in counter()) > 100, 120, "node one computing cells")
        os.killpg(two.p.pid, signal.SIGSTOP)
        try:
            start = time.monotonic()
            job.cancel()
            assert job.wait(120).status == "cancelled", job._error
            took = time.monotonic() - start
            assert 25 < took < 45, f"ended {took:.1f} s after cancel: the 30 s deadline plus two cycles"
            assert committed_rows(p, "src") == 0, "no row of the silent node was committed"
            two_ids = node_ids(p, "two")
            got = leases(c, p, job.id)
            assert [r["status"] for r in got if r["node"] in two_ids] == ["cancelled"], got
        finally:
            os.killpg(two.p.pid, signal.SIGCONT)
        # Its late last publish is of a fenced generation of an ended job: refused (6.5).
        u = p.table("after", [{"id": "0", "x": 1}])
        u["d"] = fg.op(m.double)(u.x)
        assert p.run(u.d).wait(120).status == "succeeded"
        assert committed_rows(p, "src") == 0
    finally:
        c.close()


def test_a_node_lost_during_cancel_does_not_re_lease_the_job(tmp_path, monkeypatch, module, counter):
    """6.25.2, 6.25.6: a node lost after `cancel` is fenced and drained, never re-leased: the
    job ends `cancelled` with one lease per node, none moved, and no row runs again on the
    remaining or a returning node."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        c.node("a")
        b = c.node("b")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(2000)])
        t["d"] = fg.op(m.slowly)(t.x, delay=0.05)
        job = p.run(t.d)
        wait_for(
            lambda: {e["host"] for e in counter()} == {"a", "b"}, 90, "both nodes computing rows"
        )
        # b cannot answer `Cancel`: stopped, then killed before its last publish.
        os.killpg(b.p.pid, signal.SIGSTOP)
        job.cancel()
        b.kill()
        assert job.wait(60).status == "cancelled", job._error
        seen = sum(e["op"] == "slowly" for e in counter())
        got = leases(c, p, job.id)
        assert len(got) == 2, ("one lease per node, none added by a re-lease", got)
        assert {r["status"] for r in got} <= {"done", "cancelled"}, got
        c.node("b2")
        u = p.table("after", [{"id": "0", "x": 1}])
        u["d"] = fg.op(m.double)(u.x)
        assert p.run(u.d).wait(120).status == "succeeded"
        assert sum(e["op"] == "slowly" for e in counter()) == seen, "the cancelled job ran again"
        assert p.job(job.id).status == "cancelled"
    finally:
        c.close()


def test_a_node_evicted_by_watch_leases_recovers_on_reconnect_without_eviction_loop(
    tmp_path, monkeypatch, module, counter
):
    """A node process evicted by `node_lost` while holding a lease that later resumes and
    reconnects to the same coordinator gets a fresh control pipe so its `PipeRecv` resets
    and accepts/acks new pushes instead of dropping `key=1..` in an eviction loop."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        a = c.node("a")
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("before", [{"id": f"r{i}", "x": i} for i in range(40)])
        t["d"] = fg.op(m.slowly)(t.x, delay=0.05)
        job = p.run(t.d)
        wait_for(lambda: any(e["op"] == "slowly" for e in counter()), 60, "node a computing")
        os.killpg(a.p.pid, signal.SIGSTOP)
        try:
            wait_for(
                lambda: not any(
                    r["alive"] for r in rows(p, "SELECT alive FROM fg.nodes WHERE host = 'a'")
                ),
                30,
                "watch_leases evicting paused node",
            )
        finally:
            os.killpg(a.p.pid, signal.SIGCONT)
        assert job.wait(60).status == "succeeded", job._error
        assert rows(p, "SELECT count(*) AS n FROM before WHERE d = 2 * x")[0]["n"] == 40
        u = p.table("after", [{"id": "0", "x": 2}, {"id": "1", "x": 3}])
        u["d"] = fg.op(m.double)(u.x)
        assert p.run(u.d).wait(30).status == "succeeded"
        assert rows(p, "SELECT x, d FROM after ORDER BY x") == [
            {"x": 2, "d": 4},
            {"x": 3, "d": 6},
        ]
    finally:
        c.close()


# ── spec 6.38: external views ──────────────────────────────────────────────────


def _current_parquet_snapshot(p, d):
    """The snapshot a refused unpinned read names (kept from tests/test_sql.py)."""
    with pytest.raises(Exception, match="current snapshot is") as e:
        p.sql(f'SELECT * FROM parquet."{d}" FOR VERSION AS OF 1').to_arrow()
    return int(str(e.value).rsplit("current snapshot is ", 1)[1].split()[0].strip(".,)\"'"))


def test_rerun_of_a_pinned_external_view_makes_no_external_request(tmp_path, monkeypatch, s3_store):
    """6.38 (open-fixes §2): a pinned external table is in `Inputs.versions` and the view's key;
    its rerun is a hit decided from the catalog, with no request to the external location."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist([{"k": "a", "v": 1}, {"k": "b", "v": 2}]), buf)
    s3_store.create_bucket(Bucket="warehouse")
    s3_store.put_object(Bucket="warehouse", Key="events/part-0.parquet", Body=buf.getvalue())
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    try:
        monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
        monkeypatch.setenv("AWS_ENDPOINT", proxy.url)
        p = fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))
        location = "s3://warehouse/events/"
        snap = _current_parquet_snapshot(p, location)
        v = p.view("ev", f'SELECT k AS _id, v FROM parquet."{location}" FOR VERSION AS OF {snap}')
        job = p.run(v).wait(120)
        assert job.status == "succeeded", job._error
        assert rows(p, "SELECT _id, v FROM ev ORDER BY _id") == [{"_id": "a", "v": 1}, {"_id": "b", "v": 2}]

        def external(since):
            return [(m, path) for m, path, _, _ in proxy.requests[since:] if path.startswith("/warehouse")]

        assert external(0), "the first run read the external table through the proxy"
        since = len(proxy.requests)
        again = p.run(v).wait(120)
        assert again.status == "succeeded", again._error
        assert external(since) == []
        assert rows(p, "SELECT count(*) AS n FROM ev")[0]["n"] == 2
    finally:
        proxy.close()


# ── spec §9 coordinator tests (open-fixes §3-§4) ───────────────────────────────


# plan gap: no hook makes a node stop reading its node-control stream while it still sends
# `Progress` (open-fixes 4d.b rule 3); SIGSTOP stops both, so the loss is detected by the
# missing frames as well as by the unacked pushes
def test_a_node_that_stops_reading_holds_no_edit_and_is_declared_lost(tmp_path, monkeypatch, module, counter):
    """Open-fixes 4d.b, 6.26 (node lost (ii)), 3 `NodeControl`: a commit never waits for a
    notice; notices queue on the node's node-control pipe (window capped at 64 MiB). A node
    holding a lease that acks nothing for `DEAD_PEER` + `FG_REJOIN_GRACE_MS` is lost."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="2000")
    try:
        c.node("a")
        reader = c.node("b", ["reader"])
        m = ops(module, counter)
        p = c.project(monkeypatch)
        t = p.table("events", [{"id": "e0", "x": 0}])
        double = fg.op(m.double)
        t["d"] = double(t.x)
        p.worker("reader", ops=[double], hosts="reader")
        job = p.run(t.d, follow=True)
        wait_for(lambda: rows(p, "SELECT d FROM events WHERE _id = 'e0'") == [{"d": 0}], 60, "the first cell")
        os.killpg(reader.p.pid, signal.SIGSTOP)
        try:
            for i in range(1, 41):
                start = time.monotonic()
                t.append([{"id": f"e{i}", "x": i}])
                took = time.monotonic() - start
                assert took < 2, f"append {i} took {took:.1f} s: it waited on the stopped node"
            # Only catalog-backed system tables are read while b is stopped: a data query
            # could be served by b's runtime.
            # DEAD_PEER 10 s + FG_REJOIN_GRACE_MS 2 s, plus slack.
            wait_for(
                lambda: not any(r["alive"] for r in rows(p, "SELECT alive FROM fg.nodes WHERE host = 'b'")),
                40,
                "node b declared lost",
            )
        finally:
            os.killpg(reader.p.pid, signal.SIGCONT)
        assert rows(p, "SELECT count(*) AS n FROM events")[0]["n"] == 41
        job.cancel()
        job.wait(60)
    finally:
        c.close()


def fake_gpus(tmp_path, n, mib=24576) -> str:
    """A `nvidia-smi` on PATH reporting `n` GPUs of `mib` MiB, all free: the node reports
    each GPU from its query (signatures-runtime `Resources.gpus`). Returns the PATH."""
    d = tmp_path / "fakebin"
    d.mkdir(exist_ok=True)
    full = "\n".join(f"{i}, {mib}, {mib}" for i in range(n))
    totals = "\n".join(str(mib) for _ in range(n))
    smi = d / "nvidia-smi"
    smi.write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        f"*index*) cat <<'EOF'\n{full}\nEOF\n;;\n"
        f"*) cat <<'EOF'\n{totals}\nEOF\n;;\n"
        "esac\n"
    )
    smi.chmod(0o755)
    return f"{d}{os.pathsep}{os.environ['PATH']}"


GPU_OPS = """
import json, os, pathlib, time

EC = EC_PATH
DIR = pathlib.Path(EC).parent


def on_gpu(x: int, name: str) -> str:
    devices = os.environ.get("CUDA_VISIBLE_DEVICES", "")
    with open(EC, "a") as f:
        f.write(json.dumps({"op": name, "devices": devices, "pid": os.getpid()}) + "\\n")
    deadline = time.monotonic() + 300
    while not (DIR / f"gate-{name}").exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    return devices
"""


# plan gap: open-fixes 4f-E rule 2 gives the queued job the reason "gpu: needs <f> of a
# device, every GPU of the fleet is held", but `fg.jobs` has no reason column (the frozen
# system-table list) and `Job` no reason attribute: the test asserts the job stays queued
def test_three_point_six_gpu_workers_on_two_gpus_place_two_and_queue_one(tmp_path, monkeypatch, module, counter):
    """6.39, open-fixes 4f-E rules 2-4: GPUs are packed per device. Three jobs each with one
    `gpu=0.6` worker on a node with two GPUs: two run on devices 0 and 1, the third waits in
    the queue (planning never refuses it), and runs once a device is released."""
    c = Cluster(tmp_path)
    try:
        c.node("gpu-1", PATH=fake_gpus(tmp_path, 2))
        m = module(GPU_OPS.replace("EC_PATH", repr(counter.path)))
        p = c.project(monkeypatch)
        jobs = []
        for k in range(3):
            t = p.table(f"t{k}", [{"id": "0", "x": k}])
            op = fg.op(m.on_gpu, name=f"g{k}")
            t["dev"] = op(t.x, name=f"g{k}")
            p.worker(f"w{k}", ops=[op], gpu=0.6)
            jobs.append(p.run(t.dev))
        wait_for(lambda: {e["op"] for e in counter()} >= {"g0", "g1"}, 120, "two jobs on the GPUs")
        placed = {e["op"]: e["devices"] for e in counter()}
        assert sorted(placed.values()) == ["0", "1"], placed
        assert "g2" not in placed
        assert p.job(jobs[2].id).status == "queued"
        (tmp_path / "gate-g0").touch()
        assert jobs[0].wait(120).status == "succeeded", jobs[0]._error
        wait_for(lambda: any(e["op"] == "g2" for e in counter()), 120, "the third job on the freed device")
        placed = {e["op"]: e["devices"] for e in counter()}
        assert placed["g2"] == placed["g0"], placed
        for k in (1, 2):
            (tmp_path / f"gate-g{k}").touch()
            assert jobs[k].wait(120).status == "succeeded", jobs[k]._error
    finally:
        for k in range(3):
            (tmp_path / f"gate-g{k}").touch()
        c.close()


@pytest.mark.in_process
def test_switching_params_back_commits_the_earlier_rows_without_a_query(p):
    """6.41 (open-fixes FRI 25): a stored view switched back to parameters whose run's version
    is still kept is a hit: the coordinator restores that version (`Maintenance::Restore`, one
    Overwrite naming its files) and runs no query."""
    p.table("nums", [{"id": f"r{i:03d}", "x": i} for i in range(100)])

    def big(k):
        return p.view("big", "SELECT _id, x FROM nums WHERE x >= :k", params={"k": k})

    assert p.run(big(10)).wait(120).status == "succeeded"
    first = rows(p, "SELECT _id, x FROM big ORDER BY _id")
    assert len(first) == 90
    assert p.run(big(50)).wait(120).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM big")[0]["n"] == 50
    switched = table_version(p, "big")
    v = big(10)
    before = p._runtime._sql_queries()
    job = p.run(v).wait(120)
    queries = p._runtime._sql_queries() - before
    assert job.status == "succeeded", job._error
    assert queries == 0, f"{queries} SQL queries for a switch back"
    assert table_version(p, "big") > switched, "a new version holds the earlier rows"
    assert rows(p, "SELECT _id, x FROM big ORDER BY _id") == first


def test_a_new_call_without_resume_replaces_the_previous_jobs_yields_in_one_version(p, module, counter):
    """6.42 (open-fixes US008): a new call of the same call site without `resume=` replaces the
    previous job's committed yields; its first part carries the `PosRange` delete of the old
    call's yields, so no version of the table is empty between them or holds both."""
    import lance

    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
    emit = fg.op(m.emit)
    out = p.table("out", emit(t))
    assert p.run(out).wait(120).status == "succeeded"
    [old] = rows(p, "SELECT DISTINCT _call FROM out")
    t.append([{"id": f"r{i}", "x": i} for i in range(10, 15)])
    job = p.run(out).wait(120)
    assert job.status == "succeeded", job._error
    [new] = rows(p, "SELECT DISTINCT _call FROM out")
    assert new["_call"] != old["_call"]
    assert rows(p, "SELECT count(*) AS n FROM out")[0]["n"] == 15
    ds = lance.dataset(f"{p._runtime.store_uri}/tables/out.lance")
    seen_old = False
    for v in ds.versions():
        calls = ds.checkout_version(v["version"]).to_table(columns=["_call"]).column("_call").to_pylist()
        has_old, has_new = old["_call"] in calls, new["_call"] in calls
        assert not (has_old and has_new), f"version {v['version']} holds both calls' yields"
        if has_old:
            seen_old = True
        elif seen_old:
            assert has_new, f"version {v['version']} dropped the old yields without the new ones"


def test_a_rerun_after_an_append_counts_covered_rows_as_cached(p, module, counter):
    """6.41 (open-fixes UD002): at job end one `CallRecord` per op whose covered fragments were
    skipped (`Succeeded`, `rows_in` 0, `rows_cached` = the skipped rows): `fg.calls` counts the
    rows the rerun did not compute as cached."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(20)])
    t["d"] = fg.op(m.double)(t.x)
    assert p.run(t.d).wait(120).status == "succeeded"
    t.append([{"id": f"r{i}", "x": i} for i in range(20, 25)])
    job = p.run(t.d).wait(120)
    assert job.status == "succeeded", job._error
    got = progress(job)["double"]
    assert got["done"] == 5 and got["cached"] == 20, got
    calls = rows(
        p, "SELECT status, rows_in, rows_cached FROM fg.calls WHERE job = ? AND op = 'double'", [job.id]
    )
    assert sum(r["rows_cached"] or 0 for r in calls) == 20, calls
    assert sum(r["rows_in"] or 0 for r in calls) == 5, calls
    assert {"status": "succeeded", "rows_in": 0, "rows_cached": 20} in calls, calls


@pytest.mark.parametrize("order", ["graph", "reversed"])
def test_ultradata_steps_run_on_a_fresh_store_in_any_order(p, module, counter, order):
    """Open-fixes 4h F3: a view's SQL is checked at planning against the schemas the job will
    produce (computed columns and views of the same job included), so on a fresh store a
    run lists its steps in any order and runs them in graph order."""
    m = ops(module, counter)

    def define(step):
        if step == "videos":
            videos = p.table("videos", [{"id": f"v{i}", "vid": f"k{i}", "title": "t" * i} for i in range(5)])
            videos["n"] = fg.op(m.length)(videos.title)
            return videos
        if step == "notes":
            return p.table("notes", [{"id": f"k{i}", "note": f"note {i}"} for i in range(5)])
        if step == "yt":
            return p.view("yt_videos", "SELECT _id, vid AS id, n FROM videos")
        return p.view(
            "ctx", "SELECT v._id, v.id, v.n, c.note FROM yt_videos v JOIN notes c ON v.id = c._id"
        )

    steps = ["videos", "notes", "yt", "ctx"]
    if order == "reversed":
        steps.reverse()
    made = {s: define(s) for s in steps}
    targets = [made["videos"].n, made["yt"], made["ctx"]]
    if order == "reversed":
        targets.reverse()
    job = p.run(*targets).wait(120)
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT _id, id, n, note FROM ctx ORDER BY _id")
    assert got == [{"_id": f"v{i}", "id": f"k{i}", "n": i, "note": f"note {i}"} for i in range(5)]


def test_an_append_then_view_and_n_to_1_never_read_a_null_cell(p, module, counter):
    """Open-fixes 4h exp1, `PlanError::Stale` ("has rows no job computed"): after an append, a
    run of a view and an N→1 over it either refuses at planning or computes the new row's
    cell; the total is never taken over a NULL cell."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
    t["y"] = fg.op(m.double)(t.x)
    assert p.run(t.y).wait(120).status == "succeeded"
    t.append([{"id": "r10", "x": 10}])
    v = p.view("v", "SELECT _id, y FROM nums")
    tot = fg.op(m.total)(v)
    try:
        job = p.run(v, tot).wait(120)
    except Exception as e:
        assert "no job computed" in str(e), e
        return
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT count(*) AS n FROM v WHERE y IS NULL")[0]["n"] == 0
    assert p.get(tot) == sum(2 * i for i in range(11))


def test_running_a_yields_table_runs_its_call(p, module, counter):
    """6.43, open-fixes 4g (run rule 1): a yields table of `run.of` as a target lists its
    producing call, so running it runs the call."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
    run = fg.op(m.evens)(t)
    out = p.table("out", run.of(dict))
    job = p.run(out).wait(120)
    assert job.status == "succeeded", job._error
    assert sorted(r["x"] for r in rows(p, "SELECT x FROM out")) == [0, 2, 4, 6, 8]
    assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE job = ? AND op = 'evens'", [job.id])[0]["n"] >= 1


def test_a_cached_reader_of_an_unstored_trainer_runs_nothing(p, module, counter):
    """Open-fixes 4g: an unstored producer is keyed by its inputs; a hit on every stored
    output of its reader plans no work, so the unstored trainer does not run again."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
    model = fg.op(m.fit)(t)
    other = p.table("other", [{"id": f"r{i}", "x": i} for i in range(10)])
    other["s"] = fg.op(m.score)(other.x, model=model)
    assert p.run(other.s).wait(120).status == "succeeded"
    assert sum(e["op"] == "fit" for e in counter()) == 1
    assert rows(p, "SELECT count(*) AS n FROM other WHERE s = x + 45")[0]["n"] == 10
    job = p.run(other.s).wait(120)
    assert job.status == "succeeded", job._error
    assert sum(e["op"] == "fit" for e in counter()) == 1, "the unstored trainer ran again"
    assert progress(job)["score"]["done"] == 0


# plan gap: spec 5.51 stores a value input as {"value": <call>, "blob": <hash>} in catalog
# `jobs.inputs`, and `__init__.pyi` lists `fg.jobs.inputs` entries as {node, table/value,
# version}; the plan does not say which field of the `fg.jobs` entry carries the blob hash
def test_a_value_read_by_an_unlisted_call_is_in_job_inputs(p, module, counter):
    """6.43, 5.51 (open-fixes 4g): `jobs.inputs` records every `LeaseSpec.values` entry, so a
    committed Value of an unlisted call that the job reads is in `fg.jobs.inputs`, naming
    the call."""
    m = ops(module, counter)
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
    model = fg.op(m.fit)(t)
    first = p.run(model).wait(120)
    assert first.status == "succeeded", first._error
    [call] = rows(p, "SELECT id FROM fg.calls WHERE job = ? AND op = 'fit'", [first.id])
    other = p.table("other", [{"id": f"o{i}", "x": i} for i in range(3)])
    other["s"] = fg.op(m.score)(other.x, model=model)
    job = p.run(other.s).wait(120)
    assert job.status == "succeeded", job._error
    assert sorted(r["s"] for r in rows(p, "SELECT s FROM other")) == [45, 46, 47]
    assert sum(e["op"] == "fit" for e in counter()) == 1, "the committed value was read, not computed"
    [j] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])
    assert any(e.get("value") == call["id"] for e in j["inputs"]), j["inputs"]
