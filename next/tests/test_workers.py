"""Workers on a local cluster: `fg server` and `fg node` processes on this machine, Python
worker processes speaking FGP, transports, placement, restarts and failures."""

import importlib.metadata
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import time
import uuid

import pytest

import fieldgraph as fg
from conftest import FG, Cluster, Proc, StoreProxy, free_port, progress, rows, stored_blobs, wait_for


@pytest.fixture
def cluster(tmp_path):
    c = Cluster(tmp_path)
    yield c
    c.close()


@pytest.fixture
def postgres(tmp_path):
    """A throwaway Postgres server, a child of this process; its URL."""
    data = tmp_path / "pg"
    subprocess.run(["initdb", "-D", str(data), "--auth=trust", "-U", "fg"], check=True, capture_output=True)
    port = free_port()
    server = Proc(
        ["postgres", "-D", str(data), "-k", str(tmp_path), "-p", str(port), "-h", "127.0.0.1"], os.environ
    )
    wait_for(lambda: _accepts(port), 30, "postgres to accept connections")
    yield f"postgres://fg@127.0.0.1:{port}/postgres"
    server.kill()


def _accepts(port: int) -> bool:
    import socket

    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


def counted_ops(module, ec_path, extra=""):
    return module(
        f"""
        import json, os, socket
        from typing import Iterator

        EC = {ec_path!r}

        def note(what, x):
            with open(EC, "a") as f:
                f.write(json.dumps({{"op": what, "x": x, "pid": os.getpid(),
                                    "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

        def double(x: int) -> int:
            note("double", x)
            return 2 * x

        def split(text: str) -> Iterator[dict]:
            note("split", text)
            for i, w in enumerate(text.split()):
                yield {{"id": f"{{i}}", "word": w}}

        class Scale:
            def __init__(self, factor):
                self.factor = factor
                note("init", factor)

            def __call__(self, x: int) -> int:
                return self.factor * x
        {extra}
        """
    )


def build(p, m):
    t = p.table("nums", [{"id": str(i), "x": i, "text": f"w{i} v{i}"} for i in range(20)])
    t["d"] = fg.op(m.double)(t.x)
    t["s"] = fg.op(m.Scale, init={"factor": 3})(t.x)
    words = p.table("words", fg.op(m.split, key=None)(t.text))
    return t, words


@pytest.mark.parametrize("catalog", ["sqlite", "postgres"])
def test_cluster_runs_like_test_mode(catalog, request, monkeypatch, module, counter, tmp_path):
    url = request.getfixturevalue("postgres") if catalog == "postgres" else None
    cluster = Cluster(tmp_path / "cluster", url)
    request.addfinalizer(cluster.close)
    cluster.node("h1")
    m = counted_ops(module, counter.path)
    expected = {}
    for mode, p in (
        ("tm", fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "s"))),
        ("lc", cluster.project(monkeypatch)),
    ):
        t, words = build(p, m)
        start = len(counter())
        job = p.run(t.d, t.s, words)
        assert job.wait(120).status == "succeeded", job._error
        expected[mode] = (
            rows(p, "SELECT _id, x, d, s FROM nums ORDER BY _pos"),
            rows(p, "SELECT _id, _parent, word FROM words ORDER BY _pos"),
        )
        if mode == "lc":
            before = len(counter())
            assert p.run(t.d, t.s, words).wait(120).status == "succeeded"
            assert len(counter()) == before, "rerun computes nothing"
            workers = rows(p, "SELECT name, host, transport, alive, gpu FROM fg.workers")
            assert {"name": "default", "host": "h1", "transport": "shm", "alive": True, "gpu": 0.0} in workers
            pids = {e["pid"] for e in counter()[start:] if e["op"] == "double"}
            assert os.getpid() not in pids, "ops ran in worker processes"
    assert expected["tm"] == expected["lc"]
    assert expected["lc"][0][3]["d"] == 6 and expected["lc"][0][3]["s"] == 9


def test_catalog_queries_need_no_node_runtime(tmp_path, monkeypatch, module):
    cluster = Cluster(tmp_path, FG_REJOIN_GRACE_MS="500")
    try:
        node = cluster.node("h1")
        m = module(
            """
            def double(x: int) -> int:
                return 2 * x
            """
        )
        p = cluster.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(3)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        assert job.wait(120).status == "succeeded", job._error
        node.kill()
        assert {"id": job.id, "status": "succeeded"} in rows(p, "SELECT id, status FROM fg.jobs")
        assert rows(p, "SELECT name FROM fg.ops WHERE current") == [{"name": "double"}]
        assert rows(p, "SELECT name FROM fg.tables") == [{"name": "nums"}]
        assert rows(p, "SELECT count(*) AS n FROM fg.jobs WHERE id = ?", [job.id]) == [{"n": 1}]
        cli = subprocess.run(
            [str(FG), "sql", "SELECT id FROM fg.jobs"],
            env={**cluster.base, "FG_CLUSTER": cluster.address, "FG_CA": cluster.ca, "FG_PROJECT": p.name},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert cli.returncode == 0 and job.id in cli.stdout, cli.stderr
        with pytest.raises(Exception, match="no node runtime serving project .* is connected"):
            rows(p, "SELECT d FROM nums")
    finally:
        cluster.close()


def test_count_starts_processes_and_hosts_place_them(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(
        module,
        counter.path,
        extra="""
        import time
        def double(x: int) -> int:
            note("double", x)
            time.sleep(0.0005)
            return 2 * x
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(5000)])
    double = fg.op(m.double)
    t["d"] = double(t.x)
    p.worker("bee", ops=[double], count=3, hosts="b")
    assert p.run(t.d).wait(180).status == "succeeded"
    ec = [e for e in counter() if e["op"] == "double"]
    assert {e["host"] for e in ec} == {"b"}
    assert len({e["pid"] for e in ec}) == 3
    alive = rows(p, "SELECT process, host FROM fg.workers WHERE name = 'bee' AND alive")
    assert len(alive) == 3 and {r["host"] for r in alive} == {"b"}
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 5000


def test_ops_on_other_machines_go_over_tls(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(50)])
    double, scale = fg.op(m.double), fg.op(m.Scale, init={"factor": 3})
    t["d"] = double(t.x)
    t["s"] = scale(t.x)
    p.worker("on_a", ops=[double], hosts="a")
    p.worker("on_b", ops=[scale], hosts=["b"])
    assert p.run(t.d, t.s).wait(180).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x AND s = 3 * x")[0]["n"] == 50
    hosts = {r["name"]: r["host"] for r in rows(p, "SELECT name, host FROM fg.workers WHERE alive")}
    assert hosts["on_a"] == "a" and hosts["on_b"] == "b"
    assert {e["host"] for e in counter() if e["op"] == "double"} == {"a"}


def test_a_worker_no_host_can_hold_fails_only_when_its_op_has_rows_to_compute(
    cluster, monkeypatch, module, counter
):
    # A rerun with every cell cached needs no GPU host: placement is not in the op key.
    cluster.node("a", ["cpu"])
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    double = fg.op(m.double)
    t["d"] = double(t.x)
    split = fg.op(m.split, key=None)
    words = p.table("words", split(t.text))
    assert p.run(t.d, words).wait(120).status == "succeeded"
    for kw in [{"gpu": 1}, {"hosts": "nowhere"}]:
        p.worker("gpu_worker", ops=[double, split], **kw)
        assert p.run(t.d, words).wait(120).status == "succeeded", "a cached rerun starts no worker"
    t.append([{"id": "1", "x": 2, "text": "v"}])
    for kw, why in [({"gpu": 1}, "no host with gpu"), ({"hosts": "nowhere"}, "no host labelled")]:
        p.worker("gpu_worker", ops=[double, split], **kw)
        job = p.run(t.d, words).wait(120)
        assert job.status == "failed" and re.search(rf"gpu_worker.*{why}", job._error), job._error


def test_workers_run_the_client_python_version(cluster, monkeypatch):
    # A node whose Python is not the client's builds that version's env for the workers.
    from fieldgraph.workers import bundle

    other = "3.13" if sys.version_info[:2] != (3, 13) else "3.12"
    monkeypatch.setattr(bundle, "PYTHON", other)
    cluster.node("a")
    p = cluster.project(monkeypatch)
    t = p.table("one", [{"id": "a", "x": 1}])
    op = fg.op(python_version)
    t["v"] = op(t.x)
    p.worker("w", ops=[op])
    job = p.run(t.v).wait(300)
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT v FROM one")[0]["v"].startswith(f"{other}.")


def other_disk_at(path: pathlib.Path, disk: pathlib.Path) -> tuple[str, ...]:
    """A node prefix: the node runs in a mount namespace where `path` is `disk`, as on a
    machine whose disk holds another store at the same path."""
    return (
        "unshare",
        "-rm",
        "sh",
        "-c",
        'mount --bind "$0" "$1" && shift && exec "$@"',
        str(disk),
        str(path),
    )


def test_steps_over_a_store_run_only_on_nodes_that_see_it(tmp_path, monkeypatch, module, counter):
    local, other = tmp_path / "local", tmp_path / "other"
    local.mkdir()
    other.mkdir()
    (other / "_fieldgraph.json").write_text(json.dumps({"contract": 4, "store_id": "another-disk"}))
    c = Cluster(tmp_path / "cluster", FG_STORE_PROBE_MS="200")
    try:
        c.node("a", ["a"])
        c.node("b", ["b"], prefix=other_disk_at(local, other))
        m = counted_ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(40)], store=str(local))
        double = fg.op(m.double)
        t["d"] = double(t.x)
        p.worker("on_b", ops=[double], hosts="b")
        with pytest.raises(Exception) as e:
            p.run(t.d)
        assert re.search(
            rf"table \"nums\" is in store {re.escape(str(local))} \(store_id \w+\); "
            r"p.worker\(\"on_b\"\) may run on b; it is seen only by a; b: different store_id \(another-disk\)",
            str(e.value),
        ), str(e.value)
        p.worker("on_b", ops=[double], count=2)
        assert p.run(t.d).wait(120).status == "succeeded"
        assert {e["host"] for e in counter() if e["op"] == "double"} == {"a"}
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 40
    finally:
        c.close()


def test_killed_worker_restarts_and_rows_commit_once(cluster, monkeypatch, module, counter, tmp_path):
    cluster.node("h1")
    gate = tmp_path / "gate"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import pathlib
        def slow(x: int) -> int:
            note("slow", x)
            while not pathlib.Path({str(gate)!r}).exists():
                import time; time.sleep(0.01)
            return x + 1
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(30)])
    t["y"] = fg.op(m.slow)(t.x)
    job = p.run(t.y)
    first = wait_for(lambda: [e for e in counter() if e["op"] == "slow"], what="first row")[0]
    os.kill(first["pid"], signal.SIGKILL)
    wait_for(
        lambda: {e["pid"] for e in counter() if e["op"] == "slow"} - {first["pid"]},
        what="a restarted worker",
    )
    gate.touch()
    assert job.wait(180).status == "succeeded", job._error
    got = rows(p, "SELECT _id, y FROM nums ORDER BY _pos")
    assert [r["y"] for r in got] == [i + 1 for i in range(30)]
    assert len({r["_id"] for r in got}) == 30
    alive = rows(p, "SELECT process FROM fg.workers WHERE name = 'default' AND alive")
    assert str(first["pid"]) not in {r["process"] for r in alive}


def test_a_killed_worker_whose_child_holds_its_socket_restarts_and_its_batches_run(
    cluster, monkeypatch, module, counter, tmp_path
):
    # The forked child inherits the worker's socket: the connection stays open after the kill.
    cluster.node("h1")
    gate, forked = tmp_path / "gate", tmp_path / "forked"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import pathlib, time
        def slow(x: int) -> int:
            note("slow", x)
            if not pathlib.Path({str(forked)!r}).exists():
                child = os.fork()
                if child == 0:
                    time.sleep(600)
                    os._exit(0)
                scoped = "/fg-" in open("/proc/self/cgroup").read()
                pathlib.Path({str(forked)!r}).write_text(json.dumps({{"child": child, "scoped": scoped}}))
            while not pathlib.Path({str(gate)!r}).exists():
                time.sleep(0.01)
            return x + 1
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(30)])
    t["y"] = fg.op(m.slow)(t.x)
    job = p.run(t.y)
    first = wait_for(lambda: [e for e in counter() if e["op"] == "slow"], what="first row")[0]
    info = json.loads(wait_for(lambda: forked.exists() and forked.read_text(), what="the forked child"))
    try:
        os.kill(first["pid"], signal.SIGKILL)
        wait_for(
            lambda: {e["pid"] for e in counter() if e["op"] == "slow"} - {first["pid"]},
            60,
            "a restarted worker",
        )
        gate.touch()
        assert job.wait(180).status == "succeeded", job._error
        got = rows(p, "SELECT _id, y FROM nums ORDER BY _pos")
        assert [r["y"] for r in got] == [i + 1 for i in range(30)]
        assert rows(p, "SELECT * FROM fg.errors WHERE job = ?", [job.id]) == []
        if info["scoped"]:
            wait_for(
                lambda: not pathlib.Path(f"/proc/{info['child']}").exists(), 30, "the child to be killed"
            )
    finally:
        try:
            os.kill(info["child"], signal.SIGKILL)
        except ProcessLookupError:
            pass


def test_killed_node_is_replaced_without_duplicates(cluster, monkeypatch, module, counter, tmp_path):
    first = cluster.node("h1")
    gate = tmp_path / "gate"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import pathlib, time
        def slow(x: int) -> int:
            note("slow", x)
            if x >= 1500:
                while not pathlib.Path({str(gate)!r}).exists():
                    time.sleep(0.01)
            return x + 1
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(3000)])
    t["y"] = fg.op(m.slow)(t.x)
    job = p.run(t.y)
    wait_for(lambda: any(e["op"] == "slow" and e["x"] >= 1500 for e in counter()), what="second batch")
    first.kill()
    gate.touch()
    cluster.node("h2")
    assert job.wait(180).status == "succeeded", job._error
    got = rows(p, "SELECT _id, y FROM nums ORDER BY _pos")
    assert len(got) == 3000 and len({r["_id"] for r in got}) == 3000
    assert all(r["y"] == int(r["_id"]) + 1 for r in got)
    # At-least-once (design 7): the side effects of the rows in flight at the kill repeat.
    noted = [e["x"] for e in counter() if e["op"] == "slow"]
    assert len(noted) > len(set(noted)) == 3000


def test_rows_committed_before_a_node_dies_are_not_computed_again(cluster, monkeypatch, module, counter):
    # Rows slower than the commit interval commit as they finish; a faster row commits with
    # the next slow one. Each commit carries the rows' cache entries with their cells.
    first = cluster.node("h1", FG_COMMIT_INTERVAL_MS="2000")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        import asyncio
        async def slow(x: int) -> int:
            note("slow", x)
            await asyncio.sleep([1.0, 2.5, 1.2, 2.7, 8, 8][x])
            return x * 10
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": f"r{i}", "x": i, "text": "w"} for i in range(6)])
    t["y"] = fg.op(m.slow, concurrency=2, timeout=120)(t.x)
    job = p.run(t.y)
    done = lambda: [r["_id"] for r in rows(p, "SELECT _id FROM nums WHERE y IS NOT NULL")]  # noqa: E731
    wait_for(lambda: len(done()) == 4, 60, "4 rows committed")
    committed = done()
    first.kill()
    before = len(counter())
    cluster.node("h2")
    assert job.wait(180).status == "succeeded", job._error
    again = [e["x"] for e in counter()[before:] if e["op"] == "slow"]
    assert not {f"r{x}" for x in again} & set(committed), (committed, again)
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE y = 10 * x")[0]["n"] == 6


def test_a_step_runs_next_to_its_producer(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    cluster.node("h2")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def size(word: str) -> int:
            return len(word)

        def texts(n: int) -> Iterator[dict]:
            for i in range(n):
                yield {"id": str(i), "text": f"w{i} v{i}"}
        """,
    )
    p = cluster.project(monkeypatch)
    # A source makes the job run whole (not split by partition), so placement decides.
    t = p.table("texts", fg.op(m.texts)(n=20))
    cut = fg.op(m.split, key=None)
    words = p.table("words", cut(t.text))
    asr = fg.op(m.size)
    words["n"] = asr(words.word)
    p.worker("cut", ops=[cut])
    p.worker("asr", ops=[asr], count=2)
    assert p.run(t, words, words.n).wait(120).status == "succeeded"
    hosts = {r["host"] for r in rows(p, "SELECT host FROM fg.workers WHERE name IN ('cut', 'default')")}
    asr_hosts = {r["host"] for r in rows(p, "SELECT host FROM fg.workers WHERE name = 'asr'")}
    assert len(hosts) == 1 and asr_hosts == hosts, "asr's processes run where its producers do"


def test_cancel_stops_a_worker_blocked_in_user_code(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def forever(x: int) -> int:
            note("forever", x)
            import time
            while True:
                time.sleep(1)
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    t["y"] = fg.op(m.forever)(t.x)
    job = p.run(t.y)
    pid = wait_for(lambda: [e for e in counter() if e["op"] == "forever"], what="the call")[0]["pid"]
    job.cancel()
    assert job.wait(60).status == "cancelled"
    wait_for(lambda: not pathlib.Path(f"/proc/{pid}").exists(), 30, "the worker to exit")


def test_cancel_stops_a_streaming_call_mid_step(cluster, monkeypatch, module, counter):
    cluster.node("h1", FG_WORKER_IDLE_MS="600000")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        from typing import Iterable

        def train(rows: Iterable[dict]) -> Iterator[dict]:
            n = sum(1 for _ in rows)
            note("train", n)
            import time
            while True:
                time.sleep(1)
            yield {"n": n}
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(50)])
    train = fg.op(m.train)
    out = p.table("trained", train(t))
    p.worker("trainer", ops=[train], count=2)
    job = p.run(out)
    wait_for(lambda: [e for e in counter() if e["op"] == "train"], what="the call to read its stream")
    job.cancel()
    assert job.wait(60).status == "cancelled"
    pids = {e["pid"] for e in counter() if e["op"] == "train"}
    wait_for(lambda: not any(_alive(pid) for pid in pids), 30, "the trainers to exit")
    wait_for(
        lambda: not rows(p, "SELECT process FROM fg.workers WHERE name = 'trainer' AND alive"),
        30,
        "fg.workers to show the trainers stopped",
    )


def test_cancel_stops_a_jobs_processes_for_good(cluster, monkeypatch, module, counter):
    cluster.node("h1", FG_WORKER_IDLE_MS="600000")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        class Stuck(Scale):
            def __call__(self, x: int) -> int:
                note("stuck", x)
                import time
                while True:
                    time.sleep(1)
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(1000)])
    stuck = fg.op(m.Stuck, init={"factor": 3})
    t["s"] = stuck(t.x)
    p.worker("gpu", ops=[stuck], count=2)
    job = p.run(t.s)
    wait_for(lambda: [e for e in counter() if e["op"] == "stuck"], what="a batch to run")
    wait_for(lambda: len([e for e in counter() if e["op"] == "init"]) == 2, what="both processes to load")
    job.cancel()
    assert job.wait(60).status == "cancelled"
    pids = {e["pid"] for e in counter() if e["op"] == "init"}
    wait_for(lambda: not any(_alive(pid) for pid in pids), 30, "the job's processes to exit")
    # Another job runs meanwhile: long enough for a restarted process to show up.
    other = p.table("other", [{"id": "0", "x": 1, "text": "w"}])
    other["d"] = fg.op(m.double)(other.x)
    assert p.run(other.d).wait(120).status == "succeeded"
    assert not rows(p, "SELECT process FROM fg.workers WHERE name = 'gpu' AND alive"), (
        "nothing restarts for it"
    )
    assert len([e for e in counter() if e["op"] == "init"]) == 2, "no process loads the class again"


def test_a_worker_sizes_thread_pools_to_its_cpus(cluster, monkeypatch, module):
    cluster.node("h1")
    m = module(
        """
        import os

        def threads(x: int) -> str:
            return os.environ.get("OMP_NUM_THREADS", "") + "," + os.environ.get("MKL_NUM_THREADS", "")
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1}])
    op = fg.op(m.threads)
    t["n"] = op(t.x)
    p.worker("pair", ops=[op], cpu=1.5)
    assert p.run(t.n).wait(120).status == "succeeded"
    assert rows(p, "SELECT n FROM nums") == [{"n": "2,2"}]


def test_the_next_job_reuses_the_processes_and_idle_ones_close(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", FG_WORKER_IDLE_MS="3000")
    m = module(
        f"""
        import os, pathlib

        OUT = pathlib.Path({str(tmp_path)!r})

        def note(name):
            with open(OUT / name, "a") as f:
                f.write(f"{{os.getpid()}}\\n")

        def plain(x: int) -> int:
            note("plain")
            return x

        class Model:
            def __init__(self):
                note("model")

            def __call__(self, x: int) -> int:
                return x + 1

            def close(self):
                (OUT / "closed").write_text("yes")
        """
    )

    def pids(name):
        return [int(line) for line in (tmp_path / name).read_text().split()]

    p = cluster.project(monkeypatch)
    plain, model = fg.op(m.plain), fg.op(m.Model)
    p.worker("plain_w", ops=[plain])
    p.worker("model_w", ops=[model])
    for x, name in enumerate(("first", "second")):
        t = p.table(name, [{"id": "0", "x": x}])
        t["a"] = plain(t.x)
        t["b"] = model(t.x)
        assert p.run(t.a, t.b).wait(120).status == "succeeded"
    [plain_pid] = set(pids("plain"))
    [model_pid] = pids("model")
    assert len(pids("plain")) == 2, "the second job's plain op ran on the first job's process"
    wait_for(lambda: not _alive(plain_pid) and not _alive(model_pid), 40, "the idle workers to stop")
    assert (tmp_path / "closed").read_text() == "yes", "close() ran before it exited"


def test_a_released_process_of_the_same_project_makes_room(cluster, monkeypatch, module, counter):
    # A 1 GB node keeps a finished job's 512 MB worker for the next job; the next job of
    # the project, whose other 512 MB worker does not fit next to it, stops it and runs.
    cluster.node("small", args=("--memory", "1GB"), FG_WORKER_IDLE_MS="600000")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    t["d"] = fg.op(m.double)(t.x)
    p.worker("first", ops=["double"], memory="512MB")
    assert p.run(t.d).wait(120).status == "succeeded"
    [first] = {e["pid"] for e in counter() if e["op"] == "double"}
    assert _alive(first), "the finished job's worker stays for the next job"
    scale = fg.op(m.Scale, init={"factor": 3})
    u = p.table("more", [{"id": "0", "x": 1}])
    u["s"] = scale(u.x)
    p.worker("second", ops=[scale], memory="512MB")
    assert p.run(u.s).wait(120).status == "succeeded"
    assert not _alive(first), "the released worker stopped"
    assert rows(p, "SELECT s FROM more") == [{"s": 3}]


def test_a_process_holding_a_class_instance_outlives_a_later_job_of_plain_ops(
    cluster, monkeypatch, module, tmp_path
):
    cluster.node("h1", FG_WORKER_IDLE_MS="600000")
    m = module(
        f"""
        import os, pathlib

        OUT = pathlib.Path({str(tmp_path)!r})

        def note(name):
            with open(OUT / name, "a") as f:
                f.write(f"{{os.getpid()}}\\n")

        def plain(x: int) -> int:
            note("plain")
            return x

        def clock(x: int) -> int:
            note("clock")
            return x

        class Model:
            def __init__(self):
                note("init")

            def __call__(self, x: int) -> int:
                return x + 1
        """
    )

    def pids(name):
        return [int(line) for line in (tmp_path / name).read_text().split()]

    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1}])
    plain, clock, model = fg.op(m.plain), fg.op(m.clock), fg.op(m.Model)
    t["b"] = model(t.x)
    p.worker("w", ops=[plain, model])
    p.worker("clock_w", ops=[clock])
    assert p.run(t.b).wait(120).status == "succeeded"
    # A table with no class op: the second job's plan names none.
    u = p.table("plain_nums", [{"id": "0", "x": 1}])
    u["a"] = plain(u.x)
    u["c"] = clock(u.x)
    assert p.run(u.a, u.c).wait(120).status == "succeeded"
    [model_pid] = pids("init")
    assert pids("plain") == [model_pid], "the second job ran on the process that loaded the model"
    [clock_pid] = pids("clock")
    assert _alive(clock_pid) and _alive(model_pid), "the processes wait for the next job"
    more = p.table("more", [{"id": "0", "x": 2}])
    more["b"] = model(more.x)
    assert p.run(more.b).wait(120).status == "succeeded"
    assert pids("init") == [model_pid], "the next job reuses the loaded model"


def test_unix_socket_when_shared_memory_is_off(cluster, monkeypatch, module, counter):
    cluster.node("h1", FG_TRANSPORTS="unix,tcp")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t, words = build(p, m)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert {r["transport"] for r in rows(p, "SELECT transport FROM fg.workers WHERE alive")} == {"unix"}
    assert rows(p, "SELECT d FROM nums ORDER BY _pos")[5]["d"] == 10


def test_a_node_dir_longer_than_a_socket_path_runs_ops(cluster, monkeypatch, module, counter):
    node = cluster.node("h1", FG_NODE_DIR=str(cluster.tmp / ("n" * 120)))
    assert len(node.socket) > 108
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t, words = build(p, m)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert rows(p, "SELECT d FROM nums ORDER BY _pos")[5]["d"] == 10


def test_a_secret_resolves_from_the_node_environment(cluster, monkeypatch, module):
    cluster.node("h1", FG_TEST_NODE_ONLY="hidden", NODE_ONLY_SECRET="s3cr3t")
    m = module("""
        import os
        def show(x: int, value: str) -> str:
            return value + "|" + os.environ.get("FG_TEST_NODE_ONLY", "-")
    """)
    p = cluster.project(monkeypatch)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["s"] = fg.op(m.show)(t.x, value=fg.secret("NODE_ONLY_SECRET"))
    j = p.run(t.s).wait(120)
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT s FROM t")[0]["s"] == "s3cr3t|-"


def test_a_fast_source_stays_within_its_memory_limit(cluster, monkeypatch, module):
    # The node holds a worker's batches in the worker's shared-memory arena until it commits
    # them; the arena is half of memory=, so 1 GB of rows never pins more than the limit.
    cluster.node("h1", args=("--memory", "2GB"))
    m = module("""
        from typing import Iterator
        def gen(n: int) -> Iterator[dict]:
            for i in range(n):
                yield {"id": str(i), "x": i, "pad": "p" * 1000}
    """)
    p = cluster.project(monkeypatch)
    g = fg.op(m.gen)
    src = p.table("src", g(n=1_000_000))
    p.worker("w", ops=[g], memory="400MB")
    j = p.run(src).wait(600)
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM src") == [
        {"n": 1_000_000, "d": 1_000_000}
    ]
    # One process ran the whole source: none was killed and started again.
    assert rows(p, "SELECT count(*) AS n FROM fg.workers WHERE name = 'w'")[0]["n"] == 1


def test_hand_started_worker_adds_a_process(cluster, monkeypatch, module, counter):
    node = cluster.node("h1")
    gate_ops = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(4000)])
    double = fg.op(gate_ops.double)
    t["d"] = double(t.x)
    p.worker("w", ops=[double])
    hand = cluster._start(
        [str(FG), "worker", "start", "--connect", f"unix://{node.socket}", "w"],
        {"FG_PROJECT": p.name, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    wait_for(
        lambda: str(hand.p.pid) in {r["process"] for r in rows(p, "SELECT process FROM fg.workers")},
        what="the hand-started worker to connect",
    )
    assert p.run(t.d).wait(180).status == "succeeded"
    pids = {e["pid"] for e in counter() if e["op"] == "double"}
    assert hand.p.pid in pids or len(pids) == 2
    names = rows(p, "SELECT process FROM fg.workers WHERE name = 'w' AND alive")
    assert str(hand.p.pid) in {r["process"] for r in names}


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    with open(f"/proc/{pid}/stat") as f:
        return f.read().split(") ", 1)[1][0] != "Z"


def test_fg_worker_stop_stops_a_workers_processes_now(cluster, monkeypatch, module, tmp_path):
    node = cluster.node("h1", FG_WORKER_IDLE_MS="600000")
    gate = tmp_path / "gate"
    m = module(f"""
        import os, pathlib, time

        def held(x: int) -> int:
            deadline = time.monotonic() + 120
            while not pathlib.Path({str(gate)!r}).exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            return os.getpid()
    """)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(4)])
    held = fg.op(m.held)
    t["pid"] = held(t.x)
    p.worker("w", ops=[held])
    env = {**cluster.base, "FG_CLUSTER": cluster.address, "FG_PROJECT": p.name}

    def stop():
        return subprocess.run([str(FG), "worker", "stop", "w"], env=env, capture_output=True, text=True)

    def alive_pids():
        got = rows(p, "SELECT process FROM fg.workers WHERE name = 'w' AND alive")
        return {int(r["process"]) for r in got if r["process"].isdigit()}

    job = p.run(t.pid)
    started = wait_for(alive_pids, what="the worker to start")
    hand = cluster._start(
        [str(FG), "worker", "start", "--connect", f"unix://{node.socket}", "w"],
        {"FG_PROJECT": p.name, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    wait_for(lambda: hand.p.pid in alive_pids(), what="the hand-started worker to connect")
    refused = stop()
    assert refused.returncode != 0 and job.id in refused.stderr and "cancel them first" in refused.stderr
    assert all(_alive(pid) for pid in started | {hand.p.pid}), "a refused stop stops nothing"
    gate.write_text("")
    assert job.wait(120).status == "succeeded", job._error

    done = stop()
    assert done.returncode == 0, done.stderr
    wait_for(lambda: not any(_alive(pid) for pid in started), what="the node's processes to exit")
    assert hand.p.wait(30) == 0, "the hand-started process exits"
    wait_for(lambda: not alive_pids(), what="fg.workers to show them stopped")

    t.append([{"id": "4", "x": 4}])
    assert p.run(t.pid).wait(120).status == "succeeded"
    [again] = rows(p, "SELECT pid FROM nums WHERE _id = '4'")
    assert again["pid"] not in started | {hand.p.pid}, "a later job starts the worker again"


def test_class_loads_once_per_process(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    # Each call waits (with a deadline) until both processes have loaded, so the second
    # process gets rows however fast the first one is.
    m = counted_ops(
        module,
        counter.path,
        extra="""
        class BothLoaded(Scale):
            def __call__(self, x: int) -> int:
                import time
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    with open(EC) as f:
                        if sum('"init"' in line for line in f) >= 2:
                            break
                    time.sleep(0.01)
                return self.factor * x
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(1000)])
    scale = fg.op(m.BothLoaded, init={"factor": 3})
    t["s"] = scale(t.x)
    p.worker("two", ops=[scale], count=2)
    assert p.run(t.s).wait(120).status == "succeeded"
    inits = [e for e in counter() if e["op"] == "init"]
    assert len(inits) == 2 and len({e["pid"] for e in inits}) == 2
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE s = 3 * x")[0]["n"] == 1000


def test_fused_graph_runs_every_step_of_a_row_in_one_process(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def tag(word: str) -> str:
            note("tag", word)
            return word.upper()
        """,
    )
    p = cluster.project(monkeypatch)
    double, split, tag = fg.op(m.double), fg.op(m.split, key=None), fg.op(m.tag)

    @fg.graph
    def stage(t):
        words = p.table("words", split(t.text))
        words["tag"] = tag(words.word)
        return double(t.x), words

    t = p.table("nums", [{"id": str(i), "x": i, "text": f"a{i} b{i}"} for i in range(3000)])
    d, words = stage(t)
    t["d"] = d
    p.worker("fused", ops=[stage], count=4)
    assert p.run(t.d, words.tag).wait(180).status == "succeeded"
    pid_of = {}
    for e in counter():
        root = {"double": lambda x: str(x), "split": lambda x: x.split()[0][1:], "tag": lambda x: x[1:]}[
            e["op"]
        ](e["x"])
        pid_of.setdefault(root, set()).add(e["pid"])
    assert len(pid_of) == 3000
    assert all(len(pids) == 1 for pids in pid_of.values()), "one process per row"
    assert len({pid for pids in pid_of.values() for pid in pids}) == 4
    hosts = {r["host"] for r in rows(p, "SELECT host FROM fg.workers WHERE name = 'fused' AND alive")}
    assert hosts == {"a", "b"}
    assert rows(p, "SELECT count(*) AS n FROM words WHERE tag = upper(word)")[0]["n"] == 6000


def test_batch_costs_are_computed_by_the_worker(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def lengths(text: list) -> list:
            note("batch", len(text))
            return [len(s) for s in text]
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("txt", [{"id": str(i), "text": "x" * (i % 7 + 1)} for i in range(50)])
    t["n"] = fg.op(m.lengths, batch=fg.Batch(max_items=50, max_cost=20, cost=lambda text: len(text)))(t.text)
    assert p.run(t.n).wait(120).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM txt WHERE n = length(text)")[0]["n"] == 50
    assert max(e["x"] for e in counter() if e["op"] == "batch") < 50, "max_cost split the rows"


def test_the_client_project_and_its_lock_follow_the_script_not_the_cwd(tmp_path, monkeypatch):
    from fieldgraph.cache.keys import find_lock
    from fieldgraph.workers.bundle import project_root

    (tmp_path / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", [str(pathlib.Path(pytest.__file__).parent / "__main__.py")])
    assert project_root() == tmp_path
    script = tmp_path / "jobs" / "train.py"
    monkeypatch.setattr(sys, "argv", [str(script)])
    assert project_root() == tmp_path
    (tmp_path / "uv.lock").write_text("version = 1\n")
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "elsewhere" / "uv.lock").write_text("version = 1\n")
    monkeypatch.chdir(tmp_path / "elsewhere")
    assert find_lock() == str(tmp_path / "uv.lock"), "op keys read the project's lock, not the cwd's"


def uv_project(d: pathlib.Path, deps: list[str]) -> pathlib.Path:
    d.mkdir(parents=True, exist_ok=True)
    (d / "pyproject.toml").write_text(
        f'[project]\nname = "env-{d.name}"\nversion = "0"\nrequires-python = ">=3.11"\ndependencies = {json.dumps(deps)}\n'
    )
    subprocess.run(["uv", "lock", "--project", str(d)], check=True, capture_output=True)
    return d


def test_a_worker_env_that_does_not_build_fails_the_job_with_a_reason(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1")
    proj = tmp_path / "proj"
    env = proj / "envs" / "broken"
    env.mkdir(parents=True)
    (env / "pyproject.toml").write_text(
        '[project]\nname = "broken"\nversion = "0"\nrequires-python = ">=99"\n'
    )
    (env / "uv.lock").write_text('version = 1\nrequires-python = ">=99"\n')
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(proj)
    m = module(
        """
        def inc(x: int) -> int:
            return x + 1
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "a", "x": 1}])
    inc = fg.op(m.inc)
    t["y"] = inc(t.x)
    p.worker("broken", ops=[inc], env="envs/broken")
    job = p.run(t.y).wait(300)
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, message FROM fg.errors WHERE job = ?", [job.id])
    assert err["op"] == "" and err["message"] == job._error


def test_env_dir_builds_a_uv_env_once_per_machine(cluster, monkeypatch, module, counter, tmp_path):
    cluster.node("h1")
    proj = tmp_path / "proj"
    uv_project(proj / "envs" / "six", ["six==1.17.0"])
    uv_project(proj / "envs" / "six2", ["six==1.17.0", "packaging==24.1"])
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(proj)
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def six_version(x: int) -> str:
            import six, sys
            note("six", [six.__version__, six.__file__, sys.executable])
            return six.__version__
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(3)])
    a, b = fg.op(m.six_version, name="six_a"), fg.op(m.six_version, name="six_b")
    t["a"], t["b"] = a(t.x), b(t.x)
    p.worker("sixer", ops=[a], env="envs/six", count=2)
    p.worker("sixer2", ops=[b], env="envs/six2")
    assert p.run(t.a, t.b).wait(300).status == "succeeded"
    assert {r["a"] for r in rows(p, "SELECT a FROM nums")} == {"1.17.0"}
    root = (
        tmp_path / "cluster" / "machine-cache"
        if (tmp_path / "cluster").exists()
        else tmp_path / "machine-cache"
    )
    envs = sorted((root / "envs").iterdir())
    built = [e for e in envs if e.is_dir()]
    assert len(built) == 2, "one env per lockfile, shared by the processes of a worker"
    files = {pathlib.Path(e["x"][1]).resolve() for e in counter() if e["op"] == "six"}
    assert all(any(f.is_relative_to(b) for b in built) for f in files)
    # Both envs hard-link six from the machine's uv cache: one inode.
    inodes = {(b / "lib").glob("python*/site-packages/six.py").__next__().stat().st_ino for b in built}
    assert len(inodes) == 1
    assert (root / "uv").is_dir()
    # The project's own module is not installed into the env.
    assert not list(built[0].glob("lib/python*/site-packages/proj*"))


def test_class_op_in_custom_env_runs_when_node_cwd_is_outside_project(cluster, monkeypatch, module, counter, tmp_path):
    """A class op with a custom uv env must use the Assign op_key on the worker instead of
    recomputing _op_key against the node's cwd (which lacks envs/.../uv.lock)."""
    cluster.node("h1")
    proj = tmp_path / "proj"
    uv_project(proj / "envs" / "six", ["six==1.17.0"])
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    monkeypatch.chdir(proj)
    m = counted_ops(
        module,
        counter.path,
        extra="""
        class SixLabel:
            def __init__(self, prefix: str = "v"):
                import six
                self.tag = f"{prefix}:{six.__version__}"
                note("init", self.tag)

            def __call__(self, x: int) -> str:
                return f"{self.tag}:{x}"
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(3)])
    op = fg.op(m.SixLabel, init={"prefix": "ok"}, name="six_cls")
    t["label"] = op(t.x)
    p.worker("sixer", ops=[op], env="envs/six")
    job = p.run(t.label).wait(300)
    assert job.status == "succeeded", job._error
    assert {r["label"] for r in rows(p, "SELECT label FROM nums")} == {"ok:1.17.0:0", "ok:1.17.0:1", "ok:1.17.0:2"}


def test_process_workers_get_cgroup_limits(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = counted_ops(
        module,
        counter.path,
        extra="""
        def cpu_max(x: int) -> str:
            path = open("/proc/self/cgroup").read().strip().split("::")[1]
            return open(f"/sys/fs/cgroup{path}/cpu.max").read().strip()

        def hog(x: int) -> int:
            note("hog", x)
            block = bytearray(512 << 20)
            for i in range(0, len(block), 4096):
                block[i] = 1
            return len(block)
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 0, "text": "w"}])
    cpu, hog = fg.op(m.cpu_max), fg.op(m.hog, retries=1)
    t["cpu"], t["hog"] = cpu(t.x), hog(t.x)
    p.worker("two_cpus", ops=[cpu], cpu=2)
    p.worker("small", ops=[hog], memory="64MB")
    job = p.run(t.cpu, t.hog)
    assert job.wait(120).status == "failed"
    assert "every row of hog (1 row) failed" in job._error
    assert rows(p, "SELECT cpu FROM nums")[0]["cpu"].startswith("200000 ")
    errors = rows(p, "SELECT op, error_type FROM fg.errors WHERE job = ?", [job.id])
    assert {"op": "hog", "error_type": "OutOfMemory"} in errors


def test_an_oom_killed_batch_is_split_until_it_fits(cluster, monkeypatch, module):
    node = cluster.node("h1")
    m = module(
        """
        import os, pathlib

        def grab(xs: list[int]) -> list[int]:
            block = bytearray(len(xs) * (80 << 20))
            for i in range(0, len(block), 4096):
                block[i] = 1
            return [x * 2 for x in xs]

        def probe(x: int) -> str:
            path = open("/proc/self/cgroup").read().strip().split("::")[1]
            cg = pathlib.Path(f"/sys/fs/cgroup{path}")
            adj = open("/proc/self/oom_score_adj").read().strip()
            return f"{adj} {(cg / 'memory.high').read_text().strip()} {(cg / 'memory.max').read_text().strip()}"
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(16)])
    grab = fg.op(m.grab, batch=fg.Batch(max_items=8), retries=1)
    probe = fg.op(m.probe)
    t["y"], t["probe"] = grab(t.x), probe(t.x)
    p.worker("small", ops=[grab], memory="512MB")
    p.worker("probed", ops=[probe], memory="256MB")
    job = p.run(t.y, t.probe)
    assert job.wait(300).status == "succeeded", job._error
    assert rows(p, "SELECT x, y FROM nums ORDER BY x") == [{"x": i, "y": 2 * i} for i in range(16)]
    assert rows(p, "SELECT * FROM fg.errors WHERE job = ?", [job.id]) == []
    assert node.p.poll() is None, "the node runtime is never the one killed"
    lines = [r["line"] for r in rows(p, "SELECT line FROM fg.logs WHERE job = ? AND op = 'grab'", [job.id])]
    killed = [ln for ln in lines if "OutOfMemory: worker" in ln]
    assert killed and all("memory=512MB" in ln and "raise memory=" in ln for ln in killed), lines
    adj, high, mx = rows(p, "SELECT probe FROM nums LIMIT 1")[0]["probe"].split()
    assert int(adj) == 800
    assert int(mx) == 256 << 20
    assert high == "max", "no memory.high: without swap it stalls a worker ~100 s before the kill"


def test_a_stream_oom_killed_twice_at_one_point_fails(cluster, monkeypatch, module):
    cluster.node("h1")
    m = module(
        """
        from typing import Iterable, Iterator

        def eat(rows: Iterable[dict]) -> Iterator[dict]:
            for r in rows:
                yield {"id": r["id"]}
            block = bytearray(1 << 30)
            for i in range(0, len(block), 4096):
                block[i] = 1
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i)} for i in range(3)])
    eat = fg.op(m.eat, retries=5)
    out = p.table("eaten", eat(t))
    p.worker("small", ops=[eat], memory="256MB")
    job = p.run(out)
    assert job.wait(300).status == "failed"
    assert "twice at the same read positions" in job._error
    errs = rows(p, "SELECT error_type, message FROM fg.errors WHERE job = ?", [job.id])
    [end] = [e for e in errs if e["message"] == job._error]
    assert {e["error_type"] for e in errs if e is not end} == {"OutOfMemory"}


def test_by_partitions_and_ddp_ranks_run_on_their_own_processes(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = module(
        """
        import os
        from typing import Iterable, Iterator

        def keyed(rows: Iterable[dict]) -> Iterator[dict]:
            for r in rows:
                yield {"id": r["id"], "k": r["k"], "pid": os.getpid()}

        def ranked(rows: Iterable[dict]) -> Iterator[dict]:
            n = sum(1 for _ in rows)
            yield {"rank": int(os.environ["RANK"]), "world": int(os.environ["WORLD_SIZE"]),
                   "port": os.environ["MASTER_PORT"], "pid": os.getpid(), "n": n}
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("t", [{"id": str(i), "k": f"k{i % 30}"} for i in range(90)])
    keyed, ranked = fg.op(m.keyed, by="k"), fg.op(m.ranked)
    out = p.table("out", keyed(t))
    ddp = p.table("ddp", ranked(t))
    p.worker("by3", ops=[keyed], count=3)
    p.worker("ddp2", ops=[ranked], count=2)
    assert p.run(out, ddp).wait(120).status == "succeeded"
    got = rows(p, "SELECT k, pid FROM out")
    assert len(got) == 90
    pid_of_key = {}
    for r in got:
        pid_of_key.setdefault(r["k"], set()).add(r["pid"])
    assert all(len(v) == 1 for v in pid_of_key.values()), "each key in one process"
    assert len({next(iter(v)) for v in pid_of_key.values()}) == 3
    by3 = {int(r["process"]) for r in rows(p, "SELECT process FROM fg.workers WHERE name = 'by3'")}
    assert {next(iter(v)) for v in pid_of_key.values()} <= by3
    # Rank 0's yields are the call's; the group had 2 processes with one rendezvous port.
    lead = rows(p, "SELECT rank, world, port, pid, n FROM ddp")
    assert [r["rank"] for r in lead] == [0] and lead[0]["world"] == 2
    ddp_pids = {int(r["process"]) for r in rows(p, "SELECT process FROM fg.workers WHERE name = 'ddp2'")}
    assert lead[0]["pid"] in ddp_pids and len(ddp_pids) == 2


def test_continuous_job_survives_a_coordinator_restart(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="6000")
    try:
        c.node("h1")
        m = counted_ops(module, counter.path)
        p = c.project(monkeypatch)
        src = p.table("src")
        src["d"] = fg.op(m.double)(src.x)
        job = p.run(src, src["d"], follow=True)
        src.append([{"id": "a", "x": 1}])
        wait_for(lambda: rows(p, "SELECT d FROM src") == [{"d": 2}], what="the first row")
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).status == "running"
        p2.table("src").append([{"id": "b", "x": 5}])
        wait_for(
            lambda: sorted(r["d"] or 0 for r in rows(p2, "SELECT d FROM src")) == [2, 10],
            what="a row appended after the restart",
        )
        assert sorted(e["x"] for e in counter() if e["op"] == "double") == [1, 5]
        p2.job(job.id).cancel()
        assert p2.job(job.id).wait(30).status == "cancelled"
    finally:
        c.close()


def test_rows_failed_before_a_coordinator_restart_make_the_job_partial(tmp_path, monkeypatch, module):
    gate = tmp_path / "gate"
    m = module(
        f"""
        import os, time

        def check(x: int) -> int:
            if x < 0:
                raise ValueError("negative")
            return x

        def held(x: int) -> int:
            deadline = time.monotonic() + 120
            while not os.path.exists({str(gate)!r}) and time.monotonic() < deadline:
                time.sleep(0.05)
            return x
        """
    )
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="6000")
    try:
        c.node("h1")
        p = c.project(monkeypatch)
        a = p.table("a", [{"id": "0", "x": 1}, {"id": "1", "x": -1}])
        a["c"] = fg.op(m.check)(a.x)
        b = p.table("b", [{"id": "0", "x": 1}])
        held = fg.op(m.held)
        b["h"] = held(b.x)
        p.worker("holder", ops=[held])
        job = p.run(a.c, b.h)
        wait_for(lambda: progress(job).get("check", {}).get("failed"), what="the failed row")
        c.kill_server()
        c.start_server()
        gate.touch()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).wait(120).status == "partial"
    finally:
        c.close()


def test_a_cancelled_job_never_runs_again_when_its_node_comes_back(tmp_path, monkeypatch, module, counter):
    m = module(
        f"""
        import json, time

        def slow(x: int) -> int:
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps({{"op": "slow", "x": x}}) + "\\n")
            time.sleep(0.2)
            return x

        def same(x: int) -> int:
            return x
        """
    )
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="600000")
    try:
        first = c.node("h1")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(200)])
        t["s"] = fg.op(m.slow)(t.x)
        job = p.run(t.s)
        wait_for(lambda: counter(), what="the first call")
        first.kill()
        job.cancel()
        assert job.wait(30).status == "cancelled"
        seen = len(counter())
        c.node("h2")
        u = p.table("u", [{"id": "0", "x": 1}])
        u["s"] = fg.op(m.same)(u.x)
        assert p.run(u.s).wait(60).status == "succeeded"
        assert job.status == "cancelled"
        assert len(counter()) == seen, "the cancelled job ran again on h2"
    finally:
        c.close()


def test_cancel_ends_a_job_the_coordinator_state_lost(tmp_path, monkeypatch, module, counter):
    m = module(
        f"""
        import json, time

        def slow(x: int) -> int:
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps({{"op": "slow", "x": x}}) + "\\n")
            time.sleep(0.2)
            return x
        """
    )
    c = Cluster(tmp_path)
    try:
        node = c.node("h1")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(300)])
        t["s"] = fg.op(m.slow)(t.x)
        job = p.run(t.s)
        wait_for(lambda: counter(), what="the first call")
        node.kill()
        c.kill_server()
        state = tmp_path / "state" / "jobs.json"
        lines = [ln for ln in state.read_text().splitlines() if ln]
        assert any(job.id in ln for ln in lines)
        state.write_text("")
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        lost = p2.job(job.id)
        assert lost.wait(30).status == "failed"
    finally:
        c.close()


def test_a_node_rejoining_with_a_job_that_ended_meanwhile_stops_it(tmp_path, monkeypatch, module, counter):
    m = module(
        f"""
        import json, time

        def slow(x: int) -> int:
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps({{"op": "slow", "x": x}}) + "\\n")
            time.sleep(0.2)
            return x
        """
    )
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="600000")
    try:
        node = c.node("h1")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(300)])
        t["s"] = fg.op(m.slow)(t.x)
        job = p.run(t.s)
        wait_for(lambda: counter(), what="the first call")
        c.node("h2")  # serves queries while h1 is stopped
        # The node cannot rejoin while the coordinator restarts and the job is cancelled.
        os.kill(node.p.pid, signal.SIGSTOP)
        try:
            c.kill_server()
            c.start_server()
            p2 = fg.project(p.name, cluster=c.address)
            p2.job(job.id).cancel()
            assert p2.job(job.id).wait(30).status == "cancelled"
            ended = rows(p2, "SELECT status, finished FROM fg.jobs WHERE id = ?", [job.id])
        finally:
            os.kill(node.p.pid, signal.SIGCONT)
        wait_for(
            lambda: rows(p2, "SELECT count(*) AS n FROM fg.workers WHERE alive") == [{"n": 0}],
            30,
            "the node to stop the job and its workers",
        )
        # The node reported the end before stopping its workers: the job's record stays.
        assert rows(p2, "SELECT status, finished FROM fg.jobs WHERE id = ?", [job.id]) == ended
        assert len(counter()) < 300
    finally:
        c.close()


def test_work_goes_only_to_nodes_on_the_cluster_version(tmp_path, monkeypatch, module, counter):
    """`fg update` sets the version the cluster runs; a node on another one gets no work until
    it updates. These tests' `fg` is built by Cargo, which cannot install a version: the
    command, the coordinator and the node say so and keep running."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        node = c.node("h1")
        m = counted_ops(module, counter.path)
        p = c.project(monkeypatch)
        assert rows(p, "SELECT version FROM fg.nodes") == [
            {"version": importlib.metadata.version("fieldgraph")}
        ]
        update = subprocess.run(
            [str(FG), "update", "9.9.9"],
            env={**c.base, "FG_CLUSTER": c.address},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert update.returncode == 1 and "cannot update itself" in update.stderr, update.stderr
        state = tmp_path / "state" / "version"
        assert not state.exists()

        c.kill_server()
        state.write_text("9.9.9\n")
        c.start_server()
        c.server.line_containing("staying on fieldgraph")
        node.line_containing("staying on fieldgraph")
        p = fg.project(p.name, cluster=c.address)
        src = p.table("src", [{"id": "a", "x": 1}])
        src["d"] = fg.op(m.double)(src.x)
        job = p.run(src["d"])
        assert job.wait(3).status == "running"
        assert counter() == [] and rows(p, "SELECT leases FROM fg.nodes") == [{"leases": []}]

        c.kill_server()
        state.unlink()
        c.start_server()
        # The client dials the restarted coordinator again.
        assert job.wait(60).status == "succeeded"
        assert rows(p, "SELECT d FROM src") == [{"d": 2}]
    finally:
        c.close()


def test_continuous_job_survives_a_node_restart(tmp_path, monkeypatch, module, counter):
    # The rejoin grace is for jobs a restarted coordinator reloads: a job whose node goes
    # away under a running coordinator is leased to the next node at once.
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="600000")
    try:
        first = c.node("h1")
        m = counted_ops(module, counter.path)
        p = c.project(monkeypatch)
        src = p.table("src")
        src["d"] = fg.op(m.double)(src.x)
        job = p.run(src, src["d"], follow=True)
        src.append([{"id": "a", "x": 1}])
        wait_for(lambda: rows(p, "SELECT d FROM src") == [{"d": 2}], what="the first row")
        first.kill()
        c.node("h2")
        src.append([{"id": "b", "x": 5}])
        wait_for(
            lambda: sorted(r["d"] or 0 for r in rows(p, "SELECT d FROM src")) == [2, 10],
            what="a row appended after the node restart",
        )
        assert job.status == "running"
        # The row committed before the kill is not computed again.
        assert sorted(e["x"] for e in counter() if e["op"] == "double") == [1, 5]
        job.cancel()
        assert job.wait(30).status == "cancelled"
    finally:
        c.close()


def test_ddp_group_runs_gloo_and_restarts_whole_when_a_rank_dies(cluster, monkeypatch, module, counter):
    cluster.node("h1")
    m = module(
        f"""
        import json, os, time
        from dataclasses import dataclass
        from typing import Iterable, Iterator

        import torch
        import torch.distributed as dist

        @dataclass
        class State:
            step: int

        def note(**kv):
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps(kv) + "\\n")

        def train(rows: Iterable[dict], state: State) -> Iterator[State]:
            dist.init_process_group("gloo")
            rank = dist.get_rank()
            total = torch.tensor([float(rank)])
            dist.all_reduce(total)
            note(rank=rank, pid=os.getpid(), sum=total.item(), start=state.step,
                 world=int(os.environ["WORLD_SIZE"]), local=int(os.environ["LOCAL_RANK"]))
            step = state.step
            for r in rows:
                step += 1
                one = torch.tensor([1.0])
                dist.all_reduce(one)
                time.sleep(0.05)
                if step % 5 == 0:
                    yield State(step)
            dist.destroy_process_group()
        """
    )
    p = cluster.project(monkeypatch)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(120)])
    train = fg.op(m.train, resume="state", retries=5)
    run = train(t, state=m.State(0))
    states = p.table("states", run.of(m.State))
    p.worker("ddp", ops=[train], count=3)
    job = p.run(run, states)
    wait_for(lambda: len([e for e in counter() if "rank" in e]) == 3, what="three ranks")
    first = {e["rank"]: e for e in counter() if "rank" in e}
    assert sorted(first) == [0, 1, 2]
    assert all(e["sum"] == 3.0 and e["world"] == 3 for e in first.values()), "gloo all_reduce of 0+1+2"
    wait_for(lambda: rows(p, "SELECT count(*) AS n FROM states")[0]["n"] > 0, what="a checkpoint")
    os.kill(first[2]["pid"], signal.SIGKILL)
    assert job.wait(240).status == "succeeded", job._error
    starts = [e for e in counter() if "rank" in e]
    again = {e["rank"]: e for e in starts[3:]}
    assert sorted(again) == [0, 1, 2], "the whole group restarted"
    assert all(again[r]["pid"] != first[r]["pid"] for r in range(3)), "new processes for every rank"
    assert again[0]["start"] > 0 and again[0]["start"] % 5 == 0, "rank 0 resumed from a checkpoint"
    # One call covers the group: one cursor, and rank 0's yields are the call's.
    calls = rows(p, "SELECT status, cursor FROM fg.calls WHERE op = 'train' AND status = 'succeeded'")
    assert len(calls) == 1 and calls[0]["cursor"]
    steps = [r["step"] for r in rows(p, "SELECT step FROM states ORDER BY _pos")]
    assert steps == sorted(set(steps)) and steps[-1] == 40, steps


def test_a_poller_yields_new_files_and_resumes_after_a_node_kill(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    watched = tmp_path / "watched"
    watched.mkdir()
    try:
        first = c.node("h1")
        m = module(
            f"""
            import json, os, time
            from dataclasses import dataclass, field
            from typing import Iterator

            @dataclass
            class Seen:
                names: list = field(default_factory=list)

            def poll(d: str, seen: Seen) -> Iterator:
                names = set(seen.names)
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{"start": sorted(names)}}) + "\\n")
                while True:
                    for name in sorted(os.listdir(d)):
                        if name not in names:
                            names.add(name)
                            yield {{"id": name}}
                            yield Seen(sorted(names))
                    time.sleep(0.2)
            """
        )
        p = c.project(monkeypatch)
        run = fg.op(m.poll, resume="seen")(str(watched), seen=m.Seen())
        files = p.table("files", run.of(dict))
        seen = p.table("seen", run.of(m.Seen))
        job = p.run(run, files, seen, follow=True)
        for i in range(3):
            (watched / f"f{i}").write_text("x")
        wait_for(lambda: rows(p, "SELECT count(*) AS n FROM seen")[0]["n"] == 3, what="the first files")
        first.kill()
        for i in range(3, 5):
            (watched / f"f{i}").write_text("x")
        c.node("h2")
        wait_for(lambda: rows(p, "SELECT count(*) AS n FROM files")[0]["n"] == 5, what="files after the kill")
        assert [r["_id"] for r in rows(p, "SELECT _id FROM files ORDER BY _pos")] == [
            f"poll:f{i}" for i in range(5)
        ]
        starts = [e["start"] for e in counter()]
        assert starts[0] == [] and starts[-1] == ["f0", "f1", "f2"], "resumed with the names it had seen"
        job.cancel()
        assert job.wait(30).status == "cancelled"
    finally:
        c.close()


def test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill(
    tmp_path, monkeypatch, module, counter
):
    c = Cluster(tmp_path)
    try:
        first = c.node("h1")
        m = module(
            f"""
            import json, os
            from dataclasses import dataclass, field
            from typing import Iterable, Iterator

            @dataclass
            class Seen:
                keys: list = field(default_factory=list)

            def note(**kv):
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps(kv) + "\\n")

            def dedup(rows: Iterable[dict], seen: Seen) -> Iterator:
                keys = set(seen.keys)
                note(start=sorted(keys), pid=os.getpid())
                for r in rows:
                    note(read=r["id"])
                    if r["k"] not in keys:
                        keys.add(r["k"])
                        yield {{"id": r["id"], "k": r["k"]}}
                        yield Seen(sorted(keys))
            """
        )
        p = c.project(monkeypatch)
        src = p.table("src")
        run = fg.op(m.dedup, resume="seen")(src, seen=m.Seen())
        out = p.table("unique", run.of(dict))
        job = p.run(src, run, out, follow=True)
        src.append([{"id": "1", "k": "a"}, {"id": "2", "k": "b"}, {"id": "3", "k": "a"}])
        wait_for(lambda: rows(p, "SELECT count(*) AS n FROM unique")[0]["n"] == 2, what="first rows")
        first.kill()
        c.node("h2")
        src.append([{"id": "4", "k": "c"}, {"id": "5", "k": "b"}])
        wait_for(lambda: rows(p, "SELECT count(*) AS n FROM unique")[0]["n"] == 3, what="rows after the kill")
        got = rows(p, "SELECT _id, k FROM unique ORDER BY _pos")
        assert [r["k"] for r in got] == ["a", "b", "c"]
        starts = [e["start"] for e in counter() if "start" in e]
        assert starts[0] == [] and starts[-1] == ["a", "b"], "resumed with its last yielded state"
        reads = [e["read"] for e in counter() if "read" in e]
        assert reads[reads.index("3") + 1 :][:1] == ["4"] or reads.count("1") == 1, reads
        assert job.status == "running"
        job.cancel()
        assert job.wait(30).status == "cancelled"
    finally:
        c.close()


RUST_WORKER = FG.parent / "examples" / "rust_worker"
RUST_SOURCE = pathlib.Path(__file__).resolve().parents[1] / "crates/node/examples/rust_worker.rs"


def double(x: int) -> int:
    """Served by the Rust worker (crates/node/examples/rust_worker.rs)."""
    raise NotImplementedError("runs on the Rust worker")


def build_rust_worker():
    subprocess.run(
        ["cargo", "build", "-p", "fg-node", "--example", "rust_worker"],
        check=True,
        cwd=RUST_SOURCE.parents[3],
    )


@pytest.fixture(scope="module")
def rust_worker():
    build_rust_worker()
    return RUST_WORKER


def test_a_worker_in_another_language_serves_an_op(cluster, monkeypatch, rust_worker):
    # Design 3.8 and 6: a worker is any process speaking FGP; the code version it declares
    # joins the op key, so a change to its source recomputes the op's cells.
    node = cluster.node("h1")
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(500)])
    op = fg.op(double)
    t["d"] = op(t.x)
    p.worker("rust", ops=[op])
    env = {"FG_NODE_SOCKET": node.socket, "FG_PROJECT": p.name, "FG_WORKER_NAME": "rust"}

    def run_with_worker():
        worker = cluster._start([str(rust_worker)], env)
        try:
            # The job keys the op by the code its connected workers declare.
            wait_for(
                lambda: (
                    str(worker.p.pid)
                    in {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")}
                ),
                what="the Rust worker to connect",
            )
            job = p.run(t.d)
            assert job.wait(180).status == "succeeded"
            return job
        finally:
            worker.kill()

    job = run_with_worker()
    assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 500
    first = rows(p, "SELECT DISTINCT op_key FROM fg.calls WHERE job = ? AND op = 'double'", [job.id])
    stub = rows(p, "SELECT op_key FROM fg.ops WHERE name = 'double'")[0]["op_key"]
    assert len(first) == 1 and first[0]["op_key"] != stub, "the declared code joins the key"

    again = run_with_worker()
    assert progress(again)["double"]["done"] == 0, "same code: every cell is a hit"

    original = RUST_SOURCE.read_text()
    try:
        RUST_SOURCE.write_text(original + "\n// an edit of the worker's source\n")
        build_rust_worker()
        edited = run_with_worker()
    finally:
        RUST_SOURCE.write_text(original)
        build_rust_worker()
    assert progress(edited)["double"]["done"] == 500, "new code: every cell recomputes"
    second = rows(p, "SELECT DISTINCT op_key FROM fg.calls WHERE job = ? AND op = 'double'", [edited.id])
    assert second[0]["op_key"] != first[0]["op_key"]


def wait_file(x: int, gate: str) -> int:
    import os
    import time

    open(gate + ".started", "w").close()
    deadline = time.monotonic() + 60
    while not os.path.exists(gate) and time.monotonic() < deadline:
        time.sleep(0.01)
    return x


def test_a_worker_connecting_during_a_job_never_serves_it(cluster, monkeypatch, rust_worker, tmp_path):
    # Rule 6: the job keys `double` when it is planned, before any worker of another language
    # declared a version: one that connects later must not compute cells under the stub's key.
    node = cluster.node("h1")
    p = cluster.project(monkeypatch)
    gate = tmp_path / "gate"
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(50)])
    op = fg.op(double)
    t["g"] = fg.op(wait_file)(t.x, gate=str(gate))
    t["d"] = op(t.g)
    p.worker("rust", ops=[op])
    env = {"FG_NODE_SOCKET": node.socket, "FG_PROJECT": p.name, "FG_WORKER_NAME": "rust"}
    early = p.run(t.g, t.d)
    wait_for(lambda: pathlib.Path(f"{gate}.started").exists(), what="the job to key its ops")
    worker = cluster._start([str(rust_worker)], env)
    try:
        wait_for(
            lambda: (
                str(worker.p.pid)
                in {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")}
            ),
            what="the Rust worker to connect",
        )
        gate.touch()
        early.wait(180)
        stub = rows(p, "SELECT op_key FROM fg.ops WHERE name = 'double'")[0]["op_key"]
        keys = rows(p, "SELECT DISTINCT op_key FROM fg.calls WHERE job = ? AND op = 'double'", [early.id])
        assert keys == [{"op_key": stub}]
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 0, (
            "the stub's cells hold the stub's results"
        )
        late = p.run(t.g, t.d)
        assert late.wait(180).status == "succeeded"
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 50
    finally:
        worker.kill()


# plan gap: spec 3.34 adds `protocol`, `process_start`, `graphs`, `leases`, `session`, `bulk` to `Hello` (a `protocol` mismatch gets an `Error`); the plan does not say what a worker `Hello` without them gets, so this sends today's fields
class RawWorker:
    """A worker speaking FGP itself over the node's Unix socket (frames of crates/protocol/src/
    frame.rs), serving `double`; it sends exactly the frames a test lists."""

    def __init__(self, node_socket: str, project: str, worker: str):
        import socket

        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.connect(node_socket)
        self.send({
            "type": "Hello", "process": str(os.getpid()), "role": "worker", "project": project,
            "worker": worker, "ops": ["double"], "language": "raw",
            "resources": {"cpu": 0, "gpu": 0, "memory_bytes": 0}, "transports": ["unix"],
            "host": "local", "labels": [], "listen": None, "token": None, "code": {"double": "raw-1"},
        })  # fmt: skip
        assert self.recv()[0]["type"] == "Hello"

    def send(self, msg, body=None):
        import struct

        import pyarrow as pa

        header = json.dumps(msg).encode()
        payload = b""
        if body is not None:
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, body.schema) as w:
                w.write_batch(body)
            payload = sink.getvalue().to_pybytes()
        kind = 1 if body is not None else 0
        self.sock.sendall(
            struct.pack("<IBI", 1 + 4 + len(header) + len(payload), kind, len(header)) + header + payload
        )

    def read(self, n):
        out = b""
        while len(out) < n:
            chunk = self.sock.recv(n - len(out))
            assert chunk, "the node closed the connection"
            out += chunk
        return out

    def recv(self):
        import struct

        import pyarrow as pa

        (total,) = struct.unpack("<I", self.read(4))
        frame = self.read(total)
        kind, hlen = frame[0], struct.unpack("<I", frame[1:5])[0]
        body = pa.ipc.open_stream(frame[5 + hlen :]).read_all() if kind == 1 else None
        return json.loads(frame[5 : 5 + hlen]), body


def test_a_slow_worker_request_does_not_hold_back_its_results(cluster, monkeypatch, tmp_path):
    # A `put_blob` the node is still hashing (a FIFO nobody writes yet) and more log lines
    # than the connection's queue holds: the results behind them still reach the node.
    import threading

    import pyarrow as pa

    node = cluster.node("h1")
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(5)])
    op = fg.op(double)
    t["d"] = op(t.x)
    p.worker("raw", ops=[op])
    fifo = tmp_path / "slow"
    os.mkfifo(fifo)
    w = RawWorker(node.socket, p.name, "raw")
    stop = threading.Event()

    def serve():
        n = 0
        while not stop.is_set():
            msg, body = w.recv()
            if msg["type"] != "Batch":
                continue
            n += 1
            w.send(
                {"type": "Request", "seq": 1_000_000 + n, "method": "put_blob", "args": {"path": str(fifo)}}
            )
            for i in range(400):
                w.send(
                    {"type": "Log", "job": msg["job"], "op": msg["op"], "stream": "stdout", "line": f"{i}"}
                )
            x = body.column("x").to_pylist()
            values = pa.record_batch({"value": pa.array([2 * v for v in x], pa.int64())})
            w.send({"type": "Result", "seq": msg["seq"], "errors": [], "worker": "raw@local"}, values)

    threading.Thread(target=serve, daemon=True).start()
    try:
        wait_for(
            lambda: (
                str(os.getpid())
                in {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")}
            ),
            what="the raw worker to connect",
        )
        job = p.run(t.d)
        assert job.wait(60).status == "succeeded"
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 5
    finally:
        stop.set()
        try:
            os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
        except OSError:
            pass


def test_rows_fail_when_the_worker_their_key_names_goes_away(cluster, monkeypatch, rust_worker, tmp_path):
    # The job keys `double` by the Rust worker's code: once that worker is gone its rows
    # fail, naming the op, instead of waiting or running other code under that key.
    node = cluster.node("h1")
    p = cluster.project(monkeypatch)
    gate = tmp_path / "gate"
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(50)])
    op = fg.op(double)
    t["g"] = fg.op(wait_file)(t.x, gate=str(gate))
    t["d"] = op(t.g)
    p.worker("rust", ops=[op])
    env = {"FG_NODE_SOCKET": node.socket, "FG_PROJECT": p.name, "FG_WORKER_NAME": "rust"}
    worker = cluster._start([str(rust_worker)], env)
    pid = str(worker.p.pid)
    try:
        wait_for(
            lambda: pid in {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")},
            what="the Rust worker to connect",
        )
        job = p.run(t.g, t.d)
        wait_for(lambda: pathlib.Path(f"{gate}.started").exists(), what="the job to key its ops")
    finally:
        worker.kill()
    wait_for(
        lambda: pid not in {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")},
        what="the Rust worker to be gone",
    )
    gate.touch()
    job.wait(60)
    errors = rows(p, "SELECT DISTINCT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert [(e["op"], e["error_type"]) for e in errors] == [("double", "WorkerError")]
    assert "code version" in errors[0]["message"]
    assert rows(p, "SELECT count(d) AS n FROM nums")[0]["n"] == 0


def test_the_declared_code_keys_an_op_whether_or_not_its_process_is_connected(cluster, monkeypatch):
    # Rule 6: the job keys `double` by the version its worker declared before planning, not
    # by the processes connected at its first call: with none connected its rows fail.
    node = cluster.node("h1")
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(5)])
    op = fg.op(double)
    t["d"] = op(t.x)
    p.worker("raw", ops=[op])
    alive = lambda: {r["process"] for r in rows(p, "SELECT process FROM fg.workers WHERE alive")}  # noqa: E731
    w = RawWorker(node.socket, p.name, "raw")
    wait_for(lambda: str(os.getpid()) in alive(), what="the raw worker to connect")
    w.sock.close()
    wait_for(lambda: str(os.getpid()) not in alive(), what="the raw worker to be gone")
    job = p.run(t.d)
    job.wait(60)
    errors = rows(p, "SELECT DISTINCT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert [(e["op"], e["error_type"]) for e in errors] == [("double", "WorkerError")]
    assert "raw-1" in errors[0]["message"]
    assert rows(p, "SELECT count(d) AS n FROM nums")[0]["n"] == 0, "the stub never runs under the raw key"


# Debian trixie: its glibc is new enough for the extension built here.
IMAGE = "python:3.13-slim-trixie@sha256:27b7c9d4f13ca20bb1170148f02095d50a5dfce1f7f2dabf5ca273727e43b7ea"


def python_version(x: int) -> str:
    import sys

    return sys.version


def registry_reachable():
    import socket

    try:
        socket.create_connection(("registry-1.docker.io", 443), timeout=5).close()
    except OSError:
        return False
    return True


def test_a_docker_env_runs_unpacked_in_process_mode(cluster, monkeypatch):
    # Design 3.8 and 7: without a Docker daemon, the node pulls the image by digest,
    # unpacks it, and runs the worker inside it as a process.
    if not registry_reachable():
        pytest.skip("Docker Hub is not reachable from this machine")
    cluster.node("h1")
    p = cluster.project(monkeypatch)
    t = p.table("one", [{"id": "a", "x": 1}])
    op = fg.op(python_version)
    t["v"] = op(t.x)
    p.worker("img", ops=[op], env=f"docker://{IMAGE}")
    job = p.run(t.v).wait(900)
    assert job.status == "succeeded", job._error
    v = rows(p, "SELECT v FROM one")[0]["v"]
    assert v.startswith("3.13.") and not v.startswith(f"{sys.version_info[0]}.{sys.version_info[1]}.")
    with pytest.raises(ValueError, match="sha256"):
        p.worker("bad", ops=[op], env="docker://python:3.13-slim")


def test_a_saturated_local_worker_overflows_to_a_remote_one(cluster, monkeypatch, module, counter):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    m = counted_ops(
        module,
        counter.path,
        extra="""
        import time
        def slow(x: int) -> int:
            note("slow", x)
            time.sleep(0.003)
            return x
        """,
    )
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(3000)])
    slow = fg.op(m.slow)
    t["y"] = slow(t.x)
    p.worker("w", ops=[slow], count=2)  # one process on each node
    # limit= keeps the job whole on one home node, so rows start on that machine; three
    # 1024-row batches are in flight at once, more than the local process takes.
    job = p.run(t.y, limit=3000).wait(180)
    assert job.status == "succeeded", job._error
    hosts = [e["host"] for e in counter() if e["op"] == "slow"]
    assert len(hosts) == 3000
    first = hosts[0]
    assert set(hosts) == {"a", "b"}, "the saturated local worker overflowed to the other machine"
    assert hosts.count(first) >= 1000, "same machine first"


DEDUP = """
import json, os, time
from dataclasses import dataclass, field
from typing import Iterable, Iterator


@dataclass
class Seen:
    keys: list = field(default_factory=list)


def note(**kv):
    with open({ec!r}, "a") as f:
        f.write(json.dumps(kv) + "\\n")


def dedup(rows: Iterable[dict], seen: Seen) -> Iterator[object]:
    keys = set(seen.keys)
    note(start=len(keys), pid=os.getpid())
    for i, r in enumerate(rows):
        note(row=r["id"], key=r["k"], pid=os.getpid())
        time.sleep({pause})
        if r["k"] not in keys:
            keys.add(r["k"])
            yield {{"id": r["k"], "first": r["id"]}}
        if i % 3 == 2:
            yield Seen(sorted(keys))
"""


def run_dedup(p, m):
    t = p.table("events", [{"id": f"e{i:03d}", "k": f"k{i % 8}"} for i in range(240)])
    dedup = fg.op(m.dedup, by="k", resume="seen", retries=5)
    out = dedup(t, seen=m.Seen())
    firsts = p.table("firsts", out.of(dict))
    p.worker("dedup", ops=[dedup], count=3)
    return p.run(out, firsts)


def test_by_buckets_move_with_their_state_when_a_process_dies(cluster, monkeypatch, module, counter):
    cluster.node("a")
    m = module(DEDUP.format(ec=str(counter.path), pause=0.03))
    p = cluster.project(monkeypatch)
    job = run_dedup(p, m)
    wait_for(lambda: len({e["pid"] for e in counter() if "row" in e}) == 3, what="three processes")
    wait_for(lambda: len([e for e in counter() if "row" in e]) > 60, what="a quarter of the rows")
    victim = [e for e in counter() if "row" in e][-1]["pid"]  # running a bucket right now
    os.kill(victim, signal.SIGKILL)
    assert job.wait(240).status == "succeeded", job._error
    seen = counter()
    keys_of = {}
    for e in seen:
        if "row" in e:
            keys_of.setdefault(e["key"], set()).add(e["pid"])
    moved = [k for k, pids in keys_of.items() if victim in pids and len(pids) > 1]
    assert moved, "the killed process's buckets went on in other processes"
    restarts = [e for e in seen if "start" in e and e["pid"] != victim and e["start"] > 0]
    assert restarts, "a moved bucket resumed from its last yielded state"
    got = sorted((r["_id"], r["first"]) for r in rows(p, "SELECT _id, first FROM firsts"))

    # The same pipeline without a failure, in a fresh store.
    ref = fg.project("ref", store=str(cluster.tmp / "ref"))
    assert run_dedup(ref, m).wait(240).status == "succeeded"
    want = sorted((r["_id"], r["first"]) for r in rows(ref, "SELECT _id, first FROM firsts"))
    assert got == want and len(got) == 8


def test_by_keys_do_not_depend_on_count(p, module, counter):
    m = module(DEDUP.format(ec=str(counter.path), pause=0))
    t = p.table("events", [{"id": f"e{i:03d}", "k": f"k{i % 40}"} for i in range(240)])
    for count in (2, 3):
        dedup = fg.op(m.dedup, by="k", resume="seen")
        out = dedup(t, seen=m.Seen())
        p.table("firsts", out.of(dict))
        p.worker("dedup", ops=[dedup], count=count)
        assert p.run(out).wait(120).status == "succeeded"
    runs = [e for e in counter() if "row" in e]
    assert len(runs) == 240, "a new count moved buckets but recomputed nothing"


DISK_CACHE_OPS = """
import pathlib, tempfile
from typing import Iterable

def encode(x: int) -> list[float]:
    return [float(x)] * 4096

def train(rows: Iterable[list[float]]) -> pathlib.Path:
    f = pathlib.Path(tempfile.mkdtemp()) / "weights.bin"
    f.write_bytes(bytes(range(256)) * 4096)
    return f

def finetune(rows: Iterable[list[float]], weights: pathlib.Path) -> int:
    return sum(len(r) for r in rows) + len(weights.read_bytes())
"""


# One row's cells add their column in one log entry, which the coordinator writes as a file.
@pytest.mark.parametrize("n", [1, 40])
def test_a_second_job_over_disk_cached_outputs_reads_no_data_from_the_store(
    tmp_path, monkeypatch, module, s3_store, n
):
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        node = c.node("a", ["a"], AWS_ENDPOINT_URL=proxy.url, FG_LOG="fg_node=info")
        m = module(DISK_CACHE_OPS)
        p = c.project(monkeypatch)
        t = p.table("clips", [{"id": str(i), "x": i} for i in range(n)], disk_cache=True)
        encode, train = fg.op(m.encode), fg.op(m.train)
        t["latents"] = encode(t.x)
        weights = train(t.latents)
        p.worker("w", ops=[encode, train, fg.op(m.finetune)])
        job = p.run(t.latents, weights).wait(120)
        assert job.status == "succeeded", job._error
        assert proxy.data_bytes() > 0, "the first job reads the table it computes over"

        before, lines = len(proxy.reads), len(node.lines)
        tuned = fg.op(m.finetune)(t.latents, weights=weights)
        job = p.run(tuned).wait(120)
        assert job.status == "succeeded", job._error
        after = len(proxy.reads)
        assert p.get(tuned) == n * 4096 + 256 * 4096
        assert proxy.data_bytes(before) == 0, "\n".join(f"{b} {p}" for p, b in proxy.reads[before:] if b)
        # The weights and the client's code bundle come from the disk cache: of blobs.lance
        # only the hash lookups' few KB are read, never the pack objects holding payloads
        # (blobs/<x>/<uuid>.pack, spec 5.1, 5.37).
        blobs = [(path, n) for path, n in proxy.reads[before:after] if "/blobs.lance/data/" in path]
        sizes = [n for _, n in blobs]
        assert max(sizes, default=0) < 16 << 10 and sum(sizes) < 64 << 10, blobs
        packs = [p for p, _ in proxy.reads[before:after] if "/blobs/" in p]
        assert packs == [], packs
        fetched = [ln for ln in node.lines[lines:] if "blob from the object store" in ln]
        assert fetched == [], fetched
    finally:
        c.close()
        proxy.close()


BLOB_OPS = """
import pathlib, time
from typing import Iterable

def write(x: int, folder: str) -> pathlib.Path:
    path = pathlib.Path(folder) / f"b{x}.bin"
    path.write_bytes(x.to_bytes(8, "little") * 32768)
    return path

def size(b: pathlib.Path) -> int:
    return len(b.read_bytes())

def sizes(rows: Iterable[dict]) -> int:
    return sum(len(r["f"].read_bytes()) for r in rows)

def total(rows: Iterable[dict], cache: str) -> int:
    n = 0
    for i, r in enumerate(rows):
        if i == 0:
            # Held at its first row, the reader waits for the blobs of rows past it.
            deadline = time.monotonic() + 60
            while len(list(pathlib.Path(cache).rglob("blobs/*"))) <= 258:
                assert time.monotonic() < deadline, "no blob fetched ahead of the reader"
                time.sleep(0.05)
        n += len(r["f"].read_bytes())
    return n
"""


def _cold(tmp_path):
    for f in (tmp_path / "xdg").rglob("blobs/*"):
        f.unlink()


def _blobs_in_s3(tmp_path, monkeypatch, module, n, **options):
    """A test-mode project on S3 behind a proxy, with a view of `n` file blobs that this
    process's disk cache no longer holds, in an order unrelated to where they are stored;
    its column `n` is `size` with `options`."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    m = module(BLOB_OPS)
    (tmp_path / "src").mkdir()
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(n)])
    t["f"] = fg.op(m.write)(t.x, folder=str(tmp_path / "src"))
    assert p.run(t.f).wait(120).status == "succeeded"
    shuffled = p.view("shuffled", "SELECT _id, f FROM rows ORDER BY f")
    assert p.run(shuffled).wait(120).status == "succeeded"
    _cold(tmp_path)
    shuffled["n"] = fg.op(m.size, **options)(shuffled.f)
    return proxy, p, shuffled


def test_a_batch_fetches_the_blobs_its_worker_opens_many_at_a_time(tmp_path, monkeypatch, module, s3_store):
    proxy, p, t = _blobs_in_s3(tmp_path, monkeypatch, module, 64)
    proxy.delay = 0.02
    job = p.run(t.n).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(t.n) == [1 << 18] * 64
    assert proxy.peak(r"\.pack$") >= 2, "one blob read after another"
    proxy.close()


def test_chunks_of_one_row_fetch_their_blobs_while_others_compute(tmp_path, monkeypatch, module, s3_store):
    # `timeout=` cuts chunks of one row.
    proxy, p, t = _blobs_in_s3(tmp_path, monkeypatch, module, 64, timeout=60)
    proxy.delay = 0.05
    job = p.run(t.n).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(t.n) == [1 << 18] * 64
    assert proxy.peak(r"\.pack$") >= 2, "chunks fetch concurrently"
    # A rerun of hits reads no blob, though none is cached.
    _cold(tmp_path)
    since = len(proxy.requests)
    job = p.run(t.n).wait(120)
    assert job.status == "succeeded", job._error
    assert proxy.count("GET", r"\.pack$", since) == 0
    proxy.close()


def test_a_stream_fetches_the_blobs_of_rows_ahead_of_its_reader(tmp_path, monkeypatch, module, s3_store):
    proxy, p, t = _blobs_in_s3(tmp_path, monkeypatch, module, 300)
    since = len(proxy.requests)
    total = fg.op(module(BLOB_OPS).total)(t, cache=str(tmp_path / "xdg"))
    job = p.run(total).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(total) == 300 << 18
    # Neighbors in a pack share a read of up to 8 MB: 300 blobs of 256 KB, 10 GETs at least.
    gets = proxy.count("GET", r"\.pack$", since)
    assert gets <= 60, f"{gets} reads of 300 blobs"
    proxy.close()


def test_a_node_fetches_the_blobs_of_a_stream_together(tmp_path, monkeypatch, module, s3_store):
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a", ["a"])
        m = module(BLOB_OPS)
        (tmp_path / "src").mkdir()
        p = c.project(monkeypatch)
        t = p.table("rows", [{"id": str(i), "x": i} for i in range(64)])
        write = fg.op(m.write)
        t["f"] = write(t.x, folder=str(tmp_path / "src"))
        p.worker("w", ops=[write])
        assert p.run(t.f).wait(120).status == "succeeded"
        # A fresh node holds none of the blobs.
        c.nodes["a"].kill()
        c.node("a2", ["a"], AWS_ENDPOINT_URL=proxy.url)
        total = fg.op(m.sizes)
        p.worker("r", ops=[total])
        since = len(proxy.requests)
        out = total(t)
        job = p.run(out).wait(120)
        assert job.status == "succeeded", job._error
        assert p.get(out) == 64 << 18
        gets = proxy.count("GET", r"\.pack$", since)
        assert gets <= 16, f"{gets} reads of 64 blobs"
    finally:
        c.close()
        proxy.close()


def test_rows_the_store_slows_commit_on_the_interval_not_each_on_its_own(
    tmp_path, monkeypatch, module, s3_store
):
    proxy, p, t = _blobs_in_s3(tmp_path, monkeypatch, module, 16)
    proxy.delay = 0.07
    since = len(proxy.requests)
    job = p.run(t.n).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(t.n) == [1 << 18] * 16
    commits = proxy.count("PUT", r"/tables/shuffled\.lance/_versions/", since)
    assert commits <= 4, f"{commits} commits of 16 rows"
    proxy.close()


def test_calls_over_an_op_cache_with_unindexed_entries_go_in_growing_chunks(tmp_path, monkeypatch, module, s3_store):
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    m = module(
        """
        def inc(x: int, tag: str) -> int:
            return x + 1
        """
    )
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(64)])
    inc = fg.op(m.inc)
    # The second job's entries may stay out of the cache's index: the third reads them when
    # it opens the cache, with its cache data slow to read.
    for tag in ("a", "b"):
        t[tag] = inc(t.x, tag=tag)
        assert p.run(t[tag]).wait(120).status == "succeeded"
    proxy.slow = {r"/cache/[^/]+\.lance/data/": 0.2}
    t["c"] = inc(t.x, tag="c")
    job = p.run(t.c).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(t.c) == [x + 1 for x in range(64)]
    sizes = [r["rows_in"] for r in rows(p, "SELECT rows_in FROM fg.calls WHERE job = ?", [job.id])]
    assert max(sizes) >= 8 and len(sizes) <= 32, sizes
    proxy.close()


def test_a_blob_pack_commit_does_not_wait_for_its_hash_index_but_its_job_does(
    tmp_path, monkeypatch, module, s3_store
):
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"], delay=0.05, slow={"/blobs.lance/_indices/": 2.0})
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    m = module(BLOB_OPS)
    (tmp_path / "src").mkdir()
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(4)])
    t["f"] = fg.op(m.write)(t.x, folder=str(tmp_path / "src"))
    job = p.run(t.f).wait(120)
    over = time.monotonic()
    assert job.status == "succeeded", job._error
    packs = [r for r in proxy.requests if r[0] == "PUT" and "/blobs.lance/_versions/" in r[1]]
    # The first pack's hash index is the first version committed after an index file.
    indexed = min(r[3] for r in proxy.requests if "/blobs.lance/_indices/" in r[1])
    pack_done = min(r[3] for r in packs)
    index_done = min((r[3] for r in packs if r[2] >= indexed), default=float("inf"))
    after_pack = [r for r in proxy.requests if "/tables/" in r[1] and pack_done < r[2] < index_done]
    assert after_pack, "the commit waited for the blob store's hash index"
    # A later process looks the blobs up by the index the job ended with.
    assert index_done < over, "the job ended before the blob store's hash index"
    proxy.close()


def test_outputs_without_disk_cache_leave_the_node_once_uploaded(tmp_path, monkeypatch, module, s3_store):
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a", ["a"])
        m = module(
            """
            import pathlib, tempfile

            def dump(x: int, tag: int) -> pathlib.Path:
                f = pathlib.Path(tempfile.mkdtemp()) / "out.bin"
                f.write_bytes(bytes([tag, x]) * 50_000)
                return f
            """
        )
        p = c.project(monkeypatch)
        t = p.table("clips", [{"id": str(i), "x": i} for i in range(10)])
        once, kept = fg.op(m.dump, name="once"), fg.op(m.dump, name="kept")
        t["a"] = once(t.x, tag=1)
        src = p.table("src", [{"id": str(i), "x": i} for i in range(10)])
        k = p.table("kept", kept(src.x, tag=2), disk_cache=True)
        p.worker("w", ops=[once, kept])
        job = p.run(t.a, k).wait(120)
        assert job.status == "succeeded", job._error
        a = {r["a"] for r in rows(p, "SELECT a FROM clips")}
        b = {r["value"] for r in rows(p, "SELECT value FROM kept")}
        assert len(a) == len(b) == 10

        def cached():
            return {f.name for f in tmp_path.glob("node-a-*/**/blobs/*") if f.is_file()}

        wait_for(lambda: not (cached() & a), what="the blobs of once to leave the node")
        assert b <= cached(), "disk_cache=True keeps its blobs"

        # A node with a 300 KB disk cache keeps the most recent kept blobs within it.
        c.nodes["a"].kill()
        c.node("a2", ["a"], FG_DISK_CACHE="300KB")
        k3 = p.table("kept3", kept(t.x, tag=3), disk_cache=True)
        job = p.run(k3).wait(120)
        assert job.status == "succeeded", job._error
        held = [f for f in tmp_path.glob("node-a2-*/**/blobs/*") if f.is_file()]
        assert held and sum(f.stat().st_size for f in held) <= 300 << 10, held
    finally:
        c.close()


def test_a_node_fetches_a_blob_from_the_peer_that_announced_it(
    tmp_path, monkeypatch, module, counter, s3_store
):
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        a = c.node("a", ["a"], FG_LOG="fg_node=info")
        b = c.node("b", ["b"], FG_LOG="fg_node=info")
        m = module(
            f"""
            import json, os, pathlib, tempfile

            def note(**kv):
                with open({str(counter.path)!r}, "a") as f:
                    f.write(json.dumps(kv) + "\\n")

            def make(x: int) -> pathlib.Path:
                f = pathlib.Path(tempfile.mkdtemp()) / f"{{x}}.bin"
                f.write_bytes(bytes([x]) * 4096)
                return f

            def size(f: pathlib.Path) -> int:
                note(host=os.environ.get("FG_HOST_ID"), path=str(f))
                return f.stat().st_size
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(6)])
        make, size = fg.op(m.make), fg.op(m.size)
        t["f"] = make(t.x)
        t["n"] = size(t.f)
        p.worker("wa", ops=[make], hosts="a")
        p.worker("wb", ops=[size], hosts="b")
        job = p.run(t.f, t.n).wait(120)
        assert job.status == "succeeded", job._error
        assert [r["n"] for r in rows(p, "SELECT n FROM nums ORDER BY _pos")] == [4096] * 6
        assert {e["host"] for e in counter()} == {"b"}
        hashes = [r["f"] for r in rows(p, "SELECT f FROM nums")]

        def fetched(lines, source):
            return {h for h in hashes for ln in lines if source in ln and h in ln}

        assert fetched(b.lines, "blob from the peer that announced it") == set(hashes)
        assert not fetched(b.lines, "blob from the object store"), "nothing from the store"
        # Each commit waited for its blobs: all six are in the object store now.
        s3 = {
            "aws_endpoint": os.environ["AWS_ENDPOINT_URL"],
            "aws_access_key_id": "fg",
            "aws_secret_access_key": "fg",
            "aws_region": "us-east-1",
            "allow_http": "true",
        }
        assert set(hashes) <= stored_blobs(p._runtime.store_uri, **s3)

        # Node a is gone (a fresh machine takes its label) and node b's copies are evicted:
        # b reads them from the store.
        a.kill()
        c.node("c", ["a"], FG_LOG="fg_node=info")
        for h in hashes:
            for f in pathlib.Path(tmp_path).glob(f"node-b-*/**/{h}"):
                f.unlink()
        before = len(b.lines)
        job = p.run(t.n, refresh=[size]).wait(120)
        assert job.status == "succeeded", job._error
        assert fetched(b.lines[before:], "blob from the object store") == set(hashes)
    finally:
        c.close()


class CountingProxy:
    """An HTTP proxy in front of the S3 server that records each request it forwards
    (method, path): the object-store requests of the one process pointed at it."""

    def __init__(self, upstream: str):
        import http.client
        import http.server
        import threading
        import urllib.parse

        up = urllib.parse.urlsplit(upstream)
        seen = self.requests = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                seen.append((self.command, urllib.parse.urlsplit(self.path).path))
                conn = http.client.HTTPConnection(up.hostname, up.port, timeout=60)
                headers = {k: v for k, v in self.headers.items() if k.lower() != "connection"}
                conn.request(self.command, self.path, body=body, headers=headers)
                r = conn.getresponse()
                data = r.read()
                self.send_response(r.status)
                for k, v in r.getheaders():
                    if k.lower() not in ("transfer-encoding", "connection", "content-length"):
                        self.send_header(k, v)
                length = r.getheader("Content-Length") if self.command == "HEAD" else None
                self.send_header("Content-Length", length or str(len(data)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)
                conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = forward

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def data_reads(self):
        """Reads of row or blob bytes: table, cache and system data files, blobs.lance and the
        pack objects under blobs/ (spec 5.1, 5.37). Manifests and transaction files are metadata."""
        return [
            (m, path)
            for m, path in self.requests
            if m in ("GET", "HEAD") and ("/data/" in path or "/blobs.lance/" in path or "/blobs/" in path)
        ]


def test_a_query_waits_for_a_node_runtime_to_connect(tmp_path, monkeypatch):
    """`p.sql` over what only a node holds runs on a node runtime: with none connected (a
    restarted coordinator that its nodes have not rejoined yet) it waits up to the rejoin
    grace for one."""
    import threading
    import time

    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="6000", FG_LOG="info")
    try:
        p = c.project(monkeypatch)
        start = time.monotonic()
        with pytest.raises(Exception, match="no node runtime serving project"):
            rows(p, "SELECT count(*) AS x FROM fg.calls")
        assert time.monotonic() - start >= 5.5, "it waited for the grace"
        got = []
        query = threading.Thread(target=lambda: got.append(rows(p, "SELECT count(*) AS x FROM fg.calls")))
        query.start()
        c.node("a")
        query.join(30)
        assert got == [[{"x": 0}]]
    finally:
        c.close()


def test_the_coordinator_reads_no_table_or_blob_bytes(tmp_path, monkeypatch, module, s3_store):
    """Uploads, `p.sql` and `p.get` run on a node runtime; the coordinator, whose object
    store is behind a counting proxy, reads none of their bytes."""
    direct = os.environ["AWS_ENDPOINT_URL"]
    proxy = CountingProxy(direct)
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a", AWS_ENDPOINT_URL=direct)
        m = module(
            """
            from typing import Iterable

            def total(rows: Iterable[dict]) -> int:
                return sum(r["x"] for r in rows)
            """
        )
        p = c.project(monkeypatch)
        p.table("warm", [{"id": "0", "x": 0}])
        data = os.urandom(1 << 16)
        (tmp_path / "f.bin").write_bytes(data)
        proxy.requests.clear()
        files = p.table("files", [{"id": "a", "f": tmp_path / "f.bin", "x": 1}])
        h = rows(p, "SELECT f FROM files")[0]["f"]
        assert p.get(h).read_bytes() == data
        assert p.get(files.f)[0].read_bytes() == data
        assert proxy.data_reads() == [], proxy.data_reads()
        assert any(path.endswith(".manifest") for _, path in proxy.requests), "the proxy saw the coordinator"
        total = fg.op(m.total)(files)
        job = p.run(total).wait(120)
        assert job.status == "succeeded", job._error
        proxy.requests.clear()
        assert p.get(total) == 1
        assert proxy.data_reads() == [], proxy.data_reads()
    finally:
        c.close()


def test_a_node_writes_only_table_data_files(tmp_path, monkeypatch, module, counter, s3_store):
    """Cache entries, `fg.calls` records and the op cache's index reach the store through the
    coordinator (small parts ride the publish inline, it writes manifests and inline parts);
    a node runtime PUTs its tables' data files (base and op files) and blob packs only
    (spec §1 "Data paths", 5.1)."""
    proxy = CountingProxy(os.environ["AWS_ENDPOINT_URL"])
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a", AWS_ENDPOINT_URL=proxy.url)
        m = module(
            """
            def big(x: int) -> str:
                return f"{x}:" + ("a" * 8192)
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": str(i), "x": i, "text": "w"} for i in range(40)])
        t["d"] = fg.op(m.big)(t.x)
        assert p.run(t.d).wait(120).status == "succeeded"
        t.append([{"id": str(i), "x": i, "text": "w"} for i in range(40, 80)])
        job = p.run(t.d).wait(120)
        assert job.status == "succeeded", job._error
        puts = [path for method, path in proxy.requests if method in ("PUT", "POST")]
        other = [
            path for path in puts if not re.search(r"/(tables/[^/]+\.lance/data|blobs/[0-9a-f])/", path)
        ]
        assert puts and other == [], other
        assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE job = ?", [job.id])[0]["n"] > 0
        assert progress(p.run(t.d).wait(120))["big"]["done"] == 0, "every cell a cache hit"
    finally:
        c.close()


def test_edits_write_their_table_data_on_the_coordinator(tmp_path, monkeypatch, s3_store):
    """Edits go to the coordinator, which writes their rows as files and commits them
    (spec 6.17, 9.1; the data node's `append`, `update`, `delete`, `sync_literal` are deleted, 3.33)."""
    direct = os.environ["AWS_ENDPOINT_URL"]
    proxy = CountingProxy(direct)
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a", AWS_ENDPOINT_URL=direct)
        p = c.project(monkeypatch)
        proxy.requests.clear()
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(50)])
        t.append([{"id": "50", "x": 50}])
        t.append([{"id": "0", "x": -1}, {"id": "51", "x": 51}])
        t.update("1", x=-2)
        t.delete("2")
        p.table("nums", [{"id": str(i), "x": i} for i in range(3, 60)])
        data = [(m, path) for m, path in proxy.requests if "/tables/" in path and "/data/" in path]
        assert any(m in ("PUT", "POST") for m, _ in data), data
        assert any(path.endswith(".manifest") for _, path in proxy.requests), "the proxy saw the coordinator"
        got = rows(p, "SELECT _id, x FROM nums ORDER BY _pos")
        assert [(r["_id"], r["x"]) for r in got] == [(str(i), i) for i in range(3, 60)]
        t.append([{"id": "0", "x": 0}])
        assert rows(p, "SELECT count(*) AS n FROM nums")[0]["n"] == 58
        assert [r["_id"] for r in rows(p, "SELECT _id FROM nums ORDER BY _pos")][-1] == "0"
    finally:
        c.close()


def test_a_node_runs_workers_within_its_memory_limit_and_says_why_one_waits(
    cluster, monkeypatch, module, counter, tmp_path
):
    # A 1 GB node. Project A's 512 MB worker runs a job that waits on a gate; project B's
    # 400 MB worker does not fit next to it and waits, and fg.workers says why. Once A's
    # job ends, its idle worker makes room and B's job runs. Workers of one job that cannot
    # fit together, or larger than every node, are planning errors.
    cluster.node("small", args=("--memory", "1GB"))
    gate = tmp_path / "gate"
    m = counted_ops(
        module,
        counter.path,
        extra=f"""
        import os, time
        def held(x: int) -> int:
            while not os.path.exists({str(gate)!r}):
                time.sleep(0.01)
            return x
        """,
    )
    a = cluster.project(monkeypatch)
    ta = a.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    ta["h"] = fg.op(m.held)(ta.x)
    a.worker("holder", ops=["held"], memory="512MB")
    held = a.run(ta.h)
    wait_for(
        lambda: rows(a, "SELECT 1 FROM fg.workers WHERE name = 'holder' AND status = 'running'"),
        what="A's worker",
    )

    b = cluster.project(monkeypatch)
    tb = b.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    tb["d"] = fg.op(m.double)(tb.x)
    b.worker("big", ops=["double"], memory="400MB")
    job = b.run(tb.d)
    wait_for(
        lambda: rows(b, "SELECT reason FROM fg.workers WHERE name = 'big' AND status = 'waiting'"),
        what="B's worker to wait for memory",
    )
    (w,) = rows(b, "SELECT reason FROM fg.workers WHERE name = 'big' AND status = 'waiting'")
    assert w["reason"].startswith("memory: needs 0.4 GB") and "free on small" in w["reason"], w
    gate.touch()
    assert held.wait(120).status == "succeeded", held._error
    assert job.wait(120).status == "succeeded", job._error
    assert rows(b, "SELECT d FROM nums") == [{"d": 2}]

    b.worker("big", ops=["double"], memory="400MB", count=2)
    with pytest.raises(Exception, match=r"workers this job places on small need 0.8 GB.*big \(2 x 400MB\)"):
        b.run(tb.d)
    b.worker("big", ops=["double"], memory="4TB")
    tb.append([{"id": "1", "x": 2, "text": "w"}])
    failed = b.run(tb.d).wait(120)
    assert failed.status == "failed", failed.status
    assert re.search(
        r"big.*memory=4TB is more than the memory limit of every node.*small 1.0 GB", failed._error
    )


def test_the_plan_is_the_same_whatever_mode_the_node_runs_in(tmp_path, monkeypatch):
    """A node's deployment mode is no input to planning: the coordinator's `planned` line
    (op keys, placement) is the same for a `process`, `docker` and `k3s` node. Logged
    before any worker starts, so no container runtime is needed."""
    planned = {}
    for mode in ("process", "docker", "k3s"):
        c = Cluster(tmp_path / mode, FG_LOG="warn,fg_coordinator=info")
        try:
            c.node("h1", args=("--runtime", mode))
            p = c.project(monkeypatch)
            t = p.table("t", [{"id": "a", "x": 1}])
            t["y"] = fg.op(double)(t.x)
            job = p.run(t.y)
            line = re.sub(r"\x1b\[[0-9;]*m", "", c.server.line_containing("planned"))
            planned[mode] = re.search(r"ops=(\S+) placement=(\S+)", line).groups()
            job.cancel()
        finally:
            c.close()
    assert planned["process"] == planned["docker"] == planned["k3s"], planned
    assert planned["process"][0].startswith("double=")


def test_fg_sets_its_memory_settings_and_its_workers_do_not_inherit_them(cluster, monkeypatch, module):
    # An index build of a cache or `_id` column sorts in 512 MB and spills the rest; the
    # debug build's glibc returns large buffers to the system when they are freed.
    cluster.node("h1")
    procs = [cluster.server, *cluster.nodes.values()]
    for proc in procs:
        env = pathlib.Path(f"/proc/{proc.p.pid}/environ").read_bytes().split(b"\0")
        assert b"LANCE_MEM_POOL_SIZE=536870912" in env
        assert b"MALLOC_MMAP_THRESHOLD_=131072" in env
        # It sets them by executing itself again, under its own name.
        assert pathlib.Path(f"/proc/{proc.p.pid}/comm").read_text().strip() == FG.name
    m = module("""
        import os
        def settings(x: int) -> str:
            return ",".join(k for k in ("LANCE_MEM_POOL_SIZE", "MALLOC_MMAP_THRESHOLD_") if k in os.environ)
    """)
    p = cluster.project(monkeypatch)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["s"] = fg.op(m.settings)(t.x)
    j = p.run(t.s).wait(120)
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT s FROM t")[0]["s"] == ""


def test_worker_tokio_runtime_caps_threads(cluster, monkeypatch, module):
    """Each worker's `WorkerLink` uses a small Tokio pool (2 workers, 4 blocking) instead of
    host `nproc`, so containers with many workers never exhaust `pids.max`."""
    cluster.node("h1")
    m = module("""
        import glob
        def fg_threads(x: int) -> int:
            out = 0
            for p in glob.glob("/proc/self/task/*/comm"):
                try:
                    if open(p).read().strip() == "fg-runtime":
                        out += 1
                except OSError:
                    pass
            return out
    """)
    p = cluster.project(monkeypatch)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["n"] = fg.op(m.fg_threads)(t.x)
    j = p.run(t.n).wait(120)
    assert j.status == "succeeded", j._error
    n = rows(p, "SELECT n FROM t")[0]["n"]
    assert 1 <= n <= 6, f"expected <= 6 fg-runtime threads in worker, got {n}"


def test_fg_node_check_lists_what_the_machine_lacks():
    # A fresh machine: before it joins, the node names each missing system dependency.
    broken = subprocess.run(
        [str(FG), "node", "--check"],
        env={**os.environ, "FG_PYTHON": "/nonexistent/python3"},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert broken.returncode == 1, broken
    assert "missing: a Python at /nonexistent/python3" in broken.stdout, broken.stdout
    ok = subprocess.run(
        [str(FG), "node", "--check"],
        env={**os.environ, "FG_PYTHON": sys.executable},
        capture_output=True,
        text=True,
        timeout=60,
    )
    lines = ok.stdout.splitlines()
    assert (
        all(line.startswith("missing: ") for line in lines)
        if ok.returncode
        else lines == ["fg node --check: nothing missing"]
    ), ok


def test_a_node_runs_with_a_large_static_tls_reserve(cluster, monkeypatch, module, counter):
    # The Nov 13 workaround for "cannot allocate memory in static TLS block": with 4 MB of
    # static TLS reserved in every thread's stack, the node overflowed its stacks at start.
    cluster.node("h1", GLIBC_TUNABLES="glibc.rtld.optional_static_tls=4000000")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    t["d"] = fg.op(m.double)(t.x)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert rows(p, "SELECT d FROM nums") == [{"d": 2}]


def test_a_node_keeps_its_caches_within_one_disk_budget(cluster, monkeypatch, module, counter):
    # FG_DISK_CACHE bounds data caches only: an env, which takes minutes to rebuild, stays
    # under a tiny budget while the disk has room, and jobs still run.
    envs = cluster.tmp / "machine-cache" / "envs"
    old = envs / "old"
    old.mkdir(parents=True)
    (old / "lib.so").write_bytes(b"x" * 400_000)
    (old / ".fg-ready").touch()
    hour_ago = time.time() - 3600
    os.utime(old / ".fg-ready", (hour_ago, hour_ago))
    cluster.node("h1", FG_DISK_CACHE="300KB")
    m = counted_ops(module, counter.path)
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1, "text": "w"}])
    t["d"] = fg.op(m.double)(t.x)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert old.exists(), "envs go only when the disk runs low"


def test_warm_worker_reloads_edited_modules_on_new_bundle(cluster, monkeypatch, tmp_path):
    """A warm worker process reused across jobs evicts stale project modules when the bundle changes."""
    cluster.node("h1")
    proj = tmp_path / "proj"
    pkg = proj / "warmpkg"
    ns = pkg / "ns"
    ns.mkdir(parents=True)
    (proj / "pyproject.toml").write_text('[project]\nname = "warmpkg"\nversion = "0.0.1"\n')
    (pkg / "__init__.py").write_text("")
    # `ns` is intentionally a PEP 420 namespace subpackage (no __init__.py).
    logic = ns / "logic.py"
    entry = pkg / "opmod.py"
    logic.write_text('def tag(x: int) -> str:\n    return f"v1:{x}"\n')
    entry.write_text(
        "import os\n"
        "from warmpkg.ns import logic\n"
        "class Runner:\n"
        "    def __call__(self, x: int) -> str:\n"
        '        return f"{os.getpid()}:{logic.tag(x)}"\n'
    )
    monkeypatch.syspath_prepend(str(proj))
    monkeypatch.chdir(proj)
    import importlib

    try:
        opmod = importlib.import_module("warmpkg.opmod")
        p = cluster.project(monkeypatch)
        t = p.table("nums", [{"id": "0", "x": 1}])
        op1 = fg.op(opmod.Runner, name="warm_runner")
        p.worker("io", ops=[op1], count=1)
        t["out"] = op1(t.x)
        j1 = p.run(t.out).wait(120)
        assert j1.status == "succeeded", j1._error
        r1 = rows(p, "SELECT out FROM nums")[0]["out"]
        pid1, ver1, val1 = r1.split(":")
        assert (ver1, val1) == ("v1", "1")

        # Edit helper module on disk and resubmit on the same warm worker process.
        logic.write_text('def tag(x: int) -> str:\n    return f"v2:{x}"\n')
        for k in list(sys.modules):
            if k == "warmpkg" or k.startswith("warmpkg."):
                sys.modules.pop(k, None)
        importlib.invalidate_caches()
        opmod2 = importlib.import_module("warmpkg.opmod")
        p2 = fg.project(p.name, cluster=cluster.address)
        t2 = p2.table("nums")
        op2 = fg.op(opmod2.Runner, name="warm_runner")
        p2.worker("io", ops=[op2], count=1)
        t2["out"] = op2(t2.x)
        j2 = p2.run(t2.out).wait(120)
        assert j2.status == "succeeded", j2._error
        r2 = rows(p2, "SELECT out FROM nums")[0]["out"]
        pid2, ver2, val2 = r2.split(":")
        assert pid2 == pid1, f"expected warm worker reuse ({pid1} vs {pid2})"
        assert (ver2, val2) == ("v2", "1")
    finally:
        for k in list(sys.modules):
            if k == "warmpkg" or k.startswith("warmpkg."):
                sys.modules.pop(k, None)


def test_worker_process_stdin_is_devnull(cluster, monkeypatch):
    """Worker processes run with stdin bound to /dev/null so child tools never hit SIGTTIN."""
    cluster.node("h1")
    p = cluster.project(monkeypatch)
    t = p.table("nums", [{"id": "0", "x": 1}])

    def check_stdin(x: int) -> str:
        import os
        import sys

        return f"{os.isatty(0)}:{len(sys.stdin.read())}:{x}"

    t["out"] = fg.op(check_stdin)(t.x)
    j = p.run(t.out).wait(120)
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT out FROM nums") == [{"out": "False:0:1"}]


def test_cancelling_a_blocking_sync_expand_op_frees_worker_for_next_job(p, tmp_path):
    """Cancelling a job stuck inside a blocking 1→N sync op frees its count=1 worker promptly."""
    from collections.abc import Iterator

    started = tmp_path / "started"

    def fetch(kind: str) -> Iterator[dict]:
        import pathlib
        import time

        if kind == "block":
            pathlib.Path(str(started)).touch()
            time.sleep(30)
            yield {"id": "never", "v": 0}
        else:
            yield {"id": "ok", "v": 42}

    fetch_op = fg.op(fetch, name="blocking_fetch", key="id")
    p.worker("solo", ops=[fetch_op], count=1)

    t_a = p.table("in_a", [{"id": "a0", "kind": "block"}])
    out_a = p.table("out_a", fetch_op(t_a.kind))
    t_b = p.table("in_b", [{"id": "b0", "kind": "fast"}])
    out_b = p.table("out_b", fetch_op(t_b.kind))

    job_a = p.run(out_a)
    wait_for(started.exists, 30, "job A to enter the blocking op")
    t0 = time.monotonic()
    job_a.cancel()
    job_b = p.run(out_b)
    assert job_a.wait(15).status == "cancelled"
    assert job_b.wait(15).status == "succeeded", job_b._error
    elapsed = time.monotonic() - t0
    assert elapsed < 15, f"job B was starved by cancelled job A ({elapsed:.1f}s)"
    assert rows(p, "SELECT v FROM out_b") == [{"v": 42}]


def test_completed_expand_pieces_keep_cache_and_errors_across_server_restart(tmp_path, monkeypatch, module):
    """Completed pieces of a 1→N op commit cache entries and fg.errors without waiting on a slow
    earlier piece, so a mid-job coordinator restart preserves cache hits on resume."""
    gate = tmp_path / "gate"
    m = module(
        f"""
        import pathlib, time
        from collections.abc import Iterator

        def slow_first(x: int) -> Iterator[dict]:
            if x == 0:
                deadline = time.monotonic() + 120
                while not pathlib.Path({str(gate)!r}).exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                yield {{"id": "c0", "v": 0}}
            elif x < 0:
                raise ValueError(f"bad row {{x}}")
            else:
                yield {{"id": f"c{{x}}", "v": x * 10}}
        """
    )
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="2000")
    try:
        c.node("h1")
        p = c.project(monkeypatch)
        src = p.table(
            "src",
            [
                {"id": "r0", "x": 0},
                {"id": "r1", "x": 1},
                {"id": "r2", "x": 2},
                {"id": "r3", "x": 3},
                {"id": "r4", "x": -1},
            ],
        )
        op = fg.op(m.slow_first, name="slow_first", key="id")
        out = p.table("out", op(src.x))
        p.worker("io", ops=[op], count=4)
        job = p.run(out)

        def cache_and_errors_ready() -> bool:
            try:
                c_n = rows(p, 'SELECT count(*) AS n FROM "cache:slow_first"')[0]["n"]
            except Exception:
                c_n = 0
            e_n = rows(p, "SELECT count(*) AS n FROM fg.errors WHERE job = ?", [job.id])[0]["n"]
            return c_n >= 3 and e_n >= 1

        wait_for(cache_and_errors_ready, 60, "cache entries and fg.errors to commit while row 0 blocks")
        # Simulate coordinator crash & restart mid-job; cancel old job and rerun cleanly.
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        p2.job(job.id).cancel()
        assert p2.job(job.id).wait(30).status == "cancelled"

        gate.touch()
        src2 = p2.table("src")
        out2 = p2.table("out", op(src2.x))
        p2.worker("io", ops=[op], count=4)
        j2 = p2.run(out2).wait(60)
        assert j2.status == "partial", j2._error
        st = progress(j2)["slow_first"]
        assert st["cached"] == 3, st
        assert st["done"] == 1, st
        assert st["failed"] == 1, st
    finally:
        c.close()


def test_concurrent_jobs_with_different_bundles_on_shared_worker_keep_their_nodes(
    cluster, monkeypatch, tmp_path
):
    """Submitting a second job with a different code bundle to an existing worker running another
    job must not wipe either job's call-site entries (`KeyError: unknown node ...`)."""
    import importlib

    cluster.node("h1")
    proj = tmp_path / "proj"
    pkg = proj / "dualpkg"
    pkg.mkdir(parents=True)
    (proj / "pyproject.toml").write_text('[project]\nname = "dualpkg"\nversion = "0.0.1"\n')
    (pkg / "__init__.py").write_text("")
    gate = tmp_path / "gate"
    started = tmp_path / "started"
    mod_file = pkg / "ops.py"
    mod_file.write_text(
        "import pathlib, time\n"
        "from collections.abc import Iterator\n"
        "TAG = 'v1'\n"
        "def job_a(x: int) -> Iterator[dict]:\n"
        f"    pathlib.Path({str(started)!r}).touch()\n"
        "    deadline = time.monotonic() + 60\n"
        f"    while not pathlib.Path({str(gate)!r}).exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.05)\n"
        "    yield {'id': f'a{x}', 'v': f'{TAG}:{x}'}\n"
        "def job_b(x: int) -> Iterator[dict]:\n"
        "    yield {'id': f'b{x}', 'v': f'{TAG}:{x}'}\n"
    )
    monkeypatch.syspath_prepend(str(proj))
    monkeypatch.chdir(proj)
    try:
        ops1 = importlib.import_module("dualpkg.ops")
        p = cluster.project(monkeypatch)
        op_a = fg.op(ops1.job_a, name="job_a", key="id")
        op_b1 = fg.op(ops1.job_b, name="job_b", key="id")
        ta = p.table("ta", [{"id": "r0", "x": 0}])
        out_a = p.table("out_a", op_a(ta.x))
        p.worker("io_bulk", ops=[op_a, op_b1], count=2)
        ja = p.run(out_a)
        wait_for(started.exists, 30, "job A to start on io_bulk")

        # Edit module so job B has a distinct bundle hash, then submit to the same io_bulk workers.
        mod_file.write_text(mod_file.read_text().replace("TAG = 'v1'", "TAG = 'v2'"))
        for k in list(sys.modules):
            if k == "dualpkg" or k.startswith("dualpkg."):
                sys.modules.pop(k, None)
        importlib.invalidate_caches()
        ops2 = importlib.import_module("dualpkg.ops")
        p2 = fg.project(p.name, cluster=cluster.address)
        op_a2 = fg.op(ops2.job_a, name="job_a", key="id")
        op_b2 = fg.op(ops2.job_b, name="job_b", key="id")
        tb = p2.table("tb", [{"id": f"r{i}", "x": i} for i in range(4)])
        out_b = p2.table("out_b", op_b2(tb.x))
        p2.worker("io_bulk", ops=[op_a2, op_b2], count=2)
        jb = p2.run(out_b)
        assert jb.wait(60).status == "succeeded", jb._error

        gate.touch()
        assert ja.wait(60).status == "succeeded", ja._error
        assert sorted(r["v"] for r in rows(p2, "SELECT v FROM out_b")) == [f"v2:{i}" for i in range(4)]
        assert sorted(r["v"] for r in rows(p2, "SELECT v FROM out_a")) == ["v1:0"]
    finally:
        for k in list(sys.modules):
            if k == "dualpkg" or k.startswith("dualpkg."):
                sys.modules.pop(k, None)
