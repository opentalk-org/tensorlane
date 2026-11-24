"""Scale-out on a local cluster (design §7): several `fg node` processes with distinct host
ids share one store; per-row work is split by partition, commits go through per-machine
commit logs, and the coordinator fences stale lease holders."""

import json
import os
import pathlib
import re
import signal
import sqlite3
import subprocess
import time

import pytest

import fieldgraph as fg
from conftest import Cluster, fg_cli, progress, rows, wait_for
from fieldgraph import _native


def partition_of(root: str, count: int = 1024) -> int:
    h = bytes.fromhex(_native.hash_bytes(root.encode()))
    return int.from_bytes(h[:8], "little") % 65536 % count


CATALOG_TABLES = (
    "counters tables table_versions recipes ops jobs calls workers secrets views logs leases collected job_graphs"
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


def drop_catalog(c, p):
    """Empty project `p`'s catalog, as if it were lost."""
    url = c.base.get("FG_CATALOG")
    if url is None:
        for f in (c.tmp / "store" / "local" / p.name).glob("_catalog.sqlite*"):
            f.unlink()
        return
    deletes = [f"DELETE FROM {t} WHERE project = 'local.{p.name}'" for t in CATALOG_TABLES]
    subprocess.run(
        ["psql", url, "-c", "; ".join([*deletes, f"DELETE FROM projects WHERE name = 'local.{p.name}'"])],
        check=True,
    )


@pytest.fixture
def counter(tmp_path):
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


def ops(module, ec, slow_host="", delay=0.0):
    return module(
        f"""
        import json, os, time
        from typing import Iterator

        def note(what, x):
            with open({ec!r}, "a") as f:
                f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID"),
                                    "t": time.time()}}) + "\\n")

        def double(x: int) -> int:
            note("double", x)
            if os.environ.get("FG_HOST_ID") == {slow_host!r}:
                time.sleep({delay})
            return 2 * x

        def parts(text: str) -> Iterator[dict]:
            note("parts", text)
            for i, w in enumerate(text.split()):
                yield {{"w": w, "n": i}}

        def length(w: str) -> int:
            return len(w)
        """
    )


def pipeline(p, m, n):
    t = p.table("nums", [{"id": f"r{i}", "x": i, "text": f"a{i} bb{i}"} for i in range(n)])
    t["d"] = fg.op(m.double)(t.x)
    words = p.table("words", fg.op(m.parts, key=None)(t.text))
    words["len"] = fg.op(m.length)(words.w)
    return t, words


def test_a_table_of_many_fragments_splits_by_fragment(tmp_path, monkeypatch, module, counter):
    # 8 fragments on 2 nodes: each lease reads only its own fragments, so the rows read add
    # up to the table, not twice it, and both nodes compute.
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b"):
            c.node(h)
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": "r0", "x": 0}])
        for k in range(8):
            t.append([{"id": f"r{k}-{i}", "x": 1 + k * 50 + i} for i in range(50)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d).wait(180)
        assert job.status == "succeeded", job._error
        doubled = [e for e in counter() if e["op"] == "double"]
        assert sorted(e["x"] for e in doubled) == list(range(401)), "each row computed once"
        assert {e["host"] for e in doubled} == {"a", "b"}
        read = rows(p, "SELECT sum(read) AS n FROM fg.edges WHERE job = ? AND op = 'double'", [job.id])
        assert read == [{"n": 401}]
    finally:
        c.close()


def test_per_row_work_splits_by_partition_across_nodes(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h)
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t, words = pipeline(p, m, 600)
        job = p.run(t.d, words, words.len).wait(180)
        assert job.status == "succeeded", job._error
        ec = counter()
        doubled = [e for e in ec if e["op"] == "double"]
        assert sorted(e["x"] for e in doubled) == list(range(600)), "each row computed once"
        assert {e["host"] for e in doubled} == {"a", "b", "c"}
        leases = catalog(
            c,
            p,
            "SELECT lo, hi, node, status FROM leases WHERE project = ? AND job = ? AND status = 'done'",
            [job.id],
        )
        assert sorted((lo, hi) for lo, hi, _, _ in leases)[0][0] == 0
        assert sum(hi - lo for lo, hi, _, _ in leases) == 1024
        host_of = {node: node.split("-")[1] for _, _, node, _ in leases}
        for e in doubled:
            part = partition_of(f"r{e['x']}")
            (node,) = [n for lo, hi, n, _ in leases if lo <= part < hi]
            assert host_of[node] == e["host"], "a row runs on the node leasing its partition"
        # A batch call records the partition of its first row.
        batches = rows(p, "SELECT \"partition\" FROM fg.calls WHERE op = 'double' AND job = ?", [job.id])
        assert len({r["partition"] for r in batches}) > 1, batches
        # 1→N children follow their parent: the split ran where its parent row was leased.
        for e in (e for e in ec if e["op"] == "parts"):
            i = int(e["x"].split()[0][1:])
            assert e["host"] == next(x["host"] for x in doubled if x["x"] == i)
        got = rows(p, "SELECT _id, d FROM nums")
        assert len(got) == 600 and all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
        assert rows(p, "SELECT count(*) AS n FROM words WHERE len > 0")[0]["n"] == 1200
    finally:
        c.close()


def test_a_node_leases_again_the_partitions_it_last_ran(tmp_path, monkeypatch, module, counter):
    # Its disk cache likely holds their data (design §7): a tie-breaker, never a condition.
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h)
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t, _ = pipeline(p, m, 600)
        double = fg.op(m.double)
        holders = []
        for refresh in ([], [double]):
            job = p.run(t.d, refresh=refresh).wait(180)
            assert job.status == "succeeded", job._error
            done = catalog(
                c,
                p,
                "SELECT lo, hi, node FROM leases WHERE project = ? AND job = ? AND status = 'done'",
                [job.id],
            )
            holders.append({(lo, hi): node for lo, hi, node in done})
        same = sum(holders[1].get(r) == n for r, n in holders[0].items())
        assert same >= len(holders[0]) * 3 // 4, (same, holders)
    finally:
        c.close()


def test_scale_out_gives_what_one_node_gives(tmp_path, monkeypatch, module, counter):
    results = []
    for n_nodes in (1, 3):
        c = Cluster(tmp_path / f"n{n_nodes}")
        try:
            for i in range(n_nodes):
                c.node(f"h{i}")
            m = ops(module, counter.path)
            p = c.project(monkeypatch)
            t, words = pipeline(p, m, 300)
            assert p.run(t.d, words, words.len).wait(180).status == "succeeded"
            results.append(
                (
                    rows(p, "SELECT _id, _pos, x, d FROM nums ORDER BY _id"),
                    rows(p, "SELECT _id, _pos, _parent, w, len FROM words ORDER BY _id"),
                    sorted((r["name"], r["op_key"]) for r in rows(p, "SELECT name, op_key FROM fg.ops")),
                )
            )
        finally:
            c.close()
    assert results[0] == results[1]


def test_a_partitioned_job_is_leased_again_after_a_coordinator_restart(
    tmp_path, monkeypatch, module, counter
):
    """A restarted coordinator does not know the partition leases it handed out: nodes do
    not report them when they rejoin, and the job is leased again after the rejoin grace."""
    # Node a is slow on purpose: its lease after the restart moves on after FG_HANDOFF_MS.
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="2000", FG_HANDOFF_MS="3000")
    try:
        for h in ("a", "b", "c"):
            c.node(h)
        m = ops(module, counter.path, slow_host="a", delay=0.02)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: len(counter()) > 100, what="rows computed")
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).wait(180).status == "succeeded", p2.job(job.id)._error
        assert rows(p2, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 600
    finally:
        c.close()


def test_partition_count_is_fixed_per_project(tmp_path, monkeypatch):
    c = Cluster(tmp_path, FG_PARTITIONS="256")
    try:
        c.node("a")
        p = c.project(monkeypatch)
        p.table("t", [{"id": "a", "x": 1}])
        assert catalog(c, p, "SELECT value FROM counters WHERE project = ? AND name = 'partitions'") == [
            (256,)
        ]
        c.kill_server()
        c.base["FG_PARTITIONS"] = "512"
        c.start_server()
        with pytest.raises(Exception, match="partition count is fixed"):
            fg.project(p.name, cluster=c.address).table("t", [{"id": "a", "x": 1}])
    finally:
        c.close()


def test_a_slow_node_keeps_its_leases_and_takes_a_small_share(tmp_path, monkeypatch, module, counter):
    # The slow node's leases take ~5 s, longer than the hand-off time, but each commits a
    # log every 200 ms: they are making progress and are not handed off.
    c = Cluster(tmp_path, FG_HANDOFF_MS="1500")
    try:
        for h in ("fast1", "fast2", "slow"):
            c.node(h)
        m = ops(module, counter.path, slow_host="slow", delay=0.05)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(1200)])
        t["d"] = fg.op(m.double)(t.x)
        start = time.monotonic()
        job = p.run(t.d).wait(300)
        took = time.monotonic() - start
        assert job.status == "succeeded", job._error
        moved = catalog(
            c, p, "SELECT node FROM leases WHERE project = ? AND job = ? AND status = 'moved'", [job.id]
        )
        assert moved == []
        ec = counter()
        assert sorted(e["x"] for e in ec if e["op"] == "double") == list(range(1200)), (
            "each row computed once"
        )
        per_host = {h: sum(e["host"] == h for e in ec) for h in ("fast1", "fast2", "slow")}
        assert per_host["slow"] < min(per_host["fast1"], per_host["fast2"]), per_host
        got = rows(p, "SELECT _id, d FROM nums")
        assert len(got) == 1200 and all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
        # A third of the rows on the slow node would take 400 x 50 ms = 20 s.
        assert took < 20, took
    finally:
        c.close()


def test_leases_longer_than_the_hand_off_time_still_end(tmp_path, monkeypatch, module, counter):
    # Every lease takes ~3 s, longer than the hand-off time; a killed node's lease goes
    # back to the queue, and idle nodes must not take it from each other forever.
    c = Cluster(tmp_path, FG_HANDOFF_MS="1000")
    try:
        for h in ("a", "b", "c"):
            c.node(h)
        m = module(
            f"""
            import json, os, time

            def double(x: int) -> int:
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{"host": os.environ.get("FG_HOST_ID")}}) + "\\n")
                time.sleep(0.01)
                return 2 * x
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(900)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: sum(e["host"] == "c" for e in counter()) > 30, what="node c under way")
        c.nodes["c"].kill()
        assert job.wait(120).status == "succeeded", job._error
        got = rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS u FROM nums WHERE d = 2 * x")
        assert got == [{"n": 900, "u": 900}]
    finally:
        c.close()


def test_ddp_ranks_and_by_buckets_run_on_the_processes_of_every_node(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        c.node("a")
        c.node("b")
        m = module(
            f"""
            import json, os
            from typing import Iterable, Iterator

            def note(**kv):
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{**kv, "host": os.environ["FG_HOST_ID"]}}) + "\\n")

            def ranked(rows: Iterable[dict]) -> Iterator[dict]:
                note(rank=os.environ["RANK"], local=os.environ["LOCAL_RANK"])
                yield {{"n": sum(1 for _ in rows)}}

            def firsts(rows: Iterable[dict]) -> Iterator[dict]:
                seen = set()
                for r in rows:
                    if r["k"] not in seen:
                        seen.add(r["k"])
                        note(key=r["k"])
                        yield {{"id": r["k"], "first": r["id"]}}
            """
        )
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"{i:03d}", "k": f"k{i % 30}"} for i in range(90)])
        ranked, firsts = fg.op(m.ranked), fg.op(m.firsts, by="k")
        out = p.table("out", ranked(t))
        first = p.table("first", firsts(t))
        p.worker("ddp", ops=[ranked], count=2, hosts="*")
        p.worker("by2", ops=[firsts], count=2, hosts="*")
        job = p.run(out, first).wait(120)
        assert job.status == "succeeded", job._error
        assert rows(p, "SELECT n FROM out") == [{"n": 45}], "rank 0's yields: its half of the rows"
        ranks = {e["rank"]: (e["host"], e["local"]) for e in counter() if "rank" in e}
        assert ranks == {"0": ("a", "0"), "1": ("b", "0")}, ranks
        keys = [e for e in counter() if "key" in e]
        assert len(keys) == 30 and {e["host"] for e in keys} == {"a", "b"}
        got = rows(p, "SELECT _id, first FROM first ORDER BY _id")
        assert got == sorted(
            ({"_id": f"t:k{i}", "first": f"{i:03d}"} for i in range(30)), key=lambda r: r["_id"]
        )
    finally:
        c.close()


def test_generator_calls_run_on_the_node_their_worker_is_placed_on(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        c.node("a", ["src"])
        c.node("b", ["fit"])
        m = module(
            f"""
            import json, os
            from typing import Iterable, Iterator

            def note(op):
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{"op": op, "host": os.environ["FG_HOST_ID"]}}) + "\\n")

            def numbers() -> Iterator[dict]:
                note("numbers")
                for i in range(20):
                    yield {{"x": i}}

            def running(rows: Iterable[dict]) -> Iterator[dict]:
                note("running")
                n = 0
                for r in rows:
                    n += r["x"]
                    yield {{"n": n}}

            def total(rows: Iterable[dict]) -> int:
                note("total")
                return sum(r["x"] for r in rows)
            """
        )
        p = c.project(monkeypatch)
        numbers, running, total = fg.op(m.numbers), fg.op(m.running), fg.op(m.total)
        src = p.table("src", numbers())
        sums = p.table("sums", running(src))
        whole = total(src)
        p.worker("source", ops=[numbers], hosts="src")
        p.worker("fit", ops=[running, total], hosts="fit")
        job = p.run(src, sums, whole).wait(120)
        assert job.status == "succeeded", job._error
        assert p.get(whole) == sum(range(20))
        assert [r["n"] for r in rows(p, "SELECT n FROM sums ORDER BY _pos")][-1] == sum(range(20))
        hosts = {e["op"]: e["host"] for e in counter()}
        assert hosts == {"numbers": "a", "running": "b", "total": "b"}, hosts
    finally:
        c.close()


def streaming_ops(module, ec, slow=0.0):
    return module(
        f"""
        import json, os, time
        from typing import Iterable, Iterator

        def note(**kv):
            with open({ec!r}, "a") as f:
                f.write(json.dumps({{**kv, "host": os.environ.get("FG_HOST_ID"), "t": time.time()}}) + "\\n")

        def double(x: int) -> int:
            note(op="double", x=x)
            time.sleep({slow})
            return 2 * x

        def consume(rows: Iterable[dict]) -> Iterator[dict]:
            for r in rows:
                note(op="consume", x=r["x"])
                yield {{"x": r["x"], "d": r["d"]}}

        def split(d: int) -> Iterator[dict]:
            note(op="split", x=d)
            yield {{"part": 0, "v": d}}
            yield {{"part": 1, "v": -d}}

        def tag_slowly(rows: Iterable[dict]) -> Iterator[dict]:
            for r in rows:
                if r["x"] % 10 == 0:
                    time.sleep(0.02)
                yield {{"id": r["id"], "x": r["x"]}}

        def numbers(n: int, pause: float = 0.0) -> Iterator[dict]:
            for i in range(n):
                if i % 20 == 0:
                    time.sleep(pause)
                yield {{"id": f"r{{i}}", "x": i}}

        def numbers_in_commits(n: int, k: int, table: str) -> Iterator[dict]:
            import lance

            def rows():
                try:
                    return lance.dataset(table).count_rows()
                except (OSError, ValueError):
                    return 0

            for i in range(n):
                yield {{"id": f"r{{i}}", "x": i}}
                if (i + 1) % k == 0:
                    deadline = time.monotonic() + 120
                    while rows() <= i:
                        assert time.monotonic() < deadline, f"rows to {{i}} not committed"
                        time.sleep(0.01)
        """
    )


def split_job(p, m, n):
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
    double, consume = fg.op(m.double), fg.op(m.consume)
    t["d"] = double(t.x)
    out = p.table("out", consume(t))
    # Three such processes fit no node alone (3 GB nodes): each node runs one.
    p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
    p.worker("trainer", ops=[consume], hosts="trainer")
    return t, out


def test_per_row_rows_stream_from_every_node_into_a_consumer_in_order(tmp_path, monkeypatch, module, counter):
    # Commits come seconds after the rows: the consumer reads them before any is committed.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="5000")
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        t, out = split_job(p, m, 600)
        start = time.time()
        job = p.run(t.d, out).wait(180)
        assert job.status == "succeeded", job._error
        ec = counter()
        doubled = [e for e in ec if e["op"] == "double"]
        assert sorted(e["x"] for e in doubled) == list(range(600)), "each row computed once"
        assert {e["host"] for e in doubled} == {"a", "b", "c"}
        consumed = [e for e in ec if e["op"] == "consume"]
        assert [e["x"] for e in consumed] == list(range(600)), "the consumer reads rows in table order"
        assert {e["host"] for e in consumed} == {"t"}
        assert consumed[0]["t"] - start < 5, "the first row reached the consumer before any commit"
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(600)]
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 600
        leases = catalog(
            c, p, "SELECT lo, hi FROM leases WHERE project = ? AND job = ? AND status = 'done'", [job.id]
        )
        assert len(leases) == 3 and sum(hi - lo for lo, hi in leases) == 1024, leases
    finally:
        c.close()


def test_a_source_and_its_1_to_1_column_in_one_job_split_by_partition(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        source, double, consume = fg.op(m.numbers), fg.op(m.double), fg.op(m.consume)
        t = p.table("nums", source(n=1500))
        t["d"] = double(t.x)
        out = p.table("out", consume(t))
        p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
        p.worker("trainer", ops=[source, consume], hosts="trainer")
        job = p.run(t, out).wait(180)
        assert job.status == "succeeded", job._error
        leases = catalog(
            c, p, "SELECT lo, hi FROM leases WHERE project = ? AND job = ? AND status = 'done'", [job.id]
        )
        assert len(leases) == 3 and sum(hi - lo for lo, hi in leases) == 1024, leases
        ec = counter()
        doubled = [e for e in ec if e["op"] == "double"]
        assert sorted(e["x"] for e in doubled) == list(range(1500)), "each row computed once"
        assert {e["host"] for e in doubled} == {"a", "b", "c"}
        consumed = [e for e in ec if e["op"] == "consume"]
        assert [e["x"] for e in consumed] == list(range(1500)), "the consumer reads rows in table order"
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 1500
    finally:
        c.close()


def test_leases_tailing_a_source_read_each_row_once_across_compactions(
    tmp_path, monkeypatch, module, counter
):
    import lance

    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="50")
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        source, double, consume = fg.op(m.numbers_in_commits), fg.op(m.double), fg.op(m.consume)
        # Each 40 rows wait for their commit: 100 commits of rows, past the 64 that
        # start a compaction, however slow the host.
        n = 4000
        path = str(pathlib.Path(c.store) / "local" / p.name / "tables" / "nums.lance")
        t = p.table("nums", source(n=n, k=40, table=path))
        t["d"] = double(t.x)
        out = p.table("out", consume(t))
        p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
        p.worker("trainer", ops=[source, consume], hosts="trainer")
        job = p.run(t, out).wait(300)
        assert job.status == "succeeded", job._error
        assert sorted(e["x"] for e in counter() if e["op"] == "double") == list(range(n))
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(n)]
        ds = lance.dataset(path)
        versions = [ds.checkout_version(v["version"]) for v in ds.versions()]
        ids = [{f.fragment_id for f in v.get_fragments()} for v in versions]
        rewrote = next(i for i in range(1, len(ids)) if ids[i - 1] - ids[i])
        assert versions[rewrote].count_rows() < n, "a compaction ran while the source still wrote"
    finally:
        c.close()


def test_a_lease_node_lost_while_tailing_a_source_leaves_no_gaps(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="300")
    try:
        nodes = {h: c.node(h, ["cpu"], args=("--memory", "3GB")) for h in ("a", "b", "c")}
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path, slow=0.01)
        p = c.project(monkeypatch)
        source, double, consume = fg.op(m.numbers), fg.op(m.double), fg.op(m.consume)
        t = p.table("nums", source(n=1500, pause=0.05))
        t["d"] = double(t.x)
        out = p.table("out", consume(t))
        p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
        p.worker("trainer", ops=[source, consume], hosts="trainer")
        job = p.run(t, out)
        wait_for(
            lambda: (
                sum(e["op"] == "consume" for e in counter()) > 100
                and sum(e["host"] == "b" for e in counter()) > 50
            ),
            90,
            "rows from node b at the consumer",
        )
        nodes["b"].kill()
        assert rows(p, "SELECT count(*) AS n FROM nums")[0]["n"] < 1500, "the source still writes"
        assert job.wait(240).status == "succeeded", job._error
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 1500
        consumed = [e["x"] for e in counter() if e["op"] == "consume"]
        assert consumed == list(range(1500))
    finally:
        c.close()


def test_a_split_job_leased_again_while_its_source_writes_runs_whole(tmp_path, monkeypatch, module, counter):
    """A job leased again runs its source again, which rewrites the rows it wrote: leases
    tailing the table would read those rows out of table order. It runs on one node."""
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="300", FG_REJOIN_GRACE_MS="2000")
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        home = c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path, slow=0.01)
        p = c.project(monkeypatch)
        source, double, consume = fg.op(m.numbers), fg.op(m.double), fg.op(m.consume)
        t = p.table("nums", source(n=1500, pause=0.2))
        t["d"] = double(t.x)
        out = p.table("out", consume(t))
        p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
        p.worker("trainer", ops=[source, consume], hosts="trainer")
        job = p.run(t, out)
        wait_for(lambda: sum(e["op"] == "consume" for e in counter()) > 100, 90, "rows at the consumer")
        c.kill_server()
        home.kill()
        c.start_server()
        c.node("t2", ["trainer"])
        p2 = fg.project(p.name, cluster=c.address)
        assert rows(p2, "SELECT count(*) AS n FROM nums")[0]["n"] < 1500, "the source still writes"
        assert p2.job(job.id).wait(240).status == "succeeded", p2.job(job.id)._error
        assert rows(p2, "SELECT x, d FROM nums ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        assert rows(p2, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        after = [e for e in counter() if e["op"] == "double" and e["host"] in ("a", "b", "c")]
        assert after, "the per-row op ran on the cpu nodes"
    finally:
        c.close()


def test_a_split_job_runs_its_1_to_n_ops_and_views_on_the_home_node(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        t, out = split_job(p, m, 600)
        split = fg.op(m.split, key=None)
        parts = p.table("parts", split(t.d))
        p.worker("splitter", ops=[split], hosts="trainer", memory="1GB")
        pos = p.view("pos", "SELECT _id, v FROM parts WHERE part = 0")
        job = p.run(t.d, parts, pos, out).wait(180)
        assert job.status == "succeeded", job._error
        ec = counter()
        doubled = [e for e in ec if e["op"] == "double"]
        assert sorted(e["x"] for e in doubled) == list(range(600)), "each row computed once"
        assert {e["host"] for e in doubled} == {"a", "b", "c"}
        assert {e["host"] for e in ec if e["op"] == "split"} == {"t"}
        leases = catalog(
            c, p, "SELECT lo, hi FROM leases WHERE project = ? AND job = ? AND status = 'done'", [job.id]
        )
        assert len(leases) == 3 and sum(hi - lo for lo, hi in leases) == 1024, leases
        got = sorted(r["v"] for r in rows(p, "SELECT v FROM parts"))
        assert got == sorted([2 * i for i in range(600)] + [-2 * i for i in range(600)])
        assert sorted(r["v"] for r in rows(p, "SELECT v FROM pos")) == [2 * i for i in range(600)]
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(600)]
    finally:
        c.close()


def split_consumer(c, p, m, t, counter):
    """Run `consume` over `t` with `double` split across nodes; the `x`s it read, in order."""
    double, consume = fg.op(m.double), fg.op(m.consume)
    t["d"] = double(t.x)
    out = p.table("out", consume(t))
    p.worker("cpu", ops=[double], count=3, hosts="cpu", memory="1GB")
    p.worker("trainer", ops=[consume], hosts="trainer")
    job = p.run(t.d, out).wait(180)
    assert job.status == "succeeded", job._error
    leases = catalog(
        c, p, "SELECT lo, hi FROM leases WHERE project = ? AND job = ? AND status = 'done'", [job.id]
    )
    assert len(leases) == 3, leases
    return [e["x"] for e in counter() if e["op"] == "consume"]


def test_a_split_job_reads_a_source_that_grew_after_a_later_one_in_table_order(
    tmp_path, monkeypatch, module, counter
):
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        a = p.table("a_in", [{"id": f"a{i}", "x": i} for i in range(60)])
        b = p.table("b_in", [{"id": f"b{i}", "x": 1000 + i} for i in range(60)])
        p.table("nums", a)
        t = p.table("nums", b)
        assert p.run(t).wait(180).status == "succeeded"
        a.append([{"id": f"a{i}", "x": i} for i in range(60, 80)])
        assert p.run(t).wait(180).status == "succeeded"
        assert split_consumer(c, p, m, t, counter) == [*range(80), *range(1000, 1060)]
    finally:
        c.close()


def test_a_split_job_reads_in_table_order_after_a_compaction_out_of_id_order(
    tmp_path, monkeypatch, module, counter
):
    import lance

    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        # Eight fragments have the `_id` index and the ninth not yet: the purge rewrites the
        # eight into a fragment whose id follows the ninth's.
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(10)])
        for k in range(1, 9):
            t.append([{"id": f"r{i}", "x": i} for i in range(10 * k, 10 * k + 10)])
        t.delete("r3")
        fg_cli(p, "gc", FG_RETENTION="0")
        ds = lance.dataset(f"{p._runtime.store_uri}/tables/nums.lance")
        firsts = [f.to_table(columns=["_pos"]).column("_pos")[0].as_py() for f in ds.get_fragments()]
        assert firsts != sorted(firsts), "the compaction put the fragments out of id order"
        assert split_consumer(c, p, m, t, counter) == [x for x in range(90) if x != 3]
    finally:
        c.close()


def test_a_split_job_reads_a_by_output_in_table_order(tmp_path, monkeypatch, module, counter):
    import lance

    c = Cluster(tmp_path)
    try:
        for h in ("a", "b", "c"):
            c.node(h, ["cpu"], args=("--memory", "3GB"))
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path)
        p = c.project(monkeypatch)
        events = p.table("events", [{"id": f"r{i:04d}", "x": i, "key": f"k{i % 20}"} for i in range(600)])
        tag = fg.op(m.tag_slowly, by="key")
        run = tag(events)
        t = p.table("tagged", run.of(dict))
        p.worker("tagger", ops=[tag], hosts="trainer")
        job = p.run(run, t).wait(180)
        assert job.status == "succeeded", job._error
        want = [r["x"] for r in rows(p, "SELECT x FROM tagged ORDER BY _pos")]
        assert want != sorted(want)
        ds = lance.dataset(f"{p._runtime.store_uri}/tables/tagged.lance")
        spans = sorted(
            (pos[0], pos[-1])
            for f in ds.get_fragments()
            if (pos := f.to_table(columns=["_pos"]).column("_pos").to_pylist())
        )
        assert any(b[0] <= a[1] for a, b in zip(spans, spans[1:], strict=False)), "no fragments overlap"
        assert split_consumer(c, p, m, t, counter) == want
    finally:
        c.close()


def test_a_killed_producer_leaves_the_consumer_no_duplicates_or_gaps(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="300")
    try:
        nodes = {h: c.node(h, ["cpu"], args=("--memory", "3GB")) for h in ("a", "b", "c")}
        c.node("t", ["trainer"])
        m = streaming_ops(module, counter.path, slow=0.01)
        p = c.project(monkeypatch)
        t, out = split_job(p, m, 1500)
        job = p.run(t.d, out)
        wait_for(
            lambda: (
                sum(e["op"] == "consume" for e in counter()) > 100
                and sum(e["host"] == "b" for e in counter()) > 50
            ),
            90,
            "rows from node b at the consumer",
        )
        nodes["b"].kill()
        assert job.wait(240).status == "succeeded", job._error
        assert rows(p, "SELECT x, d FROM out ORDER BY _pos") == [{"x": i, "d": 2 * i} for i in range(1500)]
        got = rows(p, "SELECT _id, d FROM nums ORDER BY _pos")
        assert len(got) == 1500 and all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
        # The consumer ran once and read each row once, in order, across the kill.
        consumed = [e["x"] for e in counter() if e["op"] == "consume"]
        assert consumed == list(range(1500))
    finally:
        c.close()


def test_a_paused_node_is_fenced_and_its_late_commits_refused(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_HANDOFF_MS="1500", FG_COMMIT_INTERVAL_MS="200")
    try:
        c.node("a")
        # b holds what it computed until its lease ends, so it has commits to make late.
        stopped = c.node("b", FG_COMMIT_INTERVAL_MS="600000", FG_WORKER_IDLE_MS="600000")
        m = ops(module, counter.path, slow_host="b", delay=0.02)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(800)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: any(e["host"] == "b" for e in counter()), what="node b to start a lease")
        os.killpg(stopped.p.pid, signal.SIGSTOP)
        try:
            assert job.wait(120).status == "succeeded", job._error
        finally:
            os.killpg(stopped.p.pid, signal.SIGCONT)
        late = refused_log(stopped)
        # Nothing of b's late log applied, so the log index does not list it.
        assert catalog(c, p, "SELECT count(*) FROM logs WHERE project = ? AND path = ?", (late,)) == [(0,)]
        got = rows(p, "SELECT _id, d FROM nums")
        assert len(got) == 800 and len({r["_id"] for r in got}) == 800
        assert all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
        registered = {path for (path,) in catalog(c, p, "SELECT path FROM logs WHERE project = ?")}
        on_disk = {
            str(f.relative_to(c.tmp / "store" / "local" / p.name))
            for f in (c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog")
        }
        assert registered <= on_disk
    finally:
        c.close()


def test_a_restarted_node_keeps_its_id_and_its_job_computes_every_row(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="200")
    try:
        node_dir = str(tmp_path / "node-a")
        first = c.node("a", FG_NODE_DIR=node_dir)
        m = ops(module, counter.path, slow_host="a", delay=0.01)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        t["d"] = fg.op(m.double)(t.x)
        [before] = [r["id"] for r in rows(p, "SELECT id FROM fg.nodes WHERE alive")]
        job = p.run(t.d)
        wait_for(lambda: len(counter()) > 150, 90, "node a to compute rows")
        first.kill()
        # The coordinator gives a joining node its old id only once the old connection left.
        c.server.line_containing("node left", 30)
        c.node("a", FG_NODE_DIR=node_dir)
        assert job.wait(180).status == "succeeded", job._error
        assert [r["id"] for r in rows(p, "SELECT id FROM fg.nodes WHERE alive")] == [before]
        logs = c.tmp / "store" / "local" / p.name / "logs"
        assert [d.name for d in logs.iterdir()] == [before]
        got = rows(p, "SELECT _id, d FROM nums")
        assert len(got) == 600 and len({r["_id"] for r in got}) == 600
        assert all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
    finally:
        c.close()


def test_each_node_writes_one_log_per_commit_interval(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="1000")
    try:
        c.node("a")
        c.node("b")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        slow = module(
            """
            import time
            def tick(x: int) -> int:
                time.sleep(0.01)
                return x
            """
        )
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        t["d"] = fg.op(m.double)(t.x)
        t["e"] = fg.op(slow.tick)(t.x)
        start = time.monotonic()
        assert p.run(t.d, t.e).wait(180).status == "succeeded"
        seconds = time.monotonic() - start
        logs = c.tmp / "store" / "local" / p.name / "logs"
        per_node = {d.name: len(list(d.glob("*.fglog"))) for d in logs.iterdir()}
        assert set(per_node) and all(n >= 1 for n in per_node.values())
        # One log per interval while committing and the last one: the ends of a node's
        # partition leases wait for its next tick. One more for stale cells sent again.
        [(leases,)] = catalog(c, p, "SELECT count(*) FROM leases WHERE project = ? AND status = 'done'")
        for node, n in per_node.items():
            assert n <= seconds / 1.0 + 3, (node, n, seconds, leases)
        # A lease's writes to one table in one log are one entry (one manifest commit), or
        # one per column of cells.
        for log in logs.glob("*/*.fglog"):
            keys = [(e["job"], e["generation"], e["table"]) for e in log_footer(log)["entries"]]
            assert all(keys.count(k) <= (2 if k[2] == "nums" else 1) for k in keys), (log.name, keys)
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x AND e = x")[0]["n"] == 600
    finally:
        c.close()


def test_lease_ends_wait_for_the_nodes_next_log(tmp_path, monkeypatch, module, counter):
    # No tick is due within the run: a node writes a log when it has no next lease, or when
    # three of its leases ended since its last log, not one at the end of every lease.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="600000", FG_HANDOFF_MS="1200000")
    try:
        c.node("a")
        c.node("b")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(4096)])
        t["d"] = fg.op(m.double)(t.x)
        assert p.run(t.d).wait(120).status == "succeeded"
        [(leases,)] = catalog(c, p, "SELECT count(*) FROM leases WHERE project = ? AND status = 'done'")
        logs = sorted((c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"))
        assert leases >= 8 and len(logs) < leases, (leases, [f"{f.parent.name}/{f.name}" for f in logs])
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 4096
        assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE op = 'double'")[0]["n"] > 0
    finally:
        c.close()


def test_waiting_for_a_worker_process_does_not_make_an_op_slow(tmp_path, monkeypatch, module, counter):
    # Each call computes 0.6 s and waits ~1.8 s for the one process (4 batches in flight):
    # only the compute counts against the 2 s interval, so cells wait for the interval.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="2000")
    try:
        c.node("a")
        slow = module(
            """
            import time
            def tick(x: int) -> int:
                time.sleep(0.6)
                return x
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(30)])
        t["e"] = fg.op(slow.tick)(t.x)
        start = time.monotonic()
        assert p.run(t.e).wait(180).status == "succeeded"
        seconds = time.monotonic() - start
        logs = list((c.tmp / "store" / "local" / p.name / "logs").glob("*/*.fglog"))
        assert len(logs) <= seconds / 2.0 + 3, (len(logs), seconds)
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE e = x")[0]["n"] == 30
    finally:
        c.close()


def test_lease_clocks_pause_while_the_coordinator_is_stopped(tmp_path, monkeypatch, module, counter):
    # A lease takes ~3 s, less than the hand-off time; the stop lasts longer than it.
    handoff = 4.0
    c = Cluster(tmp_path, FG_HANDOFF_MS=str(int(handoff * 1000)))
    try:
        c.node("a")
        c.node("b")
        m = ops(module, counter.path)
        slow = module(
            """
            import time
            def tick(x: int) -> int:
                time.sleep(0.01)
                return x
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(300)])
        t["d"] = fg.op(m.double)(t.x)
        t["e"] = fg.op(slow.tick)(t.x)
        job = p.run(t.d, t.e)
        wait_for(lambda: len(counter()) > 20, what="leases under way")
        os.killpg(c.server.p.pid, signal.SIGSTOP)
        stat = pathlib.Path(f"/proc/{c.server.p.pid}/stat")
        stopped = wait_for(
            lambda: stat.read_text().rsplit(")", 1)[1].split()[0] == "T" and time.monotonic(),
            what="the coordinator stopped",
        )
        wait_for(
            lambda: time.monotonic() - stopped > handoff + 2, what="a stop longer than the hand-off time"
        )
        os.killpg(c.server.p.pid, signal.SIGCONT)
        assert job.wait(180).status == "succeeded", job._error
        states = [
            s for (s,) in catalog(c, p, "SELECT status FROM leases WHERE project = ? AND job = ?", [job.id])
        ]
        assert states and set(states) == {"done"}, states
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x AND e = x")[0]["n"] == 300
    finally:
        c.close()


def test_a_downstream_op_reads_rows_before_they_are_committed(tmp_path, monkeypatch, module, counter):
    # Commits wait 60 s; the second op must see each row long before that.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="60000")
    try:
        c.node("a")
        m = module(
            f"""
            import json, time

            def note(what, x):
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{"op": what, "x": x, "t": time.time()}}) + "\\n")

            def first(x: int) -> int:
                note("first", x)
                return x + 1

            def second(y: int) -> int:
                note("second", y)
                return y * 10
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(200)])
        t["y"] = fg.op(m.first)(t.x)
        t["z"] = fg.op(m.second)(t.y)
        start = time.time()
        assert p.run(t.y, t.z).wait(120).status == "succeeded"
        ec = counter()
        done_first = {e["x"]: e["t"] for e in ec if e["op"] == "first"}
        done_second = {e["x"] - 1: e["t"] for e in ec if e["op"] == "second"}
        lags = [done_second[x] - done_first[x] for x in done_first]
        assert max(lags) < 5, max(lags)
        first_log = catalog(c, p, "SELECT min(time) FROM logs WHERE project = ?")[0][0] / 1e6
        assert all(t_ < first_log for t_ in done_second.values()), "row r went downstream before any commit"
        assert first_log - start > 0  # a log was written (at the end of the job)
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE z = (x + 1) * 10")[0]["n"] == 200
    finally:
        c.close()


def test_outside_readers_see_rows_once_their_log_is_built(tmp_path, monkeypatch, module, counter):
    # design 8: the second op reads rows as the first makes them; an outside reader of the
    # Lance dataset sees only the versions the coordinator built from commit logs. Rows
    # reach the second op in no set order, so it holds from its 101st row on.
    import lance

    gate = tmp_path / "gate"
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="60000")
    try:
        c.node("a")
        m = module(
            f"""
            import json, os, time

            def first(x: int) -> int:
                return x + 1

            def second(y: int) -> int:
                with open({counter.path!r}, "a") as f:
                    f.write(json.dumps({{"op": "second", "x": y}}) + "\\n")
                with open({counter.path!r}) as f:
                    seen = sum(1 for _ in f)
                deadline = time.monotonic() + 60
                while seen > 100 and not os.path.exists({str(gate)!r}) and time.monotonic() < deadline:
                    time.sleep(0.01)
                return y * 10
            """
        )
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(200)])
        t["y"] = fg.op(m.first)(t.x)
        t["z"] = fg.op(m.second)(t.y)
        job = p.run(t.y, t.z)
        wait_for(lambda: len(counter()) > 100, what="the second op reading rows")
        outside = lance.dataset(
            str(pathlib.Path(c.store) / "local" / p.name / "tables" / "nums.lance")
        ).to_table()
        assert "y" not in outside.column_names or outside["y"].null_count == 200
        gate.touch()
        assert job.wait(120).status == "succeeded", job._error
        outside = lance.dataset(
            str(pathlib.Path(c.store) / "local" / p.name / "tables" / "nums.lance")
        ).to_table()
        assert sorted(outside["y"].to_pylist()) == list(range(1, 201))
    finally:
        c.close()


def test_an_empty_catalog_is_rebuilt_from_the_commit_logs(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        c.node("a")
        c.node("b")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(300)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d).wait(120)
        assert job.status == "succeeded"
        t.append([{"id": "late", "x": 1000}])
        query = f"SELECT _id, d FROM nums FOR VERSION AS OF '{job.id}' ORDER BY _id"
        before = rows(p, query)
        assert len(before) == 300
        for f in (c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"):
            b = f.read_bytes()
            assert int.from_bytes(b[-16:-8], "little") + 16 == len(b), "a built log keeps its footer only"
        c.kill_server()
        drop_catalog(c, p)
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert rows(p2, query) == before
        assert rows(p2, "SELECT status FROM fg.jobs WHERE id = ?", [job.id]) == [{"status": "succeeded"}]
        # The cache entries and fg.calls records the logs carried as rows are in Lance.
        assert rows(p2, "SELECT count(*) AS n FROM fg.calls WHERE job = ?", [job.id])[0]["n"] > 0
        t2 = p2.table("nums")
        t2["d"] = fg.op(m.double)(t2.x)
        assert progress(p2.run(t2.d).wait(120))["double"]["done"] == 1, "only the late row"
        [(logs,)] = catalog(c, p2, "SELECT count(*) FROM logs WHERE project = ?")
        assert logs == len(list((c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog")))
    finally:
        c.close()


def test_a_rebuilt_catalog_keeps_the_code_and_limit_of_each_step(tmp_path, monkeypatch, module):
    """The commit logs carry the code key of each step a job computed and whether it ran
    with limit=: a catalog rebuilt from them tells a step whose code changed, or that holds
    a sample, as the lost catalog did."""
    m = module("def add(x: int) -> int:\n    return x + 1\n")
    c = Cluster(tmp_path)
    try:
        c.node("a")
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(20)])
        t["d"] = fg.op(m.add)(t.x)
        assert p.run(t.d).wait(120).status == "succeeded"
        s = p.table("s", [{"id": f"r{i}", "x": i} for i in range(20)])
        s["d"] = fg.op(m.add)(s.x)
        assert p.run(s.d, limit=5).wait(120).status == "succeeded"
        c.kill_server()
        drop_catalog(c, p)
        c.start_server()

        p2 = fg.project(p.name, cluster=c.address)
        t2, s2 = p2.table("nums"), p2.table("s")
        t2["d"] = fg.op(m.add)(t2.x)
        s2["d"] = fg.op(m.add)(s2.x)
        v = p2.view("v", "SELECT _id, d FROM nums")
        assert p2.run(v).wait(120).status == "succeeded", "the same code is current"
        w = p2.view("w", "SELECT _id, d FROM s")
        with pytest.raises(ValueError, match=r"s\.d: holds the sample of job \S+ \(limit=\)"):
            p2.run(w)
        m = module("def add(x: int) -> int:\n    return x + 2\n")
        t2["d"] = fg.op(m.add)(t2.x)
        with pytest.raises(ValueError, match=r"nums\.d: op 'add' changed since job \S+ computed it"):
            p2.run(v)
    finally:
        c.close()


def footer(f: pathlib.Path) -> dict:
    b = f.read_bytes()
    n = int.from_bytes(b[-16:-8], "little")
    return json.loads(b[-16 - n : -16])


def test_a_log_no_coordinator_built_is_built_by_the_rebuild(tmp_path, monkeypatch, module, counter):
    import lance

    c = Cluster(tmp_path, FG_LOG="warn,fg_coordinator=debug")
    try:
        node = c.node("a")
        m = ops(module, counter.path, slow_host="a", delay=0.01)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(300)])
        t["d"] = fg.op(m.double)(t.x)
        p.run(t.d)
        wait_for(lambda: len(counter()) > 30, what="rows computed")
        logs = c.tmp / "store" / "local" / p.name / "logs"

        def paths(what):
            plain = (re.sub(r"\x1b\[[0-9;]*m", "", ln) for ln in c.server.lines)
            return {re.search(r"path=(\S+)", ln)[1] for ln in plain if what in ln}

        # Stop the coordinator between builds: the node's next log then waits, unbuilt.
        deadline = time.monotonic() + 30
        while True:
            os.kill(c.server.p.pid, signal.SIGSTOP)
            building = paths("building a commit log") - paths("built a commit log into Lance")
            if not building:
                break
            assert time.monotonic() < deadline, building
            os.kill(c.server.p.pid, signal.SIGCONT)
            wait_for(lambda b=building: b <= paths("built a commit log into Lance"), what="the build")
        unbuilt = wait_for(
            lambda: [f for f in logs.rglob("*.fglog") if footer(f)["built"] is None],
            what="a log the coordinator did not build",
        )
        assert len(unbuilt) == 1, unbuilt
        tables = {e["table"] for e in footer(unbuilt[0])["entries"] if e["rows"] > 0}
        assert {"nums", "cache:double"} <= tables, tables
        c.kill_server()
        node.p.kill()
        drop_catalog(c, p)
        (c.tmp / "state" / "jobs.json").unlink()
        c.start_server()
        c.node("b")
        p2 = fg.project(p.name, cluster=c.address)
        # The catalog keeps no recipes: the client's definition reads the column.
        t2 = p2.table("nums")
        t2["d"] = fg.op(m.double)(t2.x)

        def logged(table):
            return sum(
                e["rows"]
                for f in logs.rglob("*.fglog")
                for e, b in zip(footer(f)["entries"], footer(f)["built"], strict=True)
                if e["table"] == table and "Applied" in b
            )

        # Every row the logs hold is in Lance once: the unbuilt log's too.
        n = rows(p2, "SELECT count(d) AS n, count(DISTINCT _id) AS i FROM nums")[0]
        built = footer(unbuilt[0])["built"]
        assert built and all("Applied" in b for b in built), built
        assert n["n"] == logged("nums") and n["i"] == 300, (n, logged("nums"))
        cache = lance.dataset(str(c.tmp / "store" / "local" / p.name / "cache" / "double.lance")).to_table()
        assert cache.num_rows == logged("cache:double") == n["n"], (cache.num_rows, n)
        job = p2.run(t2.d).wait(120)
        assert job.status == "succeeded", job._error
        assert progress(job)["double"]["done"] == 300 - n["n"], "the rebuilt rows are hits"
        assert rows(p2, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 300
    finally:
        c.close()


def test_cells_of_several_columns_in_one_log_are_never_stale_against_each_other(
    tmp_path, monkeypatch, module
):
    # Eight stored columns of one table computed at once: each log carries cells of several
    # of them, prepared on one version. Their first cells add the columns after the log's
    # prepared cells, so no entry of a log is stale against another of the same log.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="100")
    try:
        c.node("a")
        m = module(
            """
            import time
            def score(x: int) -> dict:
                time.sleep(0.002)
                return {"v": x, "s": str(x)}
            """
        )
        p = c.project(monkeypatch)
        t = p.table("clips", [{"id": f"r{i}", "x": i} for i in range(1500)])
        cols = [f"m{k}" for k in range(8)]
        for col in cols:
            t[col] = fg.op(m.score, name=col)(t.x)
        job = p.run(*(t[col] for col in cols)).wait(120)
        assert job.status == "succeeded", job._error
        logs = c.tmp / "store" / "local" / p.name / "logs"
        stale = [
            (f.name, e.get("columns"), b["Stale"][:200])
            for f in logs.rglob("*.fglog")
            for e, b in zip(log_footer(f)["entries"], log_footer(f)["built"], strict=True)
            if "Stale" in b
        ]
        assert not stale, stale
        assert not [ln for ln in c.server.lines if "under stale leases" in ln]
        where = " AND ".join(f"{col}['v'] = x" for col in cols)
        assert rows(p, f"SELECT count(*) AS n FROM clips WHERE {where}")[0]["n"] == 1500
    finally:
        c.close()


def test_set_based_views_and_system_records_commit_through_the_logs(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        c.node("a")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i, "k": f"k{i % 3}"} for i in range(30)])
        t["d"] = fg.op(m.double)(t.x)
        per_k = p.view("per_k", "SELECT k AS _id, sum(x) AS s FROM nums GROUP BY k")
        job = p.run(t.d, per_k).wait(120)
        assert job.status == "succeeded"
        # Readable as soon as the job ends: the run waits for its system records' log.
        assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE job = ?", [job.id])[0]["n"] > 0
        assert sorted(r["s"] for r in rows(p, "SELECT s FROM per_k")) == [135, 145, 155]
        kinds = set()
        for f in (c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"):
            b = f.read_bytes()
            n = int.from_bytes(b[-16:-8], "little")
            kinds |= {(e["table"], e["kind"]) for e in json.loads(b[-16 - n : -16])["entries"]}
        assert ("per_k", "prepared") in kinds
        assert ("fg.calls", "append") in kinds
    finally:
        c.close()


def test_small_blobs_are_packed_one_fragment_per_commit(tmp_path, monkeypatch, module):
    import lance

    c = Cluster(tmp_path)
    try:
        c.node("a")
        c.node("b")
        m = module(
            """
            import pathlib, tempfile

            def blob(x: int) -> pathlib.Path:
                f = pathlib.Path(tempfile.mkdtemp()) / "b.bin"
                f.write_bytes(x.to_bytes(8, "little") * 128)  # 1 KB, distinct per row
                return f
            """
        )
        p = c.project(monkeypatch)
        n = 10_000
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
        t["f"] = fg.op(m.blob)(t.x)
        job = p.run(t.f).wait(600)
        assert job.status == "succeeded", job._error
        store = c.tmp / "store" / "local" / p.name
        logs = len(list((store / "logs").rglob("*.fglog")))
        blobs = lance.dataset(str(store / "blobs.lance"))
        packs = len(blobs.get_fragments())
        # One more pack than logs: the client's code bundle, settled before the job starts.
        assert 1 <= packs <= logs + 1, f"{packs} packs for {logs} commit logs"
        got = {r["x"]: r["f"] for r in rows(p, "SELECT x, f FROM nums")}
        hashes = {h.hex() for h in blobs.to_table(columns=["hash"]).column("hash").to_pylist()}
        assert set(got.values()) <= hashes and len(hashes) == blobs.count_rows(), "each once"
        # Every row's blob is fetchable by its hash, through the reading contract.
        for x in (0, 1, 4321, n - 1):
            h = got[x]
            row = blobs.to_table(columns=["hash"], filter=f"hash = X'{h}'", with_row_address=True)
            [b] = blobs.take_blobs("bytes", addresses=row["_rowaddr"].to_pylist())
            assert b.read() == x.to_bytes(8, "little") * 128
    finally:
        c.close()


# Simulated machines (benches/cluster_sim.py): each node runtime on its own network, disk,
# /dev/shm, host name and cores, with S3 and Postgres across the shaped network.

SIM_OPS = """
import json, os, pathlib, tempfile, time
from typing import Iterable, Iterator

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def double(x: int) -> int:
    note("double", x)
    if os.environ.get("FG_HOST_ID"):
        time.sleep({delay})
    return 2 * x

def parts(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {{"w": w, "n": i}}

def length(w: str) -> int:
    return len(w)

def first_per_key(rows: Iterable[dict]) -> Iterator[dict]:
    seen = set()
    for r in rows:
        if r["k"] not in seen:
            seen.add(r["k"])
            yield {{"id": r["k"], "first": r["id"]}}

def make(x: int) -> pathlib.Path:
    f = pathlib.Path(tempfile.mkdtemp()) / f"{{x}}.bin"
    f.write_bytes(bytes([x % 256]) * 4096)
    return f

def size(f: pathlib.Path) -> int:
    note("size", str(f))
    return f.stat().st_size
"""


def sim_ops(module, ec, delay=0.0):
    return module(SIM_OPS.format(ec=ec, delay=delay))


def sim_pipeline(p, m, n):
    t = p.table("nums", [{"id": f"r{i}", "x": i, "k": f"k{i % 37}", "text": f"a{i} bb{i}"} for i in range(n)])
    t["d"] = fg.op(m.double)(t.x)
    words = p.table("words", fg.op(m.parts, key=None)(t.text))
    words["len"] = fg.op(m.length)(words.w)
    firsts = p.table("firsts", fg.op(m.first_per_key, by="k")(t))
    return t, words, firsts


SIM_QUERIES = [
    "SELECT _id, _pos, x, k, d FROM nums ORDER BY _id",
    "SELECT _id, _pos, _parent, w, n, len FROM words ORDER BY _id",
    "SELECT _id, _pos, first FROM firsts ORDER BY _id",
    "SELECT name, op_key FROM fg.ops ORDER BY name",
]


def sim_results(p):
    return [p.sql(q).to_arrow().combine_chunks() for q in SIM_QUERIES]


def reference_in_test_mode(tmp_path, m, n):
    p = fg.project(f"t{os.urandom(4).hex()}", store=str(tmp_path / "tm"))
    t, words, firsts = sim_pipeline(p, m, n)
    assert p.run(t.d, words, words.len).wait(300).status == "succeeded"
    assert p.run(firsts).wait(300).status == "succeeded"
    return sim_results(p)


@pytest.mark.sim
def test_sim_four_machines_give_the_tables_test_mode_gives(sim, tmp_path, module, counter):
    m = sim_ops(module, counter.path)
    expected = reference_in_test_mode(tmp_path, m, 1200)
    s = sim(4)
    p = s.project()
    t, words, firsts = sim_pipeline(p, m, 1200)
    job = p.run(t.d, words, words.len).wait(300)
    assert job.status == "succeeded", job._error
    hosts = {e["host"] for e in counter() if e["op"] == "double" and e["host"]}
    assert hosts == {"m1", "m2", "m3", "m4"}, hosts
    job = p.run(firsts).wait(300)
    assert job.status == "succeeded", job._error
    for q, want, got in zip(SIM_QUERIES, expected, sim_results(p), strict=True):
        assert got.equals(want), q


def sim_rows_are_right(p, n):
    got = rows(
        p, "SELECT count(*) AS n, count(DISTINCT _id) AS u, sum(CAST(d = 2 * x AS INT)) AS ok FROM nums"
    )
    assert got == [{"n": n, "u": n, "ok": n}], got


@pytest.mark.sim
@pytest.mark.parametrize("fault", ["kill", "power_cut"])
def test_sim_a_lost_machine_leases_move_and_rows_commit_once(sim, tmp_path, module, counter, fault):
    """kill -9: the kernel closes the dead node's connections. A power cut: the machine
    drops off the network first, so nothing tells the coordinator; hand-off moves its
    leases."""
    m = sim_ops(module, counter.path, delay=0.01)
    s = sim(4, FG_HANDOFF_MS="2000")
    p = s.project()
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(2000)])
    t["d"] = fg.op(m.double)(t.x)
    job = p.run(t.d)
    wait_for(lambda: sum(e["host"] == "m4" for e in counter()) > 50, what="m4 under way")
    if fault == "power_cut":
        s.machines["m4"].cut()
    s.machines["m4"].kill()
    assert job.wait(300).status == "succeeded", job._error
    sim_rows_are_right(p, 2000)
    ref = fg.project(f"t{os.urandom(4).hex()}", store=str(tmp_path / "tm"))
    rt = ref.table("nums", [{"id": f"r{i}", "x": i} for i in range(2000)])
    rt["d"] = fg.op(m.double)(rt.x)
    assert ref.run(rt.d).wait(300).status == "succeeded"
    q = "SELECT _id, _pos, x, d FROM nums ORDER BY _id"
    assert p.sql(q).to_arrow().combine_chunks().equals(ref.sql(q).to_arrow().combine_chunks())


def log_footer(path):
    """The JSON footer of a commit log: its length and a magic end the file."""
    body = path.read_bytes()
    n = int.from_bytes(body[-16:-8], "little")
    return json.loads(body[-16 - n : -16])


def refused_log(node, timeout=60.0):
    """The path of a commit log of `node` the coordinator refused, from its log line."""
    line = node.line_containing("the coordinator refused a commit", timeout)
    return re.search(r"path=(\S+)", re.sub(r"\x1b\[[0-9;]*m", "", line)).group(1)


def sim_log_indexed(s, p, path):
    """Whether the log index of the Postgres catalog lists the commit log at `path`."""
    out = s.coord.run(
        "psql",
        "-h",
        "coord",
        "-U",
        "fg",
        "-d",
        "postgres",
        "-tA",
        "-c",
        f"SELECT count(*) FROM logs WHERE project = 'local.{p.name}' AND path = '{path}'",
    )
    return int(out.strip()) > 0


@pytest.mark.sim
@pytest.mark.parametrize("fault", ["partition", "sigstop"])
def test_sim_a_cut_off_or_stopped_machine_is_fenced(sim, module, counter, fault):
    m = sim_ops(module, counter.path, delay=0.01)
    s = sim(3, FG_HANDOFF_MS="2000")
    # m4 holds what it computed until its lease ends, so it has commits to make late.
    late = s.add_machine("m4", FG_COMMIT_INTERVAL_MS="600000", FG_WORKER_IDLE_MS="600000")
    p = s.project()
    t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(2000)])
    t["d"] = fg.op(m.double)(t.x)
    job = p.run(t.d)
    wait_for(lambda: sum(e["host"] == "m4" for e in counter()) > 20, what="m4 under way")
    late.cut(s.coord) if fault == "partition" else late.stop()
    try:
        assert job.wait(300).status == "succeeded", job._error
    finally:
        late.heal() if fault == "partition" else late.cont()
    assert not sim_log_indexed(s, p, refused_log(s.nodes["m4"], 120))
    sim_rows_are_right(p, 2000)


@pytest.mark.sim
def test_sim_blobs_come_from_the_peer_then_from_the_store_when_it_is_cut_off(sim, module, counter):
    m = sim_ops(module, counter.path)
    s = sim(2, FG_LOG="fg_node=info")
    p = s.project()
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(6)])
    make, size = fg.op(m.make), fg.op(m.size)
    t["f"] = make(t.x)
    t["n"] = size(t.f)
    # m1 is home (idle nodes tie, and the first id wins): it reads blobs m2 made.
    p.worker("wa", ops=[make], hosts="m2")
    p.worker("wb", ops=[size], hosts="m1")
    job = p.run(t.f, t.n).wait(120)
    assert job.status == "succeeded", job._error
    assert [r["n"] for r in rows(p, "SELECT n FROM nums ORDER BY _pos")] == [4096] * 6
    assert {e["host"] for e in counter() if e["op"] == "size"} == {"m1"}
    hashes = [r["f"] for r in rows(p, "SELECT f FROM nums")]
    home = s.nodes["m1"]

    def fetched(lines, source):
        return {h for h in hashes for ln in lines if source in ln and h in ln}

    assert fetched(home.lines, "blob from the peer that announced it") == set(hashes)
    assert not fetched(home.lines, "blob from the object store")
    # m2 drops off m1's network (not the coordinator's or the store's), and m1 forgets
    # its copies: the fetch from m2 times out, and the store has every blob.
    s.machines["m2"].cut(s.machines["m1"])
    for h in hashes:
        s.machines["m1"].run("find", str(s.machines["m1"].root), "-name", h, "-delete")
    before = len(home.lines)
    job = p.run(t.n, refresh=[size]).wait(180)
    assert job.status == "succeeded", job._error
    assert fetched(home.lines[before:], "blob from the object store") == set(hashes)
    assert [r["n"] for r in rows(p, "SELECT n FROM nums ORDER BY _pos")] == [4096] * 6


@pytest.mark.sim
def test_sim_a_follow_job_survives_a_coordinator_restart(sim, module, counter):
    m = sim_ops(module, counter.path)
    s = sim(2, FG_REJOIN_GRACE_MS="3000")
    p = s.project()
    src = p.table("src")
    src["d"] = fg.op(m.double)(src.x)
    job = p.run(src, src["d"], follow=True)
    src.append([{"id": "a", "x": 1}])
    wait_for(lambda: rows(p, "SELECT d FROM src") == [{"d": 2}], what="the first row")
    s.kill_server()
    s.start_server()
    p2 = fg.project(p.name, cluster=s.address)
    assert p2.job(job.id).status == "running"
    p2.table("src").append([{"id": "b", "x": 5}])
    wait_for(
        lambda: sorted(r["d"] or 0 for r in rows(p2, "SELECT d FROM src")) == [2, 10],
        what="a row appended after the restart",
    )
    assert sorted(e["x"] for e in counter() if e["op"] == "double") == [1, 5]
    p2.job(job.id).cancel()
    assert p2.job(job.id).wait(60).status == "cancelled"


@pytest.mark.sim
def test_sim_a_ddp_group_spans_two_machines(sim, module, counter):
    m = module(
        f"""
        import json, os
        from typing import Iterable, Iterator

        import torch
        import torch.distributed as dist

        def train(rows: Iterable[dict]) -> Iterator[dict]:
            dist.init_process_group("gloo")
            total = torch.tensor([float(dist.get_rank())])
            dist.all_reduce(total)
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps({{"rank": dist.get_rank(), "host": os.environ["FG_HOST_ID"],
                                     "sum": total.item()}}) + "\\n")
            n = sum(1 for _ in rows)
            dist.destroy_process_group()
            yield {{"n": n, "sum": total.item()}}
        """
    )
    s = sim(2)
    p = s.project()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(20)])
    train = fg.op(m.train, retries=1)
    out = p.table("out", train(t))
    p.worker("ddp", ops=[train], count=2, hosts="*")
    job = p.run(out).wait(180)
    assert job.status == "succeeded", job._error
    ranks = {e["rank"]: e for e in counter()}
    assert sorted(ranks) == [0, 1] and {e["host"] for e in ranks.values()} == {"m1", "m2"}
    assert all(e["sum"] == 1.0 for e in ranks.values()), "gloo all_reduce of 0+1"
    assert rows(p, "SELECT n FROM out") == [{"n": 10}]


def log_entries(c, p) -> list[dict]:
    """Every commit log's entries, in the order the logs were written."""
    out = []
    for f in sorted((c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"), key=lambda f: f.name):
        b = f.read_bytes()
        n = int.from_bytes(b[-16:-8], "little")
        out += json.loads(b[-16 - n : -16])["entries"]
    return out


def test_a_run_ends_with_one_commit_log(tmp_path, monkeypatch, module, counter):
    # No log is due within the run: every stored output's last writes share one log.
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="600000")
    try:
        c.node("a")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(200)])
        t["d"] = fg.op(m.double)(t.x)
        assert p.run(t.d).wait(180).status == "succeeded"
        logs = sorted((c.tmp / "store" / "local" / p.name / "logs").rglob("*.fglog"))
        assert len(logs) == 1, [f.name for f in logs]
        assert {e["table"] for e in log_entries(c, p)} >= {"nums", "cache:double", "fg.calls"}
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")[0]["n"] == 200
    finally:
        c.close()


def test_cells_reach_the_coordinator_as_files_and_system_rows_inline(tmp_path, monkeypatch, module, counter):
    c = Cluster(tmp_path)
    try:
        c.node("a")
        m = ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(50)])
        t["d"] = fg.op(m.double)(t.x)
        assert p.run(t.d).wait(120).status == "succeeded"
        before = len(log_entries(c, p))
        t.append([{"id": f"r{i}", "x": i} for i in range(50, 250)])
        assert p.run(t.d).wait(120).status == "succeeded"
        second = log_entries(c, p)[before:]
        prepared = {e["table"] for e in second if e["kind"] == "prepared" and e["rows"] > 0}
        inline = {e["table"] for e in second if e["kind"] == "append" and e["rows"] > 0}
        # The node runtime writes the table's cells as Lance files and the log names them;
        # the op cache's entries and fg.calls records ride in the log as rows.
        assert prepared == {"nums"}, second
        assert {"cache:double", "fg.calls"} <= inline, second
        got = rows(p, "SELECT count(*) AS n FROM nums WHERE d = 2 * x")
        assert got[0]["n"] == 250
        assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE op = 'double'")[0]["n"] >= 2
    finally:
        c.close()


SIM_DEDUP = """
import json, os, time
from dataclasses import dataclass, field
from typing import Iterable, Iterator


@dataclass
class Seen:
    keys: list = field(default_factory=list)


def note(**kv):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{**kv, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")


def dedup(rows: Iterable[dict], seen: Seen) -> Iterator[object]:
    keys = set(seen.keys)
    note(start=len(keys))
    for i, r in enumerate(rows):
        note(row=r["id"], key=r["k"])
        if os.environ.get("FG_HOST_ID"):
            time.sleep(0.02)
        if r["k"] not in keys:
            keys.add(r["k"])
            yield {{"id": r["k"], "first": r["id"]}}
        if i % 3 == 2:
            yield Seen(sorted(keys))
"""


def sim_dedup(p, m):
    t = p.table("events", [{"id": f"e{i:04d}", "k": f"k{i % 24}"} for i in range(720)])
    dedup = fg.op(m.dedup, by="k", resume="seen", retries=5)
    out = dedup(t, seen=m.Seen())
    firsts = p.table("firsts", out.of(dict))
    p.worker("dedup", ops=[dedup], count=3, hosts="*")
    return p.run(out, firsts)


@pytest.mark.sim
def test_sim_by_buckets_run_on_every_machine_and_move_when_one_dies(sim, tmp_path, module, counter):
    m = module(SIM_DEDUP.format(ec=str(counter.path)))
    ref = fg.project(f"t{os.urandom(4).hex()}", store=str(tmp_path / "tm"))
    assert sim_dedup(ref, m).wait(300).status == "succeeded"
    want = rows(ref, "SELECT _id, first FROM firsts ORDER BY _id")
    open(counter.path, "w").close()
    s = sim(3)
    p = s.project()
    job = sim_dedup(p, m)
    wait_for(lambda: {e["host"] for e in counter() if "row" in e} == {"m1", "m2", "m3"}, 120, "all 3")
    wait_for(lambda: sum(e["host"] == "m3" for e in counter() if "row" in e) > 30, 120, "m3 under way")
    s.machines["m3"].kill()
    assert job.wait(600).status == "succeeded", job._error
    seen = counter()
    on_m3 = {e["key"] for e in seen if "row" in e and e["host"] == "m3"}
    later = {e["key"] for e in seen if "row" in e and e["host"] != "m3"}
    assert on_m3 and on_m3 <= later, "m3's buckets went on elsewhere"
    assert any("start" in e and e["start"] > 0 and e["host"] != "m3" for e in seen), "resumed"
    assert rows(p, "SELECT _id, first FROM firsts ORDER BY _id") == want and len(want) == 24


@pytest.mark.sim
def test_sim_a_ddp_group_restarts_whole_when_a_machine_dies(sim, module, counter):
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

        def train(rows: Iterable[dict], state: State) -> Iterator[State]:
            dist.init_process_group("gloo")
            rank = dist.get_rank()
            with open({counter.path!r}, "a") as f:
                f.write(json.dumps({{"rank": rank, "host": os.environ["FG_HOST_ID"],
                                     "start": state.step}}) + "\\n")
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
    s = sim(3)
    p = s.project()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(160)])
    train = fg.op(m.train, resume="state", retries=5)
    run = train(t, state=m.State(0))
    states = p.table("states", run.of(m.State))
    p.worker("ddp", ops=[train], count=2, hosts="*")
    job = p.run(run, states)
    wait_for(lambda: rows(p, "SELECT count(*) AS n FROM states")[0]["n"] > 0, 180, "a checkpoint")
    first = {e["rank"]: e["host"] for e in counter()}
    assert first == {0: "m1", 1: "m2"}, first
    s.machines["m2"].kill()
    assert job.wait(600).status == "succeeded", job._error
    again = [e for e in counter()][2:]
    assert {e["rank"] for e in again} >= {0, 1} and "m2" not in {e["host"] for e in again}, again
    assert any(e["rank"] == 0 and e["start"] > 0 for e in again), "rank 0 resumed from a checkpoint"
    steps = [r["step"] for r in rows(p, "SELECT step FROM states ORDER BY _pos")]
    assert steps == sorted(set(steps)) and steps[-1] == 80, steps


def test_fg_nodes_show_the_partition_leases_each_node_holds(tmp_path, monkeypatch, module):
    import fcntl

    c = Cluster(tmp_path)
    try:
        for h in ("a", "b"):
            c.node(h)
        m = module(
            """
            import fcntl

            def gated(x: int, gate: str) -> int:
                with open(gate) as f:
                    fcntl.flock(f, fcntl.LOCK_SH)
                return x
            """
        )
        p = c.project(monkeypatch)
        gate = tmp_path / "gate"
        gate.write_text("")
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(1024)])
        t["y"] = fg.op(m.gated)(t.x, gate=str(gate))
        with open(gate) as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            job = p.run(t.y)

            def partition_leases():
                got = rows(p, "SELECT host, leases FROM fg.nodes")
                return {
                    (n["host"], lease["lo"], lease["hi"])
                    for n in got
                    for lease in n["leases"]
                    if lease["job"] == job.id and lease["lo"] is not None
                }

            leases = wait_for(
                lambda: {h for h, _, _ in partition_leases()} == {"a", "b"} and partition_leases()
            )
            assert all(lo < hi for _, lo, hi in leases), leases
        assert job.wait(120).status == "succeeded", job._error
        wait_for(lambda: not partition_leases(), what="the leases of a finished job gone")
    finally:
        c.close()
