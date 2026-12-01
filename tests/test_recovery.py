"""Store ownership and catalog recovery on a cluster (MVP 5): the store lease, snapshots, restore."""

import json
import os
import signal
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from conftest import FG, wait_until, within

import fieldgraph as fg

pytestmark = [pytest.mark.cluster_only, pytest.mark.mvp(5)]


def numbers(lo: int, hi: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(lo, hi)]


def hold(x: int, gate: str) -> int:
    while not os.path.exists(gate):
        time.sleep(0.01)
    return x


def double(x: int) -> int:
    return 2 * x


def triple(x: int) -> int:
    return 3 * x


def logged(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{x}\n")
    return 2 * x


def rows(p, q: str) -> list[dict]:
    return p.sql(q).to_pylist()


def count(p, q: str) -> int:
    return p.sql(f"SELECT count(*) AS n FROM {q}").to_pylist()[0]["n"]


def head(cluster) -> Path:
    return Path(cluster.store, cluster.name, "_catalog", "head.json")  # the project's catalog


def seq_of(cluster) -> int:
    return json.loads(head(cluster).read_text())["seq"]


def lose_the_host(cluster, *flags: str, clean: bool = False) -> None:
    """Kills (or `clean`: stops) the server, deletes its catalog (a fresh host) and starts it again."""
    if clean:
        cluster.procs["server"].send_signal(signal.SIGTERM)
        assert cluster.procs["server"].wait(timeout=20) == 0
    else:
        cluster.signal("server", signal.SIGKILL)
    for f in Path(cluster.store).glob("**/_catalog/catalog.sqlite*"):  # the cluster's and each project's
        f.unlink()
    cluster.server(*flags)
    cluster.rejoin()
    restored = Path(cluster.store, "_catalog", "catalog.sqlite")
    assert sqlite3.connect(restored).execute("PRAGMA quick_check").fetchone() == ("ok",)


def token(cluster, *flags: str, by: str | None = None) -> str:
    """A new token (a client's, or `--owner`, `--node`) made with token `by`: its secret."""
    env = {k: v for k, v in cluster.env("owner").items() if k != "FG_STORE"}  # `--cluster` names it
    if by is not None:
        env["FG_TOKEN"] = by
    cmd = [FG, "token", "create", *flags, "--cluster", cluster.clients, "--json"]
    out = subprocess.run(cmd, check=False, env=env, capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)["secret"]


def owner_token(cluster) -> str:
    """Creates the cluster's first tokens: the owner's (returned) and the nodes' (`node_token`)."""
    owner = token(cluster, "--owner")
    cluster.node_token = token(cluster, "--node", by=owner)
    return owner


def test_second_coordinator_is_refused_with_the_holders_identity(cluster, tmp_path):
    p, gate = cluster.project(), tmp_path / "gate"
    t = p.table("t", numbers(0, 3))
    t["h"] = fg.op(hold)(t.x, str(gate))
    job = p.run(t.h)
    env = cluster.env("other", FG_LISTEN="127.0.0.1:0")
    cmd = [FG, "server", "--store", cluster.store]
    out = subprocess.run(cmd, check=False, env=env, capture_output=True, text=True, timeout=30)
    assert out.returncode != 0
    assert "owned by coordinator" in out.stderr and cluster.clients in out.stderr, out.stderr
    status = p.sql(f"SELECT status FROM fg.jobs WHERE id = '{job.id}'").to_pylist()
    assert status == [{"status": "running"}], "the refused server changed nothing"
    gate.touch()
    assert job.wait(30).status == "succeeded"
    proc = subprocess.Popen([*cmd, "--force-takeover"], env=env, stderr=subprocess.PIPE, text=True)
    try:
        line = within(proc.stderr.readline, deadline=20)
        assert "warning" in line.lower() and "takeover" in line.lower(), line
    finally:
        proc.kill()
        proc.wait(timeout=10)


def test_fresh_host_restores_from_snapshot_and_readopts_newer_rounds(cluster, monkeypatch):
    p = cluster.project()
    t = p.table("t", numbers(0, 3))
    t["y"] = fg.op(double)(t.x)
    p.table("v", numbers(0, 4))
    job = p.run(t.y).wait(30)
    assert job.status == "succeeded"
    owner = owner_token(cluster)
    monkeypatch.setenv("FG_TOKEN", owner)  # tokens survive: no anonymous client from now on
    cluster.restart("server", "--snapshot-interval", "1h")
    p = cluster.project()
    p.sql("SELECT 1")  # the project's catalog opens, and snapshots as it does
    wait_until(
        lambda: head(cluster).exists() and seq_of(cluster) > 1, deadline=20
    )  # every change below is later
    t = p.table("t")
    t.append(numbers(3, 5))
    t["y"] = fg.op(triple)(t.x)  # a new recipe
    late = p.run(t.y).wait(30)
    assert late.status == "succeeded"
    p.table("u", numbers(0, 2))  # a new table
    p.rename("t", "t2")
    p.drop("v")
    p.table("v", numbers(0, 1))  # a dropped name reused
    client = token(cluster, by=owner)  # a token, in no table's manifest
    lose_the_host(cluster, "--snapshot-interval", "1h")
    monkeypatch.setenv("FG_TOKEN", client)
    p = cluster.project()
    names = {r["name"] for r in p.sql("SELECT name FROM fg.tables").to_pylist()}
    assert names == {"t2", "u", "v"}, "creates, renames and drops are replayed"
    assert (count(p, "t2"), count(p, "u"), count(p, "v")) == (5, 2, 1), "rounds after the snapshot re-adopted"
    q = "SELECT op_key FROM fg.recipes WHERE table_name = 't2' AND \"column\" = 'y' AND current"
    triples = "SELECT op_key FROM fg.ops WHERE name = 'triple'"
    assert p.sql(q).to_pylist() == p.sql(triples).to_pylist() != [], "the newer recipe is current"
    jobs = p.sql(f"SELECT id, status FROM fg.jobs WHERE id IN ('{job.id}', '{late.id}') ORDER BY id")
    assert [r["status"] for r in jobs.to_pylist()] == ["succeeded"] * 2, "job rows survive, the later one too"


def test_clean_shutdown_takes_a_snapshot(cluster):
    p = cluster.project()
    t = p.table("t", numbers(0, 3))
    cluster.restart("server", "--snapshot-interval", "1h")
    cluster.project().sql("SELECT 1")  # the project's catalog opens, and snapshots as it does
    wait_until(lambda: head(cluster).exists() and seq_of(cluster) > 1, deadline=20)
    p = cluster.project()
    t = p.table("t")
    t["y"] = fg.op(double)(t.x)
    job = p.run(t.y).wait(30)  # its job record lives only in the catalog
    lose_the_host(cluster, "--snapshot-interval", "1h", clean=True)
    jobs = cluster.project().sql(f"SELECT status FROM fg.jobs WHERE id = '{job.id}'").to_pylist()
    assert jobs == [{"status": "succeeded"}]


def test_interrupted_snapshot_upload_keeps_the_previous_head(cluster):
    p = cluster.project()
    p.table("t", numbers(0, 3))
    cluster.restart("server", "--snapshot-interval", "100ms")
    cluster.project().sql("SELECT 1")
    wait_until(lambda: head(cluster).exists() and seq_of(cluster) > 1, deadline=20)  # a snapshot holding t
    snapshots = head(cluster).parent / "snapshots"
    snapshots.chmod(0o555)  # every later upload fails and retries
    try:
        catalog = sqlite3.connect(Path(cluster.store, cluster.name, "_catalog", "catalog.sqlite"))
        reserved = "SELECT next FROM counters WHERE name = 'snapshots'"
        seq = seq_of(cluster)

        def failing() -> bool:  # seq + 1 is reserved, and no upload begun before chmod can still land
            nonlocal seq
            seq, next_seq = seq_of(cluster), catalog.execute(reserved).fetchone()[0]
            landed = any((snapshots / f"{k}.sqlite.zst").exists() for k in range(seq + 1, next_seq))
            return next_seq > seq + 1 and not landed

        wait_until(failing, deadline=20)
        catalog.close()
        cluster.project().table("t").append(numbers(3, 5))
        lose_the_host(cluster, "--snapshot-interval", "1h")  # the upload dies with the host
        assert seq_of(cluster) == seq
    finally:
        snapshots.chmod(0o755)
    assert count(cluster.project(), "t") == 5


def test_compaction_keeps_hits_order_and_coverage(cluster, tmp_path):
    p, log = cluster.project(), tmp_path / "calls.log"
    t = p.table("t", numbers(0, 4))
    for i in range(1, 12):
        t.append(numbers(4 * i, 4 * i + 4))  # 12 small fragments: worth compacting
    t.delete("5")
    t["y"] = fg.op(logged)(t.x, str(log))
    assert p.run(t.y).wait(60).status == "succeeded"
    order, calls = rows(p, "SELECT _id, y FROM t ORDER BY _pos"), log.read_text()
    # The 8th small fragment brings a compaction, a `compact t` job (before or after the run).
    wait_until(lambda: count(p, "fg.jobs WHERE name = 'compact t' AND status = 'succeeded'") > 0, deadline=60)
    assert rows(p, "SELECT _id, y FROM t ORDER BY _pos") == order, "order and values survive compaction"
    assert {"_id": "5", "y": 10} not in order and count(p, "t WHERE _id = '5'") == 0, (
        "a deleted row stays deleted"
    )
    rerun = p.run(t.y).wait(60)
    assert rerun.status == "succeeded" and log.read_text() == calls, "every cell hits through the new files"
    read = rows(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{rerun.id}' AND op IS NOT NULL")
    assert {r["read"] for r in read} <= {0}, (
        "the rerun reads nothing (a run with every cell a hit has no edges)"
    )
    assert count(p, "t WHERE y IS NULL") == 0, "coverage is remapped to the new fragments"


def test_index_serves_lookups_and_keeps_the_cache(cluster, tmp_path):
    p, log = cluster.project(), tmp_path / "calls.log"
    t = p.table("t", numbers(0, 2000))
    t["y"] = fg.op(logged)(t.x, str(log))
    assert p.run(t.y).wait(60).status == "succeeded"
    calls = log.read_text()
    p.table("t", index=["x", "y"])  # placement: the same definitions
    assert p.run(t.y).wait(60).status == "succeeded"
    assert log.read_text() == calls, "index= is placement: it keeps every cache key"

    # Old rows are indexed with nothing else to do: a `compact t` job builds their runs.
    def plan(where: str) -> str:
        return str(rows(p, f"EXPLAIN ANALYZE SELECT _id FROM t WHERE {where}"))

    wait_until(lambda: all("output_rows=2.00 K" not in plan(w) for w in ("x = 7", "y = 14")), deadline=60)
    for where, n in [("x = 7", 1), ("x IN (3, 1500)", 2), ("y BETWEEN 10 AND 18", 5)]:
        assert count(p, f"t WHERE {where}") == n, where
        assert "output_rows=2.00 K" not in plan(where), f"{where} reads index pages, not all 2,000 rows"
    with pytest.raises(Exception, match="nope"):
        p.table("u", numbers(0, 3), index=["nope"])  # fails at definition, before any work
