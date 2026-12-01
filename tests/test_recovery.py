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


def count(p, q: str) -> int:
    return p.sql(f"SELECT count(*) AS n FROM {q}").to_pylist()[0]["n"]


def head(cluster) -> Path:
    return Path(cluster.store, "_catalog", "head.json")


def seq_of(cluster) -> int:
    return json.loads(head(cluster).read_text())["seq"]


def lose_the_host(cluster, *flags: str) -> None:
    """Kills the server, deletes its catalog (a fresh host) and starts it again on the store."""
    cluster.signal("server", signal.SIGKILL)
    for f in Path(cluster.store, "_catalog").glob("catalog.sqlite*"):
        f.unlink()
    cluster.server(*flags)
    restored = Path(cluster.store, "_catalog", "catalog.sqlite")
    assert sqlite3.connect(restored).execute("PRAGMA quick_check").fetchone() == ("ok",)


def owner_token(cluster) -> str:
    env = {k: v for k, v in cluster.env("owner").items() if k != "FG_STORE"}  # `--cluster` names it
    out = subprocess.run([FG, "token", "create", "--owner", "--cluster", cluster.clients, "--json"], check=False,
                         env=env, capture_output=True, text=True, timeout=30)  # fmt: skip
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)["secret"]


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
    job = p.run(t.y).wait(30)
    assert job.status == "succeeded"
    secret = owner_token(cluster)
    cluster.restart("server", "--snapshot-interval", "1h")  # one snapshot as it starts
    wait_until(lambda: head(cluster).exists() and seq_of(cluster) > 1, deadline=20)
    p = cluster.project()
    p.table("t").append(numbers(3, 5))  # a round after the snapshot
    lose_the_host(cluster, "--snapshot-interval", "1h")
    p = cluster.project()
    assert count(p, "t") == 5, "the round after the snapshot is re-adopted"
    jobs = p.sql(f"SELECT status FROM fg.jobs WHERE id = '{job.id}'").to_pylist()
    assert jobs == [{"status": "succeeded"}], "job metadata survives"
    monkeypatch.setenv("FG_TOKEN", secret)
    assert count(fg.project(p.name, cluster=cluster.clients), "t") == 5, "tokens survive"


def test_interrupted_snapshot_upload_keeps_the_previous_head(cluster):
    p = cluster.project()
    p.table("t", numbers(0, 3))
    cluster.restart("server", "--snapshot-interval", "100ms")
    wait_until(lambda: head(cluster).exists() and seq_of(cluster) > 1, deadline=20)  # a snapshot holding t
    snapshots = head(cluster).parent / "snapshots"
    snapshots.chmod(0o555)  # every later upload fails and retries
    try:
        seq = seq_of(cluster)
        catalog = sqlite3.connect(Path(cluster.store, "_catalog", "catalog.sqlite"))
        reserved = "SELECT next FROM counters WHERE name = 'snapshots'"
        wait_until(
            lambda: catalog.execute(reserved).fetchone()[0] > seq + 1, deadline=20
        )  # seq + 1 is uploading
        catalog.close()
        cluster.project().table("t").append(numbers(3, 5))
        lose_the_host(cluster, "--snapshot-interval", "1h")  # the upload dies with the host
        assert seq_of(cluster) == seq
    finally:
        snapshots.chmod(0o755)
    assert count(cluster.project(), "t") == 5
