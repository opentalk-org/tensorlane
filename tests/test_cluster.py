"""`fg server` and `fg node` over TCP+TLS: leases, fencing, node loss and restarts (MVP 2)."""

import os
import pathlib
import signal
import subprocess

import pytest
from conftest import FG, wait_until

import fieldgraph as fg

pytestmark = pytest.mark.cluster_only


def host(x: int) -> str:
    return os.environ.get("FG_HOST", "")


def slow(x: int) -> int:
    import time

    time.sleep(0.05)
    return x * 2


def logged(x: int, log: str) -> int:
    import time

    with open(log, "a") as f:
        f.write(f"{x}\n")
    time.sleep(0.05)
    return x * 2


def numbers(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def rows(p, q: str) -> list[dict]:
    return p.sql(q).to_pylist()


def calls_done(p, job) -> int:
    return rows(p, f"SELECT count(*) AS n FROM fg.calls WHERE job = '{job.id}' AND status = 'succeeded'")[0][
        "n"
    ]


def committed(p) -> int:
    return rows(p, "SELECT count(y) AS n FROM t")[0]["n"]


def holder(p) -> str | None:
    """A node that holds a lease now."""
    return next((r["id"] for r in rows(p, "SELECT id, leases FROM fg.nodes") if r["leases"]), None)


def leased_to(p, node: str) -> bool:
    return any(r["leases"] for r in rows(p, f"SELECT leases FROM fg.nodes WHERE id = '{node}'"))


def test_remote_ops_run_over_tls(p, cluster):
    t = p.table("t", numbers(8))
    t["h"] = fg.op(host)(t.x)
    p.worker("b", ops=["host"], hosts="node-b")
    assert p.run(t.h).wait(60).status == "succeeded"
    assert set(p.get(t.h)) == {"node-b"}
    workers = "SELECT transport FROM fg.workers WHERE host = 'node-b'"
    transports = wait_until(lambda: rows(p, workers), deadline=10)  # fg.workers follows node beats
    assert all(r["transport"] == "tcp+tls" for r in transports), transports
    # Once the cluster has tokens, a node joins only with a node token of its own.
    client, node = cluster.token()["secret"], cluster.token("--node")["secret"]
    joining = cluster.env("node-x", FG_STORE=cluster.store, FG_TOKEN=client)
    refused = subprocess.run(
        [FG, "node", "--connect", cluster.nodes],
        env=joining,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert refused.returncode != 0 and "node token" in refused.stderr, refused.stderr
    joining = cluster.env("node-y", FG_STORE=cluster.store, FG_TOKEN=node)
    cluster.procs["node-y"] = subprocess.Popen([FG, "node", "--connect", cluster.nodes], env=joining)
    wait_until(lambda: rows(p, "SELECT id FROM fg.nodes WHERE id = 'node-y' AND alive"), deadline=30)


def test_killed_node_work_moves_and_rows_commit_once(p, cluster, tmp_path):
    log = str(tmp_path / "runs.log")
    t = p.table("t", numbers(200))
    t["y"] = fg.op(logged)(t.x, log)
    job = p.run(t.y)
    node = wait_until(lambda: committed(p) > 0 and holder(p), deadline=30)
    done = {r["x"] for r in rows(p, "SELECT x FROM t WHERE y IS NOT NULL")}
    cluster.signal(node, signal.SIGKILL)
    assert job.wait(60).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(200)]
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM t")[0] == {"n": 200, "d": 200}
    runs = [int(line) for line in pathlib.Path(log).read_text().split()]
    assert all(runs.count(x) == 1 for x in done), "committed rows were not computed again"


def test_paused_node_is_fenced_and_its_late_publishes_refused(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    node = wait_until(lambda: holder(p), deadline=30)
    cluster.signal(node, signal.SIGSTOP)
    wait_until(
        lambda: not rows(p, f"SELECT alive FROM fg.nodes WHERE id = '{node}'")[0]["alive"], deadline=30
    )
    cluster.signal(node, signal.SIGCONT)
    assert job.wait(60).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM t")[0] == {"n": 200, "d": 200}
    assert p.get(t.y) == [2 * i for i in range(200)]


def test_restarted_node_keeps_its_id_and_the_job_completes(p, cluster):
    t = p.table("t", numbers(100))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    node = wait_until(lambda: committed(p) > 0 and holder(p), deadline=30)
    cluster.restart(node)
    wait_until(
        lambda: rows(p, f"SELECT alive FROM fg.nodes WHERE id = '{node}'") == [{"alive": True}], deadline=30
    )
    assert job.wait(60).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(100)]
    assert sorted(r["id"] for r in rows(p, "SELECT id FROM fg.nodes")) == ["node-a", "node-b"]


def test_cancel_with_a_silent_node_ends_after_the_deadline(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    node = wait_until(lambda: holder(p), deadline=30)
    cluster.signal(node, signal.SIGSTOP)
    job.cancel()
    assert job.wait(30).status == "cancelled"
    cluster.signal(node, signal.SIGCONT)
    wait_until(lambda: not leased_to(p, node), deadline=30)


def test_cancelled_job_never_runs_again_when_its_node_returns(p, cluster, tmp_path):
    log = tmp_path / "runs.log"
    t = p.table("t", numbers(200))
    t["y"] = fg.op(logged)(t.x, str(log))
    job = p.run(t.y)
    node = wait_until(lambda: log.exists() and holder(p), deadline=30)  # computing
    cluster.signal(node, signal.SIGSTOP)
    job.cancel()
    assert job.wait(30).status == "cancelled"
    done, calls = committed(p), calls_done(p, job)
    cluster.signal(node, signal.SIGCONT)
    wait_until(
        lambda: rows(p, f"SELECT alive FROM fg.nodes WHERE id = '{node}'") == [{"alive": True}], deadline=30
    )
    wait_until(lambda: not leased_to(p, node), deadline=30)
    u = p.table("u", numbers(4))
    u["a"], u["b"] = fg.op(slow)(u.x), fg.op(host)(u.x)
    assert p.run(u.a).wait(30).status == "succeeded"  # two whole jobs as sync points
    runs = log.read_text()
    assert p.run(u.b).wait(30).status == "succeeded"
    assert log.read_text() == runs, "the returned node stopped computing the cancelled job"
    assert committed(p) == done, "the fenced gen commits nothing more"
    assert calls_done(p, job) <= calls + 2, "at most the calls in flight at the stop"


def test_coordinator_restart_fails_running_jobs(p, cluster, monkeypatch):
    t = p.table("t", numbers(300))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    made = cluster.token()
    done = wait_until(lambda: committed(p), deadline=30)
    cluster.signal("server", signal.SIGKILL)
    cluster.server()
    monkeypatch.setenv("FG_TOKEN", made["secret"])  # the token survived the restart
    q = fg.project(p.name, cluster=cluster.clients)
    assert q.job(job.id).wait(30).status == "failed"
    assert q.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 300}]
    assert q.sql("SELECT count(y) AS n FROM t").to_pylist()[0]["n"] >= done, "committed outputs stay"


def test_catalog_sql_needs_no_node(p, cluster):
    p.table("t", numbers(3))
    for node in ("node-a", "node-b"):
        cluster.signal(node, signal.SIGKILL)
    assert {r["name"] for r in rows(p, "SELECT name FROM fg.tables")} == {"t"}
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]
    assert rows(p, "SELECT count(*) AS n FROM t") == [{"n": 3}]  # the coordinator reads data for SQL


def test_two_projects_share_one_cluster_and_each_sees_only_its_own(p, cluster):
    other = cluster.project("other")
    t = p.table("t", [{"id": "a", "x": 1}])
    other.table("t", [{"id": "b", "x": 2}, {"id": "c", "x": 3}])
    t["y"] = fg.op(host)(t.x)
    assert p.run(t.y).wait(30).status == "succeeded"
    assert rows(p, "SELECT x FROM t") == [{"x": 1}]
    assert rows(other, "SELECT x FROM t ORDER BY x") == [{"x": 2}, {"x": 3}]
    assert rows(other, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}], "p's job is not other's"


def test_work_goes_only_to_nodes_on_the_cluster_version(p, cluster):
    cluster.signal("node-b", signal.SIGKILL)
    cluster.procs["node-c"] = subprocess.Popen(
        [FG, "node", "--connect", cluster.nodes],
        env=cluster.env("node-c", FG_STORE=cluster.store, FG_VERSION="0.0.1"),
    )
    wait_until(lambda: rows(p, "SELECT version FROM fg.nodes WHERE id = 'node-c'"), deadline=30)
    t = p.table("t", numbers(20))
    t["h"] = fg.op(host)(t.x)
    assert p.run(t.h).wait(60).status == "succeeded"
    assert set(p.get(t.h)) == {"node-a"}


def test_unplaceable_worker_fails_only_with_rows_to_compute(p):
    t = p.table("t", numbers(4))
    t["y"] = fg.op(slow)(t.x)
    assert p.run(t.y).wait(60).status == "succeeded"
    p.worker("nowhere", ops=["slow"], hosts="no-such-node")
    assert p.run(t.y).wait(30).status == "succeeded"  # every row is cached
    t.append([{"id": "new", "x": 9}])
    with pytest.raises(ValueError, match="no-such-node"):
        p.run(t.y)


def test_fg_nodes_show_leases_and_generations(p):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)

    def leases():
        held = []
        for r in rows(p, "SELECT leases FROM fg.nodes"):
            held += r["leases"] or []
        return held

    held = wait_until(leases, deadline=30)
    assert {lease["job"] for lease in held} == {job.id}
    assert all(lease["generation"] and lease["sets"] for lease in held)
    assert job.wait(60).status == "succeeded"
    wait_until(lambda: not leases(), deadline=30)
