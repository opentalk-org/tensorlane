"""`fg server` and `fg node` over TCP+TLS: leases, fencing, node loss and restarts (MVP 2)."""

import os
import signal
import subprocess

import fieldgraph as fg
import pytest
from conftest import FG, wait_until

pytestmark = pytest.mark.cluster_only


def host(x: int) -> str:
    return os.environ.get("FG_HOST", "")


def slow(x: int) -> int:
    import time

    time.sleep(0.05)
    return x * 2


def numbers(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def rows(p, q: str) -> list[dict]:
    return p.sql(q).to_pylist()


def calls_done(p, job) -> int:
    return rows(p, f"SELECT count(*) AS n FROM fg.calls WHERE job = '{job.id}' AND status = 'succeeded'")[0]["n"]


def leased_to(p, node: str) -> bool:
    return any(r["leases"] for r in rows(p, f"SELECT leases FROM fg.nodes WHERE id = '{node}'"))


def test_remote_ops_run_over_tls(p, cluster):
    t = p.table("t", numbers(8))
    t["h"] = fg.op(host)(t.x)
    p.worker("b", ops=["host"], hosts="node-b")
    assert p.run(t.h).wait(60).status == "succeeded"
    assert set(p.get(t.h)) == {"node-b"}
    transports = rows(p, "SELECT transport FROM fg.workers WHERE host = 'node-b'")
    assert transports and all("tls" in r["transport"] for r in transports)
    # A node certificate made for another token is refused.
    other = cluster.env("stranger", FG_TOKEN="not-a-token")
    out = subprocess.run([FG, "sql", "SELECT 1", "--cluster", cluster.clients], env=other, capture_output=True)
    assert out.returncode != 0


def test_killed_node_work_moves_and_rows_commit_once(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: calls_done(p, job) > 0 and leased_to(p, "node-a"), deadline=30)
    committed = rows(p, "SELECT count(y) AS n FROM t")[0]["n"]
    cluster.signal("node-a", signal.SIGKILL)
    assert job.wait(60).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(200)]
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM t")[0] == {"n": 200, "d": 200}
    # Rows committed before the kill were not computed again.
    again = rows(p, f"SELECT sum(rows_out) AS n FROM fg.calls WHERE job = '{job.id}'")[0]["n"]
    assert again <= 200 + (200 - committed)


def test_paused_node_is_fenced_and_its_late_publishes_refused(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: leased_to(p, "node-a"), deadline=30)
    cluster.signal("node-a", signal.SIGSTOP)
    wait_until(lambda: not rows(p, "SELECT alive FROM fg.nodes WHERE id = 'node-a'")[0]["alive"], deadline=30)
    cluster.signal("node-a", signal.SIGCONT)
    assert job.wait(60).status == "succeeded"
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM t")[0] == {"n": 200, "d": 200}
    assert p.get(t.y) == [2 * i for i in range(200)]


def test_restarted_node_keeps_its_id_and_the_job_completes(p, cluster):
    t = p.table("t", numbers(100))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: calls_done(p, job) > 0, deadline=30)
    cluster.restart("node-b")
    wait_until(lambda: rows(p, "SELECT alive FROM fg.nodes WHERE id = 'node-b'") == [{"alive": True}], deadline=30)
    assert job.wait(60).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(100)]
    assert sorted(r["id"] for r in rows(p, "SELECT id FROM fg.nodes")) == ["node-a", "node-b"]


def test_cancel_with_a_silent_node_ends_after_the_deadline(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: leased_to(p, "node-b"), deadline=30)
    cluster.signal("node-b", signal.SIGSTOP)
    job.cancel()
    assert job.wait(30).status == "cancelled"
    cluster.signal("node-b", signal.SIGCONT)
    wait_until(lambda: not leased_to(p, "node-b"), deadline=30)


def test_cancelled_job_never_runs_again_when_its_node_returns(p, cluster):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: leased_to(p, "node-a"), deadline=30)
    cluster.signal("node-a", signal.SIGSTOP)
    job.cancel()
    assert job.wait(30).status == "cancelled"
    done = calls_done(p, job)
    cluster.signal("node-a", signal.SIGCONT)
    wait_until(lambda: rows(p, "SELECT alive FROM fg.nodes WHERE id = 'node-a'") == [{"alive": True}], deadline=30)
    wait_until(lambda: not leased_to(p, "node-a"), deadline=30)
    assert calls_done(p, job) <= done + 2  # at most the calls in flight at the stop


def test_coordinator_restart_fails_running_jobs(p, cluster):
    t = p.table("t", numbers(300))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: calls_done(p, job) > 0, deadline=30)
    cluster.restart("server")
    q = fg.project(p.name, cluster=cluster.clients)
    assert q.job(job.id).wait(30).status == "failed"
    assert q.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 300}]


def test_catalog_sql_needs_no_node(p, cluster):
    p.table("t", numbers(3))
    for node in ("node-a", "node-b"):
        cluster.signal(node, signal.SIGKILL)
    assert {r["name"] for r in rows(p, "SELECT name FROM fg.tables")} == {"t"}
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]
    got = []
    import threading

    reader = threading.Thread(target=lambda: got.append(rows(p, "SELECT count(*) AS n FROM t")), daemon=True)
    reader.start()
    reader.join(1)
    assert not got  # data SQL waits for a node runtime
    cluster.start("node-a")
    wait_until(lambda: got == [[{"n": 3}]], deadline=30)


def test_work_goes_only_to_nodes_on_the_cluster_version(p, cluster):
    cluster.signal("node-b", signal.SIGKILL)
    cluster.procs["node-c"] = subprocess.Popen(
        [FG, "node", "--connect", cluster.nodes], env=cluster.env("node-c", FG_VERSION="0.0.1")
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
    job = p.run(t.y).wait(30)
    assert job.status == "failed"
    assert "no-such-node" in rows(p, f"SELECT error FROM fg.jobs WHERE id = '{job.id}'")[0]["error"]


def test_fg_nodes_show_leases_and_generations(p):
    t = p.table("t", numbers(200))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)

    def leases():
        return [lease for r in rows(p, "SELECT leases FROM fg.nodes") for lease in r["leases"] or []]

    held = wait_until(leases, deadline=30)
    assert {lease["job"] for lease in held} == {job.id}
    assert all(lease["generation"] and lease["sets"] for lease in held)
    assert job.wait(60).status == "succeeded"
    wait_until(lambda: not leases(), deadline=30)
