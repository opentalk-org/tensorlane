"""The control surface (docs/contract/cli.md "Required control surface"); cluster mode except gc,
cancel and progress."""

import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

import pyarrow as pa
import pytest
from conftest import run_script, wait_until
from test_jobs import done_rows, gated_table

import fieldgraph as fg


def numbers(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def slow(x: int) -> int:
    time.sleep(0.05)
    return x * 2


def flaky(x: int, marker: str) -> int:
    if x % 5 == 0 and not os.path.exists(f"{marker}.{x}"):
        raise TimeoutError(f"row {x}")
    if x % 7 == 0 and not os.path.exists(f"{marker}.{x}"):
        raise ValueError(f"row {x}")
    return x


def attempt_log(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{x}\n")
    time.sleep(0.02)
    return os.getpid()


def tmpdir_of(x: int) -> str:
    path = tempfile.gettempdir()  # the call's TMPDIR
    Path(path, "scratch").write_text("x")
    return path


def fg_cli(p, *args: str, check: bool = True, stdin: str | None = None) -> subprocess.CompletedProcess:
    where = {"FG_CLUSTER": p._cluster} if p._cluster else {"FG_STORE": p._store}  # where `p` is
    env = {**os.environ, "FG_PROJECT": p.name, **where}
    out = subprocess.run(
        ["fg", *args], env=env, capture_output=True, text=True, timeout=120, input=stdin, check=False
    )
    assert not check or out.returncode == 0, out.stderr
    return out


def newest_job(p):
    [row] = p.sql("SELECT id FROM fg.jobs ORDER BY submitted DESC LIMIT 1").to_pylist()
    return p.job(row["id"])


def calls(p, job, op: str) -> list[dict]:
    q = f"SELECT call_key, attempt, worker FROM fg.calls WHERE job = '{job.id}' AND op = '{op}'"
    return p.sql(q).to_pylist()


def rows_called(p, job, op: str) -> int:
    """The rows `job`'s calls of `op` computed: a call can take several rows."""
    q = f"SELECT sum(rows_in) AS n FROM fg.calls WHERE job = '{job.id}' AND op = '{op}'"
    return p.sql(q).to_pylist()[0]["n"] or 0


@pytest.mark.cluster_only
def test_fg_cancel_matches_job_cancel(p):
    t = p.table("t", numbers(400))
    t["y"] = fg.op(slow)(t.x)
    job = p.run(t.y)
    wait_until(lambda: p.sql("SELECT count(y) AS n FROM t").to_pylist()[0]["n"] > 0, 60)
    fg_cli(p, "cancel", job.id)
    assert job.wait(60).status == "cancelled"
    done = p.sql("SELECT count(y) AS n FROM t").to_pylist()[0]["n"]
    assert 0 < done < 400, "committed rows stay"
    wait_until(lambda: not p.sql("SELECT * FROM fg.workers WHERE status = 'running'").to_pylist(), 30)


@pytest.mark.cluster_only
def test_fg_retry_reruns_failed_work_only(p, tmp_path):
    marker = str(tmp_path / "fixed")
    t = p.table("t", numbers(30))
    t["y"] = fg.op(flaky, retries=1)(t.x, marker)
    first = p.run(t.y).wait(60)
    assert first.status == "partial"
    failed = {r["_id"] for r in p.sql("SELECT _id FROM fg.errors").to_pylist()}
    for x in range(30):
        Path(f"{marker}.{x}").touch()
    fg_cli(p, "retry", first.id, "--filter", "error_type = 'TimeoutError'")
    retried = newest_job(p).wait(60)
    assert rows_called(p, retried, "flaky") == 6, "--filter retries the TimeoutError rows only"
    fg_cli(p, "retry", first.id, "--only-errors", "--workers", "1")
    job = newest_job(p).wait(60)
    assert job.status == "succeeded"
    assert rows_called(p, job, "flaky") == len(failed) - 6, "done rows hit, only failed rows recompute"
    assert len({c["worker"] for c in calls(p, job, "flaky")}) == 1, "--workers 1 runs one process"
    assert p.get(t.y) == list(range(30))


@pytest.mark.cluster_only
def test_fg_doctor_reports_each_check(p):
    text = fg_cli(p, "doctor").stdout.lower().splitlines()
    checks = ["store", "coordinator", "secret", "tls", "cgroup", "disk", "stale", "orphan"]
    assert len(text) == len(checks), "one line per check"
    for c in checks:
        assert any(c in line for line in text), (c, text)
    assert len(json.loads(fg_cli(p, "doctor", "--json").stdout)) == len(checks), "--json holds the same lines"
    fg_cli(p, "store", "set", "s3://nowhere", "--access-key", "revoked", "--secret-key-stdin", stdin="x")
    bad = fg_cli(p, "doctor", check=False)
    assert bad.returncode != 0 and any("store" in line for line in bad.stdout.lower().splitlines())


def test_fg_cache_gc_reclaims_orphans_only(p, tmp_path, store):
    t = p.table("t", numbers(3))
    t["d"] = fg.op(tmpdir_of)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    dirs = [Path(d) for d in p.get(t.d)]
    assert not any(d.exists() for d in dirs), "each call's TMPDIR goes when its call ends"
    root = dirs[0].parent
    orphan = root / "call-orphan"
    orphan.mkdir()
    (orphan / "junk").write_text("x")
    log = tmp_path / "log"
    t["e"] = fg.op(attempt_log)(t.x, str(log))
    job = p.run(t.e)
    fg_cli(p, "cache", "gc")
    assert not orphan.exists(), "the orphaned call dir goes"
    assert job.wait(60).status == "succeeded", "a running job keeps its dirs and caches"


@pytest.mark.cluster_only
def test_fg_worker_scale_grows_and_drains_without_killing_calls(p, tmp_path):
    log = tmp_path / "attempts"
    t = p.table("t", numbers(600))
    t["w"] = fg.op(attempt_log)(t.x, str(log))
    p.worker("w", ops=[attempt_log], count=2)
    job = p.run(t.w)

    def alive() -> int:
        return len(p.sql("SELECT * FROM fg.workers WHERE name = 'w' AND alive").to_pylist())

    wait_until(lambda: alive() == 2, 60)
    fg_cli(p, "worker", "scale", "w", "4")
    wait_until(lambda: alive() == 4, 60)
    fg_cli(p, "worker", "scale", "w", "1")
    wait_until(lambda: alive() == 1, 60)
    assert job.wait(120).status == "succeeded"
    attempts = log.read_text().split()
    assert sorted(attempts) == sorted(str(i) for i in range(600)), "one attempt per call"
    assert len(set(p.get(t.w))) >= 4, "the grown processes took rows"
    [n] = p.sql("SELECT count(*) AS n, count(DISTINCT _id) AS d FROM t").to_pylist()
    assert n["n"] == n["d"] == 600, "every row commits once"


@pytest.mark.cluster_only
def test_fg_cluster_rm_drains_and_disconnects_a_node(p, tmp_path):
    log = tmp_path / "attempts"
    t = p.table("t", numbers(400))
    t["w"] = fg.op(attempt_log)(t.x, str(log))
    job = p.run(t.w)

    def leases(node: str) -> list:
        q = f"SELECT leases FROM fg.nodes WHERE id = '{node}'"
        return [r["leases"] for r in p.sql(q).to_pylist() if r["leases"]]

    nodes = [r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()]
    victim = wait_until(lambda: next((n for n in nodes if leases(n)), None), 60)
    fg_cli(p, "cluster", "rm", victim)
    assert job.wait(120).status == "succeeded"
    assert sorted(log.read_text().split()) == sorted(str(i) for i in range(400)), "rows commit once"
    alive = lambda: p.sql(f"SELECT alive FROM fg.nodes WHERE id = '{victim}'").to_pylist()
    wait_until(lambda: alive() == [] or not alive()[0]["alive"], 60)
    t["v"] = fg.op(attempt_log, name="after")(t.x, str(log))
    assert p.run(t.v).wait(120).status == "succeeded"
    q = f"SELECT count(*) AS n FROM fg.calls WHERE op = 'after' AND worker LIKE '{victim}%'"
    assert p.sql(q).to_pylist()[0]["n"] == 0, "a removed node gets no new lease"


def alive(pid: int) -> bool:
    stat = Path(f"/proc/{pid}/stat")
    return stat.exists() and stat.read_text().split()[2] != "Z"


@pytest.mark.mvp(5)
def test_cancel_stops_work_and_keeps_committed_rows(p, tmp_path):
    t, _, pids = gated_table(p, tmp_path)
    job = p.run(t.y)
    wait_until(lambda: done_rows(p) >= 5 and pids.exists())
    job.cancel()
    assert job.wait(10).status == "cancelled"
    assert done_rows(p) >= 5
    wait_until(lambda: not any(alive(int(pid)) for pid in pids.read_text().split()))


COUNTS = ("rows_in", "done", "cached", "pending", "failed")
FIELDS = [("op", pa.string()), *[(c, pa.int64()) for c in COUNTS], ("throughput", pa.float64())]
PROGRESS = [*FIELDS, ("workers", pa.int64())]


@pytest.mark.mvp(5)
def test_progress_snapshot_counts_add_up(p, reopen, tmp_path):
    t, gate, _ = gated_table(p, tmp_path, n=20)
    job = p.run(t.y)
    wait_until(lambda: done_rows(p) >= 5)
    snapshot = job.progress()
    first = snapshot.to_pylist()
    gate.touch()
    assert job.wait(10).status == "succeeded"
    assert snapshot.to_pylist() == first
    final = job.progress().to_arrow()
    assert [(f.name, f.type) for f in final.schema] == PROGRESS
    for row in first + final.to_pylist():
        assert row["pending"] == max(0, row["rows_in"] - row["done"] - row["cached"] - row["failed"])
    [row] = final.to_pylist()
    assert row["op"] == "gated" and row["done"] == 20
    script = reopen + f"import json\nprint(json.dumps(p.job({job.id!r}).progress().to_pylist()))\n"
    [other] = json.loads(run_script(script, tmp_path / "attach"))
    assert {k: other[k] for k in COUNTS} == {k: row[k] for k in COUNTS}
