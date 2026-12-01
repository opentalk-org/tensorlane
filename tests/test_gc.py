"""Garbage collection: retention, targets, jobs, blobs and dropped columns (docs/tests.md MVP 5)."""

import subprocess
from pathlib import Path

import pytest
from conftest import wait_until

import fieldgraph as fg

pytestmark = pytest.mark.mvp(5)

REPORT = {
    "jobs_collected",
    "jobs_forgotten",
    "versions_removed",
    "bytes_removed",
    "cache_entries_removed",
    "blobs_removed",
    "copies_removed",
    "workers_removed",
    "columns_dropped",
}


@pytest.fixture(autouse=True)
def no_window(monkeypatch):
    """`FG_RETENTION=0` before any project or cluster starts: only what is needed stays."""
    monkeypatch.setenv("FG_RETENTION", "0")


def double(x: int) -> int:
    return x * 2


def triple(x: int) -> int:
    return x * 3


def gated(x: int, gate: str) -> int:
    import os
    import time

    while not os.path.exists(gate):  # held open until the test has collected
        time.sleep(0.01)
    return x + 1


def stamp(x: int) -> int:
    import time

    return time.time_ns()  # a recomputed cell gets a new value


def versions(p, table: str) -> list[int]:
    rows = p.sql("SELECT version FROM fg.versions WHERE table_name = $1 ORDER BY version", [table])
    return [r["version"] for r in rows.to_pylist()]


def test_gc_retention_keeps_latest_pinned_running_and_window(p, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    pinned = p.run(t.d).wait(60)
    pinned.pin()
    kept = versions(p, "t")[-1]  # written by the pinned job
    t.append([{"id": "b", "x": 2}])
    u = p.table("u", [{"id": "a", "x": 1}])
    u.append([{"id": "b", "x": 2}])
    read = versions(p, "u")[-1]
    u["e"] = fg.op(gated)(u.x, str(tmp_path / "gate"))
    running = p.run(u.e)
    u.append([{"id": "c", "x": 3}])  # the running job still reads version `read`
    t.append([{"id": "c", "x": 3}])
    report = p.gc()
    assert set(report) == REPORT and report["versions_removed"] > 0
    assert kept in versions(p, "t") and versions(p, "t")[-1] > kept
    assert set(versions(p, "t")) <= {kept, versions(p, "t")[-1]}, "the rest of t goes"
    assert read in versions(p, "u"), "a running job's input stays"
    (tmp_path / "gate").touch()
    assert running.wait(60).status == "succeeded"
    assert p.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 3}]


def test_gc_of_a_table_removes_its_old_versions_now(p, monkeypatch):
    monkeypatch.setenv("FG_RETENTION", "7d")  # a target ignores the window
    t = p.table("t", [{"id": "a", "x": 1}])
    first = versions(p, "t")[0]
    t.append([{"id": "b", "x": 2}])
    v = p.table("v", [{"id": "a", "x": 1}])
    pointed = versions(p, "v")[0]
    v.append([{"id": "b", "x": 2}])
    old_v = p.view("old_v", f"SELECT _id, x FROM v FOR VERSION AS OF {pointed}")
    assert p.run(old_v).wait(60).status == "succeeded"  # stored: its SQL now pins `pointed`
    p.gc("t")
    p.gc("v")
    with pytest.raises(fg.VersionGone, match=f"version {first} of table t"):
        p.sql(f"SELECT x FROM t FOR VERSION AS OF {first}").to_pylist()
    assert p.sql("SELECT x FROM t ORDER BY _pos").to_pylist() == [{"x": 1}, {"x": 2}]
    assert pointed in versions(p, "v"), "a stored view points into it"
    assert p.sql("SELECT x FROM old_v").to_pylist() == [{"x": 1}]


def test_drop_and_gc_of_a_job(p, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    old = p.run(t.d).wait(60)
    t["d"] = fg.op(triple)(t.x)
    latest = p.run(t.d).wait(60)
    with pytest.raises(Exception, match=latest.id):
        p.drop(latest.id)  # t's latest version comes from it
    u = p.table("u", [{"id": "a", "x": 1}])
    u["e"] = fg.op(gated)(u.x, str(tmp_path / "gate"))
    running = p.run(u.e)
    with pytest.raises(Exception, match=running.id):
        p.drop(running.id)
    (tmp_path / "gate").touch()
    assert running.wait(60).status == "succeeded"
    written = [v for v in versions(p, "t") if v != versions(p, "t")[-1]]
    p.drop(old.id)
    jobs = {r["id"] for r in p.sql("SELECT id FROM fg.jobs").to_pylist()}
    assert old.id not in jobs and latest.id in jobs
    assert not p.sql("SELECT * FROM fg.calls WHERE job = $1", [old.id]).to_pylist()
    report = p.gc(old.id)
    assert report["versions_removed"] >= 1
    assert not set(written) & set(versions(p, "t")[:-1])
    with pytest.raises(fg.VersionGone):
        p.sql(f"SELECT d FROM t FOR VERSION AS OF '{old.id}'").to_pylist()
    assert p.sql("SELECT d FROM t").to_pylist() == [{"d": 3}]


def make(x: int) -> Path:
    import tempfile

    out = Path(tempfile.mkdtemp()) / f"b{x}.bin"
    out.write_bytes(bytes([x]) * 1000)
    return out


def swept(p) -> int:
    """Blobs removed by sweeps until one removes some: a pack goes a grace period after a sweep
    marks it unnamed (the lease deadline)."""
    removed = []
    wait_until(lambda: removed.append(p.gc()["blobs_removed"]) or sum(removed), deadline=60)
    return sum(removed)


def test_gc_keeps_bundles_and_blobs_that_cache_entries_need(p, tmp_path):
    canary = tmp_path / "canary.bin"
    canary.write_bytes(b"c" * 100)
    p.table("c", [{"id": "a", "f": canary}])
    p.drop("c")  # its blob: named by nothing once c's versions go
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["f"] = fg.op(make)(t.x)
    assert p.run(t.f).wait(60).status == "succeeded"
    hashes = [r["f"] for r in p.sql("SELECT f FROM t ORDER BY _pos").to_pylist()]
    t.delete("b")  # b's blob stays named only by the cache entry of its cell
    p.drop("t")
    assert swept(p) == 1, "the canary only: cache entries name both blobs, the job its bundle"
    assert p.get(hashes[1]).read_bytes() == bytes([2]) * 1000
    t = p.table("t", [{"id": "a", "x": 1}])
    t["f"] = fg.op(make)(t.x)
    assert p.run(t.f).wait(60).status == "succeeded"  # the kept bundle and a cache hit
    assert p.sql("SELECT f FROM t").to_pylist() == [{"f": hashes[0]}]
    p.drop("cache:make")
    p.drop("t")
    assert swept(p) == 2, "no entry names them now"


def test_gc_drops_removed_columns_and_their_cells(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(stamp)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    [first] = p.sql("SELECT d FROM t").to_pylist()
    del t["d"]
    report = p.gc()
    assert report["columns_dropped"] == ["t.d"]
    assert p.gc()["columns_dropped"] == [], "dropped once"
    t["d"] = fg.op(double)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    t["d"] = fg.op(stamp)(t.x)  # back to the first recipe: computed again, never another's value
    assert p.run(t.d).wait(60).status == "succeeded"
    [again] = p.sql("SELECT d FROM t").to_pylist()
    assert again["d"] not in (first["d"], 2), "its cells went with the column"


def cli(cluster, project: str, *args: str) -> subprocess.CompletedProcess:
    """`fg ARGS` against the cluster, as its owner, on `project` (cli.md: FG_CLUSTER, FG_PROJECT)."""
    from conftest import FG  # here: workers import this module without the tests' path

    env = cluster.env("owner", FG_CLUSTER=cluster.clients, FG_PROJECT=project)
    return subprocess.run([FG, *args], env=env, capture_output=True, text=True, check=False, timeout=60)


@pytest.mark.cluster_only
def test_fg_gc_and_project_rm_on_a_cluster(p, cluster, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t.append([{"id": "b", "x": 2}])
    out = cli(cluster, p.name, "gc")
    assert out.returncode == 0, out.stderr
    assert len(versions(p, "t")) == 1, "retention 0 on the coordinator keeps the latest only"
    t["e"] = fg.op(gated)(t.x, str(tmp_path / "gate"))
    job = p.run(t.e)
    out = cli(cluster, p.name, "project", "rm", p.name)
    assert out.returncode != 0 and job.id in out.stderr, "refused while a job runs"
    (tmp_path / "gate").touch()
    assert job.wait(60).status == "succeeded"
    assert cli(cluster, p.name, "project", "rm", p.name).returncode == 0
    projects = fg.project("probe", cluster=cluster.clients).sql("SELECT name FROM fg.projects")
    assert p.name not in {r["name"] for r in projects.to_pylist()}
