"""Garbage collection: retention, targets, jobs, blobs and dropped columns (docs/tests.md MVP 5)."""

from pathlib import Path

import pytest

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


def gated(x: int) -> int:
    import os
    import time

    gate = os.environ["GC_GATE"]
    while not os.path.exists(gate):  # held open until the test has collected
        time.sleep(0.01)
    return x + 1


def versions(p, table: str) -> list[int]:
    rows = p.sql("SELECT version FROM fg.versions WHERE table_name = $1 ORDER BY version", [table])
    return [r["version"] for r in rows.to_pylist()]


def test_gc_retention_keeps_latest_pinned_running_and_window(p, tmp_path, monkeypatch):
    monkeypatch.setenv("GC_GATE", str(tmp_path / "gate"))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    pinned = p.run(t.d).wait(60)
    pinned.pin()
    kept = versions(p, "t")[-1]  # written by the pinned job
    t.append([{"id": "b", "x": 2}])
    u = p.table("u", [{"id": "a", "x": 1}])
    u.append([{"id": "b", "x": 2}])
    read = versions(p, "u")[-1]
    u["e"] = fg.op(gated)(u.x)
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
    p.view("old_v", f"SELECT x FROM v FOR VERSION AS OF {pointed}")
    p.gc("t")
    p.gc("v")
    with pytest.raises(fg.VersionGone):
        p.sql(f"SELECT x FROM t FOR VERSION AS OF {first}").to_pylist()
    assert p.sql("SELECT x FROM t ORDER BY _pos").to_pylist() == [{"x": 1}, {"x": 2}]
    assert pointed in versions(p, "v"), "a stored view points into it"
    assert p.sql("SELECT x FROM old_v").to_pylist() == [{"x": 1}]


def test_drop_and_gc_of_a_job(p, tmp_path, monkeypatch):
    monkeypatch.setenv("GC_GATE", str(tmp_path / "gate"))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    old = p.run(t.d).wait(60)
    t["d"] = fg.op(triple)(t.x)
    latest = p.run(t.d).wait(60)
    with pytest.raises(Exception, match=latest.id):
        p.drop(latest.id)  # t's latest version comes from it
    u = p.table("u", [{"id": "a", "x": 1}])
    u["e"] = fg.op(gated)(u.x)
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


def test_gc_keeps_bundles_and_blobs_that_cache_entries_need(p, store):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["f"] = fg.op(make)(t.x)
    assert p.run(t.f).wait(60).status == "succeeded"
    hashes = [r["f"] for r in p.sql("SELECT f FROM t ORDER BY _pos").to_pylist()]
    t.delete("b")  # its blob stays only in the cache entry of b's cell
    p.drop("t")
    p.gc()
    report = p.gc()  # unnamed packs go a sweep after they are marked
    assert report["blobs_removed"] == 0, "the cache entries name both blobs"
    assert p.get(hashes[0]).read_bytes() == bytes([1]) * 1000
    t = p.table("t", [{"id": "a", "x": 1}])
    t["f"] = fg.op(make)(t.x)
    assert p.run(t.f).wait(60).status == "succeeded"
    assert p.sql("SELECT f FROM t").to_pylist() == [{"f": hashes[0]}], "a hit"
    p.drop("cache:make")
    p.drop("t")
    p.gc()
    assert p.gc()["blobs_removed"] == 2, "no entry names them now"


def test_gc_drops_removed_columns_and_their_cells(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    del t["d"]
    report = p.gc()
    assert report["columns_dropped"] == ["t.d"]
    t["d"] = fg.op(triple)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    t["d"] = fg.op(double)(t.x)  # back to the first recipe: computed again, never another's value
    job = p.run(t.d).wait(60)
    assert job.status == "succeeded"
    assert p.sql("SELECT d FROM t").to_pylist() == [{"d": 2}]
