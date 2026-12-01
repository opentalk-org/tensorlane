"""Stores other than a local directory (docs/tests.md MVP 2, `test_stores.py`)."""

import os
import re
from pathlib import Path

import pytest
from conftest import run_script

import fieldgraph as fg

CONFORMANCE = Path(__file__).resolve().parent.parent / "docs/contract/conformance.md"


def test_s3_store_round_trips_the_conformance_example(s3, tmp_path):
    example = re.search(r"```python\n(.*?)```", CONFORMANCE.read_text(), re.DOTALL).group(1)
    assert "store=store" in example
    example = example.replace("store=store", f"store={s3.bucket('fg-stores') + '/example'!r}")
    run_script(example, tmp_path / "example", env=dict(os.environ))


def double(x: int) -> int:
    return x * 2


def slow_double(x: int) -> int:
    import time

    time.sleep(3)  # long enough for the test to act while the call runs
    return x * 2


def objects(s3, bucket: str) -> list[str]:
    """The keys the S3 server holds in `bucket`."""
    import urllib.request

    body = urllib.request.urlopen(f"{s3.url}/{bucket}?list-type=2").read().decode()
    return re.findall(r"<Key>([^<]+)</Key>", body)


def stamp(x: int) -> int:
    import time

    return time.time_ns()  # a recomputed cell gets a new value


def test_table_in_another_store_keeps_its_rows_cache_and_files_there(s3, tmp_path):
    p = fg.project("placed", store=str(tmp_path / "main"))
    other = s3.bucket("other-store") + "/root"
    t = p.table("t", [{"id": "a", "x": 3}], store=other)
    t["d"] = fg.op(double)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    assert p.sql("SELECT d FROM t").to_pylist() == [{"d": 6}]
    keys = objects(s3, "other-store")
    assert any(k.startswith("root/tables/") and "/data/f" in k for k in keys), keys  # rows
    assert any(k.startswith("root/tables/") and "/data/c" in k for k in keys), keys  # cached cells
    placed = {k.split("/")[2] for k in keys if "/data/" in k}  # root/tables/<id>/data/...
    home = {f.parts[-3] for f in (tmp_path / "main").glob("tables/*/data/*")}  # system tables live here
    assert placed and not placed & home, "nothing of t in the project store"


def test_moving_a_table_keeps_results_versions_and_cache(s3, tmp_path):
    p = fg.project("moved", store=str(tmp_path / "main"))
    t = p.table("t", [{"id": "a", "x": 3}, {"id": "b", "x": 4}])
    t["d"] = fg.op(double)(t.x)
    assert p.run(t.d).wait(60).status == "succeeded"
    versions = p.sql("SELECT version FROM fg.versions WHERE table_name = 't'").to_pylist()
    p.table("t", store=s3.bucket("moved-to") + "/root")  # the handle `t` keeps its column definitions
    assert p.sql("SELECT _id, d FROM t ORDER BY _pos").to_pylist() == [
        {"_id": "a", "d": 6},
        {"_id": "b", "d": 8},
    ]
    assert (
        p.sql("SELECT version FROM fg.versions WHERE table_name = 't'").to_pylist()[: len(versions)]
        == versions
    )
    assert p.run(t.d).wait(60).status == "succeeded"
    t["s"] = fg.op(stamp)(t.x)
    assert p.run(t.s).wait(60).status == "succeeded"
    stamps = p.sql("SELECT s FROM t ORDER BY _pos").to_pylist()
    assert any("/data/" in k for k in objects(s3, "moved-to"))
    p.table("t", store=str(tmp_path / "again"))
    assert not objects(s3, "moved-to"), "a move leaves no copy behind"
    assert p.run(t.s).wait(60).status == "succeeded"
    assert p.sql("SELECT s FROM t ORDER BY _pos").to_pylist() == stamps, "the moved cells still hit"
    # Moving while a job writes the table is refused.
    t["e"] = fg.op(slow_double)(t.x)
    job = p.run(t.e)
    with pytest.raises(Exception, match="job"):
        p.table("t", store=str(tmp_path / "back"))
    assert job.wait(60).status == "succeeded"


def test_store_that_cannot_hold_a_table_fails_at_definition(p, tmp_path):
    blocker = tmp_path / "a-file"
    blocker.write_text("not a directory")
    with pytest.raises(Exception, match="store"):
        p.table("t", [{"id": "a", "x": 1}], store=str(blocker / "under"))
    assert p.sql("SELECT count(*) AS n FROM fg.jobs").to_pylist() == [{"n": 0}]
    assert "t" not in {r["name"] for r in p.sql("SELECT name FROM fg.tables").to_pylist()}
    if p._cluster:  # a relative per-table path names nothing on the nodes' machines
        with pytest.raises(Exception, match="store"):
            p.table("t", [{"id": "a", "x": 1}], store="relative/dir")


def test_store_lost_mid_job_fails_the_job_with_the_reason(s3, capsys):
    p = fg.project("lost", store=s3.bucket("lost-store"))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(slow_double)(t.x)
    job = p.run(t.d)
    s3.server.shutdown()  # the store goes away while the call runs
    assert job.wait(30).status == "failed", "a lost store fails the job within its retry deadline"
    # fg.errors lives in the lost store: the reason reaches the client's stderr (pyi Job.wait).
    err = capsys.readouterr().err
    assert f"job {job.id} failed" in err and "S3" in err, err
