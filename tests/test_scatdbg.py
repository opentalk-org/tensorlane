from pathlib import Path

import pytest
from test_control import fg_cli, flaky, newest_job, numbers

import fieldgraph as fg


@pytest.mark.cluster_only
def test_dbg(p, tmp_path):
    marker = str(tmp_path / "fixed")
    t = p.table("t", numbers(30))
    t["y"] = fg.op(flaky, retries=1)(t.x, marker)
    first = p.run(t.y).wait(60)
    print("ERR", p.sql("SELECT _id, call, error_type, op, job FROM fg.errors").to_pylist())
    for x in range(30):
        Path(f"{marker}.{x}").touch()
    fg_cli(p, "retry", first.id, "--filter", "error_type = 'TimeoutError'")
    retried = newest_job(p).wait(60)
    print("CALLS", p.sql(f"SELECT * FROM fg.calls WHERE job = '{retried.id}'").to_pylist())
    print("JOB", p.sql(f"SELECT * FROM fg.jobs WHERE id = '{retried.id}'").to_pylist())
    assert False
