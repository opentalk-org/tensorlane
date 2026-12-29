"""Authorized catalog projections across archived runs and restart."""
import json

import pytest
import tensorlane as tl
from sdk_project import kill_isolated_host, pipeline, repo, finish
from sdk_retry import invoke


def test_sql_worker_output(repo, monkeypatch):
    monkeypatch.setenv("TL_WORKER_LOGS", "1")
    pipeline(repo, 'from "leaf.py" import say let item = say()', '''
import sys

def say() -> int:
    """Emit the sample."""
    print("done")
    print("x" * 100000, file=sys.stderr)
    return 17
''')
    db = tl.connect(repo)
    run = finish(db.run("flow.tlane:item"))
    cached = finish(db.run("flow.tlane:item"))
    assert cached["leases"] == 0 and cached["run"] != run["run"]
    kill_isolated_host(repo)
    assert db.sql('SELECT _job, _source, * FROM "flow.tlane:item"').all() == [
        dict(_job=run["run"], _source="flow.tlane:item", value=17)
    ]
    import json
    [op] = db.sql("""
        SELECT name, code_hash, packages, reaches, init, args, doc, "current" AS active, keeps
        FROM ops
    """).all()
    assert op["name"] == "leaf.py:say" and op["doc"] == "Emit the sample."
    assert op["code_hash"] and op["active"] and op["keeps"] is None
    assert "leaf.py" in json.loads(op["reaches"]) and isinstance(json.loads(op["packages"]), list)
    assert json.loads(op["args"]) == json.loads(op["init"]) == []
    assert db.sql("""
        SELECT bytes_in, bytes_out, blob_s, wait_s, transfer_s > 0 AS transferred,
               peak_vram_bytes, peak_ram_bytes > 0 OR peak_ram_bytes IS NULL AS sampled
        FROM calls WHERE rows_out = 1
    """).all() == [dict(bytes_in=0, bytes_out=8, blob_s=0.0, wait_s=0.0, transferred=True,
                peak_vram_bytes=None, sampled=True)]
    assert db.sql("""
        SELECT c.job, c.status, c.attempt, c.rows_in, c.rows_out
        FROM "flow.tlane:item" t JOIN calls c ON t._call=c.id AND t._job=c.job
        JOIN ops o ON c.op_hash=o.executable WHERE c.call_key IS NOT NULL
    """).all() == [dict(job=run["run"], status="complete", attempt=1, rows_in=0, rows_out=1)]
    assert db.sql("""
        SELECT l.job, l.stream, l.line, l.truncated
        FROM logs l JOIN calls c ON l.op=c.op AND l.job=c.job AND l.worker=c.worker
        WHERE l.process>0 ORDER BY l.stream
    """).all() == [
        dict(job=run["run"], stream="stderr", line="x" * 512, truncated=True),
        dict(job=run["run"], stream="stdout", line="done", truncated=False),
    ]


def test_query_catalog(repo, monkeypatch):
    monkeypatch.setenv("TL_WORKER_LOGS", "1")
    db = tl.connect(repo)
    assert db.sql("SELECT COUNT(DISTINCT id) AS n FROM projects").all() == [dict(n=1)]
    for table in ["jobs", "versions", "refs", "pins", "errors", "nodes", "tables", "ops", "edges", "workers"]:
        assert db.sql(f"SELECT COUNT(*) AS n FROM {table}").all() == [dict(n=0)]
    pipeline(repo, "let source = [1, 2] let records = sql`SELECT value + 1 AS x FROM ${source}`")
    target = "flow.tlane:records"
    first = invoke(repo, "run", target, "-m", "baseline")
    invoke(repo, "pin", target)
    kill_isolated_host(repo)
    query = """
        SELECT j.id, j.run_message, v.commit_id, p.label, r.name
        FROM refs r JOIN versions v ON v.commit_id=r.commit_id
        JOIN jobs j ON j.commit_id=v.commit_id
        JOIN pins p ON p.commit_id=j.commit_id
        WHERE r.kind='branch'
    """
    assert db.sql(query).all() == [dict(id=first["run_id"], run_message="baseline",
                                      commit_id=first["commit"], label=target, name="main")]
    assert db.sql("""
        SELECT name, description, pinned, submitted <= started AND started <= finished AS ordered,
               options ->> 'detach' AS detached FROM jobs
    """).all() == [dict(name="baseline", description=None, pinned=True, ordered=True, detached="false")]
    assert db.sql("""
        SELECT count(*) AS n FROM workers
        WHERE job IS NULL AND available BETWEEN 0 AND slots
        AND slots > 0 AND cpu_millis > 0 AND ram_bytes > 0 AND resident_bytes >= 0
    """).all() == [dict(n=1)]
    assert db.sql("SELECT COUNT(*) AS n FROM nodes").all() == [dict(n=2)]
    assert db.sql('SELECT SUM("rows") AS n FROM tables').all() == [dict(n=4)]
    assert db.sql("SELECT COUNT(*) AS n FROM edges e JOIN nodes n ON e.source=n.id").all() == [dict(n=2)]
    assert db.sql("SELECT COUNT(*) AS n FROM ops").all() == [dict(n=2)]
    # Each job carries the op snapshot of its own targets: node to executable.
    snapshot = json.loads(db.sql("SELECT ops FROM jobs").all()[0]["ops"])
    executables = {r["node"]: r["executable"] for r in db.sql("SELECT node, executable FROM ops").all()}
    assert snapshot and all(executables[node] == op for node, op in snapshot.items())
    assert db.sql("""
        SELECT SUM(rows_out) AS n FROM calls c
        JOIN workers w ON w.id=c.worker AND w.job=c.job
        JOIN nodes n ON n.id=c.op WHERE worker_s>=0
    """).all() == [dict(n=4)]
    for _ in range(17):
        finish(db.run(target))
    assert db.sql("SELECT COUNT(DISTINCT id) AS n FROM jobs").all() == [dict(n=18)]
    assert db.sql("SELECT COUNT(*) AS n FROM jobs WHERE NOT pinned").all() == [dict(n=17)]
    assert db.sql("""
        SELECT w.job, w.leases FROM workers w JOIN jobs j ON w.job=j.id
        WHERE j.started<=j.finished
    """).all() == [dict(job=first["run_id"], leases=first["leases"])]
    assert db.sql("WITH jobs AS (SELECT 10 AS n) SELECT * FROM jobs").all() == [dict(n=10)]
    with pytest.raises(tl.TensorlaneError):
        db.sql("DELETE FROM refs").all()
    assert db.sql("SELECT COUNT(*) AS n FROM refs").all() == [dict(n=1)]
    pipeline(repo, 'from "leaf.py" import fail let o = fail()', '''
def fail() -> int:
    print("before failure", flush=True)
    raise RuntimeError("no batch")
''')
    failure = invoke(repo, "run", "flow.tlane:o", status=1)
    assert db.sql("SELECT job FROM errors WHERE message LIKE '%no batch%'").all() == [
        dict(job=failure["run_id"])
    ]
    assert db.sql("""
        SELECT c.job, c.status, c.attempt FROM calls c JOIN errors e ON c.id=e."call"
        WHERE e.error_type IS NOT NULL AND e.attempts=c.attempt AND c.job=e.job
    """).all() == [dict(job=failure["run_id"], status="failed", attempt=1)]
    assert db.sql("""
        SELECT l.line, l.job FROM logs l JOIN errors e ON l.job=e.job AND l.op=e.op
        WHERE l.stream='stdout'
    """).all() == [dict(line="before failure", job=failure["run_id"])]
