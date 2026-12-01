import time
from collections.abc import Iterator

import pytest
from conftest import wait_until

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)

ROUND = 15  # seconds: well above one commit round in test mode


def rows(p, query: str, params=None) -> list[dict]:
    return p.sql(query, params).to_pylist()


def double(x: int) -> int:
    return x * 2


def running_sum(xs: Iterator[int]) -> Iterator[dict]:
    total = 0
    for x in xs:
        total += x
        yield {"id": f"s{total}", "total": total}


def ticks(n: int = 0):
    i = 0
    while n == 0 or i < n:
        yield {"id": f"t{i}", "i": i}
        i += 1
        time.sleep(0.05)


def same(p, view: str, query: str):
    """The view always equals `query` over the inputs' committed state, eventually."""
    return wait_until(lambda: rows(p, f"SELECT * FROM {view} ORDER BY _id") == rows(p, query) or None, ROUND)


@pytest.fixture
def follows(p):
    jobs = []
    yield lambda *targets: jobs.append(p.run(*targets, follow=True)) or jobs[-1]
    for job in jobs:
        job.cancel()


def test_follow_reads_listed_and_unlisted_editable_tables_live(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    u = p.table("u", [{"id": "a", "w": 10}])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT t._id, t.y + u.w AS z FROM t JOIN u ON u._id = t._id")
    follows(t.y, v)
    wait_until(lambda: rows(p, "SELECT z FROM v") == [{"z": 12}], ROUND)
    t.append([{"id": "b", "x": 5}])
    u.append([{"id": "b", "w": 20}])
    wait_until(lambda: rows(p, "SELECT z FROM v ORDER BY _id") == [{"z": 12}, {"z": 30}], ROUND)
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 1}]


def test_a_follow_run_of_an_up_to_date_column_stays_live(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait(60).status == "succeeded"
    job = follows(t.y)  # every cell is a hit: the job still follows `t`
    t.append([{"id": "b", "x": 5}])
    wait_until(lambda: rows(p, "SELECT y FROM t ORDER BY _id") == [{"y": 2}, {"y": 10}], ROUND)
    assert job.status == "running"


def test_follow_derived_rows_follow_deletes(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id || '-v' AS _id, y FROM t")
    follows(t.y, v)
    wait_until(lambda: len(rows(p, "SELECT _id FROM v")) == 2, ROUND)
    t.delete("a")
    wait_until(lambda: rows(p, "SELECT _id FROM v") == [{"_id": "b-v"}], ROUND)
    assert rows(p, "SELECT _id FROM t") == [{"_id": "b"}]


def test_follow_update_replaces_a_row_of_a_view_filtered_on_a_computed_column(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t WHERE y IS NOT NULL")
    job = follows(t, v)
    wait_until(lambda: rows(p, "SELECT y FROM v") == [{"y": 2}], ROUND)
    t.update("a", x=5)
    wait_until(lambda: rows(p, "SELECT _id, y FROM v") == [{"_id": "a", "y": 10}], ROUND)
    assert rows(p, "SELECT message FROM fg.errors") == []
    assert p.job(job.id).status == "running"


def test_follow_restarts_from_the_link_before_an_edited_row(p, follows):
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(5)])
    sums = fg.op(running_sum)(t.x)
    out = p.table("sums", sums)
    follows(out)
    wait_until(lambda: len(rows(p, "SELECT * FROM sums")) == 5, ROUND)
    t.update("r2", x=10)
    want = [{"total": s} for s in (0, 1, 11, 14, 18)]
    wait_until(lambda: rows(p, "SELECT total FROM sums ORDER BY _pos") == want, ROUND)


def test_follow_keeps_a_join_with_live_fixes_up_to_date(p, follows):
    names = p.table("names", [{"id": "a", "name": "A"}, {"id": "b", "name": "B"}])
    p.table("t", [{"id": "1", "k": "a"}, {"id": "2", "k": "b"}])
    follows(p.view("v", "SELECT t._id, n.name FROM t JOIN names n ON n._id = t.k"))
    wait_until(lambda: len(rows(p, "SELECT * FROM v")) == 2, ROUND)
    before = rows(p, "SELECT _id, _pos FROM v WHERE _id = '2'")
    names.update("a", name="fixed")
    wait_until(lambda: rows(p, "SELECT name FROM v WHERE _id = '1'") == [{"name": "fixed"}], ROUND)
    assert rows(p, "SELECT _id, _pos FROM v WHERE _id = '2'") == before


def test_follow_never_shows_an_appended_row_without_its_cells(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    v = p.view("v", "SELECT _id, y FROM t")
    follows(t.y, v)
    for i in range(20):
        t.append([{"id": f"n{i}", "x": i}])
        assert rows(p, "SELECT count(*) AS n FROM v WHERE y IS NULL") == [{"n": 0}]
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM v") == [{"n": 21}], ROUND)


def test_follow_over_fg_calls_passes_each_record_once(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    seen = p.view("seen", "SELECT id AS _id, op FROM fg.calls")
    follows(seen)
    p.run(t.y).wait(10)
    t.append([{"id": "b", "x": 2}])
    p.run(t.y).wait(10)
    calls = rows(p, "SELECT id FROM fg.calls ORDER BY id")
    assert calls, "fg.calls records the calls"
    wait_until(lambda: len(rows(p, "SELECT * FROM seen")) == len(calls), ROUND)
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM seen")) == [c["id"] for c in calls]


def test_follow_job_inputs_name_every_version_read(p, follows):
    t = p.table("t", [{"id": "a", "x": 1}])
    v = p.view("v", "SELECT _id, x FROM t")
    job = follows(v)
    for i in range(3):
        t.append([{"id": f"n{i}", "x": i}])
    wait_until(lambda: len(rows(p, "SELECT * FROM v")) == 4, ROUND)
    versions = {r["version"] for r in rows(p, "SELECT \"version\" FROM fg.versions WHERE table_name = 't'")}
    [inputs] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])
    assert versions <= {i["version"] for i in inputs["inputs"] if i["table"] == "t"}


def test_never_ending_source_runs_downstream_per_tick(p, follows):
    src = p.table("ticks", fg.op(ticks)())
    src["y"] = fg.op(double)(src.i)
    follows(src.y)
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM ticks WHERE y IS NOT NULL")[0]["n"] >= 3, ROUND)


@pytest.mark.cluster_only
def test_continuous_job_survives_a_node_restart(p, follows, cluster):
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(5)])
    t["y"] = fg.op(double)(t.x)
    follows(t.y)
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM t WHERE y IS NOT NULL") == [{"n": 5}], ROUND)
    holds = lambda: next((r["id"] for r in rows(p, "SELECT id, leases FROM fg.nodes") if r["leases"]), None)
    node = wait_until(holds, ROUND)
    cluster.restart(node)  # SIGKILL, then the same node starts again
    t.append([{"id": f"n{i}", "x": 5 + i} for i in range(5)])  # new values: not cache hits
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM t WHERE y IS NOT NULL") == [{"n": 10}], ROUND * 2)
    assert rows(p, "SELECT count(*) AS n FROM fg.calls WHERE op = 'double'") == [{"n": 10}]


def test_follow_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date(p, follows):
    t = p.table("t", [{"id": f"r{i}", "x": i, "g": f"g{i % 2}"} for i in range(6)])
    agg = p.view("agg", "SELECT g AS _id, sum(x) AS s, count(*) AS n FROM t GROUP BY g")
    follows(agg)
    query = "SELECT g AS _id, sum(x) AS s, count(*) AS n FROM t GROUP BY g ORDER BY _id"
    same(p, "agg", query)
    t.append([{"id": "r9", "x": 9, "g": "g2"}])
    same(p, "agg", query)
    t.update("r0", x=100)
    same(p, "agg", query)
    t.delete("r9")
    same(p, "agg", query)
    assert [r["_id"] for r in rows(p, "SELECT _id FROM agg ORDER BY _id")] == ["g0", "g1"]


def test_group_by_over_an_endless_op_output_runs(p, follows):
    src = p.table("ticks", fg.op(ticks)())
    agg = p.view("agg", "SELECT CAST(i % 2 AS VARCHAR) AS _id, count(*) AS n FROM ticks GROUP BY i % 2")
    follows(agg)
    first = wait_until(lambda: (r := rows(p, "SELECT sum(n) AS n FROM agg")[0]["n"]) and r >= 2 and r, ROUND)
    wait_until(lambda: rows(p, "SELECT sum(n) AS n FROM agg")[0]["n"] > first, ROUND)
    assert src.name == "ticks"


def test_chain_of_views_streams_without_commit_waits(p, follows):
    p.table("t", [{"id": "a", "x": 1, "g": "g"}])
    prev = "t"
    views = []
    for i in range(5):
        col = "x" if i == 0 else "s"
        views.append(p.view(f"v{i}", f"SELECT g AS _id, g, sum({col}) AS s FROM {prev} GROUP BY g"))
        prev = f"v{i}"
    follows(*views)
    wait_until(lambda: rows(p, "SELECT s FROM v4") == [{"s": 1}], ROUND)
    t = p.table("t")
    rounds = lambda: rows(p, "SELECT count(*) AS n FROM fg.versions WHERE table_name = 'v4'")[0]["n"]
    before = rounds()
    t.append([{"id": "b", "x": 2, "g": "g"}])
    wait_until(lambda: rows(p, "SELECT s FROM v4") == [{"s": 3}], ROUND)
    # One commit round reaches the last view: it gained one version, not one per hop.
    assert rounds() - before == 1
