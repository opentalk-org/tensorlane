"""Regression tests for chained SQL views, joins, follow mode, and `by=` stream rewinds."""

import dataclasses
from collections.abc import Iterator

import pytest
from conftest import wait_until

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)

DEADLINE = 10.0


def rows(p, query: str, params=None) -> list[dict]:
    return p.sql(query, params).to_pylist()


def wait_rows(p, query: str, want: list[dict]) -> None:
    wait_until(lambda: rows(p, query) == want, DEADLINE)


def ok(job):
    assert job.wait(20).status == "succeeded", job.status
    return job


def double(x: int) -> int:
    return x * 2


def expand(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"v": i}


@dataclasses.dataclass
class Acc:
    by_key: dict


FRESH = Acc({})


def by_sums(items: Iterator[dict], state: Acc = FRESH) -> Iterator[dict | Acc]:
    acc = dict(state.by_key)
    for r in items:
        acc[r["k"]] = acc.get(r["k"], 0) + r["x"]
        yield {"id": f"s{r['id']}", "k": r["k"], "s": acc[r["k"]]}
        yield Acc(dict(acc))


def expected_by_sums(items: list[dict]) -> list[dict]:
    acc: dict[str, int] = {}
    out = []
    for r in items:
        acc[r["k"]] = acc.get(r["k"], 0) + r["x"]
        out.append({"k": r["k"], "s": acc[r["k"]]})
    return out


@pytest.fixture
def follows(p):
    jobs = []
    yield lambda *targets: jobs.append(p.run(*targets, follow=True)) or jobs[-1]
    for job in jobs:
        job.cancel()


def test_chained_views_and_window_view_delete_cleanly(p):
    t = p.table(
        "t",
        [
            {"id": "r0", "g": "a", "x": 1},
            {"id": "r1", "g": "a", "x": 2},
            {"id": "r2", "g": "b", "x": 3},
            {"id": "r3", "g": "b", "x": 4},
        ],
    )
    v1 = p.view("v1", "SELECT _id, g, x * 2 AS y FROM t")
    v2 = p.view("v2", "SELECT _id, y + 1 AS z FROM v1")
    win = p.view("win", "SELECT _id, g, sum(y) OVER (PARTITION BY g) AS gsum FROM v1")
    ok(p.run(v1, v2, win))
    assert rows(p, "SELECT _id, z FROM v2 ORDER BY _id") == [
        {"_id": "r0", "z": 3},
        {"_id": "r1", "z": 5},
        {"_id": "r2", "z": 7},
        {"_id": "r3", "z": 9},
    ]

    t.delete("r1")
    t.delete("r2")
    ok(p.run(v1, v2, win))

    assert rows(p, "SELECT _id, y FROM v1 ORDER BY _id") == [
        {"_id": "r0", "y": 2},
        {"_id": "r3", "y": 8},
    ]
    assert rows(p, "SELECT _id, z FROM v2 ORDER BY _id") == [
        {"_id": "r0", "z": 3},
        {"_id": "r3", "z": 9},
    ]
    assert rows(p, "SELECT _id, g, gsum FROM win ORDER BY _id") == [
        {"_id": "r0", "g": "a", "gsum": 2},
        {"_id": "r3", "g": "b", "gsum": 8},
    ]


def test_chained_group_by_into_join_view_edits(p):
    t = p.table(
        "t",
        [
            {"id": "r0", "g": "g0", "x": 10},
            {"id": "r1", "g": "g0", "x": 20},
            {"id": "r2", "g": "g1", "x": 5},
        ],
    )
    p.table("meta", [{"id": "g0", "label": "zero"}, {"id": "g1", "label": "one"}])
    agg = p.view("agg", "SELECT g AS _id, sum(x) AS s, count(*) AS n FROM t GROUP BY g")
    joined = p.view("joined", "SELECT a._id, a.s, a.n, m.label FROM agg a JOIN meta m ON m._id = a._id")
    ok(p.run(agg, joined))
    assert rows(p, "SELECT _id, s, n, label FROM joined ORDER BY _id") == [
        {"_id": "g0", "s": 30, "n": 2, "label": "zero"},
        {"_id": "g1", "s": 5, "n": 1, "label": "one"},
    ]

    t.update("r0", x=100)
    t.delete("r2")
    ok(p.run(agg, joined))
    assert rows(p, "SELECT _id, s, n, label FROM joined ORDER BY _id") == [
        {"_id": "g0", "s": 120, "n": 2, "label": "zero"},
    ]
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM joined") == [{"n": 1, "d": 1}]


def test_chained_join_into_projection_filter_view_edits(p):
    lhs = p.table(
        "lhs",
        [
            {"id": "l0", "k": "a", "v": 5},
            {"id": "l1", "k": "b", "v": 2},
            {"id": "l2", "k": "a", "v": 6},
        ],
    )
    rhs = p.table("rhs", [{"id": "a", "mult": 3}, {"id": "b", "mult": 4}])
    j = p.view("j", "SELECT l._id, l.v * r.mult AS prod FROM lhs l JOIN rhs r ON r._id = l.k")
    proj = p.view("proj", "SELECT _id, prod + 1 AS out FROM j WHERE prod >= 10")
    ok(p.run(j, proj))
    assert rows(p, "SELECT _id, out FROM proj ORDER BY _id") == [
        {"_id": "l0", "out": 16},
        {"_id": "l2", "out": 19},
    ]

    lhs.update("l1", v=5)
    rhs.update("a", mult=1)
    lhs.delete("l2")
    ok(p.run(j, proj))
    assert rows(p, "SELECT _id, out FROM proj ORDER BY _id") == [{"_id": "l1", "out": 21}]
    assert rows(p, "SELECT count(*) AS n FROM proj WHERE out IS NULL") == [{"n": 0}]


def test_live_left_join_view_recomputes_after_edits_without_duplicate_ids(p, follows):
    lhs = p.table(
        "lhs",
        [
            {"id": "l0", "k": "a", "x": 1},
            {"id": "l1", "k": "b", "x": 2},
            {"id": "l2", "k": "c", "x": 3},
        ],
    )
    rhs = p.table("rhs", [{"id": "a", "tag": "ta"}, {"id": "b", "tag": "tb"}])
    v = p.view("v", "SELECT l._id, l.x, r.tag FROM lhs l LEFT JOIN rhs r ON r._id = l.k")
    job = follows(v)
    q = "SELECT _id, x, tag FROM v ORDER BY _id"
    wait_rows(
        p,
        q,
        [
            {"_id": "l0", "x": 1, "tag": "ta"},
            {"_id": "l1", "x": 2, "tag": "tb"},
            {"_id": "l2", "x": 3, "tag": None},
        ],
    )

    lhs.update("l0", x=10)
    rhs.update("a", tag="ta2")
    rhs.delete("b")
    rhs.append([{"id": "c", "tag": "tc"}])
    wait_rows(
        p,
        q,
        [
            {"_id": "l0", "x": 10, "tag": "ta2"},
            {"_id": "l1", "x": 2, "tag": None},
            {"_id": "l2", "x": 3, "tag": "tc"},
        ],
    )
    lhs.delete("l1")
    wait_rows(
        p,
        q,
        [
            {"_id": "l0", "x": 10, "tag": "ta2"},
            {"_id": "l2", "x": 3, "tag": "tc"},
        ],
    )
    assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS d FROM v") == [{"n": 2, "d": 2}]
    assert rows(p, "SELECT message FROM fg.errors") == []
    assert p.job(job.id).status == "running"


def test_stored_self_join_and_non_equi_join_finite_runs(p):
    t = p.table(
        "t",
        [
            {"id": "a", "g": "g1", "x": 1},
            {"id": "b", "g": "g1", "x": 2},
            {"id": "c", "g": "g2", "x": 5},
        ],
    )
    self_j = p.view(
        "self_j",
        "SELECT t1._id || '-' || t2._id AS _id, t1.x + t2.x AS s "
        "FROM t t1 INNER JOIN t t2 ON t1.g = t2.g AND t1._id < t2._id",
    )
    xs = p.table("xs", [{"id": "x1", "k": 1}, {"id": "x2", "k": 5}])
    p.table("ys", [{"id": "y1", "k": 3}, {"id": "y2", "k": 6}])
    non_equi = p.view(
        "non_equi",
        "SELECT x._id || '-' || y._id AS _id, x.k AS xk, y.k AS yk FROM xs x JOIN ys y ON x.k < y.k",
    )
    ok(p.run(self_j, non_equi))
    assert rows(p, "SELECT _id, s FROM self_j ORDER BY _id") == [{"_id": "a-b", "s": 3}]
    assert rows(p, "SELECT _id, xk, yk FROM non_equi ORDER BY _id") == [
        {"_id": "x1-y1", "xk": 1, "yk": 3},
        {"_id": "x1-y2", "xk": 1, "yk": 6},
        {"_id": "x2-y2", "xk": 5, "yk": 6},
    ]

    t.append([{"id": "d", "g": "g2", "x": 7}])
    xs.delete("x1")
    ok(p.run(self_j, non_equi))
    assert rows(p, "SELECT _id, s FROM self_j ORDER BY _id") == [
        {"_id": "a-b", "s": 3},
        {"_id": "c-d", "s": 12},
    ]
    assert rows(p, "SELECT _id, xk, yk FROM non_equi ORDER BY _id") == [
        {"_id": "x2-y2", "xk": 5, "yk": 6},
    ]


def test_finite_group_by_over_live_updated_view_retracts_voided_rows(p, follows):
    t = p.table(
        "t",
        [
            {"id": "r0", "g": "a", "x": 10},
            {"id": "r1", "g": "a", "x": 20},
            {"id": "r2", "g": "b", "x": 5},
        ],
    )
    up = p.view("up", "SELECT _id, g, x FROM t WHERE x > 0")
    agg = p.view("agg", "SELECT g AS _id, count(*) AS n, sum(x) AS s FROM up GROUP BY g")
    follows(up)
    wait_rows(p, "SELECT count(*) AS n FROM up", [{"n": 3}])
    ok(p.run(agg))
    assert rows(p, "SELECT _id, n, s FROM agg ORDER BY _id") == [
        {"_id": "a", "n": 2, "s": 30},
        {"_id": "b", "n": 1, "s": 5},
    ]

    t.update("r0", x=100)
    t.update("r1", x=0)
    t.delete("r2")
    wait_rows(p, "SELECT _id, x FROM up", [{"_id": "r0", "x": 100}])
    ok(p.run(agg))
    assert rows(p, "SELECT _id, n, s FROM agg ORDER BY _id") == [{"_id": "a", "n": 1, "s": 100}]


def test_follow_expand_commits_rows_promptly(p, follows):
    t = p.table("t", [{"id": "a", "n": 2}, {"id": "b", "n": 3}])
    kids = p.table("kids", fg.op(expand)(t.n))
    job = follows(kids)
    wait_rows(p, "SELECT count(*) AS n FROM kids", [{"n": 5}])
    t.append([{"id": "c", "n": 2}])
    wait_rows(p, "SELECT count(*) AS n FROM kids", [{"n": 7}])
    assert rows(p, "SELECT count(*) AS n FROM fg.versions WHERE table_name = 'kids'")[0]["n"] >= 1
    assert p.job(job.id).status == "running"


def test_follow_join_view_rhs_update_and_delete(p, follows):
    p.table("lhs", [{"id": "1", "k": "a"}, {"id": "2", "k": "b"}])
    rhs = p.table("rhs", [{"id": "a", "v": 10}, {"id": "b", "v": 20}])
    v = p.view("v", "SELECT l._id, r.v FROM lhs l JOIN rhs r ON r._id = l.k")
    job = follows(v)
    q = "SELECT _id, v FROM v ORDER BY _id"
    wait_rows(p, q, [{"_id": "1", "v": 10}, {"_id": "2", "v": 20}])
    rhs.update("a", v=100)
    wait_rows(p, q, [{"_id": "1", "v": 100}, {"_id": "2", "v": 20}])
    rhs.delete("b")
    wait_rows(p, q, [{"_id": "1", "v": 100}])
    assert rows(p, "SELECT message FROM fg.errors") == []
    assert p.job(job.id).status == "running"


def test_follow_by_resume_with_sibling_computed_col_rewinds_on_edits(p, follows):
    init = [{"id": f"r{i}", "k": "a" if i % 2 == 0 else "b", "x": i + 1} for i in range(6)]
    t = p.table("t", init)
    t["w"] = fg.op(double)(t.x)
    o = p.table("o", fg.op(by_sums, by="k", resume="state")(t))
    job = follows(t.w, o)
    wait_until(lambda: rows(p, "SELECT count(*) AS n FROM o")[0]["n"] >= 6, DEADLINE)
    q = "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos"
    wait_rows(p, q, expected_by_sums(init))

    t.update("r0", x=10)
    t.delete("r2")
    t.append([{"id": "r6", "k": "a", "x": 5}])
    after = [
        {"id": "r0", "k": "a", "x": 10},
        {"id": "r1", "k": "b", "x": 2},
        {"id": "r3", "k": "b", "x": 4},
        {"id": "r4", "k": "a", "x": 5},
        {"id": "r5", "k": "b", "x": 6},
        {"id": "r6", "k": "a", "x": 5},
    ]
    wait_rows(p, q, expected_by_sums(after))
    wait_rows(p, "SELECT _id, w FROM t ORDER BY _pos", [{"_id": r["id"], "w": r["x"] * 2} for r in after])
    assert rows(p, "SELECT message FROM fg.errors") == []
    assert p.job(job.id).status == "running"


def test_finite_by_rewind_preserves_unaffected_buckets(p):
    init = [{"id": f"r{i}", "k": "abc"[i % 3], "x": i + 1} for i in range(9)]
    t = p.table("t", init)
    o = p.table("o", fg.op(by_sums, by="k", resume="state")(t))
    ok(p.run(o))
    q = "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos"
    assert rows(p, q) == expected_by_sums(init)
    bucket_c_before = rows(p, "SELECT _id, _pos, s FROM o WHERE k = 'c' AND s IS NOT NULL ORDER BY _pos")

    t.update("r0", x=50)
    t.delete("r4")
    ok(p.run(o))

    after = [({**r, "x": 50} if r["id"] == "r0" else r) for r in init if r["id"] != "r4"]
    assert rows(p, q) == expected_by_sums(after)
    assert (
        rows(p, "SELECT _id, _pos, s FROM o WHERE k = 'c' AND s IS NOT NULL ORDER BY _pos") == bucket_c_before
    )
    assert rows(p, "SELECT message FROM fg.errors") == []
