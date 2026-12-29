"""Incremental relational results agree with an independent complete snapshot."""
import tensorlane as tl
from sdk_project import pipeline, repo, kill_isolated_host, finish


def test_key_partition_replay(repo):
    group = """SELECT grp, SUM(n) AS s, COUNT(DISTINCT n) AS c
        FROM ${items} GROUP BY grp HAVING sum(n)>0 ORDER BY grp DESC"""
    join = """SELECT l.id AS k, r.score AS score FROM ${items} l
        LEFT JOIN ${labels} r ON l.grp = r.grp ORDER BY l.grp, l.id, r.id"""
    window = """SELECT grp, id, note, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS r
        FROM ${items} ORDER BY grp, id"""
    unique = "SELECT DISTINCT grp, note FROM ${items} ORDER BY grp, note"
    residual = """SELECT l.id AS k, r.score AS score FROM ${items} l
        LEFT JOIN ${labels} r ON r.grp=l.grp AND r.score>=25 ORDER BY l.grp, l.id, r.id"""
    ordered = """SELECT note, grp, MEDIAN(n) AS m FROM ${items}
        GROUP BY note, grp ORDER BY note DESC NULLS FIRST, grp"""
    pipeline(repo, f"""
external items: {{ key id: int, grp: int, n: int, note: str? }}
external labels: {{ key id: int, grp: int, score: int }}
let totals = sql`{group}`
let joined = sql`{join}`
let ranked = sql`{window}`
let pairs = sql`{unique}`
let matching = sql`{residual}`
let medians = sql`{ordered}`
tune medians {{ persist = "disk" }}
""")
    db = tl.connect(repo)
    items, labels = db.table("flow.tlane:items"), db.table("flow.tlane:labels")
    items.append([dict(id=i, grp=i, n=i, note=None if i == 3 else "x") for i in [3, 1, 2]])
    labels.append(dict(id=1, grp=1, score=4))
    high = 'SELECT score FROM "flow.tlane:labels" WHERE score > 8'
    assert db.sql(high).all() == []
    labels.upsert(dict(id=1, grp=1, score=9))
    assert db.sql(high).all() == [dict(score=9)]
    assert db.sql(high).all() == db.sql(high.replace("score >", "score + 0 >")).all()

    def verify(name, sql, reused):
        job = finish(db.run(f"flow.tlane:{name}"))["run"]
        full = sql.replace("${items}", '"flow.tlane:items"').replace("${labels}", '"flow.tlane:labels"')
        assert db.sql(f'SELECT * FROM "flow.tlane:{name}" ORDER BY _pos').all() == db.sql(full).all()
        metric = db.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{job}'").all()
        assert metric[0]["n"] >= reused

    verify("totals", group, 0)
    verify("joined", join, 0)
    verify("ranked", window, 0)
    verify("pairs", unique, 0)
    verify("medians", ordered, 0)
    verify("matching", residual, 0)
    items.upsert(dict(id=1, grp=2, n=2, note="x"))
    verify("medians", ordered, 1)
    verify("ranked", window, 1)
    verify("pairs", unique, 1)
    items.upsert(dict(id=2, grp=2, n=2, note=None))
    verify("ranked", window, 1)
    verify("pairs", unique, 1)
    verify("totals", group, 1)
    verify("joined", join, 1)
    verify("matching", residual, 1)
    for i in [2, 3, 4]:
        labels.append(dict(id=i, grp=2, score=i * 10))
        verify("joined", join, 1)
        verify("matching", residual, 1)
    for i in [2, 3, 4]:
        labels.delete([dict(id=i)])
        verify("joined", join, 1)
        verify("matching", residual, 1)
    verify("medians", ordered, 0)
    kill_isolated_host(repo)
    items = tl.connect(repo).table("flow.tlane:items")
    items.upsert(dict(id=1, grp=4, n=2, note="x"))
    verify("medians", ordered, 2)


def test_outer_join_partition_replay(repo):
    right_q = """SELECT r.grp AS k, l.n AS lv, r.score AS rv FROM ${items} l
        RIGHT JOIN ${labels} r ON l.grp = r.grp ORDER BY r.grp, l.id NULLS LAST, r.id"""
    full_q = """SELECT COALESCE(l.grp, r.grp) AS k, l.n AS lv, r.score AS rv FROM ${items} l
        FULL OUTER JOIN ${labels} r ON l.grp = r.grp ORDER BY k, l.id NULLS LAST, r.id NULLS LAST"""
    pipeline(repo, f"""
external items: {{ key id: int, grp: int, n: int }}
external labels: {{ key id: int, grp: int, score: int }}
let right_out = sql`{right_q}`
let full_out = sql`{full_q}`
""")
    db = tl.connect(repo)
    items = db.table("flow.tlane:items")
    labels = db.table("flow.tlane:labels")
    items.append([dict(id=i, grp=i, n=i * 10) for i in range(1, 30)])
    labels.append([dict(id=i, grp=i, score=i * 100) for i in range(10, 40)])

    def verify(name, sql, min_reused):
        job = finish(db.run(f"flow.tlane:{name}"))["run"]
        full = sql.replace("${items}", '"flow.tlane:items"').replace("${labels}", '"flow.tlane:labels"')
        assert db.sql(f'SELECT * FROM "flow.tlane:{name}" ORDER BY _pos').all() == db.sql(full).all()
        metric = db.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{job}'").all()
        assert metric[0]["n"] >= min_reused

    verify("right_out", right_q, 0)
    verify("full_out", full_q, 0)
    labels.upsert(dict(id=20, grp=20, score=9999))
    verify("right_out", right_q, 10)
    verify("full_out", full_q, 10)


def test_streamed_large_input_partition_replay(repo):
    # >4 MiB projected input exercises streamed external-sort key partitions in production.
    window_q = """SELECT grp, id, SUM(n) OVER (PARTITION BY grp ORDER BY id) AS running
        FROM ${items} WHERE length(pad) > 0 ORDER BY grp, id"""
    pipeline(repo, f"""
external items: {{ key id: int, grp: int, n: int, pad: str }}
let windowed = sql`{window_q}`
""")
    db = tl.connect(repo)
    items = db.table("flow.tlane:items")
    pad = "x" * 256
    items.append([dict(id=i, grp=i % 500, n=i, pad=pad) for i in range(20_000)])
    finish(db.run("flow.tlane:windowed"))
    items.upsert(dict(id=42, grp=42, n=999_999, pad=pad))
    edited = finish(db.run("flow.tlane:windowed"))
    reused = db.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{edited['run']}'").all()[0]["n"]
    assert reused >= 15_000, f"expected streamed partition reuse on >4 MiB input, got {reused}"
    expected = db.sql(window_q.replace("${items}", '"flow.tlane:items"')).all()
    assert db.sql('SELECT * FROM "flow.tlane:windowed" ORDER BY _pos').all() == expected
