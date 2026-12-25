"""Subqueries as values and columns of outer joins, compared with SQLite."""
import re
import sqlite3

import pytest
import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke

LISTED = "o.k IN (SELECT k FROM v)"
UNLISTED = "o.k NOT IN (SELECT k FROM v)"
PRESENT = "EXISTS (SELECT 1 FROM v WHERE v.k = o.k)"
QUERIES = [
    # These passed `check` and failed every run.
    *(f"SELECT id, {test} AS r FROM o" for test in (
        LISTED, UNLISTED, PRESENT, f"NOT {PRESENT}", "o.k IN (SELECT v.k FROM v WHERE v.w = o.id)",
        f"CASE WHEN {LISTED} THEN 1 WHEN {PRESENT} THEN 2 ELSE 0 END",
    )),
    f"SELECT 0 AS id, sum(CASE WHEN {LISTED} THEN id ELSE 0 END) AS r FROM o",
    f"SELECT id, row_number() OVER (PARTITION BY {PRESENT} ORDER BY id) AS r FROM o",
    # These took an unknown membership for a false one.
    *(f"SELECT id, 1 AS r FROM o WHERE {test}" for test in (
        f"id = 3 OR {UNLISTED}", f"({LISTED}) IS NULL", f"NOT (id = 3 OR {LISTED})", UNLISTED, f"id = 3 OR {LISTED}",
    )),
]


JOINED = [
    query.format(source=f"FROM o {kind} JOIN v ON v.k = o.k AND {constant} = 1", c=column)
    for kind, constant, column in (("LEFT", "v.w", "v.w"), ("RIGHT", "o.id", "o.id"), ("FULL", "v.w", "v.w"))
    for query in (
        "SELECT id, r FROM (SELECT o.id AS id, {c} AS r {source}"
        " ORDER BY {c} NULLS FIRST, o.id NULLS FIRST, v.w NULLS FIRST LIMIT 3) AS t",
        "SELECT {c} AS id, count(*) AS r {source} GROUP BY {c}",
        "SELECT o.id AS id, row_number() OVER"
        " (PARTITION BY {c} ORDER BY o.id NULLS FIRST, v.w NULLS FIRST) AS r {source}",
    )
]


PAIR = "FROM v AS a JOIN v AS b ON b.w = a.w + 1"
CORRELATED = [
    # A column of the subquery with the name of a compared one took its place.
    *(f"SELECT id, 1 AS r FROM o WHERE {test}" for test in (
        f"EXISTS (SELECT a.k {PAIR} WHERE b.k = o.k)", f"NOT EXISTS (SELECT a.k {PAIR} WHERE b.k = o.k)",
        f"o.k IN (SELECT a.k {PAIR} WHERE b.k = o.id)", f"EXISTS (SELECT 1 {PAIR} WHERE a.k = o.k AND b.k = o.id)",
        "EXISTS (SELECT v.k AS id FROM v WHERE v.w = o.id)",
    )),
    f"SELECT id, EXISTS (SELECT a.k {PAIR} WHERE b.k = o.k) AS r FROM o",
    f"SELECT id, (SELECT count(*) {PAIR} WHERE a.k = o.k AND b.k = o.id) AS r FROM o",
    "SELECT id, (SELECT count(*) FROM v WHERE v.k = o.k) AS r FROM o",
    # These filtered the input of an aggregate that has one row for no input.
    "SELECT 0 AS id, count(*) AS r FROM o HAVING (SELECT max(w) FROM v) > 99",
    "SELECT 0 AS id, n AS r FROM (SELECT count(*) AS n FROM o) AS s WHERE (SELECT max(w) FROM v) > 99",
    "SELECT k AS id, count(*) AS r FROM o GROUP BY k HAVING count(*) > (SELECT count(*) FROM v WHERE v.k = o.k)",
    # An aggregate without groups has a row also for no input; the join found none.
    *(f"SELECT id, 1 AS r FROM o WHERE {test}" for test in (
        "o.id - 4 IN (SELECT count(*) FROM v WHERE v.k = o.k)", "o.id - 4 NOT IN (SELECT count(*) FROM v WHERE v.k = o.k)",
        "o.id - 1 IN (SELECT count(*) + 3 FROM v WHERE v.k = o.k)", "o.id NOT IN (SELECT max(w) FROM v WHERE v.k = o.k)",
        "id = 3 OR o.id IN (SELECT coalesce(max(w), 4) FROM v WHERE v.k = o.k)",
        "o.id - 4 IN (SELECT count(*) FROM v WHERE v.k = o.k HAVING count(*) < 1)",
        "o.id - 4 NOT IN (SELECT count(*) FROM v WHERE v.k = o.k HAVING count(*) < 1)",
        "EXISTS (SELECT count(*) FROM v WHERE v.k = o.k HAVING count(*) < 1)",
        "NOT EXISTS (SELECT count(*) FROM v WHERE v.k = o.k HAVING max(w) > 0)",
        "EXISTS (SELECT count(*) FROM v WHERE v.k = o.k LIMIT 1 OFFSET 1)",
    )),
    # The join left `OFFSET` out.
    "SELECT w AS id, 1 AS r FROM v WHERE EXISTS (SELECT 1 FROM o WHERE o.k = v.k LIMIT 1 OFFSET 1)",
    "SELECT w AS id, 1 AS r FROM v WHERE NOT EXISTS (SELECT DISTINCT o.id FROM o WHERE o.k = v.k LIMIT 5 OFFSET 1)",
    "SELECT id, o.id - 4 IN (SELECT count(*) FROM v WHERE v.k = o.k) AS r FROM o",
    "SELECT id, EXISTS (SELECT count(*) FROM v WHERE v.k = o.k HAVING count(*) < 1) AS r FROM o",
    # These passed `check` and failed every run.
    *(f"SELECT id, 1 AS r FROM o WHERE {test}" for test in (
        "o.id NOT IN (SELECT v.k FROM v WHERE v.w = o.id)", "o.id NOT IN (SELECT v.w FROM v WHERE v.k = o.k)",
        "0 NOT IN (SELECT v.k FROM o AS p FULL JOIN v ON v.k = p.k)",
    )),
    "SELECT o.id AS id, EXISTS (SELECT 1 FROM v AS a WHERE a.w > 2) AS r FROM o LEFT JOIN v ON v.k = o.k",
    # The parser compared with `1 AND id > 2`.
    "SELECT id, (k IS DISTINCT FROM 1 AND id > 2) AS r FROM o",
]


# The outer joins sorted by a column that one side had filtered to a constant,
# as if the rows without a match had that value too.
@pytest.mark.parametrize("queries", [QUERIES, CORRELATED, JOINED], ids=["subqueries", "correlated", "outer joins"])
def test_views_agree_with_sqlite(repo, queries):
    def bound(query):
        return re.sub(r"\b(FROM|JOIN) ([ov])\b(?: AS (\w+))?",
                      lambda m: f"{m[1]} ${{{m[2]}}} AS {m[3] or m[2]}", query)

    views = "\n".join(
        f"let q{i} = sql`{bound(query)}`" for i, query in enumerate(queries))
    pipeline(repo, f"""
external o: {{ key id: int, k: int? }}
external v: {{ key w: int, k: int? }}
{views}
""", "")
    truth = sqlite3.connect(":memory:")
    truth.execute("CREATE TABLE o (id, k)")
    truth.execute("CREATE TABLE v (w, k)")

    def append(table, key, rows):
        tl.connect(repo).table(f"flow.tlane:{table}").append([{key: a, "k": b} for a, b in rows])
        truth.executemany(f"INSERT INTO {table} VALUES (?, ?)", rows)

    def ordered(rows):
        return sorted(rows, key=lambda row: [(x is not None, x or 0) for x in row])

    def same():
        invoke(repo, "run", "flow.tlane")
        for i, query in enumerate(queries):
            rows = invoke(repo, "sql", f'SELECT id, r FROM "flow.tlane:q{i}"')
            assert ordered((row["id"], row["r"]) for row in rows) == ordered(truth.execute(query)), query

    append("o", "id", [(1, 1), (2, 2), (3, None), (4, 4), (5, 1)])
    same()
    append("v", "w", [(1, 1), (2, 7)])
    same()
    append("v", "w", [(3, None), (4, 4)])
    append("o", "id", [(6, 7), (7, None), (8, 9)])
    same()
    tl.connect(repo).table("flow.tlane:v").delete([{"w": 3}])
    truth.execute("DELETE FROM v WHERE w = 3")
    same()


def test_a_view_cannot_store_a_system_column(repo):
    # The view ran, and then no query could read its table.
    flow = "external o: { key id: int }\nlet q = sql`SELECT id, _pos FROM ${o}`\n"
    (repo / "flow.tlane").write_text(flow)
    errors = invoke(repo, "check", status=1)["diagnostics"]
    assert any("_pos AS" in error["message"] for error in errors), errors


@pytest.mark.parametrize("select", [
    # It passed, and then every run failed.
    "a.id, (SELECT max(b.k) FROM ${o} b WHERE b.id < a.id) AS r FROM ${o} a",
    # It passed, and an `a` without a match had no count instead of 0.
    "a.id FROM ${o} a WHERE EXISTS (SELECT 1 FROM (SELECT count(*) AS n FROM ${o} b WHERE b.k = a.id) s"
    " JOIN ${o} c ON c.k = s.n)",
])
def test_check_refuses_a_subquery_the_engine_cannot_run(repo, select):
    (repo / "flow.tlane").write_text(f"external o: {{ key id: int, k: int? }}\nlet q = sql`SELECT {select}`\n")
    errors = invoke(repo, "check", status=1)["diagnostics"]
    assert any("subquery" in error["message"] for error in errors), errors


def test_a_query_can_return_only_nulls(repo):
    # The page has no buffers. The client waited for more of it.
    pipeline(repo, "let one = [1]\n", "")
    invoke(repo, "run", "flow.tlane")
    assert invoke(repo, "sql", 'SELECT NULL AS x FROM "flow.tlane:one"') == [{"x": None}]
    assert invoke(repo, "sql", "SELECT NULL AS x") == [{"x": None}]


def test_a_file_can_hold_many_views(repo):
    # All views are planned in one task, which ran out of its budget of polls.
    views = "\n".join(
        f"let q{i} = sql`SELECT DISTINCT a.value + {i} AS n FROM ${{one}} AS a RIGHT JOIN ${{one}} AS b"
        " ON a.value = b.value ORDER BY n LIMIT 3`" for i in range(200))
    pipeline(repo, f"let one = [1]\n{views}\n", "")
    assert invoke(repo, "run", "flow.tlane:q199")["status"] == "succeeded"
    assert invoke(repo, "sql", 'SELECT n FROM "flow.tlane:q199"') == [{"n": 200}]
