"""The same condition or column in another spelling gives the same answer."""
import json

from sdk_project import pipeline
from sdk_retry import invoke


def values(repo, name, column="v"):
    return [row[column] for row in invoke(repo, "sql", f'SELECT * FROM "flow.tlane:{name}" ORDER BY _pos')]


def test_a_literal_may_stand_on_either_side(repo):
    # Two conditions on one column were merged without a look at the sides.
    pipeline(repo, """
type Row { k: int, x: int }
let left: Row = [{ k: 7, x: 1 }, { k: 7, x: 2 }, { k: 8, x: 3 }]
let right: Row = [{ k: 7, x: 2 }]
let inside = sql`SELECT l.x AS v FROM ${left} l WHERE 7 IN (SELECT r.k FROM ${right} r WHERE r.k = 7) ORDER BY l.x`
let outside = sql`SELECT l.x AS v FROM ${left} l WHERE 7 NOT IN (SELECT r.k FROM ${right} r WHERE r.k = 7)`
let equal = sql`SELECT l.x AS v FROM ${left} l JOIN ${right} r ON l.x = 2 AND 2 = l.x`
let above = sql`SELECT l.x AS v FROM ${left} l JOIN ${right} r ON l.x >= 2 AND 2 < l.x`
""")
    invoke(repo, "run", "flow.tlane")
    assert {name: values(repo, name) for name in ("inside", "outside", "equal", "above")} == {
        "inside": [1, 2, 3], "outside": [], "equal": [2], "above": [3],
    }


def test_a_sort_may_read_no_column(repo):
    pipeline(repo, """
type Row { k: int }
let rows: Row = [{ k: 1 }, { k: 2 }, { k: 3 }]
let places = sql`SELECT row_number() OVER (ORDER BY random()) AS v FROM ${rows} ORDER BY v`
let sampled = sql`SELECT count(*) AS v FROM (SELECT k FROM ${rows} ORDER BY random() LIMIT 2) AS s`
let whole = sql`SELECT count(*) OVER (PARTITION BY (SELECT max(k) FROM ${rows})) AS v FROM ${rows}`
""")
    invoke(repo, "run", "flow.tlane")
    assert values(repo, "places") == [1, 2, 3]
    assert values(repo, "sampled") == [2]
    assert values(repo, "whole") == [3, 3, 3]


def test_a_view_reads_a_column_called_user(repo):
    # The parser takes a bare `user` for a function. The view did not depend
    # on the column, so it failed or served rows from before the edit.
    def flow(first, second):
        pipeline(repo, f"""
type Order {{ id: str, {first}: str, {second}: str }}
let orders: Order = jsonl("orders.jsonl")
let named = sql`SELECT id AS v FROM ${{orders}} shop WHERE user = 'ada' AND shop.user = 'ada'`
let all = sql`SELECT * FROM ${{orders}} shop WHERE user = 'ada'`
""")
        rows = [("o1", "ada", "ben"), ("o2", "ben", "ada")]
        (repo / "orders.jsonl").write_text(
            "".join(json.dumps({"id": i, first: a, second: b}) + "\n" for i, a, b in rows))
        invoke(repo, "run", "flow.tlane")
        return values(repo, "named"), values(repo, "all", "id")

    assert flow("user", "buyer") == (["o1"], ["o1"])
    assert flow("buyer", "user") == (["o2"], ["o2"])


def test_distinct_on_reads_an_output_first(repo):
    # Both views had one identity, so they shared the result of the first.
    pipeline(repo, """
type Row { email: str }
let rows: Row = [{ email: "Ada" }, { email: "ada" }, { email: "ben" }]
let spelled = sql`SELECT DISTINCT ON (email) lower(email) AS address FROM ${rows}`
let folded = sql`SELECT DISTINCT ON (email) lower(email) AS email FROM ${rows}`
""")
    invoke(repo, "run", "flow.tlane")
    assert sorted(values(repo, "spelled", "address")) == ["ada", "ada", "ben"]
    assert sorted(values(repo, "folded", "email")) == ["ada", "ben"]
