"""Results that were reused although their inputs or their code differed."""
from datetime import datetime, timedelta, timezone

import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke


def rows(repo, table, columns="value", order="ORDER BY _pos"):
    found = invoke(repo, "sql", f'SELECT {columns} FROM "flow.tlane:{table}" {order}')
    return [tuple(row.values()) if len(row) > 1 else next(iter(row.values())) for row in found]


def test_groups_by_timestamp_follow_every_edit(repo):
    # Stored keys and worker keys named different timezones, so no edited
    # group was ever found in the previous output.
    pipeline(repo, """
from "leaf.py" import total
external events: { key id: int, at: timestamp, v: int }
let sums = total(events.v group by events.at)
""", """
def total(vs: list[int]) -> int:
    return sum(vs)
""")
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    events = tl.connect(repo).table("flow.tlane:events")
    row = lambda i, day, v: {"id": i, "at": start + timedelta(days=day), "v": v}
    events.append([row(1, 0, 1), row(2, 1, 20), row(3, 0, 300)])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "sums") == [301, 20]
    events.append([row(4, 0, 4000)])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "sums") == [4301, 20]
    events.delete([{"id": 1}])
    invoke(repo, "run", "flow.tlane")
    assert sorted(rows(repo, "sums")) == [20, 4300]


def test_equal_values_of_different_types_are_separate_calls(repo):
    # The value index was shared by every call of a function, but its keys
    # did not say how a tensor's elements are arranged.
    pipeline(repo, """
from "leaf.py" import flat, square, shape
let n = [1, 2, 3]
let row = flat(n.value)
let grid = square(n.value)
let of_row = shape(row.value)
let of_grid = shape(grid.value)
""", """
import time
from tensorlane import Tensor

def flat(n: int) -> 'Tensor[f64,4]':
    return [n, n + 1, n + 2, n + 3]

def square(n: int) -> 'Tensor[f64,2,2]':
    return [n, n + 1, n + 2, n + 3]

def shape(x: Tensor) -> str:
    time.sleep(0.002)
    return str(tuple(x.shape))
""")
    invoke(repo, "run", "flow.tlane:of_row")
    invoke(repo, "run", "flow.tlane:of_grid")
    assert rows(repo, "of_row") == ["(4,)"] * 3
    assert rows(repo, "of_grid") == ["(2, 2)"] * 3


def test_sql_star_options_follow_the_named_column(repo):
    source = """
let raw = [{ x: 1, y: 10 }, { x: 2, y: 20 }]
let same = raw pick { x, y }
let swapped = raw pick { x as y, y as x }
let same_rest = sql`SELECT * EXCLUDE (x) FROM ${same}`
let swapped_rest = sql`SELECT * EXCLUDE (x) FROM ${swapped}`
let same_plus = sql`SELECT * REPLACE (x + 100 AS x) FROM ${same}`
let swapped_plus = sql`SELECT * REPLACE (x + 100 AS x) FROM ${swapped}`
"""
    pipeline(repo, source)
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "same_rest", "y") == [10, 20]
    assert rows(repo, "swapped_rest", "y") == [1, 2]
    assert rows(repo, "same_plus", "x, y") == [(101, 10), (102, 20)]
    assert rows(repo, "swapped_plus", "x, y") == [(110, 1), (120, 2)]


def test_sql_reads_large_bytes_after_an_edit(repo):
    # Selected rows were read without the content behind their descriptors.
    pipeline(repo, """
external files: { key id: int, data: bytes }
let copy = sql`SELECT id, data FROM ${files}`
""")
    files = tl.connect(repo).table("flow.tlane:files")
    files.append([{"id": 0, "data": b"a" * 70_000}, {"id": 1, "data": b"b"}])
    invoke(repo, "run", "flow.tlane")
    files.upsert([{"id": 1, "data": b"cc"}])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "copy", "id, data") == [(0, "61" * 70_000), (1, "6363")]
