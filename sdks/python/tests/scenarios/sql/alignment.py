"""Derived inputs stay aligned with their ancestor rows across Python and SQL."""
import tensorlane as tl
from sdk_project import pipeline, repo, finish


def test_filter_gathers_ancestor_cells_in_either_argument_order(repo):
    pipeline(repo, """
from "leaf.py" import combine
type Point { x: int, y: int }
let raw: Point = [{x:0,y:6},{x:4,y:7},{x:1,y:8},{x:2,y:7},{x:0,y:9},{x:3,y:9},{x:4,y:7}]
let picked = sql`SELECT y FROM ${raw} WHERE x > 1`
let first = combine(raw.x, picked.y)
let second = combine(picked.y, raw.x)
let narrower = sql`SELECT y FROM ${picked} WHERE y < 9`
let nested = combine(raw.x, narrower.y)
let no_rows = sql`SELECT x FROM ${raw} WHERE x > 10`
let empty = combine(no_rows.x, raw.y)
""", """
def combine(x: int, y: int) -> int:
    return x * 100 + y
""")
    db = tl.connect(repo)
    targets = [f"flow.tlane:{name}" for name in ("first", "second", "nested", "empty")]
    finish(db.run(targets))
    ids = db.sql('select _id from "flow.tlane:raw" order by _pos').all()
    assert len({r["_id"] for r in ids}) == 7
    for name, positions, outputs in [
        ("first", [1, 3, 5, 6], [407, 207, 309, 407]),
        ("second", [1, 3, 5, 6], [704, 702, 903, 704]),
        ("nested", [1, 3, 6], [407, 207, 407]),
        ("empty", [], []),
    ]:
        rows = db.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos').all()
        assert rows == [
            dict(ids[pos], _pos=pos, value=value)
            for pos, value in zip(positions, outputs, strict=True)
        ]
    assert finish(db.run(targets))["leases"] == 0


def test_extension_fields_reach_python_and_sql_with_shared_and_empty_inputs(repo):
    pipeline(repo, """
from "leaf.py" import transform, add
let raw = [1, 2, 3]
let derived = raw extend { y = transform(raw.value) }
let via_python = transform(derived.y)
let via_sql = sql`SELECT y FROM ${derived}`
let shared = [7]
let scalar = transform(shared.value)
let both = add(shared.value, raw.value)
let empty: int = []
let mapped = transform(empty.value)
""", """
def transform(x: int) -> int:
    return x * 2 + 1

def add(x: int, y: int) -> int:
    return x + y
""")
    db = tl.connect(repo)
    expected = {"via_python": [7, 11, 15], "via_sql": [3, 5, 7], "scalar": [15],
                "both": [8, 9, 10], "empty": [], "mapped": []}
    targets = [f"flow.tlane:{name}" for name in expected]
    for cold in (True, False):
        result = finish(db.run(targets))
        assert (result["leases"] > 0) == cold
        for name, values in expected.items():
            field = "y" if name == "via_sql" else "value"
            rows = db.sql(f'select {field} from "flow.tlane:{name}" order by _pos').all()
            assert rows == [{field: v} for v in values]
