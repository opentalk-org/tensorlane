"""A file table follows its file and its declaration."""
import json

import tensorlane as tl
import pytest

from sdk_project import pipeline
from sdk_retry import invoke


def write(repo, rows):
    (repo / "rows.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))


@pytest.mark.parametrize("columns, rows", [
    ("id: int, x: int, y: int", [{"id": 1, "x": 2, "y": 3}]),
    ("x: int", [{"x": 2}]),
    ("x: int, id: int", [{"x": 2, "id": 1}]),
    ("id: int, x: str", [{"id": 1, "x": "two"}]),
])
def test_a_file_table_can_change_its_columns(repo, columns, rows):
    # A file has no stored edits. Its new type was refused after one run.
    def flow(columns):
        kind = "str" if "x: str" in columns else "int"
        pipeline(repo, f"""
from "leaf.py" import text
type Row {{ {columns} }}
let data: Row = jsonl("rows.jsonl")
let out = text(data.x)
""", f"""
def text(x: {kind}) -> str:
    return f"<{{x}}>"
""")

    write(repo, [{"id": 1, "x": 5}, {"id": 2, "x": 6}])
    flow("id: int, x: int")
    invoke(repo, "run", "flow.tlane")
    write(repo, rows)
    flow(columns)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:data"') == rows
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"') == [{"value": f"<{rows[0]['x']}>"}]
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0


def test_a_spread_joins_a_file_with_large_nested_bytes(repo):
    # A list keeps a byte value over 64 KiB as a stored descriptor.
    pipeline(repo, """
from "leaf.py" import sizes
type Row { parts: list[bytes] }
external big: Row
let small: Row = jsonl("rows.jsonl")
let all = [...small, ...big]
let out = sizes(all.parts)
""", """
def sizes(parts: list[bytes]) -> list[int]:
    return [len(part) for part in parts]
""")
    write(repo, [{"parts": ["YWJj"]}])
    tl.connect(repo).table("flow.tlane:big").append([{"parts": [b"x" * 65537, b"y"]}])
    assert invoke(repo, "run", "flow.tlane:all")["status"] == "succeeded"
    assert invoke(repo, "run", "flow.tlane:all")["leases"] == 0
    invoke(repo, "run", "flow.tlane:out")
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out" ORDER BY _pos')
    assert [row["value"] for row in rows] == [3, 65537, 1]
