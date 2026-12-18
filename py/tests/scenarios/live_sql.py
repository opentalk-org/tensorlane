"""The producer holds its next item until a real downstream iterator reads the first."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("projection, first, total, late", [
    ("value AS y", 11, 23, False),
    ("value AS y FROM ${raw} WHERE value = 11", 11, 11, False),
    ("value * 3 AS y FROM ${raw} WHERE value > 10", 33, 69, False),
    ("value AS y FROM ${raw} WHERE value > 10", 11, None, True),
])
def test_sql_before_source_eof(repo, projection, first, total, late):
    if "FROM" not in projection:
        projection += " FROM ${raw}"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(5)
        pipeline(repo, f"""
from "leaf.py" import source, consume
let raw = source()
let view = sql`SELECT {projection}`
let answer = consume(view.y group all)
""", f"""
from collections.abc import Iterator
import socket

ADDR = {receiver.getsockname()!r}

def source() -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(10)
        yield 11
        gate.sendto(b"holding", ADDR)
        response, peer = gate.recvfrom(128)
        if response != b"release" or peer != ADDR:
            raise RuntimeError("unapproved release")
        if {late}:
            raise RuntimeError("failure after provisional SQL output")
        yield 12

def consume(rows: Iterator[int]) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        total = 0
        for row in rows:
            out.sendto(str(row).encode(), ADDR)
            total += row
        return total
""")
        run = invoke(repo, "run", "flow.tlane:answer", "--detach")["run_id"]
        observed = dict(receiver.recvfrom(128) for _ in range(2))
        assert set(observed) == {b"holding", str(first).encode()}
        assert invoke(repo, "status", run)["status"] == "running"
        assert invoke(repo, "branch") == []
        receiver.sendto(b"release", observed[b"holding"])
        info = invoke(repo, "wait", run, "--timeout", "15s", status=int(late))
        assert info == invoke(repo, "status", run)
        if late:
            assert info["status"] == "failed"
            assert "failure after provisional SQL output" in info["error"]
            assert invoke(repo, "branch") == []
        else:
            assert info["status"] == "succeeded"
            assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"') == [{"value": total}]
            assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


@pytest.mark.parametrize("n", [0, 1, 1023, 1024, 1025, 4099])
def test_sql_sparse_membership_after_live_filter(repo, n):
    pipeline(repo, """
from "leaf.py" import source, consume
let raw = source()
let picked = sql`SELECT value AS x FROM ${raw} WHERE value % 3 != 0`
let mapped = sql`SELECT x * 3 AS y FROM ${picked}`
let answer = consume(mapped.y group all)
""", f"""
from collections.abc import Iterator

def source() -> Iterator[int]:
    for i in range({n}):
        yield (i * 37 + 7) % 113

def consume(rows: Iterator[int]) -> int:
    return sum(rows)
""")
    ids = None
    for cold in [True, False]:
        info = invoke(repo, "run", "flow.tlane:answer")
        assert info["status"] == "succeeded" and info["leases"] == (4 if cold else 0)
        source = invoke(repo, "sql", 'SELECT _id,_pos,value FROM "flow.tlane:raw"')
        assert [x["_pos"] for x in source] == list(range(n))
        assert [x["value"] for x in source] == [(i * 37 + 7) % 113 for i in range(n)]
        keys = [x["_id"] for x in source]
        assert len(set(keys)) == n
        if not cold:
            assert keys == ids
        ids = keys
        expected = [r for r in source if r["value"] % 3]
        for table, field, factor in [("picked", "x", 1), ("mapped", "y", 3)]:
            actual = invoke(repo, "sql", f'SELECT _id,_pos,{field} FROM "flow.tlane:{table}"')
            assert actual == [
                {"_id": r["_id"], "_pos": r["_pos"], field: factor * r["value"]}
                for r in expected
            ]
        result = invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"')
        assert result == [{"value": 3 * sum(r["value"] for r in expected)}]
