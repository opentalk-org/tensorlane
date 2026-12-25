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


@pytest.mark.parametrize("source", ["closed", "open"])
@pytest.mark.parametrize("where", ["", " WHERE value > 2"])
def test_temporary_sql_lookups(repo, source, where):
    values = "supply()" if source == "open" else "[2,3,7]"
    pipeline(repo, f"""
from "leaf.py" import supply, consume
let raw = {values}
temp let lookup = sql`SELECT value * 10 AS value FROM ${{raw}}{where}`
let out = consume(broadcast(lookup.value))
""", """
from collections.abc import Iterator

def supply() -> Iterator[int]:
    yield from (2, 3, 7)

def consume(values: list[int]) -> int:
    return sum(i * value for i, value in enumerate(values, 1))
""")
    run = ("run", "flow.tlane:out")
    result = invoke(repo, *run)
    assert result["status"] == "succeeded", result
    expected = 170 if where else 290
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"') == [{"value": expected}]
    payloads = [f for f in (repo / ".tensorlane/objects").iterdir() if f.is_file()]
    assert len(payloads) == 2, payloads
    assert invoke(repo, *run)["leases"] == 0


def test_temporary_join_projection(repo):
    """The TTS speaker path joins into a temporary domain before fan-out."""
    pipeline(repo, """
from "leaf.py" import scale, add, compare
let raw = [{ id: 1, n: 2 }, { id: 2, n: 5 }]
let chosen = [1]
temp let matched = sql`
  SELECT source.id, source.n FROM ${raw} source
  JOIN ${chosen} selection ON source.id = selection.value
`
let references = matched extend {
  temp wav = scale(matched.n)
  first = scale(references.wav)
  second = add(references.wav, matched.n)
}
let compared = compare(
  raw.n,
  references.first,
  references.second cogroup by raw.id == references.id,
)
""", """
from collections.abc import Iterator

def scale(n: int) -> int:
    return n * 2

def add(x: int, y: int) -> int:
    return x + y

def compare(values: Iterator[int], a: list[int], b: list[int]) -> Iterator[int]:
    for v in values:
        yield v + sum(a) + sum(b)
""")
    command = ("run", "flow.tlane:compared")
    assert invoke(repo, *command)["status"] == "succeeded"
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:compared" ORDER BY _pos') == [
        {"value": 16}, {"value": 5}
    ]
    assert invoke(repo, *command)["leases"] == 0


def test_temporary_inline_source(repo):
    pipeline(repo, """
from "leaf.py" import scale
temp let records = [{ n: 9, m: 1 }, { n: 4, m: 6 }]
let doubled = scale(records.n)
let projected = scale(records.m)
""", """
def scale(n: int) -> int:
    return n * 2
""")
    run = ("run", "flow.tlane:doubled", "flow.tlane:projected")
    assert invoke(repo, *run)["status"] == "succeeded"
    for table, expected in (("doubled", [18, 8]), ("projected", [2, 12])):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{table}" ORDER BY _pos')
        assert [row["value"] for row in rows] == expected
    assert invoke(repo, *run)["leases"] == 0


def test_aligned_sql_streams_before_exact_map_finishes(repo):
    import tensorlane as tl

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(5)
        pipeline(repo, """
from "leaf.py" import produce, observe
external seeds: { key id: int, x: int }
let mapped = produce(seeds.x)
let view = sql`SELECT value * 2 AS y FROM ${mapped}`
let answer = observe(view.y)
""", f"""
import socket

ADDR = {receiver.getsockname()!r}

def produce(x: int) -> int:
    if x == 12:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.settimeout(10)
            gate.sendto(b"holding", ADDR)
            response, peer = gate.recvfrom(128)
            if response != b"release" or peer != ADDR:
                raise RuntimeError("unapproved release")
    return x

def observe(y: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(str(y).encode(), ADDR)
    return y + 1
""")
        # Two separate appended blocks so the Exact-volume Map1To1 emits block 0
        # before processing block 1.
        seeds = tl.connect(repo).table("flow.tlane:seeds")
        seeds.append([dict(id=1, x=11)])
        seeds.append([dict(id=2, x=12)])
        run = invoke(repo, "run", "flow.tlane:answer", "--detach")["run_id"]
        observed = dict(receiver.recvfrom(128) for _ in range(2))
        assert set(observed) == {b"holding", b"22"}
        receiver.sendto(b"release", observed[b"holding"])
        info = invoke(repo, "wait", run, "--timeout", "15s")
        assert info["status"] == "succeeded"
        assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer" ORDER BY _pos') == [
            {"value": 23}, {"value": 25}
        ]
        assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0
