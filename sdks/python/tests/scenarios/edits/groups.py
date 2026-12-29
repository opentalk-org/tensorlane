"""One edited row reruns only the call of its own group."""

import socket

import pytest
import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke

PYTHON = """
from collections.abc import Iterator
import socket

def balance(owed: list[int], paid: Iterator[str]) -> str:
    return note(f"{sum(owed)}/", paid)

def join(paid: Iterator[str]) -> str:
    return note("", paid)

def note(prefix: str, paid: Iterator[str]) -> str:
    total = size = 0
    for text in paid:
        total += int(text[0])
        size += len(text)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(b"call", ADDRESS)
    return f"{prefix}{total}/{size}"
"""

# A replay holds at most 128 MiB: the large table has 160 MB in two blocks.
SHAPES = {
    "cogroup": (30, 3, "balance(orders.owed, payments.text cogroup by orders.name == payments.uid)"),
    "over_the_replay_limit": (4000, 40_000, "join(payments.text group by payments.uid)"),
}


@pytest.mark.parametrize("shape", SHAPES)
def test_a_text_column_read_as_an_iterator_keeps_other_groups(repo, shape):
    # Every group ran again when an iterator read a text column. An input too
    # large for a replay is still computed again in full, and never fails.
    count, size, call = SHAPES[shape]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.3)

        def calls():
            seen = 0
            try:
                while sink.recv(16):
                    seen += 1
            except TimeoutError:
                return seen

        pipeline(repo, f"""
from "leaf.py" import balance, join
external orders: {{ key id: int, name: str, owed: int }}
external payments: {{ key id: int, uid: str, text: str }}
let answer = {call}
""", PYTHON.replace("ADDRESS", repr(sink.getsockname())))
        payments = tl.connect(repo).table("flow.tlane:payments")
        digits = [i % 9 for i in range(count)]

        def pay(positions):
            payments.upsert([{"id": i, "uid": f"u{i % 5}", "text": str(digits[i]) * size} for i in positions])

        def check(expected):
            assert invoke(repo, "run", "flow.tlane:answer")["status"] == "succeeded"
            assert calls() == expected
            rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer" ORDER BY _pos')
            owed = [f"{i}/" if shape == "cogroup" else "" for i in range(5)]
            assert [r["value"] for r in rows] == [
                f"{owed[i]}{sum(digits[i::5])}/{size * len(digits[i::5])}" for i in range(5)
            ]

        tl.connect(repo).table("flow.tlane:orders").upsert([{"id": i, "name": f"u{i}", "owed": i} for i in range(5)])
        for start in range(0, count, 500):
            pay(range(start, min(start + 500, count)))
        check(5)
        digits[2] = 8
        pay([2])
        check(1 if shape == "cogroup" else 5)


def test_large_bytes_inside_a_list_keep_other_groups(repo):
    # The kept rows hold descriptors there, and every run after an edit failed.
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from ._types import Item, Packed

def collect(data: list[bytes]) -> Packed:
    return Packed(parts=data, items=[Item(name="x", data=d) for d in data])

def describe(parts: list[bytes], items: list[Item]) -> str:
    assert [bytes(i.data) for i in items] == [bytes(p) for p in parts]
    return " ".join(f"{bytes(p)[:1].decode()}{len(p)}" for p in parts)
""")
    pipeline(repo, """
from "ops/leaf.py" import collect, describe
type Item { name: str, data: bytes }
type Packed { parts: list[bytes], items: list[Item] }
external files: { key id: int, owner: str, data: bytes }
let answer = collect(files.data group by files.owner)
let shown = describe(answer.parts, answer.items)
""")
    files = tl.connect(repo).table("flow.tlane:files")
    files.upsert([{"id": i, "owner": "abc"[i], "data": b"xyz"[i:i + 1] * 70_000} for i in range(3)])

    def shown():
        run = invoke(repo, "run", "flow.tlane:shown")
        assert run["status"] == "succeeded", run
        return [r["value"] for r in invoke(repo, "sql", 'SELECT value FROM "flow.tlane:shown" ORDER BY _pos')]

    assert shown() == ["x70000", "y70000", "z70000"]
    files.upsert([{"id": 1, "owner": "b", "data": b"Y" * 70_001}])
    assert shown() == ["x70000", "Y70001", "z70000"]
    calls = invoke(repo, "sql", "SELECT rows_out, rows_cached FROM calls")
    assert (3, 2) in [(c["rows_out"], c["rows_cached"]) for c in calls], calls


def test_groups_of_several_blocks_keep_lists_of_every_size(repo):
    # A small list was charged for the whole buffer it was cut from, and kept
    # rows failed once one stored block held its bytes inline and another not.
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from ._types import Packed

def pack(sizes: list[int]) -> Packed:
    return Packed(vector=[float(sizes[0])] * 128, parts=[b"x" * size for size in sizes])

def count(parts: list[bytes]) -> int:
    return sum(len(part) for part in parts)
""")
    pipeline(repo, """
from "ops/leaf.py" import count, pack
type Packed { vector: list[float], parts: list[bytes] }
external x: { key id: int, name: str, size: int }
let packed = pack(x.size group by x.name)
let shown = count(packed.parts)
""")
    table = tl.connect(repo).table("flow.tlane:x")
    expected = [0, 5] + [0] * 2098
    table.upsert([{"id": i, "name": f"k{i}", "size": size} for i, size in enumerate(expected)])

    def check():
        run = invoke(repo, "run", "flow.tlane")
        assert run["status"] == "succeeded", run
        rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:shown" ORDER BY _pos')
        assert [r["value"] for r in rows] == expected
        rows = invoke(repo, "sql", 'SELECT vector FROM "flow.tlane:packed" ORDER BY _pos')
        assert [r["vector"] for r in rows] == [[float(size)] * 128 for size in expected]

    check()
    for i, size in ((2099, 70_000), (3, 7)):
        expected[i] = size
        table.upsert([{"id": i, "name": f"k{i}", "size": size}])
        check()


def test_records_from_an_edit_and_a_function_share_a_list_column(repo):
    # Only an edited table labels the items of a list with their type.
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from ._types import Item, Row

def grow(note: list[Item]) -> Row:
    return Row(note=[Item(a=item.a + 1) for item in note])

def total(notes: list[list[Item]]) -> int:
    return sum(item.a for note in notes for item in note)
""")
    pipeline(repo, """
from "ops/leaf.py" import grow, total
type Item { a: int }
type Row { note: list[Item] }
external e: { key id: int, note: list[Item] }
let made = grow(e.note)
temp let live = [...e pick { note }, ...made]
let answer = total(live.note group all)
let ramp = loop(max_iters = 2) {
  let state = [...e pick { note }, ...more]
  let more = grow(state.note)
  return state
}
let ramped = total(ramp.note group all)
""")
    tl.connect(repo).table("flow.tlane:e").upsert([{"id": 0, "note": [{"a": 3}]}, {"id": 1, "note": []}])
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    for name, expected in (("answer", 7), ("ramped", 12)):
        assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": expected}]
