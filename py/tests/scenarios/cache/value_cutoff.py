"""Early cutoff by consumed values (docs/storage.md, "Cache checks").

A step whose upstream lineage changed but whose consumed values are equal is
sealed from the earlier result. Each call sends one datagram, so these tests
count executed calls, not leases: the edited literal itself is a new source
and is still written. Workers cannot write into the project.

Value reuse is decided by measured cost (docs/runtime.md: probes pay above
50 µs of compute per row), so every call here costs about 2 ms, like the
model and API calls reuse exists for. A microsecond call is never probed.
"""

import socket

import pytest

from sdk_project import pipeline
from sdk_retry import invoke


PYTHON = """
import socket, time

def log(name: str) -> None:
    time.sleep(0.002)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(name.encode(), ADDRESS)

def shout(text: str) -> str:
    log("shout")
    return text.upper()

def tag(text: str) -> str:
    log("tag")
    return text + "!"
"""


@pytest.fixture
def counter():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        yield sink


def code(counter):
    return PYTHON.replace("ADDRESS", repr(counter.getsockname()))


def calls(counter):
    """Every datagram sent during the finished run, then none."""
    names = []
    counter.settimeout(0.5)
    try:
        while True:
            names.append(counter.recv(64).decode())
    except TimeoutError:
        return sorted(names)


def rows(repo, name):
    query = f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos'
    return [r["value"] for r in invoke(repo, "sql", query)]


def test_unused_literal_column_edit_is_a_full_hit(repo, counter):
    def source(prices):
        pipeline(repo, f"""
from "leaf.py" import shout, tag
let items = [{{name: "ab", price: {prices[0]}}}, {{name: "cd", price: {prices[1]}}}]
let loud = shout(items.name)
let marked = tag(loud.value)
""", code(counter))

    source((1, 2))
    assert invoke(repo, "run", "flow.tlane", "loud", "marked")["status"] == "succeeded"
    assert calls(counter) == ["shout", "shout", "tag", "tag"]
    assert rows(repo, "marked") == ["AB!", "CD!"]

    # Only the unconsumed column changes: no call runs again.
    source((3, 4))
    assert invoke(repo, "run", "flow.tlane", "loud", "marked")["status"] == "succeeded"
    assert calls(counter) == []
    assert rows(repo, "loud") == ["AB", "CD"]
    assert rows(repo, "marked") == ["AB!", "CD!"]


def test_code_fix_with_equal_output_stops_downstream(repo, counter):
    def source(body):
        python = code(counter).replace("    return text.upper()", body)
        pipeline(repo, """
from "leaf.py" import shout, tag
let items = ["ab", "cd"]
let loud = shout(items.value)
let marked = tag(loud.value)
""", python)

    source("    return text.upper()")
    assert invoke(repo, "run", "flow.tlane", "marked")["status"] == "succeeded"
    assert calls(counter) == ["shout", "shout", "tag", "tag"]

    # The fix changes the code but not its output for these rows.
    source("    return str(text).upper()")
    assert invoke(repo, "run", "flow.tlane", "marked")["status"] == "succeeded"
    assert calls(counter) == ["shout", "shout"]
    assert rows(repo, "marked") == ["AB!", "CD!"]


def test_equal_columns_with_different_membership_compute(repo, counter):
    def source(items):
        pipeline(repo, f"""
from "leaf.py" import shout, tag
let items = [{items}]
let loud = shout(items.value)
""", code(counter))

    source('"ab", "cd"')
    assert invoke(repo, "run", "flow.tlane", "loud")["status"] == "succeeded"
    assert calls(counter) == ["shout", "shout"]
    source('"ab", "cd", "ef"')
    assert invoke(repo, "run", "flow.tlane", "loud")["status"] == "succeeded"
    # The two-row result must not be rebound to three rows.
    assert "shout" in calls(counter)
    assert rows(repo, "loud") == ["AB", "CD", "EF"]


def test_equal_arguments_in_other_lists_are_reused(repo, counter):
    def source(*lists):
        lets = "\n".join(f"let l{i} = [{items}]\nlet r{i} = shout(l{i}.value)" for i, items in enumerate(lists))
        pipeline(repo, 'from "leaf.py" import shout\n' + lets + "\n", code(counter))
        targets = [f"r{i}" for i in range(len(lists))]
        assert invoke(repo, "run", "flow.tlane", *targets)["status"] == "succeeded"
        return [rows(repo, t) for t in targets]

    assert source('"cat", "dog", "giraffe"') == [["CAT", "DOG", "GIRAFFE"]]
    assert calls(counter) == ["shout"] * 3
    # "cat" was computed by another list on the previous run.
    assert source('"cat", "dog", "giraffe"', '"cat", "fox"') == [["CAT", "DOG", "GIRAFFE"], ["CAT", "FOX"]]
    called = calls(counter)
    assert called == ["shout"], called


KEYED = """
from collections.abc import Iterator
from ._types import Chunk
import socket, time

def log(name: str) -> None:
    time.sleep(0.002)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(name.encode(), ADDRESS)

def split_sections(text: str) -> Iterator[Chunk]:
    log("split")
    for part in text.split("|"):
        section_id, body = part.split(":")
        yield Chunk(section_id=section_id, body=body)

def measure(body: str) -> int:
    log("measure")
    return len(body)
"""


def test_external_row_edit_keeps_keyed_children(repo, counter):
    """docs/lang.md, @key: one edited `notes` row re-splits only that row."""
    import tensorlane as tl

    (repo / "ops").mkdir()
    (repo / "ops/defs.py").write_text(KEYED.replace("ADDRESS", repr(counter.getsockname())))
    pipeline(repo, """
from "ops/defs.py" import split_sections, measure
type Chunk { section_id: str, body: str }
external notes: { key id: str, text: str }
let chunks = split_sections(notes.text, @key="section_id")
let sizes = measure(chunks.body)
""")
    notes = tl.connect(repo).table("flow.tlane:notes")
    notes.append([dict(id="a", text="intro:hi|body:bye"), dict(id="b", text="intro:solo")])
    assert invoke(repo, "run", "flow.tlane", "sizes")["status"] == "succeeded"
    assert calls(counter) == ["measure"] * 3 + ["split"] * 2

    def children():
        query = 'SELECT _id, section_id, body FROM "flow.tlane:chunks" ORDER BY _pos'
        return [(r["_id"], r["section_id"], r["body"]) for r in invoke(repo, "sql", query)]

    before = children()
    notes.upsert(dict(id="b", text="intro:solo2"))
    assert invoke(repo, "run", "flow.tlane", "sizes")["status"] == "succeeded"
    # The sibling row is not re-split and only the new body is measured.
    assert calls(counter) == ["measure", "split"]
    after = children()
    assert after[:2] == before[:2]
    assert after[2][1:] == ("intro", "solo2")
    # A keyed child keeps its identity while its parent row and key do.
    assert after[2][0] == before[2][0]
    sizes = invoke(repo, "sql", 'SELECT _id, value FROM "flow.tlane:sizes" ORDER BY _pos')
    assert [(r["_id"], r["value"]) for r in sizes] == [(c[0], len(c[2])) for c in after]


def test_moved_data_file_is_a_full_hit(repo, counter):
    """A repository data file is identified by content, never by path."""
    (repo / "data").mkdir()
    (repo / "data/notes.jsonl").write_text('{"text": "ab"}\n{"text": "cd"}\n')

    def source(path):
        pipeline(repo, f"""
from "leaf.py" import shout
type Note {{ text: str }}
let notes: Note = jsonl("{path}")
let loud = shout(notes.text)
""", code(counter))
        return invoke(repo, "run", "flow.tlane", "loud")

    assert source("data/notes.jsonl")["status"] == "succeeded"
    assert calls(counter) == ["shout", "shout"]
    (repo / "data/notes.jsonl").rename(repo / "data/moved.jsonl")
    moved = source("data/moved.jsonl")
    assert (moved["status"], moved["leases"]) == ("succeeded", 0)
    assert calls(counter) == []
    assert rows(repo, "loud") == ["AB", "CD"]


def test_a_tuple_call_reuses_equal_inputs(repo):
    # Its parent runs again after a code change and returns the same values.
    # The one-output form of the call ran no row, the tuple ran all of them.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as counter:
        counter.bind(("127.0.0.1", 0))
        counter.settimeout(0.2)

        def calls():
            total = 0
            try:
                while counter.recv(16):
                    total += 1
            except TimeoutError:
                return total

        for version in range(2):
            pipeline(repo, """
from "leaf.py" import base, two
let numbers = [1, 2, 3, 4, 5, 6]
let first = base(numbers.value)
let wide = first extend { (a, b) = two(wide.value) }
""", f"""
import socket, time

def base(x: int) -> int:
    version = {version}
    return x * 2

def two(x: int) -> tuple[int, str]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.sendto(b"call", {counter.getsockname()!r})
    time.sleep(0.01)
    return x + 1, str(x)
""")
            assert invoke(repo, "run", "flow.tlane:wide")["status"] == "succeeded"
            assert calls() == (0 if version else 6)
            rows = invoke(repo, "sql", 'SELECT a, b FROM "flow.tlane:wide" ORDER BY _pos')
            assert rows == [{"a": x * 2 + 1, "b": str(x * 2)} for x in range(1, 7)]
