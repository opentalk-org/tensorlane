"""Programs that once failed, lost order or could not be rebuilt."""
import pytest

import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke


def values(repo, table):
    rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{table}" ORDER BY _pos')
    return [row["value"] for row in rows]


def cached(repo, *tables):
    run = invoke(repo, "run", "flow.tlane", *tables)
    assert run["status"] == "succeeded" and run["leases"] == 0, run


def test_many_small_pages_fill_one_collection(repo):
    # The pages were slices of one buffer, each charged for all of it, so
    # 640 KB of numbers exceeded the 128 MiB input budget.
    pipeline(repo, """
from "leaf.py" import src, pair, total
let rows = src(40000)
let pairs = pair(rows.value)
let whole = total(pairs.value group all)
let windows = total(pairs.value, @batch=1000)
""", """
from collections.abc import Iterator

def src(n: int) -> Iterator[int]:
    yield from range(n)

def pair(x: int) -> list[int]:
    return [x, x]

def total(xs: list[int]) -> int:
    return sum(xs)
""")
    invoke(repo, "run", "flow.tlane")
    assert values(repo, "whole") == [40000 * 39999]
    assert values(repo, "windows") == [2 * sum(range(i, i + 500)) for i in range(0, 40000, 500)]
    cached(repo)


def test_iterator_groups_keep_their_order_beyond_the_marker_budget(repo):
    # A small key that arrived after the budget was spent ran before larger
    # keys that had been refused.
    pipeline(repo, """
from "leaf.py" import total
external docs: { key id: int, text: str, n: int }
let sums = total(docs.n group by docs.text)
""", """
from collections.abc import Iterator

def total(ns: Iterator[int]) -> int:
    return sum(ns)
""")
    texts = ["first", *(str(i) * 1_000_000 for i in range(1, 10)), "last"]
    docs = tl.connect(repo).table("flow.tlane:docs")
    docs.append([{"id": i, "text": text, "n": i} for i, text in enumerate(texts)])
    invoke(repo, "run", "flow.tlane")
    assert values(repo, "sums") == list(range(11))


def test_several_outputs_of_a_table_that_lost_every_row(repo):
    # A writer of several ports sent nothing for a block that became empty.
    pipeline(repo, """
from "leaf.py" import two
external u: { key id: int, w: int }
let (a, b) = two(u.w)
""", """
def two(w: int) -> tuple[int, str]:
    return w + 1, str(w)
""")
    u = tl.connect(repo).table("flow.tlane:u")
    u.append([{"id": i, "w": i} for i in range(3)])
    invoke(repo, "run", "flow.tlane")
    assert (values(repo, "a"), values(repo, "b")) == ([1, 2, 3], ["0", "1", "2"])
    u.delete([{"id": i} for i in range(3)])
    invoke(repo, "run", "flow.tlane")
    assert (values(repo, "a"), values(repo, "b")) == ([], [])
    cached(repo)
    u.append([{"id": 9, "w": 9}])
    invoke(repo, "run", "flow.tlane")
    assert (values(repo, "a"), values(repo, "b")) == ([10], ["9"])


def test_a_dropped_table_of_files_is_rebuilt(repo):
    # Reused results still named the files that the drop had deleted.
    pipeline(repo, """
from "leaf.py" import render, size
let src = ["a", "b", "c"]
let files = render(src.value)
let sizes = size(files.value)
""", """
from pathlib import Path
import tempfile
import time

def render(t: str) -> Path:
    time.sleep(0.02)
    path = Path(tempfile.mkdtemp()) / "out"
    path.write_bytes(t.encode() * 100_000)
    return path

def size(path: Path) -> int:
    return len(path.read_bytes())
""")
    invoke(repo, "run", "flow.tlane")
    invoke(repo, "gc", "--drop", "flow.tlane:files")
    invoke(repo, "run", "flow.tlane:files")
    invoke(repo, "gc", "--drop", "flow.tlane:files")
    leaf = repo / "leaf.py"
    leaf.write_text(leaf.read_text().replace("len(path.read_bytes())", "len(path.read_bytes()) + 1"))
    invoke(repo, "run", "flow.tlane:sizes")
    assert values(repo, "sizes") == [100_001] * 3


def test_temporary_tables_feed_and_leave_actors(repo):
    # Nothing delivered a temporary table to an actor, or an actor's
    # temporary output to its reader.
    pipeline(repo, """
from "leaf.py" import inc, Running
let n = [1, 2, 3]
let m = [4, 5, 6]
deterministic actor a = Running(start = 10)
deterministic actor b = Running(start = 10)
deterministic actor c = Running(start = 0)
temp let before = inc(n.value)
let into = a(before.value)
temp let state = b(m.value)
let after = inc(state.value)
temp let between = c(state.value)
let last = inc(between.value)
""", """
def inc(x: int) -> int:
    return x + 1

class Running:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total
""")
    invoke(repo, "run", "flow.tlane")
    assert values(repo, "into") == [12, 15, 19]
    assert values(repo, "after") == [15, 20, 26]
    assert values(repo, "last") == [15, 34, 59]
    cached(repo)


def test_a_temporary_actor_call_hands_on_its_state(repo):
    # The next call needs the state even when nothing reads the rows.
    pipeline(repo, """
from "leaf.py" import inc, Running
let n = [1, 2, 3]
let m = [4, 5, 6]
deterministic actor a = Running(start = 0)
deterministic actor b = Running(start = 0)
temp let unread = a(n.value)
let next = a(m.value)
temp let read = b(n.value)
let reader = inc(read.value)
temp let more = inc(m.value)
let last = b(more.value)
tune * { retries = 40 }
""", """
import random

def inc(x: int) -> int:
    return x + 1

class Running:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        if random.random() < 0.2:
            raise RuntimeError("retried from the last good state")
        self.total += x
        return self.total
""")
    invoke(repo, "run", "flow.tlane")
    assert values(repo, "next") == [10, 15, 21]
    assert values(repo, "reader") == [2, 4, 7]
    assert values(repo, "last") == [11, 17, 24]
    cached(repo)


@pytest.mark.parametrize("function", ["def", "async def"])
def test_a_result_can_hold_the_broadcast_list(repo, function):
    # Copying the result went through the methods that the list refuses.
    (repo / "ops").mkdir(exist_ok=True)
    source = f"""
from ._types import Odd, Rec

{function} plain(side: list[int], x: int) -> Rec:
    return Rec(side, x)

{function} wide(side: list[int], x: int) -> Rec:
    return Rec(side, x)

{function} either(side: list[int], x: int) -> Rec | Odd:
    return Rec(side, x) if x == 10 else Odd(x)
"""
    (repo / "ops/leaf.py").write_text(source)
    pipeline(repo, """
from "ops/leaf.py" import plain, wide, either
type Rec { side: list[int], x: int }
type Odd { y: int }
let side = [1, 2, 3]
let xs = [10, 20]
let a = plain(broadcast(side.value), xs.value)
let b = wide(broadcast(side.value), xs.value)
let (c: Rec, d: Odd) = either(broadcast(side.value), xs.value)
tune wide { concurrency = 2 }
""", "")
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    for name, xs in (("a", [10, 20]), ("b", [10, 20]), ("c", [10])):
        rows = invoke(repo, "sql", f'SELECT side, x FROM "flow.tlane:{name}" ORDER BY _pos')
        assert rows == [{"side": [1, 2, 3], "x": x} for x in xs]


def test_refreshing_an_external_table_says_why_it_cannot(repo):
    # The answer was a bare `PlanStale`.
    pipeline(repo, """
from "leaf.py" import part
external u: { key w: int }
let y = u extend { p = part(u.w) }
""", "def part(w: int) -> int: return w + 1")
    tl.connect(repo).table("flow.tlane:u").append([{"w": 1}])
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    for table in ("u", "y"):
        failed = invoke(repo, "run", "flow.tlane", "--cache", f"REFRESH flow.tlane:{table}", status=1)
        assert "come from an external table" in failed["error"], failed
    assert invoke(repo, "run", "flow.tlane", "--cache", "REFRESH flow.tlane:y.p")["completed_rows"] == 1


def test_latest_waits_for_a_computed_column(repo):
    # Only the rows of an extended table counted as sampled, so the reader
    # started before the column had any or all of its values.
    pipeline(repo, """
from "leaf.py" import inc, note, pair, add
external rows: { key id: int }
let small = [1, 2]
let wide = rows extend { next = inc(rows.id) }
let ready = note(small.value)
let two = pair(small.value, latest(ready.value), latest(wide.next))
let one = add(small.value, latest(wide.next))
""", """
import time

def inc(x: int) -> int:
    if x % 1024 == 0:
        time.sleep(0.2)
    return x + 1

def note(x: int) -> int:
    return x

def pair(x: int, a: int, last: int) -> int:
    return last

def add(x: int, last: int) -> int:
    return last
""")
    tl.connect(repo).table("flow.tlane:rows").append([{"id": i} for i in range(1, 6001)])
    run = invoke(repo, "run", "flow.tlane:one", "flow.tlane:two")
    assert run["status"] == "succeeded", run
    assert values(repo, "one") == values(repo, "two") == [6001, 6001]


def test_keep_cannot_replace_the_rows_of_another_table(repo):
    # `n` ran the new code of `m` already and took the kept rows of `m`.
    def flow(k):
        pipeline(repo, f"""
from "leaf.py" import scale
let t = [1, 2]
let m = scale(t.value, k = {k})
let n = scale(t.value, k = 100)
""", "def scale(x: int, k: int) -> int: return x * k")

    flow(10)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    flow(100)
    keep = ("--cache", "KEEP flow.tlane:m")
    assert "another call" in invoke(repo, "plan", "flow.tlane", *keep)["refused"]
    for targets in (("flow.tlane",), ("flow.tlane:m",)):
        assert "another call" in invoke(repo, "run", *targets, *keep, status=1)["error"]
    assert values(repo, "m") == [10, 20] and values(repo, "n") == [100, 200]
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    assert values(repo, "m") == values(repo, "n") == [100, 200]
