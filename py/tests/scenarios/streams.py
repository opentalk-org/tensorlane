"""Third consumer input makes progress while both earlier sources are parked."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("late", [False, True])
def test_three_sources_reversed(repo, late):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(4)
        pipeline(repo, """
from "leaf.py" import left, middle, right, consume
temp let a = left()
temp let b = middle()
temp let c = right()
let answer = consume(a.value, b.value, c.value cogroup all)
""", f"""
from collections.abc import Iterator
import socket

ADDR = {receiver.getsockname()!r}

def ready(label):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(label, ADDR)
        response, peer = gate.recvfrom(128)
        if response != b"release" or peer != ADDR:
            raise RuntimeError("unapproved release")

def left() -> Iterator[int]:
    ready(b"A")
    yield 101
    ready(b"A holds")
    if {late}:
        raise RuntimeError("late failure after all three grants were consumed")
    yield 102

def middle() -> Iterator[int]:
    ready(b"B")
    yield 202
    yield 203

def right() -> Iterator[int]:
    yield 303
    ready(b"C holds")
    yield from range(304, 1330)

def consume(a: Iterator[int], b: Iterator[int], c: Iterator[int]) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as seen:
        value = next(c)
        seen.sendto(f"read {{value}}".encode(), ADDR)
        result = value + sum(c)
        value = next(b)
        seen.sendto(f"read {{value}}".encode(), ADDR)
        result += 5 * (value + sum(b))
        value = next(a)
        seen.sendto(f"read {{value}}".encode(), ADDR)
        return result + 11 * value
""")
        run = invoke(repo, "run", "flow.tlane:answer", "--detach")["run_id"]
        waiting = {}

        def expect(n):
            seen = set()
            for _ in range(n):
                try:
                    event, peer = receiver.recvfrom(128)
                except TimeoutError:
                    pytest.fail(str((seen, waiting, invoke(repo, "status", run))))
                print("observed", run, event, flush=True)
                seen.add(event)
                if not event.startswith(b"read"):
                    waiting[event] = peer
            status = invoke(repo, "status", run)
            print("held", status, flush=True)
            assert status["status"] == "running" and status["leases"] == 4
            assert invoke(repo, "branch") == []
            return seen

        try:
            assert expect(4) == {b"A", b"B", b"C holds", b"read 303"}
            receiver.sendto(b"release", waiting.pop(b"C holds"))
            receiver.sendto(b"release", waiting.pop(b"B"))
            assert expect(1) == {b"read 202"}
            receiver.sendto(b"release", waiting.pop(b"A"))
            assert expect(2) == {b"read 101", b"A holds"}
            receiver.sendto(b"release", waiting.pop(b"A holds"))
        finally:
            for peer in waiting.values():
                receiver.sendto(b"abort", peer)
        info = invoke(repo, "wait", run, "--timeout", "8s", status=int(late))
        assert info == invoke(repo, "status", run)
        if late:
            assert info["status"] == "failed"
            assert "late failure after all three grants were consumed" in info["error"]
            assert invoke(repo, "branch") == []
            return
        assert info["status"] == "succeeded"
        expected = 11 * 101 + 5 * (202 + 203) + sum(range(303, 1330))
        assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"') == [{"value": expected}]
        assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


@pytest.mark.parametrize("count,width,detach", [
    (0, 8, False), (1, 8, False), (1023, 8, False), (1024, 8, False),
    (1025, 16384, False), (1025, 8, True),
])
def test_one_source_reverse_arguments(repo, count, width, detach):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(8)
        pipeline(repo, """
from "leaf.py" import source, consume
temp let xs = source()
let answer = consume(xs.value, xs.value, xs.value group all)
""", f"""
from collections.abc import Iterator
import socket

ADDR = {receiver.getsockname()!r}

def source() -> Iterator[str]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        for i in range({count}):
            yield str((i * 43 + 29) % 211).zfill({width})
            if i == 0:
                gate.sendto(b"holding", ADDR)
                response, peer = gate.recvfrom(128)
                if response != b"release" or peer != ADDR:
                    raise RuntimeError("unapproved release")

def consume(left: Iterator[str], middle: Iterator[str], right: Iterator[str]) -> int:
    result = 0
    for i, row in enumerate(right):
        if i == 0:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as observer:
                observer.sendto(row[-2:].encode(), ADDR)
            if {detach}:
                return int(row[-3:])
        result += (i + 1) * int(row[-3:])
    for i, row in enumerate(middle):
        result += (i + 1) * 7 * int(row[-3:])
    for i, row in enumerate(left):
        result += (i + 1) * 13 * int(row[-3:])
    return result
""")
        run = invoke(repo, "run", "flow.tlane:answer", "--detach")["run_id"]
        if count:
            seen = dict(receiver.recvfrom(128) for _ in range(2))
            assert set(seen) == {b"holding", b"29"}
            assert invoke(repo, "branch") == []
            receiver.sendto(b"release", seen[b"holding"])
        info = invoke(repo, "wait", run, "--timeout", "20s")
        assert info["status"] == "succeeded" and info["leases"] == 2, info
        expected = 29 if detach else 21 * sum((i + 1) * ((i * 43 + 29) % 211) for i in range(count))
        assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"') == [{"value": expected}]
        assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


@pytest.mark.parametrize("a,b,kind", [
    ("list", "Iterator", "group"),
    ("Iterator", "list", "group"),
    ("list", "list", "group"),
    ("Iterator", "list", "cogroup"),
    ("list", "Iterator", "cogroup"),
])
def test_mixed_collections_consume_temporary_producers(repo, a, b, kind):
    other = "temp let more = right()" if kind == "cogroup" else ""
    second = "more" if other else "xs"
    pipeline(repo, f"""
from "leaf.py" import left, right, consume
temp let xs = left()
{other}
let answer = consume(xs.value, {second}.value {kind} all)
""", f"""
from collections.abc import Iterator

def left() -> Iterator[int]:
    yield from range(2051)

def right() -> Iterator[int]:
    yield from range(11, 20)

def consume(a: {a}[int], b: {b}[int]) -> int:
    left = sum((i + 1) * x for i, x in enumerate(a))
    return left + 31 * sum(b)
""")
    args = ("run", "flow.tlane:answer")
    done = invoke(repo, *args)
    assert done["status"] == "succeeded"
    expected = sum(i * (i + 1) for i in range(2051))
    expected += 31 * sum(range(11, 20) if other else range(2051))
    assert invoke(repo, "sql", 'select * from "flow.tlane:answer"') == [{"value": expected}]
    assert invoke(repo, *args)["leases"] == 0


@pytest.mark.parametrize("kind", ["direct", "filter", "temporary", "vector", "empty", "large"])
def test_row_map_consumes_live_pages(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        via = "let chosen = sql`SELECT value FROM ${raw} WHERE value % 3 != 0`" if kind == "filter" else ""
        parent = "chosen" if via else "raw"
        prefix = "temp " if kind == "temporary" else ""
        call = f"triple({parent}.value)" if kind != "vector" else "vector(raw.value, @batch<=17)"
        n = {"empty": 0, "large": 4117}.get(kind, 25)
        pipeline(repo, f"""
from "leaf.py" import source, triple, vector, total
{prefix}let raw = source()
{via}
{prefix}let mapped = {call}
let answer = total(mapped.value group all)
""", f"""
from collections.abc import Iterator
import socket
control = {control.getsockname()!r}

def source() -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.settimeout(9)
        for i in range({n}):
            yield i + 1
            if i == 0:
                out.sendto(b"holding", control)
                if out.recvfrom(4) != (b"go", control):
                    raise RuntimeError("unapproved release")

def triple(x: int) -> int:
    return x * 3

def vector(xs: list[int]) -> list[int]:
    return [3*x for x in xs]

def total(rows: Iterator[int]) -> int:
    first = next(rows, None)
    if first is None:
        return 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(str(first).encode(), control)
    return first + sum(rows)
""")
        args = ("run", "flow.tlane:answer")
        run = invoke(repo, *args, "--detach")["run_id"]
        if n:
            seen = {}
            try:
                for _ in range(2):
                    tag, sender = control.recvfrom(32)
                    seen[tag] = sender
                assert set(seen) == {b"holding", b"3"}
                assert invoke(repo, "branch") == []
            except TimeoutError:
                pytest.fail(f"row map blocked, {seen}, {invoke(repo, 'status', run)}")
            finally:
                if b"holding" in seen:
                    control.sendto(b"go", seen[b"holding"])
        done = invoke(repo, "wait", run, "--timeout", "15s")
        assert done["status"] == "succeeded", done
        rows = [i for i in range(1, n + 1) if not via or i % 3]
        assert invoke(repo, "sql", 'select * from "flow.tlane:answer"') == [{"value": 3 * sum(rows)}]
        if prefix:
            objects = repo / ".tensorlane/objects"
            files = [f for f in objects.rglob("*") if f.is_file()]
            assert len(files) == 1 and files[0].parent == objects and files[0].stat().st_size > 0
        else:
            ids = invoke(repo, "sql", 'select _id, _pos from "flow.tlane:raw"')
            expected = [dict(ids[i - 1], value=3*i) for i in rows]
            assert invoke(repo, "sql", 'select _id, _pos, value from "flow.tlane:mapped"') == expected
        assert invoke(repo, *args)["leases"] == 0


def test_temporary_row_map_preserves_literal_domain(repo):
    pipeline(repo, """
from "leaf.py" import triple, plus
let base = [1,2,1]
let first = triple(base.value)
temp let mapped = triple(first.value)
let answer = plus(mapped.value)
""", """
def triple(x: int) -> int:
    return x * 3

def plus(x: int) -> int:
    return x + 1
""")
    run = invoke(repo, "run", "flow.tlane:answer")
    assert run["status"] == "succeeded" and run["completed_rows"] == 12
    source = invoke(repo, "sql", 'SELECT _id, _pos, value FROM "flow.tlane:base" ORDER BY _pos')
    result = invoke(repo, "sql", 'SELECT _id, _pos, value FROM "flow.tlane:answer" ORDER BY _pos')
    assert result == [dict(row, value=row["value"] * 9 + 1) for row in source]
    assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


def test_ready_windows_pair_two_producers(repo):
    # A temporary column of a second producer had no reader. Stored columns
    # completed in different orders and must still meet row by row.
    source = ["let rows = [" + ", ".join(f"{{ k: {i % 3}, x: {i} }}" for i in range(60)) + "]"]
    for name, (left, right) in {"1": ("temp", "temp"), "2": ("store", "temp"), "3": ("store", "store")}.items():
        source += [f"{left} let a{name} = one(rows.x, case = \"{name}\")",
                   f"{right} let b{name} = two(rows.x, case = \"{name}\")",
                   f"tune a{name} {{ concurrency = 8 }}", f"tune b{name} {{ concurrency = 6 }}"]
        for shape, scope in (("w", ", @batch=7"), ("r", ", @ranks=4"), ("g", " group by rows.k, @batch=5")):
            source.append(f"let {shape}{name} = pairs(a{name}.value, b{name}.value{scope}, @order=\"ready\")")
    pipeline(repo, 'from "leaf.py" import one, pairs, two\n' + "\n".join(source), """
import asyncio

async def one(x: int, case: str) -> int:
    await asyncio.sleep(x * 7 % 5 * 0.004)
    return x * 10

async def two(x: int, case: str) -> int:
    await asyncio.sleep(x * 3 % 7 * 0.004)
    return x * 10 + 1

def pairs(a: list[int], b: list[int]) -> int:
    assert [y - 1 for y in b] == a
    return sum(a)
""")
    run = invoke(repo, "run", "flow.tlane")
    assert run["status"] == "succeeded", run
    for name in (shape + case for shape in "wrg" for case in "123"):
        found = invoke(repo, "sql", f'SELECT sum(value) AS n FROM "flow.tlane:{name}"')
        assert found == [{"n": 10 * sum(range(60))}], name


def test_ready_order_holds_large_joined_completions(repo):
    # Every waiting row was charged for the whole frame it arrived in.
    pipeline(repo, f"""
from "leaf.py" import fetch, count
let ids = {list(range(48))}
let pages = fetch(ids.value)
let letters = count(pages.value group all, @order="ready")
tune fetch {{ concurrency = 48 }}
""", """
import asyncio

async def fetch(i: int) -> str:
    await asyncio.sleep(0.3 if i == 0 else 0.01)
    return chr(97 + i % 26) * 60_000

def count(pages: list[str]) -> int:
    return sum(len(page) for page in pages)
""")
    run = invoke(repo, "run", "flow.tlane:letters")
    assert run["status"] == "succeeded", run
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:letters"') == [{"value": 48 * 60_000}]


def test_an_unchanged_sibling_leaves_a_temporary_table_its_reader(repo):
    # `next` turned out to be unchanged but still counted as open.
    def flow(xs):
        pipeline(repo, f"""
from "leaf.py" import positive, double, inc, total
let t = {xs}
let kept = positive(t.value)
temp let doubled = double(kept.value)
let next = inc(kept.value)
let sums = total(next.value, doubled.value, broadcast(t.value) group all)
""", """
def positive(x: int) -> list[int]:
    return [x] if x > 0 else []

def double(x: int) -> int:
    return x * 2

def inc(x: int) -> int:
    return x + 1

def total(a: list[int], b: list[int], t: list[int]) -> int:
    return sum(a) + sum(b) * 10 + len(t) * 1000
""")
        run = invoke(repo, "run", "flow.tlane:sums")
        assert run["status"] == "succeeded", run
        return invoke(repo, "sql", 'SELECT value FROM "flow.tlane:sums"')[0]["value"]

    assert flow([1, 2, 3]) == 3129
    assert flow([1, 2, 3, -7]) == 4129
    assert flow([1, 2, 3, -7]) == 4129
