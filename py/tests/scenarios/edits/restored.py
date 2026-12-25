"""UNREFRESH brings back the rows that a REFRESH replaced, whatever their shape."""
import socket
import threading

import tensorlane as tl

from scenarios.cache.identity import rows
from sdk_project import pipeline
from sdk_retry import invoke

def clock():
    """Answers every call with the number of the current run."""
    server, number = socket.create_server(("127.0.0.1", 0)), [1]

    def answer():
        while True:
            client, _ = server.accept()
            with client:
                client.sendall(str(number[0]).encode())

    threading.Thread(target=answer, daemon=True).start()
    return number, f"""
import socket

def now() -> int:
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        return 1000 * int(peer.recv(8))
"""


TABLES = ["groups", "sums", "parts", "windows", "ranked", "running", "reader"]


def test_a_whole_undo_restores_groups_windows_and_actors(repo):
    # It ended successfully but left the refreshed rows in place.
    number, now = clock()
    pipeline(repo, """
from "leaf.py" import total, pair, spread, plus, Total
external sales: { key id: int, shop: int, x: int }
let groups = total(sales.x, name = "groups" group by sales.shop)
let (sums, counts) = pair(sales.x group by sales.shop)
let parts = spread(sales.x group by sales.shop)
let windows = total(sales.x, name = "windows", @batch=2)
let ranked = total(sales.x, name = "ranked", @ranks=2)
deterministic actor sum = Total(start = 0)
let running = sum(sales.x)
let reader = plus(groups.value)
""", now + """
def total(xs: list[int], name: str) -> int:
    return now() + sum(xs)

def pair(xs: list[int]) -> tuple[int, int]:
    return now() + sum(xs), len(xs)

def spread(xs: list[int]) -> list[int]:
    return [now() + x for x in xs]

def plus(x: int) -> int:
    return x + 1

class Total:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        self.total += x
        return now() + self.total
""")
    sales = tl.connect(repo).table("flow.tlane:sales")
    sales.append([{"id": i, "shop": i % 2, "x": i} for i in range(6)])

    def run(turn, *cache):
        number[0] = turn
        done = invoke(repo, "run", "flow.tlane", *(["--cache", "; ".join(cache)] if cache else []))
        assert done["status"] == "succeeded", done
        return done["leases"], {name: rows(repo, name) for name in TABLES}

    refresh = [f"REFRESH flow.tlane:{name}" for name in TABLES[:-1]]
    undo = [f"UNREFRESH flow.tlane:{name}" for name in TABLES[:-1]]
    _, first = run(1)
    assert first["groups"] == [1006, 1009] and first["running"] == [1000, 1001, 1003, 1006, 1010, 1015]
    _, second = run(2, *refresh)
    assert all(second[name] != first[name] for name in TABLES)
    # The rows before both refreshes come back. Only the reader runs again.
    run(3, *refresh)
    assert run(4, *undo) == (1, first)
    assert run(5) == (0, first)
    # Nothing is left to undo, and a new refresh starts over.
    assert run(6, *undo) == (0, first), "nothing to undo"
    _, seventh = run(7, *refresh)
    assert run(8, "UNREFRESH *") == (1, first)
    # An edit keeps the refreshed groups and windows that it did not change.
    # The replaced rows belong to earlier inputs, so an undo computes all of
    # them. Tables that the edit ran as a whole have nothing left to undo.
    run(7, *refresh)
    sales.upsert([{"id": 0, "shop": 0, "x": 10}])
    _, edited = run(9)
    kept = {"groups": [16, 9], "sums": [16, 9], "parts": [10, 2, 4, 1, 3, 5], "windows": [11, 5, 9]}
    turns = {"groups": [9, 7], "sums": [9, 7], "parts": [9, 9, 9, 7, 7, 7], "windows": [9, 7, 7]}
    for name, totals in kept.items():
        assert edited[name] == [1000 * turn + x for turn, x in zip(turns[name], totals)], (name, edited)
    _, undone = run(10, *undo)
    again = {name: [10_000 + x for x in totals] for name, totals in kept.items()}
    assert undone == {**edited, **again, "reader": [10017, 10010]}, undone
    assert run(11) == (0, undone)


def test_an_undo_behind_a_temporary_table_compares_its_rows(repo):
    number, now = clock()
    pipeline(repo, """
from "leaf.py" import plus, total
let numbers = [{ k: 1 }, { k: 2 }, { k: 3 }]
temp let live = numbers extend { x = plus(numbers.k) }
let groups = total(live.x group by live.k)
""", now + """
def plus(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return now() + sum(xs)
""")
    for turn, cache, expected in [
        (1, [], 1000), (2, ["--cache", "REFRESH flow.tlane:groups"], 2000),
        (3, ["--cache", "UNREFRESH flow.tlane:groups"], 1000), (4, [], 1000),
    ]:
        number[0] = turn
        assert invoke(repo, "run", "flow.tlane:groups", *cache)["status"] == "succeeded"
        assert rows(repo, "groups") == [expected + x for x in (2, 3, 4)], turn


def test_refresh_of_rows_that_a_filter_pairs_with_its_source(repo):
    # "predicate selection requires aligned input blocks": the source has
    # more rows than the filter that drives the call. Nor could it be undone.
    number, now = clock()
    pipeline(repo, """
from "leaf.py" import pair, both, parts
external src: { key id: int, x: int, keep: bool }
let kept = sql`SELECT x FROM ${src} WHERE keep`
let one = pair(kept.x, src.id)
let few = both(kept.x, src.id, @batch<=2)
let many = parts(kept.x, src.id)
""", now + """
def pair(x: int, i: int) -> int:
    return now() + 100 * x + i

def both(x: list[int], i: list[int]) -> list[int]:
    return [now() + 100 * a + b for a, b in zip(x, i)]

def parts(x: int, i: int) -> list[int]:
    return [now() + 100 * x + i] * 2
""")
    ids = [i for i in range(7) if i not in (1, 4)]
    tl.connect(repo).table("flow.tlane:src").append([{"id": i, "x": i % 5, "keep": i in ids} for i in range(7)])
    tables = {"one": 1, "few": 1, "many": 2}
    first = {i: 1000 for i in ids}

    def check(run, cache=None):
        number[0] = run
        for table in tables:
            rule = [] if cache is None else ["--cache", cache.format(f"flow.tlane:{table}")]
            result = invoke(repo, "run", f"flow.tlane:{table}", *rule)
            assert result["status"] == "succeeded", (table, cache)

    def expect(values):
        for table, copies in tables.items():
            assert rows(repo, table) == [
                values[i] + 100 * (i % 5) + i for i in ids for _ in range(copies)], table

    check(1)
    expect(first)
    # Rows 3 and 5 of the source, which the filter moved up.
    check(2, "REFRESH {} WHERE value % 100 IN (3, 5)")
    some = first | {3: 2000, 5: 2000}
    expect(some)
    check(3, "UNREFRESH {} WHERE value % 100 = 3")
    expect(some | {3: 1000})
    check(4, "REFRESH {}")
    expect({i: 4000 for i in ids})
    check(5, "UNREFRESH {}")
    expect(first)


def test_a_refresh_reaches_calls_over_historical_rows(repo):
    # Over a spread it succeeded and ran nothing. For a computed column of the
    # historical table it was refused, as if it named the stored rows.
    (repo / "base.tlane").write_text("let m = [1, 2, 3]\n")
    pipeline(repo, """
import "base.tlane"
from "leaf.py" import drawn
let old = m@"snap"
let both = [...old, ...m]
let mixed = drawn(both.value)
let wide = old extend { c = drawn(wide.value) }
""", """
import random

def drawn(x: int) -> str:
    return f"{x} {random.random()}"
""")
    invoke(repo, "run", "base.tlane", "--branch", "snap")
    db = tl.connect(repo)

    def read(column):
        table, name = column
        return [row["v"] for row in db.sql(f'SELECT {name} AS v FROM "flow.tlane:{table}" ORDER BY _pos').all()]

    for column, target, count in ((("mixed", "value"), "mixed", 6), (("wide", "c"), "wide.c", 3)):
        invoke(repo, "run", "flow.tlane", "mixed", "wide")
        before = read(column)
        assert len(before) == count
        for where, chosen in (("", range(count)), (f" WHERE {column[1]} LIKE '2 %'", range(1, count, 3))):
            for verb in ("REFRESH", "UNREFRESH"):
                rule = f"{verb} flow.tlane:{target}{where}"
                invoke(repo, "run", "flow.tlane", "mixed", "wide", "--cache", rule)
                after = read(column)
                changed = [i for i in range(count) if after[i] != before[i]]
                assert changed == (list(chosen) if verb == "REFRESH" else []), rule


def test_a_cache_rule_reaches_a_call_over_a_spread_from_its_reader(repo):
    # The reader reads each writer's call. The spread of the results, which the
    # name stands for, was not part of its run: KEEP did nothing, REFRESH failed.
    def source(version):
        pipeline(repo, """
from "leaf.py" import drawn, same
let a = [1, 2]
let b = [3]
let both = [...a, ...b]
let x = drawn(both.value)
let y = same(x.value)
""", f"""
import random

def drawn(x: int) -> str:
    return f"{{x}} v{version} {{random.random()}}"

def same(x: str) -> str:
    return x
""")

    def run(rule=None):
        result = invoke(repo, "run", "flow.tlane:y", *(["--cache", rule] if rule else []))
        assert result["status"] == "succeeded", rule
        return rows(repo, "y")

    source(1)
    first = run()
    refreshed = run("REFRESH flow.tlane:x WHERE value LIKE '3 %'")
    assert [old == new for old, new in zip(first, refreshed)] == [True, True, False]
    assert run("UNREFRESH flow.tlane:x") == first
    source(2)
    assert run("KEEP flow.tlane:x*") == first
    source(3)
    assert run("KEEP flow.tlane:x") == first
    assert all(" v3 " in str(row) for row in run("UNKEEP flow.tlane:x"))
