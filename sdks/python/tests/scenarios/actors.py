"""Read the actual commit and the state journal behind each actor proof."""
from contextlib import closing
import json
import os
import random
import sqlite3

import pytest
import tensorlane as tl
from sdk_project import pipeline, finish


def journals(store, commit):
    objects = {
        os.getxattr(p, "user.tl_key").decode(): p
        for p in (store / "objects").iterdir() if p.is_file()
    }
    uri = (store / "catalog/catalog.sqlite").as_uri()
    with closing(sqlite3.connect(uri + "?mode=ro", uri=True)) as db:
        def read(table, key):
            row = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchone()
            assert row, (table, key)
            return json.loads(row[0])

        manifest = read("commits", commit)
        assert manifest["header"]["id"] == commit
        for entry in read("pages", manifest["nodes"])["Leaf"].values():
            node = read("pages", entry)["node"]
            proof = read("completions", node["execution"])["proof"]
            coverage = proof["coverage"]
            order = db.execute("SELECT body FROM pages WHERE id=?", [coverage["order"]]).fetchone()
            if order is None:
                continue
            record = json.loads(order[0])
            assert record["actor"] and record["scopes"] == coverage["completed"]
            loc = read("locations", record["states"])
            path = objects[loc["key"]]
            assert path.is_file()
            assert os.getxattr(path, "user.tl_version").decode() == loc["etag"]
            with path.open("rb") as stream:
                stream.seek(loc["offset"])
                data = stream.read(loc["len"])
            assert len(data) == record["bytes"] == loc["len"]
            # Rows inside a physical vector record no state.
            states = [json.loads(line) if line else None for line in data.split(b"\n")]
            assert len(states) == record["scopes"] + 1
            yield record["actor"], states


def assert_counter(store, commit):
    (_, states), = journals(store, commit)
    # Position zero follows the initial constructor state.
    assert states[0] == {"counter": 3}
    assert list(enumerate(states[1:])) == [
        (0, {"counter": 4}), (1, {"counter": 6}), (2, {"counter": 9}),
    ]


def test_actor_pages_and_equal_constructors(repo):
    from sdk_retry import invoke

    pipeline(repo, """
from "leaf.py" import Count
deterministic actor a = Count(base=3)
deterministic actor b = Count(base=3)
let many = [""" + ",".join(["1"] * 2053) + """]
let small = [1,2,3]
let left = a(many.value)
let right = b(small.value)
""", """
class Count:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    args = ("run", "flow.tlane", "left", "right")
    cold = invoke(repo, *args)
    assert cold["status"] == "succeeded"
    expected = [list(range(3, 2057)), [3, 4, 6, 9]]
    data = list(journals(repo / ".tensorlane", cold["commit"]))
    assert len({actor for actor, _ in data}) == len(data) == 2
    assert sorted([[s["counter"] for s in log] for _, log in data]) == expected
    for target, values in zip(("left", "right"), expected, strict=True):
        rows = invoke(repo, "sql", f'select value from "flow.tlane:{target}" order by _pos')
        assert [row["value"] for row in rows] == values[1:]
    hit = invoke(repo, *args)
    assert (hit["leases"], hit["completed_rows"]) == (0, 0)
    assert hit["git_sha"] != cold["git_sha"]
    assert sorted(journals(repo / ".tensorlane", hit["commit"])) == sorted(data)


@pytest.mark.parametrize("deterministic", [False, True])
def test_actor_state_recorded_calls_and_deterministic_cache(repo, deterministic):
    prefix = "deterministic " if deterministic else ""
    pipeline(repo, f"""
from "leaf.py" import Counter
{prefix}actor counter = Counter(base=3)
let data = [1,2,3]
let totals = counter(data.value)
tune totals {{ concurrency = 1 }}
""", """
class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    db = tl.connect(repo)
    job = finish(db.run("flow.tlane:totals"))
    scores = db.sql('select value from "flow.tlane:totals" order by _pos').all()
    assert scores == [{"value": 4}, {"value": 6}, {"value": 9}]
    assert_counter(repo / ".tensorlane", job["commit"])
    plan = db.plan("flow.tlane:totals")
    assert ("NonDeterministicActor" in json.dumps(plan)) == (not deterministic)
    assert any("Actor" in stage["work"] for stage in plan["stages"]) == (not deterministic)
    rerun = finish(db.run("flow.tlane:totals"))
    assert rerun["completed_rows"] == (0 if deterministic else 3)
    assert_counter(repo / ".tensorlane", rerun["commit"])


def test_changed_deterministic_actor_replays_prefix_instead_of_skipping_cached_rows(repo):
    pipeline(repo, """
from "leaf.py" import Sum
type Entry {
  key id: str
  amount: int
}
deterministic actor total = Sum(base=0)
external entries: Entry
let sums = total(entries.amount)
""", """
class Sum:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, amount: int) -> int:
        self.counter += amount
        return self.counter
""")
    db = tl.connect(repo)
    table = db.table("flow.tlane:entries")
    table.append({"id": "a", "amount": 4})
    finish(db.run("flow.tlane:sums"))
    table.append({"id": "b", "amount": 9})
    finish(db.run("flow.tlane:sums"))
    assert db.sql('select value from "flow.tlane:sums" order by _pos').all() == [
        {"value": 4}, {"value": 13}]


@pytest.mark.parametrize("alternative", [True, False])
def test_actor_bundle_continuity(repo, alternative):
    from sdk_retry import invoke
    (repo / "ops").mkdir(exist_ok=True)
    result = "Left | Right" if alternative else "tuple[Left, Right]"
    emit = "Left(self.seq) if x else Right(self.seq)" if alternative else "Left(self.seq), Right(-self.seq)"
    (repo / "ops/route.py").write_text(f"""
from ._types import Left, Right

class Route:
    def __init__(self, base: tuple[Left | Right, int]):
        self.seq = base[0].n + base[1]

    def __call__(self, x: int) -> {result}:
        self.seq += 1
        return {emit}
""")
    left, right = (": Left", ": Right") if alternative else ("", "")
    pipeline(repo, f"""
from "ops/route.py" import Route
type Left {{ n: int }}
type Right {{ neg: int }}
deterministic actor router = Route(({{n:1}}, -1))
let flags = [1, 0, 1]
let (first{left}, second{right}) = router(flags.value)
let (third{left}, fourth{right}) = router(flags.value)
""")
    command = ("run", "flow.tlane", "first", "second", "third", "fourth")
    cold = invoke(repo, *command)
    assert cold["status"] == "succeeded"
    for (name, field), routed, both in (
        (("first", "n"), [1, 3], [1, 2, 3]),
        (("second", "neg"), [2], [-1, -2, -3]),
        (("third", "n"), [4, 6], [4, 5, 6]),
        (("fourth", "neg"), [5], [-4, -5, -6]),
    ):
        query = f'SELECT {field} AS v FROM "flow.tlane:{name}" ORDER BY _pos'
        assert [row["v"] for row in invoke(repo, "sql", query)] == (routed if alternative else both)
    assert invoke(repo, *command)["leases"] == 0


@pytest.mark.parametrize("kind", ["list", "iterator", "legs", "source"])
def test_actor_expansion_continuity(repo, kind):
    """State follows consumed parents, including those without an emitted child."""
    from sdk_retry import invoke
    from sdk_project import kill_isolated_host

    declarations = {
        "list": ("list[int]", "return [self.seq] * count"),
        "iterator": ("Iterator[int]", "yield from [self.seq] * count"),
        "legs": ("tuple[list[int], list[int]]", "return [self.seq] * count, [self.seq]"),
        "source": ("Iterator[int]", "yield from [self.seq] * 2"),
    }
    annotation, emit = declarations[kind]
    bound = "(first, parents)" if kind == "legs" else "first"
    later = "(next_items, later)" if kind == "legs" else "next_items"
    args = "" if kind == "source" else "counts.value"
    signature = "self" if kind == "source" else "self, count: int"
    pipeline(repo, f"""
from "leaf.py" import Counter
deterministic actor counter = Counter()
let counts = [2, 0, 1]
let {bound} = counter({args})
let {later} = counter({args})
""", f"""
from typing import Iterator

class Counter:
    def __init__(self):
        self.seq = 0

    def __call__({signature}) -> {annotation}:
        self.seq += 1
        {emit}
""")
    def values(table):
        query = f'SELECT value FROM "flow.tlane:{table}" ORDER BY _pos'
        return [r["value"] for r in invoke(repo, "sql", query)]

    invoke(repo, "run", "flow.tlane:first")
    assert values("first") == ([1, 1] if kind == "source" else [1, 1, 3])
    kill_isolated_host(repo)
    invoke(repo, "run", "flow.tlane:next_items")
    assert values("next_items") == ([2, 2] if kind == "source" else [4, 4, 6])
    if kind == "legs":
        assert values("parents") == [1, 2, 3]
        assert values("later") == [4, 5, 6]
    assert invoke(repo, "run", "flow.tlane:next_items")["leases"] == 0


def test_actor_collection_continuity(repo):
    """Emit one reply per ordered scope and preserve state at an empty rank."""
    from sdk_retry import invoke
    from sdk_project import kill_isolated_host

    pipeline(repo, """
from "leaf.py" import Counter
type Sample { label: str, amount: int }
let entries: Sample = [{label:"b",amount:1},{label:"a",amount:3},{label:"b",amount:5}]
deterministic actor counter = Counter()
let keyed = counter(entries.amount group by entries.label)
let windows = counter(entries.amount, @batch=2)
let ranked = counter(entries.amount, @ranks=4)
let global_result = counter(entries.amount group all)
""", """
from typing import Iterator

class Counter:
    def __init__(self):
        self.total = 0

    def __call__(self, amounts: Iterator[int]) -> int:
        self.total += sum(amounts)
        return self.total
""")
    invoke(repo, "run", "flow.tlane:windows")
    kill_isolated_host(repo)
    invoke(repo, "run", "flow.tlane:global_result")
    for name, expected in [
        ("keyed", [6, 9]),
        ("windows", [13, 18]),
        ("ranked", [19, 22, 27, 27]),
        ("global_result", [36]),
    ]:
        query = f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos'
        assert [row["value"] for row in invoke(repo, "sql", query)] == expected
    assert invoke(repo, "run", "flow.tlane:global_result")["leases"] == 0


def test_actor_generators_continue_and_class_state_is_refused(repo):
    from sdk_retry import invoke

    # The second call restarted a generator that the constructor had seeded,
    # and saw none of the values the first one had put in the class.
    pipeline(repo, """
from "leaf.py" import Late, Noise, Own, Seeded, Shared, Tally, Ticket, Turn
deterministic actor seeded = Seeded(seed = 3)
deterministic actor late = Late(seed = 3)
deterministic actor shared = Shared()
deterministic actor tally = Tally()
deterministic actor own = Own()
deterministic actor tickets = Ticket()
deterministic actor noises = Noise()
deterministic actor turns = Turn()
let a = [1, 2, 3]
let b = [4, 5]
let first = seeded(a.value)
let second = seeded(b.value)
let third = late(a.value)
let fourth = late(b.value)
let bad = shared(a.value)
let lost = tally(a.value)
let mine = own(a.value)
let ticket = tickets(a.value)
let noise = noises(a.value)
let turn = turns(a.value)
""", """
from collections import Counter
from dataclasses import dataclass
from itertools import count, cycle
import random

class Seeded:
    def __init__(self, seed: int):
        random.seed(seed)

    def __call__(self, x: int) -> int:
        return random.randrange(10**6)

class Late:
    def __init__(self, seed: int):
        self.seed = seed

    def __call__(self, x: int) -> int:
        if x == 1:
            random.seed(self.seed)
        return random.randrange(10**6)

class Shared:
    seen: list[int] = []

    def __init__(self):
        pass

    def __call__(self, x: int) -> int:
        self.seen.append(x)
        return len(self.seen)

@dataclass
class Stats:
    total: int = 0

class Own:
    seen = Stats()

    def __init__(self):
        pass

    def __call__(self, x: int) -> int:
        self.seen.total += x
        return self.seen.total

class Ticket:
    seen = count(1)

    def __init__(self): pass
    def __call__(self, x: int) -> int:
        return next(self.seen)

class Noise:
    seen = random.Random(7)
    def __init__(self): pass
    def __call__(self, x: int) -> int:
        return self.seen.randrange(1000)

class Turn:
    seen = cycle([1, 2, 3])
    def __init__(self): pass
    def __call__(self, x: int) -> int:
        return next(self.seen)

class Tally:
    seen = Counter()

    def __init__(self):
        pass

    def __call__(self, x: int) -> int:
        self.seen[x] += 1
        return self.seen[x]
""")
    import random
    replay = random.Random(3)
    expected = [replay.randrange(10**6) for _ in range(5)]
    assert invoke(repo, "run", "flow.tlane", "first", "second", "third", "fourth")["status"] == "succeeded"
    found = [invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
             for name in ("first", "second", "third", "fourth")]
    assert [row["value"] for table in found for row in table] == expected * 2
    # The next call site lost a changed Counter without any error.
    for target, name in (("bad", "Shared"), ("lost", "Tally"), ("mine", "Own"), ("ticket", "Ticket"), ("noise", "Noise")):
        failed = invoke(repo, "run", f"flow.tlane:{target}", status=1)
        assert f"{name}.seen changed, but an actor keeps only state on self" in failed["error"]
    # It does not show how far it has been read.
    failed = invoke(repo, "run", "flow.tlane:turn", status=1)
    assert "Turn.seen holds an iterator, but an actor keeps only state on self" in failed["error"]
