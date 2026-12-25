"""After an edit only the groups and windows with other rows are called again."""

import socket
from contextlib import contextmanager

import pytest
import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke

PYTHON = """
from collections.abc import Iterator
import socket

def log(name: str, xs: list[int]) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(f"{name} {' '.join(map(str, xs))}".encode(), ADDRESS)

def one(xs: list[int], scale: list[int]) -> int:
    log("one", xs)
    return sum(xs) * sum(scale)

def many(xs: list[int]) -> list[int]:
    log("many", xs)
    return [x + 1 for x in xs if x % 5]

def pair(xs: list[int]) -> tuple[int, list[int]]:
    log("pair", xs)
    return len(xs), sorted(xs)

def split(xs: list[int]) -> tuple[list[int], list[int]]:
    log("split", xs)
    return [x for x in xs if x % 2], [x for x in xs if not x % 2]

def each(xs: Iterator[int]) -> Iterator[int]:
    seen = list(xs)
    log("each", seen)
    for x in seen:
        yield x * 2

def both(xs: list[int], ys: list[int]) -> str:
    log("both", xs + ys)
    return f"{xs}{ys}"

def window(xs: list[int]) -> list[int]:
    log("window", xs)
    return [sum(xs), *xs]

def total(xs: list[int]) -> int:
    log("total", xs)
    return sum(xs)

def keyed(xs: list[int]) -> int:
    log("keyed", xs)
    return sum(xs)
"""

CALLS = """
let one_ = one(src.x, broadcast(scale.by) group by src.name)
let many_ = many(src.x group by src.name)
let (pair_n, pair_x) = pair(src.x group by src.name)
let (odd, even) = split(src.x group by src.name)
let each_ = each(src.x group by src.name)
let both_ = both(src.x, other.x cogroup by src.name == other.name)
let window_ = window(src.x, @batch=4)
let total_ = total(src.x, @batch=4)
let keyed_ = keyed(src.x group by src.name, @batch=2)
"""

SOURCES = {
    "stored": "external src: { key id: int, name: str, x: int }\n",
    "computed": "external raw: { key id: int, name: str, x: int }\n"
                "let src = sql`SELECT name, x FROM ${raw} WHERE x >= 0 ORDER BY id`\n",
}
SOURCES["replicated"] = SOURCES["computed"] + "tune * { replicas = 2 }\n"
OTHER = "let other = sql`SELECT name, x + 1000 AS x FROM ${src} WHERE x % 3 = 0`\n"
OPERATIONS = "one many pair split each both window total keyed".split()
TABLES = "one_ many_ pair_n pair_x odd even each_ both_ window_ total_ keyed_".split()


@contextmanager
def called():
    """The calls since the last look, as sorted lines."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.3)

        def calls():
            seen = []
            try:
                while True:
                    seen.append(sink.recv(65_536).decode())
            except TimeoutError:
                return sorted(seen)

        yield calls, PYTHON.replace("ADDRESS", repr(sink.getsockname()))


def grouped(rows):
    groups = {}
    for name, x in rows:
        groups.setdefault(name, []).append(x)
    return groups


def scopes(rows):
    """What each operation reads, by group key or window number."""
    groups = grouped(rows)
    others = grouped((name, x + 1000) for name, x in rows if x % 3 == 0)
    xs = [x for _, x in rows]
    windows = {i // 4: xs[i:i + 4] for i in range(0, len(xs), 4)}
    pieces = {(name, i // 2): g[i:i + 2] for name, g in groups.items() for i in range(0, len(g), 2)}
    both = {name: g + others.get(name, []) for name, g in groups.items()}
    return {**dict.fromkeys(OPERATIONS, groups), "both": both, "window": windows, "total": windows,
            "keyed": pieces}


def results(rows, scale):
    groups = grouped(rows)
    found = scopes(rows)
    flat = lambda pick: [(name, y) for name, g in groups.items() for y in pick(g)]
    return {
        "one_": [(name, sum(g) * scale) for name, g in groups.items()],
        "many_": flat(lambda g: [x + 1 for x in g if x % 5]),
        "pair_n": [(name, len(g)) for name, g in groups.items()],
        "pair_x": [(name, sorted(g)) for name, g in groups.items()],
        "odd": flat(lambda g: [x for x in g if x % 2]),
        "even": flat(lambda g: [x for x in g if not x % 2]),
        "each_": flat(lambda g: [x * 2 for x in g]),
        "both_": [(name, f"{g}{[x + 1000 for x in g if x % 3 == 0]}") for name, g in groups.items()],
        "window_": [(None, y) for w in found["window"].values() for y in (sum(w), *w)],
        "total_": [(None, sum(w)) for w in found["total"].values()],
        "keyed_": [(name, sum(g)) for (name, _), g in found["keyed"].items()],
    }


def stored(repo, table):
    return invoke(repo, "sql", f'SELECT *, _id FROM "flow.tlane:{table}" ORDER BY _pos')


@pytest.mark.parametrize("source", SOURCES)
def test_an_edit_calls_only_the_changed_groups_and_windows(repo, source):
    # Over a computed table, and with several rows or tables per group, every
    # group ran again after any edit. So did every window.
    with called() as (calls, python):
        external = "src" if source == "stored" else "raw"
        pipeline(repo, "from \"leaf.py\" import " + ", ".join(OPERATIONS)
                 + "\nexternal scale: { key id: int, by: int }\n" + SOURCES[source] + OTHER + CALLS, python)
        db = tl.connect(repo)
        table = db.table(f"flow.tlane:{external}")
        scale = db.table("flow.tlane:scale")
        before = dict.fromkeys(OPERATIONS, {})

        def check(by=2, rescaled=False):
            nonlocal before
            run = invoke(repo, "run", "flow.tlane")
            assert run["status"] == "succeeded", run
            rows = [(r["name"], r["x"]) for r in
                    invoke(repo, "sql", 'SELECT name, x FROM "flow.tlane:src" ORDER BY _pos')]
            now = scopes(rows)
            expected = sorted(
                f"{op} {' '.join(map(str, xs))}" for op in OPERATIONS for key, xs in now[op].items()
                if before[op].get(key) != xs or rescaled and op == "one")
            seen = calls()
            assert seen == expected, (seen, expected)
            before = now
            for name, wanted in results(rows, by).items():
                got = [(r.get("name"), r["value"]) for r in stored(repo, name)]
                assert got == wanted, (name, got, wanted)

        def put(*rows):
            table.upsert([{"id": i, "name": name, "x": x} for i, name, x in rows])

        scale.upsert([{"id": 0, "by": 2}])
        put(*((i * 10, "abcde"[i % 5], i) for i in range(1, 15)))
        check()
        put((60, "b", 77))
        check()
        put((70, "d", 7))
        check()
        table.delete([{"id": i * 10} for i in (4, 9, 14)])
        check()
        put((35, "new", 33), (36, "new", 36), (145, "a", 5))
        check()
        put((5, "c", 9))
        check()
        scale.upsert([{"id": 0, "by": 3}])
        check(3, rescaled=True)
        put((5, "c", 9), (145, "a", 6))
        check(3)

        # The kept rows are those of a full run, with the same identities.
        kept = {name: stored(repo, name) for name in TABLES}
        whole = "; ".join(f"REFRESH flow.tlane:{name}" for name in TABLES if name not in ("pair_x", "even"))
        assert invoke(repo, "run", "flow.tlane", "--cache", whole)["status"] == "succeeded"
        assert len(calls()) == sum(map(len, before.values()))
        assert {name: stored(repo, name) for name in TABLES} == kept


STAMPED = """
from uuid import uuid4

def many(xs: list[int]) -> list[str]:
    if min(xs) < 1000:
        raise ValueError("boom")
    stamp = uuid4()
    return [f"{x}/{stamp}" for x in xs]
"""


def test_kept_groups_follow_refreshes_failures_and_code(repo):
    # Every call returns another text, so a kept group or window shows.
    pipeline(repo, """
from "leaf.py" import many
external raw: { key id: int, x: int }
let src = sql`SELECT x + 1000 AS x, x % 100 AS g FROM ${raw} ORDER BY id`
let a = many(src.x group by src.g)
let b = many(src.x, @batch=3)
""", STAMPED)
    table = tl.connect(repo).table("flow.tlane:raw")
    model, shown = {}, {}

    def put(rows):
        model.update(rows)
        table.upsert([{"id": i, "x": x} for i, x in rows.items()])

    def look(args, groups, windows):
        """Run, and compare which groups and windows have another text."""
        nonlocal shown
        run = invoke(repo, "run", "flow.tlane", *args)
        assert run["status"] == "succeeded", run
        now = {}
        for name, size in ("a", 1), ("b", 3):
            values = [r["value"].split("/") for r in invoke(
                repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')]
            assert [int(x) - 1000 for x, _ in values] == list(model.values())
            now[name] = [stamp for _, stamp in values[::size]]
            assert [stamp for _, stamp in values] == [now[name][i // size] for i in range(len(values))]
        changed = {name: {i for i, stamp in enumerate(now[name]) if stamp != shown.get(name, {i: 0})[i]}
                   for name in now} if shown else None
        assert not shown or changed == {"a": set(groups), "b": set(windows)}, changed
        shown = now

    every = range(9), range(3)
    put({i: i for i in range(9)})
    look((), *every)
    look(("--cache", "REFRESH flow.tlane:a; REFRESH flow.tlane:b"), *every)
    # An edit keeps the refreshed results of the rest, not the first ones.
    put({4: 104})
    look((), {4}, {1})

    # A failed run in between does not cost the groups that did not change.
    put({7: -7})
    assert "boom" in invoke(repo, "run", "flow.tlane", status=1)["error"]
    put({7: 207})
    look((), {7}, {2})

    # Once the rows that the results came from are deleted, every group runs.
    invoke(repo, "gc", "--drop", "flow.tlane:src")
    put({0: 110})
    look((), *every)

    # New code runs for every group, whatever else changed.
    (repo / "leaf.py").write_text(STAMPED.replace("uuid4()", "uuid4().hex"))
    put({1: 101})
    look((), *every)
