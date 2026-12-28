"""Edits below calls that return several rows each."""

FILE, FIRST = "spread.tlane", "spreads"
FILES = {
    FILE: """from "spread.py" import spread, pair
external feed: { key id: int, v: int }
let spreads = spread(feed.v)
let (small, large) = pair(feed.v)
""",
    "spread.py": """from collections.abc import Iterator

def spread(v: int) -> Iterator[int]:
    for i in range(v):
        yield v * 10 + i

def pair(v: int) -> tuple[list[int], list[str]]:
    return [v] * (v % 3), [str(v)] * (v % 2)
""",
}
PORTS = {
    "spreads": lambda v: [v * 10 + i for i in range(v)],
    "small": lambda v: [v] * (v % 3),
    "large": lambda v: [str(v)] * (v % 2),
}


def play(on):
    feed, rows, known = on.table("feed"), {}, {}

    def put(action, given):
        rows.update(given)
        getattr(feed, action)([{"id": i, "v": v} for i, v in given.items()])

    def check(what, *changed):
        """Only `changed` ran again. The rows of all others keep their IDs."""
        ran = on.run("spreads", "small")
        expected = [sum(len(PORTS[name](rows[i])) for i in changed for name in names) for names in (("spreads",), ("small", "large"))]
        assert ran == expected, (what, ran, expected)
        for name, make in PORTS.items():
            found = on.rows(name)
            assert [value for _, value in found] == [value for _, v in sorted(rows.items()) for value in make(v)], (what, name)
            ids = iter(ident for ident, _ in found)
            now = {i: [next(ids) for _ in make(v)] for i, v in sorted(rows.items())}
            before = known.get(name, {})
            assert all(now[i] == before[i] for i in before if i not in changed), (what, name)
            known[name] = now

    # More than one block, so the run takes the new rows in several steps.
    first = {i: i % 4 for i in range(2100)}
    put("append", first)
    check("first rows", *first)
    put("append", {2100: 3})
    check("an append", 2100)
    put("upsert", {5: 2, 2060: 3})
    put("append", {2101: 0, 2102: 1})
    check("an edit and an append", 5, 2060, 2101, 2102)
    put("upsert", {7: 1})
    check("an edit", 7)
    check("nothing")
