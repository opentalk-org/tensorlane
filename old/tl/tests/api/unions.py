"""Rows of a union keep their IDs when a table before them changes."""

FILE, FIRST = "unions.tlane", "optional"
FILES = {
    FILE: """from "unions.py" import grow
external a: { key id: int, v: int }
external b: { key id: int, v: int? }
external c: { key id: int, v: float }
let optional = [...a, ...b]
let widened = [...a, ...c]
let repeated = [...a, ...b, ...a]
let grown = grow(a.v)
let running = [...grown, ...b pick { v as value }]
temp let passing = grow(a.v)
let passed = [...passing, ...b pick { v as value }]
""",
    # How many rows it returns is unknown until it ends, so the union reads it while it runs.
    "unions.py": "from collections.abc import Iterator\n\n\ndef grow(v: int) -> Iterator[int]:\n    yield v + 1\n",
}
UNIONS = {"optional": "v", "widened": "v", "repeated": "v", "running": "value", "passed": "value"}


def play(on):
    a, b, c = (on.table(name) for name in "abc")
    tables = {"a": {}, "b": {}, "c": {}}
    known = {}

    def put(name, rows):
        tables[name].update(rows)
        {"a": a, "b": b, "c": c}[name].append([{"id": i, "v": v} for i, v in rows.items()])

    def check(what):
        done = on.run(*UNIONS)
        assert not [one for one in done if isinstance(one, str)], (what, done)
        first, second, third = (list(tables[name].values()) for name in "abc")
        expected = {
            "optional": first + second, "widened": first + third, "repeated": first + second + first,
            "running": [v + 1 for v in first] + second, "passed": [v + 1 for v in first] + second,
        }
        for name, column in UNIONS.items():
            rows = on.rows(name, column)
            assert [value for _, value in rows] == expected[name], (what, name)
            # A value names its row here, except that `repeated` has `a` twice.
            now = {(value, i >= len(first) + len(second)): ident for i, (ident, value) in enumerate(rows)}
            before = known.get(name, {})
            moved = [value for value in before if value in now and now[value] != before[value]]
            assert not moved, (what, name, moved[:5])
            known[name] = now

    # Two blocks of `a`, so what follows it does not start at a block of its own.
    put("a", {i: 10_000 + i for i in range(2100)})
    put("b", {0: 1, 1: 2, 2: 3})
    put("c", {0: 0.5, 1: 1.5})
    check("first rows")
    put("a", {2100: 12_100})
    check("an append to the first table")
    del tables["a"][0]
    a.delete([{"id": 0}])
    check("a delete from the first table")
    put("b", {3: 4})
    check("an append to the second table")
