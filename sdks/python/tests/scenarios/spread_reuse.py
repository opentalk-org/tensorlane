"""A row-local op below a spread recomputes only what changed in one writer.

Rows computed are read from the run's `calls`: one record per executed node,
with the rows it produced. Run with the worker environment."""
import datetime

import pytest
import tensorlane as tl

from sdk_project import kill_isolated_host, pipeline
from sdk_retry import invoke

OPS = """
def score(x: int) -> int:
    return x * 10

def plain(x: int) -> int:
    return x * 10

def total(xs: list[int]) -> int:
    return sum(xs)
"""


def computed(repo, run, op="score"):
    """Rows each executed call of `op` produced in `run`, sorted."""
    done = invoke(repo, "sql", f"""
        SELECT c.rows_out AS n FROM calls c JOIN ops o ON o.node = c.op
        WHERE c.job = '{run["run_id"]}' AND o.name = 'leaf.py:{op}'""")
    return sorted(r["n"] for r in done)


def source(spread, extra=""):
    return f"""
from "leaf.py" import score, plain, total
external a: {{ key id: int, x: int }}
external b: {{ key id: int, x: int }}
external c: {{ key id: int, x: int }}
external mirror: {{ key id: int, x: int }}
let u = {spread}
let scored = u extend {{ s = score(scored.x) }}
let sum = total(scored.s group all)
let alone = mirror extend {{ s = plain(alone.x) }}
{extra}"""


def seed(repo, spread="[...a, ...b]"):
    pipeline(repo, source(spread), OPS)
    db = tl.connect(repo)
    tables = {name: db.table(f"flow.tlane:{name}") for name in ("a", "b", "c", "mirror")}
    tables["a"].append([{"id": 1, "x": 1}, {"id": 2, "x": 2}])
    tables["b"].append([{"id": 3, "x": 3}, {"id": 4, "x": 4}, {"id": 8, "x": 8}])
    tables["c"].append([{"id": 5, "x": 5}])
    tables["mirror"].append([{"id": 1, "x": 1}, {"id": 2, "x": 2}])
    return tables


def run(repo):
    return invoke(repo, "run", "flow.tlane", "scored", "sum", "alone")


def table(repo, name="scored"):
    return invoke(repo, "sql", f'SELECT _id, _pos, * FROM "flow.tlane:{name}" ORDER BY _pos')


def pairs(repo):
    return [(r["x"], r["s"]) for r in table(repo)]


def value(repo):
    return table(repo, "sum")[0]["value"]


def cached(repo):
    hit = run(repo)
    assert hit["leases"] == hit["completed_rows"] == 0


def test_spread_add_remove_writer(repo):
    seed(repo)
    cold = run(repo)
    # One call per writer: a's two rows and b's three.
    assert computed(repo, cold) == [2, 3]
    before = table(repo)
    assert pairs(repo) == [(1, 10), (2, 20), (3, 30), (4, 40), (8, 80)]
    assert value(repo) == 180
    cached(repo)

    pipeline(repo, source("[...a, ...b, ...c]"))
    added = run(repo)
    # Only the new writer's row reaches the op, in one lease instead of two.
    assert computed(repo, added) == [1]
    assert added["leases"] == cold["leases"] - 2
    after = table(repo)
    assert pairs(repo) == [(1, 10), (2, 20), (3, 30), (4, 40), (8, 80), (5, 50)]
    assert [r["_id"] for r in after[:5]] == [r["_id"] for r in before]
    assert value(repo) == 230
    kill_isolated_host(repo)
    cached(repo)

    # A writer that now comes first shifts every later position, and nothing else.
    pipeline(repo, source("[...c, ...a, ...b]"))
    assert computed(repo, run(repo)) == []
    assert {r["x"]: r["_id"] for r in table(repo)} == {r["x"]: r["_id"] for r in after}
    assert pairs(repo)[0] == (5, 50)

    pipeline(repo, source("[...a, ...c]"))
    assert computed(repo, run(repo)) == []
    assert pairs(repo) == [(1, 10), (2, 20), (5, 50)]
    assert value(repo) == 80


def test_spread_reorder_and_repeat(repo):
    seed(repo)
    assert computed(repo, run(repo)) == [2, 3]
    before = table(repo)

    pipeline(repo, source("[...b, ...a]"))
    reordered = run(repo)
    assert computed(repo, reordered) == []
    after = table(repo)
    assert pairs(repo) == [(3, 30), (4, 40), (8, 80), (1, 10), (2, 20)]
    assert [r["_pos"] for r in after] == [0, 1, 2, 3, 4]
    assert {r["x"]: r["_id"] for r in after} == {r["x"]: r["_id"] for r in before}
    assert value(repo) == 180

    # Each copy of a repeated table is a row of its own; the op still ran once per source row.
    pipeline(repo, source("[...a, ...b, ...a]"))
    assert computed(repo, run(repo)) == []
    repeated = table(repo)
    assert pairs(repo) == [(1, 10), (2, 20), (3, 30), (4, 40), (8, 80), (1, 10), (2, 20)]
    assert len({r["_id"] for r in repeated}) == 7
    assert [r["_id"] for r in repeated[:5]] == [r["_id"] for r in before]
    assert value(repo) == 210
    cached(repo)


def test_spread_input_edits_match_the_plain_op(repo):
    """Append, edit and delete in one writer: the op below the spread computes
    exactly the rows the same op computes on that table without a spread."""
    tables = seed(repo)
    cold = run(repo)
    assert (computed(repo, cold), computed(repo, cold, "plain"), value(repo)) == ([2, 3], [2], 180)

    def step(edit, total):
        for name in ("a", "mirror"):
            edit(tables[name])
        result = run(repo)
        rows = computed(repo, result)
        # One call, for writer a alone, with the rows the plain op computes.
        assert len(rows) == 1 and rows == computed(repo, result, "plain")
        # Writer b's call holds no lease; every other node of the cold run does.
        assert result["leases"] == cold["leases"] - 1
        assert value(repo) == total
        assert all(s == x * 10 for x, s in pairs(repo))
        cached(repo)
        return rows[0]

    assert step(lambda t: t.append([{"id": 7, "x": 7}]), 250) == 1
    assert [x for x, _ in pairs(repo)] == [1, 2, 7, 3, 4, 8]
    assert step(lambda t: t.upsert({"id": 2, "x": 9}), 320) == 1
    assert [x for x, _ in pairs(repo)] == [1, 9, 7, 3, 4, 8]
    # A delete changes the table's row set, which recomputes it with or without a spread.
    assert step(lambda t: t.delete([{"id": 1}]), 310) == 2
    assert [x for x, _ in pairs(repo)] == [9, 7, 3, 4, 8]


def test_spread_cache_programs_reach_each_writer(repo):
    """KEEP and REFRESH on the binding of a row-local op address every writer's call."""
    seed(repo)
    extra = "let out = score(u.x)\n"
    pipeline(repo, source("[...a, ...b]", extra))

    def program(text=None, status=0):
        cache = ("--cache", text) if text else ()
        return invoke(repo, "run", "flow.tlane", "scored", "out", "sum", *cache, status=status)

    assert computed(repo, program()) == [2, 3]
    # The whole table: every writer's call runs again. Equal values leave both spreads cached.
    again = program("REFRESH flow.tlane:out")
    assert (computed(repo, again), again["leases"]) == ([2, 3], 2)
    # Its own column selects the same row in the writer that holds it.
    assert sum(computed(repo, program("REFRESH flow.tlane:out WHERE value = 40"))) == 1
    # A position or row ID of the spread names no row of one writer.
    for column in ("_pos = 1", "_id = 'x'"):
        refused = program(f"REFRESH flow.tlane:out WHERE {column}", status=1)
        assert "computed per spread writer" in refused["error"], refused
    # A column of the spread itself is not one the call computed.
    refused = program("REFRESH flow.tlane:scored.s WHERE id = 1", status=1)
    assert "computed per spread writer" in refused["error"], refused
    # New code kept on the old results computes nothing for either writer.
    pipeline(repo, source("[...a, ...b]", extra), OPS.replace("x * 10", "x * 10 + 0"))
    kept = program("KEEP flow.tlane:out")
    assert (computed(repo, kept), kept["leases"]) == ([], 0)
    assert pairs(repo) == [(1, 10), (2, 20), (3, 30), (4, 40), (8, 80)]
    assert [r["value"] for r in table(repo, "out")] == [10, 20, 30, 40, 80]
    assert value(repo) == 180


@pytest.mark.parametrize("missing", [True, False])
def test_spread_edit_below_a_null_or_cast_column(repo, missing):
    # Such a call read the whole spread and reran for all of its rows.
    kind, column = ("int", "w?") if missing else ("float", "w")
    pipeline(repo, f"""
from "leaf.py" import weigh
external a: {{ key id: int, x: int{"" if missing else ", w: int"} }}
external b: {{ key id: int, x: int, w: {kind} }}
let u = [...a, ...b] pick {{ x, {column} }}
let out = weigh(u.x, u.w)
""", f"""
def weigh(x: int, w: {kind} | None) -> str:
    return f"{{x}} {{w}}"
""")
    db = tl.connect(repo)
    a, b = db.table("flow.tlane:a"), db.table("flow.tlane:b")
    a.append([{"id": i, "x": i, **({} if missing else {"w": i})} for i in range(3)])
    b.append([{"id": i, "x": 10 + i, "w": i} for i in range(3)])

    def rows(*expected):
        done = invoke(repo, "run", "flow.tlane:out")
        out = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out" ORDER BY _pos')
        values = ["None" if missing and x < 10 else str(w if missing else float(w)) for x, w in expected]
        assert [r["value"] for r in out] == [f"{x} {v}" for (x, _), v in zip(expected, values)]
        return computed(repo, done, "weigh")

    assert rows((0, 0), (1, 1), (2, 2), (10, 0), (11, 1), (12, 2)) == [3, 3]
    b.upsert([{"id": 1, "x": 50, "w": 1}])
    assert rows((0, 0), (1, 1), (2, 2), (10, 0), (50, 1), (12, 2)) == [1]
    a.append([{"id": 3, "x": 3, **({} if missing else {"w": 3})}])
    assert rows((0, 0), (1, 1), (2, 2), (3, 3), (10, 0), (50, 1), (12, 2)) == [1]
    assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0


@pytest.mark.parametrize("source", ["[{ y: 1 }]", "made pick { value as y }"])
def test_temporary_ports_over_a_converting_spread(repo, source):
    # The ports were cut like the frames of the spread. Cutting them again at
    # its blocks read columns that a temporary table never stores.
    pipeline(repo, f"""
from "leaf.py" import two, inc, whole
let seed = [0]
let made = whole(seed.value)
let p = {source}
let q = [{{ y: 5.5 }}, {{ y: 6.5 }}]
let s = [...p, ...q]
temp let (a, b) = two(s.y)
temp let one = inc(s.y)
let z = inc(a.value)
let w = inc(one.value)
""", """
def whole(x: int) -> int:
    return x + 1

def two(x: float) -> tuple[float, float]:
    return x + 1, x + 2

def inc(x: float) -> float:
    return x + 1
""")
    invoke(repo, "run", "flow.tlane")
    for name in ("z", "w"):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == [3.0, 7.5, 8.5]


def test_lists_join_written_and_computed_values(repo):
    # Literals name no time zone and workers name UTC, so the two could not be
    # joined into one list. Neither could small and large files of one list.
    pipeline(repo, """
from "leaf.py" import later, span, make, twice, size
let start: timestamp = ["2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z"]
let moved = later(start.value)
let instants = [...start, ...moved]
let days = span(instants.value group all)
external seeds: { key value: int }
let files = make(seeds.value)
let copies = twice(files.value)
let sizes = size(copies.value)
""", """
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

def later(at: datetime) -> datetime:
    return at + timedelta(days=10)

def span(at: list[datetime]) -> str:
    return " ".join(v.strftime("%m-%d") for v in at)

def make(n: int) -> Path:
    path = Path(tempfile.mkstemp()[1])
    path.write_bytes(b"x" * n)
    return path

def twice(file: Path) -> list[Path]:
    return [file, file]

def size(file: Path) -> int:
    return file.stat().st_size
""")
    seeds = [70000 + n if n % 9 == 0 else n for n in range(200)]
    tl.connect(repo).table("flow.tlane:seeds").append([{"value": n} for n in seeds])
    invoke(repo, "run", "flow.tlane")
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:days"') == [{"value": "01-01 01-02 01-11 01-12"}]
    sizes = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:sizes" ORDER BY _pos')
    assert [row["value"] for row in sizes] == [n for n in seeds for _ in range(2)]


def test_a_spread_joins_nested_times_and_bytes_of_every_origin(repo):
    # Literals and calls label equal times differently. Bytes beside them sent
    # both through a conversion that refused the second label.
    (repo / "ops").mkdir()
    (repo / "ops/every.py").write_text("""from ._types import Row

def every(rows: list[Row]) -> list[Row]:
    return rows
""")
    pipeline(repo, """
from "ops/every.py" import every
type Shot { at: timestamp, thumb: bytes }
type Row { id: int, shots: list[Shot] }
external added: { key id: int, shots: list[Shot] }
let raw: Row = [
  { id: 1, shots: [{ at: "2020-01-01T00:00:00Z", thumb: "YWI=" }] },
  { id: 2, shots: [] },
]
let done = every(raw group all)
let copied = sql`SELECT id, shots FROM ${raw}`
let both = [...raw, ...done, ...copied, ...added]
""", "")
    query = """SELECT id, shots FROM "flow.tlane:both" ORDER BY _pos"""
    assert invoke(repo, "run", "flow.tlane:raw")["status"] == "succeeded"
    raw = invoke(repo, "sql", 'SELECT id, shots FROM "flow.tlane:raw" ORDER BY _pos')
    assert [len(row["shots"]) for row in raw] == [1, 0]
    assert invoke(repo, "run", "flow.tlane:both")["status"] == "succeeded"
    assert invoke(repo, "sql", query) == raw * 3
    at = datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
    table = tl.connect(repo).table("flow.tlane:added")
    for id in (3, 4):
        table.append([{"id": id, "shots": [{"at": at, "thumb": b"ab"}]}])
        assert invoke(repo, "run", "flow.tlane:both")["status"] == "succeeded"
    added = [{"id": id, "shots": raw[0]["shots"]} for id in (3, 4)]
    assert invoke(repo, "sql", query) == raw * 3 + added
