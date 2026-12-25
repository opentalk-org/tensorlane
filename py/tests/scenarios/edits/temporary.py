"""Edits around temporary tables, whose rows only a running reader sees."""
import pytest
import tensorlane as tl

from scenarios.cache.identity import rows
from sdk_project import pipeline
from sdk_retry import invoke


def test_edit_beside_a_temporary_group(repo):
    # Only the edited groups were selected, and a reader of selected rows
    # could not attach to the temporary table.
    pipeline(repo, """
from "leaf.py" import total, balance, plus
external orders: { key id: int, user: int, amount: int }
external payments: { key id: int, user: int, amount: int }
temp let paid = total(payments.amount group by payments.user)
let owed = balance(orders.amount, paid.value cogroup by orders.user == paid.user)
temp let raised = plus(orders.amount)
let again = plus(raised.value)
""", """
def total(xs: list[int]) -> int:
    return sum(xs)

def balance(orders: list[int], paid: list[int]) -> int:
    return sum(orders) - sum(paid)

def plus(x: int) -> int:
    return x + 1
""")
    data = [{"id": i, "user": i % 3, "amount": i * 10} for i in range(6)]
    orders = tl.connect(repo).table("flow.tlane:orders")
    orders.append(data)
    tl.connect(repo).table("flow.tlane:payments").append([row | {"amount": row["id"]} for row in data])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "owed") == [27, 45, 63]
    orders.append([{"id": 6, "user": 1, "amount": 500}])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "owed") == [27, 545, 63]
    assert rows(repo, "again") == [2, 12, 22, 32, 42, 52, 502]
    # Selected rows cannot be replayed from a table that was never stored.
    refused = invoke(repo, "run", "flow.tlane:again", "--cache", "REFRESH flow.tlane:again WHERE value > 20", status=1)
    assert "is temporary" in str(refused), refused
    assert rows(repo, "again") == [2, 12, 22, 32, 42, 52, 502]


def test_stored_table_that_became_temporary(repo):
    source = """
from "leaf.py" import double, total
external a: { key id: int, n: int }
let d = double(a.n)
let sums = total(d.value, @batch=3)
"""
    pipeline(repo, source, """
def double(n: int) -> int:
    return 2 * n

def total(ns: list[int]) -> int:
    return sum(ns)
""")
    a = tl.connect(repo).table("flow.tlane:a")
    a.append([{"id": i, "n": i} for i in range(7)])
    invoke(repo, "run", "flow.tlane:sums")
    pipeline(repo, source.replace("let d", "temp let d"))
    a.append([{"id": 7, "n": 7}])
    invoke(repo, "run", "flow.tlane:sums")
    assert rows(repo, "sums") == [6, 24, 26]
    a.upsert([{"id": 0, "n": 100}])
    invoke(repo, "run", "flow.tlane:sums")
    assert rows(repo, "sums") == [206, 24, 26]


def test_temporary_row_map_over_uneven_blocks(repo):
    # The parent had short blocks from two appends. The map was laid out
    # again from its stored rows, which a temporary table does not have.
    pipeline(repo, """
from "leaf.py" import double, total
external a: { key id: int, n: int }
let base = double(a.n)
temp let d = double(base.value)
let whole = total(d.value group all)
""", """
def double(n: int) -> int:
    return 2 * n

def total(ns: list[int]) -> int:
    return sum(ns)
""")
    a = tl.connect(repo).table("flow.tlane:a")
    a.append([{"id": 1, "n": 1}])
    a.append([{"id": 2, "n": 2}])
    invoke(repo, "run", "flow.tlane:whole")
    assert rows(repo, "whole") == [12]
    a.delete([{"id": 1}])
    invoke(repo, "run", "flow.tlane:whole")
    assert rows(repo, "whole") == [8]


def test_temporary_chain_into_a_later_actor_call(repo):
    # The chain started while the actor's earlier call still ran, so nobody
    # could read its last table.
    pipeline(repo, """
from "leaf.py" import inc, Sum
deterministic actor a = Sum(start = 0)
let n = [1, 2, 3]
let x = a(n.value)
let t = inc(n.value)
temp let u = inc(t.value)
let y = a(u.value)
""", """
class Sum:
    def __init__(self, start: int):
        self.total = start

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total

def inc(x: int) -> int:
    return x + 1
""")
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "y") == [9, 13, 18]
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0


def test_a_temporary_spread_that_became_stored(repo):
    # Its readers kept results of the temporary rows, which had other
    # positions, and nothing could be published.
    def source(tier):
        pipeline(repo, f"""
from "leaf.py" import total
external b: {{ key id: int }}
let a = [4, 7]
{tier} let both = [...a, ...b pick {{ id as value }}]
let sum = total(both.value group all)
""", """
def total(ns: list[int]) -> int:
    return sum(ns)
""")

    source("temp")
    assert invoke(repo, "run", "flow.tlane:sum")["status"] == "succeeded"
    source("store")
    for targets in (["flow.tlane:sum"], ["flow.tlane", "sum", "both"]):
        assert invoke(repo, "run", *targets)["status"] == "succeeded"
        assert rows(repo, "sum") == [11]
    assert rows(repo, "both") == [4, 7]
    tl.connect(repo).table("flow.tlane:b").append([{"id": 5}])
    assert invoke(repo, "run", "flow.tlane:sum")["status"] == "succeeded"
    assert rows(repo, "sum") == [16]


def test_a_stored_column_over_temporary_rows(repo):
    # Running the file reported success without the column, and running the
    # table failed inside the engine.
    pipeline(repo, """
from "leaf.py" import inc, dbl
let n = [1, 2, 3]
temp let t = inc(n.value)
let y = t extend { store u = inc(y.value) } pick { u }
temp let m = t extend { unused = dbl(m.value) }
""", """
def inc(x: int) -> int:
    return x + 1

def dbl(x: int) -> int:
    return x * 2
""")
    assert "store let" in invoke(repo, "run", "flow.tlane:y", status=1)["error"]
    # `unused` is temporary like its table, so the file does not run it.
    assert "store" in invoke(repo, "run", "flow.tlane:m.unused", status=1)["error"]
    run = invoke(repo, "run", "flow.tlane")["run_id"]
    calls = invoke(repo, "sql", f"SELECT rows_out FROM calls WHERE job = '{run}'")
    assert sorted(row["rows_out"] for row in calls) == [3, 3, 3]
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0


def test_a_stored_alias_of_a_temporary_column(repo):
    # The column stayed temporary, and the run ended with "no live subscriber"
    # or, with a reader, reported success without storing it.
    pipeline(repo, """
from "leaf.py" import inc, dbl
let n = [1, 2, 3]
temp let draft = n extend {
  v = inc(draft.value)
  w = dbl(draft.v)
}
store let kept = draft pick { w }
temp let other = n extend {
  v = inc(other.value)
  w = dbl(other.v)
}
disk let first = other pick { w }
let reader = inc(first.w)
""", """
def inc(x: int) -> int:
    return x + 1

def dbl(x: int) -> int:
    return x * 2
""")
    for name in ("kept", "first"):
        assert invoke(repo, "run", f"flow.tlane:{name}")["status"] == "succeeded"
        assert invoke(repo, "sql", f'SELECT * FROM "flow.tlane:{name}"') == [{"w": w} for w in (4, 6, 8)]


def test_a_column_beside_an_outdated_one_is_readable(repo):
    # `z` needs only `u`. The older `w` made every query of the table fail.
    pipeline(repo, """
from "leaf.py" import inc, total
external t: { key id: int }
let y = t extend {
  u = inc(y.id)
  w = inc(y.u)
}
let z = total(y.u group all)
""", """
def inc(x: int) -> int:
    return x + 1

def total(ns: list[int]) -> int:
    return sum(ns)
""")
    t = tl.connect(repo).table("flow.tlane:t")
    t.append([{"id": i} for i in range(1, 6)])
    invoke(repo, "run", "flow.tlane", "y", "z")
    t.delete([{"id": 2}])
    invoke(repo, "run", "flow.tlane:z")
    assert invoke(repo, "sql", 'SELECT u FROM "flow.tlane:y" ORDER BY _pos') == [{"u": u} for u in (2, 4, 5, 6)]
    assert "column w" in invoke(repo, "sql", 'SELECT w FROM "flow.tlane:y"', status=1)["error"]
    invoke(repo, "run", "flow.tlane:y")
    assert invoke(repo, "sql", 'SELECT w FROM "flow.tlane:y" ORDER BY _pos') == [{"w": w} for w in (3, 5, 6, 7)]


def test_a_repeated_temporary_table_updates_its_other_readers(repo):
    # A cached reader kept its rows of the first result, and the run that made
    # `noise` or the kept `plain` again for a new reader ended as PlanStale.
    def program(tier, version):
        pipeline(repo, f"""
from "leaf.py" import draw, plain, b, c, d, Sum
deterministic actor acc = Sum()
external t: {{ key id: int }}
{tier} let noise = draw(t.id)
temp let same = plain(t.id)
let noise_b = b(noise.value)
let noise_c = c(noise.value)
let same_b = b(same.value)
let same_c = c(same.value)
let same_d = d(same.value)
let same_sum = acc(same.value)
""", f"""
import random

def draw(x: int) -> float:
    return x + random.random()

def plain(x: int) -> float:
    return x + {version}.0

def b(x: float) -> float:
    return x

def c(x: float) -> float:
    return x

def d(x: float) -> float:
    return x

class Sum:
    def __init__(self) -> None:
        self.total = 0.0

    def __call__(self, x: float) -> float:
        self.total += x
        return self.total
""")

    def run(*names, cache=()):
        done = invoke(repo, "run", *(f"flow.tlane:{name}" for name in names), *cache)
        assert done["status"] == "succeeded"
        return done["completed_rows"]

    count = 5000
    program("temp", 0)
    tl.connect(repo).table("flow.tlane:t").append([{"id": i} for i in range(count)])
    assert run("noise_b", "same_b") == 4 * count
    # Only the repeated table and its new reader run when it comes out equal.
    assert run("same_b", "same_c") == 2 * count
    assert run("same_sum") == 2 * count
    assert run("same_sum", "same_d") == 2 * count
    assert run("noise_b", "noise_c") == 3 * count
    assert rows(repo, "noise_b") == rows(repo, "noise_c")
    program("store", 0)
    assert run("noise", "noise_b") == 2 * count
    assert rows(repo, "noise") == rows(repo, "noise_b")
    program("store", 1)
    assert run("same_b", cache=("--cache", "KEEP flow.tlane:same")) == 0
    invoke(repo, "run", "flow.tlane:same_c", "--cache", "REFRESH flow.tlane:same_c")
    run("same_b", "same_c")
    assert rows(repo, "same_b") == rows(repo, "same_c") == [i + 1.0 for i in range(count)]


@pytest.mark.parametrize("constants", [1, 2, 4])
def test_a_temporary_table_keeps_its_reader_when_workers_are_short(repo, constants):
    # Constants occupy workers first. A parent of `out` then had to queue, and
    # `live` ran without a reader: "temporary output has no live subscriber".
    names = [f"k{i}" for i in range(constants)]
    pipeline(repo, f"""
from "leaf.py" import some, neg, total
let a = [{{ z: 1 }}, {{ z: 2 }}, {{ z: 1 }}]
let parts = some(a.z)
temp let live = [...parts pick {{ value as z }}, ...a pick {{ z }}]
let mid = neg(live.z)
{"".join(f"let {name} = {i + 1}{chr(10)}" for i, name in enumerate(names))}
let out = total(live.z, mid.value, {", ".join(f"{name} = {name}" for name in names)} group all)
""", f"""
def some(x: int) -> list[int]:
    return [x, x + 1]

def neg(x: int) -> int:
    return -x

def total(xs: list[int], ys: list[int], {", ".join(f"{name}: int" for name in names)}) -> int:
    return 100 * len(xs) + sum(xs) + sum(ys) + {" + ".join(names)}
""")
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"')
    assert rows == [{"value": 900 + sum(range(1, constants + 1))}]
    assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
