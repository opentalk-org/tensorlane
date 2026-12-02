import textwrap
import time
from collections import Counter
from pathlib import Path

from conftest import run_script

import fieldgraph as fg


def note(log: str, tag: str) -> None:
    with open(log, "a") as f:
        f.write(tag + "\n")


def first_v1(x: int, log: str) -> int:
    note(log, "first")
    return x + 1


def first_v2(x: int, log: str) -> int:
    note(log, "first")
    return x + 10  # no value of v1's, so every reader cell is new


def reader(a: int, log: str) -> int:
    note(log, "reader")
    return a * 10


def sibling(x: int, log: str) -> int:
    note(log, "sibling")
    return -x


def counts(log: Path) -> Counter:
    return Counter(log.read_text().split()) if log.exists() else Counter()


def column(p, query: str) -> list:
    return [next(iter(r.values())) for r in p.sql(query).to_pylist()]


def table(p, log: Path, n: int = 3):
    t = p.table("t", [{"id": str(i), "x": i, "z": 0} for i in range(n)])
    t["a"] = fg.op(first_v1, name="first")(t.x, str(log))
    t["b"] = fg.op(reader)(t.a, str(log))
    t["c"] = fg.op(sibling)(t.z, str(log))
    assert p.run(t).wait(10).status == "succeeded"
    return t


def test_rerun_executes_nothing_and_stores_no_copy(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    before, size = counts(log), column(p, "SELECT bytes FROM fg.tables WHERE name = 't'")
    job = p.run(t).wait(10)
    assert job.status == "succeeded"
    assert counts(log) == before
    assert column(p, "SELECT bytes FROM fg.tables WHERE name = 't'") == size


def test_code_change_recomputes_only_dependents(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    before = counts(log)
    t["a"] = fg.op(first_v2, name="first")(t.x, str(log))
    assert p.run(t).wait(10).status == "succeeded"
    assert counts(log) - before == Counter(first=3, reader=3)
    assert column(p, "SELECT b FROM t ORDER BY _pos") == [100, 110, 120]


def test_edited_row_recomputes_alone(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    before = counts(log)
    t.update("1", x=10)
    assert p.run(t).wait(10).status == "succeeded"
    assert counts(log) - before == Counter(first=1, reader=1)
    assert column(p, "SELECT a FROM t ORDER BY _pos") == [1, 11, 3]


def test_appended_rows_compute_alone(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    before = counts(log)
    t.append([{"id": "3", "x": 3, "z": 0}, {"id": "4", "x": 4, "z": 0}])
    assert p.run(t.a).wait(10).status == "succeeded"
    assert counts(log) - before == Counter(first=2)


def test_sql_and_get_share_recipe_visibility(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    t["a"] = fg.op(first_v2, name="first")(t.x, str(log))
    assert column(p, "SELECT a FROM t ORDER BY _pos") == p.get(t.a) == [None] * 3
    assert p.run(t.a).wait(10).status == "succeeded"
    assert column(p, "SELECT a FROM t ORDER BY _pos") == p.get(t.a) == [10, 11, 12]


def test_uncomputed_recipe_reads_null(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    del t["c"]
    t["c"] = fg.op(reader)(t.x, str(log))
    assert column(p, "SELECT c FROM t ORDER BY _pos") == [None] * 3


def test_drop_cache_makes_the_next_reader_compute(p, tmp_path):
    log = tmp_path / "calls.log"
    t = table(p, log)
    assert p.run(t.a).wait(10).status == "succeeded"
    before = counts(log)
    p.drop("cache:first")
    assert p.run(t.a).wait(10).status == "succeeded"
    assert counts(log) - before == Counter(first=3)


OPS_MODULE = """
def double(x: int, log: str) -> int:
    with open(log, "a") as f:
        f.write(f"{x}\\n")
    return x * 2
"""

CLIENT = """
import ops_mod
t = p.table("t")
t["y"] = fg.op(ops_mod.double)(t.x, {log!r})
print(p.run(t.y).wait(30).status)
"""


def test_same_code_and_lock_give_one_key_across_clients(p, reopen, tmp_path):
    p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    project, extra = tmp_path / "project", tmp_path / "extra"
    project.mkdir()
    (project / "ops_mod.py").write_text(OPS_MODULE)
    (extra / "unrelated_pkg").mkdir(parents=True)
    (extra / "unrelated_pkg/__init__.py").write_text("")
    (extra / "unrelated_pkg-1.0.dist-info").mkdir()
    (extra / "unrelated_pkg-1.0.dist-info/METADATA").write_text("Name: unrelated-pkg\nVersion: 1.0\n")
    log = tmp_path / "calls.log"
    script = reopen + textwrap.dedent(CLIENT).format(log=str(log))
    assert run_script(script, project).split() == ["succeeded"]
    assert run_script(script, project, env={"PYTHONPATH": str(extra)}).split() == ["succeeded"]
    assert len(set(column(p, "SELECT op_key FROM fg.ops WHERE name = 'double'"))) == 1
    assert len(log.read_text().splitlines()) == 4


def plus_ten(v: int) -> int:
    return v + 10


def test_rebinding_a_column_to_other_arguments_recomputes_it(p):
    t = p.table("t", [{"id": "a", "x": 1, "y": 5}])
    t["a"] = fg.op(plus_ten)(t.x)
    assert p.run(t.a).wait(30).status == "succeeded"
    t["a"] = fg.op(plus_ten)(t.y)  # the same op and constants, another argument column
    assert p.run(t.a).wait(30).status == "succeeded"
    assert p.get(t.a) == [15]


def staggered(x: int) -> int:
    time.sleep(0.25 * x)  # a table's cells finish over several 200 ms commit rounds
    return 2 * x


def test_cells_committed_over_several_rounds_cover_their_fragment(p):
    """A rerun of columns whose cells committed in several rounds asks no worker (an unplaceable one is
    refused only for rows to compute): ten tables, so a lucky one-round commit cannot pass it."""
    rows, ys = [{"id": str(j), "x": j} for j in range(4)], []
    for i in range(10):
        t = p.table(f"t{i}", rows)
        t["y"] = fg.op(staggered)(t.x)
        ys.append(t.y)
    assert p.run(*ys).wait(60).status == "succeeded"
    p.worker("nowhere", ops=["staggered"], hosts="no-such-node")
    assert p.run(*ys).wait(30).status == "succeeded"


def slow_on_30(x: int, log: str) -> int:
    note(log, str(x))
    if x == 30:
        time.sleep(0.6)  # past the 200 ms after which the rows behind it go to calls of their own
    return x


def test_a_slow_row_and_the_rows_it_hands_off_each_run_once(p, tmp_path):
    log = tmp_path / "calls.log"
    t = p.table("t", [{"id": str(i), "x": i} for i in range(40)])
    t["y"] = fg.op(slow_on_30)(t.x, str(log))
    assert p.run(t).wait(30).status == "succeeded"
    assert {x: n for x, n in counts(log).items() if n > 1} == {}, "a row's code runs once"
    assert column(p, "SELECT y FROM t ORDER BY _pos") == list(range(40))


def inc(x: int) -> int:
    return x + 1


def test_a_rerun_counts_covered_rows_and_hits_as_cached(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(100)])
    t["y"] = fg.op(inc)(t.x)
    assert p.run(t).wait(30).status == "succeeded"
    t.append([{"id": "new", "x": 1}])  # x = 1 again: a cache hit, not a call
    job = p.run(t).wait(30)
    assert job.status == "succeeded"
    [row] = job.progress().to_pylist()
    want = {"rows_in": 101, "done": 0, "cached": 101, "pending": 0, "failed": 0}
    assert {k: row[k] for k in want} == want, row
    q = "SELECT sum(rows_cached) AS c FROM fg.calls WHERE job = $1 AND status = 'cached'"
    assert column(p, q.replace("$1", f"'{job.id}'")) == [1], "the hit's call record counts it"



def halves(pid: str, y: int):
    for i in range(y % 2):
        yield {"id": f"{pid}.{i}", "v": y}


def test_a_1_to_n_op_reads_its_input_column_s_hits_when_the_table_has_two_fresh_fragments(p):
    rows = [{"id": f"r{i}", "x": x} for i, x in enumerate([0, 0, 0, 0, 5, 0])]
    t = p.table("t", rows)
    t["y"] = fg.op(inc)(t.x)
    kids = p.table("kids", fg.op(halves)(t.id, t.y))
    assert p.run(t, kids).wait(30).status == "succeeded"
    t.append([{"id": "a0", "x": 0}])
    t.append([{"id": "a1", "x": 0}])
    new = [{"id": "a0", "x": 0}, {"id": "a1", "x": 0}, {"id": "y2", "x": 7}]
    t = p.table("t", [{"id": "r0", "x": 7}, *rows[2:], *new])  # a rewrite: one new fragment
    t.update("r0", x=5)  # a second new fragment; a0, a1 and r0 now hit y's cache
    job = p.run(t, kids).wait(30)
    errors = p.sql(f"SELECT _id, message FROM fg.errors WHERE job = '{job.id}'").to_pylist()
    assert (job.status, errors) == ("succeeded", [])
    assert column(p, "SELECT _id FROM kids ORDER BY _id") == ["a0.0", "a1.0", "r2.0", "r3.0", "r5.0"]
