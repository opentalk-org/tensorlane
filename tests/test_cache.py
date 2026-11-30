import textwrap
from collections import Counter
from pathlib import Path

import fieldgraph as fg
import pytest
from conftest import run_script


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


@pytest.mark.mvp(5)  # fg.edges rows (contracts.md `edges`)
def test_edges_count_what_reruns_and_appends_read(p, tmp_path):
    t = table(p, tmp_path / "calls.log")
    rerun = p.run(t).wait(10)
    assert set(column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{rerun.id}' AND op IS NOT NULL")) == {0}
    t.append([{"id": "3", "x": 3, "z": 0}, {"id": "4", "x": 4, "z": 0}])
    job = p.run(t.a).wait(10)
    assert column(p, f"SELECT \"read\" FROM fg.edges WHERE job = '{job.id}' AND op = 'first'") == [2]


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


@pytest.mark.mvp(5)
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
