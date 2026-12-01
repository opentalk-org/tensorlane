"""The behavioural cases of docs/contract/conformance.md that MVP 1 covers."""

import re
from pathlib import Path

import pytest
from conftest import run_script

import fieldgraph as fg

CONFORMANCE = Path(__file__).resolve().parent.parent / "docs/contract/conformance.md"


def double(x: int) -> int:
    return x * 2


def triple(x: int) -> int:
    return x * 3


def plus_one(x: int) -> int:
    return x + 1


def items(p):
    t = p.table("items", [{"id": "a", "x": 3}])
    t["d"] = fg.op(double)(t.x)
    t["e"] = fg.op(plus_one)(t.d)
    return t


def calls(p, op: str) -> int:
    return p.sql("SELECT count(*) AS n FROM fg.calls WHERE op = ?", [op]).to_pylist()[0]["n"]


def versions(p, table: str) -> list[dict]:
    return p.sql(
        'SELECT "version" FROM fg.versions WHERE table_name = ? ORDER BY "version"', [table]
    ).to_pylist()


def test_conformance_example_runs_verbatim(tmp_path):
    example = re.search(r"```python\n(.*?)```", CONFORMANCE.read_text(), re.DOTALL).group(1)
    run_script(example, tmp_path / "example")


def test_selected_targets_leave_others_uncomputed(p):
    t = items(p)
    assert p.run(t.d).wait(10).status == "succeeded"
    assert p.sql("SELECT d, e FROM items").to_pylist() == [{"d": 6, "e": None}]
    assert calls(p, "plus_one") == 0


def test_whole_table_runs_its_dependent_columns(p):
    t = items(p)
    assert p.run(t).wait(10).status == "succeeded"
    assert p.sql("SELECT d, e FROM items").to_pylist() == [{"d": 6, "e": 7}]


def test_stored_upstream_is_read_not_run(p):
    t = items(p)
    assert p.run(t).wait(10).status == "succeeded"
    t.append([{"id": "b", "x": 5}])
    before = calls(p, "double")
    p.run(t.e).wait(10)
    assert calls(p, "double") == before
    first, appended = p.sql("SELECT d, e FROM items ORDER BY _pos").to_pylist()
    assert first == {"d": 6, "e": 7} and appended["d"] is None


def test_changed_upstream_code_refused_before_execution(p):
    t = items(p)
    assert p.run(t).wait(10).status == "succeeded"
    before = calls(p, "plus_one")
    t["d"] = fg.op(triple, name="double")(t.x)
    with pytest.raises(ValueError):
        p.run(t.e)
    assert p.sql("SELECT count(*) AS n FROM fg.jobs").to_pylist() == [{"n": 1}]
    assert calls(p, "plus_one") == before


def test_literal_noop_keeps_version(p):
    rows = [{"id": "a", "x": 1}, {"id": "b", "x": 2}]
    p.table("items", rows)
    before = versions(p, "items")
    p.table("items", [dict(r) for r in rows])
    assert versions(p, "items") == before


@pytest.mark.parametrize("edit", [lambda t: t.update("missing", x=1), lambda t: t.delete("missing")])
def test_missing_edit_target_fails_without_version(p, edit):
    t = p.table("items", [{"id": "a", "x": 1}])
    before = versions(p, "items")
    with pytest.raises(KeyError):
        edit(t)
    assert versions(p, "items") == before


def test_stored_recipe_runs_in_a_new_process(p, reopen, tmp_path):
    t = items(p)
    assert p.run(t.d).wait(10).status == "succeeded"
    t.append([{"id": "b", "x": 5}])
    script = reopen + 't = p.table("items")\nprint(p.run(t.d).wait(30).status)\n'
    assert run_script(script, tmp_path / "elsewhere").split() == ["succeeded"]
    assert p.sql("SELECT d FROM items ORDER BY _pos").to_pylist() == [{"d": 6}, {"d": 10}]
