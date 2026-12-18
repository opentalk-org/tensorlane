"""Nullable shared projections through real CLI runs and stored SQL results."""

import pytest

from scenarios.pick import header, rows
from sdk_project import kill_isolated_host, pipeline
from sdk_retry import invoke, rejected


DATA = """
let train = [{id: 1, text: "one", aug: true}, {id: 2, text: "two", aug: false}]
let test = [{text: "three", id: 3}, {text: "three", id: 3}]
"""


def test_optional_pick(repo):
    def source(fields):
        pipeline(repo, DATA + f"""
let merged = [...test, ...train] pick {{ {fields} }}
let count_aug = sql`SELECT COUNT(aug) AS present FROM ${{merged}}`
""")

    source("id, aug?, text")
    args = ("run", "flow.tlane", "merged", "count_aug")
    first = invoke(repo, *args)
    assert first["leases"] == 4
    result = rows(repo, "merged")
    assert header(repo, "merged") == ["id", "aug", "text"]
    assert [(r["id"], r["aug"], r["text"]) for r in result] == [
        (3, None, "three"), (3, None, "three"), (1, True, "one"), (2, False, "two")
    ]
    assert [r["_pos"] for r in result] == list(range(4))
    assert len({r["_id"] for r in result}) == len(result)
    assert [r["present"] for r in rows(repo, "count_aug")] == [2]
    source("text, id, aug?")
    kill_isolated_host(repo)
    hit = invoke(repo, *args)
    assert hit["leases"] == hit["completed_rows"] == 0
    assert header(repo, "merged") == ["text", "id", "aug"]
    assert rows(repo, "merged") == result
    assert [r["present"] for r in rows(repo, "count_aug")] == [2]


def test_optional_pick_only(repo):
    pipeline(repo, DATA + """
let merged = [...test, ...train, ...test] pick { aug? }
let bound = merged pick { aug }
""")
    invoke(repo, "run", "flow.tlane:merged")
    result = rows(repo, "merged")
    assert [r["aug"] for r in result] == [None, None, True, False, None, None]
    assert len({r["_id"] for r in result}) == 6
    assert invoke(repo, "run", "flow.tlane:bound")["leases"] == 0
    assert rows(repo, "bound") == result


@pytest.mark.parametrize("expr,diagnostic", [
    ("[...train, ...test] pick { id, agument? }", "agument"),
    ("[...train, ...test] pick { id, aug }", "aug"),
    ("[...train, ...other] pick { id, aug? }", "incompatible union column aug"),
    ("[...train, ...test] pick { id, aug?, aug }", "duplicate name aug"),
    ("[...train, ...test] omit { aug? }", "shared pick"),
    ("[...train pick { aug? }, ...test]", "shared pick"),
    ("train pick { aug? }", "shared pick"),
])
def test_optional_pick_invalid(repo, expr, diagnostic):
    base = DATA + 'let other = [{id: 4, aug: "bad"}]\n'
    pipeline(repo, base)
    before = invoke(repo, "branch")
    (repo / "flow.tlane").write_text(base + f"let invalid = {expr}\n")
    check = invoke(repo, "check", status=1)
    assert any(diagnostic in d["message"] for d in check["diagnostics"]), check
    rejected(repo, "plan", "flow.tlane:invalid")
    rejected(repo, "run", "flow.tlane:invalid")
    assert invoke(repo, "branch") == before
