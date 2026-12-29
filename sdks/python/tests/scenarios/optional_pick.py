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


def test_pick_rename_and_swap(repo):
    def source(fields):
        pipeline(repo, DATA + f"""
let renamed = train pick {{ {fields} }}
let swapped = train pick {{ text as id, id as text }}
let queried = sql`SELECT uid, body FROM ${{renamed}}`
let mixed = [...test pick {{ text as body, id }}, ...train pick {{ text as body, id, aug }}] pick {{ id as uid, aug? as flag, body }}
let mixed_sql = sql`SELECT COUNT(flag) AS present FROM ${{mixed}}`
""")

    source("id as uid, text as body")
    args = ("run", "flow.tlane", "renamed", "swapped", "queried", "mixed", "mixed_sql")
    first = invoke(repo, *args)
    assert first["leases"] > 0
    assert header(repo, "renamed") == ["uid", "body"]
    assert [(r["uid"], r["body"]) for r in rows(repo, "renamed")] == [(1, "one"), (2, "two")]
    assert header(repo, "swapped") == ["id", "text"]
    assert [(r["id"], r["text"]) for r in rows(repo, "swapped")] == [("one", 1), ("two", 2)]
    assert [(r["uid"], r["body"]) for r in rows(repo, "queried")] == [(1, "one"), (2, "two")]
    assert header(repo, "mixed") == ["uid", "flag", "body"]
    assert [(r["uid"], r["flag"], r["body"]) for r in rows(repo, "mixed")] == [
        (3, None, "three"), (3, None, "three"), (1, True, "one"), (2, False, "two")
    ]
    assert [r["present"] for r in rows(repo, "mixed_sql")] == [2]

    # Reordering the same renamed projection reuses stored columns with zero leases.
    # (Excludes `queried` because multi-column SQL canonicalizes column ranks by view order.)
    source("text as body, id as uid")
    kill_isolated_host(repo)
    cache_args = ("run", "flow.tlane", "renamed", "swapped", "mixed", "mixed_sql")
    hit = invoke(repo, *cache_args)
    assert hit["leases"] == hit["completed_rows"] == 0
    assert header(repo, "renamed") == ["body", "uid"]
    assert [(r["body"], r["uid"]) for r in rows(repo, "renamed")] == [("one", 1), ("two", 2)]
    invoke(repo, "run", "flow.tlane:queried")
    assert [(r["uid"], r["body"]) for r in rows(repo, "queried")] == [(1, "one"), (2, "two")]


@pytest.mark.parametrize("expr,diagnostic", [
    ("train pick { id as id }", "redundant rename"),
    ("train pick { id as a, id as b }", "duplicate name id"),
    ("train pick { id as text, text }", "duplicate output column text"),
    ("train omit { id as uid }", "omit cannot rename"),
    ("[...train, ...test] pick { aug as flag? }", "expected"),
])
def test_pick_rename_invalid(repo, expr, diagnostic):
    pipeline(repo, DATA)
    before = invoke(repo, "branch")
    (repo / "flow.tlane").write_text(DATA + f"let invalid = {expr}\n")
    check = invoke(repo, "check", status=1)
    assert any(diagnostic in d["message"] for d in check["diagnostics"]), check
    rejected(repo, "plan", "flow.tlane:invalid")
    rejected(repo, "run", "flow.tlane:invalid")
    assert invoke(repo, "branch") == before
