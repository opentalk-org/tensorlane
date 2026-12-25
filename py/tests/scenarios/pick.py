"""Public CLI and SDK checks for table projections. Run with the worker environment."""
import csv
import io
import os
import re
import subprocess

import pytest
import tensorlane as tl

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke, rejected


def rows(repo, table):
    return invoke(repo, "sql", f'SELECT _id, _pos, * FROM "flow.tlane:{table}" ORDER BY _pos')


def header(repo, table):
    sql = f'SELECT * FROM "flow.tlane:{table}" ORDER BY _pos'
    result = subprocess.run([os.environ["TL_BIN"], "sql", sql, "--format", "csv"],
                            cwd=repo, capture_output=True, timeout=15, text=True, check=True)
    return next(csv.reader(io.StringIO(result.stdout)))


def projected(source, *fields):
    names = ("_id", "_pos", *fields)
    return [{name: row[name] for name in names} for row in source]


def test_pick_keywords_and_ids(repo):
    pipeline(repo, """
let pick = [{z: 7, pick: 6, omit: 5}, {z: 7, pick: 6, omit: 5}, {z: 0, pick: 8, omit: 3}]
let omit = pick pick { omit, z, pick, }
let output = omit omit {z,} pick {pick, omit}
""")
    args = ("run", "flow.tlane", "omit", "output")
    run = invoke(repo, *args)
    assert run["leases"] == 1
    source = rows(repo, "pick")
    assert [r["_pos"] for r in source] == [0, 1, 2]
    assert len({r["_id"] for r in source}) == 3
    assert header(repo, "omit") == ["omit", "z", "pick"]
    assert header(repo, "output") == ["pick", "omit"]
    assert rows(repo, "omit") == source
    assert rows(repo, "output") == projected(source, "pick", "omit")
    rejected(repo, "sql", 'SELECT z FROM "flow.tlane:output"')
    kill_isolated_host(repo)
    hit = invoke(repo, *args)
    assert hit["leases"] == hit["completed_rows"] == 0
    assert hit["git_sha"] != run["git_sha"]
    assert rows(repo, "output") == projected(source, "pick", "omit")


OPS = """
def plus(x: int) -> int:
    return x + 17

def bomb(x: int) -> int:
    raise RuntimeError("unselected computation ran")
"""


def test_pick_extend_and_sql(repo):
    pipeline(repo, """
from "leaf.py" import plus, bomb
let raw = [{id: 4, extra: 7}, {id: 3, extra: 2}]
let derived = raw omit { extra } extend {
    omitted = bomb(raw.extra)
    paid = plus(raw.extra)
}
let shown = derived pick { paid, id } extend {
    delta = plus(raw.id)
} omit { id } pick { delta, paid }
let answer = sql`SELECT paid, delta FROM ${shown}`
""", OPS)
    args = ("run", "flow.tlane", "shown", "answer")
    run = invoke(repo, *args)
    assert run["leases"] == 4, run
    original = rows(repo, "raw")
    expected = [{**r, "paid": paid, "delta": delta}
                for r, paid, delta in zip(projected(original), [24, 19], [21, 20], strict=True)]
    assert rows(repo, "shown") == expected
    assert rows(repo, "answer") == expected
    assert header(repo, "shown") == ["delta", "paid"]
    for column in ("omitted", "extra", "id"):
        rejected(repo, "sql", f'SELECT {column} FROM "flow.tlane:shown"')
    before = invoke(repo, "branch")
    failed = invoke(repo, "run", "flow.tlane:derived.omitted", status=1)
    assert "unselected computation ran" in failed["error"]
    assert invoke(repo, "branch") == before
    assert invoke(repo, *args)["leases"] == 0


def test_omit_temp(repo):
    pipeline(repo, """
from "leaf.py" import bomb
let raw = [{id: 9, value: 3}, {id: 4, value: 7}]
let derived = raw extend { temp unused = bomb(raw.value) }
let shown = derived omit {unused}
let answer = sql`SELECT * FROM ${shown}`
""", OPS)
    assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 2
    assert rows(repo, "shown") == rows(repo, "raw") == rows(repo, "answer")


def test_omit_typed_empty(repo):
    pipeline(repo, """
type Entry { id: int, title: str }
let empty: Entry = []
let shown = empty omit { title }
let answer = sql`SELECT id FROM ${shown}`
""")
    assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 2
    assert rows(repo, "answer") == rows(repo, "shown") == []
    rejected(repo, "sql", 'SELECT title FROM "flow.tlane:shown"')


@pytest.mark.parametrize("word,fields,order", [
    ("pick", "text, id", ["text", "id"]),
    ("omit", "bad", ["id", "text"]),
])
def test_project_each_writer(repo, word, fields, order):
    select = f"{word} {{ {fields}, }}"
    pipeline(repo, f"""
let a = [{{id: 9, bad: 11, text: "alpha"}}, {{id: 3, bad: 0, text: "beta"}}]
let b = [{{text: "other", bad: "incompatible", id: 2}}]
let combined = [...a, ...b, ...a] {select}
let left = a {select}
let right = b {select}
let manual = [...left, ...right, ...left]
let direct = [...a {select}, ...b {select}, ...a {select}]
""")
    # The two literals. The spread is their stored blocks and takes no lease.
    assert invoke(repo, "run", "flow.tlane:combined")["leases"] == 2
    data = rows(repo, "combined")
    expected = [(9, "alpha"), (3, "beta"), (2, "other"), (9, "alpha"), (3, "beta")]
    assert [(r["id"], r["text"]) for r in data] == expected
    assert [r["_pos"] for r in data] == list(range(5))
    assert len({r["_id"] for r in data}) == 5
    assert header(repo, "combined") == order
    rejected(repo, "sql", 'SELECT bad FROM "flow.tlane:combined"')
    kill_isolated_host(repo)
    for name in ("manual", "direct"):
        hit = invoke(repo, "run", f"flow.tlane:{name}")
        assert hit["leases"] == hit["completed_rows"] == 0
        assert rows(repo, name) == data
        assert header(repo, name) == order


def test_pick_and_widen(repo):
    pipeline(repo, """
from "leaf.py" import bomb
let raw = [{ id: 2, amount: 3 }, { id: 4, amount: 5 }]
let a = raw extend { hidden = bomb(raw.id) }
let b = [{ amount: 2.5, note: "other", id: 1 }]
let joined = [...a, ...b] pick { amount, id }
""", OPS)
    run = invoke(repo, "run", "flow.tlane:joined")
    assert run["leases"] == 3
    data = rows(repo, "joined")
    assert [(r["id"], r["amount"]) for r in data] == [(2, 3.0), (4, 5.0), (1, 2.5)]
    assert all(type(r["amount"]) is float for r in data)
    assert header(repo, "joined") == ["amount", "id"]


def test_pick_edit_history(repo):
    def source(fields):
        return f"""
from "leaf.py" import plus
external raw: {{ key id: int, x: int, ignored: int }}
let shown = raw pick {{ {fields} }} extend {{ paid = plus(raw.x) }}
let answer = plus(shown.paid)
"""
    pipeline(repo, source("x, id"), OPS)
    raw = tl.connect(repo).table("flow.tlane:raw")
    raw.append([{"id": 5, "x": 2, "ignored": 20}, {"id": 3, "x": 9, "ignored": 90}])
    args = ("run", "flow.tlane", "shown", "answer")
    first = invoke(repo, *args)
    assert first["leases"] == 2
    prior = rows(repo, "shown")
    assert [(r["id"], r["paid"]) for r in prior] == [(5, 19), (3, 26)]
    assert [r["value"] for r in rows(repo, "answer")] == [36, 43]
    raw.upsert({"id": 3, "x": 9, "ignored": 77})
    assert invoke(repo, *args)["leases"] == 0
    pipeline(repo, source("id, x"))
    assert invoke(repo, *args)["leases"] == 0
    assert header(repo, "shown") == ["id", "x", "paid"]
    raw.upsert({"id": 3, "x": 11, "ignored": 77})
    assert invoke(repo, *args)["leases"] == 2
    current = rows(repo, "shown")
    assert projected(current, "id") == projected(prior, "id")
    assert [r["value"] for r in rows(repo, "answer")] == [36, 45]
    pipeline(repo, source("id, x") + f'let old = shown@"{first["commit"]}" pick {{ paid, id }}\n')
    kill_isolated_host(repo)
    assert invoke(repo, "run", "flow.tlane:old")["leases"] == 0
    assert rows(repo, "old") == projected(prior, "paid", "id")
    assert header(repo, "old") == ["paid", "id"]
    assert rows(repo, "shown") == current


def test_pick_indirect_inputs(repo):
    pipeline(repo, """
from "leaf.py" import plus, bomb
let raw = [{id: 4, extra: 7}, {id: 3, extra: 2}]
let derived = raw extend {
    kept = plus(derived.hidden)
    noise = bomb(raw.extra)
    hidden = plus(raw.extra)
} pick { kept, id }
""", OPS)
    result = invoke(repo, "run", "flow.tlane:derived")
    assert result["leases"] == 3, result
    originals = projected(rows(repo, "raw"), "id")
    assert rows(repo, "derived") == [{**original, "kept": x}
                                    for original, x in zip(originals, [41, 36], strict=True)]
    assert header(repo, "derived") == ["kept", "id"]


@pytest.mark.parametrize("expression", [
    "raw omit { extra } extend { extra = plus(raw.id) }",
    "raw pick { id } extend { extra = bomb(raw.id) } omit { extra } extend { extra = plus(raw.id) }",
])
def test_omit_redefine(repo, expression):
    pipeline(repo, f"""
from "leaf.py" import plus, bomb
let raw = [{{id: 4, extra: 7}}, {{id: 3, extra: 2}}]
let revised = {expression} pick {{extra, id}}
""", OPS)
    result = invoke(repo, "run", "flow.tlane:revised")
    assert result["leases"] == 2, result
    source = rows(repo, "raw")
    assert rows(repo, "revised") == [{**r, "extra": r["id"] + 17} for r in source]
    assert header(repo, "revised") == ["extra", "id"]


BASE = """let raw = [{id: 1, title: "x", cost: 5}]
let other = [{id: 2, cost: 4}]
"""


@pytest.mark.parametrize("word", ["pick", "omit"])
@pytest.mark.parametrize("source,field,duplicate", [
    ("raw %s { made_up }", "made_up", False),
    ("raw %s { title, title }", "title", True),
    ("raw omit {title} %s {title}", "title", False),
    ("[...raw, ...other] %s { title }", "title", False),
    ("[...other, ...raw] %s { title }", "title", False),
])
def test_bad_projection(repo, word, source, field, duplicate):
    pipeline(repo, BASE)
    before = invoke(repo, "branch")
    text = BASE + "let invalid = " + source % word + "\n"
    (repo / "flow.tlane").write_text(text)
    result = invoke(repo, "check", status=1)
    assert result["ok"] is False
    errors = [d for d in result["diagnostics"] if d["severity"].lower() == "error"]
    assert len(errors) >= 1
    selected = [d for d in errors if d["file"] == "flow.tlane" and field in d["message"]]
    assert selected, errors
    assert any(d["line"] == 3 and 0 <= d["offset"] < len(text.encode()) for d in selected)
    if duplicate:
        assert any(re.search("duplicat|repeat|twice|more than once", d["message"], re.I) for d in selected)
    rejected(repo, "plan", "flow.tlane:invalid")
    rejected(repo, "run", "flow.tlane:invalid")
    assert invoke(repo, "branch") == before


def test_pick_reorder_nullable(repo):
    def source(fields):
        return f"""
from "leaf.py" import plus
external first: {{id: int, city: str?, enabled: bool}}
external next: {{city: str, enabled: bool, id: int}}
external last: {{rank: int?, city: str?, id: int, enabled: bool, nick: str?}}
let mixed = [...first pick {{city, enabled, id}}, ...next omit {{city}}, ...last pick {{ {fields} }}, ...first]
let named = plus(mixed.id)
"""
    pipeline(repo, source("city, id, rank, nick, enabled"), OPS)
    for name, row in [
        ("first", {"id": 8, "city": "aa", "enabled": True}),
        ("next", {"id": 3, "city": "hidden", "enabled": True}),
        ("last", {"id": 7, "city": "zz", "enabled": False, "rank": 4, "nick": "extra"}),
    ]:
        tl.connect(repo).table(f"flow.tlane:{name}").append(row)
    args = ("run", "flow.tlane", "mixed", "named")
    # The spread, which copies because it adds absent columns, and one `plus` per distinct
    # writer (`first` repeats). The spread of their results is their stored blocks: no lease.
    assert invoke(repo, *args)["leases"] == 4
    before = rows(repo, "mixed")
    expected = [(8, "aa", True, None, None), (3, None, True, None, None),
                (7, "zz", False, 4, "extra"), (8, "aa", True, None, None)]
    assert [(r["id"], r["city"], r["enabled"], r["rank"], r["nick"]) for r in before] == expected
    assert header(repo, "mixed") == ["city", "enabled", "id", "rank", "nick"]
    assert [r["value"] for r in rows(repo, "named")] == [25, 20, 24, 25]
    pipeline(repo, source("nick, enabled, rank, city, id"))
    assert invoke(repo, *args)["leases"] == 0
    assert header(repo, "mixed") == ["city", "enabled", "id", "nick", "rank"]
    assert rows(repo, "mixed") == before


def test_reorder_spread_edit_narrow_cache(repo):
    def source(fields):
        return f"""
from "leaf.py" import plus
external raw: {{ key id: int, n: int, unused: int }}
let other = [{{id: 12, unused: "incompatible", n: 42}}]
let mixed = [...raw, ...other, ...raw] pick {{ {fields} }}
let out = plus(mixed.n)
"""
    pipeline(repo, source("n, id"), OPS)
    src = tl.connect(repo).table("flow.tlane:raw")
    src.append([{"id": 3, "n": 7, "unused": 20}, {"id": 5, "n": 2, "unused": 90}])
    args = ("run", "flow.tlane", "mixed", "out")
    # The literal, then `plus` once for `raw` and once for `other`. Both spreads are their
    # writers' stored blocks and take no lease.
    assert invoke(repo, *args)["leases"] == 3
    before = rows(repo, "mixed")
    expected = [(3, 7), (5, 2), (12, 42), (3, 7), (5, 2)]
    assert [(r["id"], r["n"]) for r in before] == expected
    assert len({r["_id"] for r in before}) == len(expected)
    assert [r["value"] for r in rows(repo, "out")] == [v + 17 for _, v in expected]
    src.upsert({"id": 3, "n": 7, "unused": 77})
    assert invoke(repo, *args)["leases"] == 0
    assert rows(repo, "mixed") == before
    pipeline(repo, source("id, n"))
    assert invoke(repo, *args)["leases"] == 0
    assert header(repo, "mixed") == ["id", "n"]
    src.upsert({"id": 3, "n": 8, "unused": 77})
    # Only `plus` over `raw`: `plus` over `other` stays cached and the spreads take no lease.
    assert invoke(repo, *args)["leases"] == 1
    current = rows(repo, "mixed")
    assert projected(current, "id") == projected(before, "id")
    assert [r["value"] for r in rows(repo, "out")] == [25, 19, 59, 25, 19]
    assert invoke(repo, *args)["leases"] == 0


def test_pick_mixed_writers(repo):
    pipeline(repo, """
let train = [{ id: 1, text: "one", aug: true }]
let test = [{ text: "two", id: 2, extra: 7 }]
let result = [...train omit { aug }, ...test pick { id, text }]
let shared = [...train, ...test] pick { id, text }
let reordered = [...train omit { aug }, ...test pick { text, id }]
""")
    invoke(repo, "run", "flow.tlane:result")
    result = rows(repo, "result")
    assert header(repo, "result") == ["id", "text"]
    assert [(r["id"], r["text"]) for r in result] == [(1, "one"), (2, "two")]
    for name in ("shared", "reordered"):
        assert invoke(repo, "run", f"flow.tlane:{name}")["leases"] == 0
        assert rows(repo, name) == result
        assert header(repo, name) == ["id", "text"]


def test_pick_pinned_alias(repo):
    base = "let raw = [{id: 3, n: 9}, {id: 5, n: 2}]\n"
    pipeline(repo, base + "let v = raw omit { n }\n")
    first = invoke(repo, "run", "flow.tlane:v")["commit"]
    widened = base + f"""
let v = raw pick {{ n, id }}
let previous = v@"{first}"
let alias = previous
let keep = alias pick {{ id }}
let sibling = raw@"{first}" pick {{ n }}
"""
    pipeline(repo, widened)
    rejected(repo, "plan", "flow.tlane:alias.n")
    second = invoke(repo, "run", "flow.tlane", "keep", "sibling")
    kill_isolated_host(repo)
    assert [r["n"] for r in rows(repo, "sibling")] == [9, 2]
    for name in ("previous", "alias", "keep"):
        fields = header(repo, name)
        assert fields == ["id"], (name, fields)
        assert [r["id"] for r in rows(repo, name)] == [3, 5]
        rejected(repo, "sql", f'SELECT n FROM "flow.tlane:{name}"')
    pipeline(repo, widened + f'let leak = alias@"{second["commit"]}" pick {{ n }}\n')
    rejected(repo, "run", "flow.tlane:leak")


def test_pick_computed_pin(repo):
    base = """
from "leaf.py" import plus
let raw = [{id: 3, n: 9}, {id: 5, n: 2}]
let v = raw extend { visible = plus(raw.id) } omit { n }
"""
    pipeline(repo, base, OPS)
    old = invoke(repo, "run", "flow.tlane:v")["commit"]
    pipeline(repo, base + f'let previous = v@"{old}"\n')
    assert invoke(repo, "run", "flow.tlane:previous.visible")["leases"] == 0
    assert [r["visible"] for r in rows(repo, "previous")] == [20, 22]
