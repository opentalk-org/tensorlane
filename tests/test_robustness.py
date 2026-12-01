"""Robustness matrix (docs/tests.md): one bug class per test from the MVP 1 hole hunt, each over every
op shape (tests/robust_shapes.py) in every mode. The row shape carries the hole hunt's repro; the
other shapes apply the same contract to their own outputs. A shape whose MVP has not landed fails."""

import re
import tempfile
from pathlib import Path

import pytest
from conftest import run_script, start_script
from robust_shapes import (
    CLOSURE,
    EDITS,
    FAILING,
    FORMS,
    KIND,
    SHAPES,
    VALUES,
    Calls,
    N,
    bag,
    expect,
    inputs,
    load,
    raises,
    rows,
    rows_of,
    scripted,
    why,
    xs_of,
)

import fieldgraph as fg

TESTS = str(Path(__file__).parent)
G1 = "def g(x):\n    return x * 10 + 1\n"
SYSTEM = {"_id", "_pos", "_job", "_parent", "_call", "_cursor", "_source"}
INTERNAL = re.compile(r"__fg_|\.cargo|fragment")


def pytest_generate_tests(metafunc):
    """`mode` for tests that open the project only in other processes (conftest does it for `p`)."""
    if "p" not in metafunc.fixturenames and "mode" in metafunc.fixturenames:
        metafunc.parametrize("mode", metafunc.config.getoption("modes").split(","))


@pytest.fixture(params=SHAPES)
def shape(request) -> str:
    return request.param


@pytest.fixture
def opener(request, mode, store, name):
    """Python source opening project `name + suffix` (embed: at `at`, default the store)."""
    cluster = request.getfixturevalue("cluster").clients if mode == "cluster" else None

    def src(suffix: str = "", at: Path | None = None) -> str:
        where = f"cluster={cluster!r}" if cluster else f"store={str(at or str(store) + suffix)!r}"
        head = f"import sys\n\nsys.path.insert(0, {TESTS!r})\nimport fieldgraph as fg\n\n"
        return head + f"p = fg.project({name + suffix!r}, {where})\n"

    return src


def test_code_change_matrix_changes_the_key(opener, shape, tmp_path):
    variants = {}
    for label, (g, tail, files) in EDITS.items():
        twice = label == "below"
        variants[label] = (g, tail, files, lambda x, k, twice=twice: x + k * (1 + twice))
    assert scripted(opener, tmp_path, shape, variants) == []


def two(a, b=0):
    return a * 1000 + b


def test_redefined_arguments_recompute(p, shape, tmp_path):
    m = load(tmp_path, shape, G1)
    t = p.table("t", [{**r, "z": 100 + r["x"]} for r in rows()])
    m.build(p, t).run()
    for old, new in (("x", "y"), ("z", "x"), ("y", "z")):  # swaps x and z
        t.rename(old, new)
    out = m.build(p, t)
    assert out.run().status == "succeeded", out.why()
    assert bag(out.values()) == expect(m, shape, [100 + x for x in range(N)])
    if shape == "row":  # the same op over swapped, then omitted arguments
        for args, want in (((t.x, t.z), lambda r: two(r["x"], r["z"])), ((t.x,), lambda r: two(r["x"]))):
            t["two"] = fg.op(two)(*args)
            job = p.run(t.two).wait(60)
            assert job.status == "succeeded", why(p, job)
            for r in rows_of(p, "t"):
                assert r["two"] == want(r), args


def test_edits_keep_row_identity(p, shape, tmp_path):
    m = load(tmp_path, shape, G1)
    t = p.table("t", rows())
    bad = []
    synced = [{"id": 0, "x": 0, "k": "a"}, {"id": 1, "x": 11, "k": "b"}, {"id": 3, "x": 3, "k": "b"}]
    edits = {
        "append": (lambda: t.append([{"id": 7, "x": 7, "k": "a"}]), {"7"}),
        "update": (lambda: t.update("1", x=11), {"1"}),
        "delete": (lambda: t.delete("2"), {"2"}),
        "sync": (lambda: p.table("t", [*synced, {"id": 5, "x": 5, "k": "a"}]), {"5", "7"}),
    }
    for label, (edit, touched) in edits.items():
        before = {r["_id"]: r["_pos"] for r in rows_of(p, "t")}
        edit()
        t = p.table("t")
        now = rows_of(p, "t")
        assert [r["_id"] for r in now] == [str(r["id"]) for r in now], label
        assert len({r["_id"] for r in now}) == len(now), label
        for r in now:
            if r["_id"] in before and r["_id"] not in touched:
                assert r["_pos"] == before[r["_id"]], (label, r["_id"])
        out = m.build(p, t)
        assert out.run().status == "succeeded", (label, out.why())
        assert bag(out.values()) == expect(m, shape, xs_of(p, t)), label
        ids = [r["_id"] for r in rows_of(p, out.table.name)]
        assert len(set(ids)) == len(ids), (label, ids)
    reserved = (
        lambda: t.append([{"id": 9, "x": 9, "k": "a", "_id": "zz"}]),
        lambda: t.append([{"id": 9, "x": 9, "k": "a", "_pos": [0]}]),
        lambda: t.update("1", _id="9"),
        lambda: p.table("r", [{"id": 1, "_job": "job-x"}]),
        lambda: t.append([{"id": 1, "x": 9, "k": "a"}]),  # an existing id
    )
    for i, call in enumerate(reserved):
        if not isinstance(raises(call), ValueError):
            bad.append(f"reserved or duplicate edit {i} was accepted")
    assert bad == []


def test_values_type_alike_as_literal_and_op_output(p, shape, tmp_path):
    t = p.table("t", rows(1030))  # 1 to 1024 rows per call
    bad = []
    for kind, expr in VALUES.items():
        m = load(tmp_path, shape, KIND.format(expr=expr))
        literal = []
        for i, x in enumerate(inputs(shape, range(1030))):
            literal.append({"id": i, "v": m.VALUES[x % 4]})
        lit = p.table(f"l_{kind}", literal)
        out = m.build(p, t, f"o_{kind}")
        job = out.run(120)
        if job.status != "succeeded":
            bad.append(f"{kind}: {out.why()}")
            continue
        if not isinstance(out, Calls):
            want = p.sql(f'SELECT v FROM "l_{kind}" LIMIT 0').to_arrow().schema.field("v").type
            if out.schema().field(out.col).type != want:
                bad.append(f"{kind}: op output {out.schema().field(out.col).type}, literal {want}")
        for label, got in (("get", out.get), ("literal get", lambda col=lit.v: p.get(col))):
            err = raises(got)
            if err or bag(got()) != bag(literal_values(literal)):
                bad.append(f"{kind}: {label} {err or 'differs'}")
    assert bad == []


def literal_values(literal: list[dict]) -> list:
    return [r["v"] for r in literal]


ONE_HOST = """t = p.table("t")
for j in range({n}):
    t.append([{{"id": {base} + j, "x": j, "k": "a"}}])
print("ok", flush=True)
"""


def test_one_host_per_store_across_processes(opener, shape, store, name, mode, tmp_path, request):
    store.mkdir(parents=True, exist_ok=True)
    link = tmp_path / "link"
    link.symlink_to(store, target_is_directory=True)
    run_script(
        opener() + "p.table('t', [{'id': i, 'x': i, 'k': 'ab'[i % 2]} for i in range(4)])\n", tmp_path / "s"
    )
    procs = []
    for i in range(4):  # each exits after a different number of appends while the others append
        code = opener(at=link if i % 2 else store) + ONE_HOST.format(n=3 * (i + 1), base=1000 * (i + 1))
        procs.append(start_script(code, tmp_path / f"c{i}", {"TMPDIR": tempfile.mkdtemp(prefix=f"fg{i}")}))
    for i, proc in enumerate(procs):
        out, err = proc.communicate(timeout=100)
        assert proc.returncode == 0 and "ok" in out, f"appender {i}: {err[-2000:]}"
    cluster = request.getfixturevalue("cluster").clients if mode == "cluster" else None
    p = fg.project(name, cluster=cluster) if cluster else fg.project(name, store=str(store))
    counts = p.sql("SELECT count(*) AS c, count(DISTINCT _id) AS d FROM t").to_pylist()[0]
    assert counts == {"c": 4 + 3 * (1 + 2 + 3 + 4), "d": 4 + 3 * (1 + 2 + 3 + 4)}
    m = load(tmp_path, shape, G1)
    t = p.table("t")
    out = m.build(p, t)
    assert out.run().status == "succeeded", out.why()
    assert bag(out.values()) == expect(m, shape, xs_of(p, t))


def state(p) -> tuple:
    tables = p.sql("SELECT name, kind, columns, rows FROM fg.tables ORDER BY name").to_pylist()
    versions = p.sql("SELECT table_name, version, rows FROM fg.versions ORDER BY table_name, version")
    return tables, versions.to_pylist()


def test_a_raising_call_leaves_no_state(p, shape, tmp_path):
    m = load(tmp_path, shape, G1)
    t = p.table("t", rows())
    out = m.build(p, t)
    out.run()
    nox = p.table("nox", [{"id": 1, "k": "a"}])
    calls = {
        "empty literal": lambda: p.table("e", []),
        "duplicate _id literal": lambda: p.table("d", [{"id": 1, "_id": "x"}, {"id": 2, "_id": "x"}]),
        "duplicate id literal": lambda: p.table("d", [{"id": 1}, {"id": 1}]),
        "null id literal": lambda: p.table("d", [{"id": None}]),
        "append existing id": lambda: t.append([{"id": 0, "x": 9, "k": "a"}]),
        "append wrong type": lambda: t.append([{"id": 8, "x": "s", "k": "a"}]),
        "update missing": lambda: t.update("nope", x=1),
        "update wrong type": lambda: t.update("1", x="s"),
        "delete missing": lambda: t.delete("nope"),
        "bad option": lambda: m.build(p, t, "o2", timeout=0),
        "missing input": lambda: m.build(p, nox, "o3").run(),
        "unread editable": lambda: p.run(p.table("t")),
        "bad view": lambda: p.view("bad", "SELECT nope FROM t"),
        "rename onto": lambda: p.rename("t", "nox"),
        "drop read input": lambda: p.drop("t"),
    }
    bad = []
    for label, call in calls.items():
        before = state(p)
        err = raises(call)
        if err is not None and state(p) != before:
            bad.append(f"{label}: raised {type(err).__name__}: {err} and changed fg.tables or fg.versions")
    assert bad == []


def test_schema_evolves_by_redefinition(p, shape, tmp_path):
    m = load(tmp_path, shape, G1)
    redefinitions = {
        "add": [{**r, "z": r["x"]} for r in rows()],
        "retype": [{**r, "z": str(r["x"])} for r in rows()],
        "drop": rows(),
        "empty": [],
    }
    for label, literal in redefinitions.items():
        t = p.table("t", literal)
        out = m.build(p, t)
        assert out.run().status == "succeeded", (label, out.why())
        got = rows_of(p, "t")
        computed = {"o", "o_w"}
        user = []
        for r in got:
            assert set(r) - SYSTEM - computed == set(literal[0]), (label, sorted(r))
            user.append({k: r[k] for k in literal[0]})
        assert user == literal, label
        assert bag(out.values()) == expect(m, shape, xs_of(p, t)), label


BAD_OPTIONS = [
    {"timeout": float("nan")},
    {"timeout": True},
    {"retries": True},
    {"retries": 2.0},
    {"concurrency": True},
]


def test_invalid_definitions_fail_at_definition(p, shape, tmp_path):
    m = load(tmp_path, shape, G1)
    t = p.table("t", rows())
    bad = []
    definitions = {
        "self-reference": lambda: t.__setitem__("x", fg.op(m.g, name="selfref")(t.x)),
        "self-referencing view": lambda: p.view("sv", 'SELECT _id, x FROM "sv"'),
        "empty column name": lambda: t.__setitem__("", fg.op(m.g, name="empty")(t.x)),
        "empty op name": lambda: fg.op(m.g, name=""),
        "empty output name": lambda: m.build(p, t, ""),
        "reserved output name": lambda: m.build(p, t, "_r"),
        "missing input column": lambda: p.table("miss", fg.op(m.g, name="miss")(t.nope)),
        "missing input of a column": lambda: t.__setitem__("missc", fg.op(m.g, name="missc")(t.nope)),
    }
    for i, options in enumerate(BAD_OPTIONS):
        definitions[f"options {options}"] = lambda i=i, options=options: m.build(p, t, f"b{i}", **options)
    for label, define in definitions.items():
        if not isinstance(raises(define), ValueError | TypeError):
            bad.append(f"{label}: no ValueError or TypeError at definition")
    assert bad == []
    assert "miss" not in {r["name"] for r in p.sql("SELECT name FROM fg.tables").to_pylist()}
    assert [r["x"] for r in rows_of(p, "t")] == list(range(N))  # nothing poisoned
    out = m.build(p, p.table("t"))
    assert out.run().status == "succeeded", out.why()
    assert bag(out.values()) == expect(m, shape, range(N))


def test_every_callable_form_ships(opener, shape, tmp_path):
    variants = {}
    for label, g in FORMS.items():
        boxed = label == "dataclass"
        variants[label] = (g, "", {}, lambda x, k, boxed=boxed: {"v": x + k} if boxed else x + k)
    assert scripted(opener, tmp_path, shape, variants) == []


def short(xs):
    return xs[:-1]


def lazy(xs):
    return (x for x in xs)


def test_every_failed_job_records_its_cause(p, shape, tmp_path):
    t = p.table("t", rows())
    for i, g in enumerate(FAILING.values()):
        out = load(tmp_path, shape, g).build(p, t, f"e{i}")
        job = out.run()
        if g == FAILING["raise"] and isinstance(out, Calls):
            assert "bad row 2" in str(out.error), out.why()
        elif g == FAILING["raise"]:
            assert job.status in ("partial", "failed"), out.why()
            messages = p.sql(f"SELECT message FROM fg.errors WHERE job = '{job.id}'").to_pylist()
            assert any("bad row 2" in r["message"] for r in messages), messages
    if shape == "batch":  # a batch of the wrong length or type fails its rows with the reason
        for fn in (short, lazy):
            t[fn.__name__] = fg.op(fn, batch=fg.Batch(max_items=8))(t.x)
            p.run(t[fn.__name__]).wait(60)
    jobs = p.sql("SELECT id, status FROM fg.jobs WHERE status IN ('failed', 'partial')").to_pylist()
    for job in jobs:
        sql = f"SELECT message FROM fg.errors WHERE job = '{job['id']}' AND message <> ''"
        assert p.sql(sql).to_pylist(), f"{job['status']} job {job['id']} has no fg.errors row"


def test_reads_match_the_schema_oracle(p, shape, tmp_path):
    m = load(tmp_path, shape, 'def g(x):\n    return {"a": x, "b": {"c": x}}\n')
    t = p.table("Tin", rows())
    out = m.build(p, t, "Out")
    assert out.run().status == "succeeded", out.why()
    for table in {"Tin", out.table.name}:
        cols = p.sql(f'SELECT * FROM "{table}"').to_arrow().schema.names
        oracle = p.sql("SELECT columns FROM fg.tables WHERE name = $1", [table]).to_pylist()
        assert oracle, f"{table} is not in fg.tables"
        names = {c["name"] for c in oracle[0]["columns"]}
        assert sorted(cols) == sorted({"_id"} | names), (table, sorted(names))
    if not isinstance(out, Calls):
        column, name = out.table[out.col], out.table.name
        got = p.sql(f"SELECT \"{out.col}\"['b']['c'] AS c FROM \"{name}\"").to_pylist()
        assert bag([r["c"] for r in got]) == bag(inputs(shape, range(N)))
        assert "b.c" in str(raises(lambda: p.get(column.b.c))), "p.get refuses a field, naming it"
        assert raises(lambda: p.get(column.nope)) is not None, "p.get of a missing field"
    assert raises(lambda: p.get(t.k.foo)) is not None, "p.get of a field of a string column"
    for v in (2**63 - 1, -(2**63)):
        assert p.sql("SELECT $1 AS d", [v]).to_pylist() == [{"d": v}]
    for v in (2**63, -(2**63) - 1, 2**70):
        err = raises(lambda v=v: p.sql("SELECT $1 AS d", [v]).to_pylist())
        assert err is not None or p.sql("SELECT $1 AS d", [v]).to_pylist() == [{"d": v}], v


def test_errors_name_the_cause_without_internals(p, shape, tmp_path, capfd):
    m = load(tmp_path, shape, CLOSURE)
    t = p.table("t", rows())
    out = m.build(p, t)
    job = out.run()
    named = {
        "nope": lambda: p.sql(f'SELECT nope FROM "{out.table.name}"').to_pylist(),
        "missing_tbl": lambda: p.sql("SELECT * FROM missing_tbl").to_pylist(),
        "absent": lambda: p.get(out.table["absent"]),
    }
    seen = []
    for subject, call in named.items():
        err = raises(call)
        assert err is not None and subject in str(err), (subject, err)
        seen.append(str(err))
    nox = p.table("nox", [{"id": 1, "k": "a"}])  # o2 reads a column nox lacks: refused at definition or run
    err = raises(lambda: m.build(p, nox, "o2").run())
    if err is None and shape not in ("source", "loop"):
        failed = p.sql("SELECT message FROM fg.errors WHERE op = 'o2'").to_pylist()
        assert any(re.search(r"\bx\b", r["message"]) for r in failed), failed
    seen.append(str(err))
    errors = p.sql("SELECT message, traceback FROM fg.errors").to_pylist()
    for r in errors:
        seen.extend((r["message"] or "", r["traceback"] or ""))
    seen.append(str(getattr(out, "error", "")))
    seen.append(capfd.readouterr().err)
    leaks = []
    for text in seen:
        leaks.extend(INTERNAL.findall(text))
    assert leaks == [], seen
    assert job.status in ("partial", "failed"), out.why()
