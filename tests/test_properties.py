"""General properties against an oracle (docs/tests.md, "Behaviour categories"): random programs
from `programs.py` with random seeds; a failure prints the minimal program as a runnable script
and its `@reproduce_failure` blob."""

import ast
import dataclasses
import json
import re
from pathlib import Path

import pytest
from conftest import run_script
from hypothesis import assume, example, given
from hypothesis import strategies as st
from programs import (
    EXTRAS,
    SHAPES,
    Program,
    Projects,
    Stage,
    affine,
    bounded,
    go,
    keys,
    oracle,
    programs,
    raw,
    snapshot,
)

import fieldgraph as fg

DOCS = Path(__file__).parents[1] / "docs"
STUB = DOCS / "api" / "fieldgraph.pyi"
PERIODIC = re.compile(r"_coordinator\.lock|(^|/)_catalog/(snapshots/|head\.json|catalog\.sqlite|host\.lock)")


@pytest.mark.parametrize("shape", SHAPES)
def test_random_programs_match_a_plain_python_oracle(p, request, shape):
    projects = Projects(request)

    @bounded(6)
    @given(prog=programs(shape))
    def check(prog):
        q, _ = projects.new()
        assert snapshot(q, prog, go(q, prog)) == oracle(prog)

    check()


# ── incremental equals fresh ────────────────────────────────────────────────────

edits = st.one_of(
    st.tuples(st.just("append"), st.integers(0, 9)),
    st.tuples(st.just("update"), st.integers(0, 9), st.integers(0, 9)),
    st.tuples(st.just("delete"), st.integers(0, 9)),
    st.tuples(st.just("sync"), st.integers(0, 9), st.integers(0, 9), st.integers(0, 9)),
    st.tuples(st.just("redefine"), st.integers(0, 2), st.integers(1, 3), st.integers(0, 5)),
    st.tuples(st.just("run")),
)


def apply(prog: Program, edit: tuple, n: int) -> tuple[Program, str]:
    """The program after `edit` (the `n`th) and the line that makes it on the project."""
    rows, kind = list(prog.rows), edit[0]
    at = edit[1] % len(rows) if rows and kind in ("update", "delete", "sync") else None
    if kind == "append":
        new = (f"a{n}", edit[1])
        return dataclasses.replace(
            prog, rows=(*rows, new)
        ), f"t.append([{{'id': {new[0]!r}, 'x': {new[1]}}}])"
    if kind == "update" and at is not None:
        rows[at] = (rows[at][0], edit[2])
        return dataclasses.replace(prog, rows=tuple(rows)), f"t.update({rows[at][0]!r}, x={edit[2]})"
    if kind == "delete" and at is not None:
        gone = rows.pop(at)
        return dataclasses.replace(prog, rows=tuple(rows)), f"t.delete({gone[0]!r})"
    if kind == "sync" and at is not None:
        rows[at] = (rows[at][0], edit[2])
        del rows[edit[3] % len(rows)]
        synced = dataclasses.replace(prog, rows=(*rows, (f"y{n}", edit[2])))
        return synced, f"t = p.table('t', {synced.literal()})"
    if kind == "redefine" and prog.stages:
        i = edit[1] % len(prog.stages)
        stages = list(prog.stages)
        stages[i] = dataclasses.replace(stages[i], a=edit[2], b=edit[3])
        changed = dataclasses.replace(prog, stages=tuple(stages))
        return changed, changed.stage_line(i, {})
    if kind == "run":
        return prog, prog.run_line()
    return prog, "pass"


@dataclasses.dataclass(frozen=True)
class History:
    start: Program
    edits: tuple[tuple, ...]

    def play(self) -> tuple[Program, list[str]]:
        prog, lines = self.start, []
        for n, e in enumerate(self.edits):
            before, (prog, line) = prog.rows, apply(prog, e, n)
            if "join" in prog.extras and prog.rows != before:  # `u` follows the rows, as fresh defines it
                line += f"\nu = p.table('u', {prog.joined()})"
            lines.append(line)
        return prog, lines

    def __repr__(self) -> str:
        final, lines = self.play()
        return "\n" + "\n".join([*self.start.script(), self.start.run_line(), *lines, final.run_line()])


ZEROS = (("r0", 0), ("r1", 0))
# Found by random seeds: a re-synced `t` handle defines no columns; a redefined column feeds `kids`/`j`.
RESYNCED = History(
    Program(ZEROS, (Stage("row", -1, 3, 0),), (), 3),
    (("append", 0), ("run",), ("sync", 4, 0, 4), ("delete", 1)),
)
STAGES = (Stage("batch", -1, 1, 1), Stage("row", -1, 2, 2), Stage("batch", 1, 2, 0))
REDEFINED = History(Program(ZEROS, STAGES, EXTRAS, 3), (("redefine", 2, 1, 0),))
# The final run of every shape after a sync and an update stayed `running` (no error).
UPDATED = History(
    Program((("r0", 5), ("r1", 6), ("r2", 5), ("r3", 1)), (Stage("batch", -1, 3, 4),), EXTRAS, 4),
    (("append", 8), ("run",), ("sync", 2, 9, 9), ("run",), ("update", 7, 5)),
)


@pytest.mark.parametrize("extras", [(), EXTRAS], ids=["columns", "all-shapes"])
def test_incremental_equals_fresh(p, request, extras):
    projects = Projects(request)

    @bounded(8)
    @example(h=RESYNCED)
    @example(h=REDEFINED)
    @example(h=UPDATED)
    @given(h=st.builds(History, programs("row", extras), st.lists(edits, max_size=5).map(tuple)))
    def check(h):
        final, lines = h.play()
        assume("expand" not in final.extras or oracle(final)["kids"])  # as `programs`: no children, no `v`
        inc, _ = projects.new()
        ns = go(inc, final, lines=lines, ns=go(inc, h.start))
        fresh, _ = projects.new()
        expected = snapshot(fresh, final, go(fresh, final))
        assert snapshot(inc, final, ns) == expected, f"oracle: {oracle(final)}"

    check()


# ── reruns and placement ────────────────────────────────────────────────────────


def job_rows_only(f: Path) -> bool:
    """An edit-log round holding only `Job` and `Edge` rows: a rerun records its job (run history)."""
    return f.parent.name == "edits" and all({"Job", "Edge"} & set(e) for _, e in json.loads(f.read_text()))


def tree(store: Path) -> dict:
    """Store objects but locks, the catalog database (its transactions count as tx) and snapshots:
    path → (size, mtime). `_catalog/edits/` counts."""
    out = {}
    for f in store.rglob("*"):
        rel = str(f.relative_to(store))
        if f.is_file() and not PERIODIC.search(rel):
            out[rel] = (f.stat().st_size, f.stat().st_mtime_ns)
    return out


@pytest.mark.parametrize("extras", [(), st.sets(st.sampled_from(EXTRAS))], ids=["columns", "shapes"])
def test_rerun_is_all_hits(p, request, extras):
    projects = Projects(request)

    @bounded(8)
    @example(prog=Program((("r0", 0), ("r1", 1)), (Stage("row", -1, 1, 0),), (), 2))  # found by a random seed
    # A stream reading `t` live while its columns commit: its links read t's planned head.
    @example(prog=Program(ZEROS, (Stage("row", -1, 1, 0), Stage("row", 0, 1, 0)), ("stream",), 2))
    @given(prog=programs("row", extras))
    def check(prog):
        q, store = projects.new()
        ctl = projects.ctl()
        go(q, prog, ctl)
        calls, files = (Path(ctl) / "log").read_text() if prog.rows else "", tree(store)
        go(q, prog, ctl)
        assert ((Path(ctl) / "log").read_text() if prog.rows else "") == calls, "the rerun executed user code"
        new = {k: v for k, v in tree(store).items() if files.get(k) != v}
        assert all(map(job_rows_only, (store / k for k in new))), f"the rerun wrote store objects: {new}"

    check()


PLACEMENTS = [
    ("rows per call 1", {"batch": (1, 0)}),
    ("rows per call 64", {"batch": (64, 500)}),
    ("profile", {"profile": "cpu"}),
    ("index and disk cache", {"index": ["x"], "disk_cache": True}),
    # A worker count is placement for per-row work only; a stream's `count` is a rank group, which
    # changes results and keys (design.md:37, cache.md:9), so the stream ops keep one process.
    (
        "workers",
        {
            "worker": "p.worker('w', ops={ops}, count=2, cpu=0.5, memory='1GB')\n"
            "p.worker('s', ops={streams}, cpu=0.5, memory='1GB')"
        },
    ),
    ("slices", {"slices": True}),
]


def placed(projects: Projects, prog: Program, ctl: str, name: str, o: dict):
    q, _ = projects.new("embed" if name == "embed" else None)
    ops = [f"c{i}" for i in range(len(prog.stages))] + (["children"] if "expand" in prog.extras else [])
    streams = [f for e, f in (("stream", "running"), ("value", "total")) if e in prog.extras]
    lines = (o["worker"].format(ops=ops, streams=streams),) if "worker" in o else ()
    if o.get("slices"):
        for i in range(len(prog.stages)):
            go(q, dataclasses.replace(prog, stages=prog.stages[: i + 1], extras=()), ctl, o)
    go(q, prog, ctl, o, lines)
    return raw(q, prog), keys(q)


@pytest.mark.parametrize("extras", [(), st.sets(st.sampled_from(EXTRAS))], ids=["columns", "shapes"])
def test_results_ignore_placement_and_batching(p, request, extras):
    projects = Projects(request)
    variants = PLACEMENTS + ([("embed", {})] if projects.mode == "cluster" else [])

    @bounded(5)
    @given(prog=programs("batch", extras))
    def check(prog):
        ctl = projects.ctl()
        base = placed(projects, prog, ctl, "default", {})
        for name, o in variants:
            got = placed(projects, prog, ctl, name, o)
            assert got[1] == base[1], f"{name}: op keys differ"
            for table, data in base[0].items():
                assert got[0][table].equals(data), f"{name}: {table} differs\n{got[0][table]}\n{data}"

    check()


# ── the public surface ─────────────────────────────────────────────────────────


class Acc:
    def __init__(self):
        self.n = 0

    def add(self, k: int) -> int:
        self.n += k
        return self.n


def wiring(t):
    return t


CALLS = {
    "project": lambda e, kw: fg.project(**{"name": "pv", **e.where, **kw}),
    "op": lambda e, kw: fg.op(**{"fn": affine, **kw}),
    "graph": lambda e, kw: fg.graph(**{"fn": wiring, **kw}),
    "Batch.__init__": lambda e, kw: fg.Batch(**kw),
    "secret": lambda e, kw: fg.secret(**{"name": "s", **kw}),
    "Project.table": lambda e, kw: e.p.table(**{"name": "t2", "source": [{"id": "a", "x": 1}], **kw}),
    "Project.view": lambda e, kw: e.p.view(**{"name": "v2", "sql": "SELECT _id, x FROM t", **kw}),
    "Project.worker": lambda e, kw: e.p.worker(**{"name": "w", "ops": [e.op], **kw}),
    "Project.run": lambda e, kw: e.p.run(e.t.y, **kw).wait(60),
    "Project.job": lambda e, kw: e.p.job(**{"id": e.job.id, **kw}),
    "Project.drop": lambda e, kw: e.p.drop(**{"name": "t", **kw}),
    "Project.rename": lambda e, kw: e.p.rename(**{"old": "t", "new": "t3", **kw}),
    "Project.gc": lambda e, kw: e.p.gc(**kw),
    "Project.sql": lambda e, kw: e.p.sql(**{"query": "SELECT 1 AS a", **kw}),
    "Project.get": lambda e, kw: e.p.get(**{"ref": e.t.y, **kw}),
    "Project.actor": lambda e, kw: e.p.actor(**{"name": "acc2", "op": fg.op(Acc), **kw}),
    "Table.rename": lambda e, kw: e.t.rename(**{"old": "nope", "new": "z", **kw}),
    "Table.of": lambda e, kw: e.t.of(**{"type_": dict, **kw}),
    "Table.append": lambda e, kw: e.t.append(**{"rows": [], **kw}),
    "Table.update": lambda e, kw: e.t.update(**{"row_id": "a", "x": 2, **kw}),
    "Table.delete": lambda e, kw: e.t.delete(**{"row_id": "zz", **kw}),
    "Job.wait": lambda e, kw: e.job.wait(**kw),
    "Job.logs": lambda e, kw: list(e.job.logs(**kw)),
    "Future.result": lambda e, kw: e.future.result(**{"timeout": 60, **kw}),
}
VARARGS = {"Project.run": lambda e, a: e.p.run(a), "Project.diagram": lambda e, a: e.p.diagram(a)}
REQUIRED = object()
NO_DEFAULT_CALL = {"Project.drop", "Project.rename", "Table.rename", "Table.delete"}  # base call refused
SAMPLES = {
    ("Project.table", "store"): [True],
    ("Project.table", "index"): [["x"]],
    ("Project.view", "store"): [False],
    ("op", "profile"): ["io", "cpu", "gpu"],
    ("Batch.__init__", "max_cost"): [],  # needs cost: covered by the pair below
    ("Batch.__init__", "cost"): ["x"],
    ("Project.sql", "params"): [[1], {"a": 1}],
}


def stub_params() -> list[tuple[str, str, str, object]]:
    """(entry, parameter, kind, default) for every documented function and method."""
    out = []
    for node in ast.parse(STUB.read_text()).body:
        defs = [(node.name, node)] if isinstance(node, ast.FunctionDef) else []
        if isinstance(node, ast.ClassDef):
            defs = [(f"{node.name}.{d.name}", d) for d in node.body if isinstance(d, ast.FunctionDef)]
        for name, d in defs:
            if (d.name.startswith("__") and d.name != "__init__") or d.decorator_list:
                continue
            a = d.args
            defaults = [None] * (len(a.args) - len(a.defaults)) + list(a.defaults)
            pairs = [*zip(a.args, defaults), *zip(a.kwonlyargs, a.kw_defaults)]
            for arg, dflt in pairs:
                if arg.arg != "self" and ast.unparse(arg.annotation) != "Any":
                    out.append((name, arg.arg, "kw", REQUIRED if dflt is None else ast.literal_eval(dflt)))
            if a.vararg:
                out.append((name, a.vararg.arg, "var", None))
    return out


@dataclasses.dataclass
class Env:
    p: object
    where: dict
    t: object = None
    op: object = None
    job: object = None
    future: object = None


def test_every_public_name_is_exercised_and_validated(p, request):
    projects = Projects(request)
    q, store = projects.new()
    where = {"cluster": projects.cluster.clients} if projects.cluster else {"store": str(store) + "-pv"}
    e = Env(q, where, q.table("t", [{"id": "a", "x": 1}]), fg.op(affine))
    e.t["y"] = e.op(e.t.x, 1, 0, "")
    e.job = q.run(e.t.y).wait(60)
    e.future = q.actor("acc", fg.op(Acc)).add(1)
    params, problems = stub_params(), []
    missing = sorted(
        {n for n, _, k, _ in params if n not in (VARARGS if k == "var" else CALLS)} - {"Op.__call__"}
    )
    assert not missing, f"no caller for {missing}"
    for entry, name, kind, default in params:
        if entry == "Op.__call__":
            continue
        try:
            if kind == "var":
                VARARGS[entry](e, object())
            else:
                CALLS[entry](e, {name: object()})
            problems.append(f"{entry}({name}=object()) was accepted")
        except Exception as err:  # noqa: BLE001 (the type and text are what is checked)
            if not isinstance(err, (TypeError, ValueError, KeyError, LookupError, AttributeError)):
                problems.append(f"{entry}({name}=object()) raised {type(err).__name__}: {err}")
            elif name not in str(err):
                problems.append(f"{entry}({name}=object()) does not name {name!r}: {err}")
        goods = [] if kind == "var" or entry in NO_DEFAULT_CALL else SAMPLES.get((entry, name), [default])
        goods = [g for g in goods if g is not REQUIRED]
        for good in goods:
            try:
                CALLS[entry](e, {name: good, **({"cost": "x"} if name == "max_cost" else {})})
            except Exception as err:  # noqa: BLE001
                problems.append(f"{entry}({name}={good!r}) refused: {type(err).__name__}: {err}")
    assert not problems, "\n".join(problems)


# ── contract examples ───────────────────────────────────────────────────────────


def ellipsis(s: ast.stmt) -> bool:
    return isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant) and s.value.value is ...


def examples() -> list[tuple[str, str]]:
    """(where, code) for every fenced Python block that is not only signatures."""
    out = []
    for doc in [*sorted((DOCS / "contract").glob("*.md")), DOCS / "design.md"]:
        for n, code in enumerate(
            re.findall(r"^```python\n(.*?)^```", doc.read_text(), re.MULTILINE | re.DOTALL)
        ):
            body = ast.parse(code).body
            stub = all(isinstance(s, (ast.FunctionDef, ast.ClassDef)) and ellipsis(s.body[-1]) for s in body)
            if not stub:
                out.append((f"{doc.name}#{n}", code))
    return out


def test_every_contract_example_runs(p, request, tmp_path):
    projects, found = Projects(request), examples()
    assert found, "the contract has runnable examples"
    route = ""
    if projects.cluster:
        route = (
            "import fieldgraph as fg\n_open = fg.project\n"
            f"fg.project = lambda name, **kw: _open(name, cluster={projects.cluster.clients!r})\n"
        )
    for where, code in found:
        run_script(route + code, tmp_path / where.replace("#", "-"), timeout=100)
