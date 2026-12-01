import ast
import functools
import inspect
import re
from inspect import Parameter
from pathlib import Path

import pytest

import fieldgraph as fg

DOCS = Path(__file__).resolve().parent.parent / "docs"
STUB = (DOCS / "api/fieldgraph.pyi").read_text()
TREE = ast.parse(STUB)
ML = re.MULTILINE
DEFINED = [n for n in TREE.body if isinstance(n, ast.FunctionDef | ast.ClassDef)]
CLASSES = [n for n in DEFINED if isinstance(n, ast.ClassDef)]
MEMBERS = {}
for c in CLASSES:
    for m in c.body:
        if isinstance(m, ast.FunctionDef):
            MEMBERS[f"{c.name}.{m.name}"] = m
CALLABLES = {n.name: n for n in DEFINED if isinstance(n, ast.FunctionDef)} | MEMBERS


def literal(node):
    return Parameter.empty if node is None else ast.literal_eval(node)


def stub_params(fn: ast.FunctionDef) -> list[tuple]:
    a = fn.args
    defaults = [None] * (len(a.args) - len(a.defaults)) + a.defaults
    out = [(x.arg, Parameter.POSITIONAL_OR_KEYWORD, literal(d)) for x, d in zip(a.args, defaults)]
    out += [(a.vararg.arg, Parameter.VAR_POSITIONAL, Parameter.empty)] if a.vararg else []
    out += [(x.arg, Parameter.KEYWORD_ONLY, literal(d)) for x, d in zip(a.kwonlyargs, a.kw_defaults)]
    return out + ([(a.kwarg.arg, Parameter.VAR_KEYWORD, Parameter.empty)] if a.kwarg else [])


def resolve(qualname: str):
    return functools.reduce(getattr, qualname.split("."), fg)


def test_public_surface_matches_frozen_stub():
    assert sorted(fg.__all__) == sorted(n.name for n in DEFINED)
    assert (Path(fg.__file__).parent / "__init__.pyi").read_text() == STUB
    for name, node in CALLABLES.items():
        if node.decorator_list:
            assert isinstance(resolve(name), property), name
            continue
        got = [(q.name, q.kind, q.default) for q in inspect.signature(resolve(name)).parameters.values()]
        assert got == stub_params(node), name
    for cls in CLASSES:
        if any(isinstance(b, ast.Name) and b.id == "Exception" for b in cls.bases):
            assert issubclass(resolve(cls.name), Exception)
    with pytest.raises(TypeError):
        fg.op(resolve, unknown=1)


def slug(heading: str) -> str:
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def test_contract_inventory_matches_stub():
    stub = {n.name for n in DEFINED} | CALLABLES.keys()
    attrs = set()
    for c in CLASSES:
        for a in c.body:
            if isinstance(a, ast.AnnAssign):
                attrs.add(f"{c.name}.{a.target.id}")
    index = set(re.findall(r"<!-- api: (\S+) -->", (DOCS / "contract/python-api.md").read_text()))
    assert stub <= index
    assert all(e in stub or e in attrs or e.split(".")[-1].startswith("__") for e in index)

    system = STUB.split("# ── system tables")[1].split("# Data tables")[0]
    parts = re.split(r"^# fg\.(\w+) {2,}", system, flags=ML)
    stub_tables = {name: set(re.findall(r"\w+", text)) for name, text in zip(parts[1::2], parts[2::2])}
    doc = (DOCS / "contract/system-tables.md").read_text().split("\n## fg.")[1:]
    doc_tables = {s.split("\n")[0]: re.findall(r"^\| `(\w+)` \|", s, ML) for s in doc}
    assert doc_tables.keys() == stub_tables.keys()
    for name, columns in doc_tables.items():
        assert {c for c in columns if c not in ("_id", "_pos")} <= stub_tables[name], name

    cli = STUB.split("# ── CLI")[1]
    available = (DOCS / "contract/cli.md").read_text().split("## Required control surface")[0]
    commands = re.findall(r"^\| `(fg[a-z ]*)` \|", available, ML)
    assert set(re.findall(r"^# (fg(?: [a-z]+)+)", cli, ML)) == set(commands)

    for md in sorted((DOCS / "contract").glob("*.md")):
        text = md.read_text()
        for block in re.findall(r"```python\n(.*?)```", text, re.DOTALL):
            compile(block, str(md), "exec")
        for target in re.findall(r"\]\(([^)\s]+)\)", text):
            path, _, anchor = target.partition("#")
            linked = (md.parent / path).resolve() if path else md
            assert linked.exists(), f"{md.name}: {target}"
            headings = re.findall(r"^#+ (.+)$", linked.read_text(), ML)
            assert not anchor or anchor in {slug(h) for h in headings}, f"{md.name}: {target}"
